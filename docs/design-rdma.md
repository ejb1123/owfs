# Design: RDMA (RoCE v2) transport for the data protocol

Status: **implemented** (2026-12-03), roadmap item #5. What was built, and
where it differs from the proposal below, is in [As built](#as-built) at the
end; numbers in [benchmarks.md](benchmarks.md#rdma-vs-tcp-2026-12-03).

## Why

The data protocol (`owfs-wire`, `OWD1`) runs over TCP. On the dev server,
8 volumes at once reach 4.3 GiB/s read / 1.3 GiB/s write with all 32 cores
busy (docs/benchmarks.md). TCP costs two kernel copies and syscalls per
message on each side. RDMA lets the NIC move payloads directly between
registered buffers: no kernel copies, no per-message syscalls on the data
path, and it's what reaching 100 Gb/s per port realistically needs. The
server's ConnectX-5 ports do RoCE v2; `ib_write_bw` between its two 100G
ports measured 111 Gb/s.

## Scope

A second transport for exactly the same requests (PUT, GET, GET_RANGE,
DELETE) and the same `Backend` trait on the chunk server. TCP stays: HTTP
admin, clients without RDMA, and fallback. The client picks RDMA when the
chunk server advertises it and the local host has an RDMA device that can
reach it; otherwise TCP. Nothing above `owfs-wire` changes.

## Protocol

Connection management with rdma_cm (RC queue pairs). The chunk server
listens on an RDMA CM port (`--rdma-listen`, default its TCP port + 1000,
advertised in `/format` and in the node table so clients find it).

The connection request's private data carries the `OWD1` handshake (token,
version range); a reject carries the status. After connect:

- Both sides pre-post a ring of receive buffers (e.g. 256 × 4 KiB) and send
  only small messages: the existing 40-byte request header / 16-byte
  response header plus a descriptor.
- **Payloads never travel by SEND.** Each side registers a large buffer pool
  once per connection (e.g. 64 MiB, carved into slots) and moves data with
  one-sided operations:
  - **PUT**: client copies (or already holds) the shard in a registered slot
    and sends the request with `(addr, rkey, len)`. The server RDMA-READs it
    into its own registered slot, stores it, and replies.
  - **GET / GET_RANGE**: the client sends the request with the `(addr, rkey,
    capacity)` of a registered slot. The server RDMA-WRITEs the data (and,
    for GET_RANGE, the CRC list) into it, then SENDs the response header.
    The response's arrival orders after the WRITE on the same QP, so the
    data is visible when the client sees the response.
- Responses may come back in any order (matched by request id), as on TCP.

## Threads and completions

One completion-polling thread per device: adaptive (spin briefly, then wait
on the completion channel), with a spin-only mode for benchmarks (WEKA-style
dedicated cores). Completions hand off to tokio through oneshot channels,
like the TCP client's response matching.

## Memory

Registration is the expensive part, so it happens once per connection, not
per I/O. The client hands callers buffers from the pool, or copies into one,
which still avoids the kernel copies. A later step can let the stripe cache
and segment writer allocate straight from registered memory.

## Testing

- Unit and integration tests run with **Soft-RoCE** (`rdma_rxe`) on any
  Linux box, so CI doesn't need a ConnectX. The dev server can also use the
  real ConnectX-5 ports: `rocep65s0f0` (ens3f0np0, 172.16.1.12) and `rocep65s0f1` (ens3f1np1, 172.16.1.20; named `mlx5_0`/`mlx5_1` before a reboot) are
  both up.
- Same test matrix as TCP: PUT/GET/GET_RANGE/DELETE, out-of-order replies,
  token rejection, version negotiation, server death and reconnect, fallback
  to TCP when RDMA isn't available.
- Benchmarks: `scripts/bench-aggregate.sh` with the client on RDMA vs TCP;
  report throughput *and* CPU-seconds per GiB.

## Later

- Registered memory all the way up (no copy into the pool).
- Jumbo frames (MTU 9000 → RoCE MTU 4096) if the switch allows it.
- Shared receive queues when there are many clients per server.

## As built

Code: `crates/owfs-wire/src/rdma/` (`proto.rs` formats, `alloc.rs` pool
allocator, `imp.rs` verbs + rdma_cm, `stub.rs` for other platforms), the
chunk server's `serve_with_rdma` / `--rdma-listen`, and the transport choice
inside `WireClient`. Feature `rdma` (default on), Linux only; macOS builds
use the stub and TCP.

**Library.** `rdma-mummy-sys` directly, not `sideway`'s safe layer:
sideway's rdma_cm wrapper can't send private data on connect/accept or
reject a request, which the handshake needs. mummy-sys is the layer sideway
itself sits on: it builds a small C shim (needs cmake and libclang) that
`dlopen`s libibverbs/librdmacm at start-up, so one binary runs on hosts
without rdma-core (every call fails with EOPNOTSUPP and clients stay on TCP).
The unsafe surface is ~1 file with a handful of owned resources (event
channel, cm id, CQ/QP, registered region) dropped in a fixed order.

**Handshake.** Connect private data is `"OWD1" | min_ver | max_ver | 2
reserved | sha256("owfs-rdma-token\0" + token)` (42 bytes): rdma_cm leaves
56 bytes for a connect request, too few for a token of arbitrary length.
Accept data: `status 0 | version | recv_depth | max_payload`; reject data:
`status | server max version`, so a wrong token is `PermissionDenied` and no
common version is `Unsupported` with both ranges, as on TCP.

**Discovery.** Not the node table: protocol **v3** appends the RDMA endpoint
(`port | host`, empty host = the host you reached over TCP) to the TCP
handshake reply, and `/format` reports it. A client always has a TCP
connection first, reads the advert, and tries RDMA; nothing in the metadata
service changed. `--rdma-listen auto` (default) binds the TCP address's IP
at port + 1000 when an RDMA device serves it, never on loopback; `off` or
an explicit `ip:port` also work.

**Messages.** Requests are the 40-byte TCP header (`len` = inline bytes) +
`addr u64 | rkey u32 | len u32` + up to 8 inline bytes (GET_RANGE's
arguments): 64 bytes, sent inline (no send buffers). Responses are the
16-byte TCP header. GET_RANGE writes the same `n | crcs | data` body as TCP,
so the end-to-end CRC check is shared. A GET whose chunk is bigger than the
buffer offered gets `TooLarge` with the needed size and is retried once;
`get_sized` lets callers that know the size (shard reads) reserve only that.

**Memory.** Per connection: a 32 MiB pool (`OWFS_RDMA_POOL_MB`) carved by a
first-fit extent allocator in 4 KiB pages (payloads range from 4 KiB to
multi-MiB, fixed slots would waste most of it); callers that don't fit wait,
which is the back-pressure. A request's buffer stays reserved until its reply
arrives or the connection dies, even if the caller timed out, because the
server may still write into it. Payloads bigger than the pool go over TCP.
The client's pool is registered for remote read and write by its (token-
authenticated) server. Registered memory counts against `ulimit -l`; the
systemd units set `LimitMEMLOCK=infinity` (and run as root anyway).

**Copies.** Client: one copy into the pool on PUT and one out on GET.
GET_RANGE is verified in the registered buffer and copied out once
(`RangeData`). Server: PUT hands the registered buffer to the store as a
slice (`Backend::put_ref`); the store copies it once into its aligned I/O
buffer. GET_RANGE writes the CRC head and data straight into the
registered buffer. GET copies the store's `Vec` in once. What remains is the
store's own buffer → registered memory on reads and the client-side
copies into the stripe cache / ublk buffers. Removing those needs the I/O
engine to read into caller-owned (registered) memory, and the cache to
allocate from registered memory.

**Completions.** By default (`OWFS_RDMA_SPIN` unset or 0) each connection
has its own completion channel, watched by a task on the connection's tokio
runtime (`AsyncFd`): drain the CQ, arm it, poll once more, sleep. A
completion wakes the waiting task on the same runtime, with no thread
hand-off. Server requests are spawned straight from the completion path
into the connection's task set (aborted on close). The first version used one
polling thread per device that slept on a shared channel and handed every
completion to tokio. At qd 1 that was slower than TCP. Moving completions
onto tokio took GET_RANGE from 20.9k to 34.4k IOPS and PUT from 12.9k to
22.1k, now ahead of TCP (29.5k / 20.1k) and level with spin-always, at about
a fifth of its CPU. The per-device polling thread remains for
`OWFS_RDMA_SPIN=<µs>` and `always`. Fire-and-forget SENDs are signaled only
every 16th (the completion returns the send-queue entries of the ones
before it).

**Fallback.** `WireClient` (policy `Auto`, or `OWFS_RDMA=off`): RDMA when the
server advertises it and the connect succeeds; otherwise TCP, retrying RDMA
every 30 s. A request whose RDMA connection breaks is retried once over TCP;
the next request reconnects RDMA. `RdmaPolicy::Require` (tests, benchmarks)
turns all of that into errors.

**Tests.** `owfs-wire` RDMA tests (PUT/GET/GET_RANGE/DELETE with
out-of-order replies, token rejection, version negotiation, server death and
reconnect, TCP fallback, cancelled requests returning their buffers) and
`owfs-client/tests/rdma.rs` (stripes through real chunk stores) run on
Soft-RoCE (`sudo scripts/rdma-rxe-setup.sh`) or on a NIC
(`OWFS_RDMA_TEST_IP`), and skip without either. All pass on rxe and on the
dev server's mlx5.

**Shared receive queue and pools.** Servers receive through one SRQ per
device (8192 buffers) and both roles register one payload pool per device
(client 64 MiB, server 256 MiB) shared by all connections, so pinned memory
stays flat as volumes are added (it used to be 32 MiB per connection on
each side). `OWFS_RDMA_SRQ=0` / `OWFS_RDMA_SHARED=0` restore the old
layout. A QP on an SRQ hands back the receives it had taken as flush
completions when it errors; the connection's completion task drains for a
moment after close so those buffers return to the queue. Per-connection
credits (in flight per client connection) stay 128; with more connections
than SRQ buffers / 128 the RNR retry (infinite) is the flow control.

**ublk zero-copy into registered memory: not possible.** ublk's zero-copy
modes (`UBLK_F_SUPPORT_ZERO_COPY`, `UBLK_F_AUTO_BUF_REG`) lend a request's
pages to io_uring as fixed buffers; kernel 7.0's header is explicit that
"the ublk server can never directly access the request data memory". The
NIC can only register user addresses, and the data must be checksummed and
erasure coded in userspace anyway. With user copy, owfs-ublk makes no copy
of its own (the kernel copies once, into the session's buffer). The copies
left are downstream: seglog's pending set, EC into shard buffers, and the
wire's copy of each shard into the registered pool (and the mirror on
reads). Removing the wire copy needs the shard buffers themselves to live in
registered memory: owfs-wire can provide a device-wide registered allocator
(`RegBuf`) and `put`/`get_range` variants that skip the slot when handed
one (the pool is already shared per device, so any connection can use any
buffer), but seglog and EC have to allocate from it to benefit.

**Not done / next.** Registered memory up through seglog/EC (above); jumbo
MTU (ports run at RoCE MTU 1024 because the netdevs are at 1500).
Every number so far is same-host (NIC loopback), so a second machine is
needed for the real wire.
