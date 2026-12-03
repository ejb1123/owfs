# Design: RDMA (RoCE v2) transport for the data protocol

Status: **proposed** (2026-12-03). Roadmap item #5.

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
  real mlx5 devices: `mlx5_0` (172.16.1.12) and `mlx5_1` (172.16.1.20) are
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
