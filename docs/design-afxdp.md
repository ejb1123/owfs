# Design: AF_XDP transport (then DPDK) for links without RDMA

Status: **proposed** (2026-12-03), board task K3. Owner: rdma.

## Why

RDMA needs RoCE/InfiniBand NICs on both ends. Clouds and plain Ethernet
don't have them, and there the data path is TCP: two kernel copies and a
syscall per message on each side, which is what made the TCP path cost
2–4× the CPU per GiB of RDMA (benchmarks.md). AF_XDP lets a process send
and receive raw frames through rings shared with the NIC driver (zero-copy
on drivers that support it, mlx5 among them), while **the kernel keeps the
NIC**: an XDP program steers only owfs's frames to the socket and passes
everything else (SSH, ZeroTier, routes) to the kernel as usual. DPDK goes
further (the NIC belongs to the process) and comes second, behind a cargo
feature, for dedicated storage NICs or VFs only.

## Shape

Same requests as TCP and RDMA (PUT, GET, GET_RANGE, DELETE), same `Backend`
on the chunk server, same client API: a third transport in owfs-wire
(`src/xdp/`), chosen like RDMA. The server advertises an XDP endpoint
(`ip:udp-port`, interface/queue chosen at startup), the client uses it when
it can open an XSK on the route to that address, and TCP is the fallback.

### Frames

UDP/IPv4 (IPv6 later) to a dedicated port, so the frames are ordinary
routable packets, firewalls see UDP, and the XDP program's filter is one
port compare:

```
eth | ipv4 | udp | owx header (24 B) | payload (≤ MTU − 70)
owx header: magic u16 | flags u8 | kind u8 | conn u32 | seq u32 | ack u32 | sack u32 | len u16 | win u16
```

`kind`: CONNECT (handshake, carries the same token digest + version range as
the RDMA private data), ACCEPT/REJECT, DATA, ACK, CLOSE. A message (request
or response, as on TCP: header + body) is split into DATA frames; `seq`
counts frames per direction per connection (serial arithmetic across the u32
wrap); flag END marks a message's last frame; `win` is the receiver's free
frames past `ack` (its buffer less messages the application hasn't read).

### Reliability and congestion

Per connection, both directions: selective repeat. Cumulative `ack` plus a
32-frame `sack` bitmap; retransmit on RTO (smoothed RTT + 4×var, min 200 µs,
backoff) and on 3 duplicate acks. A timeout resends only the oldest frame;
if the next ack covers frames sent before the timeout and never resent, the
timeout was spurious (a stalled peer, not a loss: F-RTO, RFC 5682): the
window is restored and the RTO raised to cover the delay seen (Eifel
response, RFC 4015). Otherwise everything in flight at the timeout is resent.
Window in frames with AIMD (start 64,
halve on loss, +1 per RTT, capped by the receiver's advertised free
buffers; a shut window is probed once per persist timeout, backing off while
it stays shut). Acks are piggybacked on reverse DATA when there is any, otherwise
sent after 16 frames or 50 µs. This is TCP's design in miniature; the point
isn't a better TCP, it's no syscalls and no copies on the data path. For
the same-rack links this is for, loss is rare and the window simple.

### Memory and copies

One UMEM per process and interface queue, carved into 4 KiB frames (2 KiB
with standard MTU). Senders build DATA frames straight in UMEM (one copy
from the caller's buffer, the same as RDMA's copy into its pool); receivers
reassemble payloads from RX frames into the message buffer (one copy; GET
bodies could later be handed out as frame lists). The fill/completion rings
recycle frames.

### Threads

One task per XSK (per interface queue) on the tokio runtime, woken through
the socket's fd (`AsyncFd`, using `XDP_USE_NEED_WAKEUP` so idle sockets
cost no syscalls), plus an optional busy-poll mode on a pinned core (poll's
knobs). Completions hand off to request futures exactly as the RDMA code
does (oneshot), and server requests are spawned straight from the RX path.

### XDP program

About 40 lines of C (`src/xdp/owx.bpf.c`), compiled by build.rs with
`clang -O2 -target bpf`, loaded and attached with the `aya` crate (pure
Rust, no libbpf/libxdp packages): if it's IPv4/UDP to the owx port, redirect
to the XSK in `xsks_map[rx_queue]`; otherwise `XDP_PASS`. Attached in
native (driver) mode when the driver supports it, else generic mode. Owfs
traffic needs the NIC's flow steering (ethtool ntuple) to land on the
queue(s) that have sockets; the server configures that for its port only
when allowed (see NIC rules).

## Rollout and NIC rules

- The server's two ConnectX ports carry its routes: **no XDP program, MTU
  change or flow rule on ens3f0np0/ens3f1np1 without an OK from main.**
- Development and tests: veth pairs in network namespaces (native XDP on
  veth; copy mode) and in-process tests; loss and reordering injected with
  `tc netem` on the veth.
- Real numbers: an SR-IOV VF of a ConnectX port (asked for first), or the
  second card's ports (ens2f*, currently down) if main agrees.

## Tests

Same matrix as RDMA (PUT/GET/GET_RANGE/DELETE with out-of-order replies,
token and version handshake, server death and reconnect, fallback to TCP),
plus transport ones: 1% loss + reordering (netem) with all data intact,
retransmission and window behaviour, many connections, frame recycling under
load (no UMEM leak). Benchmarks: veth and VF, against TCP and RDMA,
throughput and CPU-s/GiB per process.

## DPDK (second)

Cargo feature `dpdk` (off by default; needs DPDK libs at build time): the
same owx protocol and reliability layer over a DPDK port instead of an XSK
(mbufs instead of UMEM frames). Only on a dedicated port/VF bound to
vfio-pci (never the server's routed ports), with hugepages. Tests use
DPDK's `net_af_xdp` / `net_af_packet` PMDs on veth so they don't need a
NIC.

Plan (step 5):

- **One endpoint, two ports.** The endpoint's I/O thread (connections,
  handshake, timers, keepalive) moves behind a small `Port` trait: receive
  a burst (frames handed out by reference), build a frame in place and queue
  it, flush, and an fd to sleep on (if any). `Xsk` implements it as today;
  `DpdkPort` implements it with `rte_eth_rx_burst`/`tx_burst` through a C
  shim (those are inline functions, and the shim keeps DPDK's struct layouts
  out of Rust, as owfs-spdk does).
- **The port is not the kernel's.** A DPDK port has its own IPv4 address
  (`--dpdk-ip`), which the kernel doesn't know about. The endpoint answers ARP
  for it and resolves peers itself (one subnet, no gateway, in v1). The TCP
  handshake still goes over the kernel's network; the owx advert carries
  the DPDK address (`XdpEndpoint.ip`, non-zero), so clients need no change:
  an XSK or DPDK client reaches a DPDK server alike.
- **Polling.** DPDK has no receive fd. The I/O thread spins while busy, then
  for `idle_spin` (default 50 µs) after the last frame, then sleeps in ppoll
  on the command eventfd with a short timeout (`idle_sleep`, default 200 µs).
  Idle costs ~nothing; the first frame after idling waits up to
  `idle_sleep`. Dedicated cores (no sleeping) are an option for benchmarks.
- **EAL.** One per process, `--in-memory --file-prefix owfs-<pid>` (no
  clash with SPDK runs or other processes), `--no-pci` plus a vdev for tests
  and `--no-huge -m 256`, hugepages + a vfio-pci VF for real use (only with
  main's OK, like owfs-spdk's drive). Chunk server: `--dpdk-port DEVARGS
  --dpdk-ip A.B.C.D[:PORT]`.
- **Build.** DPDK as packaged on the dev server (SPDK's 26.03 under
  /var/lib/spdk/src) has no net drivers, so owfs-wire's build.rs takes
  `DPDK_PKG_CONFIG_PATH` (a DPDK build with bus/vdev, mempool/ring,
  net/af_packet; net/mlx5 when rdma-core headers exist). On the dev server
  that build lives in the rdma worktree's `target/dpdk`.
- **Tests** (root, `scripts/test-dpdk.sh`): one namespace with a veth pair;
  a DPDK chunk server on one end (`net_af_packet`, its own IP) and an XSK
  `ClientConn` on the other (the kernel ARPs, the DPDK endpoint answers),
  then DPDK client to DPDK server. Same PUT/GET/GET_RANGE/DELETE checks as
  the XSK tests.

## Steps

1. owx protocol + reliability layer as a pure, transport-independent state
   machine with unit tests (loss, reorder, duplicate, window) on any OS.
   Built: `owfs-wire/src/owx/` (`proto.rs` header, `conn.rs` the sans-IO
   `Conn`: frames in, frames out into the caller's buffer, messages, next
   deadline; `sim.rs` a seeded lossy/reordering link in virtual time for the
   tests). The XSK/UMEM code (step 2) goes in `src/xdp/`, Linux only.
2. AF_XDP socket + UMEM + XDP program (aya), veth tests.
   Built (feature `xdp`, off by default): `src/xdp/mod.rs` (UMEM, the four
   rings, need-wakeup), `prog.rs` (aya loader; native mode with generic
   fallback), `frame.rs` (eth/IPv4/UDP in place), `owx.bpf.c` (uapi headers
   only, compiled by `build.rs`). `sudo scripts/test-xdp.sh` (veth pair
   between namespaces owx-a/owx-b): steering (owx port to the socket,
   other UDP to the kernel), XSK frames to a kernel socket, and 40 owx
   messages each way up to 300 KB over real frames, native XDP on veth.
   First observation for step 4: no frame loss on veth, but a few spurious
   RTOs under bidirectional bulk load (acks queue behind ~100 data frames
   for longer than the 200 µs minimum RTO).
3. owfs-wire integration: advert (wire handshake extension: announced on
   the board first, it's a hot spot), client selection and fallback,
   chunk server `--xdp-listen`. **Built:**
   - Wire v4 carries an extension list after the RDMA advert; kind 1 is the
     owx endpoint (docs/on-disk-formats.md).
   - `xdp::endpoint`: one AF_XDP socket and every owx connection on it,
     driven by an I/O thread that sleeps in ppoll on the XSK and an eventfd,
     with timeouts down to the microsecond. CONNECT carries the RDMA connect
     private data, so a token digest or tenant capability works as on RDMA.
     A pure ACK goes out after 5 s of quiet as a keepalive. A connection ends
     after 2 s silent with frames in flight, or 30 s silent in all.
   - `xdp::server` runs the TCP server's `dispatch` on the same `Backend`.
   - `xdp::client` takes the next hop from `/proc/thread-self/net` and opens
     one endpoint per interface, alive while any connection uses it.
   - `WireClient` tries RDMA, then owx, then TCP, falling back as for RDMA
     and retrying after 30 s. owx is on by default in `xdp` builds unless
     `OWFS_XDP=off`; with data TLS on it needs `OWFS_TLS_RDMA=allow`.
   - The chunk server takes `--xdp-listen IFACE[:PORT]` (default port: the
     TCP port + 2000). Server and client both refuse loopback and any
     interface carrying the default route unless `--xdp-force` or
     `OWFS_XDP=force` is set; scripts never set either.
   - Known limits: IPv4 only; one XDP program per
     interface, so a client and a chunk server can't both use owx on the same
     interface (the client falls back to TCP); a response is copied into one
     buffer before it is fragmented.
4. Benchmarks on veth, then a VF with main's OK. **veth, done**
   (`scripts/bench-xdp.sh`, wirebench, memory backend, both ends on one
   host, 5 s runs):

   | MTU  | op            | TCP            | owx            | owx CPU-s/GiB (client / server) | TCP CPU-s/GiB |
   |------|---------------|----------------|----------------|------|------|
   | 1500 | PUT 1M qd32   | 0.68 GiB/s     | 0.46 GiB/s     | 2.45 / 1.92 | 0.48 / 2.06 |
   | 1500 | GET 1M qd32   | 7.96 GiB/s     | 0.46 GiB/s     | 1.96 / 2.40 | 0.32 / 0.72 |
   | 1500 | RANGE 4K qd64 | 188k IOPS      | 123k IOPS      | 5.24 / 5.63 | 5.88 / 6.69 |
   | 3498 | PUT 1M qd32   | 1.28 GiB/s     | 0.81 GiB/s     | 1.54 / 1.08 | 0.43 / 1.09 |
   | 3498 | GET 1M qd32   | 8.10 GiB/s     | 0.83 GiB/s     | 1.04 / 1.44 | 0.45 / 0.65 |
   | 3498 | RANGE 4K qd64 | 188k IOPS      | 175k IOPS      | 4.55 / 4.79 | 5.86 / 6.63 |

   veth says little about a NIC: it has no zero-copy and no XSK wakeup, so
   every owx frame goes through the kernel's generic XSK transmit (an skb,
   `veth_xmit`, the peer's XDP, a copy into its UMEM), about 3 µs of the
   sender's system time per frame (70–80% sys on the sending side), at most
   32 frames per `sendto`; TCP moves 64 KiB GSO segments. So bulk owx is
   capped per frame (doubling the MTU doubles it) and small requests already
   cost less CPU than TCP. Changes from this step: F-RTO (spurious
   timeouts: 6 timeouts, 5 spurious, 6 frames resent in a bidirectional
   run that used to resend whole windows), DATA handled straight from the
   UMEM frame, and the payload size follows the interface MTU (up to a UMEM
   frame). Multi-queue: an endpoint opens one AF_XDP socket per RX queue
   (all of them by default, `EndpointConfig::queues` to choose; count from
   ethtool channels), each with its share of the UMEM (frames split over
   the queues, at least 1024 each). One I/O thread drives them all; a
   connection sends on the queue its CONNECT arrived on (server) or on
   `id % queues` (client). Tested on a 4-queue veth pair, where queue i
   on one end delivers to queue i on the other: 16 connections spread over
   the queues, and the test fails when the server serves queue 0 only.
   Still open: a VF (zero-copy, real wire) for numbers that mean something,
   and an I/O thread per queue if one thread becomes the limit.
5. DPDK behind the feature. **Built** (feature `dpdk`, implies `xdp`):
   - `xdp::endpoint::Port`: the I/O thread drives ports through it. `Xsk` and
     the DPDK queue (`xdp::dpdk`) implement it. Ports without a wakeup fd
     are polled: spin `idle_spin` (50 µs) after the last activity, then
     sleep up to `idle_sleep` (200 µs) at a time, waking at once for
     commands.
   - `src/xdp/owx_dpdk.c`, the C shim (EAL init, port setup with RSS over
     the queue pairs, rx/tx burst, mbufs). It's linked statically from the
     DPDK build in `DPDK_PKG_CONFIG_PATH`, drivers as whole archives.
     owfs-spdk also links DPDK, so a binary can't have both.
   - The EAL starts once per process on a throwaway thread, so its CPU
     pinning doesn't hit the caller, with `--in-memory`, a per-process
     `--file-prefix`, `-l 0` and `--no-telemetry`.
   - ARP: an endpoint whose ports own their address answers requests for it
     and resolves peers (`Endpoint::connect_resolving`). The XSK endpoint
     leaves both to the kernel, as before.
   - `Server::bind_dpdk`; `xdp::client::use_endpoint` makes a process's owx
     connections use a DPDK endpoint. Chunk server: `--dpdk-device`,
     `--dpdk-ip IP[:PORT]`, `--dpdk-eal "ARGS"`.
   - `scripts/test-dpdk.sh`: one namespace with a veth pair. A DPDK chunk
     server runs as `net_af_packet0` on one end. It's reached first by an
     AF_XDP client (the kernel ARPs, the DPDK port answers), then by a DPDK
     client (`net_af_packet1`) that resolves it itself. Both do PUT, GET,
     GET_RANGE and DELETE, and a wrong token is rejected. No PCI, no
     hugepages.
   - The DPDK build on the dev server is 26.03 with bus/vdev, mempool/ring
     and net/af_packet, in `target/dpdk` of the rdma worktree. net/mlx5
     needs rdma-core headers (libibverbs-dev, waiting for an OK).
   - Not measured: af_packet goes through the kernel, so a veth benchmark
     says nothing about DPDK. Numbers wait for a VF with mlx5.
