# Design: a faster file client than FUSE

Status: **proposed** (posixfs, 2026-12-03). Companion to
[design-posixfs.md](design-posixfs.md) §5. Question: after tuning FUSE, what
comes next for file I/O: a kernel module (like WEKA's `wekafs`), virtiofs, or
FUSE with newer kernel features?

## Where FUSE's cost is

Every FUSE request is two context switches and two copies through
`/dev/fuse` (kernel → daemon → kernel). For metadata that's ~5–10 µs on top
of our own metadata round trip (~100 µs over HTTP today), so FUSE is not
the bottleneck there. For data it matters:

| path | per 4 KiB read | per 1 MiB read |
|---|---|---|
| FUSE, cached pages (`keep_cache`) | page cache hit, no daemon | page cache |
| FUSE, uncached | 2 switches + 2 copies + our client | same, amortized over 256 pages |
| kernel client | 0 switches, 1 copy (network → page) | DMA into pages (RDMA) |

So small random uncached I/O and high-bandwidth streaming are where a
kernel client wins. Everything else is dominated by the metadata and
network round trips that every option shares.

## Options

### 1. FUSE, tuned (round 4, doing it)

Concurrency (already: requests run on tokio), writeback cache, `max_pages`
256 (1 MiB requests), readdirplus, `keep_cache` with close-to-open
validation by the change counter, parallel dirops, and several `/dev/fuse`
reader threads (`FUSE_DEV_IOC_CLONE`). Expected: within ~1.5× of the
kernel's cost for large I/O, metadata limited by the metadata service.

Missing in fuser 0.15 (the crate we use): ABI 7.32+ features, notably
**passthrough** (7.40, Linux 6.9) and the `FUSE_LK_FLOCK` flag. Moving to
fuser 0.16+ or a small in-tree FUSE protocol layer gets them.

### 2. FUSE passthrough + local cache

Passthrough lets the kernel do read/write on a backing file directly, with
no daemon round trip. owfs data isn't in a local file, so it only applies
to a **local read cache**: a file cached in full on a local NVMe (e.g. by a
read-mostly policy, or `owfs pin`) is opened in passthrough mode; writes or
a change-counter mismatch drop it back to normal FUSE. That's WEKA's
"local cache" behaviour for hot read-mostly data (models, containers,
datasets). Worth doing after round 3, when files are on segment logs and
the client can fetch whole files efficiently.

### 3. FUSE over io_uring (Linux 6.14+)

`FUSE_IO_URING` replaces `/dev/fuse` reads/writes with per-CPU io_uring
queues: no syscall per request, CPU-local handling. Fits our io_uring-based
data path and needs no kernel module. When fuser (or our own layer)
supports it this is the cheapest big step for small-I/O latency. The server
runs Linux 7.0, so it's available there.

### 4. virtiofs (for VMs)

virtiofs is FUSE over virtio between a guest and a host daemon, with an
optional DAX window that maps host page cache into the guest. For Proxmox
guests that want a shared filesystem, running `owfs-posix` behind a
vhost-user-fs daemon (like `virtiofsd`, which is Rust) gives each VM a
mount without a network client in the guest. It's a packaging job on top
of the same library, not a new client. Good second step for Proxmox.

### 5. A kernel module (`owfsfs.ko`)

What WEKA does. Costs:

- A kernel implementation of the client: metadata RPC (HTTP/JSON today;
  needs a binary protocol), the data protocol (TCP and RDMA verbs), erasure
  decoding, segment-log reads, page cache integration, locks, sessions.
  Roughly the size of the Rust client again, in C (or Rust-for-Linux, which
  still lacks most of the VFS bindings needed).
- An out-of-tree module that must follow kernel API changes, signed for
  Secure Boot, and a crash in it takes the host down.

Gain over options 1+3: remaining copy and switch costs for uncached I/O,
and direct RDMA into page cache pages. Real, but only visible once the
rest (metadata service, network) is near line rate.

## Recommendation

1. Finish FUSE tuning (round 4) and measure: fio sequential and 4 KiB
   random, small-file create/stat/unlink rates, untar, compile.
2. Move to a FUSE layer with ABI ≥ 7.40: io_uring transport and
   passthrough. Measure again.
3. virtiofs packaging for Proxmox guests.
4. A kernel module only if 1–3 leave a measured gap that matters for a
   real workload (e.g. 4 KiB random reads from many threads), and with a
   binary metadata protocol in place first. Design it then, against the
   numbers.

Each step keeps `owfs-posix` as the single implementation of filesystem
semantics; only the transport between the kernel and it changes.
