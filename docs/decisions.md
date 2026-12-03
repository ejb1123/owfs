# Decisions

Newest last. Each entry: what, why, and what it costs.

### 2026-12-03 — Name it owfs, write it in Rust
WEKA is a trademark. Rust gives C-level control over memory and I/O without
the memory-safety bugs a storage system can't afford.

### 2026-12-03 — Raw devices, no local filesystem
Chunk servers and the metadata journal own whole block devices with their own
layout (superblock, slot table, data) and O_DIRECT. Same as WEKA: no ext4/XFS
journal underneath doubling writes or reordering them.
Cost: we own crash safety; recovery logic lives in `store.rs` and `journal.rs`.

### 2026-12-03 — Develop on macOS, test Linux features in a Lima VM
io_uring, NBD, FUSE and ublk need Linux. `scripts/vm.sh` runs everything in
a VM. Image files stand in for drives. Benchmarks there are relative only.

### 2026-12-03 — Store placement per stripe instead of computing it
Rendezvous hashing picks nodes at write time; the result goes into metadata.
Adding or losing nodes moves nothing implicitly; the manager rebalances on
purpose, with conditional updates.

### 2026-12-03 — Copy-on-write stripe versions
Every stripe write goes to a new version and is committed atomically in
metadata. Torn writes can't damage committed data, and snapshots/clones are
just extra references. Cost: whole-stripe rewrite on small writes (the WAL
hides it for synced writes; 4 KiB placement is the real fix).

### 2026-12-03 — Raft for metadata, one group for now
3 or 5 metadata servers, one log. Simple and correct first; sharding into many
groups (WEKA-style buckets) when scale needs it.

### 2026-12-03 — NBD first, ublk later
NBD is supported by QEMU directly and by the kernel everywhere, so Proxmox
works today. ublk is faster but newer.

### 2026-12-03 — Binary data protocol on the same port as HTTP
Shard I/O moved off HTTP/JSON to `OWD1` (pipelined, multiplexed). The first
4 bytes of a connection pick the protocol, so one port per chunk server.
HTTP stays for admin and debugging. RDMA can reuse the same message format.

### 2026-12-03 — Write-ahead log for volumes, 3 copies, ack at 2
Synced small writes append to a replicated log instead of rewriting stripes.
2-of-3 tolerates one slow or dead node without stalling the guest.

### 2026-12-03 — Token auth now, TLS later
A shared bearer token stops accidents and casual access. It does not encrypt.

### 2026-12-03 — Format versioning ext4-style
Each device superblock carries a major version plus `compat`, `ro_compat` and
`incompat` feature masks. Unknown incompat → refuse to open; unknown ro_compat
→ open read-only; unknown compat → ignore. Metadata carries a cluster feature
level in the replicated state; new op kinds are only proposed once every
metadata server supports the level. See [on-disk-formats.md](on-disk-formats.md).

### 2026-12-03 — Failure domains as labels on top of rendezvous placement
Rather than a CRUSH-style hierarchy, each node gets one free-form domain
label and candidates are reordered by "tier within domain". Deterministic,
changes nothing when every node is its own domain, and needs no new map.
Hierarchies (rack/host) can be expressed as labels like `rack1/host3` later.
Setting a domain is a new op, so it is gated on cluster feature level 2:
the first real use of the upgrade mechanism. Freshly formatted clusters start
at the highest level their binaries support.

### 2026-12-03 — ublk via libublk, bridged to tokio with eventfds
libublk (by the ublk driver's author) runs each queue on its own io_uring with
a local executor; the storage stack is tokio. Requests cross over a channel,
replies come back through a per-tag eventfd read on the queue's ring. No
cross-thread wakers, no polling timeouts. NBD stays for QEMU on hosts without
ublk and for remote clients. Front-end logic moved into a shared `Session`.
Building needs libclang (libublk's bindgen); the binary needs only `ublk_drv`.

### 2026-12-03 — Proposed: volumes become a log of erasure-coded segments
See [design-4k-placement.md](design-4k-placement.md). Every write is appended
as new 4 KiB blocks in fresh full-parity stripes, with a per-volume block map
owned by the lease holder, checkpointed into the log itself. Rejected:
updating parity in place (write hole, RMW reads) and keeping the WAL with
smarter destage (still ~99× amplification on large random workloads). Cost:
a cleaner, map memory on fragmented volumes. Phased so the chunk-store part
(per-4 KiB checksums, range reads) pays off on its own first.

### 2026-12-03 — Segment summaries live inside the segment
P2 puts each segment's LBA list in its first block(s), erasure coded with the
data, instead of in chunk-store headers as the design proposed, and stores
all k + m shards (empty ones as zero-length chunks). Simpler and robust
(completeness = any k shards; no store or wire changes) at the cost of one
extra block and a few tiny puts per small segment. Revisit when tuning small
synced writes on the NVMe server. Segment volumes are opt-in
(`--layout segments`) until the cleaner and manager repair exist.

### 2026-12-03 — RDMA: rdma-mummy-sys, discovery in the TCP handshake, no spin by default
The RDMA transport uses `rdma-mummy-sys` (runtime-loaded rdma-core) with
its own small safe layer rather than `sideway`'s, whose rdma_cm wrapper
can't carry private data or reject: the handshake lives in the private data.
The token travels as a SHA-256 digest (56 bytes of connect private data).
Chunk servers advertise their RDMA endpoint in the TCP handshake (wire v3)
and `/format` instead of the node table, so the metadata service is
untouched and a client always has TCP to fall back on. The completion
thread doesn't spin by default: spinning bought no throughput and up to
2.4× the client CPU per GiB; it does buy qd-1 latency, so it's a knob
(`OWFS_RDMA_SPIN=always`) for hosts that can dedicate a core. See
[design-rdma.md](design-rdma.md#as-built).

### 2026-12-03 — Pipelined segment log, sealed at the last durable segment
The segment writer keeps up to 16 segments in flight. Order is kept by
handing out positions in cut order and moving segments into the map only in
order, so "a flush returns when every earlier segment is durable" still
holds. Epochs may only be sealed at a durable boundary, so the writer drains
before opening a new epoch (once per 256 segments, or on failure) instead of
tracking holes. Takeover seals the previous writer's epoch immediately
rather than at its first write, because a dead writer's in-flight shards can
land after our replay. Rejected: one segment at a time (throughput = 1 /
segment latency), or acknowledging out of order with a hole list in
metadata (more metadata, harder replay).

### 2026-12-03 — Stripe write-back in background batches, committed in order
Batches of dirty stripes are written in the background; metadata commits
stay in order and in the foreground. Flush waits for every batch, so no
log record is appended while a batch is in flight and a batch's log mark
can't cover data it doesn't hold. On failure, no later batch commits.

### 2026-12-03 — Few async workers per daemon
A host runs a chunk server per drive, three metadata servers and a ublk
process per volume; a tokio worker per core in each made idle workers the
biggest CPU cost for small I/O. Defaults are now small (4) and set with
OWFS_THREADS.

### 2026-12-03 — RDMA completions on the tokio runtime by default
A per-device polling thread that sleeps on a shared completion channel
hands every completion to tokio: at qd 1 that cost more than TCP's
syscalls. Each connection now has its own completion channel watched with
`AsyncFd` on its runtime, and server requests are spawned from the
completion path. qd-1 latency beats TCP without a spinning core; the
polling thread stays for `OWFS_RDMA_SPIN` (µs or `always`).

### 2026-12-03 — ublk: user copy, not kernel zero-copy
ublk's zero-copy modes (`SUPPORT_ZERO_COPY`, `AUTO_BUF_REG`) lend the
request's pages to io_uring as fixed buffers without mapping them: fine for
a target that forwards I/O to a file or socket, useless for one that must
checksum and erasure-code the data in userspace and hand registered user
addresses to an RDMA NIC. User copy (`UBLK_F_USER_COPY`) keeps one kernel
copy but lets the daemon choose the destination, so the session's own
buffer receives write data and read results go straight out: one userspace
copy fewer each way (live seq read +16%, CPU per GiB −14%).

### 2026-12-03 — Tiering: copy, then release, by immutable unit
Cold data moves to S3 in units that never change once written: sealed
segment epochs, and groups of 256 stripes' versions (copy-on-write, so
versions are immutable too). A unit is first copied (metadata records the
object, SSD copy kept), then released: its node list becomes empty, so
repair, rebalance and scrub skip it with no change and its chunks become
orphans. Every step is a conditional metadata op, so the mover keeps no
state that matters and races with the cleaner, repair or a second mover
end in ESTALE, never in lost data. Objects hold decoded data only (no
parity: the object store is the redundancy) plus a per-block CRC index.
Rejected: tiering individual 4 KiB blocks or stripes (millions of tiny
objects), and per-read metadata updates for heat (a Raft op per read).
Heat comes from chunk servers instead (a drained in-memory map per
process), and the mover's own state file only records when it first saw
each unit, so a lost or moved mover tiers later, never earlier. Clients
read S3 directly with local credentials (never stored in metadata).

### 2026-12-03 — Backups: content-addressed 4 MiB chunks, self-contained manifests
A push stores each non-zero 4 MiB chunk once under its SHA-256 and writes
a manifest listing every chunk, so any manifest restores alone (no chain
to replay), deleting a backup is deleting one manifest, and dedup works
across pushes and volumes for free. Incrementals skip reading chunks that
metadata proves unchanged (stripe versions, block-map locations), only if
the parent's snapshot is still the same one (creation time recorded).
Reads go through the volume session, so backups work for both layouts and
need no cluster level. Rejected: shipping raw chunk-server shards (ties
the backup to the layout and node set: useless for DR into another cluster).
