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

### 2026-12-03 — Metrics: our own tiny crate, sharded atomics
`owfs-metrics` (std only) instead of the `prometheus`/`metrics` crates: no
dependencies for `owfs-blockio`/`owfs-wire`, `const fn` statics, and a hot
path that's one or two relaxed `fetch_add`s on a per-thread, cache-line
padded shard (8 shards), so cores don't bounce one line per I/O. Log2
histogram buckets (index = bit length) need no search or float math.
Collectors run at scrape time for anything computed (Raft state, capacity).
Per-instance registries keep in-process test clusters apart; process-wide
library metrics go to `global()`.

### 2026-12-03 — Cluster events live in the replicated metadata
The event log is an `Op::Event` in the Raft log, kept as a bounded ring
(10 000) in the state machine and snapshot, rather than a separate store:
it survives failover and restarts for free and every reader sees the same
sequence numbers. Gated by `LEVEL_EVENTS`. Node state changes and level
raises are recorded by the metadata service itself (so any caller, manager
or fsck, produces them); rebuild start/done comes from the manager's
degraded-stripe count, so it needs no hooks in the repair code.

### 2026-12-03 — The web UI is one embedded page on the manager
The manager already polls the whole cluster, so it serves the UI and a
small JSON API from its periodic status sample; the page is plain HTML/JS
compiled in with `include_str!` (no build step, no CDN, works offline).
### 2026-12-03 — Drain by copying under the write lease; fsck never rewrites metadata
Retiring a drive by marking it Out rebuilds its shards from parity and runs
degraded meanwhile. Draining instead copies everything off while the node
still serves reads, so protection never drops. Data a writer may still be
appending to (a volume's newest segment epoch, its write-ahead log) is moved
under the volume's write lease, using the cooperative handover live
migration already has, rather than teaching every writer to roll over.
Removed node ids are never reused (`node_floor`), so nothing keyed by id can
confuse a new drive with an old one.

The offline fsck repairs only what needs no metadata change (rebuild in
place, delete orphans): rewriting a Raft log offline, consistently on every
replica, is how a checker destroys a cluster. Lost data is marked online,
through the normal commit path, by `owfsctl fsck mark-lost`. Orphans are
judged against the union of every replica's state at its commit hint and at
its log end plus the ops in every log tail, so a lagging commit hint can
never make committed data look like garbage.
### 2026-12-03 — POSIX permission checks in the client library, not metadata
`owfs-posix` checks modes, ACLs and the chown/chmod/sticky rules; the
metadata service trusts authenticated clients (like an NFS server with
AUTH_SYS). One implementation serves FUSE (where the kernel checks too) and
the gateways. Cost: a client holding the cluster token can bypass them;
tenancy's scoped tokens and root squash limit that.

### 2026-12-03 — Locks and sessions as leader soft state with a grace period
No Raft op per lock. A new leader starts empty and gives clients one lease
TTL to reclaim (NFSv4-style); open references work the same way and decide
whether an unlink orphans an open file. Cost: a client partitioned longer
than the TTL loses its locks (its next lock call there fails with EIO).

### 2026-12-03 — Readdir cookies are name hashes
63-bit FNV-1a of the name, computed, not stored: stable while a directory
changes (NFS/SMB need that), no format change. Cost: each page sorts the
directory by hash (fine up to ~10^5 entries; huge directories wait for
metashard's directory splitting).
### 2026-12-03 — Protocol gateways: native NFS and S3, Samba for SMB
See [design-gateways.md](design-gateways.md). NFS v3 and v4.1/4.2 are our
own Rust server (hand-written ONC RPC/XDR): NFS is inode-handle based like
owfs, v3 is small, and the v4.1 subset Linux needs (sessions, open/lock
state, no delegations or pNFS) is bounded. nfs-ganesha was rejected: its
FSAL API isn't packaged, is version-locked, and puts a second cache in front
of owfs. S3 is our code on the `s3s` crate (SigV4, XML, routing), mapping
buckets to directories and objects to files so all protocols share one
namespace. SMB is Samba with our VFS module `vfs_owfs` over a C ABI
(`libowfs_gw`), like vfs_ceph does with libcephfs: a native SMB server
(auth, signing, leases, AD, Windows ACLs) is years of work. Cost: Samba's
VFS ABI is tied to one Samba build, so the module is built inside a Samba
source tree; `samba/vfs_owfs.c` is a separate GPLv3 module (Samba's
licence; it links only Samba and libowfs_gw's C ABI), the rest of owfs
stays LGPL-3.0-only. All three sit on a dependency-free `owfs-vfs` trait that
posixfs's `owfs-posix` is adapted to; an in-memory `MemFs` backs the tests.
Packaging follows the licences: the owfs deb ships owfs-nfsd, owfs-s3d and
libowfs_gw (LGPL); vfs_owfs is never in it and is built per site against
the Samba it will load into. The gateway units are disabled by default and
listen on 127.0.0.1 until the admin opens them up.
### 2026-12-03 — Inode numbers carry their filesystem
`ino = fs << 40 | local`. Filesystem 0 is the existing namespace, unchanged.
Anything holding an inode or chunk id knows its filesystem (and tenant)
without a lookup: chunk servers can check a tenant's capability per request,
metashard routes by (fs, bucket), quota accounting needs no per-inode field.
Cost: 16 M filesystems of 1 T inodes each, and moving data between
filesystems is a copy (rename/clone across them is EXDEV).

### 2026-12-03 — Quotas count provisioned bytes, not physical
A volume's size counts against the filesystem and tenant quota when it's
created or grown (EDQUOT then), not as blocks get written. The metadata state
machine knows provisioned size exactly at allocation, so enforcement is
deterministic on every replica, and a guest never sees a quota failure in the
middle of a write. Physical use (stripes referenced, incl. snapshots) is
reported. Cost: thin provisioning can't overcommit a quota.

### 2026-12-03 — Tenant tokens in metadata, cluster token stays admin
Tenant credentials are replicated state (only a SHA-256 of a full-entropy
secret), so revocation is one committed op and every metadata server can
verify them. The existing cluster token is the cluster-admin principal, so
existing deployments behave as before. Foreign inodes answer ENOENT, not
EACCES, so tenants can't probe each other's namespaces.
### 2026-12-03 — Erasure-coding layout per file, chosen at create time
The inode already stored a layout; the data path ignored it. Now it is the
source of truth for every reader, writer and repairer (`Client::for_inode`,
cheap per-layout clones sharing node table and connections), set once at
create and inherited by clones. Re-striping in place was rejected: a copy
is simpler and cheaper to get right. Non-default layouts need a cluster
feature level although metadata servers replay them fine, because older
*clients* would decode a 16+2 file as 4+2. Limits stay WEKA's (3..=16 data,
2..=4 parity); width beyond the nodes not out is refused at create.
### 2026-12-03 — Data reduction in the segment log, map as the only reference count
Compression, zero-block elimination and dedup happen where a cut becomes a
segment (in the log writer's per-segment task, in parallel), so the write
path, ordering and replay rules are unchanged. Units are aligned groups of
up to 16 blocks, byte-packed after the plain slots and kept only when they
save ≥ 1/8. Dedup references are ordinary map entries rebuilt from v2
summaries; liveness stays "some map points here", so snapshots, clones,
rollback and the cleaner need no reference counts. The dedup index is a
per-volume, bounded, lossy cache whose hits are checked against the map;
cross-volume dedup is out (it needs global reference counting; clones
already share templates). BLAKE3-128, not xxh3: guest users must not be
able to craft collisions. See docs/design-reduce.md.

### 2026-12-03 — Integrity tags in the segment summary
Per-block CRC32C of the logical data goes in the (erasure-coded) summary,
apart from the data, to catch lost and misdirected writes (WEKA research
notes). Written from `LEVEL_REDUCE` on for all segment volumes; verified by
the read path (readpath).

### 2026-12-03 — Reader caching with grants revoked on first write (W7)
Clients keep file data cached (also after close, like NFS delegations)
while they hold a grant from the leader; the first write elsewhere revokes
it through a long poll. Chosen over shorter TTLs or always-revalidate
because repeated reads then cost nothing, and correctness doesn't depend on
clocks. Cost: a writer waits for every reader's revoke, up to one lease TTL
(10 s) if a reader is unreachable; write grants wait out the grace period
after a leader change.
### 2026-12-03 — Kernel TLS for the data path
The data protocol writes frames with non-blocking vectored writes from
whichever task has them (FrameSink); a userspace TLS stream can't be written
that way without reworking the hot path, and adds a copy. The handshake runs
in rustls, read one TLS record at a time so no application byte is consumed,
then the traffic keys go to the socket (`TCP_ULP tls`) and the code keeps a
plain `TcpStream`. Servers send no session tickets (kTLS readers can't take
post-handshake records). kTLS can't rekey through rustls, so a TLS data
connection is retired after 2^23 records (AES-GCM's limit is 2^24.5) or an
hour. HTTP clients use rustls in userspace. Linux-only by design.

### 2026-12-03 — Encryption at rest: XTS with a physical tweak
Length-preserving XTS-AES-256 per 4 KiB block keeps every format (shards,
slots, GET_RANGE, CRCs) unchanged. The tweak is where the block is stored
(owner inode, stripe, version, block), not its logical address: repair,
rebalance and scrub move ciphertext without keys, rewrites never reuse a
tweak (no equality leak over time), and the cleaner, which runs in the key
holder's session, re-encrypts what it moves, which is also how old key
generations go away. Stripe versions carry the key generation in their low
byte, so no per-stripe metadata is added. Integrity tags (CRC of plaintext)
stored in plaintext metadata are masked with a per-place PRF, since a bare
CRC would confirm guesses of block contents.
### 2026-12-03 — CSI bookkeeping in the namespace, no new metadata ops
The CSI controller must remember attachments (single-node volumes stay on
one node: owfs' write lease is handed over cooperatively, so it can't be
the fence), a global snapshot-name index and volumes deleted while
snapshots or clones still need them. Instead of new `Op`s (a feature level,
a format change), these are files and directories under `/.csi`; "create
if absent, with a payload" is a directory renamed onto the target, which
POSIX rename makes atomic (ENOTEMPTY if already populated). Raft
replicates it like any other namespace change, and the controller stays
stateless.

### 2026-12-03 — CSI device servers run as host systemd units
An `owfs-ublk` server killed with the plugin's container would leave its
ublk device without a server, which can wedge udev and `sync` on the host.
The node plugin installs its own `owfs-ublk`/`owfs-nbd` under
/var/lib/owfs-csi and starts each server with `systemd-run` in the host's
namespaces (`hostPID`, `nsenter -t 1`), so plugin restarts and upgrades
never touch mapped volumes. The image is built on Debian bookworm so the
copied binaries run on any newer host glibc.
### 2026-12-03 — Placement weighted by free space, not just hashed
New stripes and segment epochs rank nodes by weighted rendezvous (weight =
quantized free fraction x a load factor for nodes with far more writes in
flight). Rejected: picking the k+m emptiest nodes outright (herds every
writer onto the same nodes and loses rendezvous' spread and rebuild
parallelism); a background-only rebalancer (fills full nodes first, then
moves data, doubling the writes). Quantizing free space keeps placement
identical to plain rendezvous on an even cluster.

### 2026-12-03 — Layout limits widened to 1..=16 data, 1..=4 parity
For two-server clusters (resil's small-cluster task) no server may hold
more than `parity` shards of a stripe, so k <= m: 1+1 (mirroring) and 2+2
are the natural layouts and WEKA's 3+2 minimum excludes them. Reed-Solomon
handles k, m >= 1. This changes what `Create` accepts at LEVEL_FILE_LAYOUT
(8), done before any cluster was raised to 8. A parity of 1 has no
redundancy left after one failure; owfsctl documents the range, the
choice stays the operator's.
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

### 2026-12-03 — Repair: most-lost first, bounded parallelism, optional pacing
The manager repairs groups (stripes, sealed epochs) in order of shards lost,
so the window in which one more failure loses data closes first (WEKA does
the same). `repair_parallel` (4) groups at once and `segment_window` (8)
segments per epoch keep several drives busy without a thundering herd;
`--rebuild-mib-s` caps rebuild writes for clusters where client latency
matters more than rebuild time. Default unlimited until measurements show
clients suffer. An epoch's lost shards are rebuilt together (one read of
each segment for all of them), from k survivors, never from down nodes.

### 2026-12-03 — Small clusters: a witness for metadata, a per-domain cap for epochs
Two servers can't keep a Raft majority alone; the third voter is a full
metadata replica on a small box (no new "witness" role in the code: same
binary, tiny device). Rejected for now: a data-less voter type, leader
preference. New segment epochs never put more than max(m, ceil(width /
usable domains)) shards in one domain; when that leaves fewer than width
nodes the epoch is degraded (filled by repair) rather than concentrated,
because the manager never moves a newest epoch and a skewed one stays one
server failure from unavailable. Availability first: if the cap can't meet
the write quorum, the old unconstrained choice is used.

### 2026-12-03 — Segment replay ends only where a segment can't have been acknowledged
Segments are acknowledged at k+1 shards, so "fewer than k shards readable"
doesn't mean "never written". Replay of an open epoch stops at a segment
only when more than k+m-quorum of its positions answer "no such chunk"
(it can't have reached the quorum); an unreadable segment that may have
been acknowledged blocks replay instead: the volume opens, reads fail and
retry, takeovers are refused, and it recovers when the holders return. To
keep that from blocking readers after ordinary failed writes, a segment
write below the quorum deletes the shards that did land. Rejected: a
metadata op per acknowledgement (one Raft op per flush, against the
design); serving the older version (silent corruption); refusing to open
(nobody would retry). Remaining ambiguity: a writer that dies mid-segment
with holders down before cleanup blocks readers until those nodes return
(or are repaired), which is the honest answer.

### 2026-12-03 — Hedged and row-wise degraded reads
A slow shard is dodged the way a dead one is: rebuild the same rows from
the other shards, decode only those rows, first answer wins. Hedging starts
after max(2 ms, 4 × the moving mean shard-read latency), so a uniformly
busy cluster doesn't hedge. Degraded reads use range reads of the needed
rows only, not whole shards. Next (W2): a hard bound on hedge volume and a
per-node slow signal.

### 2026-12-03 — W1: verify every read against tags kept apart from the data
Tags live in the segment summary (reduce's format), so a block and its tag
sit on different drives. The client checks every block it returns; a
mismatch is treated as a bad shard: rebuild without it (then with each
other shard excluded too), and only return data that matches. Repair
(writer only): one identified bad shard is rewritten in place with
reduce's `repair_shard`, which fixes every reference (snapshots, clones,
dedup) and refuses unless every tag of the re-encoded segment checks out.
Not for epochs being cleaned or gone (an orphan shard would come back).
With two bad shards, or when the shard repair refuses, the block is
rewritten through the normal write path, conditional on nothing newer
being pending for it. Readers count and log only. Tags load lazily per
segment (no checkpoint change); old v1 segments without tags are served
unverified.

### 2026-12-03 — Passive readers: at most 5 s past their last successful refresh
A non-writer session refreshes about once a second; if refreshes fail it
used to keep serving its old view forever, silently. Now it serves it for
at most READER_STALE_MAX = 5 s after its last successful refresh (counted
from when that refresh *started*: its view holds what was acknowledged
before then; a refresh slowed by load must not stretch the window), then
fails reads (EIO) until a refresh works. Writers are exempt (they are the
source of truth), as are snapshots (immutable). Rejected: blocking reads
until a refresh succeeds (hangs VMs on a metadata outage).

### 2026-12-03 — Segment cleaner: concurrent relocation, frees behind checkpoints, space-driven pacing
The v1 cleaner ran inside the lease tick with the cache locked
exclusively, one epoch per 3.3 s tick (~15 MiB/s of log at 3+2 / 64 KiB),
so sustained random writes outran it and guest I/O stalled during every
pass. It now runs as its own task, holding the cache lock shared and only
per batch. Relocation is made safe against concurrent writes by a check at
insertion (map still points at the copy read, nothing newer pending, cut or
zeroed) instead of by excluding writers; relocated blocks get segments of
their own, so log order still puts later guest writes after them.
Rejected: skipping the checkpoint before `EpochFree` (looked safe for data
blocks since replay ends at the newest copy, but TRIM holes exist only in
the map: replaying from an older checkpoint past a freed hole segment
resurrects the data under it). Frees wait for a checkpoint instead, and
checkpoints are paced by map size, not by segment count. Pacing reads
cluster free space from the chunk servers, not a per-volume budget: space
is shared, and the cleaner should cost nothing while there's plenty.
Victim choice is LFS cost-benefit; age is measured in epochs (a log
position), not wall time, so it needs no new metadata.

### 2026-12-03 — SPDK: a C shim, static whole-archive linking, a feature on the chunk server
The SPDK backend (K2) is crate `owfs-spdk` behind feature `spdk`, plugged
into the existing `IoEngine` as one more `IoQueue` through a new
`IoEngine::start_queue`; the chunk store and everything above are
unchanged. Bindings are a small C shim compiled against SPDK's headers, so
Rust never mirrors SPDK's option structs (their layouts change between
releases): rejected hand-written `#[repr(C)]` copies (silent breakage on an
SPDK upgrade) and bindgen (libclang on every build host, a huge generated
surface for ~15 calls). SPDK/DPDK are linked statically as whole archives
because their transports and drivers register from constructors (dynamic
linking would need nightly's `as-needed` modifier or an rpath to a build
tree). Tests run on NVMe/TCP to a malloc bdev with `--no-huge`: the same
`spdk_nvme_*` code as PCIe, no PCI device, no hugepages, no root.

### 2026-12-03 — ublk: the server never stops its own device
STOP_DEV (and DEL_DEV) wait for every in-flight request of the device to be
answered. If the process that serves the device issues the stop and then
exits or is killed while it waits, its open /dev/ublkcN keeps the kernel from
aborting those requests, and nothing answers them either: the device wedges
in the kernel (D state in `ublk_stop_dev` → `blk_mq_freeze_queue_wait`) and
takes udev and every `sync()` on the host with it, until a reboot. So, as
in ublksrv (`ublk del` stops from the CLI process): `owfs-ublk unmap` issues
the stop from its own process and waits for the server to write back and
exit; on SIGTERM the server starts a helper process (`owfs-ublk stop-dev N`)
and keeps serving until its queues abort; nobody SIGKILLs a server; a tag
never drops a request it holds. Test: `scripts/stress-ublk-unmap.sh`.

### 2026-12-04 — CI: pinned toolchain, curated clippy allows, fmt report-only
GitHub Actions and `nix flake check` gate on clippy `-D warnings`, which
is only stable if the compiler is: `rust-toolchain.toml` pins 1.100.1 for
everyone (rustup, CI, the flake). Lints that are style preferences in this
code base (type_complexity, manual_is_multiple_of, unnecessary_cast needed
for macOS's u16 mode_t, ...) are allowed in one file,
`scripts/ci/clippy-allow.txt`, read by both CI paths. A
`[workspace.lints]` table would have meant editing all 25 crates' manifests
while 22 agents work on them. Findings that could hide bugs were fixed
(never_loop, if_same_then_else, ...). rustfmt is report-only by the user's
decision: the tree was never formatted (3,314 hunks), and a reformat would
conflict with every open branch.

### 2026-12-04 — No .deb from Nix; release .debs on Debian 12, static on Alpine
A Nix-built binary links against /nix/store glibc; patching the interpreter
still leaves symbol versions newer than Debian 12's glibc 2.36. The release
workflow builds the `.deb`s in `debian:bookworm` (oldest target: Proxmox
VE 8) and static binaries natively on Alpine (musl with kernel headers;
Ubuntu's musl-tools lacks them for the rdma-core shim). Static binaries
can't dlopen rdma-core, so they're TCP-only. The `.deb`s are the RDMA build.

### 2026-12-03 — Latency stages: fixed histograms, not tracing spans
Per-request timing uses `owfs_core::lat`: a fixed enum of stages, each a
lock-free log-linear histogram (8 sub-buckets per power of two, exact count
and sum), switched on at run time by a file the process checks once a
second. Tracing spans would need a subscriber in every daemon, allocate per
span and cost far more than a 4k request's few microseconds of budget; a
relaxed load per hook when off is free. Counters only grow, so cross-process
breakdowns are snapshot diffs (written to /run/owfs/latency) and the shared
cluster can be timed without restarts. Means add up along a request's path
at qd 1; percentiles are within a bucket (≤ 12.5%).

### 2026-12-03 — Sharded metadata: buckets inside filesystems, Raft per group, 2PC through the root
A filesystem is the default unit of placement (one group holds it, so
quotas and renames stay local), and a large one splits into 4096 buckets
by the low 12 bits of the inode number, so filesystem 0's existing,
sequential inodes needed no renumbering. Groups replicate with Raft, not
journals in EC storage (WEKA's model): Raft terms give takeover fencing for
free, and metadata rate isn't the bottleneck. The routing table lives in the
root group, with an `EWRONGGROUP` redirect instead of a pure hash ring, so
moves are explicit and atomic. Cross-group ops use two-phase commit with
the root as coordinator and presumed abort; directory moves in a split
filesystem are serialized there so the cycle check (an ancestor walk across
groups) can't race. Costs: every metadata server is a root member (learner
at least) so it can host groups; cross-group ops take about 3 Raft commits;
bucket placement is manual for now.

### 2026-12-03 — Raft membership: single-server changes, not joint consensus
One voter added or removed per change, new servers as learners first, the
configuration in effect as soon as it's in the log (Raft thesis §4.1, with
the fix of committing an entry of the leader's term first). Simpler than
joint consensus and enough for operator-driven changes. Members have stable
ids; the `--peer` list is only the bootstrap configuration.

### 2026-12-03 — Wire client: circuit breaker trips on timeouts only
A dead host (no RST) made every request to it wait a full timeout (W4: reads
20 s each, synced writes up to 80 s). Per-node breaker in `WireClient`: one
timeout opens it, then requests fail at once for 1 s doubling to 10 s, with
one probe per back-off. Only timeouts count. A refused or reset connection is
already fast, and counting it would keep a restarted server out for up to
10 s after it came back; tests and rolling restarts rely on that not
happening. The cost: a node that comes back from a blackhole can be skipped
for up to one back-off (≤ 10 s); its shards are read degraded meanwhile.
Reads get a shorter timeout (3 s) than writes (10 s), because a reader can
fall back to other shards. A put may legitimately wait behind a group commit
on a loaded drive.

### 2026-12-04 — Cleaner frees victims a checkpoint already covers; writes paced by a budget
At 85% fill, freeing behind a checkpoint per batch cost as much space as
cleaning won back: a randomly overwritten map is ~40 B per 4k block
(20–50 MB per dump) and victims are ~87% live. A victim older than the
latest checkpoint's epoch needs no new one: that map holds its holes,
replay starts after it, and its live blocks were relocated and checked
empty. Those are freed every cleaner step; newer victims wait for a
checkpoint until their net gain covers two dumps. Guest writes near full
are metered by a per-poll budget (free above 5% + two checkpoints) rather
than an open/closed gate with hysteresis: the band starved writes for
seconds, then released them in bursts. Free space is the fullest node's:
every epoch puts a shard on each of its nodes. Rejected: re-emitting a
victim's still-valid holes into the log so any victim can be freed without
a checkpoint (needs summary reads of every victim segment, even empty
ones; the age-first victim order makes it unnecessary in practice).

### 2026-12-04 — Placement by L3 domain; polling modes stay opt-in
Small-I/O CPU is dominated by tokio-worker hops, not the I/O driver (qd1
read: 60 of 72 owfs µs). Confining each chunk server to one CCD (its
workers and I/O driver share an L3) cut CPU per 4k read by up to a third and
raised IOPS by half at qd64, so placement is expressed by cache domain:
`OWFS_CPUS=l3:<n>` (resolved from sysfs, wrapping), not hand-written
cpulists that differ per machine. It stays off by default: the right split
depends on how many CPUs the clients need (on ublk, squeezing 8 ublk servers
onto 3 CCDs cost a third of the write throughput). The spin budget and
SQPOLL also stay off: spin moves CPU onto the driver without removing any
(+10–20% per I/O for −4 µs), so it belongs on a dedicated polling core;
SQPOLL's kernel threads compete with the workers on a 32-CPU box (−30%).
On an IOPOLL ring a flush runs synchronously (fdatasync on the driver
thread): such rings reject non-polled ops, and a second ring only for
flushes would add a wait path for one op per group commit.

### 2026-12-04 — owfs-ublk keeps 4 workers; many-volume hosts set OWFS_THREADS
Each owfs-ublk process (one per volume) runs its own tokio runtime. With 8
volumes on 32 CPUs, 1 worker per process instead of 4 cut client CPU per I/O
by 18–40% (4k to 1 MiB) and raised 1 MiB read throughput 15%, because a busy
worker batches what idle workers pay for in sleeps and wakeups. A lone volume
needs the 4 (1 worker: 85k instead of 133k 4k reads, 2.0 instead of 4.6 GiB/s),
so the default stays and the count is a per-host setting (`OWFS_THREADS`)
until one client runtime serves every volume on a host (fewer, busier threads
without the single-volume cap). Client RDMA completion spinning and a
dedicated completion thread were both worse than handling completions on the
worker, so `OWFS_RDMA_SPIN` stays off for clients.

### 2026-12-04 — `owfs-ublk host` stays opt-in; per-core runtimes, per-device clients
One process serving every volume on a host was meant to keep round 2's
single-worker CPU savings without capping a lone volume. A shared
multi-thread runtime doesn't: work stealing across all volumes made it
slower than a process per volume. Per-core single-threaded runtimes do
better (10–15% less client CPU at qd1, 14–29% more for a lone volume's
reads) but lose 10–20% of 4k read IOPS at qd16 with 8 volumes and 40% of a
lone volume's large writes (one segment writer per volume runs on one
core). Requests stay on their queue's core and spill only when it has 8
more in flight than the next: spilling on any difference (or round robin)
cost 25% with many volumes; never spilling capped a lone volume to one
core, since one submitting CPU means one ublk queue. Clients are per
device by default: sharing them cost 9–10%. So the daemon is opt-in
(`owfs-ublk host`, `OWFS_UBLK_HOST_CORES`), `map` without it is unchanged,
and the next steps are segment builds off the async thread (seglog write
side) and a hedge budget for reads. (2026-12-05: builds off the async
thread measured no gain in volbench; plain builds stay inline, see that
entry.)

### 2026-12-04 — Segment writes return at quorum plus a grace period (reduce)
failbench showed a 4k FUA write on a segment volume waiting 10.1 s when one
chunk server went silent: `put_segment` joined all `k + m` shard puts, so
with the write quorum (`k + 1`) already durable it still sat out the
straggler's put timeout. Now, once the quorum is in, the rest get
`max(2 × time to quorum, 5 ms)`, then the write returns and the remaining
puts keep running in the background. Only a put that fails, or is still out
500 ms after the write started, gets its node avoided and the epoch closed
(as a failed put always did); one that lands later takes its node off the
avoid list. Returning early and blaming the node are separate on purpose: a
first version treated every put missing the grace as failed, and under the
full test suite's load (debug build) that closed epochs for healthy nodes
(`rebuild_shard_never_stops_short` found its segments split over two
epochs). The 500 ms bound keeps what queues up for a silent node to half a
second of writes. The durability promise doesn't change; a segment was
already acknowledged at `k + 1` when the other puts failed. Grace floor 5 ms
rather than the proposed 1 ms, as a margin (1 ms was not measured); a late
put now costs nothing more than running in the background. Result:
longest request 10.1 s → 0.06 s on phase2 f55270a; on 262c4bd the straggler
wait is gone too but a second stall (the cleaner's chunk deletes against the
silent node, under the session cache lock) still holds one request ~9 s.
Cost: FUA qd1 about 3% (p50 +8 µs).

### 2026-12-04 — Unreadable is never "the end of the epoch"
Anything that walks an epoch's segments stops only where it certainly
ends: replay and repair/rebalance's `rebuild_shard` at a segment that
certainly wasn't written (drain copies `1..=last` from the seal, 2124366):
more than k+m−quorum holders answer "no such chunk". A segment that
merely can't be read right now (errors, timeouts, a failing drive,
holders down) is an error: replay blocks; repair and drain keep the old
placement and report the epoch stuck. Taking the first unreadable
segment as the end, then switching placements and deleting sources, is
how the D1 eject under load lost an epoch's last segment. Rejected: an
explicit per-epoch segment count in metadata (open epochs grow without a
metadata op per segment, by design).

### 2026-12-03 — Stripe volumes: write-ahead-log group commit, appends outside the cache lock
A FUA write or flush on a stripe volume used to append its own log record
while holding the volume's cache exclusively: one round trip per durable
write, and every other request stalled behind it. Now `flush_begin` (under
the lock) takes everything pending into one append, `WalJob::run` puts it
without the lock, and `flush_end` records it; flushes arriving meanwhile
wait for it and then share the next append. Writes carry tickets, so a FUA
write waits only until its own ticket is durable (a committed batch or a
completed append). An append starts only with no write-back batch in
flight (so it never claims writes that only a batch holds); batches cut
while it runs mark the log only up to the last *completed* record, which
keeps the replay rule intact (records after the mark are newer than the
stripes). A cancelled append retires its epoch like a failed one. Stripe
writes by the lease holder take the cache lock alone, not the lease mutex.
Rejected: one append per write in parallel (records must stay contiguous
for replay; parallel puts of separate records already happen within one
append), and a background flusher thread (adds a hop to every FUA ack).

### 2026-12-04 — The writer leaves a degraded epoch as soon as the node takes writes
Avoiding a failed node for 15 s keeps an outage from burning epochs, but
it also kept the log degraded for 15 s after a quick restart (chaos 1d:
degraded epochs are one failure from loss until repaired). The writer
now probes avoided nodes while degraded (write+delete of an epoch-0
chunk, at most once per 2 s per volume, nodes avoided ≥ 2 s) and
readmits those that take the write. A read probe was rejected: a failing
drive can still read, and readmitting it would cost an epoch per probe.

### 2026-12-04 — Repair fills holes; a newest epoch only when idle and under the write lease
Repair used to rebuild only epochs with a shard on an Out node. A shard a
node missed while briefly down (the writer acknowledges at k + 1) and the
empty positions of degraded epochs were never rebuilt, so one outage plus
two later failures lost data (chaos 1d). Now every pass reads the chunk
servers' inventories and rebuilds, in place, the segments missing from up
nodes, and fills empty/Out positions of every epoch. A volume's newest
epoch is special: its writer keeps its own node list, so changing the
placement under it leaves every later segment short of the new position,
a hole nothing shows. So the newest epoch is touched only after it stayed
the newest for `newest_idle` (20 s), under the volume's write lease
(`owfs-manager-repair`; a writer holding it means later), and a move
switches only if the next segment doesn't decode even with every original
shard. Moves never delete past what they rebuilt; an epoch ends only
where a segment certainly wasn't written (readpath's rule), never at a
merely unreadable one. Rejected: repairing the newest epoch while a
writer appends (unsafe), and a new manager-started epoch to fence the
writer (needs the writer's cooperation: @reduce's call).
Later the same day: the idle wait is skipped when the newest epoch has
fewer live positions than the write quorum (k + 1). No writer can append
to it then (its next write fails the quorum and rolls), so the wait only
kept it exposed: 2-lost for 20 s at m = 2 after two nodes died at once.
On a busy lease repair now waits (up to one renewal + HANDOVER_HOLD) for
the handover it asked for, rather than leaving an unclaimed hold behind.

### 2026-12-04 — Hedged reads are budgeted, and only a node slower than its peers is read around
Hedging a read that is merely queued adds k shard reads to the queue it
waits in: at 512 reads outstanding, poll saw IOPS fall 45%. So hedges are
capped at 5% of primary shard reads (token bucket, burst 32), and a node
is avoided up front only when its own mean latency is 4x its peers'
median (at least 1 ms), with 1 in 16 reads still probing it. A uniform
slowdown (load) never qualifies. Rejected: a fixed hedge delay (it either
fires under load or misses real stragglers) and per-read random hedging.

Revised (same day, measured on 8 ublk volumes over RDMA): the budget is
counted in shard reads, not hedges (a hedge costs k of them), so hedges
add at most 5% to the shard reads. "Slower than its peers" is judged per
100 ms window and must hold for two windows in a row: a per-sample moving
mean followed microsecond bursts, so under load some node always looked
4x slow and reads around it (k - 1 extra shard reads each) added 15%.
Reads around a confirmed slow node stay outside the budget, because it
serves about 1 read in k + m, more than any small budget covers.

### 2026-12-04 — W1 tags: per-volume cache (`OWFS_TAG_CACHE_MB`) now; tags in the block map later
A read needs its segment's tags. Cached tags (64 MiB per volume by
default, about 16 GiB of 4 KiB blocks) cost nothing. A miss loads the
summary with one extra read issued alongside the data read. Tags in the
block map (about 0.1% of data in client RAM, no extra I/O) is the
WEKA-like end state. Main's decision: a later, level-gated option, design
note only.

### 2026-12-04 — A read waits out a brief loss of shards; lost data fails at once
"Too few shards readable" on a read is usually transient: nodes
restarting, a request timeout, an open circuit breaker on a loaded host.
`SegVolume::read` retries it with backoff (100 ms doubling to 2 s) for up
to 15 s, longer than the wire's request timeout plus the breaker's
longest back-off. W1's "every shard read, no rebuild matches the tag" is
a different error (data lost), never retried. Rejected: retrying inside
every shard read (multiplies the wait by the fan-out) and failing fast
(a slow CI runner failed reads of data that was all there).

### 2026-12-05 — The deb is `owfs-storage`, not `owfs`
Ubuntu/Debian ship an unrelated `owfs` (the 1-Wire file system, 3.x). Its
higher version made unattended-upgrade replace our `owfs` 0.1 on the dev
server: our units and binaries vanished and 1-Wire daemons (one listening
on 0.0.0.0) came in. The package is now `owfs-storage` with unversioned
`Conflicts`/`Replaces: owfs`; a versioned relation could be met by apt
"upgrading" to the 1-Wire package, and the 1-Wire `owfs` is only a
metapackage, so nothing a 1-Wire user needs is blocked. Unit, binary and
path names stay `owfs-*`. Cost: the one upgrade from the old name runs the
old prerm, which stops every owfs service; `owfs-storage`'s postinst starts
the enabled units again on that transition only.



## 2026-12-04 Cleaner deletes run outside the volume lock

Deleting freed epochs' chunks talks to every node that held them, so a
silent node makes it last a request timeout per batch. Nothing in it needs
the volume: it needs a data client, the inode and the list of (epoch, last
segment, nodes). So the list is taken under the lock (`take_purge`) and
deleted outside it (`Purge::run`). If the task is aborted mid-run (session
close, lease lost), the rest of that list stays as orphans for scrub, as
failed deletes always have. Freed epochs are never readable again and epoch
numbers are never reused, so a late delete can't hit live data.

### 2026-12-05 — Segment builds: small ones inline, reduced big ones on the blocking pool, plain ones inline (reduce)
The log writer built a segment inline on its async task when reduce was
off and on the blocking pool when it was on. Two asks: build small segments
inline (reduce's FUA qd1 +40 µs, design-reduce.md) and build full segments
off the async thread (poll, from `owfs-ublk host`, where a lone volume's
1 MiB writes fell 2.2 → 1.3 GiB/s on per-core runtimes).
Measured with volbench on the server (segments, 5 nodes 3+2; 2026-12-05):
- With lz4, building cuts under 64 KiB inline: 4k FUA qd1 **+10%** with one
  client worker (2542/2574 → 2805/2828 IOPS) and **+11%** with one per core
  (3107/3167 → 3471/3507), p50 −25 µs, client CPU per I/O −7%; FUA qd32
  +9% with one worker, equal with one per core; 512k writes unchanged.
- Without reduce, offloading full segments to the blocking pool **cost
  12%** of 512k write throughput with one client worker (801/796 → 707/694
  MiB/s, p50 35 → 113 µs: the handoff per segment) and was noise with one
  per core. One client worker was nowhere near busy there (about 15% of a
  core), so EC + CRC wasn't the limit, and nothing showed that offloading
  would win back host mode's loss.
So: a reduced cut goes to the blocking pool from 64 KiB up; a plain cut
stays inline unless `OWFS_SEG_BUILD_OFFLOAD_KB` is set (an A/B knob for
host mode, where the runtime's core also serves ublk queues; volbench
can't reproduce that). No format or wire change.
Host mode A/B (poll, 2026-12-05, per-core `owfs-ublk host`): offloading
full segments changed nothing (lone volume 1 MiB writes ≈1.5 GiB/s on and
off; 8 volumes 4k randwrite within noise), so the knob stays unset there
too.

## 2026-12-05 No separate hot/cold guest streams in the cleaner (for now)

Measured (benchmarks.md, "Skewed overwrites"): with 90% of overwrites on
10% of the volume, the current cleaner already reaches 4.4–4.8× its uniform
throughput, and the cleaner's own amplification is 1.5 (70% full) and 3.4
(85%) on top of 3+2. The two pieces that make LFS work on skewed loads are
in place: cost-benefit victim choice, and relocated blocks in cleaner-only
segments (cold data is never mixed back with hot guest writes). A further
split of guest writes by block temperature would need per-block heat state
and a second open epoch per writer, for at most 3.4 → ~2 at 85% full.
Revisit if real workloads sit above 80% with skew.

### 2026-12-05 — Daemons keep glibc's allocator, untuned (widestripe; perf to confirm)
Open since the EC measurements (2026-12-03): tune glibc with `mallopt`, or
make mimalloc the daemons' global allocator. Measured end to end
(benchmarks.md "Daemon allocator"): glibc tuning gains nothing measurable;
mimalloc gains 3–7% on some read paths but costs 68% of 4k random-write
IOPS on 16+2 segment volumes (and 2–3% on segment 4k reads). Neither is
worth a dependency or a per-daemon setting, so the daemons stay on glibc
defaults; volbench keeps its `MIMALLOC=1` switch for A/B work. Revisit if
a profile shows allocator time on a hot path (readpath saw glibc arena-lock
waits in the client before its batching fix in `read_slots_with`), or if a
newer mimalloc doesn't regress the wide write case.

### 2026-12-05 — Future wrappers are plain futures, not async fns (poll)
An `async fn wrapper(f: F)` that awaits `f` stores `f` twice (rustc keeps
the argument's slot after moving it into a local), so nested wrappers grow
the request future geometrically: `lat::timed` took a ublk read's future to
45 KB, copied at every box and spawn (~10% of owfs-ublk CPU). Wrappers on
hot paths (timing, admission, metrics) are written as small `Future`
structs that hold `f` once; ublk's test caps the boxed request future at
16 KB so a regression shows up as a test failure, not a profile.

### 2026-12-05 — License: MIT OR Apache-2.0 (was LGPL-3.0-only)
The project owner relicensed owfs from LGPL-3.0-only to dual MIT OR
Apache-2.0, the usual choice for Rust projects: as permissive as MIT for
users, with Apache-2.0's explicit patent grant available (this is a
patent-heavy field). There were no outside contributors at the time (no pull
requests or forks), so no other permission was needed; copies already
distributed under LGPL-3.0 keep that license. Dependencies stay permissive or
MPL-2.0 (`deny.toml` no longer allows LGPL; `r-efi` is used under its MIT /
Apache-2.0 option). The Samba VFS module (`samba/vfs_owfs.c`) stays GPL-3.0+
like Samba, and stays out of the owfs packages.
