# Architecture

```
 QEMU / Proxmox ──NBD──▶ owfs-nbd ─┐
 /dev/ublkbN ──io_uring──▶ owfs-ublk ┤
 apps ──FUSE──▶ owfs-fuse ─────────┼─▶ owfs-client ──OWD1 (binary)──▶ owfs-chunkserver × N ──▶ raw NVMe
                                   │        │                                (one per drive)
                                   │        └──HTTP/JSON──▶ owfs-meta × 3 (Raft) ──▶ raw journal device
 owfs-manager (health, repair, rebalance, scrub) ───────────┘
```

The data protocol runs over TCP or, when both ends have an RDMA device, over
RDMA (RoCE v2): chunk servers advertise an RDMA endpoint and clients move
their shard I/O there, falling back to TCP ([design-rdma.md](design-rdma.md)).

## Components

| Process | Role |
|---|---|
| `owfs-chunkserver` | Owns one raw block device. Stores shards ("chunks") in fixed slots. Speaks `OWD1` for data and HTTP for admin on the same port. |
| `owfs-meta` | The namespace: inodes, directories, stripe maps, snapshots, node registry, write-ahead-log epochs. A deterministic state machine replicated with Raft, journaled on a raw device. |
| `owfs-manager` | Background healer: marks nodes up/down/out, rebuilds missing shards, rebalances, scrubs checksums, collects orphans. |
| `owfs-nbd` | NBD server: each volume is a file in the namespace. Holds a cluster write lease per volume. |
| `owfs-ublk` | Maps a volume to `/dev/ublkbN` through the kernel's ublk driver (io_uring between kernel and owfs). |
| `owfs-fuse` | POSIX mount (Linux). |
| `owfsctl` | CLI for volumes, snapshots, clones, nodes, health. |
| `owfs-fsck` | Offline consistency check of metadata journals and chunk stores (cluster stopped); `--repair` rebuilds in place and deletes orphans. |

## Data model

- A file is a sequence of **stripes**. A stripe is `k` data shards plus `m`
  parity shards (Reed-Solomon), one per chunk server.
- Every write to a stripe creates a new **version** (copy-on-write). Shards are
  stored under `ChunkId{inode, stripe, version, index}`.
- Metadata maps `stripe -> (owner inode, version)` and keeps a refcounted
  table of physical stripe versions `(owner, stripe, version) -> nodes`.
  Snapshots and clones share entries; a version is freed when its last
  reference goes.
- Placement is chosen at write time with rendezvous hashing over up nodes,
  then **stored** in metadata, so moving data never needs rehashing.
- **Failure domains.** Each node may carry a domain label (server, rack).
  Candidates are reordered so each domain's best node comes first, then each
  domain's second-best, and so on: a stripe lands in as many domains as
  possible. A stripe survives losing a whole domain when no domain holds more
  than `parity` of its shards, so 4+2 needs at least 3 domains for that.
  Unlabelled nodes are their own domain (drive-level on a single server).

## Write path

1. Client buffers writes in the stripe cache (dirty stripes).
2. Flush (or eviction) encodes each dirty stripe and writes all shards to new
   versions on the chosen nodes, in parallel.
3. `CommitStripes` in metadata atomically points the stripes at the new
   versions. Only now is the write visible. Old versions are freed after.

A crash before step 3 leaves orphan shards (scrub removes them); old data is
untouched.

### Volumes: write-ahead log

Synced small writes (NBD FLUSH/FUA) take a fast path: the dirty bytes are
appended as one record to a per-volume log on 3 chunk servers, acknowledged
once 2 have it durable. Stripes are written back later; the commit records
`wal: (epoch, seq)` applied, atomically. After a writer crash the next writer
replays the log; readers overlay unapplied records. A partially failed append
retires the epoch so stale records can never be replayed over newer data.

## Read path

Small pieces (up to a quarter stripe) are read with `GET_RANGE`: only the
4 KiB blocks of the data shards that hold them, each checked against the CRC
stored with it. Everything else reads the data shards of each needed stripe
(parallel, up to 16 stripes in flight). If any are missing or fail their CRC,
read parity and reconstruct.

## Chunk store

v3 (new devices): each chunk is a header block (one CRC per 4 KiB block)
plus its data, in extents allocated at 4 KiB granularity, indexed by an
append-only, self-checksummed log that compacts into a second region. v2
(fixed slots, one CRC per chunk) devices still work.

## Metadata

- Ops are proposed to the Raft leader, written to its journal, replicated,
  applied once committed on a majority. IDs (inode numbers, node ids) are
  allocated at apply time so every replica agrees.
- Reads are served by the leader only after it has applied an entry of its
  own term and heard from a majority within the lease window.
- The journal has two regions; compaction writes a snapshot into the inactive
  region and flips an atomic pointer.
- Clients take a list of metadata URLs and follow `421 ENOTLEADER` redirects.
- Membership changes go through the log (`ConfChange`, one voter at a time;
  new servers join as learners and get promoted once caught up).
- **Sharding** ([design-metashard.md](design-metashard.md)): one process
  hosts replicas of several Raft groups. The root group (0) holds the
  routing table and cluster-global state, and coordinates cross-group
  transactions. A filesystem lives in one group unless split into buckets
  (`ino & 0xFFF`); `MetaClient` routes each request to the group owning its
  key. Ops spanning groups (rename, mkdir in a split filesystem, ...) run as
  two-phase commits with locks in the replicated state.

## Healing

Repair puts a rebuilt shard in the domain holding the fewest of that stripe's
shards. Rebalance first moves shards out of over-full domains (at most
`ceil(width / domains)` per domain), then evens out load without making any
stripe's spread worse. This is what turns a second and third server into real
protection for data written before they existed.

**Draining** (`owfsctl node drain`): a draining node keeps serving reads but
gets no new data; the manager's drain pass copies its shards elsewhere
(conditional placement updates, newest segment epochs and write-ahead logs
under the volume's write lease), then `owfsctl node remove` unregisters it.
Protection never drops, unlike `node out`, which rebuilds from parity.

The manager loops: health pass (heartbeats → up/down, down too long → out),
repair pass (rebuild shards on out/missing nodes via reconstruct, then a
conditional `UpdatePlacement` that fails with ESTALE if the stripe changed),
rebalance pass, scrub pass (verify CRCs, find missing shards, collect orphans
not referenced by metadata or a live write-ahead log).

## Leases

A volume has one writer at a time. Leases live in the metadata leader's
memory with a 10 s TTL. A new leader waits one TTL before granting (unless the
cluster never had an earlier leader). Handover is cooperative: the holder
writes back and releases when another client asks (live migration).

## Segment-log volumes (opt-in)

`owfsctl volume create --layout segments` makes a volume a log of
erasure-coded segments of new 4 KiB blocks (`owfs-client::seglog`): no
read-modify-write, a per-volume block map owned by the write-lease holder,
checkpointed into the log. Readers replay the log. No snapshots, clones,
shrink, cleaner or manager repair yet. Design:
[design-4k-placement.md](design-4k-placement.md).

## Volume front ends

`owfs-nbd` and `owfs-ublk` share `owfs-volume::session::Session`: the stripe
cache, write-ahead log, write lease, refresh for non-writers, write-back on
close. Front ends only translate requests.

`owfs-ublk` runs one thread per ublk queue (libublk's io_uring loop, one task
per tag). Each request goes to a tokio runtime that owns the session; the
reply is signalled on a per-tag eventfd that the tag's task reads through the
queue's own io_uring, so neither side blocks on or polls the other.
