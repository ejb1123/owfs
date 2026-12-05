# Design: 4 KiB redirect-on-write placement

Status: **P1 implemented**; **P2 steps 4–5 implemented** (segment writer,
epochs, block map, read path, checkpoints + replay; opt-in per volume with
`--layout segments`); P2 steps 6–9 and P3 proposed. Roadmap items #7 and #7a.
See "As built (P2 steps 4–5)" at the end for where the code differs from
this design.

## Summary

Volumes stop being arrays of fixed stripes that get rewritten in place
(copy-on-write per stripe). Instead every write, of any size, is appended to
the volume's **segment log**: new 4 KiB blocks are packed into fresh
erasure-coded stripes ("segments"), parity is computed only over new data,
and a per-volume **block map** records where each logical block now lives.
Old copies become garbage that a cleaner reclaims. That is what WEKA
describes as 4K-granular redirect-on-write: no read-modify-write, no parity
update in place, and every small write costs `1 + m` block writes.

It lands in three phases. Each ships on its own and is useful by itself:

| Phase | What | Fixes |
|---|---|---|
| **P1** | Chunk store v3: 4 KiB extent allocator, per-4 KiB checksums, range reads | 16× read amplification on 4 KiB reads; 64 KiB slot waste on small chunks; slot-table RAM |
| **P2** | Volume segment log: segments in epochs, block map + checkpoints, cleaner, snapshots/clones on the map | random-write amplification (~96× → ~3–5×); replaces the replicated WAL and destage |
| **P3** | Files (FUSE) on the same layer; metadata sharding for epoch tables | one data path for everything; scale |

## Why: what a 4 KiB write costs today

Layout 4+2, 64 KiB chunks, so one stripe holds 256 KiB of data.

A synced random 4 KiB write to a volume:

1. WAL append: the 4 KiB goes to 3 chunk servers (2 must ack). **12 KiB written.**
2. Later, write-back (destage) of that stripe: read the 256 KiB stripe
   (4 × 64 KiB) if not cached, write a new version: 6 × 64 KiB = **384 KiB written.**

When a volume is much larger than the write-back buffer, most stripes have
one dirty block when they're written back, so a 4 KiB write turns into
~396 KiB of device writes: **~99× write amplification**, plus a 256 KiB read.
A random 4 KiB read fetches whole 64 KiB chunks: **16× read amplification**.

`docs/benchmarks.md` shows the result: random 4 KiB I/O is the same speed
through NBD, ublk and QEMU (≈6.4k read IOPS, ≈860 write IOPS in the VM),
while large I/O doubles with ublk. The transport isn't the limit; the layout is.

## Goals

- A 4 KiB write costs `1 + m` 4 KiB device writes in the common case (no read).
- A 4 KiB read costs one 4 KiB device read (no read-modify-anything).
- Full-stripe parity always: never update parity in place, so no RAID write hole.
- Every block checksummed individually (end-to-end: client computes, server
  verifies on write, client verifies on read).
- Synced small writes at least as fast as today's WAL (it's the same number of
  device writes) and the WAL goes away.
- Snapshots, linked clones, live migration and self-healing keep working.
- Metadata (Raft) work does **not** grow with the number of writes: no Raft
  operation per fsync.

Non-goals for now: deduplication, compression (the block map makes both
possible later), files on the new layout (P3).

## P1: chunk store v3

The chunk store keeps its job: immutable chunks addressed by `ChunkId`,
written once, read, deleted. What changes is how space and integrity work.

**Extents instead of slots.** Chunks are variable length in 4 KiB blocks
(1 block up to a configured maximum, default 1 MiB). Space is allocated from
an in-RAM free-extent tree, rebuilt at open from the index. Small chunks (a
1-block segment shard) take 4 KiB plus a header, not a 64 KiB slot.

**Index.** An append-only index log on the device (same crash rules as the
metadata journal: records with CRC + sequence, torn tail discarded) records
`put(id, extent, header crc)` and `delete(id)`. Periodically compacted into a
checkpoint. RAM per chunk: ~48 bytes, so with 1 MiB chunks about 1/20000 of
capacity instead of today's ~1/1024 with 64 KiB slots.

**Chunk header (first 4 KiB block of the extent):**

```
magic "OWC3" | version | ChunkId (inode, stripe/segment, version, index)
nblocks u32 | flags | per-block CRC32C [nblocks] | header crc
```

Room for 1000 blocks' CRCs in one 4 KiB header block; bigger chunks use a
second header block. Segment shards also carry the logical block address of
each data block there (P2).

**Range reads.** Wire protocol v2 adds `GET_RANGE(id, first_block, count)`.
The server reads just those blocks, verifies them against the header CRCs,
and returns data plus CRCs so the client checks again end to end. Clients use
it only when the handshake negotiated v2 (the version negotiation already
exists). Degraded reads fetch the same block range from the other shards and
reconstruct only that row.

**Format.** v3 is a new major version of the chunk store (`SB_VERSION = 3`).
v2 stores stay readable by the v3 binary (both code paths kept until P2
ships). Migrating a drive uses tooling that already exists: `owfsctl node out`
(manager rebuilds its data elsewhere), reformat, `owfsctl node add`
(rebalance fills it). No in-place converter.

P1 helps the current stripe layout immediately: 4 KiB reads stop reading
64 KiB, WAL records stop occupying 64 KiB slots.

## P2: the volume segment log

### Pieces

```
logical block (LBA, 4 KiB) ──block map──▶ (epoch, segment, slot)
epoch   = run of segments sharing one node set (k+m nodes), recorded in metadata
segment = one erasure-coded stripe of new blocks, any fullness, immutable
slot    = block position within the segment
```

**Segment.** Up to `k × B` blocks (`B` = blocks per data shard, e.g. 256 for
1 MiB shards, so 4 MiB of data for 4+2). Blocks fill row by row: slot `s` is
in data shard `s mod k`, row `s / k`. A partial segment (a flush with few
blocks) is a short stripe: shard length is the number of rows used. One
block → shard 0 holds 1 block, shards 1..k-1 are empty (not stored, treated
as zeros), parity shards hold 1 block. **Cost: 1 + m block writes**, same as
the 3-copy WAL today, at half the space. Row-wise filling also means `n`
blocks need about `n/k + m·n/k` block writes once `n ≥ k`: a 64 KiB synced
write costs 96 KiB, not the WAL's 192 KiB.

Each data shard's header lists the LBA of every block it holds; with the
segment's sequence number that is the **segment summary** used for replay.

**Epoch.** A volume's writer opens an epoch by choosing `k+m` nodes
(rendezvous over up nodes, spread over failure domains) and recording it in
metadata (`Op::EpochStart{ino, epoch, nodes}`, like today's `WalStart`). Up
to N segments (e.g. 256, so ≤1 GiB) go into the epoch, then a new one starts
with a new node set, which spreads a volume across the cluster. Metadata cost:
one Raft op per GiB written, not per write. The epoch table is small: a 1 TB
volume at 1 GiB epochs is ~1000 entries.

**Block map.** Held in the writer's memory as an extent map
(`lba_start → {len, epoch, segment, first_slot}`), adjacent entries merged.
Sequential writes produce one extent per segment; random writes produce one
per block until the cleaner re-sorts them (below). Memory is ~48 bytes per
extent.

### Write path

1. Writes land in the session's open segment buffer (overwriting a block
   still in the buffer just replaces it).
2. The segment is sealed when it's full, on flush/FUA, or after a short
   timer (e.g. 2 ms of idleness with blocks pending, to batch concurrent
   synced writes the way WEKA batches).
3. Sealing: compute parity over the rows used, write all non-empty shards in
   parallel to the epoch's nodes. Shards are new chunks (ids include epoch
   and segment), so a crash can only leave garbage, never damage.
4. When every shard is durable, update the map (old locations become dead,
   see the cleaner below) and acknowledge the flush. Acknowledgement is in
   segment order: a flush returns only when all earlier segments are durable
   too, so replay can stop at the first incomplete segment.

**Failure during a segment write.** The data is still in memory. Close the
epoch, open a new one that avoids the failed node, and rewrite the segment
there. Same as how the WAL retires an epoch today, with no partial-quorum
states to reason about.

### Read path

LBA → extent → (epoch nodes, shard `slot mod k`, block offset) →
`GET_RANGE` of exactly the needed blocks. Contiguous blocks in one shard come
back in one request. Blocks never written read as zeros without I/O. Degraded:
fetch the same rows from k other shards and decode just those rows.

### Persistence of the map: checkpoints + replay

The map is rebuilt from segment summaries, so it needs persisting only to
bound replay time.

- **Checkpoint** = the extent list serialized into blocks and written as
  ordinary segments flagged "map" in the current epoch, followed by a
  metadata op `Op::MapCheckpoint{ino, at: (epoch, segment), root}` where
  `root` locates the checkpoint segments. Taken every N GiB written or T
  seconds, and on lease handover and close.
- **Replay** (new writer, reader, crash recovery): load the checkpoint, then
  read summaries of every segment after `at`, in order, stopping at the first
  missing or incomplete segment (anything after it was never acknowledged).
  Segment locations come from the epoch table.
- v1 writes full checkpoints (size proportional to the map). An incremental
  copy-on-write B-tree comes later if large fragmented volumes make full
  checkpoints too heavy.

This replaces the `wal` field, `WalStart` and the applied marker: the segment
log *is* the write-ahead log, and there is no destage.

### Cleaner (garbage collection)

Overwritten blocks are dead but still occupy their segments. Per epoch the
writer tracks live blocks (from the map) and a **dead list** (blocks that died,
with the log position when they died, used for snapshots below). The cleaner:

1. Picks victim epochs by cost-benefit (`(1 - live) × age / (1 + live)`, as
   in LFS), most profitable first.
2. Reads their live blocks (range reads), **sorted by LBA**, and appends them
   as new segments. This is how fragmentation gets repaired: random writes
   become sequential extents again as data is cleaned.
3. Updates the map, then records `Op::EpochFree{ino, epoch}` and deletes the
   victim's chunks.

Cleaning costs writes; at 80% space use the expected extra is ~2–3× of the
data rewritten. Total amplification for random 4 KiB writes: `(k+m)/k` for
the write plus cleaning, **~3–5×** instead of ~99×. The cleaner runs in the
writer's session (it owns the map), throttled to leave headroom, faster when
free space runs low.

### Snapshots and clones

Positions in the log are totally ordered `(epoch, segment)`.

- **Snapshot** at position P: take a checkpoint at P and pin it
  (`Op::Snapshot` records the checkpoint root). Reading the snapshot =
  loading that map.
- A block is still needed if any snapshot was taken between the block's
  birth (when written) and its death (when overwritten), the same rule as
  ZFS's birth-time deadlists. The cleaner keeps such blocks.
- **Deleting a snapshot** frees blocks whose [birth, death) contained only
  that snapshot; that's a scan of the dead lists of epochs in that range.
- **Linked clone**: the clone's map starts empty and falls back to the
  parent snapshot's map for unwritten blocks. The parent snapshot can't be
  deleted while clones reference it (as today). Clone writes go to the
  clone's own segment log.
- Rollback: the current map becomes a copy of the snapshot's; blocks written
  after it die.

### Self-healing

The manager works per epoch instead of per stripe: an epoch with a shard on
an out node is rebuilt by reconstructing that shard of each of its segments
onto a new node (range reads of whole shards), then
`Op::UpdateEpochPlacement{ino, epoch, old, new}` (conditional, like
`UpdatePlacement` today). Scrub verifies per-block CRCs on the chunk servers
and treats chunks of live epochs as referenced. Rebalance moves whole epochs.
Failure-domain spreading is chosen per epoch.

### Concurrency and leases

Exactly one writer per volume holds the lease (unchanged). Only the writer
mutates the map, runs the cleaner and writes checkpoints. Readers on other
hosts (a migration target before it writes) replay forward from the latest
checkpoint. On handover the writer seals, checkpoints and releases; the new
writer loads that checkpoint, so replay is short.

### Migration from today's layout

Volumes get a `layout` kind: `Stripes` (today) or `Segments`. New volumes
use segments once the cluster feature level is 3 (P2's ops are new, so they
are gated like failure domains were). Existing volumes keep working on
stripes; `owfsctl volume convert` copies a volume into the new layout (or
Proxmox's "move disk" does it at the VM level).

## Expected results

| Operation (4+2) | Today | After P1 | After P2 |
|---|---|---|---|
| 4 KiB random read | 64 KiB read | **4 KiB** | 4 KiB |
| 4 KiB synced write | 12 KiB now + ~384 KiB at write-back (+256 KiB read) | same | **12 KiB** (+ cleaning) |
| 64 KiB synced write | 192 KiB now + write-back | same | **96 KiB** |
| Random-write amplification, large volume | ~99× | ~99× | **~3–5×** |
| Space held by small synced writes | 3 × 64 KiB slots per record | 3 × 4 KiB | 1.5× data |
| Raft ops per fsync | 0 (WAL) / 1 per write-back | same | 0; 1 per GiB written |

Targets to check on the NVMe server (P2): random 4 KiB write IOPS within 2×
of random read IOPS; synced 4 KiB latency bounded by one round trip plus one
NVMe write.

## Risks and open questions

- **Map memory on huge random volumes.** A 1 TB volume written fully at
  random has ~256M extents (~12 GB) until the cleaner re-sorts it. Plan: the
  cleaner prioritizes fragmented ranges; later, page the map from the on-disk
  B-tree. Watch real VM workloads first.
- **Cleaner vs foreground I/O.** Needs throttling and free-space reserves.
  Running out of space with everything live but fragmented must still work:
  reserve a few epochs for the cleaner.
- **Replay time** after a crash is bounded by data written since the last
  checkpoint (tune N / T).
- **Correctness surface.** Map replay, cleaner and snapshot liveness are the
  classic places for log-structured systems to lose data. Plan: a model
  (reference implementation over an in-memory map) and a randomized
  crash-and-replay test that checks every acknowledged write against it, plus
  a "fsck" that recomputes liveness from all maps.
- **Read locality** after random writes until cleaned. Sequential readers of
  freshly randomized data see 4 KiB extents. The cleaner fixes this over time.
- **Batching timer** trades latency for throughput on synced writes. Start
  with "seal immediately on flush" and measure.

## Implementation order

P1 (each step a commit with tests):
1. Chunk store v3 format: extent allocator, index log, header with per-block
   CRCs; v2 kept readable; `--inspect` shows both.
2. `GET_RANGE` in the wire protocol (v2), server-side verify, client end-to-end check.
3. Client reads through range reads (stripes as today): measure 4 KiB reads.

P2:
4. Segment writer + epoch ops (`EpochStart`, gated on level 3), in-memory map,
   read path. Volumes with `layout = Segments`.
5. Checkpoints + replay; crash tests against a model.
6. Cleaner (cost-benefit, LBA-sorted rewrite).
7. Snapshots, rollback, clones on maps.
8. Manager: per-epoch repair/rebalance/scrub.
9. `owfsctl volume convert`; benchmarks; switch the default for new volumes.

P3 is designed after P2 is measured on real hardware.

## As built (P2 steps 4–5, 2026-12-03)

Implemented in `crates/owfs-client/src/seglog.rs`, metadata ops `SegInit`,
`EpochStart`, `MapCheckpoint` (cluster feature level 3), wired into
`owfs-volume::session` so NBD and ublk serve segment volumes. Differences
from the design above, and why:

- **Summary in the segment, not in chunk headers.** The LBA list sits in
  the segment's first slot(s), inside the erasure-coded data, so it survives
  any `m` lost shards without changing the chunk store or wire protocol.
  Cost: one extra block per segment (a 1-block synced write stores 2 data
  blocks + m parity blocks instead of 1 + m).
- **Every shard stored, empty ones as zero-length chunks.** Completeness is
  then just "≥ k shards present", even when shard 0 is lost. Cost: up to
  k − 2 extra small puts for tiny segments. Fix later by recording which
  shards a segment has (e.g. in chunk-store header metadata).
- **Segments written one at a time.** Ordering ("ack only when earlier
  segments are durable") is trivially true; no pipelining yet, so a writer
  has at most one segment in flight.
- **Checkpoints are full map dumps** (as the design's v1 said), taken on
  handover/close and every 64 segments during idle write-back.
- **Writers always open a new epoch.** A segment counts as written once
  `k + 1` shards are durable (all `k + m` when every node is up). Once the
  quorum is in, the remaining shards get a grace period (twice the time to
  quorum, at least 5 ms) instead of the 10 s put timeout, then the write
  returns and they keep running in the background. One that fails, or is
  still out after 500 ms, counts as a failed shard (node avoided, epoch
  closed); if it lands later, the node is usable again at once. A shard
  failure above that quorum closes the epoch; below it, the segment is
  retried in a new epoch that avoids the failed nodes (backoff, ≤ 4
  attempts). With fewer than `k + m` usable nodes the writer opens a
  **degraded epoch** (`NO_NODE` in the missing positions) and leaves it as
  soon as a full node set is usable again; repair fills it once sealed. With
  fewer than `k + 1` usable nodes writes fail without opening epochs.
  (Found on real hardware: retrying failed nodes at once burned 850 epochs,
  i.e. Raft ops, in seconds while chunk servers were starting.)
- **Snapshots and rollback (v1).** A snapshot pins a map checkpoint
  (`SegSnapshot`, `SegLog.snapshots`). The map lives in the writer, so
  `Volumes::snapshot` becomes the writer for a moment: it takes the write
  lease (a running writer hands over within a tick, exactly as for live
  migration; a VM's writes pause a few seconds), checkpoints, pins, and
  releases. Snapshot exports (`vol@snap`) load the pinned map read-only.
  The cleaner leaves every epoch a snapshot's map points into (and its
  checkpoint epoch) alone; deleting the snapshot makes them cleanable.
  Rollback makes the snapshot's map current and checkpoints it. Linked
  clones of segment volumes are still refused (they need maps that point
  into another volume's log).
- **Cleaner (v2, 2026-12-04).** Four steps on `SegVolume`, driven by a
  background task per writer session (`session::cleaner_loop`), not by the
  lease tick: `clean_plan_within` picks sealed victims by **cost-benefit**
  `(1-u)·age/(1+u)` (`u` = physical live fraction from the map, capacity =
  segments × slots; age = epochs since it was opened), never the newest,
  current, checkpoint or snapshot-pinned epoch, best first while their live
  blocks fit the pass budget; `clean_batch` reads 16 victim segments at a
  time (whole data shards; compressed units and released epochs through the
  read path) and queues the live blocks in **segments of their own**, in
  LBA order, behind everything already cut. It holds the session's cache
  lock only *shared*, batch by batch, so guest I/O continues: a block is
  relocated only if, at that moment, the map still points at the copy read
  and no newer pending, cut or hole write exists (otherwise the newer write
  wins anyway). `clean_finish` flushes and checks each victim empty in the
  map.
  **Freeing.** A TRIM hole lives only in the map once its segment's entry
  is gone, so a victim may be freed (`EpochFree`) only once a checkpoint
  covers it, or replay from an older checkpoint would bring back the data
  under the hole. A victim **older than the latest checkpoint's epoch** is
  covered already (that map holds its holes, replay starts after it, and
  its live blocks were relocated): `free_covered` frees those with no new
  checkpoint, every cleaner step. Newer victims wait for a checkpoint
  (`free_cleaned`) until their net gain (capacity minus blocks moved out)
  covers two checkpoints, or the cleaner is out of room or work, or a
  periodic checkpoint (log grown 8× the map size) covers them. Measured
  reason: a randomly overwritten map is ~40 B per 4k block (20–50 MB per
  dump), and at 85% fill a victim is ~87% live, so a checkpoint per batch
  cost as much as cleaning won back.
  **Space.** A watcher polls the chunk servers' `/usage` every 250 ms; the
  fullest node decides (`stripe_usage`: every epoch puts a shard on each of
  its nodes). Kept free: 5% of the cluster plus room for two map
  checkpoints (`ckpt_reserve`, set from the map size each step). Each poll
  grants guest writes a **budget** of what's free above that; every write
  charges its raw size (parity and chunk headers) before taking any lock,
  and waits while the budget is spent (or the cleaner reports nothing left
  to free: less than one segment of garbage in sealed epochs). So near full,
  writes are metered by what the cleaner frees, poll by poll; an
  open/closed gate with a hysteresis band starved them for seconds and let
  them through in bursts. Relocations aren't charged: the reserve is
  theirs, down to a floor of 1% plus the checkpoint room, checked before
  each batch (a pass that doesn't fit is abandoned until frees land).
  **Pacing** from the free fraction (counting only freed epochs in their
  grace, not victims still waiting for a checkpoint): ≥ 30% free, only
  epochs under 50% live, a pass a second; below that, continuous, with the
  victim limit rising to 98% live at 5% free. A pass may move a quarter of
  the room (up to 8 victims): many cheap victims at 50% fill, one or two
  costly ones at 85%. The cleaner starts with the lease, not at the next
  tick. Freed chunks are deleted after 10 s (`OWFS_CLEAN_GRACE_MS`; readers
  elsewhere refresh within ~1 s, and before any read once that's due).
  While victims are emptied, dedup never references them (`cleaning`).
  Released (object-tier) epochs: background cleaning only under 10% live.
  `clean()` runs all four steps at once (tests, tools). The chunk
  deletes run without the session's cache lock (`take_purge` under it,
  `Purge::run` after; W4). Hot/cold: relocated blocks go to cleaner-only
  segments, and guest writes aren't split by temperature (measured not
  worth it yet, decisions.md 2026-12-05). Numbers: docs/benchmarks.md
  "Segment volumes in steady state".
- **Sealed epochs.** When a writer leaves an epoch, the next `EpochStart`
  records `(epoch, last segment)` as sealed (a new writer seals its
  predecessor's newest epoch at what replay could read). Replay then knows
  exactly how many segments a sealed epoch has: one that won't decode is
  **data loss and an error**, not a silent end of the epoch that would make
  its blocks read as zeros. Only the open epoch's tail stays ambiguous, which
  is exactly the unacknowledged-write case.
- **Linked clones (cluster level 4).** `Op::Clone` of a segment volume
  creates an inode with an empty segment log of its own and `origin` =
  (volume, snapshot). On open, the clone opens its origin snapshot
  (recursively: a clone of a clone works) and reads it wherever its own map
  has no entry: an unwritten block falls through, a zeroed one (`Hole`)
  doesn't, and past the snapshot's size reads zeros. Writes, checkpoints,
  cleaning, repair and rebalance only ever touch the clone's own epochs.
  The origin's epochs stay pinned by its snapshot, so the origin's cleaner
  is unchanged; deleting that snapshot, the origin volume, or replacing it
  by rename is refused (EBUSY) while a clone points at it, as in Proxmox
  (a template with linked clones can't be removed). Below level 4 the same
  op is refused (an old binary would read a clone's unwritten blocks as
  zeros). Simplest correct design; costs: a read of unwritten blocks goes
  through one map lookup per layer, and a clone's first replay also opens
  its base map. Flattening (copying the base into the clone to drop the
  dependency) is not implemented.
- **Not yet for segment volumes:** shrinking (refused). (Snapshots,
  rollback, cleaning and clones came later; see above.) Scrub keeps a segment chunk
  only on the node its epoch's placement names for that shard; copies left
  elsewhere (after a move) and deleted volumes' chunks are orphans.
- **Rebalance of epochs:** the manager moves shards of sealed epochs out of
  over-full failure domains, then from the fullest to the emptiest node
  (weighted by segment count): rebuild on the target, conditional
  `UpdateEpochPlacement`, delete the old copies.
- **Repair (added after P2 steps 4–5):** the manager rebuilds the shard of
  every *sealed* epoch that sits on an out node (`seglog::rebuild_shard`:
  walk the epoch's segments while they decode, re-encode each from its slots,
  store the lost shard elsewhere, then the conditional
  `UpdateEpochPlacement`). The newest epoch is skipped: its writer may still
  append, and a writer abandons an epoch on its first failed shard write.
- **Replay end (2026-12-03):** an open epoch ends at the first segment
  that can't have reached the write quorum (more than k+m-quorum positions
  answer "no such chunk"); an unreadable one that may have been
  acknowledged blocks replay (reads fail and retry, no takeover) until it
  can be read. Writes that land below the quorum delete their shards.
- **Reads (2026-12-03):** one durable run returns the range read's buffer;
  degraded and hedged reads rebuild just the rows needed from range reads
  of the other shards (as the design above says), no whole-segment fetch.
- **Tests:** map vs a naive model (3000 random ops), summary/segment layout,
  writes/holes/replay/checkpoints, node failures mid-write (new epoch,
  degraded reads), a randomized crash/replay test checking every block
  against the last acknowledged state or a later write (8 seeds, 54–79
  crashes each; a replay mutation is caught), NBD block I/O, TRIM/zeroes,
  reconnect and write-lease handover on segment volumes.
