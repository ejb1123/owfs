# Design: data reduction (compression and dedup) for segment volumes

Status: **implemented** (compression, zero blocks, dedup; agent `reduce`). Applies to segment-log volumes
(`--layout segments`, [design-4k-placement.md](design-4k-placement.md)).
Stripe volumes are not reduced: they are being replaced by the segment log.

## Summary

| | what | where |
|---|---|---|
| zero detection | an all-zero 4 KiB block becomes a hole (no slot, no I/O on read) | segment build |
| compression | aligned units of up to `U` blocks (default 8 = 32 KiB) compressed with lz4 or zstd, byte-packed after the segment's plain slots; units that save < 1/8 stay plain | segment build (per-segment task, parallel) |
| dedup | BLAKE3 content hash per 4 KiB block; a per-volume, bounded, lossy in-memory index; a hit becomes a **reference entry** in the summary pointing at the existing copy | segment build + apply |

All of it is a per-volume setting in metadata (`SegLog.reduce`, set with
`Op::SetReduce`, cluster level `LEVEL_REDUCE`). With reduction off, the
volume's on-disk format is byte-for-byte today's (summary v1, map
checkpoint v1). The **block map stays the only source of truth** for what
is live: no persistent reference counts, so snapshots, clones, rollback and
the cleaner keep working on the same rule they use today.

## Goals and non-goals

- Reduce capacity for compressible and duplicate data (VM images, databases, logs).
- No new metadata traffic per write (still one Raft op per epoch).
- Never misread data: every format change is versioned; old binaries refuse,
  they don't guess.
- Bounded client memory regardless of volume size.
- Keep the 4 KiB random read path cheap: at most one compression unit read
  and decompressed per block.
- Not now: cross-volume dedup (see "Dedup scope"), recompression of existing
  data in place (the cleaner rewrites with the current setting), reduction for
  stripe volumes and the WAL.

## The setting

```rust
// owfs-meta::fs (SegLog gets `#[serde(default)] pub reduce: Reduce`)
pub struct Reduce {
    pub compress: Compress,   // None | Lz4 | Zstd { level: 1..=19 }
    pub unit: u8,             // blocks per compression unit, 1..=16 (default 8)
    pub zeros: bool,          // all-zero blocks become holes
    pub dedup: bool,
}
Op::SetReduce { ino, reduce }  // level LEVEL_REDUCE (placeholder 5)
```

`POST /seg/reduce {ino, reduce}`, `MetaClient::seg_set_reduce`,
`owfsctl volume create ... --layout segments --compress lz4|zstd[:N] [--unit N] [--dedup]`
and `owfsctl volume reduce <name> ...` to change it later. Changing it
affects new writes (and blocks the cleaner moves); existing data keeps
whatever form it was written in, since each entry records its algorithm.
The writer reads the setting when it opens or reloads (lease takeover,
migration, `SIGHUP` in `owfs-ublk`).

Why a level: once a volume has v2 summaries, an older client would see
"unknown summary version" and stop replay at that segment (treated as an
unacknowledged tail in an open epoch). The level guarantees every
metadata server is new; the documented upgrade order (all hosts, then
`owfsctl cluster upgrade`) covers clients. On top of that, a client that
knows `SegLog.reduce` but not one of its algorithms refuses to open the
volume.

## Segment format v2

Header as v1 except `version = 2`, `features u16 @6` (bit 0 `TAGS`; bit 1
reserved for posixfs `FILE_ENTRIES`, 24-byte file entries) and
`tags u32 @52`. `entries` now counts 16-byte **words**; an entry is one or
two words. After the entry words come `tags × u32` **integrity tags** (see
below). Summary blocks = ⌈(64 + 16·words + 4·tags) / 4096⌉.

When v2 is written: a data segment is v2 if it has packed units or
references, or if the writer writes tags. The writer writes tags once the
cluster level is ≥ `LEVEL_BLOCK_CRC` (it reads `/cluster/level` when it
becomes the writer) or the volume has reduction on. Below that level,
volumes with reduction off keep writing exactly v1. Map segments stay v1.

```
word 0:  lba u64 | count u32 | flags u32
flags:   bit 0 HOLE    (as v1)
         bit 1 PACKED  a compressed unit: count = blocks in the unit (1..16)
         bit 2 REF     a reference: one more word follows (below)
         bits 4..7     algorithm (1 lz4, 2 zstd) for PACKED
         bits 8..11    unit blocks - 1        (REF to a packed unit)
         bits 12..15   first block in the unit (REF to a packed unit)
         bits 16..31   compressed length (PACKED, REF to packed), 1..65535
word 1 (REF only):  epoch u64 | segment u32 | slot or byte position u32
```

Slots after the summary:

```
[summary][plain slots: plain data runs, in entry order][packed area]
packed area: PACKED units' compressed bytes, back to back in entry order,
             zero-padded to a whole slot
```

A plain entry takes the next plain slots (as v1). A PACKED entry takes the
next `clen` bytes of the packed area, so its byte position is computed,
not stored. A REF entry takes no space in this segment: it maps
`count` blocks to an existing location (a plain slot run, or blocks of one
packed unit) in an **earlier** segment, or an earlier entry of this one.

**Integrity tags** (from the WEKA notes: keep each block's check apart
from the data, to catch lost and misdirected writes, which a CRC stored
next to the data on the same drive can't): CRC32C of the **logical**
(uncompressed) 4 KiB of every block the segment stores, in order: plain
data slots by slot, then each packed unit's blocks in entry order. Holes
and REF entries carry none (a reference's tags are in the segment it points
to). The summary is erasure-coded across the segment's shards, so the tags
live on other drives than most of the data they cover. `Summary::tag_index`
maps a target to its tag. Verification on read is readpath's (agreed on
the board); checkpoint v2 reserves room for tags of live blocks (`ntags`,
0 until the client keeps tags in RAM).

Packing at byte granularity, not slots: a 32 KiB unit at 2:1 is 16 KiB ±
the rounding; slot rounding would waste half a slot per unit on average
(~12% of the saving at 2:1, all of it for 4 KiB units).

Byte positions are u32: a reducing writer refuses segment sizes
≥ 4 GiB (k × chunk size), which no supported layout reaches.

Erasure coding, per-block CRCs, range reads and repair are unchanged: they
see slots. `rebuild_shard` re-encodes slots, so it needs no change beyond
accepting v2 summaries.

## Block map

```rust
enum Target {
    Hole,
    At { epoch, seg, slot },                                   // as today
    Packed { epoch, seg, pos: u32, clen: u16, alg: u8, ulen: u8, idx: u8 },
}
```

`Packed` names a unit and the block within it (`idx`); `advance(n)` moves
`idx`. A unit is one map extent (runs never merge across units), so a
compressed volume has about one extent per unit: with the default 32 KiB
unit, an eighth of the extents today's map already needs for random 4 KiB
writes, and a fully sequential 1 TB volume ~32 M extents (~1.5 GiB RAM).
That's the main reason the unit is per-volume and defaults to 32 KiB, not
4 KiB (see "Measurements").

Map checkpoint **v2** (`"OWMC"`, version 2) has 48-byte records: v1's 40
plus an `aux` u64. Kind 2 is `Packed`: `word = 2 | pos << 8`,
`aux = clen | alg << 16 | ulen << 24 | idx << 32`. After the records:
`ntags u64` and `ntags × u32` (integrity tags of the live blocks, record
order; 0 for now), then the CRC. A map with no `Packed` target is written
as v1. Decoders accept both.

## Write path

Unchanged up to the cut: blocks are pending, a cut takes up to a segment's
worth of **logical** blocks. Reduction happens in the per-segment task the
log writer already spawns (`WINDOW` of them in parallel, off the state
lock):

1. **Zeros** (if on): all-zero blocks become hole entries.
2. **Dedup** (if on): hash each remaining block (BLAKE3, first 16 bytes).
   A hit in the index whose location is still what the map says for the
   LBA that wrote it becomes a REF (runs of consecutive hits merge into one
   REF). Duplicates *within* the cut reference the earlier entry.
3. **Compression** (if on): split the remaining blocks of each data run into
   units aligned to `U` (LBA / U), compress each, and keep it PACKED if
   `clen ≤ 7/8 · raw`, else plain. Adjacent plain units merge into one run.
4. Encode the summary (v1 if nothing is packed or referenced) and the
   slots, erasure-code, put the shards (unchanged).

The task returns the entries it actually wrote; `apply_done` applies those
(not the cut's logical entries) and, with dedup on, inserts the new blocks'
hashes into the index.

Because a cut is sized by logical blocks and the output is never larger
(holes, refs and packed units only shrink it), a segment always fits.
The cost is that compressed segments are under-full: at 2:1, half-size
shards. That doubles chunk puts per *logical* byte but not per physical
byte, which is what the chunk servers pay for. An adaptive cut (size by
the running ratio, spill on overflow) is a possible later step; it needs a
cut to be able to become two segments, which the ordering logic doesn't
allow today.

Reads of blocks still in a cut or pending are unchanged (raw copies are
kept until the segment is applied).

## Read path

`Packed` runs: read the slots covering `[pos, pos + clen)` (the same
multi-shard range read `read_run` does, degraded reconstruction included),
decompress the unit to `ulen` blocks, copy blocks `idx..idx+len`. Several
runs of one read that hit the same unit decompress it once. Cost of a
random 4 KiB read on a compressed volume: one unit's compressed bytes
(16 KiB at 2:1 with 32 KiB units) plus ~10 µs of lz4. Plain runs and
holes are as today. A REF is just an ordinary `At`/`Packed` target.

## Cleaner

Liveness becomes **physical**: `epoch_usage` counts distinct slots
referenced (interval union per segment, since dedup can point several
LBAs at one slot) plus distinct packed units (their bytes). A unit with
one live block keeps all its bytes, which is the truth.

Relocation is unchanged in shape: live LBAs are read (decompressed) and
written through the ordinary write path, so moved data is reduced with the
current setting, partly overwritten units get compacted, and duplicates
the index missed (evicted, written before dedup was on) are found again:
**the cleaner is the post-process dedup pass**. One rule: while cleaning,
the dedup index must not return locations in victim epochs (that would keep
them live); the cleaner passes the victim set to the write path.

## Dedup

### Why the map is enough (no refcounts)

A location is live iff some map (the current one, or a snapshot's pinned
checkpoint) points at it. Today's rules already enforce that: the cleaner
only frees epochs no map points into, snapshots pin epochs, clones read
through their origin snapshot. Dedup only adds more pointers to existing
locations, and they are ordinary map entries, rebuilt on replay from REF
entries. So deleting a snapshot, rolling back, or overwriting a deduplicated
block needs no bookkeeping, and there is no refcount to get wrong after a
crash.

The index is a cache of "hash → (LBA, epoch, segment)" for blocks the
writer applied. A hit is used only if the current map still maps that LBA
into that same (epoch, segment) (an LBA occurs at most once per segment),
so a stale entry can never produce a reference to a dead or freed location.
In-flight races are harmless: a REF re-references a location that may have
just died in the map, but its epoch can't be freed until a cleaner pass,
which runs only with nothing in flight and after the REF is in the map.

Every REF points backwards in the log (to an applied segment, or earlier
in its own), and the cleaner frees an epoch only after a checkpoint shows
no map pointing into it, so replay from any checkpoint never meets a REF to
a freed epoch.

### Hash

BLAKE3, truncated to 128 bits. A non-cryptographic hash (xxh3) is faster,
but an unprivileged user inside a guest could craft colliding blocks and
make the volume return their data in place of another file's block.
With BLAKE3-128 a collision needs ~2^64 work; accidental ones are
~2^-73 for a 1 TB volume. No read-and-compare on hit (it would cost a read
per duplicate).

### Index size and scope

Per volume, in the writer's memory, bounded: `OWFS_DEDUP_INDEX` entries
(default 1 Mi, ~48 MiB: covers 4 GiB of recent unique data), two
generations (when the young half fills, the old half is dropped), so hot
recent data dedups and memory never grows with the volume. Empty after a
restart; it warms with writes, and the cleaner catches what it missed.

**Dedup scope: one volume (and its own history).** Cross-volume dedup needs
shared blocks owned by no single segment log: global reference counts or a
global mark-and-sweep over every volume's maps, and an index shared by all
writers (a sharded service). Linked clones already share a template's
blocks across VMs, which is the biggest cross-volume duplicate source for
Proxmox. Revisit with measurements of cross-volume duplication on real
clusters; the summary REF format can express a reference into another
volume later by adding a word, under a new feature bit.

### Encrypted volumes (agreed with security)

Compression runs before encryption (ciphertext doesn't compress); security
encrypts shards/units after `build`. Integrity tags of an encrypted volume
are stored masked (`crc32c ^ VolumeCipher::tag_mask(...)`, a per-position
one-time pad), so the plaintext summary leaks no checksum of the data; the
format doesn't change. Dedup on an encrypted volume still shows *which*
blocks of that volume are equal (REF entries are metadata), the same leak as
any deterministic dedup: documented, and dedup can be left off for such
volumes.

## Formats and levels (summary)

| what | change | gate |
|---|---|---|
| `SegLog.reduce` | new field, serde default (off) | `Op::SetReduce`, `LEVEL_REDUCE` |
| segment summary | v2 (PACKED, REF, integrity tags) | old readers refuse v2; written at `LEVEL_BLOCK_CRC` (tags) or with reduction on |
| map checkpoint | v2 (48-byte records), written only when a `Packed` target exists | old readers refuse v2 |

## Measurements

### Codec: ratio and CPU on real data (2026-12-04)

`reducebench` (crates/owfs-client/examples/reducebench.rs) on the dev server,
one core, data in tmpfs, first 1 GiB of each file (`MAX_MB=1024`). Data sets
from `scripts/reduce-datasets.sh`: **vm** = the Ubuntu 24.04 cloud image
converted to raw (3.5 GiB, first 1 GiB used); **db** = a pgbench-shaped
SQLite database plus an orders table with text and indexes, after some
churn (661 MiB); **logs** = the server's journal + syslog/kern as text
(22 MiB, small sample). "Stored" is what the writer would lay out: zero
blocks as holes, aligned units, a unit kept compressed only when it saves
at least 1/8, byte-packed. "ratio" = logical non-zero / stored;
"total" adds zero blocks and dedup within the file. Throughput is MiB/s of
logical data per core.

| data | zero blocks | dup (non-zero) | alg | unit | ratio | total | compress | decompress |
|---|---|---|---|---|---|---|---|---|
| vm | 91.4 % | 5.7 % | lz4 | 8 | 1.49 | 18.2 | 1544 | 1833 |
| | | | lz4 | 16 | 1.51 | 18.5 | 1795 | 2151 |
| | | | zstd1 | 8 | 1.60 | 19.3 | 899 | 1530 |
| | | | zstd3 | 16 | 1.62 | 19.6 | 772 | 1803 |
| db | 0 | 0 | lz4 | 4 | 4.02 | 4.02 | 1173 | 6409 |
| | | | lz4 | 8 | 4.18 | 4.18 | 1170 | 3811 |
| | | | lz4 | 16 | 4.42 | 4.42 | 1120 | 4029 |
| | | | zstd1 | 8 | 6.18 | 6.18 | 688 | 1927 |
| | | | zstd3 | 16 | 6.68 | 6.68 | 587 | 2192 |
| logs | 0 | 0 | lz4 | 8 | 8.40 | 8.40 | 2021 | 4716 |
| | | | zstd1 | 8 | 13.7 | 13.7 | 1338 | 3405 |
| | | | zstd1 | 16 | 14.8 | 14.8 | 1480 | 3800 |

Full output (lz4/zstd1/zstd3 × units 4/8/16) is in docs/benchmarks.md.
BLAKE3-128 hashing for dedup runs at ~2.6 GB/s per core.

What it says:
- **Zero blocks dominate VM images.** 91 % of the image's first GiB is
  zero, so `zeros` alone gives ~11×. Compression of the remaining data
  adds only 1.5-1.6×.
- **Databases and logs compress well**: 4-4.4× with lz4, 6-6.7× with zstd.
  zstd:3 adds 0-4 % over zstd:1 at 20-35 % more CPU, so zstd:1 is the
  sensible "dense" setting.
- **Unit size.** Going from 4 to 16 blocks gains 1 % (vm) to 10 % (db)
  in ratio, 18-25 % on logs. Small random reads of a 16-block unit decompress 64
  KiB, but decompression runs at 2-4 GB/s, so that's ~15-35 µs per read.
  The default of 8 stays as a middle ground.
- **CPU cost.** lz4 compresses at ~1.1-2 GB/s per core, about 0.5-0.9
  core-seconds per GiB written. zstd:1 runs at 0.7-1.3 GB/s, about 0.8-1.5
  core-seconds per GiB. At the server's NVMe write rates, a volume writing
  2 GB/s with lz4 needs one to two cores in the log writer's
  spawn_blocking pool.
- **Dedup within a file** finds little in these sets (5.7 % of the VM's
  non-zero blocks, none in db/logs). Its value is across clones and VM
  images of the same OS, which this benchmark doesn't measure.

### Volume level (volbench, 2026-12-04)

`crates/owfs-volume/examples/volbench.rs`, in-process cluster on the dev
server (5 v3 chunk servers on tmpfs images, 3+2, 64 KiB chunks), 4 GiB
segment volume, `DRIVE_MB=12288 SECS=5`, the same settings as perf's table
in benchmarks.md. All writes copy bytes from the SQLite data set
(`DATA=db.sqlite`), so the data compresses about 4× (lz4) and 6× (zstd:1).
Exclusive lock, nothing else running. CPU is the whole process per GiB
moved.

| job | off | lz4 | zstd:1 | lz4+zeros+dedup |
|---|---|---|---|---|
| seq write 512k qd32 | 1311 MiB/s, 8.8 s/GiB | **1726 MiB/s, 6.2 s/GiB** | 1605 MiB/s, 6.8 s/GiB | 1675 MiB/s, 5.8 s/GiB |
| seq read 512k qd32 | **3565 MiB/s**, 4.8 s/GiB | 1585 MiB/s, 7.0 s/GiB | 1733 MiB/s, 6.4 s/GiB | 1715 MiB/s, 7.1 s/GiB |
| rand read 4k qd128 | **201k IOPS**, 89 µs/IO | 89k IOPS, 187 µs/IO | 99k IOPS, 171 µs/IO | 93k IOPS, 186 µs/IO |
| rand read 64k qd32 | 35.6k IOPS | 32.6k IOPS | 35.3k IOPS | 27.4k IOPS |
| rand write 4k qd128 | 181k IOPS, 85 µs/IO | 175k IOPS, 80 µs/IO | 165k IOPS, 84 µs/IO | 165k IOPS, 72 µs/IO |
| 4k write+FUA qd1 | 3750 IOPS, p50 206 µs | 2923 IOPS, p50 245 µs | 2859 IOPS, p50 257 µs | 3575 IOPS, p50 240 µs |
| 4k write+FUA qd32 | 19.7k IOPS | 18.7k IOPS | 18.2k IOPS | 20.3k IOPS |

What it says:
- **Writes get faster and cheaper.** Sequential write is +22-32 % with
  23-35 % less CPU per GiB: compressing costs less than erasure-coding and
  sending the bytes it saves. Random 4k writes are within 10 %.
- **Reads of compressed data are the cost.** Sequential read is about
  half of unreduced, and random 4k reads drop from 201k to 89-99k IOPS at
  twice the CPU per I/O. A 4k read of a packed block fetches and
  decompresses its whole unit (32 KiB at unit 8), and a 512k read fetches
  each unit separately instead of one contiguous range. 64k random reads,
  which line up with whole units, lose only 0-8 % (23 % with dedup on:
  volbench writes the 512 MiB file over and over across the 4 GiB volume,
  so most blocks dedup into earlier segments and a 64k read scatters).
- **Sync writes (FUA qd1)** add ~40 µs at p50 (206 → 245 µs), the hop
  to the blocking pool that builds the segment. At qd32 the hop is hidden.
  (Since 2026-12-05 small cuts are built inline: see step 4 below.)

**Grouped unit reads (543f599).** Neighbouring compressed units of one
segment are now fetched with one ranged read of the slots they span (up to
1 MiB), then decompressed one by one. Rerun of the read jobs (same
settings, lz4, unit 8):

| job | off | lz4 before | lz4 grouped |
|---|---|---|---|
| seq read 512k qd32 | 3921 MiB/s, 4.6 s/GiB | 1585 MiB/s, 7.0 s/GiB | **5030 MiB/s, 3.2 s/GiB** |
| rand read 64k qd32 | 34.2k IOPS | 32.6k IOPS | **44.0k IOPS** |
| rand read 4k qd128 | 187k IOPS | 89k IOPS | 82k IOPS |

Large reads of compressed data are now faster and cheaper than of plain
data (fewer bytes from the drives and over the wire). Random 4k reads are
the remaining cost.

Next steps, in order:
1. ~~Coalesce adjacent packed units into one ranged read~~ (done, above).
2. A small per-volume cache of decompressed units, so neighbouring 4k
   reads hit the same unit once.
3. Smaller units (`--unit 2` or 4) for volumes dominated by random 4k
   reads: worse ratio (see the codec table), cheaper reads.
4. ~~Build small segments inline instead of in spawn_blocking (FUA qd1)~~
   (done 2026-12-05: cuts under 64 KiB are built inline; 4k FUA qd1 with
   lz4 +10-11% IOPS, p50 −25 µs; decisions.md).

## Plan

1. Codec module (`owfs-client::reduce`): units, zero detection, lz4/zstd, hashing; ratio/CPU bench.
2. Metadata: `Reduce`, `Op::SetReduce`, route, client; owfsctl flags.
3. Summary/checkpoint v2, `Target::Packed`, write and read paths, cleaner accounting. Tests: model test with reduction on, replay, degraded reads, cleaning, snapshots/clones.
4. Dedup: hashing, index, REF entries, cleaner exclusion. Tests as above plus dedup-specific ones.
