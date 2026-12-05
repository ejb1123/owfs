# Design: wide stripes and per-file layouts

Status: **implemented** (`LEVEL_FILE_LAYOUT` 8): layouts 1..=16 data, 1..=4 parity; per-file and per-filesystem layouts.

## Goal

Let each volume (and later each filesystem) choose its erasure-coding
layout: the usual 4+2 / 3+2, and wide ones like 16+2 and 16+4 that cut the
capacity overhead from 50% to 12.5% or 25%. Everything that reads, writes,
repairs or moves data must use the layout of the file it's touching, not
the cluster-wide default.

## What exists today

- `owfs-meta::fs::Inode.layout: Option<Layout>` (`{data, parity,
  chunk_size}`) is already stored per file: `Op::Create` carries it and
  clones copy it. But every Create uses the metadata server's `--layout`
  (default 4+2, 64 KiB chunks).
- The data path ignores it. `owfs-client::Client` holds one `StripeLayout`,
  built from `ClusterConfig.layout`, and every consumer (stripe cache,
  segment log, manager repair/rebalance, FUSE, owfsctl health) uses that.
- `StripeLayout` accepted 3..=16 data and 2..=4 parity shards; Reed-Solomon
  (`reed-solomon-erasure`, GF(2^8), SIMD) handles any of them. Placement
  (rendezvous ranking + `spread_domains`) works for any width. So the core
  pieces already allow 16+4; what's missing is choosing it per file and
  having every consumer honor it.

## Decisions

### 1. The file's layout is the source of truth

`Inode.layout` decides how a file's stripes or segments are encoded. It is
set at create time and never changes (re-striping a file means copying it).
Clones inherit it (already the case). A file whose inode has no layout
(none exist today; directories have none) uses the cluster default.

Where a new file's layout comes from, first match wins:

1. an explicit layout in the create request (`owfsctl volume create --ec 16+2`);
2. the filesystem's default layout (tenancy's filesystems; they pass it as
   the explicit layout when creating inside a filesystem);
3. the metadata server's `--layout` / `--chunk-size` (unchanged).

### 2. Limits

- data shards 1..=16, parity shards 1..=4 (WEKA's range is 3..=16 and 2..=4;
  1+1 mirroring and 2+2 exist for two-server clusters, where no server may
  hold more than `parity` shards);
- chunk size: a multiple of 4 KiB, 4 KiB..=1 MiB;
- width (data + parity) must not exceed the nodes that aren't Out, or no
  stripe could be placed. Checked when creating with an explicit layout.

`owfs_meta::fs::Layout::validate()` implements the first two;
`StripeLayout::new` enforces the same ranges on the client side, so a client
refuses to open a file with a layout it can't handle (a newer release's).

### 3. Cluster feature level `LEVEL_FILE_LAYOUT` (placeholder 5)

Metadata servers already replay a `Create` with any layout. The danger is
older *clients* (owfs-nbd, owfs-ublk, the manager), which decode every file
with the cluster layout: one of them opening a 16+2 volume would read
garbage and write corrupt stripes. So explicit layouts follow the usual
"upgrade every binary, then raise the level" procedure:

- below the level, the metadata leader refuses a create whose layout differs
  from its default (`EOPNOTSUPP`, "needs cluster feature level N");
- at the level, `Fs::check` validates `Create.layout` (ranges above).
  Deterministic, and only active at the level, so older journal entries
  replay exactly as before.

No new op kind and no new replicated field.

### 4. API

- `POST /create` takes an optional `layout: {data, parity, chunk_size}`
  (`NameReq.layout`, serde default `None`). The returned inode carries the
  layout used; `MetaClient::create_with_layout` checks it matches what it
  asked for (an older server ignores the field, so the mismatch is caught).
- `Volumes::create_opts(name, size, VolumeOptions { layout: Stripes|Segments,
  ec: Option<Layout> })`. `VolumeInfo` gains `ec` (`"16+2"`) and
  `chunk_size`.
- `owfsctl volume create NAME --size S [--layout segments] [--ec 16+2]
  [--chunk-size 16K]`; `--ec` alone keeps the default chunk size.
- `owfs_client::Client::with_layout(StripeLayout)`: a clone sharing the node
  table and connection pools, so per-file clients cost nothing.
  `Client::for_inode(&Inode)` picks the file's layout.
  `owfs_client::FileClients`: an ino → client cache for walkers over many
  files (manager, owfsctl health).

### 5. Who uses the file's layout (hook points)

| Consumer | Change |
|---|---|
| `StripeCache::open` / `open_snapshot` (cache.rs, @stripes) | derive `data.for_inode(&inode)` itself: every caller is covered |
| `SegVolume::open` / `open_snapshot` (seglog.rs) | same, in `open_inner` (linked-clone bases open the same way) |
| manager repair, rebalance, `seglog::rebuild_shard` (@resil) | per-file client from a `FileClients` cache per pass |
| owfsctl health "exposed to a domain loss" | each stripe's own parity |
| FUSE (@posixfs) | `StripeCache::open` covers it; `sb` per open file |
| `Volumes::capacity` | still scales by the default layout (an estimate; noted in output) |

### 6. Placement and failure domains

Unchanged algorithm. A stripe survives losing any one domain iff no domain
holds more than `parity` of its shards; `spread_domains` puts at most
`ceil(width / domains)` in each, so a layout needs
`domains >= ceil(width / parity)`:

| layout | width | domains for domain-loss tolerance | overhead |
|---|---|---|---|
| 4+2  | 6  | 3 | 50% |
| 8+2  | 10 | 5 | 25% |
| 16+2 | 18 | 9 | 12.5% |
| 16+4 | 20 | 5 | 25% |

Creating with an explicit layout refuses `width > nodes not Out`, and the
create response's `warnings` say when there are too few domains for the
layout to survive a domain loss (it still survives `parity` drive losses).
`owfsctl health` reports exposure per layout.

### 6b. Placement by free space and load (WEKA task W5)

WEKA picks a write's stripe members by load and capacity ("the best 18 of
100"). owfs now does the same for every new stripe version and segment
epoch (`owfs-client::load`): `Client::candidates` ranks nodes with
**weighted rendezvous** (`placement::rank_weighted`, score `w / -ln(u)`),
then spreads over domains as before. A node's weight is its free fraction
(`GET /usage`, refreshed in the background at most every 5 s, quantized to
1/16 so equally full nodes weigh the same), times a load factor when this
client has far more writes in flight to it than to others (> 2x the
average and >= 8; down to 1/4). Nodes under 5% free are last resort.
Equal weights give exactly the old rendezvous order, so an even cluster
places data as before; changing one node's weight never reorders the
others. Placement is stored, so nothing is recomputed later.
`OWFS_PLACE_BY_LOAD=0` turns it off.

### 7. Degraded and partial reads on wide stripes

Small reads already fetch only the 4 KiB blocks they need (`GET_RANGE`). When
one of those shards was missing, the cache used to fall back to reading the
whole stripe: for 16+2 with 64 KiB chunks a 4 KiB degraded read moved
1 MiB. Reed-Solomon works per byte position, so the same block range of any
`k` shards decodes that range alone: `Client::read_range_degraded` reads
blocks `[first, first + count)` from `k` surviving shards and decodes only
those rows (16 × 4 KiB for the example instead of 1 MiB). The stripe cache's
small-read path (`StripeCache::load_part`) calls it for a shard that is
down or whose range read fails, and falls back to the whole stripe only if
fewer than `k` others answer. On encrypted volumes parity is computed over
the data shards' ciphertext, so the rebuilt rows are ciphertext too and
decrypt like stored blocks.

### 8. Erasure-coding cost

Measured per core (`cargo test --release -p owfs-ec ec_throughput -- --ignored`);
numbers in [benchmarks.md](benchmarks.md#erasure-coding-narrow-and-wide-layouts-2026-12-03).
16+2 encodes ~10 GiB/s and decodes ~12 GiB/s per core (like 4+2); 16+4 ~6.8
and ~8. So the existing SIMD codec is fast enough for wide layouts. Encode cost grows
with `m` (parity rows per byte of data), not `k`; decode and rebuild read
`k` shards whatever is lost, so wide stripes cost more network per rebuilt
byte (16+2 reads 16 shards to rebuild one, 4+2 reads 4). Rebuild bandwidth,
not CPU, is the wide-stripe cost to watch; rebuild priority (2-lost before
1-lost) is resil's and matters more for +2 wide stripes.

### 9. Memory

The stripe cache bounds dirty data in *stripes*. A 16+2 stripe with 64 KiB
chunks is 1 MiB (4+2: 256 KiB), so the same `max_dirty` holds 4× more. For
stripe volumes `--chunk-size 16K` with 16+2 keeps 256 KiB stripes and the
same read-modify-write size. Segment volumes are unaffected: a segment is
`k × chunk_size` of new blocks, trimmed to the rows used.

## Known limits

- The physical stripe table (`all_stripes`) names a stripe's *owner* inode,
  not its layout. If the owner is deleted while linked clones still share
  its stripes, the manager infers the layout from the placement's width
  among the layouts it has seen, and skips the stripe (warning) if that is
  ambiguous. Storing the layout in the stripe record removes this; it is a
  metadata format change, left for later.

## Not in scope

- Changing a file's layout in place (copy it: export/import or a clone
  into a new layout is future work).
- Local reconstruction codes (LRC) to cut wide-stripe rebuild reads.
- Per-directory layout inheritance for POSIX files (filesystems are the
  unit, as in WEKA).
