# Design: tiering to object storage, snapshot-to-object

Status: **implemented on branch tiering** (roadmap #15, weka-gap §4). Owner: tiering.

Two features that share an S3 client and a bucket:

1. **Tiering.** Cold data of a volume moves to an S3 bucket. Metadata records
   where each piece went; reads fetch it back transparently (with a cache).
   Per-volume policies say when data is cold and when the SSD copy goes.
2. **Snapshot-to-object.** Push a volume snapshot to S3 (full, or
   incremental against an earlier push), restore it into a new volume.
   Backup and disaster recovery: the bucket alone is enough to restore.

## Model: copy, then release (WEKA's "tiering cue" and "retention")

Data moves in **units** that are immutable once written:

| layout | unit | why |
|---|---|---|
| segment volumes | a **sealed epoch** (≤ 256 segments, ≤ 1 GiB) | sealed epochs never change; the cleaner already treats them as one unit |
| stripe volumes | **~1 MiB of a file** (WEKA's unit): the stored versions of as many consecutive stripes as make 1 MiB (at least one) owned by one inode; cold units are **packed into objects of up to 64 MiB** | versions are immutable (copy-on-write); 1 MiB keeps hot and cold apart, 64 MiB objects keep the object count sane |

A unit goes through three states:

```
  on SSD ──copy──▶ on SSD + in S3 ──release──▶ in S3 only
     ▲                                            │
     └──────────────────── rehydrate ─────────────┘
```

- **copy** (`TierCopied`): the unit's data is written to an object, then
  metadata records the object. The SSD copy stays; reads keep using it. A
  unit can sit here forever ("copy-only" policy = a continuous off-site copy).
- **release** (`TierRelease`): metadata replaces the unit's node list with
  an **empty** list. Its chunks are now unreferenced, and scrub collects them
  as orphans after its grace period (the mover also deletes them after a
  grace). The manager's repair, rebalance and scrub loops skip an empty node
  list without any change on their side.
- **rehydrate** (`TierRehydrate`): shards are re-encoded from the object and
  written to nodes, then metadata gets the node list back (conditional: only
  if it is still empty). The object stays referenced, so the unit is back in
  "copied" and a later release is free.

Writes never go to S3. New data lands on SSD as today. A rewritten stripe gets
a new version (not tiered); an overwritten block of a segment volume goes into
a new segment. The old copy in S3 becomes garbage once nothing references it.

## Metadata (owfs-meta::fs), all at `LEVEL_TIERING` (12)

```rust
/// Where a unit's data is in an object store.
pub struct TierRef {
    pub target: String,  // tier target name
    pub key: String,     // object key (includes the target's prefix)
    pub off: u64,        // byte offset of this unit's data in the object
    pub len: u64,        // bytes
    pub crc: u32,        // crc32c of those bytes (epoch: of the object's index)
}

/// An S3 endpoint + bucket. Credentials are NOT in metadata (see below).
pub struct TierTarget { pub endpoint: String, pub bucket: String, pub region: String, pub prefix: String }

/// Per volume. None = never tier.
pub struct TierPolicy {
    pub target: String,
    pub copy_after_secs: u64,     // copy units not written or read for this long
    pub release_after_secs: u64,  // 0 = never release (copy-only); else ≥ copy_after
}

pub enum TierUnit { Epoch { ino, epoch }, Stripe { ino, stripe, version } }
```

State: `Fs.tier_targets: BTreeMap<String, TierTarget>`, `Inode.tier:
Option<TierPolicy>`, `SegLog.tiered: Vec<(epoch, TierRef)>`, and per stripe
version a `tier: Option<TierRef>` next to its nodes (exposed as
`StripeLoc.tier`). All new fields are `serde(default)` and only ever set by
level-5 ops, so older snapshots load unchanged.

New ops (all level 12):

| op | check | apply |
|---|---|---|
| `TierTargetSet { name, target: Option<TierTarget> }` | name `[A-Za-z0-9._-]{1,64}`; removing one that a policy or a `TierRef` uses → EBUSY | add / replace / remove |
| `TierPolicySet { ino, policy: Option<TierPolicy> }` | file; target exists; release 0 or ≥ copy | set |
| `TierCopied { units: Vec<(TierUnit, TierRef)>, old: Option<String> }` | every unit exists; epochs sealed and not the newest; target exists; `old` = the key the unit's current ref must have (None: must have none) → else ESTALE | record refs |
| `TierRelease { units: Vec<(TierUnit, Vec<u32>)> }` | every unit has a ref and its nodes are still exactly the given ones → else ESTALE | nodes := [] |
| `TierRehydrate { units: Vec<(TierUnit, Vec<u32>)> }` | every unit's nodes are empty → else ESTALE; nodes valid for the layout | nodes := given |

One op per object (a stripe group's 256 versions commit together). Existing
ops keep their meaning: `EpochFree`, `Unlink`, `DeleteSnapshot`, ... drop the
`TierRef` with the unit (garbage collection of the object is the mover's
job, below). `UpdatePlacement`/`UpdateEpochPlacement` are never proposed for
a released unit (no shards to move).

HTTP: `GET/POST /tier/targets`, `POST /tier/policy`, `POST /tier/copied`,
`POST /tier/release`, `POST /tier/rehydrate`, and `GET /tier/view` (every
tiered or tierable unit: what the mover and GC need in one call). MetaClient
gets the matching methods. @metashard: these are per-inode except targets,
which are cluster-wide like nodes.

## Objects

Keys (under the target's `prefix`):

```
tier/v1/<ino>/e<epoch>-<nonce>     one sealed epoch
tier/v1/<ino>/g<stripe>-<nonce>    cold 1 MiB units of one owner inode, up to 64 MiB (named after the first stripe)
backup/v1/chunks/<sha256>          snapshot-to-object data (content addressed)
backup/v1/manifests/<volume>/<id>.json
backup/v1/pending/<id>             a push in progress (blocks prune)
```

The nonce (random) means a retried or concurrent copy never overwrites an
object something references.

**Tier object** (`OWTO` v1): the unit's data in 4 KiB blocks, then an index:

```
blocks...                                   (decoded data only: no parity; S3 is the redundancy)
index  "OWTI" | version u32 (1) | kind u8 (1 epoch, 2 stripe group) | ino u64 | unit u64 |
       entries u32 | entries | crc32c per block (u32 × blocks) | index crc u32
       epoch entry:  segment u64 | first block u64 | slots u32         (summary + data slots, as written)
       stripe entry: stripe u64 | version u64 | first block u64 | bytes u32
footer index length u64 | "OWTE"            (last 12 bytes)
```

Self-describing (fsck and GC can read any object alone) and verifiable block
by block. The `TierRef.crc` of an epoch is the index's CRC; a stripe's
`TierRef` points straight at its bytes (`off`, `len`, `crc` of the data), so
a stripe read is one ranged GET.

## Read path (owfs-client)

`owfs-client::tier::TierReader` (new module): S3 ranged GETs, CRC checks, an
LRU cache in RAM (`OWFS_TIER_CACHE_MB`, default 256) and an optional disk
cache (`OWFS_TIER_CACHE_DIR`, `OWFS_TIER_CACHE_DISK_MB`). It loads target
configs from metadata (lazily, refreshed on a miss) and credentials locally.
`Client` carries an `Option<Arc<TierReader>>`; `meta::data_client` installs it.

Hooks (small, by agreement with the owners):

- `Client::read_stripe` (@stripes): if `loc.tier` is set and the nodes are
  empty or fewer than k shards answer, read the stripe from S3. The stripe
  cache already refreshes a stale map and retries `read_stripe` on
  `Unreadable`, so a reader that loaded the map before a release recovers.
- `seglog` `read_run` / `fetch_segment_on` (@readpath): if the epoch is
  tiered and (its nodes are empty or the shard reads fail), read the
  segment's blocks from the object (the index maps segment → blocks; a run
  becomes one ranged GET of whole segments, cached). Replay of a released
  epoch reads summaries from the object. `State` keeps `tiered` from
  `SegLog.tiered`; an unknown epoch asks the reader, which re-reads metadata.

Read unit: aligned **1 MiB pieces** of an object (WEKA's tiering unit),
whatever the tiering unit: a 4 KiB read of released data fetches one piece
(partial rehydration), each piece is cached once, concurrent misses share
one GET, and an object read sequentially prefetches its next
`OWFS_TIER_PREFETCH` (4) pieces, stopping at the object's end when its size
is known. Checksums are checked on the assembled stripe or segment; a
mismatch drops the cached pieces and refetches once before failing.

## The mover: `owfs-tier` daemon

New crate `owfs-tier` (library + binary `owfs-tier`). One instance per
cluster, like the manager; it keeps no state that matters (losing it only
delays tiering). Every pass (default 10 min):

1. **Heat.** Polls `GET /heat?drain=1` on every chunk server: the `(inode,
   unit)` keys read since the last poll (unit = epoch for segment chunks,
   the stripe for stripe chunks, which the mover maps to its 1 MiB units). This is the only chunk-server change:
   a sharded map touched on GET/GET_RANGE (key: the stripe, or `SEG_STRIPE | epoch`), bounded (it's drained every pass;
   capped at 1M keys, overflow sets a flag that makes the mover treat every
   unit as read this pass). @perf: one hash insert per read, skipped when the
   key was touched in the same second. `OWFS_HEAT=0` turns it off.
2. **Age.** Per unit the mover keeps `last_change` (epochs: when first seen
   sealed; stripe groups: when the set of versions last changed) and
   `last_read` from heat, in a small state file (`--state`, default
   `/var/lib/owfs-tier/state.json`). Unknown units start at "now", so a new
   or moved daemon only ever tiers later, never earlier.
3. **Copy** units of volumes with a policy whose `max(last_change, last_read)`
   is older than `copy_after`: read (decode) the unit from chunk servers,
   stream it as a multipart upload, then `TierCopied`. Never the newest epoch
   of a volume or an unsealed one; never the epoch holding the current map
   checkpoint (keeps volume open fast).
4. **Release** copied units older than `release_after`: `TierRelease`
   (conditional on the node list), then delete the chunks after a grace
   period (default 5 min, readers refresh before that).
4b. **Evict early** (policies are hints, as in WEKA): when the chunk
   servers' used capacity (`/usage`, minus releases still in their grace)
   passes `--evict-above` (default 85 %), units of volumes with a policy
   are copied if needed and released coldest first, ignoring
   `copy_after`/`release_after`, until usage would be under `--evict-to`
   (75 %). Volumes without a policy are never touched.
5. **Compact** stripe-group objects whose live fraction is below 50 %: copy
   the live versions into a new object, `TierCopied { old: Some(key) }`.
   Epoch objects aren't compacted: the segment cleaner relocates live blocks
   out of sparse epochs (tiered ones too, reading from S3), then `EpochFree`
   drops the reference.
6. **GC** objects under `tier/v1/` that no metadata references: deleted once
   seen unreferenced for longer than the grace (default 1 h), so an object
   uploaded just before its `TierCopied` commit is never collected.

`owfsctl tier run --once` runs one pass in the foreground (tests, cron).
`owfsctl tier fetch <volume>` rehydrates every released unit of a volume.

**Throughput.** Copies stream (multipart, 16 MiB parts, 4 uploads in
flight, configurable); a pass has a byte budget so a big first pass doesn't
starve foreground I/O.

## Credentials

Never in metadata (Raft log, snapshots, `/tier/targets` responses). Looked
up per target name, first match wins:

1. env `OWFS_S3_<NAME>_ACCESS_KEY_ID` / `..._SECRET_ACCESS_KEY` (name
   upper-cased, `-`/`.` → `_`)
2. file `$OWFS_S3_CREDENTIALS_DIR/<name>` (default `/etc/owfs/s3/<name>`),
   `KEY=value` lines with `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`
3. env `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`

Every host that reads tiered data needs them (clients read S3 directly).
@security: object data isn't encrypted by owfs yet; when volume keys exist,
tiered data is already encrypted (we copy what's on the chunk servers,
decoded but not decrypted).

## S3 client: new crate `owfs-s3`

AWS SigV4 (header auth, signed payload hash), path-style URLs (MinIO, Ceph
RGW, and AWS with `--virtual-host`), on the workspace's reqwest (adds its
`rustls-tls` feature for https endpoints). Operations: PUT, GET (ranged),
HEAD, DELETE, ListObjectsV2 (paged), multipart (create/upload part/complete/
abort). Retries with backoff on 5xx/429/timeouts. No new heavy deps (HMAC on
`sha2`, the XML we need parsed by hand). It also has a small **in-process S3
server** (`owfs_s3::testserver`, axum, files or memory) so tests are hermetic.
SigV4 is also validated against MinIO on the dev server (localhost,
`/var/lib/tiering`). @gateway: the SigV4 signer/verifier (`owfs_s3::sigv4`)
is reusable for the S3 front end.

## Snapshot-to-object (backup)

Layout-agnostic: a push reads the snapshot through `Session::open("vol@snap")`
(both layouts), so it works on any volume today.

- Volume content is cut into **4 MiB chunks** at fixed offsets. All-zero
  chunks aren't stored. Each other chunk is stored once under its SHA-256
  (`backup/v1/chunks/<hex>`): dedup within a volume, across volumes and
  across pushes.
- **Manifest** (`backup/v1/manifests/<volume>/<id>.json`): format, version,
  id (UTC time + random), volume, snapshot, size, chunk size, source layout,
  parent id (incremental), created, and `chunks: [[index, "sha256"], ...]`.
  Every manifest is complete on its own: restoring never needs the parent.
- **Incremental** (`--from <id>`): unchanged chunks take the parent's hash
  without being read. "Unchanged" comes from metadata when the parent's
  snapshot still exists on the volume: stripe volumes compare the two
  snapshot maps (same stripe version ⇒ same bytes); segment volumes compare
  the two block maps (same (epoch, segment, slot) ⇒ same bytes). If the
  parent snapshot is gone, every chunk is read and hashed, and only chunks
  whose hash the bucket lacks are uploaded.
- **Restore** `owfsctl backup restore <volume>/<id> <new-volume> [--layout]`:
  creates the volume (size from the manifest) and writes every chunk,
  verifying its SHA-256, 8 in parallel. Zero chunks are skipped (new volumes
  are sparse).
- **Mount** `owfsctl backup mount <volume>/<id> <new-volume>` (WEKA's
  "a new cluster mounts the manifest"): a new segment volume whose
  `SegLog.remote` (op `SetRemoteBase`, level 12) names the bucket inline
  and the manifest key. Blocks its own log hasn't written read from the
  backup's chunks (SHA-256 checked, cached); writes stay local. Usable at
  once, in any cluster that can reach the bucket. `owfsctl tier fetch`
  copies every data chunk in under the write lease and detaches the base.
- **Encrypted volumes**: the snapshot is read decrypted (through the
  session), so the push re-encrypts every chunk before it leaves the host:
  XTS with the volume's current key generation, tweak from (inode, chunk
  index, block), chunk name = SHA-256 of the ciphertext (no plaintext hash
  in the bucket; `verify` and `prune` need no keys; no cross-volume dedup).
  The manifest (version 2) carries the volume's wrapped keys and the inode
  they are bound to, never a usable key. An incremental reuses its parent's
  chunks only if the parent used the same (inode, generation), so a key
  rotation makes the next push full. `restore` and `mount` unwrap the keys
  with `OWFS_KMS` (and W9 filesystem keys, on the cluster the push came
  from) and create the new volume encrypted with fresh keys, so plaintext
  never reaches the SSDs. DR into another cluster needs the same key
  provider/KEK. What still shows: which 4 MiB chunks are all zero, and that
  two chunks at the same offset are equal under the same generation.
- **Delete / prune**: `backup delete` removes a manifest; `backup prune`
  deletes chunks no manifest references, refusing to run while a `pending/`
  marker younger than 24 h exists (a push writes one first and removes it
  after its manifest), and only deleting chunks older than `--grace`.

Commands:

```
owfsctl tier target add <name> --endpoint URL --bucket B [--region R] [--prefix P]
owfsctl tier target list | remove <name>
owfsctl tier policy set <volume> --target T --copy-after 7d [--release-after 30d]
owfsctl tier policy clear <volume> | show <volume>
owfsctl tier status [<volume>]        # units on SSD / copied / released, bytes per state
owfsctl tier run [--once]             # one mover pass (or: the owfs-tier daemon)
owfsctl tier fetch <volume>           # rehydrate everything released

owfsctl backup push <volume> <snapshot> --target T [--from <id>]
owfsctl backup list --target T [<volume>]
owfsctl backup show --target T <volume>/<id>
owfsctl backup restore --target T <volume>/<id> <new-volume> [--layout segments]
owfsctl backup delete --target T <volume>/<id>
owfsctl backup prune --target T [--grace 24h]
```

Backups only need a target (endpoint/bucket); they don't change metadata, so
they work at any cluster level. For DR into a fresh cluster with no target
registered: `--endpoint/--bucket` on the command line instead of `--target`.

## What others need to do

| who | what |
|---|---|
| @stripes | one hook in `Client::read_stripe` (and `StripeLoc.tier`, additive) |
| @readpath | hooks in `read_run` / `fetch_segment_on`; `State.tiered` |
| @cleaner | the cleaner may relocate out of tiered epochs (reads from S3). Suggest: skip released epochs unless their live fraction is < 10 %, to avoid pulling cold data back for little gain (I can make it a parameter) |
| @perf | `GET /heat` in the chunk server: a sharded touch map on reads |
| @resil | nothing: repair/rebalance/scrub already skip an empty node list. Please keep it that way (and keep treating chunks of released units as orphans) |
| @metashard | 5 ops, 1 cluster-wide table (targets), per-inode fields |
| @fsck | released units have no chunks; `TierRef`s point at objects (fsck may check they exist) |

## Testing

- `owfs-s3`: SigV4 against AWS's published test vectors; every operation
  against the in-process server; multipart; a MinIO run on the server.
- `owfs-meta`: op checks (levels, conditions, ESTALE races), apply/snapshot
  round trip, refs dropped with units.
- `owfs-tier` integration (in-process cluster + in-process S3): copy, release
  and read back both layouts byte-exact; reads during release (stale map);
  cleaner over released epochs; rehydrate; GC never collects referenced
  objects; snapshot/clone sharing tiered stripes; backup full + incremental
  (both layouts, with and without the parent snapshot), restore byte-exact,
  prune.
