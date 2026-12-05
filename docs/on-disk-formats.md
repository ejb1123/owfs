# On-disk and wire formats

Everything owfs persists or sends between nodes, how each is versioned, and
how to change one without a reformat. All integers are little-endian. CRCs
are CRC-32C.

## Compatibility rules (`owfs-core::format`)

Device superblocks carry a **major version** and three **feature masks**:

| mask | a binary that doesn't know a bit set here... | use it for |
|---|---|---|
| `compat` | ignores it | hints old code can safely miss |
| `ro_compat` | may read, must not write | structures old code reads correctly but would corrupt by writing |
| `incompat` | refuses to open | anything old code would misread |

Each binary declares a `Support { oldest, current, known }` per structure.
Opening checks, in order: version newer than `current` → refuse ("upgrade
owfs"); older than `oldest` → refuse ("run the upgrade tool from an older
release"); unknown `incompat` bit → refuse; unknown `ro_compat` bit →
read-only. Devices from before the masks existed have zeros there, which
means "no features".

**Changing a format:** add a feature bit to the weakest safe mask, teach the
binary that bit (`known`), and set it when formatting (or when first using the
feature on an existing device). Bump the major version only for changes no
feature bit can express, and ship an offline converter with it.

## Chunk store device (`owfs-chunkserver::store`)

`SUPPORT = { oldest: 2, current: 3, known: none }`. New devices are v3; v2
devices still open. Both start with the same superblock prefix: magic
"OWBDEV01" at 0, version u32 at 8, block size u32 at 12, feature masks at
44..68, `created_by` [32] at 68, CRC at 4092. Check a device offline with
`owfs-chunkserver --device <dev> --inspect`; a running server reports the
same at `GET /format`. Unknown `ro_compat`: reads served, writes and deletes
fail with `ReadOnly` (HTTP 503, wire status 8).

### v3 (extents, per-block checksums)

```
block 0      superblock: max chunk u64 @16 | index region length u64 @24 |
             data offset u64 @32 | data end u64 @100   (+ common prefix)
block 1, 2   index hard state A/B (newest valid counter wins):
             "OWXH" | counter u64 @4 | active region u8 @12 | region gen u64 @16 | crc @60
region 0/1   index log (each dev/128, 64 KiB..4 GiB)
data         extents, allocated in 4 KiB blocks
```

Chunk extent = header block + payload padded to whole blocks:

```
"OWCH" | version u16 | inode @8 | stripe @16 | stripe version @24 | shard index @32 |
payload length u32 @36 | blocks u32 @40 | CRC32C per block @64 (≤1007) | header crc @4092
```

Each block's CRC covers its payload bytes (a short last block as is).

Index log record, 64 B, appended in order, 64 per 4 KiB block:

```
"OWIR" | kind u8 (1 put, 2 delete) | shard index u8 | seq u64 @8 | inode @16 | stripe @24 |
stripe version @32 | extent start block u64 @40 | payload length u32 @48 |
header crc u32 @52 | chain u32 @56 | record crc @60
```

`chain` is the previous record's CRC (the first record of a region use is
seeded from the region generation). Replay stops at the first record that
fails magic/CRC/chain/sequence. A put supersedes earlier puts of the same
chunk and earlier chunks whose extents it overlaps; if one chunk has several
surviving puts the newest whose data verifies wins. Compaction writes the
live index into the other region with generation + 1, then flips the hard
state.

### v2 (fixed slots)

```
block 0      superblock: slot size u64 @16 | slot count u32 @24 | table offset u64 @28 |
             data offset u64 @36   (+ common prefix)
table        slot count × 64-byte entries (all zero = free)
slots        slot count × slot size
```

Slot table entry: `"OWSE" | len u32 @4 | inode @8 | stripe @16 | generation @24 |
payload crc @32 | shard index @36 | stripe version @40 | entry crc @60`.

**Migrating v2 → v3:** `owfsctl node out <id>`, wait for the manager to
rebuild, reformat the drive, `owfsctl node add`. No in-place converter.

## Metadata journal device (`owfs-meta::journal`)

Major version **4** (also in the magic). `SUPPORT = { oldest: 4, current: 4, known: none }`.
The metadata service must write its journal, so an unknown `ro_compat` bit
refuses too.

```
block 0   superblock
  0   magic "OWJRNL04"
  8   journal id u64 (random per format)
  16  version u32 (0 = written before this field: means 4)
  24  features: compat, ro_compat, incompat (u64 each)
  48  created_by [32]
  4092 crc
block 1,2 hard state slots A/B (newest valid counter wins):
  0 "OWHS" | 4 counter u64 | 12 term u64 | 20 vote u32 (MAX = none) | 24 commit u64 |
  32 active region u8 | 40 region generation u64 | 60 crc
then      region 0 and region 1 (halves of the rest)
record    48-byte header + payload, padded to 4 KiB blocks:
  0 "OWJR" | 4 len u32 | 8 seq u64 | 16 journal id u64 | 24 payload crc u32 |
  28 prev chain u32 | 32 epoch u64 | 40 kind u8 (0 entry, 1 snapshot) | 44 header crc
```

Payloads are JSON: entries are Raft `Entry { term, op }`, snapshots are
`SnapshotBlob { term, fs: FsSnapshot }`.

## Metadata schema: cluster feature level (`owfs-meta::fs`)

The JSON payloads evolve two ways:

- **Additive fields** use `#[serde(default)]`, so old records still parse.
  (Example: `FsSnapshot.level` is absent in older snapshots and reads as 1.)
- **New op kinds or changed meaning** need the **cluster feature level**, a
  number in the replicated state. `Op::min_level()` says which level an op
  needs; `check` refuses ops above the current level (`EOPNOTSUPP`).

The level only goes up, through `Op::SetLevel`, which the leader proposes
only when every metadata server is reachable and reports supporting it
(`/raft/status` → `max_level`). An old binary therefore never sees an entry it
can't parse. If one runs anyway (a downgrade), it refuses to start or, on
reaching the raise in the log, halts: stops applying, serving and running for
leader, and reports why.

| level | adds |
|---|---|
| 1 | baseline: every op up to and including `SetLevel` |
| 2 | `SetNodeDomain` (failure domains); `NodeInfo.domain` |
| 3 | `SegInit`, `EpochStart`, `MapCheckpoint`, `UpdateEpochPlacement`, `EpochFree`; `EpochStart.seal`, `SegLog.sealed` (segment-log volumes); `Inode.seg` |
| 4 | `Clone` of a segment volume (linked clone: `Inode.origin` on a segment volume, whose unwritten blocks read from the origin snapshot). Same op, new meaning, so it's gated in `check` by the level rather than `min_level` |
| 11 (`LEVEL_EVENTS`) | `Event` (cluster event log). `FsSnapshot` gains `events` and `event_seq`, both `serde(default)` and omitted when empty, so snapshots without events are byte-identical to before. *Placeholder number (`events::LEVEL_EVENTS`), assigned at merge |
| 5 (`LEVEL_DRAIN`) | `SetNodeDrain`, `RemoveNode`, `UpdateWalPlacement` (online drain and removal of chunk servers); `NodeInfo.draining` and `FsSnapshot.node_floor`, both omitted when unset so snapshots without them encode exactly as before |

| 6 (`LEVEL_POSIX`) | `MkNode`, `Link`, `SetAttrs`, `SetXattr`, `RemoveXattr`, `Rename2`, `Orphan`, `Reap`; `Kind` `symlink`/`fifo`/`socket`/`chardev`/`blockdev`; `Inode.posix` (`uid`, `gid`, `atime_ns`, `change`, `gen`, `rdev`, `target`, `xattrs` with base64 values; absent = all defaults); `change` counting by every op (only from this level on, so replicas agree); `Unlink`/`Rename` decrement `nlink` (files only reach `nlink > 1` through `Link`, so older entries replay the same) |

| 7 | `LEVEL_TENANCY`: `TenantCreate/Update/Delete`, `FsCreate/Update/Delete`, `CredCreate/Delete`; new inodes numbered in their parent's filesystem (`ino = fs << 40 \| local`); `EDQUOT` from ops that add inodes or grow files, `EXDEV` from `Rename`/`Clone` across filesystems |
| 8 (`LEVEL_FILE_LAYOUT`) | `Create` with a layout other than the metadata server's default (`NameReq.layout`; per-volume EC such as 16+2), filesystem default layouts, and `Create.layout` validated (1..=16 data, 1..=4 parity, chunk 4 KiB..=1 MiB in 4 KiB steps). Same op, new meaning: gated in `check` and by the leader, not `min_level`. Older clients decode every file with the cluster layout, so upgrade every binary first |
| 8 (`LEVEL_FILE_LAYOUT`) | `Create` with a layout other than the metadata server's default (`NameReq.layout`; per-volume EC such as 16+2), and `Create.layout` validated (3..=16 data, 2..=4 parity, chunk 4 KiB..=1 MiB in 4 KiB steps). Same op, new meaning: gated in `check` and by the leader, not `min_level`. Older clients decode every file with the cluster layout, so upgrade every binary first |
| 9 (`LEVEL_REDUCE`) | `SetReduce`: per-volume data reduction (`SegLog.reduce`; packed units, references, map checkpoint v2). From this level writers emit segment summary v2 with per-block integrity tags for every segment volume (`LEVEL_BLOCK_CRC` = the same level) |
| 18 (`LEVEL_FILE_SEGS`) | `FlogCreate`, `FileWrite`, `FilePunch`, `FileRelocate` (packed files in shared file logs, P3); `FsSnapshot.files = {flogs, maps}` (absent = none); `EpochFree` of a file-log epoch refused while it holds live blocks; `CommitStripes`/`SegInit` refused on a packed file |
| 10 (`LEVEL_ENCRYPTION`) | `SetVolumeKeys`; `Inode.crypt` (encrypted volumes); `CommitStripes` on an encrypted inode requires each version's low byte to be a live key generation. At this level the metadata service refuses requests without `x-owfs-features: crypt1` (412 `EUPGRADE`), except `/health`, `/config`, `/raft/*`, `/cluster/*` |

| 10 (`LEVEL_ENCRYPTION`) | `SetVolumeKeys`; `Inode.crypt` (encrypted volumes); `CommitStripes` on an encrypted inode requires each version's low byte to be a live key generation. `EpochStart.key_gen` / `SegLog.epoch_keys` (encrypted segment volumes). At this level the metadata service refuses requests without `x-owfs-features: crypt1` (412 `EUPGRADE`), except `/health`, `/config`, `/raft/*`, `/cluster/*` |
| 7 (`LEVEL_TENANCY`) | `TenantCreate/Update/Delete`, `FsCreate/Update/Delete`, `CredCreate/Delete`; new inodes numbered in their parent's filesystem (`ino = fs << 40 \| local`); `EDQUOT` from ops that add inodes or grow files, `EXDEV` from `Rename`/`Clone`/`Link`/`Rename2` across filesystems |
| 14 (`LEVEL_FS_KEYS`) | `FsSetKeys`; `Filesystem.crypt` = `{fmt: 1, keys: [{gen, provider, kek, wrapped (base64), retired}], encrypt_new}` (per-filesystem keys wrapped by the KMS, W9; omitted when unset) |
| 12 (`LEVEL_TIERING`) | `TierTargetSet`, `TierPolicySet`, `TierCopied`, `TierRelease`, `TierRehydrate`, `SetRemoteBase` (`SegLog.remote`: a mounted backup); `Inode.tier`, `SegLog.tiered`, `StripeLoc.tier`, `FsSnapshot.tier_targets` and `.tiered` (all serde-default, absent until used). A unit with a tier ref and an **empty node list** is released: its data is only in the object store |
| 15 (`LEVEL_DRIVE`) | `SetNodeDrive`, `EjectNode`, `SetNodeHold`, `SetEjectPolicy` (drive health, auto-eject; docs/design-drive-health.md). `NodeInfo.drive` = `{model, serial, wwid, slot}`, `NodeInfo.eject` = `{reason, since}`, `NodeInfo.hold`; `FsSnapshot.eject_policy` = `{faulty, slow}`. All serde-default and omitted when unset/default, so existing snapshots encode as before. `EjectNode` with a reason sets `draining` (same `keep` check as `SetNodeDrain`); without one it clears both |

| 13 (`LEVEL_FENCING`) | `LeaseFence { ino, holder }`; `Inode.lease_gen`, `Inode.lease_holder` (absent = 0 / ""); `fence: Option<u64>` on `CommitStripes`, `WalStart`, `EpochStart`, `MapCheckpoint`, `SegSnapshot` and their requests (serialized only when set). A fenced op whose generation isn't the inode's current one is refused (`ESTALE`). The leader fences when a lease goes to a different holder than the recorded one; `LeaseResp.gen` hands out the generation. Below the level the server strips fences. See design-fencing.md |
| 16 (`LEVEL_MEMBERSHIP`) | `ConfChange { members: [{id, url, voter}] }`: a Raft configuration (takes effect when appended). `SnapshotBlob.members` (absent = the `--peer` bootstrap list); `AppendReq.leader_url`, `VoteReq.transfer`, `RaftStatus.members`/`config_index` (all serde default) |
| 17 (`LEVEL_METASHARD`) | Sharded metadata: `GlobalSync`, `GroupCreate`, `GroupMembers`, `MoveBegin/Commit/Abort/End` (root), `BucketFreeze/Unfreeze/Drop/Import/Activate`, `TxnPrepare/Commit/Abort` (participants), `TxnBegin/Decide/End` (root). `FsSnapshot` gains `group`, `own`, `frozen`, `importing`, `remote`, `bucket_next`, `global`, `txns`, `coord`, `next_txn` (absent = a single group owning everything). Ops on keys a group doesn't serve are refused (`EWRONGGROUP`, or `ECROSSGROUP` when only some are). Clones get a number in their source's bucket. Integer-keyed maps in `ShardMap`/`Ownership` are lists of pairs. See design-metashard.md |
| 19 (`LEVEL_STRIPE_CRC`) | `CommitStripes` whose `StripeWrite`s carry `crcs` (CRC32C of each shard as written, by shard index); stored per stripe version and returned as `StripeLoc.crcs`; `FsSnapshot.stripe_crcs = [(owner, stripe, version, [crc...])]`. All serde-default, omitted when empty; below the level the leader strips them. Clients treat a shard whose bytes don't match as missing (W1) |
| 21 (`LEVEL_FILE_CRYPT`) | Encrypted POSIX files and file logs. `MkNode.crypt` and `FlogCreate.crypt` (serde default): the new inode's `Inode.crypt`. In a filesystem with `encrypt_new`, a regular file's `MkNode` without `crypt` is refused, and `FileWrite` of a file with keys (or of any file there) needs a log with keys. Below the level, a `crypt` on either op is refused. Keys are usually **derived**: `VolKey { provider: "fs-derived", kek: "<fs>/<fs gen>", wrapped: "ZGVyaXZlZA==" }`, key = HKDF(`fs key`, ino) (`owfs_crypt::kms::file_key`). An encrypted log's epochs carry `EpochStart.key_gen` and its data slots are AES-XTS ciphertext (below) |

`MAX_LEVEL` in `fs.rs` is the highest level this build supports.

ACL xattrs (`system.posix_acl_access` / `_default`) use Linux's xattr
encoding (version 2, `tag u16 | perm u16 | id u32` LE), stored in canonical
(sorted) form; an access ACL equivalent to the mode is not stored.
Orphans (open files whose last name was removed) are inodes with `nlink 0`
until `Reap`; fsck must treat them as live. Locks, sessions and open
references are leader soft state (not journaled).
### Tenancy state (`FsSnapshot.tenancy`, `FsSnapshot.fs_next`)

Both `#[serde(default)]`: a snapshot without them loads as one tenant and one
filesystem, both "default" (id 0), holding every existing inode. Inode
numbers carry their filesystem in the top 24 bits, so filesystem 0's inodes
(all below 2^40) are exactly the numbers from before filesystems existed.
`tenancy = {tenants, filesystems, credentials, next_tenant, next_fs,
next_cred}`; credentials store only the hex SHA-256 of their secret.
`fs_next = [(fs, next local inode)]` for filesystems other than 0. Usage
counters are derived on load, never stored. See
[design-tenancy.md](design-tenancy.md).

## Encrypted volumes (`owfs-crypt`, docs/design-security.md)

`Inode.crypt = { fmt: 1, cipher: "aes-256-xts", keys: [{gen, provider, kek,
wrapped (base64)}] }`. Data blocks are XTS-AES-256 with tweak
`block u24 LE | first 13 bytes of SHA-256("owfs-xts-v1" | ino | stripe |
version)` over the chunk family they are stored in (stripes: block =
offset in the stripe / 4096). Encrypted stripe versions carry the key
generation in their low byte. Chunk contents are otherwise unchanged
(length-preserving); the chunk store never sees the difference.

Encrypted segment volumes: `SegLog.epoch_keys = [(epoch, gen)]` (omitted
when empty) records the key generation of each live epoch, set by
`EpochStart.key_gen` (required on an encrypted volume, refused on a
plaintext one; `EpochFree` drops the entry). Only the data slots of data
segments are encrypted: family `(ino, SEG_STRIPE | epoch, version = segment)`,
block = slot number within the segment. Summaries and map/checkpoint
segments stay plaintext, so replay, repair and fsck need no keys.
Integrity tags (`FEAT_TAGS`) of an encrypted segment are stored masked:
`crc32c(plain 4K) ^ VolumeCipher::tag_mask(gen, family, tag index)` with the
epoch's key generation and the segment's family (an AES PRF under the
generation's tag key; a one-time pad, as a segment's place is written once).
No flag: an epoch with a key generation has masked tags. A CRC of plaintext
in a plaintext summary would let anyone holding the shards confirm guesses
of block contents. Keyless tools (fsck, rebuild, tiering) don't check tags.

## Segment-log volumes (client → chunk servers)

A volume with `Inode.seg` (created with `owfsctl volume create --layout
segments`) is a log of erasure-coded segments; see `owfs-client::seglog` and
[design-4k-placement.md](design-4k-placement.md).

Metadata (`Inode.seg`): `epochs: [(epoch, nodes)]` (k data then m parity
node ids per epoch, epochs numbered from 1 at apply time) and `checkpoint:
{epoch, first_seg, nsegs, bytes}`.

Chunks: shard `i` of segment `s` (from 1) of epoch `e` is
`ChunkId { inode, stripe: SEG_STRIPE (1<<62) | e, version: s, index: i }`.
Every one of the k + m shards is stored; a data shard with no blocks is a
zero-length chunk.

Segment slots are 4 KiB blocks laid out row by row: slot `j` is block
`j / k` of shard `j % k`. Parity covers the rows used (rows = ⌈slots / k⌉);
data shards store only their own rows. The first slots are the summary:

```
"OWSG" | version u8 (1) | kind u8 (0 data, 1 map) | ino u64 @8 | epoch @16 | segment @24 |
slots u32 @32 | summary blocks u32 @36 | entries u32 @40 | map bytes u64 @44 |
crc32c @60 (over the summary blocks with this field zero) |
entries @64, 16 B each: lba u64 | count u32 | flags u32 (1 = hole)
```

A data entry takes the next `count` data slots after the summary, in order;
a hole entry takes none and maps its blocks to zeros. Map segments carry a
slice of the checkpoint in their data slots.

**Summary v2** (data segments, from `LEVEL_BLOCK_CRC` or with reduction; see
[design-reduce.md](design-reduce.md)): version 2, `features u16 @6`
(bit 0 = integrity tags), `tags u32 @52`; `entries` counts 16-byte words.

```
word 0: lba u64 | count u32 | flags u32
flags:  bit 0 hole | bit 1 packed | bit 2 ref (one more word) | bits 4..7 algorithm (1 lz4, 2 zstd) |
        bits 8..11 unit blocks - 1, bits 12..15 first block (ref to a packed unit) | bits 16..31 compressed length
word 1 (ref): epoch u64 | segment u32 | slot or byte position u32
then:   tags × CRC32C of each stored block's logical 4 KiB (plain slots in order, then packed units' blocks)
slots:  [summary][plain data slots][packed area: compressed units back to back, padded to a slot]
```

A packed entry is one compressed unit of `count` (1..16) blocks: the next
`clen` bytes of the packed area. A ref maps `count` blocks to blocks stored
in an earlier segment (or earlier in this one). Unknown versions, flags or
feature bits make the summary undecodable (never guessed at).

Map checkpoint (concatenated data slots of the `nsegs` map segments,
truncated to `bytes`):

```
"OWMC" | version u32 (1) | extents u64 | (lba u64 | len u64 | kind u8 + slot u32 << 8 as u64 |
epoch u64 | segment u64) × extents | crc32c of everything before
```

Version 2 (only when some extent is in a compressed unit): 48-byte records,
the v1 fields plus `aux u64`; kind 2 = packed, `slot` field = byte position,
`aux = clen | alg << 16 | ulen << 24 | idx << 32`. After the records,
`ntags u64 | ntags × u32` (integrity tags of live blocks; currently 0),
then the CRC.

**File-log segments** (`LEVEL_FILE_SEGS`, `owfs-client::flog`, see
[design-posixfs.md](design-posixfs.md) §3): the chunk ids, slots and
summary header of a segment volume, with `ino` = the file log's inode,
version 2 and `features` bit 1 (`FEAT_FILE_ENTRIES`). Each entry is two
words: `file block u64 | count u32 | flags u32 (0)`, then `file ino u64 |
0 u64`. Entries take consecutive data slots in order, as plain data entries
do; no holes, no packing, no tags yet. A file log has no checkpoints and is
never replayed: the mapping is in metadata (`FsSnapshot.files.maps`: per
file, `[(file block, {len, log, epoch, seg, slot})]`), and the summary only
lets repair, scrub and fsck decode the segment and name its owners.
An encrypted file log (`LEVEL_FILE_CRYPT`) stores its data slots as
AES-256-XTS ciphertext with the key generation its epoch names
(`SegLog.epoch_keys`). The tweak is the same as for an encrypted segment
volume's slots: family (log ino, `SEG_STRIPE | epoch`, segment), block =
slot. Summaries are plaintext.

Replay: checkpoint (if any), then every later segment in (epoch, segment)
order, moving to the next epoch at the first segment with fewer than k
shards or a summary that doesn't check out.

## Tier objects (client → S3; docs/design-tiering.md)

One object per sealed epoch (`<prefix>tier/v1/<ino>/e<epoch>-<nonce>`) or
per pack of cold ~1 MiB units of one owner inode, up to 64 MiB
(`.../g<first stripe>-<nonce>`):

```
blocks (4 KiB, decoded data only: no parity) | index | index length u64 | "OWTE"
index  "OWTI" | version u32 (1) | kind u8 (1 epoch, 2 stripe group) | 0u8 x3 | ino u64 @12 | unit u64 @20 |
       entries u32 @28 | blocks u32 @32 | entries @36 | crc32c per block (u32 x blocks) | crc32c of the index so far
  epoch entry  (24 B): segment u64 | first block u64 | slots u32 | 0u32
  stripe entry (32 B): stripe u64 | version u64 | first block u64 | bytes u32 | 0u32
```

An epoch's slots are stored exactly as the writer laid them out (summary
first), so its segments replay from the object. `TierRef` (metadata) =
`{target, key, off, len, crc}`: for a stripe, its bytes in the object and
their CRC-32C; for an epoch, `off` 0, `len` = object size, `crc` = the
index's CRC. A newer index version is refused by readers (unknown version).

## Backups (owfsctl backup; S3)

```
<prefix>backup/v1/chunks/<sha256[0..2]>/<sha256>   4 MiB of volume data, zero-padded at the end of the volume
<prefix>backup/v1/manifests/<volume>/<id>.json      JSON: format "owfs-backup", version 1, id, volume, snapshot,
                                                    snapshot_created, size, chunk_size, layout, parent, created,
                                                    chunks [[index, sha256], ...] (all-zero chunks omitted), uploaded
<prefix>backup/v1/pending/<id>                       a push in progress
```

Readers refuse a manifest with another `format` or a newer `version`;
new fields are additive (serde defaults).

## Write-ahead-log records (client → chunk servers)

Stored as chunks `{inode, stripe: 1<<63 | epoch, version: seq, index: replica}`.

```
"OWWL" | version u16 (1) | incompat flags u16 | count u32 | (offset u64 | len u32 | bytes)*
```

Incompat flag 1 `ENCRYPTED`: after the 8-byte header comes `gen u8 |
nonce[12] | AES-256-GCM(count | entries) | tag[16]`, key = HKDF(volume key,
"owfs-wal-v1"), associated data `"owfs-wal" | ino | epoch | seq`.

Records written before the header existed start with the count and are still
read. A record with a newer version or unknown flags makes replay fail
(`TooNew`) instead of being treated as the end of the log, which would drop
acknowledged writes.

## Data protocol `OWD1` (`owfs-wire`)

```
handshake  C->S  "OWD1" | token_len u16 | token | min_ver u16 | max_ver u16
           S->C  status u8 | version u16 (chosen, or the server's max if no overlap)
                 [v3+, status ok: rdma_port u16 (0 = none) | host_len u8 | host]
                 [v4+, status ok: ext_len u16 | ext[ext_len]]
                   ext = { kind u8 | len u8 | body[len] }*
                   kind 1 (owx endpoint): port u16 | ipv4 [4] (0.0.0.0 = the TCP host)
request    C->S  op u8 | index u8 | 0u16 | len u32 | id u64 | inode u64 | stripe u64 | version u64 | payload
response   S->C  id u64 | status u8 | 0u8 x3 | len u32 | payload
```

Ops: 1 PUT, 2 GET, 3 DELETE (v1); 4 GET_RANGE (v2): payload
`first_block u32 | count u32`, reply `n u32 | crc32c u32 × n | data`, the CRCs
being those stored with each 4 KiB block; the client checks them (end to end).
Against a v1 server the client falls back to GET and slices.

Version 3 adds the RDMA endpoint to a successful handshake reply (empty host
= the host the client reached over TCP). Nothing else changes over TCP.

Version 4 appends an extension list after the RDMA endpoint. A client skips
kinds it doesn't know and stops at a truncated entry, so a new transport adds
a kind without another version bump. A server with nothing more to advertise
sends `ext_len` 0. Kind 1 is the owx (AF_XDP over UDP) endpoint; port 0
means none.

Both sides speak a range (`PROTO_MIN..=PROTO_MAX`, currently 1..=4) and use
the highest version in common, so mixed releases interoperate during a
rolling upgrade. No overlap → status 9 `Unsupported` with a message naming
both ranges.

**TLS** (`OWFS_TLS`): a connection may start with a TLS 1.3 handshake
(first byte 0x16, ALPN `owd1`) and then carry exactly the protocol above;
the version range doesn't change. A server requiring TLS answers a
plaintext handshake with status 6.

Status codes: 0 ok, 1 not found, 2 corrupt, 3 too large, 4 no space, 5 I/O,
6 denied, 7 bad request, 8 read-only, 9 unsupported.

### Over RDMA (`owfs-wire::rdma`, RC queue pairs via rdma_cm)

```
connect private data  C->S  "OWD1" | min_ver u16 | max_ver u16 | 0u8 x2 | sha256("owfs-rdma-token\0" + token) [32]
accept private data   S->C  0u8 | version u16 | recv_depth u16 | max_payload u32
reject private data   S->C  status u8 | server max version u16
request  (SEND)       C->S  request header [40, len = inline bytes] | addr u64 | rkey u32 | len u32 | inline [len]
response (SEND)       S->C  response header [16, len = body bytes written]
```

The descriptor names a region of the client's registered pool: PUT's data
(the server RDMA-READs it), or where GET / GET_RANGE bodies go (the server
RDMA-WRITEs them, then SENDs the response; RC ordering makes the data
visible first). Bodies are the TCP ones (GET_RANGE: `n | crcs | data`). A
GET whose chunk exceeds the offered capacity gets status 3 with `len` = the
size needed. The same version range and status codes as TCP apply.

### Over owx (`owfs-wire::xdp`, UDP/IPv4 frames via AF_XDP)

```
frame       eth | ipv4 (no options, DF) | udp (checksum 0) | owx header [24] | payload
owx header  magic u16 (0x584f) | flags u8 (1 = END) | kind u8 | conn u32 | seq u32 | ack u32 | sack u32 | len u16 | win u16
CONNECT  (kind 1)  C->S  RDMA connect private data [42, as above] | client isn u32
ACCEPT   (kind 2)  S->C  version u16 | server isn u32
REJECT   (kind 3)  S->C  status u8 | server max version u16
DATA     (kind 4)  a message fragment; END marks a message's last frame
ACK      (kind 5)  no payload;   CLOSE (kind 6)  no payload
```

`conn` is the id the client picked; a connection is (client address, conn).
The handshake frames sit outside the reliable stream: the client repeats
CONNECT until it gets an answer, and the server answers a repeated CONNECT
with the same ACCEPT. `seq` counts DATA frames per direction, starting at
each side's isn. `ack` is the next frame expected, `sack` bit i = frame
`ack + 1 + i` received, and `win` is the receiver's free frames. A message is
a TCP request (header [40] + payload) or response (header [16] + body), so
the same version range and status codes apply.

## Metadata group journals (sharded metadata)

The root group (0) keeps its journal on `--device`. Every other group a
server hosts has its own journal in `--group-dir` as `group-<id>.img`
(sparse image file, `--group-size`, same format as above). Group `g`'s
HTTP API is the one below under `/g/<g>/`; group 0 is also served at the
bare paths. Inode numbers: `fs << 40 | counter << 12 | bucket` once a
filesystem is split (a bucket is `ino & 0xFFF`); before that sequential, as
always. Routing table: `GET /shard/map` on the root.

## Metadata HTTP API

Tiering routes: `GET/POST /tier/targets`, `POST /tier/policy`,
`/tier/copied`, `/tier/release`, `/tier/rehydrate`, `GET /tier/view`. Chunk
servers: `GET /heat[?drain=1]` → `{"overflow": bool, "keys": [[inode,
unit, unix secs]]}` (unit: `SEG_STRIPE | epoch`, or the stripe).

JSON over HTTP. Additive fields use serde defaults (for example
`RaftStatus.max_level` and `build`), so mixed versions read each other.
`POST /create` takes an optional `layout: {data, parity, chunk_size}`
(chunk 0 = the default's); older servers ignore it, so clients check the
returned inode's layout. Requests the server can't honor as asked answer
422 `EINVAL: <message>`.
Errors: `{"error": "<ERRNO>", "leader"?: url, "ino"?: n}` (`ino` with
`EREMOTE`: the entry's inode lives in another group; `EWRONGGROUP` is HTTP
421: refresh the routing table); upgrade problems are HTTP 412
with `EUPGRADE: <message>`. Error names added with `LEVEL_POSIX`: `EPERM`,
`EACCES`, `ENODATA`, `ERANGE`, `ENOSPC`, `EMLINK`, `EDEADLK` (only new routes
return them).

POSIX routes (design-posixfs.md): `POST /posix` (`PosixReq`, tagged by
`req`: `mk_node`, `link`, `set_attrs`, `set_xattr`, `remove_xattr`, `rename`,
`unlink`), `GET /posix/readdir/{ino}?after=&limit=` (entries with cookies and
inodes), `POST /session` (`{id}`; 0 opens), `/session/close`, `/open`,
`/close` (open references), `/lock`, `/lock/test`, `/unlock`, `/grant`,
`/grant/release` (cache grants), `/session/events` (long poll for revokes).

## Upgrade procedure

1. Install the new release on one server at a time and restart it. The data
   protocol and on-disk formats are compatible both ways within a release
   series, so old and new nodes run side by side.
2. When every metadata server runs the new release, `owfsctl cluster level`
   shows what they all support. `owfsctl cluster upgrade` raises the level and
   turns on features that need it. This step can't be undone: older binaries
   will refuse to run on that metadata afterwards.
