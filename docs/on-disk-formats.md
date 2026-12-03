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

Major version **2**. `SUPPORT = { oldest: 2, current: 2, known: none }`.

```
block 0 (4 KiB) superblock
  0   magic "OWBDEV01"
  8   version u32
  12  block size u32 (4096)
  16  slot size u64
  24  slot count u32
  28  table offset u64
  36  data offset u64
  44  features: compat u64, ro_compat u64, incompat u64
  68  created_by [32] (owfs release, zero padded)
  ... zero
  4092 crc u32 over bytes 0..4092
table           slot count × 64-byte entries (all zero = free)
data            slot count × slot size
```

Slot table entry (64 bytes):

```
0  magic "OWSE"     4  payload len u32   8  inode u64     16 stripe u64
24 generation u64   32 payload crc u32   36 shard index u8
40 stripe version u64                    60 entry crc u32 over 0..60
```

Unknown `ro_compat`: the server serves reads; writes and deletes fail with
`ReadOnly` (HTTP 503, wire status 8). Check a device offline with
`owfs-chunkserver --device <dev> --inspect`; a running server reports the same
at `GET /format`.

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

`MAX_LEVEL` in `fs.rs` is the highest level this build supports.

## Write-ahead-log records (client → chunk servers)

Stored as chunks `{inode, stripe: 1<<63 | epoch, version: seq, index: replica}`.

```
"OWWL" | version u16 (1) | incompat flags u16 | count u32 | (offset u64 | len u32 | bytes)*
```

Records written before the header existed start with the count and are still
read. A record with a newer version or unknown flags makes replay fail
(`TooNew`) instead of being treated as the end of the log, which would drop
acknowledged writes.

## Data protocol `OWD1` (`owfs-wire`)

```
handshake  C->S  "OWD1" | token_len u16 | token | min_ver u16 | max_ver u16
           S->C  status u8 | version u16 (chosen, or the server's max if no overlap)
request    C->S  op u8 | index u8 | 0u16 | len u32 | id u64 | inode u64 | stripe u64 | version u64 | payload
response   S->C  id u64 | status u8 | 0u8 x3 | len u32 | payload
```

Both sides speak a range (`PROTO_MIN..=PROTO_MAX`, currently 1..=1) and use
the highest version in common, so mixed releases interoperate during a
rolling upgrade. No overlap → status 9 `Unsupported` with a message naming
both ranges.

Status codes: 0 ok, 1 not found, 2 corrupt, 3 too large, 4 no space, 5 I/O,
6 denied, 7 bad request, 8 read-only, 9 unsupported.

## Metadata HTTP API

JSON over HTTP. Additive fields use serde defaults (for example
`RaftStatus.max_level` and `build`), so mixed versions read each other.
Errors: `{"error": "<ERRNO>", "leader"?: url}`; upgrade problems are HTTP 412
with `EUPGRADE: <message>`.

## Upgrade procedure

1. Install the new release on one server at a time and restart it. The data
   protocol and on-disk formats are compatible both ways within a release
   series, so old and new nodes run side by side.
2. When every metadata server runs the new release, `owfsctl cluster level`
   shows what they all support. `owfsctl cluster upgrade` raises the level and
   turns on features that need it. This step can't be undone: older binaries
   will refuse to run on that metadata afterwards.
