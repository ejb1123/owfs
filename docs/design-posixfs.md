# Design: owfs as a POSIX filesystem

Status: **implemented** for rounds 1 and 2 (POSIX metadata, locks, open-unlinked files, reader caching; `LEVEL_POSIX` 6); round 3 (file data on segment logs) in progress. Roadmap gap item 6.
Owner: posixfs. Builds on [design-4k-placement.md](design-4k-placement.md)
(segment logs; this is its "P3") and on metashard's sharding design
(docs/design-metashard.md, branch metashard).

## Summary

Today owfs has a basic FUSE mount: files are stripe arrays rewritten
copy-on-write per 256 KiB stripe, uid/gid are faked, there are no links,
symlinks, xattrs, ACLs or locks, and two mounts writing one file clobber
each other. This design makes owfs a real shared filesystem in four rounds:

| Round | What | Level |
|---|---|---|
| 1 | POSIX metadata: uid/gid, atime, change counter, generation, symlinks, special files, hard links, xattrs, POSIX ACLs, rename flags, stable readdir cookies. New crate `owfs-posix` (the file API that FUSE and the gateways share) | `LEVEL_POSIX` |
| 2 | Byte-range (fcntl/OFD) and flock locks, lease-based across clients; client sessions; open files that survive unlink | `LEVEL_POSIX` (locks are soft state; open-unlink adds an op flag) |
| 3 | File data on 4 KiB segment logs (P3): small files packed into per-client file logs with extents in metadata, big files on their own segment log | `LEVEL_FILE_SEGS` |
| 4 | Fast client: multi-threaded FUSE, writeback cache, readdirplus, tuned TTLs, measured; kernel-client design (docs/design-kernel-client.md) | none |

Every round ships on its own. Existing stripe files keep working
(`layout` absent = stripes, as today).

## Goals

- POSIX semantics a database, a build or an NFS/SMB gateway can rely on:
  pjdfstest passes (except tests that need features listed as non-goals),
  the xfstests `generic` group that FUSE filesystems can run passes or each
  failure is explained.
- Close-to-open consistency between clients by default; byte-range locks
  give stronger coherence (acquiring a lock invalidates cached data, like NFS).
- fsync/fdatasync/O_SYNC: data and metadata durable (on `k + m` shards and
  Raft-committed) before return.
- A small file costs ~1 + m block writes plus one Raft op on close, packed
  with other files' blocks: creating 10 000 small files writes a few
  segments, not 10 000 stripes.
- One library (`owfs-posix`) under FUSE and the NFS/SMB/S3 gateways.

Non-goals (for now): filesystem snapshots (per-file snapshots on
segment volumes exist; whole-fs snapshots need tenancy's filesystem ids),
quotas (tenancy), mandatory locks, leases/delegations to clients beyond
close-to-open (NFSv4 delegations are a later gateway feature),
`FS_IOC_*` ioctls, `fallocate` modes other than plain allocate and punch.

## 1. Metadata model (round 1)

### Inode

New fields on `owfs_meta::fs::Inode`, all `#[serde(default)]`, so existing
journals and snapshots load unchanged:

| field | meaning |
|---|---|
| `uid`, `gid: u32` | owner. Existing inodes: 0/0 (root), as a fresh ext4 would |
| `atime_ns: i64` | access time. Updated only by explicit `setattr` (noatime/relatime-like: no Raft op per read). Mount option `relatime` updates it on open when older than mtime/ctime or 24 h |
| `change: u64` | incremented by every op that changes the inode (data commits, setattr, link count, xattrs, rename). NFS change attribute, SMB change time, client cache validation |
| `gen: u64` | generation, from a cluster-wide counter at creation. File handle = `(ino, gen)` (NFS; inode numbers are not reused today, but metashard may hand out ranges and fsck may reuse) |
| `rdev: u64` | device number (char/block devices) |
| `target: Option<String>` | symlink target (≤ 4095 bytes) |
| `xattrs: BTreeMap<String, Xattr>` | extended attributes, incl. POSIX ACLs. Value bytes are base64 in JSON |
| `nlink` (exists) | now > 1 for hard-linked files |
| `parent` (exists) | directories only, as today. Files have no single parent (hard links) |

`Kind` gains `Symlink`, `Fifo`, `Socket`, `CharDev`, `BlockDev`. An old
binary can't parse them, which is why everything creating them is gated.

Limits: xattr name ≤ 255 bytes, value ≤ 64 KiB, ≤ 256 KiB of xattrs per
inode (they live in Raft state). Namespaces `user.`, `trusted.`,
`security.`, `system.posix_acl_access`, `system.posix_acl_default`;
anything else is EOPNOTSUPP. `trusted.` needs CAP_SYS_ADMIN (checked in
`owfs-posix` from the caller), `user.` only on files and directories.

### Ops (all gated by `LEVEL_POSIX`)

New ops instead of new fields on old ops, so an old binary never silently
ignores a field (the rule in on-disk-formats.md):

- `MkNode { parent, name, ino, kind, mode, uid, gid, rdev, target, now, layout }`:
  create any kind (file, dir, symlink, special). Default ACL inheritance is
  done at apply time: if the parent has `system.posix_acl_default`, the new
  inode gets an access ACL derived from it (masked by `mode`), directories
  also inherit the default ACL, and the mode's group bits become the ACL
  mask (POSIX.1e rules). `setgid` directories pass their gid (and, for
  directories, the setgid bit) on. `gen` assigned at apply.
- `Link { ino, parent, name, now }`: new hard link (files, symlinks,
  specials; not directories). `nlink += 1`, ctime.
- `SetAttrs { ino, mode, uid, gid, size, atime, mtime, now }`: like
  `SetAttr` plus owner and atime; `atime`/`mtime` are `Now | At(ns)`
  resolved by the proposer (the op carries the value). Changing uid or gid
  of a non-directory clears S_ISUID, and S_ISGID if group-execute is set
  (Linux behaviour; pjdfstest checks it). Setting the mode updates the ACL
  mask entry if an access ACL exists.
- `SetXattr { ino, name, value, mode: Any | Create | Replace, now }` and
  `RemoveXattr { ino, name, now }` (EEXIST / ENODATA as POSIX). Setting
  `system.posix_acl_access` also sets the mode's permission bits from the
  ACL (owner, mask-or-group, other), and an ACL equivalent to the mode is
  stored as no xattr at all.
- `Rename2 { ..., flags }` with `RENAME_NOREPLACE` and `RENAME_EXCHANGE`.
  Plain rename keeps `Rename`.
- `Unlink` changes meaning only where it couldn't occur before: with
  hard links it decrements `nlink` and removes the inode at 0. Round 2 adds
  `keep_open: bool` (min level `LEVEL_POSIX` when true; see §2.3).
- `Rename` replacing a hard-linked file decrements its `nlink` instead of
  deleting it (same rule).

Errors: `FsError` gains `ENODATA`, `ERANGE`, `EPERM`, `EACCES`, `ENOSPC`
(xattr space), `EMLINK`, `ENOTSUP` mapping. Error names already travel as
strings, so old clients see an unknown name only from new ops.

Permission checks happen in `owfs-posix` (the client), not in metadata:
the metadata service trusts authenticated clients (cluster token), like
NFS AUTH_SYS servers trust the client's uid. Tenancy's per-tenant tokens
later restrict which filesystems a client may touch; root squash is a
mount option.

### Readdir cookies

NFS and SMB need cookies that stay valid while the directory changes. A
directory is still `BTreeMap<String, ino>`; readdir now iterates in order
of a 63-bit FNV-1a hash of the name (computed, not stored, so no format
change), and the cookie of an entry is its hash (≥ 3; 1 and 2 are `.` and
`..`). Resuming after cookie `c` returns entries with hash > `c`; names
sharing a hash (≈ never at 63 bits) are returned together so none is
skipped. The cookie verifier is the directory's `change`. Route:
`GET /readdir?ino=&after=&limit=` returns entries with their attributes
(readdirplus), at most `limit`.

## 2. Locks, sessions, open files (round 2)

### 2.1 Sessions

Each client (a FUSE mount, a gateway process) opens a **session** with the
metadata leader: `POST /session/open {client: name} -> {id, ttl}`, renewed
every TTL/3 (TTL 15 s). Locks and open-file references belong to a session.
A session that isn't renewed expires: its locks are released and its open
references dropped. Like write leases today, sessions are **soft state in
the leader's memory**, not journaled: no Raft op per lock.

### 2.2 Locks

One lock table per inode, in the leader that owns the inode (metashard's
shard leader later). Two kinds:

- **POSIX record locks** (fcntl F_SETLK/F_SETLKW/F_GETLK and OFD locks):
  byte ranges, read/write, split and merged per owner as POSIX requires.
- **flock** locks: whole file, shared/exclusive, owner = the open file.
  Independent of POSIX locks (Linux semantics).

An owner is `(session id, opaque bytes)`: FUSE uses the kernel's
`lock_owner`, NFSv4 its lock-owner, SMB its handle. A conflict reply
carries the holder's range, type, owner and pid (F_GETLK, NLM/NFS4
LOCK4denied). Blocking requests (`wait: true`) wait server-side up to 25 s
for the conflicting locks to go, then the client retries; a waiter that
would close a cycle among POSIX owners gets EDEADLK.

Routes: `POST /lock {ino, session, owner, pid, kind, type, start, end, wait, reclaim}`,
`POST /lock/test`, `POST /unlock`.

**Leader failover**: the new leader starts a **grace period** (TTL + 5 s)
during which it accepts only `reclaim: true` requests. Every session
renewal returns the leader's term; a client that sees a new term re-sends
its open references and locks with `reclaim`. After the grace period
unclaimed state is gone, same as NFSv4. A client partitioned for longer
than the TTL loses its locks; its next lock operation on that file fails
with EIO (it cannot know the file wasn't changed under it).

**Cache coherence with locks**: taking a lock on a file makes the client
re-validate (by `change`) and drop stale cached data for it, and releasing
a write lock flushes the client's dirty data for that file first. So
lock-protected read/modify/write between clients sees each other's data,
as on NFS.

### 2.3 Open files that survive unlink

The leader tracks open references per inode per session. `Unlink` (and a
`Rename` over the last link) of an inode with open references is proposed
with `keep_open: true`: the name goes, `nlink` drops to 0, and the inode
moves to an **orphan list** instead of being freed. When the last open
reference goes (close, or session expiry, after the grace period on a new
leader) the leader proposes `Reap { ino }`, which frees it. Orphans are in
Raft state, so a leader crash never loses one; a new leader reaps orphans
that nobody reclaimed during grace. fsck treats orphans as live.

### 2.4 Reader caching, revoked on the first write (W7, built)

Close-to-open alone means a reader re-validates on every open and the
kernel drops its pages each time. WEKA lets readers cache until someone
writes. Same here, as leader soft state next to the locks:

- **Cache grants** per (inode, session): `read` (shared) or `write`
  (exclusive). A client asks on the first open of a file (`POST /grant`)
  and for `write` before its first write or truncate. While it holds one,
  its stripe cache and the kernel's page cache (FUSE `keep_cache`) stay
  valid across opens, and after the last close too (like an NFS
  delegation, up to 4096 idle files per client).
- **Revoke**: a conflicting request queues a revoke for each holder and
  waits. Holders pick revokes up by long poll (`POST /session/events`, which
  also renews the session), flush buffered writes, drop cached data,
  invalidate the kernel's pages (`inval_inode`), and `POST /grant/release`.
  An unreachable holder delays the requester by at most the session lease
  (10 s): its grants go with its session.
- **Leader change**: grants are soft state, so a new leader starts with
  none. Write grants wait out the grace period (one lease), within which
  every client sees the new term in its long poll and drops all grants and
  cached data. So no client can keep serving data cached under the old
  leader once a new write is granted.
- Without a grant (old servers, `--no-cache-grants`, a grant that timed
  out) behaviour is close-to-open, as before.

Tested: owfs-posix two-client test (cache, revoke on write, reader sees new
data without reopening, writer flushes when a reader takes the grant back,
unreachable reader delays a writer ~10 s); two FUSE mounts in
scripts/e2e-posix.sh (20 alternating write/read rounds, a reader holding
the file open).

## 3. File data on segment logs (round 3, "P3")

### 3.1 Two layouts

- **Packed** (default for new files): blocks live in shared **file logs**;
  the file's block map is a list of extents in metadata.
- **Own log** (big files): the file *is* a segment-log volume, as volumes
  are today: block map in the writer, checkpoints, replay.

A packed file is converted to its own log when it grows past
`BIG_FILE` (64 MiB) or `MAX_EXTENTS` (4096) extents, whichever first.

### 3.2 File logs

A **file log** ("flog") is a hidden inode (no directory entry) with a
`SegLog`, exactly like a segment volume, listed in metadata's `flogs`. Each
client session writes into a flog it holds the write lease of (it adopts an
idle one at mount, or creates one with `FlogCreate`). So the number of
flogs is about the peak number of concurrently writing clients. Because
flogs are ordinary segment logs, epochs, placement, failure domains,
repair, rebalance and scrub work on them unchanged.

Differences from a volume's log:

- **No block map in the flog.** A segment summary of a flog (summary
  version 2) lists runs as `(file ino, file block, count)`. The
  authoritative map is in each file's metadata.
- **No checkpoints, no replay.** Nobody replays a flog: readers go straight
  from a file's extents to segments.

### 3.3 Extents in metadata

```
file block run -> FExt { len, log, epoch, seg, slot }
```

`slot` is the first slot; a run is `len` consecutive slots of one segment
(a segment fills row by row, so consecutive slots are what one write
produces). Stored per file in `fmaps`. A 64 MiB file written sequentially
is 16 extents; the conversion limit keeps the worst case at 4096.

Writing (client, `owfs-posix`):

1. Dirty data is buffered per file in 4 KiB blocks (partial blocks are
   read-modify-written on the client).
2. On fsync, close, a full buffer (default 8 MiB per session), or a 5 ms
   idle timer with pending fsyncs, the session seals **one segment holding
   blocks of many files** in its flog (that's the packing).
3. When the segment is durable, the client commits each file with
   `FileWrite { ino, log, extents, size, mtime, now }`. Its apply replaces
   the covered block ranges (other ranges untouched: two clients writing
   disjoint ranges of one file both survive), updates size and mtime,
   bumps `change`.
4. fsync returns after step 3 is Raft-committed.

A crash between 2 and 3 leaves blocks nobody references: they're dead in
the flog from the start and the cleaner reclaims them.

`FileWrite` is refused with ESTALE if it names an epoch the flog doesn't
have (any more): a late commit from a client that lost its flog lease
can't point into freed space.

Truncate and punch-hole (`SetAttrs` size, `FilePunch { ino, start, len }`)
drop extents; whole-block zero ranges need no data.

Reading: the client fetches a file's extents on open (`GET /fmap?ino=`,
validated by `change` on later opens) and the flog's epoch nodes (cached;
epochs change rarely), then reads exactly the slots it needs with range
reads, as segment volumes do. No replay, no flog map. Degraded reads
decode the needed rows.

### 3.4 Liveness and cleaning

Metadata keeps, derived from the extents at apply time (deterministic, so
every replica agrees):

- `flive[(log, epoch)]`: live blocks.
- a reverse index `(log, epoch, seg, slot) -> (ino, file block, len)`.

The flog's lease holder runs its cleaner: victim = a sealed epoch, not the
newest, with the lowest live/capacity (cost-benefit by age as in the volume
design). It reads the victim's live runs from the reverse index
(`GET /flog/live?log=&epoch=`), copies them into new segments of its
current epoch, sorted by (file, block) so files become contiguous again,
then commits `FileRelocate { ino, moves }` per file: each move is
conditional (applies only where the file still points at the old
location; a run rewritten meanwhile just leaves a dead copy). When
`flive` of the victim is 0, `EpochFree` (refused unless 0 for flogs), and
the chunks are deleted after the usual grace for readers. A reader that
finds a freed epoch re-fetches the file's extents and retries.

Idle flogs (their client gone) are adopted by a client that needs a flog or
by a cleaning pass in the manager, so they don't accumulate garbage.

### 3.4a As built (round 3, first slice)

Metadata (`fs/files.rs`, `files_api.rs`), the client file log
(`owfs-client::flog`) and `owfs-posix` writing new files packed
(`packed.rs`) are in; the cleaner and big files on their own log are not.

- `FlogCreate` makes an nlink-0 hidden inode with a `SegLog` in the
  filesystem's layout, numbered in its filesystem (tenancy).
- `Files` state: `flogs`, per-file `maps` (block -> `FExt`), and the derived
  `live[(log, epoch)]` and reverse index, rebuilt on snapshot load.
  `FileWrite` splits and replaces overlapped runs; `FilePunch` and truncate
  drop them; unlinking the last name frees them. `FileWrite` names a log of
  the same filesystem (EXDEV otherwise) and a live epoch (ESTALE).
- `FileLog` (client) holds the log's write lease (renewed every 3 s, fenced
  by the lease generation), appends one segment per `append` holding runs
  of many files, requires all k+m shard puts and otherwise retries in a
  fresh epoch avoiding the failed nodes. On adopting an idle log it finds
  the previous writer's last decodable segment and seals that epoch there
  with its first new epoch.
- `read_run` range-reads the slots of an extent and falls back to a
  degraded segment decode; `rebuild_shard` repairs file-log epochs
  unchanged (the summary decoder understands `FEAT_FILE_ENTRIES`).
- A segment holds `k × chunk_size / 4 KiB` slots, as a volume's does (one
  shard is at most one chunk).
- `owfs-posix`: a file opens packed when it's empty or already packed and
  has no stripes, log, WAL, origin or encryption; otherwise striped, as
  before (`Options.packed = false`: always striped). Files with keys,
  and files of a filesystem that encrypts new files (`encrypt_new`), are
  packed only into encrypted logs (§3.4b), so only from `LEVEL_FILE_CRYPT`;
  below it they stay striped. The client asks once per filesystem (cached
  30 s); if a first flush is refused anyway (encryption turned on since),
  the file converts to stripes before anything of it is packed. Dirty data is
  buffered in 4 KiB blocks (2048 per file, then written back); partial
  blocks are read-modify-written. Flushes go through one `Packer` per
  client: a caller queues its runs and whoever holds the turn writes
  everything queued, so files flushed at the same time share segments
  (group commit, no timer). A run that fits a fresh segment whole is
  never split. Then one `FileWrite` per file; its `size` only grows the
  file (two writers of disjoint ranges can't cut each other off).
  Truncate zeroes the tail of the new last block first, then `SetAttrs`.
- Big files, first step: a file that's still empty in metadata and fills
  its first 8 MiB write-back buffer becomes striped before anything of it
  is committed packed (`CommitStripes` takes an empty file), so big
  sequential writes never fill metadata with extents. Files that grow big
  slowly stay packed; converting them (own log, §3.5) needs a new op.
- Caching: a packed file keeps its extent map while it holds a cache grant
  (W7). Without one, while grants are in use, it re-reads the map before
  each read (otherwise a revoked reader would keep reading old extents);
  with grants off, close-to-open revalidation as for striped files.

### 3.4b Encryption (`LEVEL_FILE_CRYPT` = 21)

In a filesystem with `encrypt_new`, POSIX files are ciphertext on the chunk
servers, as volumes are.
- **Keys are derived, not wrapped.** A wrapped volume key is bound to its
  inode number, which metadata allocates at create, so a client can't send
  one with the create. A file or file log instead gets
  `VolKey { provider: "fs-derived", kek: "<fs>/<gen>" }`; its key is
  `kms::file_key(fs_key[gen], ino)`. That key is still bound to the inode,
  and the marker can ride on `MkNode.crypt`/`FlogCreate.crypt`, so there's
  no plaintext window. It needs no KMS call per file and no per-file rewrap.
- **Striped files** use the stripe cipher path (`Inode.crypt`), unchanged.
- **Packed files** go into *encrypted file logs*. Each epoch names its key
  generation; data slots are XTS ciphertext, tweaked like an encrypted
  segment volume's (log, `SEG_STRIPE|epoch`, segment, slot). Slots are
  written once, so tweaks never repeat. Summaries stay plaintext. A client
  keeps plaintext and encrypted logs apart (`Packer` logs per (fs,
  encrypted)). `read_run` decrypts, so callers see plaintext.
- **Metadata rules at 21:**
  - a regular file created in an `encrypt_new` filesystem must carry keys
  - `FileWrite` of a file with keys, or of any file in such a filesystem,
    needs an encrypted log
  - old plaintext files keep reading. Rewritten blocks of old packed files
    go to an encrypted log.
- **Rotation:** after a new filesystem key generation, the writer of a log
  adds a derived generation under it at its next epoch (`SetVolumeKeys`,
  conditional on the generations it saw). New epochs use it; old epochs read
  with their own. The cleaner reads (decrypts) and appends (encrypts with the
  current generation), so cleaning rekeys live data.
- **Below 21:** files of encrypting filesystems are striped and stay
  plaintext, as before. A client mounted before the raise re-reads the level
  when a create is refused.
- A client without the filesystem key (no `OWFS_KMS`) can't create regular
  files in an encrypting filesystem at 21: metadata refuses them without keys.

### 3.5 Big files: own log

When a packed file crosses the threshold, the writing client takes the
file's write lease (the existing volume lease), creates the file's own
`SegLog` with `FileLogBegin` (the extents stay authoritative), copies the
≤ 64 MiB of existing data into it, checkpoints, and commits
`FileLogAdopt { ino, ckpt }`, which drops the extents (dead in the flogs)
and makes the own log authoritative. From then on the file behaves like a
segment volume: one writer at a time (cooperative handover, as with live
migration), readers replay from the checkpoint, the volume cleaner. Other
clients' `FileWrite` to it gets ESTALE and the client reopens it in
own-log mode. Size and mtime updates from the own-log writer are
`SetAttrs` on close/fsync.

### 3.6 Why not alternatives

- **Every file its own segment log**: one epoch (k + m chunk servers, a
  Raft op) and checkpoint per file. Fine for VM images, terrible for a
  million small files.
- **A flog with its own block map (files point at flog LBAs)**: the
  cleaner stays local, but every reader of another client's flog must load
  that flog's whole map (tens of bytes per extent of every file in it).
- **Small files inline in Raft state**: doesn't scale and puts bulk data
  through the metadata journal.

### 3.7 Sharding (metashard)

Every new op except `Link`/`Rename2` touches one inode's state:
extents, xattrs, attributes, the inode's lock table. The derived `flive`
counters and reverse index are kept **per shard** (each shard counts the
extents it holds); the cleaner sums across shards. `EpochFree` of a flog
epoch then needs every shard to agree the epoch is empty and to refuse new
references to it: a two-phase "fence epoch" through metashard's
cross-shard transaction (until sharding lands there's one shard and the
apply-time check is exact). `Link`, `Rename2` and `Reap` touch a directory
and an inode: cross-shard like `Rename`.

## 4. The file API: crate `owfs-posix`

```rust
pub struct PosixFs { /* MetaClient, data Client, session, caches */ }
pub struct Caller { pub uid: u32, pub gid: u32, pub groups: Vec<u32>, pub umask: Option<u32> }
pub struct Attr { ino, gen, kind, mode, uid, gid, size, blocks, nlink, rdev, atime, mtime, ctime, change }

impl PosixFs {
  async fn lookup(&self, c: &Caller, parent: u64, name: &str) -> Result<Attr>;
  async fn getattr(&self, ino: u64) -> Result<Attr>;
  async fn setattr(&self, c: &Caller, ino: u64, s: SetAttr) -> Result<Attr>;
  async fn create(&self, c, parent, name, mode, excl: bool) -> Result<(Attr, Handle)>;
  async fn mknod/mkdir/symlink(...) -> Result<Attr>;  async fn readlink(ino) -> Result<String>;
  async fn link(c, ino, parent, name) -> Result<Attr>;
  async fn unlink/rmdir(c, parent, name) -> Result<()>;
  async fn rename(c, parent, name, new_parent, new_name, flags) -> Result<()>;
  async fn readdir(c, ino, after_cookie, limit) -> Result<(Vec<DirEntryPlus>, verifier)>;
  async fn open(c, ino, flags) -> Result<Handle>;  async fn release(h) -> Result<()>;
  async fn read(h, off, len) -> Result<Bytes>;
  async fn write(h, off, data) -> Result<WriteReply { change, size }>;
  async fn commit(h) -> Result<Attr>;   // data + metadata durable (fsync, NFS COMMIT)
  async fn getxattr/setxattr/listxattr/removexattr(...);
  async fn lock/unlock/test_lock(h, LockReq) -> Result<LockReply /* holder on conflict */>;
  async fn statfs() -> Result<StatFs>;
}
```

Permission checks (mode bits, ACLs, sticky directories, setgid rules,
`O_EXCL`) live here, so FUSE (which also asks the kernel to check with
`default_permissions`), NFS and SMB enforce the same rules. `owfs-fuse`
becomes a thin adapter; the gateways implement their protocol-neutral
`Vfs` trait over `PosixFs`.

## 5. FUSE client (round 4)

- **Concurrency**: every request handler spawns onto the tokio runtime and
  replies from there (fuser reply objects are `Send`), instead of today's
  `block_on` on the single session thread. Several `/dev/fuse` reader
  threads (cloned fd) where fuser allows.
- **Init flags**: `WRITEBACK_CACHE` (kernel page cache absorbs small
  writes; we commit on flush/fsync), `ASYNC_READ`, `PARALLEL_DIROPS`,
  `DO_READDIRPLUS` + `READDIRPLUS_AUTO`, `POSIX_ACL`, `POSIX_LOCKS`,
  `FLOCK_LOCKS`, `CACHE_SYMLINKS`, `max_write` 1 MiB, `max_readahead`
  1 MiB, `EXPORT_SUPPORT` (so knfsd re-export works).
- **Caching**: `FOPEN_KEEP_CACHE` when an open sees the same `change` as
  the cached copy (close-to-open), invalidate otherwise; attribute/entry
  TTL 1 s (`--attr-ttl`, 0 for strict).
- **O_DIRECT** → `FOPEN_DIRECT_IO` (bypasses the page cache; the write
  still goes through the session's segment buffer). `O_SYNC`/`O_DSYNC`
  commit on every write.
- **mmap**: with the writeback cache, shared mappings are coherent on one
  client; dirty pages reach us on msync/fsync/close. Across clients,
  close-to-open plus lock-time invalidation, as on NFS.
- **Passthrough** (Linux 6.9+, server runs 7.0): needs a local backing
  file, so it only applies to a local read cache. Evaluated in round 4
  and measured; adopted only if a read-cache tier is built.

Each setting is measured on the server (fio seq/rand, small-file
create/stat/unlink rates, untar/compile) and the numbers go in
docs/benchmarks.md.

### 5.1 Kernel writeback cache (opt-in)

`owfs-fuse --writeback-cache` lets the kernel buffer writes in the page
cache. pjdfstest passes with it (8798/8798). It is not coherent between
clients: Linux keeps a cached regular file's size while the writeback cache
is on and ignores the size the server reports (`fuse_change_attributes`),
so a rewrite by another client is read at the old size, and neither inode
invalidation nor `NOTIFY_STORE` (grow only) fixes that. So it's for a mount
that is the only client of the files it uses (scratch, build trees). A
revoke still makes the kernel write its dirty pages back first
(invalidate while holding the grant, then flush, then release).

## 6. Testing

- Unit tests of the state machine for every op (check/apply, replay
  equality, snapshot round trip) and the lock table (POSIX range
  split/merge, conflicts, deadlock detection, expiry, grace + reclaim).
- `owfs-posix` tests against an in-process cluster: permissions/ACL
  matrix, hard links, xattrs, rename flags, open-unlinked, two `PosixFs`
  instances (two clients) for close-to-open, locks across clients,
  leader failover with lock reclaim.
- Data path (round 3): randomized model test (writes, truncates, punches
  from several clients + cleaner + crashes against an in-memory model),
  repair of flog epochs with a node out.
- On the server through FUSE: **pjdfstest** (built from source under
  /var/lib/posixfs), an xfstests `generic` subset with `FSTYP=fuse`,
  fsx for mmap/truncate/O_DIRECT interleavings, a two-mount lock test.
  Scripted as `scripts/e2e-posix.sh` (per-worktree ports and tmp files).

## 7. Formats and levels

- Inode/FsSnapshot: new fields default when absent; new `Kind` variants
  and new ops only after the cluster is at the level (LEVELS.md
  placeholders `LEVEL_POSIX`, `LEVEL_FILE_SEGS`). Old journals replay
  unchanged.
- Flog segments use summary version 2 (entries carry a file inode). Only
  written at `LEVEL_FILE_SEGS`; readers that understand v1 only never see
  them because they don't exist below the level.
- `LEVEL_FILE_CRYPT` (21): `MkNode.crypt`, `FlogCreate.crypt`; encrypted
  file-log slots (§3.4b).
- docs/on-disk-formats.md is updated in the commit that adds each.

## Open questions

- Atime: is relatime-on-open worth one Raft op per open of a stale file?
  Default `noatime`, option `relatime`.
- File-log count with many short-lived clients: idle-flog adoption keeps
  it bounded; a cap plus merging by the cleaner if it isn't enough.
- Directory size: a directory is one map in one shard; huge directories
  (10M entries) need metashard's directory splitting.
