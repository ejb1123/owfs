# Design: protocol gateways (NFS v3/v4, SMB, S3)

Status: **implemented** for NFS and S3 (`owfs-nfs`, `owfs-s3gw`, packaged as `owfs-nfsd` / `owfs-s3d`) and a Samba VFS module (`samba/vfs_owfs.c`); see the sections below for what each supports.

## Goal

Serve owfs files over the protocols clients already speak, the way WEKA's
protocol nodes do: NFS v3 and v4.1/4.2 for Linux and VMware hosts, SMB 2/3
for Windows and macOS, S3 for object clients. All three see **the same
namespace**: a file written over SMB is an object in S3 and a file over NFS.

Non-goals for now: pNFS layouts, SMB multichannel/RDMA, S3 versioning,
lifecycle rules and object lock.

## Choice per protocol

| Protocol | Choice | Why |
|---|---|---|
| NFS v3 + MOUNT + NLM | native Rust (`owfs-nfs`) | NFS is handle-based and maps 1:1 onto owfs inodes (`fh = (fsid, ino, generation)`). v3 is ~22 stateless procedures. Own ONC RPC/XDR shared with v4. No FFI, one async process per gateway with the owfs client in it. |
| NFS v4.1 / 4.2 | native Rust (`owfs-nfs`) | Same RPC layer and Vfs. nfs-ganesha would give more features, but its FSAL API isn't shipped as a dev package, is version-specific, and puts a C process with its own cache between clients and owfs. The v4.1 subset Linux needs (sessions, OPEN/LOCK state, no delegations, no pNFS) is bounded. v4.0 is not offered: Linux negotiates 4.2 → 4.1 and only falls to v3. |
| SMB 2/3 | Samba + VFS module `vfs_owfs` (C) over a C ABI `libowfs_gw` (Rust cdylib) | A native SMB server means NTLMSSP/Kerberos, signing, encryption, oplocks/leases, DFS, AD membership, Windows ACL semantics: years. Samba has all of it; WEKA's SMB also is Samba. The module talks to owfs directly (no FUSE in between), like vfs_ceph does with libcephfs. |
| S3 | native Rust on the `s3s` crate (`owfs-s3gw`) | `s3s` (Apache-2.0) provides the S3 REST surface: typed requests, SigV4/V2 auth, XML, streaming bodies, as a hyper service. We implement the storage trait over the Vfs. A Go server (MinIO) over a FUSE mount would double-buffer and lose the shared-namespace metadata. |

## Layering

```
 NFS clients ─▶ owfs-nfs  ─┐
 S3 clients  ─▶ owfs-s3gw ─┼─▶ owfs-vfs::Vfs ─▶ owfs-posix::PosixFs (posixfs) ─▶ owfs-client / owfs-meta
 SMB clients ─▶ smbd + vfs_owfs.so ─▶ libowfs_gw (C ABI) ─┘
                                     owfs-vfs::MemFs (tests)
```

- **`owfs-vfs`** (new, dependency-free): the protocol-neutral trait `Vfs`,
  its types (`Attr`, `SetAttr`, `FileType`, `DirEntry`, `Caller`, `Lock`,
  `VfsError` as errno-like codes) and `MemFs`, an in-memory implementation
  with full POSIX behaviour used by every protocol test. Async, inode-handle
  based: `lookup, getattr, setattr, read, write, commit, create(excl),
  mknod, mkdir, symlink, readlink, link, unlink, rmdir, rename, readdir
  (cookie + verifier), statfs, xattr get/set/list/remove, lock/unlock/test`.
  Every call takes a `Caller { uid, gid, groups }`; permission checks happen
  in the filesystem, not in each protocol.
- **posixfs** builds `owfs-posix::PosixFs` (same shape) as the real
  filesystem; the gateway owns a thin adapter `impl Vfs for PosixFs`.
  Agreed with posixfs on the board: inodes gain uid/gid, atime, real ctime, a
  **change counter** (bumped by every op touching the inode, data commits
  included: NFS `change` attribute, S3/SMB cache validation), a
  **generation** per inode allocation (stale handles), symlinks, special
  files, hard links, xattrs; then locks and open-unlinked files.
- Front ends are stateless translators except for protocol state that has
  to live in the gateway (NFSv4 clients/sessions/stateids, S3 multipart
  uploads, which live in the filesystem).

## Exports and identity

One gateway process per protocol (`owfs-nfsd`, `owfs-s3d`, `smbd`), any
number of gateway hosts. Config in `/etc/owfs/gateway.toml`:

```toml
[[nfs.export]]
path = "/"                    # owfs path; with tenancy: "fs-name:/path"
clients = ["10.0.0.0/24", "127.0.0.1"]
access = "rw"                 # or "ro"
squash = "root"               # root | all | none  (anonuid/anongid)
[s3]
root = "/s3"                  # buckets are directories under this path
listen = "127.0.0.1:9000"
credentials = "/etc/owfs/s3-credentials"   # access key, secret, uid, gid per line
```

- NFS: AUTH_SYS (uid/gid/groups from the RPC credential, squashing per
  export), client address allowlist per export. RPCSEC_GSS (Kerberos) later.
  NFSv4 names (`user@domain`) map to numeric ids (`nfs4_disable_idmapping`
  style: numeric strings both ways, plus /etc/passwd lookup).
- S3: SigV4 with keys from the credentials file; each key acts as a
  uid/gid for permission checks and new objects. When tenancy lands,
  keys belong to tenants and roots become per-tenant (coordinate with
  `tenancy`).
- SMB: Samba's own user database / AD; smbd passes the mapped unix
  uid/gid to `vfs_owfs`, which passes them as the `Caller`.
- Bind addresses are explicit; tests bind 127.0.0.1 or the lab network.

## NFS

**RPC.** ONC RPC over TCP (record marking), many requests in flight per
connection, replies out of order. XDR encoder/decoder written by hand
(small, zero-copy for READ/WRITE payloads). Programs on one port:
NFS 100003 v3+v4, MOUNT 100005 v3, NLM 100021 v4, NSM 100024 v1 (only
what NLM needs). If a local rpcbind is running the gateway registers its
programs with it (PMAPPROC_SET over loopback); otherwise it can run its own
portmapper on 111 (`--portmap`). Tests mount with explicit `port=` /
`mountport=` and need neither.

**File handles.** `[version u8=1][fsid u64][ino u64][generation u64]`
(25 bytes; v3 allows 64, v4 128). A handle whose generation doesn't match
the inode is `NFS3ERR_STALE` / `NFS4ERR_STALE`. Handles are valid on every
gateway, so v3 clients can fail over between gateways (VIP move) without
remounting.

**v3.** All procedures (NULL … COMMIT), `wcc_data` from pre/post attrs,
`WRITE` UNSTABLE goes to the file's write-back buffer, `COMMIT` calls
`Vfs::commit`, the write verifier is the gateway's boot instance id
(changes on restart, so clients resend uncommitted data). `READDIRPLUS`
returns attrs + handles. Cookie verifier = directory change counter.
Exclusive CREATE stores the verifier in atime/mtime like Linux knfsd.
Locking: NLM v4 (TEST/LOCK/CANCEL/UNLOCK/GRANTED callbacks for blocked
locks, FREE_ALL) on top of `Vfs` locks; NSM notifications on gateway
restart so clients reclaim.

**v4.1/4.2.** COMPOUND with the ops Linux uses: EXCHANGE_ID,
CREATE_SESSION, DESTROY_SESSION, SEQUENCE (slot table + reply cache for
exactly-once), RECLAIM_COMPLETE, DESTROY_CLIENTID, BIND_CONN_TO_SESSION,
PUTROOTFH/PUTFH/PUTPUBFH/GETFH/SAVEFH/RESTOREFH, LOOKUP/LOOKUPP, GETATTR
(the attribute bitmap set Linux asks for), SETATTR, ACCESS, OPEN (CLAIM_NULL,
CLAIM_FH, CLAIM_PREVIOUS for reclaim, create modes UNCHECKED/GUARDED/
EXCLUSIVE4_1), OPEN_DOWNGRADE, CLOSE, READ, WRITE, COMMIT, CREATE (dir,
symlink, special), REMOVE, RENAME, LINK, READLINK, READDIR, LOCK/LOCKT/LOCKU,
FREE_STATEID, TEST_STATEID, SECINFO/SECINFO_NO_NAME, VERIFY/NVERIFY,
DELEGRETURN (no delegations are handed out, so it's a no-op), and for 4.2
SEEK, ALLOCATE/DEALLOCATE (zero ranges). Others return NFS4ERR_NOTSUPP.
State (clients, sessions, open/lock stateids, share reservations) lives
in the gateway; leases are 90 s, renewed by SEQUENCE. Byte-range locks go
to `Vfs` locks so NLM, NFSv4 and SMB clients see each other's locks once
posixfs's lease-based locks land. After a gateway restart: a grace period
(lease time) in which only reclaims are accepted; clients reclaim opens and
locks. No callback channel (no delegations), so the backchannel is accepted
but unused.

**Caching and coherence.** The gateway caches nothing beyond what
`PosixFs` caches; close-to-open and the change attribute make clients
revalidate. Two gateways writing one file are kept correct by posixfs's
per-file write ownership (the same lease mechanism volumes use).

## S3

Mapping (WEKA-style "S3 over the filesystem"):

- Bucket = directory directly under `s3.root`. CreateBucket = mkdir,
  DeleteBucket = rmdir (fails `BucketNotEmpty` unless empty), ListBuckets =
  readdir of the root.
- Object key `a/b/c` = file `a/b/c` in the bucket directory. Intermediate
  directories are created on PUT and removed on DELETE when they become
  empty (and carry no marker). A key ending in `/` is a directory marker
  (an empty directory with xattr `user.s3.marker`). Keys that can't be
  paths (empty segments, `.`/`..`, a key that is both an object and a
  prefix of another, longer than 255 bytes per segment) are rejected with
  `KeyTooLongError` / `InvalidArgument`: the price of one shared namespace.
- PUT writes to a hidden temp file in the bucket (`.owfs-s3-tmp/<uuid>`)
  and renames it over the key after `commit`, so readers never see a
  partial object and a failed upload leaves no trace (temp dir is swept on
  start-up and by age).
- Metadata in xattrs on the file: `user.s3.etag` (hex MD5, or
  `md5-of-md5s-N` for multipart), `user.s3.content-type`,
  `user.s3.meta.<name>` for `x-amz-meta-*`, plus content-encoding,
  -disposition, -language, cache-control, expires. Objects written over
  NFS/SMB have no etag xattr: the gateway derives one from
  `(ino, generation, change counter)` so it changes whenever the file does
  (S3 clients only compare etags; only multipart-free MD5 checks need the
  real MD5, and those are computed on PUT).
- Listing (ListObjects v1/v2, prefix, delimiter, start-after,
  continuation tokens, max-keys): a depth-first walk of the bucket in
  byte order of key, starting at the directory the prefix names, pruning
  subtrees outside the prefix. With delimiter `/` it stops at one level
  (CommonPrefixes = subdirectories), which is the common case and cheap.
  Continuation token = last key returned (opaque, base64).
- GET with ranges, conditional requests (If-Match/None-Match/
  Modified-Since), HEAD, DeleteObject(s), CopyObject (server-side copy:
  read+write now; a metadata-only clone once posixfs offers reflink),
  GetBucketLocation, HeadBucket, object tagging (xattrs
  `user.s3.tag.<k>`).
- Multipart: an upload is a directory `.owfs-s3-uploads/<upload-id>/` in
  the bucket holding `meta` (key, content-type, metadata) and parts
  `<n>`. CompleteMultipartUpload concatenates the listed parts into a temp
  file and renames it over the key; ListParts / ListMultipartUploads /
  Abort read or remove that directory. Every gateway sees every upload,
  so a client may spread parts over gateways. Concatenation copies data
  today; a metadata-only splice (adopting the parts' blocks) needs a new
  metadata op and is a later step registered in LEVELS.md when it exists.
- Hidden directories (`.owfs-s3-*`) are excluded from listings and
  rejected as keys.

## SMB

`smbd` from the distribution's Samba package, with our module
`vfs_owfs.so` as the only VFS object for owfs shares:

```
[data]
  path = /
  vfs objects = owfs
  owfs:meta = http://127.0.0.1:7000
  owfs:root = /shares/data
  kernel share modes = no
  kernel oplocks = no
  posix locking = yes
  ea support = yes
  store dos attributes = yes   # user.DOSATTRIB xattr
  # Windows ACLs: vfs objects = acl_xattr owfs  (security.NTACL xattr)
```

- `libowfs_gw` (crate `owfs-capi`, `cdylib` + generated header) exposes a
  handle API to C: mount/unmount, lookup/stat, open/read/write/fsync/
  close, create/mkdir/unlink/rmdir/rename/link/symlink/readlink,
  opendir/readdir, xattrs, statvfs, byte-range locks, and a caller
  (uid/gid/groups) per call. It runs its own tokio runtime; calls block
  the calling smbd thread (smbd is one process per client connection, so
  this matches Samba's model; Samba's pread/pwrite async hooks run them on
  its thread pool).
- `vfs_owfs.c` implements the path- and fd-based VFS ops on top
  (modelled on `vfs_ceph_new.c`): `connect/disconnect`, `openat`,
  `close`, `pread(_send)`, `pwrite(_send)`, `fsync(_send)`,
  `fstatat/fstat/lstat`, `renameat`, `unlinkat`, `mkdirat`,
  `fchmod/fchown/lchown`, `fntimes`, `ftruncate`, `fallocate`
  (punch only), `readdir/fdopendir/rewind_dir/closedir`, `symlinkat/
  readlinkat/linkat`, `realpath`, `getxattr/fgetxattr/fsetxattr/
  flistxattr/fremovexattr`, `lock`/`getlock` (POSIX locks via Vfs locks),
  `disk_free`, `statvfs`, `fs_capabilities`. Unsupported ops fail with
  ENOSYS rather than falling through to the local disk.
- Building: Samba's VFS ABI is version-locked and its headers aren't in
  `samba-dev`, so the module builds against the distribution's Samba
  source package of the exact installed version (`scripts/gateway/
  build-vfs-owfs.sh`), out of the main cargo build. Packaged as
  `owfs-samba-vfs` with a strict dependency on that Samba version.

## Formats, levels, wire

The gateways add no metadata ops and no on-disk format: everything they
store is ordinary files, directories and xattrs (posixfs's ops and levels).
The NFS file handle format carries a version byte. If S3 multipart splice
(above) is added, it gets a `LEVEL_*` placeholder in LEVELS.md first.

## Testing (on the dev server, `scripts/remote.sh`)

- Unit tests per crate against `MemFs`: XDR round trips, every NFSv3 proc,
  v4.1 COMPOUND sequences (session, open/lock state, replay cache, grace),
  S3 mapping (keys ↔ paths, listing order and pagination, multipart).
- Protocol tests with real clients (Linux 7.0 on the server), each on
  per-worktree loopback ports, run by `scripts/e2e-gateway.sh`:
  - NFS: `mount -t nfs -o vers=3,port=P,mountport=P,proto=tcp` and
    `vers=4.1`/`4.2`; fsx-style random I/O, `flock`/`fcntl` locks from two
    mounts, rename/link/symlink, large files, `pjdfstest` subset.
  - S3: `aws s3`/`s3api` (cp/sync, multipart, ranges, listing), and the
    Ceph `s3-tests` subset relevant to supported features.
  - SMB: `smbclient` and a `mount -t cifs` on 127.0.0.1, `smbtorture`
    basic tests, cross-protocol checks (write over SMB, read over NFS/S3).
- Backends: `MemFs` first, then a per-test in-process owfs cluster through
  the posixfs adapter once it's in phase2.

## Phases

1. `owfs-vfs` trait + `MemFs`; `owfs-nfs` RPC/XDR, MOUNT, NFSv3, Linux
   client tests.
2. `owfs-s3gw` on `s3s`; aws cli tests.
3. NFSv4.1/4.2 (sessions, state, locks), NLM for v3.
4. `owfs-capi` + `vfs_owfs` + Samba tests.
5. Adapter onto `owfs-posix` (when posixfs's round 1 is in phase2); real
   cluster tests; cross-protocol tests; packaging (`owfs-nfsd`,
   `owfs-s3d`, systemd units) and docs.
