# Design: filesystems, quotas, tenants

Status: **implemented** (`LEVEL_TENANCY` 7, `LEVEL_FS_KEYS` 14): filesystems, quotas, tenants, tenant isolation on the metadata API and the data path.
Metadata changes were agreed with metashard before coding:
see "Agreement with metashard" below.

## Goals

1. **Filesystems** are first-class objects: create, list, rename, delete;
   each has its own namespace (root directory), default data layout and
   volume layout, and quota. Volumes live in a filesystem.
2. **Quotas** on capacity and object counts, per filesystem and per tenant,
   enforced in the metadata state machine when space or objects are
   allocated.
3. **Tenants** (organizations) own filesystems. Credentials (tokens) are
   scoped to one tenant, and every API refuses access to another tenant's
   objects: metadata routes, management routes, and the chunk server data
   path.

Non-goals here: encryption at rest (security), wide layouts themselves
(widestripe: this design only carries a per-filesystem layout), a web UI
(observe).

## Model

```
Tenant 0 "default"  (implicit, always exists, never deleted)
 └─ Filesystem 0 "default"   root = inode 1 (ROOT): today's whole namespace
Tenant 7 "acme"
 ├─ Filesystem 3 "vms"       root = 3<<40 | 1     /.volumes/...
 └─ Filesystem 4 "home"      root = 4<<40 | 1
 └─ credentials: "ci" (user), "ops" (admin)
```

- `TenantId = u32`, `FsId = u32` (< 2^24), both allocated by the state
  machine, never reused (`next_tenant`, `next_fs` only grow).
- Names: tenants `[a-z0-9][a-z0-9._-]{0,62}`, unique cluster-wide.
  Filesystems same alphabet, unique **within a tenant**. Addressed as
  `name` (in the caller's tenant) or `tenant/name` (cluster admin).
- The existing namespace is filesystem 0 of tenant 0. Nothing about an
  existing cluster changes until someone creates a second filesystem.

### Inode numbers carry the filesystem

```
 63            40 39                                  0
+----------------+-------------------------------------+
|  fs id (24 b)  |  inode within the filesystem (40 b) |
+----------------+-------------------------------------+
```

`fs_of(ino) = ino >> 40`. Filesystem 0's inodes are exactly today's inode
numbers (all < 2^40), so no existing inode, chunk id or journal entry
changes. Each filesystem has its own allocation counter (filesystem 0 keeps
using `Fs.next_ino`). Consequences, all deliberate:

- Ownership is computable from any `ino` or `ChunkId.inode` without a
  lookup. Chunk servers use this to enforce tenant isolation on the data
  path (below), metashard can route by it, quota accounting needs no
  per-inode field (no `Inode` schema change).
- 16 M filesystems × 1 T inodes each. Stripe-index tricks (`WAL_STRIPE`,
  `SEG_STRIPE`) live in the stripe field, not the inode, so they're
  unaffected.
- A filesystem's root is `fs<<40 | 1`, a directory whose `parent` is
  itself (like ROOT). Trees of different filesystems are disjoint:
  `Rename` and `Clone` across filesystems fail with `EXDEV` (new
  `FsError::CrossDevice`), `is_within` stops at any root.

### Replicated state (additive, `#[serde(default)]`)

```rust
pub struct Tenant { id: u32, name: String, quota: Quota, created: i64 }
pub struct Filesystem {
    id: u32, name: String, tenant: u32,
    layout: Option<Layout>,        // EC layout for new files; None = cluster default
    volume_layout: VolumeLayoutKind, // stripes | segments: default for new volumes
    quota: Quota,
    next_ino: u64,                 // local part, starts at 2
    created: i64,
}
pub struct Quota { bytes: Option<u64>, inodes: Option<u64> }   // None = unlimited
pub struct Credential { id: u32, tenant: u32, name: String, role: Role,
                        hash: [u8; 32] /* SHA-256(secret), hex in JSON */, created: i64 }
pub enum Role { Admin, User, ReadOnly }
```

`FsSnapshot` gains `tenants`, `filesystems`, `credentials`, `next_tenant`,
`next_fs`, `next_cred`, all `#[serde(default)]` (absent = only the implicit
defaults). Filesystem 0 and tenant 0 are implicit (not stored) unless their
quota or settings are changed, in which case they're stored like any other.

Usage counters (`bytes`, `inodes` per filesystem; tenant usage = sum of its
filesystems) are **derived state**: maintained incrementally by `apply`,
rebuilt from the inodes by `restore`, never serialized. Same state ⇒ same
counters on every replica, so quota checks in `check` stay deterministic.

### New ops (one level: `LEVEL_TENANCY`, placeholder 5 in LEVELS.md)

| op | check | apply |
|---|---|---|
| `TenantCreate { id, name, quota, now }` | name valid, unused | add |
| `TenantUpdate { id, name: Option, quota: Option }` | exists; new quota may be below usage (it just blocks growth) | update |
| `TenantDelete { id }` | id ≠ 0, no filesystems | drop it and its credentials |
| `FsCreate { id, tenant, name, layout, volume_layout, quota, now }` | tenant exists, name unused in tenant, layout valid, id < 2^24 | add + root dir `id<<40\|1` |
| `FsUpdate { id, name, layout, volume_layout, quota }` (all Option) | exists; rename unique | update (layout only affects new files) |
| `FsDelete { id }` | id ≠ 0, root empty (tooling removes `.volumes` first) | drop fs + root inode |
| `CredCreate { id, tenant, name, role, hash, now }` | tenant exists, name unused in tenant | add |
| `CredDelete { id }` | exists | drop |

`id: ALLOCATE` is resolved in `resolve_ids` like inodes. `Mkdir`, `Create`
and `Clone` with `ino: ALLOCATE` take the next inode **of the parent's
filesystem**; that's existing behaviour for filesystem 0, and other
filesystems only exist at `LEVEL_TENANCY`.

Changed meaning of existing ops at `LEVEL_TENANCY` (all only reachable once
a filesystem/quota exists, which needs the level, so old binaries never
replay them): `Create`/`Mkdir`/`Clone` may fail `EDQUOT`; `SetAttr`,
`CommitStripes` (size), `Rollback` may fail `EDQUOT` when they grow a file;
`Rename`/`Clone` across filesystems fail `EXDEV`.

### Quotas

- **inodes**: every inode in the filesystem (files, dirs, the root).
- **bytes**: sum of logical sizes of the filesystem's files. For volumes
  that's provisioned size: a 100 GiB sparse volume counts 100 GiB at
  create/resize. Enforced in `check` for every op that adds inodes or grows
  a size (`Create`, `Mkdir`, `Clone`, `SetAttr`, `CommitStripes`,
  `Rollback`), against the filesystem's quota **and** its tenant's quota:
  `EDQUOT` (new `FsError::QuotaExceeded`, errno name `EDQUOT`) if the result
  would exceed either. Shrinking and deleting always succeed.
- Lowering a quota below current usage is allowed; it blocks growth until
  usage drops.

Why provisioned bytes and not physical bytes: it's exact and known to the
state machine at the moment of allocation, so enforcement is deterministic
and a volume can never hit `ENOSPC`-style quota failures in the middle of a
guest's write (which would surface as I/O errors in the VM). Physical use
(stripes, segments, snapshots, EC overhead) is reported, not enforced:
`GET /fs/{id}/usage` includes `stripe_bytes` (from the stripe map, exact
for stripe volumes). Segment-volume physical usage is only known to the
writer and cleaner; observe's metrics are the place for it.

### Tenants and credentials

- A credential secret is 32 random bytes; the token handed out once is
  `owfs1.<cred id>.<base64url secret>`. Only `SHA-256(secret)` is journaled.
  Verification: parse, look up id, constant-time compare the hash. No KDF
  needed: secrets are full-entropy.
- The cluster token (`/etc/owfs/token`) stays: it is the **cluster admin**
  principal (all tenants, cluster routes, inter-node traffic). Unchanged
  deployments behave exactly as before.
- Principal = `Cluster | Tenant { tenant, role, cred }`.
  - `Admin` (tenant): create/delete its own filesystems, credentials,
    volumes; set filesystem quotas (but never its tenant quota).
  - `User`: namespace and volume I/O in its filesystems.
  - `ReadOnly`: reads only.
- Only the cluster principal creates tenants, sets tenant quotas, and uses
  cluster routes (`/raft/*`, `/nodes*`, `/cluster/*`, `/allstripes`,
  `/seglogs`, `/wals`, `/placement`, `/seg/epoch/placement`,
  `/seg/epoch/free` for other tenants, manager and chunk server HTTP).

### Isolation in every API

**owfs-auth** grows from "one token" to "resolve a principal":
`protect_with(router, cluster_token, verifier)` where `verifier:
Arc<dyn Fn(&str) -> Option<Principal>>`; the principal goes into request
extensions. `protect` (cluster token only) stays for chunk servers and the
manager.

**owfs-meta**: every handler gets the `Principal` and calls
`svc.authorize(&p, Access)` before touching state, where `Access` is one of
`Cluster`, `Ino(ino, Read|Write)`, `Tenant(id, Admin)`. For an inode the
rule is `tenant_of(fs_of(ino)) == p.tenant` and the role allows the access.
Denied ⇒ **ENOENT** for reads of foreign inodes (no existence oracle),
**EACCES** (`FsError::Access`, new) for role violations on own objects.
`readdir` of filesystem 0's root by a tenant: ENOENT unless the tenant owns
fs 0 (only tenant 0 does).

**Fail closed by default** (2026-12-05, after the D1 drive routes shipped
without `allow()`): `access::TENANT_ROUTES` lists the matched-path patterns
a tenant principal may reach at all, and `access::tenant_gate`, a route
layer in `router()` after every merge, answers 403 EACCES to a tenant on any
other route before its handler runs. So a new route that forgets its
`allow()` is cluster-only, not open. The gate sits in `router()`, not
`app_with`, so the per-group routers behind metashard's `/g/{g}/...`
dispatch get it too. To open a route to tenants: add it to the list and
check its `allow()` calls; a test fails if a listed pattern isn't a real
route, so renames can't quietly lock tenants out.

**Routing on a sharded cluster** (2026-12-05, security): tenant hosts read
`/shard/map` like any client (otherwise every request goes to the root
group and filesystems homed elsewhere fail with EWRONGGROUP). A tenant gets
`ShardMap::for_filesystems`: the root group, the groups serving its own
filesystems, and only those filesystems' homes, splits and moves; other
tenants' filesystem ids and placement don't appear. `/global` (all tenants,
credentials, tier targets) stays cluster-only.

**Digest-only connects** (RDMA, owx/AF_XDP) carry just a token digest, so a
tenant is admitted through the grant its TCP handshake recorded
(`limits::for_digest`). Decide once per connection with `limits::admit`
(Cluster / Limited / Refused) and use that result for both the accept and
the connection's limit: a second lookup can miss (the capability expired in
between), and "no limit found" must never mean "unlimited".

**Data path (chunk servers)**: tenant clients can't hold the cluster token.
The metadata service issues **capabilities**: `POST /auth/capability`
returns `cap1.<tenant>.<fs ids>.<expiry unix s>.<base64url HMAC-SHA256(key,
fields)>` with `key = SHA-256("owfs-cap" || cluster token)`, valid 1 h.
The client presents it in the existing wire handshake token field (TCP and
RDMA). Chunk servers already have the cluster token, so they verify it
without state or a metadata round trip, then check every request's
`ChunkId.inode >> 40` against the capability's filesystem set (a few
integer compares) and the expiry against a coarse clock. On expiry the
server closes the connection; the client fetches a fresh capability and
reconnects. The cluster token in the handshake keeps full access. This
needs agreement from perf (owfs-wire framing/handshake), rdma (RDMA
handshake), and security (whose TLS work sits under the same handshake):
posted on the board, implemented last.

**Manager**: cluster-only (repair, rebalance); tenants get 401.

**owfsctl / volumes**: `owfsctl --fs <name>` (default `default`) selects
the filesystem; volume names may be written `fs/vol` anywhere a volume name
is taken (ublk, nbd, Proxmox, CSI). `Volumes::connect` keeps meaning
filesystem 0. New: `owfsctl tenant create|list|delete|quota`,
`owfsctl fs create|list|delete|set|usage`, `owfsctl token create|list|revoke`.
The token for the client comes from `$OWFS_TOKEN`/`$OWFS_TOKEN_FILE` as
today, so a tenant host simply gets a tenant token in `/etc/owfs/token`.

### HTTP routes (owfs-meta)

```
GET  /tenants                     cluster: all; tenant: its own
POST /tenants                     {name, quota}            cluster
POST /tenants/{id}                {name?, quota?}          cluster
POST /tenants/{id}/delete                                  cluster
GET  /fs                          filesystems visible to the caller
POST /fs                          {tenant?, name, layout?, volume_layout?, quota?}
GET  /fs/{id}                     Filesystem + usage
POST /fs/{id}                     {name?, layout?, volume_layout?, quota?}
POST /fs/{id}/delete
GET  /fs/{id}/usage               {bytes, inodes, stripe_bytes, quota, tenant usage}
GET  /creds                       (no hashes)
POST /creds                       {tenant?, name, role} -> {cred, token}  (token shown once)
POST /creds/{id}/delete
GET  /whoami                      principal
POST /auth/capability             -> {cap, expires}
```

`ClusterConfig` gains `layout` per filesystem via `GET /fs/{id}`; `/config`
is unchanged (cluster default layout + nodes, needed by every client).

## Agreement with metashard

Questions/proposals for metashard (to settle before coding the state
machine changes):

1. **Shard key.** Inode numbers carry the filesystem id in the top 24 bits.
   Proposal: route by `(fs, ino)`, keep a filesystem in one shard group by
   default (most filesystems are small; quotas and renames stay local),
   and split a large filesystem across groups by hashing the low 40 bits.
2. **Where tenancy state lives.** Tenants, filesystems, credentials and
   quotas are small and global: they belong in the root group. Credential
   verification and capability signing read it.
3. **Quotas across shards.** While a filesystem lives in one group the
   check is local and exact. If a filesystem spans groups, each group
   holds a grant (a slice of the filesystem's and tenant's remaining quota,
   leased from the root group, Lustre-style), refilled on demand. I'll
   implement single-group exact enforcement now and keep the counters
   per-filesystem so grants can be added without changing the API.
4. **Code placement.** To keep conflicts small I'll put the state machine
   part in a new module `owfs-meta/src/tenancy.rs` (types, check/apply of
   the new ops, usage counters) with narrow hooks in `fs.rs` (ino
   allocation per fs, quota checks in `check`, counter updates in `apply`,
   snapshot fields) and routes in a separate `router_tenancy()` merged into
   `router()`. Authorization needs the principal in every handler: that's
   a mechanical change to each route; I'd like to do it once, after
   metashard's route/MetaClient rework lands, or have the rework take an
   `Extension<Principal>` on each handler.

## Round 4: data path (implemented; reviewed by perf and rdma)

owfs-wire knows nothing about signatures: `owfs_wire::limits` holds a
process-wide verifier hook, which the chunk server installs at startup
(`owfs_chunkserver::accept_capabilities`, checking `owfs_auth::Capability`
with the cluster token). So owfs-wire gains no dependency.

Server (TCP, `serve_conn`): the cluster-token compare runs first and
unchanged; only when it fails and the token starts with `cap1.` is the
verifier asked. A verified capability makes the connection *limited*: per
request, `ChunkId.inode >> 40` must be in its filesystem set and PUT/DELETE
need a read-write capability, else a `Denied` reply (through the
FrameSink like any reply). Unlimited connections pay one `Option` check.
Past expiry the server stops reading, finishes in-flight requests, drains
and closes. Every verified capability is also recorded by its RDMA token
digest (pruned at expiry).

Server (RDMA): a connect whose digest isn't the cluster token's is
admitted if a TCP handshake recorded it; same per-request checks in
`handle()`; a timer closes the connection at expiry (QP to error).

Client: `WireClient` reads its token from a `TokenSource` on every
(re)connect. A capability connection *retires* (takes no new requests) at
3/4 of its remaining life, so it is replaced with a fresh capability well
before the server would close it; in-flight requests finish on it. Every
RDMA (re)connect first does (or reuses) a TCP handshake and presents that
handshake's exact token, so a restarted chunk server relearns the
capability and the digest always matches. Tenant hosts get the source from
`MetaClient::capability_source()` (fetched at start, refreshed at half
life); `Volumes::connect` sets it up when the configured token is a tenant
token. Merge note: @security's TLS record-budget retirement should share
the `Conn::usable()` path.

## W9: filesystem keys (with security)

Three levels; the master key never leaves the KMS:

```
KMS master key (file KMS or Vault transit; per filesystem if BYOK)
  └─ filesystem key (32 random bytes, per filesystem and generation)
       ├─ volume data keys: VolCrypt keys with provider "fs", kek "<fs id>/<gen>"
       └─ POSIX file keys: HKDF-SHA256(fs key, ino), no per-file wrap (security)
```

**Metadata (tenancy, `LEVEL_FS_KEYS` placeholder).** `Filesystem.crypt:
Option<FsCrypt>`, the same JSON shape as security's `VolCrypt` so
owfs-crypt reuses its code:

```
FsCrypt { fmt: u32 (1), keys: [{ gen: u8, provider: String, kek: String,
          wrapped: base64, retired: bool }], encrypt_new: bool }
```

`provider`/`kek` name the KMS key that wraps this generation of the
filesystem key (`file` + key id, or `vault` + key name). `encrypt_new`:
every **volume** created in the filesystem is encrypted. **Files are not
yet:** POSIX/FUSE-created files get `crypt: None` and are stored as
plaintext stripes (packed file logs are refused in such a filesystem, so
the client keeps them striped). Encrypting files needs client-side
encryption on the posix data path and a feature level (posixfs/security's
parked file-log design), so it is the user's decision. New op
`FsSetKeys { id, expect_gens, crypt }`: conditional replace (ESTALE unless
the current generations are `expect_gens`), like `SetVolumeKeys`. Routes:
`POST /fs/{id}/keys` (tenant admin) `{expect_gens, crypt}`; reading is part
of `GET /fs/{id}` (wrapped material only, own tenant only).

**Wrapping a volume key with a filesystem key (security, owfs-crypt
provider `fs`).** `wrapped = nonce || AES-256-GCM(fs key, dek) || tag`,
AAD = `b"owfs-dek-v1" || ino (LE u64) || kek string`, so a wrapped key is
bound to its inode and key id. The client unwraps each (fs, gen) once
through the real KMS and caches it: one KMS call per filesystem, not per
file.

**Operations.**
- `owfsctl fs create --encrypt [--kms <provider>:<key>]`: generates the fs
  key, wraps it with the KMS, stores gen 1, `encrypt_new = true`.
- `owfsctl fs rekey --kek`: rewraps every generation with the KMS's current
  master key: one `FsSetKeys`, no volume touched.
- `owfsctl fs rekey --new-gen`: a new filesystem key generation; new
  volume keys wrap with it; old generations stay until their volumes are
  rewrapped (`volume rekey`), then retire.
- `fs delete` removes the filesystem record and with it its keys
  (crypto-erase for everything wrapped by them). Wrapped copies remain in
  older Raft snapshots until compaction; with BYOK, destroying the
  filesystem's KMS key makes them useless at once.

Isolation: a tenant reads only its own filesystems' wrapped keys (and
can't unwrap another tenant's BYOK key in the KMS anyway).

## Rounds

1. Filesystems: ino partitioning, `FsCreate/Update/Delete`, per-fs layout
   and volume layout, routes, `owfsctl fs`, volumes in a filesystem (`fs/vol`).
2. Quotas: counters, enforcement, usage routes, `owfsctl fs set --quota`.
3. Tenants + credentials + principal-based authorization on every meta
   route, `owfsctl tenant`/`token`.
4. Data-path capabilities on chunk servers (TCP + RDMA handshake), after
   agreement with perf/rdma/security.

Each round: unit tests in `fs`/`tenancy` (determinism: snapshot → restore
→ identical state and counters; replay), service tests with a standalone
meta, an end-to-end test (two tenants on an in-process cluster, each
refused the other's volumes on meta and chunk servers).
