# Design: metadata at scale (membership changes, sharding, cross-shard transactions)

Status: implemented (branch `metashard`; levels 16 membership, 17 sharding). See "As built" at the end. Owner: metashard. Gap list item 2
([weka-gap.md](weka-gap.md#2-metadata-at-scale)). Agreed with tenancy
(ino layout, where tenancy state lives): see the board, 2026-12-03.

Today one Raft group (`owfs-meta`: `fs.rs` state machine, `raft.rs`,
routes in `lib.rs`) holds all metadata, and `MetaClient` sends everything to
its leader. That's fine for a few servers and the limit around 10+. This
design adds three things, in this order:

1. **Raft membership changes**: add and remove metadata servers online.
2. **Many Raft groups**: metadata split by filesystem, and a large
   filesystem split further into buckets, with a routing table in a root
   group and clients routing by key.
3. **Cross-shard operations** (rename, mkdir, unlink across groups): two-
   phase commit with the root group as coordinator.

A single-group cluster keeps working exactly as today and is upgraded in
place (one feature level per step, see "Levels").

## Terms

| term | meaning |
|---|---|
| server | one `owfs-meta` process (one URL). Hosts replicas of one or more groups. |
| group | one Raft group with its own log, journal and state machine (`Fs`). Id `GroupId = u32`. |
| root group | group 0. The existing single group becomes it. Holds cluster-global state, the routing table, and coordinates transactions. Also an ordinary shard. |
| member | a server's replica in a group: `{id, url, voter}`. `id` is stable for the group's lifetime (not a position). |
| bucket | `(fs, b)`, `b = local & 0xFFF`: the unit a filesystem is split into. 4096 per filesystem. |
| home | the group holding an unsplit filesystem. |

## 1. Membership changes

### Model

A group's configuration is a list of members `Member { id: u32, url,
voter: bool }`. Non-voters (learners) receive the log but don't vote or
count for commit; a new server joins as a learner, catches up (usually via
InstallSnapshot), then gets promoted.

**Single-server changes** (Raft thesis §4.1), not joint consensus: each
change adds or removes at most one voter, so any old majority and any new
majority overlap. Rules:

- The configuration is carried in the log as `Op::ConfChange { members }`
  (the full new list). A server uses the **latest configuration in its
  log, committed or not**. Truncating the entry reverts to the previous one
  (from the log, or the snapshot).
- The leader accepts a change only if (a) the previous change has
  committed, and (b) it has committed an entry of its current term (the
  Ongaro fix for the single-server bug; our leader commits a `Noop` on
  election, so this just means "after that").
- Voter set changes by at most one; learner add/remove is free.
- Snapshots carry the configuration: `SnapshotBlob.members` (serde
  default: absent = the static `--peer` list).
- A leader that removes itself keeps leading until the entry commits,
  then steps down (it doesn't count itself toward that commit).
- A removed server stops campaigning once it applies its removal; leader
  stickiness (already there) keeps a lagging removed server from
  disrupting the others.

`Core` stops indexing by peer position: `next_index`, `match_index`,
`contact` become maps keyed by member id, and replicator tasks start and
stop as members come and go. `RaftConfig.peers` (the `--peer` list) becomes
the *bootstrap* configuration: ids = positions, all voters, used until the
log or snapshot holds a `ConfChange`. Existing clusters therefore keep their
ids, and `voted_for` in the hard state keeps its meaning.

### Operator flow

```
owfsctl meta members [--group G]            # list: id, url, voter, match index, lag
owfsctl meta add URL [--group G]            # learner -> wait caught up -> voter
owfsctl meta remove ID|URL [--group G]      # demote/remove; leader transfers itself out last
owfsctl meta transfer ID [--group G]        # leadership transfer (TimeoutNow)
```

`meta add` on group 0 for a brand-new server: start it with `owfs-meta
--device D --join http://existing:7000 --url http://new:7000` (empty journal,
no `--format`): it waits as a passive replica until the leader sends it a
snapshot. Routes: `GET /raft/members`, `POST /raft/members/add`,
`/raft/members/remove`, `/raft/transfer`.

Also added for this: `POST /raft/timeout_now` (leadership transfer target
starts an election immediately, ignoring stickiness).

## 2. Many Raft groups

### Key space

Inode numbers carry the filesystem (tenancy's layout):

```
 63            40 39                                   12 11        0
+----------------+---------------------------------------+-----------+
|  fs id (24 b)  |  per-bucket counter (28 b)            | bucket    |
+----------------+---------------------------------------+-----------+
                  \___________ local (40 b) ______________________/
```

- `fs_of(ino) = ino >> 40`, `bucket_of(ino) = ino & 0xFFF`.
- Filesystem 0's existing inodes (sequential from 2) are untouched: their
  low bits already spread them over all 4096 buckets.
- While a filesystem lives in one group, inodes are still allocated from
  the per-filesystem sequential counter (fs 0: `Fs.next_ino`). Once a
  filesystem is split, each bucket allocates `fs<<40 | c<<12 | b` from its
  own counter `c`, which starts above the filesystem's sequential counter
  at split time and moves with the bucket. Inode numbers are never reused.
- Everything keyed by an inode lives in that inode's bucket: the inode, a
  directory's entries, stripe maps, snapshots, the refcounted chunk table
  entries it owns, WAL and segment-log state, leases (soft state).
  **Clones are allocated in their source's bucket**, so shared chunk
  refcounts never cross buckets.
- A directory entry lives with its **parent directory** and may point at
  an inode in another bucket. The parent's group keeps a small stub for
  such entries (`ino -> kind`), so `readdir` needs no remote lookups.

### Routing table (root group)

```rust
pub struct ShardMap {
    pub epoch: u64,                         // bumps on every change
    pub groups: BTreeMap<GroupId, GroupInfo>,  // members (urls) per group: a hint for clients
    pub homes: BTreeMap<u32, GroupId>,      // fs -> group; absent = group 0
    pub splits: BTreeMap<u32, Vec<GroupId>>, // fs -> 4096 entries, for split filesystems
    pub moves: Vec<BucketMove>,             // in progress
}
group_of(ino) = splits[fs][bucket] if split, else homes[fs], else 0
```

Default placement: **a whole filesystem lives in one group** (most are
small; quotas and renames stay local, no transactions). New filesystems go
to the group with the fewest inodes unless the operator names one. A big
filesystem is split with `owfsctl meta split FS` (spreads its buckets over
all groups) and buckets move with `owfsctl meta move FS[/BUCKETS] GROUP`.

### Cluster-global state

The root group owns the state every group needs: the chunk server registry
(nodes), the cluster feature level, the `ShardMap`, the registry of
metadata servers, and tenancy's tenants/filesystems/credentials/quotas.
Other groups hold a read-only copy, replicated through their own log as
`Op::GlobalSync { epoch, global }`: the group leader watches the root
(long-poll `GET /global?after=EPOCH`) and proposes a sync when it moves.
State machine code reads `fs.global()` the same way in either place.
Checks that use global state (a stripe's nodes exist, a quota) are
deterministic because the copy changes only through the group's log. A
commit naming a chunk server the group hasn't heard of yet makes the
service layer sync first and retry once.

### Hosting

A server hosts any number of group replicas. Group 0 keeps its journal on
`--device` (unchanged). Other groups' journals are image files in
`--group-dir` (default `/var/lib/owfs/meta-groups`, `group-<id>.img`,
`--group-size`, default 1 GiB, sparse). A server's group manager watches
the `ShardMap` and starts (or, after removal, stops and deletes) replicas
whose member list names its `--url`.

Every group is served on the same port: group `g`'s routes are the
existing routes under `/g/{g}/...` (the per-group router is nested, handler
signatures don't change). Group 0 is also served at the bare paths, which
is what old clients and old peers use. Raft peers address each other as
`http://host:port/g/{g}` (`/raft/append` etc. appended as today).

New groups: `owfsctl meta group create --members URL,URL,URL` proposes
`GroupCreate` in the root; each named server formats a fresh journal for
the group with the initial members; the group starts empty (it owns no
buckets until something moves there).

### Bucket and filesystem moves

Driven by the root leader, every step idempotent and recorded in the root
log, so a new root leader resumes an interrupted move:

1. root: `MoveBegin { fs, buckets, from, to }` (routing unchanged).
2. source: `BucketFreeze` (ops on those buckets get `EBUSY`; clients
   retry; waits for prepared transactions touching them to finish).
3. root reads the export from the source leader (`GET /g/{from}/export`),
   target applies it as `BucketImport` parts (≤ 1 MiB each, bounded log
   entries), state "importing" (not served).
4. root: `MoveCommit` (routing now points at the target, epoch + 1).
5. target: `BucketActivate`; source: `BucketDrop`. `MoveEnd` in the root.

Leases are leader soft state and don't move: the target starts a lease
grace period for the moved buckets (renewals accepted, new holders refused
for one TTL), exactly as after a leader change.

### Clients

`MetaClient`'s API is unchanged. Internally it fetches the `ShardMap` from
the root (`GET /shard/map`; a 404 or a single-group map means legacy mode:
bare paths to group 0, exactly today's behaviour) and keeps one leader
cache per group. Requests go to `group_of(key)`; a server that doesn't own
the key answers **421 `EWRONGGROUP`** with its map epoch, and the client
refreshes the map and retries.

| route kind | key | examples |
|---|---|---|
| per inode | `ino` | `/inode`, `/stripes`, `/commit`, `/setattr`, `/wal/*`, `/seg/*`, `/snapshot*`, `/rollback`, `/lease/*`, `/placement` |
| per dentry | `parent` | `/lookup`, `/readdir`, `/mkdir`, `/create`, `/unlink`, `/rmdir`, `/clone` (dest) |
| global | root | `/config`, `/nodes*`, `/cluster/*`, tenancy routes |
| scans | every group, merged | `/allstripes`, `/wals`, `/seglogs` |

`lookup` of an entry whose inode lives elsewhere returns `EREMOTE` with the
inode number in the error body; the client fetches the inode from its
group (fewer than one in 4096 lookups in an unsplit filesystem: never).

### Mapping of existing ops

| op | group(s) |
|---|---|
| `Create`, `Mkdir` | parent's group; new inode allocated in the parent's bucket (files) or a hashed bucket (dirs) of a split fs. Cross-group only for split filesystems: dirs then go through a transaction. |
| `Unlink`, `Rmdir` | parent's group if the child is local, else a transaction |
| `Rename` | same parent: parent's group. Otherwise local if every key (both dentries, the moved inode, a replaced inode) is in one group and it isn't a directory moving to a new parent; else a transaction. |
| `Clone` | source's group allocates the clone in its bucket; the entry is in the destination parent's group: a transaction if they differ |
| `SetAttr`, `CommitStripes`, `WalStart`, `UpdatePlacement`, snapshots, `Rollback`, all segment-log ops | the inode's group |
| `AddNode`, `SetNodeState`, `SetNodeDomain`, `SetLevel` | root, then copied out by `GlobalSync` |
| `Noop` | any |

`Fs::check` refuses with `EXDEV`-like `ECROSSGROUP` (never seen by
clients: the service turns it into a transaction) any op whose keys aren't
all local, so a misrouted op can never half-apply. `is_within` (rename
cycle check) stops at a non-local ancestor with the same error.

## 3. Cross-shard transactions

Two-phase commit, root group as coordinator, all state in Raft logs:

```
client ── POST /txn/rename ──▶ root leader (coordinator)
  1. plan: read the keys (lookups), build per-group sub-op lists
  2. root log: TxnBegin { id, groups, plan }
  3. each group: TxnPrepare { id, ops }   -> check every sub-op, lock its keys, vote
  4. root log: TxnDecide { id, commit }   (first decision wins; idempotent)
  5. each group: TxnCommit { id } / TxnAbort { id }  -> apply / unlock
  6. root log: TxnEnd { id }
```

- **Sub-ops** (`TxnOp`), each local to one group: `LinkEntry { parent,
  name, ino, kind, expect }`, `UnlinkEntry { parent, name, expect_ino }`,
  `NewInode { inode }`, `DropInode { ino }` (files: free stripes; dirs:
  must be empty), `SetDirParent { ino, parent }`, `AdjustNlink { ino,
  delta }`, plus tenancy's `DropFsRoot`.
- **Locks** are replicated state (`Fs.locks`, survive leader changes):
  exclusive on dentries `(parent, name)` and on inodes being created,
  dropped or reparented; shared on a parent directory that gains or loses
  an entry. A normal op that touches a locked key fails with `EBUSY`
  (clients already retry `EBUSY`).
- **Presumed abort.** No `TxnDecide { commit: true }` in the root log =
  abort. The root leader's recovery loop finishes every open transaction
  (resends decisions, aborts undecided ones older than a few seconds).
  Participants never decide on their own: if the root is down, locks stay
  until it's back (the root being down blocks cross-shard ops anyway).
- **Directory renames to a new parent** always go through the coordinator,
  even within one group, and the coordinator serializes them (one at a
  time), then checks for cycles by walking the destination's ancestors.
  Only those renames change ancestry, so the walk can't race another.
- Results: the coordinator gathers `Mutated` (freed stripes) from the
  participants and answers the client as the single-group op would.

Cost: about 3 Raft commits plus the participants' prepare and commit, in
parallel per phase. Only split filesystems pay it, and only for ops whose
keys span groups.

## Considered: WEKA's model

WEKA runs thousands of "virtual metadata servers" per cluster. Each one is a
shard that journals into the erasure-coded block layer instead of
replicating to peers. Owners are computed from a hash ring keyed by inode
and 8 MB file range, and a failed shard is taken over by replaying its
journal on another node ([research notes](../../owfs-coord/research/weka/NOTES.md),
"Metadata and coordination"). What we take from it, and what we don't:

- **Many small units, few heavy ones: adopted.** Buckets (4096 per
  filesystem) are the mobile unit. Groups are the replication unit. Moving
  a bucket costs an export of its state, not a new Raft group, so we can
  rebalance at fine grain without running thousands of Raft heartbeats.
- **Computed placement with redirects: mostly adopted.** `group_of(ino)` is
  arithmetic plus one table lookup (the table is a few KB, cached by every
  client), and a wrong guess costs one `EWRONGGROUP` redirect. The table
  instead of a pure hash ring lets an operator place a filesystem on purpose
  and makes a bucket move atomic (one root log entry).
- **Journal on EC storage, no peer replication: not now.** It saves 2 of
  the 3 metadata copies' CPU and network, but takeover needs fencing: the
  old owner must be provably unable to append once a new one replays. WEKA
  never explains theirs. Raft gives us that for free (terms, majorities),
  and the metadata rate is far from the bottleneck today. If it becomes
  one, the place to change is the group's log backend: a group whose log is
  a segment-log volume with an epoch-fenced writer lease (the seglog already
  has epochs and sealing) could replace Raft per group without touching
  routing, buckets or transactions.
- **What a journal-on-EC takeover would have to get right (W6).** Say a
  group's log were a segment-log volume instead of Raft. Takeover then
  means: a new owner seals the old owner's epoch at the last segment it
  can prove durable, replays, and appends in a new epoch. Three things must
  hold, and today's code already has the parts:
  1. *The old owner can't append after the seal.* Its segments go to its
     own epoch's chunk ids. Once sealed, replay ignores anything past the
     seal, so late writes are orphans, never log entries. (Segment epochs
     and `EpochStart.seal` already work this way for volumes.)
  2. *The old owner can't commit derived state after takeover.* Every
     change it makes elsewhere (here: answering clients, or writing the
     routing table) must carry a generation that the takeover bumps. That's
     exactly `LeaseFence`/`lease_gen` (level 13): the takeover proposes the
     fence, and anything stamped with the old generation is refused.
  3. *Exactly one takeover wins.* Two survivors racing to adopt the same
     shard need a single arbiter. With Raft per group that's the group's
     own majority. With journal-on-EC it has to be someone else's log,
     e.g. the root group recording "shard s: owner x, generation g" (a
     lease, refreshed like volume write leases).
  So the swap is possible without new primitives. What it costs is (3): a
  lease round trip to the root on every takeover, and the root's
  availability on that path. Raft groups pay with 3× replication of a
  small, cheap log instead. Decision: keep Raft per group. Revisit if
  metadata CPU or network on the servers shows up in profiles.
  Measured (docs/benchmarks.md, "Metadata groups"): the same 3 servers do
  18–19k creates+setattrs/s with one group and 23–25.5k/s with three
  (1.24–1.37×, 4 runs), all in one test process. More groups pay off
  when they spread over more servers' CPUs and journals.
- **Sharding inside a file (8 MB ranges): later.** One huge stripe volume's
  map lives in one bucket. Segment volumes keep their block map in the log,
  so their metadata is tiny. If stripe volumes need it, the stripe map can be
  split by range into sub-buckets the same way, with the inode record
  staying put.

## Levels

| placeholder | ops |
|---|---|
| `LEVEL_MEMBERSHIP` | `ConfChange` |
| `LEVEL_METASHARD` | `GlobalSync`, `GroupCreate`, `GroupMembers`, `Move*`, `Bucket*`, `Txn*`; `ECROSSGROUP` refusals; per-bucket allocation |

Upgrade of an existing cluster: install everywhere, `owfsctl cluster
upgrade` (raises to both). Nothing changes until an operator creates a
second group and moves something there. Old clients keep working against
group 0 only (legacy paths); **upgrade every client before moving data out
of group 0**: `owfsctl meta move` refuses while any client of an old build
is seen holding a lease (best effort) and warns otherwise.

## What other agents need to do

- **Anything keyed by inode** (new `Fs` maps, inode fields): include it in
  `Fs::export_bucket` / `import_bucket` (a test fails if a field is
  missing from the round trip). Keep it in the inode's bucket.
- **Never walk from one inode to another** in `fs.rs` without handling a
  non-local inode (`self.inodes[&x]` panics on a remote one). Use
  `Fs::local(ino)`.
- **New op**: say which class it is (per inode, per dentry, global,
  multi-key). Per-inode and per-dentry ops just work; global ops go to the
  root (`GlobalSync` copies the result); multi-key ops need a transaction
  plan: ask metashard.
- **Global scans** (fsck, manager): call `MetaClient`, which fans out and
  merges. Don't build HTTP URLs to the metadata service by hand.
- **tenancy**: tenancy state in the root's global state; per-fs inode
  allocation through `Fs::alloc_ino(fs, parent)`; quotas exact while a
  filesystem is unsplit; `FsDelete` as a transaction with `DropFsRoot`.
- **Routes**: add them to `router()` as today; they appear under
  `/g/{g}` automatically. Say in the route table above which kind they are.

## Rounds

1. Membership changes (stable member ids, learners, `ConfChange`,
   leadership transfer, owfsctl), tests: add/remove under load, leader
   removes itself, crash mid-change, restart replays the configuration.
2. Multi-group hosting, `ShardMap`, `GlobalSync`, `/g/{g}` routes,
   `MetaClient` routing, filesystem/bucket moves, scans fan out.
3. Transactions: coordinator, locks, recovery; rename/mkdir/rmdir/unlink/
   clone across groups; randomized test against a single-group model.

## As built (differences from the proposal)

- Every metadata server is a member of the root group (voter or learner):
  that's how each one gets the routing table to decide what to host.
  `group-create` refuses servers that aren't.
- New directories in a split filesystem go to the bucket `(parent, name)`
  hashes to (a transaction when that's another group). Files go with their
  directory. `Create` stays single-group.
- Tenancy state rides `GlobalSync` like nodes and the level; quota usage is
  per group (exact while a filesystem is unsplit, as agreed with tenancy).
- Hard links (posixfs): a cross-group unlink only drops the inode at its
  last link. POSIX `change` counters and quota usage are kept by committed
  transactions like by the single-group ops.
- posixfs's `/posix`, `/lock`, `/unlock`, `/open`, `/close` and
  `/posix/readdir` go to the inode's group. Sessions are created in the
  root group and adopted by every other group (`/session/adopt`), so a
  session id is valid wherever the inodes it touches live.
- Rebalancing is an operator command, `owfsctl meta rebalance`. Each
  group's leader counts committed writes per (fs, bucket) in memory
  (`GET /shard/load`, cluster-only; charged to the directory for entry ops,
  to the inode otherwise). The command samples for `--window` seconds and
  plans with `shard::plan_rebalance`. Each round moves about half the gap
  between the busiest and the idlest group: a whole filesystem if one
  carries at least a quarter of the gap (it stays unsplit, so its directory
  ops stay single-group), else the busiest buckets. One bucket hotter than
  the gap is left alone (moving it only moves the hot spot; that needs
  splitting a hot directory, which isn't built). `--dry-run` prints the
  plan. Nothing rebalances automatically; a manager loop could call the
  same library functions (`MetaClient::rebalance_plan`).
