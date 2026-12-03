//! The namespace as a deterministic state machine.
//!
//! Every change is an `Op` that carries all of its inputs (including the new
//! inode number and the timestamp), so applying the same ops in the same
//! order always yields the same tree. That's what makes journal replay exact.
//!
//! Mutations are two-phase: `check` validates against current state (and is
//! the only place errors happen), then `apply` performs it and can't fail.
//! Only checked ops are journaled, so replay never sees an invalid op.

use crate::shard::{Buckets, Global, GroupId, Ownership};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use thiserror::Error;

#[path = "fs_shard.rs"]
mod sharded;
pub use sharded::BucketPart;
#[path = "fs_txn.rs"]
mod txn;
pub use txn::{CoordTxn, Prepared, TxnId, TxnOp};

pub const ROOT: u64 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    File,
    Dir,
}

/// Erasure-coding layout a file was created with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layout {
    pub data: u8,
    pub parity: u8,
    pub chunk_size: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inode {
    pub ino: u64,
    pub kind: Kind,
    pub mode: u32,
    pub size: u64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub nlink: u32,
    /// Parent directory (directories only; needed for rename cycle checks).
    pub parent: u64,
    pub layout: Option<Layout>,
    /// Linked clone: the snapshot this file was cloned from.
    #[serde(default)]
    pub origin: Option<Origin>,
    /// Write-ahead log of small writes (volumes), if one is in use.
    #[serde(default)]
    pub wal: Option<Wal>,
    /// Volume stored as a segment log (4 KiB redirect-on-write) instead of
    /// stripes. See docs/design-4k-placement.md.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seg: Option<SegLog>,
}

/// Segment-log volume state kept in metadata: where each epoch's segments
/// live, and the latest block-map checkpoint. Segment chunks are
/// `ChunkId { stripe: SEG_STRIPE | epoch, version: segment, index: shard }`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegLog {
    /// (epoch, nodes: one per shard, k data then m parity), ascending.
    pub epochs: Vec<(u64, Vec<u32>)>,
    pub checkpoint: Option<MapCheckpoint>,
    /// (epoch, last segment) of epochs a writer has moved on from: every
    /// segment up to that number was written, so replay failing to decode
    /// one of them is data loss, not an unacknowledged tail.
    #[serde(default)]
    pub sealed: Vec<(u64, u64)>,
    /// Snapshots: each pins a map checkpoint (and every epoch its map
    /// points into, which the cleaner then leaves alone).
    #[serde(default)]
    pub snapshots: Vec<SegSnap>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegSnap {
    pub name: String,
    pub ckpt: MapCheckpoint,
    pub size: u64,
    pub created: i64,
}

impl SegLog {
    pub fn snapshot(&self, name: &str) -> Option<&SegSnap> {
        self.snapshots.iter().find(|s| s.name == name)
    }

    /// Last segment of a sealed epoch.
    pub fn sealed(&self, epoch: u64) -> Option<u64> {
        self.sealed.iter().find(|(e, _)| *e == epoch).map(|(_, n)| *n)
    }

    pub fn nodes(&self, epoch: u64) -> Option<&[u32]> {
        self.epochs.iter().find(|(e, _)| *e == epoch).map(|(_, n)| n.as_slice())
    }
}

/// A block-map checkpoint: `nsegs` map segments from `first_seg` in
/// `epoch`, holding `bytes` bytes. Replay continues after its last segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct MapCheckpoint {
    pub epoch: u64,
    pub first_seg: u64,
    pub nsegs: u64,
    pub bytes: u64,
}

/// Segment-log chunks live in this part of a file's stripe-index space.
pub const SEG_STRIPE: u64 = 1 << 62;

/// A volume's write-ahead log: records `1..` of `epoch` live (replicated) on
/// `nodes`; everything up to `applied` has been written back into stripes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wal {
    pub epoch: u64,
    pub nodes: Vec<u32>,
    pub applied: u64,
}

/// WAL chunks live in this part of a file's stripe-index space:
/// ChunkId { stripe: WAL_STRIPE | epoch, version: record seq, index: replica }.
pub const WAL_STRIPE: u64 = 1 << 63;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Origin {
    pub ino: u64,
    pub snapshot: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotInfo {
    pub name: String,
    pub size: u64,
    pub created_ns: i64,
}

/// Placeholder in a stripe's node list for a shard that isn't stored
/// anywhere yet (written with a relaxed quorum, or lost); repair fills it.
pub const NO_NODE: u32 = u32::MAX;

/// Where one stripe's current version lives: `nodes[i]` holds shard `i`.
/// Stored per stripe (not recomputed), so cluster membership changes can
/// never make existing data unfindable.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StripeLoc {
    /// Inode the chunks were written under. Usually the file itself; for a
    /// linked clone's unmodified stripes, the clone's origin.
    pub ino: u64,
    pub version: u64,
    pub nodes: Vec<u32>,
}

/// A newly written stripe version to commit (version 0 = make it a hole).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StripeWrite {
    pub stripe: u64,
    pub version: u64,
    pub nodes: Vec<u32>,
}

/// A stripe version that's no longer referenced and whose shards can be
/// deleted from the chunk servers.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FreedStripe {
    pub ino: u64,
    pub stripe: u64,
    pub version: u64,
    pub nodes: Vec<u32>,
}

/// Ceph-style node states: a Down node is expected back (nothing moves); an
/// Out node is gone and its shards get rebuilt elsewhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeState {
    Up,
    Down,
    Out,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: u32,
    pub url: String,
    pub state: NodeState,
    /// Failure domain (e.g. the server's or rack's name). Placement puts a
    /// stripe's shards in as many different domains as it can. Empty: the
    /// node is a domain of its own.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub domain: String,
}

impl NodeInfo {
    /// Key nodes share iff they're in the same failure domain.
    pub fn domain_key(&self) -> String {
        domain_key(self.id, &self.domain)
    }
}

/// Failure domain key for a node: its domain, or itself if it has none.
pub fn domain_key(id: u32, domain: &str) -> String {
    if domain.is_empty() {
        format!("#node{id}")
    } else {
        domain.to_string()
    }
}

/// Domain names: 1-64 of `[A-Za-z0-9._:/-]`, or empty to clear.
fn check_domain(d: &str) -> FsResult<()> {
    let ok = d.len() <= 64 && !d.starts_with('#') && d.bytes().all(|b| b.is_ascii_alphanumeric() || b"._:/-".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(FsError::Invalid)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirEntry {
    pub name: String,
    pub ino: u64,
    pub kind: Kind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    Mkdir { parent: u64, name: String, ino: u64, mode: u32, now: i64 },
    Create { parent: u64, name: String, ino: u64, mode: u32, now: i64, layout: Layout },
    Unlink { parent: u64, name: String, now: i64 },
    Rmdir { parent: u64, name: String, now: i64 },
    Rename { parent: u64, name: String, new_parent: u64, new_name: String, now: i64 },
    SetAttr { ino: u64, size: Option<u64>, mode: Option<u32>, mtime_ns: Option<i64>, now: i64 },
    /// Point stripes at newly written versions (version 0 = make it a hole),
    /// optionally setting the size. This is the commit point of a write: the
    /// new shards are already stored, the old versions stay intact until here.
    /// `wal`: (epoch, seq) of the last write-ahead-log record this write-back
    /// covers, recorded atomically with the new stripes.
    CommitStripes {
        ino: u64,
        stripes: Vec<StripeWrite>,
        size: Option<u64>,
        now: i64,
        #[serde(default)]
        wal: Option<(u64, u64)>,
    },
    /// Start a new write-ahead-log epoch on `nodes` (the epoch number is
    /// assigned at apply time: previous + 1).
    WalStart { ino: u64, nodes: Vec<u32> },
    /// Move shards of a stripe version to other nodes (rebuild, rebalance,
    /// repair). Conditional: refused with ESTALE if the stripe has been
    /// rewritten since, so a move can never clobber newer data.
    UpdatePlacement { ino: u64, stripe: u64, version: u64, nodes: Vec<u32> },
    AddNode { id: u32, url: String },
    SetNodeState { id: u32, state: NodeState },
    /// Freeze the file's current stripe map and size under `name`.
    Snapshot { ino: u64, name: String, now: i64 },
    DeleteSnapshot { ino: u64, name: String },
    /// Make the file's contents those of snapshot `name` again.
    Rollback { ino: u64, name: String, now: i64 },
    /// New file sharing every stripe of `src`'s snapshot (copy-on-write).
    Clone { src: u64, snapshot: String, parent: u64, name: String, ino: u64, mode: u32, now: i64 },
    /// Does nothing. A new Raft leader commits one to commit earlier entries.
    Noop,
    /// Raise the cluster feature level (never lowers it). Proposed only once
    /// every metadata server supports `level`; see `MAX_LEVEL`.
    SetLevel { level: u32 },
    /// Put a node in a failure domain ("" = its own). Level 2.
    SetNodeDomain { id: u32, domain: String },
    /// Make an empty file a segment-log volume. Level 3.
    SegInit { ino: u64 },
    /// Open the next segment epoch on `nodes` (epoch assigned at apply:
    /// previous + 1), sealing the writer's previous epoch at its last
    /// segment (`seal`: (epoch, last segment)). Level 3.
    EpochStart {
        ino: u64,
        nodes: Vec<u32>,
        #[serde(default)]
        seal: Option<(u64, u64)>,
    },
    /// Record a block-map checkpoint written into the log. Level 3.
    MapCheckpoint { ino: u64, ckpt: MapCheckpoint },
    /// Move shards of a segment epoch (repair/rebalance). Conditional:
    /// refused with ESTALE unless the epoch's nodes are still `old`. Level 3.
    UpdateEpochPlacement { ino: u64, epoch: u64, old: Vec<u32>, nodes: Vec<u32> },
    /// The cleaner moved every live block out of a sealed epoch: forget it
    /// (its chunks are then garbage). Never the newest epoch, nor the one
    /// holding the current map checkpoint. Level 3.
    EpochFree { ino: u64, epoch: u64 },
    /// Pin a map checkpoint the writer just took as snapshot `name`. Level 3.
    SegSnapshot { ino: u64, name: String, ckpt: MapCheckpoint, size: u64, now: i64 },
    /// Drop a segment-volume snapshot (its epochs become cleanable). Level 3.
    SegSnapshotDelete { ino: u64, name: String },
    /// Raft configuration change: the group's full new member list. Takes
    /// effect when appended (see `raft`); nothing in the namespace changes.
    /// `LEVEL_MEMBERSHIP`.
    ConfChange { members: Vec<crate::raft::Member> },
    // ---- sharding (LEVEL_METASHARD, see fs_shard.rs and docs/design-metashard.md)
    /// Non-root group: adopt the root's global state (nodes, level, map).
    GlobalSync { global: Global },
    /// Root: a new group on these servers (id assigned at apply if ALLOCATE_NODE).
    GroupCreate { id: GroupId, members: Vec<String> },
    /// Root: the servers hosting a group (a routing hint for clients).
    GroupMembers { id: GroupId, members: Vec<String> },
    /// Root: start moving buckets of `fs` (id assigned at apply if 0).
    MoveBegin { id: u64, fs: u32, buckets: Buckets, from: GroupId, to: GroupId },
    /// Root: the routing table now points the move's buckets at `to`.
    MoveCommit { id: u64 },
    /// Root: give up a move that hasn't committed.
    MoveAbort { id: u64 },
    /// Root: the move is finished on both sides.
    MoveEnd { id: u64 },
    /// Source: stop changing these buckets (reads still served).
    BucketFreeze { fs: u32, buckets: Buckets },
    BucketUnfreeze { fs: u32, buckets: Buckets },
    /// Forget all state of these buckets (source after a move; target
    /// before importing, to discard a half-done earlier attempt).
    BucketDrop { fs: u32, buckets: Buckets },
    /// Target: one part of a bucket export (not served until activated).
    BucketImport { part: Box<BucketPart> },
    /// Target: start serving imported buckets.
    BucketActivate { fs: u32, buckets: Buckets },
    // ---- cross-group transactions (LEVEL_METASHARD, fs_txn.rs)
    /// Participant: check these sub-ops and lock their keys (or refuse).
    TxnPrepare { id: u64, ops: Vec<TxnOp> },
    /// Participant: apply a prepared transaction (no-op if unknown).
    TxnCommit { id: u64, now: i64 },
    /// Participant: forget a prepared transaction (no-op if unknown).
    TxnAbort { id: u64 },
    /// Root: start coordinating (id assigned at apply if 0).
    TxnBegin { id: u64, plan: Vec<(GroupId, Vec<TxnOp>)>, now: i64 },
    /// Root: the outcome (the first decision recorded wins).
    TxnDecide { id: u64, commit: bool },
    /// Root: every participant has the outcome.
    TxnEnd { id: u64 },
}

/// Highest cluster feature level this build understands.
///
/// The level is part of the replicated state. An op kind (or a change in an
/// op's meaning) introduced later gets the next level in `Op::min_level`,
/// and is refused until the cluster has been raised to that level, which
/// the leader only does once every metadata server reports supporting it.
/// So a half-upgraded cluster never writes an entry an old server can't
/// replay.
///
/// | level | adds |
/// |-------|------|
/// | 1     | everything up to and including `SetLevel` (the baseline) |
/// | 2     | `SetNodeDomain` (failure domains) |
/// | 3     | `SegInit`, `EpochStart`, `MapCheckpoint`, `UpdateEpochPlacement`, `EpochFree`, `SegSnapshot`, `SegSnapshotDelete` (segment-log volumes) |
/// | 4     | `Clone` of a segment volume (linked clone: a new segment log whose unwritten blocks read from the origin snapshot) |
/// | LEVEL_MEMBERSHIP | `ConfChange` (Raft membership changes) |
/// | LEVEL_METASHARD | `GlobalSync`, `Group*`, `Move*`, `Bucket*` (sharding) |
pub const MAX_LEVEL: u32 = 6;

/// Raft membership changes (`ConfChange`). Placeholder number: the main
/// session assigns the real one at merge (see LEVELS.md).
pub const LEVEL_MEMBERSHIP: u32 = 5;

/// Metadata sharding (groups, moves, global sync). Placeholder number.
pub const LEVEL_METASHARD: u32 = 6;

/// Cluster level at which `Clone` accepts a segment volume.
pub const SEG_CLONE_LEVEL: u32 = 4;

impl Op {
    /// Cluster feature level needed before this op may be committed.
    pub fn min_level(&self) -> u32 {
        match self {
            Op::SetNodeDomain { .. } => 2,
            Op::SegInit { .. } | Op::EpochStart { .. } | Op::MapCheckpoint { .. } | Op::UpdateEpochPlacement { .. }
            | Op::EpochFree { .. }
            | Op::SegSnapshot { .. }
            | Op::SegSnapshotDelete { .. } => 3,
            Op::ConfChange { .. } => LEVEL_MEMBERSHIP,
            op if op.is_shard_op() || op.is_txn_op() => LEVEL_METASHARD,
            _ => 1,
        }
    }
}

fn level_one() -> u32 {
    1
}

/// Sentinel: allocate at apply time (see `Fs::resolve`).
pub const ALLOCATE: u64 = 0;
pub const ALLOCATE_NODE: u32 = u32::MAX;

/// POSIX-style errors; the names travel over the wire and map to errno.
#[derive(Debug, Clone, PartialEq, Eq, Error, Serialize, Deserialize)]
pub enum FsError {
    #[error("ENOENT")]
    NotFound,
    #[error("EEXIST")]
    Exists,
    #[error("ENOTDIR")]
    NotDir,
    #[error("EISDIR")]
    IsDir,
    #[error("ENOTEMPTY")]
    NotEmpty,
    #[error("EINVAL")]
    Invalid,
    #[error("ENAMETOOLONG")]
    NameTooLong,
    #[error("ESTALE")]
    Stale,
    #[error("EBUSY")]
    Busy,
    /// Needs a higher cluster feature level (finish upgrading every server).
    #[error("EOPNOTSUPP")]
    NotSupported,
    /// This metadata group doesn't own the key (refresh the shard map).
    #[error("EWRONGGROUP")]
    WrongGroup,
    /// The op's keys live in more than one group: it needs a transaction.
    #[error("ECROSSGROUP")]
    CrossGroup,
}

impl FsError {
    pub fn errno_name(&self) -> String {
        self.to_string()
    }
    pub fn from_errno_name(s: &str) -> Option<Self> {
        Some(match s {
            "ENOENT" => Self::NotFound,
            "EEXIST" => Self::Exists,
            "ENOTDIR" => Self::NotDir,
            "EISDIR" => Self::IsDir,
            "ENOTEMPTY" => Self::NotEmpty,
            "EINVAL" => Self::Invalid,
            "ENAMETOOLONG" => Self::NameTooLong,
            "ESTALE" => Self::Stale,
            "EBUSY" => Self::Busy,
            "EOPNOTSUPP" => Self::NotSupported,
            "EWRONGGROUP" => Self::WrongGroup,
            "ECROSSGROUP" => Self::CrossGroup,
            _ => return None,
        })
    }
}

pub type FsResult<T> = Result<T, FsError>;

/// (chunk owner inode, stripe, version): one physical stripe version.
type ChunkKey = (u64, u64, u64);
/// A stripe map entry: (chunk owner inode, version).
type MapEntry = (u64, u64);

/// A physical stripe version, shared by every map (file, snapshot, clone)
/// that references it. Freed when the last reference goes.
#[derive(Debug, Clone)]
struct Chunk {
    nodes: Vec<u32>,
    data: u8,
    refs: u32,
}

#[derive(Debug, Clone)]
struct Snap {
    size: u64,
    created: i64,
    map: BTreeMap<u64, MapEntry>,
}

pub struct Fs {
    inodes: HashMap<u64, Inode>,
    dirs: HashMap<u64, BTreeMap<String, u64>>,
    /// Per file: stripe index -> current version. Absent = hole.
    maps: HashMap<u64, BTreeMap<u64, MapEntry>>,
    snaps: HashMap<u64, BTreeMap<String, Snap>>,
    chunks: HashMap<ChunkKey, Chunk>,
    nodes: BTreeMap<u32, NodeInfo>,
    next_ino: u64,
    level: u32,
    // ---- sharding (fs_shard.rs)
    /// Which group this state machine is (fixed for its lifetime).
    group: GroupId,
    /// Buckets this group serves.
    own: Ownership,
    /// Buckets being moved out: no changes (reads still served).
    frozen: BTreeMap<u32, Buckets>,
    /// Buckets imported but not yet served.
    importing: BTreeMap<u32, Buckets>,
    /// Kinds of inodes that local directory entries point at but that live
    /// in another bucket (so readdir needs no remote lookups).
    remote: HashMap<u64, Kind>,
    /// Next per-bucket counter of filesystems this group owns partially.
    bucket_next: BTreeMap<(u32, u16), u64>,
    /// Sequential inode counter (local part) of filesystems other than 0
    /// (filesystem 0 uses `next_ino`).
    fs_next: BTreeMap<u32, u64>,
    /// Root: authoritative global state (map, epoch); others: the copy from
    /// the last `GlobalSync` (nodes and level live in their own fields).
    global: Global,
    /// Transactions prepared here, not yet committed or aborted.
    txns: BTreeMap<u64, Prepared>,
    /// Root: transactions it coordinates.
    coord: BTreeMap<u64, CoordTxn>,
    next_txn: u64,
}

/// Complete serializable state of the namespace (Raft snapshot payload).
/// Plain vectors so it encodes as JSON without map-key restrictions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsSnapshot {
    inodes: Vec<Inode>,
    dirs: Vec<(u64, Vec<(String, u64)>)>,
    maps: Vec<(u64, Vec<(u64, u64, u64)>)>,
    #[allow(clippy::type_complexity)]
    snaps: Vec<(u64, Vec<(String, u64, i64, Vec<(u64, u64, u64)>)>)>,
    chunks: Vec<(u64, u64, u64, Vec<u32>, u8, u32)>,
    nodes: Vec<NodeInfo>,
    next_ino: u64,
    /// Cluster feature level (absent in snapshots from before levels: 1).
    #[serde(default = "level_one")]
    level: u32,
    // Sharding state, all absent in older snapshots (= a single group).
    #[serde(default)]
    group: GroupId,
    #[serde(default)]
    own: Ownership,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    frozen: Vec<(u32, Buckets)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    importing: Vec<(u32, Buckets)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    remote: Vec<(u64, Kind)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    bucket_next: Vec<(u32, u16, u64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fs_next: Vec<(u32, u64)>,
    #[serde(default)]
    global: Global,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    txns: Vec<Prepared>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    coord: Vec<CoordTxn>,
    #[serde(default)]
    next_txn: u64,
}

impl Fs {
    /// Capture the whole state machine (for log compaction / InstallSnapshot).
    pub fn snapshot(&self) -> FsSnapshot {
        let flat = |m: &BTreeMap<u64, MapEntry>| m.iter().map(|(&s, &(o, v))| (s, o, v)).collect::<Vec<_>>();
        let mut snap = FsSnapshot {
            inodes: self.inodes.values().cloned().collect(),
            dirs: self.dirs.iter().map(|(&i, d)| (i, d.iter().map(|(n, &c)| (n.clone(), c)).collect())).collect(),
            maps: self.maps.iter().map(|(&i, m)| (i, flat(m))).collect(),
            snaps: self
                .snaps
                .iter()
                .map(|(&i, ss)| (i, ss.iter().map(|(n, s)| (n.clone(), s.size, s.created, flat(&s.map))).collect()))
                .collect(),
            chunks: self.chunks.iter().map(|(&(o, s, v), c)| (o, s, v, c.nodes.clone(), c.data, c.refs)).collect(),
            nodes: self.nodes.values().cloned().collect(),
            next_ino: self.next_ino,
            level: self.level,
            group: self.group,
            own: self.own.clone(),
            frozen: self.frozen.iter().map(|(f, b)| (*f, b.clone())).collect(),
            importing: self.importing.iter().map(|(f, b)| (*f, b.clone())).collect(),
            remote: self.remote.iter().map(|(i, k)| (*i, *k)).collect(),
            bucket_next: self.bucket_next.iter().map(|(&(f, b), &n)| (f, b, n)).collect(),
            fs_next: self.fs_next.iter().map(|(f, n)| (*f, *n)).collect(),
            global: self.global.clone(),
            txns: self.txns.values().cloned().collect(),
            coord: self.coord.values().cloned().collect(),
            next_txn: self.next_txn,
        };
        snap.remote.sort_by_key(|r| r.0);
        // Deterministic order, so identical states give identical snapshots.
        snap.inodes.sort_by_key(|i| i.ino);
        snap.dirs.sort_by_key(|d| d.0);
        snap.maps.sort_by_key(|m| m.0);
        snap.snaps.sort_by_key(|s| s.0);
        snap.chunks.sort_by_key(|c| (c.0, c.1, c.2));
        snap
    }

    pub fn restore(s: FsSnapshot) -> Self {
        let unflat = |v: Vec<(u64, u64, u64)>| v.into_iter().map(|(s, o, ver)| (s, (o, ver))).collect::<BTreeMap<_, _>>();
        Self {
            inodes: s.inodes.into_iter().map(|i| (i.ino, i)).collect(),
            dirs: s.dirs.into_iter().map(|(i, d)| (i, d.into_iter().collect())).collect(),
            maps: s.maps.into_iter().map(|(i, m)| (i, unflat(m))).collect(),
            snaps: s
                .snaps
                .into_iter()
                .map(|(i, ss)| {
                    let ss = ss.into_iter().map(|(n, size, created, m)| (n, Snap { size, created, map: unflat(m) })).collect();
                    (i, ss)
                })
                .collect(),
            chunks: s.chunks.into_iter().map(|(o, st, v, nodes, data, refs)| ((o, st, v), Chunk { nodes, data, refs })).collect(),
            nodes: s.nodes.into_iter().map(|n| (n.id, n)).collect(),
            next_ino: s.next_ino,
            level: s.level,
            group: s.group,
            own: s.own,
            frozen: s.frozen.into_iter().collect(),
            importing: s.importing.into_iter().collect(),
            remote: s.remote.into_iter().collect(),
            bucket_next: s.bucket_next.into_iter().map(|(f, b, n)| ((f, b), n)).collect(),
            fs_next: s.fs_next.into_iter().collect(),
            global: s.global,
            txns: s.txns.into_iter().map(|t| (t.id, t)).collect(),
            coord: s.coord.into_iter().map(|t| (t.id, t)).collect(),
            next_txn: s.next_txn.max(1),
        }
    }
}

impl Default for Fs {
    fn default() -> Self {
        Self::new()
    }
}

pub(crate) fn check_name(name: &str) -> FsResult<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0') {
        return Err(FsError::Invalid);
    }
    if name.len() > 255 {
        return Err(FsError::NameTooLong);
    }
    Ok(())
}

fn check_snap_name(name: &str) -> FsResult<()> {
    let ok = !name.is_empty() && name.len() <= 64 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(FsError::Invalid)
    }
}

impl Fs {
    pub fn new() -> Self {
        let root = Inode {
            ino: ROOT,
            kind: Kind::Dir,
            mode: 0o755,
            size: 0,
            mtime_ns: 0,
            ctime_ns: 0,
            nlink: 2,
            parent: ROOT,
            layout: None,
            origin: None,
            wal: None,
            seg: None,
        };
        Self {
            inodes: HashMap::from([(ROOT, root)]),
            dirs: HashMap::from([(ROOT, BTreeMap::new())]),
            maps: HashMap::new(),
            snaps: HashMap::new(),
            chunks: HashMap::new(),
            nodes: BTreeMap::new(),
            next_ino: ROOT + 1,
            level: 1,
            group: crate::shard::ROOT_GROUP,
            own: Ownership::everything(),
            frozen: BTreeMap::new(),
            importing: BTreeMap::new(),
            remote: HashMap::new(),
            bucket_next: BTreeMap::new(),
            fs_next: BTreeMap::new(),
            global: Global::default(),
            txns: BTreeMap::new(),
            coord: BTreeMap::new(),
            next_txn: 1,
        }
    }

    /// Empty state machine of a group other than the root: owns nothing
    /// (and has no root directory) until buckets are moved to it.
    pub fn new_group(group: GroupId) -> Self {
        let mut fs = Self::new();
        if group != crate::shard::ROOT_GROUP {
            fs.group = group;
            fs.own = Ownership::nothing();
            // Groups only exist from this level on (and need it to sync).
            fs.level = LEVEL_METASHARD;
            fs.inodes.clear();
            fs.dirs.clear();
        }
        fs
    }

    /// Current cluster feature level.
    pub fn level(&self) -> u32 {
        self.level
    }

    /// The inode number the next Mkdir/Create should use.
    pub fn next_ino(&self) -> u64 {
        self.next_ino
    }

    pub fn get(&self, ino: u64) -> FsResult<&Inode> {
        self.inodes.get(&ino).ok_or(FsError::NotFound)
    }

    fn dir(&self, ino: u64) -> FsResult<&BTreeMap<String, u64>> {
        match self.get(ino)?.kind {
            Kind::Dir => Ok(&self.dirs[&ino]),
            Kind::File => Err(FsError::NotDir),
        }
    }

    pub fn lookup(&self, parent: u64, name: &str) -> FsResult<&Inode> {
        let ino = *self.dir(parent)?.get(name).ok_or(FsError::NotFound)?;
        self.get(ino)
    }

    fn resolve(&self, map: &BTreeMap<u64, MapEntry>) -> Vec<(u64, StripeLoc)> {
        map.iter()
            .map(|(&s, &(owner, version))| {
                let nodes = self.chunks[&(owner, s, version)].nodes.clone();
                (s, StripeLoc { ino: owner, version, nodes })
            })
            .collect()
    }

    /// Current stripe map of a file.
    pub fn stripe_map(&self, ino: u64) -> FsResult<Vec<(u64, StripeLoc)>> {
        match self.get(ino)?.kind {
            Kind::File => Ok(self.maps.get(&ino).map(|m| self.resolve(m)).unwrap_or_default()),
            Kind::Dir => Err(FsError::IsDir),
        }
    }

    fn snap(&self, ino: u64, name: &str) -> FsResult<&Snap> {
        self.snaps.get(&ino).and_then(|s| s.get(name)).ok_or(FsError::NotFound)
    }

    /// (size, stripe map) of a snapshot.
    pub fn snapshot_map(&self, ino: u64, name: &str) -> FsResult<(u64, Vec<(u64, StripeLoc)>)> {
        let s = self.snap(ino, name)?;
        Ok((s.size, self.resolve(&s.map)))
    }

    pub fn snapshots(&self, ino: u64) -> FsResult<Vec<SnapshotInfo>> {
        if let Some(seg) = &self.get(ino)?.seg {
            return Ok(seg.snapshots.iter().map(|s| SnapshotInfo { name: s.name.clone(), size: s.size, created_ns: s.created }).collect());
        }
        Ok(self
            .snaps
            .get(&ino)
            .map(|m| m.iter().map(|(n, s)| SnapshotInfo { name: n.clone(), size: s.size, created_ns: s.created }).collect())
            .unwrap_or_default())
    }

    /// Every physical stripe version (live, snapshot-only or shared by
    /// clones), once: (owner inode, stripe, location). The manager's view.
    pub fn all_stripes(&self) -> Vec<(u64, u64, StripeLoc)> {
        let mut v: Vec<_> = self
            .chunks
            .iter()
            .map(|(&(ino, s, version), c)| (ino, s, StripeLoc { ino, version, nodes: c.nodes.clone() }))
            .collect();
        v.sort_by_key(|(i, s, l)| (*i, *s, l.version));
        v
    }

    fn add_ref(&mut self, key: ChunkKey) {
        self.chunks.get_mut(&key).expect("referenced chunk exists").refs += 1;
    }

    fn unref(&mut self, key: ChunkKey) -> Option<FreedStripe> {
        let c = self.chunks.get_mut(&key).expect("referenced chunk exists");
        c.refs -= 1;
        if c.refs > 0 {
            return None;
        }
        let c = self.chunks.remove(&key).unwrap();
        Some(FreedStripe { ino: key.0, stripe: key.1, version: key.2, nodes: c.nodes })
    }

    fn unref_map(&mut self, map: BTreeMap<u64, MapEntry>) -> Vec<FreedStripe> {
        map.into_iter().filter_map(|(s, (owner, v))| self.unref((owner, s, v))).collect()
    }

    fn ref_map(&mut self, map: &BTreeMap<u64, MapEntry>) {
        for (&s, &(owner, v)) in map {
            self.add_ref((owner, s, v));
        }
    }

    /// Every file with a write-ahead log (scrub needs to know live WAL chunks).
    /// Every segment-log volume's state (scrub keeps their chunks).
    pub fn seglogs(&self) -> Vec<(u64, SegLog)> {
        let mut v: Vec<_> = self.inodes.values().filter_map(|i| i.seg.clone().map(|s| (i.ino, s))).collect();
        v.sort_by_key(|(i, _)| *i);
        v
    }

    pub fn wals(&self) -> Vec<(u64, Wal)> {
        let mut v: Vec<_> = self.inodes.values().filter_map(|i| i.wal.clone().map(|w| (i.ino, w))).collect();
        v.sort_by_key(|(i, _)| *i);
        v
    }

    pub fn nodes(&self) -> Vec<NodeInfo> {
        self.nodes.values().cloned().collect()
    }

    pub fn next_node_id(&self) -> u32 {
        self.nodes.keys().next_back().map_or(0, |&k| k + 1)
    }

    fn check_placement(&self, ino: u64, nodes: &[u32]) -> FsResult<()> {
        let l = self.get(ino)?.layout.ok_or(FsError::Invalid)?;
        self.check_nodes(l.data as usize + l.parity as usize, l.data as usize, nodes)
    }

    fn check_nodes(&self, width: usize, data: usize, nodes: &[u32]) -> FsResult<()> {
        if nodes.len() != width {
            return Err(FsError::Invalid);
        }
        let mut seen = std::collections::HashSet::new();
        let mut stored = 0;
        for &n in nodes {
            if n == NO_NODE {
                continue;
            }
            if !self.nodes.contains_key(&n) || !seen.insert(n) {
                return Err(FsError::Invalid); // unknown node, or two shards on one node
            }
            stored += 1;
        }
        if stored < data {
            return Err(FsError::Invalid); // not even readable
        }
        Ok(())
    }

    fn stripe_bytes(i: &Inode) -> u64 {
        i.layout.map_or(1, |l| l.data as u64 * l.chunk_size as u64).max(1)
    }

    /// Drop a deleted file's map and snapshots. Stripes still referenced
    /// elsewhere (e.g. by linked clones) survive.
    fn free_all(&mut self, ino: u64) -> Vec<FreedStripe> {
        let mut freed = self.maps.remove(&ino).map(|m| self.unref_map(m)).unwrap_or_default();
        for (_, snap) in self.snaps.remove(&ino).unwrap_or_default() {
            freed.extend(self.unref_map(snap.map));
        }
        freed
    }

    /// Drop stripes that lie entirely at or beyond `size` (truncate).
    fn free_beyond(&mut self, ino: u64, size: u64) -> Vec<FreedStripe> {
        let first = size.div_ceil(Self::stripe_bytes(&self.inodes[&ino]));
        let gone = self.maps.get_mut(&ino).map(|m| m.split_off(&first)).unwrap_or_default();
        self.unref_map(gone)
    }

    pub fn readdir(&self, ino: u64) -> FsResult<Vec<DirEntry>> {
        Ok(self
            .dir(ino)?
            .iter()
            .map(|(name, &i)| DirEntry { name: name.clone(), ino: i, kind: self.kind_of(i) })
            .collect())
    }

    /// Is `ino` equal to or inside directory `ancestor`? Refused with
    /// `CrossGroup` if the walk reaches an inode this group doesn't hold
    /// (the transaction coordinator checks those renames).
    fn is_within(&self, mut ino: u64, ancestor: u64) -> FsResult<bool> {
        loop {
            if ino == ancestor {
                return Ok(true);
            }
            let i = self.inodes.get(&ino).ok_or(FsError::CrossGroup)?;
            if ino == ROOT || i.parent == ino {
                return Ok(false); // a filesystem root
            }
            ino = i.parent;
        }
    }

    /// Fill in identifiers chosen at apply time. In a replicated log the
    /// proposer can't know the final order of concurrent ops, but every
    /// replica applies the same order, so they all resolve identically.
    pub fn resolve_ids(&self, op: Op) -> Op {
        match op {
            Op::Mkdir { parent, name, ino: ALLOCATE, mode, now } => {
                let ino = self.alloc_ino(parent, &name);
                Op::Mkdir { parent, name, ino, mode, now }
            }
            Op::Create { parent, name, ino: ALLOCATE, mode, now, layout } => {
                let ino = self.alloc_ino(parent, &name);
                Op::Create { parent, name, ino, mode, now, layout }
            }
            Op::Clone { src, snapshot, parent, name, ino: ALLOCATE, mode, now } => {
                // In the source's bucket: shared chunk refcounts never cross buckets.
                let ino = self.alloc_ino_in(src);
                Op::Clone { src, snapshot, parent, name, ino, mode, now }
            }
            op if op.is_shard_op() => self.resolve_shard_ids(op),
            op if op.is_txn_op() => self.resolve_txn_ids(op),
            Op::AddNode { id: ALLOCATE_NODE, url } => Op::AddNode { id: self.next_node_id(), url },
            op => op,
        }
    }

    /// Refuse (EBUSY) to drop a segment volume, or one of its snapshots,
    /// that a linked clone reads from.
    fn check_not_seg_base(&self, ino: u64, snapshot: Option<&str>) -> FsResult<()> {
        let used = self.inodes.values().any(|i| {
            i.seg.is_some() && i.origin.as_ref().is_some_and(|o| o.ino == ino && snapshot.is_none_or(|s| s == o.snapshot))
        });
        if used {
            Err(FsError::Busy)
        } else {
            Ok(())
        }
    }

    pub fn check(&self, op: &Op) -> FsResult<()> {
        if op.min_level() > self.level {
            return Err(FsError::NotSupported);
        }
        if op.is_shard_op() {
            return self.check_shard_op(op);
        }
        if op.is_txn_op() {
            return self.check_txn_op(op);
        }
        self.check_placement_of(op)?;
        self.check_locks(op)?;
        match op {
            // Validated by the leader before proposing (see raft): it's
            // already in effect by the time it's applied.
            Op::Noop | Op::ConfChange { .. } => {}
            Op::GlobalSync { .. }
            | Op::GroupCreate { .. }
            | Op::GroupMembers { .. }
            | Op::MoveBegin { .. }
            | Op::MoveCommit { .. }
            | Op::MoveAbort { .. }
            | Op::MoveEnd { .. }
            | Op::BucketFreeze { .. }
            | Op::BucketUnfreeze { .. }
            | Op::BucketDrop { .. }
            | Op::BucketImport { .. }
            | Op::BucketActivate { .. }
            | Op::TxnPrepare { .. }
            | Op::TxnCommit { .. }
            | Op::TxnAbort { .. }
            | Op::TxnBegin { .. }
            | Op::TxnDecide { .. }
            | Op::TxnEnd { .. } => unreachable!("handled above"),
            // Deterministic on every replica: only monotonic. Whether servers
            // *support* the level is checked by the leader before proposing.
            Op::SetLevel { level } => {
                if *level <= self.level {
                    return Err(FsError::Invalid);
                }
            }
            Op::Mkdir { parent, name, .. } | Op::Create { parent, name, .. } => {
                check_name(name)?;
                if self.dir(*parent)?.contains_key(name) {
                    return Err(FsError::Exists);
                }
            }
            Op::Unlink { parent, name, .. } => {
                let i = self.lookup(*parent, name)?;
                if i.kind == Kind::Dir {
                    return Err(FsError::IsDir);
                }
                self.check_not_seg_base(i.ino, None)?;
            }
            Op::Rmdir { parent, name, .. } => {
                let i = self.lookup(*parent, name)?;
                if i.kind != Kind::Dir {
                    return Err(FsError::NotDir);
                }
                if !self.dirs[&i.ino].is_empty() {
                    return Err(FsError::NotEmpty);
                }
            }
            Op::Rename { parent, name, new_parent, new_name, .. } => {
                check_name(new_name)?;
                let src = self.lookup(*parent, name)?;
                let dst_dir = self.dir(*new_parent)?;
                if src.kind == Kind::Dir && parent != new_parent && self.is_within(*new_parent, src.ino)? {
                    return Err(FsError::Invalid); // can't move a dir inside itself
                }
                if let Some(&dst) = dst_dir.get(new_name) {
                    let dst = &self.inodes[&dst];
                    match (src.kind, dst.kind) {
                        _ if dst.ino == src.ino => {}
                        (Kind::Dir, Kind::Dir) if !self.dirs[&dst.ino].is_empty() => return Err(FsError::NotEmpty),
                        (Kind::Dir, Kind::File) => return Err(FsError::NotDir),
                        (Kind::File, Kind::Dir) => return Err(FsError::IsDir),
                        // Replacing a file deletes it: not a clone's base.
                        (Kind::File, Kind::File) => self.check_not_seg_base(dst.ino, None)?,
                        _ => {}
                    }
                }
            }
            Op::SetAttr { ino, size, .. } => {
                let i = self.get(*ino)?;
                if i.kind == Kind::Dir && size.is_some() {
                    return Err(FsError::IsDir);
                }
                // Shrinking a segment volume would leave mapped blocks past
                // the end that a later grow would expose.
                if i.seg.is_some() && size.is_some_and(|s| s < i.size) {
                    return Err(FsError::NotSupported);
                }
            }
            Op::WalStart { ino, nodes } => {
                let i = self.get(*ino)?;
                if i.kind != Kind::File {
                    return Err(FsError::IsDir);
                }
                if i.seg.is_some() {
                    return Err(FsError::Invalid);
                }
                if nodes.is_empty() || nodes.iter().any(|n| !self.nodes.contains_key(n)) {
                    return Err(FsError::Invalid);
                }
            }
            Op::CommitStripes { ino, stripes, size, .. } => {
                let i = self.get(*ino)?;
                if i.kind == Kind::Dir {
                    return Err(FsError::IsDir);
                }
                if i.seg.is_some() {
                    return Err(FsError::Invalid);
                }
                let final_size = size.unwrap_or(i.size);
                let sb = Self::stripe_bytes(i);
                for w in stripes.iter().filter(|w| w.version != 0) {
                    if w.stripe.saturating_mul(sb) >= final_size {
                        return Err(FsError::Invalid); // stripe beyond end of file
                    }
                    self.check_placement(*ino, &w.nodes)?;
                }
            }
            Op::UpdatePlacement { ino, stripe, version, nodes } => {
                // Refused once no map (file, snapshot or clone) references
                // this stripe version any more.
                let c = self.chunks.get(&(*ino, *stripe, *version)).ok_or(FsError::Stale)?;
                self.check_nodes(c.nodes.len(), c.data as usize, nodes)?;
            }
            Op::Snapshot { ino, name, .. } => {
                check_snap_name(name)?;
                let i = self.get(*ino)?;
                if i.kind != Kind::File {
                    return Err(FsError::IsDir);
                }
                if i.seg.is_some() {
                    return Err(FsError::NotSupported); // not yet for segment volumes
                }
                if self.snap(*ino, name).is_ok() {
                    return Err(FsError::Exists);
                }
            }
            Op::DeleteSnapshot { ino, name } | Op::Rollback { ino, name, .. } => {
                if self.get(*ino)?.seg.is_some() {
                    return Err(FsError::NotSupported);
                }
                self.snap(*ino, name)?;
            }
            Op::Clone { src, snapshot, parent, name, .. } => {
                self.check_clone_source(*src, snapshot)?;
                check_name(name)?;
                if self.dir(*parent)?.contains_key(name) {
                    return Err(FsError::Exists);
                }
            }
            Op::AddNode { id, url } => {
                if url.is_empty() {
                    return Err(FsError::Invalid);
                }
                if self.nodes.contains_key(id) || self.nodes.values().any(|n| &n.url == url) {
                    return Err(FsError::Exists);
                }
            }
            Op::SetNodeState { id, .. } => {
                if !self.nodes.contains_key(id) {
                    return Err(FsError::NotFound);
                }
            }
            Op::SetNodeDomain { id, domain } => {
                check_domain(domain)?;
                if !self.nodes.contains_key(id) {
                    return Err(FsError::NotFound);
                }
            }
            Op::SegInit { ino } => {
                let i = self.get(*ino)?;
                if i.kind != Kind::File {
                    return Err(FsError::IsDir);
                }
                if i.seg.is_some() {
                    return Err(FsError::Exists);
                }
                // Only an empty file: no stripes, no log, not a clone.
                if i.wal.is_some() || i.origin.is_some() || self.maps.get(ino).is_some_and(|m| !m.is_empty()) {
                    return Err(FsError::Invalid);
                }
            }
            Op::EpochStart { ino, nodes, seal } => {
                let log = self.get(*ino)?.seg.as_ref().ok_or(FsError::Invalid)?;
                // Sealing twice with the same end is harmless (a retried
                // request); a different end for a sealed epoch is not.
                if let Some((e, n)) = seal {
                    if log.nodes(*e).is_none() || log.sealed(*e).is_some_and(|m| m != *n) {
                        return Err(FsError::Invalid);
                    }
                }
                // NO_NODE marks a shard position with no node (a degraded
                // epoch, written while too few nodes were up).
                let real: Vec<&u32> = nodes.iter().filter(|&&n| n != NO_NODE).collect();
                let distinct: std::collections::HashSet<_> = real.iter().collect();
                if real.is_empty() || distinct.len() != real.len() || real.iter().any(|n| !self.nodes.contains_key(n)) {
                    return Err(FsError::Invalid);
                }
            }
            Op::EpochFree { ino, epoch } => {
                let seg = self.get(*ino)?.seg.as_ref().ok_or(FsError::Invalid)?;
                seg.nodes(*epoch).ok_or(FsError::NotFound)?;
                if seg.sealed(*epoch).is_none()
                    || seg.epochs.last().is_some_and(|(e, _)| e == epoch)
                    || seg.checkpoint.is_some_and(|c| c.epoch == *epoch)
                    || seg.snapshots.iter().any(|s| s.ckpt.epoch == *epoch)
                {
                    return Err(FsError::Busy);
                }
            }
            Op::SegSnapshot { ino, name, ckpt, .. } => {
                check_snap_name(name)?;
                let seg = self.get(*ino)?.seg.as_ref().ok_or(FsError::Invalid)?;
                if seg.snapshot(name).is_some() {
                    return Err(FsError::Exists);
                }
                if seg.nodes(ckpt.epoch).is_none() || ckpt.nsegs == 0 {
                    return Err(FsError::Invalid);
                }
            }
            Op::SegSnapshotDelete { ino, name } => {
                let seg = self.get(*ino)?.seg.as_ref().ok_or(FsError::Invalid)?;
                seg.snapshot(name).ok_or(FsError::NotFound)?;
                self.check_not_seg_base(*ino, Some(name))?;
            }
            Op::UpdateEpochPlacement { ino, epoch, old, nodes } => {
                let seg = self.get(*ino)?.seg.as_ref().ok_or(FsError::Invalid)?;
                let cur = seg.nodes(*epoch).ok_or(FsError::NotFound)?;
                if cur != old.as_slice() {
                    return Err(FsError::Stale);
                }
                let real: Vec<&u32> = nodes.iter().filter(|&&n| n != NO_NODE).collect();
                let distinct: std::collections::HashSet<_> = real.iter().collect();
                if nodes.len() != old.len() || distinct.len() != real.len() || real.iter().any(|n| !self.nodes.contains_key(n)) {
                    return Err(FsError::Invalid);
                }
            }
            Op::MapCheckpoint { ino, ckpt } => {
                let seg = self.get(*ino)?.seg.as_ref().ok_or(FsError::Invalid)?;
                if seg.nodes(ckpt.epoch).is_none() || ckpt.nsegs == 0 {
                    return Err(FsError::Invalid);
                }
                // Checkpoints only move forward in the log.
                if let Some(prev) = seg.checkpoint {
                    if (ckpt.epoch, ckpt.first_seg) <= (prev.epoch, prev.first_seg) {
                        return Err(FsError::Stale);
                    }
                }
            }
        }
        Ok(())
    }

    /// Apply a checked op. Returns stripe versions that are no longer
    /// referenced (their shards can be deleted).
    pub fn apply(&mut self, op: &Op) -> Vec<FreedStripe> {
        let mut freed = Vec::new();
        if op.is_shard_op() {
            return self.apply_shard_op(op);
        }
        if op.is_txn_op() {
            return self.apply_txn_op(op);
        }
        self.note_global_change(op);
        match op.clone() {
            Op::Noop | Op::ConfChange { .. } => {}
            Op::GlobalSync { .. }
            | Op::GroupCreate { .. }
            | Op::GroupMembers { .. }
            | Op::MoveBegin { .. }
            | Op::MoveCommit { .. }
            | Op::MoveAbort { .. }
            | Op::MoveEnd { .. }
            | Op::BucketFreeze { .. }
            | Op::BucketUnfreeze { .. }
            | Op::BucketDrop { .. }
            | Op::BucketImport { .. }
            | Op::BucketActivate { .. }
            | Op::TxnPrepare { .. }
            | Op::TxnCommit { .. }
            | Op::TxnAbort { .. }
            | Op::TxnBegin { .. }
            | Op::TxnDecide { .. }
            | Op::TxnEnd { .. } => unreachable!("handled above"),
            Op::SetLevel { level } => self.level = level,
            Op::Mkdir { parent, name, ino, mode, now } => {
                self.inodes.insert(
                    ino,
                    Inode {
                        ino,
                        kind: Kind::Dir,
                        mode,
                        size: 0,
                        mtime_ns: now,
                        ctime_ns: now,
                        nlink: 2,
                        parent,
                        layout: None,
                        origin: None,
                        wal: None,
            seg: None,
                    },
                );
                self.dirs.insert(ino, BTreeMap::new());
                self.link(parent, name, ino, now);
                self.inodes.get_mut(&parent).unwrap().nlink += 1;
                self.note_alloc(ino);
            }
            Op::Create { parent, name, ino, mode, now, layout } => {
                self.inodes.insert(
                    ino,
                    Inode {
                        ino,
                        kind: Kind::File,
                        mode,
                        size: 0,
                        mtime_ns: now,
                        ctime_ns: now,
                        nlink: 1,
                        parent: 0,
                        layout: Some(layout),
                        origin: None,
                        wal: None,
            seg: None,
                    },
                );
                self.link(parent, name, ino, now);
                self.note_alloc(ino);
            }
            Op::Unlink { parent, name, now } => {
                let ino = self.unlink_entry(parent, &name, now);
                freed.extend(self.free_all(ino));
                self.inodes.remove(&ino);
            }
            Op::Rmdir { parent, name, now } => {
                let ino = self.unlink_entry(parent, &name, now);
                self.inodes.remove(&ino);
                self.dirs.remove(&ino);
                self.inodes.get_mut(&parent).unwrap().nlink -= 1;
            }
            Op::Rename { parent, name, new_parent, new_name, now } => {
                let src = self.dirs[&parent][&name];
                if let Some(&dst) = self.dirs[&new_parent].get(&new_name) {
                    if dst == src {
                        return freed;
                    }
                    let dst_inode = self.inodes.remove(&dst).unwrap();
                    self.dirs.get_mut(&new_parent).unwrap().remove(&new_name);
                    match dst_inode.kind {
                        Kind::File => freed.extend(self.free_all(dst)),
                        Kind::Dir => {
                            self.dirs.remove(&dst);
                            self.inodes.get_mut(&new_parent).unwrap().nlink -= 1;
                        }
                    }
                }
                self.unlink_entry(parent, &name, now);
                self.link(new_parent, new_name, src, now);
                let s = self.inodes.get_mut(&src).unwrap();
                s.ctime_ns = now;
                if s.kind == Kind::Dir {
                    s.parent = new_parent;
                    self.inodes.get_mut(&parent).unwrap().nlink -= 1;
                    self.inodes.get_mut(&new_parent).unwrap().nlink += 1;
                }
            }
            Op::SetAttr { ino, size, mode, mtime_ns, now } => {
                if let Some(s) = size {
                    freed.extend(self.free_beyond(ino, s));
                }
                let i = self.inodes.get_mut(&ino).unwrap();
                if let Some(s) = size {
                    i.size = s;
                    i.mtime_ns = now;
                }
                if let Some(m) = mode {
                    i.mode = m;
                }
                if let Some(t) = mtime_ns {
                    i.mtime_ns = t;
                }
                i.ctime_ns = now;
            }
            Op::WalStart { ino, nodes } => {
                let i = self.inodes.get_mut(&ino).unwrap();
                let epoch = i.wal.as_ref().map_or(1, |w| w.epoch + 1);
                i.wal = Some(Wal { epoch, nodes, applied: 0 });
            }
            Op::CommitStripes { ino, stripes, size, now, wal } => {
                if let (Some((epoch, seq)), Some(w)) = (wal, self.inodes.get_mut(&ino).unwrap().wal.as_mut()) {
                    if w.epoch == epoch && seq > w.applied {
                        w.applied = seq;
                    }
                }
                let data = self.inodes[&ino].layout.map_or(1, |l| l.data);
                let mut dropped = Vec::new();
                for w in stripes {
                    let map = self.maps.entry(ino).or_default();
                    let old = if w.version == 0 {
                        map.remove(&w.stripe)
                    } else {
                        let key = (ino, w.stripe, w.version);
                        let old = map.insert(w.stripe, (ino, w.version));
                        self.chunks.entry(key).or_insert(Chunk { nodes: w.nodes, data, refs: 0 }).refs += 1;
                        old
                    };
                    if let Some((owner, v)) = old {
                        dropped.push((owner, w.stripe, v));
                    }
                }
                freed.extend(dropped.into_iter().filter_map(|k| self.unref(k)));
                if let Some(s) = size {
                    freed.extend(self.free_beyond(ino, s));
                    self.inodes.get_mut(&ino).unwrap().size = s;
                }
                let i = self.inodes.get_mut(&ino).unwrap();
                i.mtime_ns = now;
                i.ctime_ns = now;
            }
            Op::UpdatePlacement { ino, stripe, version, nodes } => {
                // One update covers every file/snapshot/clone sharing it.
                self.chunks.get_mut(&(ino, stripe, version)).unwrap().nodes = nodes;
            }
            Op::Snapshot { ino, name, now } => {
                let map = self.maps.get(&ino).cloned().unwrap_or_default();
                self.ref_map(&map);
                let size = self.inodes[&ino].size;
                self.snaps.entry(ino).or_default().insert(name, Snap { size, created: now, map });
            }
            Op::DeleteSnapshot { ino, name } => {
                let snap = self.snaps.get_mut(&ino).unwrap().remove(&name).unwrap();
                freed.extend(self.unref_map(snap.map));
            }
            Op::Rollback { ino, name, now } => {
                let snap = self.snaps[&ino][&name].clone();
                self.ref_map(&snap.map);
                let old = self.maps.insert(ino, snap.map).unwrap_or_default();
                freed.extend(self.unref_map(old));
                let i = self.inodes.get_mut(&ino).unwrap();
                i.size = snap.size;
                i.mtime_ns = now;
                i.ctime_ns = now;
            }
            Op::Clone { src, snapshot, parent, name, ino, mode, now } => {
                self.clone_inode(src, &snapshot, ino, mode, now);
                self.link(parent, name, ino, now);
            }
            Op::AddNode { id, url } => {
                self.nodes.insert(id, NodeInfo { id, url, state: NodeState::Up, domain: String::new() });
            }
            Op::SetNodeState { id, state } => {
                self.nodes.get_mut(&id).unwrap().state = state;
            }
            Op::SetNodeDomain { id, domain } => {
                self.nodes.get_mut(&id).unwrap().domain = domain;
            }
            Op::SegInit { ino } => {
                self.inodes.get_mut(&ino).unwrap().seg = Some(SegLog::default());
            }
            Op::EpochStart { ino, nodes, seal } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                if let Some(s) = seal {
                    if !seg.sealed.contains(&s) {
                        seg.sealed.push(s);
                    }
                }
                let epoch = seg.epochs.last().map_or(1, |(e, _)| e + 1);
                seg.epochs.push((epoch, nodes));
            }
            Op::MapCheckpoint { ino, ckpt } => {
                self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap().checkpoint = Some(ckpt);
            }
            Op::SegSnapshot { ino, name, ckpt, size, now } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                seg.snapshots.push(SegSnap { name, ckpt, size, created: now });
            }
            Op::SegSnapshotDelete { ino, name } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                seg.snapshots.retain(|s| s.name != name);
            }
            Op::EpochFree { ino, epoch } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                seg.epochs.retain(|(e, _)| *e != epoch);
                seg.sealed.retain(|(e, _)| *e != epoch);
            }
            Op::UpdateEpochPlacement { ino, epoch, nodes, .. } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                if let Some(e) = seg.epochs.iter_mut().find(|(e, _)| *e == epoch) {
                    e.1 = nodes;
                }
            }
        }
        freed
    }

    /// `src` can be cloned from its snapshot `snapshot`.
    pub(crate) fn check_clone_source(&self, src: u64, snapshot: &str) -> FsResult<()> {
        let i = self.get(src)?;
        if i.kind != Kind::File {
            return Err(FsError::IsDir);
        }
        match &i.seg {
            // Same op, new meaning for segment volumes: only once
            // every server can replay it (the level is replicated
            // state, so this is deterministic on every replica).
            Some(_) if self.level < SEG_CLONE_LEVEL => return Err(FsError::NotSupported),
            Some(seg) => {
                seg.snapshot(snapshot).ok_or(FsError::NotFound)?;
            }
            None => {
                self.snap(src, snapshot)?;
            }
        }
        Ok(())
    }

    /// The inode half of `Clone` (no directory entry): a new file sharing
    /// every stripe of `src`'s snapshot, or for a segment volume a linked
    /// clone layered over it. Checked by the caller.
    pub(crate) fn clone_inode(&mut self, src: u64, snapshot: &str, ino: u64, mode: u32, now: i64) {
        let snapshot = snapshot.to_string();
        if self.inodes[&src].seg.is_some() {
                // Linked clone of a segment volume: an empty segment log
                // layered over the origin snapshot (which stays pinned:
                // deleting it, or its volume, is refused while clones exist).
                let size = self.inodes[&src].seg.as_ref().unwrap().snapshot(&snapshot).unwrap().size;
                let layout = self.inodes[&src].layout;
                self.inodes.insert(
                    ino,
                    Inode {
                        ino,
                        kind: Kind::File,
                        mode,
                        size,
                        mtime_ns: now,
                        ctime_ns: now,
                        nlink: 1,
                        parent: 0,
                        layout,
                        origin: Some(Origin { ino: src, snapshot }),
                        wal: None,
                        seg: Some(SegLog::default()),
                    },
                );
                self.note_alloc(ino);
            return;
        }
        {
                let snap = self.snaps[&src][&snapshot].clone();
                let layout = self.inodes[&src].layout;
                self.ref_map(&snap.map);
                self.inodes.insert(
                    ino,
                    Inode {
                        ino,
                        kind: Kind::File,
                        mode,
                        size: snap.size,
                        mtime_ns: now,
                        ctime_ns: now,
                        nlink: 1,
                        parent: 0,
                        layout,
                        origin: Some(Origin { ino: src, snapshot }),
                        wal: None,
            seg: None,
                    },
                );
                self.maps.insert(ino, snap.map);
                self.note_alloc(ino);
        }
    }

    fn link(&mut self, parent: u64, name: String, ino: u64, now: i64) {
        self.dirs.get_mut(&parent).unwrap().insert(name, ino);
        let p = self.inodes.get_mut(&parent).unwrap();
        p.mtime_ns = now;
        p.ctime_ns = now;
    }

    fn unlink_entry(&mut self, parent: u64, name: &str, now: i64) -> u64 {
        let ino = self.dirs.get_mut(&parent).unwrap().remove(name).unwrap();
        let p = self.inodes.get_mut(&parent).unwrap();
        p.mtime_ns = now;
        p.ctime_ns = now;
        ino
    }

    /// Canonical dump of the whole state (tree, maps, snapshots, chunk
    /// table with refcounts), for comparing states in tests.
    pub fn dump(&self) -> String {
        let mut out = String::new();
        let mut inos: Vec<_> = self.inodes.keys().copied().collect();
        inos.sort();
        for ino in inos {
            let i = &self.inodes[&ino];
            out += &format!("{i:?}\n");
            if i.kind == Kind::Dir {
                out += &format!("  dir {:?}\n", self.readdir(ino).unwrap());
            } else {
                out += &format!("  map {:?}\n", self.maps.get(&ino));
                if let Some(snaps) = self.snaps.get(&ino) {
                    for (n, s) in snaps {
                        out += &format!("  snap {n} size={} {:?}\n", s.size, s.map);
                    }
                }
            }
        }
        let mut chunks: Vec<_> = self.chunks.iter().map(|(k, c)| (*k, c.refs, c.nodes.clone())).collect();
        chunks.sort();
        out += &format!("chunks {chunks:?}\nnodes {:?}\n", self.nodes);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };

    /// A namespace with 6 registered chunk servers.
    fn new_fs() -> Fs {
        let mut fs = Fs::new();
        for id in 0..6 {
            run(&mut fs, Op::AddNode { id, url: format!("http://n{id}") }).unwrap();
        }
        fs
    }
    fn w(stripe: u64, version: u64) -> StripeWrite {
        StripeWrite { stripe, version, nodes: if version == 0 { vec![] } else { (0..6).collect() } }
    }
    fn gone(ino: u64, stripe: u64, version: u64) -> FreedStripe {
        FreedStripe { ino, stripe, version, nodes: (0..6).collect() }
    }

    fn run(fs: &mut Fs, op: Op) -> FsResult<Vec<FreedStripe>> {
        fs.check(&op)?;
        Ok(fs.apply(&op))
    }
    fn mkdir(fs: &mut Fs, parent: u64, name: &str) -> FsResult<u64> {
        let ino = fs.next_ino();
        run(fs, Op::Mkdir { parent, name: name.into(), ino, mode: 0o755, now: 1 })?;
        Ok(ino)
    }
    fn create(fs: &mut Fs, parent: u64, name: &str) -> FsResult<u64> {
        let ino = fs.next_ino();
        run(fs, Op::Create { parent, name: name.into(), ino, mode: 0o644, now: 1, layout: L })?;
        Ok(ino)
    }
    fn rename(fs: &mut Fs, p: u64, n: &str, np: u64, nn: &str) -> FsResult<Vec<FreedStripe>> {
        run(fs, Op::Rename { parent: p, name: n.into(), new_parent: np, new_name: nn.into(), now: 2 })
    }

    #[test]
    fn create_lookup_readdir() {
        let mut fs = new_fs();
        let d = mkdir(&mut fs, ROOT, "docs").unwrap();
        let f = create(&mut fs, d, "a.txt").unwrap();
        assert_eq!(fs.lookup(d, "a.txt").unwrap().ino, f);
        assert_eq!(create(&mut fs, d, "a.txt"), Err(FsError::Exists));
        assert_eq!(create(&mut fs, f, "x"), Err(FsError::NotDir));
        assert_eq!(create(&mut fs, d, "bad/name"), Err(FsError::Invalid));
        assert_eq!(fs.readdir(d).unwrap(), vec![DirEntry { name: "a.txt".into(), ino: f, kind: Kind::File }]);
        assert_eq!(fs.get(ROOT).unwrap().nlink, 3);
    }

    #[test]
    fn unlink_and_rmdir_rules() {
        let mut fs = new_fs();
        let d = mkdir(&mut fs, ROOT, "d").unwrap();
        let f = create(&mut fs, d, "f").unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 11)], size: Some(10), now: 2, wal: None }).unwrap();
        assert_eq!(run(&mut fs, Op::Rmdir { parent: ROOT, name: "d".into(), now: 3 }), Err(FsError::NotEmpty));
        assert_eq!(run(&mut fs, Op::Unlink { parent: ROOT, name: "d".into(), now: 3 }), Err(FsError::IsDir));
        let freed = run(&mut fs, Op::Unlink { parent: d, name: "f".into(), now: 3 }).unwrap();
        assert_eq!(freed, vec![gone(f, 0, 11)], "unlink frees the file's stripes");
        run(&mut fs, Op::Rmdir { parent: ROOT, name: "d".into(), now: 3 }).unwrap();
        assert_eq!(fs.get(ROOT).unwrap().nlink, 2);
        assert_eq!(fs.lookup(ROOT, "d"), Err(FsError::NotFound));
    }

    #[test]
    fn rename_semantics() {
        let mut fs = new_fs();
        let a = mkdir(&mut fs, ROOT, "a").unwrap();
        let b = mkdir(&mut fs, a, "b").unwrap();
        let f = create(&mut fs, ROOT, "f").unwrap();
        let g = create(&mut fs, ROOT, "g").unwrap();
        run(&mut fs, Op::CommitStripes { ino: g, stripes: vec![w(0, 5)], size: Some(1), now: 2, wal: None }).unwrap();

        assert_eq!(rename(&mut fs, ROOT, "a", b, "a2"), Err(FsError::Invalid), "dir into its own subtree");
        assert_eq!(rename(&mut fs, ROOT, "f", ROOT, "a"), Err(FsError::IsDir));
        assert_eq!(rename(&mut fs, ROOT, "a", ROOT, "f"), Err(FsError::NotDir));

        let freed = rename(&mut fs, ROOT, "f", ROOT, "g").unwrap();
        assert_eq!(freed, vec![gone(g, 0, 5)], "overwritten target is freed");
        assert_eq!(fs.lookup(ROOT, "g").unwrap().ino, f);

        rename(&mut fs, a, "b", ROOT, "b").unwrap();
        assert_eq!(fs.get(b).unwrap().parent, ROOT);
        assert_eq!((fs.get(ROOT).unwrap().nlink, fs.get(a).unwrap().nlink), (4, 2));
    }

    #[test]
    fn copy_on_write_commits() {
        let mut fs = new_fs();
        let f = create(&mut fs, ROOT, "f").unwrap(); // stripe = 4 x 64 KiB = 256 KiB
        let sb = 4 * 65536;
        let commit = |fs: &mut Fs, stripes: Vec<StripeWrite>, size: Option<u64>| {
            run(fs, Op::CommitStripes { ino: f, stripes, size, now: 9, wal: None })
        };
        let versions = |fs: &Fs| fs.stripe_map(f).unwrap().into_iter().map(|(s, l)| (s, l.version)).collect::<Vec<_>>();
        assert!(commit(&mut fs, vec![w(0, 100), w(2, 102)], Some(3 * sb)).unwrap().is_empty());
        assert_eq!(versions(&fs), vec![(0, 100), (2, 102)]);
        assert_eq!(fs.get(f).unwrap().size, 3 * sb);

        // Rewrite stripe 0: the old version is freed only now, at commit.
        assert_eq!(commit(&mut fs, vec![w(0, 200)], None).unwrap(), vec![gone(f, 0, 100)]);
        // Version 0 punches a hole.
        assert_eq!(commit(&mut fs, vec![w(2, 0)], None).unwrap(), vec![gone(f, 2, 102)]);
        assert_eq!(versions(&fs), vec![(0, 200)]);
        // Can't commit a stripe past the end of the file.
        assert_eq!(commit(&mut fs, vec![w(5, 1)], None), Err(FsError::Invalid));

        // Truncate frees stripes wholly beyond the new size.
        commit(&mut fs, vec![w(1, 301)], None).unwrap();
        let freed = run(&mut fs, Op::SetAttr { ino: f, size: Some(10), mode: None, mtime_ns: None, now: 10 }).unwrap();
        assert_eq!(freed, vec![gone(f, 1, 301)]);
        assert_eq!(versions(&fs), vec![(0, 200)]);
    }

    #[test]
    fn placement_rules_and_conditional_moves() {
        let mut fs = new_fs();
        let f = create(&mut fs, ROOT, "f").unwrap();
        let commit = |fs: &mut Fs, nodes: Vec<u32>| {
            run(fs, Op::CommitStripes { ino: f, stripes: vec![StripeWrite { stripe: 0, version: 7, nodes }], size: Some(1), now: 1, wal: None })
        };
        assert_eq!(commit(&mut fs, vec![0, 1, 2, 3, 4]), Err(FsError::Invalid), "wrong width");
        assert_eq!(commit(&mut fs, vec![0, 1, 2, 3, 4, 4]), Err(FsError::Invalid), "two shards on one node");
        assert_eq!(commit(&mut fs, vec![0, 1, 2, 3, 4, 99]), Err(FsError::Invalid), "unknown node");
        assert_eq!(commit(&mut fs, vec![0, 1, 2, NO_NODE, NO_NODE, NO_NODE]), Err(FsError::Invalid), "unreadable");
        commit(&mut fs, vec![0, 1, 2, 3, 4, NO_NODE]).unwrap(); // relaxed quorum: one shard pending

        run(&mut fs, Op::AddNode { id: 6, url: "http://n6".into() }).unwrap();
        let mv = |v: u64| Op::UpdatePlacement { ino: f, stripe: 0, version: v, nodes: vec![0, 1, 2, 3, 4, 6] };
        assert_eq!(run(&mut fs, mv(8)), Err(FsError::Stale), "stripe was rewritten: move refused");
        run(&mut fs, mv(7)).unwrap();
        assert_eq!(fs.stripe_map(f).unwrap()[0].1.nodes, vec![0, 1, 2, 3, 4, 6]);

        assert_eq!(run(&mut fs, Op::AddNode { id: 9, url: "http://n6".into() }), Err(FsError::Exists), "duplicate url");
        run(&mut fs, Op::SetNodeState { id: 2, state: NodeState::Out }).unwrap();
        assert_eq!(fs.nodes()[2].state, NodeState::Out);
        assert_eq!(fs.next_node_id(), 7);
    }

    #[test]
    fn snapshots_clones_and_refcounted_frees() {
        let mut fs = new_fs();
        let sb = 4 * 65536;
        let f = create(&mut fs, ROOT, "base").unwrap();
        let commit = |fs: &mut Fs, ino: u64, stripes: Vec<StripeWrite>| {
            run(fs, Op::CommitStripes { ino, stripes, size: Some(2 * sb), now: 1, wal: None })
        };
        commit(&mut fs, f, vec![w(0, 10), w(1, 11)]).unwrap();
        run(&mut fs, Op::Snapshot { ino: f, name: "s1".into(), now: 2 }).unwrap();
        assert_eq!(run(&mut fs, Op::Snapshot { ino: f, name: "s1".into(), now: 2 }), Err(FsError::Exists));

        // Overwriting a snapshotted stripe frees nothing: s1 still uses v10.
        assert!(commit(&mut fs, f, vec![w(0, 20)]).unwrap().is_empty());
        let (size, smap) = fs.snapshot_map(f, "s1").unwrap();
        assert_eq!((size, smap.iter().map(|(s, l)| (*s, l.version)).collect::<Vec<_>>()), (2 * sb, vec![(0, 10), (1, 11)]));
        // The manager sees all three physical stripes (v10 only via s1).
        assert_eq!(fs.all_stripes().len(), 3);

        // Rollback: live map = s1 again; v20 is no longer referenced.
        assert_eq!(run(&mut fs, Op::Rollback { ino: f, name: "s1".into(), now: 3 }).unwrap(), vec![gone(f, 0, 20)]);

        // Linked clone shares every stripe; its writes are its own.
        let c = fs.next_ino();
        run(&mut fs, Op::Clone { src: f, snapshot: "s1".into(), parent: ROOT, name: "clone".into(), ino: c, mode: 0o600, now: 4 })
            .unwrap();
        let cm = fs.stripe_map(c).unwrap();
        assert_eq!(cm[0].1, StripeLoc { ino: f, version: 10, nodes: (0..6).collect() }, "clone reads the base's chunks");
        assert_eq!(fs.get(c).unwrap().origin, Some(Origin { ino: f, snapshot: "s1".into() }));
        assert!(commit(&mut fs, c, vec![w(1, 31)]).unwrap().is_empty(), "base + s1 still use v11");
        assert_eq!(fs.stripe_map(c).unwrap()[1].1.ino, c, "rewritten stripe is owned by the clone");

        // Delete the base file and its snapshot: v11 dies (only base used
        // it); v10 lives on because the clone still references it.
        let freed = run(&mut fs, Op::Unlink { parent: ROOT, name: "base".into(), now: 5 }).unwrap();
        assert_eq!(freed, vec![gone(f, 1, 11)]);
        assert_eq!(fs.stripe_map(c).unwrap()[0].1.version, 10, "clone survives its origin's deletion");

        // Last reference gone: everything is freed, nothing leaks.
        let mut freed = run(&mut fs, Op::Unlink { parent: ROOT, name: "clone".into(), now: 6 }).unwrap();
        freed.sort_by_key(|f| f.version);
        assert_eq!(freed, vec![gone(f, 0, 10), gone(c, 1, 31)]);
        assert!(fs.all_stripes().is_empty(), "no leaked chunks");
    }

    /// Cloning a segment volume is a level-4 meaning of `Clone`: refused
    /// below it, and a clone pins its origin (volume and snapshot).
    #[test]
    fn segment_clones_need_level_4_and_pin_their_origin() {
        let mut fs = new_fs();
        run(&mut fs, Op::SetLevel { level: 3 }).unwrap();
        let f = create(&mut fs, ROOT, "base").unwrap();
        run(&mut fs, Op::SegInit { ino: f }).unwrap();
        run(&mut fs, Op::EpochStart { ino: f, nodes: (0..6).collect(), seal: None }).unwrap();
        let ckpt = MapCheckpoint { epoch: 1, first_seg: 1, nsegs: 1, bytes: 8 };
        run(&mut fs, Op::SegSnapshot { ino: f, name: "s1".into(), ckpt, size: 4096, now: 2 }).unwrap();
        let c = fs.next_ino();
        let clone = Op::Clone { src: f, snapshot: "s1".into(), parent: ROOT, name: "c".into(), ino: c, mode: 0o600, now: 3 };
        assert_eq!(run(&mut fs, clone.clone()), Err(FsError::NotSupported), "level 3 can't replay it");
        run(&mut fs, Op::SetLevel { level: 4 }).unwrap();
        run(&mut fs, clone).unwrap();
        let ci = fs.get(c).unwrap();
        assert_eq!(ci.size, 4096);
        assert_eq!(ci.origin, Some(Origin { ino: f, snapshot: "s1".into() }));
        assert_eq!(ci.seg, Some(SegLog::default()), "an empty log of its own");
        assert_eq!(run(&mut fs, Op::SegSnapshotDelete { ino: f, name: "s1".into() }), Err(FsError::Busy));
        assert_eq!(run(&mut fs, Op::Unlink { parent: ROOT, name: "base".into(), now: 4 }), Err(FsError::Busy));
        let other = create(&mut fs, ROOT, "other").unwrap();
        assert_eq!(rename(&mut fs, ROOT, "other", ROOT, "base"), Err(FsError::Busy), "replacing it deletes it");
        let _ = other;
        let d = fs.next_ino();
        assert_eq!(
            run(&mut fs, Op::Clone { src: f, snapshot: "nope".into(), parent: ROOT, name: "d".into(), ino: d, mode: 0o600, now: 5 }),
            Err(FsError::NotFound)
        );
        run(&mut fs, Op::Unlink { parent: ROOT, name: "c".into(), now: 6 }).unwrap();
        run(&mut fs, Op::SegSnapshotDelete { ino: f, name: "s1".into() }).unwrap();
        run(&mut fs, Op::Unlink { parent: ROOT, name: "base".into(), now: 7 }).unwrap();
    }

    #[test]
    fn feature_level_only_goes_up() {
        let mut fs = Fs::new();
        assert_eq!(fs.level(), 1);
        assert_eq!(run(&mut fs, Op::SetLevel { level: 1 }), Err(FsError::Invalid));
        run(&mut fs, Op::SetLevel { level: 3 }).unwrap();
        assert_eq!(fs.level(), 3);
        assert_eq!(run(&mut fs, Op::SetLevel { level: 2 }), Err(FsError::Invalid));
        // The level survives snapshots.
        assert_eq!(Fs::restore(fs.snapshot()).level(), 3);
        // Snapshots written before levels existed have no field: level 1.
        let mut v = serde_json::to_value(Fs::new().snapshot()).unwrap();
        v.as_object_mut().unwrap().remove("level");
        let old: FsSnapshot = serde_json::from_value(v).unwrap();
        assert_eq!(Fs::restore(old).level(), 1);
        assert_eq!(Op::Noop.min_level(), 1);
        assert_eq!(Op::SetNodeDomain { id: 0, domain: "a".into() }.min_level(), 2);
    }

    #[test]
    fn snapshot_restore_is_exact() {
        let mut fs = new_fs();
        let d = mkdir(&mut fs, ROOT, "d").unwrap();
        let f = create(&mut fs, d, "f").unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 1), w(1, 2)], size: Some(600_000), now: 1, wal: None }).unwrap();
        run(&mut fs, Op::Snapshot { ino: f, name: "s".into(), now: 2 }).unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 3)], size: None, now: 3, wal: None }).unwrap();
        let c = fs.next_ino();
        run(&mut fs, Op::Clone { src: f, snapshot: "s".into(), parent: ROOT, name: "c".into(), ino: c, mode: 0o600, now: 4 }).unwrap();
        run(&mut fs, Op::SetNodeState { id: 2, state: NodeState::Down }).unwrap();

        let json = serde_json::to_string(&fs.snapshot()).unwrap();
        let mut back = Fs::restore(serde_json::from_str(&json).unwrap());
        assert_eq!(back.dump(), fs.dump());
        assert_eq!(back.snapshot(), fs.snapshot());
        // And it keeps working identically afterwards (refcounts included).
        let op = Op::Unlink { parent: d, name: "f".into(), now: 5 };
        assert_eq!(run(&mut back, op.clone()), run(&mut fs, op));
        assert_eq!(back.dump(), fs.dump());
    }

    #[test]
    fn wal_epochs_and_atomic_applied_marker() {
        let mut fs = new_fs();
        let f = create(&mut fs, ROOT, "vol").unwrap();
        run(&mut fs, Op::WalStart { ino: f, nodes: vec![0, 1, 2] }).unwrap();
        assert_eq!(fs.get(f).unwrap().wal, Some(Wal { epoch: 1, nodes: vec![0, 1, 2], applied: 0 }));
        let commit = |fs: &mut Fs, wal| run(fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 9)], size: Some(10), now: 1, wal });
        commit(&mut fs, Some((1, 5))).unwrap();
        assert_eq!(fs.get(f).unwrap().wal.as_ref().unwrap().applied, 5);
        commit(&mut fs, Some((1, 3))).unwrap(); // never goes backwards
        commit(&mut fs, Some((7, 99))).unwrap(); // other epoch: ignored
        assert_eq!(fs.get(f).unwrap().wal.as_ref().unwrap().applied, 5);
        run(&mut fs, Op::WalStart { ino: f, nodes: vec![3, 4, 5] }).unwrap();
        assert_eq!(fs.get(f).unwrap().wal, Some(Wal { epoch: 2, nodes: vec![3, 4, 5], applied: 0 }));
        assert_eq!(run(&mut fs, Op::WalStart { ino: f, nodes: vec![77] }), Err(FsError::Invalid));
        assert_eq!(fs.wals().len(), 1);
    }

    #[test]
    fn ops_roundtrip_through_json() {
        let op = Op::Create { parent: 1, name: "x".into(), ino: 9, mode: 0o600, now: 5, layout: L };
        let s = serde_json::to_string(&op).unwrap();
        assert_eq!(serde_json::from_str::<Op>(&s).unwrap(), op);
    }
}
