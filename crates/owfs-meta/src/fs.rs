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
#[path = "fs_check.rs"]
mod check;
pub use check::{Problem, StripeUsers};
mod files;
mod posix;
pub use files::*;
pub use posix::*;
use crate::tenancy::{self, fs_of, fs_root, FsCrypt, Quota, Role, Tenancy, TenancyState, Usage, VolumeLayout, LEVEL_FS_KEYS, LEVEL_TENANCY};

pub const ROOT: u64 = 1;

/// Inode kinds. Everything after `Dir` exists only from `LEVEL_POSIX` on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    File,
    Dir,
    Symlink,
    Fifo,
    Socket,
    CharDev,
    BlockDev,
}

/// Erasure-coding layout a file was created with. It decides how every
/// stripe or segment of the file is encoded, for its whole life (clones
/// inherit it). See docs/design-wide-stripes.md.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Layout {
    pub data: u8,
    pub parity: u8,
    pub chunk_size: u32,
}

/// Data shards a layout may have (`owfs_core::layout` agrees). WEKA allows
/// 3..=16; 1 and 2 are for two-server clusters (1+1 mirroring, 2+2).
pub const LAYOUT_DATA: std::ops::RangeInclusive<u8> = 1..=16;
/// Parity shards a layout may have.
pub const LAYOUT_PARITY: std::ops::RangeInclusive<u8> = 1..=4;
/// Largest chunk (shard) size a layout may use.
pub const LAYOUT_MAX_CHUNK: u32 = 1 << 20;

impl Layout {
    /// Shards per stripe (= distinct nodes a stripe needs).
    pub fn width(&self) -> usize {
        self.data as usize + self.parity as usize
    }

    /// Whether this layout is one owfs can store: 1..=16 data shards, 1..=4
    /// parity shards, chunks a multiple of 4 KiB up to 1 MiB.
    pub fn validate(&self) -> Result<(), String> {
        if !LAYOUT_DATA.contains(&self.data) {
            return Err(format!("data shards must be in 1..=16, got {}", self.data));
        }
        if !LAYOUT_PARITY.contains(&self.parity) {
            return Err(format!("parity shards must be in 1..=4, got {}", self.parity));
        }
        if self.chunk_size == 0 || self.chunk_size % 4096 != 0 || self.chunk_size > LAYOUT_MAX_CHUNK {
            return Err(format!("chunk size must be a multiple of 4 KiB up to 1 MiB, got {}", self.chunk_size));
        }
        Ok(())
    }

    /// Failure domains needed for every stripe to survive losing any one
    /// domain: placement puts at most ceil(width / domains) shards in a
    /// domain, and that must not exceed the parity.
    pub fn domains_for_domain_loss(&self) -> usize {
        self.width().div_ceil(self.parity as usize)
    }
}

impl std::fmt::Display for Layout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}+{}", self.data, self.parity)
    }
}

impl std::str::FromStr for Layout {
    type Err = String;
    /// `DATA+PARITY` (chunk size 0: the caller fills it in) or
    /// `DATA+PARITY/CHUNK` with CHUNK in bytes or with a K/M suffix.
    fn from_str(s: &str) -> Result<Self, String> {
        let bad = || format!("layout {s:?} must look like 16+2 or 16+2/32K");
        let (km, chunk) = match s.split_once('/') {
            Some((km, c)) => (km, Some(c)),
            None => (s, None),
        };
        let (d, p) = km.trim().split_once('+').ok_or_else(bad)?;
        let data = d.trim().parse().map_err(|_| bad())?;
        let parity = p.trim().parse().map_err(|_| bad())?;
        let chunk_size = match chunk {
            None => 0,
            Some(c) => {
                let c = c.trim();
                let (n, mult) = match c.chars().last() {
                    Some('K' | 'k') => (&c[..c.len() - 1], 1u32 << 10),
                    Some('M' | 'm') => (&c[..c.len() - 1], 1 << 20),
                    _ => (c, 1),
                };
                n.parse::<u32>().ok().and_then(|n| n.checked_mul(mult)).ok_or_else(bad)?
            }
        };
        Ok(Layout { data, parity, chunk_size })
    }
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
    /// Owner, atime, change counter, generation, symlink target, xattrs
    /// (`LEVEL_POSIX`; see fs/posix.rs).
    #[serde(default, skip_serializing_if = "Posix::is_empty")]
    pub posix: Posix,
    /// Write-lease generation (`LEVEL_FENCING`): bumped by `LeaseFence`
    /// whenever the lease goes to a different holder. Writers send it with
    /// their commits; older generations are refused (ESTALE).
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub lease_gen: u64,
    /// The holder `lease_gen` was issued to.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub lease_holder: String,
    /// Encryption at rest: the volume's wrapped keys (docs/design-security.md).
    /// Level `LEVEL_ENCRYPTION`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypt: Option<VolCrypt>,
    /// Tiering policy (when cold data moves to an object store). Level 12.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<TierPolicy>,
}

fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

/// An encrypted volume's key material, as stored in metadata: only wrapped
/// keys (the metadata service never sees a usable key). Clones and their
/// origin share it (they share chunks).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolCrypt {
    /// Cipher + tweak scheme (`owfs_crypt::FORMAT`); clients refuse unknown ones.
    pub fmt: u32,
    pub cipher: String,
    /// Key generations, ascending; new data uses the highest.
    pub keys: Vec<VolKey>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolKey {
    /// 1..=255; stripe versions carry it in their low byte.
    pub gen: u8,
    /// Key provider kind (`file`, `vault`) and which KEK wrapped it.
    pub provider: String,
    pub kek: String,
    /// The wrapped key, base64.
    pub wrapped: String,
}

impl VolCrypt {
    pub fn gens(&self) -> Vec<u8> {
        self.keys.iter().map(|k| k.gen).collect()
    }
    fn has(&self, gen: u8) -> bool {
        self.keys.iter().any(|k| k.gen == gen)
    }
    fn valid(&self) -> bool {
        let gens = self.gens();
        self.fmt != 0
            && !gens.is_empty()
            && gens.iter().all(|&g| g != 0)
            && gens.windows(2).all(|w| w[0] < w[1])
            && self.keys.iter().all(|k| !k.wrapped.is_empty() && k.provider.len() <= 32 && k.kek.len() <= 256 && k.wrapped.len() <= 4096)
    }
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
    /// Data reduction for new writes (docs/design-reduce.md). Absent = off.
    #[serde(default, skip_serializing_if = "Reduce::is_off")]
    pub reduce: Reduce,
    /// Epochs copied to an object store: (epoch, object). An epoch whose
    /// node list is empty is *released*: its data is only there. Level 12.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tiered: Vec<(u64, TierRef)>,
    /// Mounted backup: blocks this log has never written read from a
    /// snapshot pushed to an object store (`owfsctl backup mount`). Level 12.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote: Option<RemoteBase>,
    /// Encrypted volumes: (epoch, key generation) of every live epoch,
    /// recorded by `EpochStart.key_gen` (`LEVEL_ENCRYPTION`). Freed epochs
    /// drop out, so a generation no epoch names can be removed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub epoch_keys: Vec<(u64, u8)>,
}

/// Compression algorithm of a segment volume.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "alg", rename_all = "snake_case")]
pub enum Compress {
    #[default]
    None,
    Lz4,
    /// zstd at `level` (1..=19).
    Zstd { level: i32 },
}

/// A segment volume's data-reduction setting (`Op::SetReduce`). It applies
/// to blocks written from then on (and to blocks the cleaner moves); every
/// segment records how its own blocks are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reduce {
    #[serde(default)]
    pub compress: Compress,
    /// Blocks (4 KiB) per compression unit, 1..=16. Bigger compresses
    /// better; smaller reads less for a random 4 KiB read.
    #[serde(default = "default_unit")]
    pub unit: u8,
    /// All-zero blocks are stored as holes.
    #[serde(default)]
    pub zeros: bool,
    /// Blocks identical to one already stored reference it.
    #[serde(default)]
    pub dedup: bool,
}

fn default_unit() -> u8 {
    8
}

impl Default for Reduce {
    fn default() -> Self {
        Self { compress: Compress::None, unit: default_unit(), zeros: false, dedup: false }
    }
}

impl Reduce {
    pub fn is_off(&self) -> bool {
        self.compress == Compress::None && !self.zeros && !self.dedup
    }
    pub fn validate(&self) -> FsResult<()> {
        let level_ok = match self.compress {
            Compress::Zstd { level } => (1..=19).contains(&level),
            _ => true,
        };
        if !(1..=16).contains(&self.unit) || !level_ok {
            return Err(FsError::Invalid);
        }
        Ok(())
    }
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

    /// Key generation an encrypted volume's epoch was written with.
    pub fn key_gen(&self, epoch: u64) -> Option<u8> {
        self.epoch_keys.iter().find(|(e, _)| *e == epoch).map(|&(_, g)| g)
    }

    /// Where a tiered epoch's object is.
    pub fn tier(&self, epoch: u64) -> Option<&TierRef> {
        self.tiered.iter().find(|(e, _)| *e == epoch).map(|(_, t)| t)
    }
}

/// Where a tiered unit's data is in an object store (docs/design-tiering.md).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TierRef {
    /// Tier target name (`Fs::tier_targets`).
    pub target: String,
    /// Object key (including the target's prefix).
    pub key: String,
    /// Byte offset of this unit's data in the object (epochs: 0).
    pub off: u64,
    /// Bytes (epochs: the whole object).
    pub len: u64,
    /// CRC-32C of those bytes (epochs: of the object's index).
    pub crc: u32,
}

/// An S3 bucket data can be tiered or backed up to. Credentials are never
/// stored in metadata: see `owfs_s3::Credentials::lookup`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierTarget {
    /// `http://host:port` or `https://host`.
    pub endpoint: String,
    pub bucket: String,
    #[serde(default)]
    pub region: String,
    /// Key prefix (e.g. a cluster name), "" or ending in `/`.
    #[serde(default)]
    pub prefix: String,
    /// `bucket.host` addressing instead of `host/bucket`.
    #[serde(default)]
    pub virtual_host: bool,
}

/// A pushed snapshot (backup manifest) a segment volume reads through to.
/// The store is inline (not a target name) so a cluster that never
/// registered the bucket can mount it; credentials stay local, by name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteBase {
    pub store: TierTarget,
    /// Credentials name (`owfs_s3::Credentials::lookup`).
    pub creds: String,
    /// Object key of the backup manifest.
    pub manifest: String,
    pub size: u64,
}

/// When a volume's cold data moves to an object store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierPolicy {
    pub target: String,
    /// Copy units not written or read for this long.
    pub copy_after_secs: u64,
    /// Drop the SSD copy of units cold this long (0: never, copy only).
    pub release_after_secs: u64,
}

/// A unit of tiering in metadata: a sealed epoch of a segment volume, or
/// one stripe version (the mover selects stripes in ~1 MiB units and packs
/// them into objects of up to 64 MiB, one op per object).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TierUnit {
    Epoch { ino: u64, epoch: u64 },
    Stripe { ino: u64, stripe: u64, version: u64 },
}


/// The tier mover's view of the namespace (`Fs::tier_view`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierView {
    pub targets: Vec<(String, TierTarget)>,
    pub volumes: Vec<TierVolume>,
    /// (owner inode, stripe, location) of every stripe version owned by a
    /// volume with a policy, or by an inode that owns tiered stripes (it
    /// may be gone: a linked clone keeps its origin's stripes alive).
    pub stripes: Vec<(u64, u64, StripeLoc)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TierVolume {
    pub ino: u64,
    pub size: u64,
    pub policy: Option<TierPolicy>,
    pub layout: Option<Layout>,
    pub seg: Option<SegLog>,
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
    /// Copied to an object store (level 12). With an empty `nodes`, the
    /// stripe is released: only the object has it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<TierRef>,
    /// CRC32C of each shard as written, by shard index (`LEVEL_STRIPE_CRC`;
    /// empty = not recorded). Kept apart from the data, so a chunk server
    /// returning the wrong bytes under a valid id is caught (W1).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crcs: Vec<u32>,
}

/// A newly written stripe version to commit (version 0 = make it a hole).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StripeWrite {
    pub stripe: u64,
    pub version: u64,
    pub nodes: Vec<u32>,
    /// Per-shard CRC32C (see `StripeLoc::crcs`); stripped by the leader
    /// below `LEVEL_STRIPE_CRC`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub crcs: Vec<u32>,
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

impl NodeState {
    pub fn as_str(self) -> &'static str {
        match self {
            NodeState::Up => "up",
            NodeState::Down => "down",
            NodeState::Out => "out",
        }
    }
}

/// Sizes of the namespace (metrics).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FsCounts {
    pub inodes: usize,
    pub files: usize,
    pub chunks: usize,
    pub event_seq: u64,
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
    /// Being drained (`LEVEL_DRAIN`): still readable, but no new data goes
    /// there and the manager moves everything it holds elsewhere.
    #[serde(default, skip_serializing_if = "is_false")]
    pub draining: bool,
    /// The physical drive behind it, as last reported (`LEVEL_DRIVE`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drive: Option<DriveIdent>,
    /// Being (or was) ejected: drained because of its health, or by an
    /// operator (`LEVEL_DRIVE`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eject: Option<EjectInfo>,
    /// Never auto-eject this node (operator hold, `LEVEL_DRIVE`).
    #[serde(default, skip_serializing_if = "is_false")]
    pub hold: bool,
}

/// Identity of a physical drive (what an operator needs to find and
/// replace it). Fields the system doesn't expose are absent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriveIdent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serial: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wwid: Option<String>,
    /// PCIe slot / bay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EjectInfo {
    /// Why (e.g. "media errors +3", "operator").
    pub reason: String,
    /// When it started (unix ns).
    pub since: i64,
}

/// Cluster-wide auto-eject switches (`LEVEL_DRIVE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EjectPolicy {
    /// Auto-eject drives that report failure (SMART, media/I/O/checksum errors).
    pub faulty: bool,
    /// Auto-eject drives persistently slower than their peers.
    pub slow: bool,
}

impl Default for EjectPolicy {
    fn default() -> Self {
        Self { faulty: true, slow: false }
    }
}

fn is_default_policy(p: &EjectPolicy) -> bool {
    *p == EjectPolicy::default()
}

fn is_false(b: &bool) -> bool {
    !*b
}

fn is_zero(n: &u32) -> bool {
    *n == 0
}

impl NodeInfo {
    /// Up and accepting new data (not draining).
    pub fn placeable(&self) -> bool {
        self.state == NodeState::Up && !self.draining
    }

    /// Key nodes share iff they're in the same failure domain.
    pub fn domain_key(&self) -> String {
        domain_key(self.id, &self.domain)
    }
}

/// What metadata still places on one node (see `Fs::node_refs`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRefs {
    /// Shards of stripe versions (live, snapshot or clone) placed there.
    pub stripe_shards: u64,
    /// Segment-volume epochs with a shard there.
    pub epoch_shards: u64,
    /// Volumes whose write-ahead log has a replica there.
    pub wals: u64,
}

impl NodeRefs {
    pub fn total(&self) -> u64 {
        self.stripe_shards + self.epoch_shards + self.wals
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
        /// Writer's lease generation (`LEVEL_FENCING`): refused with ESTALE
        /// unless it is the inode's current `lease_gen`. None: unfenced.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fence: Option<u64>,
    },
    /// Start a new write-ahead-log epoch on `nodes` (the epoch number is
    /// assigned at apply time: previous + 1).
    WalStart {
        ino: u64,
        nodes: Vec<u32>,
        /// Writer's lease generation (`LEVEL_FENCING`): refused with ESTALE
        /// unless it is the inode's current `lease_gen`. None: unfenced.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fence: Option<u64>,
    },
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
        /// Writer's lease generation (`LEVEL_FENCING`): refused with ESTALE
        /// unless it is the inode's current `lease_gen`. None: unfenced.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fence: Option<u64>,
        /// Key generation the epoch's data is encrypted with: required on
        /// encrypted volumes, refused on plaintext ones (`LEVEL_ENCRYPTION`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key_gen: Option<u8>,
    },
    /// Record a block-map checkpoint written into the log. Level 3.
    MapCheckpoint {
        ino: u64,
        ckpt: MapCheckpoint,
        /// Writer's lease generation (`LEVEL_FENCING`): refused with ESTALE
        /// unless it is the inode's current `lease_gen`. None: unfenced.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fence: Option<u64>,
    },
    /// Move shards of a segment epoch (repair/rebalance). Conditional:
    /// refused with ESTALE unless the epoch's nodes are still `old`. Level 3.
    UpdateEpochPlacement { ino: u64, epoch: u64, old: Vec<u32>, nodes: Vec<u32> },
    /// The cleaner moved every live block out of a sealed epoch: forget it
    /// (its chunks are then garbage). Never the newest epoch, nor the one
    /// holding the current map checkpoint. Level 3.
    EpochFree { ino: u64, epoch: u64 },
    /// Pin a map checkpoint the writer just took as snapshot `name`. Level 3.
    SegSnapshot {
        ino: u64,
        name: String,
        ckpt: MapCheckpoint,
        size: u64,
        now: i64,
        /// Writer's lease generation (`LEVEL_FENCING`): refused with ESTALE
        /// unless it is the inode's current `lease_gen`. None: unfenced.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fence: Option<u64>,
    },
    /// Drop a segment-volume snapshot (its epochs become cleanable). Level 3.
    SegSnapshotDelete { ino: u64, name: String },
    /// Append to the cluster event log (`events`). Level `LEVEL_EVENTS`.
    Event { ev: crate::events::NewEvent },
    /// Start (`drain`) or stop draining a node: it stays readable, new data
    /// avoids it, the manager moves its shards away. Starting is refused
    /// (EBUSY) unless at least `keep` other nodes are Up and not draining
    /// (the proposer passes the widest layout in use). `LEVEL_DRAIN`.
    SetNodeDrain { id: u32, drain: bool, keep: u32 },
    /// Unregister a node. Refused (EBUSY) unless it is draining or Out and
    /// no stripe version, segment epoch or write-ahead log references it.
    /// Its id is never handed out again. `LEVEL_DRAIN`.
    RemoveNode { id: u32 },
    /// Move a volume's write-ahead-log replicas (drain). Conditional:
    /// refused with ESTALE unless the log is still at `epoch` on `old`.
    /// `LEVEL_DRAIN`.
    UpdateWalPlacement { ino: u64, epoch: u64, old: Vec<u32>, nodes: Vec<u32> },
    /// Record the physical drive behind a node (None: forget it). `LEVEL_DRIVE`.
    SetNodeDrive { id: u32, drive: Option<DriveIdent> },
    /// Start ejecting a node (`reason`: drain it, recording why; same
    /// `keep` rule as `SetNodeDrain`), or stop (None: undrain, clear the
    /// reason). `LEVEL_DRIVE`.
    EjectNode { id: u32, reason: Option<String>, keep: u32, now: i64 },
    /// Hold a node: never auto-eject it. `LEVEL_DRIVE`.
    SetNodeHold { id: u32, hold: bool },
    /// Cluster auto-eject switches. `LEVEL_DRIVE`.
    SetEjectPolicy { policy: EjectPolicy },
    /// Create an inode of any kind with an owner. Inherits the parent's
    /// default ACL (else applies `umask`) and setgid group. `LEVEL_POSIX`.
    MkNode {
        parent: u64,
        name: String,
        ino: u64,
        kind: Kind,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
        rdev: u64,
        target: Option<String>,
        now: i64,
        layout: Option<Layout>,
        /// Encryption of a new regular file (its key wrapped by the
        /// filesystem key). Required in `encrypt_new` filesystems from
        /// `LEVEL_FILE_CRYPT`, refused below it.
        #[serde(default)]
        crypt: Option<VolCrypt>,
    },
    /// Another name for a non-directory. `LEVEL_POSIX`.
    Link { ino: u64, parent: u64, name: String, now: i64 },
    /// `SetAttr` plus owner and atime. `LEVEL_POSIX`.
    SetAttrs {
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime_ns: Option<i64>,
        mtime_ns: Option<i64>,
        now: i64,
    },
    /// Set an extended attribute (ACLs included). `LEVEL_POSIX`.
    SetXattr { ino: u64, name: String, value: Xattr, mode: XattrMode, now: i64 },
    RemoveXattr { ino: u64, name: String, now: i64 },
    /// Rename with `RENAME_NOREPLACE` / `RENAME_EXCHANGE` (and the internal
    /// `RENAME_ORPHAN`: a replaced file that's still open is kept as an
    /// orphan). `LEVEL_POSIX`.
    Rename2 { parent: u64, name: String, new_parent: u64, new_name: String, flags: u32, now: i64 },
    /// Unlink a name whose inode is open somewhere: at nlink 0 the inode
    /// stays (an orphan, no name) until `Reap`. `LEVEL_POSIX`.
    Orphan { parent: u64, name: String, now: i64 },
    /// Free an orphan nobody has open any more. `LEVEL_POSIX`.
    Reap { ino: u64 },
    /// Create a file log: a hidden inode with a segment log that clients
    /// pack file blocks into (fs/files.rs). `LEVEL_FILE_SEGS`.
    /// `fs`: the filesystem it belongs to (its inode number comes from
    /// there, and only that filesystem's files may point into it).
    FlogCreate {
        ino: u64,
        layout: Layout,
        #[serde(default)]
        fs: u32,
        /// An encrypted file log (`LEVEL_FILE_CRYPT`): its epochs carry
        /// a key generation and its data slots are ciphertext.
        #[serde(default)]
        crypt: Option<VolCrypt>,
    },
    /// Point blocks of a file at runs in a file log (the commit of a
    /// packed write; the segments are already durable). `size`: the file
    /// grows to at least this (never shrinks; truncate does). `LEVEL_FILE_SEGS`.
    FileWrite { ino: u64, log: u64, exts: Vec<(u64, FExt)>, size: Option<u64>, now: i64 },
    /// Unmap blocks (reads as zeros). `LEVEL_FILE_SEGS`.
    FilePunch { ino: u64, start: u64, len: u64, now: i64 },
    /// The cleaner moved runs of a file to new segments; each move applies
    /// only if the file still points at the old run. `LEVEL_FILE_SEGS`.
    FileRelocate { ino: u64, log: u64, moves: Vec<FMove> },
    /// New tenant (`id` = ALLOCATE_ID: next free). LEVEL_TENANCY.
    TenantCreate { id: u32, name: String, quota: Quota, now: i64 },
    /// Rename a tenant and/or change its quota. LEVEL_TENANCY.
    TenantUpdate { id: u32, name: Option<String>, quota: Option<Quota> },
    /// Delete a tenant without filesystems (and its credentials). LEVEL_TENANCY.
    TenantDelete { id: u32 },
    /// New filesystem with an empty root directory `fs_root(id)`. LEVEL_TENANCY.
    FsCreate {
        id: u32,
        tenant: u32,
        name: String,
        layout: Option<Layout>,
        #[serde(default)]
        volume_layout: VolumeLayout,
        #[serde(default)]
        quota: Quota,
        now: i64,
    },
    /// Change a filesystem's name, default layouts or quota (`clear_layout`:
    /// back to the cluster default). LEVEL_TENANCY.
    FsUpdate {
        id: u32,
        name: Option<String>,
        layout: Option<Layout>,
        #[serde(default)]
        clear_layout: bool,
        volume_layout: Option<VolumeLayout>,
        quota: Option<Quota>,
    },
    /// Delete a filesystem whose root directory is empty. LEVEL_TENANCY.
    FsDelete { id: u32 },
    /// New tenant credential; `hash` = hex SHA-256 of the secret. LEVEL_TENANCY.
    CredCreate { id: u32, tenant: u32, name: String, role: Role, hash: String, now: i64 },
    /// Revoke a credential. LEVEL_TENANCY.
    CredDelete { id: u32 },
    /// Set a segment volume's data reduction (compression, zero blocks,
    /// dedup) for new writes. `LEVEL_REDUCE`.
    SetReduce { ino: u64, reduce: Reduce },
    /// The write lease of `ino` went to `holder`, a different holder than
    /// the generation was last issued to: `lease_gen += 1`, fencing off the
    /// previous holder's in-flight commits. `LEVEL_FENCING`. See
    /// docs/design-fencing.md.
    LeaseFence { ino: u64, holder: String },
    /// Set a volume's encryption keys (`LEVEL_ENCRYPTION`). Conditional:
    /// `expect` must be the generations it has now (empty: not encrypted,
    /// and then the volume must hold no data yet). Generations can be added
    /// (rekey), rewrapped (KEK rotation) or dropped once no data uses them.
    SetVolumeKeys { ino: u64, expect: Vec<u8>, crypt: VolCrypt },
    /// Replace a filesystem's keys (`None`: none). Conditional: ESTALE
    /// unless its current key generations are `expect_gens` (in order).
    /// `LEVEL_FS_KEYS`.
    FsSetKeys { id: u32, expect_gens: Vec<u8>, crypt: Option<FsCrypt> },
    /// Add, replace (Some) or remove (None) a tier target. Level 12.
    TierTargetSet { name: String, target: Option<TierTarget> },
    /// Set or clear a volume's tiering policy. Level 12.
    TierPolicySet { ino: u64, policy: Option<TierPolicy> },
    /// Units were copied to an object (one op per object). Conditional:
    /// each unit's current ref must have key `old` (None: no ref yet), else
    /// ESTALE. Level 12.
    TierCopied {
        units: Vec<(TierUnit, TierRef)>,
        #[serde(default)]
        old: Option<String>,
    },
    /// Drop the SSD copy of copied units: their node lists become empty.
    /// Conditional on each unit's nodes still being the given ones. Level 12.
    TierRelease { units: Vec<(TierUnit, Vec<u32>)> },
    /// Released units were written back to these nodes. Conditional on
    /// their node lists still being empty. Level 12.
    TierRehydrate { units: Vec<(TierUnit, Vec<u32>)> },
    /// Mount (Some) a pushed snapshot under an empty segment volume, or
    /// detach it (None) once every block is local. Level 12.
    SetRemoteBase { ino: u64, base: Option<RemoteBase> },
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

/// Cluster level of encryption at rest (`SetVolumeKeys`, `Inode.crypt`).
/// Assigned by the main session (merge order).
pub const LEVEL_ENCRYPTION: u32 = 10;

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
/// | 5     | `SetNodeDrain`, `RemoveNode`, `UpdateWalPlacement` (online drain and removal of chunk servers; `LEVEL_DRAIN`) |
/// | 6     | `MkNode`, `Link`, `SetAttrs`, `SetXattr`, `RemoveXattr`, `Rename2`, `Orphan`, `Reap`; new `Kind`s; `change` counting (`LEVEL_POSIX`) |
/// | 7     | tenants, filesystems, credentials, quotas (`LEVEL_TENANCY`) |
/// | 8     | `Create` with a non-default layout; `Create.layout` validated (`LEVEL_FILE_LAYOUT`) |
/// | 9     | `SetReduce`: data reduction on segment volumes, v2 segment summaries (with integrity tags for every segment volume, `LEVEL_BLOCK_CRC`) and map checkpoints (`LEVEL_REDUCE`) |
/// | 10    | `SetVolumeKeys`, `Inode.crypt` (encryption at rest; `LEVEL_ENCRYPTION`) |
/// | 11    | `Event`: cluster event log (`events::LEVEL_EVENTS`) |
/// | 12    | tiering: `TierTargetSet`, `TierPolicySet`, `TierCopied`, `TierRelease`, `TierRehydrate` (`LEVEL_TIERING`) |
/// | 13    | `LeaseFence`, `fence` on writer ops (write-lease fencing; `LEVEL_FENCING`) |
/// | 14    | `FsSetKeys`, `Filesystem.crypt` (per-filesystem keys; `LEVEL_FS_KEYS`) |
/// | 15    | `SetNodeDrive`, `EjectNode`, `SetNodeHold`, `SetEjectPolicy`; `NodeInfo.drive/eject/hold` (drive health, auto-eject; `LEVEL_DRIVE`) |
/// | 16    | `ConfChange` (Raft membership changes; `LEVEL_MEMBERSHIP`) |
/// | 17    | `GlobalSync`, `Group*`, `Move*`, `Bucket*`, `Txn*` (sharded metadata, cross-group transactions; `LEVEL_METASHARD`) |
/// | 18    | file logs, packed files (`LEVEL_FILE_SEGS`) |
/// | 19    | `CommitStripes` carrying per-shard CRCs (`LEVEL_STRIPE_CRC`) |
/// | 20    | reduce's packed columns (`LEVEL_REDUCE_COLS`, branch reduce) |
/// | 21    | encrypted file logs and posix files (`FlogCreate.crypt`, `MkNode.crypt`; `LEVEL_FILE_CRYPT`) |
pub const MAX_LEVEL: u32 = LEVEL_FILE_CRYPT;

/// Drive awareness and auto-eject (docs/design-drive-health.md).
pub const LEVEL_DRIVE: u32 = 15;

/// Raft membership changes (`ConfChange`). Assigned 16 (owfs-coord/LEVELS.md).
pub const LEVEL_MEMBERSHIP: u32 = 16;

/// Metadata sharding: groups, bucket moves, global sync, cross-group
/// transactions. Assigned 17 (owfs-coord/LEVELS.md).
pub const LEVEL_METASHARD: u32 = 17;

/// `CommitStripes` with per-shard CRC32Cs, stored with each stripe version
/// and returned in stripe maps (W1: checksums apart from the data).
pub const LEVEL_STRIPE_CRC: u32 = 19;

/// Cluster level of the tiering ops (docs/design-tiering.md).
pub const LEVEL_TIERING: u32 = 12;

/// Cluster level at which `Clone` accepts a segment volume.
pub const SEG_CLONE_LEVEL: u32 = 4;

/// Online drain and removal of chunk servers: `SetNodeDrain`, `RemoveNode`,
/// `UpdateWalPlacement`. Placeholder number; the main session assigns the
/// real one at merge (see owfs-coord/LEVELS.md).
pub const LEVEL_DRAIN: u32 = 5;
/// Cluster level at which files may be created with a layout other than
/// the metadata server's default (per-file / per-volume erasure coding,
/// e.g. 16+2), and `Create` validates its layout. Same op, new meaning:
/// older clients decode every file with the cluster layout, so the level is
/// raised only once every binary understands per-file layouts.
/// Placeholder number: assigned at merge (see LEVELS.md).
pub const LEVEL_FILE_LAYOUT: u32 = 8;
/// Cluster level of `SetReduce` (data reduction on segment volumes: v2
/// segment summaries and map checkpoints). Placeholder number; the real one
/// is assigned at merge time (see LEVELS.md).
pub const LEVEL_REDUCE: u32 = 9;

/// Cluster level from which segment-volume writers store per-block
/// integrity tags (segment summary v2) in every data segment (W1). No op of
/// its own: clients check the level. The same level as `LEVEL_REDUCE`: the
/// tags shipped with summary v2 there.
pub const LEVEL_BLOCK_CRC: u32 = LEVEL_REDUCE;

/// Write-lease fencing: `LeaseFence`, `Inode.lease_gen`/`lease_holder`, and
/// `fence` on `CommitStripes`, `WalStart`, `EpochStart`, `MapCheckpoint`,
/// `SegSnapshot`. Assigned 13 by the main session (owfs-coord/LEVELS.md).
pub const LEVEL_FENCING: u32 = 13;

impl Op {
    /// Cluster feature level needed before this op may be committed.
    /// (inode, generation) a fenced writer op carries.
    pub fn fence(&self) -> Option<(u64, u64)> {
        match self {
            Op::CommitStripes { ino, fence: Some(g), .. }
            | Op::WalStart { ino, fence: Some(g), .. }
            | Op::EpochStart { ino, fence: Some(g), .. }
            | Op::MapCheckpoint { ino, fence: Some(g), .. }
            | Op::SegSnapshot { ino, fence: Some(g), .. } => Some((*ino, *g)),
            _ => None,
        }
    }

    /// Whether this op records per-shard CRCs (`LEVEL_STRIPE_CRC`).
    pub fn has_crcs(&self) -> bool {
        matches!(self, Op::CommitStripes { stripes, .. } if stripes.iter().any(|w| !w.crcs.is_empty()))
    }

    /// The same op without per-shard CRCs (for clusters below the level).
    pub fn without_crcs(self) -> Op {
        match self {
            Op::CommitStripes { ino, mut stripes, size, now, wal, fence } => {
                for w in &mut stripes {
                    w.crcs.clear();
                }
                Op::CommitStripes { ino, stripes, size, now, wal, fence }
            }
            op => op,
        }
    }

    /// The same op without its fence.
    pub fn without_fence(self) -> Op {
        match self {
            Op::CommitStripes { ino, stripes, size, now, wal, .. } => Op::CommitStripes { ino, stripes, size, now, wal, fence: None },
            Op::WalStart { ino, nodes, .. } => Op::WalStart { ino, nodes, fence: None },
            Op::EpochStart { ino, nodes, seal, key_gen, .. } => Op::EpochStart { ino, nodes, seal, fence: None, key_gen },
            Op::MapCheckpoint { ino, ckpt, .. } => Op::MapCheckpoint { ino, ckpt, fence: None },
            Op::SegSnapshot { ino, name, ckpt, size, now, .. } => Op::SegSnapshot { ino, name, ckpt, size, now, fence: None },
            op => op,
        }
    }

    pub fn min_level(&self) -> u32 {
        // A fenced writer op means more than the plain one (only once every
        // server checks fences), and so do per-shard CRCs: both raise the
        // op's own level, whichever arm below gives it.
        let mut level = self.base_level();
        if self.fence().is_some() {
            level = level.max(LEVEL_FENCING);
        }
        if self.has_crcs() {
            level = level.max(LEVEL_STRIPE_CRC);
        }
        level
    }

    fn base_level(&self) -> u32 {
        match self {
            Op::SetNodeDomain { .. } => 2,
            Op::EpochStart { key_gen: Some(_), .. } => LEVEL_ENCRYPTION,
            Op::SegInit { .. } | Op::EpochStart { .. } | Op::MapCheckpoint { .. } | Op::UpdateEpochPlacement { .. }
            | Op::EpochFree { .. }
            | Op::SegSnapshot { .. }
            | Op::SegSnapshotDelete { .. } => 3,
            Op::Event { .. } => crate::events::LEVEL_EVENTS,
            Op::SetNodeDrain { .. } | Op::RemoveNode { .. } | Op::UpdateWalPlacement { .. } => LEVEL_DRAIN,
            Op::SetNodeDrive { .. } | Op::EjectNode { .. } | Op::SetNodeHold { .. } | Op::SetEjectPolicy { .. } => LEVEL_DRIVE,
            Op::MkNode { .. }
            | Op::Link { .. }
            | Op::SetAttrs { .. }
            | Op::SetXattr { .. }
            | Op::RemoveXattr { .. }
            | Op::Rename2 { .. }
            | Op::Orphan { .. }
            | Op::Reap { .. } => LEVEL_POSIX,
            Op::FlogCreate { .. } | Op::FileWrite { .. } | Op::FilePunch { .. } | Op::FileRelocate { .. } => LEVEL_FILE_SEGS,
            Op::TenantCreate { .. }
            | Op::TenantUpdate { .. }
            | Op::TenantDelete { .. }
            | Op::FsCreate { .. }
            | Op::FsUpdate { .. }
            | Op::FsDelete { .. }
            | Op::CredCreate { .. }
            | Op::CredDelete { .. } => LEVEL_TENANCY,
            Op::SetReduce { .. } => LEVEL_REDUCE,
            Op::LeaseFence { .. } => LEVEL_FENCING,
            Op::SetVolumeKeys { .. } => LEVEL_ENCRYPTION,
            Op::FsSetKeys { .. } => LEVEL_FS_KEYS,
            Op::TierTargetSet { .. }
            | Op::TierPolicySet { .. }
            | Op::TierCopied { .. }
            | Op::TierRelease { .. }
            | Op::TierRehydrate { .. }
            | Op::SetRemoteBase { .. } => {
                LEVEL_TIERING
            }
            Op::ConfChange { .. } => LEVEL_MEMBERSHIP,
            op if op.is_shard_op() || op.is_txn_op() => LEVEL_METASHARD,
            _ => 1,
        }
    }

    /// Short name of the op kind (metrics labels).
    pub fn kind_name(&self) -> &'static str {
        match self {
            Op::ConfChange { .. } => "conf_change",
            Op::GlobalSync { .. } => "global_sync",
            Op::GroupCreate { .. } => "group_create",
            Op::GroupMembers { .. } => "group_members",
            Op::MoveBegin { .. } => "move_begin",
            Op::MoveCommit { .. } => "move_commit",
            Op::MoveAbort { .. } => "move_abort",
            Op::MoveEnd { .. } => "move_end",
            Op::BucketFreeze { .. } => "bucket_freeze",
            Op::BucketUnfreeze { .. } => "bucket_unfreeze",
            Op::BucketDrop { .. } => "bucket_drop",
            Op::BucketImport { .. } => "bucket_import",
            Op::BucketActivate { .. } => "bucket_activate",
            Op::TxnPrepare { .. } => "txn_prepare",
            Op::TxnCommit { .. } => "txn_commit",
            Op::TxnAbort { .. } => "txn_abort",
            Op::TxnBegin { .. } => "txn_begin",
            Op::TxnDecide { .. } => "txn_decide",
            Op::TxnEnd { .. } => "txn_end",
            Op::Mkdir { .. } => "mkdir",
            Op::Create { .. } => "create",
            Op::Unlink { .. } => "unlink",
            Op::Rmdir { .. } => "rmdir",
            Op::Rename { .. } => "rename",
            Op::SetAttr { .. } => "setattr",
            Op::CommitStripes { .. } => "commit_stripes",
            Op::WalStart { .. } => "wal_start",
            Op::UpdatePlacement { .. } => "update_placement",
            Op::AddNode { .. } => "add_node",
            Op::SetNodeState { .. } => "set_node_state",
            Op::Snapshot { .. } => "snapshot",
            Op::DeleteSnapshot { .. } => "delete_snapshot",
            Op::Rollback { .. } => "rollback",
            Op::Clone { .. } => "clone",
            Op::Noop => "noop",
            Op::SetLevel { .. } => "set_level",
            Op::SetNodeDomain { .. } => "set_node_domain",
            Op::SegInit { .. } => "seg_init",
            Op::EpochStart { .. } => "epoch_start",
            Op::MapCheckpoint { .. } => "map_checkpoint",
            Op::UpdateEpochPlacement { .. } => "update_epoch_placement",
            Op::EpochFree { .. } => "epoch_free",
            Op::SegSnapshot { .. } => "seg_snapshot",
            Op::SegSnapshotDelete { .. } => "seg_snapshot_delete",
            Op::Event { .. } => "event",
            Op::FsSetKeys { .. } => "fs_set_keys",
            Op::TierTargetSet { .. } => "tier_target_set",
            Op::TierPolicySet { .. } => "tier_policy_set",
            Op::SetRemoteBase { .. } => "set_remote_base",
            Op::TierCopied { .. } => "tier_copied",
            Op::TierRelease { .. } => "tier_release",
            Op::TierRehydrate { .. } => "tier_rehydrate",
            Op::LeaseFence { .. } => "lease_fence",
            Op::SetVolumeKeys { .. } => "set_volume_keys",
            Op::TenantCreate { .. } => "tenant_create",
            Op::TenantUpdate { .. } => "tenant_update",
            Op::TenantDelete { .. } => "tenant_delete",
            Op::FsCreate { .. } => "fs_create",
            Op::FsUpdate { .. } => "fs_update",
            Op::FsDelete { .. } => "fs_delete",
            Op::CredCreate { .. } => "cred_create",
            Op::CredDelete { .. } => "cred_delete",
            Op::SetReduce { .. } => "set_reduce",
            Op::SetNodeDrain { .. } => "set_node_drain",
            Op::RemoveNode { .. } => "remove_node",
            Op::UpdateWalPlacement { .. } => "update_wal_placement",
            Op::MkNode { .. } => "mk_node",
            Op::Link { .. } => "link",
            Op::SetAttrs { .. } => "set_attrs",
            Op::SetXattr { .. } => "set_xattr",
            Op::RemoveXattr { .. } => "remove_xattr",
            Op::Rename2 { .. } => "rename2",
            Op::Orphan { .. } => "orphan",
            Op::Reap { .. } => "reap",
            Op::FlogCreate { .. } => "flog_create",
            Op::FileWrite { .. } => "file_write",
            Op::FilePunch { .. } => "file_punch",
            Op::FileRelocate { .. } => "file_relocate",
            Op::SetNodeDrive { .. } => "set_node_drive",
            Op::EjectNode { .. } => "eject_node",
            Op::SetNodeHold { .. } => "set_node_hold",
            Op::SetEjectPolicy { .. } => "set_eject_policy",
        }
    }
}

fn level_one() -> u32 {
    1
}

/// Sentinel: allocate at apply time (see `Fs::resolve`).
pub const ALLOCATE: u64 = 0;
pub const ALLOCATE_NODE: u32 = u32::MAX;
/// Sentinel for tenant, filesystem and credential ids: allocate at apply time.
pub const ALLOCATE_ID: u32 = u32::MAX;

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
    #[error("EPERM")]
    Perm,
    #[error("EACCES")]
    Access,
    /// No such extended attribute.
    #[error("ENODATA")]
    NoData,
    #[error("ERANGE")]
    Range,
    #[error("ENOSPC")]
    NoSpace,
    #[error("EMLINK")]
    TooManyLinks,
    #[error("EDEADLK")]
    Deadlock,
    /// Rename or clone between filesystems.
    #[error("EXDEV")]
    CrossDevice,
    /// A filesystem or tenant quota would be exceeded.
    #[error("EDQUOT")]
    QuotaExceeded,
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
            "EPERM" => Self::Perm,
            "EACCES" => Self::Access,
            "ENODATA" => Self::NoData,
            "ERANGE" => Self::Range,
            "ENOSPC" => Self::NoSpace,
            "EMLINK" => Self::TooManyLinks,
            "EDEADLK" => Self::Deadlock,
            "EXDEV" => Self::CrossDevice,
            "EDQUOT" => Self::QuotaExceeded,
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
    tier: Option<TierRef>,
    crcs: Vec<u32>,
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
    /// Cluster event log, oldest first, at most `events::EVENT_CAP`.
    events: std::collections::VecDeque<crate::events::Event>,
    /// Sequence number of the newest event ever appended.
    event_seq: u64,
    /// Node ids below this were handed out before (some since removed):
    /// never reuse them.
    node_floor: u32,
    /// Auto-eject switches (`LEVEL_DRIVE`).
    eject_policy: EjectPolicy,
    /// Tenants, filesystems, credentials, quotas (+ derived usage).
    tenancy: Tenancy,
    /// Next local inode number per filesystem other than 0 (filesystem 0
    /// uses `next_ino`). See `alloc_ino`.
    fs_next: BTreeMap<u32, u64>,
    /// File logs and packed files' extents (fs/files.rs).
    files: Files,
    tier_targets: BTreeMap<String, TierTarget>,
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
    /// Event log (absent before `LEVEL_EVENTS`: empty).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    events: Vec<crate::events::Event>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    event_seq: u64,
    /// Lowest node id never handed out (only set once a node was removed).
    #[serde(default, skip_serializing_if = "is_zero")]
    node_floor: u32,
    /// Auto-eject switches (absent: the defaults).
    #[serde(default, skip_serializing_if = "is_default_policy")]
    eject_policy: EjectPolicy,
    /// Absent in snapshots from before filesystems: only the defaults.
    #[serde(default)]
    tenancy: TenancyState,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fs_next: Vec<(u32, u64)>,
    /// File logs and packed files (absent before `LEVEL_FILE_SEGS`).
    #[serde(default, skip_serializing_if = "FilesState::is_empty")]
    files: FilesState,
    /// Tier targets (level 12; absent before).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    tier_targets: Vec<(String, TierTarget)>,
    /// Object refs of tiered stripe versions: (owner, stripe, version, ref).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    tiered: Vec<(u64, u64, u64, TierRef)>,
    /// Per-shard CRCs of stripe versions that have them (`LEVEL_STRIPE_CRC`):
    /// (owner, stripe, version, crcs).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    stripe_crcs: Vec<(u64, u64, u64, Vec<u32>)>,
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
            events: self.events.iter().cloned().collect(),
            event_seq: self.event_seq,
            node_floor: self.node_floor,
            eject_policy: self.eject_policy,
            tenancy: self.tenancy.state(),
            fs_next: self.fs_next.iter().map(|(&f, &n)| (f, n)).collect(),
            files: self.files.state(),
            tier_targets: self.tier_targets.iter().map(|(n, t)| (n.clone(), t.clone())).collect(),
            tiered: self.chunks.iter().filter_map(|(&(o, s, v), c)| c.tier.clone().map(|t| (o, s, v, t))).collect(),
            stripe_crcs: self.chunks.iter().filter(|(_, c)| !c.crcs.is_empty()).map(|(&(o, s, v), c)| (o, s, v, c.crcs.clone())).collect(),
            group: self.group,
            own: self.own.clone(),
            frozen: self.frozen.iter().map(|(f, b)| (*f, b.clone())).collect(),
            importing: self.importing.iter().map(|(f, b)| (*f, b.clone())).collect(),
            remote: self.remote.iter().map(|(i, k)| (*i, *k)).collect(),
            bucket_next: self.bucket_next.iter().map(|(&(f, b), &n)| (f, b, n)).collect(),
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
        snap.tiered.sort_by_key(|c| (c.0, c.1, c.2));
        snap.stripe_crcs.sort_by_key(|c| (c.0, c.1, c.2));
        snap
    }

    pub fn restore(s: FsSnapshot) -> Self {
        let unflat = |v: Vec<(u64, u64, u64)>| v.into_iter().map(|(s, o, ver)| (s, (o, ver))).collect::<BTreeMap<_, _>>();
        let mut chunks: HashMap<ChunkKey, Chunk> =
            s.chunks.into_iter().map(|(o, st, v, nodes, data, refs)| ((o, st, v), Chunk { nodes, data, refs, tier: None, crcs: Vec::new() })).collect();
        for (o, st, v, t) in s.tiered {
            if let Some(c) = chunks.get_mut(&(o, st, v)) {
                c.tier = Some(t);
            }
        }
        for (o, st, v, crcs) in s.stripe_crcs {
            if let Some(c) = chunks.get_mut(&(o, st, v)) {
                c.crcs = crcs;
            }
        }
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
            chunks,
            nodes: s.nodes.into_iter().map(|n| (n.id, n)).collect(),
            next_ino: s.next_ino,
            level: s.level,
            events: s.events.into(),
            event_seq: s.event_seq,
            node_floor: s.node_floor,
            eject_policy: s.eject_policy,
            tenancy: Tenancy::restore(s.tenancy),
            fs_next: s.fs_next.into_iter().collect(),
            files: Files::restore(s.files),
            tier_targets: s.tier_targets.into_iter().collect(),
            group: s.group,
            own: s.own,
            frozen: s.frozen.into_iter().collect(),
            importing: s.importing.into_iter().collect(),
            remote: s.remote.into_iter().collect(),
            bucket_next: s.bucket_next.into_iter().map(|(f, b, n)| ((f, b), n)).collect(),
            global: s.global,
            txns: s.txns.into_iter().map(|t| (t.id, t)).collect(),
            coord: s.coord.into_iter().map(|t| (t.id, t)).collect(),
            next_txn: s.next_txn.max(1),
        }
        .with_usage()
    }

    /// Rebuild the derived usage counters from the inodes. File logs are
    /// hidden and never charged (`FlogCreate` has no `usage_keys`), so
    /// they're skipped here too, or a restored replica would disagree with
    /// one that applied the log.
    fn with_usage(mut self) -> Self {
        self.tenancy.usage.clear();
        let inodes: Vec<(u64, (bool, u64))> = self.inodes.values().filter(|i| !self.is_flog(i.ino)).map(|i| (i.ino, acct(i))).collect();
        for (ino, a) in inodes {
            self.tenancy.account(ino, None, Some(a));
        }
        self
    }
}

/// What an inode counts for in quotas: (is a file, size).
fn acct(i: &Inode) -> (bool, u64) {
    (i.kind == Kind::File, i.size)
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
            crypt: None,
            posix: Posix::default(),
            lease_gen: 0,
            lease_holder: String::new(),
            tier: None,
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
            tier_targets: BTreeMap::new(),
            events: Default::default(),
            event_seq: 0,
            group: crate::shard::ROOT_GROUP,
            own: Ownership::everything(),
            frozen: BTreeMap::new(),
            importing: BTreeMap::new(),
            remote: HashMap::new(),
            bucket_next: BTreeMap::new(),
            global: Global::default(),
            txns: BTreeMap::new(),
            coord: BTreeMap::new(),
            next_txn: 1,
            node_floor: 0,
            eject_policy: EjectPolicy::default(),
            tenancy: Tenancy::default(),
            fs_next: BTreeMap::new(),
            files: Files::default(),
        }
        .with_usage()
    }

    pub fn tenancy(&self) -> &Tenancy {
        &self.tenancy
    }

    /// Logical bytes (data shards × chunk size) of every stripe version
    /// owned by filesystem `fs`'s inodes: live, snapshot-only and shared
    /// with clones, each counted once. `default` gives the chunk size when
    /// the owner inode is gone (its clones keep the stripes alive).
    pub fn fs_stripe_bytes(&self, fs: u32, default: Layout) -> u64 {
        self.chunks
            .iter()
            .filter(|((owner, _, _), _)| fs_of(*owner) == fs)
            .map(|((owner, _, _), c)| {
                let cs = self.inodes.get(owner).and_then(|i| i.layout).unwrap_or(default).chunk_size;
                c.data as u64 * cs as u64
            })
            .sum()
    }

    /// Inode number for a new inode in directory `parent` of filesystem
    /// `fs`: the next unused one of that filesystem. (metashard: becomes
    /// per (fs, bucket) once filesystems can be split.)
    pub fn alloc_ino(&self, fs: u32, parent: u64) -> u64 {
        debug_assert_eq!(fs, fs_of(parent));
        self.alloc_entry_ino(parent, "")
    }

    /// Record that inode `ino` is used (allocation counters only grow).
    fn note_ino(&mut self, ino: u64) {
        self.note_alloc(ino);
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

    pub fn counts(&self) -> FsCounts {
        FsCounts {
            inodes: self.inodes.len(),
            files: self.inodes.values().filter(|i| i.kind == Kind::File).count(),
            chunks: self.chunks.len(),
            event_seq: self.event_seq,
        }
    }

    /// Up to `limit` events with `seq > since`, oldest first, and the newest seq.
    pub fn events(&self, since: u64, limit: usize) -> (Vec<crate::events::Event>, u64) {
        // seqs are contiguous: the first kept event is event_seq - len + 1.
        let first = self.event_seq + 1 - self.events.len() as u64;
        let skip = since.saturating_add(1).saturating_sub(first) as usize;
        (self.events.iter().skip(skip).take(limit).cloned().collect(), self.event_seq)
    }

    /// The newest `limit` events, oldest first.
    pub fn recent_events(&self, limit: usize) -> Vec<crate::events::Event> {
        let skip = self.events.len().saturating_sub(limit);
        self.events.iter().skip(skip).cloned().collect()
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
            _ => Err(FsError::NotDir),
        }
    }

    pub fn lookup(&self, parent: u64, name: &str) -> FsResult<&Inode> {
        let ino = *self.dir(parent)?.get(name).ok_or(FsError::NotFound)?;
        self.get(ino)
    }

    fn resolve(&self, map: &BTreeMap<u64, MapEntry>) -> Vec<(u64, StripeLoc)> {
        map.iter()
            .map(|(&s, &(owner, version))| {
                let c = &self.chunks[&(owner, s, version)];
                (s, StripeLoc { ino: owner, version, nodes: c.nodes.clone(), tier: c.tier.clone(), crcs: c.crcs.clone() })
            })
            .collect()
    }

    /// Current stripe map of a file.
    pub fn stripe_map(&self, ino: u64) -> FsResult<Vec<(u64, StripeLoc)>> {
        match self.get(ino)?.kind {
            Kind::Dir => Err(FsError::IsDir),
            _ => Ok(self.maps.get(&ino).map(|m| self.resolve(m)).unwrap_or_default()),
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
            .map(|(&(ino, s, version), c)| (ino, s, StripeLoc { ino, version, nodes: c.nodes.clone(), tier: c.tier.clone(), crcs: c.crcs.clone() }))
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

    /// Cluster auto-eject switches.
    pub fn eject_policy(&self) -> EjectPolicy {
        self.eject_policy
    }

    pub fn next_node_id(&self) -> u32 {
        self.nodes.keys().next_back().map_or(0, |&k| k + 1).max(self.node_floor)
    }

    /// What metadata still places on each node: (stripe shards, segment
    /// epoch shards, write-ahead logs). A node can be removed once all are 0.
    pub fn node_refs(&self) -> BTreeMap<u32, NodeRefs> {
        let mut m: BTreeMap<u32, NodeRefs> = self.nodes.keys().map(|&id| (id, NodeRefs::default())).collect();
        for c in self.chunks.values() {
            for n in &c.nodes {
                if let Some(r) = m.get_mut(n) {
                    r.stripe_shards += 1;
                }
            }
        }
        for i in self.inodes.values() {
            for (_, nodes) in i.seg.iter().flat_map(|s| &s.epochs) {
                for n in nodes {
                    if let Some(r) = m.get_mut(n) {
                        r.epoch_shards += 1;
                    }
                }
            }
            for n in i.wal.iter().flat_map(|w| &w.nodes) {
                if let Some(r) = m.get_mut(n) {
                    r.wals += 1;
                }
            }
        }
        m
    }

    /// Widest erasure-coding layout in use: by any file, or as a
    /// filesystem's default for new files (0 if none).
    pub fn widest_layout(&self) -> u32 {
        let files = self.inodes.values().filter_map(|i| i.layout);
        let defaults = self.tenancy.filesystems.values().filter_map(|f| f.layout);
        files.chain(defaults).map(|l| l.data as u32 + l.parity as u32).max().unwrap_or(0)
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
        self.drop_file_data(ino);
        let mut freed = self.maps.remove(&ino).map(|m| self.unref_map(m)).unwrap_or_default();
        for (_, snap) in self.snaps.remove(&ino).unwrap_or_default() {
            freed.extend(self.unref_map(snap.map));
        }
        freed
    }

    /// Drop stripes that lie entirely at or beyond `size` (truncate).
    fn free_beyond(&mut self, ino: u64, size: u64) -> Vec<FreedStripe> {
        self.truncate_file_data(ino, size);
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
                let ino = self.alloc_entry_ino(parent, &name);
                Op::Mkdir { parent, name, ino, mode, now }
            }
            Op::Create { parent, name, ino: ALLOCATE, mode, now, layout } => {
                let ino = self.alloc_entry_ino(parent, &name);
                Op::Create { parent, name, ino, mode, now, layout }
            }
            Op::Clone { src, snapshot, parent, name, ino: ALLOCATE, mode, now } => {
                // In the source's bucket: shared chunk refcounts never cross buckets.
                let ino = self.alloc_ino_in(src);
                Op::Clone { src, snapshot, parent, name, ino, mode, now }
            }
            Op::TenantCreate { id: ALLOCATE_ID, name, quota, now } => Op::TenantCreate { id: self.tenancy.next_tenant, name, quota, now },
            Op::FsCreate { id: ALLOCATE_ID, tenant, name, layout, volume_layout, quota, now } => {
                Op::FsCreate { id: self.tenancy.next_fs, tenant, name, layout, volume_layout, quota, now }
            }
            Op::CredCreate { id: ALLOCATE_ID, tenant, name, role, hash, now } => {
                Op::CredCreate { id: self.tenancy.next_cred, tenant, name, role, hash, now }
            }
            Op::MkNode { parent, name, ino: ALLOCATE, kind, mode, umask, uid, gid, rdev, target, now, layout, crypt } => {
                Op::MkNode { ino: self.alloc_ino(fs_of(parent), parent), parent, name, kind, mode, umask, uid, gid, rdev, target, now, layout, crypt }
            }
            Op::FlogCreate { ino: ALLOCATE, layout, fs, crypt } => Op::FlogCreate { ino: self.alloc_ino(fs, fs_root(fs)), layout, fs, crypt },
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

    /// (object ref, nodes) of a tiering unit. Epochs must be sealed and not
    /// their volume's newest (a writer may still append to it).
    fn unit(&self, u: &TierUnit) -> FsResult<(Option<&TierRef>, &[u32])> {
        match u {
            TierUnit::Epoch { ino, epoch } => {
                let seg = self.get(*ino)?.seg.as_ref().ok_or(FsError::Invalid)?;
                let nodes = seg.nodes(*epoch).ok_or(FsError::Stale)?;
                if seg.sealed(*epoch).is_none() || seg.epochs.last().is_some_and(|(e, _)| e == epoch) {
                    return Err(FsError::Busy);
                }
                Ok((seg.tier(*epoch), nodes))
            }
            TierUnit::Stripe { ino, stripe, version } => {
                let c = self.chunks.get(&(*ino, *stripe, *version)).ok_or(FsError::Stale)?;
                Ok((c.tier.as_ref(), c.nodes.as_slice()))
            }
        }
    }

    /// A batch of units: not empty, no duplicates.
    fn check_units<'a>(&self, units: impl Iterator<Item = &'a TierUnit>) -> FsResult<()> {
        let mut seen = std::collections::HashSet::new();
        for u in units {
            if !seen.insert(u) {
                return Err(FsError::Invalid);
            }
        }
        if seen.is_empty() {
            return Err(FsError::Invalid);
        }
        Ok(())
    }

    /// Does any data of `ino` (its map, its snapshots) use key generation
    /// `gen`? Stripe versions of encrypted volumes carry it in the low byte.
    fn gen_in_use(&self, ino: u64, gen: u8) -> bool {
        let uses = |m: &BTreeMap<u64, MapEntry>| m.values().any(|&(_, v)| v != 0 && v as u8 == gen);
        let epochs = |ino: u64| {
            self.inodes.get(&ino).and_then(|i| i.seg.as_ref()).is_some_and(|l| l.epoch_keys.iter().any(|&(_, g)| g == gen))
        };
        // A segment clone reads its origin's epochs with its own copy of the keys.
        let origin = self.inodes.get(&ino).and_then(|i| i.origin.as_ref()).is_some_and(|o| epochs(o.ino));
        self.maps.get(&ino).is_some_and(uses) || self.snaps.get(&ino).is_some_and(|ss| ss.values().any(|s| uses(&s.map))) || epochs(ino) || origin
    }

    /// A new inode must be numbered in its parent directory's filesystem.
    fn check_new_ino(&self, parent: u64, ino: u64) -> FsResult<()> {
        if fs_of(ino) != fs_of(parent) || self.inodes.contains_key(&ino) {
            return Err(FsError::Invalid);
        }
        Ok(())
    }

    fn set_unit_nodes(&mut self, u: &TierUnit, nodes: Vec<u32>) {
        match u {
            TierUnit::Epoch { ino, epoch } => {
                let seg = self.inodes.get_mut(ino).unwrap().seg.as_mut().unwrap();
                if let Some(e) = seg.epochs.iter_mut().find(|(e, _)| e == epoch) {
                    e.1 = nodes;
                }
            }
            TierUnit::Stripe { ino, stripe, version } => {
                self.chunks.get_mut(&(*ino, *stripe, *version)).unwrap().nodes = nodes;
            }
        }
    }

    pub fn tier_targets(&self) -> Vec<(String, TierTarget)> {
        self.tier_targets.iter().map(|(n, t)| (n.clone(), t.clone())).collect()
    }

    pub fn tier_target(&self, name: &str) -> Option<&TierTarget> {
        self.tier_targets.get(name)
    }

    /// Everything the tier mover and its garbage collector need, in one
    /// read: targets, policies, the stripe versions of every inode that has
    /// a policy or owns tiered stripes, and the segment logs of every volume
    /// that has a policy or tiered epochs.
    pub fn tier_view(&self) -> TierView {
        let mut owners: std::collections::BTreeSet<u64> =
            self.inodes.values().filter(|i| i.tier.is_some() && i.seg.is_none()).map(|i| i.ino).collect();
        owners.extend(self.chunks.iter().filter(|(_, c)| c.tier.is_some()).map(|(k, _)| k.0));
        let mut stripes: Vec<(u64, u64, StripeLoc)> = self
            .chunks
            .iter()
            .filter(|(k, _)| owners.contains(&k.0))
            .map(|(&(ino, s, version), c)| (ino, s, StripeLoc { ino, version, nodes: c.nodes.clone(), tier: c.tier.clone(), crcs: c.crcs.clone() }))
            .collect();
        stripes.sort_by_key(|(i, s, l)| (*i, *s, l.version));
        let mut volumes: Vec<TierVolume> = self
            .inodes
            .values()
            .filter(|i| i.tier.is_some() || i.seg.as_ref().is_some_and(|s| !s.tiered.is_empty()) || owners.contains(&i.ino))
            .map(|i| TierVolume { ino: i.ino, size: i.size, policy: i.tier.clone(), layout: i.layout, seg: i.seg.clone() })
            .collect();
        volumes.sort_by_key(|v| v.ino);
        TierView { targets: self.tier_targets(), volumes, stripes }
    }

    /// Quota check for setting file `i`'s size to `size` (growing only).
    fn check_grow(&self, i: &Inode, size: Option<u64>) -> FsResult<()> {
        match size {
            Some(s) if i.kind == Kind::File && s > i.size => {
                self.tenancy.check_quota(fs_of(i.ino), Usage { bytes: s - i.size, inodes: 0 })
            }
            _ => Ok(()),
        }
    }

    /// Inodes whose quota accounting `op` may change (computed before apply).
    fn usage_keys(&self, op: &Op) -> Vec<u64> {
        match op {
            Op::Mkdir { ino, .. }
            | Op::Create { ino, .. }
            | Op::Clone { ino, .. }
            | Op::SetAttr { ino, .. }
            | Op::CommitStripes { ino, .. }
            | Op::Rollback { ino, .. }
            | Op::MkNode { ino, .. }
            | Op::SetAttrs { ino, .. }
            | Op::FileWrite { ino, .. }
            | Op::Reap { ino } => vec![*ino],
            // A replaced target goes (or becomes an orphan, still counted
            // until reaped); an exchange changes nothing.
            Op::Rename2 { new_parent, new_name, .. } => self.lookup(*new_parent, new_name).map(|i| vec![i.ino]).unwrap_or_default(),
            Op::Unlink { parent, name, .. } | Op::Rmdir { parent, name, .. } => {
                self.lookup(*parent, name).map(|i| vec![i.ino]).unwrap_or_default()
            }
            Op::Rename { new_parent, new_name, .. } => self.lookup(*new_parent, new_name).map(|i| vec![i.ino]).unwrap_or_default(),
            Op::FsCreate { id, .. } | Op::FsDelete { id } => vec![fs_root(*id)],
            _ => vec![],
        }
    }

    /// Filesystem boundaries and quotas for the POSIX ops (posixfs's
    /// `check_posix` does the rest).
    fn check_posix_tenancy(&self, op: &Op) -> FsResult<()> {
        let cross = |a: u64, b: u64| if fs_of(a) != fs_of(b) { Err(FsError::CrossDevice) } else { Ok(()) };
        match op {
            Op::MkNode { parent, ino, .. } => {
                self.check_new_ino(*parent, *ino)?;
                self.tenancy.check_quota(fs_of(*parent), Usage { bytes: 0, inodes: 1 })
            }
            Op::Link { ino, parent, .. } => cross(*ino, *parent),
            Op::Rename2 { parent, new_parent, .. } => cross(*parent, *new_parent),
            Op::SetAttrs { ino, size, .. } => match self.inodes.get(ino) {
                Some(i) => self.check_grow(i, *size),
                None => Ok(()),
            },
            _ => Ok(()),
        }
    }

    pub fn check(&self, op: &Op) -> FsResult<()> {
        if op.min_level() > self.level {
            return Err(FsError::NotSupported);
        }
        // A writer that lost its lease (another holder took over since it
        // was granted) can't change the volume any more.
        if let Some((ino, gen)) = op.fence() {
            if self.get(ino)?.lease_gen != gen {
                return Err(FsError::Stale);
            }
        }
        if op.is_shard_op() {
            return self.check_shard_op(op);
        }
        if op.is_txn_op() {
            return self.check_txn_op(op);
        }
        self.check_placement_of(op)?;
        self.check_locks(op)?;
        self.check_posix_tenancy(op)?;
        match op {
            Op::LeaseFence { ino, holder } => {
                if self.get(*ino)?.kind != Kind::File || holder.is_empty() {
                    return Err(FsError::Invalid);
                }
            }
            Op::MkNode { .. }
            | Op::Link { .. }
            | Op::SetAttrs { .. }
            | Op::SetXattr { .. }
            | Op::RemoveXattr { .. }
            | Op::Rename2 { .. }
            | Op::Orphan { .. }
            | Op::Reap { .. } => return self.check_posix(op),
            Op::FlogCreate { .. } | Op::FileWrite { .. } | Op::FilePunch { .. } | Op::FileRelocate { .. } => {
                self.check_files(op)?;
                if let Op::FileWrite { ino, size, .. } = op {
                    self.check_grow(self.get(*ino)?, *size)?;
                }
                return Ok(());
            }
            // Validated by the leader before proposing (see raft): it's
            // already in effect by the time it's applied.
            Op::Noop | Op::ConfChange { .. } => {}
            Op::Event { ev } => {
                if !ev.valid() {
                    return Err(FsError::Invalid);
                }
            }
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
            Op::Mkdir { parent, name, ino, .. } | Op::Create { parent, name, ino, .. } => {
                check_name(name)?;
                if self.dir(*parent)?.contains_key(name) {
                    return Err(FsError::Exists);
                }
                self.check_new_ino(*parent, *ino)?;
                self.tenancy.check_quota(fs_of(*parent), Usage { bytes: 0, inodes: 1 })?;
                // Only from the level on: earlier entries replay unchanged.
                if let Op::Create { layout, .. } = op {
                    if self.level >= LEVEL_FILE_LAYOUT && layout.validate().is_err() {
                        return Err(FsError::Invalid);
                    }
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
                if fs_of(*parent) != fs_of(*new_parent) {
                    self.get(*parent)?;
                    self.get(*new_parent)?;
                    return Err(FsError::CrossDevice);
                }
                let src = self.lookup(*parent, name)?;
                let dst_dir = self.dir(*new_parent)?;
                if src.kind == Kind::Dir && parent != new_parent && self.is_within(*new_parent, src.ino)? {
                    return Err(FsError::Invalid); // can't move a dir inside itself
                }
                if let Some(&dst) = dst_dir.get(new_name) {
                    let dst = &self.inodes[&dst];
                    match (src.kind.is_dir(), dst.kind.is_dir()) {
                        _ if dst.ino == src.ino => {}
                        (true, true) if !self.dirs[&dst.ino].is_empty() => return Err(FsError::NotEmpty),
                        (true, true) => {}
                        (true, false) => return Err(FsError::NotDir),
                        (false, true) => return Err(FsError::IsDir),
                        // Replacing a file's last link deletes it: not a clone's base.
                        (false, false) if dst.nlink <= 1 => self.check_not_seg_base(dst.ino, None)?,
                        (false, false) => {}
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
                self.check_grow(i, *size)?;
            }
            Op::WalStart { ino, nodes, .. } => {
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
                if i.seg.is_some() || self.is_packed(*ino) {
                    return Err(FsError::Invalid);
                }
                let final_size = size.unwrap_or(i.size);
                let sb = Self::stripe_bytes(i);
                // Encrypted: each version names a live key generation in its
                // low byte (a writer with a dropped key must not commit).
                if let Some(c) = &i.crypt {
                    if stripes.iter().any(|w| w.version != 0 && !c.has(w.version as u8)) {
                        return Err(FsError::Stale);
                    }
                }
                for w in stripes.iter().filter(|w| w.version != 0) {
                    if w.stripe.saturating_mul(sb) >= final_size {
                        return Err(FsError::Invalid); // stripe beyond end of file
                    }
                    self.check_placement(*ino, &w.nodes)?;
                }
                self.check_grow(i, *size)?;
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
                let i = self.get(*ino)?;
                if i.seg.is_some() {
                    return Err(FsError::NotSupported);
                }
                let s = self.snap(*ino, name)?;
                if matches!(op, Op::Rollback { .. }) {
                    self.check_grow(i, Some(s.size))?;
                }
            }
            Op::Clone { src, snapshot, parent, name, ino, .. } => {
                let i = self.get(*src)?;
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
                        self.snap(*src, snapshot)?;
                    }
                }
                check_name(name)?;
                if self.dir(*parent)?.contains_key(name) {
                    return Err(FsError::Exists);
                }
                if fs_of(*src) != fs_of(*parent) {
                    return Err(FsError::CrossDevice);
                }
                self.check_new_ino(*parent, *ino)?;
                let size = match &i.seg {
                    Some(seg) => seg.snapshot(snapshot).map_or(0, |s| s.size),
                    None => self.snap(*src, snapshot)?.size,
                };
                self.tenancy.check_quota(fs_of(*parent), Usage { bytes: size, inodes: 1 })?;
            }
            Op::TenantCreate { id, name, .. } => self.tenancy.check_tenant_create(*id, name)?,
            Op::TenantUpdate { id, name, .. } => self.tenancy.check_tenant_update(*id, name)?,
            Op::TenantDelete { id } => self.tenancy.check_tenant_delete(*id)?,
            Op::FsCreate { id, tenant, name, layout, .. } => {
                // A filesystem default layout makes new files non-default:
                // only once every client honors per-file layouts.
                if layout.is_some() && self.level < LEVEL_FILE_LAYOUT {
                    return Err(FsError::NotSupported);
                }
                self.tenancy.check_fs_create(*id, *tenant, name, layout)?;
                if self.inodes.contains_key(&fs_root(*id)) {
                    return Err(FsError::Exists);
                }
            }
            Op::FsUpdate { id, name, layout, .. } => {
                if layout.is_some() && self.level < LEVEL_FILE_LAYOUT {
                    return Err(FsError::NotSupported);
                }
                self.tenancy.check_fs_update(*id, name, layout)?
            }
            Op::FsDelete { id } => {
                self.tenancy.filesystem(*id)?;
                if *id == tenancy::DEFAULT_FS {
                    return Err(FsError::Invalid);
                }
                if self.dirs.get(&fs_root(*id)).is_some_and(|d| !d.is_empty()) {
                    return Err(FsError::NotEmpty);
                }
            }
            Op::CredCreate { id, tenant, name, hash, .. } => self.tenancy.check_cred_create(*id, *tenant, name, hash)?,
            Op::CredDelete { id } => {
                self.tenancy.credential(*id).ok_or(FsError::NotFound)?;
            }
            Op::FsSetKeys { id, expect_gens, crypt } => {
                let f = self.tenancy.filesystem(*id)?;
                let have: Vec<u8> = f.crypt.iter().flat_map(|c| c.keys.iter().map(|k| k.gen)).collect();
                if &have != expect_gens {
                    return Err(FsError::Stale);
                }
                if let Some(c) = crypt {
                    tenancy::check_crypt(c)?;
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
            Op::SetNodeDrain { id, drain, keep } => {
                if !self.nodes.contains_key(id) {
                    return Err(FsError::NotFound);
                }
                // Never drain below what the widest layout needs to place
                // a full stripe on nodes that take new data.
                let others = self.nodes.values().filter(|n| n.id != *id && n.placeable()).count();
                if *drain && others < *keep as usize {
                    return Err(FsError::Busy);
                }
            }
            Op::SetNodeDrive { id, .. } | Op::SetNodeHold { id, .. } => {
                if !self.nodes.contains_key(id) {
                    return Err(FsError::NotFound);
                }
            }
            Op::EjectNode { id, reason, keep, .. } => {
                if !self.nodes.contains_key(id) {
                    return Err(FsError::NotFound);
                }
                let others = self.nodes.values().filter(|n| n.id != *id && n.placeable()).count();
                if reason.as_ref().is_some_and(|r| r.is_empty() || r.len() > 256) {
                    return Err(FsError::Invalid);
                }
                if reason.is_some() && others < *keep as usize {
                    return Err(FsError::Busy);
                }
            }
            Op::SetEjectPolicy { .. } => {}
            Op::RemoveNode { id } => {
                let n = self.nodes.get(id).ok_or(FsError::NotFound)?;
                if !n.draining && n.state != NodeState::Out {
                    return Err(FsError::Busy);
                }
                if self.node_refs().get(id).is_some_and(|r| r.total() > 0) {
                    return Err(FsError::Busy);
                }
            }
            Op::UpdateWalPlacement { ino, epoch, old, nodes } => {
                let w = self.get(*ino)?.wal.as_ref().ok_or(FsError::Stale)?;
                if w.epoch != *epoch || w.nodes != *old {
                    return Err(FsError::Stale);
                }
                let distinct: std::collections::HashSet<_> = nodes.iter().collect();
                if nodes.len() != old.len() || distinct.len() != nodes.len() || nodes.iter().any(|n| !self.nodes.contains_key(n)) {
                    return Err(FsError::Invalid);
                }
            }
            Op::SetNodeDomain { id, domain } => {
                check_domain(domain)?;
                if !self.nodes.contains_key(id) {
                    return Err(FsError::NotFound);
                }
            }
            Op::SetVolumeKeys { ino, expect, crypt } => {
                let i = self.get(*ino)?;
                if i.kind != Kind::File || !crypt.valid() {
                    return Err(FsError::Invalid);
                }
                match &i.crypt {
                    None => {
                        // Encrypting a volume that already holds plaintext
                        // would make that data read as garbage. A segment
                        // volume is empty until its first epoch.
                        let has_data = self.maps.get(ino).is_some_and(|m| !m.is_empty())
                            || self.snaps.get(ino).is_some_and(|s| !s.is_empty())
                            || i.seg.as_ref().is_some_and(|l| !l.epochs.is_empty() || !l.snapshots.is_empty() || l.remote.is_some());
                        if !expect.is_empty() || has_data || i.wal.is_some() || i.origin.is_some() {
                            return Err(FsError::Invalid);
                        }
                    }
                    Some(cur) => {
                        if cur.gens() != *expect {
                            return Err(FsError::Stale); // changed meanwhile: re-read and retry
                        }
                        if cur.fmt != crypt.fmt {
                            return Err(FsError::Invalid);
                        }
                        // A generation may go only when nothing references it.
                        for g in cur.gens().into_iter().filter(|&g| !crypt.has(g)) {
                            if self.gen_in_use(*ino, g) {
                                return Err(FsError::Busy);
                            }
                        }
                    }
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
                if i.wal.is_some() || i.origin.is_some() || self.maps.get(ino).is_some_and(|m| !m.is_empty()) || self.is_packed(*ino) {
                    return Err(FsError::Invalid);
                }
            }
            Op::EpochStart { ino, nodes, seal, key_gen, .. } => {
                let i = self.get(*ino)?;
                let log = i.seg.as_ref().ok_or(FsError::Invalid)?;
                // An encrypted volume's epochs name the key generation they
                // are written with; a plaintext volume's never do.
                match (&i.crypt, key_gen) {
                    (None, None) => {}
                    (Some(c), Some(g)) if c.has(*g) => {}
                    (Some(_), Some(_)) => return Err(FsError::Stale), // generation dropped meanwhile
                    _ => return Err(FsError::Invalid),
                }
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
                    || self.flog_usage(*ino).iter().any(|(e, _)| e == epoch)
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
            Op::SetReduce { ino, reduce } => {
                self.get(*ino)?.seg.as_ref().ok_or(FsError::Invalid)?;
                reduce.validate()?;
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
            Op::SetRemoteBase { ino, base } => {
                let i = self.get(*ino)?;
                let seg = i.seg.as_ref().ok_or(FsError::Invalid)?;
                match base {
                    Some(b) => {
                        let ok = (b.store.endpoint.starts_with("http://") || b.store.endpoint.starts_with("https://"))
                            && !b.store.bucket.is_empty()
                            && !b.manifest.is_empty()
                            && !b.creds.is_empty()
                            && b.size <= i.size;
                        if !ok {
                            return Err(FsError::Invalid);
                        }
                        // Only under an empty volume of its own.
                        if !seg.epochs.is_empty() || i.origin.is_some() || seg.remote.is_some() {
                            return Err(FsError::Busy);
                        }
                    }
                    None => {
                        seg.remote.as_ref().ok_or(FsError::NotFound)?;
                    }
                }
            }
            Op::TierTargetSet { name, target } => {
                check_snap_name(name)?;
                match target {
                    Some(t) => {
                        let scheme_ok = t.endpoint.starts_with("http://") || t.endpoint.starts_with("https://");
                        let prefix_ok = t.prefix.is_empty() || (t.prefix.ends_with('/') && !t.prefix.starts_with('/'));
                        if !scheme_ok || t.bucket.is_empty() || t.bucket.contains('/') || !prefix_ok {
                            return Err(FsError::Invalid);
                        }
                    }
                    None => {
                        if !self.tier_targets.contains_key(name) {
                            return Err(FsError::NotFound);
                        }
                        let used = self.inodes.values().any(|i| {
                            i.tier.as_ref().is_some_and(|p| &p.target == name)
                                || i.seg.as_ref().is_some_and(|s| s.tiered.iter().any(|(_, t)| &t.target == name))
                        }) || self.chunks.values().any(|c| c.tier.as_ref().is_some_and(|t| &t.target == name));
                        if used {
                            return Err(FsError::Busy);
                        }
                    }
                }
            }
            Op::TierPolicySet { ino, policy } => {
                if self.get(*ino)?.kind != Kind::File {
                    return Err(FsError::IsDir);
                }
                if let Some(p) = policy {
                    if !self.tier_targets.contains_key(&p.target) {
                        return Err(FsError::NotFound);
                    }
                    if p.release_after_secs != 0 && p.release_after_secs < p.copy_after_secs {
                        return Err(FsError::Invalid);
                    }
                }
            }
            Op::TierCopied { units, old } => {
                self.check_units(units.iter().map(|(u, _)| u))?;
                for (u, r) in units {
                    if !self.tier_targets.contains_key(&r.target) || r.key.is_empty() {
                        return Err(FsError::Invalid);
                    }
                    let (cur, _) = self.unit(u)?;
                    if cur.map(|t| &t.key) != old.as_ref() {
                        return Err(FsError::Stale);
                    }
                }
            }
            Op::TierRelease { units } => {
                self.check_units(units.iter().map(|(u, _)| u))?;
                for (u, nodes) in units {
                    let (cur, now) = self.unit(u)?;
                    if cur.is_none() || nodes.is_empty() {
                        return Err(FsError::Invalid);
                    }
                    if now != nodes.as_slice() {
                        return Err(FsError::Stale);
                    }
                }
            }
            Op::TierRehydrate { units } => {
                self.check_units(units.iter().map(|(u, _)| u))?;
                for (u, nodes) in units {
                    let (cur, now) = self.unit(u)?;
                    if cur.is_none() {
                        return Err(FsError::Invalid);
                    }
                    if !now.is_empty() {
                        return Err(FsError::Stale);
                    }
                    let (width, data) = match u {
                        TierUnit::Epoch { ino, .. } | TierUnit::Stripe { ino, .. } => {
                            let l = self.inodes.get(ino).and_then(|i| i.layout);
                            match (l, u) {
                                (Some(l), _) => (l.data as usize + l.parity as usize, l.data as usize),
                                (None, TierUnit::Stripe { ino, stripe, version }) => {
                                    let c = &self.chunks[&(*ino, *stripe, *version)];
                                    (nodes.len().max(c.data as usize), c.data as usize)
                                }
                                (None, _) => return Err(FsError::Invalid),
                            }
                        }
                    };
                    self.check_nodes(width, data, nodes)?;
                }
            }
            Op::MapCheckpoint { ino, ckpt, .. } => {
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
        let touched = self.touched(op);
        let keys = self.usage_keys(op);
        let before: Vec<_> = keys.iter().map(|i| self.inodes.get(i).map(acct)).collect();
        let freed = self.apply_inner(op);
        self.bump_change(&touched);
        for (ino, b) in keys.into_iter().zip(before) {
            let after = self.inodes.get(&ino).map(acct);
            self.tenancy.account(ino, b, after);
        }
        freed
    }

    fn apply_inner(&mut self, op: &Op) -> Vec<FreedStripe> {
        let mut freed = Vec::new();
        if op.is_shard_op() {
            return self.apply_shard_op(op);
        }
        if op.is_txn_op() {
            return self.apply_txn_op(op);
        }
        self.note_global_change(op);
        match op.clone() {
            Op::MkNode { .. }
            | Op::Link { .. }
            | Op::SetAttrs { .. }
            | Op::SetXattr { .. }
            | Op::RemoveXattr { .. }
            | Op::Rename2 { .. }
            | Op::Orphan { .. }
            | Op::Reap { .. } => return self.apply_posix(op),
            Op::FlogCreate { .. } | Op::FileWrite { .. } | Op::FilePunch { .. } | Op::FileRelocate { .. } => return self.apply_files(op),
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
            Op::Event { ev } => {
                self.event_seq += 1;
                self.events.push_back(crate::events::Event { seq: self.event_seq, ev });
                while self.events.len() > crate::events::EVENT_CAP {
                    self.events.pop_front();
                }
            }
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
                        posix: Posix::default(),
                        lease_gen: 0,
                        lease_holder: String::new(),
                        crypt: None,
                        tier: None,
                    },
                );
                self.dirs.insert(ino, BTreeMap::new());
                self.link(parent, name, ino, now);
                self.inodes.get_mut(&parent).unwrap().nlink += 1;
                self.note_ino(ino);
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
                        posix: Posix::default(),
                        lease_gen: 0,
                        lease_holder: String::new(),
                        crypt: None,
                        tier: None,
                    },
                );
                self.link(parent, name, ino, now);
                self.note_ino(ino);
            }
            Op::Unlink { parent, name, now } => {
                let ino = self.unlink_entry(parent, &name, now);
                freed.extend(self.drop_link(ino, now));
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
                    self.dirs.get_mut(&new_parent).unwrap().remove(&new_name);
                    if self.inodes[&dst].kind == Kind::Dir {
                        self.inodes.remove(&dst);
                        self.dirs.remove(&dst);
                        self.inodes.get_mut(&new_parent).unwrap().nlink -= 1;
                    } else {
                        freed.extend(self.drop_link(dst, now));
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
            Op::WalStart { ino, nodes, .. } => {
                let i = self.inodes.get_mut(&ino).unwrap();
                let epoch = i.wal.as_ref().map_or(1, |w| w.epoch + 1);
                i.wal = Some(Wal { epoch, nodes, applied: 0 });
            }
            Op::CommitStripes { ino, stripes, size, now, wal, .. } => {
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
                        self.chunks.entry(key).or_insert(Chunk { nodes: w.nodes, data, refs: 0, tier: None, crcs: w.crcs }).refs += 1;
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
                self.nodes.insert(id, NodeInfo { id, url, state: NodeState::Up, domain: String::new(), draining: false, drive: None, eject: None, hold: false });
            }
            Op::LeaseFence { ino, holder } => {
                let i = self.inodes.get_mut(&ino).unwrap();
                i.lease_gen += 1;
                i.lease_holder = holder;
            }
            Op::SetNodeState { id, state } => {
                self.nodes.get_mut(&id).unwrap().state = state;
            }
            Op::SetNodeDomain { id, domain } => {
                self.nodes.get_mut(&id).unwrap().domain = domain;
            }
            Op::SetVolumeKeys { ino, crypt, .. } => {
                self.inodes.get_mut(&ino).unwrap().crypt = Some(crypt);
            }
            Op::SetNodeDrain { id, drain, .. } => {
                self.nodes.get_mut(&id).unwrap().draining = drain;
            }
            Op::SetNodeDrive { id, drive } => {
                self.nodes.get_mut(&id).unwrap().drive = drive;
            }
            Op::EjectNode { id, reason, now, .. } => {
                let n = self.nodes.get_mut(&id).unwrap();
                n.draining = reason.is_some();
                n.eject = reason.map(|reason| EjectInfo { reason, since: now });
            }
            Op::SetNodeHold { id, hold } => {
                self.nodes.get_mut(&id).unwrap().hold = hold;
            }
            Op::SetEjectPolicy { policy } => self.eject_policy = policy,
            Op::RemoveNode { id } => {
                self.nodes.remove(&id);
                self.node_floor = self.node_floor.max(id + 1);
            }
            Op::UpdateWalPlacement { ino, nodes, .. } => {
                self.inodes.get_mut(&ino).unwrap().wal.as_mut().unwrap().nodes = nodes;
            }
            Op::SegInit { ino } => {
                self.inodes.get_mut(&ino).unwrap().seg = Some(SegLog::default());
            }
            Op::EpochStart { ino, nodes, seal, key_gen, .. } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                if let Some(s) = seal {
                    if !seg.sealed.contains(&s) {
                        seg.sealed.push(s);
                    }
                }
                let epoch = seg.epochs.last().map_or(1, |(e, _)| e + 1);
                seg.epochs.push((epoch, nodes));
                if let Some(g) = key_gen {
                    seg.epoch_keys.push((epoch, g));
                }
            }
            Op::MapCheckpoint { ino, ckpt, .. } => {
                self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap().checkpoint = Some(ckpt);
            }
            Op::SegSnapshot { ino, name, ckpt, size, now, .. } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                seg.snapshots.push(SegSnap { name, ckpt, size, created: now });
            }
            Op::SegSnapshotDelete { ino, name } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                seg.snapshots.retain(|s| s.name != name);
            }
            Op::SetReduce { ino, reduce } => {
                self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap().reduce = reduce;
            }
            Op::EpochFree { ino, epoch } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                seg.epochs.retain(|(e, _)| *e != epoch);
                seg.sealed.retain(|(e, _)| *e != epoch);
                seg.epoch_keys.retain(|(e, _)| *e != epoch);
                // Its object (if any) is garbage now; the tier mover collects it.
                seg.tiered.retain(|(e, _)| *e != epoch);
            }
            Op::TierTargetSet { name, target } => match target {
                Some(t) => {
                    self.tier_targets.insert(name, t);
                }
                None => {
                    self.tier_targets.remove(&name);
                }
            },
            Op::TierPolicySet { ino, policy } => {
                self.inodes.get_mut(&ino).unwrap().tier = policy;
            }
            Op::TierCopied { units, .. } => {
                for (u, r) in units {
                    match u {
                        TierUnit::Epoch { ino, epoch } => {
                            let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                            seg.tiered.retain(|(e, _)| *e != epoch);
                            seg.tiered.push((epoch, r));
                            seg.tiered.sort_by_key(|(e, _)| *e);
                        }
                        TierUnit::Stripe { ino, stripe, version } => {
                            self.chunks.get_mut(&(ino, stripe, version)).unwrap().tier = Some(r);
                        }
                    }
                }
            }
            Op::TierRelease { units } => {
                for (u, _) in units {
                    self.set_unit_nodes(&u, Vec::new());
                }
            }
            Op::TierRehydrate { units } => {
                for (u, nodes) in units {
                    self.set_unit_nodes(&u, nodes);
                }
            }
            Op::SetRemoteBase { ino, base } => {
                self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap().remote = base;
            }
            Op::UpdateEpochPlacement { ino, epoch, nodes, .. } => {
                let seg = self.inodes.get_mut(&ino).unwrap().seg.as_mut().unwrap();
                if let Some(e) = seg.epochs.iter_mut().find(|(e, _)| *e == epoch) {
                    e.1 = nodes;
                }
            }
            Op::TenantCreate { id, name, quota, now } => {
                self.tenancy.tenants.insert(id, tenancy::Tenant { id, name, quota, created: now });
                self.tenancy.next_tenant = self.tenancy.next_tenant.max(id + 1);
            }
            Op::TenantUpdate { id, name, quota } => {
                let t = self.tenancy.tenants.get_mut(&id).unwrap();
                if let Some(n) = name {
                    t.name = n;
                }
                if let Some(q) = quota {
                    t.quota = q;
                }
            }
            Op::TenantDelete { id } => {
                self.tenancy.tenants.remove(&id);
                self.tenancy.credentials.retain(|_, c| c.tenant != id);
            }
            Op::FsCreate { id, tenant, name, layout, volume_layout, quota, now } => {
                let root = fs_root(id);
                self.inodes.insert(
                    root,
                    Inode {
                        ino: root,
                        kind: Kind::Dir,
                        mode: 0o755,
                        size: 0,
                        mtime_ns: now,
                        ctime_ns: now,
                        nlink: 2,
                        parent: root,
                        layout: None,
                        origin: None,
                        wal: None,
                        seg: None,
                        posix: Posix::default(),
                        lease_gen: 0,
                        lease_holder: String::new(),
                        crypt: None,
                        tier: None,
                    },
                );
                self.dirs.insert(root, BTreeMap::new());
                self.note_ino(root);
                self.tenancy
                    .filesystems
                    .insert(id, tenancy::Filesystem { id, name, tenant, layout, volume_layout, quota, created: now, crypt: None });
                self.tenancy.next_fs = self.tenancy.next_fs.max(id + 1);
            }
            Op::FsUpdate { id, name, layout, clear_layout, volume_layout, quota } => {
                let f = self.tenancy.filesystems.get_mut(&id).unwrap();
                if let Some(n) = name {
                    f.name = n;
                }
                if clear_layout {
                    f.layout = None;
                }
                if layout.is_some() {
                    f.layout = layout;
                }
                if let Some(v) = volume_layout {
                    f.volume_layout = v;
                }
                if let Some(q) = quota {
                    f.quota = q;
                }
            }
            Op::FsDelete { id } => {
                let root = fs_root(id);
                self.inodes.remove(&root);
                self.dirs.remove(&root);
                self.tenancy.filesystems.remove(&id);
                // Its inode counter stays: numbers are never reused, and
                // the filesystem id isn't either.
            }
            Op::CredCreate { id, tenant, name, role, hash, now } => {
                self.tenancy.credentials.insert(id, tenancy::Credential { id, tenant, name, role, hash, created: now });
                self.tenancy.next_cred = self.tenancy.next_cred.max(id + 1);
            }
            Op::CredDelete { id } => {
                self.tenancy.credentials.remove(&id);
            }
            Op::FsSetKeys { id, crypt, .. } => {
                self.tenancy.filesystems.get_mut(&id).unwrap().crypt = crypt;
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
                        crypt: self.inodes[&src].crypt.clone(),
                        posix: Posix::default(),
                        lease_gen: 0,
                        lease_holder: String::new(),
                        tier: None,
                    },
                );
                self.note_ino(ino);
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
                        posix: Posix::default(),
                        lease_gen: 0,
                        lease_holder: String::new(),
                        crypt: self.inodes[&src].crypt.clone(),
                        tier: None,
                    },
                );
                self.maps.insert(ino, snap.map);
                self.note_ino(ino);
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
        out += &format!("tenancy {:?}\nfs_next {:?}\n", self.tenancy.state(), self.fs_next);
        let mut usage: Vec<_> = self.tenancy.usage.iter().filter(|(_, u)| **u != Usage::default()).collect();
        usage.sort_by_key(|(f, _)| **f);
        out += &format!("usage {usage:?}\n");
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
        StripeWrite { stripe, version, nodes: if version == 0 { vec![] } else { (0..6).collect() }, crcs: vec![] }
    }
    fn gone(ino: u64, stripe: u64, version: u64) -> FreedStripe {
        FreedStripe { ino, stripe, version, nodes: (0..6).collect() }
    }

    fn run(fs: &mut Fs, op: Op) -> FsResult<Vec<FreedStripe>> {
        fs.check(&op)?;
        Ok(fs.apply(&op))
    }

    fn ev(kind: &str, msg: &str) -> Op {
        Op::Event { ev: crate::events::NewEvent::new(crate::events::Severity::Warning, kind, "test", msg).node(3) }
    }

    #[test]
    fn event_log_needs_its_level() {
        let mut fs = Fs::new();
        assert_eq!(run(&mut fs, ev("node_down", "x")), Err(FsError::NotSupported));
        run(&mut fs, Op::SetLevel { level: crate::events::LEVEL_EVENTS }).unwrap();
        run(&mut fs, ev("node_down", "x")).unwrap();
        assert_eq!(fs.events(0, 10).1, 1);
        // Size limits are checked deterministically at apply time.
        assert_eq!(run(&mut fs, ev("", "x")), Err(FsError::Invalid));
        assert_eq!(run(&mut fs, ev("k", &"m".repeat(crate::events::MAX_MESSAGE + 1))), Err(FsError::Invalid));
        assert_eq!(Op::Event { ev: crate::events::NewEvent::new(Default::default(), "k", "s", "") }.kind_name(), "event");
    }

    #[test]
    fn event_log_is_bounded_paged_and_snapshotted() {
        use crate::events::EVENT_CAP;
        let mut fs = Fs::new();
        run(&mut fs, Op::SetLevel { level: crate::events::LEVEL_EVENTS }).unwrap();
        for i in 0..EVENT_CAP + 5 {
            run(&mut fs, ev("tick", &i.to_string())).unwrap();
        }
        let (all, last) = fs.events(0, usize::MAX);
        assert_eq!(last, EVENT_CAP as u64 + 5);
        assert_eq!(all.len(), EVENT_CAP);
        assert_eq!(all[0].seq, 6, "the 5 oldest were dropped");
        assert_eq!(all[0].ev.message, "5");
        assert!(all.windows(2).all(|w| w[1].seq == w[0].seq + 1));
        let (page, _) = fs.events(100, 3);
        assert_eq!(page.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![101, 102, 103]);
        assert!(fs.events(last, 10).0.is_empty());
        assert!(fs.events(u64::MAX, 10).0.is_empty());
        assert_eq!(fs.recent_events(2).iter().map(|e| e.seq).collect::<Vec<_>>(), vec![last - 1, last]);
        // Snapshot round trip keeps the log and the sequence.
        let snap = fs.snapshot();
        let mut back = Fs::restore(serde_json::from_str(&serde_json::to_string(&snap).unwrap()).unwrap());
        assert_eq!(back.events(0, usize::MAX), fs.events(0, usize::MAX));
        run(&mut back, ev("after", "restore")).unwrap();
        assert_eq!(back.events(last, 10).0[0].seq, last + 1);
        // A snapshot from before the event log has no `events` keys.
        let old = serde_json::to_value(Fs::new().snapshot()).unwrap();
        assert!(old.get("events").is_none() && old.get("event_seq").is_none());
        let restored = Fs::restore(serde_json::from_value(old).unwrap());
        assert_eq!(restored.events(0, 10), (vec![], 0));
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
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 11)], size: Some(10), now: 2, wal: None, fence: None }).unwrap();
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
        run(&mut fs, Op::CommitStripes { ino: g, stripes: vec![w(0, 5)], size: Some(1), now: 2, wal: None, fence: None }).unwrap();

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
            run(fs, Op::CommitStripes { ino: f, stripes, size, now: 9, wal: None, fence: None })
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
            run(fs, Op::CommitStripes { ino: f, stripes: vec![StripeWrite { stripe: 0, version: 7, nodes, crcs: vec![] }], size: Some(1), now: 1, wal: None, fence: None })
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
            run(fs, Op::CommitStripes { ino, stripes, size: Some(2 * sb), now: 1, wal: None, fence: None })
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
        assert_eq!(cm[0].1, StripeLoc { ino: f, version: 10, nodes: (0..6).collect(), tier: None, crcs: vec![] }, "clone reads the base's chunks");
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
    fn layouts_parse_and_validate() {
        let l: Layout = "16+2".parse().unwrap();
        assert_eq!(l, Layout { data: 16, parity: 2, chunk_size: 0 });
        assert_eq!("16+4/32K".parse::<Layout>().unwrap(), Layout { data: 16, parity: 4, chunk_size: 32768 });
        assert_eq!(" 8 + 3 /4096".parse::<Layout>().unwrap(), Layout { data: 8, parity: 3, chunk_size: 4096 });
        for bad in ["16", "16+", "+2", "a+b", "16+2/", "16+2/x", "16+2/5000000M"] {
            assert!(bad.parse::<Layout>().is_err(), "{bad}");
        }
        assert_eq!(Layout { data: 16, parity: 2, chunk_size: 65536 }.to_string(), "16+2");
        let ok = |d, p, cs| Layout { data: d, parity: p, chunk_size: cs }.validate().is_ok();
        assert!(ok(16, 2, 65536) && ok(16, 4, 4096) && ok(3, 2, 1 << 20) && ok(4, 2, 16384));
        assert!(ok(1, 1, 4096) && ok(2, 2, 4096) && ok(16, 1, 4096), "small-cluster layouts");
        assert!(!ok(0, 2, 4096) && !ok(17, 2, 4096) && !ok(4, 0, 4096) && !ok(16, 5, 4096));
        assert!(!ok(16, 2, 0) && !ok(16, 2, 6000) && !ok(16, 2, 2 << 20));
        let domains = |d, p| Layout { data: d, parity: p, chunk_size: 4096 }.domains_for_domain_loss();
        assert_eq!((domains(4, 2), domains(16, 2), domains(16, 4), domains(8, 2)), (3, 9, 5, 5));
    }

    #[test]
    fn create_validates_its_layout_from_the_file_layout_level() {
        let mut fs = new_fs();
        run(&mut fs, Op::SetLevel { level: LEVEL_FILE_LAYOUT - 1 }).unwrap();
        let bad = Layout { data: 40, parity: 0, chunk_size: 3 };
        let mk = |fs: &Fs, name: &str, layout| Op::Create { parent: ROOT, name: name.into(), ino: fs.next_ino(), mode: 0o644, now: 1, layout };
        // Before the level an old leader could have journaled anything: it
        // must replay exactly as before.
        let op = mk(&fs, "old", bad);
        run(&mut fs, op).unwrap();
        run(&mut fs, Op::SetLevel { level: LEVEL_FILE_LAYOUT }).unwrap();
        let op = mk(&fs, "new", bad);
        assert_eq!(run(&mut fs, op), Err(FsError::Invalid));
        let wide = Layout { data: 16, parity: 4, chunk_size: 16384 };
        let op = mk(&fs, "wide", wide);
        run(&mut fs, op).unwrap();
        assert_eq!(fs.lookup(ROOT, "wide").unwrap().layout, Some(wide));
    }

    #[test]
    fn segment_clones_need_level_4_and_pin_their_origin() {
        let mut fs = new_fs();
        run(&mut fs, Op::SetLevel { level: 3 }).unwrap();
        let f = create(&mut fs, ROOT, "base").unwrap();
        run(&mut fs, Op::SegInit { ino: f }).unwrap();
        run(&mut fs, Op::EpochStart { ino: f, nodes: (0..6).collect(), seal: None, fence: None, key_gen: None }).unwrap();
        let ckpt = MapCheckpoint { epoch: 1, first_seg: 1, nsegs: 1, bytes: 8 };
        run(&mut fs, Op::SegSnapshot { ino: f, name: "s1".into(), ckpt, size: 4096, now: 2, fence: None }).unwrap();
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

    /// A writer whose lease another holder took can't change the volume:
    /// fenced ops with an older generation are refused, unfenced ones
    /// (manager, owfsctl, old clients) still work. docs/design-fencing.md.
    #[test]
    fn lease_fence_refuses_stale_writers() {
        let mut fs = new_fs();
        let f = create(&mut fs, ROOT, "vol").unwrap();
        run(&mut fs, Op::SetAttr { ino: f, size: Some(1 << 20), mode: None, mtime_ns: None, now: 1 }).unwrap();
        let commit = |fence: Option<u64>, version: u64| Op::CommitStripes {
            ino: f,
            stripes: vec![StripeWrite { stripe: 0, version, nodes: (0..6).collect(), crcs: vec![] }],
            size: None,
            now: 2,
            wal: None,
            fence,
        };
        // Below the level: neither the op nor fenced writes exist.
        assert_eq!(run(&mut fs, Op::LeaseFence { ino: f, holder: "a".into() }), Err(FsError::NotSupported));
        assert_eq!(run(&mut fs, commit(Some(0), 2)), Err(FsError::NotSupported));
        run(&mut fs, Op::SetLevel { level: LEVEL_FENCING }).unwrap();

        run(&mut fs, Op::LeaseFence { ino: f, holder: "a".into() }).unwrap();
        assert_eq!((fs.get(f).unwrap().lease_gen, fs.get(f).unwrap().lease_holder.as_str()), (1, "a"));
        run(&mut fs, commit(Some(1), 2)).unwrap();
        // B takes over: A's in-flight commit is refused, B's goes through.
        run(&mut fs, Op::LeaseFence { ino: f, holder: "b".into() }).unwrap();
        assert_eq!(run(&mut fs, commit(Some(1), 3)), Err(FsError::Stale));
        assert_eq!(run(&mut fs, Op::WalStart { ino: f, nodes: vec![0, 1, 2], fence: Some(1) }), Err(FsError::Stale));
        run(&mut fs, commit(Some(2), 4)).unwrap();
        assert_eq!(fs.stripe_map(f).unwrap()[0].1.version, 4);
        run(&mut fs, commit(None, 5)).unwrap(); // unfenced: as before
        // The generation is replicated state.
        let back = Fs::restore(fs.snapshot());
        assert_eq!(back.get(f).unwrap().lease_gen, 2);
        assert_eq!(back.dump(), fs.dump());
        // Only files carry leases.
        assert_eq!(run(&mut fs, Op::LeaseFence { ino: ROOT, holder: "a".into() }), Err(FsError::Invalid));
        // Ops serialize with the fence only when set (unfenced entries stay
        // readable by older servers).
        assert!(!serde_json::to_string(&commit(None, 6)).unwrap().contains("fence"));
        let j = serde_json::to_string(&commit(Some(7), 6)).unwrap();
        assert_eq!(serde_json::from_str::<Op>(&j).unwrap().fence(), Some((f, 7)));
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
        // A fence raises any writer op to LEVEL_FENCING, whatever its own level.
        let es = |fence, key_gen| Op::EpochStart { ino: 9, nodes: vec![], seal: None, fence, key_gen };
        assert_eq!(es(None, None).min_level(), 3);
        assert_eq!(es(Some(1), None).min_level(), LEVEL_FENCING);
        assert_eq!(es(Some(1), Some(2)).min_level(), LEVEL_FENCING.max(LEVEL_ENCRYPTION));
        assert_eq!(Op::CommitStripes { ino: 9, stripes: vec![], size: None, now: 0, wal: None, fence: Some(1) }.min_level(), LEVEL_FENCING);
    }

    #[test]
    fn snapshot_restore_is_exact() {
        let mut fs = new_fs();
        let d = mkdir(&mut fs, ROOT, "d").unwrap();
        let f = create(&mut fs, d, "f").unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 1), w(1, 2)], size: Some(600_000), now: 1, wal: None, fence: None }).unwrap();
        run(&mut fs, Op::Snapshot { ino: f, name: "s".into(), now: 2 }).unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 3)], size: None, now: 3, wal: None, fence: None }).unwrap();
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
        run(&mut fs, Op::WalStart { ino: f, nodes: vec![0, 1, 2], fence: None }).unwrap();
        assert_eq!(fs.get(f).unwrap().wal, Some(Wal { epoch: 1, nodes: vec![0, 1, 2], applied: 0 }));
        let commit = |fs: &mut Fs, wal| run(fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 9)], size: Some(10), now: 1, wal, fence: None });
        commit(&mut fs, Some((1, 5))).unwrap();
        assert_eq!(fs.get(f).unwrap().wal.as_ref().unwrap().applied, 5);
        commit(&mut fs, Some((1, 3))).unwrap(); // never goes backwards
        commit(&mut fs, Some((7, 99))).unwrap(); // other epoch: ignored
        assert_eq!(fs.get(f).unwrap().wal.as_ref().unwrap().applied, 5);
        run(&mut fs, Op::WalStart { ino: f, nodes: vec![3, 4, 5], fence: None }).unwrap();
        assert_eq!(fs.get(f).unwrap().wal, Some(Wal { epoch: 2, nodes: vec![3, 4, 5], applied: 0 }));
        assert_eq!(run(&mut fs, Op::WalStart { ino: f, nodes: vec![77], fence: None }), Err(FsError::Invalid));
        assert_eq!(fs.wals().len(), 1);
    }

    fn target() -> TierTarget {
        TierTarget { endpoint: "http://127.0.0.1:9000".into(), bucket: "b".into(), region: String::new(), prefix: "c1/".into(), virtual_host: false }
    }
    fn tref(key: &str) -> TierRef {
        TierRef { target: "s3".into(), key: key.into(), off: 0, len: 4096, crc: 7 }
    }

    #[test]
    fn tiering_targets_and_policies() {
        let mut fs = new_fs();
        let f = create(&mut fs, ROOT, "v").unwrap();
        let set = |name: &str, t: Option<TierTarget>| Op::TierTargetSet { name: name.into(), target: t };
        assert_eq!(run(&mut fs, set("s3", Some(target()))), Err(FsError::NotSupported), "needs LEVEL_TIERING");
        run(&mut fs, Op::SetLevel { level: LEVEL_TIERING }).unwrap();
        assert_eq!(run(&mut fs, set("bad/name", Some(target()))), Err(FsError::Invalid));
        assert_eq!(run(&mut fs, set("s3", Some(TierTarget { endpoint: "ftp://x".into(), ..target() }))), Err(FsError::Invalid));
        assert_eq!(run(&mut fs, set("s3", Some(TierTarget { prefix: "/abs/".into(), ..target() }))), Err(FsError::Invalid));
        assert_eq!(run(&mut fs, set("s3", None)), Err(FsError::NotFound));
        let pol = |t: &str, c, r| Op::TierPolicySet { ino: f, policy: Some(TierPolicy { target: t.into(), copy_after_secs: c, release_after_secs: r }) };
        assert_eq!(run(&mut fs, pol("s3", 10, 20)), Err(FsError::NotFound), "unknown target");
        run(&mut fs, set("s3", Some(target()))).unwrap();
        assert_eq!(run(&mut fs, pol("s3", 10, 5)), Err(FsError::Invalid), "release before copy");
        run(&mut fs, pol("s3", 10, 0)).unwrap();
        assert_eq!(fs.get(f).unwrap().tier.as_ref().unwrap().copy_after_secs, 10);
        assert_eq!(run(&mut fs, set("s3", None)), Err(FsError::Busy), "a policy uses it");
        run(&mut fs, Op::TierPolicySet { ino: f, policy: None }).unwrap();
        run(&mut fs, set("s3", None)).unwrap();
        assert!(fs.tier_targets().is_empty());
    }

    /// Stripe versions: copy (conditional on the old key), release
    /// (conditional on nodes), rehydrate; refs survive snapshots and clones,
    /// and Raft snapshots.
    #[test]
    fn tiering_stripes() {
        let mut fs = new_fs();
        run(&mut fs, Op::SetLevel { level: LEVEL_TIERING }).unwrap();
        run(&mut fs, Op::TierTargetSet { name: "s3".into(), target: Some(target()) }).unwrap();
        let f = create(&mut fs, ROOT, "v").unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 10), w(1, 11)], size: Some(2 * 4 * 65536), now: 1, wal: None, fence: None }).unwrap();
        let u0 = TierUnit::Stripe { ino: f, stripe: 0, version: 10 };
        let u1 = TierUnit::Stripe { ino: f, stripe: 1, version: 11 };
        let copied = |units: Vec<(TierUnit, TierRef)>, old: Option<&str>| Op::TierCopied { units, old: old.map(String::from) };
        assert_eq!(run(&mut fs, copied(vec![], None)), Err(FsError::Invalid), "empty");
        assert_eq!(run(&mut fs, copied(vec![(u0.clone(), tref("k")), (u0.clone(), tref("k"))], None)), Err(FsError::Invalid), "duplicate");
        let gone = TierUnit::Stripe { ino: f, stripe: 0, version: 99 };
        assert_eq!(run(&mut fs, copied(vec![(gone, tref("k"))], None)), Err(FsError::Stale), "no such version");
        run(&mut fs, copied(vec![(u0.clone(), tref("g0")), (u1.clone(), tref("g0"))], None)).unwrap();
        assert_eq!(run(&mut fs, copied(vec![(u0.clone(), tref("g1"))], None)), Err(FsError::Stale), "already copied");
        assert_eq!(run(&mut fs, copied(vec![(u0.clone(), tref("g1"))], Some("zz"))), Err(FsError::Stale), "wrong old key");
        assert_eq!(fs.stripe_map(f).unwrap()[0].1.tier, Some(tref("g0")));

        // Release: nodes must match; then the map shows no nodes but the ref.
        let all: Vec<u32> = (0..6).collect();
        assert_eq!(run(&mut fs, Op::TierRelease { units: vec![(u0.clone(), vec![1, 2, 3, 4, 5, 0])] }), Err(FsError::Stale));
        run(&mut fs, Op::TierRelease { units: vec![(u0.clone(), all.clone())] }).unwrap();
        let loc = fs.stripe_map(f).unwrap()[0].1.clone();
        assert!(loc.nodes.is_empty());
        assert_eq!(loc.tier, Some(tref("g0")));
        assert_eq!(run(&mut fs, Op::TierRelease { units: vec![(u0.clone(), all.clone())] }), Err(FsError::Stale), "already released");

        // Compaction: move to a new object, conditional on the old key.
        run(&mut fs, copied(vec![(u0.clone(), tref("g1"))], Some("g0"))).unwrap();

        // A snapshot and a clone share the released version.
        run(&mut fs, Op::Snapshot { ino: f, name: "s".into(), now: 2 }).unwrap();
        let c = fs.next_ino();
        run(&mut fs, Op::Clone { src: f, snapshot: "s".into(), parent: ROOT, name: "c".into(), ino: c, mode: 0o600, now: 3 }).unwrap();
        assert_eq!(fs.stripe_map(c).unwrap()[0].1.tier, Some(tref("g1")));

        // Raft snapshot round trip keeps refs and targets.
        let back = Fs::restore(serde_json::from_str(&serde_json::to_string(&fs.snapshot()).unwrap()).unwrap());
        assert_eq!(back.snapshot(), fs.snapshot());
        assert_eq!(back.stripe_map(c).unwrap()[0].1.tier, Some(tref("g1")));

        // The mover's view: f owns the stripes.
        let view = fs.tier_view();
        assert_eq!(view.stripes.len(), 2);
        assert_eq!(view.targets.len(), 1);

        // Rehydrate: only while released; nodes must be valid.
        assert_eq!(run(&mut fs, Op::TierRehydrate { units: vec![(u1.clone(), all.clone())] }), Err(FsError::Stale), "not released");
        assert_eq!(run(&mut fs, Op::TierRehydrate { units: vec![(u0.clone(), vec![0, 1, 2])] }), Err(FsError::Invalid), "wrong width");
        run(&mut fs, Op::TierRehydrate { units: vec![(u0.clone(), all.clone())] }).unwrap();
        assert_eq!(fs.stripe_map(f).unwrap()[0].1.nodes, all);
        assert_eq!(run(&mut fs, Op::TierTargetSet { name: "s3".into(), target: None }), Err(FsError::Busy), "refs use it");
    }

    #[test]
    fn tiering_epochs() {
        let mut fs = new_fs();
        run(&mut fs, Op::SetLevel { level: LEVEL_TIERING }).unwrap();
        run(&mut fs, Op::TierTargetSet { name: "s3".into(), target: Some(target()) }).unwrap();
        let f = create(&mut fs, ROOT, "v").unwrap();
        run(&mut fs, Op::SegInit { ino: f }).unwrap();
        let nodes: Vec<u32> = (0..6).collect();
        run(&mut fs, Op::EpochStart { ino: f, nodes: nodes.clone(), seal: None, fence: None, key_gen: None }).unwrap();
        let e1 = TierUnit::Epoch { ino: f, epoch: 1 };
        let copied = |u: &TierUnit| Op::TierCopied { units: vec![(u.clone(), tref("e1"))], old: None };
        assert_eq!(run(&mut fs, copied(&e1)), Err(FsError::Busy), "unsealed, newest");
        run(&mut fs, Op::EpochStart { ino: f, nodes: nodes.clone(), seal: Some((1, 9)), fence: None, key_gen: None }).unwrap();
        run(&mut fs, copied(&e1)).unwrap();
        assert_eq!(run(&mut fs, copied(&TierUnit::Epoch { ino: f, epoch: 2 })), Err(FsError::Busy), "newest");
        assert_eq!(run(&mut fs, copied(&TierUnit::Epoch { ino: f, epoch: 7 })), Err(FsError::Stale), "no such epoch");
        run(&mut fs, Op::TierRelease { units: vec![(e1.clone(), nodes.clone())] }).unwrap();
        let seg = fs.get(f).unwrap().seg.clone().unwrap();
        assert_eq!(seg.nodes(1), Some(&[][..]));
        assert_eq!(seg.tier(1), Some(&tref("e1")));
        assert_eq!(fs.tier_view().volumes.len(), 1);
        // Freeing the epoch drops its ref.
        run(&mut fs, Op::EpochStart { ino: f, nodes: nodes.clone(), seal: Some((2, 3)), fence: None, key_gen: None }).unwrap();
        run(&mut fs, Op::EpochFree { ino: f, epoch: 1 }).unwrap();
        assert!(fs.get(f).unwrap().seg.as_ref().unwrap().tiered.is_empty());
    }

    #[test]
    fn ops_roundtrip_through_json() {
        let op = Op::Create { parent: 1, name: "x".into(), ino: 9, mode: 0o600, now: 5, layout: L };
        let s = serde_json::to_string(&op).unwrap();
        assert_eq!(serde_json::from_str::<Op>(&s).unwrap(), op);
    }

    fn crypt(gens: &[u8]) -> VolCrypt {
        VolCrypt {
            fmt: 1,
            cipher: "aes-256-xts".into(),
            keys: gens.iter().map(|&g| VolKey { gen: g, provider: "file".into(), kek: "k1".into(), wrapped: format!("w{g}") }).collect(),
        }
    }

    #[test]
    fn drain_and_remove_nodes() {
        let mut fs = new_fs();
        run(&mut fs, Op::AddNode { id: 6, url: "http://n6".into() }).unwrap();
        let f = create(&mut fs, ROOT, "vol").unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 1)], size: Some(1), now: 1, wal: None, fence: None }).unwrap();
        let drain = |id, keep| Op::SetNodeDrain { id, drain: true, keep };
        assert_eq!(run(&mut fs, drain(6, 6)), Err(FsError::NotSupported), "needs LEVEL_DRAIN");
        run(&mut fs, Op::SetLevel { level: LEVEL_DRAIN }).unwrap();

        // Protection: 6 nodes must stay placeable for a 4+2 layout.
        run(&mut fs, drain(6, 6)).unwrap();
        assert!(fs.nodes().iter().any(|n| n.id == 6 && n.draining && !n.placeable()));
        assert_eq!(run(&mut fs, drain(5, 6)), Err(FsError::Busy), "would leave 5 placeable nodes");
        assert_eq!(run(&mut fs, drain(99, 1)), Err(FsError::NotFound));

        // Unreferenced and draining: removable; its id is never reused.
        assert_eq!(run(&mut fs, Op::RemoveNode { id: 0 }), Err(FsError::Busy), "not draining");
        run(&mut fs, Op::RemoveNode { id: 6 }).unwrap();
        assert_eq!(fs.next_node_id(), 7);
        let restored = Fs::restore(fs.snapshot());
        assert_eq!(restored.next_node_id(), 7, "id floor survives snapshots");
        run(&mut fs, Op::AddNode { id: 7, url: "http://n7".into() }).unwrap();

        // Referenced by a stripe and a write-ahead log: not removable until moved.
        run(&mut fs, Op::WalStart { ino: f, nodes: vec![0, 1, 2], fence: None }).unwrap();
        run(&mut fs, drain(0, 6)).unwrap();
        let refs = fs.node_refs();
        assert_eq!(refs[&0], NodeRefs { stripe_shards: 1, epoch_shards: 0, wals: 1 });
        assert_eq!(run(&mut fs, Op::RemoveNode { id: 0 }), Err(FsError::Busy));
        run(&mut fs, Op::UpdatePlacement { ino: f, stripe: 0, version: 1, nodes: vec![7, 1, 2, 3, 4, 5] }).unwrap();
        assert_eq!(run(&mut fs, Op::RemoveNode { id: 0 }), Err(FsError::Busy), "WAL still there");
        let mv = |old: Vec<u32>, nodes: Vec<u32>| Op::UpdateWalPlacement { ino: f, epoch: 1, old, nodes };
        assert_eq!(run(&mut fs, mv(vec![0, 1, 3], vec![7, 1, 3])), Err(FsError::Stale));
        assert_eq!(run(&mut fs, mv(vec![0, 1, 2], vec![1, 1, 2])), Err(FsError::Invalid));
        assert_eq!(run(&mut fs, mv(vec![0, 1, 2], vec![9, 1, 2])), Err(FsError::Invalid));
        run(&mut fs, mv(vec![0, 1, 2], vec![7, 1, 2])).unwrap();
        assert_eq!(fs.get(f).unwrap().wal.as_ref().unwrap().nodes, vec![7, 1, 2]);
        run(&mut fs, Op::RemoveNode { id: 0 }).unwrap();
        assert!(fs.nodes().iter().all(|n| n.id != 0));
        assert_eq!(fs.next_node_id(), 8);

        // Undrain; an Out node is removable too once nothing references it.
        run(&mut fs, Op::SetNodeState { id: 3, state: NodeState::Out }).unwrap();
        assert_eq!(run(&mut fs, Op::RemoveNode { id: 3 }), Err(FsError::Busy), "stripe shard still there");
    }

    #[test]
    fn drain_fields_keep_old_encodings() {
        // Nothing drained or removed: snapshots encode exactly as before.
        let fs = new_fs();
        let json = serde_json::to_string(&fs.snapshot()).unwrap();
        assert!(!json.contains("draining") && !json.contains("node_floor"), "{json}");
        let old = r#"{"id":3,"url":"http://x","state":"up"}"#;
        let n: NodeInfo = serde_json::from_str(old).unwrap();
        assert!(!n.draining && n.placeable());
    }

    #[test]
    fn fsck_finds_nothing_in_a_consistent_namespace_and_flags_damage() {
        let mut fs = new_fs();
        let d = mkdir(&mut fs, ROOT, "vms").unwrap();
        let sub = mkdir(&mut fs, d, "old").unwrap();
        let f = create(&mut fs, d, "disk").unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 1), w(1, 1)], size: Some(L.data as u64 * 65536 * 2), now: 1, wal: None, fence: None }).unwrap();
        run(&mut fs, Op::Snapshot { ino: f, name: "s1".into(), now: 2 }).unwrap();
        run(&mut fs, Op::CommitStripes { ino: f, stripes: vec![w(0, 2)], size: None, now: 3, wal: None, fence: None }).unwrap();
        let c = fs.next_ino();
        run(&mut fs, Op::Clone { src: f, snapshot: "s1".into(), parent: sub, name: "c".into(), ino: c, mode: 0o600, now: 4 }).unwrap();
        run(&mut fs, Op::WalStart { ino: f, nodes: vec![0, 1, 2], fence: None }).unwrap();
        assert_eq!(fs.fsck(), vec![], "consistent");
        assert_eq!(fs.path_of(c), "/vms/old/c");
        let users = fs.stripe_users();
        assert_eq!(users[&(f, 1, 1)].len(), 3, "snapshot, live file and clone share stripe 1: {:?}", users[&(f, 1, 1)]);
        assert_eq!(Fs::restore(fs.snapshot()).fsck(), vec![]);

        // Damage the tables directly.
        fs.chunks.get_mut(&(f, 0, 2)).unwrap().refs += 1;
        fs.dirs.get_mut(&d).unwrap().insert("ghost".into(), 999);
        fs.chunks.get_mut(&(f, 1, 1)).unwrap().nodes[0] = 77;
        let kinds: Vec<String> = fs.fsck().into_iter().map(|p| p.kind).collect();
        for k in ["refcount", "dangling-entry", "placement"] {
            assert!(kinds.iter().any(|x| x == k), "{k} not found in {kinds:?}");
        }
    }
    // ------------------------------------------------------- tenancy

    /// Apply like the service does: resolve ALLOCATE ids, check, apply.
    fn exec(fs: &mut Fs, op: Op) -> FsResult<Op> {
        let op = fs.resolve_ids(op);
        fs.check(&op)?;
        fs.apply(&op);
        Ok(op)
    }
    #[test]
    fn filesystem_layouts_need_the_file_layout_level() {
        let mut fs = tenancy_fs();
        assert!(LEVEL_TENANCY < LEVEL_FILE_LAYOUT, "test assumes tenancy comes first");
        let t = new_tenant(&mut fs, "t", Quota::default());
        let wide = Layout { data: 16, parity: 2, chunk_size: 16384 };
        let create = |layout| Op::FsCreate { id: ALLOCATE_ID, tenant: t, name: "w".into(), layout, volume_layout: VolumeLayout::Stripes, quota: Quota::default(), now: 1 };
        assert_eq!(exec(&mut fs, create(Some(wide))).err(), Some(FsError::NotSupported));
        let id = new_filesystem(&mut fs, t, "plain", Quota::default()).unwrap();
        let update = |layout| Op::FsUpdate { id, name: None, layout, clear_layout: false, volume_layout: None, quota: None };
        assert_eq!(exec(&mut fs, update(Some(wide))).err(), Some(FsError::NotSupported));
        run(&mut fs, Op::SetLevel { level: LEVEL_FILE_LAYOUT }).unwrap();
        exec(&mut fs, create(Some(wide))).unwrap();
        exec(&mut fs, update(Some(wide))).unwrap();
        assert_eq!(fs.tenancy().filesystem(id).unwrap().layout, Some(wide));
        // Limits are the file limits.
        let bad = Layout { data: 40, parity: 1, chunk_size: 4096 };
        assert_eq!(exec(&mut fs, update(Some(bad))).err(), Some(FsError::Invalid));
    }

    fn tenancy_fs() -> Fs {
        let mut fs = new_fs();
        run(&mut fs, Op::SetLevel { level: LEVEL_TENANCY }).unwrap();
        fs
    }
    fn new_tenant(fs: &mut Fs, name: &str, quota: Quota) -> u32 {
        match exec(fs, Op::TenantCreate { id: ALLOCATE_ID, name: name.into(), quota, now: 1 }).unwrap() {
            Op::TenantCreate { id, .. } => id,
            _ => unreachable!(),
        }
    }
    fn new_filesystem(fs: &mut Fs, tenant: u32, name: &str, quota: Quota) -> FsResult<u32> {
        let op = Op::FsCreate { id: ALLOCATE_ID, tenant, name: name.into(), layout: None, volume_layout: VolumeLayout::Stripes, quota, now: 1 };
        match exec(fs, op)? {
            Op::FsCreate { id, .. } => Ok(id),
            _ => unreachable!(),
        }
    }
    fn mk(fs: &mut Fs, parent: u64, name: &str, dir: bool) -> FsResult<u64> {
        let op = if dir {
            Op::Mkdir { parent, name: name.into(), ino: ALLOCATE, mode: 0o755, now: 1 }
        } else {
            Op::Create { parent, name: name.into(), ino: ALLOCATE, mode: 0o644, now: 1, layout: L }
        };
        match exec(fs, op)? {
            Op::Mkdir { ino, .. } | Op::Create { ino, .. } => Ok(ino),
            _ => unreachable!(),
        }
    }
    fn size(fs: &mut Fs, ino: u64, size: u64) -> FsResult<Op> {
        exec(fs, Op::SetAttr { ino, size: Some(size), mode: None, mtime_ns: None, now: 2 })
    }

    fn mknode(fs: &mut Fs, parent: u64, name: &str, kind: Kind, target: Option<&str>) -> u64 {
        let op = Op::MkNode {
            parent,
            name: name.into(),
            ino: ALLOCATE,
            kind,
            mode: 0o644,
            umask: 0,
            uid: 0,
            gid: 0,
            rdev: if kind == Kind::CharDev { 0x0103 } else { 0 },
            target: target.map(String::from),
            crypt: None,
            now: 1,
            layout: None,
        };
        match exec(fs, op).unwrap() {
            Op::MkNode { ino, .. } => ino,
            _ => unreachable!(),
        }
    }

    #[test]
    fn volume_keys_rules() {
        let mut fs = new_fs();
        let f = create(&mut fs, ROOT, "v").unwrap();
        let set = |fs: &mut Fs, expect: &[u8], gens: &[u8]| run(fs, Op::SetVolumeKeys { ino: f, expect: expect.to_vec(), crypt: crypt(gens) });
        // Needs the level.
        assert_eq!(set(&mut fs, &[], &[1]), Err(FsError::NotSupported));
        run(&mut fs, Op::SetLevel { level: LEVEL_ENCRYPTION }).unwrap();
        // Bad key sets.
        assert_eq!(set(&mut fs, &[], &[]), Err(FsError::Invalid));
        assert_eq!(set(&mut fs, &[], &[0]), Err(FsError::Invalid));
        assert_eq!(set(&mut fs, &[], &[2, 1]), Err(FsError::Invalid));
        set(&mut fs, &[], &[1]).unwrap();
        assert_eq!(fs.get(f).unwrap().crypt.as_ref().unwrap().gens(), vec![1]);
        // Conditional on the generations it has now.
        assert_eq!(set(&mut fs, &[], &[1, 2]), Err(FsError::Stale));
        // Commits must name a live generation in the version's low byte.
        let commit = |fs: &mut Fs, v: u64| run(fs, Op::CommitStripes { ino: f, stripes: vec![w(0, v)], size: Some(10), now: 2, wal: None, fence: None });
        assert_eq!(commit(&mut fs, 0x1200 | 2), Err(FsError::Stale));
        commit(&mut fs, 0x1200 | 1).unwrap();
        // Add generation 2 (rekey); gen 1 can't be dropped while used.
        set(&mut fs, &[1], &[1, 2]).unwrap();
        commit(&mut fs, 0x3400 | 2).unwrap(); // stripe 0 now gen 2, old version freed
        run(&mut fs, Op::Snapshot { ino: f, name: "s".into(), now: 3 }).unwrap();
        assert_eq!(set(&mut fs, &[1, 2], &[2]), Ok(vec![]), "gen 1 unused: may go");
        assert_eq!(set(&mut fs, &[2], &[]), Err(FsError::Invalid));
        set(&mut fs, &[2], &[2, 3]).unwrap();
        commit(&mut fs, 0x5600 | 3).unwrap();
        assert_eq!(set(&mut fs, &[2, 3], &[3]), Err(FsError::Busy), "the snapshot still uses gen 2");
        // Clones share the origin's keys.
        let c = fs.next_ino();
        run(&mut fs, Op::Clone { src: f, snapshot: "s".into(), parent: ROOT, name: "c".into(), ino: c, mode: 0o600, now: 4 }).unwrap();
        assert_eq!(fs.get(c).unwrap().crypt, fs.get(f).unwrap().crypt);
        // A file holding plaintext can't become encrypted.
        let p = create(&mut fs, ROOT, "plain").unwrap();
        run(&mut fs, Op::CommitStripes { ino: p, stripes: vec![w(0, 7)], size: Some(10), now: 2, wal: None, fence: None }).unwrap();
        assert_eq!(run(&mut fs, Op::SetVolumeKeys { ino: p, expect: vec![], crypt: crypt(&[1]) }), Err(FsError::Invalid));
        // Survives snapshot/restore (the journal).
        let back = Fs::restore(serde_json::from_str(&serde_json::to_string(&fs.snapshot()).unwrap()).unwrap());
        assert_eq!(back.get(f).unwrap().crypt, fs.get(f).unwrap().crypt);
    }

    #[test]
    fn segment_epochs_carry_key_generations() {
        let mut fs = new_fs();
        run(&mut fs, Op::SetLevel { level: LEVEL_ENCRYPTION }).unwrap();
        let nodes: Vec<u32> = (0..6).collect();
        let start = |fs: &mut Fs, ino: u64, seal: Option<(u64, u64)>, key_gen: Option<u8>| {
            run(fs, Op::EpochStart { ino, nodes: nodes.clone(), seal, fence: None, key_gen })
        };
        let set = |fs: &mut Fs, ino: u64, expect: &[u8], gens: &[u8]| run(fs, Op::SetVolumeKeys { ino, expect: expect.to_vec(), crypt: crypt(gens) });
        // An empty segment volume can be encrypted.
        let f = create(&mut fs, ROOT, "seg").unwrap();
        run(&mut fs, Op::SegInit { ino: f }).unwrap();
        set(&mut fs, f, &[], &[1]).unwrap();
        // Its epochs must name a live generation; a plaintext volume's never do.
        assert_eq!(start(&mut fs, f, None, None), Err(FsError::Invalid));
        assert_eq!(start(&mut fs, f, None, Some(2)), Err(FsError::Stale));
        start(&mut fs, f, None, Some(1)).unwrap();
        let p = create(&mut fs, ROOT, "clear").unwrap();
        run(&mut fs, Op::SegInit { ino: p }).unwrap();
        assert_eq!(start(&mut fs, p, None, Some(1)), Err(FsError::Invalid));
        start(&mut fs, p, None, None).unwrap();
        // ...and a plaintext volume with an epoch can't become encrypted.
        assert_eq!(set(&mut fs, p, &[], &[1]), Err(FsError::Invalid));
        // Rekey: epoch 2 uses gen 2; gen 1 stays while epoch 1 is live.
        set(&mut fs, f, &[1], &[1, 2]).unwrap();
        start(&mut fs, f, Some((1, 3)), Some(2)).unwrap();
        let log = fs.get(f).unwrap().seg.clone().unwrap();
        assert_eq!((log.key_gen(1), log.key_gen(2)), (Some(1), Some(2)));
        assert_eq!(set(&mut fs, f, &[1, 2], &[2]), Err(FsError::Busy));
        // The cleaner frees epoch 1: now gen 1 may go.
        run(&mut fs, Op::EpochFree { ino: f, epoch: 1 }).unwrap();
        assert_eq!(fs.get(f).unwrap().seg.as_ref().unwrap().key_gen(1), None);
        set(&mut fs, f, &[1, 2], &[2]).unwrap();
        assert_eq!(start(&mut fs, f, Some((2, 1)), Some(1)), Err(FsError::Stale), "dropped generation");
        // Needs the level (a keyed epoch start is a level-10 op).
        assert_eq!(Op::EpochStart { ino: f, nodes: nodes.clone(), seal: None, fence: None, key_gen: Some(2) }.min_level(), LEVEL_ENCRYPTION);
        // Survives snapshot/restore.
        let back = Fs::restore(serde_json::from_str(&serde_json::to_string(&fs.snapshot()).unwrap()).unwrap());
        assert_eq!(back.get(f).unwrap().seg.as_ref().unwrap().epoch_keys, vec![(2, 2)]);
    }

    #[test]
    fn fsck_knows_special_files_orphans_and_filesystems() {
        let mut fs = tenancy_fs();
        let link = mknode(&mut fs, ROOT, "link", Kind::Symlink, Some("/somewhere/else"));
        mknode(&mut fs, ROOT, "fifo", Kind::Fifo, None);
        mknode(&mut fs, ROOT, "null", Kind::CharDev, None);
        let f = mk(&mut fs, ROOT, "open-file", false).unwrap();
        size(&mut fs, f, 12345).unwrap();
        run(&mut fs, Op::Orphan { parent: ROOT, name: "open-file".into(), now: 5 }).unwrap();
        let t = new_tenant(&mut fs, "acme", Quota::default());
        let a = new_filesystem(&mut fs, t, "vms", Quota::default()).unwrap();
        let d = mk(&mut fs, fs_root(a), "dir", true).unwrap();
        let g = mk(&mut fs, d, "disk", false).unwrap();
        size(&mut fs, g, 1 << 20).unwrap();

        let found: Vec<Problem> = fs.fsck();
        let kinds: Vec<&str> = found.iter().map(|p| p.kind.as_str()).collect();
        assert_eq!(kinds, vec!["orphan-inode"], "only the orphan is noted: {found:?}");
        assert_eq!(fs.path_of(g), "vms:/dir/disk");
        assert_eq!(fs.path_of(fs_root(a)), "vms:/");
        assert_eq!(Fs::restore(fs.snapshot()).fsck(), found, "same after a snapshot round trip");

        // Reaped: nothing left to note (usage included: the kept counters
        // match a recount through MkNode, Orphan and Reap).
        run(&mut fs, Op::Reap { ino: f }).unwrap();
        assert_eq!(fs.fsck(), vec![]);

        // A filesystem whose default layout is wider than any file yet:
        // draining must keep enough nodes for it too.
        assert_eq!(fs.widest_layout(), 6);
        let wide = Layout { data: 8, parity: 3, chunk_size: 65536 };
        run(&mut fs, Op::SetLevel { level: LEVEL_FILE_LAYOUT }).unwrap();
        exec(&mut fs, Op::FsCreate { id: ALLOCATE_ID, tenant: t, name: "wide".into(), layout: Some(wide), volume_layout: VolumeLayout::Stripes, quota: Quota::default(), now: 1 }).unwrap();
        assert_eq!(fs.widest_layout(), 11);

        // Damage: a symlink without a target, a FIFO with data, a counter
        // behind its inodes, drifted usage, a filesystem without a root.
        fs.inodes.get_mut(&link).unwrap().posix.target = None;
        let fifo = fs.lookup(ROOT, "fifo").unwrap().ino;
        fs.maps.insert(fifo, BTreeMap::from([(0, (g, 1))]));
        fs.fs_next.insert(a, 2);
        fs.tenancy.usage.entry(a).or_default().bytes += 7;
        let ghost = new_filesystem(&mut fs, t, "ghost", Quota::default()).unwrap();
        fs.inodes.remove(&fs_root(ghost));
        fs.dirs.remove(&fs_root(ghost));
        let kinds: Vec<String> = fs.fsck().into_iter().map(|p| format!("{}: {}", p.kind, p.detail)).collect();
        for want in ["kind: symlink /link has no target", "kind: Fifo /fifo has file data", "ids: inode", "usage: filesystem", "tenancy: filesystem"] {
            assert!(kinds.iter().any(|k| k.starts_with(want)), "{want:?} not in {kinds:#?}");
        }
    }

    #[test]
    fn tenancy_ops_need_the_level() {
        let mut fs = new_fs();
        let op = Op::TenantCreate { id: ALLOCATE_ID, name: "acme".into(), quota: Quota::default(), now: 1 };
        assert_eq!(exec(&mut fs, op.clone()), Err(FsError::NotSupported));
        run(&mut fs, Op::SetLevel { level: LEVEL_TENANCY }).unwrap();
        assert!(exec(&mut fs, op).is_ok());
    }

    #[test]
    fn filesystems_have_separate_namespaces() {
        let mut fs = tenancy_fs();
        let t = new_tenant(&mut fs, "acme", Quota::default());
        let a = new_filesystem(&mut fs, t, "vms", Quota::default()).unwrap();
        assert_eq!(a, 1);
        assert_eq!(new_filesystem(&mut fs, t, "vms", Quota::default()), Err(FsError::Exists));
        let b = new_filesystem(&mut fs, tenancy::DEFAULT_TENANT, "vms", Quota::default()).unwrap();
        let (ra, rb) = (fs_root(a), fs_root(b));
        assert_eq!(fs.get(ra).unwrap().kind, Kind::Dir);
        // Inodes are numbered inside their filesystem.
        let d = mk(&mut fs, ra, "dir", true).unwrap();
        let f = mk(&mut fs, d, "f", false).unwrap();
        assert_eq!((fs_of(d), fs_of(f)), (a, a));
        assert_eq!(f, ra + 2);
        let g = mk(&mut fs, rb, "f", false).unwrap();
        assert_eq!(g, rb + 1);
        let h = mk(&mut fs, ROOT, "f", false).unwrap();
        assert_eq!(fs_of(h), 0);
        assert!(h < 1 << 40);
        // Same name in each root, different files; roots aren't in any dir.
        assert!(fs.readdir(ROOT).unwrap().iter().all(|e| e.name == "f"));
        // Nothing crosses filesystems.
        assert_eq!(rename(&mut fs, rb, "f", ra, "g"), Err(FsError::CrossDevice));
        assert_eq!(rename(&mut fs, ROOT, "f", d, "g"), Err(FsError::CrossDevice));
        run(&mut fs, Op::Snapshot { ino: f, name: "s".into(), now: 3 }).unwrap();
        let clone = |parent| Op::Clone { src: f, snapshot: "s".into(), parent, name: "c".into(), ino: ALLOCATE, mode: 0o600, now: 4 };
        assert_eq!(exec(&mut fs, clone(rb)), Err(FsError::CrossDevice));
        assert!(exec(&mut fs, clone(ra)).is_ok());
        // A forged inode number from another filesystem is refused.
        let forged = Op::Create { parent: ra, name: "x".into(), ino: rb + 50, mode: 0o644, now: 1, layout: L };
        assert_eq!(run(&mut fs, forged), Err(FsError::Invalid));
        // Renames inside a non-default filesystem still detect cycles.
        let sub = mk(&mut fs, d, "sub", true).unwrap();
        assert_eq!(rename(&mut fs, ra, "dir", sub, "x"), Err(FsError::Invalid));
        rename(&mut fs, d, "f", ra, "f2").unwrap();
        // Deleting needs an empty root; ids aren't reused.
        assert_eq!(exec(&mut fs, Op::FsDelete { id: b }), Err(FsError::NotEmpty));
        run(&mut fs, Op::Unlink { parent: rb, name: "f".into(), now: 5 }).unwrap();
        exec(&mut fs, Op::FsDelete { id: b }).unwrap();
        assert_eq!(fs.get(rb), Err(FsError::NotFound));
        assert_eq!(exec(&mut fs, Op::FsDelete { id: 0 }), Err(FsError::Invalid));
        let c = new_filesystem(&mut fs, t, "next", Quota::default()).unwrap();
        assert!(c > b);
        // Tenant with filesystems can't go; without, it takes its credentials.
        assert_eq!(exec(&mut fs, Op::TenantDelete { id: t }), Err(FsError::NotEmpty));
        let hash = "ab".repeat(32);
        exec(&mut fs, Op::CredCreate { id: ALLOCATE_ID, tenant: t, name: "ci".into(), role: Role::User, hash, now: 1 }).unwrap();
        assert_eq!(fs.tenancy().credentials().len(), 1);
        for (id, root) in [(a, ra), (c, fs_root(c))] {
            for e in fs.readdir(root).unwrap() {
                if e.kind == Kind::Dir {
                    for e2 in fs.readdir(e.ino).unwrap() {
                        let k = if e2.kind == Kind::Dir { "rmdir" } else { "unlink" };
                        let op = if k == "rmdir" { Op::Rmdir { parent: e.ino, name: e2.name, now: 6 } } else { Op::Unlink { parent: e.ino, name: e2.name, now: 6 } };
                        run(&mut fs, op).unwrap();
                    }
                    run(&mut fs, Op::Rmdir { parent: root, name: e.name, now: 6 }).unwrap();
                } else {
                    run(&mut fs, Op::Unlink { parent: root, name: e.name, now: 6 }).unwrap();
                }
            }
            exec(&mut fs, Op::FsDelete { id }).unwrap();
        }
        exec(&mut fs, Op::TenantDelete { id: t }).unwrap();
        assert!(fs.tenancy().credentials().is_empty());
        assert_eq!(fs.tenancy().fs_usage(a), Usage::default());
    }

    #[test]
    fn quotas_are_enforced_on_allocation() {
        let mut fs = tenancy_fs();
        let t = new_tenant(&mut fs, "acme", Quota { bytes: Some(1000), inodes: None });
        let a = new_filesystem(&mut fs, t, "a", Quota { bytes: None, inodes: Some(3) }).unwrap();
        let b = new_filesystem(&mut fs, t, "b", Quota::default()).unwrap();
        let (ra, rb) = (fs_root(a), fs_root(b));
        // Root counts as an inode: two more fit in a.
        let f = mk(&mut fs, ra, "f", false).unwrap();
        mk(&mut fs, ra, "d", true).unwrap();
        assert_eq!(mk(&mut fs, ra, "g", false), Err(FsError::QuotaExceeded));
        assert_eq!(fs.tenancy().fs_usage(a), Usage { bytes: 0, inodes: 3 });
        // Bytes: the tenant's 1000 are shared by both filesystems.
        size(&mut fs, f, 600).unwrap();
        let g = mk(&mut fs, rb, "g", false).unwrap();
        assert_eq!(size(&mut fs, g, 401), Err(FsError::QuotaExceeded));
        size(&mut fs, g, 400).unwrap();
        assert_eq!(fs.tenancy().tenant_usage(t), Usage { bytes: 1000, inodes: 5 });
        // Writes that grow the file are refused too; shrinking always works.
        let grow = Op::CommitStripes { ino: g, stripes: vec![], size: Some(500), now: 3, wal: None, fence: None };
        assert_eq!(run(&mut fs, grow), Err(FsError::QuotaExceeded));
        size(&mut fs, f, 100).unwrap();
        size(&mut fs, g, 900).unwrap();
        // Lowering a quota below usage blocks growth, not existing data.
        exec(&mut fs, Op::TenantUpdate { id: t, name: None, quota: Some(Quota { bytes: Some(10), inodes: None }) }).unwrap();
        assert_eq!(size(&mut fs, g, 901), Err(FsError::QuotaExceeded));
        size(&mut fs, g, 800).unwrap();
        // Snapshots don't count, rollback growing a file does.
        run(&mut fs, Op::Snapshot { ino: g, name: "s".into(), now: 4 }).unwrap();
        size(&mut fs, g, 5).unwrap();
        assert_eq!(run(&mut fs, Op::Rollback { ino: g, name: "s".into(), now: 5 }), Err(FsError::QuotaExceeded));
        exec(&mut fs, Op::TenantUpdate { id: t, name: None, quota: Some(Quota::default()) }).unwrap();
        run(&mut fs, Op::Rollback { ino: g, name: "s".into(), now: 5 }).unwrap();
        assert_eq!(fs.tenancy().fs_usage(b), Usage { bytes: 800, inodes: 2 });
        // A clone counts its full size.
        exec(&mut fs, Op::FsUpdate { id: b, name: None, layout: None, clear_layout: false, volume_layout: None, quota: Some(Quota { bytes: Some(1500), inodes: None }) }).unwrap();
        let clone = Op::Clone { src: g, snapshot: "s".into(), parent: rb, name: "c".into(), ino: ALLOCATE, mode: 0o600, now: 6 };
        assert_eq!(exec(&mut fs, clone), Err(FsError::QuotaExceeded));
        // Deleting frees quota (also replacing by rename).
        run(&mut fs, Op::Unlink { parent: ra, name: "f".into(), now: 7 }).unwrap();
        assert_eq!(fs.tenancy().fs_usage(a), Usage { bytes: 0, inodes: 2 });
        let h = mk(&mut fs, rb, "h", false).unwrap();
        size(&mut fs, h, 10).unwrap();
        rename(&mut fs, rb, "h", rb, "g").unwrap();
        assert_eq!(fs.tenancy().fs_usage(b), Usage { bytes: 10, inodes: 2 });
        // Default filesystem: unlimited, counted.
        let x = mk(&mut fs, ROOT, "x", false).unwrap();
        size(&mut fs, x, 1 << 50).unwrap();
        assert_eq!(fs.tenancy().fs_usage(0).bytes, 1 << 50);
    }

    #[test]
    fn tenancy_survives_snapshot_restore_with_identical_usage() {
        let mut fs = tenancy_fs();
        let t = new_tenant(&mut fs, "acme", Quota { bytes: Some(1 << 30), inodes: Some(100) });
        let a = new_filesystem(&mut fs, t, "a", Quota::default()).unwrap();
        let f = mk(&mut fs, fs_root(a), "f", false).unwrap();
        size(&mut fs, f, 4096).unwrap();
        mk(&mut fs, ROOT, "plain", true).unwrap();
        exec(&mut fs, Op::CredCreate { id: ALLOCATE_ID, tenant: t, name: "ops".into(), role: Role::Admin, hash: "0f".repeat(32), now: 1 }).unwrap();
        let snap = fs.snapshot();
        let json = serde_json::to_string(&snap).unwrap();
        let mut back = Fs::restore(serde_json::from_str(&json).unwrap());
        assert_eq!(back.dump(), fs.dump());
        assert_eq!(back.tenancy().tenant_usage(t), Usage { bytes: 4096, inodes: 2 });
        // Allocation continues where it left off in every filesystem.
        assert_eq!(mk(&mut back, fs_root(a), "g", false).unwrap(), f + 1);
        assert_eq!(mk(&mut fs, fs_root(a), "g", false).unwrap(), f + 1);
        assert_eq!(back.dump(), fs.dump());
    }

    #[test]
    fn old_snapshots_load_into_the_default_filesystem() {
        let mut fs = new_fs();
        let f = create(&mut fs, ROOT, "v").unwrap();
        run(&mut fs, Op::SetAttr { ino: f, size: Some(777), mode: None, mtime_ns: None, now: 2 }).unwrap();
        let mut v = serde_json::to_value(fs.snapshot()).unwrap();
        let o = v.as_object_mut().unwrap();
        o.remove("tenancy");
        o.remove("fs_next");
        let back = Fs::restore(serde_json::from_value(v).unwrap());
        assert_eq!(back.dump(), fs.dump());
        assert_eq!(back.tenancy().fs_usage(0), Usage { bytes: 777, inodes: 2 });
        assert_eq!(back.tenancy().filesystem(0).unwrap().name, "default");
    }

    #[test]
    fn posix_ops_respect_filesystems_and_quotas() {
        let mut fs = tenancy_fs();
        let t = new_tenant(&mut fs, "acme", Quota { bytes: Some(100), inodes: None });
        let a = new_filesystem(&mut fs, t, "a", Quota { bytes: None, inodes: Some(4) }).unwrap();
        let b = new_filesystem(&mut fs, t, "b", Quota::default()).unwrap();
        let (ra, rb) = (fs_root(a), fs_root(b));
        let node = |parent: u64, name: &str, kind: Kind| Op::MkNode {
            parent,
            name: name.into(),
            ino: ALLOCATE,
            kind,
            mode: 0o644,
            umask: 0,
            uid: 1,
            gid: 1,
            rdev: 0,
            target: (kind == Kind::Symlink).then(|| "x".into()),
            now: 1,
            layout: Some(L),
            crypt: None,
        };
        let ino = |op: Op| match op {
            Op::MkNode { ino, .. } => ino,
            _ => unreachable!(),
        };
        let f = ino(exec(&mut fs, node(ra, "f", Kind::File)).unwrap());
        assert_eq!(f, ra + 1, "numbered in its filesystem");
        let l = ino(exec(&mut fs, node(ra, "l", Kind::Symlink)).unwrap());
        assert_eq!(l, ra + 2);
        let g = ino(exec(&mut fs, node(rb, "g", Kind::File)).unwrap());
        // Links and renames stay inside a filesystem.
        assert_eq!(exec(&mut fs, Op::Link { ino: f, parent: rb, name: "x".into(), now: 2 }), Err(FsError::CrossDevice));
        let r2 = |p, n: &str, np, nn: &str| Op::Rename2 { parent: p, name: n.into(), new_parent: np, new_name: nn.into(), flags: 0, now: 3 };
        assert_eq!(exec(&mut fs, r2(ra, "f", rb, "f")), Err(FsError::CrossDevice));
        // A hard link is one more name, not one more inode.
        exec(&mut fs, Op::Link { ino: f, parent: ra, name: "f2".into(), now: 2 }).unwrap();
        assert_eq!(fs.tenancy().fs_usage(a), Usage { bytes: 0, inodes: 3 });
        exec(&mut fs, node(ra, "p", Kind::Fifo)).unwrap();
        assert_eq!(exec(&mut fs, node(ra, "q", Kind::Fifo)), Err(FsError::QuotaExceeded));
        // Growing through SetAttrs counts against the tenant's bytes.
        let grow = |ino, size| Op::SetAttrs { ino, mode: None, uid: None, gid: None, size: Some(size), atime_ns: None, mtime_ns: None, now: 4 };
        exec(&mut fs, grow(f, 60)).unwrap();
        assert_eq!(exec(&mut fs, grow(g, 41)), Err(FsError::QuotaExceeded));
        exec(&mut fs, grow(g, 40)).unwrap();
        // Replacing by rename frees the victim; orphan + reap frees too.
        exec(&mut fs, r2(ra, "p", ra, "l")).unwrap();
        assert_eq!(fs.tenancy().fs_usage(a), Usage { bytes: 60, inodes: 3 });
        exec(&mut fs, Op::Unlink { parent: ra, name: "f2".into(), now: 5 }).unwrap();
        exec(&mut fs, Op::Orphan { parent: ra, name: "f".into(), now: 5 }).unwrap();
        assert_eq!(fs.tenancy().fs_usage(a), Usage { bytes: 60, inodes: 3 }, "an orphan still holds its space");
        exec(&mut fs, Op::Reap { ino: f }).unwrap();
        assert_eq!(fs.tenancy().fs_usage(a), Usage { bytes: 0, inodes: 2 });
        // Same usage after snapshot/restore.
        let back = Fs::restore(fs.snapshot());
        assert_eq!(back.dump(), fs.dump());
    }

    #[test]
    fn fsck_understands_filesystems() {
        let mut fs = tenancy_fs();
        let t = new_tenant(&mut fs, "acme", Quota::default());
        let a = new_filesystem(&mut fs, t, "vms", Quota::default()).unwrap();
        let d = mk(&mut fs, fs_root(a), "dir", true).unwrap();
        let f = mk(&mut fs, d, "disk", false).unwrap();
        size(&mut fs, f, 4096).unwrap();
        exec(&mut fs, Op::CredCreate { id: ALLOCATE_ID, tenant: t, name: "ci".into(), role: Role::User, hash: "0f".repeat(32), now: 1 }).unwrap();
        assert_eq!(fs.fsck(), vec![], "a consistent namespace with filesystems");
        assert_eq!(fs.path_of(f), "vms:/dir/disk");
        assert_eq!(Fs::restore(fs.snapshot()).fsck(), vec![]);
        // Damage: usage counter off, a filesystem's root gone, an inode past
        // its filesystem's counter.
        fs.tenancy.usage.get_mut(&a).unwrap().bytes += 1;
        let kinds = |fs: &Fs| fs.fsck().into_iter().map(|p| p.kind).collect::<Vec<_>>();
        assert_eq!(kinds(&fs), ["usage"]);
        fs.tenancy.usage.get_mut(&a).unwrap().bytes -= 1;
        fs.fs_next.insert(a, 2);
        assert!(kinds(&fs).contains(&"ids".to_string()));
        fs.fs_next.insert(a, 100);
        fs.tenancy.filesystems.remove(&a);
        let k = kinds(&fs);
        assert!(k.contains(&"tenancy".to_string()), "{k:?}");
    }

    fn fs_key(gen: u8, retired: bool) -> tenancy::FsKey {
        tenancy::FsKey { gen, provider: "file".into(), kek: format!("master-{gen}"), wrapped: "c2VjcmV0LXdyYXBwZWQ=".into(), retired }
    }

    #[test]
    fn filesystem_keys_are_replaced_conditionally() {
        let mut fs = tenancy_fs();
        let a = new_filesystem(&mut fs, tenancy::DEFAULT_TENANT, "enc", Quota::default()).unwrap();
        let crypt = |keys| Some(FsCrypt { fmt: tenancy::FS_CRYPT_FMT, keys, encrypt_new: true });
        let set = |expect_gens: Vec<u8>, crypt| Op::FsSetKeys { id: a, expect_gens, crypt };
        // Needs its own level, above tenancy's.
        assert_eq!(exec(&mut fs, set(vec![], crypt(vec![fs_key(1, false)]))), Err(FsError::NotSupported));
        run(&mut fs, Op::SetLevel { level: LEVEL_FS_KEYS }).unwrap();
        exec(&mut fs, set(vec![], crypt(vec![fs_key(1, false)]))).unwrap();
        // Conditional: a second writer that didn't see gen 1 loses.
        assert_eq!(exec(&mut fs, set(vec![], crypt(vec![fs_key(2, false)]))), Err(FsError::Stale));
        exec(&mut fs, set(vec![1], crypt(vec![fs_key(1, true), fs_key(2, false)]))).unwrap();
        assert_eq!(fs.tenancy().filesystem(a).unwrap().crypt.as_ref().unwrap().keys.len(), 2);
        // Malformed key sets are refused.
        for bad in [
            crypt(vec![]),
            crypt(vec![fs_key(1, true)]),
            crypt(vec![fs_key(3, false), fs_key(3, false)]),
            crypt(vec![tenancy::FsKey { wrapped: "not base64!".into(), ..fs_key(3, false) }]),
            Some(FsCrypt { fmt: 9, keys: vec![fs_key(3, false)], encrypt_new: false }),
        ] {
            assert_eq!(exec(&mut fs, set(vec![1, 2], bad.clone())), Err(FsError::Invalid), "{bad:?}");
        }
        let back = Fs::restore(fs.snapshot());
        assert_eq!(back.dump(), fs.dump(), "keys survive snapshots");
        // Deleting the filesystem drops its keys (crypto-erase of all it wrapped).
        exec(&mut fs, Op::FsDelete { id: a }).unwrap();
        assert!(fs.tenancy().filesystem(a).is_err());
    }
}
