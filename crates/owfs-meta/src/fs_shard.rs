//! Sharding part of the `Fs` state machine (a child module of `fs`, so it
//! sees the private state): which keys this group serves, inode allocation
//! per bucket, the root's routing table and global state, and moving
//! buckets between groups. See docs/design-metashard.md.
//!
//! **Adding state keyed by inode?** Carry it in `export_buckets` and
//! `absorb`/`drop_buckets` below; `bucket_round_trip_is_exact` fails if a
//! field is missed.

use super::*;
use crate::shard::{bucket_of, fs_of, hash_bucket, make_ino, BucketMove, GroupInfo, ShardMap, MAX_COUNTER, ROOT_GROUP};
use std::collections::{BTreeSet, HashSet};

/// One part of a bucket export: a self-contained slice of the namespace
/// (inodes with their directories, maps, snapshots and owned chunks).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketPart {
    pub fs: u32,
    pub buckets: Buckets,
    pub index: u32,
    pub count: u32,
    pub state: FsSnapshot,
    /// Kinds of children of exported directories that aren't exported.
    pub kinds: Vec<(u64, Kind)>,
    /// The source's allocation counters for the filesystem.
    pub seq_next: u64,
    pub bucket_next: Vec<(u16, u64)>,
}

impl Op {
    /// Ops that manage sharding itself (as opposed to namespace ops).
    pub fn is_shard_op(&self) -> bool {
        matches!(
            self,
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
        )
    }

    /// Cluster-global ops: only the root group runs them.
    pub fn is_global_op(&self) -> bool {
        matches!(
            self,
            Op::AddNode { .. }
                | Op::SetNodeState { .. }
                | Op::SetNodeDomain { .. }
                | Op::SetLevel { .. }
                | Op::SetNodeDrain { .. }
                | Op::RemoveNode { .. }
                | Op::SetNodeDrive { .. }
                | Op::EjectNode { .. }
                | Op::SetNodeHold { .. }
                | Op::SetEjectPolicy { .. }
                | Op::TenantCreate { .. }
                | Op::TenantUpdate { .. }
                | Op::TenantDelete { .. }
                | Op::FsCreate { .. }
                | Op::FsUpdate { .. }
                | Op::FsDelete { .. }
                | Op::CredCreate { .. }
                | Op::CredDelete { .. }
                | Op::FsSetKeys { .. }
                | Op::TierTargetSet { .. }
                | Op::Event { .. }
        )
    }

    /// The inode whose bucket a namespace op is charged to for load
    /// balancing: the directory for entry ops, the inode itself otherwise
    /// (the same inode `check_placement_of` requires to be writable here
    /// first). None for global, shard and transaction ops.
    pub fn home_ino(&self) -> Option<u64> {
        match self {
            Op::Mkdir { parent, .. }
            | Op::Create { parent, .. }
            | Op::MkNode { parent, .. }
            | Op::Unlink { parent, .. }
            | Op::Rmdir { parent, .. }
            | Op::Orphan { parent, .. }
            | Op::Rename { parent, .. }
            | Op::Rename2 { parent, .. }
            | Op::Link { parent, .. } => Some(*parent),
            Op::Clone { src, .. } => Some(*src),
            Op::SetAttr { ino, .. }
            | Op::CommitStripes { ino, .. }
            | Op::WalStart { ino, .. }
            | Op::UpdatePlacement { ino, .. }
            | Op::Snapshot { ino, .. }
            | Op::DeleteSnapshot { ino, .. }
            | Op::Rollback { ino, .. }
            | Op::SegInit { ino }
            | Op::EpochStart { ino, .. }
            | Op::MapCheckpoint { ino, .. }
            | Op::UpdateEpochPlacement { ino, .. }
            | Op::EpochFree { ino, .. }
            | Op::SegSnapshot { ino, .. }
            | Op::SegSnapshotDelete { ino, .. }
            | Op::UpdateWalPlacement { ino, .. }
            | Op::SetAttrs { ino, .. }
            | Op::SetXattr { ino, .. }
            | Op::RemoveXattr { ino, .. }
            | Op::Reap { ino }
            | Op::SetReduce { ino, .. }
            | Op::LeaseFence { ino, .. }
            | Op::SetVolumeKeys { ino, .. }
            | Op::TierPolicySet { ino, .. }
            | Op::SetRemoteBase { ino, .. } => Some(*ino),
            _ => None,
        }
    }
}

fn in_set(m: &BTreeMap<u32, Buckets>, ino: u64) -> bool {
    m.get(&fs_of(ino)).is_some_and(|b| b.contains(bucket_of(ino)))
}

impl Fs {
    pub fn group(&self) -> GroupId {
        self.group
    }

    pub fn ownership(&self) -> &Ownership {
        &self.own
    }

    /// Root: the authoritative global state. Other groups: the last copy.
    pub fn global(&self) -> Global {
        if self.group == ROOT_GROUP {
            Global {
                epoch: self.global.epoch,
                level: self.level,
                nodes: self.nodes(),
                map: self.global.map.clone(),
                tenancy: Some(self.tenancy.state()),
                tier_targets: Some(self.tier_targets()),
            }
        } else {
            self.global.clone()
        }
    }

    pub fn shard_map(&self) -> &ShardMap {
        &self.global.map
    }

    /// Does this group serve `ino` (reads)?
    pub fn serves(&self, ino: u64) -> bool {
        self.own.owns(ino) && !in_set(&self.importing, ino)
    }

    /// Reads of `ino`: `WrongGroup` unless this group serves it.
    pub fn check_read(&self, ino: u64) -> FsResult<()> {
        if self.serves(ino) {
            Ok(())
        } else {
            Err(FsError::WrongGroup)
        }
    }

    /// Changes to `ino`: served and not frozen for a move.
    pub(super) fn writable(&self, ino: u64) -> FsResult<()> {
        self.check_read(ino)?;
        if in_set(&self.frozen, ino) {
            return Err(FsError::Busy);
        }
        Ok(())
    }

    /// The inode a directory entry points at, if it lives in another group.
    pub fn remote_child(&self, parent: u64, name: &str) -> Option<u64> {
        let c = *self.dirs.get(&parent)?.get(name)?;
        (!self.inodes.contains_key(&c)).then_some(c)
    }

    pub(super) fn kind_of(&self, ino: u64) -> Kind {
        self.inodes.get(&ino).map(|i| i.kind).or_else(|| self.remote.get(&ino).copied()).unwrap_or(Kind::File)
    }

    /// Every key of a namespace op is served here (and writable), or the op
    /// is refused: `WrongGroup` if this group holds none of it (the client
    /// should refresh its map), `CrossGroup` if only part (a transaction).
    pub(super) fn check_placement_of(&self, op: &Op) -> FsResult<()> {
        let child = |parent: u64, name: &str| -> FsResult<()> {
            match self.dirs.get(&parent).and_then(|d| d.get(name)) {
                Some(&c) if !self.inodes.contains_key(&c) => Err(FsError::CrossGroup),
                Some(&c) => self.writable(c).map_err(|e| if e == FsError::WrongGroup { FsError::CrossGroup } else { e }),
                None => Ok(()),
            }
        };
        let second = |ino: u64| self.writable(ino).map_err(|e| if e == FsError::WrongGroup { FsError::CrossGroup } else { e });
        match op {
            Op::Noop | Op::ConfChange { .. } => Ok(()),
            op if op.is_global_op() => {
                if self.group == ROOT_GROUP {
                    Ok(())
                } else {
                    Err(FsError::WrongGroup)
                }
            }
            Op::Mkdir { parent, ino, .. } | Op::Create { parent, ino, .. } | Op::MkNode { parent, ino, .. } => {
                self.writable(*parent)?;
                if *ino != ALLOCATE {
                    second(*ino)?;
                }
                Ok(())
            }
            Op::Unlink { parent, name, .. } | Op::Rmdir { parent, name, .. } | Op::Orphan { parent, name, .. } => {
                self.writable(*parent)?;
                child(*parent, name)
            }
            Op::Rename { parent, name, new_parent, new_name, .. } | Op::Rename2 { parent, name, new_parent, new_name, .. } => {
                self.writable(*parent)?;
                second(*new_parent)?;
                child(*parent, name)?;
                child(*new_parent, new_name)?;
                // In a split filesystem every directory move to a new parent
                // goes through the coordinator, which serializes them: only
                // then is the cycle check (an ancestor walk across groups)
                // safe from a concurrent move.
                let moves_dir = self.dirs.get(parent).and_then(|d| d.get(name)).is_some_and(|c| self.dirs.contains_key(c));
                if moves_dir && parent != new_parent && !self.own.of_fs(fs_of(*parent)).is_all() {
                    return Err(FsError::CrossGroup);
                }
                Ok(())
            }
            // A new name for an existing inode: both in this group.
            Op::Link { ino, parent, .. } => {
                self.writable(*parent)?;
                second(*ino)
            }
            Op::Clone { src, parent, ino, .. } => {
                self.writable(*src)?;
                second(*parent)?;
                if *ino != ALLOCATE {
                    second(*ino)?;
                }
                Ok(())
            }
            Op::SetAttr { ino, .. }
            | Op::CommitStripes { ino, .. }
            | Op::WalStart { ino, .. }
            | Op::UpdatePlacement { ino, .. }
            | Op::Snapshot { ino, .. }
            | Op::DeleteSnapshot { ino, .. }
            | Op::Rollback { ino, .. }
            | Op::SegInit { ino }
            | Op::EpochStart { ino, .. }
            | Op::MapCheckpoint { ino, .. }
            | Op::UpdateEpochPlacement { ino, .. }
            | Op::EpochFree { ino, .. }
            | Op::SegSnapshot { ino, .. }
            | Op::SegSnapshotDelete { ino, .. }
            | Op::UpdateWalPlacement { ino, .. }
            | Op::SetAttrs { ino, .. }
            | Op::SetXattr { ino, .. }
            | Op::RemoveXattr { ino, .. }
            | Op::Reap { ino }
            | Op::SetReduce { ino, .. }
            | Op::LeaseFence { ino, .. }
            | Op::SetVolumeKeys { ino, .. }
            | Op::TierPolicySet { ino, .. }
            | Op::SetRemoteBase { ino, .. } => self.writable(*ino),
            // Tier units of several volumes: all of them here, or none.
            Op::TierCopied { units, .. } => self.tier_units(units.iter().map(|(u, _)| u)),
            Op::TierRelease { units } | Op::TierRehydrate { units } => self.tier_units(units.iter().map(|(u, _)| u)),
            // Shard and transaction ops have their own checks.
            _ => Ok(()),
        }
    }

    fn tier_units<'a>(&self, units: impl Iterator<Item = &'a super::TierUnit>) -> FsResult<()> {
        let mut here = 0;
        let mut away = 0;
        for u in units {
            let ino = match u {
                super::TierUnit::Epoch { ino, .. } | super::TierUnit::Stripe { ino, .. } => *ino,
            };
            match self.writable(ino) {
                Ok(()) => here += 1,
                Err(FsError::WrongGroup) => away += 1,
                Err(e) => return Err(e),
            }
        }
        match (here, away) {
            (_, 0) => Ok(()),
            (0, _) => Err(FsError::WrongGroup),
            _ => Err(FsError::CrossGroup),
        }
    }

    // ------------------------------------------------------------ allocation

    fn seq_next(&self, fs: u32) -> u64 {
        if fs == 0 {
            self.next_ino
        } else {
            self.fs_next.get(&fs).copied().unwrap_or(2)
        }
    }

    fn set_seq_next(&mut self, fs: u32, n: u64) {
        if fs == 0 {
            self.next_ino = self.next_ino.max(n);
        } else {
            let e = self.fs_next.entry(fs).or_insert(2);
            *e = (*e).max(n);
        }
    }

    /// Buckets of `fs` this group can allocate in.
    fn alloc_buckets(&self, fs: u32) -> Buckets {
        let mut b = self.own.of_fs(fs);
        for m in [&self.frozen, &self.importing] {
            if let Some(x) = m.get(&fs) {
                b = b.minus(x);
            }
        }
        b
    }

    /// Whole filesystem here: sequential numbers (today's behaviour).
    fn sequential(&self, fs: u32) -> bool {
        self.alloc_buckets(fs).is_all()
    }

    /// Inode number for a new entry `(parent, name)`: sequential while this
    /// group holds the whole filesystem, else from a bucket it holds (the
    /// entry's hash bucket if possible). Deterministic.
    pub fn alloc_entry_ino(&self, parent: u64, name: &str) -> u64 {
        let fs = fs_of(parent);
        if self.sequential(fs) {
            return ((fs as u64) << crate::shard::FS_SHIFT) | self.seq_next(fs);
        }
        let h = hash_bucket(parent, name);
        let mine = self.alloc_buckets(fs);
        let b = if mine.contains(h) {
            h
        } else {
            let list: Vec<u16> = mine.iter().collect();
            if list.is_empty() {
                return make_ino(fs, 0, h); // refused by check: not ours
            }
            list[h as usize % list.len()]
        };
        self.alloc_in_bucket(fs, b)
    }

    /// A new inode in `like`'s bucket (clones share chunk refcounts with
    /// their source, which must not cross buckets).
    pub fn alloc_ino_in(&self, like: u64) -> u64 {
        let fs = fs_of(like);
        // Before sharding existed, clones took the next number: replaying
        // those entries must give the same inode (the level is replicated
        // state, so this is deterministic on every replica).
        if self.level < LEVEL_METASHARD {
            return ((fs as u64) << crate::shard::FS_SHIFT) | self.seq_next(fs);
        }
        if self.sequential(fs) {
            // Same bucket as `like`: the next sequential number in it.
            let n = self.seq_next(fs);
            let b = bucket_of(like) as u64;
            let c = (n >> crate::shard::BUCKET_BITS) + u64::from((n & 0xFFF) > b);
            return make_ino(fs, c, b as u16);
        }
        self.alloc_in_bucket(fs, bucket_of(like))
    }

    fn alloc_in_bucket(&self, fs: u32, b: u16) -> u64 {
        let floor = (self.seq_next(fs) >> crate::shard::BUCKET_BITS) + 1;
        let c = self.bucket_next.get(&(fs, b)).copied().unwrap_or(floor).max(floor.min(MAX_COUNTER));
        make_ino(fs, c.min(MAX_COUNTER), b)
    }

    /// Record that `ino` was allocated (keeps every counter above it).
    pub(super) fn note_alloc(&mut self, ino: u64) {
        let fs = fs_of(ino);
        let local = ino & ((1 << crate::shard::FS_SHIFT) - 1);
        let (c, b) = (local >> crate::shard::BUCKET_BITS, bucket_of(ino));
        if !self.sequential(fs) {
            let e = self.bucket_next.entry((fs, b)).or_insert(0);
            *e = (*e).max(c + 1);
            // Sequential numbering, if it resumes, starts above this bucket's.
            self.set_seq_next(fs, (c + 1) << crate::shard::BUCKET_BITS);
        }
        self.set_seq_next(fs, local + 1);
    }

    // ------------------------------------------------------------ shard ops

    pub(super) fn resolve_shard_ids(&self, op: Op) -> Op {
        match op {
            Op::GroupCreate { id: ALLOCATE_NODE, members } => Op::GroupCreate { id: self.global.map.next_group, members },
            Op::MoveBegin { id: 0, fs, buckets, from, to } => {
                Op::MoveBegin { id: self.global.map.next_move, fs, buckets, from, to }
            }
            op => op,
        }
    }

    fn root_only(&self) -> FsResult<()> {
        if self.group == ROOT_GROUP {
            Ok(())
        } else {
            Err(FsError::WrongGroup)
        }
    }

    fn find_move(&self, id: u64) -> FsResult<&BucketMove> {
        self.global.map.moves.iter().find(|m| m.id == id).ok_or(FsError::NotFound)
    }

    fn group_exists(&self, g: GroupId) -> bool {
        g == ROOT_GROUP || self.global.map.groups.contains_key(&g)
    }

    pub(super) fn check_shard_op(&self, op: &Op) -> FsResult<()> {
        match op {
            Op::GlobalSync { global } => {
                if self.group == ROOT_GROUP {
                    return Err(FsError::Invalid);
                }
                if global.epoch < self.global.epoch {
                    return Err(FsError::Stale);
                }
            }
            Op::GroupCreate { id, members } | Op::GroupMembers { id, members } => {
                self.root_only()?;
                let distinct: HashSet<&String> = members.iter().collect();
                if members.is_empty() || distinct.len() != members.len() || members.iter().any(|m| m.is_empty()) {
                    return Err(FsError::Invalid);
                }
                let exists = self.global.map.groups.contains_key(id) || *id == ROOT_GROUP;
                match op {
                    Op::GroupCreate { .. } if exists || *id == ALLOCATE_NODE => return Err(FsError::Exists),
                    Op::GroupMembers { .. } if !exists => return Err(FsError::NotFound),
                    _ => {}
                }
            }
            Op::MoveBegin { fs, buckets, from, to, .. } => {
                self.root_only()?;
                if from == to || !self.group_exists(*from) || !self.group_exists(*to) || buckets.is_empty() {
                    return Err(FsError::Invalid);
                }
                // Only buckets the table gives `from`, and none already moving.
                let have = self.global.map.buckets_of(*fs, *from);
                if buckets.minus(&have) != Buckets::none() {
                    return Err(FsError::Invalid);
                }
                if self.global.map.moves.iter().any(|m| m.fs == *fs && !m.buckets.intersect(buckets).is_empty()) {
                    return Err(FsError::Busy);
                }
            }
            Op::MoveCommit { id } => {
                self.root_only()?;
                self.find_move(*id)?;
            }
            Op::MoveAbort { id } => {
                self.root_only()?;
                if self.find_move(*id)?.committed {
                    return Err(FsError::Busy); // past the point of no return
                }
            }
            Op::MoveEnd { id } => {
                self.root_only()?;
                if !self.find_move(*id)?.committed {
                    return Err(FsError::Invalid);
                }
            }
            Op::BucketFreeze { fs, buckets } => {
                // Every bucket served here (frozen already is fine: a retry).
                let served = self.own.of_fs(*fs).minus(&self.importing.get(fs).cloned().unwrap_or_else(Buckets::none));
                if buckets.minus(&served) != Buckets::none() {
                    return Err(FsError::WrongGroup);
                }
                // Never split a clone family (see `clone_closure`).
                if &self.clone_closure(*fs, buckets) != buckets {
                    return Err(FsError::Invalid);
                }
                // Prepared transactions on them finish first (retry later).
                let sel = Self::selected(*fs, buckets);
                let touches = |o: &super::TxnOp| match o {
                    super::TxnOp::LinkEntry { parent, .. } | super::TxnOp::UnlinkEntry { parent, .. } => sel(*parent),
                    super::TxnOp::NewInode { ino, .. }
                    | super::TxnOp::CloneInode { ino, .. }
                    | super::TxnOp::DropInode { ino }
                    | super::TxnOp::SetParent { ino, .. } => sel(*ino),
                };
                if self.txns.values().any(|t| t.ops.iter().any(touches)) {
                    return Err(FsError::Busy);
                }
            }
            Op::BucketUnfreeze { .. } => {}
            Op::BucketDrop { fs, buckets } => {
                // Never drop buckets that are being served and changing.
                let live = self.own.of_fs(*fs).minus(&self.frozen.get(fs).cloned().unwrap_or_else(Buckets::none));
                let live = live.minus(&self.importing.get(fs).cloned().unwrap_or_else(Buckets::none));
                if !live.intersect(buckets).is_empty() {
                    return Err(FsError::Busy);
                }
            }
            Op::BucketImport { part } => {
                let importing = self.importing.get(&part.fs).cloned().unwrap_or_else(Buckets::none);
                let served = self.own.of_fs(part.fs).minus(&importing);
                if !served.intersect(&part.buckets).is_empty() {
                    return Err(FsError::Exists);
                }
            }
            Op::BucketActivate { fs, buckets } => {
                let importing = self.importing.get(fs).cloned().unwrap_or_else(Buckets::none);
                let served = self.own.of_fs(*fs).minus(&importing);
                // Idempotent: already active is fine.
                if buckets.minus(&importing).minus(&served) != Buckets::none() {
                    return Err(FsError::Invalid);
                }
            }
            _ => unreachable!("not a shard op"),
        }
        Ok(())
    }

    /// Root: bump the global epoch when an op changes global state.
    pub(super) fn note_global_change(&mut self, op: &Op) {
        if self.group == ROOT_GROUP && op.is_global_op() {
            self.global.epoch += 1;
        }
    }

    pub(super) fn apply_shard_op(&mut self, op: &Op) -> Vec<FreedStripe> {
        let map_changed = |fs: &mut Fs| {
            fs.global.epoch += 1;
            fs.global.map.epoch = fs.global.epoch;
        };
        match op.clone() {
            Op::GlobalSync { global } => {
                self.nodes = global.nodes.iter().map(|n| (n.id, n.clone())).collect();
                self.level = self.level.max(global.level);
                if let Some(t) = global.tier_targets.clone() {
                    self.tier_targets = t.into_iter().collect();
                }
                if let Some(t) = global.tenancy.clone() {
                    self.tenancy = crate::tenancy::Tenancy::restore(t);
                    self.recount_usage();
                }
                self.global = global;
            }
            Op::GroupCreate { id, members } => {
                self.global.map.groups.insert(id, GroupInfo { members: members.clone(), initial: members });
                self.global.map.next_group = self.global.map.next_group.max(id + 1);
                map_changed(self);
            }
            Op::GroupMembers { id, members } => {
                if id == ROOT_GROUP {
                    self.global.map.groups.entry(id).or_default().members = members;
                } else {
                    self.global.map.groups.get_mut(&id).unwrap().members = members;
                }
                map_changed(self);
            }
            Op::MoveBegin { id, fs, buckets, from, to } => {
                self.global.map.moves.push(BucketMove { id, fs, buckets, from, to, committed: false });
                self.global.map.next_move = self.global.map.next_move.max(id + 1);
                map_changed(self);
            }
            Op::MoveCommit { id } => {
                let m = self.global.map.moves.iter_mut().find(|m| m.id == id).unwrap();
                if !m.committed {
                    m.committed = true;
                    let (fs, buckets, to) = (m.fs, m.buckets.clone(), m.to);
                    self.global.map.assign(fs, &buckets, to);
                    map_changed(self);
                }
            }
            Op::MoveAbort { id } | Op::MoveEnd { id } => {
                self.global.map.moves.retain(|m| m.id != id);
                map_changed(self);
            }
            Op::BucketFreeze { fs, buckets } => {
                let cur = self.frozen.get(&fs).cloned().unwrap_or_else(Buckets::none);
                self.frozen.insert(fs, cur.union(&buckets));
            }
            Op::BucketUnfreeze { fs, buckets } => remove_from(&mut self.frozen, fs, &buckets),
            Op::BucketDrop { fs, buckets } => return self.drop_buckets(fs, &buckets),
            Op::BucketImport { part } => self.absorb(*part),
            Op::BucketActivate { fs, buckets } => {
                remove_from(&mut self.importing, fs, &buckets);
                self.own.add(fs, &buckets);
                self.fix_stubs(&HashMap::new());
            }
            _ => unreachable!("not a shard op"),
        }
        Vec::new()
    }

    // ------------------------------------------------------------ moves

    fn selected(fs: u32, buckets: &Buckets) -> impl Fn(u64) -> bool + '_ {
        move |ino| fs_of(ino) == fs && buckets.contains(bucket_of(ino))
    }

    /// Export buckets of `fs` as parts of at most `per_part` inodes each.
    pub fn export_buckets(&self, fs: u32, buckets: &Buckets, per_part: usize) -> Vec<BucketPart> {
        let sel = Self::selected(fs, buckets);
        let mut inos: Vec<u64> = self.inodes.keys().copied().filter(|&i| sel(i)).collect();
        inos.sort();
        let chunks: Vec<&[u64]> = if inos.is_empty() { vec![&[]] } else { inos.chunks(per_part.max(1)).collect() };
        let count = chunks.len() as u32;
        let seq_next = self.seq_next(fs);
        let bucket_next: Vec<(u16, u64)> =
            self.bucket_next.iter().filter(|(&(f, b), _)| f == fs && buckets.contains(b)).map(|(&(_, b), &n)| (b, n)).collect();
        // Chunks go with their owner's part; chunks of deleted owners (kept
        // alive by clones in the same bucket) with the last part.
        let part_of: HashMap<u64, usize> = chunks.iter().enumerate().flat_map(|(p, c)| c.iter().map(move |&i| (i, p))).collect();
        let mut out = Vec::new();
        for (p, set) in chunks.iter().enumerate() {
            let mut sub = Fs::new_group(u32::MAX);
            let set: HashSet<u64> = set.iter().copied().collect();
            for &i in &set {
                sub.inodes.insert(i, self.inodes[&i].clone());
                if let Some(d) = self.dirs.get(&i) {
                    sub.dirs.insert(i, d.clone());
                }
                if let Some(m) = self.maps.get(&i) {
                    sub.maps.insert(i, m.clone());
                }
                if let Some(s) = self.snaps.get(&i) {
                    sub.snaps.insert(i, s.clone());
                }
            }
            for (k, c) in &self.chunks {
                if !sel(k.0) {
                    continue;
                }
                let home = part_of.get(&k.0).copied().unwrap_or(chunks.len() - 1);
                if home == p {
                    sub.chunks.insert(*k, c.clone());
                }
            }
            let mut kinds: Vec<(u64, Kind)> = sub
                .dirs
                .values()
                .flat_map(|d| d.values().copied())
                .filter(|c| !set.contains(c))
                .map(|c| (c, self.kind_of(c)))
                .collect();
            kinds.sort_by_key(|k| k.0);
            kinds.dedup_by_key(|k| k.0);
            out.push(BucketPart {
                fs,
                buckets: buckets.clone(),
                index: p as u32,
                count,
                state: sub.snapshot(),
                kinds,
                seq_next,
                bucket_next: bucket_next.clone(),
            });
        }
        out
    }

    /// Merge an imported part (not served until `BucketActivate`).
    fn absorb(&mut self, part: BucketPart) {
        let cur = self.importing.get(&part.fs).cloned().unwrap_or_else(Buckets::none);
        self.importing.insert(part.fs, cur.union(&part.buckets));
        self.set_seq_next(part.fs, part.seq_next);
        for (b, n) in &part.bucket_next {
            let e = self.bucket_next.entry((part.fs, *b)).or_insert(0);
            *e = (*e).max(*n);
        }
        let sub = Fs::restore(part.state);
        self.inodes.extend(sub.inodes);
        self.dirs.extend(sub.dirs);
        self.maps.extend(sub.maps);
        self.snaps.extend(sub.snaps);
        self.chunks.extend(sub.chunks);
        let hint: HashMap<u64, Kind> = part.kinds.into_iter().collect();
        self.fix_stubs(&hint);
        self.recount_usage();
    }

    /// Quota usage is derived from the inodes held here: recount it after
    /// inodes arrive or leave in bulk.
    fn recount_usage(&mut self) {
        *self = std::mem::take(self).with_usage();
    }

    /// Forget every bit of state of these buckets.
    fn drop_buckets(&mut self, fs: u32, buckets: &Buckets) -> Vec<FreedStripe> {
        let sel = Self::selected(fs, buckets);
        let gone: Vec<u64> = self.inodes.keys().copied().filter(|&i| sel(i)).collect();
        let hint: HashMap<u64, Kind> = gone.iter().map(|i| (*i, self.inodes[i].kind)).collect();
        for i in &gone {
            self.inodes.remove(i);
            self.dirs.remove(i);
            self.maps.remove(i);
            self.snaps.remove(i);
        }
        self.chunks.retain(|k, _| !sel(k.0));
        self.bucket_next.retain(|&(f, b), _| !(f == fs && buckets.contains(b)));
        self.own.remove(fs, buckets);
        remove_from(&mut self.frozen, fs, buckets);
        remove_from(&mut self.importing, fs, buckets);
        self.fix_stubs(&hint);
        self.recount_usage();
        // Nothing is freed: the chunks live on in the group that took over.
        Vec::new()
    }

    /// Keep exactly one stub per directory entry whose inode isn't here.
    fn fix_stubs(&mut self, hint: &HashMap<u64, Kind>) {
        let mut stubs = HashMap::new();
        for d in self.dirs.values() {
            for &c in d.values() {
                if !self.inodes.contains_key(&c) {
                    let k = self.remote.get(&c).or_else(|| hint.get(&c)).copied().unwrap_or(Kind::File);
                    stubs.insert(c, k);
                }
            }
        }
        self.remote = stubs;
    }

    /// The smallest superset of `buckets` that keeps every clone family
    /// whole. Clones made since sharding live in their source's bucket, but
    /// older ones (and their sources) may sit in different buckets while
    /// sharing chunk refcounts or (segment volumes) reading the origin: a
    /// move must take all of them or none.
    pub fn clone_closure(&self, fs: u32, buckets: &Buckets) -> Buckets {
        if buckets.is_all() {
            return Buckets::All;
        }
        // Union-find over the buckets of `fs`.
        let mut parent: HashMap<u16, u16> = HashMap::new();
        fn find(p: &mut HashMap<u16, u16>, x: u16) -> u16 {
            let up = *p.get(&x).unwrap_or(&x);
            if up == x {
                return x;
            }
            let r = find(p, up);
            p.insert(x, r);
            r
        }
        let mut join = |a: u64, b: u64| {
            if fs_of(a) == fs && fs_of(b) == fs && bucket_of(a) != bucket_of(b) {
                parent.entry(bucket_of(a)).or_insert(bucket_of(a));
                parent.entry(bucket_of(b)).or_insert(bucket_of(b));
                let (x, y) = (find(&mut parent, bucket_of(a)), find(&mut parent, bucket_of(b)));
                if x != y {
                    parent.insert(x, y);
                }
            }
        };
        for (&ino, m) in &self.maps {
            for &(owner, _) in m.values() {
                join(ino, owner);
            }
        }
        for (&ino, ss) in &self.snaps {
            for s in ss.values() {
                for &(owner, _) in s.map.values() {
                    join(ino, owner);
                }
            }
        }
        for i in self.inodes.values() {
            if let Some(o) = &i.origin {
                join(i.ino, o.ino);
            }
        }
        if parent.is_empty() {
            return buckets.clone();
        }
        let mine: Vec<u16> = buckets.iter().filter(|b| parent.contains_key(b)).collect();
        let roots: HashSet<u16> = mine.into_iter().map(|b| find(&mut parent, b)).collect();
        let keys: Vec<u16> = parent.keys().copied().collect();
        let extra: BTreeSet<u16> = keys.into_iter().filter(|&b| roots.contains(&find(&mut parent, b))).collect();
        buckets.union(&Buckets::Some(extra))
    }

    /// Filesystems with state here (for scans).
    pub fn local_filesystems(&self) -> BTreeSet<u32> {
        self.inodes.keys().map(|&i| fs_of(i)).collect()
    }
}

fn remove_from(m: &mut BTreeMap<u32, Buckets>, fs: u32, b: &Buckets) {
    if let Some(cur) = m.get(&fs) {
        let n = cur.minus(b);
        if n.is_empty() {
            m.remove(&fs);
        } else {
            m.insert(fs, n);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };

    fn run(fs: &mut Fs, op: Op) -> FsResult<Vec<FreedStripe>> {
        let op = fs.resolve_ids(op);
        fs.check(&op)?;
        Ok(fs.apply(&op))
    }

    fn populated() -> Fs {
        let mut fs = Fs::new();
        run(&mut fs, Op::SetLevel { level: MAX_LEVEL }).unwrap();
        for id in 0..6 {
            run(&mut fs, Op::AddNode { id, url: format!("http://n{id}") }).unwrap();
        }
        for d in 0..20 {
            run(&mut fs, Op::Mkdir { parent: ROOT, name: format!("d{d}"), ino: ALLOCATE, mode: 0o755, now: 1 }).unwrap();
        }
        let dirs: Vec<u64> = fs.readdir(ROOT).unwrap().into_iter().map(|e| e.ino).collect();
        for (k, &d) in dirs.iter().enumerate() {
            for f in 0..10 {
                run(&mut fs, Op::Create { parent: d, name: format!("f{f}"), ino: ALLOCATE, mode: 0o644, now: 1, layout: L }).unwrap();
            }
            let f = fs.lookup(d, "f0").unwrap().ino;
            run(&mut fs, Op::SetAttr { ino: f, size: Some(1 << 20), mode: None, mtime_ns: None, now: 2 }).unwrap();
            let stripes = vec![StripeWrite { stripe: 0, version: 5 + k as u64, nodes: (0..6).collect(), crcs: vec![] }];
            run(&mut fs, Op::CommitStripes { ino: f, stripes, size: None, now: 3, wal: None, fence: None }).unwrap();
            run(&mut fs, Op::Snapshot { ino: f, name: "s".into(), now: 4 }).unwrap();
            run(&mut fs, Op::Clone { src: f, snapshot: "s".into(), parent: d, name: "c".into(), ino: ALLOCATE, mode: 0o600, now: 5 })
                .unwrap();
        }
        fs
    }

    /// Every sharding op survives the JSON the Raft log and AppendEntries use.
    #[test]
    fn shard_ops_roundtrip_through_json() {
        let a = populated();
        let evens = evens(&a);
        let mut global = a.global();
        global.map.assign(0, &evens, 1);
        global.map.groups.insert(1, GroupInfo { members: vec!["http://a".into()], initial: vec!["http://a".into()] });
        let part = a.export_buckets(0, &evens, 50).remove(0);
        let ops = vec![
            Op::GlobalSync { global },
            Op::GroupCreate { id: 1, members: vec!["http://a".into()] },
            Op::MoveBegin { id: 1, fs: 0, buckets: evens.clone(), from: 0, to: 1 },
            Op::BucketFreeze { fs: 0, buckets: Buckets::All },
            Op::BucketImport { part: Box::new(part) },
            Op::TxnPrepare { id: 7, ops: vec![super::TxnOp::DropInode { ino: 5 }] },
            Op::TxnBegin { id: 7, plan: vec![(1, vec![super::TxnOp::SetParent { ino: 5, parent: 1 }])], now: 1 },
        ];
        for op in ops {
            let e = crate::raft::Entry { term: 3, op };
            let j = serde_json::to_string(&e).unwrap();
            let back: crate::raft::Entry = serde_json::from_str(&j).unwrap_or_else(|err| panic!("{err}: {}", &j[..j.len().min(300)]));
            assert_eq!(back.op, e.op);
        }
    }

    /// Even buckets (ROOT = inode 1 stays put), closed over clone families.
    fn evens(fs: &Fs) -> Buckets {
        fs.clone_closure(0, &Buckets::Some((0..NB).filter(|b| b % 2 == 0).collect()))
    }
    const NB: u16 = crate::shard::NBUCKETS as u16;

    /// Moving buckets out and back again gives exactly the same state.
    #[test]
    fn bucket_round_trip_is_exact() {
        let mut a = populated();
        let before = a.dump();
        let mut b = Fs::new_group(1);
        let moving = evens(&a);
        assert!(!moving.contains(1));
        run(&mut a, Op::BucketFreeze { fs: 0, buckets: moving.clone() }).unwrap();
        for part in a.export_buckets(0, &moving, 7) {
            run(&mut b, Op::BucketImport { part: Box::new(part) }).unwrap();
        }
        run(&mut b, Op::BucketActivate { fs: 0, buckets: moving.clone() }).unwrap();
        run(&mut a, Op::BucketDrop { fs: 0, buckets: moving.clone() }).unwrap();
        // Each side serves its half; entries crossing the split have stubs.
        assert!(a.inodes.keys().all(|&i| !moving.contains(bucket_of(i))));
        assert!(b.inodes.keys().all(|&i| moving.contains(bucket_of(i))));
        assert!(!a.remote.is_empty() || !b.remote.is_empty());
        assert_eq!(a.readdir(ROOT).unwrap().len(), 20, "stubs keep readdir complete");
        assert!(a.readdir(ROOT).unwrap().iter().all(|e| e.kind == Kind::Dir));
        assert_eq!(b.check_read(ROOT), Err(FsError::WrongGroup), "ROOT stays in the root group");
        // Back again.
        run(&mut b, Op::BucketFreeze { fs: 0, buckets: moving.clone() }).unwrap();
        for part in b.export_buckets(0, &moving, 5) {
            run(&mut a, Op::BucketImport { part: Box::new(part) }).unwrap();
        }
        run(&mut a, Op::BucketActivate { fs: 0, buckets: moving.clone() }).unwrap();
        run(&mut b, Op::BucketDrop { fs: 0, buckets: moving }).unwrap();
        assert_eq!(a.dump(), before, "every field survives the round trip");
        assert!(a.remote.is_empty());
        assert_eq!(a.own, Ownership::everything());
        assert!(b.inodes.is_empty() && b.chunks.is_empty());
    }

    /// Clones made before sharding may sit in another bucket than their
    /// source: a freeze that would split the family is refused.
    #[test]
    fn clone_families_move_together() {
        let mut fs = Fs::new();
        for id in 0..6 {
            run(&mut fs, Op::AddNode { id, url: format!("http://n{id}") }).unwrap();
        }
        // Level 1: legacy (sequential) clone numbers.
        run(&mut fs, Op::Create { parent: ROOT, name: "src".into(), ino: ALLOCATE, mode: 0o644, now: 1, layout: L }).unwrap();
        let src = fs.lookup(ROOT, "src").unwrap().ino;
        run(&mut fs, Op::SetAttr { ino: src, size: Some(1 << 20), mode: None, mtime_ns: None, now: 1 }).unwrap();
        let stripes = vec![StripeWrite { stripe: 0, version: 3, nodes: (0..6).collect(), crcs: vec![] }];
        run(&mut fs, Op::CommitStripes { ino: src, stripes, size: None, now: 1, wal: None, fence: None }).unwrap();
        run(&mut fs, Op::Snapshot { ino: src, name: "s".into(), now: 1 }).unwrap();
        run(&mut fs, Op::Clone { src, snapshot: "s".into(), parent: ROOT, name: "c".into(), ino: ALLOCATE, mode: 0o644, now: 1 })
            .unwrap();
        let c = fs.lookup(ROOT, "c").unwrap().ino;
        assert_eq!(c, src + 1, "legacy numbering");
        run(&mut fs, Op::SetLevel { level: MAX_LEVEL }).unwrap();
        let just_src = Buckets::Some([bucket_of(src)].into());
        assert_eq!(run(&mut fs, Op::BucketFreeze { fs: 0, buckets: just_src.clone() }), Err(FsError::Invalid));
        let closed = fs.clone_closure(0, &just_src);
        assert!(closed.contains(bucket_of(c)));
        run(&mut fs, Op::BucketFreeze { fs: 0, buckets: closed }).unwrap();
        // New clones go into their source's bucket.
        run(&mut fs, Op::BucketUnfreeze { fs: 0, buckets: Buckets::All }).unwrap();
        run(&mut fs, Op::Clone { src, snapshot: "s".into(), parent: ROOT, name: "c2".into(), ino: ALLOCATE, mode: 0o644, now: 1 })
            .unwrap();
        assert_eq!(bucket_of(fs.lookup(ROOT, "c2").unwrap().ino), bucket_of(src));
    }

    #[test]
    fn ops_refused_outside_the_group() {
        let mut a = populated();
        let d0 = a.lookup(ROOT, "d0").unwrap().ino;
        let f = a.lookup(d0, "f1").unwrap().ino;
        let only = Buckets::Some([bucket_of(f)].into());
        run(&mut a, Op::BucketFreeze { fs: 0, buckets: only.clone() }).unwrap();
        assert_eq!(run(&mut a, Op::SetAttr { ino: f, size: Some(1), mode: None, mtime_ns: None, now: 9 }), Err(FsError::Busy));
        assert!(a.check_read(f).is_ok(), "frozen buckets still serve reads");
        let mut b = Fs::new_group(1);
        for part in a.export_buckets(0, &only, 100) {
            run(&mut b, Op::BucketImport { part: Box::new(part) }).unwrap();
        }
        assert_eq!(b.check_read(f), Err(FsError::WrongGroup), "not served before activation");
        run(&mut a, Op::BucketDrop { fs: 0, buckets: only.clone() }).unwrap();
        run(&mut b, Op::BucketActivate { fs: 0, buckets: only }).unwrap();
        assert_eq!(run(&mut a, Op::SetAttr { ino: f, size: Some(1), mode: None, mtime_ns: None, now: 9 }), Err(FsError::WrongGroup));
        run(&mut b, Op::SetAttr { ino: f, size: Some(1), mode: None, mtime_ns: None, now: 9 }).unwrap();
        // The entry stays with its directory; the inode moved: cross-group.
        assert_eq!(a.remote_child(d0, "f1"), Some(f));
        assert_eq!(run(&mut a, Op::Unlink { parent: d0, name: "f1".into(), now: 9 }), Err(FsError::CrossGroup));
        assert_eq!(a.readdir(d0).unwrap().iter().find(|e| e.name == "f1").unwrap().kind, Kind::File);
        // Global ops only in the root.
        assert_eq!(run(&mut b, Op::AddNode { id: 9, url: "http://x".into() }), Err(FsError::WrongGroup));
    }

    /// New inodes in a partly-owned filesystem go to owned buckets, never
    /// reuse a number, and keep doing so across moves.
    #[test]
    fn allocation_per_bucket_is_unique() {
        let mut a = populated();
        let half = evens(&a);
        let mut b = Fs::new_group(1);
        run(&mut a, Op::BucketFreeze { fs: 0, buckets: half.clone() }).unwrap();
        for part in a.export_buckets(0, &half, 50) {
            run(&mut b, Op::BucketImport { part: Box::new(part) }).unwrap();
        }
        run(&mut b, Op::BucketActivate { fs: 0, buckets: half.clone() }).unwrap();
        run(&mut a, Op::BucketDrop { fs: 0, buckets: half.clone() }).unwrap();
        let mut seen: HashSet<u64> = a.inodes.keys().chain(b.inodes.keys()).copied().collect();
        let dirs: Vec<u64> = a.readdir(ROOT).unwrap().into_iter().map(|e| e.ino).collect();
        for d in dirs {
            let side = if a.serves(d) { &mut a } else { &mut b };
            for i in 0..30 {
                let r = run(side, Op::Create { parent: d, name: format!("n{i}"), ino: ALLOCATE, mode: 0o644, now: 1, layout: L });
                r.unwrap();
                let ino = side.lookup(d, &format!("n{i}")).unwrap().ino;
                assert!(side.serves(ino), "allocated in a bucket this group serves");
                assert!(seen.insert(ino), "inode {ino} reused");
            }
        }
    }
}
