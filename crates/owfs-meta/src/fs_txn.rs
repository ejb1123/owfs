//! Cross-group transactions in the `Fs` state machine (a child module of
//! `fs`): the sub-ops a transaction is made of, participant prepare /
//! commit / abort with replicated locks, and the root's coordinator record.
//! The coordinator itself (planning, messaging, recovery) is in `node`.
//! See docs/design-metashard.md, "Cross-shard transactions".
//!
//! Two-phase commit, presumed abort: the root logs `TxnBegin` (the plan),
//! every participant logs `TxnPrepare` (checks its sub-ops and locks their
//! keys, or refuses), the root logs `TxnDecide`, participants log
//! `TxnCommit` (apply) or `TxnAbort` (unlock), the root logs `TxnEnd`.
//! Prepared state is replicated, so it survives leader changes.

use super::*;
use std::collections::HashSet;

pub type TxnId = u64;

/// One step of a transaction, applied in one group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum TxnOp {
    /// Add `name -> ino` to directory `parent` (an inode of kind `kind`,
    /// here or in another group).
    LinkEntry { parent: u64, name: String, ino: u64, kind: Kind },
    /// Remove `name` (which must point at `ino`) from directory `parent`.
    UnlinkEntry { parent: u64, name: String, ino: u64, kind: Kind },
    /// Create an inode with no entry yet (`ino` ALLOCATE: chosen at
    /// prepare, from `(parent, name)`'s bucket if this group holds it).
    NewInode { ino: u64, parent: u64, name: String, kind: Kind, mode: u32, layout: Option<Layout> },
    /// The inode half of a clone (`ino` ALLOCATE: in `src`'s bucket).
    CloneInode { ino: u64, src: u64, snapshot: String, mode: u32 },
    /// Delete an inode whose entry is removed elsewhere (a directory must
    /// be empty; its stripes are freed).
    DropInode { ino: u64 },
    /// A directory moved to a new parent (also bumps ctime of files).
    SetParent { ino: u64, parent: u64 },
}

/// Prepared at a participant: the ops (ids resolved) and what they lock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Prepared {
    pub id: TxnId,
    pub ops: Vec<TxnOp>,
}

/// The root's record of a transaction it coordinates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoordTxn {
    pub id: TxnId,
    pub plan: Vec<(GroupId, Vec<TxnOp>)>,
    /// None = undecided (presumed abort if the coordinator is lost).
    pub decision: Option<bool>,
}

/// A key a prepared transaction holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Lock {
    /// Directory entry (parent, hash of name): exclusive.
    Entry(u64, u64),
    /// Inode created, dropped or reparented: exclusive.
    Inode(u64),
    /// Directory gaining or losing an entry: may not be removed.
    Pin(u64),
}

fn name_key(name: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    h
}

impl TxnOp {
    fn locks(&self) -> Vec<Lock> {
        match self {
            TxnOp::LinkEntry { parent, name, .. } | TxnOp::UnlinkEntry { parent, name, .. } => {
                vec![Lock::Entry(*parent, name_key(name)), Lock::Pin(*parent)]
            }
            TxnOp::NewInode { ino, .. } | TxnOp::CloneInode { ino, .. } | TxnOp::DropInode { ino } | TxnOp::SetParent { ino, .. } => {
                vec![Lock::Inode(*ino)]
            }
        }
    }

    /// The inode this op creates, if any.
    pub fn created(&self) -> Option<u64> {
        match self {
            TxnOp::NewInode { ino, .. } | TxnOp::CloneInode { ino, .. } => Some(*ino),
            _ => None,
        }
    }
}

impl Op {
    pub fn is_txn_op(&self) -> bool {
        matches!(
            self,
            Op::TxnPrepare { .. } | Op::TxnCommit { .. } | Op::TxnAbort { .. } | Op::TxnBegin { .. } | Op::TxnDecide { .. } | Op::TxnEnd { .. }
        )
    }
}

impl Fs {
    /// Transactions prepared here and not yet resolved.
    pub fn prepared(&self) -> Vec<Prepared> {
        self.txns.values().cloned().collect()
    }

    pub fn prepared_txn(&self, id: TxnId) -> Option<&Prepared> {
        self.txns.get(&id)
    }

    /// Root: transactions it coordinates that haven't ended.
    pub fn coordinating(&self) -> Vec<CoordTxn> {
        self.coord.values().cloned().collect()
    }

    pub fn coord_txn(&self, id: TxnId) -> Option<&CoordTxn> {
        self.coord.get(&id)
    }

    fn held(&self) -> HashMap<Lock, TxnId> {
        let mut m = HashMap::new();
        for p in self.txns.values() {
            for op in &p.ops {
                for l in op.locks() {
                    m.insert(l, p.id);
                }
            }
        }
        m
    }

    /// Normal (non-transaction) ops can't touch keys a prepared transaction
    /// holds: `EBUSY` (clients retry). Cheap when nothing is prepared.
    pub(super) fn check_locks(&self, op: &Op) -> FsResult<()> {
        if self.txns.is_empty() {
            return Ok(());
        }
        let held = self.held();
        let busy = |l: Lock| if held.contains_key(&l) { Err(FsError::Busy) } else { Ok(()) };
        let entry = |p: u64, n: &str| -> FsResult<()> {
            busy(Lock::Entry(p, name_key(n)))?;
            if let Some(&c) = self.dirs.get(&p).and_then(|d| d.get(n)) {
                busy(Lock::Inode(c))?;
            }
            Ok(())
        };
        match op {
            Op::Mkdir { parent, name, .. } | Op::Create { parent, name, .. } | Op::Clone { parent, name, .. } | Op::MkNode { parent, name, .. } => {
                busy(Lock::Inode(*parent))?;
                entry(*parent, name)
            }
            Op::Unlink { parent, name, .. } | Op::Orphan { parent, name, .. } => entry(*parent, name),
            Op::Link { ino, parent, name, .. } => {
                busy(Lock::Inode(*ino))?;
                busy(Lock::Inode(*parent))?;
                entry(*parent, name)
            }
            Op::Rmdir { parent, name, .. } => {
                entry(*parent, name)?;
                match self.dirs.get(parent).and_then(|d| d.get(name)) {
                    Some(&c) => busy(Lock::Pin(c)),
                    None => Ok(()),
                }
            }
            Op::Rename { parent, name, new_parent, new_name, .. } | Op::Rename2 { parent, name, new_parent, new_name, .. } => {
                entry(*parent, name)?;
                entry(*new_parent, new_name)?;
                if let Some(&c) = self.dirs.get(new_parent).and_then(|d| d.get(new_name)) {
                    busy(Lock::Pin(c))?;
                }
                Ok(())
            }
            Op::SetAttr { ino, .. }
            | Op::CommitStripes { ino, .. }
            | Op::WalStart { ino, .. }
            | Op::Snapshot { ino, .. }
            | Op::DeleteSnapshot { ino, .. }
            | Op::Rollback { ino, .. }
            | Op::SegInit { ino }
            | Op::SetAttrs { ino, .. }
            | Op::SetXattr { ino, .. }
            | Op::RemoveXattr { ino, .. }
            | Op::Reap { ino }
            | Op::LeaseFence { ino, .. }
            | Op::SetVolumeKeys { ino, .. }
            | Op::SetRemoteBase { ino, .. } => busy(Lock::Inode(*ino)),
            _ => Ok(()),
        }
    }

    /// Check a participant's sub-ops in order, as if the earlier ones had
    /// been applied, and that none collides with another prepared
    /// transaction.
    fn check_prepare(&self, id: TxnId, ops: &[TxnOp]) -> FsResult<()> {
        let held = self.held();
        for op in ops {
            for l in op.locks() {
                if held.get(&l).is_some_and(|&t| t != id) {
                    return Err(FsError::Busy);
                }
            }
        }
        // State as the ops go: entries removed / added, inodes created / dropped.
        let mut gone: HashSet<(u64, String)> = HashSet::new();
        let mut added: HashMap<(u64, String), u64> = HashMap::new();
        let mut created: HashSet<u64> = HashSet::new();
        let mut dropped: HashSet<u64> = HashSet::new();
        let entry = |p: u64, n: &str, gone: &HashSet<(u64, String)>, added: &HashMap<(u64, String), u64>| -> Option<u64> {
            let key = (p, n.to_string());
            if let Some(&i) = added.get(&key) {
                return Some(i);
            }
            if gone.contains(&key) {
                return None;
            }
            self.dirs.get(&p).and_then(|d| d.get(n)).copied()
        };
        for op in ops {
            match op {
                TxnOp::LinkEntry { parent, name, ino, .. } => {
                    check_name(name)?;
                    self.writable(*parent)?;
                    if self.get(*parent)?.kind != Kind::Dir || dropped.contains(parent) {
                        return Err(FsError::NotDir);
                    }
                    if entry(*parent, name, &gone, &added).is_some() {
                        return Err(FsError::Exists);
                    }
                    added.insert((*parent, name.clone()), *ino);
                }
                TxnOp::UnlinkEntry { parent, name, ino, .. } => {
                    self.writable(*parent)?;
                    if entry(*parent, name, &gone, &added) != Some(*ino) {
                        return Err(FsError::Stale); // the plan is out of date
                    }
                    added.remove(&(*parent, name.clone()));
                    gone.insert((*parent, name.clone()));
                }
                TxnOp::NewInode { ino, parent, kind, layout, .. } => {
                    if *ino == ALLOCATE || self.inodes.contains_key(ino) || !created.insert(*ino) {
                        return Err(FsError::Exists);
                    }
                    self.writable(*ino)?;
                    if (*kind == Kind::File) != layout.is_some() || (*kind == Kind::Dir && *parent == ALLOCATE) {
                        return Err(FsError::Invalid);
                    }
                }
                TxnOp::CloneInode { ino, src, snapshot, .. } => {
                    if *ino == ALLOCATE || self.inodes.contains_key(ino) || !created.insert(*ino) {
                        return Err(FsError::Exists);
                    }
                    self.writable(*ino)?;
                    self.writable(*src)?;
                    if crate::shard::bucket_of(*ino) != crate::shard::bucket_of(*src) {
                        return Err(FsError::Invalid);
                    }
                    self.check_clone_source(*src, snapshot)?;
                }
                TxnOp::DropInode { ino } => {
                    self.writable(*ino)?;
                    let i = self.get(*ino)?;
                    if !dropped.insert(*ino) {
                        return Err(FsError::Invalid);
                    }
                    match i.kind {
                        Kind::Dir => {
                            let d = &self.dirs[ino];
                            let left = d.keys().filter(|n| !gone.contains(&(*ino, (*n).clone()))).count()
                                + added.keys().filter(|(p, _)| p == ino).count();
                            if left > 0 {
                                return Err(FsError::NotEmpty);
                            }
                            if *ino == ROOT || i.parent == *ino {
                                return Err(FsError::Busy); // a filesystem root
                            }
                        }
                        // A file (or symlink, device...) with other names
                        // only loses this one.
                        _ if i.nlink > 1 => {}
                        _ => self.check_not_seg_base(*ino, None)?,
                    }
                }
                TxnOp::SetParent { ino, parent } => {
                    self.writable(*ino)?;
                    self.get(*ino)?;
                    let _ = parent;
                }
            }
        }
        Ok(())
    }

    /// Resolve inode numbers chosen at prepare time.
    pub(super) fn resolve_txn_ids(&self, op: Op) -> Op {
        match op {
            Op::TxnPrepare { id, ops } => {
                let mut taken = HashSet::new();
                let ops = ops
                    .into_iter()
                    .map(|o| match o {
                        TxnOp::NewInode { ino: ALLOCATE, parent, name, kind, mode, layout } => {
                            let ino = self.alloc_distinct(|| self.alloc_entry_ino(parent, &name), &mut taken);
                            TxnOp::NewInode { ino, parent, name, kind, mode, layout }
                        }
                        TxnOp::CloneInode { ino: ALLOCATE, src, snapshot, mode } => {
                            let ino = self.alloc_distinct(|| self.alloc_ino_in(src), &mut taken);
                            TxnOp::CloneInode { ino, src, snapshot, mode }
                        }
                        o => o,
                    })
                    .collect();
                Op::TxnPrepare { id, ops }
            }
            Op::TxnBegin { id: 0, plan, now } => Op::TxnBegin { id: self.next_txn, plan, now },
            op => op,
        }
    }

    /// Allocation is computed from current state, so two new inodes in one
    /// prepare would get the same number: bump past ones already taken.
    fn alloc_distinct(&self, f: impl Fn() -> u64, taken: &mut HashSet<u64>) -> u64 {
        let mut ino = f();
        while !taken.insert(ino) {
            ino += 1 << crate::shard::BUCKET_BITS; // next counter, same bucket
        }
        ino
    }

    pub(super) fn check_txn_op(&self, op: &Op) -> FsResult<()> {
        let root = || if self.group == crate::shard::ROOT_GROUP { Ok(()) } else { Err(FsError::WrongGroup) };
        match op {
            Op::TxnPrepare { id, ops } => {
                if self.txns.contains_key(id) {
                    return Ok(()); // a retry
                }
                self.check_prepare(*id, ops)
            }
            Op::TxnCommit { .. } | Op::TxnAbort { .. } => Ok(()), // idempotent
            Op::TxnBegin { plan, .. } => {
                root()?;
                if plan.is_empty() {
                    return Err(FsError::Invalid);
                }
                Ok(())
            }
            Op::TxnDecide { id, .. } | Op::TxnEnd { id } => {
                root()?;
                self.coord.get(id).map(|_| ()).ok_or(FsError::NotFound)
            }
            _ => unreachable!("not a txn op"),
        }
    }

    pub(super) fn apply_txn_op(&mut self, op: &Op) -> Vec<FreedStripe> {
        match op.clone() {
            Op::TxnPrepare { id, ops } => {
                self.txns.entry(id).or_insert(Prepared { id, ops });
                Vec::new()
            }
            Op::TxnAbort { id } => {
                self.txns.remove(&id);
                Vec::new()
            }
            Op::TxnCommit { id, now } => match self.txns.remove(&id) {
                Some(p) => {
                    // POSIX change counters: every local inode the steps
                    // touch, once, as the single-group op would.
                    let mut touched: Vec<u64> = p
                        .ops
                        .iter()
                        .flat_map(|o| match o {
                            TxnOp::LinkEntry { parent, ino, .. } | TxnOp::UnlinkEntry { parent, ino, .. } => vec![*parent, *ino],
                            TxnOp::NewInode { ino, .. }
                            | TxnOp::CloneInode { ino, .. }
                            | TxnOp::DropInode { ino }
                            | TxnOp::SetParent { ino, .. } => vec![*ino],
                        })
                        .collect();
                    touched.sort();
                    touched.dedup();
                    // Quota usage of every inode created, resized or dropped.
                    let before: Vec<_> = touched.iter().map(|i| self.inodes.get(i).map(acct)).collect();
                    let freed = p.ops.iter().flat_map(|o| self.apply_txn_step(o, now)).collect();
                    self.bump_change(&touched);
                    for (ino, b) in touched.iter().zip(before) {
                        let after = self.inodes.get(ino).map(acct);
                        self.tenancy.account(*ino, b, after);
                    }
                    freed
                }
                None => Vec::new(),
            },
            Op::TxnBegin { id, plan, .. } => {
                self.coord.insert(id, CoordTxn { id, plan, decision: None });
                self.next_txn = self.next_txn.max(id + 1);
                Vec::new()
            }
            Op::TxnDecide { id, commit } => {
                let t = self.coord.get_mut(&id).unwrap();
                t.decision.get_or_insert(commit); // the first decision wins
                Vec::new()
            }
            Op::TxnEnd { id } => {
                self.coord.remove(&id);
                Vec::new()
            }
            _ => unreachable!("not a txn op"),
        }
    }

    fn apply_txn_step(&mut self, op: &TxnOp, now: i64) -> Vec<FreedStripe> {
        match op.clone() {
            TxnOp::LinkEntry { parent, name, ino, kind } => {
                self.link(parent, name, ino, now);
                if kind == Kind::Dir {
                    self.inodes.get_mut(&parent).unwrap().nlink += 1;
                }
                if !self.inodes.contains_key(&ino) {
                    self.remote.insert(ino, kind);
                }
            }
            TxnOp::UnlinkEntry { parent, name, ino, kind } => {
                self.unlink_entry(parent, &name, now);
                if kind == Kind::Dir {
                    self.inodes.get_mut(&parent).unwrap().nlink -= 1;
                }
                // Hard links: another local name may still point at it.
                if !self.dirs.values().any(|d| d.values().any(|&c| c == ino)) {
                    self.remote.remove(&ino);
                }
            }
            TxnOp::NewInode { ino, parent, kind, mode, layout, .. } => {
                let dir = kind == Kind::Dir;
                self.inodes.insert(
                    ino,
                    Inode {
                        ino,
                        kind,
                        mode,
                        size: 0,
                        mtime_ns: now,
                        ctime_ns: now,
                        nlink: if dir { 2 } else { 1 },
                        parent: if dir { parent } else { 0 },
                        layout,
                        origin: None,
                        wal: None,
                        seg: None,
                        posix: Posix { atime_ns: now, gen: now as u64, ..Posix::default() },
                        lease_gen: 0,
                        lease_holder: String::new(),
                        crypt: None,
                        tier: None,
                    },
                );
                if dir {
                    self.dirs.insert(ino, BTreeMap::new());
                }
                self.remote.remove(&ino);
                self.note_alloc(ino);
            }
            TxnOp::CloneInode { ino, src, snapshot, mode } => {
                self.clone_inode(src, &snapshot, ino, mode, now);
                self.remote.remove(&ino);
            }
            TxnOp::DropInode { ino } => {
                let i = self.inodes.get_mut(&ino).unwrap();
                if i.kind != Kind::Dir && i.nlink > 1 {
                    // Hard links (LEVEL_POSIX): another name keeps it.
                    i.nlink -= 1;
                    i.ctime_ns = now;
                    return Vec::new();
                }
                let i = self.inodes.remove(&ino).unwrap();
                self.dirs.remove(&ino);
                if i.kind != Kind::Dir {
                    return self.free_all(ino);
                }
            }
            TxnOp::SetParent { ino, parent } => {
                let i = self.inodes.get_mut(&ino).unwrap();
                if i.kind == Kind::Dir {
                    i.parent = parent;
                }
                i.ctime_ns = now;
            }
        }
        Vec::new()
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

    fn fs_at_level() -> Fs {
        let mut fs = Fs::new();
        run(&mut fs, Op::SetLevel { level: MAX_LEVEL }).unwrap();
        fs
    }

    /// A rename done as a transaction in one group equals the plain op.
    #[test]
    fn txn_rename_matches_plain_rename() {
        let mut a = fs_at_level();
        run(&mut a, Op::Mkdir { parent: ROOT, name: "x".into(), ino: ALLOCATE, mode: 0o755, now: 1 }).unwrap();
        run(&mut a, Op::Mkdir { parent: ROOT, name: "y".into(), ino: ALLOCATE, mode: 0o755, now: 1 }).unwrap();
        let (x, y) = (a.lookup(ROOT, "x").unwrap().ino, a.lookup(ROOT, "y").unwrap().ino);
        run(&mut a, Op::Mkdir { parent: x, name: "sub".into(), ino: ALLOCATE, mode: 0o755, now: 1 }).unwrap();
        let sub = a.lookup(x, "sub").unwrap().ino;
        let mut b = Fs::restore(a.snapshot());
        run(&mut a, Op::Rename { parent: x, name: "sub".into(), new_parent: y, new_name: "moved".into(), now: 7 }).unwrap();
        let ops = vec![
            TxnOp::UnlinkEntry { parent: x, name: "sub".into(), ino: sub, kind: Kind::Dir },
            TxnOp::LinkEntry { parent: y, name: "moved".into(), ino: sub, kind: Kind::Dir },
            TxnOp::SetParent { ino: sub, parent: y },
        ];
        run(&mut b, Op::TxnPrepare { id: 1, ops }).unwrap();
        // Locked meanwhile.
        assert_eq!(run(&mut b, Op::Rmdir { parent: x, name: "sub".into(), now: 1 }), Err(FsError::Busy));
        assert_eq!(run(&mut b, Op::Mkdir { parent: y, name: "moved".into(), ino: ALLOCATE, mode: 0, now: 1 }), Err(FsError::Busy));
        run(&mut b, Op::TxnCommit { id: 1, now: 7 }).unwrap();
        assert_eq!(a.dump(), b.dump());
        assert!(b.txns.is_empty());
    }

    #[test]
    fn prepare_refuses_stale_plans_and_conflicts() {
        let mut a = fs_at_level();
        run(&mut a, Op::Create { parent: ROOT, name: "f".into(), ino: ALLOCATE, mode: 0o644, now: 1, layout: L }).unwrap();
        let f = a.lookup(ROOT, "f").unwrap().ino;
        // Wrong inode for the entry: stale.
        let stale = vec![TxnOp::UnlinkEntry { parent: ROOT, name: "f".into(), ino: f + 1, kind: Kind::File }];
        assert_eq!(run(&mut a, Op::TxnPrepare { id: 1, ops: stale }), Err(FsError::Stale));
        let ok = vec![TxnOp::UnlinkEntry { parent: ROOT, name: "f".into(), ino: f, kind: Kind::File }, TxnOp::DropInode { ino: f }];
        run(&mut a, Op::TxnPrepare { id: 2, ops: ok.clone() }).unwrap();
        run(&mut a, Op::TxnPrepare { id: 2, ops: ok.clone() }).unwrap(); // retry: fine
        assert_eq!(run(&mut a, Op::TxnPrepare { id: 3, ops: ok }), Err(FsError::Busy), "keys held by txn 2");
        assert_eq!(run(&mut a, Op::SetAttr { ino: f, size: Some(1), mode: None, mtime_ns: None, now: 1 }), Err(FsError::Busy));
        run(&mut a, Op::TxnAbort { id: 2 }).unwrap();
        run(&mut a, Op::SetAttr { ino: f, size: Some(1), mode: None, mtime_ns: None, now: 1 }).unwrap();
        // Commit of an unknown (aborted) transaction does nothing.
        run(&mut a, Op::TxnCommit { id: 2, now: 1 }).unwrap();
        assert!(a.lookup(ROOT, "f").is_ok());
    }

    #[test]
    fn new_inodes_get_distinct_numbers_and_survive_snapshots() {
        let mut a = fs_at_level();
        let ops = vec![
            TxnOp::NewInode { ino: ALLOCATE, parent: ROOT, name: "d".into(), kind: Kind::Dir, mode: 0o755, layout: None },
            TxnOp::NewInode { ino: ALLOCATE, parent: ROOT, name: "e".into(), kind: Kind::Dir, mode: 0o755, layout: None },
        ];
        run(&mut a, Op::TxnPrepare { id: 9, ops }).unwrap();
        let p = a.prepared_txn(9).unwrap().clone();
        let (d, e) = (p.ops[0].created().unwrap(), p.ops[1].created().unwrap());
        assert_ne!(d, e);
        let mut b = Fs::restore(a.snapshot());
        assert_eq!(b.prepared(), a.prepared(), "prepared transactions are replicated state");
        run(&mut b, Op::TxnPrepare { id: 10, ops: vec![
            TxnOp::LinkEntry { parent: ROOT, name: "d".into(), ino: d, kind: Kind::Dir },
            TxnOp::LinkEntry { parent: ROOT, name: "e".into(), ino: e, kind: Kind::Dir },
        ] }).unwrap();
        run(&mut b, Op::TxnCommit { id: 9, now: 3 }).unwrap();
        run(&mut b, Op::TxnCommit { id: 10, now: 3 }).unwrap();
        assert_eq!(b.readdir(ROOT).unwrap().len(), 2);
        assert_eq!(b.get(ROOT).unwrap().nlink, 4);
        assert_eq!(b.get(d).unwrap().parent, ROOT);
        // Coordinator records.
        let mut r = fs_at_level();
        run(&mut r, Op::TxnBegin { id: 0, plan: vec![(0, vec![])], now: 1 }).unwrap();
        let t = r.coordinating()[0].id;
        run(&mut r, Op::TxnDecide { id: t, commit: false }).unwrap();
        run(&mut r, Op::TxnDecide { id: t, commit: true }).unwrap();
        assert_eq!(r.coord_txn(t).unwrap().decision, Some(false), "the first decision wins");
        run(&mut r, Op::TxnEnd { id: t }).unwrap();
        assert!(r.coordinating().is_empty());
    }
}
