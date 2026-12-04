//! The transaction coordinator (root leader) and participant recovery.
//! A child module of `node`. See fs_txn.rs for the state machine side.
//!
//! The root leader plans a cross-group op from reads (entries, inodes),
//! records it (`TxnBegin`), prepares each group in plan order (a group that
//! creates an inode goes first; its number is filled into later steps),
//! records the decision, delivers it, and records the end. A new root
//! leader finishes whatever the old one left open; a participant holding a
//! prepared transaction for long asks the root and aborts if it's unknown.

use super::*;
use crate::fs::{check_name, FreedStripe, Inode, Kind, Prepared, TxnId, TxnOp, ALLOCATE};
use crate::shard::{fs_of, hash_bucket};
use crate::shardsvc::{EntryInfo, PrepareReq, TxnReq, TxnStatus};
use crate::{CloneReq, Mutated, NameReq, RenameReq};
use std::collections::HashSet;
use std::time::Instant;

/// Coordinator state on this server (soft: a new leader recovers from the log).
#[derive(Default)]
pub(super) struct CoordState {
    /// Transactions this process is running right now.
    active: std::sync::Mutex<HashSet<TxnId>>,
    seq: std::sync::atomic::AtomicU64,
    /// One directory move to a new parent at a time (cycle checks).
    dir_moves: tokio::sync::Mutex<()>,
    /// Participant side: when we first saw each prepared transaction.
    seen: std::sync::Mutex<BTreeMap<(GroupId, TxnId), Instant>>,
}

/// A participant holding a prepared transaction this long asks the root.
const PARTICIPANT_TIMEOUT: Duration = Duration::from_secs(10);

/// An error a participant or a read returned, as the client should see it.
fn fs_err(e: String) -> MetaError {
    for name in ["ENOENT", "EEXIST", "ENOTDIR", "EISDIR", "ENOTEMPTY", "EINVAL", "ENAMETOOLONG", "ESTALE", "EBUSY", "EOPNOTSUPP"] {
        if e.contains(name) {
            return MetaError::Fs(FsError::from_errno_name(name).unwrap());
        }
    }
    MetaError::Membership(e)
}

impl MetaNode {
    fn coord_root(&self) -> Result<(), MetaError> {
        if self.root.status().role != Role::Leader {
            return Err(self.root.not_leader());
        }
        Ok(())
    }

    async fn entry(&self, map: &ShardMap, parent: u64, name: &str) -> Result<Option<EntryInfo>, MetaError> {
        let path = format!("/entry/{parent}/{}", crate::node::encode(name));
        match self.get::<EntryInfo>(map, map.group_of(parent), &path).await {
            Ok(e) => Ok(Some(e)),
            Err(e) if e.contains("ENOENT") => Ok(None),
            Err(e) => Err(fs_err(e)),
        }
    }

    async fn inode_of(&self, map: &ShardMap, ino: u64) -> Result<Inode, MetaError> {
        self.get(map, map.group_of(ino), &format!("/inode/{ino}")).await.map_err(fs_err)
    }

    /// Run a planned transaction. Steps are grouped by participant in plan
    /// order; `ALLOCATE` in a `LinkEntry` means "the inode this transaction
    /// creates". Returns the created inode (if any) and the freed stripes.
    async fn run_txn(&self, map: &ShardMap, steps: Vec<(GroupId, TxnOp)>) -> Result<(Option<u64>, Vec<FreedStripe>), MetaError> {
        let mut plan: Vec<(GroupId, Vec<TxnOp>)> = Vec::new();
        for (g, op) in steps {
            match plan.iter_mut().find(|(x, _)| *x == g) {
                Some((_, ops)) => ops.push(op),
                None => plan.push((g, vec![op])),
            }
        }
        let term = self.root.status().term;
        let id = (term << 32) | (self.coord.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed) & 0xFFFF_FFFF);
        self.coord.active.lock().unwrap().insert(id);
        let r = self.run_txn_inner(map, id, plan).await;
        self.coord.active.lock().unwrap().remove(&id);
        r
    }

    async fn run_txn_inner(&self, map: &ShardMap, id: TxnId, plan: Vec<(GroupId, Vec<TxnOp>)>) -> Result<(Option<u64>, Vec<FreedStripe>), MetaError> {
        self.root.propose_op(Op::TxnBegin { id, plan: plan.clone(), now: crate::now_ns() }).await?;
        // Prepare in order, filling in the created inode.
        let mut created: Option<u64> = None;
        let mut failure: Option<MetaError> = None;
        for (g, ops) in &plan {
            let ops: Vec<TxnOp> = ops
                .iter()
                .cloned()
                .map(|o| match o {
                    TxnOp::LinkEntry { parent, name, ino: ALLOCATE, kind } => {
                        TxnOp::LinkEntry { parent, name, ino: created.unwrap_or(ALLOCATE), kind }
                    }
                    o => o,
                })
                .collect();
            match self.post::<_, Prepared>(map, *g, "/txn/prepare", &PrepareReq { id, ops }).await {
                Ok(p) => {
                    if let Some(c) = p.ops.iter().find_map(|o| o.created()) {
                        created = Some(c);
                    }
                }
                Err(e) => {
                    failure = Some(fs_err(e));
                    break;
                }
            }
        }
        let commit = failure.is_none();
        self.root.propose_op(Op::TxnDecide { id, commit }).await?;
        // The first decision recorded wins (recovery may have decided).
        let decided = self.root.txn_status(id).await?.decision.unwrap_or(false);
        let freed = self.deliver(map, id, &plan, decided, Duration::from_secs(10)).await;
        match (decided, failure) {
            (true, _) => Ok((created, freed.unwrap_or_default())),
            (false, Some(e)) => Err(e),
            (false, None) => Err(MetaError::Fs(FsError::Busy)),
        }
    }

    /// Send the decision to every participant (retrying for up to `patience`),
    /// then end the transaction. `None` if some participant couldn't be
    /// reached: recovery finishes it later.
    async fn deliver(&self, map: &ShardMap, id: TxnId, plan: &[(GroupId, Vec<TxnOp>)], commit: bool, patience: Duration) -> Option<Vec<FreedStripe>> {
        let deadline = Instant::now() + patience;
        let path = if commit { "/txn/commit" } else { "/txn/abort" };
        let mut freed = Vec::new();
        for (g, _) in plan {
            loop {
                match self.post::<_, Mutated>(map, *g, path, &TxnReq { id }).await {
                    Ok(m) => {
                        freed.extend(m.freed);
                        break;
                    }
                    Err(e) if Instant::now() < deadline => {
                        tracing::debug!(id, group = g, error = %e, "delivering transaction outcome; retrying");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(e) => {
                        tracing::warn!(id, group = g, error = %e, "transaction outcome not delivered; recovery will retry");
                        return None;
                    }
                }
            }
        }
        let _ = self.root.propose_op(Op::TxnEnd { id }).await;
        Some(freed)
    }

    /// Root leader: finish transactions no coordinator here is running
    /// (the previous leader's), and abort undecided ones.
    pub(super) async fn recover_txns(&self) {
        let map = self.root.local_global().await.map;
        for t in self.root.coordinating().await {
            if self.coord.active.lock().unwrap().contains(&t.id) {
                continue;
            }
            let commit = match t.decision {
                Some(c) => c,
                None => {
                    if self.root.propose_op(Op::TxnDecide { id: t.id, commit: false }).await.is_err() {
                        continue;
                    }
                    self.root.txn_status(t.id).await.ok().and_then(|s| s.decision).unwrap_or(false)
                }
            };
            tracing::info!(id = t.id, commit, "recovering transaction");
            let _ = self.deliver(&map, t.id, &t.plan, commit, Duration::from_secs(2)).await;
        }
    }

    /// Group leaders: transactions prepared here for long ask the root.
    pub(super) async fn check_prepared(&self) {
        let groups: Vec<(GroupId, Arc<MetaService>)> = std::iter::once((ROOT_GROUP, self.root.clone()))
            .chain(self.groups.read().unwrap().iter().map(|(&g, h)| (g, h.svc.clone())))
            .collect();
        let map = self.root.local_global().await.map;
        let mut live = HashSet::new();
        for (g, svc) in groups {
            if svc.status().role != Role::Leader {
                continue;
            }
            for p in svc.prepared().await {
                live.insert((g, p.id));
                let first = *self.coord.seen.lock().unwrap().entry((g, p.id)).or_insert_with(Instant::now);
                if first.elapsed() < PARTICIPANT_TIMEOUT {
                    continue;
                }
                let Ok(st) = self.get::<TxnStatus>(&map, ROOT_GROUP, &format!("/txn/status/{}", p.id)).await else { continue };
                let r = match (st.known, st.decision) {
                    (true, None) => continue, // the coordinator is still on it
                    (true, Some(true)) => svc.txn_commit(p.id).await,
                    _ => svc.txn_abort(p.id).await,
                };
                if let Err(e) = r {
                    tracing::debug!(group = g, id = p.id, error = %e, "resolving prepared transaction");
                }
            }
        }
        self.coord.seen.lock().unwrap().retain(|k, _| live.contains(k));
    }

    // ------------------------------------------------------------ ops

    /// Rename across groups (or any directory move in a split filesystem).
    pub async fn txn_rename(&self, r: RenameReq) -> Result<Mutated, MetaError> {
        self.coord_root()?;
        check_name(&r.new_name)?;
        let map = self.root.shard_map().await?;
        let src = self.entry(&map, r.parent, &r.name).await?.ok_or(FsError::NotFound)?;
        if fs_of(r.parent) != fs_of(r.new_parent) {
            return Err(MetaError::Fs(FsError::Invalid));
        }
        let moving_dir = src.kind == Kind::Dir && r.parent != r.new_parent;
        let _serial = if moving_dir { Some(self.coord.dir_moves.lock().await) } else { None };
        let dst = self.entry(&map, r.new_parent, &r.new_name).await?;
        if let Some(d) = dst {
            if d.ino == src.ino {
                return Ok(Mutated { inode: Some(self.inode_of(&map, src.ino).await?), freed: vec![] });
            }
            match (src.kind == Kind::Dir, d.kind == Kind::Dir) {
                (true, false) => return Err(MetaError::Fs(FsError::NotDir)),
                (false, true) => return Err(MetaError::Fs(FsError::IsDir)),
                _ => {}
            }
        }
        if moving_dir {
            // Can't move a directory into itself: walk up from the target.
            let mut x = r.new_parent;
            loop {
                if x == src.ino {
                    return Err(MetaError::Fs(FsError::Invalid));
                }
                let i = self.inode_of(&map, x).await?;
                if i.parent == x || x == crate::fs::ROOT {
                    break;
                }
                x = i.parent;
            }
        }
        let g = |ino| map.group_of(ino);
        let mut steps = vec![(g(r.parent), TxnOp::UnlinkEntry { parent: r.parent, name: r.name.clone(), ino: src.ino, kind: src.kind })];
        if let Some(d) = dst {
            steps.push((g(r.new_parent), TxnOp::UnlinkEntry { parent: r.new_parent, name: r.new_name.clone(), ino: d.ino, kind: d.kind }));
        }
        steps.push((g(r.new_parent), TxnOp::LinkEntry { parent: r.new_parent, name: r.new_name.clone(), ino: src.ino, kind: src.kind }));
        if let Some(d) = dst {
            steps.push((g(d.ino), TxnOp::DropInode { ino: d.ino }));
        }
        steps.push((g(src.ino), TxnOp::SetParent { ino: src.ino, parent: r.new_parent }));
        let (_, freed) = self.run_txn(&map, steps).await?;
        Ok(Mutated { inode: self.inode_of(&map, src.ino).await.ok(), freed })
    }

    async fn txn_remove(&self, r: NameReq, want: Kind) -> Result<Mutated, MetaError> {
        self.coord_root()?;
        let map = self.root.shard_map().await?;
        let e = self.entry(&map, r.parent, &r.name).await?.ok_or(FsError::NotFound)?;
        match (want == Kind::Dir, e.kind == Kind::Dir) {
            (false, true) => return Err(MetaError::Fs(FsError::IsDir)),
            (true, false) => return Err(MetaError::Fs(FsError::NotDir)),
            _ => {}
        }
        let steps = vec![
            (map.group_of(r.parent), TxnOp::UnlinkEntry { parent: r.parent, name: r.name.clone(), ino: e.ino, kind: e.kind }),
            (map.group_of(e.ino), TxnOp::DropInode { ino: e.ino }),
        ];
        let (_, freed) = self.run_txn(&map, steps).await?;
        Ok(Mutated { inode: None, freed })
    }

    pub async fn txn_unlink(&self, r: NameReq) -> Result<Mutated, MetaError> {
        self.txn_remove(r, Kind::File).await
    }

    pub async fn txn_rmdir(&self, r: NameReq) -> Result<Mutated, MetaError> {
        self.txn_remove(r, Kind::Dir).await
    }

    /// Mkdir in a split filesystem: the new directory goes to the bucket
    /// its (parent, name) hashes to, so trees spread over the groups.
    pub async fn txn_mkdir(&self, r: NameReq) -> Result<Mutated, MetaError> {
        self.coord_root()?;
        check_name(&r.name)?;
        let map = self.root.shard_map().await?;
        let fs = fs_of(r.parent);
        let target = map.group_of_bucket(fs, hash_bucket(r.parent, &r.name));
        let home = map.group_of(r.parent);
        if target == home {
            return self.post(&map, home, "/mkdir", &r).await.map_err(fs_err);
        }
        let steps = vec![
            (target, TxnOp::NewInode { ino: ALLOCATE, parent: r.parent, name: r.name.clone(), kind: Kind::Dir, mode: r.mode, layout: None }),
            (home, TxnOp::LinkEntry { parent: r.parent, name: r.name.clone(), ino: ALLOCATE, kind: Kind::Dir }),
        ];
        let (ino, _) = self.run_txn(&map, steps).await?;
        let ino = ino.ok_or(MetaError::Fs(FsError::Invalid))?;
        Ok(Mutated { inode: self.inode_of(&map, ino).await.ok(), freed: vec![] })
    }

    /// Clone whose source and destination directory are in different groups.
    pub async fn txn_clone(&self, r: CloneReq) -> Result<Mutated, MetaError> {
        self.coord_root()?;
        check_name(&r.name)?;
        let map = self.root.shard_map().await?;
        let steps = vec![
            (map.group_of(r.src), TxnOp::CloneInode { ino: ALLOCATE, src: r.src, snapshot: r.snapshot.clone(), mode: r.mode }),
            (map.group_of(r.parent), TxnOp::LinkEntry { parent: r.parent, name: r.name.clone(), ino: ALLOCATE, kind: Kind::File }),
        ];
        let (ino, _) = self.run_txn(&map, steps).await?;
        let ino = ino.ok_or(MetaError::Fs(FsError::Invalid))?;
        Ok(Mutated { inode: self.inode_of(&map, ino).await.ok(), freed: vec![] })
    }
}
