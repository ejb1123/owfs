//! Per-group service calls and routes for sharding: the root's routing
//! table and group registry, global-state sync, and the bucket moves a
//! group takes part in. The cluster-level orchestration (hosting groups,
//! driving moves) lives in `node`.

use crate::fs::{BucketPart, FsError, Kind, Op, Prepared, TxnId, TxnOp, ALLOCATE_NODE};
use crate::shard::{Buckets, Global, GroupId, ShardMap, ROOT_GROUP};
use crate::access::Access::{Cluster, Read};
use crate::{Caller, MetaError, MetaService, Mutated};
use axum::{
    extract::State,
    routing::{get, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BucketsReq {
    pub fs: u32,
    pub buckets: Buckets,
}

/// `GET /shard/load`: writes this group's leader has committed per bucket
/// since it started. Counters only go up while the same server leads, so
/// a rate is the difference of two answers from the same `server`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketLoad {
    pub group: GroupId,
    /// Raft id of the answering leader.
    pub server: u32,
    /// (fs, bucket, writes), buckets with no writes left out.
    pub buckets: Vec<(u32, u16, u64)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupCreateReq {
    /// Server URLs (each must be a member of the root group).
    pub members: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupMembersReq {
    pub id: GroupId,
    pub members: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MoveReq {
    pub id: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MoveBeginReq {
    pub fs: u32,
    pub buckets: Buckets,
    pub from: GroupId,
    pub to: GroupId,
}

impl MetaService {
    /// This replica's group.
    pub fn group(&self) -> GroupId {
        self.raft.group
    }

    /// Global state as this replica has applied it (no leader check: the
    /// node's hosting loop reads its local root replica).
    pub async fn local_global(&self) -> Global {
        self.fs.lock().await.global()
    }

    /// Global state (root: authoritative), from the leader.
    pub async fn global(&self) -> Result<Global, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.global())
    }

    pub async fn shard_map(&self) -> Result<ShardMap, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.shard_map().clone())
    }

    /// The routing table as tenant `t` sees it: its filesystems only.
    pub async fn shard_map_for_tenant(&self, t: u32) -> Result<ShardMap, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        let own = fs.tenancy().filesystems().into_iter().filter(|f| f.tenant == t).map(|f| f.id).collect();
        Ok(fs.shard_map().for_filesystems(&own))
    }

    /// Adopt the root's global state (non-root leader). No-op if current.
    pub async fn global_sync(&self, global: Global) -> Result<(), MetaError> {
        if self.fs.lock().await.global().epoch >= global.epoch {
            return Ok(());
        }
        match self.propose(Op::GlobalSync { global }).await {
            Ok(_) | Err(MetaError::Fs(FsError::Stale)) => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn root_only(&self) -> Result<(), MetaError> {
        if self.raft.group == ROOT_GROUP {
            Ok(())
        } else {
            Err(MetaError::Fs(FsError::WrongGroup))
        }
    }

    /// Root: register a new group hosted on `members` (server URLs, each a
    /// member of the root group). Returns its id.
    pub async fn group_create(&self, members: Vec<String>) -> Result<GroupId, MetaError> {
        self.root_only()?;
        let members: Vec<String> = members.into_iter().map(|m| m.trim_end_matches('/').to_string()).collect();
        let root: Vec<String> = self.core.lock().unwrap().config.iter().map(|m| m.url.clone()).collect();
        if let Some(m) = members.iter().find(|m| !root.contains(m)) {
            return Err(MetaError::Membership(format!(
                "{m} isn't a member of the root group: add it first (owfsctl meta add {m} --learner)"
            )));
        }
        let before = self.fs.lock().await.shard_map().next_group;
        self.propose(Op::GroupCreate { id: ALLOCATE_NODE, members: members.clone() }).await?;
        let fs = self.fs.lock().await;
        // The id it got: the first group at or after `before` with these members.
        Ok(fs
            .shard_map()
            .groups
            .iter()
            .filter(|(&g, i)| g >= before && i.initial == members)
            .map(|(&g, _)| g)
            .next()
            .unwrap_or(before))
    }

    pub async fn group_members(&self, id: GroupId, members: Vec<String>) -> Result<Mutated, MetaError> {
        self.root_only()?;
        self.propose(Op::GroupMembers { id, members }).await
    }

    pub async fn move_begin(&self, r: MoveBeginReq) -> Result<u64, MetaError> {
        self.root_only()?;
        let next = self.fs.lock().await.shard_map().next_move;
        self.propose(Op::MoveBegin { id: 0, fs: r.fs, buckets: r.buckets, from: r.from, to: r.to }).await?;
        Ok(next)
    }

    pub async fn move_step(&self, op: Op) -> Result<(), MetaError> {
        self.root_only()?;
        self.propose(op).await.map(|_| ())
    }

    pub async fn bucket_op(&self, op: Op) -> Result<(), MetaError> {
        self.propose(op).await.map(|_| ())
    }

    /// Buckets plus every bucket sharing a clone family with them.
    pub async fn bucket_closure(&self, fs: u32, buckets: &Buckets) -> Result<Buckets, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.clone_closure(fs, buckets))
    }

    /// Export frozen buckets (leader, after `BucketFreeze` committed).
    pub async fn bucket_export(&self, fs: u32, buckets: &Buckets) -> Result<Vec<BucketPart>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.export_buckets(fs, buckets, EXPORT_PART_INODES))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareReq {
    pub id: TxnId,
    pub ops: Vec<TxnOp>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TxnReq {
    pub id: TxnId,
}

/// What a directory entry points at (the inode may live in another group).
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct EntryInfo {
    pub ino: u64,
    pub kind: Kind,
}

/// Root: where a transaction stands (`known: false`: it has ended, or never
/// began; either way a participant still holding it must abort).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TxnStatus {
    pub known: bool,
    pub decision: Option<bool>,
}

impl MetaService {
    /// Participant: prepare (idempotent). Returns the ops with inode numbers
    /// resolved.
    pub async fn txn_prepare(&self, id: TxnId, ops: Vec<TxnOp>) -> Result<Prepared, MetaError> {
        self.propose(Op::TxnPrepare { id, ops }).await?;
        let fs = self.fs.lock().await;
        // Committed already (a retry after the decision): nothing to report.
        Ok(fs.prepared_txn(id).cloned().unwrap_or(Prepared { id, ops: vec![] }))
    }

    pub async fn txn_commit(&self, id: TxnId) -> Result<Mutated, MetaError> {
        self.propose(Op::TxnCommit { id, now: crate::now_ns() }).await
    }

    pub async fn txn_abort(&self, id: TxnId) -> Result<Mutated, MetaError> {
        self.propose(Op::TxnAbort { id }).await
    }

    /// Root: the recorded state of a transaction.
    pub async fn txn_status(&self, id: TxnId) -> Result<TxnStatus, MetaError> {
        self.root_only()?;
        self.check_read()?;
        let fs = self.fs.lock().await;
        Ok(match fs.coord_txn(id) {
            Some(t) => TxnStatus { known: true, decision: t.decision },
            None => TxnStatus { known: false, decision: None },
        })
    }

    /// A directory entry, even if its inode lives in another group.
    pub async fn entry(&self, parent: u64, name: &str) -> Result<EntryInfo, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        fs.check_read(parent)?;
        let e = fs.readdir(parent)?.into_iter().find(|e| e.name == name).ok_or(FsError::NotFound)?;
        Ok(EntryInfo { ino: e.ino, kind: e.kind })
    }

    /// Prepared transactions here (for the participant timeout).
    pub async fn prepared(&self) -> Vec<Prepared> {
        self.fs.lock().await.prepared()
    }

    /// Root: transactions being coordinated (for recovery).
    pub async fn coordinating(&self) -> Vec<crate::fs::CoordTxn> {
        self.fs.lock().await.coordinating()
    }

    pub(crate) async fn propose_op(&self, op: Op) -> Result<Mutated, MetaError> {
        self.propose(op).await
    }

    /// A write to `ino`'s bucket committed with this server leading.
    pub(crate) fn note_write(&self, ino: u64) {
        let key = (crate::shard::fs_of(ino), crate::shard::bucket_of(ino));
        *self.load.lock().unwrap().entry(key).or_default() += 1;
    }

    /// Leader: write counts per bucket (see `BucketLoad`).
    pub fn bucket_load(&self) -> Result<BucketLoad, MetaError> {
        self.check_read()?;
        let mut buckets: Vec<_> = self.load.lock().unwrap().iter().map(|(&(f, b), &n)| (f, b, n)).collect();
        buckets.sort_unstable();
        Ok(BucketLoad { group: self.group(), server: self.status().id, buckets })
    }
}

/// Inodes per `BucketImport` log entry (keeps entries well below a MiB for
/// ordinary files and directories).
pub const EXPORT_PART_INODES: usize = 1000;

type Svc = State<Arc<MetaService>>;
type R<T> = Result<Json<T>, MetaError>;

pub(crate) fn routes() -> Router<Arc<MetaService>> {
    Router::new()
        .route("/global", get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.global().await?))
            }))
        // Tenant hosts route with it too (a sharded cluster would otherwise
        // send every request to the root): they get only their own
        // filesystems' placement (`ShardMap::for_filesystems`).
        .route("/shard/map", get(|State(s): Svc, c: Caller| async move {
                match c.0.tenant() {
                    None => {
                        s.allow(&c, Cluster).await?;
                        R::Ok(Json(s.shard_map().await?))
                    }
                    Some(t) => {
                        s.allow(&c, crate::access::Access::TenantRead(t)).await?;
                        R::Ok(Json(s.shard_map_for_tenant(t).await?))
                    }
                }
            }))
        .route("/shard/load", get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.bucket_load()?))
            }))
        .route(
            "/shard/group/create",
            post(|State(s): Svc, c: Caller, Json(r): Json<GroupCreateReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.group_create(r.members).await?)) }),
        )
        .route(
            "/shard/group/members",
            post(|State(s): Svc, c: Caller, Json(r): Json<GroupMembersReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.group_members(r.id, r.members).await?)) }),
        )
        .route(
            "/shard/move/begin",
            post(|State(s): Svc, c: Caller, Json(r): Json<MoveBeginReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.move_begin(r).await?)) }),
        )
        .route(
            "/shard/move/commit",
            post(|State(s): Svc, c: Caller, Json(r): Json<MoveReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.move_step(Op::MoveCommit { id: r.id }).await?)) }),
        )
        .route(
            "/shard/move/abort",
            post(|State(s): Svc, c: Caller, Json(r): Json<MoveReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.move_step(Op::MoveAbort { id: r.id }).await?)) }),
        )
        .route(
            "/shard/move/end",
            post(|State(s): Svc, c: Caller, Json(r): Json<MoveReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.move_step(Op::MoveEnd { id: r.id }).await?)) }),
        )
        .route(
            "/bucket/freeze",
            post(|State(s): Svc, c: Caller, Json(r): Json<BucketsReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.bucket_op(Op::BucketFreeze { fs: r.fs, buckets: r.buckets }).await?))
            }),
        )
        .route(
            "/bucket/unfreeze",
            post(|State(s): Svc, c: Caller, Json(r): Json<BucketsReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.bucket_op(Op::BucketUnfreeze { fs: r.fs, buckets: r.buckets }).await?))
            }),
        )
        .route(
            "/bucket/drop",
            post(|State(s): Svc, c: Caller, Json(r): Json<BucketsReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.bucket_op(Op::BucketDrop { fs: r.fs, buckets: r.buckets }).await?))
            }),
        )
        .route(
            "/bucket/activate",
            post(|State(s): Svc, c: Caller, Json(r): Json<BucketsReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.bucket_op(Op::BucketActivate { fs: r.fs, buckets: r.buckets }).await?))
            }),
        )
        .route(
            "/bucket/import",
            post(|State(s): Svc, c: Caller, Json(p): Json<BucketPart>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.bucket_op(Op::BucketImport { part: Box::new(p) }).await?))
            }),
        )
        .route(
            "/bucket/export",
            post(|State(s): Svc, c: Caller, Json(r): Json<BucketsReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.bucket_export(r.fs, &r.buckets).await?)) }),
        )
        .route(
            "/txn/prepare",
            post(|State(s): Svc, c: Caller, Json(r): Json<PrepareReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.txn_prepare(r.id, r.ops).await?)) }),
        )
        .route("/txn/commit", post(|State(s): Svc, c: Caller, Json(r): Json<TxnReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.txn_commit(r.id).await?)) }))
        .route("/txn/abort", post(|State(s): Svc, c: Caller, Json(r): Json<TxnReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.txn_abort(r.id).await?)) }))
        .route(
            "/txn/status/{id}",
            get(|State(s): Svc, c: Caller, axum::extract::Path(id): axum::extract::Path<TxnId>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.txn_status(id).await?))
            }),
        )
        .route(
            "/entry/{parent}/{name}",
            get(|State(s): Svc, c: Caller, axum::extract::Path((p, n)): axum::extract::Path<(u64, String)>| async move {
                s.allow(&c, Read(p)).await?;
                R::Ok(Json(s.entry(p, &n).await?))
            }),
        )
        .route(
            "/bucket/closure",
            post(|State(s): Svc, c: Caller, Json(r): Json<BucketsReq>| async move {
                s.allow(&c, Cluster).await?; R::Ok(Json(s.bucket_closure(r.fs, &r.buckets).await?)) }),
        )
}
