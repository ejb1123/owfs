//! owfs metadata service: the namespace (`fs`) as a deterministic state
//! machine, its log journaled on a raw device (`journal`) and replicated
//! across metadata servers with Raft (`raft`), served over HTTP/JSON.
//!
//! Mutation path: the leader appends the Op to its log, replicates it, and
//! once a majority has it durably (commit), every replica applies it in log
//! order. The client is answered after its entry is committed and applied.
//! Reads are served by the leader. A standalone server is a cluster of one.
//!
//! Volumes for block devices / Proxmox are plain files under a reserved
//! directory, so they need nothing special here.

pub mod events;
pub mod acl;
pub mod files_api;
pub mod fs;
pub mod posix_api;
pub mod journal;
pub mod metrics;
pub mod offline;
pub mod lock_api;
pub mod locks;
pub mod raft;
pub mod tenancy;
pub mod access;

pub use access::Caller;
pub mod node;
pub mod shard;
pub mod shardsvc;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use fs::{
    DirEntry, FreedStripe, Fs, FsError, Inode, Layout, NodeInfo, NodeState, Op, SnapshotInfo, StripeLoc, StripeWrite, ALLOCATE, ALLOCATE_NODE,
};
use events::{EventPage, NewEvent, Severity};
use raft::{Core, Entry, RaftConfig};
use journal::{Journal, JournalError};
use owfs_blockio::ioq::IoEngine;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;

/// Cluster settings handed to clients: the EC layout for new files and the
/// chunk server registry (journaled, so it survives restarts).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConfig {
    pub layout: Layout,
    pub nodes: Vec<NodeInfo>,
}

#[derive(Debug, Error)]
pub enum MetaError {
    #[error(transparent)]
    Fs(#[from] FsError),
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// Ask the leader instead (its URL, if known).
    #[error("not the metadata leader (leader: {0:?})")]
    NotLeader(Option<String>),
    /// Version/upgrade problem, with a message for the operator.
    #[error("{0}")]
    Upgrade(String),
    /// A request that can't be served as asked (e.g. a layout the cluster
    /// can't place), with a message for the operator. HTTP 422 `EINVAL: ...`.
    #[error("{0}")]
    Invalid(String),
    /// A membership change was refused (message for the operator).
    #[error("{0}")]
    Membership(String),
    /// The directory entry points at an inode in another metadata group:
    /// ask that group for inode `0`.
    #[error("inode {0} lives in another metadata group")]
    Remote(u64),
}

pub struct MetaService {
    fs: tokio::sync::Mutex<Fs>,
    journal: Journal,
    layout: Layout,
    leases: std::sync::Mutex<HashMap<u64, WriteLease>>,
    /// Client sessions and file locks (soft state, see lock_api).
    locks: lock_api::LockService,
    started: std::sync::Mutex<Instant>,
    raft: RaftConfig,
    core: std::sync::Mutex<Core>,
    /// Serializes log appends so journal seq == Raft index.
    append_lock: tokio::sync::Mutex<()>,
    /// Proposals waiting for their entry to commit: index -> (term, reply).
    #[allow(clippy::type_complexity)]
    waiters: std::sync::Mutex<HashMap<u64, (u64, tokio::sync::oneshot::Sender<Result<Mutated, FsError>>)>>,
    replicate: Arc<tokio::sync::Notify>,
    http: reqwest::Client,
    /// Latest snapshot (index, term, blob) for InstallSnapshot.
    #[allow(clippy::type_complexity)]
    snapshot_blob: std::sync::Mutex<Option<(u64, u64, Arc<String>)>>,
    compact_lock: tokio::sync::Mutex<()>,
    /// Set when the replicated log needs a newer build: no applying, serving
    /// or leading from then on.
    halted: std::sync::Mutex<Option<String>>,
    /// Metrics (`GET /metrics`).
    pub(crate) obs: Arc<metrics::MetaMetrics>,
    /// Lease takeovers to record as events: (ino, old holder, new holder).
    pending_takeovers: std::sync::Mutex<Vec<(u64, String, String)>>,
    /// Non-root groups: events waiting to be forwarded to the root's log.
    forward_events: std::sync::Mutex<Vec<NewEvent>>,
    /// Members that have a replicator task running.
    replicators: std::sync::Mutex<std::collections::HashSet<u32>>,
    /// One membership change at a time.
    conf_lock: tokio::sync::Mutex<()>,
    /// Buckets that started being served here recently (fs, buckets,
    /// when): leases held elsewhere may still be live, so only renewals
    /// are granted for one TTL (like after a leader change).
    moved_in: std::sync::Mutex<Vec<(u32, shard::Buckets, Instant)>>,
    /// Writes committed through this server as leader, per (fs, bucket),
    /// since it started (soft state, for `GET /shard/load`).
    load: std::sync::Mutex<HashMap<(u32, u16), u64>>,
}

/// What replaying a journal yields: the snapshot (if any) and the entries after it.
struct Replayed {
    snapshot: Option<(u64, raft::SnapshotBlob, String)>,
    entries: Vec<Entry>,
}

/// Exclusive write lease on a file/volume (soft state, not journaled).
struct WriteLease {
    holder: String,
    expires: Instant,
    /// Another client asked for the lease: the holder should flush and
    /// release (cooperative handover, e.g. VM live migration).
    wanted_by: Option<String>,
    /// Not taken yet: held for `holder` after a handover it asked for.
    reserved: bool,
}

/// How long a lease lives without renewal. Holders renew every TTL/3.
pub const LEASE_TTL: Duration = Duration::from_secs(10);
/// After a cooperative handover the lease is kept for the client that asked
/// for it this long. Without it, the releasing client (whose next write is
/// usually queued behind the handover) takes it straight back, and a waiter
/// polling every 200 ms can be starved for good.
pub const HANDOVER_HOLD: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseReq {
    pub ino: u64,
    pub holder: String,
    /// Holder believes it already holds the lease (renewal, or re-claiming
    /// after a metadata restart).
    #[serde(default)]
    pub renewal: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseResp {
    /// Someone else wants to write: flush and release when idle.
    pub release_requested: bool,
    /// The lease generation to send as `fence` with commits (at
    /// `LEVEL_FENCING`; absent below it, or for an inode that doesn't exist).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gen: Option<u64>,
}

pub(crate) fn now_ns() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as i64
}

/// Result of a mutation: the affected inode (if it still exists) and stripe
/// versions that are no longer referenced, whose shards the caller should
/// delete from the chunk servers. (If the caller crashes first, scrub
/// collects them as orphans.)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mutated {
    pub inode: Option<Inode>,
    pub freed: Vec<FreedStripe>,
}

/// Apply one committed op to the namespace. Deterministic: every replica
/// gets the same result (including the same "failed" result for an op that
/// became invalid between proposal and commit).
pub(crate) fn apply_op(fs: &mut Fs, op: Op) -> Result<Mutated, FsError> {
    let op = fs.resolve_ids(op);
    fs.check(&op)?;
    let freed = fs.apply(&op);
    let target = match &op {
        Op::Mkdir { ino, .. }
        | Op::Create { ino, .. }
        | Op::SetAttr { ino, .. }
        | Op::CommitStripes { ino, .. }
        | Op::WalStart { ino, .. }
        | Op::UpdatePlacement { ino, .. }
        | Op::Snapshot { ino, .. }
        | Op::DeleteSnapshot { ino, .. }
        | Op::Rollback { ino, .. }
        | Op::Clone { ino, .. }
        | Op::SegInit { ino }
        | Op::EpochStart { ino, .. }
        | Op::UpdateEpochPlacement { ino, .. }
        | Op::EpochFree { ino, .. }
        | Op::SegSnapshot { ino, .. }
        | Op::SegSnapshotDelete { ino, .. }
        | Op::MapCheckpoint { ino, .. }
        | Op::SetReduce { ino, .. }
        | Op::LeaseFence { ino, .. }
        | Op::UpdateWalPlacement { ino, .. }
        | Op::MkNode { ino, .. }
        | Op::Link { ino, .. }
        | Op::SetAttrs { ino, .. }
        | Op::SetXattr { ino, .. }
        | Op::RemoveXattr { ino, .. }
        | Op::SetVolumeKeys { ino, .. }
        | Op::TierPolicySet { ino, .. }
        | Op::SetRemoteBase { ino, .. } => Some(*ino),
        Op::Reap { .. } | Op::Orphan { .. } => None,
        Op::FlogCreate { ino, .. } | Op::FileWrite { ino, .. } | Op::FilePunch { ino, .. } | Op::FileRelocate { ino, .. } => Some(*ino),
        Op::Rename { new_parent, new_name, .. } | Op::Rename2 { new_parent, new_name, .. } => {
            fs.lookup(*new_parent, new_name).ok().map(|i| i.ino)
        }
        Op::Unlink { .. } | Op::Rmdir { .. } | Op::AddNode { .. } | Op::SetNodeState { .. }
        | Op::SetNodeDomain { .. }
        | Op::SetNodeDrain { .. }
        | Op::RemoveNode { .. }
        | Op::SetNodeDrive { .. }
        | Op::EjectNode { .. }
        | Op::SetNodeHold { .. }
        | Op::SetEjectPolicy { .. }
        | Op::Noop
        | Op::SetLevel { .. }
        | Op::Event { .. }
        | Op::ConfChange { .. }
        | Op::TenantCreate { .. }
        | Op::TenantUpdate { .. }
        | Op::TenantDelete { .. }
        | Op::FsUpdate { .. }
        | Op::FsDelete { .. }
        | Op::CredCreate { .. }
        | Op::CredDelete { .. }
        | Op::FsSetKeys { .. } => None,
        | Op::TierTargetSet { .. }
        | Op::TierCopied { .. }
        | Op::TierRelease { .. }
        | Op::TierRehydrate { .. } => None,
        Op::FsCreate { id, .. } => Some(tenancy::fs_root(*id)),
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
        | Op::TxnEnd { .. } => None,
    };
    Ok(Mutated { inode: target.and_then(|i| fs.get(i).ok().cloned()), freed })
}

impl MetaService {
    /// Standalone server, fresh journal, registering `chunkservers`.
    pub async fn format(io: IoEngine, layout: Layout, chunkservers: &[String]) -> Result<Self, MetaError> {
        let svc = Self::load(Journal::format(io).await?, layout, RaftConfig::standalone(), Replayed { snapshot: None, entries: vec![] })
            .await;
        *svc.started.lock().unwrap() = Instant::now() - LEASE_TTL; // fresh cluster: no grace
        for url in chunkservers {
            svc.add_node(url).await?;
        }
        // A new cluster starts with every feature this build has.
        svc.raise_level(None).await?;
        Ok(svc)
    }

    /// Standalone server from an existing journal.
    pub async fn open(io: IoEngine, layout: Layout) -> Result<Self, MetaError> {
        Self::open_with(io, layout, RaftConfig::standalone()).await
    }

    /// Standalone server from an existing journal, with a custom config.
    pub async fn open_with(io: IoEngine, layout: Layout, raft: RaftConfig) -> Result<Self, MetaError> {
        let (journal, replayed) = Self::replay(io).await?;
        let svc = Self::load(journal, layout, raft, replayed).await;
        svc.check_level().await?;
        Ok(svc)
    }

    /// Start a (possibly replicated) server and its Raft background tasks.
    pub async fn start(io: IoEngine, layout: Layout, raft: RaftConfig, format: bool) -> Result<Arc<Self>, MetaError> {
        let (journal, replayed) = if format {
            (Journal::format(io).await?, Replayed { snapshot: None, entries: vec![] })
        } else {
            Self::replay(io).await?
        };
        let svc = Arc::new(Self::load(journal, layout, raft, replayed).await);
        svc.check_level().await?;
        // Elections, heartbeats, and a replicator per other member (also for
        // a standalone server, which may get members added later).
        tokio::spawn(raft::ticker(Arc::downgrade(&svc)));
        Ok(svc)
    }

    async fn replay(io: IoEngine) -> Result<(Journal, Replayed), MetaError> {
        let mut r = Replayed { snapshot: None, entries: Vec::new() };
        let journal = Journal::open(io, |seq, rec| {
            match rec {
                journal::Record::Snapshot(b) => {
                    let text = String::from_utf8(b.to_vec()).map_err(|e| e.to_string())?;
                    let blob: raft::SnapshotBlob = serde_json::from_str(&text).map_err(|e| e.to_string())?;
                    r.snapshot = Some((seq, blob, text));
                }
                journal::Record::Entry(b) => r.entries.push(serde_json::from_slice::<Entry>(b).map_err(|e| e.to_string())?),
            }
            Ok(())
        })
        .await?;
        Ok((journal, r))
    }

    async fn load(journal: Journal, layout: Layout, raft: RaftConfig, replayed: Replayed) -> Self {
        let hs = journal.hard_state().await;
        let (mut fs, snap_index, snap_term, snap_members, blob) = match replayed.snapshot {
            Some((index, blob, text)) => {
                (Fs::restore(blob.fs), index, blob.term, blob.members, Some((index, blob.term, Arc::new(text))))
            }
            None => (Fs::new_group(raft.group), 0, 0, None, None),
        };
        let mut core = Core::new(&raft, snap_index, snap_term, snap_members, replayed.entries, hs);
        // Rebuild the namespace from entries known to be committed; the rest
        // are applied once the leader confirms them.
        for i in snap_index + 1..=core.commit {
            let _ = apply_op(&mut fs, core.entry(i).op.clone());
        }
        core.applied = core.commit;
        let http = owfs_auth::http_builder().build().expect("http client");
        Self {
            fs: tokio::sync::Mutex::new(fs),
            journal,
            layout,
            leases: Default::default(),
            locks: Default::default(),
            started: std::sync::Mutex::new(Instant::now()),
            raft,
            core: std::sync::Mutex::new(core),
            append_lock: Default::default(),
            waiters: Default::default(),
            replicate: Default::default(),
            http,
            snapshot_blob: std::sync::Mutex::new(blob),
            compact_lock: Default::default(),
            halted: Default::default(),
            obs: Default::default(),
            pending_takeovers: Default::default(),
            forward_events: Default::default(),
            replicators: Default::default(),
            conf_lock: Default::default(),
            moved_in: Default::default(),
            load: Default::default(),
        }
    }

    /// Refuse to run on metadata raised to a level this build doesn't know
    /// (someone downgraded the binary after `owfsctl cluster upgrade`).
    async fn check_level(&self) -> Result<(), MetaError> {
        let level = self.fs.lock().await.level();
        if level > self.raft.max_level {
            return Err(MetaError::Upgrade(format!(
                "metadata is at cluster level {level}, this owfs-meta supports up to {}: install a newer owfs",
                self.raft.max_level
            )));
        }
        Ok(())
    }

    /// Why this server stopped applying the log, if it did.
    pub fn halted(&self) -> Option<String> {
        self.halted.lock().unwrap().clone()
    }

    /// Current cluster feature level as applied locally (no leader check).
    pub async fn fs_level(&self) -> u32 {
        self.fs.lock().await.level()
    }

    /// Cluster feature level, and what each metadata server supports
    /// (`None` = unreachable).
    pub async fn level_info(&self) -> Result<LevelInfo, MetaError> {
        self.check_read()?;
        let level = self.fs.lock().await.level();
        let mut servers = Vec::new();
        let (members, me) = {
            let c = self.core.lock().unwrap();
            (c.config.clone(), c.me())
        };
        let mut asks = tokio::task::JoinSet::new();
        for m in members {
            if Some(m.id) == me {
                servers.push(ServerLevel {
                    id: m.id,
                    url: Some(m.url).filter(|u| !u.is_empty()),
                    max_level: Some(self.raft.max_level),
                    build: Some(owfs_core::format::BUILD.into()),
                });
                continue;
            }
            let (http, url, id) = (self.http.clone(), m.url, m.id);
            asks.spawn(async move {
                let st = async {
                    let r = http.get(format!("{url}/raft/status")).timeout(Duration::from_secs(2)).send().await.ok()?;
                    r.json::<raft::RaftStatus>().await.ok()
                }
                .await;
                ServerLevel { id, url: Some(url), max_level: st.as_ref().map(|s| s.max_level), build: st.and_then(|s| s.build) }
            });
        }
        while let Some(r) = asks.join_next().await {
            if let Ok(s) = r {
                servers.push(s);
            }
        }
        servers.sort_by_key(|s| s.id);
        Ok(LevelInfo { level, max_level: self.raft.max_level, servers })
    }

    /// Raise the cluster feature level to `target` (default: the highest
    /// every metadata server supports). Refused unless *all* servers are
    /// reachable and support it, so no server is left unable to replay the
    /// log. Idempotent.
    pub async fn raise_level(&self, target: Option<u32>) -> Result<LevelInfo, MetaError> {
        let info = self.level_info().await?;
        let mut common = u32::MAX;
        for s in &info.servers {
            match s.max_level {
                Some(m) => common = common.min(m),
                None => {
                    return Err(MetaError::Upgrade(format!(
                        "metadata server {} ({}) is unreachable: every server must be up and upgraded first",
                        s.id,
                        s.url.as_deref().unwrap_or("?")
                    )))
                }
            }
        }
        let target = target.unwrap_or(common);
        if target > common {
            return Err(MetaError::Upgrade(format!(
                "level {target} requested but some metadata server supports only {common}: upgrade it first"
            )));
        }
        if target <= info.level {
            return Ok(info); // already there
        }
        match self.propose(Op::SetLevel { level: target }).await {
            Ok(_) => {
                let msg = format!("cluster feature level raised from {} to {target}", info.level);
                self.record(NewEvent::new(Severity::Info, events::kind::LEVEL_RAISED, &self.source(), msg)).await;
            }
            Err(MetaError::Fs(FsError::Invalid)) => {} // raced with another raise
            Err(e) => return Err(e),
        }
        tracing::info!(from = info.level, to = target, "cluster feature level raised");
        self.level_info().await
    }

    pub async fn config(&self) -> Result<ClusterConfig, MetaError> {
        self.check_read()?;
        Ok(ClusterConfig { layout: self.layout, nodes: self.fs.lock().await.nodes() })
    }

    async fn mutate(&self, op: impl FnOnce(i64) -> Op) -> Result<Mutated, MetaError> {
        let mut op = op(now_ns());
        // Below LEVEL_FENCING no server checks fences, and an old one
        // couldn't: send the op unfenced (today's behaviour).
        if op.fence().is_some() && self.fs.lock().await.level() < fs::LEVEL_FENCING {
            op = op.without_fence();
        }
        // Same for per-shard CRCs: recorded only once every server keeps them.
        if op.has_crcs() && self.fs.lock().await.level() < fs::LEVEL_STRIPE_CRC {
            op = op.without_crcs();
        }
        let (kind, t) = (op.kind_name(), owfs_metrics::Timer::start());
        let r = self.propose(op).await;
        self.obs.proposal(kind, t, r.is_ok());
        r
    }

    /// Metrics of this server (its registry is what `/metrics` renders,
    /// together with the process-wide one).
    pub fn metrics(&self) -> &metrics::MetaMetrics {
        &self.obs
    }

    /// "meta-<id>": the `source` of events this server records.
    fn source(&self) -> String {
        format!("meta-{}", self.raft.id)
    }

    /// Append an event to the cluster event log (`POST /events`). The
    /// leader fills in `time` when it's 0. Refused (ENOTSUP) below
    /// `events::LEVEL_EVENTS`, EINVAL when over the size limits.
    pub async fn post_event(&self, mut ev: NewEvent) -> Result<u64, MetaError> {
        if ev.time == 0 {
            ev.time = now_ns() / 1_000_000_000;
        }
        self.mutate(|_| Op::Event { ev }).await?;
        Ok(self.fs.lock().await.counts().event_seq)
    }

    /// Best effort: record an event this server noticed; failures are
    /// counted and logged, never returned.
    pub(crate) async fn record(&self, ev: NewEvent) {
        if self.fs.lock().await.level() < events::LEVEL_EVENTS {
            return;
        }
        // The event log lives in the root group: other groups hand their
        // events to the node, which forwards them (see `node`).
        if self.raft.group != shard::ROOT_GROUP {
            let mut q = self.forward_events.lock().unwrap();
            if q.len() < 1000 {
                q.push(ev);
            }
            return;
        }
        if let Err(e) = self.post_event(ev.clone()).await {
            self.obs.events_failed.inc();
            tracing::debug!(error = %e, kind = %ev.kind, "event not recorded");
        }
    }

    /// Events a non-root group recorded, for the node to forward.
    pub fn take_forward_events(&self) -> Vec<NewEvent> {
        std::mem::take(&mut *self.forward_events.lock().unwrap())
    }

    /// Up to `limit` events after `since` (oldest first).
    pub async fn events(&self, since: u64, limit: usize) -> Result<EventPage, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        let (events, last_seq) = fs.events(since, limit.min(events::EVENT_CAP));
        Ok(EventPage { events, last_seq, enabled: fs.level() >= events::LEVEL_EVENTS })
    }

    /// This server just won an election (called from the Raft loop after
    /// its first entry committed).
    pub(crate) async fn on_elected(&self, term: u64) {
        self.obs.elections_won.inc();
        let msg = format!("metadata server {} elected leader for term {term}", self.raft.id);
        self.record(NewEvent::new(Severity::Info, events::kind::LEADER_ELECTED, &self.source(), msg)).await;
    }

    pub async fn get(&self, ino: u64) -> Result<Inode, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        fs.check_read(ino)?;
        Ok(fs.get(ino)?.clone())
    }
    /// `MetaError::Remote(ino)` if the entry's inode lives in another group.
    pub async fn lookup(&self, parent: u64, name: &str) -> Result<Inode, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        fs.check_read(parent)?;
        if let Some(ino) = fs.remote_child(parent, name) {
            return Err(MetaError::Remote(ino));
        }
        Ok(fs.lookup(parent, name)?.clone())
    }
    pub async fn readdir(&self, ino: u64) -> Result<Vec<DirEntry>, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        fs.check_read(ino)?;
        Ok(fs.readdir(ino)?)
    }

    pub async fn mkdir(&self, parent: u64, name: &str, mode: u32) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::Mkdir { parent, name: name.into(), ino: ALLOCATE, mode, now }).await
    }
    /// Layout for a new file in directory `parent`: its filesystem's
    /// default, else the server's.
    pub(crate) async fn fs_layout(&self, parent: u64) -> Layout {
        self.fs.lock().await.tenancy().filesystem(tenancy::fs_of(parent)).ok().and_then(|f| f.layout).unwrap_or(self.layout)
    }

    pub async fn create(&self, parent: u64, name: &str, mode: u32) -> Result<Mutated, MetaError> {
        self.create_with_layout(parent, name, mode, None).await
    }

    /// Create a file with an explicit erasure-coding layout (`None`: this
    /// server's default). A chunk size of 0 means the default chunk size.
    /// A layout other than the default needs `LEVEL_FILE_LAYOUT`, must be
    /// valid, and must fit on the nodes that aren't out.
    pub async fn create_with_layout(&self, parent: u64, name: &str, mode: u32, layout: Option<Layout>) -> Result<Mutated, MetaError> {
        // Explicit request > the filesystem's default > this server's default.
        let layout = match layout {
            Some(l) => Some(l),
            None => self.fs.lock().await.tenancy().filesystem(tenancy::fs_of(parent)).ok().and_then(|f| f.layout),
        };
        let layout = self.resolve_layout(layout).await?;
        self.mutate(|now| Op::Create { parent, name: name.into(), ino: ALLOCATE, mode, now, layout }).await
    }

    /// The layout a create asking for `want` gets, or why it can't.
    pub async fn resolve_layout(&self, want: Option<Layout>) -> Result<Layout, MetaError> {
        let Some(mut l) = want else { return Ok(self.layout) };
        if l.chunk_size == 0 {
            l.chunk_size = self.layout.chunk_size;
        }
        if l == self.layout {
            return Ok(l);
        }
        l.validate().map_err(|e| MetaError::Invalid(format!("layout {l}: {e}")))?;
        let fs = self.fs.lock().await;
        if fs.level() < fs::LEVEL_FILE_LAYOUT {
            return Err(MetaError::Upgrade(format!(
                "layouts other than the default ({}) need cluster feature level {}: upgrade every node, then `owfsctl cluster upgrade`",
                self.layout,
                fs::LEVEL_FILE_LAYOUT
            )));
        }
        let members = fs.nodes().iter().filter(|n| n.state != NodeState::Out).count();
        if l.width() > members {
            return Err(MetaError::Invalid(format!("layout {l} needs {} chunk servers, the cluster has {members}", l.width())));
        }
        Ok(l)
    }

    /// The layout new files get unless they ask for another.
    pub fn default_layout(&self) -> Layout {
        self.layout
    }
    pub async fn unlink(&self, parent: u64, name: &str) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::Unlink { parent, name: name.into(), now }).await
    }
    pub async fn rmdir(&self, parent: u64, name: &str) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::Rmdir { parent, name: name.into(), now }).await
    }
    pub async fn rename(&self, parent: u64, name: &str, new_parent: u64, new_name: &str) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::Rename { parent, name: name.into(), new_parent, new_name: new_name.into(), now }).await
    }
    pub async fn setattr(&self, req: SetAttrReq) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::SetAttr { ino: req.ino, size: req.size, mode: req.mode, mtime_ns: req.mtime_ns, now }).await
    }

    pub async fn stripes(&self, ino: u64) -> Result<Vec<(u64, StripeLoc)>, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        fs.check_read(ino)?;
        Ok(fs.stripe_map(ino)?)
    }

    pub async fn all_stripes(&self) -> Result<Vec<(u64, u64, StripeLoc)>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.all_stripes())
    }

    /// Conditional shard move (see `Op::UpdatePlacement`).
    pub async fn update_placement(&self, req: PlacementReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::UpdatePlacement { ino: req.ino, stripe: req.stripe, version: req.version, nodes: req.nodes })
            .await
    }

    pub async fn add_node(&self, url: &str) -> Result<NodeInfo, MetaError> {
        let url = url.trim_end_matches('/').to_string();
        self.mutate(|_| Op::AddNode { id: ALLOCATE_NODE, url: url.clone() }).await?;
        let n = self.fs.lock().await.nodes().into_iter().find(|n| n.url == url).expect("node just added");
        let msg = format!("node {} added: {url}", n.id);
        self.record(NewEvent::new(Severity::Info, events::kind::NODE_ADDED, &self.source(), msg).node(n.id)).await;
        Ok(n)
    }

    pub async fn set_node_state(&self, id: u32, state: NodeState) -> Result<(), MetaError> {
        let before = self.fs.lock().await.nodes().into_iter().find(|n| n.id == id).map(|n| n.state);
        self.mutate(|_| Op::SetNodeState { id, state }).await?;
        if before.is_some_and(|b| b != state) {
            let (sev, kind) = match state {
                NodeState::Up => (Severity::Info, events::kind::NODE_UP),
                NodeState::Down => (Severity::Warning, events::kind::NODE_DOWN),
                NodeState::Out => (Severity::Critical, events::kind::NODE_OUT),
            };
            let msg = format!("node {id} is {} (was {})", state.as_str(), before.map_or("?", |b| b.as_str()));
            self.record(NewEvent::new(sev, kind, &self.source(), msg).node(id)).await;
        }
        Ok(())
    }

    /// Put a node in a failure domain (needs cluster feature level 2).
    pub async fn set_node_domain(&self, id: u32, domain: &str) -> Result<(), MetaError> {
        self.mutate(|_| Op::SetNodeDomain { id, domain: domain.to_string() }).await.map(|_| ())
    }

    /// Start or stop draining a node (needs `LEVEL_DRAIN`). Starting is
    /// refused (EBUSY) if fewer other nodes would be left taking new data
    /// than the widest layout in use needs.
    pub async fn set_node_drain(&self, id: u32, drain: bool) -> Result<(), MetaError> {
        let keep = {
            let fs = self.fs.lock().await;
            fs.widest_layout().max(self.layout.data as u32 + self.layout.parity as u32)
        };
        self.mutate(|_| Op::SetNodeDrain { id, drain, keep }).await.map(|_| ())
    }

    /// Record the drive behind a node (`LEVEL_DRIVE`).
    pub async fn set_node_drive(&self, id: u32, drive: Option<fs::DriveIdent>) -> Result<(), MetaError> {
        self.mutate(|_| Op::SetNodeDrive { id, drive }).await.map(|_| ())
    }

    /// Start (`Some(reason)`) or stop ejecting a node (`LEVEL_DRIVE`).
    /// Starting drains it, with the same protection rule as `set_node_drain`.
    pub async fn eject_node(&self, id: u32, reason: Option<String>) -> Result<(), MetaError> {
        let keep = {
            let fs = self.fs.lock().await;
            fs.widest_layout().max(self.layout.data as u32 + self.layout.parity as u32)
        };
        self.mutate(|now| Op::EjectNode { id, reason, keep, now }).await.map(|_| ())
    }

    pub async fn set_node_hold(&self, id: u32, hold: bool) -> Result<(), MetaError> {
        self.mutate(|_| Op::SetNodeHold { id, hold }).await.map(|_| ())
    }

    pub async fn eject_policy(&self) -> Result<fs::EjectPolicy, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.eject_policy())
    }

    pub async fn set_eject_policy(&self, policy: fs::EjectPolicy) -> Result<fs::EjectPolicy, MetaError> {
        self.mutate(|_| Op::SetEjectPolicy { policy }).await?;
        Ok(policy)
    }

    /// Unregister a drained (or Out) node that metadata no longer
    /// references (EBUSY otherwise). Needs `LEVEL_DRAIN`.
    pub async fn remove_node(&self, id: u32) -> Result<(), MetaError> {
        self.mutate(|_| Op::RemoveNode { id }).await.map(|_| ())
    }

    /// What metadata still places on each node.
    pub async fn node_refs(&self) -> Result<Vec<(u32, fs::NodeRefs)>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.node_refs().into_iter().collect())
    }

    /// Move a volume's write-ahead-log replicas (conditional, see
    /// `Op::UpdateWalPlacement`).
    pub async fn update_wal_placement(&self, r: WalPlacementReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::UpdateWalPlacement { ino: r.ino, epoch: r.epoch, old: r.old, nodes: r.nodes }).await
    }

    /// Commit point of a write (see `Op::CommitStripes`).
    pub async fn commit(&self, req: CommitReq) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::CommitStripes { ino: req.ino, stripes: req.stripes, size: req.size, now, wal: req.wal, fence: req.fence }).await
    }

    /// Start a new write-ahead-log epoch for a file on `nodes`.
    pub async fn wal_start(&self, ino: u64, nodes: Vec<u32>) -> Result<Mutated, MetaError> {
        self.wal_start_fenced(ino, nodes, None).await
    }
    pub async fn wal_start_fenced(&self, ino: u64, nodes: Vec<u32>, fence: Option<u64>) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::WalStart { ino, nodes, fence }).await
    }

    pub async fn wals(&self) -> Result<Vec<(u64, fs::Wal)>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.wals())
    }

    // ---------------------------------------------- segment-log volumes

    /// Set an encrypted volume's (wrapped) keys; see `Op::SetVolumeKeys`.
    pub async fn set_volume_keys(&self, ino: u64, expect: Vec<u8>, crypt: fs::VolCrypt) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::SetVolumeKeys { ino, expect: expect.clone(), crypt: crypt.clone() }).await
    }

    /// Make an empty file a segment-log volume (cluster level 3).
    pub async fn seg_init(&self, ino: u64) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::SegInit { ino }).await
    }

    /// Open the next segment epoch of a volume on `nodes`.
    pub async fn epoch_start(&self, ino: u64, nodes: Vec<u32>, seal: Option<(u64, u64)>) -> Result<Mutated, MetaError> {
        self.epoch_start_fenced(ino, nodes, seal, None, None).await
    }
    pub async fn epoch_start_fenced(
        &self,
        ino: u64,
        nodes: Vec<u32>,
        seal: Option<(u64, u64)>,
        fence: Option<u64>,
        key_gen: Option<u8>,
    ) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::EpochStart { ino, nodes, seal, fence, key_gen }).await
    }

    /// Pin a just-written map checkpoint as a segment-volume snapshot.
    pub async fn seg_snapshot(&self, r: SegSnapshotReq) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::SegSnapshot { ino: r.ino, name: r.name, ckpt: r.ckpt, size: r.size, now, fence: r.fence }).await
    }
    pub async fn seg_snapshot_delete(&self, ino: u64, name: &str) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::SegSnapshotDelete { ino, name: name.into() }).await
    }

    /// Set a segment volume's data reduction (see the op).
    pub async fn seg_set_reduce(&self, ino: u64, reduce: fs::Reduce) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::SetReduce { ino, reduce }).await
    }

    /// Forget an epoch the cleaner emptied (see the op).
    pub async fn epoch_free(&self, ino: u64, epoch: u64) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::EpochFree { ino, epoch }).await
    }

    /// Move a segment epoch's shards (conditional, see the op).
    pub async fn update_epoch_placement(&self, r: EpochPlacementReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::UpdateEpochPlacement { ino: r.ino, epoch: r.epoch, old: r.old, nodes: r.nodes }).await
    }

    /// Record a block-map checkpoint.
    pub async fn map_checkpoint(&self, ino: u64, ckpt: fs::MapCheckpoint) -> Result<Mutated, MetaError> {
        self.map_checkpoint_fenced(ino, ckpt, None).await
    }
    pub async fn map_checkpoint_fenced(&self, ino: u64, ckpt: fs::MapCheckpoint, fence: Option<u64>) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::MapCheckpoint { ino, ckpt, fence }).await
    }

    pub async fn seglogs(&self) -> Result<Vec<(u64, fs::SegLog)>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.seglogs())
    }

    // ------------------------------------------------------------ tiering

    pub async fn tier_targets(&self) -> Result<Vec<(String, fs::TierTarget)>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.tier_targets())
    }
    pub async fn tier_target_set(&self, r: TierTargetReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::TierTargetSet { name: r.name, target: r.target }).await
    }
    pub async fn tier_policy_set(&self, r: TierPolicyReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::TierPolicySet { ino: r.ino, policy: r.policy }).await
    }
    pub async fn tier_copied(&self, r: TierCopiedReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::TierCopied { units: r.units, old: r.old }).await
    }
    pub async fn tier_release(&self, r: TierNodesReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::TierRelease { units: r.units }).await
    }
    pub async fn tier_rehydrate(&self, r: TierNodesReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::TierRehydrate { units: r.units }).await
    }
    pub async fn set_remote_base(&self, r: RemoteBaseReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::SetRemoteBase { ino: r.ino, base: r.base }).await
    }
    pub async fn tier_view(&self) -> Result<fs::TierView, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.tier_view())
    }

    // ------------------------------------------------------------ leases

    /// Take (or renew) the write lease. Fails with EBUSY while another live
    /// holder has it, and records that we want it so the holder hands over.
    /// Leases are leader soft state; a new leader starts a grace period.
    /// Take (or renew) the write lease, with its generation for fencing.
    /// When the lease goes to a different holder than the generation was
    /// last issued to, a `LeaseFence` is committed first, so the previous
    /// holder's in-flight commits are refused. Renewals and re-grants to the
    /// same holder (also after a leader change) cost no Raft write.
    pub async fn lease_acquire(&self, req: &LeaseReq) -> Result<LeaseResp, MetaError> {
        let resp = self.lease_grant(req)?;
        let current = {
            let fs = self.fs.lock().await;
            if fs.level() < fs::LEVEL_FENCING {
                return Ok(resp);
            }
            match fs.get(req.ino) {
                Ok(i) if i.kind == fs::Kind::File => (i.lease_gen, i.lease_holder.clone()),
                _ => return Ok(resp), // nothing to fence
            }
        };
        let gen = if current.1 == req.holder {
            current.0
        } else {
            match self.propose(Op::LeaseFence { ino: req.ino, holder: req.holder.clone() }).await {
                Ok(m) => m.inode.map_or(current.0 + 1, |i| i.lease_gen),
                Err(e) => {
                    // Not granted after all: don't block others for a TTL.
                    self.lease_release(req);
                    return Err(e);
                }
            }
        };
        Ok(LeaseResp { gen: Some(gen), ..resp })
    }

    /// The in-memory grant (soft state on the leader).
    fn lease_grant(&self, req: &LeaseReq) -> Result<LeaseResp, MetaError> {
        self.check_read()?;
        if let Ok(fs) = self.fs.try_lock() {
            fs.check_read(req.ino)?;
        }
        let now = Instant::now();
        let mut started = *self.started.lock().unwrap();
        // Buckets moved in recently: their leases lived in another group.
        for (fsid, b, at) in self.moved_in.lock().unwrap().iter() {
            if shard::fs_of(req.ino) == *fsid && b.contains(shard::bucket_of(req.ino)) {
                started = started.max(*at);
            }
        }
        let mut leases = self.leases.lock().unwrap();
        if let Some(l) = leases.get_mut(&req.ino) {
            if l.holder != req.holder && l.expires > now {
                l.wanted_by = Some(req.holder.clone());
                return Err(FsError::Busy.into());
            }
        } else if !req.renewal && now.duration_since(started) < LEASE_TTL {
            // Just restarted / failed over: leases were lost. Let existing
            // holders re-claim theirs before anyone new can take one.
            return Err(FsError::Busy.into());
        }
        let taken_from = leases.get(&req.ino).filter(|l| l.holder != req.holder && !l.reserved).map(|l| l.holder.clone());
        let wanted = leases.get(&req.ino).filter(|l| l.holder == req.holder).and_then(|l| l.wanted_by.clone());
        let release_requested = wanted.is_some();
        leases.insert(req.ino, WriteLease { holder: req.holder.clone(), expires: now + LEASE_TTL, wanted_by: wanted, reserved: false });
        drop(leases);
        if let Some(prev) = taken_from {
            // An expired holder (crashed, or partitioned away) lost its lease.
            self.pending_takeovers.lock().unwrap().push((req.ino, prev, req.holder.clone()));
        }
        Ok(LeaseResp { release_requested, gen: None })
    }

    /// `lease_acquire`, recording takeovers from expired holders as events.
    pub async fn lease_acquire_logged(&self, req: &LeaseReq) -> Result<LeaseResp, MetaError> {
        let r = self.lease_acquire(req).await;
        let pending = std::mem::take(&mut *self.pending_takeovers.lock().unwrap());
        for (ino, prev, new) in pending {
            let msg = format!("write lease on inode {ino} taken over by {new} from expired holder {prev}");
            self.record(NewEvent::new(Severity::Warning, events::kind::LEASE_TAKEOVER, &self.source(), msg).ino(ino)).await;
        }
        r
    }

    pub fn lease_release(&self, req: &LeaseReq) {
        let mut leases = self.leases.lock().unwrap();
        let Some(l) = leases.get(&req.ino).filter(|l| l.holder == req.holder) else { return };
        match l.wanted_by.clone() {
            // A handover: keep it for the client that asked.
            Some(next) if !l.reserved => {
                let hold = WriteLease { holder: next, expires: Instant::now() + HANDOVER_HOLD, wanted_by: None, reserved: true };
                leases.insert(req.ino, hold);
            }
            _ => {
                leases.remove(&req.ino);
            }
        }
    }

    pub async fn snapshot(&self, ino: u64, name: &str) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::Snapshot { ino, name: name.into(), now }).await
    }
    pub async fn delete_snapshot(&self, ino: u64, name: &str) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::DeleteSnapshot { ino, name: name.into() }).await
    }
    pub async fn rollback(&self, ino: u64, name: &str) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::Rollback { ino, name: name.into(), now }).await
    }
    pub async fn snapshots(&self, ino: u64) -> Result<Vec<SnapshotInfo>, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        fs.check_read(ino)?;
        Ok(fs.snapshots(ino)?)
    }
    pub async fn snapshot_map(&self, ino: u64, name: &str) -> Result<SnapshotMap, MetaError> {
        self.check_read()?;
        let fs = self.fs.lock().await;
        fs.check_read(ino)?;
        let (size, stripes) = fs.snapshot_map(ino, name)?;
        Ok(SnapshotMap { size, stripes })
    }
    pub async fn clone_file(&self, req: CloneReq) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::Clone {
            src: req.src,
            snapshot: req.snapshot,
            parent: req.parent,
            name: req.name,
            ino: ALLOCATE,
            mode: req.mode,
            now,
        })
        .await
    }

    #[doc(hidden)]
    pub async fn dump(&self) -> String {
        self.fs.lock().await.dump()
    }
}

// ------------------------------------------------------------------ HTTP API

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NameReq {
    pub parent: u64,
    pub name: String,
    #[serde(default)]
    pub mode: u32,
    /// `/create` only: erasure-coding layout for the new file (absent: the
    /// server's default). Older servers ignore it, so clients check the
    /// layout of the inode they get back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layout: Option<Layout>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RenameReq {
    pub parent: u64,
    pub name: String,
    pub new_parent: u64,
    pub new_name: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SetAttrReq {
    pub ino: u64,
    pub size: Option<u64>,
    pub mode: Option<u32>,
    pub mtime_ns: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CommitReq {
    pub ino: u64,
    /// New stripe versions and where their shards are; version 0 = hole.
    pub stripes: Vec<StripeWrite>,
    pub size: Option<u64>,
    /// (epoch, seq): the last write-ahead-log record this write-back covers.
    #[serde(default)]
    pub wal: Option<(u64, u64)>,
    /// Writer's lease generation (from `LeaseResp.gen`): refused with
    /// ESTALE if another holder has taken the lease since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolumeKeysReq {
    pub ino: u64,
    pub expect: Vec<u8>,
    pub crypt: fs::VolCrypt,
}

/// Request header every client built with encryption support sends
/// (`owfs_auth::http_builder`). Once the cluster is at `LEVEL_ENCRYPTION`,
/// requests without it are refused: an older client could otherwise read
/// an encrypted volume's ciphertext as its data.
pub const FEATURES_HEADER: &str = "x-owfs-features";
pub const FEATURE_CRYPT: &str = "crypt1";

async fn require_features(State(s): Svc, req: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    let has = req
        .headers()
        .get(FEATURES_HEADER)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|f| f.trim() == FEATURE_CRYPT));
    // Monitoring and cluster administration (scripts curl these) carry no
    // volume data; everything else is refused to old clients.
    let p = req.uri().path();
    let exempt = p == "/health" || p == "/config" || p.starts_with("/raft/") || p.starts_with("/cluster/");
    if !has && !exempt && s.fs_level().await >= fs::LEVEL_ENCRYPTION {
        return MetaError::Upgrade(
            "this cluster may hold encrypted volumes and this client predates encryption at rest: upgrade the owfs client".into(),
        )
        .into_response();
    }
    next.run(req).await
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegInitReq {
    pub ino: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointReq {
    pub ino: u64,
    pub ckpt: fs::MapCheckpoint,
    /// Writer's lease generation (from `LeaseResp.gen`): refused with
    /// ESTALE if another holder has taken the lease since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochStartReq {
    pub ino: u64,
    pub nodes: Vec<u32>,
    #[serde(default)]
    pub seal: Option<(u64, u64)>,
    /// Writer's lease generation (from `LeaseResp.gen`): refused with
    /// ESTALE if another holder has taken the lease since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<u64>,
    /// Key generation of an encrypted volume's new epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_gen: Option<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalStartReq {
    pub ino: u64,
    pub nodes: Vec<u32>,
    /// Writer's lease generation (from `LeaseResp.gen`): refused with
    /// ESTALE if another holder has taken the lease since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlacementReq {
    pub ino: u64,
    pub stripe: u64,
    pub version: u64,
    pub nodes: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapReq {
    pub ino: u64,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotMap {
    pub size: u64,
    pub stripes: Vec<(u64, StripeLoc)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CloneReq {
    pub src: u64,
    pub snapshot: String,
    pub parent: u64,
    pub name: String,
    pub mode: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AddNodeReq {
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegSnapshotReq {
    pub ino: u64,
    pub name: String,
    pub ckpt: fs::MapCheckpoint,
    pub size: u64,
    /// Writer's lease generation (from `LeaseResp.gen`): refused with
    /// ESTALE if another holder has taken the lease since.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegReduceReq {
    pub ino: u64,
    pub reduce: fs::Reduce,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochFreeReq {
    pub ino: u64,
    pub epoch: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierTargetReq {
    pub name: String,
    /// None removes the target.
    pub target: Option<fs::TierTarget>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierPolicyReq {
    pub ino: u64,
    pub policy: Option<fs::TierPolicy>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierCopiedReq {
    pub units: Vec<(fs::TierUnit, fs::TierRef)>,
    #[serde(default)]
    pub old: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteBaseReq {
    pub ino: u64,
    pub base: Option<fs::RemoteBase>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TierNodesReq {
    pub units: Vec<(fs::TierUnit, Vec<u32>)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochPlacementReq {
    pub ino: u64,
    pub epoch: u64,
    pub old: Vec<u32>,
    pub nodes: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeDomainReq {
    pub id: u32,
    pub domain: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeDriveReq {
    pub id: u32,
    pub drive: Option<fs::DriveIdent>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeEjectReq {
    pub id: u32,
    /// None: stop ejecting (undrain).
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHoldReq {
    pub id: u32,
    pub hold: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeDrainReq {
    pub id: u32,
    pub drain: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeIdReq {
    pub id: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalPlacementReq {
    pub ino: u64,
    pub epoch: u64,
    pub old: Vec<u32>,
    pub nodes: Vec<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeStateReq {
    pub id: u32,
    pub state: NodeState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerLevel {
    pub id: u32,
    pub url: Option<String>,
    /// Highest level its binary supports; `None` if it couldn't be asked.
    pub max_level: Option<u32>,
    pub build: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LevelInfo {
    /// Current cluster feature level (replicated state).
    pub level: u32,
    /// Highest level the answering server supports.
    pub max_level: u32,
    pub servers: Vec<ServerLevel>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct RaiseLevelReq {
    #[serde(default)]
    pub level: Option<u32>,
}

/// Error body: `{"error": "ENOENT"}`; for ENOTLEADER also the leader's URL.
#[derive(Debug, Serialize, Deserialize)]
pub struct ErrorBody {
    pub error: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader: Option<String>,
    /// EREMOTE: the inode to ask its own group for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ino: Option<u64>,
}

impl IntoResponse for MetaError {
    fn into_response(self) -> Response {
        let status = match &self {
            MetaError::Fs(FsError::NotFound) => StatusCode::NOT_FOUND,
            MetaError::Fs(FsError::Access) => StatusCode::FORBIDDEN,
            MetaError::Fs(FsError::WrongGroup) => StatusCode::MISDIRECTED_REQUEST,
            MetaError::Remote(_) => StatusCode::CONFLICT,
            MetaError::Fs(FsError::Exists) | MetaError::Fs(FsError::Stale) | MetaError::Fs(FsError::Busy) => {
                StatusCode::CONFLICT
            }
            MetaError::Fs(_) => StatusCode::UNPROCESSABLE_ENTITY,
            MetaError::Journal(JournalError::Full) => StatusCode::INSUFFICIENT_STORAGE,
            MetaError::NotLeader(_) => StatusCode::MISDIRECTED_REQUEST,
            MetaError::Upgrade(_) => StatusCode::PRECONDITION_FAILED,
            MetaError::Invalid(_) => StatusCode::UNPROCESSABLE_ENTITY,
            MetaError::Membership(_) => StatusCode::CONFLICT,
            MetaError::Journal(e) => {
                tracing::error!(%e, "journal error");
                StatusCode::INTERNAL_SERVER_ERROR
            }
        };
        let ino = match &self {
            MetaError::Remote(i) => Some(*i),
            _ => None,
        };
        let (error, leader) = match self {
            MetaError::Fs(e) => (e.errno_name(), None),
            MetaError::Journal(JournalError::Full) => ("ENOSPC".into(), None),
            MetaError::Journal(_) => ("EIO".into(), None),
            MetaError::NotLeader(l) => ("ENOTLEADER".into(), l),
            MetaError::Upgrade(m) => (format!("EUPGRADE: {m}"), None),
            MetaError::Invalid(m) => (format!("EINVAL: {m}"), None),
            MetaError::Membership(m) => (format!("EMEMBERSHIP: {m}"), None),
            MetaError::Remote(_) => ("EREMOTE".into(), None),
        };
        (status, Json(ErrorBody { error, leader, ino })).into_response()
    }
}

type Svc = State<Arc<MetaService>>;
type R<T> = Result<Json<T>, MetaError>;

pub fn router(svc: Arc<MetaService>) -> Router {
    use access::Access::{Cluster, Read, Write};
    Router::new()
        // Every client needs the node list and the default layout.
        .route("/config", get(|State(s): Svc| async move { R::Ok(Json(s.config().await?)) }))
        .route(
            "/raft/vote",
            post(|State(s): Svc, c: Caller, Json(r): Json<raft::VoteReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.handle_vote(r).await))
            }),
        )
        .route(
            "/raft/append",
            post(|State(s): Svc, c: Caller, Json(r): Json<raft::AppendReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.handle_append(r).await))
            }),
        )
        .route(
            "/raft/snapshot",
            post(|State(s): Svc, c: Caller, Json(r): Json<raft::InstallSnapshotReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.handle_snapshot(r).await))
            }),
        )
        .route(
            "/raft/status",
            get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.status()))
            }),
        )
        .route(
            "/raft/members",
            get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.members()))
            }),
        )
        .route(
            "/raft/members/add",
            post(|State(s): Svc, c: Caller, Json(r): Json<raft::AddMemberReq>| async move {
                s.allow(&c, Cluster).await?;
                s.add_member(&r.url, r.learner).await.map(Json)
            }),
        )
        .route(
            "/raft/members/remove",
            post(|State(s): Svc, c: Caller, Json(r): Json<raft::MemberReq>| async move {
                s.allow(&c, Cluster).await?;
                s.remove_member(r.id).await.map(Json)
            }),
        )
        .route(
            "/raft/transfer",
            post(|State(s): Svc, c: Caller, Json(r): Json<raft::TransferReq>| async move {
                s.allow(&c, Cluster).await?;
                s.transfer_leadership(r.id).await.map(Json)
            }),
        )
        .route(
            "/raft/timeout_now",
            post(|State(s): Svc, c: Caller, Json(r): Json<raft::TimeoutNowReq>| async move {
                s.allow(&c, Cluster).await?;
                s.handle_timeout_now(r).await;
                R::Ok(Json(()))
            }),
        )
        .route(
            "/cluster/level",
            get(|State(s): Svc| async move { s.level_info().await.map(Json) }).post(
                |State(s): Svc, c: Caller, Json(req): Json<RaiseLevelReq>| async move {
                    s.allow(&c, Cluster).await?;
                    s.raise_level(req.level).await.map(Json)
                },
            ),
        )
        .route(
            "/nodes",
            post(|State(s): Svc, c: Caller, Json(r): Json<AddNodeReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.add_node(&r.url).await?))
            }),
        )
        .route(
            "/nodes/state",
            post(|State(s): Svc, c: Caller, Json(r): Json<NodeStateReq>| async move {
                s.allow(&c, Cluster).await?;
                s.set_node_state(r.id, r.state).await?;
                R::Ok(Json(()))
            }),
        )
        .route(
            "/nodes/drive",
            post(|State(s): Svc, c: Caller, Json(r): Json<NodeDriveReq>| async move {
                s.allow(&c, Cluster).await?;
                s.set_node_drive(r.id, r.drive).await?;
                R::Ok(Json(()))
            }),
        )
        .route(
            "/nodes/eject",
            post(|State(s): Svc, c: Caller, Json(r): Json<NodeEjectReq>| async move {
                s.allow(&c, Cluster).await?;
                s.eject_node(r.id, r.reason).await?;
                R::Ok(Json(()))
            }),
        )
        .route(
            "/nodes/hold",
            post(|State(s): Svc, c: Caller, Json(r): Json<NodeHoldReq>| async move {
                s.allow(&c, Cluster).await?;
                s.set_node_hold(r.id, r.hold).await?;
                R::Ok(Json(()))
            }),
        )
        .route(
            "/cluster/eject-policy",
            get(|State(s): Svc| async move { R::Ok(Json(s.eject_policy().await?)) })
                .post(|State(s): Svc, c: Caller, Json(p): Json<fs::EjectPolicy>| async move {
                    s.allow(&c, Cluster).await?;
                    R::Ok(Json(s.set_eject_policy(p).await?))
                }),
        )
        .route(
            "/nodes/drain",
            post(|State(s): Svc, c: Caller, Json(r): Json<NodeDrainReq>| async move {
                s.allow(&c, Cluster).await?;
                s.set_node_drain(r.id, r.drain).await?;
                R::Ok(Json(()))
            }),
        )
        .route(
            "/nodes/remove",
            post(|State(s): Svc, c: Caller, Json(r): Json<NodeIdReq>| async move {
                s.allow(&c, Cluster).await?;
                s.remove_node(r.id).await?;
                R::Ok(Json(()))
            }),
        )
        .route(
            "/nodes/refs",
            get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.node_refs().await?))
            }),
        )
        .route(
            "/wal/placement",
            post(|State(s): Svc, c: Caller, Json(r): Json<WalPlacementReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.update_wal_placement(r).await?))
            }),
        )
        .route(
            "/nodes/domain",
            post(|State(s): Svc, c: Caller, Json(r): Json<NodeDomainReq>| async move {
                s.allow(&c, Cluster).await?;
                s.set_node_domain(r.id, &r.domain).await?;
                R::Ok(Json(()))
            }),
        )
        .route(
            "/snapshot",
            post(|State(s): Svc, c: Caller, Json(r): Json<SnapReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.snapshot(r.ino, &r.name).await?))
            }),
        )
        .route(
            "/snapshot/delete",
            post(|State(s): Svc, c: Caller, Json(r): Json<SnapReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.delete_snapshot(r.ino, &r.name).await?))
            }),
        )
        .route(
            "/rollback",
            post(|State(s): Svc, c: Caller, Json(r): Json<SnapReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.rollback(r.ino, &r.name).await?))
            }),
        )
        .route(
            "/snapshots/{ino}",
            get(|State(s): Svc, c: Caller, Path(ino): Path<u64>| async move {
                s.allow(&c, Read(ino)).await?;
                R::Ok(Json(s.snapshots(ino).await?))
            }),
        )
        .route(
            "/snapshot/{ino}/{name}",
            get(|State(s): Svc, c: Caller, Path((ino, n)): Path<(u64, String)>| async move {
                s.allow(&c, Read(ino)).await?;
                R::Ok(Json(s.snapshot_map(ino, &n).await?))
            }),
        )
        .route(
            "/clone",
            post(|State(s): Svc, c: Caller, Json(r): Json<CloneReq>| async move {
                s.allow(&c, Read(r.src)).await?;
                s.allow(&c, Write(r.parent)).await?;
                R::Ok(Json(s.clone_file(r).await?))
            }),
        )
        .route(
            "/lease/acquire",
            post(|State(s): Svc, c: Caller, Json(r): Json<LeaseReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.lease_acquire_logged(&r).await?))
            }),
        )
        .route(
            "/lease/release",
            post(|State(s): Svc, c: Caller, Json(r): Json<LeaseReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                s.lease_release(&r);
                R::Ok(Json(()))
            }),
        )
        .route(
            "/wal/start",
            post(|State(s): Svc, c: Caller, Json(r): Json<WalStartReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.wal_start_fenced(r.ino, r.nodes, r.fence).await?))
            }),
        )
        .route(
            "/wals",
            get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.wals().await?))
            }),
        )
        .route(
            "/seg/init",
            post(|State(s): Svc, c: Caller, Json(r): Json<SegInitReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.seg_init(r.ino).await?))
            }),
        )
        .route(
            "/seg/epoch",
            post(|State(s): Svc, c: Caller, Json(r): Json<EpochStartReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.epoch_start_fenced(r.ino, r.nodes, r.seal, r.fence, r.key_gen).await?))
            }),
        )
        .route(
            "/seg/checkpoint",
            post(|State(s): Svc, c: Caller, Json(r): Json<CheckpointReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.map_checkpoint_fenced(r.ino, r.ckpt, r.fence).await?))
            }),
        )
        .route(
            "/seg/snapshot",
            post(|State(s): Svc, c: Caller, Json(r): Json<SegSnapshotReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.seg_snapshot(r).await?))
            }),
        )
        .route(
            "/seg/reduce",
            post(|State(s): Svc, c: Caller, Json(r): Json<SegReduceReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.seg_set_reduce(r.ino, r.reduce).await?))
            }),
        )
        .route(
            "/seg/snapshot/delete",
            post(|State(s): Svc, c: Caller, Json(r): Json<SnapReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.seg_snapshot_delete(r.ino, &r.name).await?))
            }),
        )
        .route(
            "/seg/epoch/free",
            post(|State(s): Svc, c: Caller, Json(r): Json<EpochFreeReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.epoch_free(r.ino, r.epoch).await?))
            }),
        )
        .route(
            "/seg/epoch/placement",
            post(|State(s): Svc, c: Caller, Json(r): Json<EpochPlacementReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.update_epoch_placement(r).await?))
            }),
        )
        .route(
            "/seglogs",
            get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.seglogs().await?))
            }),
        )
        .route(
            "/allstripes",
            get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.all_stripes().await?))
            }),
        )
        .route(
            "/tier/targets",
            get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.tier_targets().await?))
            })
            .post(|State(s): Svc, c: Caller, Json(r): Json<TierTargetReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.tier_target_set(r).await?))
            }),
        )
        .route(
            "/tier/policy",
            post(|State(s): Svc, c: Caller, Json(r): Json<TierPolicyReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.tier_policy_set(r).await?))
            }),
        )
        .route(
            "/tier/copied",
            post(|State(s): Svc, c: Caller, Json(r): Json<TierCopiedReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.tier_copied(r).await?))
            }),
        )
        .route(
            "/tier/release",
            post(|State(s): Svc, c: Caller, Json(r): Json<TierNodesReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.tier_release(r).await?))
            }),
        )
        .route(
            "/tier/rehydrate",
            post(|State(s): Svc, c: Caller, Json(r): Json<TierNodesReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.tier_rehydrate(r).await?))
            }),
        )
        .route(
            "/tier/remote-base",
            post(|State(s): Svc, c: Caller, Json(r): Json<RemoteBaseReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.set_remote_base(r).await?))
            }),
        )
        .route(
            "/tier/view",
            get(|State(s): Svc, c: Caller| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.tier_view().await?))
            }),
        )
        .route(
            "/placement",
            post(|State(s): Svc, c: Caller, Json(r): Json<PlacementReq>| async move {
                s.allow(&c, Cluster).await?;
                R::Ok(Json(s.update_placement(r).await?))
            }),
        )
        .route(
            "/inode/{ino}",
            get(|State(s): Svc, c: Caller, Path(ino): Path<u64>| async move {
                s.allow(&c, Read(ino)).await?;
                R::Ok(Json(s.get(ino).await?))
            }),
        )
        .route(
            "/lookup/{parent}/{name}",
            get(|State(s): Svc, c: Caller, Path((p, n)): Path<(u64, String)>| async move {
                s.allow(&c, Read(p)).await?;
                R::Ok(Json(s.lookup(p, &n).await?))
            }),
        )
        .route(
            "/readdir/{ino}",
            get(|State(s): Svc, c: Caller, Path(ino): Path<u64>| async move {
                s.allow(&c, Read(ino)).await?;
                R::Ok(Json(s.readdir(ino).await?))
            }),
        )
        .route(
            "/mkdir",
            post(|State(s): Svc, c: Caller, Json(r): Json<NameReq>| async move {
                s.allow(&c, Write(r.parent)).await?;
                R::Ok(Json(s.mkdir(r.parent, &r.name, r.mode).await?))
            }),
        )
        .route(
            "/create",
            post(|State(s): Svc, c: Caller, Json(r): Json<NameReq>| async move {
                s.allow(&c, Write(r.parent)).await?;
                R::Ok(Json(s.create_with_layout(r.parent, &r.name, r.mode, r.layout).await?))
            }),
        )
        .route(
            "/unlink",
            post(|State(s): Svc, c: Caller, Json(r): Json<NameReq>| async move {
                s.allow(&c, Write(r.parent)).await?;
                R::Ok(Json(s.unlink(r.parent, &r.name).await?))
            }),
        )
        .route(
            "/rmdir",
            post(|State(s): Svc, c: Caller, Json(r): Json<NameReq>| async move {
                s.allow(&c, Write(r.parent)).await?;
                R::Ok(Json(s.rmdir(r.parent, &r.name).await?))
            }),
        )
        .route(
            "/rename",
            post(|State(s): Svc, c: Caller, Json(r): Json<RenameReq>| async move {
                s.allow(&c, Write(r.parent)).await?;
                s.allow(&c, Write(r.new_parent)).await?;
                R::Ok(Json(s.rename(r.parent, &r.name, r.new_parent, &r.new_name).await?))
            }),
        )
        .route(
            "/stripes/{ino}",
            get(|State(s): Svc, c: Caller, Path(ino): Path<u64>| async move {
                s.allow(&c, Read(ino)).await?;
                R::Ok(Json(s.stripes(ino).await?))
            }),
        )
        .route(
            "/commit",
            post(|State(s): Svc, c: Caller, Json(r): Json<CommitReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.commit(r).await?))
            }),
        )
        .route(
            "/setattr",
            post(|State(s): Svc, c: Caller, Json(r): Json<SetAttrReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.setattr(r).await?))
            }),
        )
        .route(
            "/events",
            get(|State(s): Svc, c: Caller, Query(q): Query<EventsQuery>| async move {
                s.allow(&c, access::Access::Cluster).await?;
                R::Ok(Json(s.events(q.since.unwrap_or(0), q.limit.unwrap_or(1000)).await?))
            })
            .post(|State(s): Svc, c: Caller, Json(ev): Json<NewEvent>| async move {
                s.allow(&c, access::Access::Cluster).await?;
                R::Ok(Json(EventAppended { seq: s.post_event(ev).await? }))
            }),
        )
        .route(
            "/volume/keys",
            post(|State(s): Svc, c: Caller, Json(r): Json<VolumeKeysReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                R::Ok(Json(s.set_volume_keys(r.ino, r.expect, r.crypt).await?))
            }),
        )
        .merge(posix_api::routes())
        .merge(lock_api::routes())
        .merge(files_api::routes())
        .merge(access::routes())
        .merge(shardsvc::routes())
        // Tenants reach only access::TENANT_ROUTES, so a route that forgets
        // its allow() is cluster-only, not open (docs/design-tenancy.md).
        .route_layer(axum::middleware::from_fn(access::tenant_gate))
        // Last, so it covers every route above (docs/design-security.md).
        .layer(axum::middleware::from_fn_with_state(svc.clone(), require_features))
        .with_state(svc)
}

/// The whole HTTP service of a metadata server: `router` behind the
/// cluster token, plus `GET /metrics` (open with `OWFS_METRICS_OPEN=1`) and
/// per-route request metrics.
pub fn app(svc: Arc<MetaService>, token: Option<String>) -> Router {
    let api = router(svc.clone());
    app_with(svc, api, token)
}

/// `app` around any router serving `svc` (owfs-meta's main passes the
/// node router, which also serves the other groups this server hosts).
pub fn app_with(svc: Arc<MetaService>, api: Router, token: Option<String>) -> Router {
    metrics::MetaMetrics::register(&svc);
    let obs = svc.obs.clone();
    let reg = obs.registry().clone();
    let verifier = access::verifier(svc.clone());
    let api = api.route_layer(axum::middleware::from_fn_with_state(obs, metrics::track));
    let render = move || ([(axum::http::header::CONTENT_TYPE, owfs_metrics::CONTENT_TYPE)], owfs_metrics::render_with_global(&reg));
    if owfs_metrics::open_metrics() {
        let open = Router::new().route("/metrics", get(move || std::future::ready(render())));
        owfs_auth::protect_with(api, token, verifier).merge(open)
    } else {
        // Cluster principals only: tenants don't see cluster-wide numbers.
        let m = Router::new().route(
            "/metrics",
            get(move |c: Caller| {
                let (svc, render) = (svc.clone(), render.clone());
                async move {
                    svc.allow(&c, access::Access::Cluster).await?;
                    Ok::<_, MetaError>(render())
                }
            }),
        );
        owfs_auth::protect_with(api.merge(m), token, verifier)
    }
}

#[derive(Debug, Deserialize)]
pub struct EventsQuery {
    pub since: Option<u64>,
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventAppended {
    pub seq: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use fs::ROOT;
    use owfs_blockio::blockdev::FileDevice;
    use owfs_blockio::ioq::IoOptions;

    const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };
    fn seeds() -> Vec<String> {
        (0..6).map(|i| format!("http://n{i}")).collect()
    }
    fn engine(p: &std::path::Path) -> IoEngine {
        IoEngine::start(FileDevice::open(p).unwrap(), IoOptions::default()).unwrap()
    }

    #[tokio::test]
    async fn explicit_layouts_need_the_level_and_must_fit() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());
        // A cluster upgraded from before per-file layouts: level just below.
        let svc = MetaService::start(engine(&p), L, RaftConfig::standalone(), true).await.unwrap();
        for u in seeds() {
            svc.add_node(&u).await.unwrap();
        }
        svc.raise_level(Some(fs::LEVEL_FILE_LAYOUT - 1)).await.unwrap();
        let k3m3 = Layout { data: 3, parity: 3, chunk_size: 0 };
        let layout_of = |m: Mutated| m.inode.unwrap().layout.unwrap();
        assert!(matches!(svc.create_with_layout(ROOT, "a", 0o644, Some(k3m3)).await, Err(MetaError::Upgrade(_))));
        // The default, asked for explicitly (with or without a chunk size), is fine.
        let same = Layout { chunk_size: 0, ..L };
        assert_eq!(layout_of(svc.create_with_layout(ROOT, "b", 0o644, Some(same)).await.unwrap()), L);
        assert_eq!(layout_of(svc.create_with_layout(ROOT, "c", 0o644, Some(L)).await.unwrap()), L);
        assert_eq!(layout_of(svc.create(ROOT, "d", 0o644).await.unwrap()), L);

        svc.raise_level(Some(fs::LEVEL_FILE_LAYOUT)).await.unwrap();
        // Chunk size 0 takes the default's; an explicit one is kept.
        assert_eq!(layout_of(svc.create_with_layout(ROOT, "a", 0o644, Some(k3m3)).await.unwrap()), Layout { chunk_size: 65536, ..k3m3 });
        let small = Layout { data: 3, parity: 2, chunk_size: 16384 };
        assert_eq!(layout_of(svc.create_with_layout(ROOT, "e", 0o644, Some(small)).await.unwrap()), small);
        // Wider than the cluster, or outside the limits: refused with a reason.
        match svc.create_with_layout(ROOT, "f", 0o644, Some(Layout { data: 16, parity: 2, chunk_size: 0 })).await {
            Err(MetaError::Invalid(m)) => assert!(m.contains("needs 18 chunk servers"), "{m}"),
            r => panic!("{r:?}"),
        }
        for bad in [Layout { data: 17, parity: 2, chunk_size: 0 }, Layout { data: 4, parity: 2, chunk_size: 5000 }] {
            assert!(matches!(svc.create_with_layout(ROOT, "g", 0o644, Some(bad)).await, Err(MetaError::Invalid(_))), "{bad:?}");
        }
        assert!(svc.lookup(ROOT, "f").await.is_err() && svc.lookup(ROOT, "g").await.is_err());
        // Out nodes don't count.
        svc.set_node_state(0, NodeState::Out).await.unwrap();
        assert!(matches!(svc.create_with_layout(ROOT, "h", 0o644, Some(k3m3)).await, Err(MetaError::Invalid(_))));
    }

    #[tokio::test]
    async fn namespace_survives_restart_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());

        let svc = MetaService::format(engine(&p), L, &seeds()).await.unwrap();
        let home = svc.mkdir(ROOT, "home", 0o755).await.unwrap().inode.unwrap().ino;
        let f = svc.create(home, "notes.txt", 0o644).await.unwrap().inode.unwrap().ino;
        svc.setattr(SetAttrReq { ino: f, size: Some(12345), ..Default::default() }).await.unwrap();
        svc.commit(CommitReq { ino: f, stripes: vec![StripeWrite { stripe: 0, version: 77, nodes: (0..6).collect(), crcs: vec![] }], size: None, wal: None, fence: None })
            .await
            .unwrap();
        svc.set_node_state(3, NodeState::Down).await.unwrap();
        svc.add_node("http://n6").await.unwrap();
        svc.snapshot(f, "before").await.unwrap();
        svc.clone_file(CloneReq { src: f, snapshot: "before".into(), parent: home, name: "copy".into(), mode: 0o600 })
            .await
            .unwrap();
        svc.create(home, "tmp", 0o600).await.unwrap();
        svc.unlink(home, "tmp").await.unwrap();
        svc.mkdir(ROOT, "archive", 0o755).await.unwrap();
        svc.rename(home, "notes.txt", ROOT, "notes-final.txt").await.unwrap();
        assert!(matches!(svc.rmdir(ROOT, "nope").await, Err(MetaError::Fs(FsError::NotFound))));
        let before = (svc.dump().await, svc.config().await.unwrap());
        drop(svc);

        let svc = MetaService::open(engine(&p), L).await.unwrap();
        assert_eq!((svc.dump().await, svc.config().await.unwrap()), before, "replayed namespace + node registry must match");
        assert_eq!(svc.lookup(ROOT, "notes-final.txt").await.unwrap().size, 12345);
        // Inode numbers keep increasing after replay (no reuse).
        let n = svc.create(ROOT, "new", 0o644).await.unwrap().inode.unwrap().ino;
        assert!(n > f);
    }

    #[tokio::test]
    async fn compacted_log_survives_restart() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());
        let mut cfg = RaftConfig::standalone();
        cfg.compact_after = 25;
        let svc = MetaService::format(engine(&p), L, &seeds()).await.unwrap();
        drop(svc);
        let svc = MetaService::open_with(engine(&p), L, cfg.clone()).await.unwrap();
        for i in 0..100 {
            svc.create(ROOT, &format!("f{i}"), 0o644).await.unwrap();
        }
        let st = svc.status();
        assert!(st.snapshot_index >= 75, "log was compacted: {st:?}");
        let before = svc.dump().await;
        drop(svc);
        let svc = MetaService::open_with(engine(&p), L, cfg).await.unwrap();
        assert_eq!(svc.dump().await, before, "snapshot + tail replay rebuilds the same namespace");
        assert_eq!(svc.readdir(ROOT).await.unwrap().len(), 100);
    }

    #[tokio::test]
    async fn write_leases_hand_over_cooperatively() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());
        let svc = MetaService::format(engine(&p), L, &seeds()).await.unwrap();
        let req = |holder: &str, renewal| LeaseReq { ino: 9, holder: holder.into(), renewal };

        assert!(!svc.lease_acquire(&req("src", false)).await.unwrap().release_requested);
        // Migration target wants to write: refused, but the holder is told.
        assert!(matches!(svc.lease_acquire(&req("dst", false)).await, Err(MetaError::Fs(FsError::Busy))));
        assert!(svc.lease_acquire(&req("src", true)).await.unwrap().release_requested, "holder sees the request");
        // Holder flushes and releases; the target gets it.
        svc.lease_release(&req("src", true));
        assert!(!svc.lease_acquire(&req("dst", false)).await.unwrap().release_requested);
        assert!(matches!(svc.lease_acquire(&req("src", false)).await, Err(MetaError::Fs(FsError::Busy))));
        drop(svc);

        // After a metadata restart only re-claims (renewal) are granted
        // until the old leases would have expired.
        let svc = MetaService::open(engine(&p), L).await.unwrap();
        assert!(matches!(svc.lease_acquire(&req("new", false)).await, Err(MetaError::Fs(FsError::Busy))));
        assert!(svc.lease_acquire(&req("dst", true)).await.is_ok(), "existing holder re-claims");
    }

    /// A handover goes to the client that asked for it, even when the
    /// releasing client asks again first (its write queued behind the
    /// handover); it can then ask for it back. An unclaimed hold lapses.
    #[tokio::test]
    async fn handover_goes_to_the_client_that_asked() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());
        let svc = MetaService::format(engine(&p), L, &seeds()).await.unwrap();
        let req = |holder: &str, renewal| LeaseReq { ino: 9, holder: holder.into(), renewal };
        let busy = |r: Result<LeaseResp, MetaError>| matches!(r, Err(MetaError::Fs(FsError::Busy)));

        svc.lease_acquire(&req("a", false)).await.unwrap();
        assert!(busy(svc.lease_acquire(&req("b", false)).await));
        assert!(svc.lease_acquire(&req("a", true)).await.unwrap().release_requested);
        svc.lease_release(&req("a", true));
        assert!(busy(svc.lease_acquire(&req("a", false)).await), "held for b");
        assert!(busy(svc.lease_acquire(&req("c", false)).await), "held for b");
        // B takes it, and is asked to hand it back (A asked meanwhile).
        assert!(svc.lease_acquire(&req("b", false)).await.unwrap().release_requested);
        assert!(svc.pending_takeovers.lock().unwrap().is_empty(), "a handover isn't a takeover");
        svc.lease_release(&req("b", true));
        // Nobody claims the hold: it lapses, anyone can take the lease.
        tokio::time::sleep(HANDOVER_HOLD + Duration::from_millis(100)).await;
        assert!(svc.lease_acquire(&req("c", false)).await.is_ok());
        // Releasing a hold that isn't yours does nothing; a plain release frees it.
        svc.lease_release(&req("a", true));
        assert!(busy(svc.lease_acquire(&req("a", false)).await));
        svc.lease_release(&req("c", true));
        assert!(svc.lease_acquire(&req("a", false)).await.is_ok());
    }

    /// The lease generation goes up only when the lease changes hands, and
    /// a commit fenced with an older generation is refused.
    #[tokio::test]
    async fn lease_takeover_fences_the_old_holder() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());
        let svc = MetaService::format(engine(&p), L, &seeds()).await.unwrap();
        let f = svc.create(ROOT, "vol", 0o600).await.unwrap().inode.unwrap().ino;
        svc.setattr(SetAttrReq { ino: f, size: Some(1 << 20), ..Default::default() }).await.unwrap();
        let req = |holder: &str, renewal| LeaseReq { ino: f, holder: holder.into(), renewal };
        let commit = |fence, version| CommitReq {
            ino: f,
            stripes: vec![StripeWrite { stripe: 0, version, nodes: (0..6).collect(), crcs: vec![] }],
            size: None,
            wal: None,
            fence,
        };

        let ga = svc.lease_acquire(&req("a", false)).await.unwrap().gen.unwrap();
        svc.commit(commit(Some(ga), 2)).await.unwrap();
        assert_eq!(svc.lease_acquire(&req("a", true)).await.unwrap().gen, Some(ga), "renewals keep the generation");
        svc.lease_release(&req("a", true));
        let gb = svc.lease_acquire(&req("b", false)).await.unwrap().gen.unwrap();
        assert_eq!(gb, ga + 1, "a new holder fences the old one");
        // A's write-back arrives late: refused, B's is kept.
        assert!(matches!(svc.commit(commit(Some(ga), 3)).await, Err(MetaError::Fs(FsError::Stale))));
        svc.commit(commit(Some(gb), 4)).await.unwrap();
        assert_eq!(svc.stripes(f).await.unwrap()[0].1.version, 4);
        assert!(matches!(svc.wal_start_fenced(f, vec![0, 1, 2], Some(ga)).await, Err(MetaError::Fs(FsError::Stale))));
        // No inode, nothing to fence.
        assert_eq!(svc.lease_acquire(&LeaseReq { ino: 9999, holder: "x".into(), renewal: false }).await.unwrap().gen, None);
        drop(svc);

        // After a restart (or a leader change) the same holder re-claims
        // with the same generation: no fence, no ESTALE for the rightful writer.
        let svc = MetaService::open(engine(&p), L).await.unwrap();
        assert_eq!(svc.lease_acquire(&req("b", true)).await.unwrap().gen, Some(gb));
        svc.commit(commit(Some(gb), 5)).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_creates_are_durable_and_share_flushes() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 8 << 20).unwrap());
        let svc = Arc::new(MetaService::format(engine(&p), L, &seeds()).await.unwrap());

        let mut set = tokio::task::JoinSet::new();
        for i in 0..200 {
            let svc = svc.clone();
            set.spawn(async move { svc.create(ROOT, &format!("f{i}"), 0o644).await.unwrap() });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        let before = svc.dump().await;
        drop(Arc::try_unwrap(svc).ok().unwrap());

        let svc = MetaService::open(engine(&p), L).await.unwrap();
        assert_eq!(svc.readdir(ROOT).await.unwrap().len(), 200);
        assert_eq!(svc.dump().await, before);
    }

    /// At LEVEL_ENCRYPTION, clients that predate encryption (no feature
    /// header) can't read volume metadata, but monitoring routes stay open.
    #[tokio::test]
    async fn old_clients_refused_at_encryption_level() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());
        let svc = Arc::new(MetaService::format(engine(&p), L, &seeds()).await.unwrap());
        assert!(svc.fs_level().await >= fs::LEVEL_ENCRYPTION, "a new cluster starts at MAX_LEVEL");
        let f = svc.create(ROOT, "v", 0o644).await.unwrap().inode.unwrap().ino;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, router(svc)).await.unwrap() });
        let old = reqwest::Client::new();
        let new = owfs_auth::http_builder().build().unwrap();
        let r = old.get(format!("{base}/inode/{f}")).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::PRECONDITION_FAILED);
        assert!(r.text().await.unwrap().contains("EUPGRADE"));
        assert_eq!(new.get(format!("{base}/inode/{f}")).send().await.unwrap().status(), StatusCode::OK);
        for open in ["/config", "/raft/status"] {
            assert_eq!(old.get(format!("{base}{open}")).send().await.unwrap().status(), StatusCode::OK, "{open}");
        }
    }
}
