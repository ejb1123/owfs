//! One metadata server process hosting replicas of many groups.
//!
//! - The root group (0) is the replica on `--device`, served at the bare
//!   paths (and at `/g/0/`). Every metadata server is a root member (voter or
//!   learner), so each one has the routing table locally.
//! - Every other group `g` this server is listed for in the routing table
//!   gets a replica whose journal is `group-<g>.img` in the group directory,
//!   served under `/g/<g>/`.
//! - A hosting loop starts and stops replicas as the table changes, keeps
//!   each group it leads in sync with the root's global state, and, on the
//!   root leader, drives bucket moves step by step (each step idempotent and
//!   recorded in a log, so a new root leader picks up where the old one
//!   stopped).

use crate::fs::{BucketPart, FsError, Layout, Op};
use crate::raft::{RaftConfig, Role};
use crate::shard::{group_url, BucketMove, Buckets, Global, GroupId, ShardMap, ROOT_GROUP};
use crate::shardsvc::{BucketsReq, MoveBeginReq};
use crate::access::Access::{Cluster, Read, Write};
use crate::{Caller, ErrorBody, MetaError, MetaService};
use axum::{
    extract::{Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;
use tower::ServiceExt;

#[path = "node_txn.rs"]
mod txn;

/// How this server hosts groups other than the root.
#[derive(Clone)]
pub struct NodeConfig {
    /// This server's URL (`http://host:port`), as the other servers reach it.
    pub url: String,
    /// Where non-root groups keep their journals (`group-<id>.img`).
    pub group_dir: PathBuf,
    /// Size of a new group journal image (sparse).
    pub group_size: u64,
    pub layout: Layout,
    pub io: IoOptions,
    /// Template for group replicas (timeouts, compaction, max level).
    pub raft: RaftConfig,
    /// How often the hosting loop runs.
    pub tick: Duration,
}

struct Hosted {
    svc: Arc<MetaService>,
    router: Router,
}

pub struct MetaNode {
    pub root: Arc<MetaService>,
    cfg: NodeConfig,
    groups: RwLock<BTreeMap<GroupId, Hosted>>,
    http: reqwest::Client,
    /// Serializes hosting changes (start/stop of replicas).
    hosting: tokio::sync::Mutex<()>,
    coord: txn::CoordState,
    stopped: std::sync::atomic::AtomicBool,
}

impl MetaNode {
    /// Wrap the root replica and start the hosting loop.
    pub fn start(root: Arc<MetaService>, cfg: NodeConfig) -> Arc<Self> {
        let http = owfs_auth::http_builder().build().expect("http client");
        let node = Arc::new(Self { root, cfg, groups: RwLock::new(BTreeMap::new()), http, hosting: Default::default(), coord: Default::default(), stopped: Default::default() });
        tokio::spawn(hosting_loop(Arc::downgrade(&node)));
        node
    }

    /// Stop the hosting loop (it lets go of the node after its current pass).
    pub fn stop(&self) {
        self.stopped.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn url(&self) -> &str {
        &self.cfg.url
    }

    /// The replica of group `g` hosted here, if any.
    pub fn group(&self, g: GroupId) -> Option<Arc<MetaService>> {
        if g == ROOT_GROUP {
            return Some(self.root.clone());
        }
        self.groups.read().unwrap().get(&g).map(|h| h.svc.clone())
    }

    pub fn hosted(&self) -> Vec<GroupId> {
        self.groups.read().unwrap().keys().copied().collect()
    }

    fn journal_path(&self, g: GroupId) -> PathBuf {
        self.cfg.group_dir.join(format!("group-{g}.img"))
    }

    /// Start a replica of group `g` (create and format its journal if new).
    async fn host(&self, g: GroupId, initial: &[String]) -> Result<(), MetaError> {
        let path = self.journal_path(g);
        let fresh = !path.exists();
        let dev = if fresh {
            std::fs::create_dir_all(&self.cfg.group_dir).map_err(|e| MetaError::Upgrade(format!("group dir: {e}")))?;
            FileDevice::create_image(&path, self.cfg.group_size)
        } else {
            FileDevice::open(&path)
        }
        .map_err(|e| MetaError::Upgrade(format!("group {g} journal {}: {e}", path.display())))?;
        let io = IoEngine::start(dev, self.cfg.io).map_err(|e| MetaError::Upgrade(format!("group {g} io: {e}")))?;
        let mut raft = self.cfg.raft.clone();
        raft.group = g;
        raft.url = Some(group_url(&self.cfg.url, g));
        // The servers a group was created on bootstrap it (ids = positions
        // in the creation list); servers added later join.
        match initial.iter().position(|m| m == &self.cfg.url) {
            Some(i) => {
                raft.peers = initial.iter().map(|m| group_url(m, g)).collect();
                raft.id = i as u32;
                raft.join = false;
            }
            None => {
                raft.peers = vec![];
                raft.join = true;
            }
        }
        let svc = MetaService::start(io, self.cfg.layout, raft, fresh).await?;
        let router = crate::router(svc.clone());
        tracing::info!(group = g, fresh, "hosting metadata group");
        self.groups.write().unwrap().insert(g, Hosted { svc, router });
        Ok(())
    }

    /// Stop hosting `g` and delete its journal (it's no longer a member).
    fn unhost(&self, g: GroupId) {
        if self.groups.write().unwrap().remove(&g).is_some() {
            tracing::info!(group = g, "no longer hosting metadata group; removing its journal");
            let _ = std::fs::remove_file(self.journal_path(g));
        }
    }

    /// One pass: host what the table says, sync global state into the
    /// groups we lead, and (root leader) push moves forward.
    pub async fn tick(&self) {
        let global = self.root.local_global().await;
        {
            let _one = self.hosting.lock().await;
            for (&g, info) in &global.map.groups {
                if g == ROOT_GROUP || !info.members.contains(&self.cfg.url) {
                    continue;
                }
                if self.group(g).is_none() {
                    if let Err(e) = self.host(g, &info.initial).await {
                        tracing::warn!(group = g, error = %e, "can't host group");
                    }
                }
            }
            for g in self.hosted() {
                let listed = global.map.groups.get(&g).is_some_and(|i| i.members.contains(&self.cfg.url));
                if !listed {
                    // Only once the group's own configuration dropped us too
                    // (or never had us), so a replica in use is never deleted.
                    let still_member = self.group(g).is_some_and(|s| s.members().members.iter().any(|m| m.url == group_url(&self.cfg.url, g)));
                    if !still_member {
                        self.unhost(g);
                    }
                }
            }
        }
        let groups: Vec<(GroupId, Arc<MetaService>)> =
            self.groups.read().unwrap().iter().map(|(&g, h)| (g, h.svc.clone())).collect();
        for (g, svc) in groups {
            if svc.status().role == Role::Leader {
                if let Err(e) = svc.global_sync(global.clone()).await {
                    tracing::debug!(group = g, error = %e, "global sync failed");
                }
            }
        }
        // Events other groups recorded go to the root's event log.
        let hosted: Vec<Arc<MetaService>> = self.groups.read().unwrap().values().map(|h| h.svc.clone()).collect();
        for svc in hosted {
            for ev in svc.take_forward_events() {
                if let Err(e) = self.post::<_, serde_json::Value>(&global.map, ROOT_GROUP, "/events", &ev).await {
                    tracing::debug!(error = %e, kind = %ev.kind, "event not forwarded");
                }
            }
        }
        self.check_prepared().await;
        if self.root.status().role == Role::Leader {
            self.recover_txns().await;
        }
        if self.root.status().role == Role::Leader && !global.map.moves.is_empty() {
            for m in global.map.moves.clone() {
                if let Err(e) = self.drive_move(&global.map, &m).await {
                    tracing::warn!(id = m.id, fs = m.fs, from = m.from, to = m.to, error = %e, "bucket move step failed; retrying");
                }
            }
        }
    }

    // ------------------------------------------------------------ calls

    /// Base URLs of a group's replicas (root: its Raft members).
    fn group_bases(&self, map: &ShardMap, g: GroupId) -> Vec<String> {
        if g == ROOT_GROUP {
            return self.root.members().members.into_iter().map(|m| m.url).collect();
        }
        map.groups.get(&g).map(|i| i.members.iter().map(|m| group_url(m, g)).collect()).unwrap_or_default()
    }

    /// Call group `g`'s leader, following redirects (a few rounds).
    async fn call<T: DeserializeOwned>(
        &self,
        map: &ShardMap,
        g: GroupId,
        method: reqwest::Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<T, String> {
        let mut bases = self.group_bases(map, g);
        if bases.is_empty() {
            return Err(format!("group {g} has no members"));
        }
        let mut last = String::new();
        let mut i = 0;
        for _ in 0..(bases.len() * 3 + 3) {
            let base = bases[i % bases.len()].clone();
            let mut req = self.http.request(method.clone(), format!("{base}{path}")).timeout(Duration::from_secs(120));
            if let Some(b) = &body {
                req = req.header("content-type", "application/json").body(b.clone());
            }
            match req.send().await {
                Ok(r) if r.status().is_success() => return r.json::<T>().await.map_err(|e| e.to_string()),
                Ok(r) if r.status() == StatusCode::MISDIRECTED_REQUEST => {
                    let b = r.json::<ErrorBody>().await.ok();
                    last = format!("group {g}: {}", b.as_ref().map(|b| b.error.as_str()).unwrap_or("not leader"));
                    match b.and_then(|b| b.leader) {
                        Some(l) => match bases.iter().position(|x| *x == l) {
                            Some(j) => i = j,
                            None => {
                                bases.push(l);
                                i = bases.len() - 1;
                            }
                        },
                        None => {
                            i += 1;
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
                Ok(r) => {
                    let status = r.status();
                    let b = r.json::<ErrorBody>().await.ok();
                    return Err(format!("group {g} {path}: {status} {}", b.map(|b| b.error).unwrap_or_default()));
                }
                Err(e) => {
                    last = format!("group {g} {base}: {e}");
                    i += 1;
                }
            }
        }
        Err(last)
    }

    async fn post<B: Serialize, T: DeserializeOwned>(&self, map: &ShardMap, g: GroupId, path: &str, body: &B) -> Result<T, String> {
        let b = serde_json::to_vec(body).expect("serializes");
        self.call(map, g, reqwest::Method::POST, path, Some(b)).await
    }

    async fn get<T: DeserializeOwned>(&self, map: &ShardMap, g: GroupId, path: &str) -> Result<T, String> {
        self.call(map, g, reqwest::Method::GET, path, None).await
    }

    /// Propose on the root (we're its leader when driving moves).
    async fn root_op(&self, op: Op) -> Result<(), String> {
        match self.root.move_step(op).await {
            Ok(()) => Ok(()),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Push one move as far as it goes. Every step is idempotent.
    async fn drive_move(&self, map: &ShardMap, m: &BucketMove) -> Result<(), String> {
        let req = BucketsReq { fs: m.fs, buckets: m.buckets.clone() };
        if !m.committed {
            if let Err(e) = self.post::<_, ()>(map, m.from, "/bucket/freeze", &req).await {
                if e.contains("EINVAL") || e.contains("EWRONGGROUP") {
                    // Not movable as asked (a clone family would split, or
                    // the source doesn't hold them): give up cleanly.
                    let _ = self.post::<_, ()>(map, m.from, "/bucket/unfreeze", &req).await;
                    tracing::warn!(id = m.id, error = %e, "bucket move refused by the source; aborting");
                    return self.root_op(Op::MoveAbort { id: m.id }).await;
                }
                return Err(e);
            }
            let parts: Vec<BucketPart> = self.post(map, m.from, "/bucket/export", &req).await?;
            // Discard anything a failed earlier attempt left on the target.
            self.post::<_, ()>(map, m.to, "/bucket/drop", &req).await?;
            for p in &parts {
                self.post::<_, ()>(map, m.to, "/bucket/import", p).await?;
            }
            self.root_op(Op::MoveCommit { id: m.id }).await?;
            tracing::info!(id = m.id, fs = m.fs, buckets = m.buckets.iter().count(), from = m.from, to = m.to, parts = parts.len(), "bucket move committed");
        }
        self.post::<_, ()>(map, m.to, "/bucket/activate", &req).await?;
        self.post::<_, ()>(map, m.from, "/bucket/drop", &req).await?;
        self.root_op(Op::MoveEnd { id: m.id }).await
    }

    // ------------------------------------------------------------ admin

    /// Root leader: move `buckets` of `fs` to group `to`. Splits the request
    /// by current owner and widens each part to whole clone families.
    /// Returns the move ids (the hosting loop carries them out).
    pub async fn move_buckets(&self, fs: u32, buckets: Buckets, to: GroupId) -> Result<Vec<u64>, MetaError> {
        let map = self.root.shard_map().await?;
        if to != ROOT_GROUP && !map.groups.contains_key(&to) {
            return Err(MetaError::Fs(FsError::NotFound));
        }
        let mut by_from: BTreeMap<GroupId, std::collections::BTreeSet<u16>> = BTreeMap::new();
        for b in buckets.iter() {
            let from = map.group_of_bucket(fs, b);
            if from != to {
                by_from.entry(from).or_default().insert(b);
            }
        }
        let mut ids = Vec::new();
        for (from, set) in by_from {
            let want = Buckets::Some(set);
            let closed: Buckets =
                self.post(&map, from, "/bucket/closure", &BucketsReq { fs, buckets: want }).await.map_err(MetaError::Membership)?;
            let closed = closed.intersect(&map.buckets_of(fs, from));
            ids.push(self.root.move_begin(MoveBeginReq { fs, buckets: closed, from, to }).await?);
        }
        Ok(ids)
    }

    /// Root leader: add a server to group `g` (it must be a root member):
    /// list it in the table (it starts a joining replica), then add it to
    /// the group's Raft configuration.
    pub async fn group_add(&self, g: GroupId, url: &str) -> Result<crate::raft::MembersInfo, MetaError> {
        let url = url.trim_end_matches('/').to_string();
        let map = self.root.shard_map().await?;
        let info = map.groups.get(&g).ok_or(MetaError::Fs(FsError::NotFound))?.clone();
        if !self.root.members().members.iter().any(|m| m.url == url) {
            return Err(MetaError::Membership(format!("{url} isn't a member of the root group: add it there first")));
        }
        if !info.members.contains(&url) {
            let mut members = info.members.clone();
            members.push(url.clone());
            self.root.group_members(g, members).await?;
        }
        let map = self.root.shard_map().await?;
        let req = crate::raft::AddMemberReq { url: group_url(&url, g), learner: false };
        self.post(&map, g, "/raft/members/add", &req).await.map_err(MetaError::Membership)
    }

    /// Root leader: take a server out of group `g` (Raft first, then the table).
    pub async fn group_remove(&self, g: GroupId, url: &str) -> Result<(), MetaError> {
        let url = url.trim_end_matches('/').to_string();
        let map = self.root.shard_map().await?;
        let info = map.groups.get(&g).ok_or(MetaError::Fs(FsError::NotFound))?.clone();
        let members: crate::raft::MembersInfo = self.get(&map, g, "/raft/members").await.map_err(MetaError::Membership)?;
        if let Some(m) = members.members.iter().find(|m| m.url == group_url(&url, g)) {
            let _: crate::raft::MembersInfo = self
                .post(&map, g, "/raft/members/remove", &crate::raft::MemberReq { id: m.id })
                .await
                .map_err(MetaError::Membership)?;
        }
        let members: Vec<String> = info.members.into_iter().filter(|m| *m != url).collect();
        self.root.group_members(g, members).await?;
        Ok(())
    }
}

async fn hosting_loop(node: Weak<MetaNode>) {
    loop {
        let Some(n) = node.upgrade() else { return };
        if n.stopped.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        let tick = n.cfg.tick;
        n.tick().await;
        drop(n);
        tokio::time::sleep(tick).await;
    }
}

// ------------------------------------------------------------------ HTTP

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MoveBucketsReq {
    pub fs: u32,
    pub buckets: Buckets,
    pub to: GroupId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GroupMemberReq {
    pub group: GroupId,
    pub url: String,
}

/// Where each group's leader is, as this server sees it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeStatus {
    pub url: String,
    pub groups: Vec<(GroupId, crate::raft::RaftStatus)>,
}

type N = State<Arc<MetaNode>>;

/// The whole server: the root group's routes at the bare paths, every
/// group's routes under `/g/{g}/`, and the node-level admin routes.
pub fn node_router(node: Arc<MetaNode>) -> Router {
    crate::metrics::register_node(&node); // the other groups' series in /metrics
    let admin = Router::new()
        .route(
            "/shard/move",
            post(|State(n): N, c: Caller, Json(r): Json<MoveBucketsReq>| async move {
                n.root.allow(&c, Cluster).await?;
                n.move_buckets(r.fs, r.buckets, r.to).await.map(Json)
            }),
        )
        .route(
            "/shard/group/add",
            post(|State(n): N, c: Caller, Json(r): Json<GroupMemberReq>| async move {
                n.root.allow(&c, Cluster).await?;
                n.group_add(r.group, &r.url).await.map(Json)
            }),
        )
        .route(
            "/shard/group/remove",
            post(|State(n): N, c: Caller, Json(r): Json<GroupMemberReq>| async move {
                n.root.allow(&c, Cluster).await?;
                n.group_remove(r.group, &r.url).await.map(Json)
            }),
        )
        .route(
            "/node/status",
            get(|State(n): N, c: Caller| async move {
                n.root.allow(&c, Cluster).await?;
                let mut groups = vec![(ROOT_GROUP, n.root.status())];
                for g in n.hosted() {
                    if let Some(s) = n.group(g) {
                        groups.push((g, s.status()));
                    }
                }
                Ok::<_, MetaError>(Json(NodeStatus { url: n.cfg.url.clone(), groups }))
            }),
        )
        // Cross-group namespace ops (the root coordinates): same checks as
        // the single-group routes.
        .route(
            "/txn/rename",
            post(|State(n): N, c: Caller, Json(r): Json<crate::RenameReq>| async move {
                n.root.allow(&c, Write(r.parent)).await?;
                n.root.allow(&c, Write(r.new_parent)).await?;
                n.txn_rename(r).await.map(Json)
            }),
        )
        .route(
            "/txn/unlink",
            post(|State(n): N, c: Caller, Json(r): Json<crate::NameReq>| async move {
                n.root.allow(&c, Write(r.parent)).await?;
                n.txn_unlink(r).await.map(Json)
            }),
        )
        .route(
            "/txn/rmdir",
            post(|State(n): N, c: Caller, Json(r): Json<crate::NameReq>| async move {
                n.root.allow(&c, Write(r.parent)).await?;
                n.txn_rmdir(r).await.map(Json)
            }),
        )
        .route(
            "/txn/mkdir",
            post(|State(n): N, c: Caller, Json(r): Json<crate::NameReq>| async move {
                n.root.allow(&c, Write(r.parent)).await?;
                n.txn_mkdir(r).await.map(Json)
            }),
        )
        .route(
            "/txn/clone",
            post(|State(n): N, c: Caller, Json(r): Json<crate::CloneReq>| async move {
                n.root.allow(&c, Read(r.src)).await?;
                n.root.allow(&c, Write(r.parent)).await?;
                n.txn_clone(r).await.map(Json)
            }),
        )
        // `/g/{g}/...` is matched by hand: a route with path parameters
        // would leave them in the request for the group router's own
        // `Path` extractors to trip over.
        .fallback(dispatch)
        .with_state(node.clone());
    crate::router(node.root.clone()).merge(admin)
}

async fn dispatch(State(n): N, req: Request) -> Response {
    let Some((gid, rest)) = req
        .uri()
        .path()
        .strip_prefix("/g/")
        .and_then(|p| p.split_once('/'))
        .and_then(|(g, r)| Some((g.parse::<GroupId>().ok()?, r.to_string())))
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let router = if gid == ROOT_GROUP {
        crate::router(n.root.clone())
    } else {
        match n.groups.read().unwrap().get(&gid) {
            Some(h) => h.router.clone(),
            None => {
                // Not hosted here (yet, or any more): send the client back
                // to the routing table.
                let body = ErrorBody { error: FsError::WrongGroup.errno_name(), leader: None, ino: None };
                return (StatusCode::MISDIRECTED_REQUEST, Json(body)).into_response();
            }
        }
    };
    let (mut parts, body) = req.into_parts();
    let pq = match parts.uri.query() {
        Some(q) => format!("/{rest}?{q}"),
        None => format!("/{rest}"),
    };
    parts.uri = match pq.parse() {
        Ok(u) => u,
        Err(_) => return StatusCode::BAD_REQUEST.into_response(),
    };
    match router.oneshot(Request::from_parts(parts, body)).await {
        Ok(r) => r,
        Err(never) => match never {},
    }
}

impl Global {
    pub fn group_of(&self, ino: u64) -> GroupId {
        self.map.group_of(ino)
    }
}

/// Percent-encode a path segment (file names can contain anything but '/').
pub(crate) fn encode(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for b in name.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}
