//! Client for the owfs metadata service.

use owfs_meta::access;
use crate::{ClientError, Node};
use owfs_core::layout::StripeLayout;
use owfs_core::NodeId;
use owfs_meta::fs::{DirEntry, FsError, Inode, Layout, NodeInfo, NodeState, SnapshotInfo, StripeLoc, Wal};
use owfs_meta::shard::{group_url, server_of, GroupId, ShardMap, ROOT_GROUP};
use owfs_meta::{
    AddNodeReq, CloneReq, ClusterConfig, CommitReq, ErrorBody, LeaseReq, LeaseResp, Mutated, NameReq, NodeStateReq,
    PlacementReq, RenameReq, SetAttrReq, SnapReq, SnapshotMap, WalStartReq,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// A failpoint fired (fault-injection tests only).
fn fault(f: owfs_fault::Fault) -> ClientError {
    ClientError::Meta(f.to_string())
}

/// Default metadata service URL(s): `$OWFS_META`, else `OWFS_META=` from
/// `/etc/owfs/owfs.env` (written by packaging/setup), else localhost.
pub fn default_meta_url() -> String {
    if let Ok(m) = std::env::var("OWFS_META") {
        if !m.trim().is_empty() {
            return m;
        }
    }
    let conf = std::env::var("OWFS_CONF").unwrap_or_else(|_| "/etc/owfs/owfs.env".into());
    std::fs::read_to_string(conf)
        .ok()
        .and_then(|s| s.lines().find_map(|l| l.trim().strip_prefix("OWFS_META=").map(|v| v.trim().trim_matches('"').to_string())))
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| "http://127.0.0.1:7000".into())
}

/// One Raft group's servers and which one we think leads.
struct Conn {
    /// Known servers of the group: the configured ones, plus leaders we were
    /// redirected to that weren't listed (servers added since).
    bases: std::sync::RwLock<Vec<String>>,
    current: AtomicUsize,
}

impl Conn {
    fn new(bases: Vec<String>) -> Self {
        Self { bases: std::sync::RwLock::new(bases), current: AtomicUsize::new(0) }
    }

    fn rotate(&self, from: usize) {
        let n = self.bases.read().unwrap().len();
        let _ = self.current.compare_exchange(from, (from + 1) % n, Ordering::Relaxed, Ordering::Relaxed);
    }

    /// Index of `url` among the known servers, adding it if it's new.
    fn learn(&self, url: &str) -> usize {
        let url = url.trim_end_matches('/');
        if let Some(i) = self.bases.read().unwrap().iter().position(|b| b == url) {
            return i;
        }
        let mut b = self.bases.write().unwrap();
        match b.iter().position(|x| x == url) {
            Some(i) => i,
            None => {
                b.push(url.to_string());
                b.len() - 1
            }
        }
    }
}

/// Client for the metadata service. Accepts a comma-separated list of
/// metadata servers (the root Raft group): requests go to the current
/// leader, following "not leader" redirects and failing over on connection
/// errors. With sharded metadata (docs/design-metashard.md), each request
/// goes to the group that owns its key, found in the routing table that the
/// root group serves; a single-group cluster works exactly as before.
#[derive(Clone)]
pub struct MetaClient {
    root: Arc<Conn>,
    /// Other groups, by id.
    groups: Arc<std::sync::Mutex<std::collections::HashMap<GroupId, Arc<Conn>>>>,
    /// Routing table (None: not fetched yet).
    map: Arc<std::sync::RwLock<Option<Arc<ShardMap>>>>,
    http: reqwest::Client,
}

/// How long a request keeps retrying through leader elections / restarts:
/// the same patience as data writes (default 60 s).
fn failover_wait() -> Duration {
    crate::write_patience()
}

const REMOTE: &str = "EREMOTE ";

/// What a request is about, for routing.
#[derive(Clone, Copy)]
enum Key {
    /// The root group (cluster-global state).
    Root,
    /// The group owning this inode (or directory, for entry ops).
    Ino(u64),
}

impl MetaClient {
    pub fn new(base: &str) -> Result<Self, ClientError> {
        let http = owfs_auth::http_builder()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(20))
            .build()?;
        let bases: Vec<String> =
            base.split(',').map(|b| owfs_auth::url(b.trim().trim_end_matches('/'))).filter(|b| !b.is_empty()).collect();
        if bases.is_empty() {
            return Err(ClientError::Meta("no metadata server URL given".into()));
        }
        Ok(Self {
            root: Arc::new(Conn::new(bases)),
            groups: Default::default(),
            map: Default::default(),
            http,
        })
    }

    /// The routing table, fetched from the root once and on `EWRONGGROUP`.
    /// A server without sharding (older release) means a single group.
    async fn shard_map(&self) -> Arc<ShardMap> {
        if let Some(m) = self.map.read().unwrap().clone() {
            return m;
        }
        self.refresh_map().await
    }

    async fn refresh_map(&self) -> Arc<ShardMap> {
        let fetched = match self.send(&self.root, |base| self.http.get(format!("{base}/shard/map"))).await {
            Ok(r) if r.status().is_success() => r.json::<ShardMap>().await.ok(),
            // 404 (older server) or anything else: today's single group.
            _ => None,
        };
        let m = Arc::new(fetched.unwrap_or_default());
        *self.map.write().unwrap() = Some(m.clone());
        m
    }

    /// The group serving `key`, and its connection.
    async fn conn_for(&self, key: Key) -> (GroupId, Arc<Conn>) {
        let g = match key {
            Key::Root => ROOT_GROUP,
            Key::Ino(ino) => {
                let map = self.shard_map().await;
                if map.single_group() {
                    ROOT_GROUP
                } else {
                    map.group_of(ino)
                }
            }
        };
        (g, self.conn(g).await)
    }

    async fn conn(&self, g: GroupId) -> Arc<Conn> {
        if g == ROOT_GROUP {
            return self.root.clone();
        }
        if let Some(c) = self.groups.lock().unwrap().get(&g) {
            return c.clone();
        }
        let map = self.shard_map().await;
        let bases: Vec<String> = map.groups.get(&g).map(|i| i.members.iter().map(|m| group_url(m, g)).collect()).unwrap_or_default();
        // Unknown group (stale table): any root server forwards /g/<g>/.
        let bases = if bases.is_empty() {
            self.root.bases.read().unwrap().iter().map(|b| group_url(server_of(b), g)).collect()
        } else {
            bases
        };
        self.groups.lock().unwrap().entry(g).or_insert_with(|| Arc::new(Conn::new(bases))).clone()
    }

    /// Send to a group's leader, retrying through redirects and failovers.
    async fn send(&self, conn: &Conn, build: impl Fn(&str) -> reqwest::RequestBuilder) -> Result<reqwest::Response, ClientError> {
        let deadline = std::time::Instant::now() + failover_wait();
        let mut backoff = Duration::from_millis(25);
        loop {
            let (i, base) = {
                let b = conn.bases.read().unwrap();
                let i = conn.current.load(Ordering::Relaxed) % b.len();
                (i, b[i].clone())
            };
            let result = build(&base).send().await;
            let retry = match result {
                Ok(r) if r.status() == reqwest::StatusCode::MISDIRECTED_REQUEST => {
                    let body = r.json::<ErrorBody>().await.ok();
                    if body.as_ref().is_some_and(|b| b.error == "EWRONGGROUP") {
                        return Err(ClientError::Fs(FsError::WrongGroup));
                    }
                    match body.and_then(|b| b.leader) {
                        Some(l) => conn.current.store(conn.learn(&owfs_auth::url(&l)), Ordering::Relaxed),
                        None => conn.rotate(i), // election in progress: try another
                    }
                    ClientError::Meta("no metadata leader available".into())
                }
                Ok(r) => return Ok(r),
                Err(e) if e.is_connect() || e.is_timeout() || e.is_request() => {
                    conn.rotate(i);
                    ClientError::Http(e)
                }
                Err(e) => return Err(e.into()),
            };
            if std::time::Instant::now() + backoff > deadline {
                return Err(retry);
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_millis(500));
        }
    }

    async fn decode<T: DeserializeOwned>(r: reqwest::Response) -> Result<T, ClientError> {
        if r.status().is_success() {
            return Ok(r.json().await?);
        }
        let status = r.status();
        let text = r.text().await.unwrap_or_default();
        let body: Option<ErrorBody> = serde_json::from_str(&text).ok();
        if body.is_none() {
            return Err(ClientError::Meta(format!("{status}: {}", text.chars().take(300).collect::<String>())));
        }
        match body.as_ref().and_then(|b| FsError::from_errno_name(&b.error)) {
            Some(e) => Err(ClientError::Fs(e)),
            // A directory entry whose inode lives in another group.
            None if body.as_ref().is_some_and(|b| b.error == "EREMOTE" && b.ino.is_some()) => {
                Err(ClientError::Meta(format!("{REMOTE}{}", body.unwrap().ino.unwrap())))
            }
            None => Err(ClientError::Meta(format!("{status}: {}", body.map(|b| b.error).unwrap_or_default()))),
        }
    }

    /// Send to the group owning `key`; refresh the table and retry if the
    /// group says it doesn't own it (a bucket moved).
    async fn routed<T: DeserializeOwned>(
        &self,
        key: Key,
        build: impl Fn(&reqwest::Client, &str) -> reqwest::RequestBuilder,
    ) -> Result<T, ClientError> {
        let mut tries = 0;
        loop {
            let (_, conn) = self.conn_for(key).await;
            let r = match self.send(&conn, |base| build(&self.http, base)).await {
                Ok(r) => Self::decode(r).await,
                Err(e) => Err(e),
            };
            match r {
                // Moving buckets answer EBUSY/EWRONGGROUP for a moment.
                Err(ClientError::Fs(FsError::WrongGroup)) if tries < 50 => {
                    tries += 1;
                    self.refresh_map().await;
                    tokio::time::sleep(Duration::from_millis((20 * tries).min(500))).await;
                }
                r => return r,
            }
        }
    }

    async fn get_at<T: DeserializeOwned>(&self, key: Key, path: &str) -> Result<T, ClientError> {
        self.routed(key, |h, base| h.get(format!("{base}{path}"))).await
    }

    async fn post_at<B: Serialize, T: DeserializeOwned>(&self, key: Key, path: &str, body: &B) -> Result<T, ClientError> {
        self.routed(key, |h, base| h.post(format!("{base}{path}")).json(body)).await
    }

    /// Root group (cluster-global routes).
    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        self.get_at(Key::Root, path).await
    }

    async fn post<B: Serialize, T: DeserializeOwned>(&self, path: &str, body: &B) -> Result<T, ClientError> {
        self.post_at(Key::Root, path, body).await
    }

    /// Every group (root first), for scans.
    async fn all_groups(&self) -> Vec<GroupId> {
        let map = self.refresh_map().await;
        let mut v = vec![ROOT_GROUP];
        v.extend(map.groups.keys().copied().filter(|&g| g != ROOT_GROUP));
        v
    }

    /// GET `path` on every group and concatenate the answers.
    async fn scan<T: DeserializeOwned>(&self, path: &str) -> Result<Vec<T>, ClientError> {
        let mut out = Vec::new();
        for g in self.all_groups().await {
            let conn = self.conn(g).await;
            let r = self.send(&conn, |base| self.http.get(format!("{base}{path}"))).await?;
            out.extend(Self::decode::<Vec<T>>(r).await?);
        }
        Ok(out)
    }

    /// The current routing table (fetched fresh).
    pub async fn routing(&self) -> Result<ShardMap, ClientError> {
        Ok((*self.refresh_map().await).clone())
    }

    pub async fn config(&self) -> Result<ClusterConfig, ClientError> {
        self.get("/config").await
    }
    pub async fn inode(&self, ino: u64) -> Result<Inode, ClientError> {
        self.get_at(Key::Ino(ino), &format!("/inode/{ino}")).await
    }
    /// Looks in the directory's group; an entry whose inode lives in
    /// another group is fetched from there.
    pub async fn lookup(&self, parent: u64, name: &str) -> Result<Inode, ClientError> {
        match self.get_at(Key::Ino(parent), &format!("/lookup/{parent}/{}", encode(name))).await {
            Err(ClientError::Meta(m)) if m.starts_with(REMOTE) => {
                let ino: u64 = m[REMOTE.len()..].parse().map_err(|_| ClientError::Meta(m.clone()))?;
                self.inode(ino).await
            }
            r => r,
        }
    }
    pub async fn readdir(&self, ino: u64) -> Result<Vec<DirEntry>, ClientError> {
        self.get_at(Key::Ino(ino), &format!("/readdir/{ino}")).await
    }
    /// In a filesystem split over several groups, new directories are
    /// placed by hash (the root coordinates when that's another group).
    pub async fn mkdir(&self, parent: u64, name: &str, mode: u32) -> Result<Mutated, ClientError> {
        let req = NameReq { parent, name: name.into(), mode, layout: None };
        if self.shard_map().await.splits.contains_key(&owfs_meta::shard::fs_of(parent)) {
            return self.post("/txn/mkdir", &req).await;
        }
        self.post_at(Key::Ino(parent), "/mkdir", &req).await
    }
    /// Try the group holding the key; if the op spans groups, the root
    /// runs it as a transaction.
    async fn or_txn<B: Serialize>(&self, key: Key, path: &str, body: &B) -> Result<Mutated, ClientError> {
        match self.post_at(key, path, body).await {
            Err(ClientError::Fs(FsError::CrossGroup)) => self.post(&format!("/txn{path}"), body).await,
            r => r,
        }
    }
    pub async fn create(&self, parent: u64, name: &str, mode: u32) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(parent), "/create", &NameReq { parent, name: name.into(), mode, layout: None }).await
    }
    pub async fn unlink(&self, parent: u64, name: &str) -> Result<Mutated, ClientError> {
        self.or_txn(Key::Ino(parent), "/unlink", &NameReq { parent, name: name.into(), mode: 0, layout: None }).await
    }
    pub async fn rmdir(&self, parent: u64, name: &str) -> Result<Mutated, ClientError> {
        self.or_txn(Key::Ino(parent), "/rmdir", &NameReq { parent, name: name.into(), mode: 0, layout: None }).await
    }
    /// Create a file with an erasure-coding layout of its own (chunk size 0
    /// = the cluster's). Fails, removing the file again, if the server
    /// ignored the layout (a release without per-file layouts).
    pub async fn create_with_layout(&self, parent: u64, name: &str, mode: u32, layout: Layout) -> Result<Mutated, ClientError> {
        let m: Mutated = self.post_at(Key::Ino(parent), "/create", &NameReq { parent, name: name.into(), mode, layout: Some(layout) }).await?;
        let got = m.inode.as_ref().and_then(|i| i.layout);
        let matches = got.is_some_and(|g| {
            g.data == layout.data && g.parity == layout.parity && (layout.chunk_size == 0 || g.chunk_size == layout.chunk_size)
        });
        if !matches {
            let _ = self.unlink(parent, name).await;
            return Err(ClientError::Meta(format!(
                "the metadata server created {name:?} as {} instead of {layout}: it doesn't support per-file layouts; upgrade it",
                got.map_or("?".into(), |g| g.to_string())
            )));
        }
        Ok(m)
    }
    pub async fn rename(&self, parent: u64, name: &str, new_parent: u64, new_name: &str) -> Result<Mutated, ClientError> {
        self.or_txn(Key::Ino(parent), "/rename", &RenameReq { parent, name: name.into(), new_parent, new_name: new_name.into() }).await
    }
    pub async fn setattr(&self, req: SetAttrReq) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(req.ino), "/setattr", &req).await
    }
    /// POSIX metadata op (`LEVEL_POSIX`): mknod/symlink/link/setattrs/xattrs/rename flags.
    /// Goes to the group holding the directory (entry ops) or the inode;
    /// an op whose keys span groups fails with ECROSSGROUP (never half-done).
    pub async fn posix(&self, req: owfs_meta::posix_api::PosixReq) -> Result<Mutated, ClientError> {
        use owfs_meta::posix_api::PosixReq::*;
        let key = match &req {
            MkNode { parent, .. } | Unlink { parent, .. } | Link { parent, .. } | Rename { parent, .. } => *parent,
            SetAttrs { ino, .. } | SetXattr { ino, .. } | RemoveXattr { ino, .. } => *ino,
        };
        self.post_at(Key::Ino(key), "/posix", &req).await
    }
    /// Groups other than the root (empty in a single-group cluster).
    async fn other_groups(&self) -> Vec<GroupId> {
        let map = self.shard_map().await;
        if map.single_group() {
            return vec![];
        }
        map.groups.keys().copied().filter(|&g| g != ROOT_GROUP).collect()
    }
    /// POST to every other group, ignoring failures (sessions recreate
    /// themselves on renew wherever they're missing).
    async fn to_other_groups<B: Serialize>(&self, path: &str, body: &B) {
        for g in self.other_groups().await {
            let conn = self.conn(g).await;
            let _ = self.send(&conn, |base| self.http.post(format!("{base}{path}")).json(body)).await;
        }
    }
    /// Open (id 0) or renew a client session (locks belong to sessions).
    /// The root hands out the id; every group learns the session, since a
    /// session's opens and locks live with each inode's group.
    pub async fn session(&self, id: u64) -> Result<owfs_meta::lock_api::SessionResp, ClientError> {
        let r: owfs_meta::lock_api::SessionResp = self.post("/session", &owfs_meta::lock_api::SessionReq { id }).await?;
        self.to_other_groups("/session/adopt", &owfs_meta::lock_api::SessionReq { id: r.id }).await;
        Ok(r)
    }
    pub async fn session_close(&self, id: u64) -> Result<(), ClientError> {
        self.to_other_groups("/session/close", &owfs_meta::lock_api::SessionReq { id }).await;
        self.post("/session/close", &owfs_meta::lock_api::SessionReq { id }).await
    }
    /// Take a lock (waits server-side up to a few seconds if `wait`).
    pub async fn lock(&self, req: &owfs_meta::lock_api::LockReq) -> Result<owfs_meta::lock_api::LockResp, ClientError> {
        self.post_at(Key::Ino(req.ino), "/lock", req).await
    }
    pub async fn lock_test(&self, req: &owfs_meta::lock_api::LockReq) -> Result<owfs_meta::lock_api::LockResp, ClientError> {
        self.post_at(Key::Ino(req.ino), "/lock/test", req).await
    }
    pub async fn unlock(&self, req: &owfs_meta::lock_api::UnlockReq) -> Result<(), ClientError> {
        self.post_at(Key::Ino(req.ino), "/unlock", req).await
    }
    /// Ask for a cache grant (W7); waits a few seconds server-side for holders.
    pub async fn grant(&self, req: &owfs_meta::lock_api::GrantReq) -> Result<owfs_meta::lock_api::GrantResp, ClientError> {
        self.post_at(Key::Ino(req.ino), "/grant", req).await
    }
    pub async fn grant_release(&self, req: &owfs_meta::lock_api::GrantReq) -> Result<(), ClientError> {
        self.post_at(Key::Ino(req.ino), "/grant/release", req).await
    }
    /// Long poll for revokes (also renews the session). With several
    /// groups, polls them all at once and merges what they report.
    pub async fn session_events(&self, id: u64) -> Result<owfs_meta::lock_api::EventsResp, ClientError> {
        let req = owfs_meta::lock_api::SessionReq { id };
        let others = self.other_groups().await;
        if others.is_empty() {
            return self.post("/session/events", &req).await;
        }
        let polls = others.into_iter().map(|g| {
            let req = req.clone();
            async move {
                let conn = self.conn(g).await;
                match self.send(&conn, |base| self.http.post(format!("{base}/session/events")).json(&req)).await {
                    Ok(r) => Self::decode::<owfs_meta::lock_api::EventsResp>(r).await.ok(),
                    Err(_) => None,
                }
            }
        });
        let (root, rest) = futures::join!(self.post::<_, owfs_meta::lock_api::EventsResp>("/session/events", &req), futures::future::join_all(polls));
        let mut root = root?;
        for r in rest.into_iter().flatten() {
            root.revoke.extend(r.revoke);
        }
        root.revoke.sort();
        root.revoke.dedup();
        Ok(root)
    }
    // ------------------------------------------------ file logs (P3)

    /// A new file log in filesystem `fs`.
    /// `crypt`: an encrypted log (`LEVEL_FILE_CRYPT`).
    pub async fn flog_create(&self, fs: u32, crypt: Option<owfs_meta::fs::VolCrypt>) -> Result<Mutated, ClientError> {
        self.post("/flog/create", &owfs_meta::files_api::FlogCreateReq { fs, crypt }).await
    }
    pub async fn flogs(&self, fs: u32) -> Result<Vec<u64>, ClientError> {
        self.get(&format!("/flogs/{fs}")).await
    }
    /// A packed file's extents (file block, run).
    pub async fn file_map(&self, ino: u64) -> Result<Vec<(u64, owfs_meta::fs::FExt)>, ClientError> {
        self.get(&format!("/fmap/{ino}")).await
    }
    pub async fn file_write(&self, req: &owfs_meta::files_api::FileWriteReq) -> Result<Mutated, ClientError> {
        self.post("/file/write", req).await
    }
    pub async fn file_punch(&self, req: &owfs_meta::files_api::FilePunchReq) -> Result<Mutated, ClientError> {
        self.post("/file/punch", req).await
    }
    pub async fn file_relocate(&self, req: &owfs_meta::files_api::FileRelocateReq) -> Result<Mutated, ClientError> {
        self.post("/file/relocate", req).await
    }
    /// Live blocks per epoch of a file log.
    pub async fn flog_usage(&self, log: u64) -> Result<Vec<(u64, u64)>, ClientError> {
        self.get(&format!("/flog/{log}/usage")).await
    }
    pub async fn flog_live(&self, log: u64, epoch: u64) -> Result<Vec<owfs_meta::fs::LiveRun>, ClientError> {
        self.get(&format!("/flog/{log}/live/{epoch}")).await
    }

    /// This client has `ino` open (keeps it alive as an orphan if unlinked).
    pub async fn open_ref(&self, session: u64, ino: u64) -> Result<(), ClientError> {
        self.post_at(Key::Ino(ino), "/open", &owfs_meta::lock_api::OpenReq { session, ino }).await
    }
    /// Last close on this client; returns stripes of a reaped orphan to delete.
    pub async fn close_ref(&self, session: u64, ino: u64) -> Result<Vec<owfs_meta::fs::FreedStripe>, ClientError> {
        self.post_at(Key::Ino(ino), "/close", &owfs_meta::lock_api::OpenReq { session, ino }).await
    }
    /// Entries (with attributes) after readdir cookie `after` (0 = start).
    pub async fn readdir_plus(&self, ino: u64, after: u64, limit: usize) -> Result<Vec<owfs_meta::fs::DirEntryPlus>, ClientError> {
        self.get_at(Key::Ino(ino), &format!("/posix/readdir/{ino}?after={after}&limit={limit}")).await
    }
    /// Current stripe map of a file.
    pub async fn stripes(&self, ino: u64) -> Result<Vec<(u64, StripeLoc)>, ClientError> {
        self.get_at(Key::Ino(ino), &format!("/stripes/{ino}")).await
    }
    /// Every stripe in the filesystem (manager scans).
    pub async fn all_stripes(&self) -> Result<Vec<(u64, u64, StripeLoc)>, ClientError> {
        self.scan("/allstripes").await
    }
    /// Conditional shard move; `FsError::Stale` if the stripe was rewritten.
    pub async fn update_placement(&self, req: PlacementReq) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(req.ino), "/placement", &req).await
    }
    pub async fn snapshot(&self, ino: u64, name: &str) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/snapshot", &SnapReq { ino, name: name.into() }).await
    }
    pub async fn delete_snapshot(&self, ino: u64, name: &str) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/snapshot/delete", &SnapReq { ino, name: name.into() }).await
    }
    pub async fn rollback(&self, ino: u64, name: &str) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/rollback", &SnapReq { ino, name: name.into() }).await
    }
    pub async fn snapshots(&self, ino: u64) -> Result<Vec<SnapshotInfo>, ClientError> {
        self.get_at(Key::Ino(ino), &format!("/snapshots/{ino}")).await
    }
    pub async fn snapshot_map(&self, ino: u64, name: &str) -> Result<SnapshotMap, ClientError> {
        self.get_at(Key::Ino(ino), &format!("/snapshot/{ino}/{}", encode(name))).await
    }
    pub async fn clone_file(&self, req: CloneReq) -> Result<Mutated, ClientError> {
        self.or_txn(Key::Ino(req.src), "/clone", &req).await
    }
    /// Take or renew the exclusive write lease (`FsError::Busy` if another
    /// live holder has it; that holder is then asked to hand over).
    pub async fn lease_acquire(&self, ino: u64, holder: &str, renewal: bool) -> Result<LeaseResp, ClientError> {
        owfs_fault::point("meta.lease").map_err(fault)?;
        self.post_at(Key::Ino(ino), "/lease/acquire", &LeaseReq { ino, holder: holder.into(), renewal }).await
    }
    pub async fn lease_release(&self, ino: u64, holder: &str) -> Result<(), ClientError> {
        self.post_at(Key::Ino(ino), "/lease/release", &LeaseReq { ino, holder: holder.into(), renewal: true }).await
    }
    /// Start a new write-ahead-log epoch for a file (returns the inode, whose
    /// `wal` names the epoch).
    pub async fn wal_start(&self, ino: u64, nodes: Vec<u32>) -> Result<Mutated, ClientError> {
        self.wal_start_fenced(ino, nodes, None).await
    }
    /// `wal_start` as the lease holder with generation `fence` (from
    /// `LeaseResp.gen`): ESTALE if another holder took the lease since.
    pub async fn wal_start_fenced(&self, ino: u64, nodes: Vec<u32>, fence: Option<u64>) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/wal/start", &WalStartReq { ino, nodes, fence }).await
    }
    /// Every file with a write-ahead log (scrub).
    pub async fn wals(&self) -> Result<Vec<(u64, Wal)>, ClientError> {
        self.scan("/wals").await
    }
    /// Make an empty file a segment-log volume.
    /// Set a volume's wrapped encryption keys (conditional on `expect`, the
    /// generations it has now).
    pub async fn set_volume_keys(&self, ino: u64, expect: Vec<u8>, crypt: owfs_meta::fs::VolCrypt) -> Result<Mutated, ClientError> {
        self.post("/volume/keys", &owfs_meta::VolumeKeysReq { ino, expect, crypt }).await
    }
    pub async fn seg_init(&self, ino: u64) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/seg/init", &owfs_meta::SegInitReq { ino }).await
    }
    /// Open the next segment epoch of a volume; returns the updated inode.
    pub async fn epoch_start(&self, ino: u64, nodes: Vec<u32>, seal: Option<(u64, u64)>) -> Result<Mutated, ClientError> {
        self.epoch_start_fenced(ino, nodes, seal, None, None).await
    }
    pub async fn epoch_start_fenced(
        &self,
        ino: u64,
        nodes: Vec<u32>,
        seal: Option<(u64, u64)>,
        fence: Option<u64>,
        key_gen: Option<u8>,
    ) -> Result<Mutated, ClientError> {
        owfs_fault::point("meta.epoch_start").map_err(fault)?;
        self.post_at(Key::Ino(ino), "/seg/epoch", &owfs_meta::EpochStartReq { ino, nodes, seal, fence, key_gen }).await
    }
    pub async fn map_checkpoint(&self, ino: u64, ckpt: owfs_meta::fs::MapCheckpoint) -> Result<Mutated, ClientError> {
        self.map_checkpoint_fenced(ino, ckpt, None).await
    }
    pub async fn map_checkpoint_fenced(&self, ino: u64, ckpt: owfs_meta::fs::MapCheckpoint, fence: Option<u64>) -> Result<Mutated, ClientError> {
        owfs_fault::point("meta.checkpoint").map_err(fault)?;
        self.post_at(Key::Ino(ino), "/seg/checkpoint", &owfs_meta::CheckpointReq { ino, ckpt, fence }).await
    }
    /// Every segment-log volume (scrub).
    /// Pin a just-written map checkpoint as segment-volume snapshot `name`.
    pub async fn seg_snapshot(&self, ino: u64, name: &str, ckpt: owfs_meta::fs::MapCheckpoint, size: u64) -> Result<(), ClientError> {
        self.seg_snapshot_fenced(ino, name, ckpt, size, None).await
    }
    pub async fn seg_snapshot_fenced(
        &self,
        ino: u64,
        name: &str,
        ckpt: owfs_meta::fs::MapCheckpoint,
        size: u64,
        fence: Option<u64>,
    ) -> Result<(), ClientError> {
        let _: Mutated = self.post_at(Key::Ino(ino), "/seg/snapshot", &owfs_meta::SegSnapshotReq { ino, name: name.into(), ckpt, size, fence }).await?;
        Ok(())
    }
    pub async fn seg_snapshot_delete(&self, ino: u64, name: &str) -> Result<(), ClientError> {
        let _: Mutated = self.post_at(Key::Ino(ino), "/seg/snapshot/delete", &owfs_meta::SnapReq { ino, name: name.into() }).await?;
        Ok(())
    }
    /// Set a segment volume's data reduction (cluster level `LEVEL_REDUCE`).
    pub async fn seg_set_reduce(&self, ino: u64, reduce: owfs_meta::fs::Reduce) -> Result<Mutated, ClientError> {
        self.post("/seg/reduce", &owfs_meta::SegReduceReq { ino, reduce }).await
    }
    /// Forget a segment epoch the cleaner emptied.
    pub async fn epoch_free(&self, ino: u64, epoch: u64) -> Result<(), ClientError> {
        let _: Mutated = self.post_at(Key::Ino(ino), "/seg/epoch/free", &owfs_meta::EpochFreeReq { ino, epoch }).await?;
        Ok(())
    }
    /// Move a segment epoch's shards (ESTALE if its nodes changed meanwhile).
    pub async fn update_epoch_placement(&self, ino: u64, epoch: u64, old: Vec<u32>, nodes: Vec<u32>) -> Result<(), ClientError> {
        let _: Mutated = self.post_at(Key::Ino(ino), "/seg/epoch/placement", &owfs_meta::EpochPlacementReq { ino, epoch, old, nodes }).await?;
        Ok(())
    }
    pub async fn seglogs(&self) -> Result<Vec<(u64, owfs_meta::fs::SegLog)>, ClientError> {
        self.scan("/seglogs").await
    }

    // Tiering (docs/design-tiering.md).
    pub async fn tier_targets(&self) -> Result<Vec<(String, owfs_meta::fs::TierTarget)>, ClientError> {
        self.get("/tier/targets").await
    }
    /// Add/replace (Some) or remove (None) a tier target.
    pub async fn tier_target_set(&self, name: &str, target: Option<owfs_meta::fs::TierTarget>) -> Result<(), ClientError> {
        let _: Mutated = self.post("/tier/targets", &owfs_meta::TierTargetReq { name: name.into(), target }).await?;
        Ok(())
    }
    pub async fn tier_policy_set(&self, ino: u64, policy: Option<owfs_meta::fs::TierPolicy>) -> Result<(), ClientError> {
        let _: Mutated = self.post("/tier/policy", &owfs_meta::TierPolicyReq { ino, policy }).await?;
        Ok(())
    }
    /// Record units copied to an object (ESTALE unless their current ref's key is `old`).
    pub async fn tier_copied(&self, units: Vec<(owfs_meta::fs::TierUnit, owfs_meta::fs::TierRef)>, old: Option<String>) -> Result<(), ClientError> {
        let _: Mutated = self.post("/tier/copied", &owfs_meta::TierCopiedReq { units, old }).await?;
        Ok(())
    }
    /// Drop the SSD copies (ESTALE unless each unit's nodes are still these).
    pub async fn tier_release(&self, units: Vec<(owfs_meta::fs::TierUnit, Vec<u32>)>) -> Result<(), ClientError> {
        let _: Mutated = self.post("/tier/release", &owfs_meta::TierNodesReq { units }).await?;
        Ok(())
    }
    /// Released units are on these nodes again (ESTALE unless still released).
    pub async fn tier_rehydrate(&self, units: Vec<(owfs_meta::fs::TierUnit, Vec<u32>)>) -> Result<(), ClientError> {
        let _: Mutated = self.post("/tier/rehydrate", &owfs_meta::TierNodesReq { units }).await?;
        Ok(())
    }
    /// Mount (Some) or detach (None) a pushed snapshot under a segment volume.
    pub async fn set_remote_base(&self, ino: u64, base: Option<owfs_meta::fs::RemoteBase>) -> Result<(), ClientError> {
        let _: Mutated = self.post("/tier/remote-base", &owfs_meta::RemoteBaseReq { ino, base }).await?;
        Ok(())
    }
    pub async fn tier_view(&self) -> Result<owfs_meta::fs::TierView, ClientError> {
        self.get("/tier/view").await
    }
    /// Cluster feature level and what every metadata server supports.
    pub async fn level(&self) -> Result<owfs_meta::LevelInfo, ClientError> {
        self.get("/cluster/level").await
    }
    /// Raise the cluster feature level (default: highest all servers support).
    pub async fn raise_level(&self, level: Option<u32>) -> Result<owfs_meta::LevelInfo, ClientError> {
        self.post("/cluster/level", &owfs_meta::RaiseLevelReq { level }).await
    }
    /// Members of the metadata Raft group (leader's view).
    pub async fn members(&self) -> Result<owfs_meta::raft::MembersInfo, ClientError> {
        // Any server answers, but only the leader knows replication state.
        let st: owfs_meta::raft::RaftStatus = self.get("/raft/status").await?;
        match st.leader {
            Some(l) => Self::decode(self.http.get(format!("{l}/raft/members")).send().await?).await,
            None => self.get("/raft/members").await,
        }
    }
    /// Add a metadata server (started with `--join --url URL`): learner
    /// first, voter once caught up (unless `learner`).
    pub async fn add_member(&self, url: &str, learner: bool) -> Result<owfs_meta::raft::MembersInfo, ClientError> {
        self.post("/raft/members/add", &owfs_meta::raft::AddMemberReq { url: url.into(), learner }).await
    }
    pub async fn remove_member(&self, id: u32) -> Result<owfs_meta::raft::MembersInfo, ClientError> {
        self.post("/raft/members/remove", &owfs_meta::raft::MemberReq { id }).await
    }
    /// Hand leadership to member `id` (default: the most current voter).
    pub async fn transfer_leadership(&self, id: Option<u32>) -> Result<owfs_meta::raft::MembersInfo, ClientError> {
        self.post("/raft/transfer", &owfs_meta::raft::TransferReq { id }).await
    }
    /// Members of group `g`'s Raft configuration (leader's view).
    pub async fn group_members_of(&self, g: GroupId) -> Result<owfs_meta::raft::MembersInfo, ClientError> {
        if g == ROOT_GROUP {
            return self.members().await;
        }
        let conn = self.conn(g).await;
        let r = self.send(&conn, |base| self.http.get(format!("{base}/raft/members"))).await?;
        Self::decode(r).await
    }
    /// Create a metadata group on these servers (each a root member).
    pub async fn group_create(&self, members: &[String]) -> Result<GroupId, ClientError> {
        let g = self.post("/shard/group/create", &owfs_meta::shardsvc::GroupCreateReq { members: members.to_vec() }).await?;
        self.refresh_map().await;
        Ok(g)
    }
    /// Add a server to group `g` (it must already be a root member).
    pub async fn group_add(&self, g: GroupId, url: &str) -> Result<owfs_meta::raft::MembersInfo, ClientError> {
        self.post("/shard/group/add", &owfs_meta::node::GroupMemberReq { group: g, url: url.into() }).await
    }
    pub async fn group_remove(&self, g: GroupId, url: &str) -> Result<(), ClientError> {
        self.post("/shard/group/remove", &owfs_meta::node::GroupMemberReq { group: g, url: url.into() }).await
    }
    /// Start moving buckets of filesystem `fs` to group `to` (widened to
    /// whole clone families). Returns the move ids; see `routing().moves`.
    pub async fn move_buckets(&self, fs: u32, buckets: owfs_meta::shard::Buckets, to: GroupId) -> Result<Vec<u64>, ClientError> {
        self.post("/shard/move", &owfs_meta::node::MoveBucketsReq { fs, buckets, to }).await
    }
    /// Each group's write counts per bucket (`GET /shard/load` on its leader).
    pub async fn bucket_load(&self) -> Result<Vec<owfs_meta::shardsvc::BucketLoad>, ClientError> {
        let mut out = Vec::new();
        for g in self.all_groups().await {
            let conn = self.conn(g).await;
            let r = self.send(&conn, |base| self.http.get(format!("{base}/shard/load"))).await?;
            out.push(Self::decode(r).await?);
        }
        Ok(out)
    }
    /// Sample write load for `window` and plan moves that even it out
    /// (`shard::plan_rebalance`). Returns the plan and the writes seen. A
    /// group whose leader changed during the window has no usable counts:
    /// that's an error, try again.
    pub async fn rebalance_plan(
        &self,
        window: std::time::Duration,
        max_rounds: usize,
        tolerance: f64,
    ) -> Result<(Vec<owfs_meta::shard::PlannedMove>, u64), ClientError> {
        let before = self.bucket_load().await?;
        tokio::time::sleep(window).await;
        let after = self.bucket_load().await?;
        let mut load = std::collections::BTreeMap::new();
        for a in &after {
            let Some(b) = before.iter().find(|b| b.group == a.group) else { continue }; // created meanwhile
            if b.server != a.server {
                return Err(ClientError::Meta(format!("group {}'s leader changed while sampling load; try again", a.group)));
            }
            let old: std::collections::HashMap<(u32, u16), u64> = b.buckets.iter().map(|&(f, k, n)| ((f, k), n)).collect();
            for &(f, k, n) in &a.buckets {
                let d = n.saturating_sub(old.get(&(f, k)).copied().unwrap_or(0));
                if d > 0 {
                    *load.entry((f, k)).or_default() += d;
                }
            }
        }
        let total = load.values().sum();
        let map = self.refresh_map().await;
        Ok((owfs_meta::shard::plan_rebalance(&map, &load, max_rounds, tolerance), total))
    }
    /// Append to the cluster event log; returns its sequence number.
    pub async fn post_event(&self, ev: &owfs_meta::events::NewEvent) -> Result<u64, ClientError> {
        Ok(self.post::<_, owfs_meta::EventAppended>("/events", ev).await?.seq)
    }
    /// Events with `seq > since`, oldest first, at most `limit`.
    pub async fn events(&self, since: u64, limit: usize) -> Result<owfs_meta::events::EventPage, ClientError> {
        self.get(&format!("/events?since={since}&limit={limit}")).await
    }
    pub async fn add_node(&self, url: &str) -> Result<NodeInfo, ClientError> {
        self.post("/nodes", &AddNodeReq { url: url.into() }).await
    }
    pub async fn set_node_state(&self, id: u32, state: NodeState) -> Result<(), ClientError> {
        self.post("/nodes/state", &NodeStateReq { id, state }).await
    }
    /// Put a node in a failure domain ("" = its own).
    pub async fn set_node_domain(&self, id: u32, domain: &str) -> Result<(), ClientError> {
        self.post("/nodes/domain", &owfs_meta::NodeDomainReq { id, domain: domain.into() }).await
    }
    /// Start (`true`) or stop draining a node (see `Op::SetNodeDrain`).
    pub async fn set_node_drain(&self, id: u32, drain: bool) -> Result<(), ClientError> {
        self.post("/nodes/drain", &owfs_meta::NodeDrainReq { id, drain }).await
    }
    /// Record the physical drive behind a node.
    pub async fn set_node_drive(&self, id: u32, drive: Option<owfs_meta::fs::DriveIdent>) -> Result<(), ClientError> {
        self.post("/nodes/drive", &owfs_meta::NodeDriveReq { id, drive }).await
    }
    /// Start ejecting a node (drain it, with a reason), or stop (None).
    pub async fn eject_node(&self, id: u32, reason: Option<String>) -> Result<(), ClientError> {
        self.post("/nodes/eject", &owfs_meta::NodeEjectReq { id, reason }).await
    }
    /// Hold a node: never auto-eject it.
    pub async fn set_node_hold(&self, id: u32, hold: bool) -> Result<(), ClientError> {
        self.post("/nodes/hold", &owfs_meta::NodeHoldReq { id, hold }).await
    }
    pub async fn eject_policy(&self) -> Result<owfs_meta::fs::EjectPolicy, ClientError> {
        self.get("/cluster/eject-policy").await
    }
    pub async fn set_eject_policy(&self, p: owfs_meta::fs::EjectPolicy) -> Result<owfs_meta::fs::EjectPolicy, ClientError> {
        self.post("/cluster/eject-policy", &p).await
    }
    /// Unregister a drained or Out node nothing references any more.
    pub async fn remove_node(&self, id: u32) -> Result<(), ClientError> {
        self.post("/nodes/remove", &owfs_meta::NodeIdReq { id }).await
    }
    /// What metadata still places on each node.
    pub async fn node_refs(&self) -> Result<Vec<(u32, owfs_meta::fs::NodeRefs)>, ClientError> {
        self.get("/nodes/refs").await
    }
    /// Move a volume's write-ahead-log replicas (conditional: ESTALE if the
    /// log moved on from `epoch` or `old`).
    pub async fn update_wal_placement(&self, ino: u64, epoch: u64, old: Vec<u32>, nodes: Vec<u32>) -> Result<Mutated, ClientError> {
        self.post("/wal/placement", &owfs_meta::WalPlacementReq { ino, epoch, old, nodes }).await
    }
    /// Commit newly written stripe versions (the commit point of a write).
    pub async fn commit(&self, req: CommitReq) -> Result<Mutated, ClientError> {
        owfs_fault::point("meta.commit").map_err(fault)?;
        let m = self.post_at(Key::Ino(req.ino), "/commit", &req).await?;
        // Applied, but the caller sees an error: a lost reply (tests).
        owfs_fault::point("meta.commit.reply").map_err(fault)?;
        Ok(m)
    }
}

/// Tenants, filesystems, credentials (docs/design-tenancy.md).
impl MetaClient {
    pub async fn whoami(&self) -> Result<owfs_auth::Principal, ClientError> {
        self.get("/whoami").await
    }
    pub async fn tenants(&self) -> Result<Vec<access::TenantInfo>, ClientError> {
        self.get("/tenants").await
    }
    pub async fn tenant(&self, id: u32) -> Result<access::TenantInfo, ClientError> {
        self.get(&format!("/tenants/{id}")).await
    }
    pub async fn tenant_create(&self, req: &access::TenantCreateReq) -> Result<access::TenantInfo, ClientError> {
        self.post("/tenants", req).await
    }
    pub async fn tenant_update(&self, id: u32, req: &access::TenantUpdateReq) -> Result<access::TenantInfo, ClientError> {
        self.post(&format!("/tenants/{id}"), req).await
    }
    pub async fn tenant_delete(&self, id: u32) -> Result<(), ClientError> {
        self.post(&format!("/tenants/{id}/delete"), &()).await
    }
    pub async fn filesystems(&self) -> Result<Vec<access::FsInfo>, ClientError> {
        self.get("/fs").await
    }
    pub async fn filesystem(&self, id: u32) -> Result<access::FsInfo, ClientError> {
        self.get(&format!("/fs/{id}")).await
    }
    /// A filesystem by name: `name` in the caller's tenant (the default
    /// tenant for the cluster token), or `tenant/name`.
    pub async fn filesystem_by_name(&self, spec: &str) -> Result<access::FsInfo, ClientError> {
        let all = self.filesystems().await?;
        let found = match spec.split_once('/') {
            Some((t, n)) => all.into_iter().find(|f| f.tenant_name == t && f.fs.name == n),
            None => {
                let me = self.whoami().await?.tenant().unwrap_or(owfs_meta::tenancy::DEFAULT_TENANT);
                all.into_iter().find(|f| f.fs.tenant == me && f.fs.name == spec)
            }
        };
        found.ok_or(ClientError::Fs(FsError::NotFound))
    }
    pub async fn fs_create(&self, req: &access::FsCreateReq) -> Result<access::FsInfo, ClientError> {
        self.post("/fs", req).await
    }
    pub async fn fs_update(&self, id: u32, req: &access::FsUpdateReq) -> Result<access::FsInfo, ClientError> {
        self.post(&format!("/fs/{id}"), req).await
    }
    pub async fn fs_delete(&self, id: u32) -> Result<(), ClientError> {
        self.post(&format!("/fs/{id}/delete"), &()).await
    }
    /// Replace a filesystem's keys (W9), conditional on `expect_gens`.
    pub async fn fs_set_keys(&self, id: u32, req: &access::FsKeysReq) -> Result<access::FsInfo, ClientError> {
        self.post(&format!("/fs/{id}/keys"), req).await
    }
    pub async fn fs_usage(&self, id: u32) -> Result<access::FsUsage, ClientError> {
        self.get(&format!("/fs/{id}/usage")).await
    }
    pub async fn credentials(&self) -> Result<Vec<owfs_meta::tenancy::CredentialInfo>, ClientError> {
        self.get("/creds").await
    }
    pub async fn cred_create(&self, req: &access::CredCreateReq) -> Result<access::NewCredential, ClientError> {
        self.post("/creds", req).await
    }
    pub async fn cred_delete(&self, id: u32) -> Result<(), ClientError> {
        self.post(&format!("/creds/{id}/delete"), &()).await
    }
    /// A signed data-path capability for the caller's filesystems (tenants only).
    pub async fn capability(&self) -> Result<access::CapabilityResp, ClientError> {
        self.post("/auth/capability", &()).await
    }

    /// A data-path token source holding a fresh capability: fetched now,
    /// then refreshed at half its lifetime by a background task (which ends
    /// when the source is dropped). Connections closed by a chunk server at
    /// expiry reconnect with the current one.
    pub async fn capability_source(&self) -> Result<owfs_wire::TokenSource, ClientError> {
        let first = self.capability().await?;
        let mut expires = first.capability.expires;
        let cell = Arc::new(std::sync::RwLock::new(first.cap));
        let weak = Arc::downgrade(&cell);
        let meta = self.clone();
        tokio::spawn(async move {
            loop {
                let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();
                let wait = Duration::from_secs(expires.saturating_sub(now) / 2).max(Duration::from_secs(5));
                tokio::time::sleep(wait).await;
                let Some(cell) = weak.upgrade() else { return };
                match meta.capability().await {
                    Ok(c) => {
                        expires = c.capability.expires;
                        *cell.write().unwrap() = c.cap;
                    }
                    Err(e) => tracing::warn!(error = %e, "refreshing the data-path capability failed; retrying"),
                }
            }
        });
        Ok(Arc::new(move || Some(cell.read().unwrap().clone())))
    }
}

/// Is the configured token a tenant's (not the cluster token)?
pub fn tenant_token_configured() -> bool {
    owfs_auth::token().is_some_and(|t| t.starts_with(owfs_auth::TENANT_TOKEN_PREFIX))
}

/// Percent-encode a path segment (file names can contain anything but '/').
fn encode(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    for b in name.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Build a data-path client from the cluster config the metadata service
/// hands out.
pub fn data_client(cfg: &ClusterConfig) -> Result<crate::Client, ClientError> {
    let l = cfg.layout;
    let layout = StripeLayout::new(l.data, l.parity, l.chunk_size as usize)
        .map_err(|e| ClientError::Meta(format!("bad layout from metadata service: {e}")))?;
    let nodes = cfg.nodes.iter().map(|n| Node { id: NodeId(n.id), url: n.url.clone() }).collect();
    let client = crate::Client::new(nodes, layout)?;
    client.update_nodes(&cfg.nodes);
    Ok(client)
}
