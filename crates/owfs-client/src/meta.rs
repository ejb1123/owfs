//! Client for the owfs metadata service.

use crate::{ClientError, Node};
use owfs_core::layout::StripeLayout;
use owfs_core::NodeId;
use owfs_meta::fs::{DirEntry, FsError, Inode, NodeInfo, NodeState, SnapshotInfo, StripeLoc, Wal};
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
            base.split(',').map(|b| b.trim().trim_end_matches('/').to_string()).filter(|b| !b.is_empty()).collect();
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
                        Some(l) => conn.current.store(conn.learn(&l), Ordering::Relaxed),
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
        let req = NameReq { parent, name: name.into(), mode };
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
        self.post_at(Key::Ino(parent), "/create", &NameReq { parent, name: name.into(), mode }).await
    }
    pub async fn unlink(&self, parent: u64, name: &str) -> Result<Mutated, ClientError> {
        self.or_txn(Key::Ino(parent), "/unlink", &NameReq { parent, name: name.into(), mode: 0 }).await
    }
    pub async fn rmdir(&self, parent: u64, name: &str) -> Result<Mutated, ClientError> {
        self.or_txn(Key::Ino(parent), "/rmdir", &NameReq { parent, name: name.into(), mode: 0 }).await
    }
    pub async fn rename(&self, parent: u64, name: &str, new_parent: u64, new_name: &str) -> Result<Mutated, ClientError> {
        self.or_txn(Key::Ino(parent), "/rename", &RenameReq { parent, name: name.into(), new_parent, new_name: new_name.into() }).await
    }
    pub async fn setattr(&self, req: SetAttrReq) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(req.ino), "/setattr", &req).await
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
        self.post_at(Key::Ino(ino), "/lease/acquire", &LeaseReq { ino, holder: holder.into(), renewal }).await
    }
    pub async fn lease_release(&self, ino: u64, holder: &str) -> Result<(), ClientError> {
        self.post_at(Key::Ino(ino), "/lease/release", &LeaseReq { ino, holder: holder.into(), renewal: true }).await
    }
    /// Start a new write-ahead-log epoch for a file (returns the inode, whose
    /// `wal` names the epoch).
    pub async fn wal_start(&self, ino: u64, nodes: Vec<u32>) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/wal/start", &WalStartReq { ino, nodes }).await
    }
    /// Every file with a write-ahead log (scrub).
    pub async fn wals(&self) -> Result<Vec<(u64, Wal)>, ClientError> {
        self.scan("/wals").await
    }
    /// Make an empty file a segment-log volume.
    pub async fn seg_init(&self, ino: u64) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/seg/init", &owfs_meta::SegInitReq { ino }).await
    }
    /// Open the next segment epoch of a volume; returns the updated inode.
    pub async fn epoch_start(&self, ino: u64, nodes: Vec<u32>, seal: Option<(u64, u64)>) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/seg/epoch", &owfs_meta::EpochStartReq { ino, nodes, seal }).await
    }
    pub async fn map_checkpoint(&self, ino: u64, ckpt: owfs_meta::fs::MapCheckpoint) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(ino), "/seg/checkpoint", &owfs_meta::CheckpointReq { ino, ckpt }).await
    }
    /// Every segment-log volume (scrub).
    /// Pin a just-written map checkpoint as segment-volume snapshot `name`.
    pub async fn seg_snapshot(&self, ino: u64, name: &str, ckpt: owfs_meta::fs::MapCheckpoint, size: u64) -> Result<(), ClientError> {
        let _: Mutated = self.post_at(Key::Ino(ino), "/seg/snapshot", &owfs_meta::SegSnapshotReq { ino, name: name.into(), ckpt, size }).await?;
        Ok(())
    }
    pub async fn seg_snapshot_delete(&self, ino: u64, name: &str) -> Result<(), ClientError> {
        let _: Mutated = self.post_at(Key::Ino(ino), "/seg/snapshot/delete", &owfs_meta::SnapReq { ino, name: name.into() }).await?;
        Ok(())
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
    /// Commit newly written stripe versions (the commit point of a write).
    pub async fn commit(&self, req: CommitReq) -> Result<Mutated, ClientError> {
        self.post_at(Key::Ino(req.ino), "/commit", &req).await
    }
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
