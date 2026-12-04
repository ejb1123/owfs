//! Client for the owfs metadata service.

use owfs_meta::access;
use crate::{ClientError, Node};
use owfs_core::layout::StripeLayout;
use owfs_core::NodeId;
use owfs_meta::fs::{DirEntry, FsError, Inode, Layout, NodeInfo, NodeState, SnapshotInfo, StripeLoc, Wal};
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

/// Client for the metadata service. Accepts a comma-separated list of
/// metadata servers (a Raft cluster): requests go to the current leader,
/// following "not leader" redirects and failing over on connection errors.
#[derive(Clone)]
pub struct MetaClient {
    bases: Arc<Vec<String>>,
    current: Arc<AtomicUsize>,
    http: reqwest::Client,
}

/// How long a request keeps retrying through leader elections / restarts:
/// the same patience as data writes (default 60 s).
fn failover_wait() -> Duration {
    crate::write_patience()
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
        Ok(Self { bases: Arc::new(bases), current: Arc::new(AtomicUsize::new(0)), http })
    }

    fn rotate(&self, from: usize) {
        let _ = self.current.compare_exchange(from, (from + 1) % self.bases.len(), Ordering::Relaxed, Ordering::Relaxed);
    }

    /// Send to the leader, retrying through redirects and failovers.
    async fn send(&self, build: impl Fn(&str) -> reqwest::RequestBuilder) -> Result<reqwest::Response, ClientError> {
        let deadline = std::time::Instant::now() + failover_wait();
        let mut backoff = Duration::from_millis(25);
        loop {
            let i = self.current.load(Ordering::Relaxed) % self.bases.len();
            let result = build(&self.bases[i]).send().await;
            let retry = match result {
                Ok(r) if r.status() == reqwest::StatusCode::MISDIRECTED_REQUEST => {
                    let hint = r.json::<ErrorBody>().await.ok().and_then(|b| b.leader).map(|l| owfs_auth::url(&l));
                    match hint.and_then(|l| self.bases.iter().position(|b| *b == l)) {
                        Some(j) => self.current.store(j, Ordering::Relaxed),
                        None => self.rotate(i), // election in progress: try another
                    }
                    ClientError::Meta("no metadata leader available".into())
                }
                Ok(r) => return Ok(r),
                Err(e) if e.is_connect() || e.is_timeout() || e.is_request() => {
                    self.rotate(i);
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
        let body: Option<ErrorBody> = r.json().await.ok();
        match body.as_ref().and_then(|b| FsError::from_errno_name(&b.error)) {
            Some(e) => Err(ClientError::Fs(e)),
            None => Err(ClientError::Meta(format!("{status}: {}", body.map(|b| b.error).unwrap_or_default()))),
        }
    }

    async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        Self::decode(self.send(|base| self.http.get(format!("{base}{path}"))).await?).await
    }

    async fn post<B: Serialize, T: DeserializeOwned>(&self, path: &str, body: &B) -> Result<T, ClientError> {
        Self::decode(self.send(|base| self.http.post(format!("{base}{path}")).json(body)).await?).await
    }

    pub async fn config(&self) -> Result<ClusterConfig, ClientError> {
        self.get("/config").await
    }
    pub async fn inode(&self, ino: u64) -> Result<Inode, ClientError> {
        self.get(&format!("/inode/{ino}")).await
    }
    pub async fn lookup(&self, parent: u64, name: &str) -> Result<Inode, ClientError> {
        self.get(&format!("/lookup/{parent}/{}", encode(name))).await
    }
    pub async fn readdir(&self, ino: u64) -> Result<Vec<DirEntry>, ClientError> {
        self.get(&format!("/readdir/{ino}")).await
    }
    pub async fn mkdir(&self, parent: u64, name: &str, mode: u32) -> Result<Mutated, ClientError> {
        self.post("/mkdir", &NameReq { parent, name: name.into(), mode, layout: None }).await
    }
    pub async fn create(&self, parent: u64, name: &str, mode: u32) -> Result<Mutated, ClientError> {
        self.post("/create", &NameReq { parent, name: name.into(), mode, layout: None }).await
    }
    /// Create a file with an erasure-coding layout of its own (chunk size 0
    /// = the cluster's). Fails, removing the file again, if the server
    /// ignored the layout (a release without per-file layouts).
    pub async fn create_with_layout(&self, parent: u64, name: &str, mode: u32, layout: Layout) -> Result<Mutated, ClientError> {
        let m: Mutated = self.post("/create", &NameReq { parent, name: name.into(), mode, layout: Some(layout) }).await?;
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
    pub async fn unlink(&self, parent: u64, name: &str) -> Result<Mutated, ClientError> {
        self.post("/unlink", &NameReq { parent, name: name.into(), mode: 0, layout: None }).await
    }
    pub async fn rmdir(&self, parent: u64, name: &str) -> Result<Mutated, ClientError> {
        self.post("/rmdir", &NameReq { parent, name: name.into(), mode: 0, layout: None }).await
    }
    pub async fn rename(&self, parent: u64, name: &str, new_parent: u64, new_name: &str) -> Result<Mutated, ClientError> {
        self.post("/rename", &RenameReq { parent, name: name.into(), new_parent, new_name: new_name.into() }).await
    }
    pub async fn setattr(&self, req: SetAttrReq) -> Result<Mutated, ClientError> {
        self.post("/setattr", &req).await
    }
    /// POSIX metadata op (`LEVEL_POSIX`): mknod/symlink/link/setattrs/xattrs/rename flags.
    pub async fn posix(&self, req: owfs_meta::posix_api::PosixReq) -> Result<Mutated, ClientError> {
        self.post("/posix", &req).await
    }
    /// Open (id 0) or renew a client session (locks belong to sessions).
    pub async fn session(&self, id: u64) -> Result<owfs_meta::lock_api::SessionResp, ClientError> {
        self.post("/session", &owfs_meta::lock_api::SessionReq { id }).await
    }
    pub async fn session_close(&self, id: u64) -> Result<(), ClientError> {
        self.post("/session/close", &owfs_meta::lock_api::SessionReq { id }).await
    }
    /// Take a lock (waits server-side up to a few seconds if `wait`).
    pub async fn lock(&self, req: &owfs_meta::lock_api::LockReq) -> Result<owfs_meta::lock_api::LockResp, ClientError> {
        self.post("/lock", req).await
    }
    pub async fn lock_test(&self, req: &owfs_meta::lock_api::LockReq) -> Result<owfs_meta::lock_api::LockResp, ClientError> {
        self.post("/lock/test", req).await
    }
    pub async fn unlock(&self, req: &owfs_meta::lock_api::UnlockReq) -> Result<(), ClientError> {
        self.post("/unlock", req).await
    }
    /// Ask for a cache grant (W7); waits a few seconds server-side for holders.
    pub async fn grant(&self, req: &owfs_meta::lock_api::GrantReq) -> Result<owfs_meta::lock_api::GrantResp, ClientError> {
        self.post("/grant", req).await
    }
    pub async fn grant_release(&self, req: &owfs_meta::lock_api::GrantReq) -> Result<(), ClientError> {
        self.post("/grant/release", req).await
    }
    /// Long poll for revokes (also renews the session).
    pub async fn session_events(&self, id: u64) -> Result<owfs_meta::lock_api::EventsResp, ClientError> {
        self.post("/session/events", &owfs_meta::lock_api::SessionReq { id }).await
    }
    // ------------------------------------------------ file logs (P3)

    /// A new file log in filesystem `fs`.
    pub async fn flog_create(&self, fs: u32) -> Result<Mutated, ClientError> {
        self.post("/flog/create", &owfs_meta::files_api::FlogCreateReq { fs }).await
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
        self.post("/open", &owfs_meta::lock_api::OpenReq { session, ino }).await
    }
    /// Last close on this client; returns stripes of a reaped orphan to delete.
    pub async fn close_ref(&self, session: u64, ino: u64) -> Result<Vec<owfs_meta::fs::FreedStripe>, ClientError> {
        self.post("/close", &owfs_meta::lock_api::OpenReq { session, ino }).await
    }
    /// Entries (with attributes) after readdir cookie `after` (0 = start).
    pub async fn readdir_plus(&self, ino: u64, after: u64, limit: usize) -> Result<Vec<owfs_meta::fs::DirEntryPlus>, ClientError> {
        self.get(&format!("/posix/readdir/{ino}?after={after}&limit={limit}")).await
    }
    /// Current stripe map of a file.
    pub async fn stripes(&self, ino: u64) -> Result<Vec<(u64, StripeLoc)>, ClientError> {
        self.get(&format!("/stripes/{ino}")).await
    }
    /// Every stripe in the filesystem (manager scans).
    pub async fn all_stripes(&self) -> Result<Vec<(u64, u64, StripeLoc)>, ClientError> {
        self.get("/allstripes").await
    }
    /// Conditional shard move; `FsError::Stale` if the stripe was rewritten.
    pub async fn update_placement(&self, req: PlacementReq) -> Result<Mutated, ClientError> {
        self.post("/placement", &req).await
    }
    pub async fn snapshot(&self, ino: u64, name: &str) -> Result<Mutated, ClientError> {
        self.post("/snapshot", &SnapReq { ino, name: name.into() }).await
    }
    pub async fn delete_snapshot(&self, ino: u64, name: &str) -> Result<Mutated, ClientError> {
        self.post("/snapshot/delete", &SnapReq { ino, name: name.into() }).await
    }
    pub async fn rollback(&self, ino: u64, name: &str) -> Result<Mutated, ClientError> {
        self.post("/rollback", &SnapReq { ino, name: name.into() }).await
    }
    pub async fn snapshots(&self, ino: u64) -> Result<Vec<SnapshotInfo>, ClientError> {
        self.get(&format!("/snapshots/{ino}")).await
    }
    pub async fn snapshot_map(&self, ino: u64, name: &str) -> Result<SnapshotMap, ClientError> {
        self.get(&format!("/snapshot/{ino}/{}", encode(name))).await
    }
    pub async fn clone_file(&self, req: CloneReq) -> Result<Mutated, ClientError> {
        self.post("/clone", &req).await
    }
    /// Take or renew the exclusive write lease (`FsError::Busy` if another
    /// live holder has it; that holder is then asked to hand over).
    pub async fn lease_acquire(&self, ino: u64, holder: &str, renewal: bool) -> Result<LeaseResp, ClientError> {
        owfs_fault::point("meta.lease").map_err(fault)?;
        self.post("/lease/acquire", &LeaseReq { ino, holder: holder.into(), renewal }).await
    }
    pub async fn lease_release(&self, ino: u64, holder: &str) -> Result<(), ClientError> {
        self.post("/lease/release", &LeaseReq { ino, holder: holder.into(), renewal: true }).await
    }
    /// Start a new write-ahead-log epoch for a file (returns the inode, whose
    /// `wal` names the epoch).
    pub async fn wal_start(&self, ino: u64, nodes: Vec<u32>) -> Result<Mutated, ClientError> {
        self.wal_start_fenced(ino, nodes, None).await
    }
    /// `wal_start` as the lease holder with generation `fence` (from
    /// `LeaseResp.gen`): ESTALE if another holder took the lease since.
    pub async fn wal_start_fenced(&self, ino: u64, nodes: Vec<u32>, fence: Option<u64>) -> Result<Mutated, ClientError> {
        self.post("/wal/start", &WalStartReq { ino, nodes, fence }).await
    }
    /// Every file with a write-ahead log (scrub).
    pub async fn wals(&self) -> Result<Vec<(u64, Wal)>, ClientError> {
        self.get("/wals").await
    }
    /// Make an empty file a segment-log volume.
    /// Set a volume's wrapped encryption keys (conditional on `expect`, the
    /// generations it has now).
    pub async fn set_volume_keys(&self, ino: u64, expect: Vec<u8>, crypt: owfs_meta::fs::VolCrypt) -> Result<Mutated, ClientError> {
        self.post("/volume/keys", &owfs_meta::VolumeKeysReq { ino, expect, crypt }).await
    }
    pub async fn seg_init(&self, ino: u64) -> Result<Mutated, ClientError> {
        self.post("/seg/init", &owfs_meta::SegInitReq { ino }).await
    }
    /// Open the next segment epoch of a volume; returns the updated inode.
    pub async fn epoch_start(&self, ino: u64, nodes: Vec<u32>, seal: Option<(u64, u64)>) -> Result<Mutated, ClientError> {
        self.epoch_start_fenced(ino, nodes, seal, None).await
    }
    pub async fn epoch_start_fenced(
        &self,
        ino: u64,
        nodes: Vec<u32>,
        seal: Option<(u64, u64)>,
        fence: Option<u64>,
    ) -> Result<Mutated, ClientError> {
        owfs_fault::point("meta.epoch_start").map_err(fault)?;
        self.post("/seg/epoch", &owfs_meta::EpochStartReq { ino, nodes, seal, fence }).await
    }
    pub async fn map_checkpoint(&self, ino: u64, ckpt: owfs_meta::fs::MapCheckpoint) -> Result<Mutated, ClientError> {
        self.map_checkpoint_fenced(ino, ckpt, None).await
    }
    pub async fn map_checkpoint_fenced(&self, ino: u64, ckpt: owfs_meta::fs::MapCheckpoint, fence: Option<u64>) -> Result<Mutated, ClientError> {
        owfs_fault::point("meta.checkpoint").map_err(fault)?;
        self.post("/seg/checkpoint", &owfs_meta::CheckpointReq { ino, ckpt, fence }).await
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
        let _: Mutated = self.post("/seg/snapshot", &owfs_meta::SegSnapshotReq { ino, name: name.into(), ckpt, size, fence }).await?;
        Ok(())
    }
    pub async fn seg_snapshot_delete(&self, ino: u64, name: &str) -> Result<(), ClientError> {
        let _: Mutated = self.post("/seg/snapshot/delete", &owfs_meta::SnapReq { ino, name: name.into() }).await?;
        Ok(())
    }
    /// Set a segment volume's data reduction (cluster level `LEVEL_REDUCE`).
    pub async fn seg_set_reduce(&self, ino: u64, reduce: owfs_meta::fs::Reduce) -> Result<Mutated, ClientError> {
        self.post("/seg/reduce", &owfs_meta::SegReduceReq { ino, reduce }).await
    }
    /// Forget a segment epoch the cleaner emptied.
    pub async fn epoch_free(&self, ino: u64, epoch: u64) -> Result<(), ClientError> {
        let _: Mutated = self.post("/seg/epoch/free", &owfs_meta::EpochFreeReq { ino, epoch }).await?;
        Ok(())
    }
    /// Move a segment epoch's shards (ESTALE if its nodes changed meanwhile).
    pub async fn update_epoch_placement(&self, ino: u64, epoch: u64, old: Vec<u32>, nodes: Vec<u32>) -> Result<(), ClientError> {
        let _: Mutated = self.post("/seg/epoch/placement", &owfs_meta::EpochPlacementReq { ino, epoch, old, nodes }).await?;
        Ok(())
    }
    pub async fn seglogs(&self) -> Result<Vec<(u64, owfs_meta::fs::SegLog)>, ClientError> {
        self.get("/seglogs").await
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
        self.post("/commit", &req).await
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
