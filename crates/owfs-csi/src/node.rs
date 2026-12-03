//! CSI node service: map volumes to block devices (stage), make
//! filesystems, mount, bind into pods (publish), grow, report usage.
//!
//! What is staged where is kept in state files (`<state-dir>/<vol>.json`)
//! so every call is idempotent and survives plugin restarts.

use crate::attach::{Attacher, Kind};
use crate::common::{parse_cap, require, Access, Locks};
use crate::csi::node_server::Node;
use crate::csi::node_service_capability::rpc::Type as Rpc;
use crate::csi::*;
use crate::names::{TOPOLOGY_CLUSTER, TOPOLOGY_ZONE};
use crate::store::Store;
use crate::sys;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tonic::{Request, Response, Status};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Staged {
    pub volume: String,
    pub kind: Kind,
    pub device: PathBuf,
    pub staging: PathBuf,
    pub readonly: bool,
    /// None for raw block volumes.
    pub fs_type: Option<String>,
}

pub struct NodeService {
    node_id: String,
    cluster: String,
    zone: Option<String>,
    default_kind: Kind,
    attacher: Attacher,
    state_dir: PathBuf,
    store: Store,
    locks: Locks,
}

fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}

impl NodeService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: String,
        cluster: String,
        zone: Option<String>,
        default_kind: Kind,
        attacher: Attacher,
        state_dir: PathBuf,
        store: Store,
    ) -> Self {
        Self { node_id, cluster, zone, default_kind, attacher, state_dir, store, locks: Locks::default() }
    }

    /// Register with the controller, start device servers, check what was
    /// staged before a restart.
    pub async fn start(&self) -> Result<(), String> {
        std::fs::create_dir_all(&self.state_dir).map_err(|e| format!("{}: {e}", self.state_dir.display()))?;
        self.store.register_node(&self.node_id).await.map_err(|e| format!("registering node: {e}"))?;
        let staged = self.all_staged();
        let nbd = self.default_kind == Kind::Nbd || staged.iter().any(|s| s.kind == Kind::Nbd);
        self.attacher.setup(nbd).await?;
        for s in staged {
            match self.attacher.healthy(s.kind, &s.volume, &s.device).await {
                Ok(()) => tracing::info!(volume = %s.volume, device = %s.device.display(), "staged volume still served"),
                Err(e) => tracing::error!(volume = %s.volume, "staged volume lost its device server: {e}"),
            }
        }
        Ok(())
    }

    fn state_path(&self, vol: &str) -> PathBuf {
        self.state_dir.join(format!("{vol}.json"))
    }

    fn staged(&self, vol: &str) -> Option<Staged> {
        std::fs::read(self.state_path(vol)).ok().and_then(|b| serde_json::from_slice(&b).ok())
    }

    fn all_staged(&self) -> Vec<Staged> {
        let Ok(rd) = std::fs::read_dir(&self.state_dir) else { return Vec::new() };
        rd.flatten()
            .filter(|e| e.path().extension().is_some_and(|x| x == "json"))
            .filter_map(|e| std::fs::read(e.path()).ok().and_then(|b| serde_json::from_slice(&b).ok()))
            .collect()
    }

    fn save(&self, s: &Staged) -> Result<(), Status> {
        let p = self.state_path(&s.volume);
        let tmp = p.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(s).unwrap()).and_then(|_| std::fs::rename(&tmp, &p)).map_err(internal)
    }

    fn forget(&self, vol: &str) -> Result<(), Status> {
        match std::fs::remove_file(self.state_path(vol)) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(internal(e)),
        }
    }

    /// Valid volume ids only (they become file names here).
    fn vol_id<'a>(&self, v: &'a str) -> Result<&'a str, Status> {
        let v = require(v, "volume_id")?;
        if !crate::names::valid_name(v) {
            return Err(Status::not_found(format!("no volume {v:?}")));
        }
        Ok(v)
    }

    async fn wait_size(&self, dev: &Path, want: u64) -> u64 {
        let mut size = sys::device_size(dev).unwrap_or(0);
        for _ in 0..100 {
            if size >= want {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            size = sys::device_size(dev).unwrap_or(0);
        }
        size
    }
}

fn rpc_cap(t: Rpc) -> NodeServiceCapability {
    NodeServiceCapability { r#type: Some(node_service_capability::Type::Rpc(node_service_capability::Rpc { r#type: t as i32 })) }
}

#[tonic::async_trait]
impl Node for NodeService {
    async fn node_stage_volume(&self, req: Request<NodeStageVolumeRequest>) -> Result<Response<NodeStageVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = self.vol_id(&r.volume_id)?;
        let staging = PathBuf::from(require(&r.staging_target_path, "staging_target_path")?);
        let cap = r.volume_capability.as_ref().ok_or_else(|| Status::invalid_argument("volume_capability missing"))?;
        let cap = parse_cap(cap).map_err(Status::invalid_argument)?;
        let readonly = cap.read_only() || r.publish_context.get("readonly").is_some_and(|v| v == "true");
        let kind = match r.volume_context.get("attach") {
            Some(k) => k.parse().map_err(Status::invalid_argument)?,
            None => self.default_kind,
        };
        let _g = self.locks.try_lock(vol)?;

        let fs_type = match &cap.access {
            Access::Block => None,
            Access::Mount { fs_type, .. } => Some(fs_type.clone()),
        };
        let st = match self.staged(vol) {
            Some(s) if s.staging != staging => {
                return Err(Status::failed_precondition(format!("{vol} is already staged at {}", s.staging.display())))
            }
            Some(s) if s.readonly != readonly || s.fs_type.is_some() != fs_type.is_some() => {
                return Err(Status::already_exists(format!("{vol} is staged with other options")))
            }
            Some(s) if s.device.exists() => s,
            _ => {
                if self.store.volumes().get(vol).await.is_err() {
                    return Err(Status::not_found(format!("volume {vol} not found")));
                }
                let device = self.attacher.map(kind, vol).await.map_err(internal)?;
                let s = Staged { volume: vol.into(), kind, device, staging: staging.clone(), readonly, fs_type: fs_type.clone() };
                self.save(&s)?;
                tracing::info!(volume = %vol, device = %s.device.display(), ?kind, "mapped");
                s
            }
        };
        if readonly {
            // The block layer rejects writes: nothing can take the volume's
            // write lease from this node.
            sys::run("blockdev", &["--setro", &st.device.to_string_lossy()]).await.map_err(internal)?;
        }
        if let Access::Mount { fs_type, flags } = &cap.access {
            if sys::mounted_at(&staging).is_none() {
                let fs = match sys::fs_type(&st.device).await.map_err(internal)? {
                    Some(have) => {
                        if have != *fs_type {
                            tracing::warn!(volume = %vol, have, want = %fs_type, "volume already has a filesystem; mounting that");
                        }
                        have
                    }
                    None if readonly => {
                        return Err(Status::failed_precondition(format!("{vol} has no filesystem and is read-only")))
                    }
                    None => {
                        sys::mkfs(&st.device, fs_type).await.map_err(internal)?;
                        tracing::info!(volume = %vol, fs = %fs_type, "made filesystem");
                        fs_type.clone()
                    }
                };
                std::fs::create_dir_all(&staging).map_err(internal)?;
                sys::mount(&st.device, &staging, &fs, &sys::fs_options(&fs, flags, readonly)).await.map_err(internal)?;
            }
        }
        Ok(Response::new(NodeStageVolumeResponse {}))
    }

    async fn node_unstage_volume(&self, req: Request<NodeUnstageVolumeRequest>) -> Result<Response<NodeUnstageVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = self.vol_id(&r.volume_id)?;
        let staging = PathBuf::from(require(&r.staging_target_path, "staging_target_path")?);
        let _g = self.locks.try_lock(vol)?;
        sys::umount_all(&staging).await.map_err(internal)?;
        if let Some(s) = self.staged(vol) {
            // Unmapping writes back buffered data: wait for it.
            self.attacher.unmap(s.kind, &s.device).await.map_err(internal)?;
            tracing::info!(volume = %vol, device = %s.device.display(), "unmapped");
        } else if let Ok(Some(dev)) = self.attacher.find(self.default_kind, vol).await {
            // Mapped but the state file was lost: still clean up.
            self.attacher.unmap(self.default_kind, &dev).await.map_err(internal)?;
        }
        self.forget(vol)?;
        Ok(Response::new(NodeUnstageVolumeResponse {}))
    }

    async fn node_publish_volume(&self, req: Request<NodePublishVolumeRequest>) -> Result<Response<NodePublishVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = self.vol_id(&r.volume_id)?;
        let target = PathBuf::from(require(&r.target_path, "target_path")?);
        let staging = PathBuf::from(require(&r.staging_target_path, "staging_target_path")?);
        let cap = r.volume_capability.as_ref().ok_or_else(|| Status::invalid_argument("volume_capability missing"))?;
        let cap = parse_cap(cap).map_err(Status::invalid_argument)?;
        let _g = self.locks.try_lock(&format!("{vol}:{}", target.display()))?;
        let st = self.staged(vol).ok_or_else(|| Status::failed_precondition(format!("{vol} is not staged on this node")))?;
        if st.staging != staging {
            return Err(Status::failed_precondition(format!("{vol} is staged at {}, not {}", st.staging.display(), staging.display())));
        }
        if cap.is_block() != st.fs_type.is_none() {
            return Err(Status::failed_precondition(format!("{vol} was staged as a different volume mode")));
        }
        let readonly = r.readonly || cap.read_only() || st.readonly;
        if let Some(m) = sys::mounted_at(&target) {
            let ro = m.options.split(',').any(|o| o == "ro");
            if ro != readonly {
                return Err(Status::already_exists(format!("{} is already mounted with other options", target.display())));
            }
            return Ok(Response::new(NodePublishVolumeResponse {}));
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(internal)?;
        }
        let src = if cap.is_block() {
            if !target.exists() {
                std::fs::File::create(&target).map_err(internal)?;
            }
            st.device.clone()
        } else {
            if sys::mounted_at(&staging).is_none() {
                return Err(Status::failed_precondition(format!("{vol}: nothing mounted at {}", staging.display())));
            }
            std::fs::create_dir_all(&target).map_err(internal)?;
            staging
        };
        sys::bind(&src, &target, readonly).await.map_err(internal)?;
        tracing::info!(volume = %vol, target = %target.display(), readonly, "published");
        Ok(Response::new(NodePublishVolumeResponse {}))
    }

    async fn node_unpublish_volume(
        &self,
        req: Request<NodeUnpublishVolumeRequest>,
    ) -> Result<Response<NodeUnpublishVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = self.vol_id(&r.volume_id)?;
        let target = PathBuf::from(require(&r.target_path, "target_path")?);
        let _g = self.locks.try_lock(&format!("{vol}:{}", target.display()))?;
        sys::umount_all(&target).await.map_err(internal)?;
        let rm = if target.is_dir() { std::fs::remove_dir(&target) } else { std::fs::remove_file(&target) };
        match rm {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(internal(format!("{}: {e}", target.display()))),
        }
        Ok(Response::new(NodeUnpublishVolumeResponse {}))
    }

    async fn node_get_volume_stats(
        &self,
        req: Request<NodeGetVolumeStatsRequest>,
    ) -> Result<Response<NodeGetVolumeStatsResponse>, Status> {
        let r = req.into_inner();
        let vol = self.vol_id(&r.volume_id)?;
        let path = PathBuf::from(require(&r.volume_path, "volume_path")?);
        let st = self.staged(vol).ok_or_else(|| Status::not_found(format!("{vol} is not staged on this node")))?;
        if !path.exists() {
            return Err(Status::not_found(format!("{} does not exist", path.display())));
        }
        let condition = match self.attacher.healthy(st.kind, vol, &st.device).await {
            Ok(()) => VolumeCondition { abnormal: false, message: "volume is served".into() },
            Err(e) => VolumeCondition { abnormal: true, message: e },
        };
        let usage = if sys::is_block_device(&path) {
            let total = sys::device_size(&path).map_err(internal)? as i64;
            vec![VolumeUsage { total, unit: volume_usage::Unit::Bytes as i32, ..Default::default() }]
        } else {
            let s = sys::statvfs(&path).map_err(internal)?;
            vec![
                VolumeUsage {
                    available: s.available as i64,
                    total: s.total as i64,
                    used: s.used as i64,
                    unit: volume_usage::Unit::Bytes as i32,
                },
                VolumeUsage {
                    available: s.inodes_free as i64,
                    total: s.inodes as i64,
                    used: (s.inodes - s.inodes_free) as i64,
                    unit: volume_usage::Unit::Inodes as i32,
                },
            ]
        };
        Ok(Response::new(NodeGetVolumeStatsResponse { usage, volume_condition: Some(condition) }))
    }

    async fn node_expand_volume(&self, req: Request<NodeExpandVolumeRequest>) -> Result<Response<NodeExpandVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = self.vol_id(&r.volume_id)?;
        let path = PathBuf::from(require(&r.volume_path, "volume_path")?);
        let _g = self.locks.try_lock(vol)?;
        let st = self.staged(vol).ok_or_else(|| Status::not_found(format!("{vol} is not staged on this node")))?;
        if !path.exists() {
            return Err(Status::not_found(format!("{} does not exist", path.display())));
        }
        let want = match self.store.volumes().get(vol).await {
            Ok(i) => i.size,
            Err(_) => return Err(Status::not_found(format!("volume {vol} not found"))),
        };
        let required = r.capacity_range.as_ref().map_or(0, |c| c.required_bytes.max(0) as u64);
        self.attacher.refresh_size(st.kind, &st.device).await.map_err(internal)?;
        let size = self.wait_size(&st.device, want).await;
        if size < want || size < required {
            return Err(Status::failed_precondition(format!(
                "{} is {size} bytes, volume is {want}: {}",
                st.device.display(),
                if st.kind == Kind::Nbd { "NBD devices grow when restaged (restart the pod)" } else { "device did not grow" }
            )));
        }
        let block = r.volume_capability.as_ref().and_then(|c| parse_cap(c).ok()).map_or(st.fs_type.is_none(), |c| c.is_block());
        if !block && !st.readonly {
            match st.fs_type.as_deref().unwrap_or("ext4") {
                "xfs" => sys::run("xfs_growfs", &[&st.staging.to_string_lossy()]).await,
                _ => sys::run("resize2fs", &[&st.device.to_string_lossy()]).await,
            }
            .map_err(internal)?;
            tracing::info!(volume = %vol, size, "filesystem grown");
        }
        Ok(Response::new(NodeExpandVolumeResponse { capacity_bytes: size as i64 }))
    }

    async fn node_get_capabilities(
        &self,
        _: Request<NodeGetCapabilitiesRequest>,
    ) -> Result<Response<NodeGetCapabilitiesResponse>, Status> {
        let capabilities = [Rpc::StageUnstageVolume, Rpc::GetVolumeStats, Rpc::ExpandVolume, Rpc::VolumeCondition, Rpc::SingleNodeMultiWriter]
            .into_iter()
            .map(rpc_cap)
            .collect();
        Ok(Response::new(NodeGetCapabilitiesResponse { capabilities }))
    }

    async fn node_get_info(&self, _: Request<NodeGetInfoRequest>) -> Result<Response<NodeGetInfoResponse>, Status> {
        let mut segments: std::collections::HashMap<String, String> = [(TOPOLOGY_CLUSTER.to_string(), self.cluster.clone())].into();
        if let Some(z) = &self.zone {
            segments.insert(TOPOLOGY_ZONE.into(), z.clone());
        }
        Ok(Response::new(NodeGetInfoResponse {
            node_id: self.node_id.clone(),
            max_volumes_per_node: 0,
            accessible_topology: Some(Topology { segments }),
        }))
    }
}
