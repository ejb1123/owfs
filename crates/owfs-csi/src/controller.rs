//! CSI controller service: volumes, attachments, snapshots, clones and
//! expansion, against the owfs metadata service. Stateless: everything
//! lives in the namespace (`/.volumes` and `/.csi`, see store.rs).

use crate::common::{client_status, parse_cap, parse_caps, require, volume_status, Cap, Locks};
use crate::csi::controller_server::Controller;
use crate::csi::controller_service_capability::rpc::Type as Rpc;
use crate::csi::*;
use crate::names::{clone_snap_name, owfs_name, owfs_snap_name, pick_size, size_fits, TOPOLOGY_CLUSTER};
use crate::store::{Attachment, Publish, SnapSource, Store};
use owfs_client::ClientError;
use owfs_meta::fs::{FsError, Inode, SnapshotInfo};
use owfs_meta::CloneReq;
use owfs_volume::volume::{VolumeError, VolumeLayout};
use std::collections::{HashMap, HashSet};
use tonic::{Request, Response, Status};

/// Prefix of list pagination tokens (anything else is rejected as invalid).
const TOKEN_PREFIX: &str = "owfs1:";

pub struct ControllerService {
    store: Store,
    cluster: String,
    locks: Locks,
}

impl ControllerService {
    pub fn new(store: Store, cluster: String) -> Self {
        Self { store, cluster, locks: Locks::default() }
    }

    fn topology(&self) -> Topology {
        Topology { segments: [(TOPOLOGY_CLUSTER.to_string(), self.cluster.clone())].into() }
    }

    /// Can volumes of this cluster serve a topology? (Only our cluster key
    /// constrains; zones don't matter for reachability.)
    fn reachable(&self, t: &Topology) -> bool {
        t.segments.get(TOPOLOGY_CLUSTER).is_none_or(|c| *c == self.cluster)
    }

    async fn volume(&self, id: &str) -> Result<Option<Inode>, Status> {
        match self.store.volumes().get(id).await {
            Ok(i) => Ok(Some(i)),
            Err(VolumeError::NotFound(_) | VolumeError::BadName(_)) => Ok(None),
            Err(e) => Err(volume_status(e)),
        }
    }

    async fn snapshots_of(&self, ino: u64) -> Result<Vec<SnapshotInfo>, Status> {
        match self.store.volumes().meta().snapshots(ino).await {
            Ok(s) => Ok(s),
            Err(ClientError::Fs(FsError::NotFound)) => Ok(Vec::new()),
            Err(e) => Err(client_status(e)),
        }
    }

    fn volume_msg(&self, id: &str, i: &Inode, source: Option<VolumeContentSource>) -> Volume {
        let layout = if i.seg.is_some() { "segments" } else { "stripes" };
        Volume {
            capacity_bytes: i.size as i64,
            volume_id: id.to_string(),
            volume_context: [("layout".to_string(), layout.to_string())].into(),
            content_source: source,
            accessible_topology: vec![self.topology()],
        }
    }

    fn snapshot_msg(snap: &str, source: &str, info: &SnapshotInfo) -> Snapshot {
        Snapshot {
            size_bytes: info.size as i64,
            snapshot_id: snap.to_string(),
            source_volume_id: source.to_string(),
            creation_time: Some(prost_types::Timestamp {
                seconds: info.created_ns.div_euclid(1_000_000_000),
                nanos: info.created_ns.rem_euclid(1_000_000_000) as i32,
            }),
            ready_to_use: true,
            group_snapshot_id: String::new(),
        }
    }

    /// Linked clone `dst` of `src_ino@snap` in the volume directory.
    async fn clone_from(&self, src_ino: u64, snap: &str, dst: &str) -> Result<(), Status> {
        let dir = self.store.volume_dir().await.map_err(client_status)?;
        let req = CloneReq { src: src_ino, snapshot: snap.into(), parent: dir, name: dst.into(), mode: 0o600 };
        match self.store.volumes().meta().clone_file(req).await {
            Ok(_) => Ok(()),
            Err(ClientError::Fs(FsError::NotSupported)) => Err(Status::failed_precondition(
                "linked clones of segment volumes need owfs cluster feature level 4 (owfsctl cluster upgrade)",
            )),
            Err(e) => Err(client_status(e)),
        }
    }

    /// After a volume is gone: drop the snapshot it was cloned from if
    /// nothing else needs it (an internal clone snapshot, or a CSI snapshot
    /// already deleted while this clone kept it alive).
    async fn release_origin(&self, i: &Inode) -> Result<(), Status> {
        let Some(o) = &i.origin else { return Ok(()) };
        let indexed = self.store.snap_get(&o.snapshot).await.map_err(client_status)?;
        if indexed.is_some_and(|s| s.ino == o.ino) {
            return Ok(()); // still a live CSI snapshot
        }
        self.store.delete_snapshot(o.ino, &o.snapshot).await.map_err(client_status)?;
        Ok(())
    }

    /// Delete trashed volumes nothing needs any more. Repeats while it makes
    /// progress: deleting a clone can free its trashed origin.
    pub async fn collect_trash(&self) -> Result<(), Status> {
        for _ in 0..8 {
            let referenced: HashSet<u64> =
                self.store.snap_list().await.map_err(client_status)?.into_iter().map(|(_, s)| s.ino).collect();
            let mut progress = false;
            for ino in self.store.trashed().await.map_err(client_status)? {
                if referenced.contains(&ino) {
                    continue;
                }
                let Some(i) = self.store.inode(ino).await.map_err(client_status)? else { continue };
                // Snapshots kept only for linked clones that are gone now.
                for s in self.snapshots_of(ino).await? {
                    self.store.delete_snapshot(ino, &s.name).await.map_err(client_status)?;
                }
                if self.store.trash_delete(ino).await.map_err(client_status)? {
                    tracing::info!(ino, "deleted trashed volume");
                    self.release_origin(&i).await?;
                    progress = true;
                }
            }
            if !progress {
                break;
            }
        }
        Ok(())
    }

    async fn published_nodes(&self, vol: &str) -> Result<Vec<String>, Status> {
        Ok(self.store.attachments(vol).await.map_err(client_status)?.into_iter().map(|a| a.node).collect())
    }
}

fn parse_token(t: &str) -> Result<Option<String>, Status> {
    if t.is_empty() {
        return Ok(None);
    }
    t.strip_prefix(TOKEN_PREFIX)
        .map(|s| Some(s.to_string()))
        .ok_or_else(|| Status::aborted(format!("invalid starting_token {t:?}")))
}

/// One page of `items` (sorted by key), after the token's key.
fn page<T>(items: Vec<(String, T)>, token: &str, max: i32) -> Result<(Vec<T>, String), Status> {
    if max < 0 {
        return Err(Status::invalid_argument("max_entries must not be negative"));
    }
    let after = parse_token(token)?;
    let mut rest: Vec<_> = items.into_iter().filter(|(k, _)| after.as_ref().is_none_or(|a| k > a)).collect();
    let mut next = String::new();
    if max > 0 && rest.len() > max as usize {
        rest.truncate(max as usize);
        next = format!("{TOKEN_PREFIX}{}", rest.last().unwrap().0);
    }
    Ok((rest.into_iter().map(|(_, v)| v).collect(), next))
}

fn rpc_cap(t: Rpc) -> ControllerServiceCapability {
    ControllerServiceCapability {
        r#type: Some(controller_service_capability::Type::Rpc(controller_service_capability::Rpc { r#type: t as i32 })),
    }
}

#[tonic::async_trait]
impl Controller for ControllerService {
    async fn create_volume(&self, req: Request<CreateVolumeRequest>) -> Result<Response<CreateVolumeResponse>, Status> {
        let r = req.into_inner();
        let name = require(&r.name, "name")?;
        parse_caps(&r.volume_capabilities)?;
        if let Some(t) = &r.accessibility_requirements {
            let all: Vec<_> = t.requisite.iter().chain(&t.preferred).collect();
            if !all.is_empty() && !all.iter().any(|t| self.reachable(t)) {
                return Err(Status::resource_exhausted(format!("owfs cluster {:?} is not in the requested topology", self.cluster)));
            }
        }
        let layout: VolumeLayout = match r.parameters.get("layout") {
            None => VolumeLayout::Stripes,
            Some(l) => l.parse().map_err(Status::invalid_argument)?,
        };
        if let Some(p) = r.parameters.keys().find(|k| !matches!(k.as_str(), "layout" | "attach") && !k.starts_with("csi.storage.k8s.io/")) {
            return Err(Status::invalid_argument(format!("unknown parameter {p:?} (layout, attach)")));
        }
        let vol = owfs_name(name);
        let _g = self.locks.try_lock(&vol)?;
        let range = r.capacity_range.clone().unwrap_or_default();

        // Where the data comes from: (source inode, snapshot name, source size).
        enum Src {
            Empty,
            Snapshot { ino: u64, snap: String, size: u64 },
            Volume { name: String, ino: u64, size: u64 },
        }
        let src = match r.volume_content_source.as_ref().and_then(|s| s.r#type.as_ref()) {
            None => Src::Empty,
            Some(volume_content_source::Type::Snapshot(s)) => {
                let id = require(&s.snapshot_id, "snapshot_id")?;
                let found = self.store.snap_get(id).await.map_err(client_status)?;
                let Some(at) = found else { return Err(Status::not_found(format!("snapshot {id} not found"))) };
                let info = self.snapshots_of(at.ino).await?.into_iter().find(|i| i.name == id);
                let info = info.ok_or_else(|| Status::not_found(format!("snapshot {id} not found")))?;
                Src::Snapshot { ino: at.ino, snap: id.to_string(), size: info.size }
            }
            Some(volume_content_source::Type::Volume(v)) => {
                let id = require(&v.volume_id, "volume_id")?;
                let i = self.volume(id).await?.ok_or_else(|| Status::not_found(format!("source volume {id} not found")))?;
                Src::Volume { name: id.to_string(), ino: i.ino, size: i.size }
            }
        };
        let floor = match &src {
            Src::Empty => 0,
            Src::Snapshot { size, .. } | Src::Volume { size, .. } => *size,
        };
        let size = pick_size(range.required_bytes, range.limit_bytes, floor).map_err(Status::out_of_range)?;
        let clone_snap = clone_snap_name(&vol);
        let (want_origin, src_size) = match &src {
            Src::Empty => (None, 0),
            Src::Snapshot { ino, snap, size } => (Some((*ino, snap.clone())), *size),
            Src::Volume { ino, size, .. } => (Some((*ino, clone_snap.clone())), *size),
        };

        if let Some(i) = self.volume(&vol).await? {
            // Idempotent retry, or a different request reusing the name.
            let origin = i.origin.as_ref().map(|o| (o.ino, o.snapshot.clone()));
            if origin != want_origin {
                return Err(Status::already_exists(format!("volume {vol} exists with a different content source")));
            }
            // Finish an interrupted create (sized after creation / cloning).
            let not_sized = if want_origin.is_none() { i.size == 0 } else { i.size == src_size };
            if not_sized && i.size < size {
                self.store.volumes().resize(&vol, size).await.map_err(volume_status)?;
            } else if !size_fits(i.size, range.required_bytes, range.limit_bytes) {
                return Err(Status::already_exists(format!("volume {vol} exists with size {}", i.size)));
            }
            let i = self.volume(&vol).await?.ok_or_else(|| Status::aborted("volume vanished, retry"))?;
            return Ok(Response::new(CreateVolumeResponse { volume: Some(self.volume_msg(&vol, &i, r.volume_content_source)) }));
        }

        match &src {
            Src::Empty => {
                self.store.volumes().create_with(&vol, size, layout).await.map_err(volume_status)?;
            }
            Src::Snapshot { ino, snap, .. } => self.clone_from(*ino, snap, &vol).await?,
            Src::Volume { name, ino, .. } => {
                let _src_lock = self.locks.try_lock(name)?;
                match self.store.volumes().snapshot(name, &clone_snap).await {
                    Ok(()) | Err(VolumeError::Exists(_)) => {}
                    Err(e) => return Err(volume_status(e)),
                }
                self.clone_from(*ino, &clone_snap, &vol).await?;
            }
        }
        if size > src_size && !matches!(src, Src::Empty) {
            self.store.volumes().resize(&vol, size).await.map_err(volume_status)?;
        }
        let i = self.volume(&vol).await?.ok_or_else(|| Status::internal("volume vanished after create"))?;
        tracing::info!(volume = %vol, size = i.size, "created volume");
        Ok(Response::new(CreateVolumeResponse { volume: Some(self.volume_msg(&vol, &i, r.volume_content_source)) }))
    }

    async fn delete_volume(&self, req: Request<DeleteVolumeRequest>) -> Result<Response<DeleteVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = require(&r.volume_id, "volume_id")?;
        let _g = self.locks.try_lock(vol)?;
        let Some(i) = self.volume(vol).await? else { return Ok(Response::new(DeleteVolumeResponse {})) };
        let nodes = self.published_nodes(vol).await?;
        if !nodes.is_empty() {
            return Err(Status::failed_precondition(format!("volume {vol} is still published to {nodes:?}")));
        }
        let snaps = self.store.snap_list().await.map_err(client_status)?;
        let has_snaps = snaps.iter().any(|(_, s)| s.ino == i.ino);
        let dir = self.store.volume_dir().await.map_err(client_status)?;
        if has_snaps || !self.store.unlink_volume(dir, vol).await.map_err(client_status)? {
            // CSI snapshots or linked clones still need its data.
            self.store.trash(vol, i.ino).await.map_err(client_status)?;
            tracing::info!(volume = %vol, "deleted volume kept in trash for its snapshots/clones");
        } else {
            tracing::info!(volume = %vol, "deleted volume");
            self.release_origin(&i).await?;
        }
        self.collect_trash().await?;
        Ok(Response::new(DeleteVolumeResponse {}))
    }

    async fn controller_publish_volume(
        &self,
        req: Request<ControllerPublishVolumeRequest>,
    ) -> Result<Response<ControllerPublishVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = require(&r.volume_id, "volume_id")?;
        let node = require(&r.node_id, "node_id")?;
        let cap = r.volume_capability.as_ref().ok_or_else(|| Status::invalid_argument("volume_capability missing"))?;
        let cap: Cap = parse_cap(cap).map_err(Status::invalid_argument)?;
        let _g = self.locks.try_lock(vol)?;
        if self.volume(vol).await?.is_none() {
            return Err(Status::not_found(format!("volume {vol} not found")));
        }
        if !self.store.node_known(node).await.map_err(client_status)? {
            return Err(Status::not_found(format!("node {node} has no owfs CSI node plugin")));
        }
        let readonly = r.readonly || cap.read_only();
        let want = Attachment { node: node.to_string(), readonly, exclusive: cap.single_node() };
        match self.store.publish(vol, &want).await.map_err(client_status)? {
            Publish::Done => {}
            Publish::Incompatible(have) => {
                return Err(Status::already_exists(format!("volume {vol} is published to {node} with other options ({have:?})")))
            }
            Publish::Taken(others) => {
                let nodes: Vec<_> = others.into_iter().map(|a| a.node).collect();
                return Err(Status::failed_precondition(format!("volume {vol} is already published to {nodes:?}")));
            }
        }
        tracing::info!(volume = %vol, node, readonly, "published");
        let ctx = [("readonly".to_string(), readonly.to_string())].into();
        Ok(Response::new(ControllerPublishVolumeResponse { publish_context: ctx }))
    }

    async fn controller_unpublish_volume(
        &self,
        req: Request<ControllerUnpublishVolumeRequest>,
    ) -> Result<Response<ControllerUnpublishVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = require(&r.volume_id, "volume_id")?;
        let _g = self.locks.try_lock(vol)?;
        let nodes = if r.node_id.is_empty() { self.published_nodes(vol).await? } else { vec![r.node_id.clone()] };
        for node in nodes {
            self.store.unpublish(vol, &node).await.map_err(client_status)?;
            tracing::info!(volume = %vol, node, "unpublished");
        }
        Ok(Response::new(ControllerUnpublishVolumeResponse {}))
    }

    async fn validate_volume_capabilities(
        &self,
        req: Request<ValidateVolumeCapabilitiesRequest>,
    ) -> Result<Response<ValidateVolumeCapabilitiesResponse>, Status> {
        let r = req.into_inner();
        let vol = require(&r.volume_id, "volume_id")?;
        if r.volume_capabilities.is_empty() {
            return Err(Status::invalid_argument("volume_capabilities missing"));
        }
        if self.volume(vol).await?.is_none() {
            return Err(Status::not_found(format!("volume {vol} not found")));
        }
        let bad: Vec<String> = r.volume_capabilities.iter().filter_map(|c| parse_cap(c).err()).collect();
        let resp = if bad.is_empty() {
            ValidateVolumeCapabilitiesResponse {
                confirmed: Some(validate_volume_capabilities_response::Confirmed {
                    volume_context: r.volume_context,
                    volume_capabilities: r.volume_capabilities,
                    parameters: r.parameters,
                    mutable_parameters: Default::default(),
                }),
                message: String::new(),
            }
        } else {
            ValidateVolumeCapabilitiesResponse { confirmed: None, message: bad.join("; ") }
        };
        Ok(Response::new(resp))
    }

    async fn list_volumes(&self, req: Request<ListVolumesRequest>) -> Result<Response<ListVolumesResponse>, Status> {
        let r = req.into_inner();
        let mut vols = self.store.volumes().list().await.map_err(volume_status)?;
        vols.sort_by(|a, b| a.name.cmp(&b.name));
        let items = vols.into_iter().map(|v| (v.name.clone(), v)).collect();
        let (vols, next_token) = page(items, &r.starting_token, r.max_entries)?;
        let mut entries = Vec::new();
        for v in vols {
            let published_node_ids = self.published_nodes(&v.name).await?;
            let layout = match v.layout {
                VolumeLayout::Stripes => "stripes",
                VolumeLayout::Segments => "segments",
            };
            entries.push(list_volumes_response::Entry {
                volume: Some(Volume {
                    capacity_bytes: v.size as i64,
                    volume_id: v.name,
                    volume_context: [("layout".to_string(), layout.to_string())].into(),
                    content_source: None,
                    accessible_topology: vec![self.topology()],
                }),
                status: Some(list_volumes_response::VolumeStatus { published_node_ids, volume_condition: None }),
            });
        }
        Ok(Response::new(ListVolumesResponse { entries, next_token }))
    }

    async fn get_capacity(&self, req: Request<GetCapacityRequest>) -> Result<Response<GetCapacityResponse>, Status> {
        let r = req.into_inner();
        for c in &r.volume_capabilities {
            if parse_cap(c).is_err() {
                return Ok(Response::new(GetCapacityResponse { available_capacity: 0, ..Default::default() }));
            }
        }
        if r.accessible_topology.as_ref().is_some_and(|t| !self.reachable(t)) {
            return Ok(Response::new(GetCapacityResponse { available_capacity: 0, ..Default::default() }));
        }
        let c = self.store.volumes().capacity().await.map_err(volume_status)?;
        Ok(Response::new(GetCapacityResponse {
            available_capacity: c.available.min(i64::MAX as u64) as i64,
            maximum_volume_size: None,
            minimum_volume_size: Some(crate::names::BLOCK as i64),
        }))
    }

    async fn controller_get_capabilities(
        &self,
        _req: Request<ControllerGetCapabilitiesRequest>,
    ) -> Result<Response<ControllerGetCapabilitiesResponse>, Status> {
        let capabilities = [
            Rpc::CreateDeleteVolume,
            Rpc::PublishUnpublishVolume,
            Rpc::ListVolumes,
            Rpc::GetCapacity,
            Rpc::CreateDeleteSnapshot,
            Rpc::ListSnapshots,
            Rpc::CloneVolume,
            Rpc::PublishReadonly,
            Rpc::ExpandVolume,
            Rpc::ListVolumesPublishedNodes,
            Rpc::GetVolume,
            Rpc::SingleNodeMultiWriter,
        ]
        .into_iter()
        .map(rpc_cap)
        .collect();
        Ok(Response::new(ControllerGetCapabilitiesResponse { capabilities }))
    }

    async fn create_snapshot(&self, req: Request<CreateSnapshotRequest>) -> Result<Response<CreateSnapshotResponse>, Status> {
        let r = req.into_inner();
        let source = require(&r.source_volume_id, "source_volume_id")?;
        let name = require(&r.name, "name")?;
        let snap = owfs_snap_name(name);
        let _g = self.locks.try_lock(&format!("snapshot:{snap}"))?;
        let i = self.volume(source).await?.ok_or_else(|| Status::not_found(format!("volume {source} not found")))?;
        let src = SnapSource { ino: i.ino, volume: source.to_string() };
        if let Some(have) = self.store.snap_put(&snap, &src).await.map_err(client_status)? {
            if have != src {
                return Err(Status::already_exists(format!("snapshot {name} exists for volume {}", have.volume)));
            }
        }
        if !self.snapshots_of(i.ino).await?.iter().any(|s| s.name == snap) {
            let _vg = self.locks.try_lock(source)?;
            match self.store.volumes().snapshot(source, &snap).await {
                Ok(()) | Err(VolumeError::Exists(_)) => {}
                Err(e) => return Err(volume_status(e)),
            }
            tracing::info!(volume = %source, snapshot = %snap, "created snapshot");
        }
        let info = self.snapshots_of(i.ino).await?.into_iter().find(|s| s.name == snap);
        let info = info.ok_or_else(|| Status::internal("snapshot vanished after create"))?;
        Ok(Response::new(CreateSnapshotResponse { snapshot: Some(Self::snapshot_msg(&snap, source, &info)) }))
    }

    async fn delete_snapshot(&self, req: Request<DeleteSnapshotRequest>) -> Result<Response<DeleteSnapshotResponse>, Status> {
        let r = req.into_inner();
        let snap = require(&r.snapshot_id, "snapshot_id")?;
        let _g = self.locks.try_lock(&format!("snapshot:{snap}"))?;
        if let Some(src) = self.store.snap_get(snap).await.map_err(client_status)? {
            // Kept by owfs while linked clones use it; released with the
            // last of them (release_origin).
            let gone = self.store.delete_snapshot(src.ino, snap).await.map_err(client_status)?;
            self.store.snap_del(snap).await.map_err(client_status)?;
            tracing::info!(snapshot = %snap, volume = %src.volume, kept_for_clones = !gone, "deleted snapshot");
            self.collect_trash().await?;
        }
        Ok(Response::new(DeleteSnapshotResponse {}))
    }

    async fn list_snapshots(&self, req: Request<ListSnapshotsRequest>) -> Result<Response<ListSnapshotsResponse>, Status> {
        let r = req.into_inner();
        let mut indexed = if !r.snapshot_id.is_empty() {
            match self.store.snap_get(&r.snapshot_id).await.map_err(client_status)? {
                Some(s) => vec![(r.snapshot_id.clone(), s)],
                None => vec![],
            }
        } else {
            self.store.snap_list().await.map_err(client_status)?
        };
        if !r.source_volume_id.is_empty() {
            indexed.retain(|(_, s)| s.volume == r.source_volume_id);
        }
        // One snapshot listing per source volume.
        let mut infos: HashMap<u64, Vec<SnapshotInfo>> = HashMap::new();
        let mut items = Vec::new();
        for (snap, src) in indexed {
            if !infos.contains_key(&src.ino) {
                infos.insert(src.ino, self.snapshots_of(src.ino).await?);
            }
            // Indexed but not taken (create interrupted): not a snapshot yet.
            if let Some(info) = infos[&src.ino].iter().find(|i| i.name == snap) {
                let msg = Self::snapshot_msg(&snap, &src.volume, info);
                items.push((snap, list_snapshots_response::Entry { snapshot: Some(msg) }));
            }
        }
        let (entries, next_token) = page(items, &r.starting_token, r.max_entries)?;
        Ok(Response::new(ListSnapshotsResponse { entries, next_token }))
    }

    async fn controller_expand_volume(
        &self,
        req: Request<ControllerExpandVolumeRequest>,
    ) -> Result<Response<ControllerExpandVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = require(&r.volume_id, "volume_id")?;
        let range = r.capacity_range.ok_or_else(|| Status::invalid_argument("capacity_range missing"))?;
        let block = match &r.volume_capability {
            Some(c) => parse_cap(c).map_err(Status::invalid_argument)?.is_block(),
            None => false,
        };
        let _g = self.locks.try_lock(vol)?;
        let i = self.volume(vol).await?.ok_or_else(|| Status::not_found(format!("volume {vol} not found")))?;
        let size = pick_size(range.required_bytes, range.limit_bytes, 0).map_err(Status::out_of_range)?;
        let size = if size > i.size {
            // A mapped device grows on its own within a second (ublk; NBD
            // needs a remap, which NodeExpandVolume does).
            self.store.volumes().resize(vol, size).await.map_err(volume_status)?.size
        } else {
            i.size
        };
        tracing::info!(volume = %vol, size, "expanded");
        Ok(Response::new(ControllerExpandVolumeResponse { capacity_bytes: size as i64, node_expansion_required: !block }))
    }

    async fn controller_get_volume(
        &self,
        req: Request<ControllerGetVolumeRequest>,
    ) -> Result<Response<ControllerGetVolumeResponse>, Status> {
        let r = req.into_inner();
        let vol = require(&r.volume_id, "volume_id")?;
        let i = self.volume(vol).await?.ok_or_else(|| Status::not_found(format!("volume {vol} not found")))?;
        let published_node_ids = self.published_nodes(vol).await?;
        Ok(Response::new(ControllerGetVolumeResponse {
            volume: Some(self.volume_msg(vol, &i, None)),
            status: Some(controller_get_volume_response::VolumeStatus {
                published_node_ids,
                volume_condition: Some(VolumeCondition { abnormal: false, message: String::new() }),
            }),
        }))
    }

    async fn controller_modify_volume(
        &self,
        _req: Request<ControllerModifyVolumeRequest>,
    ) -> Result<Response<ControllerModifyVolumeResponse>, Status> {
        Err(Status::unimplemented("volume parameters can't be modified"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paging() {
        let items: Vec<(String, u32)> = (0..5).map(|i| (format!("v{i}"), i)).collect();
        let (p, next) = page(items.clone(), "", 2).unwrap();
        assert_eq!(p, vec![0, 1]);
        let (p, next) = page(items.clone(), &next, 2).unwrap();
        assert_eq!(p, vec![2, 3]);
        let (p, next) = page(items.clone(), &next, 2).unwrap();
        assert_eq!((p, next.as_str()), (vec![4], ""));
        assert_eq!(page(items.clone(), "", 0).unwrap().0.len(), 5);
        assert_eq!(page(items.clone(), "bogus", 0).err().unwrap().code(), tonic::Code::Aborted);
        assert!(page(items, "", -1).is_err());
    }
}
