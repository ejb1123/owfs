//! Controller service against an in-process owfs cluster (6 chunk servers
//! + metadata service): volumes, attachments, snapshots, clones, the trash.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_csi::controller::ControllerService;
use owfs_csi::csi::controller_server::Controller;
use owfs_csi::csi::identity_client::IdentityClient;
use owfs_csi::csi::volume_capability::access_mode::Mode;
use owfs_csi::csi::volume_capability::{AccessMode, AccessType, BlockVolume, MountVolume};
use owfs_csi::csi::*;
use owfs_csi::identity::IdentityService;
use owfs_csi::store::Store;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::Volumes;
use std::sync::Arc;
use tempfile::TempDir;
use tonic::{Code, Request};

async fn serve(router: axum::Router) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

async fn cluster(dir: &TempDir) -> String {
    let mut chunkservers = Vec::new();
    for i in 0..6 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 16384).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        chunkservers.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let layout = Layout { data: 4, parity: 2, chunk_size: 16384 };
    serve(owfs_meta::router(Arc::new(MetaService::format(io, layout, &chunkservers).await.unwrap()))).await
}

struct T {
    _dir: TempDir,
    meta: String,
    c: ControllerService,
    store: Store,
}

async fn setup() -> T {
    let dir = TempDir::new().unwrap();
    let meta = cluster(&dir).await;
    let store = Store::new(Volumes::connect(&meta).await.unwrap());
    let c = ControllerService::new(store.clone(), "test".into());
    T { _dir: dir, meta, c, store }
}

fn mount_cap(mode: Mode) -> VolumeCapability {
    VolumeCapability {
        access_mode: Some(AccessMode { mode: mode as i32 }),
        access_type: Some(AccessType::Mount(MountVolume { fs_type: "ext4".into(), ..Default::default() })),
    }
}

fn block_cap(mode: Mode) -> VolumeCapability {
    VolumeCapability { access_mode: Some(AccessMode { mode: mode as i32 }), access_type: Some(AccessType::Block(BlockVolume {})) }
}

fn create_req(name: &str, size: i64) -> CreateVolumeRequest {
    CreateVolumeRequest {
        name: name.into(),
        capacity_range: Some(CapacityRange { required_bytes: size, limit_bytes: 0 }),
        volume_capabilities: vec![mount_cap(Mode::SingleNodeWriter)],
        ..Default::default()
    }
}

fn from_snapshot(mut r: CreateVolumeRequest, snap: &str) -> CreateVolumeRequest {
    r.volume_content_source = Some(VolumeContentSource {
        r#type: Some(volume_content_source::Type::Snapshot(volume_content_source::SnapshotSource { snapshot_id: snap.into() })),
    });
    r
}

fn from_volume(mut r: CreateVolumeRequest, vol: &str) -> CreateVolumeRequest {
    r.volume_content_source = Some(VolumeContentSource {
        r#type: Some(volume_content_source::Type::Volume(volume_content_source::VolumeSource { volume_id: vol.into() })),
    });
    r
}

impl T {
    async fn create(&self, r: CreateVolumeRequest) -> Result<Volume, Code> {
        self.c.create_volume(Request::new(r)).await.map(|r| r.into_inner().volume.unwrap()).map_err(|s| s.code())
    }
    async fn delete(&self, id: &str) -> Result<(), Code> {
        let r = DeleteVolumeRequest { volume_id: id.into(), ..Default::default() };
        self.c.delete_volume(Request::new(r)).await.map(|_| ()).map_err(|s| s.code())
    }
    async fn snapshot(&self, vol: &str, name: &str) -> Result<Snapshot, Code> {
        let r = CreateSnapshotRequest { source_volume_id: vol.into(), name: name.into(), ..Default::default() };
        self.c.create_snapshot(Request::new(r)).await.map(|r| r.into_inner().snapshot.unwrap()).map_err(|s| s.code())
    }
    async fn delete_snapshot(&self, id: &str) -> Result<(), Code> {
        let r = DeleteSnapshotRequest { snapshot_id: id.into(), ..Default::default() };
        self.c.delete_snapshot(Request::new(r)).await.map(|_| ()).map_err(|s| s.code())
    }
    async fn publish(&self, vol: &str, node: &str, cap: VolumeCapability, readonly: bool) -> Result<(), Code> {
        let r = ControllerPublishVolumeRequest {
            volume_id: vol.into(),
            node_id: node.into(),
            volume_capability: Some(cap),
            readonly,
            ..Default::default()
        };
        self.c.controller_publish_volume(Request::new(r)).await.map(|_| ()).map_err(|s| s.code())
    }
    async fn unpublish(&self, vol: &str, node: &str) {
        let r = ControllerUnpublishVolumeRequest { volume_id: vol.into(), node_id: node.into(), ..Default::default() };
        self.c.controller_unpublish_volume(Request::new(r)).await.unwrap();
    }
    async fn list(&self) -> Vec<(String, Vec<String>)> {
        let r = self.c.list_volumes(Request::new(ListVolumesRequest::default())).await.unwrap().into_inner();
        r.entries.into_iter().map(|e| (e.volume.unwrap().volume_id, e.status.unwrap().published_node_ids)).collect()
    }
    async fn snapshots(&self, source: &str) -> Vec<String> {
        let r = ListSnapshotsRequest { source_volume_id: source.into(), ..Default::default() };
        let r = self.c.list_snapshots(Request::new(r)).await.unwrap().into_inner();
        r.entries.into_iter().map(|e| e.snapshot.unwrap().snapshot_id).collect()
    }
    async fn write(&self, vol: &str, off: u64, data: &[u8]) {
        let s = Session::open(self.store.volumes(), vol, 16).await.unwrap();
        s.write(off, data, true).await.unwrap();
        s.flush().await.unwrap();
        s.close().await;
    }
    async fn read(&self, vol: &str, off: u64, len: u64) -> Vec<u8> {
        let s = Session::open(self.store.volumes(), vol, 16).await.unwrap();
        let d = s.read(off, len).await.unwrap();
        s.close().await;
        d
    }
    async fn trash_len(&self) -> usize {
        self.store.trashed().await.unwrap().len()
    }
}

#[tokio::test]
async fn identity_over_unix_socket() {
    let t = setup().await;
    let sock = t._dir.path().join("csi.sock");
    let ep = owfs_csi::server::Endpoint::Unix(sock.clone());
    let ident = IdentityService::new(Volumes::connect(&t.meta).await.unwrap(), true);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        owfs_csi::server::serve(&ep, ident, None, None, async {
            let _ = stopped.await;
        })
        .await
    });
    for _ in 0..100 {
        if sock.exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let path = sock.clone();
    let channel = tonic::transport::Endpoint::try_from("http://[::]:50051")
        .unwrap()
        .connect_with_connector(tower::service_fn(move |_| {
            let path = path.clone();
            async move { Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(tokio::net::UnixStream::connect(path).await?)) }
        }))
        .await
        .unwrap();
    let mut c = IdentityClient::new(channel);
    let info = c.get_plugin_info(GetPluginInfoRequest {}).await.unwrap().into_inner();
    assert_eq!(info.name, "csi.owfs.io");
    assert_eq!(c.probe(ProbeRequest {}).await.unwrap().into_inner().ready, Some(true));
    let caps = c.get_plugin_capabilities(GetPluginCapabilitiesRequest {}).await.unwrap().into_inner().capabilities;
    assert_eq!(caps.len(), 3);
    stop.send(()).unwrap();
    server.await.unwrap().unwrap();
    assert!(!sock.exists(), "socket removed on shutdown");
}

#[tokio::test]
async fn create_is_idempotent_and_checks_conflicts() {
    let t = setup().await;
    let v = t.create(create_req("pvc-a", 10 << 20)).await.unwrap();
    assert_eq!((v.volume_id.as_str(), v.capacity_bytes), ("pvc-a", 10 << 20));
    assert_eq!(v.accessible_topology[0].segments["topology.csi.owfs.io/cluster"], "test");
    assert_eq!(t.create(create_req("pvc-a", 10 << 20)).await.unwrap(), v, "same request again");
    assert_eq!(t.create(create_req("pvc-a", 20 << 20)).await, Err(Code::AlreadyExists), "bigger than existing");
    // Unusual names map to a stable owfs name.
    let w = t.create(create_req("my volume!", 4096)).await.unwrap();
    assert!(w.volume_id.starts_with("csi-"));
    assert_eq!(t.create(create_req("my volume!", 4096)).await.unwrap().volume_id, w.volume_id);
    // Sizes round up to whole blocks; bad ranges are OUT_OF_RANGE.
    assert_eq!(t.create(create_req("pvc-odd", 5000)).await.unwrap().capacity_bytes, 8192);
    let mut r = create_req("pvc-bad", 10);
    r.capacity_range.as_mut().unwrap().limit_bytes = 5;
    assert_eq!(t.create(r).await, Err(Code::OutOfRange));
    // Bad requests.
    assert_eq!(t.create(create_req("", 1)).await, Err(Code::InvalidArgument));
    let mut r = create_req("pvc-x", 1);
    r.volume_capabilities.clear();
    assert_eq!(t.create(r).await, Err(Code::InvalidArgument));
    let mut r = create_req("pvc-x", 1);
    r.parameters.insert("layout".into(), "pyramid".into());
    assert_eq!(t.create(r).await, Err(Code::InvalidArgument));
    let mut r = create_req("pvc-x", 1);
    r.volume_capabilities = vec![mount_cap(Mode::MultiNodeMultiWriter)];
    assert_eq!(t.create(r).await, Err(Code::InvalidArgument), "filesystem on many writers");
    let mut r = create_req("pvc-x", 1);
    r.accessibility_requirements = Some(TopologyRequirement {
        requisite: vec![Topology { segments: [("topology.csi.owfs.io/cluster".to_string(), "other".to_string())].into() }],
        preferred: vec![],
    });
    assert_eq!(t.create(r).await, Err(Code::ResourceExhausted), "other cluster only");

    let names: Vec<_> = t.list().await.into_iter().map(|(n, _)| n).collect();
    assert_eq!(names.len(), 3);
    // Pagination.
    let r = t.c.list_volumes(Request::new(ListVolumesRequest { max_entries: 2, ..Default::default() })).await.unwrap().into_inner();
    assert_eq!(r.entries.len(), 2);
    let r2 = ListVolumesRequest { max_entries: 2, starting_token: r.next_token };
    let r2 = t.c.list_volumes(Request::new(r2)).await.unwrap().into_inner();
    assert_eq!((r2.entries.len(), r2.next_token.as_str()), (1, ""));
    let bad = ListVolumesRequest { starting_token: "garbage".into(), ..Default::default() };
    assert_eq!(t.c.list_volumes(Request::new(bad)).await.unwrap_err().code(), Code::Aborted);

    t.delete("pvc-a").await.unwrap();
    t.delete("pvc-a").await.unwrap(); // idempotent
    t.delete("never-existed").await.unwrap();
    assert_eq!(t.list().await.len(), 2);

    // Segment layout.
    let mut r = create_req("pvc-seg", 1 << 20);
    r.parameters.insert("layout".into(), "segments".into());
    let s = t.create(r).await.unwrap();
    assert_eq!(s.volume_context["layout"], "segments");
}

#[tokio::test]
async fn publish_rules() {
    let t = setup().await;
    t.create(create_req("pvc-a", 1 << 20)).await.unwrap();
    for n in ["n1", "n2", "n3"] {
        t.store.register_node(n).await.unwrap();
    }
    let rwo = mount_cap(Mode::SingleNodeWriter);
    assert_eq!(t.publish("pvc-a", "ghost", rwo.clone(), false).await, Err(Code::NotFound), "unknown node");
    assert_eq!(t.publish("nope", "n1", rwo.clone(), false).await, Err(Code::NotFound), "unknown volume");
    t.publish("pvc-a", "n1", rwo.clone(), false).await.unwrap();
    t.publish("pvc-a", "n1", rwo.clone(), false).await.unwrap(); // idempotent
    assert_eq!(t.publish("pvc-a", "n1", rwo.clone(), true).await, Err(Code::AlreadyExists), "same node, other options");
    assert_eq!(t.publish("pvc-a", "n2", rwo.clone(), false).await, Err(Code::FailedPrecondition), "single node");
    assert_eq!(t.list().await, vec![("pvc-a".to_string(), vec!["n1".to_string()])]);
    assert_eq!(t.delete("pvc-a").await, Err(Code::FailedPrecondition), "published");
    t.unpublish("pvc-a", "n1").await;
    t.unpublish("pvc-a", "n1").await; // idempotent
    t.publish("pvc-a", "n2", rwo, false).await.unwrap();
    t.unpublish("pvc-a", "").await; // all nodes
    assert_eq!(t.list().await[0].1, Vec::<String>::new());

    // Shared: many readers, or many writers of a raw block volume.
    let rox = mount_cap(Mode::MultiNodeReaderOnly);
    t.publish("pvc-a", "n1", rox.clone(), false).await.unwrap();
    t.publish("pvc-a", "n2", rox.clone(), false).await.unwrap();
    assert_eq!(t.publish("pvc-a", "n3", mount_cap(Mode::SingleNodeWriter), false).await, Err(Code::FailedPrecondition));
    let r = ControllerGetVolumeRequest { volume_id: "pvc-a".into() };
    let mut nodes = t.c.controller_get_volume(Request::new(r)).await.unwrap().into_inner().status.unwrap().published_node_ids;
    nodes.sort();
    assert_eq!(nodes, vec!["n1", "n2"]);
    t.unpublish("pvc-a", "n1").await;
    t.unpublish("pvc-a", "n2").await;
    t.publish("pvc-a", "n1", block_cap(Mode::MultiNodeMultiWriter), false).await.unwrap();
    t.publish("pvc-a", "n2", block_cap(Mode::MultiNodeMultiWriter), false).await.unwrap();
    t.unpublish("pvc-a", "").await;
    t.delete("pvc-a").await.unwrap();
}

#[tokio::test]
async fn exclusive_publish_races_have_one_winner() {
    let t = setup().await;
    t.create(create_req("pvc-r", 1 << 20)).await.unwrap();
    let mut tasks = Vec::new();
    for i in 0..6 {
        let node = format!("n{i}");
        t.store.register_node(&node).await.unwrap();
        let store = t.store.clone();
        tasks.push(tokio::spawn(async move {
            let want = owfs_csi::store::Attachment { node, readonly: false, exclusive: true };
            store.publish("pvc-r", &want).await.unwrap()
        }));
    }
    let mut won = 0;
    for task in tasks {
        if task.await.unwrap() == owfs_csi::store::Publish::Done {
            won += 1;
        }
    }
    assert_eq!(won, 1, "exactly one node gets a single-node volume");
    assert_eq!(t.store.attachments("pvc-r").await.unwrap().len(), 1);
}

#[tokio::test]
async fn snapshots_restore_and_trash() {
    let t = setup().await;
    t.create(create_req("pvc-src", 1 << 20)).await.unwrap();
    t.write("pvc-src", 4096, b"before snapshot").await;
    let s = t.snapshot("pvc-src", "snapshot-1").await.unwrap();
    assert_eq!((s.snapshot_id.as_str(), s.source_volume_id.as_str(), s.ready_to_use), ("snapshot-1", "pvc-src", true));
    assert_eq!(s.size_bytes, 1 << 20);
    assert_eq!(t.snapshot("pvc-src", "snapshot-1").await.unwrap(), s, "idempotent");
    t.create(create_req("pvc-other", 4096)).await.unwrap();
    assert_eq!(t.snapshot("pvc-other", "snapshot-1").await, Err(Code::AlreadyExists), "name taken by another volume");
    assert_eq!(t.snapshot("pvc-none", "snapshot-2").await, Err(Code::NotFound));
    t.write("pvc-src", 4096, b"after snapshot!").await;
    assert_eq!(t.snapshots("pvc-src").await, vec!["snapshot-1"]);
    // CSI allows 128-byte names; owfs snapshot names stop at 64.
    let long = t.snapshot("pvc-other", &"s".repeat(128)).await.unwrap();
    assert!(long.snapshot_id.len() <= 64);
    assert_eq!(t.snapshot("pvc-other", &"s".repeat(128)).await.unwrap().snapshot_id, long.snapshot_id);
    t.delete_snapshot(&long.snapshot_id).await.unwrap();
    assert_eq!(t.snapshots("pvc-other").await, Vec::<String>::new());

    // Restore, larger than the snapshot.
    let v = t.create(from_snapshot(create_req("pvc-restored", 2 << 20), "snapshot-1")).await.unwrap();
    assert_eq!(v.capacity_bytes, 2 << 20);
    assert_eq!(t.read("pvc-restored", 4096, 15).await, b"before snapshot");
    assert_eq!(t.create(from_snapshot(create_req("pvc-restored", 2 << 20), "snapshot-1")).await.unwrap(), v, "idempotent");
    assert_eq!(t.create(create_req("pvc-restored", 2 << 20)).await, Err(Code::AlreadyExists), "different source");
    assert_eq!(t.create(from_snapshot(create_req("pvc-x", 1), "snapshot-nope")).await, Err(Code::NotFound));
    assert_eq!(t.create(from_snapshot(create_req("pvc-small", 4096), "snapshot-1")).await.unwrap().capacity_bytes, 1 << 20, "at least the snapshot");

    // Deleting the source keeps its data for the snapshot.
    t.delete("pvc-src").await.unwrap();
    assert!(!t.list().await.iter().any(|(n, _)| n == "pvc-src"));
    assert_eq!(t.trash_len().await, 1);
    assert_eq!(t.snapshots("").await, vec!["snapshot-1"], "snapshot outlives its volume");
    t.create(from_snapshot(create_req("pvc-late", 1 << 20), "snapshot-1")).await.unwrap();
    assert_eq!(t.read("pvc-late", 4096, 15).await, b"before snapshot");

    // The snapshot goes; its clones keep the source alive until they go.
    t.delete_snapshot("snapshot-1").await.unwrap();
    t.delete_snapshot("snapshot-1").await.unwrap(); // idempotent
    assert_eq!(t.snapshots("").await, Vec::<String>::new());
    // Stripe volumes share refcounted stripes with their clones, so owfs
    // lets the trashed source go now; the clones keep their data.
    assert_eq!(t.trash_len().await, 0);
    assert_eq!(t.read("pvc-restored", 4096, 15).await, b"before snapshot");
    assert_eq!(t.read("pvc-late", 4096, 15).await, b"before snapshot");
    for v in ["pvc-restored", "pvc-small", "pvc-late"] {
        t.delete(v).await.unwrap();
    }
    assert_eq!(t.trash_len().await, 0, "last clone gone: source deleted");
}

#[tokio::test]
async fn clone_from_volume() {
    let t = setup().await;
    t.create(create_req("pvc-src", 1 << 20)).await.unwrap();
    t.write("pvc-src", 0, b"cloned data").await;
    let c = t.create(from_volume(create_req("pvc-clone", 1 << 20), "pvc-src")).await.unwrap();
    assert_eq!(c.volume_id, "pvc-clone");
    assert_eq!(t.read("pvc-clone", 0, 11).await, b"cloned data");
    t.write("pvc-clone", 0, b"clone wrote").await;
    assert_eq!(t.read("pvc-src", 0, 11).await, b"cloned data", "independent");
    assert_eq!(t.create(from_volume(create_req("pvc-clone", 1 << 20), "pvc-src")).await.unwrap(), c, "idempotent");
    assert_eq!(t.snapshots("pvc-src").await, Vec::<String>::new(), "internal snapshot not listed");
    assert_eq!(t.create(from_volume(create_req("pvc-y", 1), "pvc-nope")).await, Err(Code::NotFound));

    // Source first: stripes are refcounted, so it goes at once and the
    // clone keeps its data (segment volumes go through the trash, below).
    t.delete("pvc-src").await.unwrap();
    assert_eq!(t.trash_len().await, 0);
    assert_eq!(t.read("pvc-clone", 0, 11).await, b"clone wrote");
    t.delete("pvc-clone").await.unwrap();
    assert_eq!(t.trash_len().await, 0);

    // Clone first: the internal snapshot is dropped with it.
    t.create(create_req("pvc-s2", 1 << 20)).await.unwrap();
    t.create(from_volume(create_req("pvc-c2", 1 << 20), "pvc-s2")).await.unwrap();
    t.delete("pvc-c2").await.unwrap();
    let ino = t.store.volumes().get("pvc-s2").await.unwrap().ino;
    assert!(t.store.volumes().meta().snapshots(ino).await.unwrap().is_empty(), "internal snapshot released");
    t.delete("pvc-s2").await.unwrap();
    assert_eq!(t.trash_len().await, 0);
}

#[tokio::test]
async fn segment_volumes_snapshot_and_clone() {
    let t = setup().await;
    let mut r = create_req("pvc-seg", 1 << 20);
    r.parameters.insert("layout".into(), "segments".into());
    t.create(r).await.unwrap();
    t.write("pvc-seg", 8192, b"segment data").await;
    t.snapshot("pvc-seg", "snap-seg").await.unwrap();
    let v = t.create(from_snapshot(create_req("pvc-seg-restore", 1 << 20), "snap-seg")).await.unwrap();
    assert_eq!(v.volume_context["layout"], "segments");
    assert_eq!(t.read("pvc-seg-restore", 8192, 12).await, b"segment data");
    t.create(from_volume(create_req("pvc-seg-clone", 1 << 20), "pvc-seg")).await.unwrap();
    assert_eq!(t.read("pvc-seg-clone", 8192, 12).await, b"segment data");
    // owfs refuses to drop a segment volume with linked clones: the source
    // waits in the trash, its clones keep working.
    t.delete("pvc-seg").await.unwrap();
    assert!(!t.list().await.iter().any(|(n, _)| n == "pvc-seg"));
    assert_eq!(t.trash_len().await, 1);
    assert_eq!(t.read("pvc-seg-clone", 8192, 12).await, b"segment data");
    t.delete_snapshot("snap-seg").await.unwrap();
    assert_eq!(t.trash_len().await, 1, "still the base of two clones");
    t.delete("pvc-seg-restore").await.unwrap();
    assert_eq!(t.trash_len().await, 1, "still the base of one clone");
    assert_eq!(t.read("pvc-seg-clone", 8192, 12).await, b"segment data");
    t.delete("pvc-seg-clone").await.unwrap();
    assert_eq!(t.trash_len().await, 0);
    assert!(t.list().await.is_empty());
}

#[tokio::test]
async fn expand_validate_capacity() {
    let t = setup().await;
    t.create(create_req("pvc-e", 1 << 20)).await.unwrap();
    let r = ControllerExpandVolumeRequest {
        volume_id: "pvc-e".into(),
        capacity_range: Some(CapacityRange { required_bytes: 3 << 20, limit_bytes: 0 }),
        volume_capability: Some(mount_cap(Mode::SingleNodeWriter)),
        ..Default::default()
    };
    let e = t.c.controller_expand_volume(Request::new(r.clone())).await.unwrap().into_inner();
    assert_eq!((e.capacity_bytes, e.node_expansion_required), (3 << 20, true));
    let mut smaller = r.clone();
    smaller.capacity_range = Some(CapacityRange { required_bytes: 1 << 20, limit_bytes: 0 });
    assert_eq!(t.c.controller_expand_volume(Request::new(smaller)).await.unwrap().into_inner().capacity_bytes, 3 << 20, "never shrinks");
    let mut block = r.clone();
    block.volume_capability = Some(block_cap(Mode::SingleNodeWriter));
    block.capacity_range = Some(CapacityRange { required_bytes: 4 << 20, limit_bytes: 0 });
    assert!(!t.c.controller_expand_volume(Request::new(block)).await.unwrap().into_inner().node_expansion_required);
    let mut missing = r;
    missing.volume_id = "nope".into();
    assert_eq!(t.c.controller_expand_volume(Request::new(missing)).await.unwrap_err().code(), Code::NotFound);

    let v = ValidateVolumeCapabilitiesRequest {
        volume_id: "pvc-e".into(),
        volume_capabilities: vec![mount_cap(Mode::SingleNodeWriter)],
        ..Default::default()
    };
    assert!(t.c.validate_volume_capabilities(Request::new(v.clone())).await.unwrap().into_inner().confirmed.is_some());
    let mut bad = v.clone();
    bad.volume_capabilities = vec![mount_cap(Mode::MultiNodeMultiWriter)];
    let resp = t.c.validate_volume_capabilities(Request::new(bad)).await.unwrap().into_inner();
    assert!(resp.confirmed.is_none() && !resp.message.is_empty());

    let cap = t.c.get_capacity(Request::new(GetCapacityRequest::default())).await.unwrap().into_inner();
    assert!(cap.available_capacity > 0);
    let other = GetCapacityRequest {
        accessible_topology: Some(Topology { segments: [("topology.csi.owfs.io/cluster".to_string(), "x".to_string())].into() }),
        ..Default::default()
    };
    assert_eq!(t.c.get_capacity(Request::new(other)).await.unwrap().into_inner().available_capacity, 0);
}

/// The node plugin's own NBD handshake (`owfs-csi nbd-connect`) against
/// owfs-nbd: export size and flags, and a clear error for a missing export.
#[tokio::test(flavor = "multi_thread")]
async fn nbd_handshake_with_owfs_nbd() {
    let t = setup().await;
    let vols = Volumes::connect(&t.meta).await.unwrap();
    vols.create("nbdvol", 8 << 20).await.unwrap();
    let sock = t._dir.path().join("nbd.sock");
    let server = Arc::new(owfs_volume::nbd::NbdServer::new(vols));
    tokio::spawn(server.serve_unix_owned(sock.clone()));
    for _ in 0..50 {
        if sock.exists() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let s2 = sock.clone();
    let (size, flags) = tokio::task::spawn_blocking(move || {
        let mut s = std::os::unix::net::UnixStream::connect(&s2).unwrap();
        owfs_csi::nbd::handshake(&mut s, "nbdvol")
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(size, 8 << 20);
    assert_eq!(flags & 1, 1, "HAS_FLAGS");
    assert_eq!(flags & 2, 0, "writable");
    let err = tokio::task::spawn_blocking(move || {
        let mut s = std::os::unix::net::UnixStream::connect(&sock).unwrap();
        owfs_csi::nbd::handshake(&mut s, "missing")
    })
    .await
    .unwrap()
    .unwrap_err();
    assert!(err.contains("missing"), "{err}");
}
