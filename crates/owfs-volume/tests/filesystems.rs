//! Volumes live in filesystems: `fs/vol` names, per-filesystem default
//! volume layout, quotas refusing creates and resizes, no clones across
//! filesystems (docs/design-tenancy.md).

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_meta::access::{FsCreateReq, FsUpdateReq};
use owfs_meta::fs::Layout;
use owfs_meta::tenancy::{Quota, VolumeLayout as FsVolumeLayout};
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeError, VolumeLayout, Volumes};
use std::sync::Arc;

async fn cluster(dir: &tempfile::TempDir) -> String {
    let mut urls = Vec::new();
    for i in 0..6 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 16384).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &urls).await.unwrap();
    svc.raise_level(None).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn volumes_in_filesystems() {
    let dir = tempfile::tempdir().unwrap();
    let meta = cluster(&dir).await;
    let vols = Volumes::connect_fs(&meta, None).await.unwrap();
    let m = vols.meta();
    let req = FsCreateReq {
        name: "vms".into(),
        volume_layout: Some(FsVolumeLayout::Segments),
        quota: Quota { bytes: Some(8 << 20), inodes: None },
        ..Default::default()
    };
    let fs = m.fs_create(&req).await.unwrap();
    m.fs_create(&FsCreateReq { name: "other".into(), ..Default::default() }).await.unwrap();

    // Same volume name in two filesystems; the fs's default layout applies.
    vols.create("disk", 1 << 20).await.unwrap();
    let v = vols.create("vms/disk", 4 << 20).await.unwrap();
    assert_eq!(v.layout, VolumeLayout::Segments);
    assert_eq!(v.ino >> 40, fs.fs.id as u64);
    assert_eq!(vols.get("disk").await.unwrap().size, 1 << 20);
    let in_vms = vols.in_fs("vms").await.unwrap();
    assert_eq!(in_vms.list().await.unwrap().iter().map(|v| v.name.as_str()).collect::<Vec<_>>(), ["disk"]);
    assert!(matches!(vols.get("nope/disk").await, Err(VolumeError::NoFilesystem(_))));
    for bad in ["../disk", "/disk", "a//disk", "Vms/disk", "a/b/c/disk", "vms/../x"] {
        assert!(matches!(vols.get(bad).await, Err(VolumeError::BadName(_))), "{bad}");
    }

    // Data path through an fs-qualified name.
    let s = Session::open(&vols, "vms/disk", 16).await.unwrap();
    s.write(4096, &[7u8; 8192], true).await.unwrap();
    assert_eq!(s.read(4096, 8192).await.unwrap(), vec![7u8; 8192]);
    drop(s);

    // Quota: 4 of 8 MiB used; a 5 MiB volume doesn't fit and leaves nothing behind.
    assert!(matches!(in_vms.create("big", 5 << 20).await, Err(VolumeError::Quota)));
    assert!(matches!(in_vms.get("big").await, Err(VolumeError::NotFound(_))));
    in_vms.create_with("small", 4 << 20, VolumeLayout::Stripes).await.unwrap();
    assert!(matches!(in_vms.resize("small", 5 << 20).await, Err(VolumeError::Quota)));
    let u = m.fs_usage(fs.fs.id).await.unwrap();
    assert_eq!(u.usage.bytes, 8 << 20);
    m.fs_update(fs.fs.id, &FsUpdateReq { quota: Some(Quota::default()), ..Default::default() }).await.unwrap();
    in_vms.resize("small", 5 << 20).await.unwrap();

    // Clones stay inside a filesystem.
    in_vms.snapshot("small", "s").await.unwrap();
    assert!(matches!(vols.clone_volume("vms/small", "s", "other/copy").await, Err(VolumeError::Invalid(_))));
    in_vms.clone_volume("small", "s", "copy").await.unwrap();

    // A filesystem with volumes can't be deleted; empty, it can (its
    // `.volumes` directory goes with it).
    assert!(m.fs_delete(fs.fs.id).await.is_err());
    for v in ["copy", "small", "disk"] {
        in_vms.delete(v).await.unwrap();
    }
    m.fs_delete(fs.fs.id).await.unwrap();
    assert!(matches!(vols.get("vms/disk").await, Err(VolumeError::NoFilesystem(_))));
    assert_eq!(vols.get("disk").await.unwrap().size, 1 << 20, "default filesystem untouched");
}
