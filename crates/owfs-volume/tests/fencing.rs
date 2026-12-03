//! A writer acknowledges durable writes only while its write lease is
//! certainly still valid (Session fencing), on both volume layouts.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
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
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_writes_need_a_live_lease() {
    // Unacknowledged after 1 s of no renewal (default: waits up to 60 s).
    owfs_client::set_write_patience(std::time::Duration::from_secs(1));
    let dir = tempfile::tempdir().unwrap();
    let meta = cluster(&dir).await;
    let vols = Volumes::connect(&meta).await.unwrap();
    for (name, layout) in [("stripes", VolumeLayout::Stripes), ("segments", VolumeLayout::Segments)] {
        vols.create_with(name, 4 << 20, layout).await.unwrap();
        let s = Session::open(&vols, name, 16).await.unwrap();
        s.write(0, &[1u8; 8192], true).await.expect("acknowledged with a fresh lease");

        // The lease ran out without a renewal (e.g. metadata unreachable):
        // a new writer may own the volume now.
        s.expire_lease_for_test();
        assert!(s.write(8192, &[2u8; 4096], true).await.is_err(), "{name}: FUA write must not be acknowledged");
        assert!(s.flush().await.is_err(), "{name}: flush must not be acknowledged");

        // Renewed: acknowledged again, and nothing written was lost.
        s.tick().await;
        s.flush().await.expect("acknowledged after renewal");
        let got = s.read(0, 12288).await.unwrap();
        assert_eq!(&got[..8192], &[1u8; 8192][..], "{name}");
        assert_eq!(&got[8192..], &[2u8; 4096][..], "{name}");

        // Renewal merely late (metadata restarting): the flush waits for it
        // instead of failing the I/O.
        s.expire_lease_for_test();
        s.write(12288, &[3u8; 4096], false).await.unwrap();
        let (flushed, _) = tokio::join!(s.flush(), async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            s.tick().await;
        });
        flushed.expect("acknowledged once the late renewal arrives");
        s.close().await;
    }
}
