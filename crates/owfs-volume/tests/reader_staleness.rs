//! A passive reader serves its view at most READER_STALE_MAX older than its
//! last successful refresh; past that its reads fail (EIO) until a refresh
//! succeeds again. The writer is unaffected (main's decision on the jepsen
//! reader violations). Both volume layouts.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::ClientError;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::{errno, Session, READER_STALE_MAX};
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::Arc;
use std::time::{Duration, Instant};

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

/// A reader request as the front ends issue it: refresh if due, then read.
async fn read(s: &Session) -> Result<Vec<u8>, ClientError> {
    s.refresh_if_due().await;
    s.read(0, 4096).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_refuse_views_older_than_the_bound() {
    let dir = tempfile::tempdir().unwrap();
    let meta = cluster(&dir).await;
    let vols = Volumes::connect(&meta).await.unwrap();
    for (name, layout) in [("stripes", VolumeLayout::Stripes), ("segments", VolumeLayout::Segments)] {
        vols.create_with(name, 4 << 20, layout).await.unwrap();
        let w = Session::open(&vols, name, 16).await.unwrap();
        w.write(0, &[1u8; 4096], true).await.unwrap();
        let r = Session::open(&vols, name, 16).await.unwrap();
        assert_eq!(read(&r).await.unwrap(), vec![1u8; 4096], "{name}: reader sees the flushed write");

        // Refreshes start failing; the writer moves on meanwhile.
        r.fail_refreshes_for_test(true).await;
        let failing_since = Instant::now();
        w.write(0, &[2u8; 4096], true).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert!(read(&r).await.is_ok(), "{name}: within the bound, the old view is still served");

        tokio::time::sleep(READER_STALE_MAX.saturating_sub(failing_since.elapsed()) + Duration::from_millis(500)).await;
        let e = read(&r).await.expect_err("past the bound: refused");
        assert!(matches!(e, ClientError::Stale { .. }), "{name}: {e}");
        assert_eq!(errno(&e), 5, "EIO");
        assert_eq!(w.read(0, 4096).await.unwrap(), vec![2u8; 4096], "{name}: the writer is unaffected");

        // Refreshes work again: the reader catches up and serves the new data.
        r.fail_refreshes_for_test(false).await;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(read(&r).await.unwrap(), vec![2u8; 4096], "{name}: fresh again");
        r.close().await;
        w.close().await;
    }
}

/// The bound counts from when the last successful refresh *started*: its
/// view holds what was acknowledged before then, not before it ended. A
/// refresh that takes seconds (a loaded cluster) must not extend the
/// window by its own duration (chaos's jepsen under full-suite load: a
/// reader served a view 6.6 s old).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_refresh_does_not_extend_the_bound() {
    let dir = tempfile::tempdir().unwrap();
    let meta = cluster(&dir).await;
    let vols = Volumes::connect(&meta).await.unwrap();
    for (name, layout) in [("stripes", VolumeLayout::Stripes), ("segments", VolumeLayout::Segments)] {
        vols.create_with(name, 4 << 20, layout).await.unwrap();
        let w = Session::open(&vols, name, 16).await.unwrap();
        w.write(0, &[1u8; 4096], true).await.unwrap();
        let r = Session::open(&vols, name, 16).await.unwrap();
        tokio::time::sleep(Duration::from_millis(1100)).await;

        // One refresh that takes 3 s and succeeds, then none at all.
        r.slow_refreshes_for_test(Duration::from_secs(3)).await;
        let refresh_started = Instant::now();
        assert_eq!(read(&r).await.unwrap(), vec![1u8; 4096], "{name}");
        r.slow_refreshes_for_test(Duration::ZERO).await;
        r.fail_refreshes_for_test(true).await;

        // READER_STALE_MAX after the refresh *started* (about 2 s after it
        // ended): refused.
        tokio::time::sleep((READER_STALE_MAX + Duration::from_millis(300)).saturating_sub(refresh_started.elapsed())).await;
        let e = read(&r).await.expect_err("past the bound counted from the refresh's start");
        assert!(matches!(e, ClientError::Stale { .. }), "{name}: {e}");
        r.close().await;
        w.close().await;
    }
}

