//! Per-stage latency instrumentation (`owfs_core::lat`): with recording on,
//! one request through a session is timed at every layer down to the I/O
//! engine, the stages nest (a layer never takes longer than the one above
//! it, on average), and with recording off nothing is recorded.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_core::lat::{self, Stage, StageSnap};
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::Arc;

async fn cluster(dir: &tempfile::TempDir) -> String {
    let mut urls = Vec::new();
    for i in 0..5 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, 65536).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 3, parity: 2, chunk_size: 65536 }, &urls).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    url
}

fn delta(before: &[StageSnap], after: &[StageSnap], stage: Stage) -> StageSnap {
    let a = after.iter().find(|s| s.stage == stage).cloned().unwrap_or(StageSnap { stage, count: 0, sum_ns: 0, buckets: vec![] });
    match before.iter().find(|s| s.stage == stage) {
        Some(b) => a.since(b),
        None => a,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stages_cover_a_request_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let meta = cluster(&dir).await;
    let vols = Volumes::connect(&meta).await.unwrap();
    vols.create_with("lat", 8 << 20, VolumeLayout::Segments).await.unwrap();
    let s = Session::open(&vols, "lat", 16).await.unwrap();

    // Off: nothing recorded.
    lat::set_enabled(false);
    let off0 = lat::snapshot();
    s.write(0, &[7u8; 4096], true).await.unwrap();
    let off1 = lat::snapshot();
    assert_eq!(delta(&off0, &off1, Stage::SessWrite).count, 0);

    // On: 20 synced 4k writes, then 20 reads of them.
    lat::set_enabled(true);
    let before = lat::snapshot();
    for i in 0..20u64 {
        s.write(i * 4096, &[i as u8; 4096], true).await.unwrap();
    }
    for i in 0..20u64 {
        assert_eq!(s.read(i * 4096, 4096).await.unwrap(), vec![i as u8; 4096]);
    }
    let after = lat::snapshot();
    lat::set_enabled(false);
    let d = |st| delta(&before, &after, st);

    assert_eq!(d(Stage::SessWrite).count, 20);
    assert_eq!(d(Stage::SessRead).count, 20);
    assert_eq!(d(Stage::SegWrite).count, 20);
    assert!(d(Stage::SegFlush).count >= 20);
    assert_eq!(d(Stage::SegRead).count, 20);
    // Each synced write puts a segment's 5 shards; each read fetches at
    // least one range from a chunk server.
    assert!(d(Stage::WirePut).count >= 100, "{:?}", d(Stage::WirePut));
    assert!(d(Stage::WireGetRange).count + d(Stage::WireGet).count >= 20);
    // Server side (same process here): every PUT reached the store and the
    // I/O engine, and the TCP server timed it.
    assert!(d(Stage::StorePut).count >= 100);
    assert!(d(Stage::SrvTcpTotal).count >= d(Stage::StorePut).count);
    assert!(d(Stage::IoWrite).count >= 100);
    assert!(d(Stage::IoDevWrite).count >= d(Stage::IoWrite).count);
    assert!(d(Stage::IoQueued).count > 0);

    // Nesting, on average per call: outer stages include inner ones.
    let mean = |st| d(st).mean_ns();
    assert!(mean(Stage::SessWrite) >= mean(Stage::SegFlush), "session write includes the flush");
    assert!(mean(Stage::SegFlush) >= mean(Stage::WirePut), "a flush waits for its puts");
    assert!(mean(Stage::WirePut) >= mean(Stage::StorePut), "a put includes the store");
    assert!(mean(Stage::StorePut) >= mean(Stage::IoWrite), "the store includes its I/O");
    assert!(mean(Stage::IoWrite) >= mean(Stage::IoDevWrite), "an I/O includes the device");
    assert!(mean(Stage::SessRead) >= mean(Stage::SegRead));

    let table = lat::table(&after);
    assert!(table.contains("session.write") && table.contains("io.dev.write"), "{table}");
}
