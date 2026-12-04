//! Stripe volumes: concurrent FUA writes and flushes share write-ahead-log
//! appends (group commit), and every acknowledged write survives a writer
//! crash (read back from the log by a fresh reader).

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
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, 16384).await.unwrap();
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

fn block(i: usize) -> Vec<u8> {
    (0..4096).map(|j| (i * 31 + j * 7 + i / 3) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_fua_writes_share_log_appends_and_survive_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let meta = cluster(&dir).await;
    let vols = Volumes::connect(&meta).await.unwrap();
    vols.create_with("gc", 8 << 20, VolumeLayout::Stripes).await.unwrap();
    // max_dirty high: nothing is written back, acked data lives in the log.
    let s = Arc::new(Session::open(&vols, "gc", 4096).await.unwrap());
    s.write(0, &[0u8; 4096], true).await.unwrap(); // take the lease

    const N: usize = 128;
    let tasks: Vec<_> = (0..N)
        .map(|i| {
            let s = s.clone();
            tokio::spawn(async move {
                // Unaligned, spread over stripes; some plain writes + flush.
                let off = (i * 61_441) as u64 % ((8 << 20) - 4096);
                if i % 5 == 0 {
                    s.write(off, &block(i), false).await.unwrap();
                    s.flush().await.unwrap();
                } else {
                    s.write(off, &block(i), true).await.unwrap();
                }
                off
            })
        })
        .collect();
    let mut offs = Vec::new();
    for t in tasks {
        offs.push(t.await.unwrap());
    }
    let records = s.wal_records_for_test().await;
    assert!(records > 0 && records < N as u64, "{records} log records for {N} durable writes: no group commit");

    // Crash: the writer goes away without writing anything back.
    drop(Arc::try_unwrap(s).ok().expect("no other references"));
    let r = Session::open(&vols, "gc", 16).await.unwrap(); // a reader: overlays the log
    let mut want = vec![0u8; 8 << 20];
    for (i, off) in offs.iter().enumerate() {
        want[*off as usize..*off as usize + 4096].copy_from_slice(&block(i));
    }
    assert!(r.read(0, 8 << 20).await.unwrap() == want, "acknowledged writes lost after a crash");
}

/// W11: a write-through volume acknowledges plain writes (no FUA, no
/// flush) only once they're durable, so a crash right after loses nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_through_volume_survives_a_crash_without_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let meta = cluster(&dir).await;
    let vols = Volumes::connect(&meta).await.unwrap();
    vols.create_with("wt", 4 << 20, VolumeLayout::Stripes).await.unwrap();
    vols.set_write_through("wt", true).await.unwrap();
    assert!(vols.info("wt").await.unwrap().write_through);

    let s = Arc::new(Session::open(&vols, "wt", 4096).await.unwrap());
    assert!(s.write_through());
    let tasks: Vec<_> = (0..32usize)
        .map(|i| {
            let s = s.clone();
            tokio::spawn(async move { s.write((i * 98_311) as u64 % ((4 << 20) - 4096), &block(i), false).await.unwrap() })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    s.zero(4096 * 7, 4096, false).await.unwrap(); // zeroing too (written back)
    drop(Arc::try_unwrap(s).ok().expect("no other references")); // crash

    let mut want = vec![0u8; 4 << 20];
    for i in 0..32usize {
        let off = (i * 98_311) % ((4 << 20) - 4096);
        want[off..off + 4096].copy_from_slice(&block(i));
    }
    want[4096 * 7..4096 * 8].fill(0);
    let r = Session::open(&vols, "wt", 16).await.unwrap();
    assert!(r.read(0, 4 << 20).await.unwrap() == want, "write-through writes lost after a crash");

    // Off again: plain writes go back to write-back.
    vols.set_write_through("wt", false).await.unwrap();
    assert!(!Session::open(&vols, "wt", 16).await.unwrap().write_through());
}
