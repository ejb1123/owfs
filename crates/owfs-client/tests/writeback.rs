//! Pipelined write-back in the stripe cache: batches written in the
//! background, committed in order, and nothing lost or half-committed when
//! write-back fails.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_meta::fs::{Layout, ROOT};
use owfs_meta::MetaService;
use std::sync::Arc;
use tokio::task::JoinHandle;

const CS: usize = 16 * 1024;
const STRIPE: usize = 4 * CS;

struct Cluster {
    _dir: tempfile::TempDir,
    meta_url: String,
    servers: Vec<JoinHandle<()>>,
}

impl Cluster {
    async fn start() -> Self {
        // These tests want write failures promptly, not after the default
        // 60 s of riding out unavailable nodes.
        owfs_client::set_write_patience(std::time::Duration::from_secs(1));
        let dir = tempfile::tempdir().unwrap();
        let (mut urls, mut servers) = (Vec::new(), Vec::new());
        for i in 0..6 {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, CS).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", l.local_addr().unwrap()));
            servers.push(tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }));
        }
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 16 << 20).unwrap(), IoOptions::default())
            .unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_url = format!("http://{}", l.local_addr().unwrap());
        let router = owfs_meta::router(Arc::new(svc));
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        Self { _dir: dir, meta_url, servers }
    }

    async fn cache(&self, ino: u64, max_dirty: usize) -> StripeCache {
        let meta = MetaClient::new(&self.meta_url).unwrap();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        StripeCache::open(meta, dc, ino, true, max_dirty).await.unwrap()
    }
}

fn pattern(n: usize, seed: u64) -> Vec<u8> {
    (0..n as u64).map(|i| (i.wrapping_mul(2654435761).wrapping_add(seed * 977) >> 7) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_writeback_keeps_order_and_loses_nothing_on_failure() {
    let c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "f", 0o644).await.unwrap().inode.unwrap().ino;
    let size = 48 * STRIPE;
    let mut image = vec![0u8; size];

    // max_dirty 3: many small batches in flight. Overlapping, unaligned
    // writes, so later batches rewrite stripes earlier ones still hold.
    let mut w = c.cache(ino, 3).await;
    w.write(size as u64 - 1, &[0]).await.unwrap(); // full size from the start
    for i in 0..60u64 {
        let off = (i as usize * 37_337) % (size - 50_000);
        let d = pattern(1 + (i as usize * 7919) % 50_000, i);
        w.write(off as u64, &d).await.unwrap();
        image[off..off + d.len()].copy_from_slice(&d);
        if i % 7 == 0 {
            // Reads see in-flight batches.
            assert_eq!(w.read(0, size as u64).await.unwrap(), image, "write {i}");
        }
    }
    w.flush().await.unwrap();
    let flushed = image.clone();
    assert_eq!(c.cache(ino, 3).await.read(0, size as u64).await.unwrap(), flushed, "fresh reader after flush");

    // A node dies: with all 6 shards required, every write-back now fails.
    c.servers[0].abort();
    while !c.servers[0].is_finished() {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    for i in 60..90u64 {
        let off = (i as usize * 37_337) % (size - 50_000);
        let d = pattern(1 + (i as usize * 7919) % 50_000, i);
        // A write may report the failed write-back, but its data is kept.
        let _ = w.write(off as u64, &d).await;
        image[off..off + d.len()].copy_from_slice(&d);
    }
    assert!(w.flush().await.is_err(), "write-back can't succeed with a node down");
    assert_eq!(w.read(0, size as u64).await.unwrap(), image, "failed write-back loses nothing");
    // Nothing after the flush was committed: a fresh reader sees the
    // flushed state exactly (no batch committed out of order or half).
    assert_eq!(c.cache(ino, 3).await.read(0, size as u64).await.unwrap(), flushed);
}

/// Session-style partial writes: the stripes a write patches are prefetched
/// concurrently (shared access) before the write itself, while write-back
/// batches are in flight and stripes get rewritten. Prefetched copies must
/// never be stale: every read and a fresh reader see exactly what was written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prefetched_read_modify_write_stays_exact() {
    let c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "g", 0o644).await.unwrap().inode.unwrap().ino;
    let size = 32 * STRIPE;
    let mut image = pattern(size, 99);
    {
        let mut w = c.cache(ino, 4).await;
        w.write(0, &image).await.unwrap();
        w.destage().await.unwrap(); // every stripe stored: partial writes need RMW
    }
    let mut w = c.cache(ino, 4).await;
    for round in 0..6u64 {
        // Several small unaligned writes: prefetch them all at once, as
        // concurrent requests would, then apply them in order.
        let writes: Vec<(usize, Vec<u8>)> = (0..12u64)
            .map(|i| {
                let k = round * 12 + i;
                let off = ((k as usize).wrapping_mul(104_729) + 4_093) % (size - 9_000);
                (off, pattern(1 + (k as usize * 613) % 9_000, k + 7))
            })
            .collect();
        futures::future::join_all(writes.iter().map(|(off, d)| w.prefetch_for_write(*off as u64, d.len() as u64))).await;
        for (off, d) in &writes {
            w.write(*off as u64, d).await.unwrap();
            image[*off..off + d.len()].copy_from_slice(d);
        }
        // A prefetch of stripes now dirty or in flight must not resurrect old data.
        w.prefetch_for_write(0, size as u64).await;
        assert_eq!(w.read(0, size as u64).await.unwrap(), image, "round {round}");
        if round % 2 == 1 {
            w.flush().await.unwrap();
        }
    }
    w.destage().await.unwrap();
    assert_eq!(c.cache(ino, 4).await.read(0, size as u64).await.unwrap(), image, "fresh reader");
}
