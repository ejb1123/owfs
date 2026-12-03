//! Small reads fetch only the 4 KiB blocks they need (range reads against v3
//! chunk stores), with correct bytes at shard, stripe and file-size edges, and
//! fall back to whole-stripe reads (with reconstruction) when a node is down.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_meta::fs::{Layout, ROOT};
use owfs_meta::MetaService;
use std::sync::Arc;
use tokio::task::JoinHandle;

const CS: usize = 64 * 1024;
const STRIPE: usize = 4 * CS;

struct Cluster {
    _dir: tempfile::TempDir,
    meta_url: String,
    servers: Vec<JoinHandle<()>>,
}

impl Cluster {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut urls, mut servers) = (Vec::new(), Vec::new());
        for i in 0..6 {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, CS).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", l.local_addr().unwrap()));
            servers.push(tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }));
        }
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default())
            .unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_url = format!("http://{}", l.local_addr().unwrap());
        let router = owfs_meta::router(Arc::new(svc));
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        Self { _dir: dir, meta_url, servers }
    }

    /// A fresh cache (cold, own byte counter) on `ino`.
    async fn cache(&self, ino: u64) -> StripeCache {
        let meta = MetaClient::new(&self.meta_url).unwrap();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        StripeCache::open(meta, dc, ino, true, 64).await.unwrap()
    }
}

fn sample(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i.wrapping_mul(2654435761) >> 11) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_reads_fetch_only_their_blocks() {
    let mut c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "f", 0o644).await.unwrap().inode.unwrap().ino;
    let data = sample(8 * STRIPE + 12_345);
    {
        let mut w = c.cache(ino).await;
        w.write(0, &data).await.unwrap();
        w.flush().await.unwrap();
    }

    // (offset, length): aligned, unaligned, across a shard edge, across a
    // stripe edge, the very end of the file.
    let mut cases = vec![(0usize, 4096usize), (5 * 4096 + 100, 4096), (CS - 2048, 4096), (STRIPE - 2048, 4096)];
    cases.push((data.len() - 3000, 3000));
    for k in 0..40usize {
        cases.push(((k * 7919 * 4096 + k * 13) % (data.len() - 8192), 1 + (k * 977) % 8192));
    }
    let r = c.cache(ino).await;
    let before = r.data_client_bytes();
    for &(off, len) in &cases {
        assert_eq!(r.read(off as u64, len as u64).await.unwrap(), &data[off..off + len], "{off}+{len}");
    }
    let fetched = r.data_client_bytes() - before;
    let whole = cases.len() as u64 * STRIPE as u64;
    let asked: usize = cases.iter().map(|c| c.1).sum();
    eprintln!("{} reads, {asked} bytes asked: fetched {fetched} bytes (whole stripes would be {whole})", cases.len());
    assert!(
        fetched * 20 < whole,
        "range reads should fetch a small fraction of whole stripes: {fetched} vs {whole}"
    );

    // Shrink: bytes past the new size read as zeros, even though the old
    // data is still in the last stripe's shards.
    {
        let mut w = c.cache(ino).await;
        w.truncate(data.len() as u64 - 10_000).await.unwrap();
        w.flush().await.unwrap();
        w.truncate(data.len() as u64).await.unwrap();
        w.flush().await.unwrap();
    }
    let r = c.cache(ino).await;
    let tail = r.read(data.len() as u64 - 12_000, 12_000).await.unwrap();
    assert_eq!(&tail[..2000], &data[data.len() - 12_000..data.len() - 10_000]);
    assert!(tail[2000..].iter().all(|&b| b == 0), "shrunk-away bytes must read as zero");

    // A node down: small reads still return the right bytes (whole-stripe
    // path with reconstruction where a needed shard is gone).
    c.servers[2].abort();
    let _ = (&mut c.servers[2]).await;
    let r = c.cache(ino).await;
    for &(off, len) in cases.iter().take(20) {
        let end = (off + len).min(data.len() - 12_000);
        if off < end {
            assert_eq!(r.read(off as u64, (end - off) as u64).await.unwrap(), &data[off..end], "degraded {off}");
        }
    }
}
