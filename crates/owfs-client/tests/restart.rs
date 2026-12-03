//! Stripe volumes ride out chunk servers restarting (a rolling upgrade):
//! write-back below the write quorum waits for nodes to come back instead of
//! failing, and nothing is lost. Its own test binary: it relies on the
//! default write patience (60 s), which other test binaries lower.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_meta::fs::{Layout, ROOT};
use owfs_meta::MetaService;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

const CS: usize = 16 * 1024;
const STRIPE: usize = 4 * CS;

struct Cluster {
    dir: tempfile::TempDir,
    meta_url: String,
    servers: Vec<JoinHandle<()>>,
    addrs: Vec<String>,
}

impl Cluster {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut urls, mut servers, mut addrs) = (Vec::new(), Vec::new(), Vec::new());
        for i in 0..6 {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, CS).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", l.local_addr().unwrap()));
            addrs.push(l.local_addr().unwrap().to_string());
            servers.push(tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }));
        }
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 16 << 20).unwrap(), IoOptions::default())
            .unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_url = format!("http://{}", l.local_addr().unwrap());
        let router = owfs_meta::router(Arc::new(svc));
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        Self { dir, meta_url, servers, addrs }
    }

    async fn cache(&self, ino: u64) -> StripeCache {
        let meta = MetaClient::new(&self.meta_url).unwrap();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        StripeCache::open(meta, dc, ino, true, 64).await.unwrap()
    }

    async fn kill(&mut self, i: usize) {
        self.servers[i].abort();
        while !self.servers[i].is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Bring a killed chunk server back on the same address and device.
    async fn restart(&mut self, i: usize) {
        let path = self.dir.path().join(format!("cs{i}.img"));
        let io = IoEngine::start(FileDevice::open_with_wait(&path, Duration::from_secs(5)).unwrap(), IoOptions::default()).unwrap();
        let store = ChunkStore::open(io).await.unwrap();
        let l = tokio::net::TcpListener::bind(&self.addrs[i]).await.unwrap();
        self.servers[i] = tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
}

fn pattern(n: usize, seed: u64) -> Vec<u8> {
    (0..n as u64).map(|i| (i.wrapping_mul(2654435761).wrapping_add(seed * 977) >> 7) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripe_writeback_rides_out_chunk_servers_restarting() {
    let mut c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "f", 0o644).await.unwrap().inode.unwrap().ino;
    let size = 16 * STRIPE;
    let mut image = vec![0u8; size];
    let mut w = c.cache(ino).await;
    let a = pattern(size, 1);
    w.write(0, &a).await.unwrap();
    w.destage().await.unwrap();
    image.copy_from_slice(&a);

    // Two of six down: 4 left, below the k+1 = 5 write quorum.
    c.kill(1).await;
    c.kill(4).await;
    let b = pattern(5 * STRIPE + 1234, 2);
    w.write(3 * STRIPE as u64 + 77, &b).await.unwrap();
    image[3 * STRIPE + 77..3 * STRIPE + 77 + b.len()].copy_from_slice(&b);
    let t = Instant::now();
    let (written, _) = tokio::join!(w.destage(), async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        c.restart(1).await;
        c.restart(4).await;
    });
    written.expect("write-back waits for the nodes to return");
    assert!(t.elapsed() >= Duration::from_secs(3), "it really waited ({:?})", t.elapsed());
    assert_eq!(c.cache(ino).await.read(0, size as u64).await.unwrap(), image, "a fresh reader sees everything");
}
