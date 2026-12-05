//! Stripe writes don't wait out a silent node (W4): once k + 1 shards are
//! durable the rest get a short grace, a straggler is recorded where it is
//! going and left to finish in the background, and its node is placed last
//! for a while so later writes go around it.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::meta::{data_client, MetaClient};
use owfs_core::StripeId;
use owfs_meta::fs::{Layout, StripeLoc};
use owfs_meta::MetaService;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

const CS: usize = 16 * 1024;

/// Copy one direction until EOF; once `silent`, hold the connection open
/// and forward nothing more.
async fn pipe(mut r: OwnedReadHalf, mut w: OwnedWriteHalf, silent: Arc<AtomicBool>) {
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = match r.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        if silent.load(Ordering::Acquire) {
            std::future::pending::<()>().await;
        }
        if w.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}

/// A TCP proxy in front of a chunk server that can go silent: a hung host,
/// not a dead one (no reset, so requests wait for their timeout).
async fn proxy(upstream: std::net::SocketAddr, silent: Arc<AtomicBool>) -> std::net::SocketAddr {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((a, _)) = l.accept().await else { return };
            let silent = silent.clone();
            tokio::spawn(async move {
                let Ok(b) = tokio::net::TcpStream::connect(upstream).await else { return };
                let (ar, aw) = a.into_split();
                let (br, bw) = b.into_split();
                tokio::spawn(pipe(ar, bw, silent.clone()));
                tokio::spawn(pipe(br, aw, silent));
            });
        }
    });
    addr
}

/// 7 chunk servers (4+2), the last behind a proxy that can go silent.
/// Returns the metadata URL, the silent switch and the proxied node's id.
async fn cluster(dir: &tempfile::TempDir) -> (String, Arc<AtomicBool>, String) {
    let silent = Arc::new(AtomicBool::new(false));
    let mut urls = Vec::new();
    for i in 0..7 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, CS).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut addr = l.local_addr().unwrap();
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
        if i == 6 {
            addr = proxy(addr, silent.clone()).await;
        }
        urls.push(format!("http://{addr}"));
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 16 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let meta_url = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, owfs_meta::router(Arc::new(svc))).await.unwrap() });
    (meta_url, silent, urls[6].clone())
}

fn data(stripe: u64) -> Vec<u8> {
    (0..4 * CS).map(|i| (i as u64).wrapping_mul(31).wrapping_add(stripe * 7) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripe_write_does_not_wait_out_a_silent_node() {
    let dir = tempfile::tempdir().unwrap();
    let (meta_url, silent, slow_url) = cluster(&dir).await;
    let meta = MetaClient::new(&meta_url).unwrap();
    let cfg = meta.config().await.unwrap();
    let slow = cfg.nodes.iter().find(|n| n.url == slow_url).expect("proxied node registered").id;
    let dc = data_client(&cfg).unwrap();
    let ino = 77;
    // Stripes whose first six candidates include the proxied node, i.e.
    // stripes that put a shard on it.
    let on_slow = |dc: &owfs_client::Client| -> Vec<u64> {
        (0..400u64).filter(|&s| dc.candidates(StripeId { inode: ino, stripe: s })[..6].contains(&slow)).collect()
    };
    let targets = on_slow(&dc);
    assert!(targets.len() > 20, "rendezvous puts the node in most stripes");

    // Healthy: connections to every node are up.
    for &s in &targets[..3] {
        dc.write_stripe(ino, s, 1, &data(s)).await.unwrap();
    }

    silent.store(true, Ordering::Release);
    let s = targets[3];
    let t = Instant::now();
    let (placement, crcs) = dc.write_stripe_crc(ino, s, 1, &data(s)).await.unwrap();
    let took = t.elapsed();
    assert!(took < Duration::from_secs(2), "stripe write waited {took:?} for a silent node (put timeout is 10 s)");
    assert!(placement.contains(&slow), "the straggler is recorded where it is going: {placement:?}");

    // Readable from the k + 1 that landed, without waiting for the silent one.
    let loc = StripeLoc { ino, version: 1, nodes: placement, tier: None, crcs };
    let t = Instant::now();
    assert!(dc.read_stripe(ino, s, &loc, 4 * CS).await.unwrap() == data(s), "stripe reads back");
    assert!(t.elapsed() < Duration::from_secs(2), "read waited for the silent node");

    // Still out after 500 ms: placed last, so new stripes go around it.
    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(on_slow(&dc).is_empty(), "a straggling node is placed after the six others");
    let t = Instant::now();
    for &s in &targets[4..10] {
        let p = dc.write_stripe(ino, s, 1, &data(s)).await.unwrap();
        assert!(!p.contains(&slow), "stripe {s} placed on the slow node: {p:?}");
    }
    assert!(t.elapsed() < Duration::from_secs(2), "later writes were slowed by the silent node: {:?}", t.elapsed());
}

/// Healthy nodes get every shard: a put that misses the grace (a loaded
/// machine) still lands in the background and the stripe ends up whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn healthy_stripe_writes_land_every_shard() {
    let dir = tempfile::tempdir().unwrap();
    let (meta_url, _silent, _) = cluster(&dir).await;
    let meta = MetaClient::new(&meta_url).unwrap();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let ino = 78;
    for s in 0..30u64 {
        let placement = dc.write_stripe(ino, s, 1, &data(s)).await.unwrap();
        assert!(placement.iter().all(|&n| n != owfs_meta::fs::NO_NODE), "{placement:?}");
        // Every shard is there: whole-shard reads of each succeed.
        for (i, &node) in placement.iter().enumerate() {
            let c = owfs_core::ChunkId { stripe: StripeId { inode: ino, stripe: s }, version: 1, index: i as u8 };
            let deadline = Instant::now() + Duration::from_secs(5);
            while dc.get_shard(node, &c).await.is_none() {
                assert!(Instant::now() < deadline, "stripe {s} shard {i} never landed on node {node}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}
