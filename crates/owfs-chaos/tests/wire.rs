//! The data path against a chunk server that accepts connections but never
//! answers (a SIGSTOPped or hung process: the kernel still completes TCP
//! handshakes into its listen backlog). Requests must fail within the
//! request timeout, so writes route around the node (durability.md 4).

use owfs_chaos::{FaultProxy, Mode};
use owfs_core::{ChunkId, StripeId};
use owfs_wire::WireClient;
use std::time::{Duration, Instant};

// Was VIOLATED (durability.md 4a); fixed by perf a94d63a.
#[tokio::test]
async fn silent_server_fails_requests_in_time() {
    // A proxy in blackhole mode: accepts, never forwards, never answers.
    let p = FaultProxy::start("127.0.0.1:9".parse().unwrap()).await.unwrap();
    p.set(Mode::Blackhole);
    let c = WireClient::new(p.addr().to_string(), None);
    let id = ChunkId { stripe: StripeId { inode: 1, stripe: 0 }, version: 1, index: 0 };
    let t = Instant::now();
    let r = tokio::time::timeout(Duration::from_secs(30), c.put(&id, vec![0u8; 4096])).await;
    assert!(r.is_ok(), "put to a silent chunk server still pending after 30 s (handshake has no timeout)");
    assert!(r.unwrap().is_err());
    assert!(t.elapsed() < Duration::from_secs(15), "took {:?}", t.elapsed());
}

/// The per-node circuit breaker (perf a94d63a) lets one half-open probe
/// through after its back-off. If that probe's future is dropped mid-flight
/// (a caller's timeout, a hedged read cancelling the slower request, a
/// write that stopped waiting at k+1), the breaker must not stay open: once
/// the node answers again, requests to it must succeed (durability.md 4b).
#[tokio::test]
#[ignore = "known bug: a dropped half-open probe leaves the breaker open for good (durability.md 4b)"]
async fn breaker_recovers_after_a_dropped_probe() {
    let dir = tempfile::tempdir().unwrap();
    let store = owfs_chunkserver::store::ChunkStore::create_image(dir.path().join("cs.img"), 16 << 20, 65536).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cs = l.local_addr().unwrap();
    tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await });
    let p = FaultProxy::start(cs).await.unwrap();
    let c = WireClient::new(p.addr().to_string(), None);
    let id = |v| ChunkId { stripe: StripeId { inode: 1, stripe: 0 }, version: v, index: 0 };
    c.put(&id(1), vec![1u8; 4096]).await.expect("healthy put");

    // Node goes silent: a request times out and opens the breaker.
    p.set(Mode::Blackhole);
    assert!(c.put(&id(2), vec![2u8; 4096]).await.is_err(), "put to a silent node succeeded");
    // Back-off over: the next request is the probe; drop it mid-flight.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(tokio::time::timeout(Duration::from_millis(200), c.put(&id(3), vec![3u8; 4096])).await.is_err(), "probe answered by a silent node");

    // The node answers again.
    p.set(Mode::Up);
    let t = Instant::now();
    let mut last = None;
    while t.elapsed() < Duration::from_secs(15) {
        match c.put(&id(4), vec![4u8; 4096]).await {
            Ok(_) => return,
            Err(e) => last = Some(e.to_string()),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("node answering again, but the client still refuses it after 15 s (breaker stuck half-open after a dropped probe): {last:?}");
}
