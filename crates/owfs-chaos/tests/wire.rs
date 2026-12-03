//! The data path against a chunk server that accepts connections but never
//! answers (a SIGSTOPped or hung process: the kernel still completes TCP
//! handshakes into its listen backlog). Requests must fail within the
//! request timeout, so writes route around the node (durability.md 4).

use owfs_chaos::{FaultProxy, Mode};
use owfs_core::{ChunkId, StripeId};
use owfs_wire::WireClient;
use std::time::{Duration, Instant};

// VIOLATED (durability.md 4a): Conn::connect's OWD1 handshake reads have no
// timeout. Enabled once perf's fix lands.
#[tokio::test]
#[ignore = "known bug: wire handshake without timeout (durability.md 4a)"]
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
