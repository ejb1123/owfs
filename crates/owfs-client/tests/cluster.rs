//! End-to-end tests: real chunk servers on localhost, real HTTP, raw block
//! devices (image files with direct I/O). Nodes are "killed" by aborting their server task, so
//! connections are refused just like a crashed machine.

use owfs_chunkserver::store::ChunkStore;
use owfs_client::{Client, ClientError, Node, WriteQuorum};
use owfs_core::layout::StripeLayout;
use owfs_core::NodeId;
use owfs_meta::fs::{StripeLoc, NO_NODE};
use tempfile::TempDir;
use tokio::task::JoinHandle;

struct TestNode {
    url: String,
    handle: JoinHandle<()>,
    _dir: TempDir,
}

struct TestCluster {
    nodes: Vec<TestNode>,
}

impl TestCluster {
    async fn start(n: usize) -> Self {
        let mut nodes = Vec::new();
        for _ in 0..n {
            // These tests want write failures promptly, not after the default
        // 60 s of riding out unavailable nodes.
        owfs_client::set_write_patience(std::time::Duration::from_secs(1));
        let dir = tempfile::tempdir().unwrap();
            // Each node owns a raw "device" (an image file, opened with direct I/O).
            let store = ChunkStore::create_image(dir.path().join("dev.img"), 8 << 20, 4096).await.unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let handle = tokio::spawn(async move {
                owfs_chunkserver::serve(listener, store, None).await.unwrap();
            });
            nodes.push(TestNode { url, handle, _dir: dir });
        }
        Self { nodes }
    }

    fn client(&self, layout: StripeLayout) -> Client {
        let nodes = self
            .nodes
            .iter()
            .enumerate()
            .map(|(i, n)| Node { id: NodeId(i as u32), url: n.url.clone() })
            .collect();
        // No idle connection pooling, so a killed node really is unreachable
        // (no reused keep-alive connection to an already-accepted socket).
        let http = reqwest::Client::builder().pool_max_idle_per_host(0).build().unwrap();
        Client::new(nodes, layout).unwrap().with_http(http)
    }

    async fn kill(&mut self, i: usize) {
        let n = &mut self.nodes[i];
        n.handle.abort();
        let _ = (&mut n.handle).await; // wait until the listener is dropped
    }
}

fn sample(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i.wrapping_mul(2654435761) >> 13) as u8).collect()
}

#[tokio::test]
async fn write_then_read_multi_stripe() {
    let cluster = TestCluster::start(8).await;
    let client = cluster.client(StripeLayout::new(4, 2, 4096).unwrap());
    // 2.5 stripes' worth, so the last stripe is partial.
    let data = sample(client.layout().stripe_bytes() * 5 / 2);
    let map = locs(1, client.write(1, &data).await.unwrap());
    assert_eq!(map.len(), 3);
    assert_eq!(client.read(1, &map, data.len()).await.unwrap(), data);
}

#[tokio::test]
async fn reads_survive_parity_count_failures() {
    let mut cluster = TestCluster::start(8).await;
    let client = cluster.client(StripeLayout::new(4, 2, 4096).unwrap());
    let data = sample(200_000); // ~13 stripes, spread over all 8 nodes
    let map = locs(7, client.write(7, &data).await.unwrap());

    cluster.kill(0).await;
    cluster.kill(5).await;
    assert_eq!(client.read(7, &map, data.len()).await.unwrap(), data, "2 of 8 nodes down");

    cluster.kill(3).await;
    let err = client.read(7, &map, data.len()).await.unwrap_err();
    assert!(matches!(err, ClientError::Unreadable { .. }), "3 down should lose some stripe: {err}");
}

#[tokio::test]
async fn write_quorum_policies() {
    // Exactly 6 nodes for a 4+2 layout: every stripe hits every node, so one
    // dead node touches every stripe.
    let mut cluster = TestCluster::start(6).await;
    cluster.kill(2).await;
    let layout = StripeLayout::new(4, 2, 4096).unwrap();
    let data = sample(50_000);

    let strict = cluster.client(layout);
    let err = strict.write(1, &data).await.unwrap_err();
    assert!(matches!(err, ClientError::WriteQuorum { acked: 5, needed: 6, .. }), "{err}");

    let relaxed = cluster.client(layout).with_quorum(WriteQuorum::DataPlus(1)).unwrap();
    let writes = relaxed.write(2, &data).await.unwrap();
    assert!(writes.iter().all(|w| w.nodes.iter().filter(|&&n| n == NO_NODE).count() == 1), "one shard pending repair");
    assert_eq!(relaxed.read(2, &locs(2, writes), data.len()).await.unwrap(), data);
}

#[tokio::test]
async fn writes_route_around_dead_nodes() {
    // 8 nodes, one dead: a strict write still gets full 4+2 protection by
    // placing that shard on a fallback node, and records where it went.
    let mut cluster = TestCluster::start(8).await;
    cluster.kill(3).await;
    let client = cluster.client(StripeLayout::new(4, 2, 4096).unwrap());
    let data = sample(300_000);
    let writes = client.write(5, &data).await.unwrap();
    for w in &writes {
        assert!(!w.nodes.contains(&3) && !w.nodes.contains(&NO_NODE), "stripe {} placed on {:?}", w.stripe, w.nodes);
    }
    let map = locs(5, writes);
    // Fully protected: survives two *more* failures.
    cluster.kill(0).await;
    cluster.kill(6).await;
    assert_eq!(client.read(5, &map, data.len()).await.unwrap(), data);
}

fn locs(ino: u64, writes: Vec<owfs_meta::fs::StripeWrite>) -> Vec<(u64, StripeLoc)> {
    writes.into_iter().map(|w| (w.stripe, StripeLoc { ino, version: w.version, nodes: w.nodes, tier: None, crcs: vec![] })).collect()
}

#[tokio::test]
async fn failed_overwrite_leaves_previous_version_intact() {
    // The bug versioning fixes: an overwrite that reaches only some nodes
    // used to leave a mix of old and new shards that decoded to garbage.
    let mut cluster = TestCluster::start(6).await;
    let client = cluster.client(StripeLayout::new(4, 2, 4096).unwrap());
    let sb = client.layout().stripe_bytes();
    let old = sample(sb);
    let v1 = owfs_client::new_version();
    let n1 = client.write_stripe(9, 0, v1, &old).await.unwrap();
    let loc1 = StripeLoc { ino: 9, version: v1, nodes: n1.clone(), tier: None, crcs: vec![] };

    cluster.kill(4).await; // the overwrite will reach 5 of 6 nodes
    let v2 = owfs_client::new_version();
    let new: Vec<u8> = old.iter().map(|b| !b).collect();
    assert!(client.write_stripe(9, 0, v2, &new).await.is_err(), "strict quorum refuses");

    // Not committed, so readers still use v1, and v1 is untouched.
    assert_eq!(client.read_stripe(9, 0, &loc1, sb).await.unwrap(), old);
    // The partial v2 was cleaned up rather than left half-written.
    assert!(client.read_stripe(9, 0, &StripeLoc { ino: 9, version: v2, nodes: n1, tier: None, crcs: vec![] }, sb).await.is_err());
    // Version 0 is a hole.
    assert_eq!(client.read_stripe(9, 1, &StripeLoc { ino: 9, version: 0, nodes: vec![], tier: None, crcs: vec![] }, sb).await.unwrap(), vec![0; sb]);
}
