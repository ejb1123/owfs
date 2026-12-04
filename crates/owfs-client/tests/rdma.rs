//! The client over RDMA: real chunk stores served with `serve_with_rdma` on
//! an RDMA device's address (Soft-RoCE: `sudo scripts/rdma-rxe-setup.sh`,
//! or OWFS_RDMA_TEST_IP). Skipped (passes) without one.

use owfs_chunkserver::store::ChunkStore;
use owfs_client::{Client, Node};
use owfs_core::layout::StripeLayout;
use owfs_core::NodeId;
use owfs_meta::fs::StripeLoc;
use owfs_wire::rdma::{RdmaConfig, Server};
use owfs_wire::Transport;
use std::net::{IpAddr, SocketAddr};

fn test_ip() -> Option<IpAddr> {
    if let Ok(ip) = std::env::var("OWFS_RDMA_TEST_IP") {
        return ip.parse().ok();
    }
    if owfs_wire::rdma::device_count() == 0 {
        return None;
    }
    // The Soft-RoCE address scripts/rdma-rxe-setup.sh configures.
    let out = std::process::Command::new("ip").args(["-4", "-o", "addr", "show", "dev", "owfsrxe0"]).output().ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    text.split_whitespace().skip_while(|w| *w != "inet").nth(1)?.split('/').next()?.parse().ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripes_over_rdma() {
    let Some(ip) = test_ip() else {
        eprintln!("skipped: no RDMA test address");
        return;
    };
    // Registered memory counts against `ulimit -l` (often 8 MiB): small pools.
    std::env::set_var("OWFS_RDMA_POOL_KB", "256");
    std::env::set_var("OWFS_RDMA_CONNS", "1");
    let cfg = RdmaConfig { pool_bytes: 256 << 10, server_pool_bytes: 1 << 20, srq_depth: 256, recv_depth: 32, conns: 1, ..RdmaConfig::default() };
    let mut nodes = Vec::new();
    let mut dirs = Vec::new();
    for i in 0..6 {
        let dir = tempfile::tempdir().unwrap();
        let store = ChunkStore::create_image(dir.path().join("dev.img"), 8 << 20, 4096).await.unwrap();
        let listener = tokio::net::TcpListener::bind((ip, 0)).await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let rdma = Server::bind(SocketAddr::new(ip, 0), cfg.clone()).unwrap();
        tokio::spawn(async move { owfs_chunkserver::serve_with_rdma(listener, store, None, Some(rdma)).await.unwrap() });
        nodes.push(Node { id: NodeId(i), url });
        dirs.push(dir);
    }
    let client = Client::new(nodes, StripeLayout::new(4, 2, 4096).unwrap()).unwrap();
    for i in 0..6 {
        assert_eq!(client.shard_transport(i).await, Some(Transport::Rdma), "node {i}");
    }
    let data: Vec<u8> = (0..200_000usize).map(|i| (i.wrapping_mul(2654435761) >> 13) as u8).collect();
    let writes = client.write(1, &data).await.unwrap();
    let map: Vec<(u64, StripeLoc)> =
        writes.iter().map(|w| (w.stripe, StripeLoc { ino: 1, version: w.version, nodes: w.nodes.clone(), tier: None, crcs: vec![] })).collect();
    assert_eq!(client.read(1, &map, data.len()).await.unwrap(), data);
    // GET_RANGE of one shard: verified 4 KiB blocks over RDMA.
    let (stripe, loc) = &map[0];
    let chunk = owfs_core::ChunkId { stripe: owfs_core::StripeId { inode: 1, stripe: *stripe }, version: loc.version, index: 0 };
    let block = client.get_shard_range(loc.nodes[0], &chunk, 0, 1).await.unwrap();
    assert_eq!(&*block, &client.get_shard(loc.nodes[0], &chunk).await.unwrap()[..4096]);
    assert_eq!(&block[..], &data[..4096], "shard 0 of stripe 0 holds the first data bytes");
}
