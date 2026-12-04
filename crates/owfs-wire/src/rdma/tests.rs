//! RDMA transport tests: same matrix as TCP. They need an active RDMA
//! device with an IPv4 address: Soft-RoCE (`sudo scripts/rdma-rxe-setup.sh`)
//! or a real NIC (`OWFS_RDMA_TEST_IP=172.16.1.12`). Without one they print
//! "skipped" and pass, so `cargo test` works anywhere.
//!
//! Pools are small (registered memory counts against `ulimit -l`, often
//! 8 MiB) and the tests run one at a time.

use super::{ClientConn, RdmaConfig, Server};
use crate::{serve_conn_advertising, Backend, RdmaEndpoint, RdmaPolicy, Status, Transport, WireClient, RANGE_BLOCK};
use owfs_core::{ChunkId, StripeId};
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// IPv4 address of an active RDMA device (rxe preferred), if any.
fn test_ip() -> Option<IpAddr> {
    if let Ok(ip) = std::env::var("OWFS_RDMA_TEST_IP") {
        return ip.parse().ok();
    }
    let mut devs: Vec<String> = std::fs::read_dir("/sys/class/infiniband").ok()?.flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect();
    devs.sort_by_key(|d| !d.starts_with("rxe"));
    for d in devs {
        let port = format!("/sys/class/infiniband/{d}/ports/1");
        if !std::fs::read_to_string(format!("{port}/state")).unwrap_or_default().contains("ACTIVE") {
            continue;
        }
        let Ok(ndev) = std::fs::read_to_string(format!("{port}/gid_attrs/ndevs/0")) else { continue };
        let out = std::process::Command::new("ip").args(["-4", "-o", "addr", "show", "dev", ndev.trim()]).output().ok()?;
        let text = String::from_utf8_lossy(&out.stdout);
        if let Some(ip) = text.split_whitespace().skip_while(|w| *w != "inet").nth(1).and_then(|a| a.split('/').next()?.parse().ok()) {
            return Some(ip);
        }
    }
    None
}

/// One RDMA test at a time (locked-memory budget).
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn small() -> RdmaConfig {
    RdmaConfig { pool_bytes: 512 << 10, server_pool_bytes: 1 << 20, srq_depth: 512, recv_depth: 32, conns: 1, ..RdmaConfig::default() }
}

type Key = (u64, u64, u64, u8);

#[derive(Clone, Default)]
struct Mem(Arc<Mutex<HashMap<Key, Vec<u8>>>>);

fn key(c: &ChunkId) -> Key {
    (c.stripe.inode, c.stripe.stripe, c.version, c.index)
}

impl Backend for Mem {
    async fn put(&self, id: ChunkId, data: Vec<u8>) -> Status {
        self.0.lock().unwrap().insert(key(&id), data);
        Status::Ok
    }
    async fn get(&self, id: ChunkId) -> Result<Vec<u8>, Status> {
        if id.index.is_multiple_of(3) {
            tokio::time::sleep(Duration::from_millis(5)).await; // out-of-order replies
        }
        self.0.lock().unwrap().get(&key(&id)).cloned().ok_or(Status::NotFound)
    }
    async fn delete(&self, id: ChunkId) -> Status {
        match self.0.lock().unwrap().remove(&key(&id)) {
            Some(_) => Status::Ok,
            None => Status::NotFound,
        }
    }
}

fn cid(i: u64) -> ChunkId {
    ChunkId { stripe: StripeId { inode: 7, stripe: i }, version: 3, index: (i % 6) as u8 }
}

/// A chunk server (TCP + RDMA, one backend) on `ip`. Dropping the handle
/// stops both listeners and every connection.
struct TestServer {
    tcp: String,
    rdma: SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

async fn start(ip: IpAddr, token: Option<&str>, mem: Mem, tcp_port: u16, rdma_port: u16, max_payload: usize) -> TestServer {
    let l = tokio::net::TcpListener::bind((ip, tcp_port)).await.unwrap();
    let tcp = l.local_addr().unwrap().to_string();
    let rs = Server::bind(SocketAddr::new(ip, rdma_port), small()).unwrap();
    let rdma = rs.local_addr();
    let ep = RdmaEndpoint { host: String::new(), port: rdma.port() };
    let token = token.map(|t| Arc::new(t.to_string()));
    let task = tokio::spawn(async move {
        let mut conns = tokio::task::JoinSet::new();
        let rdma_serve = rs.serve(mem.clone(), token.clone(), max_payload);
        tokio::pin!(rdma_serve);
        loop {
            tokio::select! {
                r = &mut rdma_serve => panic!("rdma server stopped: {r:?}"),
                a = l.accept() => {
                    let (s, _) = a.unwrap();
                    conns.spawn(serve_conn_advertising(s, mem.clone(), token.clone(), max_payload, Some(ep.clone())));
                }
            }
        }
    });
    TestServer { tcp, rdma, task }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn client(addr: &str, token: Option<&str>, policy: RdmaPolicy) -> WireClient {
    WireClient::new(addr.to_string(), token.map(String::from)).with_rdma(policy, Some(small()))
}

macro_rules! rdma_test {
    () => {{
        let Some(ip) = test_ip() else {
            eprintln!("skipped: no active RDMA device (sudo scripts/rdma-rxe-setup.sh)");
            return;
        };
        let guard = SERIAL.lock().await;
        (ip, guard)
    }};
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn put_get_range_delete_out_of_order() {
    let (ip, _g) = rdma_test!();
    let srv = start(ip, None, Mem::default(), 0, 0, 1 << 20).await;
    let c = Arc::new(client(&srv.tcp, None, RdmaPolicy::Require));
    assert_eq!(c.transport().await.unwrap(), Transport::Rdma);
    let mut set = tokio::task::JoinSet::new();
    for i in 0..400u64 {
        let c = c.clone();
        set.spawn(async move {
            let len = 1 + (i as usize * 997) % (64 << 10);
            let data: Vec<u8> = (0..len).map(|j| (i as u8).wrapping_add(j as u8)).collect();
            assert_eq!(c.put(&cid(i), data.clone()).await.unwrap(), Status::Ok);
            assert_eq!(c.get(&cid(i)).await.unwrap().unwrap(), data, "chunk {i}");
        });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
    // GET_RANGE: verified blocks, short last block, out of range, missing.
    let data: Vec<u8> = (0..(3 * RANGE_BLOCK + 10)).map(|i| (i * 7) as u8).collect();
    assert_eq!(c.put(&cid(1000), data.clone()).await.unwrap(), Status::Ok);
    assert_eq!(&*c.get_range(&cid(1000), 1, 2).await.unwrap().unwrap(), &data[RANGE_BLOCK..3 * RANGE_BLOCK]);
    assert_eq!(&*c.get_range(&cid(1000), 3, 1).await.unwrap().unwrap(), &data[3 * RANGE_BLOCK..]);
    assert_eq!(c.get_range(&cid(1000), 4, 1).await.unwrap(), Err(Status::BadRequest));
    assert_eq!(c.get_range(&cid(9999), 0, 1).await.unwrap(), Err(Status::NotFound));
    // A GET that guessed too small a size retries with the real one.
    assert_eq!(c.get_sized(&cid(1000), Some(RANGE_BLOCK)).await.unwrap().unwrap(), data);
    assert_eq!(c.get(&cid(9999)).await.unwrap(), Err(Status::NotFound));
    assert_eq!(c.delete(&cid(1)).await.unwrap(), Status::Ok);
    assert_eq!(c.get(&cid(1)).await.unwrap(), Err(Status::NotFound));
    assert_eq!(c.transport().await.unwrap(), Transport::Rdma, "still on RDMA");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_is_enforced() {
    let (ip, _g) = rdma_test!();
    let srv = start(ip, Some("secret"), Mem::default(), 0, 0, 1 << 20).await;
    let err = ClientConn::connect(srv.rdma, Some("wrong"), &small()).await.err().expect("must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
    let err = ClientConn::connect(srv.rdma, None, &small()).await.err().expect("must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
    let good = client(&srv.tcp, Some("secret"), RdmaPolicy::Require);
    assert_eq!(good.get(&cid(1)).await.unwrap(), Err(Status::NotFound));
    assert_eq!(good.transport().await.unwrap(), Transport::Rdma);
}

fn fs_cid(fs: u64, i: u64) -> ChunkId {
    ChunkId { stripe: StripeId { inode: (fs << 40) | 7, stripe: i }, version: 3, index: 1 }
}

/// A tenant capability verified on the TCP handshake also admits the RDMA
/// connection (matched by token digest), with the same limits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capabilities_carry_over_to_rdma() {
    let (ip, _g) = rdma_test!();
    crate::limits::test_caps::install();
    let srv = start(ip, Some("secret"), Mem::default(), 0, 0, 1 << 20).await;
    // Never shown on TCP: refused on RDMA.
    let unseen = crate::limits::test_caps::token(9, false, 60);
    let err = ClientConn::connect(srv.rdma, Some(&unseen), &small()).await.err().expect("no TCP handshake yet");
    assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
    let rw = client(&srv.tcp, Some(&crate::limits::test_caps::token(3, false, 60)), RdmaPolicy::Require);
    assert_eq!(rw.put(&fs_cid(3, 1), vec![1u8; 4096]).await.unwrap(), Status::Ok);
    assert_eq!(rw.get(&fs_cid(3, 1)).await.unwrap(), Ok(vec![1u8; 4096]));
    assert_eq!(rw.transport().await.unwrap(), Transport::Rdma);
    assert_eq!(rw.get(&cid(1)).await.unwrap(), Err(Status::Denied), "filesystem 0");
    assert_eq!(rw.delete(&fs_cid(4, 1)).await.unwrap(), Status::Denied, "another filesystem");
    let ro = client(&srv.tcp, Some(&crate::limits::test_caps::token(3, true, 60)), RdmaPolicy::Require);
    assert_eq!(ro.get(&fs_cid(3, 1)).await.unwrap(), Ok(vec![1u8; 4096]));
    assert_eq!(ro.transport().await.unwrap(), Transport::Rdma);
    assert_eq!(ro.put(&fs_cid(3, 2), vec![1u8; 4096]).await.unwrap(), Status::Denied, "read-only");
    assert_eq!(ro.delete(&fs_cid(3, 1)).await.unwrap(), Status::Denied, "read-only");
}

/// At expiry the server closes the RDMA connection; the client comes back
/// over RDMA with a fresh capability from its token source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_capabilities_reconnect_with_fresh_ones() {
    let (ip, _g) = rdma_test!();
    crate::limits::test_caps::install();
    let srv = start(ip, Some("secret"), Mem::default(), 0, 0, 1 << 20).await;
    let issued = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let n = issued.clone();
    let src: crate::TokenSource = Arc::new(move || {
        n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(crate::limits::test_caps::token(3, false, 2))
    });
    let c = WireClient::new(srv.tcp.clone(), None).with_rdma(RdmaPolicy::Require, Some(small())).with_token_source(src);
    assert_eq!(c.put(&fs_cid(3, 1), vec![2u8; 4096]).await.unwrap(), Status::Ok);
    tokio::time::sleep(Duration::from_millis(3000)).await;
    let mut ok = false;
    for _ in 0..30 {
        if let Ok(Ok(d)) = c.get(&fs_cid(3, 1)).await {
            ok = d == vec![2u8; 4096];
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ok, "reads work again after the first capability expired");
    assert_eq!(c.transport().await.unwrap(), Transport::Rdma);
    assert!(issued.load(std::sync::atomic::Ordering::Relaxed) >= 2);
}

/// Under continuous RDMA I/O a short-lived capability rolls over (client
/// retires connections early) without a single failed request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capability_rollover_under_load_fails_nothing() {
    let (ip, _g) = rdma_test!();
    crate::limits::test_caps::install();
    let srv = start(ip, Some("secret"), Mem::default(), 0, 0, 1 << 20).await;
    let issued = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let n = issued.clone();
    let src: crate::TokenSource = Arc::new(move || {
        n.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Some(crate::limits::test_caps::token(3, false, 2))
    });
    let c = WireClient::new(srv.tcp.clone(), None).with_rdma(RdmaPolicy::Require, Some(small())).with_token_source(src);
    let end = std::time::Instant::now() + Duration::from_millis(4500);
    let mut i = 0u64;
    while std::time::Instant::now() < end {
        assert_eq!(c.put(&fs_cid(3, i), vec![i as u8; 4096]).await.unwrap(), Status::Ok, "put {i}");
        assert_eq!(c.get(&fs_cid(3, i)).await.unwrap(), Ok(vec![i as u8; 4096]), "get {i}");
        i += 1;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(c.transport().await.unwrap(), Transport::Rdma);
    assert!(issued.load(std::sync::atomic::Ordering::Relaxed) >= 3, "rolled over at least once");
}

/// A restarted chunk server has no recorded capabilities: the client's
/// reconnect does a TCP handshake first, so RDMA comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capability_clients_reconnect_after_a_server_restart() {
    let (ip, _g) = rdma_test!();
    crate::limits::test_caps::install();
    let mem = Mem::default();
    let srv = start(ip, Some("secret"), mem.clone(), 0, 0, 1 << 20).await;
    let (tcp, rdma) = (srv.tcp.clone(), srv.rdma);
    let c = client(&tcp, Some(&crate::limits::test_caps::token(3, false, 60)), RdmaPolicy::Require);
    assert_eq!(c.put(&fs_cid(3, 1), vec![3u8; 5000]).await.unwrap(), Status::Ok);
    assert_eq!(c.transport().await.unwrap(), Transport::Rdma);
    drop(srv);
    crate::limits::forget_all(); // what the restart does to the digest table
    tokio::time::sleep(Duration::from_millis(100)).await;
    let tcp_port: u16 = tcp.rsplit_once(':').unwrap().1.parse().unwrap();
    let _srv = start(ip, Some("secret"), mem, tcp_port, rdma.port(), 1 << 20).await;
    let mut ok = false;
    for _ in 0..30 {
        if let Ok(Ok(d)) = c.get(&fs_cid(3, 1)).await {
            ok = d == vec![3u8; 5000];
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ok, "client should reconnect to the restarted server");
    assert_eq!(c.transport().await.unwrap(), Transport::Rdma, "over RDMA, not stuck on TCP");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_negotiation() {
    let (ip, _g) = rdma_test!();
    let srv = start(ip, None, Mem::default(), 0, 0, 1 << 20).await;
    let err = ClientConn::connect_versions(srv.rdma, None, &small(), (7, 9)).await.err().expect("no common version");
    assert_eq!(err.kind(), io::ErrorKind::Unsupported, "{err}");
    assert!(err.to_string().contains(&format!("up to v{}", crate::PROTO_MAX)), "{err}");
    let c = ClientConn::connect_versions(srv.rdma, None, &small(), (1, crate::PROTO_MAX + 5)).await.unwrap();
    assert_eq!(c.version(), crate::PROTO_MAX, "highest common version");
    let old = ClientConn::connect_versions(srv.rdma, None, &small(), (1, 1)).await.unwrap();
    assert_eq!(old.version(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_death_and_reconnect() {
    let (ip, _g) = rdma_test!();
    let mem = Mem::default();
    let srv = start(ip, None, mem.clone(), 0, 0, 1 << 20).await;
    let (tcp, rdma) = (srv.tcp.clone(), srv.rdma);
    let c = client(&tcp, None, RdmaPolicy::Require);
    assert_eq!(c.put(&cid(1), vec![1; 5000]).await.unwrap(), Status::Ok);
    drop(srv);
    tokio::time::sleep(Duration::from_millis(100)).await;
    for _ in 0..3 {
        assert!(c.get(&cid(1)).await.is_err(), "requests to a dead server must fail");
    }
    // Same ports again: the client reconnects by itself.
    let tcp_port: u16 = tcp.rsplit_once(':').unwrap().1.parse().unwrap();
    let _srv = start(ip, None, mem, tcp_port, rdma.port(), 1 << 20).await;
    let mut ok = false;
    for _ in 0..20 {
        if let Ok(Ok(d)) = c.get(&cid(1)).await {
            ok = d == vec![1; 5000];
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ok, "client should reconnect over RDMA to the restarted server");
    assert_eq!(c.transport().await.unwrap(), Transport::Rdma);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn falls_back_to_tcp() {
    let (ip, _g) = rdma_test!();
    // A server advertising an RDMA port where nothing listens.
    let l = tokio::net::TcpListener::bind((ip, 0)).await.unwrap();
    let tcp = l.local_addr().unwrap().to_string();
    let mem = Mem::default();
    let m2 = mem.clone();
    let h = tokio::spawn(async move {
        loop {
            let (s, _) = l.accept().await.unwrap();
            let ep = RdmaEndpoint { host: String::new(), port: 1 };
            tokio::spawn(serve_conn_advertising(s, m2.clone(), None, 1 << 22, Some(ep)));
        }
    });
    let c = client(&tcp, None, RdmaPolicy::Auto);
    assert_eq!(c.put(&cid(1), vec![7; 100]).await.unwrap(), Status::Ok);
    assert_eq!(c.transport().await.unwrap(), Transport::Tcp);
    assert!(client(&tcp, None, RdmaPolicy::Require).transport().await.is_err());
    h.abort();

    // RDMA works, but a payload bigger than the pool goes over TCP.
    let srv = start(ip, None, mem, 0, 0, 4 << 20).await;
    let c = client(&srv.tcp, None, RdmaPolicy::Auto);
    let big = vec![3u8; 2 << 20];
    assert_eq!(c.put(&cid(2), big.clone()).await.unwrap(), Status::Ok);
    assert_eq!(c.get(&cid(2)).await.unwrap().unwrap(), big);
    assert_eq!(c.transport().await.unwrap(), Transport::Rdma);
    // OWFS_RDMA=off-style policy: TCP only.
    assert_eq!(client(&srv.tcp, None, RdmaPolicy::Off).transport().await.unwrap(), Transport::Tcp);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_requests_give_their_buffers_back() {
    let (ip, _g) = rdma_test!();
    let srv = start(ip, None, Mem::default(), 0, 0, 1 << 20).await;
    let c = Arc::new(ClientConn::connect(srv.rdma, None, &small()).await.unwrap());
    let full = c.pool_available();
    let data = vec![5u8; 48 << 10];
    let t = Duration::from_secs(5);
    assert_eq!(c.call(crate::Op::Put, &cid(1), &data, &[], 0, t).await.unwrap().0, Status::Ok);
    // Far more requests than the pool holds, each dropped at some point:
    // waiting for pool space, or after sending (the server still writes
    // into the buffer; it's released only when the late reply arrives).
    let mut set = tokio::task::JoinSet::new();
    for i in 0..300u64 {
        let c = c.clone();
        set.spawn(async move {
            let dur = Duration::from_micros(i * 7 % 400);
            let _ = tokio::time::timeout(dur, c.call(crate::Op::Get, &cid(1), &[], &[], 64 << 10, Duration::from_secs(5))).await;
        });
    }
    while set.join_next().await.is_some() {}
    let mut free = 0;
    for _ in 0..50 {
        free = c.pool_available();
        if free == full {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await; // late replies release their slots
    }
    assert_eq!(free, full, "pool leaked");
    let (s, body) = c.call(crate::Op::Get, &cid(1), &[], &[], 64 << 10, t).await.unwrap();
    assert_eq!((s, body), (Status::Ok, data), "connection still works");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn polling_thread_modes() {
    let (ip, _g) = rdma_test!();
    // Server on the default (tokio) completion path, clients on a device
    // polling thread: spinning for a while, then (same thread) always.
    let srv = start(ip, None, Mem::default(), 0, 0, 1 << 20).await;
    for spin in [super::Spin::Adaptive(Duration::from_micros(50)), super::Spin::Always] {
        let cfg = RdmaConfig { spin, ..small() };
        let c = Arc::new(WireClient::new(srv.tcp.clone(), None).with_rdma(RdmaPolicy::Require, Some(cfg)));
        let mut set = tokio::task::JoinSet::new();
        for i in 0..100u64 {
            let c = c.clone();
            set.spawn(async move {
                let data = vec![i as u8; 1000 + i as usize * 300];
                assert_eq!(c.put(&cid(i), data.clone()).await.unwrap(), Status::Ok);
                assert_eq!(c.get(&cid(i)).await.unwrap().unwrap(), data);
                assert_eq!(&*c.get_range(&cid(i), 0, 1).await.unwrap().unwrap(), &data[..data.len().min(RANGE_BLOCK)]);
            });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_connections_share_one_receive_queue_and_pool() {
    let (ip, _g) = rdma_test!();
    let srv = start(ip, None, Mem::default(), 0, 0, 1 << 20).await;
    // Many clients x 1 connection, all receiving through one SRQ of 512
    // buffers (24 x 32 credits would exceed it: flow control by RNR retry).
    // Each QP and CQ pins some memory of its own on real NICs: under a
    // small `ulimit -l` (8 MiB for a normal login) use fewer connections.
    let mut lim: libc::rlimit = unsafe { std::mem::zeroed() };
    unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut lim) };
    let n = if lim.rlim_cur == libc::RLIM_INFINITY || lim.rlim_cur >= 256 << 20 { 24 } else { 8 };
    let mut clients = Vec::new();
    for _ in 0..n {
        let c = Arc::new(client(&srv.tcp, None, RdmaPolicy::Require));
        assert_eq!(c.transport().await.unwrap(), Transport::Rdma);
        clients.push(c);
    }
    let mut set = tokio::task::JoinSet::new();
    for (n, c) in clients.iter().enumerate() {
        for i in 0..40u64 {
            let c = c.clone();
            let k = n as u64 * 1000 + i;
            set.spawn(async move {
                let data = vec![(k % 251) as u8; 3000 + (k as usize % 9000)];
                assert_eq!(c.put(&cid(k), data.clone()).await.unwrap(), Status::Ok);
                assert_eq!(c.get(&cid(k)).await.unwrap().unwrap(), data);
            });
        }
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
    // Connections come and go: the shared queue keeps its buffers.
    drop(clients);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let c = client(&srv.tcp, None, RdmaPolicy::Require);
    for i in 0..600u64 {
        // More requests than the queue has buffers: they must keep coming back.
        assert_eq!(c.put(&cid(90_000 + i % 7), vec![1; 100]).await.unwrap(), Status::Ok);
    }
    let s = super::stats();
    assert!(s.pool_in_use == 0 || s.pool_in_use < s.pool_bytes, "{s:?}");
}
