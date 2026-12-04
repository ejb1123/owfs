//! AF_XDP over a veth pair between two network namespaces, set up by
//! scripts/test-xdp.sh (owx-a: owxa0 10.234.0.1, owx-b: owxb0 10.234.0.2;
//! a second pair with 4 queues each way: owxa1 10.234.0.5, owxb1 10.234.0.6).
//! Needs root, so `#[ignore]`: run with `sudo scripts/test-xdp.sh`.
//! Each side runs on its own thread, which joins its namespace with setns(2)
//! (that only moves the calling thread).

use super::frame::{self, Path, HEADERS};
use super::prog::{Mode, Program};
use super::{Xsk, XskConfig};
use crate::owx::conn::{Config, Conn};
use crate::owx::proto::Header;
use std::net::{SocketAddrV4, UdpSocket};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Barrier};
use std::time::{Duration, Instant};

const A: (&str, &str, &str) = ("owx-a", "owxa0", "10.234.0.1");
const B: (&str, &str, &str) = ("owx-b", "owxb0", "10.234.0.2");

fn enter(ns: &str) {
    let f = std::fs::File::open(format!("/var/run/netns/{ns}")).unwrap_or_else(|e| panic!("netns {ns}: {e} (run scripts/test-xdp.sh)"));
    assert_eq!(unsafe { libc::setns(f.as_raw_fd(), libc::CLONE_NEWNET) }, 0, "setns {ns}: {}", std::io::Error::last_os_error());
}

fn in_ns<T: Send + 'static>(ns: &'static str, f: impl FnOnce() -> T + Send + 'static) -> std::thread::JoinHandle<T> {
    std::thread::spawn(move || {
        enter(ns);
        f()
    })
}

/// The interface's MAC, seen from the calling thread's namespace.
fn mac(ifname: &str) -> [u8; 6] {
    let s = UdpSocket::bind("0.0.0.0:0").unwrap();
    let mut ifr: libc::ifreq = unsafe { std::mem::zeroed() };
    for (d, c) in ifr.ifr_name.iter_mut().zip(ifname.bytes()) {
        *d = c as libc::c_char;
    }
    assert_eq!(unsafe { libc::ioctl(s.as_raw_fd(), libc::SIOCGIFHWADDR, &mut ifr) }, 0, "SIOCGIFHWADDR {ifname}");
    let d = unsafe { ifr.ifr_ifru.ifru_hwaddr.sa_data };
    [d[0] as u8, d[1] as u8, d[2] as u8, d[3] as u8, d[4] as u8, d[5] as u8]
}

fn sa(ip: &str, port: u16) -> SocketAddrV4 {
    SocketAddrV4::new(ip.parse().unwrap(), port)
}

/// XDP program + socket on this side's veth, owx port `port`.
fn open(side: (&str, &str, &str), port: u16) -> (Program, Xsk) {
    let mut p = Program::attach(side.1, port, Mode::Auto).expect("attach XDP");
    let x = Xsk::open(side.1, 0, &XskConfig::default()).expect("open AF_XDP socket");
    p.add_socket(0, &x).expect("xsks_map");
    eprintln!("{}: XDP {} mode", side.1, if p.native { "native" } else { "generic" });
    (p, x)
}

#[test]
#[ignore = "needs root and scripts/test-xdp.sh's namespaces"]
fn xdp_steers_only_the_owx_port() {
    let (ready_tx, ready_rx) = mpsc::channel();
    let a = in_ns(A.0, move || {
        let (_p, mut x) = open(A, 7700);
        let kernel = UdpSocket::bind(sa(A.2, 7701)).unwrap();
        kernel.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        ready_tx.send(()).unwrap();
        let mut got = None;
        let t = Instant::now();
        while got.is_none() && t.elapsed() < Duration::from_secs(5) {
            x.wait(100);
            x.recv(|f| {
                if let Some((_, src, dst, payload)) = frame::parse(f) {
                    got = Some((src, dst, payload.to_vec()));
                }
            });
        }
        let mut buf = [0u8; 64];
        let n = kernel.recv(&mut buf).expect("other UDP ports still reach the kernel");
        (got, buf[..n].to_vec())
    });
    ready_rx.recv().unwrap();
    in_ns(B.0, || {
        let s = UdpSocket::bind(sa(B.2, 7800)).unwrap();
        s.send_to(b"owx-1", sa(A.2, 7700)).unwrap();
        s.send_to(b"kernel", sa(A.2, 7701)).unwrap();
    })
    .join()
    .unwrap();
    let (got, kernel) = a.join().unwrap();
    assert_eq!(got, Some((sa(B.2, 7800), sa(A.2, 7700), b"owx-1".to_vec())), "owx port goes to the AF_XDP socket");
    assert_eq!(kernel, b"kernel");
}

#[test]
#[ignore = "needs root and scripts/test-xdp.sh's namespaces"]
fn xsk_frames_reach_a_kernel_socket() {
    let (mac_tx, mac_rx) = mpsc::channel();
    let b = in_ns(B.0, move || {
        let s = UdpSocket::bind(sa(B.2, 7702)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        mac_tx.send(mac(B.1)).unwrap();
        let mut buf = [0u8; 2048];
        let (n, from) = s.recv_from(&mut buf).expect("frame from the AF_XDP socket");
        (buf[..n].to_vec(), from)
    });
    let peer_mac = mac_rx.recv().unwrap();
    in_ns(A.0, move || {
        let (_p, mut x) = open(A, 7700);
        let path = Path { src_mac: mac(A.1), dst_mac: peer_mac, src: sa(A.2, 7700), dst: sa(B.2, 7702) };
        let payload = vec![0x5a; 1400];
        assert!(x.send_with(|f| {
            f[HEADERS..HEADERS + payload.len()].copy_from_slice(&payload);
            frame::write_headers(f, &path, payload.len(), 1)
        }));
        x.flush();
        std::thread::sleep(Duration::from_millis(200));
        x.flush();
    })
    .join()
    .unwrap();
    let (got, from) = b.join().unwrap();
    assert_eq!(got, vec![0x5a; 1400]);
    assert_eq!(from.to_string(), "10.234.0.1:7700");
}

/// One side of an owx exchange: send `out`, expect `want` messages, keep
/// answering until both sides are done.
fn run_side(side: (&'static str, &'static str, &'static str), peer: (&str, &str, &str), peer_mac: [u8; 6], out: Vec<Vec<u8>>, want: usize, done: Arc<AtomicUsize>, both_open: Arc<Barrier>) -> (Vec<Vec<u8>>, crate::owx::conn::Stats) {
    let (_p, mut x) = open(side, 7710);
    both_open.wait(); // the peer's socket exists before anything is sent to it
    let path = Path { src_mac: mac(side.1), dst_mac: peer_mac, src: sa(side.2, 7710), dst: sa(peer.2, 7710) };
    let mut conn = Conn::new(Config::default(), 1, 1000, 1000);
    for m in out {
        conn.send(m);
    }
    let start = Instant::now();
    let now = || start.elapsed().as_micros() as u64;
    let mut got = Vec::new();
    let mut counted = false;
    let mut ip_id = 0u16;
    while start.elapsed() < Duration::from_secs(60) {
        x.recv(|f| {
            if let Some((_, _, dst, payload)) = frame::parse(f) {
                if dst.port() == 7710 {
                    if let Ok((h, p)) = Header::decode(payload) {
                        conn.on_frame(&h, p, now());
                    }
                }
            }
        });
        while let Some(m) = conn.recv() {
            got.push(m);
        }
        if conn.next_timeout().is_some_and(|t| t <= now()) {
            conn.on_timeout(now());
        }
        loop {
            let mut sent = false;
            let t = now();
            let queued = x.send_with(|f| match conn.poll_transmit(t, &mut f[HEADERS..]) {
                Some(n) => {
                    sent = true;
                    ip_id = ip_id.wrapping_add(1);
                    frame::write_headers(f, &path, n, ip_id)
                }
                None => 0,
            });
            if !queued || !sent {
                break;
            }
        }
        x.flush();
        if got.len() == want && conn.idle() {
            if !counted {
                done.fetch_add(1, Ordering::SeqCst);
                counted = true;
            }
            if done.load(Ordering::SeqCst) == 2 {
                break;
            }
        }
        if !x.wait(0) {
            std::hint::spin_loop();
        }
    }
    (got, conn.stats().clone())
}

#[test]
#[ignore = "needs root and scripts/test-xdp.sh's namespaces"]
fn owx_messages_both_ways_over_af_xdp() {
    let msgs = |seed: u8, n: usize| -> Vec<Vec<u8>> {
        (0..n).map(|i| (0..(1 + (i * 37_123 + seed as usize * 911) % 300_000)).map(|j| (j as u8).wrapping_mul(seed).wrapping_add(i as u8)).collect()).collect()
    };
    let (to_b, to_a) = (msgs(3, 40), msgs(7, 40));
    let done = Arc::new(AtomicUsize::new(0));
    let (amac_tx, amac_rx) = mpsc::channel();
    let (bmac_tx, bmac_rx) = mpsc::channel();
    let (oa, ob, da, db) = (to_b.clone(), to_a.clone(), done.clone(), done.clone());
    let barrier = Arc::new(Barrier::new(2));
    let (ba, bb) = (barrier.clone(), barrier);
    let a = in_ns(A.0, move || {
        amac_tx.send(mac(A.1)).unwrap();
        let peer = bmac_rx.recv().unwrap();
        run_side(A, B, peer, oa, 40, da, ba)
    });
    let b = in_ns(B.0, move || {
        bmac_tx.send(mac(B.1)).unwrap();
        let peer = amac_rx.recv().unwrap();
        run_side(B, A, peer, ob, 40, db, bb)
    });
    let (got_a, sa_) = a.join().unwrap();
    let (got_b, sb) = b.join().unwrap();
    eprintln!("a: {sa_:?}\nb: {sb:?}");
    assert!(got_b == to_b, "a→b: {} of 40 messages, or contents differ", got_b.len());
    assert!(got_a == to_a, "b→a: {} of 40 messages, or contents differ", got_a.len());
}

// ------------------------------------------------ owx requests (step 3)

use super::client::ClientConn;
use super::endpoint::EndpointConfig;
use super::server::Server;
use crate::{Backend, Op, Status, RANGE_BLOCK};
use owfs_core::{ChunkId, StripeId};
use std::collections::HashMap;
use std::sync::Mutex;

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
            tokio::time::sleep(Duration::from_millis(3)).await; // out-of-order replies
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
    ChunkId { stripe: StripeId { inode: 9, stripe: i }, version: 1, index: (i % 6) as u8 }
}

fn chunk_data(i: u64) -> Vec<u8> {
    let len = 1 + (i as usize * 104_729) % (3 << 19); // up to 1.5 MiB
    (0..len).map(|j| (j as u64 ^ i.wrapping_mul(0x9e37)) as u8).collect()
}

const PORT: u16 = 7720;

/// An owx chunk server in owx-b until `stop` fires (then the endpoint
/// closes: CLOSE to every client).
fn server_b(token: Option<&'static str>, ready: mpsc::Sender<()>, stop: tokio::sync::oneshot::Receiver<()>) -> std::thread::JoinHandle<()> {
    in_ns(B.0, move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let s = Server::bind(EndpointConfig::new(B.1, B.2.parse().unwrap(), PORT), token).expect("owx server");
            eprintln!("server: XDP {} on {}", if s.endpoint.native { "native" } else { "generic" }, s.endpoint.local);
            ready.send(()).unwrap();
            let tok = token.map(|t| Arc::new(t.to_string()));
            tokio::select! {
                r = s.serve(Mem::default(), tok, 8 << 20) => r.unwrap(),
                _ = stop => {}
            }
        });
    })
}

fn client_a<T: Send + 'static>(f: impl std::future::Future<Output = T> + Send + 'static) -> T {
    in_ns(A.0, move || tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(f)).join().unwrap()
}

fn peer() -> SocketAddrV4 {
    sa(B.2, PORT)
}

#[test]
#[ignore = "needs root and scripts/test-xdp.sh's namespaces"]
fn owx_put_get_range_delete_against_a_chunk_server() {
    let (rtx, rrx) = mpsc::channel();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let srv = server_b(Some("s3cret"), rtx, stop_rx);
    rrx.recv().unwrap();
    client_a(async {
        let denied = ClientConn::connect(peer(), Some("wrong"), Duration::from_secs(2)).await.err().expect("wrong token rejected");
        assert_eq!(denied.kind(), std::io::ErrorKind::PermissionDenied, "{denied}");
        let c = Arc::new(ClientConn::connect(peer(), Some("s3cret"), Duration::from_secs(2)).await.expect("connect"));
        assert_eq!(c.version, crate::PROTO_MAX);
        let n = 48u64;
        let mut set = tokio::task::JoinSet::new();
        for i in 0..n {
            let c = c.clone();
            set.spawn(async move { c.request(Op::Put, &cid(i), &chunk_data(i)).await.unwrap().0 });
        }
        while let Some(s) = set.join_next().await {
            assert_eq!(s.unwrap(), Status::Ok);
        }
        for i in 0..n {
            let c = c.clone();
            set.spawn(async move {
                let (s, body) = c.request(Op::Get, &cid(i), &[]).await.unwrap();
                assert_eq!(s, Status::Ok);
                assert!(body == chunk_data(i), "chunk {i}: {} bytes back", body.len());
                Status::Ok
            });
        }
        while set.join_next().await.is_some() {}
        // GET_RANGE: blocks 1..3 of a chunk with at least 3 blocks.
        let i = (0..n).find(|&i| chunk_data(i).len() >= 4 * RANGE_BLOCK).unwrap();
        let mut p = 1u32.to_le_bytes().to_vec();
        p.extend_from_slice(&2u32.to_le_bytes());
        let (s, body) = c.request(Op::GetRange, &cid(i), &p).await.unwrap();
        assert_eq!(s, Status::Ok);
        let rd = crate::parse_range(body).expect("range reply");
        assert!(rd.into_vec() == chunk_data(i)[RANGE_BLOCK..3 * RANGE_BLOCK]);
        assert_eq!(c.request(Op::Delete, &cid(0), &[]).await.unwrap().0, Status::Ok);
        assert_eq!(c.request(Op::Get, &cid(0), &[]).await.unwrap().0, Status::NotFound);
    });
    stop_tx.send(()).unwrap();
    srv.join().unwrap();
}

#[test]
#[ignore = "needs root and scripts/test-xdp.sh's namespaces"]
fn owx_client_sees_the_server_go_away() {
    let (rtx, rrx) = mpsc::channel();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let srv = server_b(None, rtx, stop_rx);
    rrx.recv().unwrap();
    let (conn_tx, conn_rx) = mpsc::channel::<()>();
    let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel::<()>();
    let client = in_ns(A.0, move || {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async move {
            let c = ClientConn::connect(peer(), None, Duration::from_secs(2)).await.expect("connect");
            assert_eq!(c.request(Op::Put, &cid(1), b"x").await.unwrap().0, Status::Ok);
            conn_tx.send(()).unwrap();
            stopped_rx.await.unwrap();
            let t = Instant::now();
            let r = c.request(Op::Get, &cid(1), &[]).await;
            assert!(r.is_err(), "request after the server stopped: {r:?}");
            assert!(!c.alive());
            t.elapsed()
        })
    });
    conn_rx.recv().unwrap();
    stop_tx.send(()).unwrap();
    srv.join().unwrap();
    std::thread::sleep(Duration::from_millis(100)); // the CLOSE arrives
    stopped_tx.send(()).unwrap();
    let took = client.join().unwrap();
    assert!(took < Duration::from_secs(3), "failed after {took:?} (CLOSE, or dead_after at worst)");
}

#[test]
#[ignore = "needs root and scripts/test-xdp.sh's namespaces"]
fn owx_on_a_four_queue_interface() {
    // A veth hands a frame sent on TX queue i to the peer's RX queue i. The
    // client sends each connection on queue (id % 4), so the server sees
    // CONNECTs and DATA on every queue and must answer on the same one.
    // With a socket on queue 0 only, connections on queues 1-3 would fail.
    const PORT4: u16 = 7721;
    let (rtx, rrx) = mpsc::channel();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let srv = in_ns(B.0, move || {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async move {
            let s = Server::bind(EndpointConfig::new("owxb1", "10.234.0.6".parse().unwrap(), PORT4), None).expect("owx server");
            assert_eq!(s.endpoint.queues, 4, "server queues");
            rtx.send(()).unwrap();
            tokio::select! {
                r = s.serve(Mem::default(), None, 8 << 20) => r.unwrap(),
                _ = stop_rx => {}
            }
        });
    });
    rrx.recv().unwrap();
    client_a(async {
        let peer = sa("10.234.0.6", PORT4);
        let mut set = tokio::task::JoinSet::new();
        for k in 0..16u64 {
            set.spawn(async move {
                let c = ClientConn::connect(peer, None, Duration::from_secs(3)).await.expect("connect");
                for i in 0..8u64 {
                    let id = cid(k * 100 + i);
                    let data = chunk_data(k * 7 + i);
                    assert_eq!(c.request(Op::Put, &id, &data).await.unwrap().0, Status::Ok);
                    let (st, body) = c.request(Op::Get, &id, &[]).await.unwrap();
                    assert_eq!(st, Status::Ok);
                    assert!(body == data, "conn {k} chunk {i}");
                }
            });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        let ep = super::client::endpoint("owxa1").unwrap();
        assert_eq!(ep.queues, 4, "client queues");
    });
    stop_tx.send(()).unwrap();
    srv.join().unwrap();
}

/// owx over DPDK (feature `dpdk`), set up by scripts/test-dpdk.sh: one
/// namespace owx-d with a veth pair, owxd0 (the kernel's, 10.234.1.1/24)
/// and owxd1 (no kernel address). A DPDK chunk server owns owxd1 through
/// `net_af_packet0` as 10.234.1.2; a second DPDK port, `net_af_packet1` on
/// owxd0, is a DPDK client at 10.234.1.3. No PCI, no hugepages.
#[cfg(feature = "dpdk")]
mod dpdk {
    use super::*;
    use crate::xdp::dpdk::{eal_init, DpdkConfig};
    use crate::xdp::endpoint::Endpoint;

    const NS: &str = "owx-d";
    const SERVER: &str = "10.234.1.2";
    const PORT: u16 = 7730;

    fn eal() -> Vec<String> {
        ["--no-pci", "--no-huge", "-m", "512", "--vdev=net_af_packet0,iface=owxd1", "--vdev=net_af_packet1,iface=owxd0"].map(String::from).to_vec()
    }

    /// A DPDK chunk server on owxd1, its own thread in owx-d.
    fn server(stop: tokio::sync::oneshot::Receiver<()>) -> std::thread::JoinHandle<()> {
        let (rtx, rrx) = mpsc::channel();
        let h = in_ns(NS, move || {
            eal_init(&eal()).expect("EAL");
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            rt.block_on(async move {
                let cfg = EndpointConfig::new("net_af_packet0", SERVER.parse().unwrap(), PORT);
                let s = Server::bind_dpdk(cfg, &DpdkConfig::new(eal(), "net_af_packet0"), Some("s3cret")).expect("DPDK owx server");
                eprintln!("DPDK server on {} ({} queue)", s.endpoint.local, s.endpoint.queues);
                rtx.send(()).unwrap();
                tokio::select! {
                    r = s.serve(Mem::default(), Some(Arc::new("s3cret".into())), 8 << 20) => r.unwrap(),
                    _ = stop => {}
                }
            });
        });
        rrx.recv().expect("server up");
        h
    }

    async fn exercise(peer: SocketAddrV4) {
        let denied = ClientConn::connect(peer, Some("wrong"), Duration::from_secs(3)).await.err().expect("wrong token rejected");
        assert_eq!(denied.kind(), std::io::ErrorKind::PermissionDenied, "{denied}");
        let c = Arc::new(ClientConn::connect(peer, Some("s3cret"), Duration::from_secs(3)).await.expect("connect"));
        let mut set = tokio::task::JoinSet::new();
        for i in 0..24u64 {
            let c = c.clone();
            set.spawn(async move {
                assert_eq!(c.request(Op::Put, &cid(i), &chunk_data(i)).await.unwrap().0, Status::Ok);
                let (s, body) = c.request(Op::Get, &cid(i), &[]).await.unwrap();
                assert_eq!(s, Status::Ok);
                assert!(body == chunk_data(i), "chunk {i}: {} bytes back", body.len());
                if chunk_data(i).len() >= 3 * RANGE_BLOCK {
                    let mut p = 1u32.to_le_bytes().to_vec();
                    p.extend_from_slice(&2u32.to_le_bytes());
                    let (s, body) = c.request(Op::GetRange, &cid(i), &p).await.unwrap();
                    assert_eq!(s, Status::Ok);
                    let rd = crate::parse_range(body).expect("range reply");
                    assert!(rd.into_vec() == chunk_data(i)[RANGE_BLOCK..3 * RANGE_BLOCK], "chunk {i} range");
                }
                assert_eq!(c.request(Op::Delete, &cid(i), &[]).await.unwrap().0, Status::Ok);
            });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
    }

    #[test]
    #[ignore = "needs root and scripts/test-dpdk.sh's namespace"]
    fn dpdk_server_and_xsk_and_dpdk_clients() {
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let srv = server(stop_rx);
        let peer = sa(SERVER, PORT);
        // 1. An AF_XDP client on owxd0: the kernel ARPs for the DPDK port's
        //    address and the DPDK endpoint answers.
        in_ns(NS, move || tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(exercise(peer)))
            .join()
            .unwrap();
        // 2. A DPDK client (net_af_packet1 on owxd0) resolving the server
        //    itself.
        in_ns(NS, move || {
            let cfg = EndpointConfig::new("net_af_packet1", "10.234.1.3".parse().unwrap(), 0);
            let ep = Endpoint::start_dpdk(cfg, &DpdkConfig::new(eal(), "net_af_packet1"), None).expect("DPDK client endpoint");
            super::super::client::use_endpoint(Arc::new(ep));
            tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap().block_on(exercise(peer))
        })
        .join()
        .unwrap();
        stop_tx.send(()).unwrap();
        srv.join().unwrap();
    }
}
