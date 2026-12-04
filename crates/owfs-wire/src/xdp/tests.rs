//! AF_XDP over a veth pair between two network namespaces, set up by
//! scripts/test-xdp.sh (owx-a: owxa0 10.234.0.1, owx-b: owxb0 10.234.0.2).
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
