//! NLM v4 + NSM + portmapper over TCP against MemFs, with a fake client
//! (its own portmapper, lockd and statd) receiving callbacks.

use owfs_nfs::rpc::{Call, Client, Cred, Reply, Service};
use owfs_nfs::xdr::{Reader, Writer};
use owfs_nfs::{ExportConfig, NfsServer, Options};
use owfs_vfs::MemFs;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const NLM: u32 = 100021;

/// The client host: answers GETPORT with its own port, records GRANTED
/// callbacks and SM_NOTIFYs.
#[derive(Default)]
struct FakeClient {
    port: Mutex<u16>,
    granted: Mutex<Vec<Vec<u8>>>,
    notified: Mutex<Vec<(String, i32)>>,
    refuse_granted: Mutex<bool>,
}

impl Service for FakeClient {
    async fn call(&self, call: Call) -> Reply {
        let mut a = call.args();
        match (call.prog, call.proc_) {
            (100000, 3) => {
                let mut w = Writer::new();
                w.u32(*self.port.lock().unwrap() as u32);
                Reply::Success(w.into_inner())
            }
            (NLM, 5) => {
                let cookie = a.opaque().unwrap().to_vec();
                self.granted.lock().unwrap().push(cookie.clone());
                let mut w = Writer::new();
                w.opaque(&cookie).u32(if *self.refuse_granted.lock().unwrap() { 1 } else { 0 });
                Reply::Success(w.into_inner())
            }
            (100024, 6) => {
                let name = a.string().unwrap().to_string();
                let state = a.i32().unwrap();
                self.notified.lock().unwrap().push((name, state));
                Reply::Success(Vec::new())
            }
            _ => Reply::ProcUnavail,
        }
    }
}

async fn fake_client() -> (Arc<FakeClient>, u16) {
    let fc = Arc::new(FakeClient::default());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    *fc.port.lock().unwrap() = port;
    tokio::spawn(owfs_nfs::rpc::serve(fc.clone(), l));
    (fc, port)
}

async fn server(fs: Arc<MemFs>, state_dir: Option<std::path::PathBuf>, pm: u16) -> SocketAddr {
    let opts = Options { state_dir, client_portmap_port: pm };
    let srv = Arc::new(NfsServer::with_options(fs, vec![ExportConfig::parse("/:no_root_squash").unwrap()], opts).await.unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    srv.set_addr(addr);
    owfs_nfs::nlm::spawn_tasks(&srv);
    tokio::spawn(owfs_nfs::rpc::serve(srv, l));
    addr
}

fn root() -> Cred {
    Cred::Sys { stamp: 0, machine: "c".into(), uid: 0, gid: 0, gids: vec![] }
}

async fn root_fh(c: &mut Client) -> Vec<u8> {
    let mut w = Writer::new();
    w.string("/");
    let b = c.call(100005, 3, 1, &root(), &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    assert_eq!(r.u32().unwrap(), 0);
    r.opaque().unwrap().to_vec()
}

async fn file_fh(c: &mut Client, dir: &[u8], name: &str) -> Vec<u8> {
    let mut w = Writer::new();
    w.opaque(dir).string(name).u32(0);
    w.bool(true).u32(0o644).bool(false).bool(false).bool(false).u32(0).u32(0);
    let b = c.call(100003, 3, 8, &root(), &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    assert_eq!(r.u32().unwrap(), 0);
    assert!(r.bool().unwrap());
    r.opaque().unwrap().to_vec()
}

struct L<'a> {
    host: &'a str,
    fh: &'a [u8],
    oh: &'a [u8],
    svid: i32,
    off: u64,
    len: u64,
}

fn alock(w: &mut Writer, l: &L<'_>) {
    w.string(l.host).opaque(l.fh).opaque(l.oh).i32(l.svid).u64(l.off).u64(l.len);
}

/// LOCK (proc 2) or NM_LOCK (22) → nlm4_stats.
async fn lock(c: &mut Client, proc_: u32, cookie: &[u8], block: bool, excl: bool, l: &L<'_>, reclaim: bool) -> u32 {
    let mut w = Writer::new();
    w.opaque(cookie).bool(block).bool(excl);
    alock(&mut w, l);
    w.bool(reclaim).i32(1);
    let b = c.call(NLM, 4, proc_, &root(), &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    assert_eq!(r.opaque().unwrap(), cookie);
    r.u32().unwrap()
}

async fn unlock(c: &mut Client, l: &L<'_>) -> u32 {
    let mut w = Writer::new();
    w.opaque(b"u");
    alock(&mut w, l);
    let b = c.call(NLM, 4, 4, &root(), &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    r.opaque().unwrap();
    r.u32().unwrap()
}

#[tokio::test]
async fn locks_blocking_and_callbacks() {
    let (fc, pm) = fake_client().await;
    let addr = server(Arc::new(MemFs::new()), None, pm).await;
    let mut a = Client::connect(addr).await.unwrap();
    let mut b = Client::connect(addr).await.unwrap();
    let dir = root_fh(&mut a).await;
    let fh = file_fh(&mut a, &dir, "f").await;
    let la = L { host: "hosta", fh: &fh, oh: b"a", svid: 1, off: 0, len: 100 };
    let lb = L { host: "hostb", fh: &fh, oh: b"b", svid: 2, off: 50, len: 10 };
    assert_eq!(lock(&mut a, 2, b"c1", false, true, &la, false).await, 0);
    // TEST from b reports a's lock.
    let mut w = Writer::new();
    w.opaque(b"t").bool(true);
    alock(&mut w, &lb);
    let r = b.call(NLM, 4, 1, &root(), &w.buf).await.unwrap();
    let mut rd = Reader::new(&r);
    rd.opaque().unwrap();
    assert_eq!(rd.u32().unwrap(), 1); // DENIED
    assert!(rd.bool().unwrap());
    assert_eq!(rd.i32().unwrap(), 1);
    assert_eq!(rd.opaque().unwrap(), b"a");
    assert_eq!((rd.u64().unwrap(), rd.u64().unwrap()), (0, 100));
    // Non-blocking conflicting lock: DENIED; blocking: BLOCKED.
    assert_eq!(lock(&mut b, 2, b"c2", false, true, &lb, false).await, 1);
    assert_eq!(lock(&mut b, 2, b"c3", true, true, &lb, false).await, 3);
    // a unlocks: b's lock is granted and the client is called back.
    assert_eq!(unlock(&mut a, &la).await, 0);
    for _ in 0..50 {
        if !fc.granted.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(*fc.granted.lock().unwrap(), vec![b"c3".to_vec()]);
    // Now a conflicts with b.
    assert_eq!(lock(&mut a, 2, b"c4", false, true, &la, false).await, 1);
    // Shared (read) locks coexist outside b's range.
    let ra = L { host: "hosta", fh: &fh, oh: b"a", svid: 1, off: 200, len: 0 };
    assert_eq!(lock(&mut a, 22, b"c5", false, false, &ra, false).await, 0);
    // FREE_ALL for hostb releases its lock.
    let mut w = Writer::new();
    w.string("hostb").i32(3);
    b.call(NLM, 4, 23, &root(), &w.buf).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(lock(&mut a, 2, b"c6", false, true, &la, false).await, 0);
    // A stale file handle.
    let bad = L { host: "hosta", fh: &[1, 2, 3], oh: b"a", svid: 1, off: 0, len: 1 };
    assert_eq!(lock(&mut a, 2, b"c7", false, true, &bad, false).await, 7);
}

#[tokio::test]
async fn refused_callback_releases_the_lock() {
    let (fc, pm) = fake_client().await;
    *fc.refuse_granted.lock().unwrap() = true;
    let addr = server(Arc::new(MemFs::new()), None, pm).await;
    let mut a = Client::connect(addr).await.unwrap();
    let dir = root_fh(&mut a).await;
    let fh = file_fh(&mut a, &dir, "f").await;
    let la = L { host: "hosta", fh: &fh, oh: b"a", svid: 1, off: 0, len: 0 };
    let lb = L { host: "hostb", fh: &fh, oh: b"b", svid: 2, off: 0, len: 0 };
    assert_eq!(lock(&mut a, 2, b"1", false, true, &la, false).await, 0);
    assert_eq!(lock(&mut a, 2, b"2", true, true, &lb, false).await, 3);
    assert_eq!(unlock(&mut a, &la).await, 0);
    for _ in 0..50 {
        if !fc.granted.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    // b refused the grant, so the range is free for a again.
    assert_eq!(lock(&mut a, 2, b"3", false, true, &la, false).await, 0);
}

#[tokio::test]
async fn restart_grace_reclaim_and_notify() {
    let (fc, pm) = fake_client().await;
    let dir = tempfile_dir();
    let fs = Arc::new(MemFs::new());
    let addr = server(fs.clone(), Some(dir.clone()), pm).await;
    let mut a = Client::connect(addr).await.unwrap();
    let root = root_fh(&mut a).await;
    let fh = file_fh(&mut a, &root, "f").await;
    let la = L { host: "hosta", fh: &fh, oh: b"a", svid: 1, off: 0, len: 10 };
    assert_eq!(lock(&mut a, 2, b"1", false, true, &la, false).await, 0);
    // "Restart": a new server instance on the same filesystem and state dir
    // (the old one's locks are gone with it in a real restart; here the
    // shared MemFs still has them, so release first).
    assert_eq!(unlock(&mut a, &la).await, 0);
    let addr2 = server(fs, Some(dir.clone()), pm).await;
    // It notified the remembered client with a new (odd) state.
    for _ in 0..50 {
        if !fc.notified.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let n = fc.notified.lock().unwrap().clone();
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].1 % 2, 1);
    assert!(n[0].1 >= 3);
    let mut a2 = Client::connect(addr2).await.unwrap();
    // Grace: new locks wait, reclaims go through.
    assert_eq!(lock(&mut a2, 2, b"2", false, true, &la, false).await, 4);
    assert_eq!(lock(&mut a2, 2, b"3", false, true, &la, true).await, 0);
    std::fs::remove_dir_all(dir).ok();
}

#[tokio::test]
async fn portmapper_answers() {
    let addr = server(Arc::new(MemFs::new()), None, 111).await;
    let mut c = Client::connect(addr).await.unwrap();
    for (prog, vers) in [(100003u32, 3u32), (100005, 3), (100021, 4), (100024, 1)] {
        let mut w = Writer::new();
        w.u32(prog).u32(vers).u32(6).u32(0);
        let b = c.call(100000, 2, 3, &Cred::None, &w.buf).await.unwrap();
        assert_eq!(Reader::new(&b).u32().unwrap(), addr.port() as u32, "prog {prog}");
    }
    let mut w = Writer::new();
    w.u32(100003).u32(3).u32(17).u32(0); // UDP: not served
    let b = c.call(100000, 2, 3, &Cred::None, &w.buf).await.unwrap();
    assert_eq!(Reader::new(&b).u32().unwrap(), 0);
    // rpcbind v4 GETADDR.
    let mut w = Writer::new();
    w.u32(100021).u32(4).string("tcp").string("").string("");
    let b = c.call(100000, 4, 3, &Cred::None, &w.buf).await.unwrap();
    let want = format!("127.0.0.1.{}.{}", addr.port() >> 8, addr.port() & 0xff);
    assert_eq!(Reader::new(&b).string().unwrap(), want);
}

fn tempfile_dir() -> std::path::PathBuf {
    let d = std::env::temp_dir().join(format!("owfs-nlm-test-{}", rand_u64()));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn rand_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(std::process::id() as u64);
    h.finish()
}
