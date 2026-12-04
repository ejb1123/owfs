//! Failure detection and rerouting time (task W4): how long a client
//! stalls when a chunk server stops answering, and how long the manager
//! takes to mark it Down.
//!
//! ```text
//! cargo run --release -p owfs-manager --example failbench
//! ```
//!
//! Every chunk server sits behind a TCP proxy registered as its URL. A
//! fault is one of:
//! - `blackhole` (default): the proxy stops forwarding in both directions
//!   and accepts new connections without ever answering: a host that died
//!   or dropped off the network (no RST, no FIN). Requests hang until a
//!   timeout notices.
//! - `refuse`: the proxy closes every connection and its port refuses new
//!   ones: a crashed process on a live host (fast to detect).
//!
//! For each job (random 4 KiB reads, synced 4 KiB writes) it runs `qd`
//! workers on a segment volume, injects the fault on the node holding the
//! most shards after `PRE` seconds, keeps going for `POST` seconds, and
//! reports: the longest single operation that started after the fault,
//! when operations got back to normal (the first instant after which no
//! op takes more than 10x the pre-fault p99), errors, and when the manager
//! (health passes every `INTERVAL` seconds, the daemon's default 2) marked
//! the node Down.
//!
//! Env: `FAULT` (blackhole|refuse), `NODES` (6), `K` (3), `M` (2), `QD`
//! (16), `PRE` (2), `POST` (20), `INTERVAL` (2), `JOBS` (read,write), `DIR`,
//! `DRIVE_MB` (4096 per chunk server: synced 4k writes are whole segments,
//! so small drives fill and the cleaner, not failover, sets the pace).

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::meta::MetaClient;
use owfs_manager::{Manager, ManagerConfig};
use owfs_meta::fs::{Layout, NodeState};
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

/// A TCP proxy that can play dead.
struct Proxy {
    addr: String,
    /// Blackhole: stop forwarding, hold every connection open.
    dead: Arc<AtomicBool>,
    /// Refuse: close connections, stop accepting.
    refuse: Arc<AtomicBool>,
    conns: Arc<Mutex<Vec<tokio::task::AbortHandle>>>,
    accept: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Proxy {
    async fn start(target: String) -> Arc<Self> {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let p = Arc::new(Self {
            addr: l.local_addr().unwrap().to_string(),
            dead: Default::default(),
            refuse: Default::default(),
            conns: Default::default(),
            accept: Mutex::new(None),
        });
        let pp = p.clone();
        let h = tokio::spawn(async move {
            loop {
                let Ok((inbound, _)) = l.accept().await else { return };
                let (dead, target) = (pp.dead.clone(), target.clone());
                let h = tokio::spawn(async move {
                    if dead.load(Ordering::Relaxed) {
                        // A dead host: the SYN is answered by nobody. The
                        // closest we can do on loopback is accept and never
                        // reply.
                        let _hold = inbound;
                        return std::future::pending::<()>().await;
                    }
                    let Ok(outbound) = TcpStream::connect(&target).await else { return };
                    let _ = inbound.set_nodelay(true);
                    let _ = outbound.set_nodelay(true);
                    let (ri, wi) = inbound.into_split();
                    let (ro, wo) = outbound.into_split();
                    tokio::join!(pump(ri, wo, dead.clone()), pump(ro, wi, dead));
                });
                pp.conns.lock().unwrap().push(h.abort_handle());
            }
        });
        *p.accept.lock().unwrap() = Some(h);
        p
    }

    fn blackhole(&self) {
        self.dead.store(true, Ordering::Relaxed);
    }

    fn refuse(&self) {
        self.refuse.store(true, Ordering::Relaxed);
        if let Some(h) = self.accept.lock().unwrap().take() {
            h.abort(); // drops the listener: new connections are refused
        }
        for c in self.conns.lock().unwrap().drain(..) {
            c.abort(); // drops both sockets: peers see the connection close
        }
    }
}

/// Copy until EOF; once `dead`, stop moving bytes but keep the sockets.
async fn pump(mut r: tokio::net::tcp::OwnedReadHalf, mut w: tokio::net::tcp::OwnedWriteHalf, dead: Arc<AtomicBool>) {
    let mut buf = vec![0u8; 256 << 10];
    loop {
        if dead.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        let n = match r.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        if dead.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        if w.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}

struct Cluster {
    meta_url: String,
    proxies: Vec<Arc<Proxy>>,
    _rt: tokio::runtime::Runtime,
}

fn start(nodes: usize, k: u8, m: u8, dir: &std::path::Path) -> Cluster {
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().thread_name("server").build().unwrap();
    let dir = dir.to_path_buf();
    let (meta_url, proxies) = rt.block_on(async move {
        let mut urls = Vec::new();
        let mut proxies = Vec::new();
        for i in 0..nodes {
            let store = ChunkStore::create_image(dir.join(format!("cs{i}.img")), env::<u64>("DRIVE_MB", 4096) << 20, 65536).await.unwrap();
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let real = l.local_addr().unwrap().to_string();
            tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
            let p = Proxy::start(real).await;
            urls.push(format!("http://{}", p.addr));
            proxies.push(p);
        }
        let io = IoEngine::start(FileDevice::create_image(dir.join("meta.img"), 256 << 20).unwrap(), IoOptions::default()).unwrap();
        let svc = MetaService::format(io, Layout { data: k, parity: m, chunk_size: 65536 }, &urls).await.unwrap();
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(l, owfs_meta::router(Arc::new(svc))).await.unwrap() });
        (url, proxies)
    });
    Cluster { meta_url, proxies, _rt: rt }
}

/// (start offset from t0 in s, latency in s, ok)
type Op = (f64, f64, bool);

async fn job(s: Arc<Session>, write: bool, qd: usize, t0: Instant, secs: f64) -> Vec<Op> {
    let blocks = s.size().await / 4096;
    let mut set = tokio::task::JoinSet::new();
    for w in 0..qd {
        let s = s.clone();
        set.spawn(async move {
            let mut x = (w as u64 + 1).wrapping_mul(0x9E3779B97F4A7C15) | 1;
            let buf = vec![w as u8; 4096];
            let mut ops = Vec::new();
            while t0.elapsed().as_secs_f64() < secs {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let off = (x % blocks) * 4096;
                let st = t0.elapsed().as_secs_f64();
                let t = Instant::now();
                let ok = if write { s.write(off, &buf, true).await.is_ok() } else { s.read(off, 4096).await.is_ok() };
                ops.push((st, t.elapsed().as_secs_f64(), ok));
            }
            ops
        });
    }
    let mut all = Vec::new();
    while let Some(r) = set.join_next().await {
        all.extend(r.unwrap());
    }
    all
}

fn analyze(name: &str, fault: &str, mut ops: Vec<Op>, at: f64, down_at: Option<f64>) {
    ops.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());
    let mut before: Vec<f64> = ops.iter().filter(|o| o.0 + o.1 < at).map(|o| o.1).collect();
    before.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let p99 = before.get(before.len() * 99 / 100).copied().unwrap_or(0.001);
    let slow = (p99 * 10.0).max(0.005);
    // Ops in flight at the fault or started after it.
    let after: Vec<&Op> = ops.iter().filter(|o| o.0 + o.1 >= at).collect();
    let worst = after.iter().map(|o| o.1).fold(0.0, f64::max);
    let errors = after.iter().filter(|o| !o.2).count();
    // Normal again: after the last op that completed slow (or failed).
    let last_bad = after.iter().filter(|o| o.1 > slow || !o.2).map(|o| o.0 + o.1).fold(at, f64::max);
    let rate = |a: f64, b: f64| ops.iter().filter(|o| o.0 >= a && o.0 < b && o.2).count() as f64 / (b - a);
    println!(
        "{fault:<9} {name:<6} pre p99 {:>6.2} ms | worst op after fault {:>6.2} s | normal again {:>6.2} s after the fault | errors {errors} | ops/s before {:.0}, 1st s after {:.0}, last 2 s {:.0} | manager: Down after {}",
        p99 * 1e3,
        worst,
        last_bad - at,
        rate(0.0, at),
        rate(at, at + 1.0),
        rate(ops.last().map_or(at, |o| o.0) - 2.0, ops.last().map_or(at, |o| o.0)),
        down_at.map(|d| format!("{:.2} s", d - at)).unwrap_or_else(|| "never".into())
    );
}

async fn run(cluster: &Cluster, name: &str, write: bool, fault: &str, qd: usize, pre: f64, post: f64, interval: f64) {
    let vols = Volumes::connect(&cluster.meta_url).await.unwrap();
    let vol = format!("resil-fail-{name}");
    vols.create_with(&vol, 1 << 30, VolumeLayout::Segments).await.unwrap();
    let s = Arc::new(Session::open(&vols, &vol, 64).await.unwrap());
    {
        let s = s.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(owfs_volume::session::RENEW_EVERY);
            loop {
                t.tick().await;
                s.tick().await;
            }
        });
    }
    // Something to read: fill the first 64 MiB.
    let chunk = vec![7u8; 1 << 20];
    for i in 0..64u64 {
        s.write(i << 20, &chunk, false).await.unwrap();
    }
    s.flush().await.unwrap();

    // The victim: the node with the most epoch shards of this volume.
    let meta = MetaClient::new(&cluster.meta_url).unwrap();
    let mut load: HashMap<u32, usize> = HashMap::new();
    for (_, seg) in meta.seglogs().await.unwrap() {
        for (_, nodes) in &seg.epochs {
            for n in nodes {
                *load.entry(*n).or_default() += 1;
            }
        }
    }
    let victim = load.iter().max_by_key(|(n, c)| (**c, **n)).map(|(n, _)| *n).unwrap();

    // The manager, as the daemon runs it (health every `interval`).
    let t0 = Instant::now();
    let down_at = Arc::new(Mutex::new(None::<f64>));
    let mgr = {
        let (url, down_at) = (cluster.meta_url.clone(), down_at.clone());
        tokio::spawn(async move {
            let cfg = ManagerConfig { down_out: Duration::from_secs(3600), ..Default::default() };
            let mut m = Manager::connect(&url, cfg).await.unwrap();
            loop {
                if let Ok(ch) = m.health_pass().await {
                    if ch.iter().any(|(n, st)| *n == victim && *st == NodeState::Down) {
                        down_at.lock().unwrap().get_or_insert(t0.elapsed().as_secs_f64());
                    }
                }
                tokio::time::sleep(Duration::from_secs_f64(interval)).await;
            }
        })
    };
    let work = tokio::spawn(job(s.clone(), write, qd, t0, pre + post));
    tokio::time::sleep(Duration::from_secs_f64(pre)).await;
    let at = t0.elapsed().as_secs_f64();
    let p = &cluster.proxies[victim as usize];
    match fault {
        "refuse" => p.refuse(),
        _ => p.blackhole(),
    }
    let ops = work.await.unwrap();
    mgr.abort();
    let d = *down_at.lock().unwrap();
    analyze(name, fault, ops, at, d);
}

fn main() {
    // RUST_LOG=warn shows what a stalled operation was waiting on.
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).with_writer(std::io::stderr).init();
    }
    let (nodes, k, m) = (env("NODES", 6), env("K", 3u8), env("M", 2u8));
    let (qd, pre, post, interval) = (env("QD", 16), env("PRE", 2.0), env("POST", 20.0), env("INTERVAL", 2.0));
    let fault = std::env::var("FAULT").unwrap_or_else(|_| "blackhole".into());
    let jobs = std::env::var("JOBS").unwrap_or_else(|_| "read,write".into());
    let tmp = tempfile::tempdir().unwrap();
    let base = std::env::var("DIR").map(std::path::PathBuf::from).unwrap_or_else(|_| tmp.path().to_path_buf());
    println!("{nodes} nodes, {k}+{m}, qd {qd}, fault after {pre} s, then {post} s; manager health every {interval} s");
    for j in jobs.split(',') {
        // A fresh cluster per job: the faulty node stays dead.
        let dir = base.join(format!("failbench-{}-{j}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cluster = start(nodes, k, m, &dir);
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().thread_name("client").build().unwrap();
        rt.block_on(run(&cluster, j, j == "write", &fault, qd, pre, post, interval));
        rt.shutdown_background();
        let _ = std::fs::remove_dir_all(&dir);
    }
    std::process::exit(0);
}
