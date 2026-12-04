//! What a client sees when a chunk server fails (WEKA idea W4: route
//! around a dead node within seconds). An in-process cluster (6 chunk
//! servers behind fault-injecting TCP proxies, 3+2, metadata, a manager
//! health/repair loop every 2 s like the daemon's default) and one volume
//! session doing qd-1 requests back to back. After a few healthy seconds one
//! chunk server fails; every request's latency is kept on a timeline.
//!
//! Faults:
//! - `kill`: the process is gone: connections reset, new ones refused.
//! - `blackhole`: the host stops answering without resetting anything
//!   (power loss, cable, kernel hang): established connections and new
//!   connects just hang.
//!
//! Per case it prints the healthy p50/p99, the longest request, how many
//! requests took over 10x the healthy p99, how long after the fault the
//! last slow one (> 5x healthy p99, at least 5 ms) finished ("back to full
//! speed"), errors, and the stages (owfs_core::lat) that held the slow
//! requests: their slowest calls show which timeout they waited on.
//!
//! ```text
//! cargo run --release -p owfs-volume --example failbench
//! ```
//! Each case runs in its own process (a fresh cluster, nothing left over).
//! Env: `LAYOUTS` ("segments stripes"), `OPS` ("read write"; write = 4k
//! FUA), `FAULTS` ("kill blackhole"), `HEALTHY_SECS` (3), `OBSERVE_SECS`
//! (75: longest wait after the fault), `QUIET_SECS` (5: stop once this long
//! passes with no slow request), `DIR` (drive images; default /dev/shm or
//! a temp dir), `DRIVE_MB` per chunk server (4096; each synced 4k write is
//! a segment, so small drives fill up), `OWFS_WRITE_PATIENCE` (s, client default 60).
//!
//! Where a hung request waits: built with
//! `RUSTFLAGS="--cfg tokio_unstable"` and `--features taskdump` (Linux), every
//! request runs as its own task and a request still pending after
//! `DUMP_AFTER_SECS` (20) prints an async backtrace of every task once.

#![allow(unexpected_cfgs)] // tokio_unstable: see the header

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_core::lat::{self, StageSnap};
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

const UP: u8 = 0;
const BLACK: u8 = 1;
const DEAD: u8 = 2;

/// A TCP proxy in front of one chunk server; the cluster only knows the
/// proxy's address. `BLACK`: bytes stop flowing both ways and new
/// connections are accepted (the kernel completes the handshake) but never
/// answered. `DEAD`: every connection is dropped and the listener closed.
struct Proxy {
    mode: Arc<AtomicU8>,
    tasks: std::sync::Mutex<JoinSet<()>>,
}

impl Proxy {
    async fn start(backend: String) -> (Arc<Self>, String) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        let p = Arc::new(Self { mode: Arc::new(AtomicU8::new(UP)), tasks: std::sync::Mutex::new(JoinSet::new()) });
        let p2 = p.clone();
        p.tasks.lock().unwrap().spawn(async move {
            loop {
                let Ok((c, _)) = l.accept().await else { return };
                let _ = c.set_nodelay(true);
                let (mode, backend) = (p2.mode.clone(), backend.clone());
                p2.tasks.lock().unwrap().spawn(async move {
                    if mode.load(Ordering::SeqCst) != UP {
                        let _hold = c;
                        return std::future::pending::<()>().await;
                    }
                    let Ok(s) = TcpStream::connect(&backend).await else { return };
                    let _ = s.set_nodelay(true);
                    let (cr, cw) = c.into_split();
                    let (sr, sw) = s.into_split();
                    tokio::join!(pump(cr, sw, mode.clone()), pump(sr, cw, mode));
                });
            }
        });
        (p, url)
    }
    fn set(&self, m: u8) {
        self.mode.store(m, Ordering::SeqCst);
        if m == DEAD {
            self.tasks.lock().unwrap().abort_all(); // listener and every connection go
        }
    }
}

async fn pump(mut r: tokio::net::tcp::OwnedReadHalf, mut w: tokio::net::tcp::OwnedWriteHalf, mode: Arc<AtomicU8>) {
    let mut buf = vec![0u8; 256 << 10];
    loop {
        let n = match r.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        if mode.load(Ordering::SeqCst) != UP {
            let _hold = (r, w);
            std::future::pending::<()>().await;
            return;
        }
        if w.write_all(&buf[..n]).await.is_err() {
            return;
        }
    }
}

struct Cluster {
    meta: String,
    proxies: Vec<Arc<Proxy>>,
    servers: Vec<tokio::task::JoinHandle<()>>,
    /// Metadata service and manager loop.
    others: Vec<tokio::task::JoinHandle<()>>,
    _dir: tempfile::TempDir,
}

async fn cluster() -> Cluster {
    let base = std::env::var("DIR").unwrap_or_else(|_| if std::path::Path::new("/dev/shm").is_dir() { "/dev/shm".into() } else { std::env::temp_dir().display().to_string() });
    let dir = tempfile::tempdir_in(base).unwrap();
    let (mut urls, mut proxies, mut servers) = (Vec::new(), Vec::new(), Vec::new());
    for i in 0..6 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), env::<u64>("DRIVE_MB", 4096) << 20, 65536).await.unwrap();
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = l.local_addr().unwrap().to_string();
        servers.push(tokio::spawn(async move {
            let _ = owfs_chunkserver::serve(l, store, None).await;
        }));
        let (p, url) = Proxy::start(backend).await;
        proxies.push(p);
        urls.push(url);
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 64 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 3, parity: 2, chunk_size: 65536 }, &urls).await.unwrap();
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let meta = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    let mut others = vec![tokio::spawn(async move {
        let _ = axum::serve(l, router).await;
    })];
    // The manager's loop, as the daemon runs it (health, then repair, every 2 s).
    let m_url = meta.clone();
    others.push(tokio::spawn(async move {
        let mut m = owfs_manager::Manager::connect(&m_url, owfs_manager::ManagerConfig::default()).await.unwrap();
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        loop {
            tick.tick().await;
            if let Ok(ch) = m.health_pass().await {
                for (node, state) in ch {
                    println!("      manager: node {node} -> {state:?} at {:.1}s", now_s());
                }
            }
            let _ = m.repair_pass().await;
        }
    }));
    Cluster { meta, proxies, servers, others, _dir: dir }
}

/// Start of the current case's timeline.
static T0: std::sync::Mutex<Option<Instant>> = std::sync::Mutex::new(None);
fn now_s() -> f64 {
    T0.lock().unwrap().map_or(0.0, |t| t.elapsed().as_secs_f64())
}

fn pct(mut v: Vec<f64>, q: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() as f64 * q) as usize).min(v.len() - 1)]
}

async fn case(layout: &str, op: &str, fault: &str) {
    let c = cluster().await;
    let vols = Volumes::connect(&c.meta).await.unwrap();
    let lay = if layout == "segments" { VolumeLayout::Segments } else { VolumeLayout::Stripes };
    vols.create_with("fail", 1 << 30, lay).await.unwrap();
    let s = Arc::new(Session::open(&vols, "fail", 64).await.unwrap());
    // Renew the write lease as the front ends do (ublk/NBD tick every
    // RENEW_EVERY); without it durable writes stop being acknowledged. From
    // the start: a slow fill would otherwise outlive the lease.
    let ticker = {
        let s = s.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(owfs_volume::session::RENEW_EVERY);
            loop {
                t.tick().await;
                s.tick().await;
            }
        })
    };
    let region = 64u64 << 20;
    let fill = vec![0x3cu8; 512 << 10];
    let mut off = 0;
    while off < region {
        s.write(off, &fill, false).await.unwrap();
        off += fill.len() as u64;
    }
    s.flush().await.unwrap();

    let (healthy, observe, quiet) = (env("HEALTHY_SECS", 3.0f64), env("OBSERVE_SECS", 75.0f64), env("QUIET_SECS", 5.0f64));
    let t0 = Instant::now();
    *T0.lock().unwrap() = Some(t0);
    let data = vec![0xa5u8; 4096];
    let mut x = 0x9E3779B97F4A7C15u64;
    // (start, latency s, ok)
    let mut log: Vec<(f64, f64, bool)> = Vec::new();
    let mut fault_at: Option<f64> = None;
    let mut fault_snap: Vec<StageSnap> = Vec::new();
    let victim = 2;
    let watchdog = stall_dump::spawn(t0);
    loop {
        let now = t0.elapsed().as_secs_f64();
        if fault_at.is_none() && now >= healthy {
            lat::set_enabled(true);
            fault_snap = lat::snapshot();
            c.proxies[victim].set(if fault == "kill" { DEAD } else { BLACK });
            if fault == "kill" {
                c.servers[victim].abort();
            }
            fault_at = Some(now);
        }
        if let Some(f) = fault_at {
            let p99 = pct(log.iter().filter(|e| e.0 < f).map(|e| e.1).collect(), 0.99);
            let slow = (5.0 * p99).max(0.005);
            let last_slow = log.iter().filter(|e| e.0 + e.1 >= f && e.1 > slow).map(|e| e.0 + e.1).fold(f, f64::max);
            if now - f >= observe || now - last_slow.max(f) >= quiet {
                break;
            }
        }
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let o = x % (region / 4096) * 4096;
        let t = Instant::now();
        let s2 = s.clone();
        let d2 = data.clone();
        let read = op == "read";
        let req = async move {
            if read {
                s2.read(o, 4096).await.map(drop)
            } else {
                s2.write(o, &d2, true).await
            }
        };
        watchdog.begin(t0);
        let r = tokio::time::timeout(Duration::from_secs_f64(observe + 30.0), stall_dump::run(req)).await;
        watchdog.end();
        let ok = matches!(r, Ok(Ok(())));
        log.push((now, t.elapsed().as_secs_f64(), ok));
        if !ok {
            tokio::time::sleep(Duration::from_millis(10)).await; // don't spin on instant errors
        }
    }
    let after = lat::snapshot();
    lat::set_enabled(false);

    let f = fault_at.unwrap();
    let healthy_lat: Vec<f64> = log.iter().filter(|e| e.0 < f).map(|e| e.1).collect();
    let (p50, p99) = (pct(healthy_lat.clone(), 0.5), pct(healthy_lat, 0.99));
    let slow = (5.0 * p99).max(0.005);
    let post: Vec<_> = log.iter().filter(|e| e.0 + e.1 >= f).collect();
    let longest = post.iter().map(|e| e.1).fold(0.0, f64::max);
    let n10 = post.iter().filter(|e| e.1 > (10.0 * p99).max(0.001)).count();
    let back = post.iter().filter(|e| e.1 > slow).map(|e| e.0 + e.1 - f).fold(0.0, f64::max);
    let errors = post.iter().filter(|e| !e.2).count();
    println!(
        "{layout:<8} {op:<5} {fault:<9} healthy p50 {:.0} us p99 {:.0} us | longest {:.2} s, {} slow (>10x p99), full speed after {:.2} s, {} errors, {} requests after the fault",
        p50 * 1e6,
        p99 * 1e6,
        longest,
        n10,
        back,
        errors,
        post.len()
    );
    // Stages that held requests for long: their slowest calls name the wait.
    for a in &after {
        let d = match fault_snap.iter().find(|b| b.stage == a.stage) {
            Some(b) => a.since(b),
            None => a.clone(),
        };
        let max = d.quantile_ns(1.0);
        if d.count > 0 && max >= 50_000_000 {
            println!(
                "      {:<20} {:>7} calls, mean {:8.2} ms, p99 {:8.1} ms, max {:8.1} ms",
                d.stage.name(),
                d.count,
                d.mean_ns() as f64 / 1e6,
                d.quantile_ns(0.99) as f64 / 1e6,
                max as f64 / 1e6
            );
        }
    }
    ticker.abort();
    let _ = tokio::time::timeout(Duration::from_secs(5), s.close()).await;
    for p in &c.proxies {
        p.set(DEAD);
    }
    for h in c.servers.iter().chain(&c.others) {
        h.abort();
    }
}

fn main() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "off".into()))
        .init();
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(8).enable_all().build().unwrap();
    let layouts: String = env("LAYOUTS", "segments stripes".to_string());
    let ops: String = env("OPS", "read write".to_string());
    let faults: String = env("FAULTS", "kill blackhole".to_string());
    let mut cases: Vec<(&str, &str, &str)> = Vec::new();
    for l in layouts.split_whitespace() {
        for o in ops.split_whitespace() {
            for f in faults.split_whitespace() {
                cases.push((l, o, f));
            }
        }
    }
    if std::env::var_os("FAILBENCH_CHILD").is_none() {
        println!("failbench: 6 chunk servers (3+2), manager every 2 s, write patience {:?}", owfs_client::write_patience());
    }
    if cases.len() == 1 {
        let (l, o, f) = cases[0];
        rt.block_on(case(l, o, f));
        rt.shutdown_timeout(Duration::from_secs(1));
        return;
    }
    // One process per case: a case leaves aborted servers, proxies and
    // half-open connections behind, which skewed the next case's cluster
    // (healthy nodes marked Down, a fill outliving its lease).
    drop(rt);
    let exe = std::env::current_exe().expect("own path");
    for (l, o, f) in cases {
        let st = std::process::Command::new(&exe)
            .env("LAYOUTS", l)
            .env("OPS", o)
            .env("FAULTS", f)
            .env("FAILBENCH_CHILD", "1")
            .status()
            .expect("run a case");
        if !st.success() {
            println!("{l:<8} {o:<5} {f:<9} FAILED ({st})");
        }
    }
}

/// Async backtraces of every task when one request hangs (see the header).
mod stall_dump {
    use std::future::Future;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;
    use std::time::Instant;

    /// Start of the pending request in ms since t0 + 1 (0: none pending).
    pub struct Watch(Arc<AtomicU64>);

    impl Watch {
        pub fn begin(&self, t0: Instant) {
            self.0.store(t0.elapsed().as_millis() as u64 + 1, Ordering::Release);
        }
        pub fn end(&self) {
            self.0.store(0, Ordering::Release);
        }
    }

    #[cfg(all(tokio_unstable, feature = "taskdump"))]
    pub fn spawn(t0: Instant) -> Watch {
        let pending = Arc::new(AtomicU64::new(0));
        let p = pending.clone();
        let after_ms = super::env("DUMP_AFTER_SECS", 20u64) * 1000;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                let start = p.load(Ordering::Acquire);
                if start == 0 || (t0.elapsed().as_millis() as u64 + 1) - start < after_ms {
                    continue;
                }
                let dump = tokio::runtime::Handle::current().dump().await;
                eprintln!("=== stall: a request pending {} s; {} tasks ===", after_ms / 1000, dump.tasks().iter().count());
                for (i, t) in dump.tasks().iter().enumerate() {
                    eprintln!("--- task {i} ---\n{}", t.trace());
                }
                eprintln!("=== end of stall dump ===");
                return;
            }
        });
        Watch(pending)
    }

    #[cfg(not(all(tokio_unstable, feature = "taskdump")))]
    pub fn spawn(_t0: Instant) -> Watch {
        Watch(Arc::new(AtomicU64::new(0)))
    }

    /// As its own task when dumping (the main future isn't in a dump).
    #[cfg(all(tokio_unstable, feature = "taskdump"))]
    pub async fn run<T: Send + 'static>(f: impl Future<Output = T> + Send + 'static) -> T {
        tokio::spawn(f).await.expect("request task")
    }

    #[cfg(not(all(tokio_unstable, feature = "taskdump")))]
    pub async fn run<T>(f: impl Future<Output = T>) -> T {
        f.await
    }
}
