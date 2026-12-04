//! Performance under failure: an in-process cluster (chunk servers on image
//! files, one metadata service), one volume `Session` driven like ublk
//! drives it, and the manager's repair pass, timed.
//!
//! ```text
//! cargo run --release -p owfs-manager --example rebuildbench
//! ```
//!
//! Phases (each prints one line per job):
//! 1. **fill** the volume sequentially (512 KiB writes, qd 32).
//! 2. **healthy**: sequential read and random 4 KiB read, `SECS` each.
//! 3. **degraded**: one chunk server is killed (aborted: its connections
//!    drop, its port refuses); the same reads, plus random 4 KiB writes.
//! 4. **rebuild alone**: the manager marks the node out and runs one repair
//!    pass; reported as shard bytes rebuilt per second and the time until
//!    nothing is left degraded.
//! 5. **rebuild under load**: a second node is killed and rebuilt while
//!    random 4 KiB reads run; both rates are reported.
//! 6. **two lost** (`TWO=1`, the default): two more nodes die at once; the
//!    time until no epoch/stripe has two shards lost (the window of risk:
//!    one more failure there is data loss at m = 2), and until done.
//!
//! Env (all optional): `DIR` (drive images; default a temp dir, use
//! /dev/shm on Linux), `LAYOUT` (`segments` (default) or `stripes`),
//! `NODES` (9), `K` (3), `M` (2), `CS` (65536), `VOL_MB` (4096),
//! `DRIVE_MB` (auto), `SECS` (5), `QD_RAND` (64), `QD_SEQ` (32),
//! `WRITE_SPAN_MB` (64: random writes stay in the first this much),
//! `PHASES` (comma list of `healthy,degraded,rebuild,load,two`; default all).
//! Numbers are only meaningful as before/after on the same machine.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::meta::MetaClient;
use owfs_manager::{Manager, ManagerConfig, RepairReport};
use owfs_meta::fs::{Layout, NodeState, NO_NODE};
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

struct Cfg {
    nodes: usize,
    k: u8,
    m: u8,
    cs: usize,
    vol: u64,
    drive: u64,
    secs: f64,
    qd_rand: usize,
    qd_seq: usize,
    layout: VolumeLayout,
    phases: Vec<String>,
}

/// Chunk servers and metadata on their own runtime (separate processes in a
/// real deployment), each server killable.
struct Cluster {
    rt: tokio::runtime::Runtime,
    meta_url: String,
    servers: Vec<tokio::task::JoinHandle<()>>,
}

impl Cluster {
    fn start(cfg: &Cfg, dir: &std::path::Path) -> Self {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().thread_name("server").build().unwrap();
        let (nodes, cs, drive, k, m) = (cfg.nodes, cfg.cs, cfg.drive, cfg.k, cfg.m);
        let dir = dir.to_path_buf();
        let (meta_url, servers) = rt.block_on(async move {
            let mut urls = Vec::new();
            let mut servers = Vec::new();
            for i in 0..nodes {
                let p = dir.join(format!("cs{i}.img"));
                let _ = std::fs::remove_file(&p);
                let store = ChunkStore::create_image(&p, drive, cs).await.unwrap();
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                urls.push(format!("http://{}", l.local_addr().unwrap()));
                servers.push(tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }));
            }
            let p = dir.join("meta.img");
            let _ = std::fs::remove_file(&p);
            let io = IoEngine::start(FileDevice::create_image(&p, 256 << 20).unwrap(), IoOptions::default()).unwrap();
            let svc = MetaService::format(io, Layout { data: k, parity: m, chunk_size: cs as u32 }, &urls).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(l, owfs_meta::router(Arc::new(svc))).await.unwrap() });
            (url, servers)
        });
        Self { rt, meta_url, servers }
    }

    async fn kill(&mut self, i: usize) {
        self.servers[i].abort();
        let _ = (&mut self.servers[i]).await;
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Read,
    Write,
}

struct Stats {
    ops: u64,
    bytes: u64,
    secs: f64,
    errors: u64,
    lat: Vec<u32>,
}

fn rng(seed: u64) -> impl FnMut() -> u64 {
    let mut x = seed.wrapping_mul(0x9E3779B97F4A7C15) | 1;
    move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    }
}

/// `qd` workers until `stop` (or the cursor runs past `limit` blocks for
/// sequential jobs; sequential jobs wrap around otherwise).
async fn run(s: Arc<Session>, kind: Kind, bs: usize, qd: usize, random: bool, limit: Option<u64>, stop: Arc<AtomicBool>) -> Stats {
    let mut blocks = s.size().await / bs as u64;
    if random && kind == Kind::Write {
        // Random overwrites of the whole volume leave every epoch mostly
        // dead: the cleaner then relocates the degraded epochs' live data
        // and frees them while the rebuild phase runs, so it would time
        // that race, not the rebuild. Keep them to the first WRITE_SPAN_MB.
        blocks = blocks.min((env::<u64>("WRITE_SPAN_MB", 64) << 20) / bs as u64).max(1);
    }
    let cursor = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for w in 0..qd {
        let (s, cursor, stop, errors) = (s.clone(), cursor.clone(), stop.clone(), errors.clone());
        set.spawn(async move {
            let mut r = rng(w as u64 + 1);
            let buf: Vec<u8> = (0..bs).map(|i| (i as u64 ^ w as u64) as u8).collect();
            let mut lat = Vec::new();
            loop {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let i = if random {
                    r() % blocks
                } else {
                    let i = cursor.fetch_add(1, Ordering::Relaxed);
                    match limit {
                        Some(l) if i >= l.min(blocks) => break,
                        _ => i % blocks,
                    }
                };
                let off = i * bs as u64;
                let t = Instant::now();
                let ok = match kind {
                    Kind::Read => s.read(off, bs as u64).await.is_ok(),
                    Kind::Write => s.write(off, &buf, false).await.is_ok(),
                };
                if ok {
                    lat.push(t.elapsed().as_micros() as u32);
                } else {
                    errors.fetch_add(1, Ordering::Relaxed);
                }
            }
            lat
        });
    }
    let mut lat = Vec::new();
    while let Some(r) = set.join_next().await {
        lat.extend(r.unwrap());
    }
    if kind == Kind::Write && s.flush().await.is_err() {
        errors.fetch_add(1, Ordering::Relaxed);
    }
    let ops = lat.len() as u64;
    Stats { ops, bytes: ops * bs as u64, secs: t0.elapsed().as_secs_f64(), errors: errors.load(Ordering::Relaxed), lat }
}

/// Run a job for `secs` seconds.
async fn timed(s: &Arc<Session>, kind: Kind, bs: usize, qd: usize, random: bool, secs: f64) -> Stats {
    let stop = Arc::new(AtomicBool::new(false));
    let h = tokio::spawn(run(s.clone(), kind, bs, qd, random, None, stop.clone()));
    tokio::time::sleep(Duration::from_secs_f64(secs)).await;
    stop.store(true, Ordering::Relaxed);
    h.await.unwrap()
}

fn report(phase: &str, name: &str, mut st: Stats) {
    st.lat.sort_unstable();
    let p = |q: f64| st.lat.get(((st.lat.len() as f64 * q) as usize).min(st.lat.len().saturating_sub(1))).copied().unwrap_or(0);
    println!(
        "{phase:<10} {name:<22} {:>8.0} MiB/s {:>8.0} IOPS   p50 {:>6} us  p99 {:>7} us  errors {}",
        st.bytes as f64 / st.secs / (1 << 20) as f64,
        st.ops as f64 / st.secs,
        p(0.5),
        p(0.99),
        st.errors,
    );
}

/// Shards per placement group (epoch or stripe) on nodes that are down/out:
/// (groups with exactly one lost, groups with two or more lost).
async fn exposure(meta: &MetaClient, dead: &[u32]) -> (usize, usize) {
    let lost = |nodes: &[u32]| nodes.iter().filter(|n| **n == NO_NODE || dead.contains(n)).count();
    let mut counts = (0, 0);
    let mut add = |l: usize| match l {
        0 => {}
        1 => counts.0 += 1,
        _ => counts.1 += 1,
    };
    for (_, seg) in meta.seglogs().await.unwrap() {
        for (_, nodes) in &seg.epochs {
            add(lost(nodes));
        }
    }
    for (_, _, loc) in meta.all_stripes().await.unwrap() {
        add(lost(&loc.nodes));
    }
    counts
}

/// Mark `dead` out and repair until nothing on them is left (or no
/// progress). Polls exposure meanwhile: returns (report, secs until no
/// 2-lost group, secs until done).
async fn rebuild(meta_url: &str, dead: &[u32], cs: usize) -> (RepairReport, Option<f64>, f64) {
    let meta = MetaClient::new(meta_url).unwrap();
    for &n in dead {
        meta.set_node_state(n, NodeState::Out).await.unwrap();
    }
    let cfg = ManagerConfig {
        down_out: Duration::ZERO,
        orphan_grace: Duration::from_secs(3600),
        max_moves: 0,
        repair_parallel: env("REPAIR_PARALLEL", ManagerConfig::default().repair_parallel),
        segment_window: env("SEGMENT_WINDOW", ManagerConfig::default().segment_window),
        rebuild_rate: env::<u64>("REBUILD_MIB_S", 0) << 20,
        ..Default::default()
    };
    let mut m = Manager::connect(meta_url, cfg).await.unwrap();
    let (e1, e2) = exposure(&meta, dead).await;
    println!("rebuild    start: {e1} groups with 1 shard lost, {e2} with 2+ lost");
    let t0 = Instant::now();
    let done = Arc::new(AtomicBool::new(false));
    let poll = {
        let (done, dead, meta) = (done.clone(), dead.to_vec(), meta.clone());
        tokio::spawn(async move {
            let mut safe = None;
            while !done.load(Ordering::Relaxed) {
                if safe.is_none() && exposure(&meta, &dead).await.1 == 0 {
                    safe = Some(t0.elapsed().as_secs_f64());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            safe
        })
    };
    let mut total = RepairReport::default();
    loop {
        let r = m.repair_pass().await.unwrap();
        let progress = r.shards_rebuilt + r.epochs_repaired;
        total.stripes_repaired += r.stripes_repaired;
        total.shards_rebuilt += r.shards_rebuilt;
        total.epochs_repaired += r.epochs_repaired;
        total.segments_rebuilt += r.segments_rebuilt;
        total.stuck = r.stuck;
        total.epochs_stale += r.epochs_stale;
        let left = exposure(&meta, dead).await;
        if left == (0, 0) {
            break;
        }
        if progress == 0 {
            // Say what's left and why the manager passed it over.
            for (ino, seg) in meta.seglogs().await.unwrap() {
                let newest = seg.epochs.last().map(|e| e.0);
                for (epoch, nodes) in &seg.epochs {
                    if nodes.iter().any(|n| *n == NO_NODE || dead.contains(n)) {
                        println!(
                            "rebuild    left: ino {ino} epoch {epoch} nodes {nodes:?} sealed {:?}{}",
                            seg.sealed(*epoch),
                            if Some(*epoch) == newest { " (newest)" } else { "" }
                        );
                    }
                }
            }
            break;
        }
    }
    let secs = t0.elapsed().as_secs_f64();
    done.store(true, Ordering::Relaxed);
    let safe = poll.await.unwrap().or_else(|| (e2 == 0).then_some(0.0));
    let shards = total.segments_rebuilt + total.shards_rebuilt as u64;
    let mib = shards as f64 * cs as f64 / (1 << 20) as f64;
    println!(
        "rebuild    {:.2} s: {} epochs ({} segment shards), {} stripes ({} shards), stuck {}, stale {}; ~{:.0} MiB rebuilt, {:.0} MiB/s; no 2-lost after {}",
        secs,
        total.epochs_repaired,
        total.segments_rebuilt,
        total.stripes_repaired,
        total.shards_rebuilt,
        total.stuck,
        total.epochs_stale,
        mib,
        mib / secs,
        safe.map(|s| format!("{s:.2} s")).unwrap_or_else(|| "never".into()),
    );
    (total, safe, secs)
}

async fn bench(cfg: &Cfg, cluster: &mut Cluster) {
    let meta_url = cluster.meta_url.clone();
    let vols = Volumes::connect(&meta_url).await.unwrap();
    vols.create_with("resil-bench", cfg.vol, cfg.layout).await.unwrap();
    let s = Arc::new(Session::open(&vols, "resil-bench", 64).await.unwrap());
    let tick = {
        let s = s.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(owfs_volume::session::RENEW_EVERY);
            loop {
                t.tick().await;
                s.tick().await;
            }
        })
    };
    let has = |p: &str| cfg.phases.iter().any(|x| x == p);
    let (qr, qs, secs) = (cfg.qd_rand, cfg.qd_seq, cfg.secs);
    let bs = 512 << 10;
    let never = Arc::new(AtomicBool::new(false));
    report("fill", &format!("seq write 512k qd{qs}"), run(s.clone(), Kind::Write, bs, qs, false, Some(cfg.vol / bs as u64), never.clone()).await);
    // A fresh writer epoch: every epoch written so far is sealed, so the
    // manager may repair it (the newest is left to its writer).
    s.write(0, &vec![1u8; 4096], true).await.unwrap();

    if has("healthy") {
        report("healthy", &format!("seq read 512k qd{qs}"), timed(&s, Kind::Read, bs, qs, false, secs).await);
        report("healthy", &format!("rand read 4k qd{qr}"), timed(&s, Kind::Read, 4096, qr, true, secs).await);
    }

    // The node holding the most shards dies.
    let meta = MetaClient::new(&meta_url).unwrap();
    let busiest = |dead: Vec<u32>| {
        let meta = meta.clone();
        async move {
            let mut load: HashMap<u32, usize> = HashMap::new();
            for (_, seg) in meta.seglogs().await.unwrap() {
                for (_, nodes) in &seg.epochs {
                    for n in nodes {
                        *load.entry(*n).or_default() += 1;
                    }
                }
            }
            for (_, _, loc) in meta.all_stripes().await.unwrap() {
                for n in &loc.nodes {
                    *load.entry(*n).or_default() += 1;
                }
            }
            load.into_iter().filter(|(n, _)| *n != NO_NODE && !dead.contains(n)).max_by_key(|(n, c)| (*c, *n)).unwrap().0
        }
    };
    let a = busiest(vec![]).await;
    cluster.kill(a as usize).await;
    meta.set_node_state(a, NodeState::Down).await.unwrap();
    println!("degraded   node {a} killed");
    if has("degraded") {
        report("degraded", &format!("seq read 512k qd{qs}"), timed(&s, Kind::Read, bs, qs, false, secs).await);
        report("degraded", &format!("rand read 4k qd{qr}"), timed(&s, Kind::Read, 4096, qr, true, secs).await);
        report("degraded", &format!("rand write 4k qd{qr}"), timed(&s, Kind::Write, 4096, qr, true, secs).await);
        s.write(0, &vec![2u8; 4096], true).await.unwrap();
    }
    if has("rebuild") {
        rebuild(&meta_url, &[a], cfg.cs).await;
    }

    let mut killed = vec![a];
    if has("load") {
        let b = busiest(vec![a]).await;
        killed.push(b);
        cluster.kill(b as usize).await;
        meta.set_node_state(b, NodeState::Down).await.unwrap();
        println!("load       node {b} killed");
        report("degraded2", &format!("rand read 4k qd{qr}"), timed(&s, Kind::Read, 4096, qr, true, secs).await);
        let stop = Arc::new(AtomicBool::new(false));
        let reads = tokio::spawn(run(s.clone(), Kind::Read, 4096, qr, true, None, stop.clone()));
        let t = Instant::now();
        rebuild(&meta_url, &[a, b], cfg.cs).await;
        let el = t.elapsed().as_secs_f64();
        stop.store(true, Ordering::Relaxed);
        let st = reads.await.unwrap();
        report("rebuilding", &format!("rand read 4k qd{qr} ({el:.1}s)"), st);
        report("after", &format!("rand read 4k qd{qr}"), timed(&s, Kind::Read, 4096, qr, true, secs).await);
    }

    if has("two") {
        // Everyone killed so far stays dead (and is marked Out by rebuild()).
        let dead_before = killed.clone();
        let c = busiest(dead_before.clone()).await;
        let mut dead2 = dead_before.clone();
        dead2.push(c);
        let d = busiest(dead2.clone()).await;
        cluster.kill(c as usize).await;
        cluster.kill(d as usize).await;
        println!("two        nodes {c} and {d} killed");
        let mut all = dead_before;
        all.extend([c, d]);
        rebuild(&meta_url, &all, cfg.cs).await;
    }
    tick.abort();
    s.close().await;
}

fn main() {
    // RUST_LOG=warn shows why a repair failed (off by default: it's a benchmark).
    if std::env::var_os("RUST_LOG").is_some() {
        tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).with_writer(std::io::stderr).init();
    }
    let nodes: usize = env("NODES", 9);
    let (k, m): (u8, u8) = (env("K", 3), env("M", 2));
    let vol = env::<u64>("VOL_MB", 4096) << 20;
    // Written data spreads over the nodes; leave room for rewrites. The
    // last phase has 4 nodes dead, and the survivors must hold a shard of
    // every group (sized for 9 nodes, 3+2 needed 1.5 GiB on 1.4 GiB drives:
    // the "two" rebuild stuck on full drives).
    let alive = nodes.saturating_sub(4).max((k + m) as usize) as u64;
    let auto = (vol * (k + m) as u64 / k as u64 / alive) * 3 + (256 << 20);
    let cfg = Cfg {
        nodes,
        k,
        m,
        cs: env("CS", 65536),
        vol,
        drive: env::<u64>("DRIVE_MB", auto >> 20) << 20,
        secs: env("SECS", 5.0),
        qd_rand: env("QD_RAND", 64),
        qd_seq: env("QD_SEQ", 32),
        layout: match std::env::var("LAYOUT").as_deref() {
            Ok("stripes") => VolumeLayout::Stripes,
            _ => VolumeLayout::Segments,
        },
        phases: std::env::var("PHASES")
            .unwrap_or_else(|_| "healthy,degraded,rebuild,load,two".into())
            .split(',')
            .map(|s| s.trim().to_string())
            .collect(),
    };
    let tmp = tempfile::tempdir().unwrap();
    let dir = std::env::var("DIR").map(std::path::PathBuf::from).unwrap_or_else(|_| tmp.path().to_path_buf());
    let dir = dir.join(format!("rebuildbench-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    println!(
        "{} nodes, {}+{}, {} KiB chunks, {} MiB volume ({}), drives {} MiB in {}",
        cfg.nodes,
        cfg.k,
        cfg.m,
        cfg.cs >> 10,
        cfg.vol >> 20,
        if cfg.layout == VolumeLayout::Segments { "segments" } else { "stripes" },
        cfg.drive >> 20,
        dir.display()
    );
    let mut cluster = Cluster::start(&cfg, &dir);
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().thread_name("client").build().unwrap();
    rt.block_on(bench(&cfg, &mut cluster));
    let _ = std::fs::remove_dir_all(&dir);
    // Server threads may still hold connections; the process exit ends them.
    let _ = &cluster.rt;
    std::process::exit(0);
}
