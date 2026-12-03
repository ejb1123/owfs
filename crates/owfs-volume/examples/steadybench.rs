//! Steady-state overwrite benchmark for segment-log volumes: an in-process
//! cluster (N v3 chunk servers on image files + metadata), one segment
//! volume sized to a fraction of the raw capacity, filled sequentially, then
//! overwritten at random for a while. Every `INTERVAL` seconds it prints
//! throughput, write amplification (bytes the chunk servers were asked to
//! store, plus one 4 KiB chunk header per shard, over bytes the guest wrote),
//! cleaner work, space used and CPU, so the curve shows the cleaner reaching
//! (or failing to reach) equilibrium.
//!
//! ```text
//! cargo run --release -p owfs-volume --example steadybench
//! ```
//!
//! Env (all optional):
//! - `DIR`: drive images (default: a temp dir; use /dev/shm on the server).
//! - `NODES` (5), `K` (3), `M` (2), `CS` chunk size (65536), `DRIVE_MB` (512).
//! - `FILLS`: comma list of utilizations (0.5,0.7,0.85): the fraction of
//!   the drives' capacity a freshly, fully (sequentially) written volume
//!   takes, everything included (data, parity, segment summaries, one 4 KiB
//!   chunk header per shard), i.e. "capacity used" as an operator sees it.
//! - `BSS`: comma list of block sizes for the overwrite phase (4096,65536).
//! - `QD` (64), `SECS` (overwrite duration, 40), `INTERVAL` (4).
//! - `HOT`: e.g. `0.9/0.1`: 90% of writes go to the first 10% of the volume
//!   (default uniform).
//! - `CLIENT_THREADS` (4), `SERVER_THREADS` (8).
//!
//! The last line of each run (`steady`) averages the second half of the
//! intervals. Numbers are only meaningful as before/after on one machine.

use owfs_chunkserver::store::ChunkStore;
use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

/// CPU seconds of this whole process (all threads).
fn cpu_now() -> f64 {
    let Ok(st) = std::fs::read_to_string("/proc/self/stat") else { return 0.0 };
    let Some(r) = st.rfind(')') else { return 0.0 };
    let f: Vec<&str> = st[r + 2..].split_whitespace().collect();
    let p = |i: usize| f.get(i).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    (p(11) + p(12)) / 100.0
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

/// Start chunk servers + metadata on their own runtime. Returns the
/// metadata URL and the stores (for space accounting).
fn start_cluster(nodes: usize, k: u8, m: u8, cs: usize, drive: u64, dir: &std::path::Path) -> (String, Vec<ChunkStore>) {
    let (tx, rx) = std::sync::mpsc::channel();
    let dir = dir.to_path_buf();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(env("SERVER_THREADS", 8))
            .enable_all()
            .thread_name("server")
            .build()
            .unwrap();
        rt.block_on(async move {
            let (mut urls, mut stores) = (Vec::new(), Vec::new());
            for i in 0..nodes {
                let p = dir.join(format!("steady-cs{i}.img"));
                let _ = std::fs::remove_file(&p);
                let store = ChunkStore::create_image(&p, drive, cs).await.unwrap();
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                urls.push(format!("http://{}", l.local_addr().unwrap()));
                stores.push(store.clone());
                tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
            }
            let p = dir.join("steady-meta.img");
            let _ = std::fs::remove_file(&p);
            let io = IoEngine::start(FileDevice::create_image(&p, 64 << 20).unwrap(), IoOptions::default()).unwrap();
            let svc = MetaService::format(io, Layout { data: k, parity: m, chunk_size: cs as u32 }, &urls).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            tx.send((format!("http://{}", l.local_addr().unwrap()), stores)).unwrap();
            axum::serve(l, owfs_meta::router(Arc::new(svc))).await.unwrap();
        });
    });
    rx.recv().unwrap()
}

fn used(stores: &[ChunkStore]) -> (u64, u64) {
    stores.iter().map(|s| s.usage()).fold((0, 0), |a, u| (a.0 + u.0, a.1 + u.1))
}

const MIB: f64 = (1u64 << 20) as f64;
const GIB: f64 = (1u64 << 30) as f64;

#[derive(Default, Clone, Copy)]
struct Row {
    secs: f64,
    guest: f64,
    ops: f64,
    drive: f64,
    ckpt: f64,
    cleaned: f64,
    cpu: f64,
    used_pct: f64,
    overhead: f64,
    max_lat_ms: f64,
}

async fn one(fill: f64, bs: usize) {
    let (nodes, k, m) = (env("NODES", 5usize), env("K", 3u8), env("M", 2u8));
    let cs = env("CS", 65536usize);
    let drive = env::<u64>("DRIVE_MB", 512) << 20;
    let (qd, secs, interval) = (env("QD", 64usize), env("SECS", 40.0f64), env("INTERVAL", 4.0f64));
    let hot: Option<(f64, f64)> = std::env::var("HOT").ok().and_then(|h| {
        let (a, b) = h.split_once('/')?;
        Some((a.parse().ok()?, b.parse().ok()?))
    });
    let tmp = tempfile::tempdir().unwrap();
    let dir = std::env::var("DIR").map(std::path::PathBuf::from).unwrap_or_else(|_| tmp.path().to_path_buf());
    let (meta, stores) = start_cluster(nodes, k, m, cs, drive, &dir);
    let raw = used(&stores).1;
    // Per data block stored sequentially: (k+m)/k for parity, plus a chunk
    // header per shard of cs/4K blocks, plus one summary block per segment.
    let blocks_per_shard = (cs / 4096) as f64;
    let slots = k as f64 * blocks_per_shard;
    let per_block = (k + m) as f64 / k as f64 * (blocks_per_shard + 1.0) / blocks_per_shard * slots / (slots - 1.0);
    let size = ((raw as f64 * fill / per_block) as u64) & !((1 << 20) - 1);

    let vols = Volumes::connect(&meta).await.unwrap();
    vols.create_with("cleaner-steady", size, VolumeLayout::Segments).await.unwrap();
    let s = Arc::new(Session::open(&vols, "cleaner-steady", 64).await.unwrap());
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
    let hot_s = hot.map_or("uniform".to_string(), |(w, f)| format!("hot {:.0}% of writes to {:.0}% of blocks", w * 100.0, f * 100.0));
    println!(
        "== fill {:.0}%  bs {}k qd{qd}  volume {:.2} GiB on {} x {} MiB drives ({:.2} GiB raw), {k}+{m}, {} KiB chunks, {hot_s}",
        fill * 100.0,
        bs >> 10,
        size as f64 / GIB,
        nodes,
        drive >> 20,
        raw as f64 / GIB,
        cs >> 10
    );

    // Fill sequentially (512 KiB, qd 32).
    let t0 = Instant::now();
    let fill_bs = 512usize << 10;
    let cursor = Arc::new(AtomicU64::new(0));
    let mut set = tokio::task::JoinSet::new();
    for _ in 0..32 {
        let (s, cursor) = (s.clone(), cursor.clone());
        set.spawn(async move {
            let buf: Vec<u8> = (0..fill_bs).map(|i| i as u8 ^ 0x5a).collect();
            loop {
                let off = cursor.fetch_add(fill_bs as u64, Relaxed);
                if off >= size {
                    break;
                }
                let n = (size - off).min(fill_bs as u64) as usize;
                s.write(off, &buf[..n], false).await.expect("fill write");
            }
        });
    }
    while set.join_next().await.is_some() {}
    s.flush().await.expect("fill flush");
    let st0 = s.seg_stats().await.unwrap();
    let (u0, _) = used(&stores);
    println!(
        "fill: {:.0} MiB/s, raw used {:.1}%, write amp {:.2}, map extents {}",
        size as f64 / MIB / t0.elapsed().as_secs_f64(),
        u0 as f64 * 100.0 / raw as f64,
        (st0.shard_bytes + st0.shards * 4096) as f64 / size as f64,
        st0.map_extents
    );

    // Overwrite at random.
    let blocks = size / bs as u64;
    let guest = Arc::new(AtomicU64::new(0));
    let ops = Arc::new(AtomicU64::new(0));
    let max_lat = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let failure: Arc<Mutex<Option<String>>> = Arc::default();
    let mut set = tokio::task::JoinSet::new();
    for w in 0..qd {
        let (s, guest, ops, max_lat, stop, failure) = (s.clone(), guest.clone(), ops.clone(), max_lat.clone(), stop.clone(), failure.clone());
        set.spawn(async move {
            let mut r = rng(w as u64 + 7);
            let buf: Vec<u8> = (0..bs).map(|i| (i as u64 ^ w as u64) as u8).collect();
            while !stop.load(Relaxed) {
                let i = match hot {
                    Some((wf, sf)) if (r() % 1_000_000) as f64 / 1e6 < wf => r() % ((blocks as f64 * sf) as u64).max(1),
                    Some((_, sf)) => {
                        let lo = (blocks as f64 * sf) as u64;
                        lo + r() % (blocks - lo).max(1)
                    }
                    None => r() % blocks,
                };
                let t = Instant::now();
                if let Err(e) = s.write(i * bs as u64, &buf, false).await {
                    failure.lock().unwrap().get_or_insert(e.to_string());
                    stop.store(true, Relaxed);
                    break;
                }
                max_lat.fetch_max(t.elapsed().as_micros() as u64, Relaxed);
                guest.fetch_add(bs as u64, Relaxed);
                ops.fetch_add(1, Relaxed);
            }
        });
    }
    println!(
        "{:>6} {:>9} {:>9} {:>7} {:>6} {:>9} {:>7} {:>8} {:>9} {:>9}",
        "t(s)", "MiB/s", "IOPS", "wamp", "ckpt%", "clean/s", "used%", "space×", "cpu s/GiB", "max ms"
    );
    let mut rows: Vec<Row> = Vec::new();
    let start = Instant::now();
    let (mut pg, mut po, mut pst, mut pc, mut pt) = (0u64, 0u64, st0, cpu_now(), start);
    while start.elapsed().as_secs_f64() < secs && !stop.load(Relaxed) {
        tokio::time::sleep(Duration::from_secs_f64(interval)).await;
        let (g, o, st, c, t) = (guest.load(Relaxed), ops.load(Relaxed), s.seg_stats().await.unwrap(), cpu_now(), Instant::now());
        let dt = (t - pt).as_secs_f64();
        let dg = (g - pg) as f64;
        let drive_b = ((st.shard_bytes - pst.shard_bytes) + (st.shards - pst.shards) * 4096) as f64;
        let (u, _) = used(&stores);
        let row = Row {
            secs: dt,
            guest: dg,
            ops: (o - po) as f64,
            drive: drive_b,
            ckpt: (st.ckpt_shard_bytes - pst.ckpt_shard_bytes) as f64,
            cleaned: (st.clean_blocks - pst.clean_blocks) as f64 * 4096.0,
            cpu: c - pc,
            used_pct: u as f64 * 100.0 / raw as f64,
            overhead: if st.live_blocks > 0 { st.sealed_cap_blocks as f64 / st.live_blocks as f64 } else { 0.0 },
            max_lat_ms: max_lat.swap(0, Relaxed) as f64 / 1000.0,
        };
        print_row(start.elapsed().as_secs_f64(), &row);
        rows.push(row);
        (pg, po, pst, pc, pt) = (g, o, st, c, t);
    }
    stop.store(true, Relaxed);
    while set.join_next().await.is_some() {}
    if let Some(e) = failure.lock().unwrap().clone() {
        println!("FAILED after {:.1} s of overwrites: {e}", start.elapsed().as_secs_f64());
    }
    let half = &rows[rows.len() / 2..];
    let sum = half.iter().fold(Row::default(), |a, r| Row {
        secs: a.secs + r.secs,
        guest: a.guest + r.guest,
        ops: a.ops + r.ops,
        drive: a.drive + r.drive,
        ckpt: a.ckpt + r.ckpt,
        cleaned: a.cleaned + r.cleaned,
        cpu: a.cpu + r.cpu,
        used_pct: r.used_pct,
        overhead: r.overhead,
        max_lat_ms: a.max_lat_ms.max(r.max_lat_ms),
    });
    let st = s.seg_stats().await.unwrap();
    print!("steady ");
    print_row(f64::NAN, &sum);
    println!(
        "totals: guest {:.2} GiB ({:.1}x the volume), cleaner moved {:.2} GiB in {} passes / {} epochs freed ({:.1} s inside passes), {} checkpoints, map {} extents",
        guest.load(Relaxed) as f64 / GIB,
        guest.load(Relaxed) as f64 / size as f64,
        (st.clean_blocks - st0.clean_blocks) as f64 * 4096.0 / GIB,
        st.clean_passes - st0.clean_passes,
        st.clean_epochs - st0.clean_epochs,
        (st.clean_us - st0.clean_us) as f64 / 1e6,
        st.checkpoints - st0.checkpoints,
        st.map_extents
    );
    tick.abort();
    for i in 0..nodes {
        let _ = std::fs::remove_file(dir.join(format!("steady-cs{i}.img")));
    }
    let _ = std::fs::remove_file(dir.join("steady-meta.img"));
}

fn print_row(t: f64, r: &Row) {
    let wamp = if r.guest > 0.0 { r.drive / r.guest } else { f64::INFINITY };
    println!(
        "{:>6.1} {:>9.1} {:>9.0} {:>7.2} {:>6.1} {:>9.1} {:>7.1} {:>8.2} {:>9.2} {:>9.1}",
        t,
        r.guest / MIB / r.secs,
        r.ops / r.secs,
        wamp,
        if r.drive > 0.0 { r.ckpt * 100.0 / r.drive } else { 0.0 },
        r.cleaned / MIB / r.secs,
        r.used_pct,
        r.overhead,
        if r.guest > 0.0 { r.cpu / (r.guest / GIB) } else { f64::INFINITY },
        r.max_lat_ms
    );
}

fn main() {
    // Logs only when asked (RUST_LOG=owfs_volume=debug,owfs_client=info ...).
    if std::env::var("RUST_LOG").is_ok() {
        tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).with_writer(std::io::stderr).init();
    }
    if let (Ok(fill), Ok(bs)) = (std::env::var("STEADY_FILL"), std::env::var("STEADY_BS")) {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(env("CLIENT_THREADS", 4))
            .enable_all()
            .thread_name("client")
            .build()
            .unwrap();
        rt.block_on(one(fill.parse().unwrap(), bs.parse().unwrap()));
        std::process::exit(0); // server threads are detached
    }
    // A fresh process (and cluster) per combination.
    let fills = std::env::var("FILLS").unwrap_or_else(|_| "0.5,0.7,0.85".into());
    let bss = std::env::var("BSS").unwrap_or_else(|_| "4096,65536".into());
    for bs in bss.split(',') {
        for fill in fills.split(',') {
            let st = std::process::Command::new(std::env::current_exe().unwrap())
                .env("STEADY_FILL", fill.trim())
                .env("STEADY_BS", bs.trim())
                .status()
                .unwrap();
            if !st.success() {
                println!("run fill {fill} bs {bs} exited with {st}");
            }
        }
    }
}
