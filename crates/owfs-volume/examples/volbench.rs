//! Local data-path benchmark: an in-process cluster (N v3 chunk servers on
//! image files + one metadata service) and a `Session` driven the way the
//! ublk front end drives it (each request its own task, `qd` in flight).
//!
//! ```text
//! cargo run --release -p owfs-volume --example volbench
//! ```
//!
//! Env (all optional):
//! - `DIR`: where the drive images go (default: a temp dir). Point it at a
//!   RAM disk on macOS (`scripts/ramdisk-macos.sh`): `F_FULLFSYNC` on an
//!   APFS SSD costs milliseconds and would dominate every write.
//! - `LAYOUT`: `stripes`, `segments` or `both` (default both).
//! - `NODES` (5), `K` (3), `M` (2), `CS` chunk size (65536).
//! - `VOL_MB` volume size (1024), `DRIVE_MB` per drive (1536).
//! - `SECS`: seconds per time-based job (5).
//! - `JOBS`: comma list of jobs to run (default all):
//!   `seqwrite,seqread,randread,randwrite,fsync,randread64k`, plus
//!   `randread2` (random reads again after `randwrite`, `RR2_ROUNDS` times;
//!   not in the default).
//! - `QD_RAND` (128), `QD_SEQ` (32), `BS_SEQ` (524288, ublk's max_io).
//! - `MAX_DIRTY`: stripe write-back buffer in stripes (64, ublk's default).
//! - `CLIENT_THREADS`, `SERVER_THREADS`: tokio workers (default: one per core).
//! - `REDUCE`: data reduction of the segment volume, e.g. `lz4`, `zstd:3`,
//!   `lz4+zeros+dedup+unit16` (docs/design-reduce.md). Default off.
//! - `DATA`: a file whose contents (first 512 MiB) are written instead of a
//!   synthetic pattern: each write copies the file's bytes at that offset
//!   (wrapping). Use with `REDUCE` for realistic ratios and CPU.
//!
//! Numbers are only meaningful as before/after on the same machine.
//!
//! On Linux each job also reports CPU time from `/proc/self/task/*/stat`,
//! split by thread: `client` (the volume session's runtime), `server` (chunk
//! servers + metadata runtime), `io` (chunk store I/O threads), as CPU-seconds
//! per GiB moved and CPU-microseconds per I/O.

#[global_allocator]
static ALLOC: Alloc = Alloc;

/// The system allocator, or mimalloc with `MIMALLOC=1` (decided at startup).
struct Alloc;
static USE_MI: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0); // 0 unknown, 1 system, 2 mimalloc
fn use_mi() -> bool {
    use std::sync::atomic::Ordering::Relaxed;
    match USE_MI.load(Relaxed) {
        0 => {
            // getenv without allocating.
            let on = unsafe { !libc_getenv(c"MIMALLOC".as_ptr()).is_null() };
            USE_MI.store(if on { 2 } else { 1 }, Relaxed);
            on
        }
        v => v == 2,
    }
}
extern "C" {
    #[link_name = "getenv"]
    fn libc_getenv(name: *const std::ffi::c_char) -> *mut std::ffi::c_char;
}
unsafe impl std::alloc::GlobalAlloc for Alloc {
    unsafe fn alloc(&self, l: std::alloc::Layout) -> *mut u8 {
        if use_mi() { mimalloc::MiMalloc.alloc(l) } else { std::alloc::System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: std::alloc::Layout) {
        if use_mi() { mimalloc::MiMalloc.dealloc(p, l) } else { std::alloc::System.dealloc(p, l) }
    }
    unsafe fn alloc_zeroed(&self, l: std::alloc::Layout) -> *mut u8 {
        if use_mi() { mimalloc::MiMalloc.alloc_zeroed(l) } else { std::alloc::System.alloc_zeroed(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: std::alloc::Layout, n: usize) -> *mut u8 {
        if use_mi() { mimalloc::MiMalloc.realloc(p, l, n) } else { std::alloc::System.realloc(p, l, n) }
    }
}

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_meta::fs::Layout;
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::atomic::{AtomicU64, Ordering};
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
    bs_seq: usize,
    jobs: Vec<String>,
}

/// Start chunk servers + metadata on their own runtime (they are separate
/// processes in a real deployment). Returns the metadata URL.
fn start_cluster(cfg: &Cfg, dir: &std::path::Path) -> String {
    let (tx, rx) = std::sync::mpsc::channel();
    let (nodes, cs, drive, k, m) = (cfg.nodes, cfg.cs, cfg.drive, cfg.k, cfg.m);
    let dir = dir.to_path_buf();
    std::thread::spawn(move || {
        let mut b = tokio::runtime::Builder::new_multi_thread();
        if let Some(n) = std::env::var("SERVER_THREADS").ok().and_then(|v| v.parse().ok()) {
            b.worker_threads(n);
        }
        let rt = b.enable_all().thread_name("server").build().unwrap();
        rt.block_on(async move {
            let mut urls = Vec::new();
            for i in 0..nodes {
                let p = dir.join(format!("cs{i}.img"));
                let _ = std::fs::remove_file(&p);
                let store = ChunkStore::create_image(&p, drive, cs).await.unwrap();
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                urls.push(format!("http://{}", l.local_addr().unwrap()));
                tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
            }
            let p = dir.join("meta.img");
            let _ = std::fs::remove_file(&p);
            let io = IoEngine::start(FileDevice::create_image(&p, 64 << 20).unwrap(), IoOptions::default()).unwrap();
            let svc = MetaService::format(io, Layout { data: k, parity: m, chunk_size: cs as u32 }, &urls).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            tx.send(url).unwrap();
            axum::serve(l, owfs_meta::router(Arc::new(svc))).await.unwrap();
        });
    });
    rx.recv().unwrap()
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Read,
    Write { fua: bool },
}

struct Stats {
    ops: u64,
    bytes: u64,
    secs: f64,
    lat: Vec<u32>, // microseconds
    /// CPU seconds: (client, server, io, other).
    cpu: [f64; 4],
}

/// CPU seconds used so far by this process's threads, by group (Linux;
/// zeros elsewhere). Threads that already exited are counted in `other`
/// through the process total.
fn cpu_now() -> [f64; 4] {
    let mut g = [0f64; 4];
    let Ok(dir) = std::fs::read_dir("/proc/self/task") else { return g };
    let tick = 100.0; // USER_HZ
    let parse = |stat: &str| -> Option<(String, f64)> {
        let (l, r) = (stat.find('(')?, stat.rfind(')')?);
        let comm = stat[l + 1..r].to_string();
        let f: Vec<&str> = stat[r + 2..].split_whitespace().collect();
        // Fields after the comm start at field 3 (state): utime is 14, stime 15.
        Some((comm, (f.get(11)?.parse::<f64>().ok()? + f.get(12)?.parse::<f64>().ok()?) / tick))
    };
    let mut threads = 0.0;
    for e in dir.flatten() {
        let Ok(st) = std::fs::read_to_string(e.path().join("stat")) else { continue };
        let Some((comm, t)) = parse(&st) else { continue };
        let i = if comm.starts_with("client") {
            0
        } else if comm.starts_with("server") {
            1
        } else if comm.starts_with("owfs-io") {
            2
        } else {
            3
        };
        g[i] += t;
        threads += t;
    }
    if let Some((_, total)) = std::fs::read_to_string("/proc/self/stat").ok().as_deref().and_then(parse) {
        g[3] += (total - threads).max(0.0);
    }
    g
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

/// `qd` workers; sequential jobs hand out offsets in order from a shared
/// cursor (like fio's iodepth on one file), random ones pick aligned offsets.
async fn run(s: Arc<Session>, kind: Kind, bs: usize, qd: usize, random: bool, limit: Option<u64>, secs: f64) -> Stats {
    let size = s.size().await;
    let blocks = size / bs as u64;
    let cursor = Arc::new(AtomicU64::new(0));
    let deadline = Instant::now() + Duration::from_secs_f64(secs);
    let cpu0 = cpu_now();
    let t0 = Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for w in 0..qd {
        let (s, cursor) = (s.clone(), cursor.clone());
        set.spawn(async move {
            let mut r = rng(w as u64 + 1);
            let mut buf: Vec<u8> = (0..bs).map(|i| (i as u64 ^ w as u64) as u8).collect();
            let mut lat = Vec::new();
            loop {
                let i = if random {
                    if Instant::now() > deadline {
                        break;
                    }
                    r() % blocks
                } else {
                    let i = cursor.fetch_add(1, Ordering::Relaxed);
                    if i >= limit.unwrap_or(blocks).min(blocks) {
                        break;
                    }
                    i
                };
                let off = i * bs as u64;
                let t = Instant::now();
                match kind {
                    Kind::Read => {
                        s.read(off, bs as u64).await.expect("read");
                    }
                    Kind::Write { fua } => {
                        if let Some(d) = data_file() {
                            let o = (off as usize % (d.len() - bs + 1)) / 4096 * 4096;
                            buf.copy_from_slice(&d[o..o + bs]);
                        }
                        s.write(off, &buf, fua).await.expect("write")
                    }
                }
                lat.push(t.elapsed().as_micros() as u32);
            }
            lat
        });
    }
    let mut lat = Vec::new();
    while let Some(r) = set.join_next().await {
        lat.extend(r.unwrap());
    }
    if matches!(kind, Kind::Write { .. }) {
        s.flush().await.expect("flush");
    }
    let secs = t0.elapsed().as_secs_f64();
    let cpu1 = cpu_now();
    let cpu = [0, 1, 2, 3].map(|i| cpu1[i] - cpu0[i]);
    let ops = lat.len() as u64;
    Stats { ops, bytes: ops * bs as u64, secs, lat, cpu }
}

fn report(layout: &str, name: &str, mut st: Stats) {
    st.lat.sort_unstable();
    let p = |q: f64| st.lat.get(((st.lat.len() as f64 * q) as usize).min(st.lat.len().saturating_sub(1))).copied().unwrap_or(0);
    let cpu: f64 = st.cpu.iter().sum();
    let gib = st.bytes as f64 / (1u64 << 30) as f64;
    println!(
        "{layout:<9} {name:<26} {:>9.0} MiB/s {:>9.0} IOPS   p50 {:>7} us  p99 {:>7} us   cpu {:>6.2} s/GiB {:>6.1} us/IO (client {:.1} server {:.1} io {:.1} other {:.1} s)",
        st.bytes as f64 / st.secs / (1 << 20) as f64,
        st.ops as f64 / st.secs,
        p(0.5),
        p(0.99),
        cpu / gib.max(1e-9),
        cpu * 1e6 / (st.ops.max(1) as f64),
        st.cpu[0],
        st.cpu[1],
        st.cpu[2],
        st.cpu[3],
    );
}

/// `DATA`'s contents (loaded once), if set.
fn data_file() -> Option<&'static [u8]> {
    static D: std::sync::OnceLock<Option<Vec<u8>>> = std::sync::OnceLock::new();
    D.get_or_init(|| {
        use std::io::Read;
        let p = std::env::var("DATA").ok()?;
        let mut v = Vec::new();
        std::fs::File::open(&p).expect("DATA file").take(512 << 20).read_to_end(&mut v).unwrap();
        assert!(v.len() >= 1 << 20, "DATA file too small");
        Some(v)
    })
    .as_deref()
}

/// `REDUCE` as a setting: `lz4`, `zstd[:N]`, `none`, plus `+zeros`, `+dedup`, `+unitN`.
fn reduce_env() -> Option<owfs_meta::fs::Reduce> {
    use owfs_meta::fs::{Compress, Reduce};
    let v = std::env::var("REDUCE").ok()?;
    let mut r = Reduce::default();
    for part in v.split('+') {
        match part {
            "lz4" => r.compress = Compress::Lz4,
            "none" | "" => {}
            "zeros" => r.zeros = true,
            "dedup" => r.dedup = true,
            p if p.starts_with("zstd") => r.compress = Compress::Zstd { level: p.strip_prefix("zstd:").map_or(3, |l| l.parse().unwrap()) },
            p if p.starts_with("unit") => r.unit = p[4..].parse().unwrap(),
            p => panic!("REDUCE: unknown part {p:?}"),
        }
    }
    Some(r)
}

async fn bench(cfg: &Cfg, meta: &str, layout: VolumeLayout) {
    let vols = Volumes::connect(meta).await.unwrap();
    let name = format!("bench-{}", if layout == VolumeLayout::Segments { "seg" } else { "stripe" });
    vols.create_with(&name, cfg.vol, layout).await.unwrap();
    if let (Some(r), VolumeLayout::Segments) = (reduce_env(), layout) {
        vols.set_reduce(&name, r).await.unwrap();
        println!("segments  data reduction {r:?}{}", std::env::var("DATA").map(|d| format!(", data from {d}")).unwrap_or_default());
    }
    let s = Arc::new(Session::open(&vols, &name, env("MAX_DIRTY", 64)).await.unwrap());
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
    let ln = if layout == VolumeLayout::Segments { "segments" } else { "stripes" };
    let has = |j: &str| cfg.jobs.iter().any(|x| x == j);
    let (qs, qr, bs) = (cfg.qd_seq, cfg.qd_rand, cfg.bs_seq);
    if has("seqwrite") {
        report(ln, &format!("seq write {}k qd{qs}", bs >> 10), run(s.clone(), Kind::Write { fua: false }, bs, qs, false, None, 0.0).await);
    }
    if has("seqread") {
        report(ln, &format!("seq read {}k qd{qs}", bs >> 10), run(s.clone(), Kind::Read, bs, qs, false, None, 0.0).await);
    }
    if has("randread") {
        report(ln, &format!("rand read 4k qd{qr}"), run(s.clone(), Kind::Read, 4096, qr, true, None, cfg.secs).await);
    }
    if has("randread64k") {
        report(ln, "rand read 64k qd32", run(s.clone(), Kind::Read, 65536, 32, true, None, cfg.secs).await);
    }
    if has("randwrite") {
        report(ln, &format!("rand write 4k qd{qr}"), run(s.clone(), Kind::Write { fua: false }, 4096, qr, true, None, cfg.secs).await);
    }
    if has("randread2") {
        // Random reads again, after the random writes (poll saw reads right
        // after a write burst run slower than reads-only).
        // `RR2_ROUNDS` rounds; the background cleaner keeps relocating
        // while they run, so each line says how much it moved meanwhile.
        for _ in 0..env::<u32>("RR2_ROUNDS", 1) {
            let before = s.seg_stats().await.unwrap_or_default();
            let r = run(s.clone(), Kind::Read, 4096, qr, true, None, cfg.secs).await;
            let after = s.seg_stats().await.unwrap_or_default();
            report(ln, &format!("rand read 4k qd{qr} after writes"), r);
            println!(
                "{ln}    (meanwhile the cleaner moved {} blocks in {} passes; map {} extents)",
                after.clean_blocks - before.clean_blocks,
                after.clean_passes - before.clean_passes,
                after.map_extents
            );
        }
    }
    if has("fsync") {
        report(ln, "rand write 4k fua qd1", run(s.clone(), Kind::Write { fua: true }, 4096, 1, true, None, cfg.secs).await);
        report(ln, "rand write 4k fua qd32", run(s.clone(), Kind::Write { fua: true }, 4096, 32, true, None, cfg.secs).await);
    }
    tick.abort();
    s.close().await;
}

fn main() {
    // Logs only when asked (RUST_LOG=warn shows degraded segment writes).
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "off".into()))
        .init();
    let cfg = Cfg {
        nodes: env("NODES", 5),
        k: env("K", 3),
        m: env("M", 2),
        cs: env("CS", 65536),
        vol: env::<u64>("VOL_MB", 1024) << 20,
        drive: env::<u64>("DRIVE_MB", 1536) << 20,
        secs: env("SECS", 5.0),
        qd_rand: env("QD_RAND", 128),
        qd_seq: env("QD_SEQ", 32),
        bs_seq: env("BS_SEQ", 512 << 10),
        jobs: std::env::var("JOBS")
            .unwrap_or_else(|_| "seqwrite,seqread,randread,randwrite,fsync,randread64k".into())
            .split(',')
            .map(|s| s.trim().to_string())
            .collect(),
    };
    let tmp = tempfile::tempdir().unwrap();
    let dir = std::env::var("DIR").map(std::path::PathBuf::from).unwrap_or_else(|_| tmp.path().to_path_buf());
    let layout = match std::env::var("LAYOUT").as_deref() {
        Ok("stripes") => VolumeLayout::Stripes,
        Ok("segments") => VolumeLayout::Segments,
        _ => {
            // A fresh process (and cluster) per layout: segment volumes never
            // free space yet, and the drive images go away with the process.
            for l in ["stripes", "segments"] {
                let st = std::process::Command::new(std::env::current_exe().unwrap()).env("LAYOUT", l).status().unwrap();
                assert!(st.success(), "{l} run failed");
            }
            return;
        }
    };
    let mut b = tokio::runtime::Builder::new_multi_thread();
    if let Some(n) = std::env::var("CLIENT_THREADS").ok().and_then(|v| v.parse().ok()) {
        b.worker_threads(n);
    }
    let rt = b.enable_all().thread_name("client").build().unwrap();
    let meta = start_cluster(&cfg, &dir);
    rt.block_on(bench(&cfg, &meta, layout));
    for i in 0..cfg.nodes {
        let _ = std::fs::remove_file(dir.join(format!("cs{i}.img")));
    }
    let _ = std::fs::remove_file(dir.join("meta.img"));
    // Server threads are detached; the process exit tears them down.
    std::process::exit(0);
}
