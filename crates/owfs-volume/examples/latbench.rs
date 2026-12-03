//! Queue-depth-1 latency of a volume `Session` against a running cluster,
//! without a block device in front (no ublk/NBD): one request at a time,
//! issued the way `owfs-ublk` issues them (each its own task on a 4-worker
//! runtime). Prints mean/p50/p99/p99.9 per job and, with `LAT=1`, this
//! process's per-stage breakdown (`owfs_core::lat`) in µs per request.
//! Chunk servers record their own stages while `/run/owfs/latency/enable`
//! exists (`scripts/bench-latency-session.sh` collects both).
//!
//! ```text
//! sudo target/release/examples/latbench            # OWFS_META / /etc/owfs/owfs.env
//! ```
//!
//! Env: `LAYOUTS` ("segments stripes"), `JOBS` (comma list: read4k, write4k,
//! fsync4k, dsync4k, read64k, write64k, unwritten4k; default all), `SECS`
//! per job (5), `REGION_MB` written first for the read jobs (1024),
//! `NAME` volume name prefix (latency-sess), `LAT=1`, `OWFS_RDMA=off` for TCP.
//! The ublk front end adds ~27 µs on top (bench-latency.sh's unwritten4k).

use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

#[derive(Clone, Copy)]
enum Op {
    Read,
    Write,
    /// Write, then flush (fio --fsync=1): both timed as one.
    WriteFlush,
    /// Write with FUA (O_DSYNC).
    WriteFua,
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

/// One request as ublk runs it: spawned on the runtime, awaited by the
/// submitter (the queue thread's role).
async fn one(s: &Arc<Session>, op: Op, off: u64, data: &Arc<Vec<u8>>, bs: usize) {
    let (s, data) = (s.clone(), data.clone());
    tokio::spawn(async move {
        match op {
            Op::Read => drop(s.read(off, bs as u64).await.expect("read")),
            Op::Write => s.write(off, &data[..bs], false).await.expect("write"),
            Op::WriteFua => s.write(off, &data[..bs], true).await.expect("write"),
            Op::WriteFlush => {
                s.write(off, &data[..bs], false).await.expect("write");
                s.flush().await.expect("flush");
            }
        }
    })
    .await
    .unwrap();
}

fn lat_dir() -> String {
    env("OWFS_LATENCY_DIR", "/run/owfs/latency".to_string())
}

fn report_script() -> String {
    env("LAT_REPORT", "scripts/lat-report.py".to_string())
}

/// Every process's stage counters (they're written once a second), saved
/// to a temp file; returns its path.
fn lat_snap(tag: &str) -> std::path::PathBuf {
    std::thread::sleep(Duration::from_millis(1200));
    let path = std::env::temp_dir().join(format!("latbench-{}-{tag}.json", std::process::id()));
    let out = std::process::Command::new("python3").arg(report_script()).arg("snap").arg(lat_dir()).output().expect("python3");
    std::fs::write(&path, out.stdout).expect("write snapshot");
    path
}

fn pct(v: &mut [u32], q: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_unstable();
    v[((v.len() as f64 * q) as usize).min(v.len() - 1)] as f64 / 1000.0
}

#[allow(clippy::too_many_arguments)]
async fn job(s: &Arc<Session>, label: &str, op: Op, bs: usize, base: u64, span: u64, secs: f64, show_lat: bool) {
    let data = Arc::new((0..bs).map(|i| (i * 7 + 1) as u8).collect::<Vec<u8>>());
    let mut next = rng(label.len() as u64 * 31 + bs as u64);
    let slots = span / bs as u64;
    // Warm-up (connections, map pages), not counted.
    for _ in 0..50 {
        one(s, op, base + next() % slots * bs as u64, &data, bs).await;
    }
    let before = show_lat.then(|| lat_snap("before"));
    let mut ns: Vec<u32> = Vec::new();
    let end = Instant::now() + Duration::from_secs_f64(secs);
    while Instant::now() < end {
        let off = base + next() % slots * bs as u64;
        let t = Instant::now();
        one(s, op, off, &data, bs).await;
        ns.push(t.elapsed().as_nanos().min(u32::MAX as u128) as u32);
    }
    let n = ns.len();
    let mean = ns.iter().map(|&v| v as f64).sum::<f64>() / n.max(1) as f64 / 1000.0;
    println!(
        "{label:<28} {:>7.0} IOPS  mean {mean:6.1}  p50 {:6.1}  p99 {:7.1}  p99.9 {:7.1} us",
        n as f64 / secs,
        pct(&mut ns, 0.5),
        pct(&mut ns, 0.99),
        pct(&mut ns, 0.999)
    );
    if let Some(before) = before {
        let after = lat_snap("after");
        let out = std::process::Command::new("python3").arg(report_script()).arg("diff").arg(&before).arg(&after).arg(n.to_string()).output();
        match out {
            Ok(o) => print!("{}", String::from_utf8_lossy(&o.stdout).lines().map(|l| format!("      {l}\n")).collect::<String>()),
            Err(e) => println!("      (lat-report.py: {e})"),
        }
    }
}

fn main() {
    let meta = owfs_client::meta::default_meta_url();
    let layouts: String = env("LAYOUTS", "segments stripes".to_string());
    let jobs: String = env("JOBS", "read4k,write4k,fsync4k,dsync4k,read64k,write64k,unwritten4k".to_string());
    let secs: f64 = env("SECS", 5.0);
    let region: u64 = env::<u64>("REGION_MB", 1024) << 20;
    let prefix: String = env("NAME", "latency-sess".to_string());
    let show_lat = std::env::var_os("LAT").is_some();
    if show_lat && !std::path::Path::new(&lat_dir()).join("enable").exists() {
        eprintln!("LAT=1 needs {}/enable (scripts/bench-latency-session.sh creates it)", lat_dir());
        std::process::exit(2);
    }
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(owfs_core::worker_threads(4)).enable_all().build().unwrap();
    rt.block_on(async {
        let vols = Volumes::connect(&meta).await.expect("connect");
        let size = 8u64 << 30;
        for layout in layouts.split_whitespace() {
            let lay = match layout {
                "segments" => VolumeLayout::Segments,
                "stripes" => VolumeLayout::Stripes,
                l => panic!("unknown layout {l}"),
            };
            let name = format!("{prefix}-{layout}");
            let _ = vols.delete(&name).await;
            vols.create_with(&name, size, lay).await.expect("create");
            let s = Arc::new(Session::open(&vols, &name, 64).await.expect("open"));
            // The read jobs' region, 512 KiB at a time (ublk's max_io), 16 in flight.
            let fill = Arc::new(vec![0x5au8; 512 << 10]);
            let mut off = 0;
            while off < region {
                let mut batch = Vec::new();
                for _ in 0..16 {
                    if off >= region {
                        break;
                    }
                    let (s2, f2) = (s.clone(), fill.clone());
                    batch.push(tokio::spawn(async move { s2.write(off, &f2, false).await.expect("fill") }));
                    off += fill.len() as u64;
                }
                for b in batch {
                    b.await.unwrap();
                }
            }
            s.flush().await.expect("flush");
            // Renew the write lease as the front ends do (ublk/NBD tick every
            // RENEW_EVERY); without it durable writes stop being acknowledged.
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
            println!("== {layout}: {name}, session qd 1 (no block device), meta {meta}");
            for j in jobs.split(',') {
                let label = format!("{layout} {j}");
                match j {
                    "read4k" => job(&s, &label, Op::Read, 4096, 0, region, secs, show_lat).await,
                    "write4k" => job(&s, &label, Op::Write, 4096, 0, region, secs, show_lat).await,
                    "fsync4k" => job(&s, &label, Op::WriteFlush, 4096, 0, region, secs, show_lat).await,
                    "dsync4k" => job(&s, &label, Op::WriteFua, 4096, 0, region, secs, show_lat).await,
                    "read64k" => job(&s, &label, Op::Read, 65536, 0, region, secs, show_lat).await,
                    "write64k" => job(&s, &label, Op::Write, 65536, 0, region, secs, show_lat).await,
                    "unwritten4k" => job(&s, &label, Op::Read, 4096, size - (1 << 30), 1 << 30, secs, show_lat).await,
                    other => panic!("unknown job {other}"),
                }
            }
            ticker.abort();
            s.close().await;
            drop(s);
            vols.delete(&name).await.expect("delete");
        }
    });
}
