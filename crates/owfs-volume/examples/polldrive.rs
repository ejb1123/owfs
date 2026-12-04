//! A ublk-free volume client for small-I/O CPU benchmarks
//! (`scripts/bench-poll.sh` with `FRONT=direct`): one process per volume,
//! a `Session` served the way `owfs-ublk` serves it (same runtime builder
//! and placement hooks, one task per request), driven in lockstep with its
//! siblings through stdin:
//!
//! ```text
//! polldrive <meta-url> <volume>          # prints "ready"
//! fill <bytes>                           # sequential 512 KiB writes, qd 32, flush -> "ok"
//! run <read|write> <qd> <secs> <bytes>   # 4 KiB random in [0, bytes) -> one JSON line
//! quit                                   # flush, close the session
//! ```
//!
//! The JSON line: `{"ops": n, "secs": s, "lat_mean_us": m, "lat_p99_us": p}`.
//! What it leaves out compared with ublk: the kernel block layer and the
//! queue thread hop (ublk command ring -> tokio -> eventfd reply).

use owfs_volume::session::Session;
use owfs_volume::volume::Volumes;
use std::io::BufRead;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn rng(seed: u64) -> impl FnMut() -> u64 {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    }
}

async fn fill(s: &Arc<Session>, bytes: u64) {
    const BS: u64 = 512 << 10;
    let next = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut set = tokio::task::JoinSet::new();
    for w in 0..32u64 {
        let (s, next) = (s.clone(), next.clone());
        set.spawn(async move {
            let buf: Vec<u8> = (0..BS).map(|i| (i ^ w) as u8).collect();
            loop {
                let off = next.fetch_add(BS, std::sync::atomic::Ordering::Relaxed);
                if off >= bytes {
                    break;
                }
                s.write(off, &buf[..(bytes - off).min(BS) as usize], false).await.expect("fill write");
            }
        });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
    s.flush().await.expect("flush");
}

async fn run(s: &Arc<Session>, write: bool, qd: usize, secs: f64, bytes: u64) -> String {
    let blocks = (bytes / 4096).max(1);
    let deadline = Instant::now() + Duration::from_secs_f64(secs);
    let t0 = Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for w in 0..qd {
        let s = s.clone();
        set.spawn(async move {
            let mut r = rng(w as u64 + 1 + std::process::id() as u64 * 1000);
            let buf = vec![w as u8; 4096];
            let mut lat = Vec::new();
            while Instant::now() < deadline {
                let off = (r() % blocks) * 4096;
                let t = Instant::now();
                // A task per request, as ublk spawns one per tag request.
                let s2 = s.clone();
                let b2 = buf.clone();
                let res = tokio::spawn(async move {
                    if write {
                        s2.write(off, &b2, false).await.map(|_| ()).map_err(|e| format!("write: {e:?}"))
                    } else {
                        s2.read(off, 4096).await.map(|_| ()).map_err(|e| format!("read: {e:?}"))
                    }
                })
                .await
                .unwrap();
                if let Err(e) = res {
                    // Stop this worker on the first error (e.g. NoSpace) and report it
                    // instead of panicking: the harness then fails the job cleanly.
                    return (lat, Some(e));
                }
                lat.push(t.elapsed().as_micros() as u32);
            }
            (lat, None)
        });
    }
    let (mut lat, mut errors, mut first) = (Vec::new(), 0u64, String::new());
    while let Some(r) = set.join_next().await {
        let (l, e) = r.unwrap();
        lat.extend(l);
        if let Some(e) = e {
            errors += 1;
            if first.is_empty() {
                first = e;
            }
        }
    }
    let secs = t0.elapsed().as_secs_f64();
    lat.sort_unstable();
    let n = lat.len().max(1);
    let mean = lat.iter().map(|&x| x as f64).sum::<f64>() / n as f64;
    let p99 = lat.get(n * 99 / 100).copied().unwrap_or(0);
    let first = first.replace('\\', "\\\\").replace('"', "\\\"");
    format!(
        r#"{{"ops": {}, "secs": {secs:.3}, "lat_mean_us": {mean:.1}, "lat_p99_us": {p99}, "errors": {errors}, "first_error": "{first}"}}"#,
        lat.len()
    )
}

fn main() {
    let mut args = std::env::args().skip(1);
    let (meta, vol) = (args.next().expect("meta url"), args.next().expect("volume"));
    owfs_core::cpus::init_process();
    let workers = owfs_core::worker_threads(4); // as owfs-ublk
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .on_thread_start(owfs_core::cpus::worker_hook(workers))
        .enable_all()
        .build()
        .expect("runtime");
    let s = rt.block_on(async {
        let vols = Volumes::connect(&meta).await.expect("connect");
        Arc::new(Session::open(&vols, &vol, 64).await.expect("open"))
    });
    let ticker = {
        let s = s.clone();
        rt.spawn(async move {
            let mut t = tokio::time::interval(owfs_volume::session::RENEW_EVERY);
            loop {
                t.tick().await;
                s.tick().await;
            }
        })
    };
    println!("ready");
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("stdin");
        let w: Vec<&str> = line.split_whitespace().collect();
        let out = match w.as_slice() {
            ["fill", b] => {
                rt.block_on(fill(&s, b.parse().expect("bytes")));
                "ok".to_string()
            }
            ["run", rw, qd, secs, b] => rt.block_on(run(
                &s,
                *rw == "write",
                qd.parse().expect("qd"),
                secs.parse().expect("secs"),
                b.parse().expect("bytes"),
            )),
            ["quit"] | [] => break,
            _ => format!("error: unknown command {line:?}"),
        };
        println!("{out}");
    }
    ticker.abort();
    rt.block_on(async {
        let _ = s.flush().await;
        s.close().await;
    });
}
