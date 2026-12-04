//! Metadata operation rate: in-process metadata servers (standalone and a
//! 3-server Raft group, real HTTP between them, journals on image files)
//! driven through `MetaClient` by `CONC` concurrent workers.
//!
//! ```text
//! cargo run --release -p owfs-manager --example metabench
//! ```
//!
//! Ops: `create` (a new file per op; every mutation is one journaled Raft
//! entry), `lookup` and `getattr` (leader reads: no journal), `lease`
//! (write-lease renewal: leader memory only), `epoch` (`EpochStart` on a
//! segment volume: what a writer does every 256 segments or on a failed
//! shard write), `commit` (`CommitStripes` of one stripe: a stripe-volume
//! write-back). Each op runs at queue depth `CONC` (throughput) and at 1
//! (latency: for mutations, the Raft commit latency seen by a client).
//!
//! Env: `DIR` (journal images; default a temp dir; put it on an NVMe-backed
//! filesystem to include real fsync latency), `SECS` (3), `CONC` (64),
//! `REPLICAS` (comma list, default `1,3`), `OPS` (comma list, default all).

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_client::meta::MetaClient;
use owfs_meta::fs::{Layout, StripeWrite, ROOT};
use owfs_meta::raft::{RaftConfig, Role};
use owfs_meta::MetaService;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

fn env<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

const L: Layout = Layout { data: 3, parity: 2, chunk_size: 65536 };

/// Start `n` metadata servers on the current runtime; returns the client
/// URL list (leader first once elected) and the services.
async fn start(n: usize, dir: &std::path::Path) -> (String, Vec<Arc<MetaService>>) {
    let mut listeners = Vec::new();
    for _ in 0..n {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let peers: Vec<String> = listeners.iter().map(|l| format!("http://{}", l.local_addr().unwrap())).collect();
    let mut svcs = Vec::new();
    for (i, l) in listeners.into_iter().enumerate() {
        let dev = dir.join(format!("meta{n}-{i}.img"));
        let _ = std::fs::remove_file(&dev);
        let io = IoEngine::start(FileDevice::create_image(&dev, 512 << 20).unwrap(), IoOptions::default()).unwrap();
        let cfg = if n == 1 { RaftConfig::standalone() } else { RaftConfig::cluster(i as u32, peers.clone()) };
        let svc = MetaService::start(io, L, cfg, true).await.unwrap();
        let router = owfs_meta::router(svc.clone());
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        svcs.push(svc);
    }
    // Wait for a leader that serves reads, then register chunk servers and
    // raise the feature level (segment volumes need level 3).
    let deadline = Instant::now() + Duration::from_secs(20);
    let leader = loop {
        let l = (0..n).find(|&i| svcs[i].status().role == Role::Leader);
        if let Some(l) = l {
            if svcs[l].config().await.is_ok() {
                break l;
            }
        }
        assert!(Instant::now() < deadline, "no leader");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let mut urls = vec![peers[leader].clone()];
    urls.extend(peers.iter().enumerate().filter(|(i, _)| *i != leader).map(|(_, p)| p.clone()));
    let meta = MetaClient::new(&urls.join(",")).unwrap();
    for i in 0..6 {
        meta.add_node(&format!("http://127.0.0.1:{}", 1 + i)).await.unwrap();
    }
    meta.raise_level(None).await.unwrap();
    (urls.join(","), svcs)
}

struct Stats {
    ops: u64,
    errors: u64,
    secs: f64,
    lat: Vec<u32>,
}

/// `conc` workers calling `op(worker, i)` for `secs`.
async fn drive<F, Fut>(conc: usize, secs: f64, op: F) -> Stats
where
    F: Fn(usize, u64) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = bool> + Send,
{
    let op = Arc::new(op);
    let stop = Arc::new(AtomicBool::new(false));
    let errors = Arc::new(AtomicU64::new(0));
    let t0 = Instant::now();
    let mut set = tokio::task::JoinSet::new();
    for w in 0..conc {
        let (op, stop, errors) = (op.clone(), stop.clone(), errors.clone());
        set.spawn(async move {
            let mut lat = Vec::new();
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let t = Instant::now();
                if op(w, i).await {
                    lat.push(t.elapsed().as_micros() as u32);
                } else {
                    errors.fetch_add(1, Ordering::Relaxed);
                }
                i += 1;
            }
            lat
        });
    }
    tokio::time::sleep(Duration::from_secs_f64(secs)).await;
    stop.store(true, Ordering::Relaxed);
    let mut lat = Vec::new();
    while let Some(r) = set.join_next().await {
        lat.extend(r.unwrap());
    }
    Stats { ops: lat.len() as u64, errors: errors.load(Ordering::Relaxed), secs: t0.elapsed().as_secs_f64(), lat }
}

fn report(replicas: usize, name: &str, conc: usize, mut st: Stats) {
    st.lat.sort_unstable();
    let p = |q: f64| st.lat.get(((st.lat.len() as f64 * q) as usize).min(st.lat.len().saturating_sub(1))).copied().unwrap_or(0);
    println!(
        "replicas {replicas}  {name:<8} qd{conc:<4} {:>9.0} ops/s   p50 {:>6} us  p99 {:>7} us  errors {}",
        st.ops as f64 / st.secs,
        p(0.5),
        p(0.99),
        st.errors
    );
}

async fn bench(replicas: usize, dir: &std::path::Path, secs: f64, conc: usize, ops: &[String]) {
    let (url, _svcs) = start(replicas, dir).await;
    let meta = MetaClient::new(&url).unwrap();
    let has = |o: &str| ops.iter().any(|x| x == o);
    let tag = Arc::new(AtomicU64::new(0));

    // Fixtures: a file to look up, one segment volume per worker, one
    // stripe file per worker.
    let file = meta.create(ROOT, "lookup-me", 0o644).await.unwrap().inode.unwrap().ino;
    let mut segs = Vec::new();
    let mut files = Vec::new();
    for w in 0..conc {
        let ino = meta.create(ROOT, &format!("seg-{w}"), 0o600).await.unwrap().inode.unwrap().ino;
        meta.seg_init(ino).await.unwrap();
        segs.push(ino);
        files.push(meta.create(ROOT, &format!("stripes-{w}"), 0o600).await.unwrap().inode.unwrap().ino);
    }
    let (segs, files) = (Arc::new(segs), Arc::new(files));

    for qd in [conc, 1] {
        if has("create") {
            let (m, tag) = (meta.clone(), tag.clone());
            let st = drive(qd, secs, move |w, i| {
                let (m, t) = (m.clone(), tag.fetch_add(1, Ordering::Relaxed));
                async move { m.create(ROOT, &format!("f-{w}-{i}-{t}"), 0o644).await.is_ok() }
            })
            .await;
            report(replicas, "create", qd, st);
        }
        if has("lookup") {
            let m = meta.clone();
            let st = drive(qd, secs, move |_, _| {
                let m = m.clone();
                async move { m.lookup(ROOT, "lookup-me").await.is_ok() }
            })
            .await;
            report(replicas, "lookup", qd, st);
        }
        if has("getattr") {
            let m = meta.clone();
            let st = drive(qd, secs, move |_, _| {
                let m = m.clone();
                async move { m.inode(file).await.is_ok() }
            })
            .await;
            report(replicas, "getattr", qd, st);
        }
        if has("lease") {
            let (m, segs) = (meta.clone(), segs.clone());
            let st = drive(qd, secs, move |w, _| {
                let (m, ino) = (m.clone(), segs[w]);
                async move { m.lease_acquire(ino, &format!("bench-{w}"), true).await.is_ok() }
            })
            .await;
            report(replicas, "lease", qd, st);
        }
        if has("epoch") {
            let (m, segs) = (meta.clone(), segs.clone());
            let st = drive(qd, secs, move |w, i| {
                let (m, ino) = (m.clone(), segs[w]);
                let nodes: Vec<u32> = (0..5).map(|j| ((i as u32) + j) % 6).collect();
                async move { m.epoch_start(ino, nodes, None).await.is_ok() }
            })
            .await;
            report(replicas, "epoch", qd, st);
        }
        if has("commit") {
            let (m, files) = (meta.clone(), files.clone());
            let st = drive(qd, secs, move |w, i| {
                let (m, ino) = (m.clone(), files[w]);
                async move {
                    let w = StripeWrite { stripe: i % 16, version: i + 1, nodes: (0..5).map(|j| ((i as u32) + j) % 6).collect(), crcs: Vec::new() };
                    let req = owfs_meta::CommitReq { ino, stripes: vec![w], size: Some(1 << 30), ..Default::default() };
                    m.commit(req).await.is_ok()
                }
            })
            .await;
            report(replicas, "commit", qd, st);
        }
    }
}

fn main() {
    let secs = env("SECS", 3.0);
    let conc = env("CONC", 64);
    let replicas: Vec<usize> = std::env::var("REPLICAS")
        .unwrap_or_else(|_| "1,3".into())
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect();
    let ops: Vec<String> = std::env::var("OPS")
        .unwrap_or_else(|_| "create,lookup,getattr,lease,epoch,commit".into())
        .split(',')
        .map(|s| s.trim().to_string())
        .collect();
    let tmp = tempfile::tempdir().unwrap();
    let dir = std::env::var("DIR").map(std::path::PathBuf::from).unwrap_or_else(|_| tmp.path().to_path_buf());
    let dir = dir.join(format!("metabench-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    println!("metadata op rate: {conc} concurrent clients (then 1), {secs} s per op, journals in {}", dir.display());
    for r in replicas {
        // A fresh runtime (and cluster) per replica count.
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
        rt.block_on(bench(r, &dir, secs, conc, &ops));
        rt.shutdown_background();
    }
    let _ = std::fs::remove_dir_all(&dir);
    std::process::exit(0);
}
