//! owfs-chaos: power-loss testing tools (driven by
//! scripts/chaos/powerloss.sh; see docs/design-chaos.md).
//!
//! - `powerload`: format an in-process cluster on the given devices (the
//!   script's dm-log-writes devices), write and flush a volume from one
//!   writer, and after each acknowledged flush `k` put mark `ack-k` into
//!   every log. Records every write in an ops file.
//! - `replay`: rebuild a device from its log up to a cut point.
//! - `powerverify`: reopen the cluster from replayed devices and check that
//!   the volume holds everything acknowledged up to the cut.

use clap::{Parser, Subcommand};
use owfs_chaos::check::{decode, encode, Seen, BLOCK};
use owfs_chaos::logwrites::Log;
use owfs_chaos::workload::Rng;
use owfs_chaos::{ChaosCluster, Config};
use owfs_volume::session::{Session, RENEW_EVERY};
use owfs_volume::volume::{VolumeLayout, Volumes};
use serde::{Deserialize, Serialize};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Re-check a Jepsen history (`history-*.jsonl`) and print its violations.
    Check {
        history: PathBuf,
        /// Reader staleness bound in ms (tests/jepsen.rs READER_LAG).
        #[arg(long, default_value_t = 6500)]
        lag_ms: u64,
    },
    Powerload {
        #[arg(long, value_delimiter = ',')]
        meta: Vec<PathBuf>,
        #[arg(long, value_delimiter = ',')]
        cs: Vec<PathBuf>,
        /// dm device names (dmsetup) that get the marks.
        #[arg(long, value_delimiter = ',')]
        mark_devs: Vec<String>,
        #[arg(long, default_value = "stripes")]
        layout: String,
        #[arg(long, default_value_t = 20)]
        secs: u64,
        #[arg(long, default_value_t = 128)]
        blocks: u64,
        #[arg(long)]
        ops: PathBuf,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        #[arg(long, default_value_t = 17100)]
        port_base: u16,
    },
    Replay {
        #[arg(long)]
        log: String,
        #[arg(long)]
        target: String,
        /// Replay through this mark (default: everything).
        #[arg(long)]
        mark: Option<String>,
        /// Then this many more entries, but not past `--until` (a later
        /// mark's name).
        #[arg(long, default_value_t = 0)]
        extra: usize,
        #[arg(long)]
        until: Option<String>,
        /// Drop each write a volatile cache could still lose at the cut,
        /// with probability 1/2 (seeded).
        #[arg(long)]
        drop_unflushed: Option<u64>,
        /// Print entries between two marks and exit.
        #[arg(long)]
        count_to: Option<String>,
    },
    Powerverify {
        #[arg(long, value_delimiter = ',')]
        meta: Vec<PathBuf>,
        #[arg(long, value_delimiter = ',')]
        cs: Vec<PathBuf>,
        #[arg(long)]
        ops: PathBuf,
        /// The cut: devices replayed through mark ack-<k> (and possibly
        /// further, before ack-<k+1>).
        #[arg(long)]
        k: u64,
        #[arg(long, default_value_t = 128)]
        blocks: u64,
        #[arg(long, default_value_t = 17100)]
        port_base: u16,
    },
}

/// One line of the ops file.
#[derive(Serialize, Deserialize)]
#[serde(tag = "t")]
enum Rec {
    /// Write of `version` to `block` invoked (FUA or not).
    W { b: u64, v: u64, fua: bool },
    /// Flush `k` acknowledged and mark `ack-k` placed in every log.
    Ack { k: u64 },
}

fn cfg(port_base: u16, metas: usize, css: usize) -> Config {
    Config {
        metas,
        chunkservers: css,
        cs_port_base: Some(port_base),
        // A cluster restarted from a power cut must not wait on elections
        // longer than needed.
        ..Config::default()
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
        .with_writer(std::io::stderr)
        .init();
    match Args::parse().cmd {
        Cmd::Check { history, lag_ms } => {
            let events = owfs_chaos::check::History::load(&history).unwrap_or_else(|e| panic!("{}: {e}", history.display()));
            let rep = owfs_chaos::check::check(&events, std::time::Duration::from_millis(lag_ms));
            for v in &rep.violations {
                println!("{}", serde_json::to_string(v).unwrap());
            }
            eprintln!("{} events, {} violations", events.len(), rep.violations.len());
            std::process::exit(if rep.ok() { 0 } else { 1 })
        }
        Cmd::Powerload { meta, cs, mark_devs, layout, secs, blocks, ops, seed, port_base } => {
            powerload(meta, cs, mark_devs, &layout, secs, blocks, ops, seed, port_base).await
        }
        Cmd::Replay { log, target, mark, extra, until, drop_unflushed, count_to } => {
            replay(&log, &target, mark, extra, until, drop_unflushed, count_to)
        }
        Cmd::Powerverify { meta, cs, ops, k, blocks, port_base } => {
            std::process::exit(powerverify(meta, cs, ops, k, blocks, port_base).await)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn powerload(
    meta: Vec<PathBuf>,
    cs: Vec<PathBuf>,
    mark_devs: Vec<String>,
    layout: &str,
    secs: u64,
    blocks: u64,
    ops: PathBuf,
    seed: u64,
    port_base: u16,
) {
    let layout: VolumeLayout = layout.parse().expect("layout");
    let c = ChaosCluster::start_on(cfg(port_base, meta.len(), cs.len()), meta, cs, true).await;
    let vols = Volumes::connect(&c.meta_url()).await.unwrap();
    vols.create_with("v", blocks * BLOCK as u64 + (1 << 20), layout).await.unwrap();
    let s = Arc::new(Session::open(&vols, "v", 64).await.unwrap());
    let t = s.clone();
    let ticker = tokio::spawn(async move {
        loop {
            tokio::time::sleep(RENEW_EVERY).await;
            t.tick().await;
        }
    });
    let mut out = std::io::BufWriter::new(std::fs::File::create(&ops).unwrap());
    let mut rec = |r: Rec| {
        serde_json::to_writer(&mut out, &r).unwrap();
        out.write_all(b"\n").unwrap();
        out.flush().unwrap();
    };
    let mut rng = Rng::new(seed);
    let mut versions = vec![0u64; blocks as usize];
    let end = Instant::now() + Duration::from_secs(secs);
    let mut k = 0;
    while Instant::now() < end {
        for _ in 0..1 + rng.below(8) {
            let b = rng.below(blocks);
            versions[b as usize] += 1;
            let v = versions[b as usize];
            let fua = rng.below(10) == 0;
            rec(Rec::W { b, v, fua });
            s.write(b * BLOCK as u64, &encode(1, b, v, 1), fua).await.expect("write");
        }
        s.flush().await.expect("flush");
        k += 1;
        for d in &mark_devs {
            let st = std::process::Command::new("dmsetup")
                .args(["message", d, "0", "mark", &format!("ack-{k}")])
                .status()
                .expect("dmsetup");
            assert!(st.success(), "dmsetup message {d} mark failed");
        }
        rec(Rec::Ack { k });
    }
    ticker.abort();
    eprintln!("powerload: {k} flushes acknowledged");
    // No close: the power is about to go.
    std::mem::forget(s);
    std::process::exit(0);
}

fn replay(
    log: &str,
    target: &str,
    mark: Option<String>,
    extra: usize,
    until: Option<String>,
    drop_unflushed: Option<u64>,
    count_to: Option<String>,
) {
    let l = Log::open(log).expect("open log");
    let start = match &mark {
        Some(m) => l.mark(m).unwrap_or_else(|| panic!("{log}: no mark {m}")) + 1,
        None => l.entries.len(),
    };
    let limit = match until.as_deref().or(count_to.as_deref()) {
        Some(u) => l.mark(u).unwrap_or(l.entries.len()),
        None => l.entries.len(),
    };
    if count_to.is_some() {
        println!("{}", limit.saturating_sub(start));
        return;
    }
    let end = (start + extra).min(limit).max(start.min(l.entries.len()));
    let dropped: std::collections::HashSet<usize> = match drop_unflushed {
        Some(seed) => {
            let mut rng = Rng::new(seed);
            l.unflushed(0, end).into_iter().filter(|_| rng.below(2) == 0).collect()
        }
        None => Default::default(),
    };
    let f = std::fs::OpenOptions::new().write(true).open(target).expect("open target");
    l.replay(&f, end, |i| !dropped.contains(&i)).expect("replay");
    eprintln!("replay {log} -> {target}: {end} of {} entries, {} unflushed writes dropped", l.entries.len(), dropped.len());
}

async fn powerverify(meta: Vec<PathBuf>, cs: Vec<PathBuf>, ops: PathBuf, k: u64, blocks: u64, port_base: u16) -> i32 {
    // floor: versions as of ack k; max: last version written before ack k+1.
    let mut floor = vec![0u64; blocks as usize];
    let mut max = vec![0u64; blocks as usize];
    let mut acks = 0;
    for line in std::fs::read_to_string(&ops).unwrap().lines() {
        match serde_json::from_str::<Rec>(line).unwrap() {
            Rec::W { b, v, .. } => {
                if acks <= k {
                    max[b as usize] = v;
                }
                if acks < k {
                    floor[b as usize] = v;
                }
            }
            Rec::Ack { k: a } => acks = a,
        }
        if acks > k {
            break;
        }
    }
    let t = Instant::now();
    let c = ChaosCluster::start_on(cfg(port_base, meta.len(), cs.len()), meta, cs, false).await;
    let vols = match Volumes::connect(&c.meta_url()).await {
        Ok(v) => v,
        Err(e) => {
            eprintln!("VIOLATION k={k}: cluster unusable after power loss: {e}");
            return 1;
        }
    };
    let s = match tokio::time::timeout(Duration::from_secs(120), Session::open(&vols, "v", 64)).await {
        Ok(Ok(s)) => s,
        other => {
            eprintln!("VIOLATION k={k}: volume won't open after power loss: {:?}", other.map(|r| r.err().map(|e| e.to_string())));
            return 1;
        }
    };
    let mut bad = 0;
    for b in 0..blocks {
        let got = match tokio::time::timeout(Duration::from_secs(60), s.read(b * BLOCK as u64, BLOCK as u64)).await {
            Ok(Ok(d)) => decode(1, b, &d),
            other => {
                eprintln!("VIOLATION k={k} block {b}: unreadable: {:?}", other.map(|r| r.err().map(|e| e.to_string())));
                bad += 1;
                continue;
            }
        };
        let v = match got {
            Seen::Zero => 0,
            Seen::Version { version, .. } => version,
            Seen::Corrupt => {
                eprintln!("VIOLATION k={k} block {b}: corrupt");
                bad += 1;
                continue;
            }
        };
        let (lo, hi) = (floor[b as usize], max[b as usize]);
        if v < lo || v > hi {
            eprintln!("VIOLATION k={k} block {b}: version {v}, acknowledged {lo} (allowed {lo}..={hi})");
            bad += 1;
        }
    }
    // Also: the writer after power loss can write and flush again.
    let probe = s.write(0, &encode(1, 0, u64::MAX >> 1, 9), true).await;
    if let Err(e) = probe {
        eprintln!("VIOLATION k={k}: can't write after power loss: {e}");
        bad += 1;
    }
    eprintln!("powerverify k={k}: {} blocks, {bad} bad, {:.1}s", blocks, t.elapsed().as_secs_f64());
    std::mem::forget(s);
    drop(c);
    if bad == 0 {
        0
    } else {
        1
    }
}
