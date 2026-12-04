//! Jepsen-style runs: concurrent clients on a volume while the nemesis
//! kills, partitions and slows nodes; then every read in the history is
//! checked (check.rs) and the volume is read back in full.
//!
//! `OWFS_SEED` picks the schedule (default 1), `OWFS_CHAOS_SECS` the run
//! length (default 30). A failing run writes its history to
//! `$OWFS_CHAOS_HISTORY` (default target/tmp) as `history-<test>-<seed>.jsonl`.

use owfs_chaos::check::{check, History};
use owfs_chaos::nemesis::{heal_all, Fault, Nemesis, NemesisConfig};
use owfs_chaos::workload::{final_read, Workload, WorkloadConfig};
use owfs_chaos::{ChaosCluster, Config};
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::Arc;
use std::time::Duration;

/// How far behind a live reader (a non-writer session) may be (main's
/// rule, 2026-12-03): at most `READER_STALE_MAX` (5 s) past its last
/// successful refresh, after which its reads must fail; refreshes are about
/// 1 s apart; plus scheduling slack.
const READER_LAG: Duration = Duration::from_millis(5000 + 1000 + 500);

fn env_u64(k: &str, d: u64) -> u64 {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

async fn run(test: &str, cluster_cfg: Config, layout: VolumeLayout, faults: Vec<Fault>) {
    let _g = owfs_fault::serial();
    owfs_client::set_write_patience(Duration::from_secs(20));
    let seed = env_u64("OWFS_SEED", 1);
    let secs = env_u64("OWFS_CHAOS_SECS", 30);
    let c = ChaosCluster::start(cluster_cfg).await;
    let meta = c.meta_url();
    let wcfg = WorkloadConfig { seed, ..Default::default() };
    Volumes::connect(&meta).await.unwrap().create_with(&wcfg.name, wcfg.blocks * 4096 + (1 << 20), layout).await.unwrap();

    let h = Arc::new(History::new());
    let w = Arc::new(Workload::start(meta.clone(), wcfg.clone(), h.clone()));
    let ncfg = NemesisConfig { faults, seed, ..Default::default() };
    let n = Nemesis::start(c.clone(), ncfg, h.clone(), w.clone());
    tokio::time::sleep(Duration::from_secs(secs)).await;
    n.stop().await;
    Arc::try_unwrap(w).ok().expect("workload handle").stop().await;
    heal_all(&c).await;
    // Past the readers' staleness window: the final read must see the floor.
    tokio::time::sleep(READER_LAG).await;
    let unreadable = final_read(&meta, &wcfg, &h).await;

    let faults: Vec<String> = h
        .events()
        .iter()
        .filter_map(|e| match &e.op {
            owfs_chaos::check::Op::Nemesis { what } if what != "heal" => Some(format!("{:.1}s {what}", e.invoke as f64 / 1e6)),
            _ => None,
        })
        .collect();
    eprintln!("{test} seed {seed}: nemesis: {}", faults.join("; "));
    let rep = check(&h.events(), READER_LAG);
    eprintln!(
        "{test} seed {seed}: writes ok {} / unknown {}, reads ok {} / failed {}, flushes ok {} / failed {}, writer crashes {}",
        rep.writes_ok, rep.writes_info, rep.reads_ok, rep.reads_failed, rep.flushes_ok, rep.flushes_failed, rep.crashes
    );
    if !rep.ok() || !unreadable.is_empty() {
        // Kept under target/ (survives reboots; /tmp is tmpfs on the server).
        let dir = std::env::var_os("OWFS_CHAOS_HISTORY").map(std::path::PathBuf::from).unwrap_or_else(|| env!("CARGO_TARGET_TMPDIR").into());
        let path = dir.join(format!("history-{test}-{seed}.jsonl"));
        h.dump(&path).unwrap();
        for v in rep.violations.iter().take(20) {
            eprintln!("VIOLATION {v:?}");
        }
        let final_id = u32::MAX - 1;
        let (fin, wr) = (
            rep.violations.iter().filter(|v| v.session == final_id).count(),
            rep.violations.iter().filter(|v| v.writer).count(),
        );
        panic!(
            "{test} seed {seed}: {} violations ({wr} by the writer, {fin} in the final read, {} by live readers), {} blocks unreadable after healing; history in {}",
            rep.violations.len(),
            rep.violations.len() - wr - fin,
            unreadable.len(),
            path.display()
        );
    }
    assert!(rep.writes_ok > 0 && rep.reads_ok > 0, "workload made no progress");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stripes_under_nemesis() {
    run("stripes", Config::default(), VolumeLayout::Stripes, NemesisConfig::default().faults).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn segments_under_nemesis() {
    run("segments", Config::default(), VolumeLayout::Segments, NemesisConfig::default().faults).await;
}

/// 2 servers (3 chunk servers each) + a witness, 2+2 layout with at most
/// 2 shards per server: server partitions with the witness and the clients
/// on either side, and whole-server crashes (resil's small clusters).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_servers_and_witness() {
    for layout in [VolumeLayout::Stripes, VolumeLayout::Segments] {
        let mut cfg = Config::servers(2, 3, 1);
        cfg.layout = owfs_meta::fs::Layout { data: 2, parity: 2, chunk_size: 16384 };
        run(
            &format!("2srv-witness-{layout:?}"),
            cfg,
            layout,
            vec![Fault::PartitionServers, Fault::KillServer, Fault::KillMetaLeader, Fault::CrashWriter],
        )
        .await;
    }
}
