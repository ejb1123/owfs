//! D1 under load: a chunk server's drive starts reporting I/O errors while
//! the Jepsen workload runs; the manager (fsck's eject policy) ejects it and
//! drains it, while another chunk server dies mid-drain and the writer
//! crashes. Then the ejected node and two more are lost. Every acknowledged
//! write must read back, readers stay within their staleness bound
//! (durability.md 3b).

use owfs_chaos::check::{check, History, Op};
use owfs_chaos::workload::{final_read, Workload, WorkloadConfig};
use owfs_chaos::{ChaosCluster, Config};
use owfs_manager::{EjectConfig, Manager, ManagerConfig};
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::Arc;
use std::time::Duration;

/// As in tests/jepsen.rs: READER_STALE_MAX + the 1 s refresh + slack.
const READER_LAG: Duration = Duration::from_millis(5000 + 1000 + 500);
const FAILING: usize = 3;
const LOST_MID_DRAIN: usize = 5;

async fn eject_under_load(test: &str, layout: VolumeLayout) {
    let _g = owfs_fault::serial();
    owfs_client::set_write_patience(Duration::from_secs(20));
    let c = ChaosCluster::start(Config { chunkservers: 8, ..Default::default() }).await;
    let meta = c.meta_url();
    let wcfg = WorkloadConfig { seed: 1, ..Default::default() };
    Volumes::connect(&meta).await.unwrap().create_with(&wcfg.name, wcfg.blocks * 4096 + (1 << 20), layout).await.unwrap();
    let h = Arc::new(History::new());
    let w = Workload::start(meta.clone(), wcfg.clone(), h.clone());

    let mcfg = ManagerConfig { down_out: Duration::from_secs(600), orphan_grace: Duration::ZERO, max_moves: 1000, ..Default::default() };
    let mut m = Manager::connect(&meta, mcfg).await.expect("manager");
    m.set_eject_config(EjectConfig { enabled: true, min_gap: Duration::from_secs(60), ..Default::default() });
    let mut now = 1000;
    let r = m.eject_pass_at(now).await.expect("first eject pass");
    assert!(r.ejected.is_none() && r.faulty.is_empty(), "healthy cluster judged: {r:?}");
    // The manager knows nodes by id; find the failing drive's by serial.
    let serial = format!("CHAOS{FAILING:04}");
    let node = c
        .meta_client()
        .config()
        .await
        .unwrap()
        .nodes
        .into_iter()
        .find(|n| n.drive.as_ref().and_then(|d| d.serial.as_deref()) == Some(serial.as_str()))
        .unwrap_or_else(|| panic!("no node with drive {serial}"))
        .id;

    tokio::time::sleep(Duration::from_secs(3)).await;
    h.note(format!("drive of cs{FAILING} (node {node}) reports I/O errors"));
    c.drive(FAILING).set_io_errors(50);
    let mut ejected = false;
    for _ in 0..10 {
        now += 10;
        let r = m.eject_pass_at(now).await.expect("eject pass");
        if let Some((id, _)) = &r.ejected {
            assert_eq!(*id, node, "ejected the wrong node: {r:?}");
            ejected = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(ejected, "failing drive never ejected");
    h.note(format!("node {node} ejected"));

    // Drain under load; lose another chunk server and crash the writer meanwhile.
    let mut drained = false;
    let mut last = None;
    let t0 = std::time::Instant::now();
    for round in 0.. {
        if t0.elapsed() > Duration::from_secs(180) {
            break;
        }
        match round {
            1 => {
                h.note(format!("kill cs{LOST_MID_DRAIN} mid-drain"));
                c.kill_cs(LOST_MID_DRAIN);
            }
            2 => {
                h.note("crash writer");
                w.crash_writer();
            }
            6 => {
                h.note(format!("restart cs{LOST_MID_DRAIN}"));
                c.restart_cs(LOST_MID_DRAIN).await;
            }
            _ => {}
        }
        match m.drain_pass().await {
            Ok(d) if d.remaining == 0 && round > 6 => {
                drained = true;
                break;
            }
            Ok(d) => {
                if last.as_ref() != Some(&d) {
                    eprintln!("{test}: {:.1}s drain pass {round}: {d:?}", t0.elapsed().as_secs_f64());
                    let mc = c.meta_client();
                    if let Ok(cfg) = mc.config().await {
                        let st: Vec<String> = cfg.nodes.iter().map(|n| format!("{}:{:?}{}", n.id, n.state, if n.draining { "/draining" } else { "" })).collect();
                        eprintln!("{test}:   nodes {}", st.join(" "));
                    }
                    if let Ok(logs) = mc.seglogs().await {
                        for (ino, seg) in logs {
                            let on: Vec<String> = seg.epochs.iter().filter(|(_, n)| n.contains(&node)).map(|(e, n)| format!("{e}{n:?}")).collect();
                            eprintln!("{test}:   ino {ino}: {} epochs, on node {node}: {}", seg.epochs.len(), on.join(" "));
                        }
                    }
                }
                last = Some(d);
            }
            Err(e) => eprintln!("{test}: drain pass {round}: {e}"),
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(drained, "ejected node never drained in 180 s; last pass: {last:?}");
    let mut removed = false;
    for _ in 0..5 {
        now += 10;
        let r = m.eject_pass_at(now).await.expect("eject pass after drain");
        if r.removed.contains(&node) {
            removed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(removed, "drained node never removed");
    h.note(format!("node {node} removed"));

    // Keep writing on the shrunk cluster for a bit, then stop.
    tokio::time::sleep(Duration::from_secs(3)).await;
    w.stop().await;
    tokio::time::sleep(READER_LAG).await;

    // 1. Nothing acknowledged lost: the removed node stopped, all others up.
    c.kill_cs(FAILING);
    h.note("killed cs3 (removed)");
    let unreadable = final_read(&meta, &wcfg, &h).await;

    // 2. Full redundancy restored once the manager has run (repair fills in
    //    segments acknowledged degraded while cs5 was down): lose m = 2 more.
    for _ in 0..3 {
        let _ = m.health_pass().await;
        let r = m.repair_pass().await;
        let sc = m.scrub_pass().await;
        eprintln!("{test}: repair {r:?}; scrub {sc:?}");
    }
    c.kill_cs(0);
    c.kill_cs(1);
    h.note("killed cs0, cs1");
    let after_loss = {
        let (meta, wcfg) = (meta.clone(), wcfg.clone());
        // Values were checked in step 1; this is about availability.
        tokio::spawn(async move { final_read(&meta, &wcfg, &History::new()).await }).await
    };

    let log: Vec<String> = h
        .events()
        .iter()
        .filter_map(|e| match &e.op {
            Op::Nemesis { what } => Some(format!("{:.1}s {what}", e.invoke as f64 / 1e6)),
            _ => None,
        })
        .collect();
    eprintln!("{test}: {}", log.join("; "));
    let rep = check(&h.events(), READER_LAG);
    eprintln!(
        "{test}: writes ok {} / unknown {}, reads ok {} / failed {}, flushes ok {}, writer crashes {}",
        rep.writes_ok, rep.writes_info, rep.reads_ok, rep.reads_failed, rep.flushes_ok, rep.crashes
    );
    if !rep.ok() || !unreadable.is_empty() {
        let path = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("history-eject-{test}.jsonl"));
        h.dump(&path).unwrap();
        for v in rep.violations.iter().take(20) {
            eprintln!("VIOLATION {v:?}");
        }
        panic!(
            "{test}: {} violations, {} blocks unreadable with all remaining nodes up (data loss); history in {}",
            rep.violations.len(),
            unreadable.len(),
            path.display()
        );
    }
    assert!(rep.writes_ok > 0 && rep.reads_ok > 0, "workload made no progress");
    match after_loss {
        Ok(u) if u.is_empty() => {}
        Ok(u) => panic!("{test}: nothing lost with all nodes up, but after repair and losing cs0+cs1, {} blocks unreadable (durability.md 1d)", u.len()),
        Err(e) => panic!("{test}: nothing lost with all nodes up, but after repair and losing cs0+cs1 the volume won't open (durability.md 1d): {e}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn stripes_eject_failing_drive_under_load() {
    eject_under_load("stripes", VolumeLayout::Stripes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "known bugs: degraded segments never repaired (durability.md 1d), breaker stuck after a dropped probe can stall the drain (4b)"]
async fn segments_eject_failing_drive_under_load() {
    eject_under_load("segments", VolumeLayout::Segments).await;
}
