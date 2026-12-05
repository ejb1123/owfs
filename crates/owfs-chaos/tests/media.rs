//! Media lies (durability.md 7, WEKA's W1): a chunk server whose drive
//! serves an older version of a chunk, or another chunk's data, with valid
//! CRCs, or acknowledges a write it never made. The client must detect it
//! (stripes: the shard CRCs recorded at commit; segments: the summaries'
//! per-block tags) and decode from the other shards: correct data, or
//! unavailable past parity, never the lie.
//!
//! 6 chunk servers and 4+2: every node holds one shard of every stripe and
//! segment. Failpoints (owfs-chunkserver store, per node by thread name):
//! `chunk.read.stale`, `chunk.read.misdirect`, `chunk.write.lost`,
//! `chunk.io.error`.

use owfs_chaos::check::{decode, encode, Seen, BLOCK};
use owfs_chaos::{ChaosCluster, Config};
use owfs_fault::{Action, Rule};
use owfs_manager::{Manager, ManagerConfig};
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::time::Duration;

/// Blocks written: several stripes (16 blocks each) and segments, so every
/// node has neighbouring chunks to misdirect to.
const BLOCKS: u64 = 192;

async fn setup(layout: VolumeLayout) -> (ChaosCluster, Volumes) {
    owfs_client::set_write_patience(Duration::from_secs(5));
    let c = ChaosCluster::start(Config::default()).await;
    let vols = Volumes::connect(&c.meta_url()).await.unwrap();
    vols.create_with("v", 4 << 20, layout).await.unwrap();
    (c, vols)
}

/// Write version `v` of blocks `from..to` (session 1), flushed, closed.
async fn write_all(vols: &Volumes, from: u64, to: u64, v: u64) {
    let s = Session::open(vols, "v", 16).await.unwrap();
    for b in from..to {
        s.write(b * BLOCK as u64, &encode(1, b, v, 1), false).await.unwrap();
    }
    s.flush().await.unwrap();
    s.close().await;
}

/// Read blocks `0..BLOCKS` with a fresh session: Ok(what each holds), or
/// Err if unavailable.
async fn read_all(vols: &Volumes) -> Result<Vec<Seen>, String> {
    let s = tokio::time::timeout(Duration::from_secs(60), Session::open(vols, "v", 16))
        .await
        .map_err(|_| "open timed out".to_string())?
        .map_err(|e| format!("open: {e}"))?;
    let r = tokio::time::timeout(Duration::from_secs(120), s.read(0, BLOCKS * BLOCK as u64)).await;
    s.close().await;
    let d = r.map_err(|_| "read timed out".to_string())?.map_err(|e| format!("read: {e}"))?;
    Ok((0..BLOCKS).map(|b| decode(1, b, &d[b as usize * BLOCK..(b as usize + 1) * BLOCK])).collect())
}

/// Every block must be `want(b)`; `allow_unavailable` past parity.
fn check(what: &str, got: Result<Vec<Seen>, String>, want: impl Fn(u64) -> Seen, allow_unavailable: bool) {
    match got {
        Ok(seen) => {
            let bad: Vec<_> = seen.iter().enumerate().filter(|(b, s)| **s != want(*b as u64)).take(5).collect();
            assert!(bad.is_empty(), "{what}: served wrong data (block, seen): {bad:?}; want e.g. {:?}", want(bad[0].0 as u64));
        }
        Err(e) if allow_unavailable => eprintln!("{what}: unavailable ({e}), allowed"),
        Err(e) => panic!("{what}: unavailable within parity: {e}"),
    }
}

fn lie(point: &'static str, node: usize) {
    owfs_fault::cfg(point, Rule::new(Action::Error).node(format!("cs{node}.")));
}

/// Reads from up to m lying nodes decode around them; past m, unavailable
/// but never wrong. `many`: also the 2-liar and 3-bad-node stages.
async fn lying_reads(layout: VolumeLayout, many: bool) {
    let _g = owfs_fault::serial();
    let (c, vols) = setup(layout).await;
    // Version 1, then version 2 over it: stripe nodes may still hold the
    // version-1 shards a stale read serves.
    write_all(&vols, 0, BLOCKS, 1).await;
    write_all(&vols, 0, BLOCKS, 2).await;
    let v2 = |_| Seen::Version { version: 2, session: 1 };
    check(&format!("{layout:?} honest"), read_all(&vols).await, v2, false);

    lie("chunk.read.misdirect", 0);
    check(&format!("{layout:?} cs0 misdirects"), read_all(&vols).await, v2, false);
    assert!(owfs_fault::fired("chunk.read.misdirect") > 0, "misdirect never fired");
    if !many {
        owfs_fault::clear();
        check(&format!("{layout:?} healed"), read_all(&vols).await, v2, false);
        return;
    }

    lie("chunk.read.stale", 1);
    check(&format!("{layout:?} cs0 misdirects, cs1 stale"), read_all(&vols).await, v2, false);
    eprintln!("{layout:?}: stale fired {} times", owfs_fault::fired("chunk.read.stale"));

    // A third bad node (EIO): only 3 honest shards of 6, k = 4.
    lie("chunk.io.error", 2);
    check(&format!("{layout:?} cs0 misdirects, cs1 stale, cs2 EIO"), read_all(&vols).await, v2, true);

    owfs_fault::clear();
    check(&format!("{layout:?} healed"), read_all(&vols).await, v2, false);
    drop(c);
}

// VIOLATED (durability.md 7a): partial-stripe reads (`StripeCache::load_part`,
// `read_range_degraded`) take range reads as they come, checked only against
// the CRCs the lying drive stores with them; only whole-stripe reads check
// the CRCs recorded at commit. One misdirecting node serves another stripe's
// blocks. → stripes.
#[ignore = "7a: stripe range reads skip the W1 shard CRC check (stripes)"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripes_lying_reads_are_detected() {
    lying_reads(VolumeLayout::Stripes, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_one_lying_node_is_detected() {
    lying_reads(VolumeLayout::Segments, false).await;
}

// VIOLATED, intermittent (durability.md 7c; ~1 in 10 under CPU load): with
// two lying nodes, a block whose first read came degraded through a liar
// other than its data shard is reported "fails its integrity tag and no k
// shards rebuild it (data lost)": `rebuild_block` only tries leaving out the
// slot's data shard (plus one other), not every pair. → readpath.
#[ignore = "7c: segment rebuild_block gives up with 2 liars when the data shard is honest (readpath)"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_two_lying_nodes_are_detected() {
    lying_reads(VolumeLayout::Segments, true).await;
}

/// A node acknowledges writes it never made. Reads decode around the hole;
/// once the manager has run, the redundancy is back: losing m = 2 other
/// nodes still reads everything.
async fn lost_writes(layout: VolumeLayout) {
    let _g = owfs_fault::serial();
    let (c, vols) = setup(layout).await;
    write_all(&vols, 0, BLOCKS, 1).await;
    lie("chunk.write.lost", 5);
    write_all(&vols, 0, BLOCKS, 2).await;
    assert!(owfs_fault::fired("chunk.write.lost") > 0, "lost write never fired");
    owfs_fault::clear();
    let v2 = |_| Seen::Version { version: 2, session: 1 };
    check(&format!("{layout:?} cs5 lost its writes"), read_all(&vols).await, v2, false);

    let mcfg = ManagerConfig { down_out: Duration::from_secs(600), orphan_grace: Duration::ZERO, max_moves: 1000, newest_idle: Duration::ZERO, ..Default::default() };
    let mut m = Manager::connect(&c.meta_url(), mcfg).await.expect("manager");
    for pass in 0..3 {
        let h = m.health_pass().await;
        let r = m.repair_pass().await;
        let sc = m.scrub_pass().await;
        eprintln!("{layout:?}: manager pass {pass}: health {h:?}; repair {r:?}; scrub {sc:?}");
    }
    c.kill_cs(0);
    c.kill_cs(1);
    check(&format!("{layout:?} after repair, cs0+cs1 lost"), read_all(&vols).await, v2, false);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripes_lost_writes_are_repaired() {
    lost_writes(VolumeLayout::Stripes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_lost_writes_are_repaired() {
    lost_writes(VolumeLayout::Segments).await;
}
