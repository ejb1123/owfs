//! Redundancy after a degraded acknowledgement (durability.md 1d).
//!
//! A segment acknowledged at k+1 of k+m (one node briefly down) has one
//! shard less than promised; the writer closes that epoch and says "repair
//! fills this one in". Once the node is back and the manager has run its
//! passes, the segment must survive m more node losses again.
//!
//! 6 chunk servers, 4+2: every node holds one shard of every segment.

use owfs_chaos::check::{decode, encode, Seen, BLOCK};
use owfs_chaos::{ChaosCluster, Config};
use owfs_manager::{Manager, ManagerConfig};
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::time::Duration;

/// Read block `b` with a fresh session; `Err` says why it's unavailable.
async fn read_fresh(vols: &Volumes, b: u64) -> Result<Seen, String> {
    let s = match tokio::time::timeout(Duration::from_secs(60), Session::open(vols, "v", 16)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => return Err(format!("open: {e}")),
        Err(_) => return Err("open timed out".into()),
    };
    let r = tokio::time::timeout(Duration::from_secs(60), s.read(b * BLOCK as u64, BLOCK as u64)).await;
    let out = match r {
        Ok(Ok(d)) => Ok(decode(1, b, &d)),
        Ok(Err(e)) => Err(format!("read: {e}")),
        Err(_) => Err("read timed out".into()),
    };
    s.close().await;
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "known bug: degraded segments/epochs are never repaired (durability.md 1d)"]
async fn segments_degraded_ack_is_repaired_after_the_node_returns() {
    let _g = owfs_fault::serial();
    owfs_client::set_write_patience(Duration::from_secs(3));
    let c = ChaosCluster::start(Config::default()).await;
    let meta = c.meta_url();
    let vols = Volumes::connect(&meta).await.unwrap();
    vols.create_with("v", 4 << 20, VolumeLayout::Segments).await.unwrap();

    let s = Session::open(&vols, "v", 16).await.unwrap();
    s.write(0, &encode(1, 0, 1, 1), true).await.unwrap();
    eprintln!("step: block 0 acked on all shards; cs5 down");
    c.kill_cs(5);
    s.write(BLOCK as u64, &encode(1, 1, 2, 1), true).await.expect("acknowledged at k+1");
    eprintln!("step: block 1 acked at k+1 (degraded); cs5 back");
    c.restart_cs(5).await;
    s.write(2 * BLOCK as u64, &encode(1, 2, 3, 1), true).await.expect("write after cs5 is back");
    s.close().await;

    // The session is closed: its newest epoch is idle at once.
    let mcfg = ManagerConfig { down_out: Duration::from_secs(600), orphan_grace: Duration::ZERO, max_moves: 1000, newest_idle: Duration::ZERO, ..Default::default() };
    let mut m = Manager::connect(&meta, mcfg).await.expect("manager");
    for pass in 0..3 {
        let h = m.health_pass().await;
        let r = m.repair_pass().await;
        let sc = m.scrub_pass().await;
        eprintln!("step: manager pass {pass}: health {h:?}; repair {r:?}; scrub {sc:?}");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(read_fresh(&vols, 1).await, Ok(Seen::Version { version: 2, session: 1 }), "all nodes up");

    eprintln!("step: losing cs0 and cs1 (m = 2)");
    c.kill_cs(0);
    c.kill_cs(1);
    assert_eq!(
        read_fresh(&vols, 1).await,
        Ok(Seen::Version { version: 2, session: 1 }),
        "a segment acknowledged degraded is still one shard short after the node returned and the manager ran: two more losses lose it"
    );
}
