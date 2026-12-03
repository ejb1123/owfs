//! The k+1 acknowledgement (durability.md, assumption 1).
//!
//! Segment volumes acknowledge a segment once k+1 of its k+m shards are
//! durable; stripe volumes acknowledge a synced write once 2 of 3
//! write-ahead-log copies are. Lose more right after the ack, before any
//! repair: the data may become unavailable, but a read must never return
//! wrong or zeroed data, and once enough nodes return it must read back.
//!
//! 6 chunk servers and 4+2 stripes/segments: every node holds one shard of
//! every stripe and segment, so "which nodes hold this" is known.

use owfs_chaos::check::{decode, encode, Seen, BLOCK};
use owfs_chaos::{ChaosCluster, Config, Mode, Process};
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::Arc;
use std::time::Duration;

async fn setup(layout: VolumeLayout) -> (ChaosCluster, Volumes) {
    owfs_client::set_write_patience(Duration::from_secs(3));
    let cluster = ChaosCluster::start(Config::default()).await;
    let vols = Volumes::connect(&cluster.meta_url()).await.unwrap();
    vols.create_with("v", 4 << 20, layout).await.unwrap();
    (cluster, vols)
}

/// Read block `b` with a fresh session; `None` if unavailable (any error).
async fn read_fresh(vols: &Volumes, b: u64) -> Option<Seen> {
    let s = match tokio::time::timeout(Duration::from_secs(60), Session::open(vols, "v", 16)).await {
        Ok(Ok(s)) => s,
        _ => return None,
    };
    let r = tokio::time::timeout(Duration::from_secs(60), s.read(b * BLOCK as u64, BLOCK as u64)).await;
    let out = match r {
        Ok(Ok(d)) => Some(decode(1, b, &d)),
        _ => None,
    };
    s.close().await;
    out
}

/// Segments: acknowledged with one shard missing (its node silent), then
/// m more nodes lost (the silent one included): fewer than k shards are
/// left. Unavailable is fine; wrong data or zeros are not. When the nodes
/// come back, the data reads back.
// VIOLATED (durability.md 1a): replay treats an unreachable segment of an
// unsealed epoch as the end of the log. Enabled once readpath's fix lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "known bug: replay truncates at unavailable segments (durability.md 1a)"]
async fn segments_ack_at_k_plus_1_then_lose_m() {
    let (cluster, vols) = setup(VolumeLayout::Segments).await;
    let s = Session::open(&vols, "v", 16).await.unwrap();
    s.write(0, &encode(1, 0, 1, 1), true).await.unwrap();

    cluster.cs_proxy(5).set(Mode::Down); // shard 6 never arrives (Down, not Blackhole: see durability.md 4a)
    s.write(0, &encode(1, 0, 2, 1), true).await.expect("acknowledged at k+1");
    // The writer crashes right after its ack, before any repair or rewrite.
    drop(s);
    cluster.kill_cs(5);
    cluster.kill_cs(0);
    cluster.kill_cs(1);
    match read_fresh(&vols, 0).await {
        None => {}
        Some(seen) => panic!("3 of 6 shards left (k=4): read must fail, got {seen:?}"),
    }
    cluster.restart_cs(0).await;
    cluster.restart_cs(1).await;
    assert_eq!(read_fresh(&vols, 0).await, Some(Seen::Version { version: 2, session: 1 }), "acked data back with k+1 shards");
}

/// Segments: acknowledged at k+1, writer killed, one more node lost: k
/// shards are left, which is enough to read it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_ack_at_k_plus_1_kill_writer_lose_one() {
    let (cluster, vols) = setup(VolumeLayout::Segments).await;
    let p = Process::start("writer.");
    let meta = cluster.meta_url();
    let s = p
        .run(move || async move {
            let vols = Volumes::connect(&meta).await.unwrap();
            let s = Arc::new(Session::open(&vols, "v", 16).await.unwrap());
            s.write(0, &encode(1, 0, 1, 1), true).await.unwrap();
            s
        })
        .await
        .unwrap();
    eprintln!("step: first write acked; blackholing cs5");
    cluster.cs_proxy(5).set(Mode::Down); // not Blackhole until durability.md 4a is fixed
    let s2 = s.clone();
    p.run(move || async move { s2.write(BLOCK as u64, &encode(1, 1, 2, 1), true).await })
        .await
        .unwrap()
        .expect("acknowledged at k+1");
    drop(s);
    eprintln!("step: acked at k+1; crashing writer, losing cs0 and cs5");
    p.crash();
    cluster.kill_cs(5);
    cluster.kill_cs(0);
    // Takeover waits out the lease TTL.
    // 4 nodes up: too few for a new epoch (k+1), but reads need only k.
    let w = Session::open(&vols, "v", 16).await.unwrap();
    let got = w.read(0, 2 * BLOCK as u64).await.expect("k shards are enough");
    assert_eq!(decode(1, 0, &got[..BLOCK]), Seen::Version { version: 1, session: 1 });
    assert_eq!(decode(1, 1, &got[BLOCK..]), Seen::Version { version: 2, session: 1 }, "acked write not readable with k shards");
    w.close().await;
    assert_eq!(read_fresh(&vols, 1).await, Some(Seen::Version { version: 2, session: 1 }));
}

/// Stripes: a synced write is acknowledged once 2 of the 3 write-ahead-log
/// copies are durable. The writer crashes before writing it back, then one
/// of the two copies that acknowledged is lost (and the silent one too).
/// The next writer must not replay around the hole and serve the old data
/// as current: unavailable or correct. With the node back it must recover
/// the write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripes_wal_ack_at_2_of_3_then_lose_one() {
    let (cluster, vols) = setup(VolumeLayout::Stripes).await;
    let p = Process::start("writer.");
    let meta = cluster.meta_url();
    // Version 1 durable; the session (and its WAL) stays open on `p`.
    let (s, wal_nodes) = p
        .run(move || async move {
            let vols = Volumes::connect(&meta).await.unwrap();
            let s = Arc::new(Session::open(&vols, "v", 16).await.unwrap());
            s.write(0, &encode(1, 0, 1, 1), true).await.unwrap();
            let ino = s.ino();
            let wals = vols.meta().wals().await.unwrap();
            (s, wals.into_iter().find(|(i, _)| *i == ino).expect("volume has a WAL").1.nodes)
        })
        .await
        .unwrap();
    assert_eq!(wal_nodes.len(), 3, "{wal_nodes:?}");
    // Node ids are registration order = chunk server index.
    let silent = wal_nodes[2] as usize;
    let lost = wal_nodes[0] as usize;
    cluster.cs_proxy(silent).set(Mode::Down); // not Blackhole until durability.md 4a is fixed
    let s2 = s.clone();
    p.run(move || async move { s2.write(0, &encode(1, 0, 2, 1), true).await })
        .await
        .unwrap()
        .expect("acknowledged with 2 of 3 WAL copies");
    drop(s);
    p.crash(); // before any write-back
    cluster.kill_cs(lost);
    cluster.kill_cs(silent);
    let want = Seen::Version { version: 2, session: 1 };
    match read_fresh(&vols, 0).await {
        None => {}
        Some(seen) if seen == want => {}
        Some(seen) => panic!("1 WAL copy of an acked record left: unavailable or correct, got {seen:?}"),
    }
    cluster.restart_cs(lost).await;
    assert_eq!(read_fresh(&vols, 0).await, Some(want), "acked WAL record back with 2 copies");
}

/// Segments: acknowledged at k+1, writer crashes, two shard holders go
/// down (k-1 shards reachable). A new writer that takes over meanwhile (a
/// 7th node gives it enough nodes for a new epoch) must not treat the
/// unreadable segment as the end of the log: if it does, it seals the old
/// epoch before the acknowledged segment, and the write is lost for good
/// even after the nodes come back.
// VIOLATED (durability.md 1c): replay treats an unreachable segment of an
// unsealed epoch as the end of the log. Enabled once readpath's fix lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "known bug: replay truncates at unavailable segments (durability.md 1c)"]
async fn segments_takeover_with_unreadable_acked_segment() {
    owfs_client::set_write_patience(Duration::from_secs(3));
    let cluster = ChaosCluster::start(Config { chunkservers: 7, ..Config::default() }).await;
    let vols = Volumes::connect(&cluster.meta_url()).await.unwrap();
    vols.create_with("v", 4 << 20, VolumeLayout::Segments).await.unwrap();
    let p = Process::start("writer.");
    let meta = cluster.meta_url();
    let (s, ino) = p
        .run(move || async move {
            let vols = Volumes::connect(&meta).await.unwrap();
            let s = Arc::new(Session::open(&vols, "v", 16).await.unwrap());
            s.write(0, &encode(1, 0, 1, 1), true).await.unwrap();
            let ino = s.ino();
            (s, ino)
        })
        .await
        .unwrap();
    let logs = vols.meta().seglogs().await.unwrap();
    let nodes = logs.iter().find(|(i, _)| *i == ino).unwrap().1.epochs.last().unwrap().1.clone();
    let spare = (0..7u32).find(|n| !nodes.contains(n)).expect("one node outside the epoch") as usize;
    let (missing, lost_a, lost_b) = (nodes[5] as usize, nodes[0] as usize, nodes[1] as usize);
    eprintln!("epoch nodes {nodes:?}, spare {spare}, missing {missing}, lost {lost_a} {lost_b}");

    cluster.cs_proxy(missing).set(Mode::Down);
    let s2 = s.clone();
    p.run(move || async move { s2.write(0, &encode(1, 0, 2, 1), true).await })
        .await
        .unwrap()
        .expect("acknowledged at k+1");
    drop(s);
    p.crash();
    cluster.kill_cs(lost_a);
    cluster.kill_cs(lost_b);
    cluster.cs_proxy(missing).set(Mode::Up);

    // Takeover while only k-1 shards of the acknowledged segment answer.
    let w = Session::open(&vols, "v", 16).await.unwrap();
    let r = w.write(BLOCK as u64, &encode(1, 1, 3, 2), true).await;
    let seen = w.read(0, BLOCK as u64).await.map(|d| decode(1, 0, &d));
    eprintln!("takeover write: {:?}; block 0 reads {seen:?}", r.as_ref().map_err(|e| e.to_string()));
    w.close().await;

    cluster.restart_cs(lost_a).await;
    cluster.restart_cs(lost_b).await;
    assert_eq!(
        read_fresh(&vols, 0).await,
        Some(Seen::Version { version: 2, session: 1 }),
        "acknowledged write lost for good after a takeover during unavailability"
    );
}
