//! Read heat (chunk server `/heat`, drained by the mover) delays tiering.
//! Its own test binary: heat is per process.

mod common;

use common::*;
use owfs_meta::fs::ROOT;
use owfs_tier::mover::MoverConfig;

/// Heat is per process: these tests drain each other's reads if run together.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_keep_data_hot() {
    let _serial = SERIAL.lock().await;
    let c = Cluster::start().await;
    let ino = c.meta().create(ROOT, "s", 0o600).await.unwrap().inode.unwrap().ino;
    let mut w = c.stripes(ino).await;
    w.write(0, &pattern(4 * STRIPE, 1)).await.unwrap();
    w.flush().await.unwrap();
    c.policy(ino, 100, 0).await;
    let mut m = c.mover(MoverConfig { heat: true, ..fast() }).await;
    assert_eq!(m.pass().await.unwrap().copied_units, 0, "first seen now");
    m.advance_clock(60);
    // A user reads it: the chunk servers record the group as read now.
    c.stripes(ino).await.read(0, 4 * STRIPE as u64).await.unwrap();
    assert_eq!(m.pass().await.unwrap().copied_units, 0, "just read");
    let read = m.unit_state(&(ino, 'u', 0)).unwrap().read;
    assert!(read > 0);
    m.advance_clock(60);
    assert_eq!(m.pass().await.unwrap().copied_units, 0, "read 60 s ago: still hot");
    m.advance_clock(50);
    assert_eq!(m.pass().await.unwrap().copied_units, 4, "110 s since the read: cold");
    // The mover's own reads while copying don't count as heat.
    m.pass().await.unwrap();
    assert_eq!(m.unit_state(&(ino, 'u', 0)).unwrap().read, read, "copy reads ignored");
}

/// Selection is per 1 MiB unit: reading one unit keeps just that unit on
/// SSD while its cold neighbours are copied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn heat_is_tracked_per_mib() {
    let _serial = SERIAL.lock().await;
    let c = Cluster::start().await;
    let ino = c.meta().create(ROOT, "u", 0o600).await.unwrap().inode.unwrap().ino;
    let mut w = c.stripes(ino).await;
    // 4 MiB = 64 stripes of 64 KiB = 4 units of 16 stripes.
    w.write(0, &pattern(64 * STRIPE, 3)).await.unwrap();
    w.flush().await.unwrap();
    c.policy(ino, 100, 0).await;
    let mut m = c.mover(MoverConfig { heat: true, ..fast() }).await;
    m.pass().await.unwrap();
    m.advance_clock(150);
    // Read unit 1 (MiB 1..2) only.
    c.stripes(ino).await.read(1 << 20, 1 << 20).await.unwrap();
    let r = m.pass().await.unwrap();
    assert_eq!(r.copied_units, 48, "units 0, 2, 3 copied; unit 1 was just read: {r:?}");
    let map = c.meta().stripes(ino).await.unwrap();
    for (s, l) in map {
        assert_eq!(l.tier.is_some(), !(16..32).contains(&s), "stripe {s}");
    }
}
