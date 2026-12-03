//! Read heat (chunk server `/heat`, drained by the mover) delays tiering.
//! Its own test binary: heat is per process.

mod common;

use common::*;
use owfs_meta::fs::ROOT;
use owfs_tier::mover::MoverConfig;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_keep_data_hot() {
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
    let read = m.unit_state(&(ino, 'g', 0)).unwrap().read;
    assert!(read > 0);
    m.advance_clock(60);
    assert_eq!(m.pass().await.unwrap().copied_units, 0, "read 60 s ago: still hot");
    m.advance_clock(50);
    assert_eq!(m.pass().await.unwrap().copied_units, 4, "110 s since the read: cold");
    // The mover's own reads while copying don't count as heat.
    m.pass().await.unwrap();
    assert_eq!(m.unit_state(&(ino, 'g', 0)).unwrap().read, read, "copy reads ignored");
}
