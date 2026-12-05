//! Online drain and removal of chunk servers against an in-process cluster:
//! everything moves off a draining node while it stays readable (stripes,
//! sealed and newest segment epochs, write-ahead logs), then it can be
//! removed and switched off without losing any protection.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::seglog::SegVolume;
use owfs_client::{ClientError, WriteQuorum};
use owfs_manager::{Manager, ManagerConfig};
use owfs_meta::fs::{FsError, Layout, NO_NODE, ROOT};
use owfs_meta::MetaService;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::task::JoinHandle;

struct Cluster {
    _dir: TempDir,
    meta_url: String,
    servers: Vec<(String, JoinHandle<()>)>,
}

async fn serve(router: axum::Router) -> (String, JoinHandle<()>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    (url, tokio::spawn(async move { axum::serve(l, router).await.unwrap() }))
}

impl Cluster {
    async fn start(n: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut servers = Vec::new();
        for i in 0..n {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 48 << 20, 16384).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            servers.push((url, tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() })));
        }
        let urls: Vec<String> = servers.iter().map(|s| s.0.clone()).collect();
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &urls).await.unwrap();
        let (meta_url, _) = serve(owfs_meta::router(Arc::new(svc))).await;
        Self { _dir: dir, meta_url, servers }
    }

    async fn kill(&mut self, i: usize) {
        self.servers[i].1.abort();
        let _ = (&mut self.servers[i].1).await;
    }

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    async fn manager(&self) -> Manager {
        let cfg = ManagerConfig { down_out: Duration::from_secs(600), orphan_grace: Duration::ZERO, max_moves: 1000, ..Default::default() };
        Manager::connect(&self.meta_url, cfg).await.unwrap()
    }

    async fn write_file(&self, name: &str, data: &[u8]) -> u64 {
        let meta = self.meta();
        let ino = meta.create(ROOT, name, 0o644).await.unwrap().inode.unwrap().ino;
        let dc = data_client(&meta.config().await.unwrap()).unwrap().with_quorum(WriteQuorum::All).unwrap();
        let mut c = StripeCache::open(meta, dc, ino, true, 1000).await.unwrap();
        c.write(0, data).await.unwrap();
        c.flush().await.unwrap();
        ino
    }

    async fn read_file(&self, ino: u64, off: u64, len: u64) -> Vec<u8> {
        let meta = self.meta();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        StripeCache::open(meta, dc, ino, false, 64).await.unwrap().read(off, len).await.unwrap()
    }

    async fn segvol(&self, ino: u64, writer: bool) -> SegVolume {
        let meta = self.meta();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
        if writer {
            v.reload(true).await.unwrap();
        }
        v
    }

    async fn refs(&self, id: u32) -> u64 {
        self.meta().node_refs().await.unwrap().into_iter().find(|(n, _)| *n == id).map_or(0, |(_, r)| r.total())
    }
}

fn sample(n: usize, seed: usize) -> Vec<u8> {
    (0..n).map(|i| ((i + seed).wrapping_mul(2654435761) >> 11) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_moves_everything_off_then_remove() {
    let mut c = Cluster::start(8).await;
    let meta = c.meta();

    // Stripes.
    let fdata = sample(1_000_000, 1);
    let f = c.write_file("f", &fdata).await;

    // A segment volume with a sealed epoch and a newest one.
    let sv = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(sv).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino: sv, size: Some(8 << 20), ..Default::default() }).await.unwrap();
    let (a, b) = (sample(2 << 20, 2), sample(1 << 20, 3));
    let mut w = c.segvol(sv, true).await;
    w.write(0, &a).await.unwrap();
    w.flush().await.unwrap();
    w.checkpoint().await.unwrap();
    drop(w);
    let w = c.segvol(sv, true).await;
    w.write(4 << 20, &b).await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    // A stripe volume whose writer crashed with data only in its log.
    let wv = meta.create(ROOT, "walvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.setattr(owfs_meta::SetAttrReq { ino: wv, size: Some(4 << 20), ..Default::default() }).await.unwrap();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let mut w = StripeCache::open(meta.clone(), dc.clone(), wv, false, 64).await.unwrap();
    w.enable_wal();
    w.write(7000, b"only in the log").await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    // Drain a node that holds part of the log and of the newest epoch.
    let wal = meta.inode(wv).await.unwrap().wal.unwrap();
    let seg = meta.inode(sv).await.unwrap().seg.unwrap();
    let newest = seg.epochs.last().unwrap().1.clone();
    let victim = *wal.nodes.iter().find(|n| newest.contains(n)).unwrap_or(&wal.nodes[0]);
    assert!(c.refs(victim).await > 0);

    // Removing it before draining is refused; so is draining below 6 nodes
    // that take data (tested separately). Drain it.
    assert!(matches!(meta.remove_node(victim).await, Err(ClientError::Fs(FsError::Busy))));
    meta.set_node_drain(victim, true).await.unwrap();

    // New data avoids it at once.
    let g = c.write_file("g", &sample(500_000, 4)).await;
    for (_, l) in meta.stripes(g).await.unwrap() {
        assert!(!l.nodes.contains(&victim), "new stripe placed on a draining node: {:?}", l.nodes);
    }

    // A writer holding the WAL volume's lease delays the log move until it
    // hands over.
    meta.lease_acquire(wv, "vm", false).await.unwrap();
    let mut m = c.manager().await;
    let r = m.drain_pass().await.unwrap();
    assert!(r.stripe_shards_moved > 0 && r.waiting_for_lease >= 1, "{r:?}");
    assert!(meta.lease_acquire(wv, "vm", true).await.unwrap().release_requested, "holder asked to hand over");
    meta.lease_release(wv, "vm").await.unwrap();

    let mut passes = 0;
    while c.refs(victim).await > 0 {
        passes += 1;
        assert!(passes < 10, "drain doesn't converge: {:?}", m.drain_pass().await.unwrap());
        m.drain_pass().await.unwrap();
    }
    let r = m.drain_pass().await.unwrap();
    assert_eq!((r.moved(), r.remaining), (0, 0), "idempotent: {r:?}");
    assert!(meta.inode(wv).await.unwrap().wal.unwrap().nodes.iter().all(|&n| n != victim));

    // Rebalance and repair don't move anything back onto it.
    m.rebalance_pass().await.unwrap();
    m.repair_pass().await.unwrap();
    assert_eq!(c.refs(victim).await, 0);

    // Remove it, switch it off, and lose two more nodes: everything reads.
    meta.remove_node(victim).await.unwrap();
    assert!(meta.config().await.unwrap().nodes.iter().all(|n| n.id != victim));
    c.kill(victim as usize).await;
    let others: Vec<u32> = newest.iter().copied().filter(|&n| n != victim).take(2).collect();
    for n in &others {
        c.kill(*n as usize).await;
    }
    assert_eq!(c.read_file(f, 0, fdata.len() as u64).await, fdata);
    assert_eq!(c.read_file(wv, 7000, 15).await, b"only in the log");
    let r = c.segvol(sv, false).await;
    assert_eq!(r.read(0, a.len() as u64).await.unwrap(), a);
    assert_eq!(r.read(4 << 20, b.len() as u64).await.unwrap(), b);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_keeps_enough_nodes_for_a_stripe() {
    let c = Cluster::start(7).await;
    let meta = c.meta();
    meta.set_node_drain(6, true).await.unwrap();
    // 4+2 needs 6 nodes taking data: no second drain.
    assert!(matches!(meta.set_node_drain(5, true).await, Err(ClientError::Fs(FsError::Busy))));
    // Undrain, then the other one can go.
    meta.set_node_drain(6, false).await.unwrap();
    meta.set_node_drain(5, true).await.unwrap();
    // Empty and draining: removable right away; ids are not reused.
    meta.remove_node(5).await.unwrap();
    let n = meta.add_node("http://127.0.0.1:1").await.unwrap();
    assert_eq!(n.id, 7, "removed id 5 (and anything below the old maximum) never comes back");
    assert!(matches!(meta.remove_node(0).await, Err(ClientError::Fs(FsError::Busy))), "not draining");
    let check = owfs_volume::nodeadmin::drain_check(&meta, 0).await.unwrap();
    assert!(check.errors.is_empty(), "{check:?}");
}

/// Regression (chaos eject data loss, 2026-12-04): the epoch-shard copy
/// used to stop at the first segment the source couldn't return and then
/// commit the move, so every later segment silently lost that shard. A gap
/// on the draining node must stay a gap, and everything after it must move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn epoch_drain_copies_past_a_gap() {
    let c = Cluster::start(8).await;
    let meta = c.meta();
    let sv = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(sv).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino: sv, size: Some(8 << 20), ..Default::default() }).await.unwrap();
    let a = sample(2 << 20, 7);
    let mut w = c.segvol(sv, true).await;
    w.write(0, &a).await.unwrap();
    w.flush().await.unwrap();
    w.checkpoint().await.unwrap();
    drop(w);
    // A second writer seals the first epoch.
    let w = c.segvol(sv, true).await;
    w.write(4 << 20, &sample(100_000, 8)).await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    let seg = meta.inode(sv).await.unwrap().seg.unwrap();
    let (epoch, nodes) = seg.epochs[0].clone();
    let last = seg.sealed.iter().find(|(e, _)| *e == epoch).map(|(_, l)| *l).expect("first epoch sealed");
    assert!(last >= 4, "need a few segments, got {last}");
    let victim = nodes[0];
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let chunk = |s: u64| owfs_core::ChunkId { stripe: owfs_core::StripeId { inode: sv, stripe: owfs_meta::fs::SEG_STRIPE | epoch }, version: s, index: 0 };
    // Segment 2 never made it to the victim (a degraded write).
    dc.delete_shard(victim, &chunk(2)).await;
    assert!(dc.get_raw(victim, &chunk(2)).await.is_none() && dc.get_raw(victim, &chunk(3)).await.is_some());

    meta.set_node_drain(victim, true).await.unwrap();
    let mut m = c.manager().await;
    for _ in 0..10 {
        if m.drain_pass().await.unwrap().remaining == 0 {
            break;
        }
    }
    let now = meta.inode(sv).await.unwrap().seg.unwrap().epochs.into_iter().find(|(e, _)| *e == epoch).unwrap().1;
    let dst = now[0];
    assert_ne!(dst, victim, "shard 0 of the epoch moved");
    assert!(dc.get_raw(dst, &chunk(2)).await.is_none(), "the gap stays a gap");
    for s in (1..=last).filter(|s| *s != 2) {
        assert!(dc.get_raw(dst, &chunk(s)).await.is_some(), "segment {s} of {last} not copied past the gap");
    }
}

/// The newest epoch of a volume whose writer stays open and renews its
/// lease sits on the draining node: one drain pass gets the lease handed
/// over (waiting for the writer's renewal and claiming the hold metadata
/// keeps for it), moves the epoch and lets go; the writer takes the lease
/// back and carries on. Before, the drain asked once and left: the hold
/// lapsed unclaimed, the writer stalled, and the next pass did it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_takes_the_lease_from_an_active_writer() {
    use owfs_volume::session::{Session, RENEW_EVERY};
    use owfs_volume::volume::{VolumeLayout, Volumes};
    let mut c = Cluster::start(8).await;
    let meta = c.meta();
    let vols = Volumes::connect(&c.meta_url).await.unwrap();
    vols.create_with("drain-active", 1 << 20, VolumeLayout::Segments).await.unwrap();
    let s = Arc::new(Session::open(&vols, "drain-active", 16).await.unwrap());
    let tick = {
        let s = s.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(RENEW_EVERY);
            loop {
                t.tick().await;
                s.tick().await;
            }
        })
    };
    let block = |b: u8| vec![b; 4096];
    s.write(0, &block(1), true).await.unwrap();
    s.write(4096, &block(2), true).await.unwrap();

    let logs = meta.seglogs().await.unwrap();
    assert_eq!(logs.len(), 1);
    let ino = logs[0].0;
    let (epoch, nodes) = meta.inode(ino).await.unwrap().seg.unwrap().epochs.last().cloned().unwrap();
    let victim = nodes[0];
    meta.set_node_drain(victim, true).await.unwrap();

    let mut m = c.manager().await;
    let t = std::time::Instant::now();
    let r = m.drain_pass().await.unwrap();
    let (e2, n2) = meta.inode(ino).await.unwrap().seg.unwrap().epochs.last().cloned().unwrap();
    assert_eq!(r.waiting_for_lease, 0, "the drain waited for the handover: {r:?} ({:?})", t.elapsed());
    assert!(e2 == epoch && !n2.contains(&victim), "one pass moves the writer's newest epoch: {r:?} {n2:?}");

    // The writer carries on, off the drained node, and everything survives
    // losing it plus one more.
    s.write(8192, &block(3), true).await.expect("writer gets the lease back");
    while c.refs(victim).await > 0 {
        assert!(t.elapsed() < Duration::from_secs(60), "drain doesn't converge: {:?}", m.drain_pass().await.unwrap());
        m.drain_pass().await.unwrap();
    }
    tick.abort();
    let _ = tick.await;
    Arc::try_unwrap(s).ok().expect("tick task gone").close().await;
    c.kill(victim as usize).await;
    let other = *n2.iter().find(|&&n| n != NO_NODE).unwrap();
    c.kill(other as usize).await;
    let r = Session::open(&vols, "drain-active", 16).await.unwrap();
    let got = r.read(0, 3 * 4096).await.expect("readable without the drained node and one more");
    assert_eq!(got, [block(1), block(2), block(3)].concat());
    r.close().await;
}

/// `owfsctl fsck online`: clean on a healthy cluster; a dead node makes
/// groups degraded but readable; losing more shards than parity makes a
/// stripe and a segment unreadable, and the check names them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn online_check_counts_degraded_and_unreadable() {
    use owfs_core::{ChunkId, StripeId};
    use owfs_volume::nodeadmin::online_check;
    let mut c = Cluster::start(8).await;
    let meta = c.meta();
    let f = c.write_file("f", &sample(600_000, 11)).await;
    let sv = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(sv).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino: sv, size: Some(8 << 20), ..Default::default() }).await.unwrap();
    let mut w = c.segvol(sv, true).await;
    w.write(0, &sample(1 << 20, 12)).await.unwrap();
    w.flush().await.unwrap();
    w.checkpoint().await.unwrap();
    drop(w);

    let r = online_check(&meta).await.unwrap();
    assert!(r.stripes > 0 && r.segments > 0, "{r:?}");
    assert_eq!((r.degraded(), r.unreadable(), r.unreachable.len()), (0, 0, 0), "healthy: {r:?}");

    // One node dies (metadata still says Up): degraded, all readable.
    let (_, loc) = meta.stripes(f).await.unwrap().into_iter().next().unwrap();
    let dead = loc.nodes[0];
    c.kill(dead as usize).await;
    let r = online_check(&meta).await.unwrap();
    assert_eq!(r.unreachable, vec![dead], "{r:?}");
    assert!(r.stripes_degraded > 0 && r.unreadable() == 0, "one node down: {r:?}");

    // Two more shards of that stripe gone: 3 of 6 left, 4+2 needs 4.
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    for i in [1usize, 2] {
        let ch = ChunkId { stripe: StripeId { inode: loc.ino, stripe: 0 }, version: loc.version, index: i as u8 };
        dc.delete_shard(loc.nodes[i], &ch).await;
    }
    // Three shards of one segment gone from live nodes.
    let (epoch, nodes) = meta.inode(sv).await.unwrap().seg.unwrap().epochs[0].clone();
    let live: Vec<usize> = (0..nodes.len()).filter(|&i| nodes[i] != dead).take(3).collect();
    for &i in &live {
        let ch = ChunkId { stripe: StripeId { inode: sv, stripe: owfs_meta::fs::SEG_STRIPE | epoch }, version: 1, index: i as u8 };
        dc.delete_shard(nodes[i], &ch).await;
    }
    let r = online_check(&meta).await.unwrap();
    assert_eq!((r.stripes_unreadable, r.segments_unreadable), (1, 1), "{r:?}");
    assert!(r.examples.iter().any(|e| e.starts_with(&format!("stripe {}/0 ", loc.ino))), "{:?}", r.examples);
    assert!(r.examples.iter().any(|e| e.starts_with(&format!("segment {sv} epoch {epoch} #1:"))), "{:?}", r.examples);
}
