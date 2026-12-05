//! Manager against an in-process cluster: real chunk servers (raw image
//! devices) and a real metadata service, with nodes killed and added.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::WriteQuorum;
use owfs_core::{ChunkId, StripeId};
use owfs_manager::{Manager, ManagerConfig};
use owfs_meta::fs::{Layout, NodeState, ROOT, NO_NODE};
use owfs_meta::MetaService;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::task::JoinHandle;

struct Cluster {
    dir: TempDir,
    meta_url: String,
    servers: Vec<(String, JoinHandle<()>)>,
}

async fn serve(router: axum::Router) -> (String, JoinHandle<()>) {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    (url, tokio::spawn(async move { axum::serve(l, router).await.unwrap() }))
}

impl Cluster {
    async fn chunkserver(dir: &TempDir, i: usize) -> (String, JoinHandle<()>) {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 16384).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        (url, tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }))
    }

    async fn start(n: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut servers = Vec::new();
        for i in 0..n {
            servers.push(Self::chunkserver(&dir, i).await);
        }
        let urls: Vec<String> = servers.iter().map(|s| s.0.clone()).collect();
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default())
            .unwrap();
        let layout = Layout { data: 4, parity: 2, chunk_size: 16384 };
        let svc = MetaService::format(io, layout, &urls).await.unwrap();
        let (meta_url, _) = serve(owfs_meta::router(Arc::new(svc))).await;
        Self { dir, meta_url, servers }
    }

    async fn kill(&mut self, i: usize) {
        self.servers[i].1.abort();
        let _ = (&mut self.servers[i].1).await;
    }

    /// Restart chunk server `i` on its old address with its old drive.
    async fn restart(&mut self, i: usize) {
        let addr = self.servers[i].0.trim_start_matches("http://").to_string();
        let img = self.dir.path().join(format!("cs{i}.img"));
        let io = IoEngine::start(FileDevice::open_with_wait(&img, Duration::from_secs(5)).unwrap(), IoOptions::default()).unwrap();
        let store = ChunkStore::open(io).await.unwrap();
        // The killed listener may take a moment to go away.
        let mut tries = 0;
        let l = loop {
            match tokio::net::TcpListener::bind(&addr).await {
                Ok(l) => break l,
                Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && tries < 50 => {
                    tries += 1;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(e) => panic!("bind {addr}: {e}"),
            }
        };
        self.servers[i].1 = tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }

    /// Start a brand-new chunk server and register it.
    async fn add(&mut self) -> u32 {
        let i = self.servers.len();
        let s = Self::chunkserver(&self.dir, i).await;
        let id = self.meta().add_node(&s.0).await.unwrap().id;
        self.servers.push(s);
        id
    }

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    async fn manager(&self) -> Manager {
        let cfg = ManagerConfig { down_out: Duration::ZERO, orphan_grace: Duration::ZERO, max_moves: 1000, ..Default::default() };
        Manager::connect(&self.meta_url, cfg).await.unwrap()
    }

    /// Write `data` as a new file through the normal client path.
    async fn write_file(&self, name: &str, data: &[u8], quorum: WriteQuorum) -> u64 {
        let meta = self.meta();
        let ino = meta.create(ROOT, name, 0o644).await.unwrap().inode.unwrap().ino;
        let dc = data_client(&meta.config().await.unwrap()).unwrap().with_quorum(quorum).unwrap();
        let mut c = StripeCache::open(meta, dc, ino, true, 1000).await.unwrap();
        c.write(0, data).await.unwrap();
        c.flush().await.unwrap();
        ino
    }

    /// Read a file back with a fresh client (no cached placements).
    async fn read_file(&self, ino: u64, len: u64) -> Vec<u8> {
        let meta = self.meta();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        StripeCache::open(meta, dc, ino, true, 1).await.unwrap().read(0, len).await.unwrap()
    }
}

fn sample(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i.wrapping_mul(2654435761) >> 11) as u8).collect()
}

/// (stripe count, nodes used anywhere, any pending NO_NODE shards)
async fn placements(c: &Cluster) -> Vec<Vec<u32>> {
    c.meta().all_stripes().await.unwrap().into_iter().map(|(_, _, l)| l.nodes).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebuilds_shards_of_a_node_that_goes_out() {
    let mut c = Cluster::start(8).await;
    let data = sample(1_000_000); // ~16 stripes over 8 nodes
    let ino = c.write_file("f", &data, WriteQuorum::All).await;
    assert!(placements(&c).await.iter().any(|p| p.contains(&2)), "node 2 holds shards");

    c.kill(2).await;
    let mut m = c.manager().await;
    assert_eq!(m.health_pass().await.unwrap(), vec![(2, NodeState::Down)]);
    assert_eq!(m.repair_pass().await.unwrap().stripes_repaired, 0, "Down: expected back, nothing moves");
    assert_eq!(m.health_pass().await.unwrap(), vec![(2, NodeState::Out)]);

    let r = m.repair_pass().await.unwrap();
    assert!(r.shards_rebuilt > 0 && r.stuck == 0, "{r:?}");
    for p in placements(&c).await {
        assert!(!p.contains(&2) && !p.contains(&NO_NODE), "still degraded: {p:?}");
    }
    assert_eq!(m.repair_pass().await.unwrap(), Default::default(), "idempotent");

    // Redundancy is fully restored: two *more* failures are survivable
    // (without the rebuild, stripes on 2+5+6 would have lost 3 shards).
    c.kill(5).await;
    c.kill(6).await;
    assert_eq!(c.read_file(ino, data.len() as u64).await, data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adding_nodes_fills_pending_shards_and_rebalances() {
    let mut c = Cluster::start(6).await;
    c.kill(4).await;
    // Only 5 live nodes for 6 shards: a relaxed write leaves one pending.
    let data = sample(600_000);
    let ino = c.write_file("f", &data, WriteQuorum::DataPlus(1)).await;
    assert!(placements(&c).await.iter().all(|p| p.contains(&NO_NODE)));

    let mut m = c.manager().await;
    m.health_pass().await.unwrap();
    m.health_pass().await.unwrap(); // node 4 -> Out
    assert!(m.repair_pass().await.unwrap().stuck > 0, "no spare node yet");

    let n6 = c.add().await;
    let n7 = c.add().await;
    let r = m.repair_pass().await.unwrap();
    assert_eq!(r.stuck, 0, "new nodes take the pending shards: {r:?}");
    assert!(placements(&c).await.iter().all(|p| !p.contains(&NO_NODE)));

    let moves = m.rebalance_pass().await.unwrap();
    assert!(moves > 0, "new nodes should receive shards");
    assert_eq!(m.rebalance_pass().await.unwrap(), 0, "balanced after one pass");
    let mut load = std::collections::HashMap::new();
    for p in placements(&c).await {
        for n in p {
            *load.entry(n).or_insert(0usize) += 1;
        }
    }
    assert!(load.contains_key(&n6) && load.contains_key(&n7));
    let (lo, hi) = (load.values().min().unwrap(), load.values().max().unwrap());
    assert!(hi - lo <= 1, "balanced: {load:?}");

    // Data still intact, and protected against two original nodes failing.
    c.kill(0).await;
    c.kill(1).await;
    assert_eq!(c.read_file(ino, data.len() as u64).await, data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scrub_finds_missing_shards_and_collects_orphans() {
    let c = Cluster::start(6).await;
    let data = sample(300_000);
    let ino = c.write_file("f", &data, WriteQuorum::All).await;
    let (_, stripe, loc) = c.meta().all_stripes().await.unwrap().remove(0);
    let http = reqwest::Client::new();
    let url = |node: u32, version: u64, idx: u8| format!("{}/chunks/{ino}/{stripe}/{version}/{idx}", c.servers[node as usize].0);

    // A shard silently vanishes from its node (lost sectors, operator error).
    http.delete(url(loc.nodes[1], loc.version, 1)).send().await.unwrap();
    // And a stray chunk nobody references (e.g. a writer crashed pre-commit).
    http.put(url(0, 999, 0)).body(vec![1u8; 16384]).send().await.unwrap();

    let mut m = c.manager().await;
    let s = m.scrub_pass().await.unwrap();
    assert_eq!((s.missing, s.corrupt), (1, 0), "{s:?}");
    assert_eq!(s.orphans_deleted, 1, "stray chunk collected (grace period is zero here)");
    let r = m.repair_pass().await.unwrap();
    assert_eq!(r.shards_rebuilt, 1, "{r:?}");

    let s = m.scrub_pass().await.unwrap();
    assert_eq!(s, Default::default(), "repaired shard is back, nothing else to do");
    let gone = http.get(url(0, 999, 0)).send().await.unwrap().status();
    assert_eq!(gone, 404);

    // Every shard of that stripe is readable again.
    let cfg = c.meta().config().await.unwrap();
    let dc = data_client(&cfg).unwrap();
    let fresh = c.meta().stripes(ino).await.unwrap().into_iter().find(|(s, _)| *s == stripe).unwrap().1;
    for (i, &n) in fresh.nodes.iter().enumerate() {
        let id = ChunkId { stripe: StripeId { inode: ino, stripe }, version: fresh.version, index: i as u8 };
        assert!(dc.get_shard(n, &id).await.is_some(), "shard {i} on node {n}");
    }
    assert_eq!(c.read_file(ino, data.len() as u64).await, data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn moves_never_clobber_a_concurrent_rewrite() {
    let mut c = Cluster::start(7).await;
    let ino = c.write_file("f", &sample(65536), WriteQuorum::All).await; // one stripe
    let (_, _, old) = c.meta().all_stripes().await.unwrap().remove(0);
    let victim = old.nodes[0];
    c.kill(victim as usize).await;

    // Rewrite the stripe *after* the manager would have read the old
    // placement: the conditional update must refuse the stale move.
    let mut m = c.manager().await;
    m.health_pass().await.unwrap();
    m.health_pass().await.unwrap(); // victim -> Out
    let new_data = sample(65536).into_iter().map(|b| !b).collect::<Vec<_>>();
    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let mut cache = StripeCache::open(meta, dc, ino, true, 10).await.unwrap();
    cache.write(0, &new_data).await.unwrap();
    cache.flush().await.unwrap();

    let req = owfs_meta::PlacementReq { ino, stripe: 0, version: old.version, nodes: old.nodes.clone() };
    let err = c.meta().update_placement(req).await.unwrap_err();
    assert!(matches!(err, owfs_client::ClientError::Fs(owfs_meta::fs::FsError::Stale)), "{err}");
    assert_eq!(m.repair_pass().await.unwrap().stuck, 0);
    assert_eq!(c.read_file(ino, 65536).await, new_data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scrub_keeps_live_write_ahead_log_and_collects_applied_records() {
    let c = Cluster::start(6).await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "vol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(4 << 20), ..Default::default() }).await.unwrap();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let mut w = StripeCache::open(meta.clone(), dc.clone(), ino, false, 64).await.unwrap();
    w.enable_wal();
    w.write(5000, b"only in the log").await.unwrap();
    w.flush().await.unwrap();
    drop(w); // crash before write-back

    // Scrub with zero grace must not touch the log: it's the only copy.
    let mut m = c.manager().await;
    let s = m.scrub_pass().await.unwrap();
    assert_eq!(s.orphans_deleted, 0, "{s:?}");
    let r = StripeCache::open(meta.clone(), dc.clone(), ino, false, 64).await.unwrap();
    assert_eq!(r.read(5000, 15).await.unwrap(), b"only in the log");

    // After takeover + write-back the records are dead; whatever the
    // background GC missed, scrub collects.
    let mut w2 = StripeCache::open(meta.clone(), dc, ino, false, 64).await.unwrap();
    w2.enable_wal();
    w2.reload(true).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    m.scrub_pass().await.unwrap();
    let r = StripeCache::open(meta, data_client(&c.meta().config().await.unwrap()).unwrap(), ino, false, 64).await.unwrap();
    assert_eq!(r.read(5000, 15).await.unwrap(), b"only in the log", "now in stripes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_log_append_retires_the_epoch_safely() {
    let mut c = Cluster::start(8).await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "vol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(4 << 20), ..Default::default() }).await.unwrap();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let mut w = StripeCache::open(meta.clone(), dc.clone(), ino, false, 64).await.unwrap();
    w.enable_wal();
    w.write(0, b"first").await.unwrap();
    w.flush().await.unwrap(); // epoch 1, record 1
    let wal = meta.inode(ino).await.unwrap().wal.unwrap();
    assert_eq!(wal.epoch, 1);

    // Two of the three log nodes die: the next append can't reach 2 copies.
    c.kill(wal.nodes[0] as usize).await;
    c.kill(wal.nodes[1] as usize).await;
    w.write(100, b"second").await.unwrap();
    w.flush().await.unwrap(); // falls back to a full write-back, still durable
    let after = meta.inode(ino).await.unwrap().wal.unwrap();
    assert_eq!(after.epoch, 1);
    assert!(after.applied >= 2, "retired epoch marked applied past the failed record: {after:?}");

    // The next flush goes to a fresh epoch on live nodes, never epoch 1.
    w.write(200, b"third").await.unwrap();
    w.flush().await.unwrap();
    let fresh = meta.inode(ino).await.unwrap().wal.unwrap();
    assert_eq!(fresh.epoch, 2);
    assert!(!fresh.nodes.contains(&wal.nodes[0]) && !fresh.nodes.contains(&wal.nodes[1]));
    drop(w); // crash with "third" only in the log

    let r = StripeCache::open(meta.clone(), dc, ino, false, 64).await.unwrap();
    assert_eq!(r.read(0, 5).await.unwrap(), b"first");
    assert_eq!(r.read(100, 6).await.unwrap(), b"second");
    assert_eq!(r.read(200, 5).await.unwrap(), b"third");
}

/// Failure domains: 9 drives in 3 "servers". Data written before domains
/// were set gets moved so no server holds more than 2 shards of a 4+2
/// stripe; new writes are spread from the start; losing a whole server
/// loses nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failure_domains_spread_stripes_so_a_whole_server_can_fail() {
    let mut c = Cluster::start(9).await;
    let server = |n: u32| format!("server-{}", n / 3);
    let worst = |p: &[Vec<u32>]| {
        p.iter().map(|nodes| owfs_core::placement::max_per_domain(nodes.iter().copied(), server)).max().unwrap()
    };

    // Before domains: every drive is its own domain, so stripes land
    // anywhere; some have 3 shards on one server.
    let old = sample(1_500_000);
    let old_ino = c.write_file("old", &old, WriteQuorum::All).await;
    assert!(worst(&placements(&c).await) > 2, "expected some badly spread stripes");

    for id in 0..9u32 {
        c.meta().set_node_domain(id, &server(id)).await.unwrap();
    }
    let info = c.meta().config().await.unwrap();
    assert!(info.nodes.iter().all(|n| n.domain == server(n.id)));

    // New writes are spread right away.
    let before: std::collections::HashSet<Vec<u32>> = placements(&c).await.into_iter().collect();
    let new = sample(900_000);
    let new_ino = c.write_file("new", &new, WriteQuorum::All).await;
    let fresh: Vec<Vec<u32>> = placements(&c).await.into_iter().filter(|p| !before.contains(p)).collect();
    assert!(!fresh.is_empty());
    assert_eq!(worst(&fresh), 2, "new stripes: at most 2 shards per server");

    // The manager fixes the old ones.
    let mut m = c.manager().await;
    assert!(m.rebalance_pass().await.unwrap() > 0);
    assert_eq!(worst(&placements(&c).await), 2, "every stripe: at most 2 shards per server");
    m.rebalance_pass().await.unwrap();
    assert_eq!(worst(&placements(&c).await), 2, "load balancing keeps the spread");

    // A whole server (3 drives) dies: everything is still readable.
    for i in 3..6 {
        c.kill(i).await;
    }
    assert_eq!(c.read_file(old_ino, old.len() as u64).await, old);
    assert_eq!(c.read_file(new_ino, new.len() as u64).await, new);

    // Bad domain names are refused.
    assert!(c.meta().set_node_domain(0, "#nope").await.is_err());
}

/// Segment-log volumes: a drive goes out; the manager rebuilds that shard of
/// every sealed epoch elsewhere, so two *more* failures are survivable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebuilds_segment_volume_epochs() {
    use owfs_client::seglog::SegVolume;
    let mut c = Cluster::start(9).await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(ino).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(8 << 20), ..Default::default() }).await.unwrap();
    let meta_url = c.meta_url.clone();
    let open = |writer: bool| {
        let url = meta_url.clone();
        async move {
            let meta = MetaClient::new(&url).unwrap();
            let dc = data_client(&meta.config().await.unwrap()).unwrap();
            let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
            if writer {
                v.reload(true).await.unwrap();
            }
            v
        }
    };
    // Two writers in turn: each starts its own epoch, so epoch 1 is sealed.
    let a = sample(3 << 20);
    let mut w = open(true).await;
    w.write(0, &a).await.unwrap();
    w.flush().await.unwrap();
    w.checkpoint().await.unwrap();
    drop(w);
    let b = sample(1 << 20);
    let w = open(true).await;
    w.write(5 << 20, &b).await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    let seglog = || async { meta.seglogs().await.unwrap().into_iter().find(|(i, _)| *i == ino).unwrap().1 };
    let first = seglog().await.epochs[0].clone();
    assert!(seglog().await.epochs.len() >= 2);
    let victim = first.1[1];

    c.kill(victim as usize).await;
    let mut m = c.manager().await;
    m.health_pass().await.unwrap(); // down
    m.health_pass().await.unwrap(); // out (down_out = 0)
    let r = m.repair_pass().await.unwrap();
    assert!(r.epochs_repaired >= 1 && r.segments_rebuilt > 0, "{r:?}");
    let now = seglog().await;
    let e1 = &now.epochs[0].1;
    assert!(!e1.contains(&victim), "epoch 1 moved off the dead node: {e1:?}");
    assert_eq!(m.repair_pass().await.unwrap().epochs_repaired, 0, "idempotent");

    // Two more of epoch 1's original nodes die: still fully readable, which
    // needs the rebuilt shard (3 of 6 shards would otherwise be gone).
    for &n in first.1.iter().filter(|&&n| n != victim).take(2) {
        c.kill(n as usize).await;
    }
    let r = open(false).await;
    assert_eq!(r.read(0, a.len() as u64).await.unwrap(), a);
}

/// Segment volumes are rebalanced too: epochs written when only six nodes
/// existed spread onto new nodes and across failure domains, after which a
/// whole "server" can fail. Scrub collects segment chunks left on a node the
/// placement doesn't name, and keeps the live ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebalances_segment_epochs_and_scrubs_stale_copies() {
    use owfs_client::seglog::SegVolume;
    let mut c = Cluster::start(6).await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(ino).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(4 << 20), ..Default::default() }).await.unwrap();
    let meta_url = c.meta_url.clone();
    let open = |writer: bool| {
        let url = meta_url.clone();
        async move {
            let meta = MetaClient::new(&url).unwrap();
            let dc = data_client(&meta.config().await.unwrap()).unwrap();
            let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
            if writer {
                v.reload(true).await.unwrap();
            }
            v
        }
    };
    let mut image = vec![0u8; 4 << 20];
    for r in 0..3u64 {
        let w = open(true).await;
        let off = (r as usize) << 20;
        let d = sample(1 << 20).iter().map(|b| b.wrapping_add(r as u8)).collect::<Vec<u8>>();
        w.write(off as u64, &d).await.unwrap();
        w.flush().await.unwrap();
        image[off..off + d.len()].copy_from_slice(&d);
    }
    // Three more nodes; nine nodes as three servers.
    for _ in 0..3 {
        c.add().await;
    }
    let server = |n: u32| format!("server-{}", n / 3);
    for id in 0..9u32 {
        meta.set_node_domain(id, &server(id)).await.unwrap();
    }
    // One more writer: its epoch is spread by domain from the start, and it
    // seals the previous newest so that one can be rebalanced too.
    let w = open(true).await;
    let d = sample(1 << 20);
    w.write(3 << 20, &d).await.unwrap();
    w.flush().await.unwrap();
    image[3 << 20..].copy_from_slice(&d);
    drop(w);

    let mut m = c.manager().await;
    assert!(m.rebalance_pass().await.unwrap() > 0, "epochs moved");
    let seg = meta.inode(ino).await.unwrap().seg.unwrap();
    for (e, nodes) in &seg.epochs {
        let worst = owfs_core::placement::max_per_domain(nodes.iter().copied(), server);
        assert!(worst <= 2, "epoch {e} still has {worst} shards on one server: {nodes:?}");
    }
    let used: std::collections::HashSet<u32> = seg.epochs.iter().flat_map(|(_, n)| n.iter().copied()).collect();
    assert!(used.iter().any(|&n| n >= 6), "new nodes got shards: {used:?}");
    assert_eq!(open(false).await.read(0, 4 << 20).await.unwrap(), image);

    // A stale copy of a live shard on a node the placement doesn't name is
    // an orphan; the placed shards are not.
    let (e, nodes) = seg.epochs[0].clone();
    let stranger = (0..9u32).find(|n| !nodes.contains(n)).unwrap();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let id = ChunkId { stripe: StripeId { inode: ino, stripe: owfs_meta::fs::SEG_STRIPE | e }, version: 1, index: 0 };
    let bytes = dc.get_raw(nodes[0], &id).await.unwrap();
    assert!(dc.put_shard(stranger, &id, bytes).await);
    let r = m.scrub_pass().await.unwrap();
    assert!(r.orphans_deleted >= 1, "{r:?}");
    assert!(dc.get_raw(stranger, &id).await.is_none(), "stale copy collected");
    assert!(dc.get_raw(nodes[0], &id).await.is_some(), "placed shard kept");

    // A whole server dies: everything still reads.
    for i in 3..6 {
        c.kill(i).await;
    }
    assert_eq!(open(false).await.read(0, 4 << 20).await.unwrap(), image);
}

/// Moving an epoch shard must never drop a segment it couldn't rebuild.
/// The last segment of every sealed epoch has lost the two shards outside
/// the crowded server, so it decodes only with all three left, including
/// the one rebalance moves. Before: the move rebuilt up to the segment
/// before, switched the placement and deleted the source copies up to the
/// sealed end, leaving that segment with k-1 shards (data loss; the D1
/// eject failure at "epoch 30 segment 256" is the same shape).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn epoch_moves_never_drop_a_segment_they_could_not_rebuild() {
    use owfs_client::seglog::SegVolume;
    let mut c = Cluster::start(6).await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(ino).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(4 << 20), ..Default::default() }).await.unwrap();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    for r in 0..3u64 {
        let mut w = SegVolume::open(c.meta(), data_client(&meta.config().await.unwrap()).unwrap(), ino).await.unwrap();
        w.reload(true).await.unwrap();
        w.write(r << 20, &sample(1 << 20)).await.unwrap();
        w.flush().await.unwrap();
    }
    // Two servers of three nodes; then three more nodes as a third.
    for _ in 0..3 {
        c.add().await;
    }
    let server = |n: u32| format!("server-{}", n / 3);
    for id in 0..9u32 {
        meta.set_node_domain(id, &server(id)).await.unwrap();
    }
    let seg = meta.inode(ino).await.unwrap().seg.unwrap();
    let newest = seg.epochs.last().unwrap().0;
    let chunk = |e: u64, s: u64, i: usize| ChunkId { stripe: StripeId { inode: ino, stripe: owfs_meta::fs::SEG_STRIPE | e }, version: s, index: i as u8 };
    let mut damaged = Vec::new();
    for (e, nodes) in seg.epochs.iter().filter(|(e, _)| *e != newest) {
        let Some(last) = seg.sealed(*e) else { continue };
        let counts = nodes.iter().fold(std::collections::HashMap::new(), |mut m, &n| {
            *m.entry(server(n)).or_insert(0) += 1;
            m
        });
        // Crowded: more shards than m = 2 on one server (rebalance moves one
        // of those). Drop exactly m = 2 shards elsewhere: k are left, so the
        // segment decodes only with the one being moved.
        let Some((crowded, _)) = counts.iter().max_by_key(|(_, &c)| c).filter(|(_, &c)| c > 2) else { continue };
        let others: Vec<usize> = nodes.iter().enumerate().filter(|(_, &n)| &server(n) != crowded).map(|(i, _)| i).take(2).collect();
        for &i in &others {
            dc.delete_shard(nodes[i], &chunk(*e, last, i)).await;
        }
        damaged.push((*e, last));
    }
    assert!(!damaged.is_empty(), "some sealed epoch is crowded onto one server");

    let k = meta.config().await.unwrap().layout.data as usize;
    let mut m = c.manager().await;
    m.rebalance_pass().await.unwrap();
    let seg = meta.inode(ino).await.unwrap().seg.unwrap();
    // A client that knows the nodes added since (moves land on them).
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    for (e, last) in damaged {
        let nodes = seg.nodes(e).unwrap();
        let mut present = 0;
        for (i, &n) in nodes.iter().enumerate() {
            if dc.get_raw(n, &chunk(e, last, i)).await.is_some() {
                present += 1;
            }
        }
        assert!(present >= k, "epoch {e} segment {last}: {present} shards left on {nodes:?} (needs {k})");
    }
}

/// Shards a node missed while briefly down, and the empty position of the
/// degraded epoch the writer opens while it still avoids that node, are
/// rebuilt by repair (chaos durability 1d: before, repair only looked at
/// out nodes, so after one short outage two more failures lost the
/// volume: "map checkpoint segment unreadable").
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repair_fills_holes_left_by_a_brief_outage() {
    use owfs_client::seglog::SegVolume;
    let mut c = Cluster::start(6).await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(ino).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(1 << 20), ..Default::default() }).await.unwrap();
    let url = c.meta_url.clone();
    let open = |writer: bool| {
        let meta = MetaClient::new(&url).unwrap();
        async move {
            let dc = data_client(&meta.config().await.unwrap()).unwrap();
            let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
            if writer {
                v.reload(true).await.unwrap();
            }
            v
        }
    };
    let block = |b: u8| vec![b; 4096];
    let w = open(true).await;
    w.write(0, &block(1)).await.unwrap();
    w.flush().await.unwrap();
    c.kill(5).await; // node 5 misses the next segment (acknowledged at k + 1)
    w.write(4096, &block(2)).await.unwrap();
    w.flush().await.unwrap();
    c.restart(5).await; // back, but the writer still avoids it: degraded epoch
    w.write(8192, &block(3)).await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    // Idle volume: its newest epoch is repaired at once (under the write
    // lease, once the dropped writer's lease is gone: up to its TTL).
    let cfg = ManagerConfig { down_out: Duration::ZERO, orphan_grace: Duration::ZERO, newest_idle: Duration::ZERO, ..Default::default() };
    let mut m = Manager::connect(&c.meta_url, cfg).await.unwrap();
    m.health_pass().await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let mut fixed = 0u64;
    loop {
        let r = m.repair_pass().await.unwrap();
        assert_eq!(r.stuck, 0, "{r:?}");
        fixed += r.segment_holes + r.epochs_repaired as u64;
        let seg = meta.inode(ino).await.unwrap().seg.unwrap();
        if r.segment_holes == 0 && r.epochs_repaired == 0 && seg.epochs.iter().all(|(_, n)| !n.contains(&NO_NODE)) {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "not repaired: {r:?} {:?}", seg.epochs);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(fixed > 0, "there were holes to fill");

    // Two more failures (m = 2): everything still reads.
    c.kill(0).await;
    c.kill(1).await;
    let v = open(false).await;
    let got = v.read(0, 3 * 4096).await.expect("volume readable after two more failures");
    assert_eq!(got, [block(1), block(2), block(3)].concat());
}

/// Groups (stripes and segment epochs) with exactly one / two or more
/// shards on `dead` nodes.
async fn exposure(c: &Cluster, dead: &[u32]) -> (usize, usize) {
    let lost = |nodes: &[u32]| nodes.iter().filter(|n| dead.contains(n)).count();
    let mut out = (0, 0);
    let mut add = |l: usize| match l {
        0 => {}
        1 => out.0 += 1,
        _ => out.1 += 1,
    };
    for (_, _, l) in c.meta().all_stripes().await.unwrap() {
        add(lost(&l.nodes));
    }
    for (_, s) in c.meta().seglogs().await.unwrap() {
        for (_, nodes) in &s.epochs {
            add(lost(nodes));
        }
    }
    out
}

/// Two nodes go out at once: stripes that lost two shards (one failure
/// from data loss at m = 2) are all repaired before any that lost one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repairs_most_exposed_stripes_first() {
    let mut c = Cluster::start(8).await;
    let data = sample(6_000_000); // ~92 stripes of 64 KiB over 8 nodes
    let ino = c.write_file("f", &data, WriteQuorum::All).await;
    let (a, b) = (2u32, 5u32);
    let (one0, two0) = exposure(&c, &[a, b]).await;
    assert!(one0 > 0 && two0 > 0, "both kinds present: {one0} {two0}");
    c.kill(a as usize).await;
    c.kill(b as usize).await;
    let meta = c.meta();
    meta.set_node_state(a, NodeState::Out).await.unwrap();
    meta.set_node_state(b, NodeState::Out).await.unwrap();

    let cfg = ManagerConfig {
        down_out: Duration::ZERO,
        orphan_grace: Duration::ZERO,
        repair_parallel: 1,
        // Slow enough to watch: ~16 KiB shards at 2 MiB/s.
        rebuild_rate: 2 << 20,
        ..Default::default()
    };
    let mut m = Manager::connect(&c.meta_url, cfg).await.unwrap();
    let pass = tokio::spawn(async move { m.repair_pass().await.unwrap() });
    let mut checks = 0;
    while !pass.is_finished() {
        let (one, two) = exposure(&c, &[a, b]).await;
        assert!(one == one0 || two == 0, "a 1-lost stripe was repaired while {two} 2-lost remained");
        checks += 1;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let r = pass.await.unwrap();
    assert!(checks > 3, "watched the pass");
    assert_eq!(r.stripes_repaired, one0 + two0, "{r:?}");
    assert_eq!(exposure(&c, &[a, b]).await, (0, 0));
    // Fully protected again: two more failures are survivable.
    c.kill(0).await;
    c.kill(7).await;
    assert_eq!(c.read_file(ino, data.len() as u64).await, data);
}

/// A segment epoch that lost two shards gets both rebuilt in one pass (one
/// read of each segment), on two different nodes, and stays readable after
/// two further failures.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebuilds_two_lost_shards_of_an_epoch_at_once() {
    use owfs_client::seglog::SegVolume;
    let mut c = Cluster::start(10).await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(ino).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(8 << 20), ..Default::default() }).await.unwrap();
    let meta_url = c.meta_url.clone();
    let open = |writer: bool| {
        let url = meta_url.clone();
        async move {
            let meta = MetaClient::new(&url).unwrap();
            let dc = data_client(&meta.config().await.unwrap()).unwrap();
            let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
            if writer {
                v.reload(true).await.unwrap();
            }
            v
        }
    };
    let a = sample(6 << 20);
    let w = open(true).await;
    w.write(0, &a).await.unwrap();
    w.flush().await.unwrap();
    drop(w);
    let w = open(true).await; // seals the first writer's epochs
    w.write(7 << 20, &sample(4096)).await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    let seg = meta.seglogs().await.unwrap().into_iter().find(|(i, _)| *i == ino).unwrap().1;
    let (e1, first) = seg.epochs[0].clone();
    assert!(seg.sealed(e1).is_some_and(|n| n > 1), "{seg:?}");
    let (x, y) = (first[0], first[4]);
    c.kill(x as usize).await;
    c.kill(y as usize).await;
    meta.set_node_state(x, NodeState::Out).await.unwrap();
    meta.set_node_state(y, NodeState::Out).await.unwrap();
    let mut m = c.manager().await;
    let r = m.repair_pass().await.unwrap();
    assert!(r.epochs_repaired >= 1 && r.stuck == 0, "{r:?}");
    let now = meta.inode(ino).await.unwrap().seg.unwrap();
    let nodes = now.nodes(e1).unwrap().to_vec();
    assert!(!nodes.contains(&x) && !nodes.contains(&y), "{nodes:?}");
    assert_ne!(nodes[0], nodes[4], "two targets");
    assert_eq!(m.repair_pass().await.unwrap().epochs_repaired, 0, "idempotent");

    for &n in first.iter().filter(|&&n| n != x && n != y).take(2) {
        c.kill(n as usize).await;
    }
    let len = a.len() as u64;
    assert_eq!(open(false).await.read(0, len).await.unwrap(), a);
}

/// Dead hosts (connections that never answer, no RST) are probed in
/// parallel: four of them go Down in about one probe timeout, not four.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hung_nodes_go_down_together() {
    let c = Cluster::start(6).await;
    let mut hung = Vec::new();
    for _ in 0..4 {
        // Bound and listening (the kernel completes the handshake) but never
        // accepted or answered.
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let id = c.meta().add_node(&format!("http://{}", l.local_addr().unwrap())).await.unwrap().id;
        hung.push((l, id));
    }
    let mut m = c.manager().await;
    let t = std::time::Instant::now();
    let changes = m.health_pass().await.unwrap();
    let el = t.elapsed();
    for (_, id) in &hung {
        assert!(changes.contains(&(*id, NodeState::Down)), "{changes:?}");
    }
    assert!(el < Duration::from_millis(3500), "health pass took {el:?} for 4 hung nodes");
}

/// A newest epoch with an empty position (opened while a node was down),
/// on a volume whose writer stays open and renews its lease: one repair
/// pass gets the lease handed over (waiting for the writer's renewal and
/// claiming the hold metadata keeps for it), fills the position, and lets
/// go; the writer takes the lease back and carries on. Before, repair asked
/// once and left: the handover then sat unclaimed and the writer stalled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn newest_epoch_repair_takes_the_lease_from_an_active_writer() {
    use owfs_volume::session::{Session, RENEW_EVERY};
    use owfs_volume::volume::{VolumeLayout, Volumes};
    let mut c = Cluster::start(6).await;
    let vols = Volumes::connect(&c.meta_url).await.unwrap();
    vols.create_with("resil-active", 1 << 20, VolumeLayout::Segments).await.unwrap();
    let s = Arc::new(Session::open(&vols, "resil-active", 16).await.unwrap());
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
    c.kill(5).await; // acknowledged at k + 1; the next epoch opens without node 5
    s.write(4096, &block(2), true).await.unwrap();
    c.restart(5).await;
    s.write(8192, &block(3), true).await.unwrap();

    let logs = c.meta().seglogs().await.unwrap();
    assert_eq!(logs.len(), 1);
    let ino = logs[0].0;
    let newest = |c: &Cluster| {
        let meta = c.meta();
        async move { meta.inode(ino).await.unwrap().seg.unwrap().epochs.last().cloned().unwrap() }
    };
    let (epoch, nodes) = newest(&c).await;
    assert!(nodes.contains(&NO_NODE), "the writer's newest epoch is degraded: {nodes:?}");

    let cfg = ManagerConfig { down_out: Duration::ZERO, orphan_grace: Duration::ZERO, newest_idle: Duration::ZERO, ..Default::default() };
    let mut m = Manager::connect(&c.meta_url, cfg).await.unwrap();
    m.health_pass().await.unwrap();
    let t = std::time::Instant::now();
    let r = m.repair_pass().await.unwrap();
    let (e2, n2) = newest(&c).await;
    assert_eq!(r.stuck, 0, "{r:?}");
    assert!(e2 == epoch && !n2.contains(&NO_NODE), "one pass repairs it under an active writer: {r:?} {n2:?} ({:?})", t.elapsed());

    // The writer carries on, and everything survives two more failures.
    s.write(12288, &block(4), true).await.expect("writer gets the lease back");
    tick.abort();
    let _ = tick.await;
    Arc::try_unwrap(s).ok().expect("tick task gone").close().await;
    c.kill(0).await;
    c.kill(1).await;
    let r = Session::open(&vols, "resil-active", 16).await.unwrap();
    let got = r.read(0, 4 * 4096).await.expect("readable after two more failures");
    assert_eq!(got, [block(1), block(2), block(3), block(4)].concat());
    r.close().await;
}

/// Two nodes of a volume's newest epoch die (4+2: 4 live positions, below
/// the write quorum of 5). No writer can append to it any more, so repair
/// doesn't wait out `newest_idle` (default 20 s) with the epoch one failure
/// from loss: the first pass rebuilds it, under the writer's lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn newest_epoch_below_the_write_quorum_is_repaired_at_once() {
    use owfs_volume::session::{Session, RENEW_EVERY};
    use owfs_volume::volume::{VolumeLayout, Volumes};
    let mut c = Cluster::start(8).await;
    let vols = Volumes::connect(&c.meta_url).await.unwrap();
    vols.create_with("resil-frozen", 1 << 20, VolumeLayout::Segments).await.unwrap();
    let s = Arc::new(Session::open(&vols, "resil-frozen", 16).await.unwrap());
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

    let meta = c.meta();
    let ino = meta.seglogs().await.unwrap()[0].0;
    let (epoch, nodes) = meta.inode(ino).await.unwrap().seg.unwrap().epochs.last().cloned().unwrap();
    let cfg = meta.config().await.unwrap();
    let urls: Vec<String> = c.servers.iter().map(|s| s.0.clone()).collect();
    let index = |id: u32| {
        let url = &cfg.nodes.iter().find(|n| n.id == id).unwrap().url;
        urls.iter().position(|u| u == url).unwrap()
    };
    let (a, b) = (index(nodes[0]), index(nodes[1]));
    c.kill(a).await;
    c.kill(b).await;

    // Default newest_idle (20 s).
    let mcfg = ManagerConfig { down_out: Duration::ZERO, orphan_grace: Duration::ZERO, ..Default::default() };
    let mut m = Manager::connect(&c.meta_url, mcfg).await.unwrap();
    m.health_pass().await.unwrap(); // down
    m.health_pass().await.unwrap(); // out (down_out = 0)
    let r = m.repair_pass().await.unwrap();
    // (Handing the lease over may have rolled the writer to a new epoch.)
    let epochs = meta.inode(ino).await.unwrap().seg.unwrap().epochs;
    let dead = |n: &u32| *n == nodes[0] || *n == nodes[1];
    assert!(epochs.iter().all(|(_, n)| !n.iter().any(dead)), "first pass rebuilt epoch {epoch}: {r:?} {epochs:?}");
    let n2 = epochs.last().unwrap().1.clone();

    // The writer carries on; another failure (m = 2 again) loses nothing.
    s.write(8192, &block(3), true).await.expect("writer gets the lease back");
    tick.abort();
    let _ = tick.await;
    Arc::try_unwrap(s).ok().expect("tick task gone").close().await;
    c.kill(index(n2[2])).await;
    let r = Session::open(&vols, "resil-frozen", 16).await.unwrap();
    let got = r.read(0, 3 * 4096).await.expect("readable after one more failure");
    assert_eq!(got, [block(1), block(2), block(3)].concat());
    r.close().await;
}
