//! Wide stripes (16+2, 16+4) and per-file layouts on in-process clusters of
//! 18-24 real chunk servers (image files) and a real metadata service. The
//! cluster default stays 4+2; wide files ask for their own layout.
//! docs/design-wide-stripes.md.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::seglog::SegVolume;
use owfs_client::Client;
use owfs_core::placement::max_per_domain;
use owfs_core::StripeId;
use owfs_meta::fs::{Layout, NodeState, ROOT};
use owfs_meta::MetaService;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::task::JoinHandle;

const DEFAULT: Layout = Layout { data: 4, parity: 2, chunk_size: 16384 };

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
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 65536).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            servers.push((url, tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() })));
        }
        let urls: Vec<String> = servers.iter().map(|s| s.0.clone()).collect();
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 16 << 20).unwrap(), IoOptions::default())
            .unwrap();
        let svc = MetaService::format(io, DEFAULT, &urls).await.unwrap();
        let (meta_url, _) = serve(owfs_meta::router(Arc::new(svc))).await;
        Self { _dir: dir, meta_url, servers }
    }

    /// Stop chunk server `node` (node ids are registration order).
    async fn kill(&mut self, node: u32) {
        let s = &mut self.servers[node as usize].1;
        s.abort();
        let _ = s.await;
    }

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    /// A data client as daemons build it: the cluster's (4+2) layout.
    async fn dc(&self) -> Client {
        data_client(&self.meta().config().await.unwrap()).unwrap()
    }

    async fn create(&self, name: &str, layout: Layout) -> u64 {
        let m = self.meta().create_with_layout(ROOT, name, 0o644, layout).await.unwrap();
        m.inode.unwrap().ino
    }

    async fn write_file(&self, ino: u64, off: u64, data: &[u8]) {
        let mut c = StripeCache::open(self.meta(), self.dc().await, ino, true, 1000).await.unwrap();
        c.write(off, data).await.unwrap();
        c.flush().await.unwrap();
    }

    /// Read with a fresh client (no cached stripes or placements).
    async fn read_file(&self, ino: u64, off: u64, len: u64) -> Vec<u8> {
        StripeCache::open(self.meta(), self.dc().await, ino, true, 1).await.unwrap().read(off, len).await.unwrap()
    }

    /// Placements of every stripe of `ino`.
    async fn placements(&self, ino: u64) -> Vec<Vec<u32>> {
        self.meta().stripes(ino).await.unwrap().into_iter().map(|(_, l)| l.nodes).collect()
    }
}

fn sample(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| ((i.wrapping_mul(2654435761) >> 11) as u8).wrapping_add(seed)).collect()
}

/// Small reads at awkward offsets (inside a chunk, across chunk and stripe
/// boundaries) plus the whole file, compared with `want`.
async fn check_reads(c: &Cluster, ino: u64, want: &[u8], chunk: usize) {
    assert_eq!(c.read_file(ino, 0, want.len() as u64).await, want, "whole file");
    let len = want.len();
    for (off, n) in [(0, 4096), (100, 5000), (chunk - 10, 20), (3 * chunk + 4096, 8192), (len - 4096, 4096), (len / 2, 1)] {
        let got = c.read_file(ino, off as u64, n as u64).await;
        assert_eq!(got, &want[off..off + n], "read {n} at {off}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wide_stripe_files_survive_parity_many_losses() {
    for (layout, nodes) in [
        (Layout { data: 16, parity: 2, chunk_size: 16384 }, 18),
        (Layout { data: 16, parity: 4, chunk_size: 8192 }, 22),
    ] {
        let mut c = Cluster::start(nodes).await;
        let wide = c.create("wide", layout).await;
        let narrow = c.meta().create(ROOT, "narrow", 0o644).await.unwrap().inode.unwrap().ino;
        assert_eq!(c.meta().inode(wide).await.unwrap().layout, Some(layout));
        assert_eq!(c.meta().inode(narrow).await.unwrap().layout, Some(DEFAULT));

        let sb = layout.data as usize * layout.chunk_size as usize;
        let data = sample(3 * sb + sb / 3, 1); // three full stripes and a partial one
        let small = sample(200_000, 2);
        c.write_file(wide, 0, &data).await;
        c.write_file(narrow, 0, &small).await;
        // Partial-stripe overwrite (read-modify-write of one wide stripe).
        let patch = sample(10_000, 3);
        c.write_file(wide, sb as u64 + 12_345, &patch).await;
        let mut want = data.clone();
        want[sb + 12_345..sb + 12_345 + patch.len()].copy_from_slice(&patch);

        let wp = c.placements(wide).await;
        assert_eq!(wp.len(), 4, "stripes");
        for p in &wp {
            assert_eq!(p.len(), layout.width(), "one shard per node: {p:?}");
            assert_eq!(p.iter().collect::<std::collections::HashSet<_>>().len(), layout.width(), "distinct: {p:?}");
        }
        for p in c.placements(narrow).await {
            assert_eq!(p.len(), 6);
        }
        check_reads(&c, wide, &want, layout.chunk_size as usize).await;

        // Lose `parity` nodes that hold shards of the first stripe (two
        // data shards among them): everything still reads, small reads too.
        let victims: Vec<u32> = wp[0].iter().copied().step_by(3).take(layout.parity as usize).collect();
        for &v in &victims {
            c.kill(v).await;
        }
        check_reads(&c, wide, &want, layout.chunk_size as usize).await;
        assert_eq!(c.read_file(narrow, 0, small.len() as u64).await, small);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn degraded_range_reads_fetch_only_their_rows() {
    let mut c = Cluster::start(18).await;
    let layout = Layout { data: 16, parity: 2, chunk_size: 65536 };
    let ino = c.create("f", layout).await;
    let data = sample(16 * 65536, 9); // one full stripe
    c.write_file(ino, 0, &data).await;
    let (_, loc) = c.meta().stripes(ino).await.unwrap().remove(0);
    c.kill(loc.nodes[3]).await; // data shard 3

    let inode = c.meta().inode(ino).await.unwrap();
    let dc = c.dc().await.for_inode(&inode).unwrap();
    let sid = StripeId { inode: loc.ino, stripe: 0 };
    let before = dc.shard_bytes_read();
    // Blocks 5..7 of shard 3, rebuilt from rows 5..7 of the others.
    let got = dc.read_range_degraded(sid, &loc, 3, 5, 2).await.unwrap();
    let start = 3 * 65536 + 5 * 4096;
    assert_eq!(got, &data[start..start + 8192]);
    let moved = dc.shard_bytes_read() - before;
    assert!(moved <= 17 * 8192, "read {moved} bytes, not whole chunks");
    // Parity shards work as sources too: lose another data shard.
    c.kill(loc.nodes[0]).await;
    let got = dc.read_range_degraded(sid, &loc, 0, 0, 16).await.unwrap();
    assert_eq!(got, &data[..65536]);
    // Beyond parity: nothing to decode from.
    c.kill(loc.nodes[17]).await;
    assert!(dc.read_range_degraded(sid, &loc, 3, 0, 1).await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn degraded_small_reads_through_the_cache_fetch_only_their_rows() {
    let mut c = Cluster::start(18).await;
    let layout = Layout { data: 16, parity: 2, chunk_size: 65536 };
    let ino = c.create("f", layout).await;
    let data = sample(2 * 16 * 65536, 4); // two full stripes
    c.write_file(ino, 0, &data).await;
    let (_, loc) = c.meta().stripes(ino).await.unwrap().remove(0);
    c.kill(loc.nodes[3]).await; // data shard 3 of stripe 0

    let dc = c.dc().await;
    let cache = StripeCache::open(c.meta(), dc.clone(), ino, true, 1).await.unwrap();
    // 4 KiB inside the lost shard: rows 5 of the 16 others, not the stripe.
    let off = 3 * 65536 + 5 * 4096;
    let before = dc.shard_bytes_read();
    assert_eq!(cache.read(off as u64, 4096).await.unwrap(), &data[off..off + 4096]);
    let moved = dc.shard_bytes_read() - before;
    assert!(moved <= 17 * 4096, "degraded 4 KiB read moved {moved} bytes");
    // Across the lost shard's end into a live one: rebuilt + direct rows.
    let off = 4 * 65536 - 6000;
    let before = dc.shard_bytes_read();
    assert_eq!(cache.read(off as u64, 12000).await.unwrap(), &data[off..off + 12000]);
    let moved = dc.shard_bytes_read() - before;
    assert!(moved <= 17 * 2 * 4096 + 3 * 4096, "moved {moved} bytes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wide_segment_volume_survives_parity_losses() {
    let mut c = Cluster::start(20).await;
    let layout = Layout { data: 16, parity: 4, chunk_size: 65536 };
    let meta = c.meta();
    let ino = c.create("segvol", layout).await;
    meta.seg_init(ino).await.unwrap();
    let size = 32u64 << 20;
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(size), ..Default::default() }).await.unwrap();

    let mut image = vec![0u8; size as usize];
    let mut w = SegVolume::open(c.meta(), c.dc().await, ino).await.unwrap();
    w.reload(true).await.unwrap();
    // Large sequential, then scattered small writes (partial segments).
    let big = sample(5 << 20, 4);
    w.write(1 << 20, &big).await.unwrap();
    image[1 << 20..(1 << 20) + big.len()].copy_from_slice(&big);
    for i in 0..300u64 {
        let off = (i * 7919 % 8000) * 4096;
        let b = sample(4096, i as u8);
        w.write(off, &b).await.unwrap();
        image[off as usize..off as usize + 4096].copy_from_slice(&b);
        if i % 50 == 0 {
            w.flush().await.unwrap();
        }
    }
    w.flush().await.unwrap();
    w.checkpoint().await.unwrap();
    drop(w);

    let seg = meta.inode(ino).await.unwrap().seg.unwrap();
    for (e, nodes) in &seg.epochs {
        assert_eq!(nodes.len(), 20, "epoch {e}: k+m nodes");
    }
    let reader = SegVolume::open(c.meta(), c.dc().await, ino).await.unwrap();
    assert_eq!(reader.read(0, size).await.unwrap(), image);

    // Four of the first epoch's nodes die (data and parity shards).
    let first = &seg.epochs[0].1;
    for &n in [first[0], first[5], first[15], first[19]].iter() {
        c.kill(n).await;
    }
    let reader = SegVolume::open(c.meta(), c.dc().await, ino).await.unwrap();
    assert_eq!(reader.read(0, size).await.unwrap(), image);
    for off in [0u64, 4096 * 13, (1 << 20) + 4096 * 7, 3 << 20] {
        assert_eq!(reader.read(off, 4096).await.unwrap(), &image[off as usize..off as usize + 4096], "4K at {off}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn wide_layouts_spread_over_failure_domains() {
    // 24 drives in 12 servers of 2: 16+2 needs 9 domains, 16+4 needs 5.
    let mut c = Cluster::start(24).await;
    let server = |n: u32| format!("server-{}", n / 2);
    for id in 0..24 {
        c.meta().set_node_domain(id, &server(id)).await.unwrap();
    }
    let mut files = Vec::new();
    for (name, layout) in [("a", Layout { data: 16, parity: 2, chunk_size: 8192 }), ("b", Layout { data: 16, parity: 4, chunk_size: 8192 })] {
        let ino = c.create(name, layout).await;
        let data = sample(10 * 16 * 8192, name.as_bytes()[0]);
        c.write_file(ino, 0, &data).await;
        for p in c.placements(ino).await {
            let worst = max_per_domain(p.iter().copied(), server);
            assert!(worst <= 2, "{layout}: {worst} shards on one server: {p:?}");
            assert!(worst <= layout.parity as usize);
        }
        files.push((ino, data));
    }
    // A whole server (both drives) fails: every stripe still reads.
    c.kill(6).await;
    c.kill(7).await;
    for (ino, data) in &files {
        assert_eq!(c.read_file(*ino, 0, data.len() as u64).await, *data);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layouts_are_checked_at_create() {
    let c = Cluster::start(18).await;
    let meta = c.meta();
    // Too wide for 18 nodes, outside the limits, or a bad chunk size.
    for bad in [
        Layout { data: 16, parity: 4, chunk_size: 0 },
        Layout { data: 17, parity: 2, chunk_size: 0 },
        Layout { data: 16, parity: 5, chunk_size: 0 },
        Layout { data: 8, parity: 2, chunk_size: 1000 },
    ] {
        let e = meta.create_with_layout(ROOT, "x", 0o644, bad).await.unwrap_err();
        assert!(e.to_string().contains("EINVAL"), "{bad:?}: {e}");
    }
    assert!(meta.lookup(ROOT, "x").await.is_err());
    // Chunk size 0 = the cluster's.
    let ino = c.create("y", Layout { data: 16, parity: 2, chunk_size: 0 }).await;
    assert_eq!(meta.inode(ino).await.unwrap().layout, Some(Layout { data: 16, parity: 2, chunk_size: DEFAULT.chunk_size }));
    // Out nodes don't count toward the width.
    meta.set_node_state(17, NodeState::Out).await.unwrap();
    assert!(meta.create_with_layout(ROOT, "z", 0o644, Layout { data: 16, parity: 2, chunk_size: 0 }).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filesystem_default_layout_applies_to_its_files() {
    let c = Cluster::start(18).await;
    let meta = c.meta();
    let wide = Layout { data: 16, parity: 2, chunk_size: 0 };
    let req = owfs_meta::access::FsCreateReq { tenant: None, name: "wide".into(), layout: Some(wide), volume_layout: None, quota: Default::default() };
    let f = meta.fs_create(&req).await.unwrap();
    let resolved = Layout { chunk_size: DEFAULT.chunk_size, ..wide };
    assert_eq!(f.fs.layout, Some(resolved), "chunk size 0 = the server's");

    // A file in it gets 16+2 without asking; an explicit layout wins.
    let ino = meta.create(f.root, "data", 0o644).await.unwrap().inode.unwrap().ino;
    assert_eq!(meta.inode(ino).await.unwrap().layout, Some(resolved));
    let own = Layout { data: 8, parity: 2, chunk_size: 8192 };
    let other = meta.create_with_layout(f.root, "other", 0o644, own).await.unwrap().inode.unwrap();
    assert_eq!(other.layout, Some(own));
    // Files elsewhere keep the server default.
    let plain = meta.create(ROOT, "plain", 0o644).await.unwrap().inode.unwrap();
    assert_eq!(plain.layout, Some(DEFAULT));

    let data = sample(2 * 16 * 16384 + 777, 5);
    c.write_file(ino, 0, &data).await;
    assert!(c.placements(ino).await.iter().all(|p| p.len() == 18));
    assert_eq!(c.read_file(ino, 0, data.len() as u64).await, data);

    // Too wide for the cluster: refused for filesystems too.
    let req = owfs_meta::access::FsCreateReq { layout: Some(Layout { data: 16, parity: 4, chunk_size: 0 }), name: "w2".into(), ..req };
    assert!(meta.fs_create(&req).await.is_err());
}

/// W5: new data goes preferentially to emptier nodes (weighted by free
/// space), with every stripe still on distinct nodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn placement_prefers_emptier_nodes() {
    let c = Cluster::start(12).await;
    let dc = c.dc().await;
    // Fill nodes 0..4 to ~75% (32 MiB drives) with unrelated chunks.
    let junk = vec![0xa5u8; 65536];
    for node in 0..4u32 {
        for i in 0..380u64 {
            let id = owfs_core::ChunkId { stripe: StripeId { inode: 999_999, stripe: i }, version: 1, index: node as u8 };
            assert!(dc.put_shard(node, &id, junk.clone()).await);
        }
    }
    dc.refresh_load().await;
    assert!(dc.node_free(0).unwrap() < 0.3 && dc.node_free(5).unwrap() > 0.9, "{:?} {:?}", dc.node_free(0), dc.node_free(5));

    let ino = c.meta().create(ROOT, "f", 0o644).await.unwrap().inode.unwrap().ino;
    let data = sample(200 * 4 * 16384, 3); // 200 stripes of 4+2
    let mut cache = StripeCache::open(c.meta(), dc.clone(), ino, true, 1000).await.unwrap();
    cache.write(0, &data).await.unwrap();
    cache.flush().await.unwrap();
    let mut per_node = [0usize; 12];
    for p in c.placements(ino).await {
        assert_eq!(p.iter().collect::<std::collections::HashSet<_>>().len(), 6, "distinct: {p:?}");
        for n in p {
            per_node[n as usize] += 1;
        }
    }
    let full: usize = per_node[..4].iter().sum::<usize>() / 4;
    let empty: usize = per_node[4..].iter().sum::<usize>() / 8;
    // Free ~0.25 vs ~1.0: full nodes get well under half the shards each.
    assert!(full * 2 < empty, "full nodes {full} vs empty {empty} shards each: {per_node:?}");
    assert_eq!(c.read_file(ino, 0, data.len() as u64).await, data);
}

/// The manager repairs every file with that file's own layout (a 4+2 client
/// indexing an 18-shard placement used to panic the repair pass).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn manager_rebuilds_wide_stripes_with_their_layout() {
    use owfs_manager::{Manager, ManagerConfig};
    let mut c = Cluster::start(20).await;
    let layout = Layout { data: 16, parity: 2, chunk_size: 16384 };
    let ino = c.create("wide", layout).await;
    let data = sample(3 * 16 * 16384, 8);
    c.write_file(ino, 0, &data).await;
    let victim = c.placements(ino).await[0][4];
    c.kill(victim).await;

    let cfg = ManagerConfig { down_out: std::time::Duration::ZERO, orphan_grace: std::time::Duration::ZERO, max_moves: 1000, ..Default::default() };
    let mut m = Manager::connect(&c.meta_url, cfg).await.unwrap();
    m.health_pass().await.unwrap(); // down
    m.health_pass().await.unwrap(); // out
    let r = m.repair_pass().await.unwrap();
    assert!(r.shards_rebuilt > 0 && r.stuck == 0, "{r:?}");
    let _ = m.rebalance_pass().await.unwrap();
    let _ = m.scrub_pass().await.unwrap();
    for p in c.placements(ino).await {
        assert_eq!(p.len(), 18, "placement keeps its width: {p:?}");
        assert!(!p.contains(&victim), "rebuilt off the dead node: {p:?}");
    }
    assert_eq!(c.read_file(ino, 0, data.len() as u64).await, data, "{r:?}");
    // Full protection is back: two more failures (parity 2) are survivable.
    let p0 = c.placements(ino).await[0].clone();
    c.kill(p0[0]).await;
    c.kill(p0[9]).await;
    assert_eq!(c.read_file(ino, 0, data.len() as u64).await, data);
}

/// Two servers (2 drives each): 1+1 and 2+2 put at most `parity` shards on
/// a server, so a whole server can fail. Stripes and segment volumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn small_layouts_survive_a_server_of_two() {
    let mut c = Cluster::start(4).await;
    let server = |n: u32| format!("server-{}", n / 2);
    for id in 0..4 {
        c.meta().set_node_domain(id, &server(id)).await.unwrap();
    }
    let mut files = Vec::new();
    for (name, layout) in [("mirror", Layout { data: 1, parity: 1, chunk_size: 16384 }), ("k2m2", Layout { data: 2, parity: 2, chunk_size: 16384 })] {
        let ino = c.create(name, layout).await;
        let data = sample(7 * layout.data as usize * 16384 + 999, name.len() as u8);
        c.write_file(ino, 0, &data).await;
        for p in c.placements(ino).await {
            assert_eq!(p.len(), layout.width());
            assert!(max_per_domain(p.iter().copied(), server) <= layout.parity as usize, "{layout}: {p:?}");
        }
        files.push((ino, data));
    }
    let meta = c.meta();
    let seg = c.create("segs", Layout { data: 2, parity: 2, chunk_size: 16384 }).await;
    meta.seg_init(seg).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino: seg, size: Some(4 << 20), ..Default::default() }).await.unwrap();
    let image = sample(4 << 20, 11);
    {
        let mut w = SegVolume::open(c.meta(), c.dc().await, seg).await.unwrap();
        w.reload(true).await.unwrap();
        w.write(0, &image).await.unwrap();
        w.flush().await.unwrap();
    }
    // Server 1 (nodes 2 and 3) fails.
    c.kill(2).await;
    c.kill(3).await;
    for (ino, data) in &files {
        assert_eq!(c.read_file(*ino, 0, data.len() as u64).await, *data);
        assert_eq!(c.read_file(*ino, 5000, 4096).await, &data[5000..9096], "small degraded read");
    }
    let r = SegVolume::open(c.meta(), c.dc().await, seg).await.unwrap();
    assert_eq!(r.read(0, 4 << 20).await.unwrap(), image);
}
