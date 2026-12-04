//! Data reduction on segment volumes (docs/design-reduce.md) against a real
//! metadata service and v3 chunk servers: compression, zero blocks and
//! dedup read back exactly, survive replay, checkpoints, degraded reads,
//! the cleaner, snapshots and clones, checked against a reference model.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::seglog::{SegVolume, BLOCK};
use owfs_client::ClientError;
use owfs_meta::fs::{Compress, FsError, Layout, Reduce, ROOT};
use owfs_meta::{MetaService, SetAttrReq};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;

/// 64 KiB shards: 4+2 segments of up to 64 slots.
const CS: usize = 64 * 1024;

struct Cluster {
    _dir: tempfile::TempDir,
    meta_url: String,
    servers: Vec<JoinHandle<()>>,
}

impl Cluster {
    async fn start(n: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut urls, mut servers) = (Vec::new(), Vec::new());
        for i in 0..n {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, 64 * 1024).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", l.local_addr().unwrap()));
            servers.push(tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }));
        }
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 16 << 20).unwrap(), IoOptions::default())
            .unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_url = format!("http://{}", l.local_addr().unwrap());
        let router = owfs_meta::router(Arc::new(svc));
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        Self { _dir: dir, meta_url, servers }
    }

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    async fn volume(&self, name: &str, size: u64, reduce: Reduce) -> u64 {
        let meta = self.meta();
        let ino = meta.create(ROOT, name, 0o600).await.unwrap().inode.unwrap().ino;
        meta.seg_init(ino).await.unwrap();
        meta.setattr(SetAttrReq { ino, size: Some(size), ..Default::default() }).await.unwrap();
        meta.seg_set_reduce(ino, reduce).await.unwrap();
        ino
    }

    async fn open(&self, ino: u64, writer: bool) -> SegVolume {
        let meta = self.meta();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
        if writer {
            v.reload(true).await.unwrap();
        }
        v
    }

    async fn kill(&mut self, i: usize) {
        self.servers[i].abort();
        while !self.servers[i].is_finished() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Log-like text: compresses well, but no two blocks are identical.
fn text(n: usize, seed: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(n + 128);
    let mut i = 0u64;
    while out.len() < n {
        out.extend_from_slice(
            format!("2026-12-03T10:{:02}:{:02}.{:06} node{} owfs-chunkserver[{}]: put chunk {} len {} ok\n", i / 60 % 60, i % 60, i * 7919 % 1_000_000, seed % 7, 4000 + seed, i * 31 + seed, i % 4096).as_bytes(),
        );
        i += 1;
    }
    out.truncate(n);
    out
}

fn noise(n: usize, seed: u64) -> Vec<u8> {
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    (0..n).map(|_| r.next() as u8).collect()
}

fn configs() -> Vec<(&'static str, Reduce)> {
    let base = Reduce::default();
    vec![
        ("lz4", Reduce { compress: Compress::Lz4, ..base }),
        ("zstd", Reduce { compress: Compress::Zstd { level: 3 }, unit: 16, ..base }),
        ("zeros", Reduce { zeros: true, ..base }),
        ("dedup", Reduce { dedup: true, ..base }),
        ("all", Reduce { compress: Compress::Lz4, unit: 4, zeros: true, dedup: true }),
        ("all-unit1", Reduce { compress: Compress::Zstd { level: 1 }, unit: 1, zeros: true, dedup: true }),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reduced_volumes_read_back_replay_and_checkpoint() {
    let c = Cluster::start(6).await;
    let size: u64 = 4 << 20;
    for (name, red) in configs() {
        let ino = c.volume(name, size, red).await;
        let mut v = c.open(ino, true).await;
        assert_eq!(v.reduce_setting(), red);
        let mut image = vec![0u8; size as usize];
        let put = |image: &mut Vec<u8>, off: usize, d: &[u8]| image[off..off + d.len()].copy_from_slice(d);

        let a = text(512 << 10, 1);
        v.write(0, &a).await.unwrap();
        put(&mut image, 0, &a);
        let b = noise(256 << 10, 2);
        v.write(512 << 10, &b).await.unwrap();
        put(&mut image, 512 << 10, &b);
        v.write(768 << 10, &vec![0u8; 256 << 10]).await.unwrap(); // explicit zeros (not TRIM)
        v.flush().await.unwrap();
        // A copy of already-durable data (dedup: references), and a copy
        // inside one write (dedup within a segment).
        v.write(1 << 20, &a).await.unwrap();
        put(&mut image, 1 << 20, &a);
        let mut twice = noise(64 << 10, 3);
        twice.extend_from_within(..);
        v.write(2 << 20, &twice).await.unwrap();
        put(&mut image, 2 << 20, &twice);
        // Unaligned overwrites inside compressed units, read before durable.
        let small = noise(5000, 4);
        v.write(3 * 4096 + 100, &small).await.unwrap();
        put(&mut image, 3 * 4096 + 100, &small);
        assert_eq!(v.read(0, size).await.unwrap(), image, "{name}: before flush");
        v.flush().await.unwrap();
        assert_eq!(v.read(0, size).await.unwrap(), image, "{name}: durable");
        assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "{name}: replayed");

        // Every block read alone (unit edges, refs into units).
        for blk in (0..1024).step_by(7) {
            let off = blk * BLOCK as u64;
            assert_eq!(v.read(off, 4096).await.unwrap(), &image[off as usize..off as usize + 4096], "{name}: block {blk}");
        }

        v.checkpoint().await.unwrap();
        let more = text(100_000, 5);
        v.write(3_000_000, &more).await.unwrap();
        put(&mut image, 3_000_000, &more);
        v.flush().await.unwrap();
        assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "{name}: checkpoint + replay");

        let st = v.reduce_stats();
        println!("{name}: {st:?} ratio {:.2}", st.ratio());
        assert!(st.stored_blocks <= st.logical_blocks, "{name}: {st:?}");
        match name {
            "lz4" | "zstd" => assert!(st.ratio() > 1.5, "{name}: {st:?}"),
            "dedup" => assert!(st.stored_blocks + 128 + 16 <= st.logical_blocks, "{name}: copies shared: {st:?}"),
            "all" | "all-unit1" => assert!(st.ratio() > 2.0, "{name}: {st:?}"),
            _ => {}
        }
        // The writer reopened (replay from the checkpoint) keeps working.
        drop(v);
        let w = c.open(ino, true).await;
        w.write(4096, &text(8192, 6)).await.unwrap();
        put(&mut image, 4096, &text(8192, 6));
        w.flush().await.unwrap();
        assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "{name}: second writer");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compressed_data_survives_lost_nodes() {
    let mut c = Cluster::start(6).await;
    let size: u64 = 2 << 20;
    let red = Reduce { compress: Compress::Lz4, zeros: true, dedup: true, unit: 8 };
    let ino = c.volume("v", size, red).await;
    let v = c.open(ino, true).await;
    let mut image = text(size as usize, 9);
    image[(1 << 20)..(1 << 20) + 300_000].copy_from_slice(&noise(300_000, 1));
    v.write(0, &image).await.unwrap();
    v.flush().await.unwrap();
    drop(v);
    // m = 2: any two nodes may go.
    c.kill(0).await;
    c.kill(3).await;
    let r = c.open(ino, false).await;
    assert_eq!(r.read(0, size).await.unwrap(), image, "degraded reads decode the units");
    for off in [0u64, 4096 * 13, (1 << 20) + 4096 * 3] {
        assert_eq!(r.read(off, 4096).await.unwrap(), &image[off as usize..off as usize + 4096]);
    }
}

/// Random writes (compressible, incompressible, zeros, copies of other
/// ranges), TRIMs, cleaner passes, a snapshot, writer handovers: the volume,
/// fresh replays and the snapshot always match the model.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn randomized_reduction_with_cleaner_snapshots_and_clones() {
    let c = Cluster::start(8).await;
    let size: u64 = 2 << 20;
    let nb = size / BLOCK as u64;
    let red = Reduce { compress: Compress::Zstd { level: 1 }, unit: 8, zeros: true, dedup: true };
    let ino = c.volume("v", size, red).await;
    let mut image = vec![0u8; size as usize];
    let mut v = c.open(ino, true).await;
    let mut rng = Rng(77);
    let mut snap: Option<Vec<u8>> = None;
    for step in 0..400u64 {
        let lba = rng.below(nb - 1);
        let n = (1 + rng.below(40)).min(nb - lba);
        let (off, len) = ((lba * BLOCK as u64) as usize, (n * BLOCK as u64) as usize);
        match rng.below(10) {
            0..=2 => {
                let d = text(len, step);
                v.write(off as u64, &d).await.unwrap();
                image[off..off + len].copy_from_slice(&d);
            }
            3 => {
                let d = noise(len, step);
                v.write(off as u64, &d).await.unwrap();
                image[off..off + len].copy_from_slice(&d);
            }
            4 => {
                v.write(off as u64, &vec![0u8; len]).await.unwrap();
                image[off..off + len].fill(0);
            }
            5 | 6 => {
                // Copy another range (dedup), sometimes unaligned.
                let src = rng.below(nb - n) * BLOCK as u64;
                let d = image[src as usize..src as usize + len].to_vec();
                let o = if rng.below(4) == 0 { off as u64 + 17 } else { off as u64 };
                let l = (len as u64).min(size - o) as usize;
                v.write(o, &d[..l]).await.unwrap();
                image[o as usize..o as usize + l].copy_from_slice(&d[..l]);
            }
            7 => {
                v.zero(off as u64 + 5, len as u64 - 5).await.unwrap();
                image[off + 5..off + len].fill(0);
            }
            8 => v.flush().await.unwrap(),
            _ => {
                let (freed, moved) = v.clean(4, 0.9, Duration::ZERO).await.unwrap();
                if freed > 0 {
                    assert!(moved > 0 || freed > 0);
                }
            }
        }
        if step == 150 {
            v.snapshot("s1").await.unwrap();
            snap = Some(image.clone());
        }
        if step % 97 == 96 {
            v.flush().await.unwrap();
            assert_eq!(v.read(0, size).await.unwrap(), image, "step {step}");
            drop(v);
            assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "replay at step {step}");
            v = c.open(ino, true).await;
        }
    }
    v.flush().await.unwrap();
    assert_eq!(v.read(0, size).await.unwrap(), image);
    let s = SegVolume::open_snapshot(c.meta(), data_client(&c.meta().config().await.unwrap()).unwrap(), ino, "s1").await.unwrap();
    assert_eq!(s.read(0, size).await.unwrap(), snap.clone().unwrap(), "snapshot unchanged after cleaning");
    // Clean everything cleanable, then check again from scratch.
    for _ in 0..4 {
        v.clean(16, 1.01, Duration::ZERO).await.unwrap();
    }
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "after full cleaning");
    let st = v.reduce_stats();
    assert!(st.ratio() > 1.2, "{st:?}");

    // A linked clone of the snapshot, written with reduction too.
    let meta = c.meta();
    let cl = meta.clone_file(owfs_meta::CloneReq { src: ino, snapshot: "s1".into(), parent: ROOT, name: "clone".into(), mode: 0o600 }).await.unwrap().inode.unwrap().ino;
    meta.seg_set_reduce(cl, red).await.unwrap();
    let cv = c.open(cl, true).await;
    let mut cimage = snap.unwrap();
    let d = text(200_000, 999);
    cv.write(12345, &d).await.unwrap();
    cimage[12345..12345 + d.len()].copy_from_slice(&d);
    cv.flush().await.unwrap();
    assert_eq!(c.open(cl, false).await.read(0, size).await.unwrap(), cimage, "clone");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reduce_setting_is_validated() {
    let c = Cluster::start(6).await;
    let meta = c.meta();
    let ino = c.volume("v", 1 << 20, Reduce::default()).await;
    let bad = [Reduce { unit: 0, ..Reduce::default() }, Reduce { unit: 17, ..Reduce::default() }, Reduce { compress: Compress::Zstd { level: 40 }, ..Reduce::default() }];
    for r in bad {
        assert!(matches!(meta.seg_set_reduce(ino, r).await, Err(ClientError::Fs(FsError::Invalid))), "{r:?}");
    }
    // Not a segment volume.
    let f = meta.create(ROOT, "plain", 0o600).await.unwrap().inode.unwrap().ino;
    assert!(matches!(meta.seg_set_reduce(f, Reduce { zeros: true, ..Reduce::default() }).await, Err(ClientError::Fs(FsError::Invalid))));
    // Stored, and absent from the inode when off.
    meta.seg_set_reduce(ino, Reduce { compress: Compress::Lz4, ..Reduce::default() }).await.unwrap();
    assert_eq!(meta.inode(ino).await.unwrap().seg.unwrap().reduce.compress, Compress::Lz4);
}

/// W1: a shard replaced behind the volume's back with other valid-looking
/// data (a misdirected or lost write: the chunk server's own CRCs match) is
/// caught by the integrity tags in the summary, and repaired from the
/// other shards, for plain and compressed volumes, including a shard that
/// holds the summary itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn integrity_tags_catch_misdirected_shards_and_repair() {
    use owfs_core::{ChunkId, StripeId};
    use owfs_meta::fs::SEG_STRIPE;
    let c = Cluster::start(6).await;
    let size: u64 = 2 << 20;
    for (name, red) in [("plain", Reduce::default()), ("lz4", Reduce { compress: Compress::Lz4, dedup: true, ..Reduce::default() })] {
        let ino = c.volume(name, size, red).await;
        let v = c.open(ino, true).await;
        let mut image = text(size as usize, 3);
        image[(1 << 20)..].copy_from_slice(&noise(1 << 20, 4));
        v.write(0, &image).await.unwrap();
        v.flush().await.unwrap();
        let clean = v.verify(0, size / BLOCK as u64, false).await.unwrap();
        assert!(clean.bad.is_empty() && clean.bad_summaries.is_empty(), "{name}: {clean:?}");
        assert_eq!(clean.untagged, 0, "{name}: every segment has tags at this level");
        assert!(clean.checked >= size / BLOCK as u64, "{name}: {clean:?}");

        let meta = c.meta();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        let seg = meta.inode(ino).await.unwrap().seg.unwrap();
        let (epoch, nodes) = seg.epochs.last().cloned().unwrap();
        let id = |s: u64, i: usize| ChunkId { stripe: StripeId { inode: ino, stripe: SEG_STRIPE | epoch }, version: s, index: i as u8 };
        // Shards 1 and 0 of two segments get another segment's bytes.
        let mut damaged = 0;
        for (victim, donor, shard) in [(1u64, 3u64, 1usize), (2, 4, 0)] {
            let orig = dc.get_raw(nodes[shard], &id(victim, shard)).await.expect("victim shard");
            let mut other = dc.get_raw(nodes[shard], &id(donor, shard)).await.expect("donor shard");
            other.resize(orig.len(), 0x5a);
            if other == orig {
                continue;
            }
            assert!(dc.put_shard(nodes[shard], &id(victim, shard), other).await);
            damaged += 1;
        }
        assert_eq!(damaged, 2);
        let found = v.verify(0, size / BLOCK as u64, false).await.unwrap();
        assert!(!found.bad.is_empty(), "{name}: damage detected: {found:?}");
        assert_eq!(found.bad_summaries.len(), 1, "{name}: the shard holding segment 2's summary: {found:?}");
        let fixed = v.verify(0, size / BLOCK as u64, true).await.unwrap();
        assert_eq!(fixed.repaired as usize, fixed.bad.len(), "{name}: every bad block rebuilt: {fixed:?}");
        let got = v.read(0, size).await.unwrap();
        let diff: Vec<usize> = (0..image.len() / BLOCK).filter(|&b| got[b * BLOCK..(b + 1) * BLOCK] != image[b * BLOCK..(b + 1) * BLOCK]).collect();
        assert!(diff.is_empty(), "{name}: wrong blocks after repair {diff:?}; found {:?} fixed {:?}", found.bad.iter().map(|b| b.0).collect::<Vec<_>>(), fixed);
        assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "{name}: and after replay");
        let again = v.verify(0, size / BLOCK as u64, false).await.unwrap();
        assert!(again.bad.is_empty(), "{name}: {again:?}");
        drop(v);
    }
}
