//! Segment-log volumes against a real metadata service and v3 chunk
//! servers: writes/reads/holes, replay from checkpoints, node failures during
//! writes, and a randomized crash/replay test against a reference model.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::seglog::{SegVolume, BLOCK};
use owfs_client::ClientError;
use owfs_core::{ChunkId, StripeId};
use owfs_meta::fs::{FsError, Layout, ROOT, SEG_STRIPE};
use owfs_meta::{MetaService, SetAttrReq};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::task::JoinHandle;

/// Every test runs its own in-process cluster (6-8 chunk servers and their
/// connections), all in one process: a 1024 soft limit on open files made
/// them fail at random with EMFILE. Lift it to the hard limit, once.
fn raise_nofile() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| unsafe {
        let mut r = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut r) == 0 {
            // macOS refuses RLIM_INFINITY here: cap it.
            let want = r.rlim_max.min(65536);
            if r.rlim_cur < want {
                r.rlim_cur = want;
                libc::setrlimit(libc::RLIMIT_NOFILE, &r);
            }
        }
    });
}

/// Small shards (16 KiB = 4 blocks) so tests produce many segments and epochs.
const CS: usize = 16 * 1024;

struct Cluster {
    _dir: tempfile::TempDir,
    meta_url: String,
    servers: Vec<JoinHandle<()>>,
    addrs: Vec<String>,
}

impl Cluster {
    async fn start(n: usize) -> Self {
        raise_nofile();
        let dir = tempfile::tempdir().unwrap();
        let (mut urls, mut servers, mut addrs) = (Vec::new(), Vec::new(), Vec::new());
        for i in 0..n {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 48 << 20, 64 * 1024).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", l.local_addr().unwrap()));
            addrs.push(l.local_addr().unwrap().to_string());
            servers.push(tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }));
        }
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 16 << 20).unwrap(), IoOptions::default())
            .unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_url = format!("http://{}", l.local_addr().unwrap());
        let router = owfs_meta::router(Arc::new(svc));
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        Self { _dir: dir, meta_url, servers, addrs }
    }

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    async fn volume(&self, name: &str, size: u64) -> u64 {
        let meta = self.meta();
        let ino = meta.create(ROOT, name, 0o600).await.unwrap().inode.unwrap().ino;
        meta.seg_init(ino).await.unwrap();
        meta.setattr(SetAttrReq { ino, size: Some(size), ..Default::default() }).await.unwrap();
        ino
    }

    /// Open as a reader (replays), optionally becoming the writer.
    async fn open(&self, ino: u64, writer: bool) -> SegVolume {
        let meta = self.meta();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
        if writer {
            v.reload(true).await.unwrap();
        }
        v
    }

    /// Bring a killed chunk server back on the same address and device.
    async fn restart(&mut self, i: usize) {
        let path = self._dir.path().join(format!("cs{i}.img"));
        let io = IoEngine::start(FileDevice::open_with_wait(&path, std::time::Duration::from_secs(5)).unwrap(), IoOptions::default()).unwrap();
        let store = ChunkStore::open(io).await.unwrap();
        let l = tokio::net::TcpListener::bind(&self.addrs[i]).await.unwrap();
        self.servers[i] = tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }

    async fn kill(&mut self, i: usize) {
        if self.servers[i].is_finished() {
            return; // already dead (a JoinHandle can't be awaited twice)
        }
        self.servers[i].abort();
        // (Polling a finished handle panics: a node may be killed twice.)
        while !self.servers[i].is_finished() {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }
}

fn pattern(n: usize, seed: u64) -> Vec<u8> {
    (0..n as u64).map(|i| (i.wrapping_mul(2654435761).wrapping_add(seed * 977) >> 7) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_reads_holes_and_replay() {
    let c = Cluster::start(6).await;
    let size = 4 << 20;
    let ino = c.volume("v", size).await;
    let mut image = vec![0u8; size as usize];
    let mut v = c.open(ino, true).await;

    // Unaligned writes of many sizes, some overlapping.
    let writes = [(0usize, 4096usize), (4096 * 3 + 7, 10_000), (100_000, 300_000), (5000, 3), (1 << 20, 65536), (2_000_000, 1)];
    for (i, &(off, len)) in writes.iter().enumerate() {
        let d = pattern(len, i as u64);
        v.write(off as u64, &d).await.unwrap();
        image[off..off + len].copy_from_slice(&d);
    }
    // Readable before and after it's durable.
    assert_eq!(v.read(0, 400_000).await.unwrap(), &image[..400_000]);
    v.flush().await.unwrap();
    assert_eq!(v.read(0, size).await.unwrap(), image);

    // Holes: a big aligned range and an unaligned one.
    v.zero(4096, 1 << 20).await.unwrap();
    image[4096..4096 + (1 << 20)].fill(0);
    v.zero(1_999_990, 20).await.unwrap();
    image[1_999_990..2_000_010].fill(0);
    v.flush().await.unwrap();
    assert_eq!(v.read(0, size).await.unwrap(), image);

    // A fresh reader replays the log to the same contents.
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image);

    // Checkpoint, write more, replay = checkpoint + later segments.
    v.checkpoint().await.unwrap();
    let ck = c.meta().inode(ino).await.unwrap().seg.unwrap().checkpoint.expect("recorded");
    assert!(ck.nsegs >= 1 && ck.bytes > 0);
    v.write(3_000_000, &pattern(50_000, 9)).await.unwrap();
    image[3_000_000..3_050_000].copy_from_slice(&pattern(50_000, 9));
    v.flush().await.unwrap();
    let r = c.open(ino, false).await;
    assert_eq!(r.read(0, size).await.unwrap(), image);
    assert!(r.map_extents() < 40, "map stays compact: {} extents", r.map_extents());

    // Out of range is refused.
    assert!(matches!(v.write(size - 10, &[1; 20]).await, Err(ClientError::OutOfRange { .. })));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_failure_moves_to_a_new_epoch_and_data_survives() {
    let mut c = Cluster::start(8).await;
    let size = 2 << 20;
    let ino = c.volume("v", size).await;
    let mut image = vec![0u8; size as usize];
    let v = c.open(ino, true).await;
    for i in 0..20u64 {
        let off = (i * 37_123) as usize % (size as usize - 9000);
        let d = pattern(9000, i);
        v.write(off as u64, &d).await.unwrap();
        image[off..off + 9000].copy_from_slice(&d);
    }
    v.flush().await.unwrap();
    let epochs_before = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.len();
    check_small_reads(&v, &image).await;

    // Kill two nodes the current epoch uses: the next segment write fails
    // there, the epoch is abandoned, and the write goes to a new epoch.
    let used: Vec<u32> = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.last().unwrap().1.clone();
    c.kill(used[0] as usize).await;
    c.kill(used[5] as usize).await;
    for i in 20..40u64 {
        let off = (i * 37_123) as usize % (size as usize - 9000);
        let d = pattern(9000, i);
        v.write(off as u64, &d).await.unwrap();
        image[off..off + 9000].copy_from_slice(&d);
    }
    v.flush().await.unwrap();
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    assert!(seg.epochs.len() > epochs_before, "a new epoch was opened");
    let last = &seg.epochs.last().unwrap().1;
    assert!(!last.contains(&used[0]) && !last.contains(&used[5]), "it avoids the dead nodes: {last:?}");

    // Everything reads back (old segments degraded: 2 of 6 shards gone),
    // in this writer and after a fresh replay.
    assert_eq!(v.read(0, size).await.unwrap(), image);
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image);
    check_small_reads(&v, &image).await;
}

/// Every block on its own (one run in one shard: the read returns the
/// range read's buffer, or falls back to decoding the segment), plus
/// unaligned and multi-shard ranges.
async fn check_small_reads(v: &SegVolume, image: &[u8]) {
    for b in 0..image.len() / BLOCK {
        let o = b * BLOCK;
        assert_eq!(v.read(o as u64, BLOCK as u64).await.unwrap(), &image[o..o + BLOCK], "block {b}");
    }
    for (off, len) in [(12_345usize, 100usize), (8192, 3 * BLOCK), (5 * BLOCK + 1, 9 * BLOCK), (BLOCK - 1, 2), (100_000, 70_000)] {
        if off + len > image.len() {
            continue;
        }
        assert_eq!(v.read(off as u64, len as u64).await.unwrap(), &image[off..off + len], "{off}+{len}");
    }
}

/// Reference model: after a crash, every block holds either its last
/// acknowledged (flushed) contents or one of the versions written after
/// that; nothing else, and acknowledged data never goes missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn randomized_crash_replay_matches_the_model() {
    let mut c = Cluster::start(8).await;
    let size: u64 = 1 << 20; // 256 blocks
    let nblocks = size as usize / BLOCK;
    let ino = c.volume("model", size).await;
    let mut cur = vec![0u8; size as usize]; // what reads must return now
    let mut durable = cur.clone(); // as of the last flush
    // Block -> versions it has had since the last flush.
    let mut since: HashMap<usize, Vec<Vec<u8>>> = HashMap::new();
    let mut v = c.open(ino, true).await;
    // OWFS_SEED=n to explore other sequences.
    let mut x = 0x9e3779b97f4a7c15u64 ^ std::env::var("OWFS_SEED").ok().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let mut rnd = |n: u64| {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x % n
    };
    let (mut crashes, mut killed, mut checkpoints, mut cleaned) = (0, 0, 0, 0);
    for step in 0..400u64 {
        match rnd(100) {
            0..=59 => {
                let off = rnd(size - 1);
                let len = 1 + rnd(20_000.min(size - off));
                let d = pattern(len as usize, step);
                v.write(off, &d).await.unwrap();
                cur[off as usize..(off + len) as usize].copy_from_slice(&d);
                for b in off as usize / BLOCK..=(off + len - 1) as usize / BLOCK {
                    since.entry(b).or_default().push(cur[b * BLOCK..(b + 1) * BLOCK].to_vec());
                }
            }
            60..=67 => {
                let off = rnd(size - 1);
                let len = 1 + rnd((64 * 1024).min(size - off));
                v.zero(off, len).await.unwrap();
                cur[off as usize..(off + len) as usize].fill(0);
                for b in off as usize / BLOCK..=(off + len - 1) as usize / BLOCK {
                    since.entry(b).or_default().push(cur[b * BLOCK..(b + 1) * BLOCK].to_vec());
                }
            }
            68..=79 => {
                v.flush().await.unwrap();
                durable.clone_from(&cur);
                since.clear();
            }
            80..=81 => {
                v.destage(true).await.unwrap();
                durable.clone_from(&cur);
                since.clear();
                checkpoints += 1;
            }
            82..=83 => {
                // Cleaner pass (flushes first), freeing chunks immediately.
                let (freed, _) = v.clean(8, 0.9, std::time::Duration::ZERO).await.unwrap();
                cleaned += freed;
                durable.clone_from(&cur);
                since.clear();
            }
            84..=85 if killed < 2 => {
                // A chunk server dies (at most m = 2 over the run).
                let i = (step as usize * 3 + killed) % 8;
                if !c.servers[i].is_finished() {
                    c.kill(i).await;
                    killed += 1;
                }
            }
            _ => {
                // Crash: drop the writer without flushing; a new one replays.
                drop(v);
                crashes += 1;
                v = c.open(ino, true).await;
                let got = v.read(0, size).await.unwrap();
                for b in 0..nblocks {
                    let blk = &got[b * BLOCK..(b + 1) * BLOCK];
                    let ok = blk == &durable[b * BLOCK..(b + 1) * BLOCK]
                        || since.get(&b).is_some_and(|vs| vs.iter().any(|s| s.as_slice() == blk));
                    assert!(ok, "step {step}: block {b} after crash is neither acknowledged nor a later write");
                }
                cur = got;
                durable.clone_from(&cur);
                since.clear();
            }
        }
        if step % 50 == 0 {
            assert_eq!(v.read(0, size).await.unwrap(), cur, "step {step}: live reads");
        }
    }
    v.flush().await.unwrap();
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), cur, "final replay");
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    eprintln!("model test: {crashes} crashes, {checkpoints} checkpoints, {cleaned} epochs cleaned, {killed} nodes killed, {} epochs", seg.epochs.len());
    assert!(crashes > 3 && checkpoints + cleaned > 3); // a cleaner pass that frees also checkpoints
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unsupported_operations_are_refused() {
    let c = Cluster::start(6).await;
    let ino = c.volume("v", 1 << 20).await;
    let meta = c.meta();
    assert!(matches!(meta.snapshot(ino, "s1").await, Err(ClientError::Fs(FsError::NotSupported))));
    // Shrinking is refused (growing is fine).
    let shrink = meta.setattr(SetAttrReq { ino, size: Some(4096), ..Default::default() }).await;
    assert!(matches!(shrink, Err(ClientError::Fs(FsError::NotSupported))), "{shrink:?}");
    meta.setattr(SetAttrReq { ino, size: Some(2 << 20), ..Default::default() }).await.unwrap();
    // A segment volume never takes stripes or a write-ahead log.
    assert!(matches!(meta.wal_start(ino, vec![0, 1, 2]).await, Err(ClientError::Fs(FsError::Invalid))));
    assert!(matches!(meta.seg_init(ino).await, Err(ClientError::Fs(FsError::Exists))));
}

/// Fewer healthy nodes than k+m: writes continue in a degraded epoch (k+1
/// shards each), and data reads back. Fewer than k+1: writes fail fast
/// without opening epochs (no Raft-op storm), and earlier data still reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn degraded_epochs_and_no_epoch_storm() {
    use owfs_meta::fs::NO_NODE;
    let mut c = Cluster::start(7).await;
    let size = 2 << 20;
    let ino = c.volume("v", size).await;
    let mut image = vec![0u8; size as usize];
    let v = c.open(ino, true).await;
    let first = pattern(300_000, 1);
    v.write(0, &first).await.unwrap();
    v.flush().await.unwrap();
    image[..first.len()].copy_from_slice(&first);

    // Two nodes die: 5 left for a 4+2 layout (width 6).
    let used = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.last().unwrap().1.clone();
    c.kill(used[0] as usize).await;
    c.kill(used[1] as usize).await;
    let second = pattern(200_000, 2);
    v.write(500_000, &second).await.unwrap();
    v.flush().await.unwrap();
    image[500_000..700_000].copy_from_slice(&second);
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    let last = &seg.epochs.last().unwrap().1;
    assert_eq!(last.iter().filter(|&&n| n == NO_NODE).count(), 1, "degraded epoch: {last:?}");
    assert!(!last.contains(&used[0]) && !last.contains(&used[1]));
    assert_eq!(v.read(0, size).await.unwrap(), image);
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "replay of a degraded epoch");

    // A third dies: 4 left, below the k+1 = 5 write quorum. Writes fail
    // quickly and don't spin up epochs.
    let epochs = seg.epochs.len();
    // The one node epoch 1 doesn't use, so no epoch loses more than m.
    let victim = *last.iter().find(|&&n| n != NO_NODE && !used.contains(&n)).unwrap();
    c.kill(victim as usize).await;
    // Writes would wait up to a minute for nodes to come back; this test
    // wants the failure itself.
    v.set_write_patience(std::time::Duration::from_secs(1));
    let t = std::time::Instant::now();
    for i in 0..5u64 {
        v.write(1_000_000 + i * 4096, &pattern(4096, 9)).await.unwrap();
        assert!(v.flush().await.is_err(), "too few nodes to write safely");
    }
    assert!(t.elapsed() < std::time::Duration::from_secs(10), "failing writes must not hang: {:?}", t.elapsed());
    // A dead node is retried at most once per 2 s (it might be restarting):
    // at most one epoch per 2 s, never one per attempt.
    let after = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.len();
    let bound = epochs + 1 + (t.elapsed().as_secs() / 2) as usize;
    assert!(after <= bound, "no epoch storm: {epochs} -> {after} in {:?}", t.elapsed());
    // Acknowledged data is all still there (4 of 6 shards = k).
    assert_eq!(c.open(ino, false).await.read(0, 700_000).await.unwrap(), &image[..700_000]);
}

/// Epochs a writer moved on from are sealed at their last segment, so losing
/// more than m shards of an acknowledged segment is reported as data loss
/// instead of its blocks silently reading as zeros.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_segments_in_sealed_epochs_are_errors_not_zeros() {
    let mut c = Cluster::start(9).await;
    let size = 2 << 20;
    let ino = c.volume("v", size).await;
    let v = c.open(ino, true).await;
    v.write(0, &pattern(400_000, 3)).await.unwrap();
    v.flush().await.unwrap();
    drop(v);
    // A second writer seals the first one's epoch.
    let v = c.open(ino, true).await;
    v.write(1_000_000, &pattern(100_000, 4)).await.unwrap();
    v.flush().await.unwrap();
    drop(v);
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    let (e1, nodes) = seg.epochs[0].clone();
    let last = seg.sealed(e1).expect("first epoch sealed by the second writer");
    assert!(last >= 1, "sealed at its last segment: {last}");
    assert_eq!(c.open(ino, false).await.read(0, 400_000).await.unwrap(), pattern(400_000, 3));

    // Three of epoch 1's six nodes die (m = 2): its segments are gone.
    for &n in nodes.iter().take(3) {
        c.kill(n as usize).await;
    }
    let meta = c.meta();
    let dc = owfs_client::meta::data_client(&meta.config().await.unwrap()).unwrap();
    match owfs_client::seglog::SegVolume::open(meta, dc, ino).await {
        Err(ClientError::Meta(m)) => assert!(m.contains("data loss"), "{m}"),
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("must not open as if the lost blocks were zeros"),
    }
}

/// Cleaner: epochs whose blocks were mostly overwritten are emptied (live
/// blocks relocated), checkpointed past, and freed; data is unchanged for
/// the writer, a fresh replay, and a reader that had mapped the old epochs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cleaner_frees_dead_epochs_without_changing_data() {
    let c = Cluster::start(8).await;
    let size: u64 = 2 << 20;
    let ino = c.volume("v", size).await;
    let mut image = vec![0u8; size as usize];

    // Writer 1 fills the volume; writers 2 and 3 overwrite most of it.
    for (round, frac) in [(1u64, 1.0f64), (2, 0.9), (3, 0.3)] {
        let v = c.open(ino, true).await;
        let n = (size as f64 * frac) as usize / 4096 * 4096;
        let d = pattern(n, round);
        v.write(0, &d).await.unwrap();
        v.flush().await.unwrap();
        image[..n].copy_from_slice(&d);
    }
    let mut stale_reader = c.open(ino, false).await;
    assert_eq!(stale_reader.read(0, size).await.unwrap(), image);

    let mut w = c.open(ino, true).await;
    let before = c.meta().inode(ino).await.unwrap().seg.unwrap();
    let usage = w.epoch_usage();
    assert!(usage.iter().any(|&(_, live, cap, _)| cap > 0 && live * 2 < cap), "some epoch mostly dead: {usage:?}");
    let (freed, moved) = w.clean(8, 0.5, std::time::Duration::ZERO).await.unwrap();
    assert!(freed >= 1, "freed {freed}, moved {moved}");
    let after = c.meta().inode(ino).await.unwrap().seg.unwrap();
    assert!(after.epochs.len() < before.epochs.len() + 2, "{} -> {}", before.epochs.len(), after.epochs.len());
    for (e, _) in &before.epochs {
        if after.nodes(*e).is_none() {
            assert!(after.sealed(*e).is_none(), "freed epoch {e} fully forgotten");
        }
    }
    assert_eq!(w.read(0, size).await.unwrap(), image, "writer sees the same data");
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "fresh replay after cleaning");
    // A reader that had the freed epochs mapped notices and re-replays.
    stale_reader.reload(false).await.unwrap();
    assert_eq!(stale_reader.read(0, size).await.unwrap(), image, "stale reader after refresh");
    // Nothing left to clean right away (already compact).
    assert_eq!(w.clean(8, 0.5, std::time::Duration::ZERO).await.unwrap().0, 0);
    // Writes keep working after cleaning.
    w.write(4096, &pattern(8192, 9)).await.unwrap();
    w.flush().await.unwrap();
    image[4096..4096 + 8192].copy_from_slice(&pattern(8192, 9));
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image);
}

/// W4: the chunks of freed epochs are deleted from a `Purge` taken off the
/// volume, which needs no lock on it: guest I/O goes on while the deletes
/// run, each due epoch is handed out once, and the space comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purge_runs_without_the_volume() {
    let c = Cluster::start(8).await;
    let size: u64 = 2 << 20;
    let ino = c.volume("p", size).await;
    let mut image = vec![0u8; size as usize];
    for (round, frac) in [(1u64, 1.0f64), (2, 0.9), (3, 0.9)] {
        let v = c.open(ino, true).await;
        let n = (size as f64 * frac) as usize / 4096 * 4096;
        let d = pattern(n, round);
        v.write(0, &d).await.unwrap();
        v.flush().await.unwrap();
        image[..n].copy_from_slice(&d);
    }
    let mut w = c.open(ino, true).await;
    // A long grace: cleaning frees epochs but deletes nothing yet.
    let (freed, _) = w.clean(8, 0.5, std::time::Duration::from_secs(3600)).await.unwrap();
    assert!(freed >= 1, "freed {freed}");
    assert_eq!(w.take_purge(std::time::Duration::from_secs(3600)).epochs(), 0, "still in grace");
    let purge = w.take_purge(std::time::Duration::ZERO);
    assert_eq!(purge.epochs(), freed, "every freed epoch is due");
    assert_eq!(w.take_purge(std::time::Duration::ZERO).epochs(), 0, "handed out once");
    assert_eq!(w.reclaimable_bytes(), 0);
    let (used_before, _) = w.cluster_usage().await;
    // The deletes on their own task; the volume keeps writing and reading.
    let deletes = tokio::spawn(purge.run());
    for i in 0..16u64 {
        let d = pattern(4096, 100 + i);
        w.write(i * 4096, &d).await.unwrap();
        image[(i * 4096) as usize..((i + 1) * 4096) as usize].copy_from_slice(&d);
        assert_eq!(w.read(0, 64 << 10).await.unwrap(), image[..64 << 10]);
    }
    w.flush().await.unwrap();
    deletes.await.unwrap();
    let (used_after, _) = w.cluster_usage().await;
    assert!(used_after < used_before, "space came back: {used_before} -> {used_after}");
    assert_eq!(w.read(0, size).await.unwrap(), image);
    drop(w);
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "replay after the deletes");
}

/// Snapshots pin a map checkpoint: the snapshot keeps reading its data while
/// the volume is overwritten, the cleaner leaves its epochs alone until it is
/// deleted, and rollback brings its contents back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshots_pin_data_survive_cleaning_and_roll_back() {
    let c = Cluster::start(8).await;
    let size: u64 = 1 << 20;
    let ino = c.volume("v", size).await;
    let snap_data = pattern(size as usize, 1);
    let mut w = c.open(ino, true).await;
    w.write(0, &snap_data).await.unwrap();
    w.snapshot("s1").await.unwrap();
    drop(w);
    // Overwrite everything twice (two writers: two more sealed epochs).
    for r in [2u64, 3] {
        let w = c.open(ino, true).await;
        w.write(0, &pattern(size as usize, r)).await.unwrap();
        w.flush().await.unwrap();
    }
    let open_snap = || async {
        let meta = c.meta();
        let dc = owfs_client::meta::data_client(&meta.config().await.unwrap()).unwrap();
        owfs_client::seglog::SegVolume::open_snapshot(meta, dc, ino, "s1").await.unwrap()
    };
    let snap = open_snap().await;
    assert!(snap.read_only());
    assert_eq!(snap.read(0, size).await.unwrap(), snap_data);
    assert!(matches!(snap.write(0, b"x").await, Err(ClientError::ReadOnly(_))));

    // The cleaner may not free what the snapshot needs.
    let mut w = c.open(ino, true).await;
    w.clean(16, 1.01, std::time::Duration::ZERO).await.unwrap();
    assert_eq!(open_snap().await.read(0, size).await.unwrap(), snap_data, "snapshot intact after cleaning");
    assert_eq!(w.read(0, size).await.unwrap(), pattern(size as usize, 3));

    // Rollback, then the volume reads the snapshot's data (and replays so).
    w.rollback("s1").await.unwrap();
    assert_eq!(w.read(0, size).await.unwrap(), snap_data);
    drop(w);
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), snap_data, "rollback survives replay");

    // Snapshot listing, then deletion makes its epochs cleanable.
    let snaps = c.meta().snapshots(ino).await.unwrap();
    assert_eq!(snaps.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(), ["s1"]);
    c.meta().seg_snapshot_delete(ino, "s1").await.unwrap();
    let mut w = c.open(ino, true).await;
    w.write(0, &pattern(size as usize, 4)).await.unwrap();
    w.flush().await.unwrap();
    let before = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.len();
    let (freed, _) = w.clean(16, 0.9, std::time::Duration::ZERO).await.unwrap();
    assert!(freed > 0, "epochs held only by the deleted snapshot are reclaimed ({before} epochs)");
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), pattern(size as usize, 4));
}

/// A panic in the log writer (here: injected into a segment put) fails the
/// flush cleanly instead of hanging it; a flush starts a new log writer,
/// and everything written reads back, live and after replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn log_writer_panic_fails_flush_then_recovers() {
    let c = Cluster::start(6).await;
    let size = 2 << 20;
    let ino = c.volume("v", size).await;
    let mut image = vec![0u8; size as usize];
    let v = c.open(ino, true).await;
    let a = pattern(300_000, 1);
    v.write(0, &a).await.unwrap();
    v.flush().await.unwrap();
    image[..a.len()].copy_from_slice(&a);

    v.panic_next_put_for_test();
    let b = pattern(400_000, 2);
    v.write(200_000, &b).await.unwrap();
    image[200_000..600_000].copy_from_slice(&b);
    // The flush must not hang. It fails if the panic hit while it waited;
    // if it hit before (during the write), the flush already retried.
    let r = tokio::time::timeout(std::time::Duration::from_secs(20), v.flush()).await;
    assert!(r.is_ok(), "flush must not hang after a log-writer panic");
    if r.unwrap().is_err() {
        v.flush().await.expect("the next flush recovers");
    }
    assert_eq!(v.read(0, size).await.unwrap(), image);
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), image, "replay");
}

/// A rolling restart under load: two of six chunk servers go away (4 left,
/// below the k+1 = 5 write quorum) and come back on the same addresses a few
/// seconds later. The flush waits it out instead of failing the I/O.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_ride_out_chunk_servers_restarting() {
    let mut c = Cluster::start(6).await;
    let size = 2 << 20;
    let ino = c.volume("v", size).await;
    let v = c.open(ino, true).await;
    let a = pattern(400_000, 1);
    v.write(0, &a).await.unwrap();
    v.flush().await.unwrap();
    c.kill(1).await;
    c.kill(4).await;
    let b = pattern(300_000, 2);
    v.write(1_000_000, &b).await.unwrap();
    let t = std::time::Instant::now();
    let (flushed, _) = tokio::join!(v.flush(), async {
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        c.restart(1).await;
        c.restart(4).await;
    });
    flushed.expect("the flush waits for the nodes to return");
    assert!(t.elapsed() >= std::time::Duration::from_secs(3), "it really waited ({:?})", t.elapsed());
    let r = c.open(ino, false).await;
    assert_eq!(r.read(0, 400_000).await.unwrap(), a);
    assert_eq!(r.read(1_000_000, 300_000).await.unwrap(), b);
}

/// A slow node (not a dead one): reads of its shards are hedged by
/// rebuilding the same rows from the other shards, so they return the
/// right data in milliseconds instead of waiting for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_node_reads_are_hedged() {
    let c = Cluster::start(6).await;
    let size = 1 << 20;
    let ino = c.volume("hedge", size).await;
    let v = c.open(ino, true).await;
    let mut image = vec![0u8; size as usize];
    // Full segments and short (trimmed) ones.
    for (i, (off, len)) in [(0usize, 300_000usize), (500_000, 9000), (700_000, 4096), (800_000, 200_000)].into_iter().enumerate() {
        let d = pattern(len, i as u64);
        v.write(off as u64, &d).await.unwrap();
        image[off..off + len].copy_from_slice(&d);
        v.flush().await.unwrap();
    }
    let nodes = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.last().unwrap().1.clone();
    v.slow_node_for_test(nodes[0], std::time::Duration::from_secs(3));
    let t = std::time::Instant::now();
    check_small_reads(&v, &image).await;
    assert_eq!(v.read(0, size).await.unwrap(), image);
    // ~130 single-block reads hit the slow shard: unhedged that's minutes.
    assert!(t.elapsed() < std::time::Duration::from_secs(15), "hedged reads took {:?}", t.elapsed());
}

/// Linked clones of a segment volume: the clone reads its origin snapshot
/// wherever it hasn't written or zeroed itself, its writes never touch the
/// origin, it replays, it can itself be snapshotted and cloned, and the
/// origin snapshot (and volume) can't be deleted while a clone uses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linked_clones_layer_over_the_origin_snapshot() {
    let c = Cluster::start(8).await;
    let size: u64 = 1 << 20;
    let ino = c.volume("base", size).await;
    let a = pattern(size as usize, 1);
    let mut w = c.open(ino, true).await;
    w.write(0, &a).await.unwrap();
    w.snapshot("s1").await.unwrap();
    // The origin moves on after the snapshot; clones must not see that.
    w.write(0, &pattern(300_000, 2)).await.unwrap();
    w.flush().await.unwrap();
    let base_now = { let mut d = a.clone(); d[..300_000].copy_from_slice(&pattern(300_000, 2)); d };

    let clone = |src: u64, snap: &str, name: &str| {
        let req = owfs_meta::CloneReq { src, snapshot: snap.into(), parent: ROOT, name: name.into(), mode: 0o600 };
        let meta = c.meta();
        async move { meta.clone_file(req).await.map(|m| m.inode.unwrap().ino) }
    };
    let cl = clone(ino, "s1", "clone").await.unwrap();
    let inode = c.meta().inode(cl).await.unwrap();
    assert_eq!(inode.size, size, "a clone starts at the snapshot's size");
    assert!(inode.seg.is_some() && inode.origin.is_some());

    // Reads fall through to the snapshot, not the origin's current data.
    let v = c.open(cl, true).await;
    assert!(v.is_clone());
    assert_eq!(v.read(0, size).await.unwrap(), a);

    // Its own writes (unaligned: partial blocks read the base) and zeroes.
    let mut image = a.clone();
    let b = pattern(200_000, 3);
    v.write(500_001, &b).await.unwrap();
    image[500_001..700_001].copy_from_slice(&b);
    v.zero(100 * 4096, 10 * 4096).await.unwrap();
    image[100 * 4096..110 * 4096].fill(0);
    assert_eq!(v.read(0, size).await.unwrap(), image, "live");
    check_small_reads(&v, &image).await; // pending blocks over base reads
    v.flush().await.unwrap();
    check_small_reads(&v, &image).await; // durable runs, gaps and holes
    drop(v);
    assert_eq!(c.open(cl, false).await.read(0, size).await.unwrap(), image, "after replay");
    assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), base_now, "the origin is untouched");

    // Grown past the snapshot's size: the new part reads as zeros.
    c.meta().setattr(owfs_meta::SetAttrReq { ino: cl, size: Some(2 * size), ..Default::default() }).await.unwrap();
    let mut v = c.open(cl, true).await;
    v.adopt_size(2 * size);
    image.resize(2 * size as usize, 0);
    assert_eq!(v.read(0, 2 * size).await.unwrap(), image, "grown clone");
    check_small_reads(&v, &image).await;

    // A clone of the clone sees both layers.
    v.snapshot("c1").await.unwrap();
    drop(v);
    let cc = clone(cl, "c1", "clone2").await.unwrap();
    let v2 = c.open(cc, true).await;
    assert_eq!(v2.read(0, 2 * size).await.unwrap(), image, "clone of a clone");
    check_small_reads(&v2, &image).await;
    v2.write(0, &[9u8; 4096]).await.unwrap();
    v2.flush().await.unwrap();
    drop(v2);

    // The origin's cleaner leaves the snapshot's epochs alone.
    let mut w = c.open(ino, true).await;
    w.write(0, &pattern(size as usize, 5)).await.unwrap();
    w.flush().await.unwrap();
    w.clean(16, 1.01, std::time::Duration::ZERO).await.unwrap();
    drop(w);
    assert_eq!(c.open(cl, false).await.read(0, 2 * size).await.unwrap(), image, "clone intact after the origin's cleaning");

    // Bases can't go while clones use them.
    let meta = c.meta();
    assert!(matches!(meta.seg_snapshot_delete(ino, "s1").await, Err(ClientError::Fs(FsError::Busy))));
    assert!(matches!(meta.unlink(ROOT, "base").await, Err(ClientError::Fs(FsError::Busy))));
    assert!(matches!(meta.unlink(ROOT, "clone").await, Err(ClientError::Fs(FsError::Busy))), "clone2 uses clone@c1");
    meta.unlink(ROOT, "clone2").await.unwrap();
    meta.seg_snapshot_delete(cl, "c1").await.unwrap();
    meta.unlink(ROOT, "clone").await.unwrap();
    meta.seg_snapshot_delete(ino, "s1").await.unwrap();
    meta.unlink(ROOT, "base").await.unwrap();
}

/// An acknowledged segment whose shard holders are unreachable is not the
/// end of the log (chaos, durability.md 1a/1c). Acked at k+1 with one
/// holder dead, writer gone, two more holders down (3 of 6 shards left,
/// k = 4): a fresh reader opens but its reads fail instead of returning the
/// older version, and a takeover is refused (it would seal the epoch before
/// the acknowledged segment and lose it for good). When the nodes return,
/// the blocked reader recovers by itself and a new writer sees the data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreachable_acked_segment_is_not_the_end_of_the_log() {
    let mut c = Cluster::start(6).await; // 4+2 on 6 nodes: every node holds a shard
    let ino = c.volume("v", 1 << 20).await;
    let w = c.open(ino, true).await;
    let (a, b) = (pattern(8192, 1), pattern(8192, 2));
    w.write(0, &a).await.unwrap();
    w.flush().await.unwrap();
    let nodes = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.last().unwrap().1.clone();
    c.kill(nodes[5] as usize).await;
    w.write(0, &b).await.unwrap();
    w.flush().await.expect("acknowledged at k+1");
    drop(w); // the writer dies right after its ack
    c.kill(nodes[0] as usize).await;
    c.kill(nodes[1] as usize).await;

    let r = c.open(ino, false).await; // opens, replay blocked
    assert!(r.read(0, 8192).await.is_err(), "fewer than k shards reachable: an error, never the older version");
    let mut t = c.open(ino, false).await;
    assert!(t.reload(true).await.is_err(), "no takeover past a possibly acknowledged segment");
    drop(t);

    c.restart(nodes[0] as usize).await;
    c.restart(nodes[1] as usize).await;
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await; // the blocked reader's retry delay
    assert_eq!(r.read(0, 8192).await.unwrap(), b, "the blocked reader recovers");
    let w2 = c.open(ino, true).await;
    assert_eq!(w2.read(0, 8192).await.unwrap(), b, "the new writer sees the acknowledged write");
    w2.write(8192, &a).await.unwrap();
    w2.flush().await.unwrap();
    let mut want = b.clone();
    want.extend_from_slice(&a);
    assert_eq!(c.open(ino, false).await.read(0, 16384).await.unwrap(), want);
}

/// W1: a shard holding wrong data with valid chunk-server CRCs (a lost or
/// misdirected write, stored through a normal put) is caught by the
/// integrity tags in the segment summary: reads rebuild the blocks from the
/// other shards and the writer repairs them (one bad shard: rewritten in
/// place; otherwise the blocks are rewritten). Two bad shards (m = 2) are
/// still corrected; with three, reads fail rather than return wrong data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn integrity_tags_catch_misdirected_writes() {
    let c = Cluster::start(6).await; // 4+2 on 6 nodes: shard i on nodes[i]
    let dc = data_client(&c.meta().config().await.unwrap()).unwrap();
    let a = pattern(32 * BLOCK, 5);
    // A volume holding `a` in one segment, with `bad` shards replaced by
    // another shard's bytes (same length; the server's CRCs are valid).
    let damaged = |name: &'static str, bad: &'static [usize]| {
        let (c, dc, a) = (&c, dc.clone(), a.clone());
        async move {
            let ino = c.volume(name, 1 << 20).await;
            let w = c.open(ino, true).await;
            w.write(0, &a).await.unwrap();
            w.flush().await.unwrap();
            let (epoch, nodes) = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.last().unwrap().clone();
            let chunk = |i: usize| ChunkId { stripe: StripeId { inode: ino, stripe: SEG_STRIPE | epoch }, version: 1, index: i as u8 };
            let mut orig = Vec::new();
            for &i in bad {
                let from = (i + 3) % 6;
                let mut b = dc.get_raw(nodes[from], &chunk(from)).await.unwrap();
                let o = dc.get_raw(nodes[i], &chunk(i)).await.unwrap();
                b.resize(o.len(), 0x5a);
                assert!(dc.put_shard(nodes[i], &chunk(i), b).await);
                orig.push((nodes[i], chunk(i), o));
            }
            (ino, w, orig)
        }
    };

    // One bad shard: every block right, the bad ones counted and repaired.
    let (ino, w, orig) = damaged("one", &[1]).await;
    let r = c.open(ino, false).await;
    assert_eq!(r.read(0, a.len() as u64).await.unwrap(), a);
    check_small_reads(&r, &a).await;
    let (bad, fixed) = r.integrity_counts();
    assert!(bad >= 8 && bad == fixed, "bad {bad} fixed {fixed}");
    // The writer reads them too and rewrites them: nothing left to find.
    // A read only checks the shard it got its bytes from, and a hedged
    // rebuild can beat the bad shard, so a pass may miss some: allow a few.
    let mut left = u64::MAX;
    for _ in 0..5 {
        assert_eq!(w.read(0, a.len() as u64).await.unwrap(), a);
        check_small_reads(&w, &a).await;
        w.flush().await.unwrap();
        let r2 = c.open(ino, false).await;
        assert_eq!(r2.read(0, a.len() as u64).await.unwrap(), a);
        check_small_reads(&r2, &a).await;
        left = r2.integrity_counts().0;
        if left == 0 {
            break;
        }
    }
    assert_eq!(left, 0, "repaired by rewrite");
    // One bad shard is rewritten in place (every reference fixed), byte
    // for byte what the writer stored.
    for (node, id, o) in &orig {
        assert_eq!(&dc.get_raw(*node, id).await.unwrap(), o, "shard rewritten in place");
    }

    // Two bad shards: m = 2 still corrects them.
    let (ino, _w, _) = damaged("two", &[0, 2]).await;
    let r = c.open(ino, false).await;
    assert_eq!(r.read(0, a.len() as u64).await.unwrap(), a);
    check_small_reads(&r, &a).await;

    // Three: an error, never wrong data.
    let (ino, _w, _) = damaged("three", &[0, 1, 2]).await;
    let r = c.open(ino, false).await;
    assert!(r.read(0, a.len() as u64).await.is_err(), "beyond m bad shards: fail, don't return them");
}

/// Repair and rebalance switch an epoch's placement to whatever
/// `rebuild_shard` rebuilt, and rebalance then deletes the source's copies.
/// So it must rebuild every segment of the epoch or fail: a segment it
/// can't read (holders unreachable) is not the end of the epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rebuild_shard_never_stops_short() {
    let mut c = Cluster::start(7).await; // 4+2 on 6 of 7 nodes: one spare
    let ino = c.volume("rb", 1 << 20).await;
    let w = c.open(ino, true).await;
    for i in 0..6u64 {
        w.write(i * 65536, &pattern(65536, i)).await.unwrap();
        w.flush().await.unwrap(); // a segment each
    }
    drop(w);
    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let (epoch, nodes) = meta.inode(ino).await.unwrap().seg.unwrap().epochs.last().cloned().unwrap();
    let spare = (0..7u32).find(|n| !nodes.contains(n)).unwrap();
    let chunk = |seg: u64| ChunkId { stripe: StripeId { inode: ino, stripe: SEG_STRIPE | epoch }, version: seg, index: 1 };

    // All holders up: every segment rebuilt onto the spare.
    let n = owfs_client::seglog::rebuild_shard(&dc, ino, epoch, &nodes, 1, spare).await.unwrap();
    assert!(n >= 6, "rebuilt {n} segments");
    for seg in 1..=n {
        assert!(dc.get_raw(spare, &chunk(seg)).await.is_some(), "segment {seg} on the spare");
    }

    // Two more holders unreachable (3 of 6 left, k = 4): nothing decodes,
    // but the segments exist. An error, not "0 segments, done".
    c.kill(nodes[0] as usize).await;
    c.kill(nodes[2] as usize).await;
    let r = owfs_client::seglog::rebuild_shard(&dc, ino, epoch, &nodes, 1, spare).await;
    assert!(r.is_err(), "unreachable holders must fail the rebuild, got {r:?}");
}

/// The background cleaner's steps (plan, relocate in batches, finish, free)
/// interleaved with guest writes and zeroes to the same blocks: relocation
/// must never bring back an older copy over a newer write or a hole, and
/// freed epochs must never be needed again (live reads, then a fresh replay
/// after every round, against a model).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cleaner_concurrent_with_writes_matches_the_model() {
    concurrent_cleaner_model(false).await;
}

/// Same, but victims are freed only when the latest checkpoint already
/// covers them (`free_covered`, no checkpoint of its own), with a checkpoint
/// every third round: the victims hold holes (zeroes) and replay starts
/// after the checkpoint, so a freed victim's holes must come from the
/// checkpoint's map.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cleaner_frees_covered_victims_without_a_checkpoint() {
    concurrent_cleaner_model(true).await;
}

async fn concurrent_cleaner_model(covered: bool) {
    let c = Cluster::start(8).await;
    let size: u64 = 1 << 20; // 256 blocks
    let nblocks = size / BLOCK as u64;
    let ino = c.volume("conc", size).await;
    let model = std::sync::Mutex::new(pattern(size as usize, 0));
    {
        let w = c.open(ino, true).await;
        let first = model.lock().unwrap().clone();
        w.write(0, &first).await.unwrap();
        w.flush().await.unwrap();
    }
    let mut x = 0x2545f4914f6cdd1du64 ^ std::env::var("OWFS_SEED").ok().and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let (mut freed, mut moved, mut skipped_any) = (0usize, 0u64, false);
    for round in 0..12u64 {
        // A new writer each round: the previous epoch is sealed (a victim).
        let mut w = c.open(ino, true).await;
        if covered && round % 3 == 2 {
            w.checkpoint().await.unwrap();
        }
        let seeds: Vec<u64> = (0..300)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x
            })
            .collect();
        let writer = async {
            for (i, r) in seeds.iter().enumerate() {
                let b = r % nblocks;
                let n = 1 + (r >> 20) % 6u64.min(nblocks - b);
                let (off, len) = (b * BLOCK as u64, n * BLOCK as u64);
                if (r >> 32) % 10 == 0 {
                    w.zero(off, len).await.unwrap();
                    model.lock().unwrap()[off as usize..(off + len) as usize].fill(0);
                } else {
                    let d = pattern(len as usize, round * 1000 + i as u64);
                    w.write(off, &d).await.unwrap();
                    model.lock().unwrap()[off as usize..(off + len) as usize].copy_from_slice(&d);
                }
                if (r >> 40) % 16 == 0 {
                    w.flush().await.unwrap();
                }
                if i % 7 == 0 {
                    tokio::task::yield_now().await;
                }
            }
        };
        let cleaner = async {
            let mut m = 0;
            for _ in 0..4 {
                if let Some(mut pass) = w.clean_plan(1.01, 1.01, 3).await.unwrap() {
                    let want = pass.remaining();
                    while !pass.done() {
                        w.clean_batch(&mut pass, 2).await.unwrap();
                        tokio::task::yield_now().await;
                    }
                    let got = w.clean_finish(pass).await.unwrap();
                    m += got;
                    if got < want {
                        skipped_any = true; // a newer write won the race
                    }
                }
            }
            m
        };
        let (_, m) = tokio::join!(writer, cleaner);
        moved += m;
        w.flush().await.unwrap();
        if covered {
            let ckpts = w.stats().checkpoints;
            freed += w.free_covered().await.unwrap();
            assert_eq!(w.stats().checkpoints, ckpts, "free_covered takes no checkpoint");
        } else {
            freed += w.free_cleaned().await.unwrap();
        }
        w.purge(std::time::Duration::ZERO).await;
        let want = model.lock().unwrap().clone();
        assert_eq!(w.read(0, size).await.unwrap(), want, "round {round}: live");
        drop(w);
        assert_eq!(c.open(ino, false).await.read(0, size).await.unwrap(), want, "round {round}: replay");
    }
    let epochs = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.len();
    eprintln!("concurrent cleaner (covered only: {covered}): {freed} epochs freed, {moved} blocks moved, races lost to newer writes: {skipped_any}, {epochs} epochs left");
    if covered {
        // Only victims behind a checkpoint (every third round) go.
        assert!(freed >= 3, "freed {freed}");
    } else {
        assert!(freed >= 6, "freed {freed}");
        assert!(epochs <= 8, "{epochs} epochs left: the cleaner keeps up");
    }
}

/// chaos 1d, writer side: once a node that failed a write takes writes
/// again, the log leaves its degraded epoch within a couple of seconds,
/// not after the writer's 15 s avoid window. Degraded epochs are what a
/// second failure turns into loss before repair gets to them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn degraded_epochs_end_soon_after_the_node_returns() {
    use owfs_meta::fs::NO_NODE;
    let mut c = Cluster::start(6).await; // 4+2 on 6 nodes: no spare
    let ino = c.volume("dg", 1 << 20).await;
    let w = c.open(ino, true).await;
    w.write(0, &pattern(8192, 1)).await.unwrap();
    w.flush().await.unwrap();
    let newest = |c: &Cluster| {
        let meta = c.meta();
        async move { meta.inode(ino).await.unwrap().seg.unwrap().epochs.last().cloned().unwrap() }
    };
    let (_, nodes) = newest(&c).await;
    let victim = nodes[2];
    c.kill(victim as usize).await;
    for i in 1..4u64 {
        w.write(i * 8192, &pattern(8192, i + 1)).await.unwrap();
        w.flush().await.unwrap();
    }
    assert!(newest(&c).await.1.contains(&NO_NODE), "a degraded epoch while the node is down");

    c.restart(victim as usize).await;
    let back = std::time::Instant::now();
    let mut i = 4u64;
    loop {
        w.write(i * 8192, &pattern(8192, i + 1)).await.unwrap();
        w.flush().await.unwrap();
        i += 1;
        if !newest(&c).await.1.contains(&NO_NODE) {
            break;
        }
        assert!(back.elapsed() < std::time::Duration::from_secs(8), "still degraded {:?} after the node returned", back.elapsed());
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    eprintln!("full epoch again {:?} after the node returned", back.elapsed());
    let mut want = Vec::new();
    for j in 0..i {
        want.extend_from_slice(&pattern(8192, j + 1));
    }
    assert_eq!(c.open(ino, false).await.read(0, want.len() as u64).await.unwrap(), want);
}

/// Too few shards readable for a moment (nodes restarting, request
/// timeouts and open circuit breakers on a loaded host) must not fail a
/// read: it waits and retries (GitHub CI's 4-vCPU runner failed a read with
/// "got 0" while every shard existed). Data loss still fails at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_wait_out_a_brief_loss_of_shards() {
    let mut c = Cluster::start(6).await; // 4+2: three holders down = unreadable
    let ino = c.volume("brief", 1 << 20).await;
    let w = c.open(ino, true).await;
    let a = pattern(64 * 1024, 7);
    w.write(0, &a).await.unwrap();
    w.flush().await.unwrap();
    let nodes = c.meta().inode(ino).await.unwrap().seg.unwrap().epochs.last().unwrap().1.clone();
    let r = std::sync::Arc::new(c.open(ino, false).await);
    for &n in &nodes[..3] {
        c.kill(n as usize).await;
    }
    let reader = {
        let r = r.clone();
        tokio::spawn(async move { r.read(0, 64 * 1024).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    for &n in &nodes[..3] {
        c.restart(n as usize).await;
    }
    let got = reader.await.unwrap().expect("the read waits for the shards to come back");
    assert_eq!(got, a);
}
