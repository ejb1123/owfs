//! Pipelined write-back in the stripe cache: batches written in the
//! background, committed in order, and nothing lost or half-committed when
//! write-back fails.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_meta::fs::{Layout, ROOT};
use owfs_meta::MetaService;
use std::sync::Arc;
use tokio::task::JoinHandle;

const CS: usize = 16 * 1024;
const STRIPE: usize = 4 * CS;

struct Cluster {
    _dir: tempfile::TempDir,
    meta_url: String,
    servers: Vec<JoinHandle<()>>,
}

impl Cluster {
    async fn start() -> Self {
        // These tests want write failures promptly, not after the default
        // 60 s of riding out unavailable nodes.
        owfs_client::set_write_patience(std::time::Duration::from_secs(1));
        let dir = tempfile::tempdir().unwrap();
        let (mut urls, mut servers) = (Vec::new(), Vec::new());
        for i in 0..6 {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, CS).await.unwrap();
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

    async fn cache(&self, ino: u64, max_dirty: usize) -> StripeCache {
        let meta = MetaClient::new(&self.meta_url).unwrap();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        StripeCache::open(meta, dc, ino, true, max_dirty).await.unwrap()
    }
}

fn pattern(n: usize, seed: u64) -> Vec<u8> {
    (0..n as u64).map(|i| (i.wrapping_mul(2654435761).wrapping_add(seed * 977) >> 7) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipelined_writeback_keeps_order_and_loses_nothing_on_failure() {
    // Failpoints are process-wide: tests in this file run one at a time.
    let _g = owfs_fault::serial();
    let c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "f", 0o644).await.unwrap().inode.unwrap().ino;
    let size = 48 * STRIPE;
    let mut image = vec![0u8; size];

    // max_dirty 3: many small batches in flight. Overlapping, unaligned
    // writes, so later batches rewrite stripes earlier ones still hold.
    let mut w = c.cache(ino, 3).await;
    w.write(size as u64 - 1, &[0]).await.unwrap(); // full size from the start
    for i in 0..60u64 {
        let off = (i as usize * 37_337) % (size - 50_000);
        let d = pattern(1 + (i as usize * 7919) % 50_000, i);
        w.write(off as u64, &d).await.unwrap();
        image[off..off + d.len()].copy_from_slice(&d);
        if i % 7 == 0 {
            // Reads see in-flight batches.
            assert_eq!(w.read(0, size as u64).await.unwrap(), image, "write {i}");
        }
    }
    w.flush().await.unwrap();
    let flushed = image.clone();
    assert_eq!(c.cache(ino, 3).await.read(0, size as u64).await.unwrap(), flushed, "fresh reader after flush");

    // A node dies: with all 6 shards required, every write-back now fails.
    c.servers[0].abort();
    while !c.servers[0].is_finished() {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    for i in 60..90u64 {
        let off = (i as usize * 37_337) % (size - 50_000);
        let d = pattern(1 + (i as usize * 7919) % 50_000, i);
        // A write may report the failed write-back, but its data is kept.
        let _ = w.write(off as u64, &d).await;
        image[off..off + d.len()].copy_from_slice(&d);
    }
    assert!(w.flush().await.is_err(), "write-back can't succeed with a node down");
    assert_eq!(w.read(0, size as u64).await.unwrap(), image, "failed write-back loses nothing");
    // Nothing after the flush was committed: a fresh reader sees the
    // flushed state exactly (no batch committed out of order or half).
    assert_eq!(c.cache(ino, 3).await.read(0, size as u64).await.unwrap(), flushed);
}

/// Session-style partial writes: the stripes a write patches are prefetched
/// concurrently (shared access) before the write itself, while write-back
/// batches are in flight and stripes get rewritten. Prefetched copies must
/// never be stale: every read and a fresh reader see exactly what was written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prefetched_read_modify_write_stays_exact() {
    // Failpoints are process-wide: tests in this file run one at a time.
    let _g = owfs_fault::serial();
    let c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "g", 0o644).await.unwrap().inode.unwrap().ino;
    let size = 32 * STRIPE;
    let mut image = pattern(size, 99);
    {
        let mut w = c.cache(ino, 4).await;
        w.write(0, &image).await.unwrap();
        w.destage().await.unwrap(); // every stripe stored: partial writes need RMW
    }
    let mut w = c.cache(ino, 4).await;
    for round in 0..6u64 {
        // Several small unaligned writes: prefetch them all at once, as
        // concurrent requests would, then apply them in order.
        let writes: Vec<(usize, Vec<u8>)> = (0..12u64)
            .map(|i| {
                let k = round * 12 + i;
                let off = ((k as usize).wrapping_mul(104_729) + 4_093) % (size - 9_000);
                (off, pattern(1 + (k as usize * 613) % 9_000, k + 7))
            })
            .collect();
        futures::future::join_all(writes.iter().map(|(off, d)| w.prefetch_for_write(*off as u64, d.len() as u64))).await;
        for (off, d) in &writes {
            w.write(*off as u64, d).await.unwrap();
            image[*off..off + d.len()].copy_from_slice(d);
        }
        // A prefetch of stripes now dirty or in flight must not resurrect old data.
        w.prefetch_for_write(0, size as u64).await;
        assert_eq!(w.read(0, size as u64).await.unwrap(), image, "round {round}");
        if round % 2 == 1 {
            w.flush().await.unwrap();
        }
    }
    w.destage().await.unwrap();
    assert_eq!(c.cache(ino, 4).await.read(0, size as u64).await.unwrap(), image, "fresh reader");
}

/// W1: shard CRCs are kept in metadata, apart from the data. A chunk server
/// that returns other bytes under a valid chunk id (a misdirected write or
/// read: another stripe's shard; or garbage from a lost write) passes its
/// own block checksums, but the client catches it, decodes the stripe from
/// the remaining shards and counts the mismatch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shard_crcs_in_metadata_catch_misdirected_and_lost_writes() {
    // Failpoints are process-wide: tests in this file run one at a time.
    let _g = owfs_fault::serial();
    use owfs_core::{ChunkId, StripeId};
    let c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "w1", 0o644).await.unwrap().inode.unwrap().ino;
    // `pattern` repeats every 32 KiB, which would make every shard identical
    // and a misdirected one undetectable; seed each shard-sized piece apart.
    let data: Vec<u8> = (0..4 * STRIPE / CS).flat_map(|i| pattern(CS, 100 + i as u64)).collect();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    {
        let mut w = StripeCache::open(MetaClient::new(&c.meta_url).unwrap(), dc.clone(), ino, true, 16).await.unwrap();
        w.write(0, &data).await.unwrap();
        w.destage().await.unwrap();
    }
    let map: std::collections::HashMap<u64, _> = meta.stripes(ino).await.unwrap().into_iter().collect();
    for (s, loc) in &map {
        assert_eq!(loc.crcs.len(), 6, "stripe {s}: per-shard CRCs recorded at commit");
    }
    let chunk = |s: u64, i: usize| ChunkId { stripe: StripeId { inode: ino, stripe: s }, version: map[&s].version, index: i as u8 };

    let original = dc.get_shard(map[&1].nodes[0], &chunk(1, 0)).await.unwrap();
    // Misdirected: stripe 3's shard 2 stored under stripe 1's shard 0.
    let other = dc.get_shard(map[&3].nodes[2], &chunk(3, 2)).await.unwrap();
    dc.delete_shard(map[&1].nodes[0], &chunk(1, 0)).await;
    assert!(dc.put_shard(map[&1].nodes[0], &chunk(1, 0), other).await);
    // Lost / garbled: stripe 2's shard 1 replaced by zeros.
    dc.delete_shard(map[&2].nodes[1], &chunk(2, 1)).await;
    assert!(dc.put_shard(map[&2].nodes[1], &chunk(2, 1), vec![0; CS]).await);
    // The store now serves the wrong bytes under those ids, with valid block CRCs.
    assert!(dc.get_shard(map[&1].nodes[0], &chunk(1, 0)).await.unwrap() != original, "misdirection took effect");

    // Readers stop at the first k intact shards, so whether they meet a bad
    // one varies; what they return must always be right.
    let r = StripeCache::open(MetaClient::new(&c.meta_url).unwrap(), dc.clone(), ino, true, 16).await.unwrap();
    assert!(r.read(0, data.len() as u64).await.unwrap() == data, "wrong bytes reached the reader");

    // Repair reads every shard: the bad ones count as missing, are counted,
    // and come back rebuilt from parity with their original bytes.
    let before = dc.integrity_mismatches();
    let (shards, present) = dc.reconstruct(ino, 1, &map[&1]).await.unwrap();
    assert!(!present[0] && present[1..].iter().all(|&p| p), "misdirected shard flagged: {present:?}");
    assert!(shards[0] == original, "rebuilt shard matches what was written");
    let (_, present) = dc.reconstruct(ino, 2, &map[&2]).await.unwrap();
    assert!(!present[1], "garbled shard flagged: {present:?}");
    assert_eq!(dc.integrity_mismatches() - before, 2);
}

/// A write-back commit that the metadata service applied but whose reply
/// the client never saw (durability.md 6a): the client must not delete the
/// versions it wrote, since the inode now points at them. Before the fix,
/// a fresh reader found the stripes' shards gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applied_commit_with_lost_reply_keeps_its_versions() {
    use owfs_fault::{Action, Rule};
    let _g = owfs_fault::serial();
    let c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "lost-reply", 0o644).await.unwrap().inode.unwrap().ino;
    let data: Vec<u8> = (0..2 * STRIPE / CS).flat_map(|i| pattern(CS, 300 + i as u64)).collect();

    let mut w = c.cache(ino, 16).await;
    w.write(0, &data).await.unwrap();
    owfs_fault::cfg("meta.commit.reply", Rule::new(Action::Error).times(1));
    assert!(w.destage().await.is_err(), "the lost reply surfaces as an error");
    assert_eq!(owfs_fault::fired("meta.commit.reply"), 1);
    let applied = meta.stripes(ino).await.unwrap();
    assert_eq!(applied.len(), 2, "the commit was applied: {applied:?}");

    // What metadata points at must still be readable by someone else.
    let r = c.cache(ino, 16).await;
    assert!(r.read(0, data.len() as u64).await.unwrap() == data, "applied versions were deleted");

    // The writer still holds the batch and writes it back again.
    w.destage().await.unwrap();
    let r = c.cache(ino, 16).await;
    assert!(r.read(0, data.len() as u64).await.unwrap() == data);
}

/// A reader opening while the writer's last flush is only in the
/// write-ahead log and the writer commits it (close, write-back) between
/// the reader loading the stripe map and the log state: the reader must
/// still see the write (metashard's snapshot-after-rollback reproducer,
/// "read after reconnect").
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_opening_during_a_log_commit_sees_the_write() {
    use owfs_fault::{Action, Rule};
    let _g = owfs_fault::serial();
    let c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "race", 0o644).await.unwrap().inode.unwrap().ino;
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(4 * STRIPE as u64), ..Default::default() }).await.unwrap();
    let old: Vec<u8> = (0..4 * STRIPE / CS).flat_map(|i| pattern(CS, 500 + i as u64)).collect();
    let mut w = c.cache(ino, 64).await;
    w.write(0, &old).await.unwrap();
    w.destage().await.unwrap();
    // A snapshot keeps the old stripe versions alive after the write-back
    // replaces them (as after a rollback, where the live volume shares its
    // versions with the snapshot): a reader with the old map can still read
    // them, instead of failing over to a fresh map.
    meta.snapshot(ino, "keep").await.unwrap();

    // A small write made durable in the log only.
    w.enable_wal();
    let new = pattern(3000, 77);
    w.write(70_000, &new).await.unwrap();
    w.flush().await.unwrap();
    assert!(w.wal_records() > 0, "the flush went to the log");
    let mut want = old.clone();
    want[70_000..73_000].copy_from_slice(&new);

    // The reader loads the map, then stalls; the writer commits the log.
    owfs_fault::cfg("cache.view.after_map", Rule::new(Action::Delay(std::time::Duration::from_millis(500))).times(1));
    let url = c.meta_url.clone();
    let reader = tokio::spawn(async move {
        let meta = MetaClient::new(&url).unwrap();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        let r = StripeCache::open(meta, dc, ino, true, 16).await.unwrap();
        r.read(0, 4 * STRIPE as u64).await.unwrap()
    });
    while owfs_fault::fired("cache.view.after_map") == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    w.destage().await.unwrap();
    assert!(reader.await.unwrap() == want, "reader lost a write made durable in the log");
}

/// The other half of the same race: the reader's view is consistent, but
/// it reads the log records after taking the view, and the writer's commit
/// deletes them in between (the cleanup runs in the background right after
/// the commit). The replay finds no records, as if the log were empty; the
/// reader must notice the mark moved and take a fresh view (reduce's
/// full-suite runs, 2026-12-05).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_whose_log_records_vanish_before_replay_sees_the_write() {
    use owfs_fault::{Action, Rule};
    let _g = owfs_fault::serial();
    let c = Cluster::start().await;
    let meta = MetaClient::new(&c.meta_url).unwrap();
    let ino = meta.create(ROOT, "vanish", 0o644).await.unwrap().inode.unwrap().ino;
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(4 * STRIPE as u64), ..Default::default() }).await.unwrap();
    let old: Vec<u8> = (0..4 * STRIPE / CS).flat_map(|i| pattern(CS, 600 + i as u64)).collect();
    let mut w = c.cache(ino, 64).await;
    w.write(0, &old).await.unwrap();
    w.destage().await.unwrap();
    meta.snapshot(ino, "keep").await.unwrap(); // old versions stay readable

    w.enable_wal();
    let new = pattern(3000, 81);
    w.write(70_000, &new).await.unwrap();
    w.flush().await.unwrap();
    assert!(w.wal_records() > 0, "the flush went to the log");
    let mut want = old.clone();
    want[70_000..73_000].copy_from_slice(&new);

    // The reader takes its view (old map, record not yet applied), then
    // stalls; the writer commits and its cleanup deletes the record.
    owfs_fault::cfg("cache.view.before_replay", Rule::new(Action::Delay(std::time::Duration::from_millis(800))).times(1));
    let url = c.meta_url.clone();
    let reader = tokio::spawn(async move {
        let meta = MetaClient::new(&url).unwrap();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        let r = StripeCache::open(meta, dc, ino, true, 16).await.unwrap();
        r.read(0, 4 * STRIPE as u64).await.unwrap()
    });
    while owfs_fault::fired("cache.view.before_replay") == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    w.destage().await.unwrap();
    assert!(reader.await.unwrap() == want, "reader lost a write whose log record was cleaned up before it read it");
}
