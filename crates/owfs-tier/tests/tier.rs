//! Tiering and snapshot-to-object against an in-process cluster and an
//! in-process S3 server (see common/mod.rs).

mod common;

use common::*;
use owfs_client::cache::StripeCache;
use owfs_client::meta::data_client;
use owfs_client::seglog::SegVolume;
use owfs_meta::fs::ROOT;
use owfs_tier::backup::{self, Sink, Source, Store};
use owfs_tier::mover::MoverConfig;
use owfs_tier::TierError;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// Segment volume: sealed epochs are copied, released (chunks deleted) and
/// read back byte-exact through fresh and stale readers; the cleaner can
/// still relocate out of released epochs, and their objects are collected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segment_volume_copy_release_read_clean() {
    let c = Cluster::start().await;
    let size: u64 = 6 << 20;
    let ino = c.seg_volume("v", size).await;
    let mut image = vec![0u8; size as usize];
    // Several writers in turn: each seals the previous one's epoch.
    for round in 0..4u64 {
        let mut v = c.open_seg(ino, true).await;
        for i in 0..6u64 {
            let off = ((round * 7 + i) * 300_007) % (size - 200_000);
            let d = pattern(150_000, round * 10 + i);
            v.write(off, &d).await.unwrap();
            image[off as usize..off as usize + d.len()].copy_from_slice(&d);
        }
        v.checkpoint().await.unwrap();
    }
    let stale = c.open_seg(ino, false).await; // loaded before any tiering
    assert_eq!(stale.read(0, size).await.unwrap(), image);

    let mut mover = c.mover(fast()).await;
    // No policy: nothing happens.
    assert_eq!(mover.pass().await.unwrap().copied_units, 0);
    c.policy(ino, 0, 3600).await;
    let r = mover.pass().await.unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert!(r.copied_units >= 2, "sealed epochs copied: {r:?}");
    assert_eq!(r.released_units, 0, "release only after an hour");
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    assert_eq!(seg.tiered.len(), r.copied_units);
    assert_eq!(c.objects("c1/tier/v1/").len(), r.copied_units);
    assert!(seg.tier(seg.epochs.last().unwrap().0).is_none(), "never the newest epoch");
    // A second pass copies nothing new.
    assert_eq!(mover.pass().await.unwrap().copied_units, 0);

    // An hour later: released, then their chunks deleted.
    mover.advance_clock(3601);
    let r = mover.pass().await.unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(r.released_units, seg.tiered.len());
    mover.purge_now().await;
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    let released: Vec<u64> = seg.epochs.iter().filter(|(_, n)| n.is_empty()).map(|(e, _)| *e).collect();
    assert_eq!(released.len(), seg.tiered.len());

    // Readers: one that loaded the map before the release, and a new one.
    assert_eq!(stale.read(0, size).await.unwrap(), image, "stale reader falls back to the object");
    let fresh = c.open_seg(ino, false).await;
    assert_eq!(fresh.read(0, size).await.unwrap(), image, "replay reads released epochs from S3");
    tokio::time::sleep(Duration::from_millis(300)).await; // prefetches settle
    let gets = c.s3srv.stats().gets.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(fresh.read(0, size).await.unwrap(), image);
    assert_eq!(c.s3srv.stats().gets.load(std::sync::atomic::Ordering::Relaxed), gets, "second read is served from the cache");

    // The writer goes on; the cleaner empties released epochs (reading
    // from S3), frees them, and the mover then deletes their objects.
    let mut w = c.open_seg(ino, true).await;
    w.write(0, &pattern(100_000, 99)).await.unwrap();
    image[..100_000].copy_from_slice(&pattern(100_000, 99));
    w.flush().await.unwrap();
    w.clean(64, 1.01, Duration::ZERO).await.unwrap();
    w.checkpoint().await.unwrap();
    assert_eq!(w.read(0, size).await.unwrap(), image);
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    assert!(seg.epochs.iter().all(|(e, _)| !released.contains(e)), "cleaner freed the released epochs");
    let before = c.objects("c1/tier/v1/").len();
    let r = mover.pass().await.unwrap();
    assert!(r.objects_deleted >= released.len().min(before), "{r:?}");
    assert_eq!(c.open_seg(ino, false).await.read(0, size).await.unwrap(), image);
    // Every remaining object is referenced.
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    let mut refs: Vec<String> = seg.tiered.iter().map(|(_, t)| t.key.clone()).collect();
    refs.sort();
    assert_eq!(c.objects("c1/tier/v1/"), refs);
}

/// Rehydrating a released segment volume puts every epoch back on chunk
/// servers (and S3 can then disappear without the data going with it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segment_volume_rehydrate() {
    let c = Cluster::start().await;
    let size: u64 = 3 << 20;
    let ino = c.seg_volume("v", size).await;
    let mut image = vec![0u8; size as usize];
    for round in 0..3u64 {
        let mut v = c.open_seg(ino, true).await;
        let d = pattern(500_000, round);
        let off = round * 900_000;
        v.write(off, &d).await.unwrap();
        image[off as usize..off as usize + d.len()].copy_from_slice(&d);
        v.checkpoint().await.unwrap();
    }
    c.policy(ino, 0, 1).await;
    let mut mover = c.mover(fast()).await;
    mover.pass().await.unwrap();
    mover.advance_clock(2);
    let r = mover.pass().await.unwrap();
    assert!(r.released_units >= 1, "{r:?}");
    mover.purge_now().await;
    c.meta().tier_policy_set(ino, None).await.unwrap();
    let n = mover.rehydrate(ino).await.unwrap();
    assert_eq!(n, r.released_units);
    let seg = c.meta().inode(ino).await.unwrap().seg.unwrap();
    assert!(seg.epochs.iter().all(|(_, n)| n.len() == 6), "every epoch has nodes again");
    // Without the object store, chunk servers alone serve everything.
    let v = SegVolume::open(c.meta(), data_client(&c.meta().config().await.unwrap()).unwrap(), ino).await.unwrap();
    c.s3srv.fail_next(u64::MAX / 2);
    assert_eq!(v.read(0, size).await.unwrap(), image);
    c.s3srv.fail_next(0);
}

/// Stripe volume: groups are copied, released and read back; snapshots and
/// clones share tiered stripes; mostly-dead objects are compacted and the
/// old ones collected; rehydrate restores the nodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stripe_volume_copy_release_compact_rehydrate() {
    let c = Cluster::start().await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "s", 0o600).await.unwrap().inode.unwrap().ino;
    let size = 160 * STRIPE; // 10 MiB: one group (256 stripes) partly filled
    let mut image = vec![0u8; size];
    let mut w = c.stripes(ino).await;
    for i in 0..160usize {
        let d = pattern(STRIPE, i as u64);
        w.write((i * STRIPE) as u64, &d).await.unwrap();
        image[i * STRIPE..(i + 1) * STRIPE].copy_from_slice(&d);
    }
    w.flush().await.unwrap();
    c.policy(ino, 0, 60).await;
    let mut mover = c.mover(fast()).await;
    let r = mover.pass().await.unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!((r.copied_units, r.objects_written), (160, 1));
    mover.advance_clock(61);
    let r = mover.pass().await.unwrap();
    assert_eq!(r.released_units, 160);
    mover.purge_now().await;
    let map = meta.stripes(ino).await.unwrap();
    assert!(map.iter().all(|(_, l)| l.nodes.is_empty() && l.tier.is_some()));

    // The writer's cache (map from before the release) and a new reader.
    assert_eq!(w.read(0, size as u64).await.unwrap(), image, "stale map: refresh + object");
    assert_eq!(c.stripes(ino).await.read(0, size as u64).await.unwrap(), image);

    // Snapshot + clone share the released stripes.
    meta.snapshot(ino, "s1").await.unwrap();
    let ci = meta
        .clone_file(owfs_meta::CloneReq { src: ino, snapshot: "s1".into(), parent: ROOT, name: "c".into(), mode: 0o600 })
        .await
        .unwrap()
        .inode
        .unwrap()
        .ino;
    let snap_image = image.clone();
    assert_eq!(c.stripes(ci).await.read(0, size as u64).await.unwrap(), snap_image);

    // Rewrite 120 of 160 stripes, drop the snapshot and the clone: most of
    // the object is dead, so the next pass compacts it.
    let mut w = c.stripes(ino).await;
    for i in 0..120usize {
        let d = pattern(STRIPE, 1000 + i as u64);
        w.write((i * STRIPE) as u64, &d).await.unwrap();
        image[i * STRIPE..(i + 1) * STRIPE].copy_from_slice(&d);
    }
    w.flush().await.unwrap();
    meta.unlink(ROOT, "c").await.unwrap();
    meta.delete_snapshot(ino, "s1").await.unwrap();
    let old: Vec<String> = c.objects("c1/tier/v1/");
    assert_eq!(old.len(), 1);
    let r = mover.pass().await.unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(r.compacted_objects, 1, "{r:?}");
    // The rewritten stripes are new versions: copied into a second object.
    let map = meta.stripes(ino).await.unwrap();
    let keys: std::collections::BTreeSet<String> = map.iter().filter_map(|(_, l)| l.tier.as_ref().map(|t| t.key.clone())).collect();
    assert!(!keys.contains(&old[0]), "survivors moved to a new object");
    let r = mover.pass().await.unwrap();
    assert!(r.objects_deleted >= 1, "old object collected: {r:?}");
    assert!(!c.objects("c1/tier/v1/").contains(&old[0]));
    assert_eq!(c.stripes(ino).await.read(0, size as u64).await.unwrap(), image);

    // Rehydrate: every released stripe gets nodes again.
    meta.tier_policy_set(ino, None).await.unwrap();
    let n = mover.rehydrate(ino).await.unwrap();
    assert_eq!(n, 40, "the 40 untouched stripes were released");
    assert!(meta.stripes(ino).await.unwrap().iter().all(|(_, l)| !l.nodes.is_empty()));
    c.s3srv.fail_next(u64::MAX / 2);
    let plain = StripeCache::open(c.meta(), data_client(&c.meta().config().await.unwrap()).unwrap(), ino, true, 16).await.unwrap();
    assert_eq!(plain.read(0, size as u64).await.unwrap(), image);
    c.s3srv.fail_next(0);
}

/// Heat and age: a unit is copied only once cold for `copy_after`; the
/// mover's state survives a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn age_and_state_file() {
    let c = Cluster::start().await;
    let ino = c.meta().create(ROOT, "s", 0o600).await.unwrap().inode.unwrap().ino;
    let mut w = c.stripes(ino).await;
    w.write(0, &pattern(4 * STRIPE, 1)).await.unwrap();
    w.flush().await.unwrap();
    c.policy(ino, 3600, 0).await;
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("state.json");
    let cfg = MoverConfig { state_path: Some(state.clone()), ..fast() };
    let mut m = c.mover(cfg.clone()).await;
    assert_eq!(m.pass().await.unwrap().copied_units, 0, "just seen: not cold");
    m.advance_clock(1800);
    assert_eq!(m.pass().await.unwrap().copied_units, 0);
    // A rewrite resets the age.
    w.write(0, &pattern(STRIPE, 2)).await.unwrap();
    w.flush().await.unwrap();
    m.advance_clock(1000);
    assert_eq!(m.pass().await.unwrap().copied_units, 0, "changed 1000 s ago");
    let changed = m.unit_state(&(ino, 'u', 0)).unwrap().changed;
    drop(m);
    let mut m = c.mover(cfg).await;
    assert_eq!(m.unit_state(&(ino, 'u', 0)).unwrap().changed, changed, "state file reloaded");
    m.advance_clock(2800 + 3600); // a new mover's clock starts at 0 again
    assert_eq!(m.pass().await.unwrap().copied_units, 4, "cold now; nothing released (copy-only)");
    assert_eq!(m.pass().await.unwrap().released_units, 0);
}

// --------------------------------------------------------------- backups

struct SegSource(SegVolume);
impl Source for SegSource {
    fn size(&self) -> u64 {
        self.0.size()
    }
    async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, TierError> {
        Ok(self.0.read(off, len).await?)
    }
}

struct SegSink(SegVolume);
impl Sink for SegSink {
    async fn write(&self, off: u64, data: &[u8]) -> Result<(), TierError> {
        Ok(self.0.write(off, data).await?)
    }
}

struct StripeSource(StripeCache);
impl Source for StripeSource {
    fn size(&self) -> u64 {
        self.0.size()
    }
    async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, TierError> {
        Ok(self.0.read(off, len).await?)
    }
}

struct StripeSink(Mutex<StripeCache>);
impl Sink for StripeSink {
    async fn write(&self, off: u64, data: &[u8]) -> Result<(), TierError> {
        Ok(self.0.lock().await.write(off, data).await?)
    }
}

/// Full + incremental pushes of a segment volume; restores are byte-exact
/// (into either layout); an incremental reads and uploads only what
/// changed; prune keeps what manifests use.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_segment_volume_full_incremental_restore_prune() {
    let c = Cluster::start().await;
    let store = Store::new(c.s3(), "c1/");
    let size: u64 = 40 << 20; // 10 backup chunks
    let ino = c.seg_volume("v", size).await;
    let mut image = vec![0u8; size as usize];
    let mut w = c.open_seg(ino, true).await;
    for i in 0..5u64 {
        let off = i * (8 << 20) + 12345;
        let d = pattern(1 << 20, i);
        w.write(off, &d).await.unwrap();
        image[off as usize..off as usize + d.len()].copy_from_slice(&d);
    }
    w.snapshot("s1").await.unwrap();
    let image1 = image.clone();
    let src = SegSource(SegVolume::open_snapshot(c.meta(), c.data().await, ino, "s1").await.unwrap());
    let (m1, st) = backup::push(&store, &src, "v", "s1", 0, "segments", None, None, None).await.unwrap();
    assert_eq!(st.chunks, 10);
    assert_eq!(m1.chunks.len(), 5, "zero chunks aren't stored");
    assert_eq!(st.uploaded, 5 * backup::CHUNK);

    // Change one region, snapshot, incremental push.
    w.write((16 << 20) + 100, &pattern(3000, 77)).await.unwrap();
    image[(16 << 20) + 100..(16 << 20) + 3100].copy_from_slice(&pattern(3000, 77));
    w.snapshot("s2").await.unwrap();
    let changed = backup::changed_ranges(&c.meta(), &c.data().await, ino, "s1", "s2").await.unwrap().expect("s1 exists");
    let src = SegSource(SegVolume::open_snapshot(c.meta(), c.data().await, ino, "s2").await.unwrap());
    let (m2, st) = backup::push(&store, &src, "v", "s2", 0, "segments", Some(&m1), Some(&changed), None).await.unwrap();
    assert_eq!(st.read, backup::CHUNK, "only the changed chunk was read: {st:?}");
    assert_eq!(st.uploaded, backup::CHUNK);
    assert_eq!(m2.parent.as_deref(), Some(m1.id.as_str()));
    assert_eq!(m2.chunks.len(), 5, "one chunk replaced");

    // Without the parent snapshot: read everything, upload only new data.
    let (m3, st) = backup::push(&store, &src, "v", "s2", 0, "segments", Some(&m2), None, None).await.unwrap();
    assert_eq!((st.read, st.uploaded), (size, 0), "{st:?}");
    assert_eq!(m3.chunks, m2.chunks);

    // Listing and loading.
    let ids = store.list(Some("v")).await.unwrap();
    assert_eq!(ids.len(), 3);
    assert_eq!(store.latest("v").await.unwrap().unwrap().id, m3.id);

    // Restore s1 into a segment volume and s2 into a stripe volume.
    let r1 = c.seg_volume("r1", size).await;
    let sink = SegSink(c.open_seg(r1, true).await);
    backup::restore(&store, &store.load("v", &m1.id).await.unwrap(), &sink, None).await.unwrap();
    sink.0.flush().await.unwrap();
    assert_eq!(c.open_seg(r1, false).await.read(0, size).await.unwrap(), image1);
    let r2 = c.meta().create(ROOT, "r2", 0o600).await.unwrap().inode.unwrap().ino;
    let sink = StripeSink(Mutex::new(c.stripes(r2).await));
    sink.0.lock().await.write(size - 1, &[0]).await.unwrap();
    backup::restore(&store, &m2, &sink, None).await.unwrap();
    sink.0.lock().await.flush().await.unwrap();
    assert_eq!(c.stripes(r2).await.read(0, size).await.unwrap(), image);

    // A corrupted chunk is detected on restore.
    let h = &m2.chunks[0].1;
    let victim = format!("c1/backup/v1/chunks/{}/{h}", &h[..2]);
    let good = c.s3srv.object("bkt", &victim).unwrap();
    c.s3srv.set_object("bkt", &victim, vec![1; good.len()]);
    let r3 = c.seg_volume("r3", size).await;
    let sink = SegSink(c.open_seg(r3, true).await);
    assert!(backup::restore(&store, &m2, &sink, None).await.unwrap_err().to_string().contains("corrupt"));
    c.s3srv.set_object("bkt", &victim, good);
    assert!(backup::verify(&store, &m2).await.unwrap().is_empty());

    // Prune: deleting m1 frees the one chunk m2 replaced; m2 and m3 share
    // everything else.
    store.delete("v", &m1.id).await.unwrap();
    let p = store.prune(0).await.unwrap();
    assert_eq!(p.deleted, 1, "{p:?}");
    store.delete("v", &m2.id).await.unwrap();
    assert_eq!(store.prune(0).await.unwrap().deleted, 0);
    assert_eq!(c.objects("c1/backup/v1/chunks/").len(), 5);
    // A push in progress blocks prune.
    c.s3().put("c1/backup/v1/pending/x", b"{}".to_vec()).await.unwrap();
    assert!(store.prune(0).await.is_err());
}

/// Stripe volumes: the incremental diff comes from the snapshot maps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_stripe_volume_incremental() {
    let c = Cluster::start().await;
    let store = Store::new(c.s3(), "");
    let meta = c.meta();
    let ino = meta.create(ROOT, "s", 0o600).await.unwrap().inode.unwrap().ino;
    let size: u64 = 16 << 20;
    let mut image = vec![0u8; size as usize];
    let mut w = c.stripes(ino).await;
    w.write(size - 1, &[0]).await.unwrap();
    for i in 0..4u64 {
        let d = pattern(2 << 20, i);
        w.write(i * (4 << 20), &d).await.unwrap();
        image[(i * (4 << 20)) as usize..(i * (4 << 20)) as usize + d.len()].copy_from_slice(&d);
    }
    w.flush().await.unwrap();
    meta.snapshot(ino, "a").await.unwrap();
    let src = StripeSource(StripeCache::open_snapshot(c.meta(), c.data().await, ino, "a").await.unwrap());
    let (m1, _) = backup::push(&store, &src, "s", "a", 0, "stripes", None, None, None).await.unwrap();
    w.write(9 << 20, &pattern(10, 5)).await.unwrap();
    image[9 << 20..(9 << 20) + 10].copy_from_slice(&pattern(10, 5));
    w.flush().await.unwrap();
    meta.snapshot(ino, "b").await.unwrap();
    let changed = backup::changed_ranges(&meta, &c.data().await, ino, "a", "b").await.unwrap().unwrap();
    assert_eq!(changed, vec![((9 << 20) / STRIPE as u64 * STRIPE as u64, STRIPE as u64)]);
    let src = StripeSource(StripeCache::open_snapshot(c.meta(), c.data().await, ino, "b").await.unwrap());
    let (m2, st) = backup::push(&store, &src, "s", "b", 0, "stripes", Some(&m1), Some(&changed), None).await.unwrap();
    assert_eq!((st.read, st.uploaded), (backup::CHUNK, backup::CHUNK));
    assert!(backup::changed_ranges(&meta, &c.data().await, ino, "gone", "b").await.unwrap().is_none());
    let r = c.seg_volume("r", size).await;
    let sink = SegSink(c.open_seg(r, true).await);
    backup::restore(&store, &m2, &sink, None).await.unwrap();
    sink.0.flush().await.unwrap();
    assert_eq!(c.open_seg(r, false).await.read(0, size).await.unwrap(), image);
}

/// Policies are hints: when the chunk servers fill past the mark, cold
/// units are copied and released early (here a policy that alone would
/// copy only after an hour and never release), until usage is back down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn evicts_early_when_ssds_fill() {
    let c = Cluster::start().await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "s", 0o600).await.unwrap().inode.unwrap().ino;
    let size = 600 * STRIPE; // ~37 MiB: 3 groups
    let mut image = vec![0u8; size];
    let mut w = c.stripes(ino).await;
    for i in 0..600usize {
        let d = pattern(STRIPE, i as u64);
        w.write((i * STRIPE) as u64, &d).await.unwrap();
        image[i * STRIPE..(i + 1) * STRIPE].copy_from_slice(&d);
    }
    w.flush().await.unwrap();
    c.policy(ino, 3600, 0).await;
    // Off: nothing moves.
    let mut m = c.mover(MoverConfig { evict_above: 1.0, ..fast() }).await;
    assert_eq!(m.pass().await.unwrap().copied_units, 0);
    // A low mark the test data exceeds: eviction kicks in.
    let used_before = usage(&c).await;
    let mut m = c.mover(MoverConfig { evict_above: 0.01, evict_to: 0.0, ..fast() }).await;
    let r = m.pass().await.unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(r.evicted_units, 600, "{r:?}");
    m.purge_now().await;
    assert!(usage(&c).await < used_before / 4, "chunks freed");
    assert_eq!(c.stripes(ino).await.read(0, size as u64).await.unwrap(), image);
}

async fn usage(c: &Cluster) -> u64 {
    let cfg = c.meta().config().await.unwrap();
    let mut used = 0;
    for n in cfg.nodes {
        let v: serde_json::Value = reqwest::get(format!("{}/usage", n.url)).await.unwrap().json().await.unwrap();
        used += v["used_bytes"].as_u64().unwrap();
    }
    used
}

/// Released data is read in 1 MiB pieces: a small read fetches one piece,
/// a sequential read about one GET per MiB (plus prefetch), not one per unit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_released_data_in_pieces() {
    let c = Cluster::start().await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "s", 0o600).await.unwrap().inode.unwrap().ino;
    let size = 160 * STRIPE; // 10 MiB
    let mut image = vec![0u8; size];
    let mut w = c.stripes(ino).await;
    for i in 0..160usize {
        let d = pattern(STRIPE, 7 + i as u64);
        w.write((i * STRIPE) as u64, &d).await.unwrap();
        image[i * STRIPE..(i + 1) * STRIPE].copy_from_slice(&d);
    }
    w.flush().await.unwrap();
    c.policy(ino, 0, 1).await;
    let mut m = c.mover(fast()).await;
    m.pass().await.unwrap();
    m.advance_clock(2);
    assert_eq!(m.pass().await.unwrap().released_units, 160);
    m.purge_now().await;
    let gets = || c.s3srv.stats().gets.load(std::sync::atomic::Ordering::Relaxed);
    let r = c.stripes(ino).await;
    let g0 = gets();
    let off = 5 * (1 << 20) + 12345;
    assert_eq!(r.read(off as u64, 4096).await.unwrap(), image[off..off + 4096]);
    assert!(gets() - g0 <= 2, "a 4 KiB read fetches its piece, not the object: {}", gets() - g0);
    let g1 = gets();
    for chunk in 0..10u64 {
        let a = (chunk << 20) as usize;
        assert_eq!(r.read(a as u64, 1 << 20).await.unwrap(), image[a..a + (1 << 20)]);
    }
    let n = gets() - g1;
    assert!((9..=16).contains(&n), "sequential 10 MiB: {n} GETs (pieces + prefetch)");
}

/// Encrypted stripe volumes: the mover (no volume keys) copies what is
/// stored, ciphertext, so no plaintext reaches the bucket; a client with
/// the volume's key reads the released stripes back decrypted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_stripes_tier_as_ciphertext() {
    use owfs_crypt::zeroize::Zeroizing;
    let c = Cluster::start().await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "enc", 0o600).await.unwrap().inode.unwrap().ino;
    // A client that holds the volume's key (normally from the key provider).
    let keyed = owfs_client::meta::data_client(&meta.config().await.unwrap()).unwrap();
    let cipher = owfs_crypt::VolumeCipher::new(owfs_crypt::FORMAT, [(1u8, Zeroizing::new((0..64u8).map(|i| i.wrapping_mul(7) ^ 0x5a).collect::<Vec<u8>>()))]).unwrap();
    keyed.set_cipher(ino, Some(cipher));
    let sb = keyed.layout().stripe_bytes();
    let plain: Vec<Vec<u8>> = (0..4u64).map(|i| vec![b'P' ^ i as u8; sb]).collect();
    let mut writes = Vec::new();
    for (i, d) in plain.iter().enumerate() {
        let v = keyed.new_version_for(ino);
        let nodes = keyed.write_stripe(ino, i as u64, v, d).await.unwrap();
        writes.push(owfs_meta::fs::StripeWrite { stripe: i as u64, version: v, nodes, crcs: vec![] });
    }
    meta.commit(owfs_meta::CommitReq { ino, stripes: writes, size: Some(4 * sb as u64), wal: None, fence: None }).await.unwrap();

    c.policy(ino, 0, 1).await;
    let mut m = c.mover(fast()).await;
    m.pass().await.unwrap();
    m.advance_clock(2);
    assert_eq!(m.pass().await.unwrap().released_units, 4);
    m.purge_now().await;

    let objs = c.objects("c1/tier/v1/");
    assert_eq!(objs.len(), 1);
    let raw = c.s3srv.object("bkt", &objs[0]).unwrap();
    assert!(!raw.windows(64).any(|w| w.iter().all(|&b| b == b'P')), "no plaintext in the bucket");

    let keyed_tier = Arc::new(owfs_client::tier::TierReader::new(meta.clone()));
    keyed_tier.add_target("s3", c.s3());
    keyed.set_tier(keyed_tier);
    let map = meta.stripes(ino).await.unwrap();
    for (s, loc) in &map {
        assert!(loc.nodes.is_empty(), "released");
        assert_eq!(keyed.read_stripe(ino, *s, loc, sb).await.unwrap(), plain[*s as usize], "decrypted from the object");
        assert_ne!(c.data().await.read_stripe(ino, *s, loc, sb).await.unwrap(), plain[*s as usize], "keyless: ciphertext");
    }
}

/// Cold units are packed into objects of at most 64 MiB.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn packs_units_into_64_mib_objects() {
    let c = Cluster::start().await;
    let ino = c.meta().create(ROOT, "p", 0o600).await.unwrap().inode.unwrap().ino;
    let n = 1100usize; // 68.75 MiB of 64 KiB stripes
    let mut w = c.stripes(ino).await;
    for i in 0..n {
        w.write((i * STRIPE) as u64, &pattern(STRIPE, i as u64)).await.unwrap();
    }
    w.flush().await.unwrap();
    c.policy(ino, 0, 0).await;
    let r = c.mover(fast()).await.pass().await.unwrap();
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!((r.copied_units, r.objects_written), (n, 2), "{r:?}");
    let sizes: Vec<usize> = c.objects("c1/tier/v1/").iter().map(|k| c.s3srv.object("bkt", k).unwrap().len()).collect();
    assert!(sizes.iter().all(|&s| s <= (64 << 20) + (1 << 20)), "{sizes:?}");
}

/// A snapshot pushed from one cluster is mounted in another without a
/// restore: reads of unwritten blocks come from the bucket, writes stay
/// local, hydration makes it independent of the bucket.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mount_pushed_snapshot_in_another_cluster() {
    let a = Cluster::start().await;
    let size: u64 = 24 << 20;
    let ino = a.seg_volume("src", size).await;
    let mut image = vec![0u8; size as usize];
    let mut w = a.open_seg(ino, true).await;
    for i in 0..4u64 {
        let off = i * (6 << 20) + 777;
        let d = pattern(1 << 20, 40 + i);
        w.write(off, &d).await.unwrap();
        image[off as usize..off as usize + d.len()].copy_from_slice(&d);
    }
    w.snapshot("s").await.unwrap();
    let store = Store::new(a.s3(), "c1/");
    let src = SegSource(SegVolume::open_snapshot(a.meta(), a.data().await, ino, "s").await.unwrap());
    let (m, _) = backup::push(&store, &src, "src", "s", 0, "segments", None, None, None).await.unwrap();

    // Cluster B: its own metadata and chunk servers; the bucket is cluster A's.
    let b = Cluster::start().await;
    std::env::set_var("OWFS_S3_DRMOUNT_ACCESS_KEY_ID", AK);
    std::env::set_var("OWFS_S3_DRMOUNT_SECRET_ACCESS_KEY", SK);
    let store_b = owfs_meta::fs::TierTarget { endpoint: a.s3srv.endpoint(), bucket: "bkt".into(), region: String::new(), prefix: "c1/".into(), virtual_host: false };
    let mino = b.seg_volume("mounted", size).await;
    let base = owfs_meta::fs::RemoteBase { store: store_b, creds: "drmount".into(), manifest: store.manifest_key("src", &m.id), size };
    b.meta().set_remote_base(mino, Some(base.clone())).await.unwrap();
    assert!(b.meta().set_remote_base(mino, Some(base)).await.is_err(), "already mounted");

    let v = b.open_seg(mino, true).await;
    assert!(v.is_mounted_backup());
    assert_eq!(v.read(0, size).await.unwrap(), image, "reads come from the pushed snapshot");
    // Writes stay local and win over the backup.
    v.write(100, &pattern(5000, 99)).await.unwrap();
    image[100..5100].copy_from_slice(&pattern(5000, 99));
    v.flush().await.unwrap();
    assert_eq!(b.open_seg(mino, false).await.read(0, size).await.unwrap(), image);

    // Hydrate (the writer copies every data chunk in), detach, drop the bucket.
    let img = owfs_client::tier::RemoteImage::open(&b.meta().inode(mino).await.unwrap().seg.unwrap().remote.unwrap(), &b.meta()).await.unwrap();
    let both = SegBoth(v);
    let n = backup::hydrate(&img, &both, &both).await.unwrap();
    assert_eq!(n, m.chunks.len() as u64 * backup::CHUNK);
    both.0.flush().await.unwrap();
    let mut v = both.0;
    v.checkpoint().await.unwrap();
    b.meta().set_remote_base(mino, None).await.unwrap();
    a.s3srv.fail_next(u64::MAX / 2);
    let fresh = b.open_seg(mino, false).await;
    assert!(!fresh.is_mounted_backup());
    assert_eq!(fresh.read(0, size).await.unwrap(), image, "independent of the bucket after hydration");
    a.s3srv.fail_next(0);
}

struct SegBoth(SegVolume);
impl Source for SegBoth {
    fn size(&self) -> u64 {
        self.0.size()
    }
    async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, TierError> {
        Ok(self.0.read(off, len).await?)
    }
}
impl Sink for SegBoth {
    async fn write(&self, off: u64, data: &[u8]) -> Result<(), TierError> {
        Ok(self.0.write(off, data).await?)
    }
}

/// One file KEK directory for the whole test binary (OWFS_KMS is read once).
fn kms_dir() -> &'static std::path::Path {
    static D: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();
    D.get_or_init(|| {
        let d = tempfile::tempdir().unwrap();
        owfs_crypt::kms::FileKms::generate(d.path()).unwrap();
        std::env::set_var("OWFS_KMS", format!("file:{}", d.path().display()));
        d
    })
    .path()
}

/// An encrypted segment volume of `size` bytes.
async fn encrypted_seg_volume(c: &Cluster, name: &str, size: u64) -> u64 {
    kms_dir();
    let meta = c.meta();
    let ino = meta.create(ROOT, name, 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(ino).await.unwrap();
    let crypt = owfs_client::crypt::new_crypt_with(owfs_client::crypt::kms().unwrap(), ino).await.unwrap();
    meta.set_volume_keys(ino, vec![], crypt).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(size), ..Default::default() }).await.unwrap();
    ino
}

/// Pushes of an encrypted volume put only ciphertext in the bucket and the
/// wrapped keys in the manifest (v2); restore and mount decrypt with the
/// key provider; a key rotation makes the next incremental a full push.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_volume_backups_are_ciphertext() {
    const MARK: &[u8] = b"PLAINTEXT-MARKER";
    let c = Cluster::start().await;
    let meta = c.meta();
    let store = Store::new(c.s3(), "c1/");
    let size: u64 = 16 << 20; // 4 backup chunks
    let ino = encrypted_seg_volume(&c, "enc", size).await;
    let marked: Vec<u8> = MARK.iter().copied().cycle().take(1 << 20).collect();
    let mut image = vec![0u8; size as usize];
    let mut w = c.open_seg(ino, true).await;
    for i in 0..3u64 {
        let off = i * (4 << 20) + 4096 * i;
        w.write(off, &marked).await.unwrap();
        image[off as usize..off as usize + marked.len()].copy_from_slice(&marked);
    }
    w.snapshot("s1").await.unwrap();

    let crypt = meta.inode(ino).await.unwrap().crypt.unwrap();
    let enc = backup::ChunkCipher::for_volume(&meta, ino, &crypt).await.unwrap();
    let src = SegSource(SegVolume::open_snapshot(c.meta(), c.data().await, ino, "s1").await.unwrap());
    let (m1, st) = backup::push(&store, &src, "enc", "s1", 0, "segments", None, None, Some(&enc)).await.unwrap();
    assert_eq!((m1.chunks.len(), st.uploaded), (3, 3 * backup::CHUNK));
    assert_eq!(m1.version, 2);
    let mc = m1.crypt.as_ref().expect("manifest carries the wrapped keys");
    assert_eq!((mc.ino, mc.gen, &mc.keys), (ino, 1, &crypt));

    // Only ciphertext in the bucket, and no hash of the plaintext.
    let keys = c.objects("c1/backup/v1/chunks/");
    assert_eq!(keys.len(), 3);
    let mut padded = image[..backup::CHUNK as usize].to_vec();
    padded.resize(backup::CHUNK as usize, 0);
    let plain_hash = owfs_s3::sigv4::hex(&<sha2::Sha256 as sha2::Digest>::digest(&padded));
    for k in &keys {
        let raw = c.s3srv.object("bkt", k).unwrap();
        assert!(!raw.windows(MARK.len()).any(|w| w == MARK), "plaintext in {k}");
        assert!(!k.ends_with(&plain_hash), "chunk named by its plaintext hash");
    }

    // verify needs no keys; restore needs them.
    assert!(backup::verify(&store, &m1).await.unwrap().is_empty());
    let loaded = store.load("enc", &m1.id).await.unwrap();
    assert_eq!(loaded, m1);
    let r1 = c.seg_volume("r1", size).await;
    let sink = SegSink(c.open_seg(r1, true).await);
    assert!(backup::restore(&store, &loaded, &sink, None).await.unwrap_err().to_string().contains("encrypted"));
    let dec = backup::ChunkCipher::for_backup(Some(&meta), mc).await.unwrap();
    backup::restore(&store, &loaded, &sink, Some(&dec)).await.unwrap();
    sink.0.flush().await.unwrap();
    assert_eq!(c.open_seg(r1, false).await.read(0, size).await.unwrap(), image);
    // Without the cluster (no filesystem keys needed here): the KMS alone.
    backup::ChunkCipher::for_backup(None, mc).await.unwrap();

    // Incremental with the same keys reuses the parent's chunks.
    w.write(4096, b"changed").await.unwrap();
    image[4096..4103].copy_from_slice(b"changed");
    w.snapshot("s2").await.unwrap();
    let changed = backup::changed_ranges(&meta, &c.data().await, ino, "s1", "s2").await.unwrap().unwrap();
    let src = SegSource(SegVolume::open_snapshot(c.meta(), c.data().await, ino, "s2").await.unwrap());
    let (m2, st) = backup::push(&store, &src, "enc", "s2", 0, "segments", Some(&m1), Some(&changed), Some(&enc)).await.unwrap();
    assert_eq!((st.read, st.uploaded), (backup::CHUNK, backup::CHUNK), "{st:?}");
    assert_eq!(m2.parent.as_deref(), Some(m1.id.as_str()));
    // A plain parent is never reused for an encrypted push (and vice versa).
    let (m_plainparent, _) = backup::push(&store, &src, "enc", "s2", 0, "segments", Some(&m2), Some(&changed), None).await.unwrap();
    assert_eq!((m_plainparent.parent, m_plainparent.version, m_plainparent.crypt), (None, 1, None));

    // Key rotation: a new generation, so the next push is full under it.
    let rotated = owfs_client::crypt::add_generation_with(owfs_client::crypt::kms().unwrap(), ino, &crypt).await.unwrap();
    meta.set_volume_keys(ino, crypt.gens(), rotated.clone()).await.unwrap();
    let enc2 = backup::ChunkCipher::for_volume(&meta, ino, &rotated).await.unwrap();
    assert_eq!(enc2.crypt().gen, 2);
    let (m3, st) = backup::push(&store, &src, "enc", "s2", 0, "segments", Some(&m2), Some(&changed), Some(&enc2)).await.unwrap();
    assert_eq!((m3.parent.as_deref(), st.read), (None, size), "{st:?}");
    assert!(m3.chunks.iter().all(|c| !m2.chunks.contains(c)), "new generation, new ciphertext");

    // Mount the push in place, into an encrypted volume.
    std::env::set_var("OWFS_S3_ENCMOUNT_ACCESS_KEY_ID", AK);
    std::env::set_var("OWFS_S3_ENCMOUNT_SECRET_ACCESS_KEY", SK);
    let mino = encrypted_seg_volume(&c, "mounted", size).await;
    let base = owfs_meta::fs::RemoteBase {
        store: owfs_meta::fs::TierTarget { endpoint: c.s3srv.endpoint(), bucket: "bkt".into(), region: String::new(), prefix: "c1/".into(), virtual_host: false },
        creds: "encmount".into(),
        manifest: store.manifest_key("enc", &m3.id),
        size,
    };
    meta.set_remote_base(mino, Some(base)).await.unwrap();
    let v = c.open_seg(mino, false).await;
    assert!(v.is_mounted_backup());
    assert_eq!(v.read(0, size).await.unwrap(), image, "mounted encrypted push decrypts");
}
