//! owfs-fsck against a real (in-process) cluster that's been stopped:
//! missing, corrupt, orphan and lost chunks in stripe files, segment
//! volumes and write-ahead logs, found and (where safe) repaired.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::seglog::SegVolume;
use owfs_client::WriteQuorum;
use owfs_core::{ChunkId, StripeId};
use owfs_fsck::{Device, JournalInput, Report};
use owfs_meta::fs::{Layout, ROOT, SEG_STRIPE};
use owfs_meta::offline::OfflineJournal;
use owfs_meta::MetaService;
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::task::JoinHandle;

struct Cluster {
    dir: TempDir,
    meta_url: String,
    stores: Vec<ChunkStore>,
    tasks: Vec<JoinHandle<()>>,
}

impl Cluster {
    async fn start(n: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let (mut stores, mut tasks, mut urls) = (Vec::new(), Vec::new(), Vec::new());
        for i in 0..n {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 32 << 20, 16384).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", l.local_addr().unwrap()));
            let s = store.clone();
            tasks.push(tokio::spawn(async move { owfs_chunkserver::serve(l, s, None).await.unwrap() }));
            stores.push(store);
        }
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
        let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: 16384 }, &urls).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_url = format!("http://{}", l.local_addr().unwrap());
        let router = owfs_meta::router(Arc::new(svc));
        tasks.push(tokio::spawn(async move { axum::serve(l, router).await.unwrap() }));
        Self { dir, meta_url, stores, tasks }
    }

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    /// "Stop the cluster": no more requests are served. The journal is
    /// still locked by the in-process server, so fsck reads a copy of it
    /// (its bytes are on the image: the journal writes with O_DIRECT).
    fn stop(&mut self) -> PathBuf {
        for t in &self.tasks {
            t.abort();
        }
        self.journal_copy()
    }

    fn journal_copy(&self) -> PathBuf {
        let copy = self.dir.path().join("meta-copy.img");
        std::fs::copy(self.dir.path().join("meta.img"), &copy).unwrap();
        copy
    }

    fn devices(&self) -> Vec<Device> {
        self.stores.iter().enumerate().map(|(i, s)| Device { node: i.to_string(), path: format!("cs{i}"), store: s.clone() }).collect()
    }

    fn image(&self, node: usize) -> PathBuf {
        self.dir.path().join(format!("cs{node}.img"))
    }
}

async fn fsck(journal: &PathBuf, devices: &[Device], repair: bool) -> Report {
    let io = IoEngine::start(FileDevice::open(journal).unwrap(), IoOptions::default()).unwrap();
    let j = OfflineJournal::read(io).await.unwrap();
    owfs_fsck::check(vec![JournalInput { path: "meta".into(), journal: j }], devices, repair).await.unwrap()
}

fn sample(n: usize, seed: usize) -> Vec<u8> {
    (0..n).map(|i| ((i + seed).wrapping_mul(2654435761) >> 11) as u8).collect()
}

/// Flip a byte of a chunk on the device image underneath the store (bit
/// rot), found by searching the image for the chunk's first 4 KiB.
async fn rot(c: &Cluster, node: usize, id: &ChunkId) {
    let data = c.stores[node].get(id).await.unwrap();
    let needle = &data[..4096.min(data.len())];
    let path = c.image(node);
    let mut img = std::fs::read(&path).unwrap();
    let at = img.windows(needle.len()).position(|w| w == needle).expect("chunk found on the image");
    img[at + 100] ^= 0xff;
    use std::io::{Seek, SeekFrom, Write};
    let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.seek(SeekFrom::Start((at + 100) as u64)).unwrap();
    f.write_all(&img[at + 100..at + 101]).unwrap();
    f.sync_all().unwrap();
    assert!(c.stores[node].get(id).await.is_err(), "chunk now fails its checksum");
}

fn errors(r: &Report) -> Vec<String> {
    r.findings.iter().filter(|f| f.error).map(|f| format!("{} {}", f.kind, f.detail)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finds_and_repairs_damage_across_stripes_segments_and_logs() {
    let mut c = Cluster::start(7).await;
    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap().with_quorum(WriteQuorum::All).unwrap();

    // A stripe file, snapshotted and then partly rewritten.
    let f = meta.create(ROOT, "f", 0o644).await.unwrap().inode.unwrap().ino;
    let fdata = sample(400_000, 1);
    let mut w = StripeCache::open(meta.clone(), dc.clone(), f, true, 1000).await.unwrap();
    w.write(0, &fdata).await.unwrap();
    w.flush().await.unwrap();
    meta.snapshot(f, "s1").await.unwrap();
    w.write(0, &sample(70_000, 9)).await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    // A segment volume: two writers, a checkpoint, so a sealed epoch.
    let sv = meta.create(ROOT, "segvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(sv).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino: sv, size: Some(8 << 20), ..Default::default() }).await.unwrap();
    for (off, seed) in [(0u64, 2usize), (3 << 20, 3)] {
        let mut v = SegVolume::open(meta.clone(), dc.clone(), sv).await.unwrap();
        v.reload(true).await.unwrap();
        v.write(off, &sample(1 << 20, seed)).await.unwrap();
        v.flush().await.unwrap();
        v.checkpoint().await.unwrap();
    }

    // A volume whose writer crashed with data only in its log.
    let wv = meta.create(ROOT, "walvol", 0o600).await.unwrap().inode.unwrap().ino;
    meta.setattr(owfs_meta::SetAttrReq { ino: wv, size: Some(4 << 20), ..Default::default() }).await.unwrap();
    let mut w = StripeCache::open(meta.clone(), dc.clone(), wv, false, 64).await.unwrap();
    w.enable_wal();
    w.write(9000, b"only in the log").await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    let stripes = meta.all_stripes().await.unwrap();
    let seg = meta.inode(sv).await.unwrap().seg.unwrap();
    let wal = meta.inode(wv).await.unwrap().wal.unwrap();
    let journal = c.stop();
    let devices = c.devices();

    // A clean cluster checks clean.
    let r = fsck(&journal, &devices, false).await;
    assert_eq!(r.unresolved(), 0, "{:?}", errors(&r));
    assert!(r.stripes_checked >= stripes.len() && r.segments_checked > 0 && r.wal_records_checked == 1, "{r:?}");
    // Freed versions are deleted by the client in the background: a few
    // may be left over when the cluster stops. They're orphans, not errors.
    let base = r.count("orphan");

    // Damage: a stripe shard vanishes, another rots, a sealed segment's
    // shard vanishes, a log replica vanishes, and a stray chunk appears.
    let (o1, s1, l1) = &stripes[0];
    let lost_id = ChunkId { stripe: StripeId { inode: *o1, stripe: *s1 }, version: l1.version, index: 1 };
    let lost_bytes = c.stores[l1.nodes[1] as usize].get(&lost_id).await.unwrap();
    c.stores[l1.nodes[1] as usize].delete(&lost_id).await.unwrap();
    let (o2, s2, l2) = &stripes[stripes.len() - 1];
    let rot_id = ChunkId { stripe: StripeId { inode: *o2, stripe: *s2 }, version: l2.version, index: 4 };
    let rot_bytes = c.stores[l2.nodes[4] as usize].get(&rot_id).await.unwrap();
    rot(&c, l2.nodes[4] as usize, &rot_id).await;
    let (e1, n1) = &seg.epochs[0];
    let seg_id = ChunkId { stripe: StripeId { inode: sv, stripe: SEG_STRIPE | e1 }, version: 1, index: 0 };
    let seg_bytes = c.stores[n1[0] as usize].get(&seg_id).await.unwrap();
    c.stores[n1[0] as usize].delete(&seg_id).await.unwrap();
    let wal_id = ChunkId { stripe: StripeId { inode: wv, stripe: owfs_meta::fs::WAL_STRIPE | wal.epoch }, version: wal.applied + 1, index: 2 };
    c.stores[wal.nodes[2] as usize].delete(&wal_id).await.unwrap();
    let stray = ChunkId { stripe: StripeId { inode: 4242, stripe: 7 }, version: 3, index: 0 };
    c.stores[0].put(&stray, &[7u8; 16384]).await.unwrap();

    let r = fsck(&journal, &devices, false).await;
    assert_eq!((r.count("missing"), r.count("corrupt"), r.count("orphan"), r.count("wal")), (2, 1, base + 1, 1), "{:#?}", r.findings);
    assert_eq!(r.unresolved(), 3, "{:?}", errors(&r));
    assert!(r.findings.iter().all(|f| !f.repaired), "no --repair, no writes");
    assert!(c.stores[0].get(&stray).await.is_ok());

    let r = fsck(&journal, &devices, true).await;
    assert_eq!(r.unresolved(), 0, "{:?}", errors(&r));
    assert_eq!(c.stores[l1.nodes[1] as usize].get(&lost_id).await.unwrap(), lost_bytes, "rebuilt byte-identical");
    assert_eq!(c.stores[l2.nodes[4] as usize].get(&rot_id).await.unwrap(), rot_bytes);
    assert_eq!(c.stores[n1[0] as usize].get(&seg_id).await.unwrap(), seg_bytes, "segment shard rebuilt as the writer wrote it");
    assert!(c.stores[wal.nodes[2] as usize].get(&wal_id).await.is_ok(), "log replica completed");
    assert!(c.stores[0].get(&stray).await.is_err(), "orphan deleted");

    let r = fsck(&journal, &devices, false).await;
    assert!(r.findings.iter().all(|f| !f.error) && r.count("orphan") == 0, "clean after repair: {:#?}", r.findings);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reports_lost_stripes_with_their_users_and_unchecked_nodes() {
    let c = Cluster::start(6).await;
    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap().with_quorum(WriteQuorum::All).unwrap();
    let f = meta.create(ROOT, "vm-disk", 0o644).await.unwrap().inode.unwrap().ino;
    let data = sample(200_000, 5);
    let mut w = StripeCache::open(meta.clone(), dc.clone(), f, true, 1000).await.unwrap();
    w.write(0, &data).await.unwrap();
    w.flush().await.unwrap();
    drop(w);
    meta.snapshot(f, "nightly").await.unwrap();
    let (o, s, l) = meta.all_stripes().await.unwrap().remove(0);
    assert_eq!(s, 0);
    // fsck only reads, so here the cluster stays up for mark-lost after.
    let journal = c.journal_copy();
    let devices = c.devices();

    // 3 of 6 shards gone from a 4+2 stripe: unrecoverable.
    for i in [0usize, 2, 5] {
        let id = ChunkId { stripe: StripeId { inode: o, stripe: s }, version: l.version, index: i as u8 };
        c.stores[l.nodes[i] as usize].delete(&id).await.unwrap();
    }
    let r = fsck(&journal, &devices, true).await;
    assert_eq!(r.count("lost"), 1, "{:#?}", r.findings);
    assert_eq!(r.lost.stripes.len(), 1);
    let users: Vec<(String, Option<String>)> = r.lost.stripes[0].users.iter().map(|u| (u.path.clone(), u.snapshot.clone())).collect();
    assert!(users.contains(&("/vm-disk".into(), None)) && users.contains(&("/vm-disk".into(), Some("nightly".into()))), "{users:?}");
    assert!(r.unresolved() >= 1);

    // Online: the live file's lost stripe becomes a hole; the snapshot is
    // left alone; everything else reads as written.
    let done = owfs_volume::nodeadmin::mark_lost(&meta, &r.lost).await.unwrap();
    assert_eq!(done.iter().filter(|d| d.marked).count(), 1, "{done:?}");
    let sb = 4 * 16384usize;
    let back = StripeCache::open(meta.clone(), dc, f, false, 64).await.unwrap().read(0, data.len() as u64).await.unwrap();
    assert!(back[..sb].iter().all(|&b| b == 0), "lost stripe reads as zeros");
    assert_eq!(&back[sb..], &data[sb..]);
    assert!(owfs_volume::nodeadmin::mark_lost(&meta, &r.lost).await.unwrap().iter().all(|d| !d.marked), "idempotent");

    // Without node 0's device its shards can't be judged: "unverified", not lost.
    let partial: Vec<Device> = c.devices().into_iter().filter(|d| d.node != l.nodes[0].to_string()).collect();
    let r = fsck(&journal, &partial, false).await;
    assert!(r.count("unchecked") == 1, "{:#?}", r.findings);
}

/// File logs (Track B): a clean file log checks clean (its segments decode
/// with the volume decoder); a file-log segment past parity is reported
/// against the packed files whose blocks it held, by path and block range,
/// and lands in the lost-data file. A file in another segment is fine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_file_log_segments_name_their_files() {
    use owfs_client::flog::{FileLog, Run};
    use owfs_meta::files_api::FileWriteReq;
    let mut c = Cluster::start(6).await;
    let meta = c.meta();
    let data = data_client(&meta.config().await.unwrap()).unwrap();
    let mut files = vec![];
    for name in ["a", "b", "c"] {
        files.push(meta.create(ROOT, name, 0o644).await.unwrap().inode.unwrap().ino);
    }
    let (a, b, cc) = (files[0], files[1], files[2]);
    let log = FileLog::open(meta.clone(), data.clone(), 0, "fsck-test", None).await.unwrap();
    let blk = |n: usize, seed: u8| -> Vec<u8> { (0..n * 4096).map(|i| (i as u8).wrapping_mul(13).wrapping_add(seed)).collect() };
    let (da, db, dc) = (blk(2, 1), blk(1, 2), blk(1, 3));
    let e1 = log.append(&[Run { ino: a, blk: 0, blocks: &da }, Run { ino: b, blk: 0, blocks: &db }]).await.unwrap();
    let e2 = log.append(&[Run { ino: cc, blk: 0, blocks: &dc }]).await.unwrap();
    assert_ne!(e1[0].seg, e2[0].seg);
    for (f, e, n) in [(a, e1[0], 2u64), (b, e1[1], 1), (cc, e2[0], 1)] {
        meta.file_write(&FileWriteReq { ino: f, log: log.ino(), exts: vec![(0, e)], size: Some(n * 4096) }).await.unwrap();
    }
    let lino = log.ino();
    let (epoch, nodes) = meta.inode(lino).await.unwrap().seg.unwrap().epochs.last().cloned().unwrap();
    log.close().await;

    // Clean.
    let journal = c.journal_copy();
    let r = fsck(&journal, &c.devices(), false).await;
    assert_eq!(errors(&r), Vec::<String>::new(), "a healthy file log checks clean: {:?}", r.findings);
    assert!(r.segments_checked >= 2);

    // Segment e1 loses 3 of 6 shards (4+2 needs 4).
    for i in 0..3 {
        let id = ChunkId { stripe: StripeId { inode: lino, stripe: SEG_STRIPE | epoch }, version: e1[0].seg, index: i as u8 };
        data.delete_shard(nodes[i], &id).await;
    }
    let journal = c.stop();
    let r = fsck(&journal, &c.devices(), false).await;
    let errs = errors(&r);
    for want in [format!("lost /a: blocks 0..2 in file log #{lino} segment {epoch}/{}", e1[0].seg), format!("lost /b: blocks 0..1 in file log #{lino}")] {
        assert!(errs.iter().any(|e| e.starts_with(&want)), "{want:?} not in {errs:#?}");
    }
    assert!(!errs.iter().any(|e| e.contains("/c")), "c's segment is fine: {errs:#?}");
    let lost: Vec<(String, u64, u32)> = r.lost.file_runs.iter().map(|l| (l.path.clone(), l.blk, l.len)).collect();
    assert_eq!(lost, vec![("/a".to_string(), 0, 2), ("/b".to_string(), 0, 1)]);
}
