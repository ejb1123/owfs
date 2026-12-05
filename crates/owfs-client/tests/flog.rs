//! File logs (P3): packing several files' blocks into one segment, commits,
//! reads (range and degraded), repair of a file-log epoch, adoption of an
//! idle log by another client.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::flog::{read_run, EpochCache, FileLog, Run};
use owfs_client::meta::{data_client, MetaClient};
use owfs_meta::files_api::FileWriteReq;
use owfs_meta::fs::{Layout, ROOT};
use owfs_meta::MetaService;
use std::sync::Arc;
use tokio::task::JoinHandle;

const CS: usize = 64 * 1024;

struct Cluster {
    _dir: tempfile::TempDir,
    url: String,
    servers: Vec<JoinHandle<()>>,
}

async fn cluster(nodes: usize) -> Cluster {
    owfs_client::set_write_patience(std::time::Duration::from_secs(1));
    let dir = tempfile::tempdir().unwrap();
    let (mut urls, mut servers) = (Vec::new(), Vec::new());
    for i in 0..nodes {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, CS).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", l.local_addr().unwrap()));
        servers.push(tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }));
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 16 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    Cluster { _dir: dir, url, servers }
}

fn blocks(n: usize, seed: u8) -> Vec<u8> {
    (0..n * 4096).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pack_commit_read_repair_adopt() {
    let c = cluster(7).await;
    let meta = MetaClient::new(&c.url).unwrap();
    let data = data_client(&meta.config().await.unwrap()).unwrap();
    let f1 = meta.create(ROOT, "a", 0o644).await.unwrap().inode.unwrap().ino;
    let f2 = meta.create(ROOT, "b", 0o644).await.unwrap().inode.unwrap().ino;

    let log = FileLog::open(meta.clone(), data.clone(), 0, "client-1", None).await.unwrap();
    let (a, b) = (blocks(3, 1), blocks(9, 2));
    // Both files in one segment.
    let exts = log.append(&[Run { ino: f1, blk: 0, blocks: &a }, Run { ino: f2, blk: 5, blocks: &b }]).await.unwrap();
    assert_eq!(exts[0].seg, exts[1].seg);
    assert_eq!((exts[0].len, exts[1].len, exts[1].slot), (3, 9, exts[0].slot + 3));
    meta.file_write(&FileWriteReq { ino: f1, log: log.ino(), exts: vec![(0, exts[0])], size: Some(3 * 4096) }).await.unwrap();
    meta.file_write(&FileWriteReq { ino: f2, log: log.ino(), exts: vec![(5, exts[1])], size: Some(14 * 4096) }).await.unwrap();
    assert_eq!(meta.flog_usage(log.ino()).await.unwrap(), vec![(exts[0].epoch, 12)]);

    let epochs = EpochCache::new();
    let map2 = meta.file_map(f2).await.unwrap();
    assert_eq!(map2, vec![(5, exts[1])]);
    assert_eq!(read_run(&meta, &data, &epochs, map2[0].1).await.unwrap(), b);
    // Sub-runs (any slot alignment) read exactly.
    let mid = map2[0].1.skip(2).take(5);
    assert_eq!(read_run(&meta, &data, &epochs, mid).await.unwrap(), b[2 * 4096..7 * 4096].to_vec());

    // A second segment, then kill a data node of the epoch: degraded reads.
    let more = blocks(40, 3);
    let e3 = log.append(&[Run { ino: f1, blk: 3, blocks: &more }]).await.unwrap();
    meta.file_write(&FileWriteReq { ino: f1, log: log.ino(), exts: vec![(3, e3[0])], size: Some(43 * 4096) }).await.unwrap();
    let nodes = meta.inode(log.ino()).await.unwrap().seg.unwrap().nodes(e3[0].epoch).unwrap().to_vec();
    let victim = nodes[1];
    c.servers[victim as usize].abort();
    while !c.servers[victim as usize].is_finished() {
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(read_run(&meta, &data, &epochs, e3[0]).await.unwrap(), more, "degraded read decodes");
    assert_eq!(read_run(&meta, &data, &epochs, exts[0]).await.unwrap(), a);

    // Repair understands file-log summaries: rebuild the lost shard elsewhere.
    let spare = (0..7u32).find(|n| !nodes.contains(n)).unwrap();
    let rebuilt = owfs_client::seglog::rebuild_shard(&data, log.ino(), e3[0].epoch, &nodes, 1, spare).await.unwrap();
    assert_eq!(rebuilt, 2, "both segments of the epoch");

    // The writer goes away; another client adopts the idle log and appends
    // in a new epoch (the old one gets sealed).
    log.close().await;
    let log2 = FileLog::open(meta.clone(), data.clone(), 0, "client-2", None).await.unwrap();
    assert_eq!(log2.ino(), exts[0].log, "idle log adopted, not a new one");
    let e4 = log2.append(&[Run { ino: f2, blk: 0, blocks: &blocks(1, 9) }]).await.unwrap();
    assert!(e4[0].epoch > e3[0].epoch);
    let seg = meta.inode(log2.ino()).await.unwrap().seg.unwrap();
    assert_eq!(seg.sealed(e3[0].epoch), Some(2), "the previous writer's epoch is sealed at its last segment");

    // Cleaner: f2's run is overwritten in the new epoch, so the old one
    // holds only f1 (43 blocks) of 2 segments' capacity: it's a victim. Its
    // live runs move to the current epoch and it's freed.
    let old = e3[0].epoch;
    let fresh = blocks(9, 4);
    let e5 = log2.append(&[Run { ino: f2, blk: 5, blocks: &fresh }]).await.unwrap();
    meta.file_write(&FileWriteReq { ino: f2, log: log2.ino(), exts: vec![(5, e5[0])], size: None }).await.unwrap();
    assert_eq!(meta.flog_usage(log2.ino()).await.unwrap().iter().find(|u| u.0 == old).map(|u| u.1), Some(43));
    let (freed, moved) = log2.clean(4, 0.5, std::time::Duration::ZERO).await.unwrap();
    // (>= 1: an epoch a failed first append abandoned, empty, goes too.)
    assert!(freed >= 1 && moved == 43, "freed {freed}, moved {moved}");
    let seg = meta.inode(log2.ino()).await.unwrap().seg.unwrap();
    assert!(seg.nodes(old).is_none(), "the old epoch is gone from metadata");
    let map1 = meta.file_map(f1).await.unwrap();
    assert!(map1.iter().all(|(_, e)| e.epoch == e4[0].epoch), "f1 now lives in the current epoch: {map1:?}");
    let mut got = Vec::new();
    for (_, e) in &map1 {
        got.extend(read_run(&meta, &data, &EpochCache::new(), *e).await.unwrap());
    }
    let mut want = a.clone();
    want.extend_from_slice(&more);
    assert_eq!(got, want, "f1 reads the same after the move");
    assert_eq!(read_run(&meta, &data, &EpochCache::new(), meta.file_map(f2).await.unwrap()[0].1).await.unwrap(), fresh);
    // Nothing left to clean; this pass also deletes the freed chunks.
    assert_eq!(log2.clean(4, 0.5, std::time::Duration::ZERO).await.unwrap(), (0, 0));
}

/// Give filesystem 0 key generation `gen`, wrapped by the KMS master key.
async fn fs_key_gen(meta: &MetaClient, kms: &owfs_crypt::kms::Kms, gen: u8) -> owfs_meta::tenancy::FsCrypt {
    use base64::Engine;
    use owfs_meta::tenancy::{FsCrypt, FsKey, FS_CRYPT_FMT};
    let w = kms.wrap(owfs_crypt::kms::fs_key_ino(0), &owfs_crypt::kms::new_fs_key()).await.unwrap();
    let key = FsKey { gen, provider: w.provider.clone(), kek: w.kek.clone(), wrapped: base64::engine::general_purpose::STANDARD.encode(&w.wrapped), retired: false };
    let cur = meta.filesystem(0).await.unwrap().fs.crypt;
    let expect_gens = cur.as_ref().map(|c| c.keys.iter().map(|k| k.gen).collect()).unwrap_or_default();
    let mut keys = cur.map(|c| c.keys).unwrap_or_default();
    keys.push(key);
    let crypt = FsCrypt { fmt: FS_CRYPT_FMT, keys, encrypt_new: true };
    meta.fs_set_keys(0, &owfs_meta::access::FsKeysReq { expect_gens, crypt: Some(crypt.clone()) }).await.unwrap();
    crypt
}

/// An encrypted file log (`LEVEL_FILE_CRYPT`): epochs name their key
/// generation; after the filesystem key is rotated, the writer's next
/// epoch adds a generation under the new key, and the cleaner moves live
/// data of an old-generation epoch into it (a rekey), still readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_log_rekeys_through_the_cleaner() {
    let c = cluster(7).await;
    let kek_dir = c._dir.path().join("kek");
    owfs_crypt::kms::FileKms::generate(&kek_dir).unwrap();
    // Read once per process; the other test here uses no keys.
    std::env::set_var("OWFS_KMS", format!("file:{}", kek_dir.display()));
    let kms = owfs_crypt::kms::Kms::parse(&format!("file:{}", kek_dir.display()), &|_| None).unwrap();
    let meta = MetaClient::new(&c.url).unwrap();
    let data = data_client(&meta.config().await.unwrap()).unwrap();
    let fc = fs_key_gen(&meta, &kms, 1).await;
    let template = owfs_client::crypt::derived_crypt(&meta, 0, &fc).await.unwrap();
    let f = meta.create(ROOT, "f", 0o644).await.unwrap().inode.unwrap().ino;

    let log = FileLog::open(meta.clone(), data.clone(), 0, "client-1", Some(template)).await.unwrap();
    let a = blocks(10, 7);
    let e1 = log.append(&[Run { ino: f, blk: 0, blocks: &a }]).await.unwrap();
    meta.file_write(&FileWriteReq { ino: f, log: log.ino(), exts: vec![(0, e1[0])], size: Some(a.len() as u64) }).await.unwrap();
    let li = meta.inode(log.ino()).await.unwrap();
    assert_eq!(li.seg.as_ref().unwrap().key_gen(e1[0].epoch), Some(1));
    assert_eq!(read_run(&meta, &data, &EpochCache::new(), e1[0]).await.unwrap(), a, "decrypted on read");

    // Rotate the filesystem key; the next writer (adopting the log) seals
    // the old epoch and opens one under a new derived generation.
    fs_key_gen(&meta, &kms, 2).await;
    log.close().await;
    let log = FileLog::open(meta.clone(), data.clone(), 0, "client-2", Some(owfs_client::crypt::derived_crypt(&meta, 0, &meta.filesystem(0).await.unwrap().fs.crypt.unwrap()).await.unwrap())).await.unwrap();
    let g = meta.create(ROOT, "g", 0o644).await.unwrap().inode.unwrap().ino;
    let b = blocks(2, 9);
    let e2 = log.append(&[Run { ino: g, blk: 0, blocks: &b }]).await.unwrap();
    meta.file_write(&FileWriteReq { ino: g, log: log.ino(), exts: vec![(0, e2[0])], size: Some(b.len() as u64) }).await.unwrap();
    let li = meta.inode(log.ino()).await.unwrap();
    let keys: Vec<_> = li.crypt.as_ref().unwrap().keys.iter().map(|k| (k.gen, k.kek.clone())).collect();
    assert_eq!(keys, vec![(1, "0/1".to_string()), (2, "0/2".to_string())]);
    assert_eq!(li.seg.as_ref().unwrap().key_gen(e2[0].epoch), Some(2));

    // Clean: f's blocks move out of the generation-1 epoch.
    let (freed, moved) = log.clean(4, 0.5, std::time::Duration::ZERO).await.unwrap();
    assert!(freed >= 1 && moved == 10, "freed {freed}, moved {moved}");
    let map = meta.file_map(f).await.unwrap();
    let li = meta.inode(log.ino()).await.unwrap();
    assert!(map.iter().all(|(_, e)| li.seg.as_ref().unwrap().key_gen(e.epoch) == Some(2)), "rekeyed: {map:?}");
    let mut got = Vec::new();
    for (_, e) in &map {
        got.extend(read_run(&meta, &data, &EpochCache::new(), *e).await.unwrap());
    }
    assert_eq!(got, a, "f reads the same after the rekey");
}
