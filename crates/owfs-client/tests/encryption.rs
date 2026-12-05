//! Encrypted stripe volumes end to end (in-process cluster, file KEK):
//! data and write-ahead-log records reach the chunk servers only as
//! ciphertext, read back through every path (whole stripe, range reads,
//! log overlay, snapshot), and survive a key rotation.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_meta::fs::{FsError, Layout, ROOT};
use owfs_meta::MetaService;
use std::sync::{Arc, OnceLock};

const CS: usize = 16 * 1024;
const STRIPE: usize = 4 * CS;

/// One file KEK directory for the whole test binary (OWFS_KMS is read once).
fn kms_dir() -> &'static std::path::Path {
    static D: OnceLock<tempfile::TempDir> = OnceLock::new();
    D.get_or_init(|| {
        let d = tempfile::tempdir().unwrap();
        owfs_crypt::kms::FileKms::generate(d.path()).unwrap();
        std::env::set_var("OWFS_KMS", format!("file:{}", d.path().display()));
        d
    })
    .path()
}

struct Cluster {
    _dir: tempfile::TempDir,
    meta_url: String,
    /// Chunk server tasks, by node id (abort one to take its node down).
    servers: Vec<tokio::task::JoinHandle<()>>,
}

impl Cluster {
    async fn start() -> Self {
        kms_dir();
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

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    async fn cache(&self, ino: u64) -> StripeCache {
        let meta = self.meta();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        StripeCache::open(meta, dc, ino, true, 4).await.unwrap()
    }

    /// A new, empty, encrypted file.
    async fn encrypted_file(&self, name: &str) -> u64 {
        let meta = self.meta();
        let ino = meta.create(ROOT, name, 0o644).await.unwrap().inode.unwrap().ino;
        let crypt = owfs_client::crypt::new_crypt_with(owfs_client::crypt::kms().unwrap(), ino).await.unwrap();
        let m = meta.set_volume_keys(ino, vec![], crypt).await.unwrap();
        assert_eq!(m.inode.unwrap().crypt.unwrap().gens(), vec![1]);
        ino
    }
}

/// Recognizable plaintext: a marker every 64 bytes.
fn marked(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| if i % 64 < 8 { b"SECRET!!"[i % 8] } else { (i as u8).wrapping_mul(31).wrapping_add(seed) }).collect()
}

fn has_marker(b: &[u8]) -> bool {
    b.windows(8).any(|w| w == b"SECRET!!")
}

/// Every shard of every stripe of `ino`, raw from the chunk servers.
async fn raw_shards(c: &Cluster, ino: u64) -> Vec<Vec<u8>> {
    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let mut out = Vec::new();
    for (stripe, loc) in meta.stripes(ino).await.unwrap() {
        for (i, &node) in loc.nodes.iter().enumerate() {
            let id = owfs_core::ChunkId { stripe: owfs_core::StripeId { inode: loc.ino, stripe }, version: loc.version, index: i as u8 };
            out.push(dc.get_raw(node, &id).await.expect("shard present"));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_is_ciphertext_on_chunk_servers_and_reads_back() {
    let c = Cluster::start().await;
    let ino = c.encrypted_file("vol").await;
    let size = 8 * STRIPE;
    let image = marked(size, 1);
    let mut w = c.cache(ino).await;
    w.write(0, &image).await.unwrap();
    w.destage().await.unwrap();
    w.flush().await.unwrap();

    let shards = raw_shards(&c, ino).await;
    assert_eq!(shards.len(), 8 * 6);
    assert!(!shards.iter().any(|s| has_marker(s)), "plaintext reached a chunk server");
    // Versions carry the key generation.
    for (_, loc) in c.meta().stripes(ino).await.unwrap() {
        assert_eq!(loc.version as u8, 1);
    }

    // A fresh reader: whole stripes and small (range-read) pieces.
    let r = c.cache(ino).await;
    assert_eq!(r.read(0, size as u64).await.unwrap(), image);
    for (off, len) in [(5u64, 100u64), (4090, 20), (CS as u64 * 3 + 7, 9000), (size as u64 - 4096, 4096)] {
        assert_eq!(r.read(off, len).await.unwrap(), &image[off as usize..(off + len) as usize], "piece {off}+{len}");
    }
}

/// Small reads that hit a lost data shard rebuild just their rows from the
/// other shards' ciphertext, then decrypt them like stored blocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn degraded_small_reads_decrypt_rebuilt_rows() {
    let mut c = Cluster::start().await;
    let ino = c.encrypted_file("deg").await;
    let image = marked(2 * STRIPE, 5);
    let mut w = c.cache(ino).await;
    w.write(0, &image).await.unwrap();
    w.destage().await.unwrap();
    w.flush().await.unwrap();
    drop(w);
    let (_, loc) = c.meta().stripes(ino).await.unwrap().remove(0);
    let s = &mut c.servers[loc.nodes[1] as usize]; // data shard 1 of stripe 0
    s.abort();
    let _ = s.await;

    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let r = StripeCache::open(meta, dc.clone(), ino, true, 4).await.unwrap();
    // Inside shard 1, across its start, and across its end into shard 2.
    for (off, len) in [(CS as u64 + 4096 + 5, 100u64), (CS as u64 - 10, 20), (2 * CS as u64 - 5000, 9000)] {
        let before = dc.shard_bytes_read();
        assert_eq!(r.read(off, len).await.unwrap(), &image[off as usize..(off + len) as usize], "piece {off}+{len}");
        // Rows only (at most 2 blocks from each of 5 shards, plus a
        // direct block from the neighbour), not the whole stripe (4 × 16 KiB).
        let moved = dc.shard_bytes_read() - before;
        assert!(moved <= 5 * 2 * 4096 + 4096, "piece {off}+{len} moved {moved} bytes");
    }
}

/// A stripe written while a node was down has no node for that shard
/// (`NO_NODE`): a small read inside it rebuilds just its rows (plain file).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn degraded_small_reads_of_a_shard_with_no_node() {
    let mut c = Cluster::start().await;
    let ino = c.meta().create(ROOT, "nonode", 0o644).await.unwrap().inode.unwrap().ino;
    // 6 nodes for 4+2: with one down, every stripe leaves one position empty.
    let s = &mut c.servers[5];
    s.abort();
    let _ = s.await;
    let image = marked(8 * STRIPE, 6);
    // A writer that commits with one shard pending repair (k + 1 acks).
    let meta = c.meta();
    let relaxed = data_client(&meta.config().await.unwrap()).unwrap().with_quorum(owfs_client::WriteQuorum::DataPlus(1)).unwrap();
    let mut w = StripeCache::open(meta, relaxed, ino, true, 4).await.unwrap();
    w.write(0, &image).await.unwrap();
    w.destage().await.unwrap();
    w.flush().await.unwrap();
    drop(w);
    // A stripe whose empty position is a data shard.
    let (stripe, i) = c
        .meta()
        .stripes(ino)
        .await
        .unwrap()
        .into_iter()
        .find_map(|(s, l)| l.nodes.iter().position(|&n| n == owfs_meta::fs::NO_NODE).filter(|&i| i < 4).map(|i| (s, i)))
        .expect("a stripe missing a data shard");

    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let r = StripeCache::open(meta, dc.clone(), ino, true, 4).await.unwrap();
    let off = stripe as usize * STRIPE + i * CS + 4096;
    let before = dc.shard_bytes_read();
    assert_eq!(r.read(off as u64, 4096).await.unwrap(), &image[off..off + 4096]);
    let moved = dc.shard_bytes_read() - before;
    assert!(moved <= 5 * 4096, "moved {moved} bytes (one block from each survivor at most)");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn write_ahead_log_is_sealed_and_replays() {
    let c = Cluster::start().await;
    let ino = c.encrypted_file("wal").await;
    let mut w = c.cache(ino).await;
    w.enable_wal();
    let base = marked(2 * STRIPE, 2);
    w.write(0, &base).await.unwrap();
    w.destage().await.unwrap();
    w.flush().await.unwrap();
    // A small synced write goes to the log only.
    let small = b"SECRET!!-small-synced-write".to_vec();
    w.write(1000, &small).await.unwrap();
    w.flush().await.unwrap();
    let wal = c.meta().inode(ino).await.unwrap().wal.expect("log in use");
    let dc = data_client(&c.meta().config().await.unwrap()).unwrap();
    let mut seen = 0;
    for (replica, &node) in wal.nodes.iter().enumerate() {
        let id = owfs_core::ChunkId { stripe: owfs_core::StripeId { inode: ino, stripe: 1 << 63 | wal.epoch }, version: wal.applied + 1, index: replica as u8 };
        if let Some(rec) = dc.get_raw(node, &id).await {
            assert_eq!(&rec[..4], b"OWWL");
            assert_eq!(u16::from_le_bytes([rec[6], rec[7]]) & 1, 1, "encrypted flag");
            assert!(!has_marker(&rec), "log record holds plaintext");
            seen += 1;
        }
    }
    assert!(seen >= 2);
    // The writer "crashes" (dropped without write-back); a reader overlays
    // the log, and the next writer replays it.
    std::mem::forget(w);
    let mut expect = base.clone();
    expect[1000..1000 + small.len()].copy_from_slice(&small);
    let r = c.cache(ino).await;
    assert_eq!(r.read(0, expect.len() as u64).await.unwrap(), expect);
    let mut w2 = c.cache(ino).await;
    w2.enable_wal();
    w2.reload(true).await.unwrap();
    assert_eq!(w2.read(0, expect.len() as u64).await.unwrap(), expect);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rekey_new_generation_and_kek_rotation() {
    let c = Cluster::start().await;
    let ino = c.encrypted_file("rk").await;
    let a = marked(2 * STRIPE, 3);
    let mut w = c.cache(ino).await;
    w.write(0, &a).await.unwrap();
    w.destage().await.unwrap();
    w.flush().await.unwrap();
    drop(w);

    let meta = c.meta();
    let kms = owfs_client::crypt::kms().unwrap();
    let cur = meta.inode(ino).await.unwrap().crypt.unwrap();
    // Volume key rotation: generation 2 for new data.
    let next = owfs_client::crypt::add_generation_with(kms, ino, &cur).await.unwrap();
    meta.set_volume_keys(ino, cur.gens(), next.clone()).await.unwrap();
    // A stale conditional update is refused.
    assert!(matches!(meta.set_volume_keys(ino, cur.gens(), next.clone()).await, Err(owfs_client::ClientError::Fs(FsError::Stale))));
    // Dropping generation 1 while stripes use it is refused.
    let mut only2 = next.clone();
    only2.keys.retain(|k| k.gen == 2);
    assert!(matches!(meta.set_volume_keys(ino, next.gens(), only2).await, Err(owfs_client::ClientError::Fs(FsError::Busy))));

    let mut w = c.cache(ino).await;
    let b = marked(STRIPE, 4);
    w.write(STRIPE as u64, &b).await.unwrap(); // rewrite stripe 1 only
    w.destage().await.unwrap();
    w.flush().await.unwrap();
    let gens: Vec<u8> = meta.stripes(ino).await.unwrap().into_iter().map(|(_, l)| l.version as u8).collect();
    assert_eq!(gens, vec![1, 2], "old stripe keeps gen 1, rewritten one uses gen 2");

    // KEK rotation: new master key, rewrap; data untouched and readable.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    owfs_crypt::kms::FileKms::generate(kms_dir()).unwrap();
    let cur = meta.inode(ino).await.unwrap().crypt.unwrap();
    let rewrapped = owfs_client::crypt::rewrap_with(kms, ino, &cur).await.unwrap();
    assert_ne!(rewrapped.keys[0].kek, cur.keys[0].kek);
    meta.set_volume_keys(ino, cur.gens(), rewrapped).await.unwrap();
    let mut expect = a.clone();
    expect[STRIPE..2 * STRIPE].copy_from_slice(&b);
    assert_eq!(c.cache(ino).await.read(0, expect.len() as u64).await.unwrap(), expect);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plaintext_files_cant_be_switched_to_encrypted() {
    let c = Cluster::start().await;
    let meta = c.meta();
    let ino = meta.create(ROOT, "plain", 0o644).await.unwrap().inode.unwrap().ino;
    let mut w = c.cache(ino).await;
    w.write(0, &marked(STRIPE, 5)).await.unwrap();
    w.destage().await.unwrap();
    w.flush().await.unwrap();
    let crypt = owfs_client::crypt::new_crypt_with(owfs_client::crypt::kms().unwrap(), ino).await.unwrap();
    assert!(matches!(meta.set_volume_keys(ino, vec![], crypt).await, Err(owfs_client::ClientError::Fs(FsError::Invalid))));
}

/// Every shard of every segment of `ino`'s live epochs, raw from the chunk
/// servers (segments numbered from 1 until shard 0 is missing).
async fn raw_segment_shards(c: &Cluster, ino: u64) -> Vec<Vec<u8>> {
    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let mut out = Vec::new();
    for (epoch, nodes) in meta.inode(ino).await.unwrap().seg.unwrap().epochs {
        for seg in 1.. {
            let id = |i: usize| owfs_core::ChunkId {
                stripe: owfs_core::StripeId { inode: ino, stripe: owfs_meta::fs::SEG_STRIPE | epoch },
                version: seg,
                index: i as u8,
            };
            let Some(first) = dc.get_raw(nodes[0], &id(0)).await else { break };
            out.push(first);
            for (i, &n) in nodes.iter().enumerate().skip(1) {
                out.extend(dc.get_raw(n, &id(i)).await);
            }
        }
    }
    out
}

/// Integrity tags of encrypted segment volumes: stored masked (no CRC of a
/// plaintext block appears in the plaintext summaries; a plaintext volume
/// is the control), checked by reads and `verify`, and they still catch a
/// shard holding wrong bytes (valid chunk CRCs): reads rebuild, decrypt
/// and return the right data; the writer's verify repairs it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segment_integrity_tags_are_masked_and_checked() {
    use owfs_client::seglog::SegVolume;
    use owfs_meta::fs::{Compress, Reduce};
    let c = Cluster::start().await;
    let meta = c.meta();
    let dc = data_client(&meta.config().await.unwrap()).unwrap();
    let open = |ino: u64, writer: bool| {
        let meta = c.meta();
        async move {
            let dc = data_client(&meta.config().await.unwrap()).unwrap();
            let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
            if writer {
                v.reload(true).await.unwrap();
            }
            v
        }
    };
    const BLK: usize = 4096;
    const BLOCKS: usize = 256;
    // Every 4 KiB block different: a marker, the block's number, filler.
    let image: Vec<u8> = (0..BLOCKS * BLK)
        .map(|i| match i % 64 {
            0..8 => b"SECRET!!"[i % 8],
            8..16 => ((i / BLK) as u64).to_le_bytes()[i % 8],
            _ => (i as u8).wrapping_mul(31),
        })
        .collect();
    let crcs: std::collections::HashSet<[u8; 4]> = image.chunks(BLK).map(|b| crc32c::crc32c(b).to_le_bytes()).collect();
    assert_eq!(crcs.len(), BLOCKS);
    let chunk = |ino: u64, epoch: u64, seg: u64, i: usize| owfs_core::ChunkId {
        stripe: owfs_core::StripeId { inode: ino, stripe: owfs_meta::fs::SEG_STRIPE | epoch },
        version: seg,
        index: i as u8,
    };
    // Plaintext CRCs of our blocks found in the summary slots (the first
    // block of each data shard of every segment).
    let crcs_in_summaries = |ino: u64| {
        let (meta, dc, crcs) = (c.meta(), dc.clone(), &crcs);
        async move {
            let mut found = 0;
            for (epoch, nodes) in meta.inode(ino).await.unwrap().seg.unwrap().epochs {
                for seg in 1.. {
                    let Some(first) = dc.get_raw(nodes[0], &chunk(ino, epoch, seg, 0)).await else { break };
                    let mut area = vec![first];
                    for (i, &n) in nodes.iter().enumerate().take(4).skip(1) {
                        area.extend(dc.get_raw(n, &chunk(ino, epoch, seg, i)).await);
                    }
                    found += area.iter().map(|b| b[..b.len().min(BLK)].windows(4).filter(|w| crcs.contains(*w)).count()).sum::<usize>();
                }
            }
            found
        }
    };
    let lz4 = Reduce { compress: Compress::Lz4, ..Default::default() };
    for (name, encrypt, reduce) in [("tags-clear", false, Reduce::default()), ("tags-enc", true, Reduce::default()), ("tags-enc-lz4", true, lz4)] {
        let ino = meta.create(ROOT, name, 0o600).await.unwrap().inode.unwrap().ino;
        meta.seg_init(ino).await.unwrap();
        if encrypt {
            let crypt = owfs_client::crypt::new_crypt_with(owfs_client::crypt::kms().unwrap(), ino).await.unwrap();
            meta.set_volume_keys(ino, vec![], crypt).await.unwrap();
        }
        meta.setattr(owfs_meta::SetAttrReq { ino, size: Some((BLOCKS * BLK) as u64), ..Default::default() }).await.unwrap();
        if !reduce.is_off() {
            meta.seg_set_reduce(ino, reduce).await.unwrap();
        }
        let w = open(ino, true).await;
        w.write(0, &image).await.unwrap();
        w.flush().await.unwrap();

        let found = crcs_in_summaries(ino).await;
        if encrypt {
            // Masked: at most a chance 4-byte match or two.
            assert!(found <= 2, "{name}: {found} plaintext block CRCs in the summaries");
        } else {
            assert!(found >= BLOCKS, "{name} (control): plain tags are visible, found {found}");
        }

        let r = open(ino, false).await;
        assert_eq!(r.read(0, image.len() as u64).await.unwrap(), image, "{name}");
        let rep = r.verify(0, BLOCKS as u64, false).await.unwrap();
        assert_eq!((rep.checked, rep.untagged, rep.bad.len()), (BLOCKS as u64, 0, 0), "{name}: every block tagged and matching");
        // Corruption on the uncompressed one (a compressed unit with wrong
        // bytes mostly fails to decompress before any tag is looked at,
        // and lz4 here fits a segment's data into a slot or two).
        if !encrypt || !reduce.is_off() {
            continue;
        }

        // Shard 1 of segment 1 replaced by another shard's bytes (as a
        // misdirected write would leave it; the chunk server's CRCs are valid).
        let (epoch, nodes) = meta.inode(ino).await.unwrap().seg.unwrap().epochs[0].clone();
        let o = dc.get_raw(nodes[1], &chunk(ino, epoch, 1, 1)).await.unwrap();
        let mut b = dc.get_raw(nodes[4], &chunk(ino, epoch, 1, 4)).await.unwrap();
        b.resize(o.len(), 0x5a);
        assert!(dc.put_shard(nodes[1], &chunk(ino, epoch, 1, 1), b).await);

        let r = open(ino, false).await;
        assert_eq!(r.read(0, image.len() as u64).await.unwrap(), image, "{name}: rebuilt around the bad shard");
        let (bad, fixed) = r.integrity_counts();
        assert!(bad > 0 && bad == fixed, "{name}: bad {bad} fixed {fixed}");
        let rep = w.verify(0, BLOCKS as u64, true).await.unwrap();
        assert!(!rep.bad.is_empty() && rep.repaired == rep.bad.len() as u64, "{name}: verify finds and repairs: {:?}", (rep.bad.len(), rep.repaired));
        let rep = open(ino, false).await.verify(0, BLOCKS as u64, false).await.unwrap();
        assert_eq!((rep.checked, rep.bad.len()), (BLOCKS as u64, 0), "{name}: repaired in place");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segment_volumes_are_ciphertext_replay_and_rekey() {
    use owfs_client::seglog::SegVolume;
    use owfs_meta::fs::{Compress, Reduce};
    let c = Cluster::start().await;
    let meta = c.meta();
    let open = |ino: u64, writer: bool| {
        let meta = c.meta();
        async move {
            let dc = data_client(&meta.config().await.unwrap()).unwrap();
            let mut v = SegVolume::open(meta, dc, ino).await.unwrap();
            if writer {
                v.reload(true).await.unwrap();
            }
            v
        }
    };
    let compress = Reduce { compress: Compress::Lz4, ..Default::default() };
    for (name, reduce) in [("seg-plain", Reduce::default()), ("seg-lz4", compress)] {
        let size = 4u64 << 20;
        let ino = meta.create(ROOT, name, 0o600).await.unwrap().inode.unwrap().ino;
        meta.seg_init(ino).await.unwrap();
        let crypt = owfs_client::crypt::new_crypt_with(owfs_client::crypt::kms().unwrap(), ino).await.unwrap();
        meta.set_volume_keys(ino, vec![], crypt).await.unwrap();
        meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(size), ..Default::default() }).await.unwrap();
        if !reduce.is_off() {
            meta.seg_set_reduce(ino, reduce).await.unwrap();
        }

        let mut image = marked(size as usize, 7);
        let w = open(ino, true).await;
        w.write(0, &image).await.unwrap();
        let small = b"SECRET!!-overwrite".to_vec();
        w.write(123_456, &small).await.unwrap();
        image[123_456..123_456 + small.len()].copy_from_slice(&small);
        w.flush().await.unwrap();

        let seg = meta.inode(ino).await.unwrap().seg.unwrap();
        assert!(!seg.epochs.is_empty() && seg.epochs.iter().all(|(e, _)| seg.key_gen(*e) == Some(1)), "{name}: epochs name gen 1");
        let shards = raw_segment_shards(&c, ino).await;
        assert!(!shards.is_empty());
        assert!(!shards.iter().any(|s| has_marker(s)), "{name}: plaintext reached a chunk server");

        // A fresh reader replays the log and decrypts: whole and pieces.
        let r = open(ino, false).await;
        assert_eq!(r.read(0, size).await.unwrap(), image, "{name}: whole volume");
        for (off, len) in [(5u64, 100u64), (4090, 20), (123_450, 40), (size - 4096, 4096)] {
            assert_eq!(r.read(off, len).await.unwrap(), &image[off as usize..(off + len) as usize], "{name}: piece {off}+{len}");
        }
        drop(r);

        // Rekey: generation 2 for new epochs; gen 1 stays while epochs use it.
        let cur = meta.inode(ino).await.unwrap().crypt.unwrap();
        let next = owfs_client::crypt::rotate(&meta, ino, &cur, false).await.unwrap();
        meta.set_volume_keys(ino, cur.gens(), next.clone()).await.unwrap();
        let mut only2 = next.clone();
        only2.keys.retain(|k| k.gen == 2);
        assert!(matches!(meta.set_volume_keys(ino, next.gens(), only2).await, Err(owfs_client::ClientError::Fs(FsError::Busy))));
        drop(w);
        let w = open(ino, true).await; // a new writer session picks up gen 2
        let more = marked(1 << 20, 9);
        w.write(2 << 20, &more).await.unwrap();
        image[2 << 20..(2 << 20) + more.len()].copy_from_slice(&more);
        w.flush().await.unwrap();
        let seg = meta.inode(ino).await.unwrap().seg.unwrap();
        assert!(seg.epochs.iter().any(|(e, _)| seg.key_gen(*e) == Some(2)), "{name}: a new epoch uses gen 2");
        assert!(!raw_segment_shards(&c, ino).await.iter().any(|s| has_marker(s)));
        assert_eq!(open(ino, false).await.read(0, size).await.unwrap(), image, "{name}: mixed generations read back");
    }

    // A plaintext segment volume that holds data can't be switched.
    let ino = meta.create(ROOT, "seg-clear", 0o600).await.unwrap().inode.unwrap().ino;
    meta.seg_init(ino).await.unwrap();
    meta.setattr(owfs_meta::SetAttrReq { ino, size: Some(1 << 20), ..Default::default() }).await.unwrap();
    let w = open(ino, true).await;
    w.write(0, &marked(1 << 20, 1)).await.unwrap();
    w.flush().await.unwrap();
    let crypt = owfs_client::crypt::new_crypt_with(owfs_client::crypt::kms().unwrap(), ino).await.unwrap();
    assert!(matches!(meta.set_volume_keys(ino, vec![], crypt).await, Err(owfs_client::ClientError::Fs(FsError::Invalid))));
}
