//! Chunk storage engine that owns a raw block device. No filesystem.
//!
//! Two on-device formats, chosen by the superblock's version:
//!
//! - **v3** (`v3.rs`, new devices): chunks are variable-length extents in
//!   4 KiB blocks with a CRC per block, indexed by an append-only log.
//!   Supports reading part of a chunk (`get_range`).
//! - **v2** (`v2.rs`): fixed-size slots with one CRC per chunk. Existing
//!   devices keep working; migrate by taking the node out, reformatting, and
//!   adding it back (the manager moves the data).
//!
//! Both share the superblock prefix: magic "OWBDEV01" at 0, version u32 at 8,
//! block size u32 at 12, feature masks at 44..68, `created_by` at 68..100.

#[cfg(test)]
mod testdev;
mod v2;
mod v3;

use owfs_blockio::blockdev::{FileDevice, BLOCK};
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_core::format::{Features, Support};
use owfs_core::{ChunkId, StripeId};
use serde::Serialize;
use std::io;
use std::path::Path;
use thiserror::Error;

/// What this binary can open (v2 and v3 devices).
pub const SUPPORT: Support = Support { what: "chunk store", oldest: 2, current: 3, known: Features::NONE };

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("chunk not found")]
    NotFound,
    #[error("chunk corrupt: {0}")]
    Corrupt(&'static str),
    #[error("chunk of {len} bytes exceeds the maximum chunk size {max}")]
    TooLarge { len: usize, max: usize },
    #[error("device full")]
    NoSpace,
    #[error("bad device: {0}")]
    BadDevice(String),
    #[error("device is read-only: it uses on-disk features this owfs doesn't know (ro_compat {0:#x})")]
    ReadOnly(u64),
    #[error("range {first}+{count} blocks is outside the chunk")]
    BadRange { first: u32, count: u32 },
    #[error("io: {0}")]
    Io(#[from] io::Error),
}

/// Chaos failpoints on every chunk I/O (owfs-fault; no-ops unless its
/// `enabled` feature is on): `chunk.io.delay` (a slow drive; configure it
/// with `Action::Delay`) and `chunk.io.error` (EIO).
async fn io_fault() -> Result<(), StoreError> {
    let _ = owfs_fault::point_async("chunk.io.delay").await;
    owfs_fault::point_async("chunk.io.error").await.map_err(|_| StoreError::Io(io::Error::from_raw_os_error(libc::EIO)))
}

/// On-disk format of an opened device, as reported by `/format` and `--inspect`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FormatInfo {
    pub version: u32,
    pub compat: u64,
    pub ro_compat: u64,
    pub incompat: u64,
    /// owfs release that formatted the device ("" before this was recorded).
    pub created_by: String,
    /// Opened read-only because of unknown `ro_compat` features.
    pub read_only: bool,
}

/// (inode, stripe, version, shard index), ordered for range scans.
type Key = (u64, u64, u64, u8);

fn key(id: &ChunkId) -> Key {
    (id.stripe.inode, id.stripe.stripe, id.version, id.index)
}

fn chunk_id(k: &Key) -> ChunkId {
    ChunkId { stripe: StripeId { inode: k.0, stripe: k.1 }, version: k.2, index: k.3 }
}

/// Part of a chunk: whole 4 KiB blocks (the last may be short if the chunk
/// ends there), and the CRC32C of each block as stored, so the caller can
/// check the data end to end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Range {
    pub data: Vec<u8>,
    pub crcs: Vec<u32>,
}

/// CRC32C of each 4 KiB block of `data` (a short last block as is).
pub fn block_crcs(data: &[u8]) -> Vec<u32> {
    data.chunks(BLOCK).map(crc32c::crc32c).collect()
}

/// Thread-safe handle to a formatted device. Cheap to clone.
#[derive(Clone)]
pub struct ChunkStore(Kind, std::sync::Arc<Counters>);

/// What this drive's store has seen go wrong (for drive health, D1).
#[derive(Default)]
struct Counters {
    /// Reads that failed a checksum (header or block).
    checksum_mismatches: std::sync::atomic::AtomicU64,
    /// Corrupt chunks scrub found and dropped.
    scrub_dropped: std::sync::atomic::AtomicU64,
}

/// Latency of one kind of device op: cumulative log2-us buckets (see
/// `owfs_blockio::ioq::LatencyHist`) and their p50/p99 so far.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OpLatency {
    pub count: u64,
    pub sum_us: u64,
    /// Upper bounds (us) of the buckets holding the 50th / 99th percentile.
    pub p50_us: Option<u64>,
    pub p99_us: Option<u64>,
    /// Bucket i counts ops under 2^i us (the last: everything above).
    pub buckets: Vec<u64>,
}

impl OpLatency {
    fn of(h: &owfs_blockio::ioq::LatencyHist) -> Self {
        use owfs_blockio::ioq::LatencyHist;
        let (b, sum_us) = h.snapshot();
        Self { count: b.iter().sum(), sum_us, p50_us: LatencyHist::quantile_us(&b, 0.5), p99_us: LatencyHist::quantile_us(&b, 0.99), buckets: b.to_vec() }
    }
}

/// A drive's health as the store sees it: device latency per op kind,
/// failed I/Os, checksum mismatches. Counters are cumulative since the
/// chunk server started; diff two snapshots for a window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DeviceStats {
    pub read: OpLatency,
    pub write: OpLatency,
    pub flush: OpLatency,
    pub read_errors: u64,
    pub write_errors: u64,
    pub flush_errors: u64,
    pub checksum_mismatches: u64,
    pub scrub_dropped: u64,
}

/// Device I/O over a sliding window, in the shape the drive health policy
/// reads (`owfs_core::drive::IoStats`): the store's counters are cumulative,
/// so this keeps a snapshot every `window / 6` and diffs the newest reading
/// against the oldest one that still covers the window. Feed it to
/// `DriveState::set_io_source`.
pub struct IoWindow {
    store: ChunkStore,
    window: std::time::Duration,
    snaps: std::sync::Mutex<std::collections::VecDeque<(std::time::Instant, DeviceStats)>>,
}

impl IoWindow {
    pub fn new(store: ChunkStore, window: std::time::Duration) -> Self {
        Self { store, window, snaps: Default::default() }
    }

    pub fn sample(&self) -> owfs_core::drive::IoStats {
        self.sample_at(std::time::Instant::now(), self.store.health())
    }

    fn sample_at(&self, t: std::time::Instant, now: DeviceStats) -> owfs_core::drive::IoStats {
        let mut snaps = self.snaps.lock().unwrap();
        if snaps.back().is_none_or(|(at, _)| t.duration_since(*at) >= self.window / 6) {
            snaps.push_back((t, now.clone()));
        }
        // Drop snapshots once the next one alone covers the window.
        while snaps.len() > 1 && t.duration_since(snaps[1].0) >= self.window {
            snaps.pop_front();
        }
        let (since, base) = snaps.front().expect("pushed above");
        let window_secs = t.duration_since(*since).as_secs().min(u32::MAX as u64) as u32;
        let delta = |a: &OpLatency, b: &OpLatency| {
            let mut d = [0u64; owfs_blockio::ioq::LAT_BUCKETS];
            for (i, x) in d.iter_mut().enumerate() {
                *x = a.buckets.get(i).copied().unwrap_or(0).saturating_sub(b.buckets.get(i).copied().unwrap_or(0));
            }
            let q = |q| owfs_blockio::ioq::LatencyHist::quantile_us(&d, q).map_or(0, |v| v.min(u32::MAX as u64) as u32);
            (d.iter().sum::<u64>(), q(0.5), q(0.99))
        };
        let (read_ops, read_p50_us, read_p99_us) = delta(&now.read, &base.read);
        let (write_ops, write_p50_us, write_p99_us) = delta(&now.write, &base.write);
        owfs_core::drive::IoStats {
            io_errors: now.read_errors + now.write_errors + now.flush_errors,
            checksum_errors: now.checksum_mismatches,
            window_secs,
            read_ops,
            read_p50_us,
            read_p99_us,
            write_ops,
            write_p50_us,
            write_p99_us,
        }
    }
}

#[derive(Clone)]
enum Kind {
    V2(v2::SlotStore),
    V3(v3::ExtentStore),
}

macro_rules! each {
    ($self:ident, $s:ident => $e:expr) => {
        match &$self.0 {
            Kind::V2($s) => $e,
            Kind::V3($s) => $e,
        }
    };
}

impl ChunkStore {
    /// Write a fresh (v3) owfs layout to the device. Destroys whatever was
    /// there. `max_chunk`: largest chunk accepted, a multiple of 4 KiB.
    pub async fn format(io: IoEngine, max_chunk: usize) -> Result<Self, StoreError> {
        Ok(Self(Kind::V3(v3::ExtentStore::format(io, max_chunk).await?), Default::default()))
    }

    /// Format with the older fixed-slot layout (tests, compatibility).
    pub async fn format_v2(io: IoEngine, slot_size: usize) -> Result<Self, StoreError> {
        Ok(Self(Kind::V2(v2::SlotStore::format(io, slot_size).await?), Default::default()))
    }

    /// Open a formatted device of either version (this is also crash recovery).
    pub async fn open(io: IoEngine) -> Result<Self, StoreError> {
        let sb = io.read(0, BLOCK).await?;
        if &sb[0..8] != b"OWBDEV01" {
            return Err(StoreError::BadDevice("no owfs superblock (format the device first)".into()));
        }
        match u32::from_le_bytes(sb[8..12].try_into().unwrap()) {
            2 => Ok(Self(Kind::V2(v2::SlotStore::open(io).await?), Default::default())),
            3 => Ok(Self(Kind::V3(v3::ExtentStore::open(io).await?), Default::default())),
            v => {
                let e = SUPPORT.check(v, Features::decode(&sb[44..68])).err();
                Err(StoreError::BadDevice(e.map_or_else(|| format!("unsupported on-disk version {v}"), |e| e.to_string())))
            }
        }
    }

    /// Dev convenience: create an image file, format it (v3), open it.
    pub async fn create_image(path: impl AsRef<Path>, size: u64, max_chunk: usize) -> Result<Self, StoreError> {
        let io = IoEngine::start(FileDevice::create_image(path, size)?, IoOptions::default())?;
        Self::format(io, max_chunk).await
    }

    /// Largest chunk this device accepts.
    pub fn max_chunk(&self) -> usize {
        each!(self, s => s.slot_size())
    }

    pub fn io(&self) -> &IoEngine {
        each!(self, s => s.io())
    }

    pub fn format_info(&self) -> &FormatInfo {
        each!(self, s => s.format_info())
    }

    /// (bytes used, bytes total) for chunk data.
    pub fn usage(&self) -> (u64, u64) {
        match &self.0 {
            Kind::V2(s) => {
                let (used, total) = s.usage();
                let slot = s.slot_size() as u64;
                (used as u64 * slot, total as u64 * slot)
            }
            Kind::V3(s) => s.usage(),
        }
    }

    /// Number of chunks stored.
    pub fn chunks(&self) -> usize {
        match &self.0 {
            Kind::V2(s) => s.usage().0,
            Kind::V3(s) => s.chunks(),
        }
    }

    /// Durably store a chunk, replacing any previous copy.
    pub async fn put(&self, id: &ChunkId, payload: &[u8]) -> Result<(), StoreError> {
        io_fault().await?;
        if owfs_fault::hit("chunk.write.lost") {
            return Ok(()); // a drive acknowledging a write it never made
        }
        each!(self, s => s.put(id, payload).await)
    }

    /// Read a whole chunk, verifying its checksums.
    pub async fn get(&self, id: &ChunkId) -> Result<Vec<u8>, StoreError> {
        io_fault().await?;
        let id = &self.lie(id).unwrap_or(*id);
        self.counted(each!(self, s => s.get(id).await))
    }

    /// Chaos (owfs-fault, compiled out unless its `enabled` feature is on):
    /// the chunk a lying drive serves instead of `id`, data and stored CRCs
    /// alike. `chunk.read.stale`: an older version of the same shard, if
    /// this node still holds one. `chunk.read.misdirect`: this node's chunk
    /// of a neighbouring stripe (the wrong LBA).
    fn lie(&self, id: &ChunkId) -> Option<ChunkId> {
        if !owfs_fault::ENABLED {
            return None;
        }
        if owfs_fault::hit("chunk.read.stale") {
            let held = self.list_stripe(&id.stripe).ok()?;
            let older = held.iter().filter(|&&(v, i)| i == id.index && v < id.version).map(|&(v, _)| v).max()?;
            return Some(ChunkId { version: older, ..*id });
        }
        if owfs_fault::hit("chunk.read.misdirect") {
            for n in [id.stripe.stripe.wrapping_add(1), id.stripe.stripe.wrapping_sub(1)] {
                let stripe = StripeId { stripe: n, ..id.stripe };
                if let Some(&(version, index)) = self.list_stripe(&stripe).ok()?.iter().max() {
                    return Some(ChunkId { stripe, version, index });
                }
            }
        }
        None
    }

    /// Count a checksum failure (drive health) and pass the result on.
    fn counted<T>(&self, r: Result<T, StoreError>) -> Result<T, StoreError> {
        if matches!(r, Err(StoreError::Corrupt(_))) {
            self.1.checksum_mismatches.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        r
    }

    /// Device latency, failed I/Os and checksum mismatches seen so far.
    pub fn health(&self) -> DeviceStats {
        use std::sync::atomic::Ordering::Relaxed;
        let st = self.io().stats();
        DeviceStats {
            read: OpLatency::of(&st.read_latency),
            write: OpLatency::of(&st.write_latency),
            flush: OpLatency::of(&st.flush_latency),
            read_errors: st.read_errors.load(Relaxed),
            write_errors: st.write_errors.load(Relaxed),
            flush_errors: st.flush_errors.load(Relaxed),
            checksum_mismatches: self.1.checksum_mismatches.load(Relaxed),
            scrub_dropped: self.1.scrub_dropped.load(Relaxed),
        }
    }

    /// Read `count` 4 KiB blocks of a chunk starting at block `first`,
    /// verifying just those blocks (v3; v2 reads and verifies the whole
    /// chunk, then slices).
    pub async fn get_range(&self, id: &ChunkId, first: u32, count: u32) -> Result<Range, StoreError> {
        io_fault().await?;
        let id = &self.lie(id).unwrap_or(*id);
        let r = self.get_range_inner(id, first, count).await;
        self.counted(r)
    }

    async fn get_range_inner(&self, id: &ChunkId, first: u32, count: u32) -> Result<Range, StoreError> {
        match &self.0 {
            Kind::V3(s) => s.get_range(id, first, count).await,
            Kind::V2(s) => {
                let data = s.get(id).await?;
                let start = first as usize * BLOCK;
                let end = (start + count as usize * BLOCK).min(data.len());
                if count == 0 || start >= data.len() {
                    return Err(StoreError::BadRange { first, count });
                }
                let data = data[start..end].to_vec();
                Ok(Range { crcs: block_crcs(&data), data })
            }
        }
    }

    /// `get_range` without copying the data out of the read buffer (v3;
    /// v2 copies as before). Returns the data and each block's CRC.
    pub async fn get_range_body(&self, id: &ChunkId, first: u32, count: u32) -> Result<(Box<dyn AsRef<[u8]> + Send + Sync>, Vec<u32>), StoreError> {
        io_fault().await?;
        let id = &self.lie(id).unwrap_or(*id);
        let r = match &self.0 {
            Kind::V3(s) => s.get_range_buf(id, first, count).await.map(|(d, c)| (Box::new(d) as Box<dyn AsRef<[u8]> + Send + Sync>, c)),
            Kind::V2(_) => self.get_range_inner(id, first, count).await.map(|r| (Box::new(r.data) as Box<dyn AsRef<[u8]> + Send + Sync>, r.crcs)),
        };
        self.counted(r)
    }

    pub async fn delete(&self, id: &ChunkId) -> Result<(), StoreError> {
        each!(self, s => s.delete(id).await)
    }

    /// (version, shard index) pairs held for one stripe.
    pub fn list_stripe(&self, stripe: &StripeId) -> Result<Vec<(u64, u8)>, StoreError> {
        each!(self, s => s.list_stripe(stripe))
    }

    /// Read back every chunk and verify it. Corrupt chunks are deleted (so
    /// they read as missing and repair rebuilds them) and returned.
    pub async fn verify_all(&self) -> Vec<ChunkId> {
        let bad = each!(self, s => s.verify_all().await);
        self.1.scrub_dropped.fetch_add(bad.len() as u64, std::sync::atomic::Ordering::Relaxed);
        bad
    }

    /// Every chunk on this device (for scrub / orphan collection).
    pub fn inventory(&self) -> Vec<ChunkId> {
        each!(self, s => s.inventory())
    }
}

#[cfg(test)]
mod health_tests {
    use super::*;

    /// Drive health counts device ops by kind and the checksum failures the
    /// store catches (a block rotted on the media).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn health_counts_ops_and_checksum_mismatches() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("dev.img");
        let id = ChunkId { stripe: StripeId { inode: 1, stripe: 2 }, version: 3, index: 0 };
        let data: Vec<u8> = (0..4 * BLOCK).map(|i| (i as u32).wrapping_mul(2654435761).to_le_bytes()[1]).collect();
        {
            let s = ChunkStore::create_image(&p, 4 << 20, 64 * 1024).await.unwrap();
            s.put(&id, &data).await.unwrap();
            assert_eq!(s.get(&id).await.unwrap(), data);
            let h = s.health();
            assert!(h.write.count >= 2 && h.flush.count >= 1 && h.read.count >= 1, "{h:?}");
            assert!(h.write.p50_us.is_some() && h.read.p99_us.is_some());
            assert_eq!((h.checksum_mismatches, h.read_errors), (0, 0));
        }
        // Rot one byte of block 2 on the media (store closed).
        let mut img = std::fs::read(&p).unwrap();
        let at = img.windows(64).position(|w| w == &data[2 * BLOCK..2 * BLOCK + 64]).expect("payload on disk");
        img[at + 10] ^= 0xff;
        std::fs::write(&p, &img).unwrap();
        let io = IoEngine::start(FileDevice::open(&p).unwrap(), IoOptions::default()).unwrap();
        let s = ChunkStore::open(io).await.unwrap();
        assert_eq!(s.get_range(&id, 0, 2).await.unwrap().data, &data[..2 * BLOCK]);
        assert!(matches!(s.get_range(&id, 2, 1).await, Err(StoreError::Corrupt(_))));
        assert!(matches!(s.get_range_body(&id, 1, 2).await, Err(StoreError::Corrupt(_))));
        assert!(matches!(s.get(&id).await, Err(StoreError::Corrupt(_))));
        assert_eq!(s.health().checksum_mismatches, 3);
        assert_eq!(s.verify_all().await, vec![id]);
        assert_eq!(s.health().scrub_dropped, 1);
    }

    #[tokio::test]
    async fn io_window_reports_only_the_last_window() {
        use std::time::{Duration, Instant};
        let dir = tempfile::tempdir().unwrap();
        let s = ChunkStore::create_image(dir.path().join("dev.img"), 4 << 20, 64 * 1024).await.unwrap();
        let w = IoWindow::new(s.clone(), Duration::from_secs(60));
        let id = |i| ChunkId { stripe: StripeId { inode: 1, stripe: i }, version: 1, index: 0 };
        for i in 0..4 {
            s.put(&id(i), &vec![i as u8; BLOCK]).await.unwrap();
        }
        let t0 = Instant::now();
        let first = w.sample_at(t0, s.health());
        assert_eq!((first.window_secs, first.read_ops, first.write_ops), (0, 0, 0), "nothing before the first sample");
        for i in 0..4 {
            s.get(&id(i)).await.unwrap();
        }
        let a = w.sample_at(t0 + Duration::from_secs(20), s.health());
        assert_eq!(a.window_secs, 20);
        assert!(a.read_ops >= 4 && a.read_p50_us > 0 && a.read_p99_us >= a.read_p50_us, "{a:?}");
        assert_eq!(a.write_ops, 0);
        // Long after, with no I/O: the old reads have left the window.
        let b = w.sample_at(t0 + Duration::from_secs(200), s.health());
        assert_eq!((b.read_ops, b.read_p99_us), (0, 0), "{b:?}");
        assert!(b.window_secs >= 60, "{b:?}");
        assert_eq!((b.io_errors, b.checksum_errors), (0, 0));
    }
}

#[cfg(test)]
mod bench {
    use super::*;
    use std::time::Instant;

    /// Put throughput, v2 vs v3, sequential and concurrent. Ignored by
    /// default: `OWFS_BENCH_DIR=~/fake-nvme cargo test --release -p
    /// owfs-chunkserver store_put_throughput -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore]
    async fn store_put_throughput() {
        let dir = std::env::var("OWFS_BENCH_DIR").unwrap_or_else(|_| std::env::temp_dir().display().to_string());
        let path = std::path::Path::new(&dir).join("owfs-store-bench.img");
        for v3 in [false, true] {
            for (conc, size) in [(1usize, 4096usize), (32, 4096), (32, 65536)] {
                let _ = std::fs::remove_file(&path);
                let io = IoEngine::start(FileDevice::create_image(&path, 1 << 30).unwrap(), IoOptions::default()).unwrap();
                let s = if v3 { ChunkStore::format(io, 65536).await.unwrap() } else { ChunkStore::format_v2(io, 65536).await.unwrap() };
                let n = 2000usize;
                let t = Instant::now();
                let mut set = tokio::task::JoinSet::new();
                for w in 0..conc {
                    let s = s.clone();
                    set.spawn(async move {
                        let data = vec![w as u8; size];
                        for i in (w..n).step_by(conc) {
                            let id = ChunkId { stripe: StripeId { inode: 1, stripe: i as u64 }, version: 1, index: 0 };
                            s.put(&id, &data).await.unwrap();
                        }
                    });
                }
                while set.join_next().await.is_some() {}
                let secs = t.elapsed().as_secs_f64();
                eprintln!("{} conc {conc:>2} size {size:>5}: {:>8.0} puts/s", if v3 { "v3" } else { "v2" }, n as f64 / secs);
            }
        }
        let _ = std::fs::remove_file(&path);
    }
}
