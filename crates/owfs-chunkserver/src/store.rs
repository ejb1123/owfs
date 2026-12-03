//! Chunk storage engine that owns a raw block device. No filesystem.
//!
//! # On-device layout
//!
//! ```text
//! [ superblock: 1 block ][ slot table: slot_count x 64 B, block-padded ][ slots: slot_count x slot_size ]
//! ```
//!
//! Every chunk lives in one fixed-size slot. The slot table entry for slot `i`
//! says which chunk (if any) is in slot `i`:
//!
//! ```text
//! 0..4   magic "OWSE" (all-zero entry = free slot)
//! 4..8   payload length
//! 8..16  inode       16..24 stripe      24..32 generation
//! 32..36 crc32c(payload)                36     shard index
//! 40..48 stripe version (copy-on-write: each rewrite is a new version)
//! 60..64 crc32c(entry[0..60])
//! ```
//!
//! # Crash consistency without a journal
//!
//! put(chunk):
//!   1. take a free slot S and a fresh generation G (monotonic)
//!   2. write payload into S and entry {chunk, G, crc} at S, concurrently
//!   3. one flush                                      <- commit point (acked)
//!   4. zero the entry of the chunk's previous slot (if any), free it
//!
//! One flush per put, shared with concurrent puts by group commit. A crash
//! before step 3 completes can leave an entry whose payload never reached the
//! media; that put was never acknowledged, and the entry's data checksum
//! exposes it: reads report it corrupt (erasure coding treats it as a lost
//! shard) and scrub removes it. owfs never rewrites a chunk id in normal
//! operation (every stripe write is a new version), but if one is rewritten
//! and recovery finds two entries for it, it keeps the newest one whose data
//! verifies, so a torn rewrite can't shadow the good older copy.
//!
//! Entries are 64 B with their own checksum. We always write whole 4 KiB table
//! blocks, but NVMe guarantees at least 512 B (one sector) atomicity on power
//! loss, and neighbours in the block are rewritten with unchanged bytes, so a
//! torn block write can't damage a neighbour.

use owfs_blockio::blockdev::{round_up, AlignedBuf, FileDevice, BLOCK};
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_core::format::{self, Access, Features, Support};
use owfs_core::{ChunkId, StripeId};
use serde::Serialize;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};
#[cfg(test)]
use std::sync::atomic::Ordering;
use thiserror::Error;

const SB_MAGIC: &[u8; 8] = b"OWBDEV01";
/// Major on-disk version. v2: chunk ids carry a stripe version.
const SB_VERSION: u32 = 2;
/// What this binary can open. New on-disk features add a bit to the
/// weakest safe mask here (see `owfs_core::format`) instead of bumping
/// `SB_VERSION`.
pub const SUPPORT: Support = Support { what: "chunk store", oldest: 2, current: SB_VERSION, known: Features::NONE };
/// Features this binary sets when formatting.
const FORMAT_FEATURES: Features = Features::NONE;
const ENTRY: usize = 64;
const ENTRY_MAGIC: &[u8; 4] = b"OWSE";
const ZERO_ENTRY: [u8; ENTRY] = [0; ENTRY];

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("chunk not found")]
    NotFound,
    #[error("chunk corrupt: {0}")]
    Corrupt(&'static str),
    #[error("chunk of {len} bytes exceeds slot size {max}")]
    TooLarge { len: usize, max: usize },
    #[error("device full: no free slots")]
    NoSpace,
    #[error("bad device: {0}")]
    BadDevice(String),
    #[error("device is read-only: it uses on-disk features this owfs doesn't know (ro_compat {0:#x})")]
    ReadOnly(u64),
    #[error("io: {0}")]
    Io(#[from] io::Error),
}

type Key = (u64, u64, u64, u8); // (inode, stripe, version, shard index), ordered for range scans

fn key(id: &ChunkId) -> Key {
    (id.stripe.inode, id.stripe.stripe, id.version, id.index)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Loc {
    slot: u32,
    gen: u64,
    len: u32,
    crc: u32,
}

#[derive(Debug, Clone, Copy)]
struct Geometry {
    slot_size: u64,
    slot_count: u32,
    table_off: u64,
    data_off: u64,
}

impl Geometry {
    fn compute(dev_len: u64, slot_size: u64) -> Option<Self> {
        let bs = BLOCK as u64;
        if dev_len <= bs {
            return None;
        }
        let mut n = ((dev_len - bs) / (slot_size + ENTRY as u64)).min(u32::MAX as u64);
        while n > 0 {
            let table = round_up((n as usize) * ENTRY, BLOCK) as u64;
            if bs + table + n * slot_size <= dev_len {
                return Some(Self { slot_size, slot_count: n as u32, table_off: bs, data_off: bs + table });
            }
            n -= 1;
        }
        None
    }

    fn table_bytes(&self) -> usize {
        (self.data_off - self.table_off) as usize
    }

    fn slot_off(&self, slot: u32) -> u64 {
        self.data_off + slot as u64 * self.slot_size
    }

    fn encode_superblock(&self) -> AlignedBuf {
        let mut b = AlignedBuf::zeroed(BLOCK);
        b[0..8].copy_from_slice(SB_MAGIC);
        b[8..12].copy_from_slice(&SB_VERSION.to_le_bytes());
        b[12..16].copy_from_slice(&(BLOCK as u32).to_le_bytes());
        b[16..24].copy_from_slice(&self.slot_size.to_le_bytes());
        b[24..28].copy_from_slice(&self.slot_count.to_le_bytes());
        b[28..36].copy_from_slice(&self.table_off.to_le_bytes());
        b[36..44].copy_from_slice(&self.data_off.to_le_bytes());
        FORMAT_FEATURES.encode(&mut b[44..68]);
        format::put_str(&mut b[68..100], format::BUILD);
        let crc = crc32c::crc32c(&b[..BLOCK - 4]);
        b[BLOCK - 4..].copy_from_slice(&crc.to_le_bytes());
        b
    }

    fn decode_superblock(b: &[u8], dev_len: u64) -> Result<(Self, FormatInfo), StoreError> {
        let bad = |m: &str| StoreError::BadDevice(m.to_string());
        if &b[0..8] != SB_MAGIC {
            return Err(bad("no owfs superblock (format the device first)"));
        }
        let crc = u32::from_le_bytes(b[BLOCK - 4..].try_into().unwrap());
        if crc32c::crc32c(&b[..BLOCK - 4]) != crc {
            return Err(bad("superblock checksum mismatch"));
        }
        let u32_at = |o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
        let u64_at = |o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
        let version = u32_at(8);
        let features = Features::decode(&b[44..68]);
        let access = SUPPORT.check(version, features).map_err(|e| bad(&e.to_string()))?;
        if u32_at(12) as usize != BLOCK {
            return Err(bad("block size mismatch"));
        }
        let g = Self { slot_size: u64_at(16), slot_count: u32_at(24), table_off: u64_at(28), data_off: u64_at(36) };
        if g.slot_off(g.slot_count) > dev_len {
            return Err(bad("device smaller than superblock claims"));
        }
        let info = FormatInfo {
            version,
            compat: features.compat,
            ro_compat: features.ro_compat,
            incompat: features.incompat,
            created_by: format::get_str(&b[68..100]),
            read_only: matches!(access, Access::ReadOnly { .. }),
        };
        Ok((g, info))
    }
}

/// On-disk format of an opened device, as reported by `/health` and `--inspect`.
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

fn encode_entry(k: Key, loc: &Loc) -> [u8; ENTRY] {
    let mut e = [0u8; ENTRY];
    e[0..4].copy_from_slice(ENTRY_MAGIC);
    e[4..8].copy_from_slice(&loc.len.to_le_bytes());
    e[8..16].copy_from_slice(&k.0.to_le_bytes());
    e[16..24].copy_from_slice(&k.1.to_le_bytes());
    e[24..32].copy_from_slice(&loc.gen.to_le_bytes());
    e[32..36].copy_from_slice(&loc.crc.to_le_bytes());
    e[36] = k.3;
    e[40..48].copy_from_slice(&k.2.to_le_bytes());
    let c = crc32c::crc32c(&e[..60]);
    e[60..64].copy_from_slice(&c.to_le_bytes());
    e
}

enum Entry {
    Free,
    Used(Key, Loc),
    Bad,
}

fn decode_entry(e: &[u8], slot: u32, slot_size: u64) -> Entry {
    if e.iter().all(|&b| b == 0) {
        return Entry::Free;
    }
    if &e[0..4] != ENTRY_MAGIC
        || crc32c::crc32c(&e[..60]) != u32::from_le_bytes(e[60..64].try_into().unwrap())
    {
        return Entry::Bad;
    }
    let u32_at = |o: usize| u32::from_le_bytes(e[o..o + 4].try_into().unwrap());
    let u64_at = |o: usize| u64::from_le_bytes(e[o..o + 8].try_into().unwrap());
    let loc = Loc { slot, gen: u64_at(24), len: u32_at(4), crc: u32_at(32) };
    if loc.len as u64 > slot_size {
        return Entry::Bad;
    }
    Entry::Used((u64_at(8), u64_at(16), u64_at(40), e[36]), loc)
}

struct State {
    map: BTreeMap<Key, Loc>,
    free: Vec<u32>,
    next_gen: u64,
}

struct Inner {
    io: IoEngine,
    geo: Geometry,
    info: FormatInfo,
    state: Mutex<State>,
    /// In-memory mirror of the on-device slot table.
    table: Mutex<Vec<u8>>,
    /// Striped per-table-block locks, held across that block's device write
    /// so a stale copy of a block never overwrites a newer one, while puts to
    /// different blocks proceed in parallel.
    block_locks: Vec<tokio::sync::Mutex<()>>,
}

const BLOCK_LOCKS: usize = 1024;

/// Thread-safe handle to a formatted device. Cheap to clone.
#[derive(Clone)]
pub struct ChunkStore {
    inner: Arc<Inner>,
}

impl ChunkStore {
    /// Write a fresh owfs layout to the device. Destroys whatever was there.
    pub async fn format(io: IoEngine, slot_size: usize) -> Result<Self, StoreError> {
        if slot_size == 0 || slot_size % BLOCK != 0 {
            return Err(StoreError::BadDevice(format!("slot size must be a multiple of {BLOCK}")));
        }
        let geo = Geometry::compute(io.len(), slot_size as u64)
            .ok_or_else(|| StoreError::BadDevice("device too small for even one slot".into()))?;

        // Zero the slot table (all slots free), then commit the superblock last
        // so a crash mid-format leaves an unformatted device, not a broken one.
        const CHUNK: usize = 1 << 20;
        let mut off = 0;
        while off < geo.table_bytes() {
            let n = (geo.table_bytes() - off).min(CHUNK);
            io.write(geo.table_off + off as u64, AlignedBuf::zeroed(n)).await?;
            off += n;
        }
        io.flush().await?;
        io.write(0, geo.encode_superblock()).await?;
        io.flush().await?;
        Self::open(io).await
    }

    /// Open a formatted device and rebuild the in-memory index from its slot
    /// table (this is also crash recovery).
    pub async fn open(io: IoEngine) -> Result<Self, StoreError> {
        let sb = io.read(0, BLOCK).await?;
        let (geo, info) = Geometry::decode_superblock(&sb, io.len())?;
        if info.read_only {
            tracing::warn!(ro_compat = info.ro_compat, "unknown read-only-compatible features: serving reads only");
        }

        let mut table = vec![0u8; geo.table_bytes()];
        const CHUNK: usize = 1 << 20;
        let mut off = 0;
        while off < table.len() {
            let n = (table.len() - off).min(CHUNK);
            let buf = io.read(geo.table_off + off as u64, n).await?;
            table[off..off + n].copy_from_slice(&buf[..n]);
            off += n;
        }

        let mut map: BTreeMap<Key, Loc> = BTreeMap::new();
        let mut contested: BTreeMap<Key, Vec<Loc>> = BTreeMap::new();
        let mut free = Vec::new();
        let mut max_gen = 0;
        let (mut superseded, mut bad) = (0usize, 0usize);
        for slot in 0..geo.slot_count {
            let at = slot as usize * ENTRY;
            match decode_entry(&table[at..at + ENTRY], slot, geo.slot_size) {
                Entry::Free => free.push(slot),
                Entry::Bad => {
                    // A damaged entry loses that one chunk; EC parity on
                    // other nodes covers it and rebuild will restore it.
                    bad += 1;
                    table[at..at + ENTRY].fill(0);
                    free.push(slot);
                }
                Entry::Used(k, loc) => {
                    max_gen = max_gen.max(loc.gen);
                    if let Some(prev) = map.insert(k, loc) {
                        contested.entry(k).or_insert_with(|| vec![prev]).push(loc);
                    }
                }
            }
        }
        // Several entries for one chunk (crash during a rewrite): keep the
        // newest whose payload verifies; free the rest.
        for (k, mut locs) in contested {
            locs.sort_by_key(|l| std::cmp::Reverse(l.gen));
            let mut winner = None;
            for l in &locs {
                let data = io.read(geo.slot_off(l.slot), l.len as usize).await?;
                if crc32c::crc32c(&data[..l.len as usize]) == l.crc {
                    winner = Some(*l);
                    break;
                }
            }
            let winner = winner.unwrap_or(locs[0]); // none verify: reads will report corrupt
            map.insert(k, winner);
            for l in locs.iter().filter(|l| l.slot != winner.slot) {
                superseded += 1;
                let a = l.slot as usize * ENTRY;
                table[a..a + ENTRY].fill(0);
                free.push(l.slot);
            }
        }
        if superseded + bad > 0 {
            tracing::warn!(superseded, bad, "recovered slot table");
        }
        free.reverse(); // pop() hands out low slot numbers first
        tracing::info!(
            slots = geo.slot_count,
            used = map.len(),
            slot_size = geo.slot_size,
            io = io.backend(),
            "chunk store opened"
        );

        Ok(Self {
            inner: Arc::new(Inner {
                io,
                geo,
                info,
                state: Mutex::new(State { map, free, next_gen: max_gen + 1 }),
                table: Mutex::new(table),
                block_locks: (0..BLOCK_LOCKS).map(|_| tokio::sync::Mutex::new(())).collect(),
            }),
        })
    }

    /// Dev convenience: create an image file, format it, open it.
    pub async fn create_image(path: impl AsRef<Path>, size: u64, slot_size: usize) -> Result<Self, StoreError> {
        let io = IoEngine::start(FileDevice::create_image(path, size)?, IoOptions::default())?;
        Self::format(io, slot_size).await
    }

    pub fn format_info(&self) -> &FormatInfo {
        &self.inner.info
    }

    fn writable(&self) -> Result<(), StoreError> {
        match self.inner.info.read_only {
            true => Err(StoreError::ReadOnly(self.inner.info.ro_compat & !SUPPORT.known.ro_compat)),
            false => Ok(()),
        }
    }

    pub fn slot_size(&self) -> usize {
        self.inner.geo.slot_size as usize
    }

    pub fn io(&self) -> &IoEngine {
        &self.inner.io
    }

    /// (used slots, total slots)
    pub fn usage(&self) -> (usize, usize) {
        let st = self.inner.state.lock().unwrap();
        (st.map.len(), self.inner.geo.slot_count as usize)
    }

    async fn write_entry(&self, slot: u32, entry: &[u8; ENTRY]) -> io::Result<()> {
        let at = slot as usize * ENTRY;
        let blk = at / BLOCK * BLOCK;
        let _block = self.inner.block_locks[(blk / BLOCK) % BLOCK_LOCKS].lock().await;
        let buf = {
            let mut table = self.inner.table.lock().unwrap();
            table[at..at + ENTRY].copy_from_slice(entry);
            let mut buf = AlignedBuf::zeroed(BLOCK);
            buf.copy_from_slice(&table[blk..blk + BLOCK]);
            buf
        };
        self.inner.io.write(self.inner.geo.table_off + blk as u64, buf).await
    }

    fn release(&self, slot: u32) {
        self.inner.state.lock().unwrap().free.push(slot);
    }

    /// Durably store a chunk, replacing any previous version.
    pub async fn put(&self, id: &ChunkId, payload: &[u8]) -> Result<(), StoreError> {
        self.put_inner(id, payload, true).await
    }

    async fn put_inner(&self, id: &ChunkId, payload: &[u8], free_old: bool) -> Result<(), StoreError> {
        self.writable()?;
        let max = self.slot_size();
        if payload.len() > max {
            return Err(StoreError::TooLarge { len: payload.len(), max });
        }
        let (slot, gen) = {
            let mut st = self.inner.state.lock().unwrap();
            let slot = st.free.pop().ok_or(StoreError::NoSpace)?;
            let gen = st.next_gen;
            st.next_gen += 1;
            (slot, gen)
        };
        let loc = Loc { slot, gen, len: payload.len() as u32, crc: crc32c::crc32c(payload) };
        let k = key(id);

        let commit = async {
            let mut buf = AlignedBuf::zeroed(payload.len());
            buf[..payload.len()].copy_from_slice(payload);
            let entry = encode_entry(k, &loc);
            let (data, ent) = tokio::join!(self.inner.io.write(self.inner.geo.slot_off(slot), buf), self.write_entry(slot, &entry));
            data?;
            ent?;
            self.inner.io.flush().await // the one commit point (shared with concurrent puts)
        };
        if let Err(e) = commit.await {
            self.release(slot);
            return Err(e.into());
        }

        // Publish. A racing put on the same chunk may already have committed a
        // newer generation; in that case ours is the stale one.
        let stale = {
            let mut st = self.inner.state.lock().unwrap();
            match st.map.get(&k) {
                Some(cur) if cur.gen > gen => Some(slot),
                _ => st.map.insert(k, loc).map(|old| old.slot),
            }
        };
        if let (Some(old), true) = (stale, free_old) {
            // No flush needed: if this zeroing is lost in a crash, recovery
            // drops the old entry anyway because its generation is lower.
            self.write_entry(old, &ZERO_ENTRY).await?;
            self.release(old);
        }
        Ok(())
    }

    /// Read a chunk and verify its checksum.
    pub async fn get(&self, id: &ChunkId) -> Result<Vec<u8>, StoreError> {
        let k = key(id);
        let lookup = || self.inner.state.lock().unwrap().map.get(&k).copied();
        loop {
            let loc = lookup().ok_or(StoreError::NotFound)?;
            let buf = self.inner.io.read(self.inner.geo.slot_off(loc.slot), loc.len as usize).await?;
            let data = &buf[..loc.len as usize];
            if crc32c::crc32c(data) == loc.crc {
                return Ok(data.to_vec());
            }
            // An overwrite may have freed and reused the slot while we were
            // reading it. Only call it corruption if the mapping didn't move.
            if lookup() == Some(loc) {
                return Err(StoreError::Corrupt("checksum mismatch"));
            }
        }
    }

    pub async fn delete(&self, id: &ChunkId) -> Result<(), StoreError> {
        self.writable()?;
        let loc = self.inner.state.lock().unwrap().map.remove(&key(id)).ok_or(StoreError::NotFound)?;
        self.write_entry(loc.slot, &ZERO_ENTRY).await?;
        self.inner.io.flush().await?; // a delete must not resurrect after a crash
        self.release(loc.slot);
        Ok(())
    }

    /// (version, shard index) pairs held for one stripe.
    pub fn list_stripe(&self, stripe: &StripeId) -> Result<Vec<(u64, u8)>, StoreError> {
        let st = self.inner.state.lock().unwrap();
        let lo = (stripe.inode, stripe.stripe, 0, 0);
        let hi = (stripe.inode, stripe.stripe, u64::MAX, u8::MAX);
        Ok(st.map.range(lo..=hi).map(|(k, _)| (k.2, k.3)).collect())
    }

    /// Read back every chunk and verify its checksum. Corrupt chunks are
    /// deleted (so they read as missing and repair rebuilds them from
    /// parity) and returned.
    pub async fn verify_all(&self) -> Vec<ChunkId> {
        let mut bad = Vec::new();
        for id in self.inventory() {
            if let Err(StoreError::Corrupt(why)) = self.get(&id).await {
                tracing::warn!(?id, why, "scrub: corrupt chunk removed");
                let _ = self.delete(&id).await;
                bad.push(id);
            }
        }
        bad
    }

    /// Every chunk on this device (for scrub / orphan collection).
    pub fn inventory(&self) -> Vec<ChunkId> {
        let st = self.inner.state.lock().unwrap();
        st.map
            .keys()
            .map(|&(inode, stripe, version, index)| ChunkId { stripe: StripeId { inode, stripe }, version, index })
            .collect()
    }

    #[cfg(test)]
    fn device_offset(&self, id: &ChunkId) -> u64 {
        let loc = self.inner.state.lock().unwrap().map[&key(id)];
        self.inner.geo.slot_off(loc.slot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use owfs_blockio::ioq::{Backend, PollMode};
    use std::path::PathBuf;

    const SLOT: usize = 8192;

    fn id(inode: u64, stripe: u64, index: u8) -> ChunkId {
        ChunkId { stripe: StripeId { inode, stripe }, version: 1, index }
    }

    fn backends() -> Vec<Backend> {
        let mut v = vec![Backend::Threads];
        if cfg!(target_os = "linux") {
            v.push(Backend::IoUring);
        }
        v
    }

    fn engine(p: &PathBuf, b: Backend) -> IoEngine {
        IoEngine::start(FileDevice::open(p).unwrap(), IoOptions { backend: b, poll: PollMode::Adaptive }).unwrap()
    }

    async fn fresh(dir: &tempfile::TempDir, size: u64, b: Backend) -> (ChunkStore, PathBuf) {
        let p = dir.path().join("dev.img");
        drop(FileDevice::create_image(&p, size).unwrap());
        (ChunkStore::format(engine(&p, b), SLOT).await.unwrap(), p)
    }

    async fn reopen(p: &PathBuf, b: Backend) -> ChunkStore {
        ChunkStore::open(engine(p, b)).await.unwrap()
    }

    /// Rewrite the superblock with `edit` applied (re-checksummed), as an
    /// older or newer owfs would have left it.
    async fn patch_superblock(p: &PathBuf, edit: impl FnOnce(&mut [u8])) {
        let io = engine(p, Backend::Threads);
        let mut sb = io.read(0, BLOCK).await.unwrap();
        edit(&mut sb[..]);
        let c = crc32c::crc32c(&sb[..BLOCK - 4]);
        sb[BLOCK - 4..].copy_from_slice(&c.to_le_bytes());
        io.write(0, sb).await.unwrap();
        io.flush().await.unwrap();
    }

    #[tokio::test]
    async fn format_versions_and_features() {
        let dir = tempfile::tempdir().unwrap();
        let (s, p) = fresh(&dir, 1 << 20, Backend::Threads).await;
        let c = id(1, 1, 0);
        s.put(&c, b"kept").await.unwrap();
        assert_eq!(s.format_info().version, SB_VERSION);
        assert_eq!(s.format_info().created_by, format::BUILD);
        drop(s);

        // A device formatted before feature masks existed (zeros) still opens.
        patch_superblock(&p, |b| b[44..100].fill(0)).await;
        let s = reopen(&p, Backend::Threads).await;
        assert!(!s.format_info().read_only);
        assert_eq!(s.format_info().created_by, "");
        drop(s);

        // Unknown read-only-compatible feature: reads work, writes refused.
        patch_superblock(&p, |b| b[52..60].copy_from_slice(&(1u64 << 40).to_le_bytes())).await;
        let s = reopen(&p, Backend::Threads).await;
        assert!(s.format_info().read_only);
        assert_eq!(s.get(&c).await.unwrap(), b"kept");
        assert!(matches!(s.put(&id(1, 2, 0), b"x").await, Err(StoreError::ReadOnly(b)) if b == 1 << 40));
        assert!(matches!(s.delete(&c).await, Err(StoreError::ReadOnly(_))));
        drop(s);

        // Unknown incompatible feature: refuse to open at all.
        patch_superblock(&p, |b| {
            b[52..60].fill(0);
            b[60..68].copy_from_slice(&(1u64 << 3).to_le_bytes());
        })
        .await;
        let e = ChunkStore::open(engine(&p, Backend::Threads)).await.err().expect("must refuse");
        assert!(e.to_string().contains("features this owfs doesn't know"), "{e}");

        // Newer major version: refuse, saying so.
        patch_superblock(&p, |b| {
            b[60..68].fill(0);
            b[8..12].copy_from_slice(&(SB_VERSION + 1).to_le_bytes());
        })
        .await;
        let e = ChunkStore::open(engine(&p, Backend::Threads)).await.err().expect("must refuse");
        assert!(e.to_string().contains("newer than this owfs supports"), "{e}");

        // Unknown compat feature: harmless.
        patch_superblock(&p, |b| {
            b[8..12].copy_from_slice(&SB_VERSION.to_le_bytes());
            b[44..52].copy_from_slice(&u64::MAX.to_le_bytes());
        })
        .await;
        let s = reopen(&p, Backend::Threads).await;
        assert!(!s.format_info().read_only);
        s.put(&id(1, 2, 0), b"ok").await.unwrap();
    }

    #[tokio::test]
    async fn put_get_delete() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, _) = fresh(&dir, 1 << 20, b).await;
            let c = id(7, 3, 2);
            s.put(&c, b"hello chunk").await.unwrap();
            assert_eq!(s.get(&c).await.unwrap(), b"hello chunk");
            s.put(&c, b"overwritten").await.unwrap();
            assert_eq!(s.get(&c).await.unwrap(), b"overwritten");
            assert_eq!(s.usage().0, 1, "overwrite must free the old slot");
            s.delete(&c).await.unwrap();
            assert!(matches!(s.get(&c).await, Err(StoreError::NotFound)));
        }
    }

    #[tokio::test]
    async fn state_survives_reopen() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, p) = fresh(&dir, 1 << 20, b).await;
            s.put(&id(1, 0, 0), b"a-v1").await.unwrap();
            s.put(&id(2, 0, 0), b"b").await.unwrap();
            s.put(&id(1, 0, 0), b"a-v2").await.unwrap();
            s.delete(&id(2, 0, 0)).await.unwrap();
            s.put(&id(3, 9, 4), &[7u8; SLOT]).await.unwrap(); // exactly one full slot
            drop(s);

            let s = reopen(&p, b).await;
            assert_eq!(s.get(&id(1, 0, 0)).await.unwrap(), b"a-v2");
            assert!(matches!(s.get(&id(2, 0, 0)).await, Err(StoreError::NotFound)));
            assert_eq!(s.get(&id(3, 9, 4)).await.unwrap(), vec![7u8; SLOT]);
            assert_eq!(s.usage().0, 2);
        }
    }

    #[tokio::test]
    async fn crash_between_commit_and_free_keeps_newest() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, p) = fresh(&dir, 1 << 20, b).await;
            let c = id(5, 5, 5);
            s.put(&c, b"old").await.unwrap();
            s.put_inner(&c, b"new", false).await.unwrap(); // "crash" before freeing old slot
            drop(s);

            let s = reopen(&p, b).await;
            assert_eq!(s.get(&c).await.unwrap(), b"new");
            assert_eq!(s.usage().0, 1, "superseded slot must be reclaimed");
            // Generations keep increasing after recovery: a later write wins.
            s.put(&c, b"newer").await.unwrap();
            drop(s);
            assert_eq!(reopen(&p, b).await.get(&c).await.unwrap(), b"newer");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_puts_share_flushes() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, p) = fresh(&dir, 4 << 20, b).await;
            let mut set = tokio::task::JoinSet::new();
            for i in 0..128u64 {
                let s = s.clone();
                set.spawn(async move { s.put(&id(i, 0, 0), &i.to_le_bytes()).await.unwrap() });
            }
            while let Some(r) = set.join_next().await {
                r.unwrap();
            }
            let st = s.io().stats();
            let (req, dev) = (st.flush_requests.load(Ordering::Relaxed), st.device_flushes.load(Ordering::Relaxed));
            assert!(dev < req, "{b:?}: {dev} device flushes for {req} flush requests");
            drop(s);
            let s = reopen(&p, b).await;
            for i in 0..128u64 {
                assert_eq!(s.get(&id(i, 0, 0)).await.unwrap(), i.to_le_bytes());
            }
        }
    }

    #[tokio::test]
    async fn recovery_prefers_the_newest_copy_that_verifies() {
        // A rewrite whose payload never hit the media (crash before the
        // flush) must not shadow the good older copy.
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, p) = fresh(&dir, 1 << 20, b).await;
            let c = id(4, 4, 4);
            s.put(&c, b"good old data").await.unwrap();
            s.put_inner(&c, b"torn new data", false).await.unwrap(); // both entries on disk
            let off = s.device_offset(&c) as usize;
            drop(s);
            let mut raw = std::fs::read(&p).unwrap();
            raw[off] ^= 0xFF; // the newer payload is garbage
            std::fs::write(&p, raw).unwrap();

            let s = reopen(&p, b).await;
            assert_eq!(s.get(&c).await.unwrap(), b"good old data");
            assert_eq!(s.usage().0, 1);
        }
    }

    #[tokio::test]
    async fn detects_bit_rot() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, p) = fresh(&dir, 1 << 20, b).await;
            let c = id(1, 1, 0);
            s.put(&c, &[0xAB; 4096]).await.unwrap();

            // Flip one bit on the "drive" behind the store's back.
            let off = s.device_offset(&c) + 100;
            let mut raw = std::fs::read(&p).unwrap();
            raw[off as usize] ^= 0x01;
            std::fs::write(&p, raw).unwrap();

            assert!(matches!(s.get(&c).await, Err(StoreError::Corrupt("checksum mismatch"))));
            assert_eq!(s.verify_all().await, vec![c], "scrub finds and removes it");
            assert!(matches!(s.get(&c).await, Err(StoreError::NotFound)));
        }
    }

    #[tokio::test]
    async fn full_device_and_limits() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, _) = fresh(&dir, 64 * 1024, b).await; // room for only a few slots
            let total = s.usage().1;
            assert!(total >= 2);
            for i in 0..total {
                s.put(&id(1, i as u64, 0), b"x").await.unwrap();
            }
            assert!(matches!(s.put(&id(2, 0, 0), b"x").await, Err(StoreError::NoSpace)));
            s.delete(&id(1, 0, 0)).await.unwrap();
            s.put(&id(2, 0, 0), b"x").await.unwrap();
            assert!(matches!(s.put(&id(9, 9, 9), &[0; SLOT + 1]).await, Err(StoreError::TooLarge { .. })));
        }
    }

    #[tokio::test]
    async fn refuses_unformatted_device() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("blank");
        drop(FileDevice::create_image(&p, 1 << 20).unwrap());
        assert!(matches!(ChunkStore::open(engine(&p, Backend::Threads)).await, Err(StoreError::BadDevice(_))));
    }

    #[tokio::test]
    async fn lists_stripe_members() {
        let dir = tempfile::tempdir().unwrap();
        let (s, _) = fresh(&dir, 1 << 20, Backend::Threads).await;
        for i in [4u8, 0, 2] {
            s.put(&id(9, 5, i), b"x").await.unwrap();
        }
        s.put(&id(9, 6, 1), b"other stripe").await.unwrap();
        assert_eq!(s.list_stripe(&StripeId { inode: 9, stripe: 5 }).unwrap(), vec![(1, 0), (1, 2), (1, 4)]);
        assert_eq!(s.inventory().len(), 4);
    }

    /// Runs against a real block device when OWFS_TEST_DEVICE is set, e.g.
    /// `OWFS_TEST_DEVICE=/dev/vdb cargo test real_block_device`.
    /// DESTROYS THE DEVICE'S CONTENTS.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn real_block_device() {
        let Ok(path) = std::env::var("OWFS_TEST_DEVICE") else {
            eprintln!("skipping: OWFS_TEST_DEVICE not set");
            return;
        };
        let p = PathBuf::from(path);
        for b in backends() {
            let s = ChunkStore::format(engine(&p, b), 64 * 1024).await.unwrap();
            let mut set = tokio::task::JoinSet::new();
            for i in 0..256u64 {
                let s = s.clone();
                set.spawn(async move {
                    let data: Vec<u8> = (0..40_000u32).map(|j| (j as u64 ^ i) as u8).collect();
                    s.put(&id(i, i, 1), &data).await.unwrap();
                });
            }
            while let Some(r) = set.join_next().await {
                r.unwrap();
            }
            let backend = s.io().backend();
            drop(s);
            let s = reopen(&p, b).await;
            for i in 0..256u64 {
                let want: Vec<u8> = (0..40_000u32).map(|j| (j as u64 ^ i) as u8).collect();
                assert_eq!(s.get(&id(i, i, 1)).await.unwrap(), want);
            }
            eprintln!("real device OK via {backend}");
        }
    }
}
