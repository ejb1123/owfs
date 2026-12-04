//! Chunk store **v3**: variable-length chunks in 4 KiB blocks, a CRC per
//! block, an append-only index log. See docs/design-4k-placement.md (P1).
//!
//! # On-device layout
//!
//! ```text
//! block 0      superblock: magic "OWBDEV01" | version 3 | block size | max chunk u64 @16 |
//!              index region length u64 @24 | data offset u64 @32 | features @44 |
//!              created_by @68 | data end u64 @100 | crc @4092
//! block 1, 2   hard state A/B: "OWXH" | counter u64 | active region u8 @12 | region gen u64 @16 | crc @60
//! region 0     index log \  one is active; compaction writes the live index into
//! region 1     index log /  the other and flips the hard state (one atomic slot write)
//! data         chunk extents, allocated in 4 KiB blocks
//! ```
//!
//! **Chunk extent:** one header block, then the payload padded to whole blocks.
//!
//! ```text
//! header  "OWCH" | version u16 | inode @8 | stripe @16 | stripe version @24 | shard index @32 |
//!         payload length u32 @36 | blocks u32 @40 | CRC32C per block @64.. | header crc @4092
//! ```
//!
//! Each block's CRC covers its payload bytes (a short last block as is), so a
//! range read verifies only the blocks it returns, and hands the CRCs to the
//! caller to check again end to end.
//!
//! **Index log record (64 B, own CRC):**
//!
//! ```text
//! "OWIR" | kind u8 (1 put, 2 delete) | shard index u8 | seq u64 @8 | inode @16 | stripe @24 |
//! stripe version @32 | extent start block u64 @40 | payload length u32 @48 |
//! header crc u32 @52 | chain u32 @56 (crc of the previous record) | record crc @60
//! ```
//!
//! # Crash consistency
//!
//! put: allocate a free extent, write it (header + data) and append the index
//! record concurrently, then one flush (shared with concurrent puts by group
//! commit): the commit point. A previous copy of the same chunk is freed
//! afterwards. delete: append a delete record, flush, then free the space.
//!
//! Records are appended into the log's current 4 KiB block, which is rewritten
//! as it fills. Unchanged records keep their bytes, and NVMe writes sectors
//! atomically, so a torn write can only damage records not yet acknowledged.
//! Replay stops at the first record that doesn't check out. Each record
//! carries the CRC of its predecessor (seeded per region use with the region
//! generation), so records left behind by a lost write or by an earlier use of
//! the region can never be accepted as successors.
//!
//! Replay applies records in order. A put supersedes earlier puts of the same
//! chunk and any earlier chunk whose extent it overlaps (space is reused only
//! after it was freed). If one chunk id has several surviving puts (a crash
//! during a rewrite), the newest whose data verifies wins.
//!
//! RAM: one map entry per chunk (~80 B) plus the free-extent map.

use super::{block_crcs, chunk_id, key, FormatInfo, Key, Range, StoreError, SUPPORT};
use owfs_blockio::blockdev::{round_up, AlignedBuf, AlignedSlice, BLOCK};
use owfs_blockio::ioq::IoEngine;
use owfs_core::format::{self, Access, Features};
use owfs_core::{ChunkId, StripeId};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

const SB_MAGIC: &[u8; 8] = b"OWBDEV01";
const VERSION: u32 = 3;
const FORMAT_FEATURES: Features = Features::NONE;
const HS_MAGIC: &[u8; 4] = b"OWXH";
const REC_MAGIC: &[u8; 4] = b"OWIR";
const HDR_MAGIC: &[u8; 4] = b"OWCH";
const REC: usize = 64;
const RECS_PER_BLOCK: u64 = (BLOCK / REC) as u64;
const PUT: u8 = 1;
const DEL: u8 = 2;
/// Index log region starts after the superblock and the two hard state slots.
const REGIONS: u64 = 3 * BLOCK as u64;
/// Block CRCs that fit in one header block.
pub const MAX_BLOCKS: usize = (BLOCK - 64 - 4) / 4;
/// Compact when the active region is this full...
const COMPACT_AT: f64 = 0.9;
/// ...and refuse new chunks if the live index wouldn't fit in this much of a region.
const INDEX_LIMIT: f64 = 0.75;

fn crc(b: &[u8]) -> u32 {
    crc32c::crc32c(b)
}
fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}
fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}
fn blocks_for(len: u32) -> u64 {
    (len as u64).div_ceil(BLOCK as u64)
}
fn seed(gen: u64) -> u32 {
    crc(&gen.to_le_bytes())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Loc {
    /// First block (header) of the extent, in device blocks.
    start: u64,
    /// Payload bytes.
    len: u32,
    /// Header block CRC.
    hcrc: u32,
    /// Index log sequence of the put (newer = larger).
    seq: u64,
}

impl Loc {
    fn blocks(&self) -> u64 {
        1 + blocks_for(self.len)
    }
}

#[derive(Debug, Clone, Copy)]
struct Geometry {
    max_chunk: u64,
    region_len: u64,
    data_off: u64,
    data_end: u64,
}

impl Geometry {
    fn compute(dev_len: u64, max_chunk: u64) -> Option<Self> {
        let bs = BLOCK as u64;
        let dev = dev_len / bs * bs;
        let region = round_up(((dev / 128).clamp(16 * bs, 4 << 30)) as usize, BLOCK) as u64;
        let data_off = REGIONS + 2 * region;
        (data_off + bs + max_chunk <= dev).then_some(Self { max_chunk, region_len: region, data_off, data_end: dev })
    }

    fn region_off(&self, r: u8) -> u64 {
        REGIONS + r as u64 * self.region_len
    }

    fn region_records(&self) -> u64 {
        self.region_len / REC as u64
    }

    fn encode(&self) -> AlignedBuf {
        let mut b = AlignedBuf::zeroed(BLOCK);
        b[0..8].copy_from_slice(SB_MAGIC);
        b[8..12].copy_from_slice(&VERSION.to_le_bytes());
        b[12..16].copy_from_slice(&(BLOCK as u32).to_le_bytes());
        b[16..24].copy_from_slice(&self.max_chunk.to_le_bytes());
        b[24..32].copy_from_slice(&self.region_len.to_le_bytes());
        b[32..40].copy_from_slice(&self.data_off.to_le_bytes());
        FORMAT_FEATURES.encode(&mut b[44..68]);
        format::put_str(&mut b[68..100], format::BUILD);
        b[100..108].copy_from_slice(&self.data_end.to_le_bytes());
        let c = crc(&b[..BLOCK - 4]);
        b[BLOCK - 4..].copy_from_slice(&c.to_le_bytes());
        b
    }

    fn decode(b: &[u8], dev_len: u64) -> Result<(Self, FormatInfo), StoreError> {
        let bad = |m: &str| StoreError::BadDevice(m.to_string());
        if &b[0..8] != SB_MAGIC {
            return Err(bad("no owfs superblock (format the device first)"));
        }
        if crc(&b[..BLOCK - 4]) != u32_at(b, BLOCK - 4) {
            return Err(bad("superblock checksum mismatch"));
        }
        let version = u32_at(b, 8);
        let features = Features::decode(&b[44..68]);
        let access = SUPPORT.check(version, features).map_err(|e| bad(&e.to_string()))?;
        if version != VERSION {
            return Err(bad("not a v3 chunk store"));
        }
        if u32_at(b, 12) as usize != BLOCK {
            return Err(bad("block size mismatch"));
        }
        let g = Self { max_chunk: u64_at(b, 16), region_len: u64_at(b, 24), data_off: u64_at(b, 32), data_end: u64_at(b, 100) };
        if g.data_end > dev_len || g.data_off != REGIONS + 2 * g.region_len || g.data_off >= g.data_end {
            return Err(bad("device smaller than superblock claims, or bad geometry"));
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

// ------------------------------------------------------------ encoding

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Record {
    kind: u8,
    key: Key,
    seq: u64,
    loc: Loc, // put only
}

fn encode_record(r: &Record, chain: u32) -> [u8; REC] {
    let mut b = [0u8; REC];
    b[0..4].copy_from_slice(REC_MAGIC);
    b[4] = r.kind;
    b[5] = r.key.3;
    b[8..16].copy_from_slice(&r.seq.to_le_bytes());
    b[16..24].copy_from_slice(&r.key.0.to_le_bytes());
    b[24..32].copy_from_slice(&r.key.1.to_le_bytes());
    b[32..40].copy_from_slice(&r.key.2.to_le_bytes());
    b[40..48].copy_from_slice(&r.loc.start.to_le_bytes());
    b[48..52].copy_from_slice(&r.loc.len.to_le_bytes());
    b[52..56].copy_from_slice(&r.loc.hcrc.to_le_bytes());
    b[56..60].copy_from_slice(&chain.to_le_bytes());
    let c = crc(&b[..60]);
    b[60..64].copy_from_slice(&c.to_le_bytes());
    b
}

/// A record and its own CRC (the next record's chain), if it checks out.
fn decode_record(b: &[u8], chain: u32) -> Option<(Record, u32)> {
    if &b[0..4] != REC_MAGIC || crc(&b[..60]) != u32_at(b, 60) || u32_at(b, 56) != chain {
        return None;
    }
    let kind = b[4];
    if kind != PUT && kind != DEL {
        return None;
    }
    let seq = u64_at(b, 8);
    let key = (u64_at(b, 16), u64_at(b, 24), u64_at(b, 32), b[5]);
    let loc = Loc { start: u64_at(b, 40), len: u32_at(b, 48), hcrc: u32_at(b, 52), seq };
    Some((Record { kind, key, seq, loc }, u32_at(b, 60)))
}

fn encode_header(k: &Key, len: u32, crcs: &[u32], buf: &mut [u8]) -> u32 {
    let b = &mut buf[..BLOCK];
    b.fill(0);
    b[0..4].copy_from_slice(HDR_MAGIC);
    b[4..6].copy_from_slice(&1u16.to_le_bytes());
    b[8..16].copy_from_slice(&k.0.to_le_bytes());
    b[16..24].copy_from_slice(&k.1.to_le_bytes());
    b[24..32].copy_from_slice(&k.2.to_le_bytes());
    b[32] = k.3;
    b[36..40].copy_from_slice(&len.to_le_bytes());
    b[40..44].copy_from_slice(&(crcs.len() as u32).to_le_bytes());
    for (i, c) in crcs.iter().enumerate() {
        b[64 + 4 * i..68 + 4 * i].copy_from_slice(&c.to_le_bytes());
    }
    let c = crc(&b[..BLOCK - 4]);
    b[BLOCK - 4..].copy_from_slice(&c.to_le_bytes());
    c
}

/// Check a header block against the index entry; returns the block CRCs.
fn check_header(b: &[u8], k: &Key, loc: &Loc) -> Result<Vec<u32>, StoreError> {
    if &b[0..4] != HDR_MAGIC || crc(&b[..BLOCK - 4]) != u32_at(b, BLOCK - 4) || u32_at(b, BLOCK - 4) != loc.hcrc {
        return Err(StoreError::Corrupt("header checksum mismatch"));
    }
    if (u64_at(b, 8), u64_at(b, 16), u64_at(b, 24), b[32]) != *k || u32_at(b, 36) != loc.len {
        return Err(StoreError::Corrupt("header names another chunk"));
    }
    let n = u32_at(b, 40) as usize;
    if n as u64 != blocks_for(loc.len) || n > MAX_BLOCKS {
        return Err(StoreError::Corrupt("header block count mismatch"));
    }
    Ok((0..n).map(|i| u32_at(b, 64 + 4 * i)).collect())
}

// ------------------------------------------------------------ replay

/// Index log replay state: candidate copies per chunk and the extents they
/// occupy.
#[derive(Default)]
struct Replay {
    cands: BTreeMap<Key, Vec<Loc>>,
    /// start -> (end, key, seq). Live extents never overlap each other.
    extents: BTreeMap<u64, (u64, Key, u64)>,
}

impl Replay {
    fn apply(&mut self, r: &Record) {
        match r.kind {
            PUT => {
                let (s, e) = (r.loc.start, r.loc.start + r.loc.blocks());
                // Earlier chunks whose space this put reused are gone. Since
                // live extents don't overlap, only the one starting just
                // before `s` and those starting inside [s, e) can: O(log n).
                let mut overlapping: Vec<u64> = self.extents.range(s..e).map(|(&st, _)| st).collect();
                if let Some((&st, (end, _, _))) = self.extents.range(..s).next_back() {
                    if *end > s {
                        overlapping.push(st);
                    }
                }
                for st in overlapping {
                    let (_, k, seq) = self.extents.remove(&st).unwrap();
                    if let Some(v) = self.cands.get_mut(&k) {
                        v.retain(|l| l.seq != seq);
                    }
                }
                self.extents.insert(s, (e, r.key, r.seq));
                self.cands.entry(r.key).or_default().push(r.loc);
            }
            _ => {
                for l in self.cands.remove(&r.key).unwrap_or_default() {
                    self.extents.remove(&l.start);
                }
            }
        }
    }
}

// ------------------------------------------------------------ allocator

/// Free extents by start block; next-fit from a cursor, so writes sweep the
/// device (friendly to SSD garbage collection) and freed space coalesces.
#[derive(Debug, Default)]
struct Alloc {
    free: BTreeMap<u64, u64>,
    cursor: u64,
    free_blocks: u64,
}

impl Alloc {
    fn new(lo: u64, hi: u64, used: &mut [(u64, u64)]) -> Self {
        used.sort_unstable();
        let mut a = Self { cursor: lo, ..Default::default() };
        let mut at = lo;
        for &(s, n) in used.iter() {
            if s > at {
                a.insert(at, s - at);
            }
            at = at.max(s + n);
        }
        if hi > at {
            a.insert(at, hi - at);
        }
        a
    }

    fn insert(&mut self, s: u64, n: u64) {
        self.free.insert(s, n);
        self.free_blocks += n;
    }

    fn alloc(&mut self, n: u64) -> Option<u64> {
        let pick = self
            .free
            .range(self.cursor..)
            .chain(self.free.range(..self.cursor))
            .find(|(_, &len)| len >= n)
            .map(|(&s, &len)| (s, len))?;
        let (s, len) = pick;
        self.free.remove(&s);
        if len > n {
            self.free.insert(s + n, len - n);
        }
        self.free_blocks -= n;
        self.cursor = s + n;
        Some(s)
    }

    fn release(&mut self, mut s: u64, mut n: u64) {
        self.free_blocks += n;
        if let Some((&ps, &pn)) = self.free.range(..s).next_back() {
            if ps + pn == s {
                self.free.remove(&ps);
                s = ps;
                n += pn;
            }
        }
        if let Some(&nn) = self.free.get(&(s + n)) {
            self.free.remove(&(s + n));
            n += nn;
        }
        self.free.insert(s, n);
    }
}

// ------------------------------------------------------------ store

struct State {
    /// Committed chunks.
    map: BTreeMap<Key, Loc>,
    alloc: Alloc,
}

/// The index log's write position and the live index as the log describes
/// it (including puts not yet committed), which compaction snapshots.
struct Tail {
    region: u8,
    gen: u64,
    /// Next record position within the region.
    pos: u64,
    next_seq: u64,
    chain: u32,
    /// Image of the block holding `pos`.
    image: AlignedBuf,
    index: HashMap<Key, Loc>,
    hs_counter: u64,
}

/// A record waiting to be appended to the index log, and where its seq (or
/// the failure) goes.
struct PendingRec {
    kind: u8,
    key: Key,
    loc: Option<Loc>,
    done: tokio::sync::oneshot::Sender<Result<u64, StoreError>>,
}

/// Block CRCs of recently written or read chunks, so a range read needs one
/// device read (the data) instead of two (header, then data). Keyed by the
/// chunk, its extent and its header CRC: a rewritten chunk never matches a
/// stale entry. Two generations approximate LRU: lookups promote, and when
/// the young one fills, the old one is dropped.
struct CrcCache {
    hot: HashMap<(Key, u64, u32), Arc<[u32]>>,
    cold: HashMap<(Key, u64, u32), Arc<[u32]>>,
}

/// Entries per generation (~100 B each with 64 KiB chunks).
const CRC_CACHE: usize = 32 * 1024;

impl CrcCache {
    fn get(&mut self, k: &Key, loc: &Loc) -> Option<Arc<[u32]>> {
        let id = (*k, loc.start, loc.hcrc);
        if let Some(c) = self.hot.get(&id) {
            return Some(c.clone());
        }
        let c = self.cold.remove(&id)?;
        self.insert_id(id, c.clone());
        Some(c)
    }
    fn insert(&mut self, k: &Key, loc: &Loc, crcs: Arc<[u32]>) {
        self.insert_id((*k, loc.start, loc.hcrc), crcs);
    }
    fn insert_id(&mut self, id: (Key, u64, u32), crcs: Arc<[u32]>) {
        if self.hot.len() >= CRC_CACHE {
            self.cold = std::mem::take(&mut self.hot);
        }
        self.hot.insert(id, crcs);
    }
}

/// Records one log write may carry (16 blocks).
const MAX_BATCH: usize = 16 * RECS_PER_BLOCK as usize;

struct Inner {
    io: IoEngine,
    geo: Geometry,
    info: FormatInfo,
    /// Lookups (every read) share it; puts and deletes take it briefly.
    state: std::sync::RwLock<State>,
    tail: tokio::sync::Mutex<Tail>,
    /// Records queued for the next log write (group append).
    queued: Mutex<Vec<PendingRec>>,
    crcs: Mutex<CrcCache>,
}

#[derive(Clone)]
pub(super) struct ExtentStore {
    inner: Arc<Inner>,
}

impl ExtentStore {
    pub async fn format(io: IoEngine, max_chunk: usize) -> Result<Self, StoreError> {
        if max_chunk == 0 || !max_chunk.is_multiple_of(BLOCK) || max_chunk / BLOCK > MAX_BLOCKS {
            return Err(StoreError::BadDevice(format!(
                "max chunk size must be a multiple of {BLOCK} up to {}",
                MAX_BLOCKS * BLOCK
            )));
        }
        let geo = Geometry::compute(io.len(), max_chunk as u64)
            .ok_or_else(|| StoreError::BadDevice("device too small".into()))?;
        // Clear hard state, start region 0 at generation 1, superblock last:
        // a crash mid-format leaves an unformatted device, not a broken one.
        io.write(BLOCK as u64, AlignedBuf::zeroed(2 * BLOCK)).await?;
        // The record chain is seeded from the generation alone, so a device
        // formatted before (region 0, generation 1, never compacted) would
        // replay its old records under the new hard state: every old chunk
        // comes back and no space is free. Replay stops at the first record
        // that doesn't decode, so clearing each region's first block is enough.
        for r in 0..2u8 {
            io.write(geo.region_off(r), AlignedBuf::zeroed(BLOCK)).await?;
        }
        io.write(BLOCK as u64, encode_hs(1, 0, 1)).await?;
        io.flush().await?;
        io.write(0, geo.encode()).await?;
        io.flush().await?;
        Self::open(io).await
    }

    pub async fn open(io: IoEngine) -> Result<Self, StoreError> {
        let sb = io.read(0, BLOCK).await?;
        let (geo, info) = Geometry::decode(&sb, io.len())?;
        if info.read_only {
            tracing::warn!(ro_compat = info.ro_compat, "unknown read-only-compatible features: serving reads only");
        }
        let slots = io.read(BLOCK as u64, 2 * BLOCK).await?;
        let (counter, region, gen) = [decode_hs(&slots[..BLOCK]), decode_hs(&slots[BLOCK..])]
            .into_iter()
            .flatten()
            .max_by_key(|h| h.0)
            .ok_or_else(|| StoreError::BadDevice("no valid index hard state".into()))?;

        // Replay the active region.
        let mut chain = seed(gen);
        let mut pos = 0u64;
        let mut next_seq = 1u64;
        let mut replay = Replay::default();
        let off = geo.region_off(region);
        const READ: u64 = 1 << 20;
        'replay: for base in (0..geo.region_len).step_by(READ as usize) {
            let n = READ.min(geo.region_len - base);
            let buf = io.read(off + base, n as usize).await?;
            for i in 0..(n / REC as u64) {
                let at = (i as usize) * REC;
                let Some((r, own)) = decode_record(&buf[at..at + REC], chain) else { break 'replay };
                if pos > 0 && r.seq != next_seq {
                    break 'replay;
                }
                chain = own;
                pos += 1;
                next_seq = r.seq + 1;
                replay.apply(&r);
            }
        }

        // One winner per chunk: the newest copy (verified only if contested).
        let mut map = BTreeMap::new();
        let mut contested = 0usize;
        for (k, mut locs) in replay.cands {
            if locs.is_empty() {
                continue;
            }
            locs.sort_by_key(|l| std::cmp::Reverse(l.seq));
            let mut winner = locs[0];
            if locs.len() > 1 {
                contested += 1;
                for l in &locs {
                    if verify_extent(&io, &k, l).await.is_ok() {
                        winner = *l;
                        break;
                    }
                }
            }
            map.insert(k, winner);
        }
        if contested > 0 {
            tracing::warn!(contested, "recovered chunks rewritten at crash time");
        }

        let (lo, hi) = (geo.data_off / BLOCK as u64, geo.data_end / BLOCK as u64);
        let mut used: Vec<(u64, u64)> = map.values().map(|l| (l.start, l.blocks())).collect();
        let alloc = Alloc::new(lo, hi, &mut used);

        // The tail block's image, with anything past the tail cleared.
        let blk = pos / RECS_PER_BLOCK;
        let mut image = io.read(off + blk * BLOCK as u64, BLOCK).await?;
        image[((pos % RECS_PER_BLOCK) as usize * REC)..].fill(0);
        let index: HashMap<Key, Loc> = map.iter().map(|(k, l)| (*k, *l)).collect();

        tracing::info!(chunks = map.len(), free_blocks = alloc.free_blocks, index_records = pos, region, io = io.backend(), "chunk store (v3) opened");
        Ok(Self {
            inner: Arc::new(Inner {
                io,
                geo,
                info,
                state: std::sync::RwLock::new(State { map, alloc }),
                tail: tokio::sync::Mutex::new(Tail { region, gen, pos, next_seq, chain, image, index, hs_counter: counter }),
                queued: Mutex::new(Vec::new()),
                crcs: Mutex::new(CrcCache { hot: HashMap::new(), cold: HashMap::new() }),
            }),
        })
    }

    pub fn slot_size(&self) -> usize {
        self.inner.geo.max_chunk as usize
    }

    pub fn io(&self) -> &IoEngine {
        &self.inner.io
    }

    pub fn format_info(&self) -> &FormatInfo {
        &self.inner.info
    }

    pub fn usage(&self) -> (u64, u64) {
        let st = self.inner.state.read().unwrap();
        let total = (self.inner.geo.data_end - self.inner.geo.data_off) / BLOCK as u64;
        ((total - st.alloc.free_blocks) * BLOCK as u64, total * BLOCK as u64)
    }

    pub fn chunks(&self) -> usize {
        self.inner.state.read().unwrap().map.len()
    }

    fn writable(&self) -> Result<(), StoreError> {
        match self.inner.info.read_only {
            true => Err(StoreError::ReadOnly(self.inner.info.ro_compat & !SUPPORT.known.ro_compat)),
            false => Ok(()),
        }
    }

    /// Append one record to the index log (written, not yet flushed).
    /// Compacts into the other region first if this one is full.
    ///
    /// **Group append.** The record is queued; whoever holds the tail next
    /// writes every queued record with one device write (the log's tail
    /// block and any blocks after it the batch fills). Concurrent puts then
    /// share log writes instead of each waiting for its own, the same way
    /// their flushes share one device flush.
    async fn append(&self, kind: u8, k: Key, loc: Option<Loc>) -> Result<u64, StoreError> {
        let (done, rx) = tokio::sync::oneshot::channel();
        self.inner.queued.lock().unwrap().push(PendingRec { kind, key: k, loc, done });
        {
            let mut t = self.inner.tail.lock().await;
            loop {
                let batch: Vec<PendingRec> = {
                    let mut q = self.inner.queued.lock().unwrap();
                    let n = q.len().min(MAX_BATCH);
                    q.drain(..n).collect()
                };
                if batch.is_empty() {
                    break;
                }
                self.write_batch(&mut t, batch).await;
            }
        }
        rx.await.unwrap_or_else(|_| Err(StoreError::Io(std::io::Error::other("index append abandoned"))))
    }

    /// Append `batch` to the log in order (one device write), answering
    /// each record's waiter.
    async fn write_batch(&self, t: &mut Tail, mut batch: Vec<PendingRec>) {
        let geo = &self.inner.geo;
        if t.pos + batch.len() as u64 > (geo.region_records() as f64 * COMPACT_AT) as u64 {
            if let Err(e) = self.compact(t).await {
                let (kind, msg) = match &e {
                    StoreError::Io(io) => (io.kind(), io.to_string()),
                    other => (std::io::ErrorKind::Other, other.to_string()),
                };
                for r in batch {
                    let err = match &e {
                        StoreError::NoSpace => StoreError::NoSpace,
                        _ => StoreError::Io(std::io::Error::new(kind, msg.clone())),
                    };
                    let _ = r.done.send(Err(err));
                }
                return;
            }
        }
        // Never past the region's end (a big batch right after compacting a
        // small region): what doesn't fit goes back to the front of the
        // queue, and the caller's next round compacts again first.
        let fit = geo.region_records().saturating_sub(t.pos) as usize;
        if fit == 0 {
            for r in batch {
                let _ = r.done.send(Err(StoreError::NoSpace)); // live index fills the region
            }
            return;
        }
        if batch.len() > fit {
            let rest = batch.split_off(fit);
            self.inner.queued.lock().unwrap().splice(0..0, rest);
        }
        // Encode into a copy of the tail block plus as many blocks as needed;
        // the tail state only advances once the write succeeded.
        let first_blk = t.pos / RECS_PER_BLOCK;
        let (mut pos, mut seq, mut chain) = (t.pos, t.next_seq, t.chain);
        let span = ((pos % RECS_PER_BLOCK) as usize + batch.len()).div_ceil(RECS_PER_BLOCK as usize).max(1);
        let mut buf = AlignedBuf::zeroed(span * BLOCK);
        buf[..BLOCK].copy_from_slice(&t.image);
        let mut accepted: Vec<(PendingRec, Loc, u64)> = Vec::with_capacity(batch.len());
        let mut index_len = t.index.len();
        let mut added: HashMap<Key, ()> = HashMap::new();
        for r in batch {
            if r.kind == PUT && !t.index.contains_key(&r.key) && !added.contains_key(&r.key) {
                if (index_len + 1) as f64 > geo.region_records() as f64 * INDEX_LIMIT {
                    let _ = r.done.send(Err(StoreError::NoSpace)); // index full (too many tiny chunks)
                    continue;
                }
                index_len += 1;
                added.insert(r.key, ());
            }
            let loc = r.loc.map(|l| Loc { seq, ..l }).unwrap_or(Loc { start: 0, len: 0, hcrc: 0, seq });
            let rec = encode_record(&Record { kind: r.kind, key: r.key, seq, loc }, chain);
            let at = ((pos - first_blk * RECS_PER_BLOCK) as usize) * REC;
            buf[at..at + REC].copy_from_slice(&rec);
            chain = u32_at(&rec, 60);
            accepted.push((r, loc, seq));
            pos += 1;
            seq += 1;
        }
        if accepted.is_empty() {
            return;
        }
        let used = (pos - first_blk * RECS_PER_BLOCK).div_ceil(RECS_PER_BLOCK) as usize;
        let last_blk = (pos - 1) / RECS_PER_BLOCK;
        let mut img = AlignedBuf::zeroed(used * BLOCK);
        img.copy_from_slice(&buf[..used * BLOCK]);
        let blk_off = geo.region_off(t.region) + first_blk * BLOCK as u64;
        // Writes to the log are serialized by holding the tail, so the device
        // never sees an older image of a block after a newer one.
        if let Err(e) = self.inner.io.write(blk_off, img).await {
            for (r, _, _) in accepted {
                let _ = r.done.send(Err(StoreError::Io(std::io::Error::new(e.kind(), e.to_string()))));
            }
            return;
        }
        // The new tail image: the block holding `pos` (blank if `pos` starts one).
        if pos % RECS_PER_BLOCK == 0 {
            t.image.fill(0);
        } else {
            let o = (last_blk - first_blk) as usize * BLOCK;
            t.image.copy_from_slice(&buf[o..o + BLOCK]);
        }
        t.pos = pos;
        debug_assert!(t.pos <= geo.region_records(), "index log ran past its region");
        t.next_seq = seq;
        t.chain = chain;
        for (r, loc, seq) in accepted {
            match r.kind {
                PUT => t.index.insert(r.key, loc),
                _ => t.index.remove(&r.key),
            };
            let _ = r.done.send(Ok(seq));
        }
    }

    /// Write the live index into the other region, then make it active.
    async fn compact(&self, t: &mut Tail) -> Result<(), StoreError> {
        let geo = &self.inner.geo;
        let (region, gen) = (1 - t.region, t.gen + 1);
        let mut entries: Vec<(Key, Loc)> = t.index.iter().map(|(k, l)| (*k, *l)).collect();
        entries.sort_by_key(|(_, l)| l.seq);
        if entries.len() as f64 > geo.region_records() as f64 * INDEX_LIMIT {
            return Err(StoreError::NoSpace);
        }
        let mut chain = seed(gen);
        let mut seq = t.next_seq;
        let mut buf = AlignedBuf::zeroed(round_up(entries.len() * REC, BLOCK).max(BLOCK));
        let mut index = HashMap::with_capacity(entries.len());
        for (i, (k, l)) in entries.iter().enumerate() {
            let loc = Loc { seq, ..*l };
            let rec = encode_record(&Record { kind: PUT, key: *k, seq, loc }, chain);
            buf[i * REC..(i + 1) * REC].copy_from_slice(&rec);
            chain = u32_at(&rec, 60);
            index.insert(*k, loc);
            seq += 1;
        }
        let off = geo.region_off(region);
        let full = buf.len();
        self.inner.io.write(off, buf).await?;
        self.inner.io.flush().await?;
        // The atomic switch.
        let counter = t.hs_counter + 1;
        let slot = BLOCK as u64 * (1 + counter % 2);
        self.inner.io.write(slot, encode_hs(counter, region, gen)).await?;
        self.inner.io.flush().await?;

        let pos = entries.len() as u64;
        let mut image = self.inner.io.read(off + (pos / RECS_PER_BLOCK) * BLOCK as u64, BLOCK).await?;
        image[((pos % RECS_PER_BLOCK) as usize * REC)..].fill(0);
        let _ = full;
        // Committed puts keep their place; the seq numbers changed, update them.
        {
            let mut st = self.inner.state.write().unwrap();
            for (k, l) in st.map.iter_mut() {
                if let Some(n) = index.get(k) {
                    if n.start == l.start {
                        l.seq = n.seq;
                    }
                }
            }
        }
        tracing::info!(entries = entries.len(), region, gen, "chunk index compacted");
        *t = Tail { region, gen, pos, next_seq: seq, chain, image, index, hs_counter: counter };
        Ok(())
    }

    pub async fn put(&self, id: &ChunkId, payload: &[u8]) -> Result<(), StoreError> {
        self.writable()?;
        let max = self.slot_size();
        if payload.len() > max {
            return Err(StoreError::TooLarge { len: payload.len(), max });
        }
        let k = key(id);
        let len = payload.len() as u32;
        let nblocks = blocks_for(len);
        let start = self.inner.state.write().unwrap().alloc.alloc(1 + nblocks).ok_or(StoreError::NoSpace)?;

        let mut buf = AlignedBuf::with_data((1 + nblocks as usize) * BLOCK, BLOCK, payload);
        let crcs: Arc<[u32]> = block_crcs(payload).into();
        let hcrc = encode_header(&k, len, &crcs, &mut buf);
        let loc = Loc { start, len, hcrc, seq: 0 };

        let commit = async {
            let (data, rec) =
                tokio::join!(self.inner.io.write(start * BLOCK as u64, buf), self.append(PUT, k, Some(loc)));
            data?;
            let seq = rec?;
            self.inner.io.flush().await?; // the commit point (shared by group commit)
            Ok::<u64, StoreError>(seq)
        };
        let seq = match commit.await {
            Ok(seq) => seq,
            Err(e) => {
                // Never acknowledged. If the record made it to the log, a
                // delete record keeps replay from resurrecting it.
                let _ = self.append(DEL, k, None).await;
                self.inner.state.write().unwrap().alloc.release(start, 1 + nblocks);
                return Err(e);
            }
        };
        let loc = Loc { seq, ..loc };
        self.inner.crcs.lock().unwrap().insert(&k, &loc, crcs); // segments are often read soon after
        let mut st = self.inner.state.write().unwrap();
        let freed = match st.map.get(&k) {
            Some(cur) if cur.seq > seq => Some(loc), // a racing newer put won
            _ => st.map.insert(k, loc),
        };
        if let Some(old) = freed {
            st.alloc.release(old.start, old.blocks());
        }
        Ok(())
    }

    fn lookup(&self, k: &Key) -> Option<Loc> {
        self.inner.state.read().unwrap().map.get(k).copied()
    }

    pub async fn get(&self, id: &ChunkId) -> Result<Vec<u8>, StoreError> {
        let k = key(id);
        loop {
            let loc = self.lookup(&k).ok_or(StoreError::NotFound)?;
            match read_extent(&self.inner.io, &k, &loc).await {
                Ok(data) => return Ok(data),
                // The space may have been freed and reused while we read it.
                Err(StoreError::Corrupt(why)) if self.lookup(&k) == Some(loc) => return Err(StoreError::Corrupt(why)),
                Err(StoreError::Corrupt(_)) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    pub async fn get_range(&self, id: &ChunkId, first: u32, count: u32) -> Result<Range, StoreError> {
        let (data, crcs) = self.get_range_buf(id, first, count).await?;
        Ok(Range { data: data.to_vec(), crcs })
    }

    /// `get_range`, the data left in the buffer it was read into (to be sent
    /// from there).
    pub async fn get_range_buf(&self, id: &ChunkId, first: u32, count: u32) -> Result<(AlignedSlice, Vec<u32>), StoreError> {
        let k = key(id);
        loop {
            let loc = self.lookup(&k).ok_or(StoreError::NotFound)?;
            let nblocks = blocks_for(loc.len);
            if count == 0 || first as u64 + count as u64 > nblocks {
                return Err(StoreError::BadRange { first, count });
            }
            let io = &self.inner.io;
            let base = loc.start * BLOCK as u64;
            let (lo, hi) = (first as usize * BLOCK, ((first + count) as usize * BLOCK).min(loc.len as usize));
            let range = first as usize..(first + count) as usize;
            // Known block CRCs: just the data blocks, verified against them.
            // A mismatch (or a stale entry) falls through to the full path,
            // which re-reads the header from the device.
            let cached = self.inner.crcs.lock().unwrap().get(&k, &loc);
            if let Some(crcs) = cached {
                let d = io.read(base + (1 + first as u64) * BLOCK as u64, count as usize * BLOCK).await?;
                if d[..hi - lo].chunks(BLOCK).map(crc32c::crc32c).eq(crcs[range.clone()].iter().copied()) {
                    return Ok((AlignedSlice::new(d, 0, hi - lo), crcs[range].to_vec()));
                }
            }
            // Header and data in one read when they're adjacent, else two;
            // verified in place.
            let (one, two) = if first == 0 {
                (io.read(base, (1 + count as usize) * BLOCK).await?, None)
            } else {
                let (h, d) = tokio::join!(
                    io.read(base, BLOCK),
                    io.read(base + (1 + first as u64) * BLOCK as u64, count as usize * BLOCK)
                );
                (h?, Some(d?))
            };
            let (hdr, data): (&[u8], &[u8]) = match &two {
                None => (&one[..BLOCK], &one[BLOCK..BLOCK + hi - lo]),
                Some(d) => (&one[..], &d[..hi - lo]),
            };
            let checked = check_header(hdr, &k, &loc).and_then(|crcs| {
                if data.chunks(BLOCK).map(crc32c::crc32c).ne(crcs[range.clone()].iter().copied()) {
                    return Err(StoreError::Corrupt("block checksum mismatch"));
                }
                let mine = crcs[range.clone()].to_vec();
                self.inner.crcs.lock().unwrap().insert(&k, &loc, crcs.into());
                Ok(mine)
            });
            match checked {
                Ok(crcs) => {
                    let data = match two {
                        None => AlignedSlice::new(one, BLOCK, BLOCK + hi - lo),
                        Some(d) => AlignedSlice::new(d, 0, hi - lo),
                    };
                    return Ok((data, crcs));
                }
                Err(StoreError::Corrupt(why)) if self.lookup(&k) == Some(loc) => return Err(StoreError::Corrupt(why)),
                Err(StoreError::Corrupt(_)) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    pub async fn delete(&self, id: &ChunkId) -> Result<(), StoreError> {
        self.writable()?;
        let k = key(id);
        let loc = self.inner.state.write().unwrap().map.remove(&k).ok_or(StoreError::NotFound)?;
        let done = async {
            self.append(DEL, k, None).await?;
            self.inner.io.flush().await?; // a delete must not resurrect after a crash
            Ok::<(), StoreError>(())
        };
        if let Err(e) = done.await {
            self.inner.state.write().unwrap().map.entry(k).or_insert(loc);
            return Err(e);
        }
        self.inner.state.write().unwrap().alloc.release(loc.start, loc.blocks());
        Ok(())
    }

    pub fn list_stripe(&self, stripe: &StripeId) -> Result<Vec<(u64, u8)>, StoreError> {
        let st = self.inner.state.read().unwrap();
        let lo = (stripe.inode, stripe.stripe, 0, 0);
        let hi = (stripe.inode, stripe.stripe, u64::MAX, u8::MAX);
        Ok(st.map.range(lo..=hi).map(|(k, _)| (k.2, k.3)).collect())
    }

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

    pub fn inventory(&self) -> Vec<ChunkId> {
        self.inner.state.read().unwrap().map.keys().map(chunk_id).collect()
    }

    #[cfg(test)]
    fn extent_offset(&self, id: &ChunkId) -> u64 {
        self.lookup(&key(id)).unwrap().start * BLOCK as u64
    }
}

async fn read_extent(io: &IoEngine, k: &Key, loc: &Loc) -> Result<Vec<u8>, StoreError> {
    let buf = io.read(loc.start * BLOCK as u64, loc.blocks() as usize * BLOCK).await?;
    let crcs = check_header(&buf[..BLOCK], k, loc)?;
    let data = &buf[BLOCK..BLOCK + loc.len as usize];
    if block_crcs(data) != crcs {
        return Err(StoreError::Corrupt("block checksum mismatch"));
    }
    Ok(data.to_vec())
}

async fn verify_extent(io: &IoEngine, k: &Key, loc: &Loc) -> Result<(), StoreError> {
    read_extent(io, k, loc).await.map(|_| ())
}

fn encode_hs(counter: u64, region: u8, gen: u64) -> AlignedBuf {
    let mut b = AlignedBuf::zeroed(BLOCK);
    b[0..4].copy_from_slice(HS_MAGIC);
    b[4..12].copy_from_slice(&counter.to_le_bytes());
    b[12] = region;
    b[16..24].copy_from_slice(&gen.to_le_bytes());
    let c = crc(&b[..60]);
    b[60..64].copy_from_slice(&c.to_le_bytes());
    b
}

/// (counter, active region, generation)
fn decode_hs(b: &[u8]) -> Option<(u64, u8, u64)> {
    if &b[0..4] != HS_MAGIC || crc(&b[..60]) != u32_at(b, 60) || b[12] > 1 {
        return None;
    }
    Some((u64_at(b, 4), b[12], u64_at(b, 16)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use owfs_blockio::blockdev::FileDevice;
    use owfs_blockio::ioq::{Backend, IoOptions, PollMode};
    use std::path::PathBuf;

    const MAX: usize = 64 * 1024;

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

    async fn fresh(dir: &tempfile::TempDir, size: u64, b: Backend) -> (ExtentStore, PathBuf) {
        let p = dir.path().join("dev.img");
        drop(FileDevice::create_image(&p, size).unwrap());
        (ExtentStore::format(engine(&p, b), MAX).await.unwrap(), p)
    }

    async fn reopen(p: &PathBuf, b: Backend) -> ExtentStore {
        ExtentStore::open(engine(p, b)).await.unwrap()
    }

    fn pattern(n: usize, seed: u8) -> Vec<u8> {
        (0..n).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
    }

    /// Group append on the smallest index region (1024 records): thousands
    /// of concurrent puts make batches bigger than the room left after a
    /// compaction. They must be split, never written past the region.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    async fn big_batches_on_a_tiny_index_region() {
        let dir = tempfile::tempdir().unwrap();
        let (s, p) = fresh(&dir, 8 << 20, Backend::Threads).await;
        assert_eq!(s.inner.geo.region_records(), 1024);
        let mut set = tokio::task::JoinSet::new();
        // Empty chunks (one header block each), so 1500 at once fit the
        // device while their index records overflow the region.
        for round in 0..3 {
            for i in 0..1500u64 {
                let s = s.clone();
                set.spawn(async move { s.put(&id(1, i % 60, round), &[]).await.unwrap() });
            }
            while let Some(r) = set.join_next().await {
                r.unwrap();
            }
        }
        for k in 0..60u64 {
            s.put(&id(1, k, 0), &pattern(100, k as u8)).await.unwrap();
            for round in 1..3 {
                s.delete(&id(1, k, round)).await.unwrap();
            }
        }
        drop(s);
        let s = reopen(&p, Backend::Threads).await;
        assert_eq!(s.chunks(), 60);
        for k in 0..60u64 {
            assert_eq!(s.get(&id(1, k, 0)).await.unwrap(), pattern(100, k as u8), "chunk {k}");
        }
    }

    #[tokio::test]
    async fn sizes_roundtrip_and_survive_reopen() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, p) = fresh(&dir, 8 << 20, b).await;
            let sizes = [0usize, 1, 4095, 4096, 4097, 20_000, MAX];
            for (i, &n) in sizes.iter().enumerate() {
                s.put(&id(1, i as u64, 0), &pattern(n, i as u8)).await.unwrap();
            }
            assert!(matches!(s.put(&id(9, 9, 9), &vec![0; MAX + 1]).await, Err(StoreError::TooLarge { .. })));
            for (i, &n) in sizes.iter().enumerate() {
                assert_eq!(s.get(&id(1, i as u64, 0)).await.unwrap(), pattern(n, i as u8), "size {n}");
            }
            // A small chunk takes its blocks plus a header, not a whole slot.
            let (used, _) = s.usage();
            let want: u64 = sizes.iter().map(|&n| (1 + (n as u64).div_ceil(4096)) * 4096).sum();
            assert_eq!(used, want);
            drop(s);
            let s = reopen(&p, b).await;
            for (i, &n) in sizes.iter().enumerate() {
                assert_eq!(s.get(&id(1, i as u64, 0)).await.unwrap(), pattern(n, i as u8), "size {n} after reopen");
            }
            s.delete(&id(1, 3, 0)).await.unwrap();
            assert!(matches!(s.get(&id(1, 3, 0)).await, Err(StoreError::NotFound)));
            drop(s);
            let s = reopen(&p, b).await;
            assert!(matches!(s.get(&id(1, 3, 0)).await, Err(StoreError::NotFound)), "delete is durable");
            assert_eq!(s.chunks(), sizes.len() - 1);
        }
    }

    #[tokio::test]
    async fn reformat_forgets_every_old_chunk() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, p) = fresh(&dir, 4 << 20, b).await;
            let (_, total) = s.usage();
            for i in 0..50u64 {
                s.put(&id(7, i, 0), &pattern(20_000, i as u8)).await.unwrap();
            }
            assert!(s.usage().0 > 0);
            drop(s);
            let s = ExtentStore::format(engine(&p, b), MAX).await.unwrap();
            assert_eq!(s.usage(), (0, total), "{b:?}: a reformatted store starts empty");
            assert!(s.get(&id(7, 3, 0)).await.is_err());
            s.put(&id(8, 0, 0), &pattern(100, 1)).await.unwrap();
            drop(s);
            let s = reopen(&p, b).await;
            assert_eq!(s.get(&id(8, 0, 0)).await.unwrap(), pattern(100, 1));
            assert!(s.get(&id(7, 3, 0)).await.is_err(), "{b:?}: old chunks stay gone after reopen");
        }
    }

    #[tokio::test]
    async fn range_reads_verify_only_what_they_return() {
        let dir = tempfile::tempdir().unwrap();
        let (s, p) = fresh(&dir, 8 << 20, Backend::Threads).await;
        let c = id(2, 0, 1);
        let data = pattern(10 * 4096 + 100, 7); // 11 blocks, short last one
        s.put(&c, &data).await.unwrap();
        for (first, count) in [(0u32, 1u32), (3, 2), (10, 1), (0, 11), (5, 6)] {
            let r = s.get_range(&c, first, count).await.unwrap();
            let lo = first as usize * 4096;
            let hi = (lo + count as usize * 4096).min(data.len());
            assert_eq!(r.data, &data[lo..hi], "{first}+{count}");
            assert_eq!(r.crcs, block_crcs(&data[lo..hi]));
        }
        assert!(matches!(s.get_range(&c, 10, 2).await, Err(StoreError::BadRange { .. })));
        assert!(matches!(s.get_range(&c, 0, 0).await, Err(StoreError::BadRange { .. })));

        // Rot one block on the media: only reads that include it fail.
        let off = s.extent_offset(&c) + (1 + 4) * 4096;
        drop(s);
        let io = engine(&p, Backend::Threads);
        let mut b = io.read(off, 4096).await.unwrap();
        b[17] ^= 0xff;
        io.write(off, b).await.unwrap();
        io.flush().await.unwrap();
        drop(io);
        let s = reopen(&p, Backend::Threads).await;
        assert_eq!(s.get_range(&c, 0, 4).await.unwrap().data, &data[..4 * 4096], "blocks before the bad one");
        assert_eq!(s.get_range(&c, 5, 3).await.unwrap().data, &data[5 * 4096..8 * 4096], "blocks after it");
        assert!(matches!(s.get_range(&c, 3, 2).await, Err(StoreError::Corrupt(_))));
        assert!(matches!(s.get(&c).await, Err(StoreError::Corrupt(_))));
        assert_eq!(s.verify_all().await, vec![c], "scrub finds and drops it");
        assert!(matches!(s.get(&c).await, Err(StoreError::NotFound)));
    }

    #[tokio::test]
    async fn space_is_reused_and_coalesces() {
        let dir = tempfile::tempdir().unwrap();
        let (s, p) = fresh(&dir, 2 << 20, Backend::Threads).await;
        let (_, total) = s.usage();
        // Fill with small chunks until full.
        let mut n = 0u64;
        while s.put(&id(3, n, 0), &pattern(4096, n as u8)).await.is_ok() {
            n += 1;
        }
        assert!(n > 10);
        assert!(matches!(s.put(&id(3, n, 0), &[1u8; 10]).await, Err(StoreError::NoSpace)));
        // Free every chunk; then the whole area must take big chunks again.
        for i in 0..n {
            s.delete(&id(3, i, 0)).await.unwrap();
        }
        assert_eq!(s.usage(), (0, total));
        let big = (total as usize / (MAX + 4096)) as u64;
        for i in 0..big {
            s.put(&id(4, i, 0), &pattern(MAX, i as u8)).await.unwrap();
        }
        drop(s);
        let s = reopen(&p, Backend::Threads).await;
        for i in 0..big {
            assert_eq!(s.get(&id(4, i, 0)).await.unwrap(), pattern(MAX, i as u8));
        }
    }

    #[tokio::test]
    async fn index_log_compacts_and_survives() {
        // A small device has a small index region (16 blocks = 1024 records):
        // thousands of put/delete cycles force several compactions.
        let dir = tempfile::tempdir().unwrap();
        let (s, p) = fresh(&dir, 2 << 20, Backend::Threads).await;
        for i in 0..1500u64 {
            s.put(&id(5, i, 0), &pattern(100, i as u8)).await.unwrap();
            if i >= 20 {
                s.delete(&id(5, i - 20, 0)).await.unwrap();
            }
        }
        let gen = s.inner.tail.lock().await.gen;
        assert!(gen >= 3, "expected several compactions, gen {gen}");
        drop(s);
        let s = reopen(&p, Backend::Threads).await;
        assert_eq!(s.chunks(), 20);
        for i in 1480..1500u64 {
            assert_eq!(s.get(&id(5, i, 0)).await.unwrap(), pattern(100, i as u8));
        }
        assert!(matches!(s.get(&id(5, 1479, 0)).await, Err(StoreError::NotFound)));
        // And it keeps working after reopen.
        s.put(&id(6, 0, 0), b"after").await.unwrap();
        drop(s);
        assert_eq!(reopen(&p, Backend::Threads).await.get(&id(6, 0, 0)).await.unwrap(), b"after");
    }

    #[tokio::test]
    async fn torn_log_tail_loses_only_the_unflushed_record() {
        let dir = tempfile::tempdir().unwrap();
        let (s, p) = fresh(&dir, 4 << 20, Backend::Threads).await;
        for i in 0..5u64 {
            s.put(&id(7, i, 0), &pattern(5000, i as u8)).await.unwrap();
        }
        let (region, pos) = {
            let t = s.inner.tail.lock().await;
            (t.region, t.pos)
        };
        let off = s.inner.geo.region_off(region);
        drop(s);
        // Tear the last record (as if its sector never reached the media).
        let io = engine(&p, Backend::Threads);
        let at = (pos - 1) * REC as u64;
        let blk = at / BLOCK as u64 * BLOCK as u64;
        let mut b = io.read(off + blk, BLOCK).await.unwrap();
        let i = (at - blk) as usize;
        b[i + 20] ^= 0x55;
        io.write(off + blk, b).await.unwrap();
        io.flush().await.unwrap();
        drop(io);
        let s = reopen(&p, Backend::Threads).await;
        assert_eq!(s.chunks(), 4);
        assert!(matches!(s.get(&id(7, 4, 0)).await, Err(StoreError::NotFound)));
        for i in 0..4u64 {
            assert_eq!(s.get(&id(7, i, 0)).await.unwrap(), pattern(5000, i as u8));
        }
        // New records continue the chain from the last good one.
        s.put(&id(8, 0, 0), b"next").await.unwrap();
        drop(s);
        let s = reopen(&p, Backend::Threads).await;
        assert_eq!(s.get(&id(8, 0, 0)).await.unwrap(), b"next");
        assert_eq!(s.chunks(), 5);
    }

    #[tokio::test]
    async fn concurrent_puts_share_flushes() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let (s, p) = fresh(&dir, 16 << 20, b).await;
            let mut tasks = Vec::new();
            for i in 0..64u64 {
                let s = s.clone();
                tasks.push(tokio::spawn(async move { s.put(&id(9, i, 0), &pattern(12_000, i as u8)).await }));
            }
            for t in tasks {
                t.await.unwrap().unwrap();
            }
            drop(s);
            let s = reopen(&p, b).await;
            for i in 0..64u64 {
                assert_eq!(s.get(&id(9, i, 0)).await.unwrap(), pattern(12_000, i as u8));
            }
        }
    }

    #[tokio::test]
    async fn rewrite_keeps_newest_and_frees_old() {
        let dir = tempfile::tempdir().unwrap();
        let (s, p) = fresh(&dir, 4 << 20, Backend::Threads).await;
        let c = id(10, 0, 0);
        s.put(&c, &pattern(9000, 1)).await.unwrap();
        let (used1, _) = s.usage();
        s.put(&c, &pattern(9000, 2)).await.unwrap();
        assert_eq!(s.usage().0, used1, "old copy freed");
        assert_eq!(s.get(&c).await.unwrap(), pattern(9000, 2));
        drop(s);
        assert_eq!(reopen(&p, Backend::Threads).await.get(&c).await.unwrap(), pattern(9000, 2));
    }

    #[tokio::test]
    async fn read_only_and_incompatible_features() {
        let dir = tempfile::tempdir().unwrap();
        let (s, p) = fresh(&dir, 4 << 20, Backend::Threads).await;
        let c = id(11, 0, 0);
        s.put(&c, b"kept").await.unwrap();
        assert_eq!(s.format_info().version, 3);
        drop(s);
        type Edit = Box<dyn FnOnce(&mut [u8])>;
        let patch = |edit: Edit| {
            let p = p.clone();
            async move {
                let io = engine(&p, Backend::Threads);
                let mut sb = io.read(0, BLOCK).await.unwrap();
                edit(&mut sb[..]);
                let c = crc(&sb[..BLOCK - 4]);
                sb[BLOCK - 4..].copy_from_slice(&c.to_le_bytes());
                io.write(0, sb).await.unwrap();
                io.flush().await.unwrap();
            }
        };
        patch(Box::new(|b| b[52..60].copy_from_slice(&(1u64 << 40).to_le_bytes()))).await;
        let s = reopen(&p, Backend::Threads).await;
        assert!(s.format_info().read_only);
        assert_eq!(s.get(&c).await.unwrap(), b"kept");
        assert!(matches!(s.put(&id(11, 1, 0), b"x").await, Err(StoreError::ReadOnly(_))));
        drop(s);
        patch(Box::new(|b| {
            b[52..60].fill(0);
            b[60..68].copy_from_slice(&4u64.to_le_bytes());
        }))
        .await;
        let e = ExtentStore::open(engine(&p, Backend::Threads)).await.err().expect("must refuse");
        assert!(e.to_string().contains("doesn't know"), "{e}");
    }

    /// v3 on a real raw device (`OWFS_TEST_DEVICE=/dev/vdb cargo test
    /// real_block_device`). DESTROYS THE DEVICE'S CONTENTS.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn real_block_device() {
        let Ok(path) = std::env::var("OWFS_TEST_DEVICE") else {
            eprintln!("skipping: OWFS_TEST_DEVICE not set");
            return;
        };
        let p = PathBuf::from(path);
        for b in backends() {
            let s = ExtentStore::format(engine(&p, b), MAX).await.unwrap();
            let mut set = tokio::task::JoinSet::new();
            for i in 0..512u64 {
                let s = s.clone();
                set.spawn(async move { s.put(&id(i, i, 1), &pattern(1000 + (i as usize * 97) % MAX, i as u8)).await.unwrap() });
            }
            while let Some(r) = set.join_next().await {
                r.unwrap();
            }
            let backend = s.io().backend();
            drop(s);
            let s = reopen(&p, b).await;
            for i in 0..512u64 {
                let want = pattern(1000 + (i as usize * 97) % MAX, i as u8);
                assert_eq!(s.get(&id(i, i, 1)).await.unwrap(), want);
                let r = s.get_range(&id(i, i, 1), 0, 1).await.unwrap();
                assert_eq!(r.data, &want[..want.len().min(4096)]);
            }
            eprintln!("real device OK (v3) via {backend}");
        }
    }

    /// Replay must stay near-linear in the number of records (a quadratic
    /// overlap check once made a 7 TB drive take minutes to open).
    #[test]
    fn replay_scales() {
        let n = 300_000u64;
        let t = std::time::Instant::now();
        let mut r = Replay::default();
        for i in 0..n {
            let loc = Loc { start: 1000 + i * 2, len: 100, hcrc: 0, seq: i + 1 };
            r.apply(&Record { kind: PUT, key: (1, i, 1, 0), seq: i + 1, loc });
        }
        // Reuse half the space: those older chunks must drop out.
        for i in 0..n / 2 {
            let loc = Loc { start: 1000 + i * 2, len: 100, hcrc: 0, seq: n + i + 1 };
            r.apply(&Record { kind: PUT, key: (2, i, 1, 0), seq: n + i + 1, loc });
        }
        let took = t.elapsed();
        let live = r.cands.values().filter(|v| !v.is_empty()).count() as u64;
        assert_eq!(live, n, "half the originals replaced by new chunks");
        // Catches quadratic replay; only meaningful with optimizations (a
        // debug build on the loaded shared server takes 7-8 s).
        if !cfg!(debug_assertions) {
            assert!(took < std::time::Duration::from_secs(5), "replay of {} records took {took:?}", n + n / 2);
        }
    }

    #[test]
    fn allocator_next_fit_and_coalescing() {
        let mut a = Alloc::new(10, 110, &mut [(30, 10), (60, 5)]);
        assert_eq!(a.free_blocks, 85);
        assert_eq!(a.alloc(20), Some(10));
        assert_eq!(a.alloc(15), Some(40), "skips the hole that's too small");
        assert_eq!(a.alloc(5), Some(55));
        a.release(10, 20);
        a.release(40, 15);
        a.release(55, 5);
        // 30..40 is still in use: 10..30 stays separate, 40..55 + 55..60 merge.
        assert_eq!(a.free.get(&10), Some(&20));
        assert_eq!(a.free.get(&40), Some(&20), "freed neighbours merge: 40..60");
        assert_eq!(a.alloc(100), None);
        assert_eq!(a.alloc(45), Some(65), "next-fit continues after the cursor");
    }
}
