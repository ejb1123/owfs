//! Segment-log volumes: 4 KiB redirect-on-write (docs/design-4k-placement.md, P2).
//!
//! A volume is a log of **segments**. A segment is one erasure-coded stripe
//! of *new* 4 KiB blocks, filled row by row across the `k` data shards
//! (slot `s` is shard `s % k`, row `s / k`) with `m` parity shards computed
//! over just the rows used. Nothing is ever rewritten in place: a write of
//! any size appends blocks, and the **block map** (LBA -> segment, slot)
//! records where each block lives now.
//!
//! ```text
//! segment slots:  [summary block(s)][data blocks ...]
//! summary:        "OWSG" | ver | kind (0 data, 1 map) | ino @8 | epoch @16 | seg @24 |
//!                 slots u32 @32 | summary blocks u32 @36 | entries u32 @40 |
//!                 map bytes u64 @44 | crc @60 | entries @64: (lba u64, count u32, flags u32)
//! ```
//!
//! Entries list what the segment holds in LBA runs: a data run takes the next
//! `count` data slots, a hole run (flag 1) takes none and maps blocks to
//! zeros (TRIM, WRITE_ZEROES). The summary is inside the erasure-coded data,
//! so it survives any `m` lost shards, and replay rebuilds the map from it.
//!
//! Segments are grouped in **epochs**: a node set recorded in metadata
//! (`EpochStart`, one Raft op per epoch, not per write). Shard `i` of segment
//! `s` of epoch `e` is the chunk `{ino, SEG_STRIPE | e, version s, index i}`.
//! Every shard is stored, empty data shards as zero-length chunks, so "is
//! this segment complete" is simply "are at least `k` of its shards there".
//!
//! **Ordering.** Segments are written one at a time; a write returns once all
//! `k + m` shards are durable, so every acknowledged flush has all earlier
//! segments durable too. If a shard write fails, the epoch is abandoned (a
//! new one avoiding that node is opened) and the segment written again there.
//! A writer always starts a new epoch. So within an epoch, segments are
//! contiguous from 1, and only an epoch's last one can be incomplete.
//!
//! **Replay** (open, new writer, readers refreshing): load the latest map
//! checkpoint, then apply the summaries of every later segment in order,
//! moving to the next epoch at the first missing/undecodable one.
//!
//! **Checkpoints** are the map, serialized into `map` segments in the log,
//! then `MapCheckpoint` in metadata. They only bound replay time.

use crate::meta::MetaClient;
use crate::{Client, ClientError};
use futures::stream::{FuturesUnordered, StreamExt};
use owfs_core::layout::StripeLayout;
use owfs_core::{ChunkId, StripeId};
use owfs_ec::{decode_stripe, encode_stripe};
use owfs_meta::fs::{FsError, MapCheckpoint, SegLog, SEG_STRIPE};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

pub const BLOCK: usize = 4096;
const SUM_MAGIC: &[u8; 4] = b"OWSG";
const MAP_MAGIC: &[u8; 4] = b"OWMC";
const SUM_HDR: usize = 64;
const ENTRY: usize = 16;
const KIND_DATA: u8 = 0;
const KIND_MAP: u8 = 1;
const FLAG_HOLE: u32 = 1;
/// Segments per epoch before a new one (and a new node set) starts.
pub const SEGS_PER_EPOCH: u64 = 256;
/// Background write-back checkpoints the map after this many segments.
const CKPT_AFTER_SEGS: u64 = 64;
/// Attempts (each in a fresh epoch) to write one segment.
const WRITE_ATTEMPTS: usize = 4;
/// Nodes that failed a segment write are skipped for new epochs this long.
const AVOID: Duration = Duration::from_secs(60);
/// Block runs read concurrently.
const READ_PARALLELISM: usize = 32;

fn seg_chunk(ino: u64, epoch: u64, seg: u64, shard: usize) -> ChunkId {
    ChunkId { stripe: StripeId { inode: ino, stripe: SEG_STRIPE | epoch }, version: seg, index: shard as u8 }
}

// ------------------------------------------------------------------ map

/// Where a block lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target {
    /// Reads as zeros.
    Hole,
    /// Slot `slot` of segment `seg` in `epoch` (for a run: the first block's).
    At { epoch: u64, seg: u64, slot: u32 },
}

impl Target {
    fn advance(self, n: u64) -> Self {
        match self {
            Target::Hole => Target::Hole,
            Target::At { epoch, seg, slot } => Target::At { epoch, seg, slot: slot + n as u32 },
        }
    }
}

/// LBA (4 KiB block) -> Target, as non-overlapping runs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtentMap {
    m: BTreeMap<u64, (u64, Target)>, // start -> (len, target)
}

impl ExtentMap {
    pub fn len(&self) -> usize {
        self.m.len()
    }
    pub fn is_empty(&self) -> bool {
        self.m.is_empty()
    }

    /// Forget `[lba, lba + n)`.
    pub fn remove(&mut self, lba: u64, n: u64) {
        if n == 0 {
            return;
        }
        let end = lba + n;
        // A run starting before `lba` that reaches into the range.
        if let Some((&s, &(len, t))) = self.m.range(..lba).next_back() {
            if s + len > lba {
                self.m.insert(s, (lba - s, t));
                if s + len > end {
                    self.m.insert(end, (s + len - end, t.advance(end - s)));
                }
            }
        }
        // Runs starting inside the range.
        let inside: Vec<u64> = self.m.range(lba..end).map(|(&s, _)| s).collect();
        for s in inside {
            let (len, t) = self.m.remove(&s).unwrap();
            if s + len > end {
                self.m.insert(end, (s + len - end, t.advance(end - s)));
            }
        }
    }

    /// Map `[lba, lba + n)` to consecutive blocks from `t`.
    pub fn insert(&mut self, lba: u64, n: u64, t: Target) {
        if n == 0 {
            return;
        }
        self.remove(lba, n);
        let (mut start, mut len, mut t) = (lba, n, t);
        // Merge with a contiguous predecessor / successor.
        if let Some((&ps, &(pl, pt))) = self.m.range(..lba).next_back() {
            if ps + pl == lba && pt.advance(pl) == t {
                self.m.remove(&ps);
                (start, len, t) = (ps, pl + len, pt);
            }
        }
        if let Some(&(nl, nt)) = self.m.get(&(lba + n)) {
            if t.advance(len) == nt {
                self.m.remove(&(lba + n));
                len += nl;
            }
        }
        self.m.insert(start, (len, t));
    }

    pub fn get(&self, lba: u64) -> Option<Target> {
        let (&s, &(len, t)) = self.m.range(..=lba).next_back()?;
        (lba < s + len).then(|| t.advance(lba - s))
    }

    /// `[lba, lba + n)` as runs: (lba, len, target or None = unmapped).
    pub fn runs(&self, lba: u64, n: u64) -> Vec<(u64, u64, Option<Target>)> {
        let end = lba + n;
        let mut out = Vec::new();
        let mut at = lba;
        let mut iter: Vec<(u64, u64, Target)> = Vec::new();
        if let Some((&s, &(len, t))) = self.m.range(..lba).next_back() {
            if s + len > lba {
                iter.push((s, len, t));
            }
        }
        iter.extend(self.m.range(lba..end).map(|(&s, &(len, t))| (s, len, t)));
        for (s, len, t) in iter {
            if s > at {
                out.push((at, s - at, None));
                at = s;
            }
            let run_end = (s + len).min(end);
            if run_end > at {
                out.push((at, run_end - at, Some(t.advance(at - s))));
                at = run_end;
            }
        }
        if at < end {
            out.push((at, end - at, None));
        }
        out
    }

    pub fn iter(&self) -> impl Iterator<Item = (u64, u64, Target)> + '_ {
        self.m.iter().map(|(&s, &(l, t))| (s, l, t))
    }

    /// Serialize (for checkpoints).
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(16 + self.m.len() * 40);
        b.extend_from_slice(MAP_MAGIC);
        b.extend_from_slice(&1u32.to_le_bytes());
        b.extend_from_slice(&(self.m.len() as u64).to_le_bytes());
        for (s, l, t) in self.iter() {
            b.extend_from_slice(&s.to_le_bytes());
            b.extend_from_slice(&l.to_le_bytes());
            let (kind, e, sg, sl) = match t {
                Target::Hole => (0u64, 0, 0, 0u32),
                Target::At { epoch, seg, slot } => (1, epoch, seg, slot),
            };
            b.extend_from_slice(&(kind | (sl as u64) << 8).to_le_bytes());
            b.extend_from_slice(&e.to_le_bytes());
            b.extend_from_slice(&sg.to_le_bytes());
        }
        let c = crc32c::crc32c(&b);
        b.extend_from_slice(&c.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() < 20 || &b[0..4] != MAP_MAGIC || u32::from_le_bytes(b[4..8].try_into().ok()?) != 1 {
            return None;
        }
        let body = &b[..b.len() - 4];
        if crc32c::crc32c(body) != u32::from_le_bytes(b[b.len() - 4..].try_into().ok()?) {
            return None;
        }
        let n = u64::from_le_bytes(b[8..16].try_into().ok()?) as usize;
        if body.len() != 16 + n * 40 {
            return None;
        }
        let at = |o: usize| u64::from_le_bytes(body[o..o + 8].try_into().unwrap());
        let mut m = BTreeMap::new();
        for i in 0..n {
            let o = 16 + i * 40;
            let (s, l, ks) = (at(o), at(o + 8), at(o + 16));
            let t = match ks & 0xff {
                0 => Target::Hole,
                _ => Target::At { epoch: at(o + 24), seg: at(o + 32), slot: (ks >> 8) as u32 },
            };
            m.insert(s, (l, t));
        }
        Some(Self { m })
    }
}

// -------------------------------------------------------------- segments

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Entry {
    lba: u64,
    count: u32,
    hole: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Summary {
    kind: u8,
    epoch: u64,
    seg: u64,
    slots: u32,
    sum_blocks: u32,
    map_bytes: u64,
    entries: Vec<Entry>,
}

fn summary_blocks(entries: usize) -> usize {
    (SUM_HDR + entries * ENTRY).div_ceil(BLOCK)
}

fn encode_summary(ino: u64, s: &Summary) -> Vec<u8> {
    let mut b = vec![0u8; s.sum_blocks as usize * BLOCK];
    b[0..4].copy_from_slice(SUM_MAGIC);
    b[4] = 1;
    b[5] = s.kind;
    b[8..16].copy_from_slice(&ino.to_le_bytes());
    b[16..24].copy_from_slice(&s.epoch.to_le_bytes());
    b[24..32].copy_from_slice(&s.seg.to_le_bytes());
    b[32..36].copy_from_slice(&s.slots.to_le_bytes());
    b[36..40].copy_from_slice(&s.sum_blocks.to_le_bytes());
    b[40..44].copy_from_slice(&(s.entries.len() as u32).to_le_bytes());
    b[44..52].copy_from_slice(&s.map_bytes.to_le_bytes());
    for (i, e) in s.entries.iter().enumerate() {
        let o = SUM_HDR + i * ENTRY;
        b[o..o + 8].copy_from_slice(&e.lba.to_le_bytes());
        b[o + 8..o + 12].copy_from_slice(&e.count.to_le_bytes());
        b[o + 12..o + 16].copy_from_slice(&(if e.hole { FLAG_HOLE } else { 0 }).to_le_bytes());
    }
    let c = crc32c::crc32c(&b);
    b[60..64].copy_from_slice(&c.to_le_bytes());
    b
}

/// Parse a summary from the start of a segment's slots, checking it names
/// this segment. `blocks` must hold at least the summary blocks.
fn decode_summary(ino: u64, epoch: u64, seg: u64, blocks: &[u8]) -> Option<Summary> {
    let u32_at = |o: usize| u32::from_le_bytes(blocks[o..o + 4].try_into().unwrap());
    let u64_at = |o: usize| u64::from_le_bytes(blocks[o..o + 8].try_into().unwrap());
    if blocks.len() < BLOCK || &blocks[0..4] != SUM_MAGIC || blocks[4] != 1 {
        return None;
    }
    let sum_blocks = u32_at(36) as usize;
    let n = u32_at(40) as usize;
    if sum_blocks == 0 || sum_blocks != summary_blocks(n) || blocks.len() < sum_blocks * BLOCK {
        return None;
    }
    let mut b = blocks[..sum_blocks * BLOCK].to_vec();
    let stored = u32_at(60);
    b[60..64].fill(0);
    if crc32c::crc32c(&b) != stored || u64_at(8) != ino || u64_at(16) != epoch || u64_at(24) != seg {
        return None;
    }
    let entries = (0..n)
        .map(|i| {
            let o = SUM_HDR + i * ENTRY;
            Entry { lba: u64_at(o), count: u32_at(o + 8), hole: u32_at(o + 12) & FLAG_HOLE != 0 }
        })
        .collect();
    Some(Summary {
        kind: blocks[5],
        epoch,
        seg,
        slots: u32_at(32),
        sum_blocks: sum_blocks as u32,
        map_bytes: u64_at(44),
        entries,
    })
}

/// A whole segment, decoded: its summary and every slot.
struct Decoded {
    summary: Summary,
    /// Shards that were readable.
    present: usize,
    k: usize,
    rows: usize,
    /// Data shards, each `rows` blocks.
    data: Vec<u8>,
}

impl Decoded {
    fn slot(&self, s: usize) -> &[u8] {
        let o = ((s % self.k) * self.rows + s / self.k) * BLOCK;
        &self.data[o..o + BLOCK]
    }
}

/// Lay out `slots` blocks row by row over `k` shards and erasure-code them.
/// Returns all `k + m` shards, data shards trimmed to the rows they use.
fn encode_segment(k: usize, m: usize, slots: &[u8]) -> Result<Vec<Vec<u8>>, ClientError> {
    let n = slots.len() / BLOCK;
    let rows = n.div_ceil(k).max(1);
    let mut data = vec![0u8; k * rows * BLOCK];
    for s in 0..n {
        let o = ((s % k) * rows + s / k) * BLOCK;
        data[o..o + BLOCK].copy_from_slice(&slots[s * BLOCK..(s + 1) * BLOCK]);
    }
    let layout = StripeLayout::new(k as u8, m as u8, rows * BLOCK).map_err(|e| ClientError::Meta(e.to_string()))?;
    let mut shards = encode_stripe(&layout, &data)?;
    for (i, sh) in shards.iter_mut().enumerate().take(k) {
        let used = if n > i { (n - i).div_ceil(k) } else { 0 };
        sh.truncate(used * BLOCK);
    }
    Ok(shards)
}

/// Read and decode a whole segment of volume `ino` stored on `nodes` (one
/// per shard), from any `k` shards. `skip`: a shard index not to read (a
/// node known to be gone).
#[allow(clippy::too_many_arguments)]
async fn fetch_segment_on(data: &Client, ino: u64, k: usize, m: usize, epoch: u64, seg: u64, nodes: &[u32], skip: Option<usize>) -> Option<Decoded> {
    if nodes.len() != k + m {
        return None;
    }
    let fetched = futures::future::join_all(
        nodes.iter().enumerate().map(|(i, &n)| async move {
            if skip == Some(i) {
                return None;
            }
            data.get_raw(n, &seg_chunk(ino, epoch, seg, i)).await
        }),
    )
    .await;
    let present = fetched.iter().filter(|s| s.is_some()).count();
    if present < k {
        return None;
    }
    let rows = fetched.iter().flatten().map(|s| s.len()).max()? / BLOCK;
    if rows == 0 || fetched.iter().flatten().any(|s| s.len() % BLOCK != 0) {
        return None;
    }
    let padded: Vec<Option<Vec<u8>>> = fetched
        .into_iter()
        .map(|s| {
            s.map(|mut v| {
                v.resize(rows * BLOCK, 0);
                v
            })
        })
        .collect();
    let data = if padded[..k].iter().all(|s| s.is_some()) {
        padded.into_iter().take(k).flatten().flatten().collect()
    } else {
        let layout = StripeLayout::new(k as u8, m as u8, rows * BLOCK).ok()?;
        decode_stripe(&layout, padded, k * rows * BLOCK).ok()?
    };
    let mut d = Decoded { summary: Summary { kind: 0, epoch, seg, slots: 0, sum_blocks: 0, map_bytes: 0, entries: vec![] }, present, k, rows, data };
    let first: Vec<u8> = d.slot(0).to_vec();
    let need = {
        let n = u32::from_le_bytes(first[40..44].try_into().ok()?) as usize;
        if &first[0..4] != SUM_MAGIC {
            return None;
        }
        summary_blocks(n)
    };
    if need > k * rows {
        return None;
    }
    let sum: Vec<u8> = (0..need).flat_map(|s| d.slot(s).to_vec()).collect();
    let summary = decode_summary(ino, epoch, seg, &sum)?;
    if summary.slots as usize > k * rows || (summary.slots as usize) < summary.sum_blocks as usize {
        return None;
    }
    d.summary = summary;
    Some(d)
}


/// Rebuild shard `shard` of every segment of one epoch onto node `target`
/// (repair). Walks segments 1, 2, ... while they decode (the same rule
/// replay uses: nothing after the first undecodable segment was ever
/// acknowledged), re-encodes each from its slots (byte-identical shards,
/// trimmed exactly as the writer trimmed them) and stores the lost one.
/// Returns how many segments were rebuilt. The caller then records the move
/// with a conditional `UpdateEpochPlacement`.
pub async fn rebuild_shard(data: &Client, ino: u64, epoch: u64, nodes: &[u32], shard: usize, target: u32) -> Result<u64, ClientError> {
    let l = *data.layout();
    let (k, m) = (l.data_shards(), l.parity_shards());
    if nodes.len() != k + m || shard >= nodes.len() {
        return Err(ClientError::Meta(format!("volume {ino} epoch {epoch}: {} nodes for a {k}+{m} layout", nodes.len())));
    }
    let mut seg = 1u64;
    loop {
        let Some(d) = fetch_segment_on(data, ino, k, m, epoch, seg, nodes, Some(shard)).await else { break };
        let slots: Vec<u8> = (0..d.summary.slots as usize).flat_map(|s| d.slot(s).to_vec()).collect();
        let shards = encode_segment(k, m, &slots)?;
        if !data.put_shard(target, &seg_chunk(ino, epoch, seg, shard), shards[shard].clone()).await {
            return Err(ClientError::Meta(format!("volume {ino} epoch {epoch} segment {seg}: write to node {target} failed")));
        }
        seg += 1;
    }
    Ok(seg - 1)
}

// ----------------------------------------------------------------- volume

/// Segments the log writer has in flight at once.
const WINDOW: usize = 16;
/// Cut segments (queued or in flight) before writers wait for the log.
const MAX_CUTS: usize = 2 * WINDOW;

struct Writer {
    epoch: u64,
    nodes: Vec<u32>,
    /// Next segment number to hand out in `epoch`.
    next_seg: u64,
}

/// Pending blocks (and holes) cut into one segment, queued for the log
/// writer or in flight. Still readable from here until the segment is in
/// the map.
struct Cut {
    /// Log order: cuts are written, and applied to the map, in this order.
    seq: u64,
    entries: Vec<Entry>,
    /// LBAs of the data blocks, ascending; block `i` is `payload[i * BLOCK..]`.
    lbas: Vec<u64>,
    payload: Vec<u8>,
    /// Hole runs (lba, count).
    holes: Vec<(u64, u64)>,
}

/// Why the log writer stopped (kept until the next flush retries).
#[derive(Debug, Clone)]
enum LogError {
    Quorum { stripe: u64, acked: usize, needed: usize },
    Other(String),
}

impl From<LogError> for ClientError {
    fn from(e: LogError) -> Self {
        match e {
            LogError::Quorum { stripe, acked, needed } => ClientError::WriteQuorum { stripe, acked, needed },
            LogError::Other(m) => ClientError::Meta(m),
        }
    }
}

impl From<ClientError> for LogError {
    fn from(e: ClientError) -> Self {
        match e {
            ClientError::WriteQuorum { stripe, acked, needed } => LogError::Quorum { stripe, acked, needed },
            e => LogError::Other(e.to_string()),
        }
    }
}

/// Everything a volume's readers, writers and log writer share.
struct State {
    size: u64,
    epochs: Vec<(u64, Vec<u32>)>,
    map: ExtentMap,
    /// Next (epoch, segment) replay looks at.
    cursor: (u64, u64),
    writer: Option<Writer>,
    is_writer: bool,
    /// Written but not yet cut into a segment: LBA -> block.
    pend: BTreeMap<u64, Vec<u8>>,
    /// Zeroed but not yet cut (always disjoint from `pend`).
    pend_holes: ExtentMap,
    avoid: HashMap<u32, Instant>,
    segs_since_ckpt: u64,
    checkpoint: Option<MapCheckpoint>,
    /// Cut, not yet in the map, in log order (`seq` = `applied`, +1, ...).
    cuts: VecDeque<Arc<Cut>>,
    /// Seq of the next cut.
    next_cut: u64,
    /// Every cut with a smaller seq is durable and in the map.
    applied: u64,
    /// The log writer gave up (all attempts failed); flush retries.
    error: Option<LogError>,
}

struct Shared {
    meta: MetaClient,
    data: Client,
    ino: u64,
    k: usize,
    m: usize,
    /// Most slots in one segment (k × blocks per shard).
    max_slots: usize,
    /// Pending blocks that trigger cutting a segment.
    seal_at: usize,
    st: Mutex<State>,
    /// Wakes the log writer (new cut, error cleared).
    kick: Notify,
    /// The log writer applied segments or failed.
    progress: Notify,
}

/// A segment-log volume: open as a reader (replayed map, refreshed from the
/// log) and turned into the writer by `reload(true)` under the write lease.
///
/// Writes, zeroing, reads and flushes take `&self` and may run
/// concurrently. Full segments are cut from the pending blocks as they
/// fill and handed to a background **log writer**, which keeps up to
/// `WINDOW` segments in flight, hands out segment positions in cut order,
/// and moves a segment into the map only when it and every earlier one are
/// durable. So a flush (which waits for everything cut before it) still
/// returns only when all earlier segments are durable, and replay, which
/// stops at an epoch's first incomplete segment, never skips an
/// acknowledged one.
///
/// If a segment write fails, the log writer lets everything in flight
/// finish, abandons the epoch, and writes the failed segment *and every
/// later one* again in a new epoch, in order. (Later segments that did land
/// in the abandoned epoch only repeat what the new epoch says after them.)
pub struct SegVolume {
    sh: Arc<Shared>,
    driver: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Serializes read-modify-write of partially written blocks, so two
    /// concurrent writes to different bytes of one block both land.
    rmw: tokio::sync::Mutex<()>,
}

impl Drop for SegVolume {
    fn drop(&mut self) {
        // Like a crash: whatever wasn't flushed is lost.
        if let Some(h) = self.driver.lock().unwrap().take() {
            h.abort();
        }
    }
}

impl SegVolume {
    /// Open a segment-log volume (as a reader: the map is replayed).
    pub async fn open(meta: MetaClient, data: Client, ino: u64) -> Result<Self, ClientError> {
        let l = *data.layout();
        let max_slots = l.data_shards() * (l.chunk_size() / BLOCK);
        let st = State {
            size: 0,
            epochs: vec![],
            map: ExtentMap::default(),
            cursor: (0, 1),
            writer: None,
            is_writer: false,
            pend: BTreeMap::new(),
            pend_holes: ExtentMap::default(),
            avoid: HashMap::new(),
            segs_since_ckpt: 0,
            checkpoint: None,
            cuts: VecDeque::new(),
            next_cut: 0,
            applied: 0,
            error: None,
        };
        let sh = Shared {
            meta,
            ino,
            k: l.data_shards(),
            m: l.parity_shards(),
            max_slots,
            seal_at: max_slots - 1,
            data,
            st: Mutex::new(st),
            kick: Notify::new(),
            progress: Notify::new(),
        };
        let v = Self { sh: Arc::new(sh), driver: Mutex::new(None), rmw: tokio::sync::Mutex::new(()) };
        v.replay_all().await?;
        Ok(v)
    }

    fn st(&self) -> std::sync::MutexGuard<'_, State> {
        self.sh.st.lock().unwrap()
    }

    pub fn ino(&self) -> u64 {
        self.sh.ino
    }
    pub fn size(&self) -> u64 {
        self.st().size
    }
    /// Blocks written but not yet in a durable segment, or segments not yet
    /// covered by a checkpoint.
    pub fn dirty(&self) -> bool {
        let st = self.st();
        !st.pend.is_empty() || !st.pend_holes.is_empty() || !st.cuts.is_empty() || st.segs_since_ckpt > 0
    }
    /// Extents in the block map (memory use; fragmentation).
    pub fn map_extents(&self) -> usize {
        self.st().map.len()
    }

    fn check_range(&self, off: u64, len: u64) -> Result<(), ClientError> {
        let size = self.size();
        if off.checked_add(len).is_none_or(|end| end > size) {
            return Err(ClientError::OutOfRange { off, len, size });
        }
        Ok(())
    }

    async fn seglog(&self) -> Result<(u64, SegLog), ClientError> {
        let i = self.sh.meta.inode(self.sh.ino).await?;
        let seg = i.seg.ok_or_else(|| ClientError::Meta(format!("inode {} is not a segment volume", self.sh.ino)))?;
        Ok((i.size, seg))
    }

    // ------------------------------------------------------------ replay

    /// Replay from the latest checkpoint. Returns the replayed data
    /// segments that are missing shards near the end of their epoch (see
    /// `replay_forward`).
    async fn replay_all(&self) -> Result<Vec<(u64, u64)>, ClientError> {
        let (size, seg) = self.seglog().await?;
        let (map, cursor) = match seg.checkpoint {
            Some(c) => (self.load_checkpoint(&seg.epochs, &c).await?, (c.epoch, c.first_seg + c.nsegs)),
            None => (ExtentMap::default(), (seg.epochs.first().map_or(0, |e| e.0), 1)),
        };
        {
            let mut st = self.st();
            st.size = size;
            st.epochs = seg.epochs;
            st.checkpoint = seg.checkpoint;
            st.map = map;
            st.cursor = cursor;
        }
        self.replay_forward().await
    }

    /// Apply every segment from the cursor on. Returns the **suspect**
    /// segments: data segments within the last `WINDOW` positions replayed
    /// in their epoch that lack some shards. Those may have been in flight
    /// when their writer died (a put cut short, not a node lost later): they
    /// decode, but with less redundancy than the layout promises.
    async fn replay_forward(&self) -> Result<Vec<(u64, u64)>, ClientError> {
        let (cursor, epochs) = {
            let st = self.st();
            (st.cursor, st.epochs.iter().filter(|e| e.0 >= st.cursor.0).cloned().collect::<Vec<_>>())
        };
        let width = self.sh.k + self.sh.m;
        let mut map = std::mem::take(&mut self.st().map);
        let mut cur = cursor;
        let mut suspects = Vec::new();
        for (e, nodes) in epochs {
            let mut s = if e == cursor.0 { cursor.1 } else { 1 };
            let mut partial: VecDeque<u64> = VecDeque::new();
            while let Some(d) = self.sh.fetch_segment_on(e, s, &nodes).await {
                if d.summary.kind == KIND_DATA {
                    apply_summary(&mut map, &d.summary);
                    if d.present < width {
                        partial.push_back(s);
                    }
                }
                s += 1;
            }
            suspects.extend(partial.into_iter().filter(|&p| p + WINDOW as u64 >= s).map(|p| (e, p)));
            cur = (e, s);
        }
        let mut st = self.st();
        st.map = map;
        st.cursor = cur;
        Ok(suspects)
    }

    async fn load_checkpoint(&self, epochs: &[(u64, Vec<u32>)], c: &MapCheckpoint) -> Result<ExtentMap, ClientError> {
        let ino = self.sh.ino;
        let nodes = epochs.iter().find(|e| e.0 == c.epoch).map(|e| e.1.clone()).unwrap_or_default();
        let mut bytes = Vec::with_capacity(c.bytes as usize);
        for s in c.first_seg..c.first_seg + c.nsegs {
            let d = self
                .sh
                .fetch_segment_on(c.epoch, s, &nodes)
                .await
                .ok_or_else(|| ClientError::Meta(format!("volume {ino}: map checkpoint segment {}/{} unreadable", c.epoch, s)))?;
            if d.summary.kind != KIND_MAP {
                return Err(ClientError::Meta(format!("volume {ino}: segment {}/{} is not a map segment", c.epoch, s)));
            }
            for slot in d.summary.sum_blocks as usize..d.summary.slots as usize {
                bytes.extend_from_slice(d.slot(slot));
            }
        }
        bytes.truncate(c.bytes as usize);
        ExtentMap::decode(&bytes).ok_or_else(|| ClientError::Meta(format!("volume {ino}: map checkpoint corrupt")))
    }

    /// Re-read the volume's state: as the writer, everything from the latest
    /// checkpoint (and future writes start a new epoch); as a reader, just
    /// segments written since the last look (everything, if there is a newer
    /// checkpoint). Does nothing while writes are buffered or in flight.
    ///
    /// Becoming the writer ends with a checkpoint: a **fence**. A previous
    /// writer that crashed may have had segments in flight whose shards
    /// still arrive after our replay stopped at the gap they left. A later
    /// replay that started before our epoch would apply them, and blocks
    /// we never wrote would change. Replays start at the newest checkpoint,
    /// so after the fence they never look at those epochs again.
    pub async fn reload(&mut self, as_writer: bool) -> Result<(), ClientError> {
        {
            let st = self.st();
            if !st.pend.is_empty() || !st.pend_holes.is_empty() || !st.cuts.is_empty() {
                return Ok(());
            }
        }
        if as_writer {
            let suspects = self.replay_all().await?;
            {
                let mut st = self.st();
                st.writer = None;
                st.is_writer = true;
            }
            self.rewrite(&suspects).await?;
            self.checkpoint().await?;
        } else {
            let (size, seg) = self.seglog().await?;
            if seg.checkpoint != self.st().checkpoint {
                return self.replay_all().await.map(|_| ());
            }
            {
                let mut st = self.st();
                st.size = size;
                st.epochs = seg.epochs;
            }
            self.replay_forward().await?;
        }
        Ok(())
    }

    /// Write the blocks still mapped to `segs` again, in fresh segments
    /// (the new writer re-protects what a dead writer left half-written).
    async fn rewrite(&self, segs: &[(u64, u64)]) -> Result<(), ClientError> {
        if segs.is_empty() {
            return Ok(());
        }
        let want: HashSet<(u64, u64)> = segs.iter().copied().collect();
        let runs: Vec<(u64, u64)> = self
            .st()
            .map
            .iter()
            .filter(|(_, _, t)| matches!(t, Target::At { epoch, seg, .. } if want.contains(&(*epoch, *seg))))
            .map(|(s, l, _)| (s, l))
            .collect();
        tracing::info!(ino = self.sh.ino, segments = segs.len(), runs = runs.len(), "re-protecting segments a previous writer left incomplete");
        for (lba, n) in runs {
            let d = self.read_blocks(lba, n).await?;
            self.write(lba * BLOCK as u64, &d).await?;
        }
        self.flush().await
    }

    // -------------------------------------------------------------- reads

    pub async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        self.check_range(off, len)?;
        if len == 0 {
            return Ok(vec![]);
        }
        let first = off / BLOCK as u64;
        let last = (off + len - 1) / BLOCK as u64;
        let mut blocks = self.read_blocks(first, last - first + 1).await?;
        let a = (off - first * BLOCK as u64) as usize;
        if a == 0 && blocks.len() == len as usize {
            return Ok(blocks);
        }
        blocks.drain(..a);
        blocks.truncate(len as usize);
        Ok(blocks)
    }

    /// Whole blocks `[lba, lba + n)`.
    async fn read_blocks(&self, lba: u64, n: u64) -> Result<Vec<u8>, ClientError> {
        let end = lba + n;
        // One consistent snapshot: durable runs, then (newer) cut segments,
        // then (newest) pending blocks and holes.
        let (runs, cuts, pend, holes) = {
            let st = self.st();
            let mut runs: Vec<(u64, u64, Target, Vec<u32>)> = Vec::new();
            for (s, len, t) in st.map.runs(lba, n) {
                if let Some(t @ Target::At { epoch, .. }) = t {
                    let nodes = st.epochs.iter().find(|e| e.0 == epoch).map(|e| e.1.clone()).unwrap_or_default();
                    // Cap the size of one request.
                    let mut at = 0;
                    while at < len {
                        let take = (len - at).min(256);
                        runs.push((s + at, take, t.advance(at), nodes.clone()));
                        at += take;
                    }
                }
            }
            let cuts: Vec<Arc<Cut>> = st
                .cuts
                .iter()
                .filter(|c| {
                    c.holes.iter().any(|&(s, l)| s < end && s + l > lba)
                        || c.lbas.first().is_some_and(|&f| f < end) && c.lbas.last().is_some_and(|&l| l >= lba)
                })
                .cloned()
                .collect();
            let pend: Vec<(u64, Vec<u8>)> = st.pend.range(lba..end).map(|(&b, d)| (b, d.clone())).collect();
            let holes: Vec<(u64, u64)> =
                st.pend_holes.runs(lba, n).into_iter().filter(|r| r.2.is_some()).map(|(s, l, _)| (s, l)).collect();
            (runs, cuts, pend, holes)
        };
        let mut out = vec![0u8; n as usize * BLOCK];
        let mut inflight = FuturesUnordered::new();
        let mut todo = runs.into_iter();
        loop {
            while inflight.len() < READ_PARALLELISM {
                let Some((s, len, t, nodes)) = todo.next() else { break };
                inflight.push(async move { (s, self.sh.read_run(t, len, nodes).await) });
            }
            match inflight.next().await {
                Some((s, r)) => {
                    let bytes = r?;
                    let o = (s - lba) as usize * BLOCK;
                    out[o..o + bytes.len()].copy_from_slice(&bytes);
                }
                None => break,
            }
        }
        for c in &cuts {
            for &(s, l) in &c.holes {
                let (a, b) = (s.max(lba), (s + l).min(end));
                if a < b {
                    out[(a - lba) as usize * BLOCK..(b - lba) as usize * BLOCK].fill(0);
                }
            }
            let from = c.lbas.partition_point(|&b| b < lba);
            for (i, &b) in c.lbas[from..].iter().enumerate().take_while(|(_, &b)| b < end) {
                let o = (b - lba) as usize * BLOCK;
                out[o..o + BLOCK].copy_from_slice(&c.payload[(from + i) * BLOCK..(from + i + 1) * BLOCK]);
            }
        }
        for (s, l) in holes {
            out[(s - lba) as usize * BLOCK..(s + l - lba) as usize * BLOCK].fill(0);
        }
        for (b, d) in pend {
            let o = (b - lba) as usize * BLOCK;
            out[o..o + BLOCK].copy_from_slice(&d);
        }
        Ok(out)
    }

    // ------------------------------------------------------------- writes

    pub async fn write(&self, off: u64, data: &[u8]) -> Result<(), ClientError> {
        self.check_range(off, data.len() as u64)?;
        if data.is_empty() {
            return Ok(());
        }
        let end = off + data.len() as u64;
        let first = off / BLOCK as u64;
        let last = (end - 1) / BLOCK as u64;
        let partial = |b: u64| off > b * BLOCK as u64 || end < (b + 1) * BLOCK as u64;
        // Edge blocks only partly written need their current contents.
        let _rmw = if partial(first) || partial(last) { Some(self.rmw.lock().await) } else { None };
        let mut edges: HashMap<u64, Vec<u8>> = HashMap::new();
        for b in [first, last] {
            if partial(b) && !edges.contains_key(&b) {
                edges.insert(b, self.read_blocks(b, 1).await?);
            }
        }
        {
            let mut st = self.st();
            let mut src = 0usize;
            for b in first..=last {
                let bs = b * BLOCK as u64;
                let (a, e) = ((off.max(bs) - bs) as usize, (end.min(bs + BLOCK as u64) - bs) as usize);
                let mut block = edges.remove(&b).unwrap_or_else(|| vec![0u8; BLOCK]);
                block[a..e].copy_from_slice(&data[src..src + (e - a)]);
                src += e - a;
                st.pend_holes.remove(b, 1);
                st.pend.insert(b, block);
            }
        }
        self.cut_now(false);
        self.throttle().await
    }

    /// Zero a range: whole blocks become holes (no data written), partial
    /// edge blocks are rewritten with zeros.
    pub async fn zero(&self, off: u64, len: u64) -> Result<(), ClientError> {
        self.check_range(off, len)?;
        if len == 0 {
            return Ok(());
        }
        let end = off + len;
        let full_first = off.div_ceil(BLOCK as u64);
        let full_end = end / BLOCK as u64;
        if full_first < full_end {
            {
                let mut st = self.st();
                let doomed: Vec<u64> = st.pend.range(full_first..full_end).map(|(&b, _)| b).collect();
                for b in doomed {
                    st.pend.remove(&b);
                }
                st.pend_holes.insert(full_first, full_end - full_first, Target::Hole);
            }
            // Edges (if any) as ordinary writes.
            let head_end = (full_first * BLOCK as u64).min(end);
            if off < head_end {
                self.write(off, &vec![0; (head_end - off) as usize]).await?;
            }
            let tail_start = (full_end * BLOCK as u64).max(off);
            if tail_start < end {
                self.write(tail_start, &vec![0; (end - tail_start) as usize]).await?;
            }
        } else {
            self.write(off, &vec![0; len as usize]).await?;
        }
        self.cut_now(false);
        self.throttle().await
    }

    /// Cut full segments from the pending blocks (with `all`, everything
    /// pending) and hand them to the log writer. Returns the seq every cut
    /// so far is below.
    fn cut_now(&self, all: bool) -> u64 {
        let mut st = self.st();
        let mut cut_any = false;
        loop {
            let full = st.pend.len() >= self.sh.seal_at || st.pend_holes.len() > 64;
            if (st.pend.is_empty() && st.pend_holes.is_empty()) || (!all && !full) {
                break;
            }
            let c = self.sh.make_cut(&mut st);
            st.cuts.push_back(Arc::new(c));
            cut_any = true;
        }
        let upto = st.next_cut;
        drop(st);
        if cut_any {
            self.ensure_driver();
            self.sh.kick.notify_one();
        }
        upto
    }

    /// Wait until fewer than `MAX_CUTS` segments are queued (backpressure).
    async fn throttle(&self) -> Result<(), ClientError> {
        loop {
            let n = self.sh.progress.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            {
                let st = self.st();
                if let Some(e) = &st.error {
                    return Err(e.clone().into());
                }
                if st.cuts.len() <= MAX_CUTS {
                    return Ok(());
                }
            }
            n.await;
        }
    }

    fn ensure_driver(&self) {
        let mut d = self.driver.lock().unwrap();
        if d.as_ref().is_none_or(|h| h.is_finished()) {
            *d = Some(tokio::spawn(log_writer(self.sh.clone())));
        }
    }

    /// Make every write so far durable.
    pub async fn flush(&self) -> Result<(), ClientError> {
        // A previous failure is retried now.
        if self.st().error.take().is_some() {
            self.sh.kick.notify_one();
        }
        let target = self.cut_now(true);
        loop {
            let n = self.sh.progress.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            {
                let st = self.st();
                if st.applied >= target {
                    return Ok(());
                }
                if let Some(e) = &st.error {
                    return Err(e.clone().into());
                }
            }
            n.await;
        }
    }

    /// Flush, then checkpoint the map if `force` or enough was written since
    /// the last one (bounds replay time for the next writer or reader).
    pub async fn destage(&mut self, force: bool) -> Result<(), ClientError> {
        self.flush().await?;
        let segs = self.st().segs_since_ckpt;
        if segs > 0 && (force || segs >= CKPT_AFTER_SEGS) {
            self.checkpoint().await?;
        }
        Ok(())
    }

    /// Write the block map into the log and record it in metadata. Needs
    /// `&mut self`: no writes run meanwhile, and after the flush the log
    /// writer is idle, so the map segments are the log's next ones.
    pub async fn checkpoint(&mut self) -> Result<(), ClientError> {
        self.flush().await?;
        let bytes = self.st().map.encode();
        let per_seg = (self.sh.max_slots - 1) * BLOCK;
        let nsegs = bytes.len().div_ceil(per_seg).max(1) as u64;
        let sh = &self.sh;
        'attempt: for _ in 0..WRITE_ATTEMPTS {
            // All of a checkpoint's segments go in one epoch.
            let room = sh.st.lock().unwrap().writer.as_ref().is_some_and(|w| w.next_seg + nsegs - 1 <= SEGS_PER_EPOCH);
            if !room {
                sh.open_epoch().await?;
            }
            let mut first: Option<(u64, u64)> = None;
            for (i, part) in bytes.chunks(per_seg).enumerate() {
                let mut p = part.to_vec();
                p.resize(part.len().div_ceil(BLOCK) * BLOCK, 0);
                let (epoch, seg) = sh.write_segment(KIND_MAP, &[], &p, bytes.len() as u64).await?;
                let (e0, s0) = *first.get_or_insert((epoch, seg));
                if epoch != e0 || seg != s0 + i as u64 {
                    continue 'attempt; // a failure moved us to a new epoch: start over
                }
            }
            let (epoch, first_seg) = first.expect("at least one map segment");
            let ckpt = MapCheckpoint { epoch, first_seg, nsegs, bytes: bytes.len() as u64 };
            sh.meta.map_checkpoint(sh.ino, ckpt).await?;
            let mut st = sh.st.lock().unwrap();
            st.checkpoint = Some(ckpt);
            st.segs_since_ckpt = 0;
            return Ok(());
        }
        Err(ClientError::Meta(format!("volume {}: could not write a map checkpoint", sh.ino)))
    }

    /// Distinct nodes holding this volume's segments (diagnostics, tests).
    pub fn nodes_used(&self) -> HashSet<u32> {
        self.st().epochs.iter().flat_map(|(_, n)| n.iter().copied()).collect()
    }
}

impl Shared {
    /// Read and decode a whole segment (needs any `k` of its shards).
    async fn fetch_segment_on(&self, epoch: u64, seg: u64, nodes: &[u32]) -> Option<Decoded> {
        fetch_segment_on(&self.data, self.ino, self.k, self.m, epoch, seg, nodes, None).await
    }

    /// `len` consecutive slots of one segment: range reads of just those
    /// blocks from each shard involved; the whole segment (reconstructed)
    /// if any shard can't answer.
    async fn read_run(&self, t: Target, len: u64, nodes: Vec<u32>) -> Result<Vec<u8>, ClientError> {
        let Target::At { epoch, seg, slot } = t else { return Ok(vec![0; len as usize * BLOCK]) };
        let unreadable = || ClientError::Unreadable { stripe: SEG_STRIPE | epoch, got: 0, needed: self.k };
        if nodes.len() != self.k + self.m {
            return Err(unreadable());
        }
        let k = self.k;
        let (s0, n) = (slot as usize, len as usize);
        // Per shard: first row and row count covering slots s0..s0+n.
        let mut per_shard: Vec<(usize, usize, usize)> = Vec::new(); // (shard, first row, rows)
        for i in 0..k {
            let first_slot = (s0..s0 + n).find(|s| s % k == i);
            if let Some(fs) = first_slot {
                let last_slot = (s0..s0 + n).rev().find(|s| s % k == i).unwrap();
                per_shard.push((i, fs / k, last_slot / k - fs / k + 1));
            }
        }
        let got = futures::future::join_all(per_shard.iter().map(|&(i, row, rows)| {
            let c = seg_chunk(self.ino, epoch, seg, i);
            let node = nodes[i];
            async move { self.data.get_shard_range(node, &c, row as u32, rows as u32).await }
        }))
        .await;
        let mut out = vec![0u8; n * BLOCK];
        if got.iter().all(|g| g.as_ref().is_some_and(|d| d.len() % BLOCK == 0)) {
            let by_shard: HashMap<usize, (usize, &Vec<u8>)> =
                per_shard.iter().zip(got.iter()).map(|(&(i, row, _), g)| (i, (row, g.as_ref().unwrap()))).collect();
            let mut ok = true;
            for s in s0..s0 + n {
                let (row0, d) = by_shard[&(s % k)];
                let o = (s / k - row0) * BLOCK;
                match d.get(o..o + BLOCK) {
                    Some(b) => out[(s - s0) * BLOCK..(s - s0 + 1) * BLOCK].copy_from_slice(b),
                    None => ok = false,
                }
            }
            if ok {
                return Ok(out);
            }
        }
        // Degraded: rebuild the segment from any k shards.
        let d = self.fetch_segment_on(epoch, seg, &nodes).await.ok_or_else(unreadable)?;
        if s0 + n > d.summary.slots as usize {
            return Err(unreadable());
        }
        for s in s0..s0 + n {
            out[(s - s0) * BLOCK..(s - s0 + 1) * BLOCK].copy_from_slice(d.slot(s));
        }
        Ok(out)
    }

    /// Take one segment's worth of pending holes and blocks (holes first:
    /// they take summary space only; then data runs in LBA order).
    fn make_cut(&self, st: &mut State) -> Cut {
        let mut entries: Vec<Entry> = Vec::new();
        let mut holes = Vec::new();
        let pend_holes: Vec<(u64, u64)> = st.pend_holes.iter().map(|(s, l, _)| (s, l)).collect();
        'holes: for (s, l) in pend_holes {
            // A huge hole is split into runs of u32 blocks.
            let mut at = 0;
            while at < l {
                let c = (l - at).min(u32::MAX as u64);
                if summary_blocks(entries.len() + 1) + 1 > self.max_slots {
                    break 'holes;
                }
                entries.push(Entry { lba: s + at, count: c as u32, hole: true });
                holes.push((s + at, c));
                at += c;
            }
        }
        let mut lbas: Vec<u64> = Vec::new();
        for &b in st.pend.keys() {
            let new_run = lbas.last().is_none_or(|&p| p + 1 != b);
            let ents = entries.len() + usize::from(new_run);
            if summary_blocks(ents) + lbas.len() + 1 > self.max_slots {
                break;
            }
            if new_run {
                entries.push(Entry { lba: b, count: 1, hole: false });
            } else {
                entries.last_mut().unwrap().count += 1;
            }
            lbas.push(b);
        }
        let mut payload = Vec::with_capacity(lbas.len() * BLOCK);
        for b in &lbas {
            payload.extend_from_slice(&st.pend.remove(b).expect("pending block"));
        }
        for &(s, c) in &holes {
            st.pend_holes.remove(s, c);
        }
        let seq = st.next_cut;
        st.next_cut += 1;
        Cut { seq, entries, lbas, payload, holes }
    }

    /// Where the next segment goes (reserving it): the current epoch, or a
    /// new one.
    async fn next_position(&self) -> Result<(u64, u64, Vec<u32>), ClientError> {
        {
            let mut st = self.st.lock().unwrap();
            if let Some(w) = st.writer.as_mut() {
                if w.next_seg <= SEGS_PER_EPOCH {
                    w.next_seg += 1;
                    return Ok((w.epoch, w.next_seg - 1, w.nodes.clone()));
                }
            }
        }
        self.open_epoch().await?;
        let mut st = self.st.lock().unwrap();
        let w = st.writer.as_mut().expect("epoch just opened");
        w.next_seg += 1;
        Ok((w.epoch, w.next_seg - 1, w.nodes.clone()))
    }

    async fn open_epoch(&self) -> Result<(), ClientError> {
        let width = self.k + self.m;
        let (guess, avoid) = {
            let mut st = self.st.lock().unwrap();
            st.avoid.retain(|_, t| t.elapsed() < AVOID);
            (st.epochs.last().map_or(1, |e| e.0 + 1), st.avoid.keys().copied().collect::<HashSet<u32>>())
        };
        let sid = StripeId { inode: self.ino, stripe: SEG_STRIPE | guess };
        let mut nodes: Vec<u32> = self.data.up_candidates(sid).into_iter().filter(|n| !avoid.contains(n)).collect();
        if nodes.len() < width {
            // Not enough unblemished nodes: allow recently failed ones again.
            nodes = self.data.up_candidates(sid);
        }
        if nodes.len() < width {
            return Err(ClientError::WriteQuorum { stripe: SEG_STRIPE, acked: nodes.len(), needed: width });
        }
        nodes.truncate(width);
        let inode = self.meta.epoch_start(self.ino, nodes.clone()).await?.inode.ok_or(ClientError::Fs(FsError::NotFound))?;
        let seg = inode.seg.ok_or(ClientError::Fs(FsError::Invalid))?;
        let (epoch, recorded) = seg.epochs.last().cloned().ok_or(ClientError::Fs(FsError::Invalid))?;
        if recorded != nodes {
            return Err(ClientError::Meta("epoch raced with another writer".into()));
        }
        let mut st = self.st.lock().unwrap();
        st.epochs = seg.epochs;
        st.writer = Some(Writer { epoch, nodes, next_seg: 1 });
        Ok(())
    }

    /// Store one segment's shards at (epoch, seg) on `nodes`. Err: the
    /// nodes that failed.
    async fn put_segment(&self, nodes: &[u32], epoch: u64, seg: u64, kind: u8, entries: &[Entry], payload: &[u8], map_bytes: u64) -> Result<(), Vec<u32>> {
        let sum_blocks = summary_blocks(entries.len());
        let summary = Summary {
            kind,
            epoch,
            seg,
            slots: (sum_blocks + payload.len() / BLOCK) as u32,
            sum_blocks: sum_blocks as u32,
            map_bytes,
            entries: entries.to_vec(),
        };
        let mut slots = encode_summary(self.ino, &summary);
        slots.extend_from_slice(payload);
        let shards = encode_segment(self.k, self.m, &slots).map_err(|_| nodes.to_vec())?;
        let puts = futures::future::join_all(shards.into_iter().enumerate().map(|(i, sh)| {
            let c = seg_chunk(self.ino, epoch, seg, i);
            let node = nodes[i];
            async move { (node, self.data.put_shard(node, &c, sh).await) }
        }))
        .await;
        let failed: Vec<u32> = puts.iter().filter(|(_, ok)| !ok).map(|(n, _)| *n).collect();
        if failed.is_empty() {
            Ok(())
        } else {
            Err(failed)
        }
    }

    /// Write one segment directly (map checkpoints, with the log writer
    /// idle), retrying in a fresh epoch if any shard write fails.
    async fn write_segment(&self, kind: u8, entries: &[Entry], payload: &[u8], map_bytes: u64) -> Result<(u64, u64), ClientError> {
        let mut last_err = None;
        for _ in 0..WRITE_ATTEMPTS {
            let (epoch, seg, nodes) = self.next_position().await?;
            match self.put_segment(&nodes, epoch, seg, kind, entries, payload, map_bytes).await {
                Ok(()) => return Ok((epoch, seg)),
                Err(failed) => {
                    tracing::warn!(ino = self.ino, epoch, seg, ?failed, "segment write failed; moving to a new epoch");
                    last_err = Some(self.abandon_epoch(epoch, &failed));
                }
            }
        }
        Err(last_err.expect("at least one attempt"))
    }

    /// A segment write in `epoch` failed on `failed`: avoid those nodes for
    /// a while and start a new epoch for the next segment.
    fn abandon_epoch(&self, epoch: u64, failed: &[u32]) -> ClientError {
        let mut st = self.st.lock().unwrap();
        let now = Instant::now();
        for n in failed {
            st.avoid.insert(*n, now);
        }
        if st.writer.as_ref().is_some_and(|w| w.epoch == epoch) {
            st.writer = None;
        }
        let width = self.k + self.m;
        ClientError::WriteQuorum { stripe: SEG_STRIPE | epoch, acked: width.saturating_sub(failed.len()), needed: width }
    }

    /// Move durable cuts into the map, in log order, as far as they go.
    fn apply_done(&self, done: &mut BTreeMap<u64, (u64, u64)>) {
        let mut st = self.st.lock().unwrap();
        let mut moved = false;
        while let Some((epoch, seg)) = done.remove(&st.applied) {
            let c = st.cuts.pop_front().expect("a cut for every applied seq");
            debug_assert_eq!(c.seq, st.applied);
            let sum_blocks = summary_blocks(c.entries.len());
            let summary = Summary {
                kind: KIND_DATA,
                epoch,
                seg,
                slots: (sum_blocks + c.lbas.len()) as u32,
                sum_blocks: sum_blocks as u32,
                map_bytes: 0,
                entries: c.entries.clone(),
            };
            apply_summary(&mut st.map, &summary);
            st.applied += 1;
            st.segs_since_ckpt += 1;
            moved = true;
        }
        drop(st);
        if moved {
            self.progress.notify_waiters();
        }
    }

    fn fail(&self, e: LogError) {
        self.st.lock().unwrap().error = Some(e);
        self.progress.notify_waiters();
    }
}

/// The log writer: writes cut segments in order, up to `WINDOW` at once
/// (each shard put runs on its own task, so encoding runs in parallel too),
/// and applies them to the map in order. See `SegVolume`.
async fn log_writer(sh: Arc<Shared>) {
    let mut inflight: tokio::task::JoinSet<(u64, u64, u64, Result<(), Vec<u32>>)> = tokio::task::JoinSet::new();
    // Durable but waiting for an earlier cut: seq -> (epoch, segment).
    let mut done: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut next_issue: Option<u64> = None;
    let mut attempts: HashMap<u64, usize> = HashMap::new();
    loop {
        // Issue cuts in order while there's room in the window.
        while inflight.len() < WINDOW {
            let cut = {
                let st = sh.st.lock().unwrap();
                if st.error.is_some() {
                    break;
                }
                let ni = *next_issue.get_or_insert(st.applied);
                st.cuts.get((ni - st.applied) as usize).cloned()
            };
            let Some(cut) = cut else { break };
            match sh.next_position().await {
                Ok((epoch, seg, nodes)) => {
                    let sh = sh.clone();
                    next_issue = Some(cut.seq + 1);
                    inflight.spawn(async move {
                        let r = sh.put_segment(&nodes, epoch, seg, KIND_DATA, &cut.entries, &cut.payload, 0).await;
                        (cut.seq, epoch, seg, r)
                    });
                }
                Err(e) => {
                    tracing::warn!(ino = sh.ino, error = %e, "segment log: cannot open an epoch");
                    // Retry from this cut when the error is cleared.
                    next_issue = Some(cut.seq);
                    if inflight.is_empty() {
                        sh.fail(e.into());
                    }
                    break;
                }
            }
        }
        if inflight.is_empty() {
            let n = sh.kick.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            let idle = {
                let st = sh.st.lock().unwrap();
                let ni = next_issue.unwrap_or(st.applied);
                st.error.is_some() || st.applied + st.cuts.len() as u64 <= ni
            };
            if idle {
                n.await;
            }
            continue;
        }
        let Some(Ok((seq, epoch, seg, r))) = inflight.join_next().await else {
            sh.fail(LogError::Other("segment write task failed".into()));
            return;
        };
        let failed = match r {
            Ok(()) => {
                done.insert(seq, (epoch, seg));
                sh.apply_done(&mut done);
                continue;
            }
            Err(f) => f,
        };
        // A segment failed: let the rest finish, keep what precedes the
        // first failure, and write that one and everything after it again
        // in a new epoch.
        let (mut first_fail, mut fail_epoch, mut nodes_failed) = (seq, epoch, failed);
        while let Some(j) = inflight.join_next().await {
            let Ok((s, e, g, r)) = j else { continue };
            match r {
                Ok(()) => {
                    done.insert(s, (e, g));
                }
                Err(f) => {
                    if s < first_fail {
                        (first_fail, fail_epoch) = (s, e);
                    }
                    nodes_failed.extend(f);
                }
            }
        }
        done.retain(|&s, _| s < first_fail);
        sh.apply_done(&mut done);
        tracing::warn!(ino = sh.ino, epoch = fail_epoch, seq = first_fail, failed = ?nodes_failed, "segment write failed; rewriting from it in a new epoch");
        let err = sh.abandon_epoch(fail_epoch, &nodes_failed);
        // Positions past the failure in any epoch are abandoned too.
        sh.st.lock().unwrap().writer = None;
        next_issue = Some(first_fail);
        let a = attempts.entry(first_fail).or_insert(0);
        *a += 1;
        if *a >= WRITE_ATTEMPTS {
            attempts.remove(&first_fail);
            sh.fail(err.into());
        }
    }
}

/// Apply a data segment's summary to a map: data runs take consecutive
/// slots after the summary; hole runs map to zeros.
fn apply_summary(map: &mut ExtentMap, s: &Summary) {
    let mut slot = s.sum_blocks;
    for e in &s.entries {
        if e.hole {
            map.insert(e.lba, e.count as u64, Target::Hole);
        } else {
            map.insert(e.lba, e.count as u64, Target::At { epoch: s.epoch, seg: s.seg, slot });
            slot += e.count;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(e: u64, s: u64, sl: u32) -> Target {
        Target::At { epoch: e, seg: s, slot: sl }
    }

    #[test]
    fn extent_map_overwrites_split_and_merge() {
        let mut m = ExtentMap::default();
        m.insert(0, 100, at(1, 1, 1));
        assert_eq!(m.len(), 1);
        m.insert(10, 5, at(1, 2, 1));
        assert_eq!(m.get(9), Some(at(1, 1, 10)));
        assert_eq!(m.get(10), Some(at(1, 2, 1)));
        assert_eq!(m.get(14), Some(at(1, 2, 5)));
        assert_eq!(m.get(15), Some(at(1, 1, 16)), "tail keeps its slot offset");
        assert_eq!(m.len(), 3);
        // Contiguous appends merge.
        m.insert(100, 10, at(1, 1, 101));
        assert_eq!(m.len(), 3, "continues the run ending at 100");
        m.insert(0, 200, Target::Hole);
        assert_eq!(m.len(), 1);
        assert_eq!(m.runs(195, 10), vec![(195, 5, Some(Target::Hole)), (200, 5, None)]);
        m.remove(50, 10);
        assert_eq!(m.runs(45, 20), vec![(45, 5, Some(Target::Hole)), (50, 10, None), (60, 5, Some(Target::Hole))]);
        let enc = m.encode();
        assert_eq!(ExtentMap::decode(&enc), Some(m.clone()));
        let mut bad = enc.clone();
        bad[20] ^= 1;
        assert_eq!(ExtentMap::decode(&bad), None);
    }

    #[test]
    fn extent_map_matches_a_naive_model() {
        let mut m = ExtentMap::default();
        let mut naive: Vec<Option<Target>> = vec![None; 300];
        let mut x = 12345u64;
        let mut rnd = |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        for step in 0..3000u64 {
            let lba = rnd(280);
            let n = 1 + rnd(20).min(299 - lba);
            match rnd(3) {
                0 => {
                    m.remove(lba, n);
                    for i in lba..lba + n {
                        naive[i as usize] = None;
                    }
                }
                1 => {
                    m.insert(lba, n, Target::Hole);
                    for i in lba..lba + n {
                        naive[i as usize] = Some(Target::Hole);
                    }
                }
                _ => {
                    let t = at(1 + step / 100, step, rnd(50) as u32);
                    m.insert(lba, n, t);
                    for i in lba..lba + n {
                        naive[i as usize] = Some(t.advance(i - lba));
                    }
                }
            }
        }
        for (i, want) in naive.iter().enumerate() {
            assert_eq!(m.get(i as u64), *want, "block {i}");
        }
        let flat: Vec<Option<Target>> =
            m.runs(0, 300).into_iter().flat_map(|(_, l, t)| (0..l).map(move |j| t.map(|t| t.advance(j)))).collect();
        assert_eq!(flat, naive);
    }

    #[test]
    fn summary_roundtrip_and_segment_layout() {
        let s = Summary {
            kind: KIND_DATA,
            epoch: 3,
            seg: 9,
            slots: 5,
            sum_blocks: 1,
            map_bytes: 0,
            entries: vec![Entry { lba: 7, count: 3, hole: false }, Entry { lba: 100, count: 1 << 20, hole: true }],
        };
        let b = encode_summary(42, &s);
        assert_eq!(decode_summary(42, 3, 9, &b), Some(s.clone()));
        assert_eq!(decode_summary(42, 3, 8, &b), None, "names another segment");
        assert_eq!(decode_summary(43, 3, 9, &b), None);
        // 6 slots over 4 shards: rows = 2; shard 0,1 two blocks, 2,3 one.
        let slots: Vec<u8> = (0..6).flat_map(|i| vec![i as u8 + 1; BLOCK]).collect();
        let sh = encode_segment(4, 2, &slots).unwrap();
        assert_eq!(sh.iter().map(|s| s.len() / BLOCK).collect::<Vec<_>>(), vec![2, 2, 1, 1, 2, 2]);
        assert_eq!(sh[0][0], 1);
        assert_eq!(sh[0][BLOCK], 5, "slot 4 is shard 0 row 1");
        assert_eq!(sh[3][0], 4);
        // One slot: data shards 1..3 empty, parity one block.
        let sh = encode_segment(4, 2, &vec![9u8; BLOCK]).unwrap();
        assert_eq!(sh.iter().map(|s| s.len() / BLOCK).collect::<Vec<_>>(), vec![1, 0, 0, 0, 1, 1]);
    }
}
