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
use owfs_meta::fs::{FsError, MapCheckpoint, SegLog, NO_NODE, SEG_STRIPE};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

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
const AVOID: Duration = Duration::from_secs(15);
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
    if fetched.iter().filter(|s| s.is_some()).count() < k {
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
    let mut d = Decoded { summary: Summary { kind: 0, epoch, seg, slots: 0, sum_blocks: 0, map_bytes: 0, entries: vec![] }, k, rows, data };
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

struct Writer {
    epoch: u64,
    nodes: Vec<u32>,
    next_seg: u64,
}

/// A segment-log volume: open as a reader (replayed map, refreshed from the
/// log) and turned into the writer by `reload(true)` under the write lease.
pub struct SegVolume {
    meta: MetaClient,
    data: Client,
    ino: u64,
    k: usize,
    m: usize,
    /// Most slots in one segment (k × blocks per shard).
    max_slots: usize,
    size: u64,
    epochs: Vec<(u64, Vec<u32>)>,
    map: ExtentMap,
    /// Next (epoch, segment) replay looks at.
    cursor: (u64, u64),
    writer: Option<Writer>,
    is_writer: bool,
    /// Opened as a read-only view of this snapshot.
    snapshot: Option<String>,
    /// Epochs each snapshot's map points into (snapshots never change).
    pin_cache: std::sync::Mutex<HashMap<(String, u64, u64), HashSet<u64>>>,
    /// Written but not yet in a segment: LBA -> block.
    pend: BTreeMap<u64, Vec<u8>>,
    /// Zeroed but not yet in a segment (always disjoint from `pend`).
    pend_holes: ExtentMap,
    avoid: HashMap<u32, Instant>,
    /// Sealed epochs (epoch, last segment), from metadata.
    sealed: Vec<(u64, u64)>,
    /// The epoch this writer last wrote in and its last segment, recorded as
    /// sealed when the next epoch starts.
    to_seal: Option<(u64, u64)>,
    /// Epochs the cleaner freed in metadata, waiting out a grace period
    /// before their chunks are deleted (readers elsewhere may still have
    /// them mapped until they refresh): (freed at, epoch, last seg, nodes).
    doomed: Vec<(Instant, u64, u64, Vec<u32>)>,
    segs_since_ckpt: u64,
    checkpoint: Option<MapCheckpoint>,
    /// Pending blocks that trigger writing a segment.
    seal_at: usize,
}

impl SegVolume {
    /// Open a segment-log volume (as a reader: the map is replayed).
    pub async fn open(meta: MetaClient, data: Client, ino: u64) -> Result<Self, ClientError> {
        let l = *data.layout();
        let mut v = Self {
            meta,
            ino,
            k: l.data_shards(),
            m: l.parity_shards(),
            max_slots: l.data_shards() * (l.chunk_size() / BLOCK),
            data,
            size: 0,
            epochs: vec![],
            map: ExtentMap::default(),
            cursor: (0, 1),
            writer: None,
            is_writer: false,
            pend: BTreeMap::new(),
            pend_holes: ExtentMap::default(),
            avoid: HashMap::new(),
            sealed: vec![],
            snapshot: None,
            pin_cache: Default::default(),
            to_seal: None,
            doomed: Vec::new(),
            segs_since_ckpt: 0,
            checkpoint: None,
            seal_at: 0,
        };
        v.seal_at = v.max_slots - 1;
        v.replay_all().await?;
        Ok(v)
    }

    /// The volume grew (online resize): new blocks read as zeros.
    pub fn adopt_size(&mut self, size: u64) {
        if self.snapshot.is_none() && size > self.size {
            self.size = size;
        }
    }

    pub fn ino(&self) -> u64 {
        self.ino
    }
    pub fn size(&self) -> u64 {
        self.size
    }
    /// Blocks written but not yet in a durable segment, or segments not yet
    /// covered by a checkpoint.
    pub fn dirty(&self) -> bool {
        !self.pend.is_empty() || !self.pend_holes.is_empty() || self.segs_since_ckpt > 0
    }
    /// Extents in the block map (memory use; fragmentation).
    pub fn map_extents(&self) -> usize {
        self.map.len()
    }

    /// Open snapshot `name` read-only: the map it pinned, nothing replayed.
    pub async fn open_snapshot(meta: MetaClient, data: Client, ino: u64, name: &str) -> Result<Self, ClientError> {
        let mut v = Self::open(meta, data, ino).await?;
        let (_, seg) = v.seglog().await?;
        let snap = seg.snapshot(name).cloned().ok_or(ClientError::Fs(FsError::NotFound))?;
        v.map = v.load_checkpoint(&snap.ckpt).await?;
        v.size = snap.size;
        v.snapshot = Some(name.to_string());
        Ok(v)
    }

    pub fn read_only(&self) -> bool {
        self.snapshot.is_some()
    }

    fn check_writable(&self) -> Result<(), ClientError> {
        match &self.snapshot {
            Some(s) => Err(ClientError::ReadOnly(s.clone())),
            None => Ok(()),
        }
    }

    /// Take snapshot `name` of everything written so far (writer only):
    /// flush, checkpoint the map, and pin that checkpoint in metadata.
    pub async fn snapshot(&mut self, name: &str) -> Result<(), ClientError> {
        self.check_writable()?;
        if !self.is_writer {
            return Err(ClientError::Meta("snapshot needs the writer (hold the write lease)".into()));
        }
        self.checkpoint().await?;
        let ckpt = self.checkpoint.expect("just checkpointed");
        self.meta.seg_snapshot(self.ino, name, ckpt, self.size).await
    }

    /// Make the volume's contents those of snapshot `name` again (writer
    /// only). Blocks written since become garbage for the cleaner. Rolling
    /// back across a shrink isn't supported (volumes only grow).
    pub async fn rollback(&mut self, name: &str) -> Result<(), ClientError> {
        self.check_writable()?;
        if !self.is_writer {
            return Err(ClientError::Meta("rollback needs the writer (hold the write lease)".into()));
        }
        self.flush().await?;
        let (_, seg) = self.seglog().await?;
        let snap = seg.snapshot(name).cloned().ok_or(ClientError::Fs(FsError::NotFound))?;
        if snap.size > self.size {
            return Err(ClientError::Meta(format!("volume {}: snapshot {name} is larger than the volume", self.ino)));
        }
        self.map = self.load_checkpoint(&snap.ckpt).await?;
        // Blocks the volume grew by after the snapshot read as zeros.
        self.checkpoint().await
    }

    /// Epochs any snapshot still needs: its checkpoint's epoch and every
    /// epoch its map points into.
    async fn pinned_epochs(&self) -> Result<HashSet<u64>, ClientError> {
        let (_, seg) = self.seglog().await?;
        let mut pinned = HashSet::new();
        for s in &seg.snapshots {
            pinned.insert(s.ckpt.epoch);
            let key = (s.name.clone(), s.ckpt.epoch, s.ckpt.first_seg);
            let cached = self.pin_cache.lock().unwrap().get(&key).cloned();
            let epochs = match cached {
                Some(e) => e,
                None => {
                    let m = self.load_checkpoint(&s.ckpt).await?;
                    let e: HashSet<u64> = m
                        .iter()
                        .filter_map(|(_, _, t)| match t {
                            Target::At { epoch, .. } => Some(epoch),
                            Target::Hole => None,
                        })
                        .collect();
                    self.pin_cache.lock().unwrap().insert(key, e.clone());
                    e
                }
            };
            pinned.extend(epochs);
        }
        Ok(pinned)
    }

    fn check_range(&self, off: u64, len: u64) -> Result<(), ClientError> {
        if off.checked_add(len).is_none_or(|end| end > self.size) {
            return Err(ClientError::OutOfRange { off, len, size: self.size });
        }
        Ok(())
    }

    async fn seglog(&self) -> Result<(u64, SegLog), ClientError> {
        let i = self.meta.inode(self.ino).await?;
        let seg = i.seg.ok_or_else(|| ClientError::Meta(format!("inode {} is not a segment volume", self.ino)))?;
        Ok((i.size, seg))
    }

    // ------------------------------------------------------------ replay

    async fn replay_all(&mut self) -> Result<(), ClientError> {
        let (size, seg) = self.seglog().await?;
        self.size = size;
        self.epochs = seg.epochs;
        self.sealed = seg.sealed;
        self.checkpoint = seg.checkpoint;
        self.map = ExtentMap::default();
        self.cursor = match seg.checkpoint {
            Some(c) => {
                self.map = self.load_checkpoint(&c).await?;
                (c.epoch, c.first_seg + c.nsegs)
            }
            None => (self.epochs.first().map_or(0, |e| e.0), 1),
        };
        self.replay_forward().await
    }

    /// Apply every segment from the cursor on.
    async fn replay_forward(&mut self) -> Result<(), ClientError> {
        let epochs: Vec<u64> = self.epochs.iter().map(|e| e.0).filter(|&e| e >= self.cursor.0).collect();
        for e in epochs {
            let mut s = if e == self.cursor.0 { self.cursor.1 } else { 1 };
            let last = self.sealed.iter().find(|(x, _)| *x == e).map(|(_, n)| *n);
            loop {
                if last.is_some_and(|n| s > n) {
                    break; // a sealed epoch ends exactly here
                }
                match self.fetch_segment(e, s).await {
                    Some(d) => {
                        if d.summary.kind == KIND_DATA {
                            apply_summary(&mut self.map, &d.summary);
                        }
                        s += 1;
                    }
                    // Inside a sealed epoch every segment was written: one
                    // that won't decode lost more than m shards. Say so
                    // instead of letting its blocks read as zeros.
                    None if last.is_some() => {
                        return Err(ClientError::Meta(format!(
                            "volume {}: epoch {e} segment {s} is unreadable (more than {} shards lost); data loss",
                            self.ino, self.m
                        )))
                    }
                    None => break, // the open epoch's unacknowledged tail
                }
            }
            self.cursor = (e, s);
        }
        Ok(())
    }

    async fn load_checkpoint(&self, c: &MapCheckpoint) -> Result<ExtentMap, ClientError> {
        let mut bytes = Vec::with_capacity(c.bytes as usize);
        for s in c.first_seg..c.first_seg + c.nsegs {
            let d = self.fetch_segment(c.epoch, s).await.ok_or_else(|| {
                ClientError::Meta(format!("volume {}: map checkpoint segment {}/{} unreadable", self.ino, c.epoch, s))
            })?;
            if d.summary.kind != KIND_MAP {
                return Err(ClientError::Meta(format!("volume {}: segment {}/{} is not a map segment", self.ino, c.epoch, s)));
            }
            for slot in d.summary.sum_blocks as usize..d.summary.slots as usize {
                bytes.extend_from_slice(d.slot(slot));
            }
        }
        bytes.truncate(c.bytes as usize);
        ExtentMap::decode(&bytes).ok_or_else(|| ClientError::Meta(format!("volume {}: map checkpoint corrupt", self.ino)))
    }

    /// Re-read the volume's state: as the writer, everything from the latest
    /// checkpoint (and future writes start a new epoch); as a reader, just
    /// segments written since the last look.
    pub async fn reload(&mut self, as_writer: bool) -> Result<(), ClientError> {
        if self.snapshot.is_some() {
            return Ok(()); // a snapshot never changes
        }
        if !self.pend.is_empty() || !self.pend_holes.is_empty() {
            return Ok(());
        }
        if as_writer {
            self.replay_all().await?;
            self.writer = None;
            // The previous writer's epoch ends at what replay could read.
            self.to_seal = self
                .epochs
                .last()
                .filter(|(e, _)| self.sealed.iter().all(|(x, _)| x != e))
                .map(|(e, _)| (*e, if self.cursor.0 == *e { self.cursor.1 - 1 } else { 0 }));
            self.is_writer = true;
            self.segs_since_ckpt = 0;
        } else {
            let (size, seg) = self.seglog().await?;
            // The cleaner freed an epoch our map may point into: start over.
            if self.epochs.iter().any(|(e, _)| seg.nodes(*e).is_none()) {
                return self.replay_all().await;
            }
            self.size = size;
            self.epochs = seg.epochs;
            self.sealed = seg.sealed;
            self.replay_forward().await?;
        }
        Ok(())
    }

    fn nodes(&self, epoch: u64) -> Option<&[u32]> {
        self.epochs.iter().find(|(e, _)| *e == epoch).map(|(_, n)| n.as_slice())
    }

    /// Read and decode a whole segment (needs any `k` of its shards).
    async fn fetch_segment(&self, epoch: u64, seg: u64) -> Option<Decoded> {
        let nodes = self.nodes(epoch)?.to_vec();
        fetch_segment_on(&self.data, self.ino, self.k, self.m, epoch, seg, &nodes, None).await
    }

    // -------------------------------------------------------------- reads

    pub async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        self.check_range(off, len)?;
        if len == 0 {
            return Ok(vec![]);
        }
        let first = off / BLOCK as u64;
        let last = (off + len - 1) / BLOCK as u64;
        let blocks = self.read_blocks(first, last - first + 1).await?;
        let a = (off - first * BLOCK as u64) as usize;
        Ok(blocks[a..a + len as usize].to_vec())
    }

    /// Whole blocks `[lba, lba + n)`.
    async fn read_blocks(&self, lba: u64, n: u64) -> Result<Vec<u8>, ClientError> {
        let mut out = vec![0u8; n as usize * BLOCK];
        // Durable blocks, run by run, in parallel.
        let mut runs: Vec<(u64, u64, Target)> = Vec::new();
        for (s, len, t) in self.map.runs(lba, n) {
            if let Some(t @ Target::At { .. }) = t {
                // Split runs at segment edges are already separate entries;
                // also cap the size of one request.
                let mut at = 0;
                while at < len {
                    let take = (len - at).min(256);
                    runs.push((s + at, take, t.advance(at)));
                    at += take;
                }
            }
        }
        let mut inflight = FuturesUnordered::new();
        let mut todo = runs.into_iter();
        loop {
            while inflight.len() < READ_PARALLELISM {
                let Some((s, len, t)) = todo.next() else { break };
                inflight.push(async move { (s, self.read_run(t, len).await) });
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
        // Blocks still waiting to be written (newer than anything durable).
        for (&b, data) in self.pend.range(lba..lba + n) {
            let o = (b - lba) as usize * BLOCK;
            out[o..o + BLOCK].copy_from_slice(data);
        }
        for (s, len, t) in self.pend_holes.runs(lba, n) {
            if t.is_some() {
                let o = (s - lba) as usize * BLOCK;
                out[o..o + len as usize * BLOCK].fill(0);
            }
        }
        Ok(out)
    }

    /// `len` consecutive slots of one segment: range reads of just those
    /// blocks from each shard involved; the whole segment (reconstructed)
    /// if any shard can't answer.
    async fn read_run(&self, t: Target, len: u64) -> Result<Vec<u8>, ClientError> {
        let Target::At { epoch, seg, slot } = t else { return Ok(vec![0; len as usize * BLOCK]) };
        let unreadable = || ClientError::Unreadable { stripe: SEG_STRIPE | epoch, got: 0, needed: self.k };
        let nodes = self.nodes(epoch).ok_or_else(unreadable)?.to_vec();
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
        let d = self.fetch_segment(epoch, seg).await.ok_or_else(unreadable)?;
        if s0 + n > d.summary.slots as usize {
            return Err(unreadable());
        }
        for s in s0..s0 + n {
            out[(s - s0) * BLOCK..(s - s0 + 1) * BLOCK].copy_from_slice(d.slot(s));
        }
        Ok(out)
    }

    // ------------------------------------------------------------- writes

    pub async fn write(&mut self, off: u64, data: &[u8]) -> Result<(), ClientError> {
        self.check_writable()?;
        self.check_range(off, data.len() as u64)?;
        if data.is_empty() {
            return Ok(());
        }
        let first = off / BLOCK as u64;
        let last = (off + data.len() as u64 - 1) / BLOCK as u64;
        let mut src = 0usize;
        for b in first..=last {
            let bs = b * BLOCK as u64;
            let a = off.max(bs) - bs;
            let e = (off + data.len() as u64).min(bs + BLOCK as u64) - bs;
            let (a, e) = (a as usize, e as usize);
            let mut block = if a == 0 && e == BLOCK { vec![0u8; BLOCK] } else { self.read_blocks(b, 1).await? };
            block[a..e].copy_from_slice(&data[src..src + (e - a)]);
            src += e - a;
            self.pend_holes.remove(b, 1);
            self.pend.insert(b, block);
            if self.pend.len() >= self.seal_at {
                self.seal_pending(false).await?;
            }
        }
        Ok(())
    }

    /// Zero a range: whole blocks become holes (no data written), partial
    /// edge blocks are rewritten with zeros.
    pub async fn zero(&mut self, off: u64, len: u64) -> Result<(), ClientError> {
        self.check_writable()?;
        self.check_range(off, len)?;
        if len == 0 {
            return Ok(());
        }
        let end = off + len;
        let full_first = off.div_ceil(BLOCK as u64);
        let full_end = end / BLOCK as u64;
        if full_first < full_end {
            let n = full_end - full_first;
            let doomed: Vec<u64> = self.pend.range(full_first..full_end).map(|(&b, _)| b).collect();
            for b in doomed {
                self.pend.remove(&b);
            }
            self.pend_holes.insert(full_first, n, Target::Hole);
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
        if self.pend_holes.len() > 64 {
            self.seal_pending(false).await?;
        }
        Ok(())
    }

    /// Make every write so far durable.
    pub async fn flush(&mut self) -> Result<(), ClientError> {
        while !self.pend.is_empty() || !self.pend_holes.is_empty() {
            self.seal_pending(true).await?;
        }
        Ok(())
    }

    /// Flush, then checkpoint the map if `force` or enough was written since
    /// the last one (bounds replay time for the next writer or reader).
    pub async fn destage(&mut self, force: bool) -> Result<(), ClientError> {
        self.flush().await?;
        if self.segs_since_ckpt > 0 && (force || self.segs_since_ckpt >= CKPT_AFTER_SEGS) {
            self.checkpoint().await?;
        }
        Ok(())
    }

    /// Write one segment of pending blocks (and pending holes).
    /// `all`: also when only a few are pending (flush).
    async fn seal_pending(&mut self, all: bool) -> Result<(), ClientError> {
        if self.pend.is_empty() && self.pend_holes.is_empty() {
            return Ok(());
        }
        if !all && self.pend.len() < self.seal_at && self.pend_holes.len() <= 64 {
            return Ok(());
        }
        // Holes first (they take summary space only), then data runs in LBA
        // order until the segment is full.
        let mut entries: Vec<Entry> = Vec::new();
        let holes: Vec<(u64, u64)> = self.pend_holes.iter().map(|(s, l, _)| (s, l)).collect();
        let mut taken_holes = Vec::new();
        for (s, l) in holes {
            // A huge hole is split into runs of u32 blocks.
            let mut at = 0;
            while at < l {
                let c = (l - at).min(u32::MAX as u64);
                if summary_blocks(entries.len() + 1) + 1 > self.max_slots {
                    break;
                }
                entries.push(Entry { lba: s + at, count: c as u32, hole: true });
                taken_holes.push((s + at, c));
                at += c;
            }
        }
        let mut blocks: Vec<u64> = Vec::new();
        for &b in self.pend.keys() {
            let new_run = blocks.last().is_none_or(|&p| p + 1 != b);
            let ents = entries.len() + usize::from(new_run);
            if summary_blocks(ents) + blocks.len() + 1 > self.max_slots {
                break;
            }
            if new_run {
                entries.push(Entry { lba: b, count: 1, hole: false });
            } else {
                entries.last_mut().unwrap().count += 1;
            }
            blocks.push(b);
        }
        let mut payload = Vec::with_capacity(blocks.len() * BLOCK);
        for b in &blocks {
            payload.extend_from_slice(&self.pend[b]);
        }
        let (epoch, seg, sum_blocks) = self.write_segment(KIND_DATA, entries.clone(), &payload, 0).await?;
        // Durable: move into the map.
        let summary = Summary {
            kind: KIND_DATA,
            epoch,
            seg,
            slots: (sum_blocks + blocks.len()) as u32,
            sum_blocks: sum_blocks as u32,
            map_bytes: 0,
            entries,
        };
        apply_summary(&mut self.map, &summary);
        for b in blocks {
            self.pend.remove(&b);
        }
        for (s, c) in taken_holes {
            self.pend_holes.remove(s, c);
        }
        self.segs_since_ckpt += 1;
        Ok(())
    }

    /// Shards that must be durable before a segment counts as written: `k`
    /// to decode it plus one more, so it still survives another failure.
    /// (With every node up all `k + m` are written; fewer only while nodes
    /// are failing, and repair restores the rest.)
    fn write_quorum(&self) -> usize {
        (self.k + 1).min(self.k + self.m)
    }

    /// Write a segment into the current epoch (opening one if needed).
    /// Succeeds once `write_quorum` shards are durable; a shard failure also
    /// closes the epoch so the next segment goes to healthy nodes. Below the
    /// quorum it retries in a new epoch that avoids the failed nodes, with a
    /// backoff, and gives up (without opening epochs) when too few usable
    /// nodes remain. Returns (epoch, segment, summary blocks).
    async fn write_segment(&mut self, kind: u8, entries: Vec<Entry>, payload: &[u8], map_bytes: u64) -> Result<(u64, u64, usize), ClientError> {
        let sum_blocks = summary_blocks(entries.len());
        let mut last_err = None;
        for attempt in 0..WRITE_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
            }
            let (epoch, seg, nodes) = self.next_position().await?;
            let summary = Summary {
                kind,
                epoch,
                seg,
                slots: (sum_blocks + payload.len() / BLOCK) as u32,
                sum_blocks: sum_blocks as u32,
                map_bytes,
                entries: entries.clone(),
            };
            let mut slots = encode_summary(self.ino, &summary);
            slots.extend_from_slice(payload);
            let shards = encode_segment(self.k, self.m, &slots)?;
            let (data, ino) = (&self.data, self.ino);
            let puts = futures::future::join_all(shards.into_iter().enumerate().filter(|(i, _)| nodes[*i] != NO_NODE).map(|(i, sh)| {
                let c = seg_chunk(ino, epoch, seg, i);
                let node = nodes[i];
                async move { (node, data.put_shard(node, &c, sh).await) }
            }))
            .await;
            let failed: Vec<u32> = puts.iter().filter(|(_, ok)| !ok).map(|(n, _)| *n).collect();
            let acked = puts.len() - failed.len();
            let now = Instant::now();
            for n in &failed {
                self.avoid.insert(*n, now);
            }
            if acked >= self.write_quorum() {
                self.writer.as_mut().unwrap().next_seg += 1;
                if !failed.is_empty() {
                    // Written, but short of shards: later segments go to a
                    // new epoch on healthy nodes; repair fills this one in.
                    tracing::warn!(ino = self.ino, epoch, seg, ?failed, acked, "segment written degraded; closing the epoch");
                    self.close_epoch();
                }
                return Ok((epoch, seg, sum_blocks));
            }
            // Not durable enough: abandon this epoch (replay treats a
            // segment it can't decode as the epoch's end) and retry.
            tracing::warn!(ino = self.ino, epoch, seg, ?failed, acked, "segment write failed; retrying in a new epoch");
            self.close_epoch();
            last_err = Some(ClientError::WriteQuorum { stripe: SEG_STRIPE | epoch, acked, needed: self.write_quorum() });
        }
        Err(last_err.expect("at least one attempt"))
    }

    /// Where the next segment goes: the current epoch, or a new one.
    async fn next_position(&mut self) -> Result<(u64, u64, Vec<u32>), ClientError> {
        if let Some(w) = &self.writer {
            // Leave a degraded epoch as soon as a full node set is usable.
            let degraded = w.nodes.contains(&NO_NODE) && self.usable_nodes(w.epoch + 1).len() >= self.k + self.m;
            if w.next_seg <= SEGS_PER_EPOCH && !degraded {
                return Ok((w.epoch, w.next_seg, w.nodes.clone()));
            }
        }
        self.open_epoch().await?;
        let w = self.writer.as_ref().unwrap();
        Ok((w.epoch, w.next_seg, w.nodes.clone()))
    }

    /// Stop writing in the current epoch; it is sealed when the next starts.
    fn close_epoch(&mut self) {
        if let Some(w) = self.writer.take() {
            self.to_seal = Some((w.epoch, w.next_seg - 1));
        }
    }

    /// Up nodes not recently failed, in placement order for `epoch`.
    fn usable_nodes(&self, epoch: u64) -> Vec<u32> {
        let sid = StripeId { inode: self.ino, stripe: SEG_STRIPE | epoch };
        self.data
            .up_candidates(sid)
            .into_iter()
            .filter(|n| self.avoid.get(n).is_none_or(|t| t.elapsed() >= AVOID))
            .collect()
    }

    async fn open_epoch(&mut self) -> Result<(), ClientError> {
        let width = self.k + self.m;
        self.avoid.retain(|_, t| t.elapsed() < AVOID);
        let guess = self.epochs.last().map_or(1, |e| e.0 + 1);
        // Recently failed nodes stay out: re-trying them at once is what made
        // a cluster-wide outage burn hundreds of epochs (Raft ops) a second.
        let mut nodes = self.usable_nodes(guess);
        if nodes.len() < self.write_quorum() {
            return Err(ClientError::WriteQuorum { stripe: SEG_STRIPE, acked: nodes.len(), needed: self.write_quorum() });
        }
        nodes.truncate(width);
        if nodes.len() < width {
            // Degraded epoch: the missing (parity-end) positions get no node.
            tracing::warn!(ino = self.ino, up = nodes.len(), width, "opening a degraded segment epoch");
            nodes.resize(width, NO_NODE);
        }
        // Seal the epoch we're leaving (current writer's, or one closed after
        // a failure, or the previous writer's when we just took over).
        if let Some(w) = &self.writer {
            self.to_seal = Some((w.epoch, w.next_seg - 1));
        }
        let inode = self.meta.epoch_start(self.ino, nodes.clone(), self.to_seal).await?.inode.ok_or(ClientError::Fs(FsError::NotFound))?;
        self.to_seal = None;
        let seg = inode.seg.ok_or(ClientError::Fs(FsError::Invalid))?;
        let (epoch, recorded) = seg.epochs.last().cloned().ok_or(ClientError::Fs(FsError::Invalid))?;
        if recorded != nodes {
            return Err(ClientError::Meta("epoch raced with another writer".into()));
        }
        self.epochs = seg.epochs;
        self.sealed = seg.sealed;
        self.writer = Some(Writer { epoch, nodes, next_seg: 1 });
        Ok(())
    }

    /// Write the block map into the log and record it in metadata.
    pub async fn checkpoint(&mut self) -> Result<(), ClientError> {
        self.flush().await?;
        let bytes = self.map.encode();
        let per_seg = (self.max_slots - 1) * BLOCK;
        let nsegs = bytes.len().div_ceil(per_seg).max(1) as u64;
        'attempt: for _ in 0..WRITE_ATTEMPTS {
            // All of a checkpoint's segments go in one epoch.
            if self.writer.as_ref().is_none_or(|w| w.next_seg + nsegs - 1 > SEGS_PER_EPOCH) {
                self.open_epoch().await?;
            }
            let mut first: Option<(u64, u64)> = None;
            for (i, part) in bytes.chunks(per_seg).enumerate() {
                let mut p = part.to_vec();
                p.resize(part.len().div_ceil(BLOCK) * BLOCK, 0);
                let (epoch, seg, _) = self.write_segment(KIND_MAP, vec![], &p, bytes.len() as u64).await?;
                let (e0, s0) = *first.get_or_insert((epoch, seg));
                if epoch != e0 || seg != s0 + i as u64 {
                    continue 'attempt; // a failure moved us to a new epoch: start over
                }
            }
            let (epoch, first_seg) = first.expect("at least one map segment");
            let ckpt = MapCheckpoint { epoch, first_seg, nsegs, bytes: bytes.len() as u64 };
            self.meta.map_checkpoint(self.ino, ckpt).await?;
            self.checkpoint = Some(ckpt);
            self.segs_since_ckpt = 0;
            return Ok(());
        }
        Err(ClientError::Meta(format!("volume {}: could not write a map checkpoint", self.ino)))
    }

    /// Space accounting per sealed epoch: (epoch, live blocks, capacity in
    /// blocks, last segment). Capacity counts every segment as full, so
    /// epochs of small flushed segments look emptier, which is what the
    /// cleaner wants (they waste the most).
    pub fn epoch_usage(&self) -> Vec<(u64, u64, u64, u64)> {
        let mut live: HashMap<u64, u64> = HashMap::new();
        for (_, len, t) in self.map.iter() {
            if let Target::At { epoch, .. } = t {
                *live.entry(epoch).or_default() += len;
            }
        }
        let per_seg = self.max_slots as u64;
        self.sealed.iter().map(|&(e, last)| (e, live.get(&e).copied().unwrap_or(0), last * per_seg, last)).collect()
    }

    /// Cleaner: relocate the live blocks of up to `max_victims` sealed
    /// epochs whose live fraction is below `below`, emptiest first, then
    /// checkpoint the map and free them. Their chunks are deleted on a later
    /// call once `grace` has passed. Flushes first. Writer only. Returns
    /// (epochs freed, blocks moved).
    pub async fn clean(&mut self, max_victims: usize, below: f64, grace: Duration) -> Result<(usize, u64), ClientError> {
        if !self.is_writer {
            return Ok((0, 0));
        }
        // Always a flush point, whether or not there is anything to clean.
        self.flush().await?;
        self.purge(grace).await;
        let newest = self.epochs.last().map(|e| e.0);
        let ckpt = self.checkpoint.map(|c| c.epoch);
        let current = self.writer.as_ref().map(|w| w.epoch);
        let pinned = self.pinned_epochs().await?;
        let mut victims: Vec<(f64, u64, u64)> = self
            .epoch_usage()
            .into_iter()
            .filter(|&(e, _, _, _)| Some(e) != newest && Some(e) != ckpt && Some(e) != current && !pinned.contains(&e))
            .filter_map(|(e, live, cap, last)| {
                let frac = if cap == 0 { 0.0 } else { live as f64 / cap as f64 };
                (frac < below).then_some((frac, e, last))
            })
            .collect();
        if victims.is_empty() {
            return Ok((0, 0));
        }
        victims.sort_by(|a, b| a.0.total_cmp(&b.0));
        victims.truncate(max_victims);

        // Relocate, in LBA order (fragmentation heals as data is cleaned).
        let mut moved = 0u64;
        for &(_, e, _) in &victims {
            let runs: Vec<(u64, u64)> = self
                .map
                .iter()
                .filter(|(_, _, t)| matches!(t, Target::At { epoch, .. } if *epoch == e))
                .map(|(lba, len, _)| (lba, len))
                .collect();
            for (lba, len) in runs {
                let mut at = 0u64;
                while at < len {
                    let n = (len - at).min(256);
                    let bytes = self.read_blocks(lba + at, n).await?;
                    for i in 0..n {
                        let b = lba + at + i;
                        let o = (i as usize) * BLOCK;
                        self.pend.entry(b).or_insert_with(|| bytes[o..o + BLOCK].to_vec());
                        if self.pend.len() >= self.seal_at {
                            self.seal_pending(false).await?;
                        }
                    }
                    moved += n;
                    at += n;
                }
            }
        }
        self.flush().await?;
        // The map no longer points into the victims; make that durable
        // before forgetting them, so replay never needs them again.
        let left: Vec<u64> = victims.iter().map(|v| v.1).filter(|e| self.epoch_usage().iter().any(|u| u.0 == *e && u.1 > 0)).collect();
        if !left.is_empty() {
            return Err(ClientError::Meta(format!("volume {}: cleaner left live blocks in epochs {left:?}", self.ino)));
        }
        self.checkpoint().await?;
        let mut freed = 0;
        for &(_, e, last) in &victims {
            let nodes = self.nodes(e).map(|n| n.to_vec()).unwrap_or_default();
            match self.meta.epoch_free(self.ino, e).await {
                Ok(()) => {
                    self.epochs.retain(|(x, _)| *x != e);
                    self.sealed.retain(|(x, _)| *x != e);
                    self.doomed.push((Instant::now(), e, last, nodes));
                    freed += 1;
                }
                Err(ClientError::Fs(FsError::Busy)) => {} // became the checkpoint/newest: next time
                Err(err) => return Err(err),
            }
        }
        tracing::info!(ino = self.ino, freed, moved, "segment cleaner pass");
        self.purge(grace).await;
        Ok((freed, moved))
    }

    /// Delete the chunks of freed epochs whose grace period is over (best
    /// effort; scrub collects anything left as orphans).
    async fn purge(&mut self, grace: Duration) {
        let (due, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut self.doomed).into_iter().partition(|d| d.0.elapsed() >= grace);
        self.doomed = keep;
        for (_, e, last, nodes) in due {
            let (data, ino) = (&self.data, self.ino);
            let mut dels = FuturesUnordered::new();
            for seg in 1..=last {
                for (i, &n) in nodes.iter().enumerate() {
                    if n != NO_NODE {
                        dels.push(async move { data.delete_shard(n, &seg_chunk(ino, e, seg, i)).await });
                    }
                    while dels.len() >= 64 {
                        dels.next().await;
                    }
                }
            }
            while dels.next().await.is_some() {}
        }
    }

    /// Distinct nodes holding this volume's segments (diagnostics, tests).
    pub fn nodes_used(&self) -> HashSet<u32> {
        self.epochs.iter().flat_map(|(_, n)| n.iter().copied()).collect()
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
