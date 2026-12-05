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
//! **Ordering.** A segment counts as written once `k + 1` of its shards are
//! durable (the write quorum; all `k + m` when every node is up), and a
//! flush returns only when every earlier segment is too. If fewer shard
//! writes succeed, the epoch is abandoned (a new one avoiding those nodes is
//! opened) and the segment written again there. A writer always starts a new
//! epoch. So within an epoch, segments are contiguous from 1, and only an
//! epoch's last one can be incomplete.
//!
//! **Replay** (open, new writer, readers refreshing): load the latest map
//! checkpoint, then apply the summaries of every later segment in order. A
//! sealed epoch ends at its recorded last segment. An open one ends at the
//! first segment that *can't* have reached the write quorum (more than
//! `k + m - quorum` of its shard positions answered "no such chunk"); one
//! that merely can't be read now (holders unreachable) is an error, never
//! the end of the log: an acknowledged segment must not read as older data.
//!
//! **Checkpoints** are the map, serialized into `map` segments in the log,
//! then `MapCheckpoint` in metadata. They only bound replay time.

use crate::meta::MetaClient;
use crate::{Client, ClientError};
use futures::stream::{FuturesUnordered, StreamExt};
use owfs_core::layout::StripeLayout;
use owfs_core::{ChunkId, StripeId};
use owfs_ec::decode_stripe;
use crate::reduce::{self, DedupIndex, Hash, Seen};
use owfs_meta::fs::{Compress, FsError, MapCheckpoint, Reduce, SegLog, LEVEL_BLOCK_CRC, NO_NODE, SEG_STRIPE};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

pub const BLOCK: usize = 4096;
pub(crate) const SUM_MAGIC: &[u8; 4] = b"OWSG";
const MAP_MAGIC: &[u8; 4] = b"OWMC";
pub(crate) const SUM_HDR: usize = 64;
pub(crate) const ENTRY: usize = 16;
pub(crate) const KIND_DATA: u8 = 0;
const KIND_MAP: u8 = 1;
const FLAG_HOLE: u32 = 1;
/// v2: a compressed unit (and, with `FLAG_REF`, a reference into one).
const FLAG_PACKED: u32 = 2;
/// v2: a reference to blocks stored elsewhere (one more 16-byte word).
const FLAG_REF: u32 = 4;
/// v2 summary features (`u16 @6`): per-block integrity tags follow the entries.
const FEAT_TAGS: u16 = 1;
/// v2 summary feature (file logs, owfs-client::flog): every entry is two
/// words, `(file block u64, count u32, flags 0)` then `(file inode u64, 0)`;
/// data entries only. Decoded here so repair and offline tools understand
/// file-log segments; the file mapping itself lives in metadata.
pub(crate) const FEAT_FILE_ENTRIES: u16 = 2;
/// Segments per epoch before a new one (and a new node set) starts.
pub const SEGS_PER_EPOCH: u64 = 256;
/// Background write-back checkpoints the map after this many segments.
const CKPT_AFTER_SEGS: u64 = 64;
/// ... and only once the log grew by this many times the map's size
/// (checkpoints then take at most ~1/8 of what's written) ...
const CKPT_LOG_PER_MAP: u64 = 8;
/// ... or the cleaner has emptied this many times the map's size of epochs
/// that a checkpoint would let it free.
const CKPT_FREE_PER_MAP: u64 = 2;
/// Attempts (each in a fresh epoch) to write one segment.
const WRITE_ATTEMPTS: usize = 4;
use crate::write_patience;
/// Backoff between retries: 100 ms, 200 ms, ... up to 2 s.
fn backoff(attempt: usize) -> Duration {
    Duration::from_millis(50u64 << attempt.min(6)).min(Duration::from_secs(2))
}
/// While too few nodes are usable, a node that failed is retried after this
/// (instead of `AVOID`), so a restarted chunk server is picked up quickly.
const RETRY_AFTER: Duration = Duration::from_secs(2);
/// Nodes that failed a segment write are skipped for new epochs this long.
const AVOID: Duration = Duration::from_secs(15);
/// Block runs read concurrently.
const READ_PARALLELISM: usize = 32;
/// How long a read keeps retrying while too few shards are readable
/// (longer than the wire client's request timeout plus its circuit
/// breaker's longest back-off).
const READ_PATIENCE: Duration = Duration::from_secs(15);
/// A shard read slower than max(this, 4 × the recent mean) is hedged:
/// the same rows are reconstructed from the other shards and whichever
/// answers first wins (WEKA does this routinely for tail latency).
/// `OWFS_READ_HEDGE_MS` overrides it; 0 turns hedging off.
const HEDGE_MIN: Duration = Duration::from_millis(2);

/// Hedges add at most 5% to primary shard reads: each primary read earns
/// 50/1000 of a shard read, a hedge costs k (a rebuild from k other
/// shards), with a burst of 32 hedges at k = 3. Under load that slows every
/// shard, extra reads feed the queueing they react to (poll: qd64 x 8
/// volumes went 320k -> 177k IOPS with unbudgeted hedging; a budget counted
/// in hedges rather than shard reads still let them add 15%).
const HEDGE_EARN: i64 = 50;
const HEDGE_BURST: i64 = 96_000;
/// A node is slow when its mean shard-read latency over a `SLOW_WINDOW` is
/// this many times the median of the other nodes' (and at least
/// `SLOW_NODE_MIN`) in `SLOW_WINDOWS` windows in a row: its reads are then
/// rebuilt from the other shards up front, without waiting or hedging (k - 1
/// extra shard reads each, outside the hedge budget: a slow node serves
/// about one read in k + m, more than any small budget covers). Windows,
/// not a moving mean per sample: at hundreds of thousands of reads a second
/// a per-sample mean follows bursts of microseconds, and under load some
/// node always looked 4x slower for a moment (8 volumes, qd64: 15% more
/// shard reads, -6% IOPS, for nothing a healthy cluster needs).
const SLOW_NODE_FACTOR: u64 = 4;
const SLOW_NODE_MIN: Duration = Duration::from_millis(1);
const SLOW_WINDOW: Duration = Duration::from_millis(100);
const SLOW_WINDOWS: u8 = 2;
/// One read in this many still goes to a slow node, so it can recover.
const SLOW_PROBE_EVERY: u64 = 16;
// A late read is hedged only if its node's mean latency is above 1.5x its
// peers' median (`should_hedge`).

fn hedge_min() -> Option<Duration> {
    static V: std::sync::OnceLock<Option<Duration>> = std::sync::OnceLock::new();
    *V.get_or_init(|| match std::env::var("OWFS_READ_HEDGE_MS").ok().and_then(|v| v.parse::<u64>().ok()) {
        Some(0) => None,
        Some(ms) => Some(Duration::from_millis(ms)),
        None => Some(HEDGE_MIN),
    })
}

/// Neighbouring compressed units of one segment are fetched with one ranged
/// read of the slots they span, up to this many slots (1 MiB).
const MAX_GROUP_SLOTS: usize = 256;
/// Least time a segment write waits for its remaining shards once the write
/// quorum is durable (see `straggler_grace`).
const GRACE_FLOOR: Duration = Duration::from_millis(5);

/// A shard put still out this long after its segment write started gets
/// its node avoided and the epoch closed (see `put_segment`).
const STRAGGLER_SUSPECT: Duration = Duration::from_millis(500);

/// How long a segment write waits for the rest of its shards after the
/// quorum landed `to_quorum` after the start: twice that, at least
/// `GRACE_FLOOR`. A busy node usually finishes within it; a silent one no
/// longer holds the write for the whole put timeout.
fn straggler_grace(to_quorum: Duration) -> Duration {
    (to_quorum * 2).max(GRACE_FLOOR)
}

/// A cut with data reduction on is compressed and hashed on the blocking
/// pool from this size up; below it, inline on the log writer's task,
/// where a small synced write doesn't pay the pool handoff (4k FUA qd1 with
/// lz4: +9% IOPS against always offloading; volbench, 2026-12-05).
const REDUCE_OFFLOAD_BYTES: usize = 64 << 10;

/// A plain cut (EC and CRCs only) goes to the blocking pool from this size
/// up: `OWFS_SEG_BUILD_OFFLOAD_KB`, default never. Measured with volbench
/// (2026-12-05), offloading full segments cost a one-worker client 12% of
/// its 512k write throughput and gained nothing with one worker per core;
/// the setting is there for runtimes busy with other work (ublk host mode).
fn plain_offload_bytes() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| {
        std::env::var("OWFS_SEG_BUILD_OFFLOAD_KB").ok().and_then(|v| v.parse::<usize>().ok()).map_or(usize::MAX, |kb| kb << 10)
    })
}

/// Whether a cut of `bytes` is built on the blocking pool (see above).
fn build_offloaded(bytes: usize, reduce_on: bool) -> bool {
    bytes >= if reduce_on { REDUCE_OFFLOAD_BYTES } else { plain_offload_bytes() }
}

/// Memory for segment summaries (integrity tags) kept for read
/// verification, per volume: `OWFS_TAG_CACHE_MB` (default 64). A miss
/// costs one extra summary read, issued alongside the data read, so this
/// decides how much of a volume is verified without extra I/O: 64 MiB holds
/// the tags of about 16 GiB of 4 KiB blocks (4 bytes per block plus about
/// 100 bytes per segment).
fn tag_cache_bytes() -> usize {
    static V: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *V.get_or_init(|| std::env::var("OWFS_TAG_CACHE_MB").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(64) << 20)
}

/// Segment summaries (integrity tags; None = untagged segment) by
/// (epoch, segment), bounded by `tag_cache_bytes()`: the oldest insertions
/// go first. (Clearing everything when full, as before, made every read of
/// a volume with more segments than fit pay a summary read.)
#[derive(Default)]
struct TagCache {
    map: HashMap<(u64, u64), (Option<Arc<Summary>>, usize)>,
    order: VecDeque<(u64, u64)>,
    bytes: usize,
}

impl TagCache {
    fn get(&self, k: &(u64, u64)) -> Option<&Option<Arc<Summary>>> {
        self.map.get(k).map(|(v, _)| v)
    }

    fn insert(&mut self, k: (u64, u64), v: Option<Arc<Summary>>) {
        let size = 64 + v.as_ref().map_or(0, |s| s.tags.as_ref().map_or(0, Vec::len) * 4 + s.entries.len() * std::mem::size_of::<Entry>());
        if let Some((_, old)) = self.map.insert(k, (v, size)) {
            self.bytes -= old; // replaced in place: keeps its position
        } else {
            self.order.push_back(k);
        }
        self.bytes += size;
        while self.bytes > tag_cache_bytes() {
            let Some(old) = self.order.pop_front() else { break };
            if let Some((_, n)) = self.map.remove(&old) {
                self.bytes -= n;
            }
        }
    }
}


pub(crate) fn seg_chunk(ino: u64, epoch: u64, seg: u64, shard: usize) -> ChunkId {
    ChunkId { stripe: StripeId { inode: ino, stripe: SEG_STRIPE | epoch }, version: seg, index: shard as u8 }
}

// ------------------------------------------------------------------ map

/// Where a block lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Target {
    /// Reads as zeros.
    Hole,
    /// Slot `slot` of segment `seg` in `epoch` (for a run: the first block's).
    At { epoch: u64, seg: u64, slot: u32 },
    /// Block `idx` of a compressed unit of `ulen` blocks: `clen` bytes at
    /// byte `pos` of the segment's slots, algorithm `alg` (`reduce::ALG_*`).
    Packed { epoch: u64, seg: u64, pos: u32, clen: u16, alg: u8, ulen: u8, idx: u8 },
}

impl Target {
    fn advance(self, n: u64) -> Self {
        match self {
            Target::Hole => Target::Hole,
            Target::At { epoch, seg, slot } => Target::At { epoch, seg, slot: slot + n as u32 },
            Target::Packed { epoch, seg, pos, clen, alg, ulen, idx } => {
                Target::Packed { epoch, seg, pos, clen, alg, ulen, idx: idx + n as u8 }
            }
        }
    }

    /// The segment holding the block's data (None for a hole).
    pub fn segment(&self) -> Option<(u64, u64)> {
        match *self {
            Target::Hole => None,
            Target::At { epoch, seg, .. } | Target::Packed { epoch, seg, .. } => Some((epoch, seg)),
        }
    }

    pub fn epoch(&self) -> Option<u64> {
        self.segment().map(|s| s.0)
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

    /// Serialize (for checkpoints). Version 1 (40-byte records) unless a
    /// block is in a compressed unit; then version 2: 48-byte records (an
    /// `aux` word), then `ntags u64` and that many u32 integrity tags (none
    /// yet; see docs/design-reduce.md).
    pub fn encode(&self) -> Vec<u8> {
        let v2 = self.m.values().any(|(_, t)| matches!(t, Target::Packed { .. }));
        let rec = if v2 { 48 } else { 40 };
        let mut b = Vec::with_capacity(28 + self.m.len() * rec);
        b.extend_from_slice(MAP_MAGIC);
        b.extend_from_slice(&(if v2 { 2u32 } else { 1 }).to_le_bytes());
        b.extend_from_slice(&(self.m.len() as u64).to_le_bytes());
        for (s, l, t) in self.iter() {
            b.extend_from_slice(&s.to_le_bytes());
            b.extend_from_slice(&l.to_le_bytes());
            let (word, e, sg, aux) = match t {
                Target::Hole => (0u64, 0, 0, 0u64),
                Target::At { epoch, seg, slot } => (1 | (slot as u64) << 8, epoch, seg, 0),
                Target::Packed { epoch, seg, pos, clen, alg, ulen, idx } => (
                    2 | (pos as u64) << 8,
                    epoch,
                    seg,
                    clen as u64 | (alg as u64) << 16 | (ulen as u64) << 24 | (idx as u64) << 32,
                ),
            };
            b.extend_from_slice(&word.to_le_bytes());
            b.extend_from_slice(&e.to_le_bytes());
            b.extend_from_slice(&sg.to_le_bytes());
            if v2 {
                b.extend_from_slice(&aux.to_le_bytes());
            }
        }
        if v2 {
            b.extend_from_slice(&0u64.to_le_bytes()); // ntags
        }
        let c = crc32c::crc32c(&b);
        b.extend_from_slice(&c.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() < 20 || &b[0..4] != MAP_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(b[4..8].try_into().ok()?);
        let rec = match version {
            1 => 40,
            2 => 48,
            _ => return None,
        };
        let body = &b[..b.len() - 4];
        if crc32c::crc32c(body) != u32::from_le_bytes(b[b.len() - 4..].try_into().ok()?) {
            return None;
        }
        let n = u64::from_le_bytes(b[8..16].try_into().ok()?) as usize;
        let recs_end = n.checked_mul(rec)?.checked_add(16)?;
        let ok_len = match version {
            1 => body.len() == recs_end,
            _ => {
                let nt = u64::from_le_bytes(body.get(recs_end..recs_end + 8)?.try_into().ok()?) as usize;
                body.len() == recs_end + 8 + nt.checked_mul(4)?
            }
        };
        if !ok_len {
            return None;
        }
        let at = |o: usize| u64::from_le_bytes(body[o..o + 8].try_into().unwrap());
        let mut m = BTreeMap::new();
        for i in 0..n {
            let o = 16 + i * rec;
            let (s, l, word) = (at(o), at(o + 8), at(o + 16));
            let t = match word & 0xff {
                0 => Target::Hole,
                1 => Target::At { epoch: at(o + 24), seg: at(o + 32), slot: (word >> 8) as u32 },
                2 if version >= 2 => {
                    let aux = at(o + 40);
                    let t = Target::Packed {
                        epoch: at(o + 24),
                        seg: at(o + 32),
                        pos: (word >> 8) as u32,
                        clen: aux as u16,
                        alg: (aux >> 16) as u8,
                        ulen: (aux >> 24) as u8,
                        idx: (aux >> 32) as u8,
                    };
                    let Target::Packed { ulen, idx, clen, .. } = t else { unreachable!() };
                    if ulen == 0 || ulen as usize > crate::reduce::MAX_UNIT || idx as u64 + l > ulen as u64 || clen == 0 {
                        return None;
                    }
                    t
                }
                _ => return None,
            };
            m.insert(s, (l, t));
        }
        Some(Self { m })
    }
}

// -------------------------------------------------------------- segments

/// What a summary entry maps its `count` blocks (from `lba`) to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// The next `count` plain data slots.
    Data,
    /// Zeros, no slots.
    Hole,
    /// One compressed unit of `count` blocks: the next `clen` bytes of the
    /// packed area (v2).
    Packed { alg: u8, clen: u16 },
    /// Blocks stored elsewhere, `count` consecutive from this target (v2,
    /// dedup). Never a hole.
    Ref(Target),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Entry {
    lba: u64,
    count: u32,
    kind: Kind,
}

impl Entry {
    fn data(lba: u64, count: u32) -> Self {
        Self { lba, count, kind: Kind::Data }
    }
    fn hole(lba: u64, count: u32) -> Self {
        Self { lba, count, kind: Kind::Hole }
    }
    /// 16-byte words this entry takes in a summary.
    fn words(&self) -> usize {
        if matches!(self.kind, Kind::Ref(_)) {
            2
        } else {
            1
        }
    }
    /// Needs summary version 2.
    fn is_v2(&self) -> bool {
        matches!(self.kind, Kind::Packed { .. } | Kind::Ref(_))
    }
}

fn words(entries: &[Entry]) -> usize {
    entries.iter().map(Entry::words).sum()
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
    /// Integrity tags (v2 `FEAT_TAGS`): CRC32C of the logical 4 KiB of every
    /// block stored here, plain slots in order, then each packed unit's
    /// blocks in entry order. `None`: the segment has none.
    tags: Option<Vec<u32>>,
}

impl Summary {
    /// Plain data slots (they follow the summary).
    fn plain_slots(&self) -> u32 {
        self.entries.iter().filter(|e| e.kind == Kind::Data).map(|e| e.count).sum()
    }

    /// Index into `tags` of the block at `t` (a target in this segment).
    fn tag_index(&self, t: Target) -> Option<usize> {
        let plain = self.plain_slots() as usize;
        match t {
            Target::At { epoch, seg, slot } if (epoch, seg) == (self.epoch, self.seg) => {
                let i = (slot as usize).checked_sub(self.sum_blocks as usize)?;
                (i < plain).then_some(i)
            }
            Target::Packed { epoch, seg, pos, idx, .. } if (epoch, seg) == (self.epoch, self.seg) => {
                let mut at = (self.sum_blocks as usize + plain) * BLOCK;
                let mut n = plain;
                for e in &self.entries {
                    if let Kind::Packed { clen, .. } = e.kind {
                        if at == pos as usize {
                            return Some(n + idx as usize);
                        }
                        at += clen as usize;
                        n += e.count as usize;
                    }
                }
                None
            }
            _ => None,
        }
    }
}

/// Summary blocks for `words` entry words and `tags` integrity tags.
pub(crate) fn summary_blocks(words: usize, tags: usize) -> usize {
    (SUM_HDR + words * ENTRY + tags * 4).div_ceil(BLOCK)
}

fn encode_summary(ino: u64, s: &Summary) -> Vec<u8> {
    let v2 = s.tags.is_some() || s.entries.iter().any(Entry::is_v2);
    let ntags = s.tags.as_ref().map_or(0, |t| t.len());
    let nwords = words(&s.entries);
    let mut b = vec![0u8; s.sum_blocks as usize * BLOCK];
    b[0..4].copy_from_slice(SUM_MAGIC);
    b[4] = if v2 { 2 } else { 1 };
    b[5] = s.kind;
    if s.tags.is_some() {
        b[6..8].copy_from_slice(&FEAT_TAGS.to_le_bytes());
    }
    b[8..16].copy_from_slice(&ino.to_le_bytes());
    b[16..24].copy_from_slice(&s.epoch.to_le_bytes());
    b[24..32].copy_from_slice(&s.seg.to_le_bytes());
    b[32..36].copy_from_slice(&s.slots.to_le_bytes());
    b[36..40].copy_from_slice(&s.sum_blocks.to_le_bytes());
    b[40..44].copy_from_slice(&(nwords as u32).to_le_bytes());
    b[44..52].copy_from_slice(&s.map_bytes.to_le_bytes());
    b[52..56].copy_from_slice(&(ntags as u32).to_le_bytes());
    let mut o = SUM_HDR;
    for e in &s.entries {
        let flags: u32 = match e.kind {
            Kind::Data => 0,
            Kind::Hole => FLAG_HOLE,
            Kind::Packed { alg, clen } => FLAG_PACKED | (alg as u32) << 4 | (clen as u32) << 16,
            Kind::Ref(Target::At { .. }) => FLAG_REF,
            Kind::Ref(Target::Packed { clen, alg, ulen, idx, .. }) => {
                FLAG_REF | FLAG_PACKED | (alg as u32) << 4 | (ulen as u32 - 1) << 8 | (idx as u32) << 12 | (clen as u32) << 16
            }
            Kind::Ref(Target::Hole) => unreachable!("a reference is never a hole"),
        };
        b[o..o + 8].copy_from_slice(&e.lba.to_le_bytes());
        b[o + 8..o + 12].copy_from_slice(&e.count.to_le_bytes());
        b[o + 12..o + 16].copy_from_slice(&flags.to_le_bytes());
        o += ENTRY;
        if let Kind::Ref(t) = e.kind {
            let (epoch, seg, loc) = match t {
                Target::At { epoch, seg, slot } => (epoch, seg, slot),
                Target::Packed { epoch, seg, pos, .. } => (epoch, seg, pos),
                Target::Hole => unreachable!(),
            };
            b[o..o + 8].copy_from_slice(&epoch.to_le_bytes());
            b[o + 8..o + 12].copy_from_slice(&(seg as u32).to_le_bytes());
            b[o + 12..o + 16].copy_from_slice(&loc.to_le_bytes());
            o += ENTRY;
        }
    }
    for t in s.tags.iter().flatten() {
        b[o..o + 4].copy_from_slice(&t.to_le_bytes());
        o += 4;
    }
    let c = crc32c::crc32c(&b);
    b[60..64].copy_from_slice(&c.to_le_bytes());
    b
}

/// How many summary blocks a segment whose first slot is `first` has
/// (from its header), or None if it isn't a summary we understand.
fn summary_len(first: &[u8]) -> Option<usize> {
    if first.len() < SUM_HDR || &first[0..4] != SUM_MAGIC {
        return None;
    }
    let nwords = u32::from_le_bytes(first[40..44].try_into().ok()?) as usize;
    let ntags = match first[4] {
        1 => 0,
        2 => u32::from_le_bytes(first[52..56].try_into().ok()?) as usize,
        _ => return None,
    };
    Some(summary_blocks(nwords, ntags))
}

/// Parse a summary from the start of a segment's slots, checking it names
/// this segment. `blocks` must hold at least the summary blocks. Versions
/// 1 and 2; anything it doesn't understand (newer version, unknown flags or
/// features) is refused, never guessed at.
fn decode_summary(ino: u64, epoch: u64, seg: u64, blocks: &[u8]) -> Option<Summary> {
    let u16_at = |o: usize| u16::from_le_bytes(blocks[o..o + 2].try_into().unwrap());
    let u32_at = |o: usize| u32::from_le_bytes(blocks[o..o + 4].try_into().unwrap());
    let u64_at = |o: usize| u64::from_le_bytes(blocks[o..o + 8].try_into().unwrap());
    if blocks.len() < BLOCK || &blocks[0..4] != SUM_MAGIC {
        return None;
    }
    let version = blocks[4];
    if !(1..=2).contains(&version) {
        return None;
    }
    let features = if version >= 2 { u16_at(6) } else { 0 };
    if features & !(FEAT_TAGS | FEAT_FILE_ENTRIES) != 0 {
        return None;
    }
    let file_entries = features & FEAT_FILE_ENTRIES != 0;
    let sum_blocks = u32_at(36) as usize;
    let nwords = u32_at(40) as usize;
    let ntags = if version >= 2 { u32_at(52) as usize } else { 0 };
    if features & FEAT_TAGS == 0 && ntags != 0 {
        return None;
    }
    if sum_blocks == 0 || sum_blocks != summary_blocks(nwords, ntags) || blocks.len() < sum_blocks * BLOCK {
        return None;
    }
    let mut b = blocks[..sum_blocks * BLOCK].to_vec();
    let stored = u32_at(60);
    b[60..64].fill(0);
    if crc32c::crc32c(&b) != stored || u64_at(8) != ino || u64_at(16) != epoch || u64_at(24) != seg {
        return None;
    }
    let mut entries = Vec::new();
    let mut w = 0;
    while w < nwords {
        let o = SUM_HDR + w * ENTRY;
        let (lba, count, flags) = (u64_at(o), u32_at(o + 8), u32_at(o + 12));
        w += 1;
        let kind = if file_entries {
            // (file block, count, 0) + (file inode, 0): plain data.
            if flags != 0 || count == 0 || w >= nwords {
                return None;
            }
            w += 1;
            Kind::Data
        } else if version == 1 {
            if flags & FLAG_HOLE != 0 {
                Kind::Hole
            } else {
                Kind::Data
            }
        } else {
            let (alg, ulen, idx, clen) = ((flags >> 4 & 0xf) as u8, (flags >> 8 & 0xf) as u8 + 1, (flags >> 12 & 0xf) as u8, (flags >> 16) as u16);
            match flags & 0xf {
                0 | FLAG_HOLE if flags & !0xf != 0 => return None,
                0 => Kind::Data,
                FLAG_HOLE => Kind::Hole,
                FLAG_PACKED => {
                    if count == 0 || count as usize > crate::reduce::MAX_UNIT || clen == 0 || flags & 0xff00 != 0 {
                        return None;
                    }
                    Kind::Packed { alg, clen }
                }
                r if r & !(FLAG_PACKED) == FLAG_REF => {
                    if w >= nwords || count == 0 {
                        return None;
                    }
                    let o2 = SUM_HDR + w * ENTRY;
                    w += 1;
                    let (e, s, loc) = (u64_at(o2), u32_at(o2 + 8) as u64, u32_at(o2 + 12));
                    if r & FLAG_PACKED != 0 {
                        if clen == 0 || idx as u32 + count > ulen as u32 {
                            return None;
                        }
                        Kind::Ref(Target::Packed { epoch: e, seg: s, pos: loc, clen, alg, ulen, idx })
                    } else {
                        if flags & !0xf != 0 {
                            return None;
                        }
                        Kind::Ref(Target::At { epoch: e, seg: s, slot: loc })
                    }
                }
                _ => return None,
            }
        };
        entries.push(Entry { lba, count, kind });
    }
    if w != nwords {
        return None;
    }
    let tags = (features & FEAT_TAGS != 0).then(|| {
        let o = SUM_HDR + nwords * ENTRY;
        (0..ntags).map(|i| u32_at(o + i * 4)).collect::<Vec<u32>>()
    });
    let s = Summary {
        kind: blocks[5],
        epoch,
        seg,
        slots: u32_at(32),
        sum_blocks: sum_blocks as u32,
        map_bytes: u64_at(44),
        entries,
        tags,
    };
    // Tags cover exactly the blocks stored here.
    if let Some(t) = &s.tags {
        let packed: u32 = s.entries.iter().filter(|e| matches!(e.kind, Kind::Packed { .. })).map(|e| e.count).sum();
        if t.len() != (s.plain_slots() + packed) as usize {
            return None;
        }
    }
    Some(s)
}

/// A whole segment, decoded: its summary and every slot.
pub(crate) struct Decoded {
    summary: Summary,
    /// Shards that were readable.
    present: usize,
    k: usize,
    rows: usize,
    /// Data shards, each `rows` blocks.
    data: Vec<u8>,
}

impl Decoded {
    pub(crate) fn slot(&self, s: usize) -> &[u8] {
        let o = ((s % self.k) * self.rows + s / self.k) * BLOCK;
        &self.data[o..o + BLOCK]
    }
}

/// Lay out `slots` blocks row by row over `k` shards and erasure-code them.
/// Returns all `k + m` shards, data shards trimmed to the rows they use.
fn encode_segment(k: usize, m: usize, slots: &[u8]) -> Result<Vec<Vec<u8>>, ClientError> {
    encode_segment_parts(k, m, &[slots])
}

/// `encode_segment` of the concatenation of `parts` (each whole blocks),
/// written straight into the shards: no concatenated copy, no staging.
pub(crate) fn encode_segment_parts(k: usize, m: usize, parts: &[&[u8]]) -> Result<Vec<Vec<u8>>, ClientError> {
    let n: usize = parts.iter().map(|p| p.len() / BLOCK).sum();
    let rows = n.div_ceil(k).max(1);
    let mut shards: Vec<Vec<u8>> = (0..k + m).map(|_| Vec::with_capacity(rows * BLOCK)).collect();
    // Slot s goes to shard s % k, row s / k: walking slots in order fills
    // every data shard front to back.
    for (s, block) in parts.iter().flat_map(|p| p.chunks_exact(BLOCK)).enumerate() {
        shards[s % k].extend_from_slice(block);
    }
    let used: Vec<usize> = shards[..k].iter().map(|sh| sh.len()).collect();
    for sh in shards.iter_mut() {
        sh.resize(rows * BLOCK, 0); // pad data shards; parity starts zeroed
    }
    owfs_ec::encode_parity(k, m, &mut shards)?;
    for (sh, u) in shards.iter_mut().zip(used) {
        sh.truncate(u);
    }
    Ok(shards)
}

/// Read and decode a whole segment of volume `ino` stored on `nodes` (one
/// per shard), from any `k` shards. `skip`: a shard index not to read (a
/// node known to be gone).
///
/// If more than k shards answer but the summary doesn't check out, some
/// shard holds wrong bytes (a lost or misdirected write, which the chunk
/// server's own CRCs can't see): `decode_fetched` decodes again without up
/// to `present - k` shards, no extra reads. (A segment that was never
/// written has no shards, so the end of a log costs nothing extra.)
#[allow(clippy::too_many_arguments)]
pub(crate) async fn fetch_segment_on(data: &Client, ino: u64, k: usize, m: usize, epoch: u64, seg: u64, nodes: &[u32], skip: Option<usize>) -> Option<Decoded> {
    fetch_segment_counted(data, ino, k, m, epoch, seg, nodes, skip).await.0
}

/// `fetch_segment_on`, plus how many of the segment's shard positions are
/// certainly *not written*: no node there, or the node answered that it
/// doesn't have the chunk. Unreachable nodes and other errors don't count:
/// those shards may exist. Replay uses it to tell an unwritten tail from an
/// acknowledged segment whose holders are just unavailable.
#[allow(clippy::too_many_arguments)]
async fn fetch_segment_counted(data: &Client, ino: u64, k: usize, m: usize, epoch: u64, seg: u64, nodes: &[u32], skip: Option<usize>) -> (Option<Decoded>, usize) {
    // Boxed: k + m wire GETs joined is a large future, on cold paths only.
    Box::pin(fetch_segment_counted_inner(data, ino, k, m, epoch, seg, nodes, skip)).await
}

#[allow(clippy::too_many_arguments)]
async fn fetch_segment_counted_inner(data: &Client, ino: u64, k: usize, m: usize, epoch: u64, seg: u64, nodes: &[u32], skip: Option<usize>) -> (Option<Decoded>, usize) {
    if nodes.len() != k + m {
        return (None, 0);
    }
    let answers = futures::future::join_all(
        nodes.iter().enumerate().map(|(i, &n)| async move {
            if skip == Some(i) {
                return Err(None);
            }
            if n == NO_NODE {
                return Err(Some(owfs_wire::Status::NotFound));
            }
            match data.get_raw_status(n, &seg_chunk(ino, epoch, seg, i)).await {
                Ok(Ok(b)) => Ok(b),
                Ok(Err(st)) => Err(Some(st)),
                Err(_) => Err(None), // couldn't ask: the shard may exist
            }
        }),
    )
    .await;
    let not_written = answers.iter().filter(|a| matches!(a, Err(Some(owfs_wire::Status::NotFound)))).count();
    let fetched: Vec<Option<Vec<u8>>> = answers.into_iter().map(Result::ok).collect();
    (decode_fetched(ino, k, m, epoch, seg, fetched), not_written)
}

/// Decode a segment from the shards that could be read (`None` = missing):
/// any `k` suffice. Checks the summary names this segment. Pure (no I/O):
/// shared by the read path and offline tools.
fn decode_fetched(ino: u64, k: usize, m: usize, epoch: u64, seg: u64, fetched: Vec<Option<Vec<u8>>>) -> Option<Decoded> {
    if fetched.len() != k + m {
        return None;
    }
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
    let attempt = |without: &[usize]| -> Option<Decoded> {
        let shards: Vec<Option<Vec<u8>>> =
            padded.iter().enumerate().map(|(i, s)| if without.contains(&i) { None } else { s.clone() }).collect();
        let data = if shards[..k].iter().all(|s| s.is_some()) {
            shards.into_iter().take(k).flatten().flatten().collect()
        } else {
            let layout = StripeLayout::new(k as u8, m as u8, rows * BLOCK).ok()?;
            decode_stripe(&layout, shards, k * rows * BLOCK).ok()?
        };
        with_summary(
            ino,
            Decoded {
                summary: Summary { kind: 0, epoch, seg, slots: 0, sum_blocks: 0, map_bytes: 0, entries: vec![], tags: None },
                present: present - without.len(),
                k,
                rows,
                data,
            },
        )
    };
    if let Some(d) = attempt(&[]) {
        return Some(d);
    }
    // The summary carries its own CRC: if it doesn't decode while more than
    // k shards answered, some shard holds wrong bytes with valid chunk CRCs
    // (a lost or misdirected write). Leave out up to `present - k` shards at
    // a time until it does; the blocks themselves are checked against their
    // integrity tags when read.
    let have: Vec<usize> = (0..k + m).filter(|&i| padded[i].is_some()).collect();
    for drop in 1..=present - k {
        let mut idx: Vec<usize> = (0..drop).collect();
        loop {
            let without: Vec<usize> = idx.iter().map(|&j| have[j]).collect();
            if let Some(d) = attempt(&without) {
                tracing::warn!(ino, epoch, seg, ?without, "segment summary decoded only without these shards (wrong data with valid CRCs)");
                return Some(d);
            }
            // next combination of `drop` out of have.len()
            let n = have.len();
            let Some(p) = (0..drop).rev().find(|&p| idx[p] < n - drop + p) else { break };
            idx[p] += 1;
            for q in p + 1..drop {
                idx[q] = idx[q - 1] + 1;
            }
        }
    }
    None
}

/// A segment from its slots in log order (summary first), as a tiered
/// epoch's object stores them: laid out like decoded shards.
fn decoded_from_slots(ino: u64, k: usize, m: usize, epoch: u64, seg: u64, slots: &[u8]) -> Option<Decoded> {
    let n = slots.len() / BLOCK;
    if n == 0 || slots.len() % BLOCK != 0 {
        return None;
    }
    let rows = n.div_ceil(k);
    let mut data = vec![0u8; k * rows * BLOCK];
    for s in 0..n {
        let o = ((s % k) * rows + s / k) * BLOCK;
        data[o..o + BLOCK].copy_from_slice(&slots[s * BLOCK..(s + 1) * BLOCK]);
    }
    let summary = Summary { kind: 0, epoch, seg, slots: 0, sum_blocks: 0, map_bytes: 0, entries: vec![], tags: None };
    with_summary(ino, Decoded { summary, present: k + m, k, rows, data })
}

/// Parse and check the summary of decoded segment data.
fn with_summary(ino: u64, mut d: Decoded) -> Option<Decoded> {
    let (k, rows, epoch, seg) = (d.k, d.rows, d.summary.epoch, d.summary.seg);
    let need = summary_len(d.slot(0))?;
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


/// Tiering: the slots (summary first, then data, as the writer laid them
/// out) of segment `seg` of epoch `epoch` stored on `nodes`, decoded from
/// any `k` shards. None if the segment doesn't decode (past the end).
pub async fn read_segment_slots(data: &Client, ino: u64, epoch: u64, seg: u64, nodes: &[u32]) -> Option<Vec<u8>> {
    let l = *data.layout();
    let d = fetch_segment_on(data, ino, l.data_shards(), l.parity_shards(), epoch, seg, nodes, None).await?;
    Some((0..d.summary.slots as usize).flat_map(|s| d.slot(s).to_vec()).collect())
}

/// Tiering (rehydrate): the `k + m` shards of a segment from its slots,
/// byte-identical to what the writer stored, and their chunk ids.
pub fn segment_shards(data: &Client, ino: u64, epoch: u64, seg: u64, slots: &[u8]) -> Result<Vec<(ChunkId, Vec<u8>)>, ClientError> {
    let l = *data.layout();
    let shards = encode_segment(l.data_shards(), l.parity_shards(), slots)?;
    Ok(shards.into_iter().enumerate().map(|(i, b)| (seg_chunk(ino, epoch, seg, i), b)).collect())
}

/// Tiering: check that `slots` are a well-formed segment of (ino, epoch,
/// seg) (summary magic, ids, CRC, slot count).
pub fn check_segment_slots(data: &Client, ino: u64, epoch: u64, seg: u64, slots: &[u8]) -> bool {
    let l = *data.layout();
    decoded_from_slots(ino, l.data_shards(), l.parity_shards(), epoch, seg, slots).is_some_and(|d| d.summary.slots as usize * BLOCK == slots.len())
}

/// Rebuild shard `shard` of every segment of `epoch` from the others onto
/// `target` (repair, rebalance). Returns how many segments it rebuilt: all
/// of them, or an error. The epoch ends only where a segment certainly
/// wasn't written (`rebuild_segment_shard`); stopping at a segment that is
/// merely unreadable would let the caller switch the placement to a shard
/// missing the tail (and rebalance delete the source's copies of it).
pub async fn rebuild_shard(data: &Client, ino: u64, epoch: u64, nodes: &[u32], shard: usize, target: u32) -> Result<u64, ClientError> {
    let mut seg = 1u64;
    while rebuild_segment_shard(data, ino, epoch, seg, nodes, shard, target).await? {
        seg += 1;
    }
    Ok(seg - 1)
}

/// Rebuild shard `shard` of segment `seg` of `epoch` from the other shards
/// and put it on `target`, byte-identical to what the writer stored.
/// `Ok(false)`: the segment certainly wasn't written (more than
/// k + m - quorum holders say "no such chunk": the same rule as replay),
/// i.e. the epoch ends before it. An unreadable segment that may exist is
/// an error, never "the end".
#[allow(clippy::too_many_arguments)]
pub async fn rebuild_segment_shard(data: &Client, ino: u64, epoch: u64, seg: u64, nodes: &[u32], shard: usize, target: u32) -> Result<bool, ClientError> {
    let l = *data.layout();
    let (k, m) = (l.data_shards(), l.parity_shards());
    let quorum = (k + 1).min(k + m); // Shared::write_quorum
    let (got, not_written) = fetch_segment_counted(data, ino, k, m, epoch, seg, nodes, Some(shard)).await;
    let Some(d) = got else {
        if not_written > k + m - quorum {
            return Ok(false);
        }
        return Err(ClientError::Unreadable { stripe: SEG_STRIPE | epoch, got: 0, needed: k });
    };
    let slots: Vec<u8> = (0..d.summary.slots as usize).flat_map(|s| d.slot(s).to_vec()).collect();
    let shards = encode_segment(k, m, &slots)?;
    if !data.put_shard(target, &seg_chunk(ino, epoch, seg, shard), shards[shard].clone()).await {
        return Err(ClientError::Meta(format!("volume {ino} epoch {epoch} segment {seg}: write to node {target} failed")));
    }
    Ok(true)
}

/// How `rebuild_shards` runs.
#[derive(Debug, Clone)]
pub struct RebuildOpts {
    /// The epoch's last segment if it is sealed (`SegLog::sealed`): every
    /// segment up to it must decode. `None`: walk until the first segment
    /// that doesn't (an unacknowledged tail).
    pub last: Option<u64>,
    /// Shards not to read (on nodes known to be down): reads go to the
    /// others without waiting for a dead node first.
    pub avoid: Vec<usize>,
    /// Segments rebuilt at once.
    pub window: usize,
    /// Shared rate limit on bytes written by rebuilds.
    pub pace: Option<std::sync::Arc<crate::pace::Pacer>>,
    /// Rebuild exactly these segments (shards missed by a node that is up
    /// again); every one must decode. `last` is ignored then.
    pub only: Option<Vec<u64>>,
}

impl Default for RebuildOpts {
    fn default() -> Self {
        Self { last: None, avoid: Vec::new(), window: 8, pace: None, only: None }
    }
}

/// Whether segment `seg` of `epoch` decodes from every shard on `nodes`:
/// after a rebuild of segments 1..=n while nothing appends, segment n + 1
/// not decoding proves the rebuild reached the end of the epoch.
pub async fn segment_decodes(data: &Client, ino: u64, epoch: u64, nodes: &[u32], seg: u64) -> bool {
    let l = *data.layout();
    let (k, m) = (l.data_shards(), l.parity_shards());
    nodes.len() == k + m && fetch_for_rebuild(data, ino, k, m, epoch, seg, nodes, &[]).await.is_some()
}

/// Read one segment for a rebuild: `k` surviving shards first (data shards
/// preferred), the remaining survivors only if one of those fails.
async fn fetch_for_rebuild(data: &Client, ino: u64, k: usize, m: usize, epoch: u64, seg: u64, nodes: &[u32], skip: &[usize]) -> Option<Decoded> {
    let usable: Vec<usize> = (0..k + m).filter(|i| !skip.contains(i) && nodes[*i] != NO_NODE).collect();
    let get = |i: usize| async move { (i, data.get_raw(nodes[i], &seg_chunk(ino, epoch, seg, i)).await) };
    let mut fetched: Vec<Option<Vec<u8>>> = vec![None; k + m];
    let (first, rest) = usable.split_at(usable.len().min(k));
    for (i, s) in futures::future::join_all(first.iter().map(|&i| get(i))).await {
        fetched[i] = s;
    }
    if fetched.iter().flatten().count() < k {
        for (i, s) in futures::future::join_all(rest.iter().map(|&i| get(i))).await {
            fetched[i] = s;
        }
    }
    decode_fetched(ino, k, m, epoch, seg, fetched)
}

/// Rebuild shards `lost` (index, target node) of every segment of one epoch
/// (repair). Each segment is read once from `k` survivors, re-encoded from
/// its slots (byte-identical shards, trimmed exactly as the writer trimmed
/// them) and every lost shard stored on its target; `opts.window` segments
/// are in flight at once. Without `opts.last` it walks segments 1, 2, ...
/// while they decode (the rule replay uses: nothing after the first
/// undecodable segment was ever acknowledged). Returns how many segments
/// were rebuilt. The caller then records the move with a conditional
/// `UpdateEpochPlacement`.
pub async fn rebuild_shards(data: &Client, ino: u64, epoch: u64, nodes: &[u32], lost: &[(usize, u32)], opts: &RebuildOpts) -> Result<u64, ClientError> {
    let l = *data.layout();
    let (k, m) = (l.data_shards(), l.parity_shards());
    if nodes.len() != k + m || lost.is_empty() || lost.iter().any(|&(i, _)| i >= nodes.len()) {
        return Err(ClientError::Meta(format!("volume {ino} epoch {epoch}: {} nodes for a {k}+{m} layout", nodes.len())));
    }
    let mut skip: Vec<usize> = lost.iter().map(|&(i, _)| i).collect();
    skip.extend(opts.avoid.iter().copied());
    let skip = &skip;
    // Ok(true): rebuilt; Ok(false): certainly not written (end of the log).
    let one = |seg: u64| async move {
        let d = match fetch_for_rebuild(data, ino, k, m, epoch, seg, nodes, skip).await {
            Some(d) => d,
            None => {
                // Ask every holder. The epoch ends here only if the segment
                // certainly wasn't written (the rule `rebuild_segment_shard`
                // and replay use); merely unreadable is an error, never the
                // end (a caller would switch placement past a lost tail).
                let (got, not_written) = fetch_segment_counted(data, ino, k, m, epoch, seg, nodes, None).await;
                match got {
                    Some(d) => d,
                    None if not_written > k + m - (k + 1).min(k + m) => return Ok(false),
                    None => return Err(ClientError::Unreadable { stripe: SEG_STRIPE | epoch, got: 0, needed: k }),
                }
            }
        };
        let slots: Vec<u8> = (0..d.summary.slots as usize).flat_map(|s| d.slot(s).to_vec()).collect();
        let shards = encode_segment(k, m, &slots)?;
        let puts = lost.iter().map(|&(i, target)| {
            let bytes = shards[i].clone();
            async move {
                if let Some(p) = &opts.pace {
                    p.take(bytes.len() as u64).await;
                }
                data.put_shard(target, &seg_chunk(ino, epoch, seg, i), bytes).await.then_some(()).ok_or(target)
            }
        });
        for r in futures::future::join_all(puts).await {
            if let Err(target) = r {
                return Err(ClientError::Meta(format!("volume {ino} epoch {epoch} segment {seg}: write to node {target} failed")));
            }
        }
        Ok(true)
    };
    let window = opts.window.max(1) as u64;
    if let Some(list) = &opts.only {
        let mut each = futures::stream::iter(list.iter().copied().map(|seg| async move { (seg, one(seg).await) })).buffer_unordered(window as usize);
        while let Some((_, r)) = each.next().await {
            if !r? {
                return Err(ClientError::Unreadable { stripe: SEG_STRIPE | epoch, got: 0, needed: k });
            }
        }
        return Ok(list.len() as u64);
    }
    let mut next = 1u64; // first segment not yet started
    let mut inflight = FuturesUnordered::new();
    let mut end: Option<u64> = None; // first segment that doesn't decode
    loop {
        while inflight.len() < window as usize && end.is_none_or(|e| next < e) && opts.last.is_none_or(|last| next <= last) {
            let seg = next;
            inflight.push(async move { (seg, one(seg).await) });
            next += 1;
        }
        let Some((seg, r)) = inflight.next().await else { break };
        if !r? {
            end = Some(end.map_or(seg, |e| e.min(seg)));
        }
    }
    if let (Some(last), Some(e)) = (opts.last, end) {
        if e <= last {
            return Err(ClientError::Unreadable { stripe: SEG_STRIPE | epoch, got: 0, needed: k });
        }
    }
    // Every segment before `end` (or up to `last`) was started and rebuilt.
    Ok(end.map_or(next - 1, |e| e - 1))
}

// ---------------------------------------------------------------- cleaner

/// The background cleaner empties released (object-tier-only) epochs only
/// below this live fraction: relocating pulls cold data back onto drives.
pub const RELEASED_MAX_LIVE: f64 = 0.10;

/// Victim segments the cleaner reads at once per batch.
pub const CLEAN_BATCH_SEGS: usize = 16;

/// One cleaner pass in progress (`SegVolume::clean_plan`).
pub struct CleanPass {
    /// (epoch, last segment, capacity in blocks).
    victims: Vec<(u64, u64, u64)>,
    /// Segments still to relocate: (epoch, segment, live (lba, target)).
    todo: VecDeque<(u64, u64, Vec<(u64, Target)>)>,
    nodes: HashMap<u64, Vec<u32>>,
    moved: u64,
    t0: Instant,
}

impl CleanPass {
    pub fn done(&self) -> bool {
        self.todo.is_empty()
    }
    pub fn victims(&self) -> usize {
        self.victims.len()
    }
    /// Live blocks still to relocate.
    pub fn remaining(&self) -> u64 {
        self.todo.iter().map(|t| t.2.len() as u64).sum()
    }
}

/// (bytes used, bytes total) over the up chunk servers (unreachable ones
/// left out), as seen by a stripe: every shard of an epoch needs room on
/// its node, so the fullest node decides. "Used" is the total minus the
/// smallest per-node free fraction of it (a plain sum would show free space
/// while one drive is already refusing shards).
pub async fn cluster_usage(data: &Client) -> (u64, u64) {
    let nodes = data.up_nodes();
    let usage: Vec<(u64, u64)> = futures::future::join_all(nodes.iter().map(|&n| data.node_usage(n))).await.into_iter().flatten().collect();
    stripe_usage(&usage)
}

/// See `cluster_usage`.
pub fn stripe_usage(usage: &[(u64, u64)]) -> (u64, u64) {
    let total: u64 = usage.iter().map(|u| u.1).sum();
    let min_free = usage.iter().filter(|u| u.1 > 0).map(|u| u.1.saturating_sub(u.0) as f64 / u.1 as f64).fold(f64::INFINITY, f64::min);
    if total == 0 || !min_free.is_finite() {
        return (0, total);
    }
    (total - (min_free * total as f64) as u64, total)
}

// ------------------------------------------------------- offline (fsck)

/// One segment as `owfs-fsck` sees it: decoded from the shards it could
/// read, with every shard re-encoded exactly as the writer stored it.
pub struct SegmentImage {
    /// A block-map checkpoint segment (else data).
    pub is_map: bool,
    /// Shards it decoded from.
    pub present: usize,
    /// All `k + m` shards, byte-identical to what the writer stored (data
    /// shards trimmed to the rows they use), for rebuilding a lost one.
    pub shards: Vec<Vec<u8>>,
    /// Map segments: the payload slots (after the summary), in order.
    pub payload: Vec<u8>,
    /// Data segments: (first LBA, block count, hole) per summary entry.
    pub entries: Vec<(u64, u32, bool)>,
}

/// Decode segment `seg` of `epoch` of volume `ino` from its shards as read
/// off the devices (`None` = missing or corrupt). None if it doesn't decode.
pub fn decode_segment_offline(ino: u64, k: usize, m: usize, epoch: u64, seg: u64, shards: Vec<Option<Vec<u8>>>) -> Option<SegmentImage> {
    let d = decode_fetched(ino, k, m, epoch, seg, shards)?;
    let slots: Vec<u8> = (0..d.summary.slots as usize).flat_map(|s| d.slot(s).to_vec()).collect();
    let shards = encode_segment(k, m, &slots).ok()?;
    let payload = slots[d.summary.sum_blocks as usize * BLOCK..].to_vec();
    Some(SegmentImage {
        is_map: d.summary.kind == KIND_MAP,
        present: d.present,
        shards,
        payload,
        entries: d.summary.entries.iter().map(|e| (e.lba, e.count, e.kind == Kind::Hole)).collect(),
    })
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

/// A 4 KiB block inside a shared slab: a write copies its data once into
/// one slab, and every block of it (pending, then in a cut segment, then
/// handed to the encoder) refers to that copy.
#[derive(Clone)]
struct BlockRef {
    slab: Arc<[u8]>,
    off: usize,
}

impl BlockRef {
    fn bytes(&self) -> &[u8] {
        &self.slab[self.off..self.off + BLOCK]
    }
    /// Every block of `slab` (whole blocks).
    fn split(slab: Arc<[u8]>) -> impl Iterator<Item = BlockRef> {
        (0..slab.len() / BLOCK).map(move |i| BlockRef { slab: slab.clone(), off: i * BLOCK })
    }
}

/// Pending blocks (and holes) cut into one segment, queued for the log
/// writer or in flight. Still readable from here until the segment is in
/// the map.
struct Cut {
    /// Log order: cuts are written, and applied to the map, in this order.
    seq: u64,
    entries: Vec<Entry>,
    /// LBAs of the data blocks, ascending; block `i` is `blocks[i]`.
    lbas: Vec<u64>,
    blocks: Vec<BlockRef>,
    /// Hole runs (lba, count).
    holes: Vec<(u64, u64)>,
}

/// A cut as it is stored, after data reduction (docs/design-reduce.md).
struct Built {
    entries: Vec<Entry>,
    sum_blocks: u32,
    /// Plain data slots, in slot order: indices into the cut's blocks.
    plain: Vec<usize>,
    /// The packed area (compressed units back to back), padded to whole slots.
    packed: Vec<u8>,
    tags: Option<Vec<u32>>,
    /// Dedup: (content hash, LBA, segment holding the data if not this one).
    hashes: Vec<(Hash, u64, Option<(u64, u64)>)>,
}

/// A segment the log writer stored, waiting to be applied in log order.
struct Landed {
    epoch: u64,
    seg: u64,
    sum_blocks: u32,
    entries: Vec<Entry>,
    /// Its integrity tags (None: untagged), cached for read verification.
    tags: Option<Vec<u32>>,
    hashes: Vec<(Hash, u64, Option<(u64, u64)>)>,
}

/// Where a block of a segment being built goes, before the summary size
/// (and so every slot number) is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Loc {
    /// Plain data slot `p` (counted from the first plain slot).
    Plain(usize),
    /// Block `k` of compressed unit `u` of this segment.
    Unit(usize, u8),
    /// Already stored (dedup hit in an earlier segment).
    Fixed(Target),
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

/// Write and cleaner counters for one volume (since open). Shard bytes are
/// what the chunk servers were asked to store (data + parity + summaries,
/// map checkpoints included); each shard also costs the chunk store one
/// 4 KiB header block, counted in `shards`.
#[derive(Debug, Default)]
pub struct SegCounters {
    pub shard_bytes: std::sync::atomic::AtomicU64,
    pub shards: std::sync::atomic::AtomicU64,
    pub segments: std::sync::atomic::AtomicU64,
    /// Of `shard_bytes`: map checkpoint segments.
    pub ckpt_shard_bytes: std::sync::atomic::AtomicU64,
    pub checkpoints: std::sync::atomic::AtomicU64,
    /// Blocks the cleaner relocated, epochs it freed, passes that freed any.
    pub clean_blocks: std::sync::atomic::AtomicU64,
    pub clean_epochs: std::sync::atomic::AtomicU64,
    pub clean_passes: std::sync::atomic::AtomicU64,
    /// Wall time inside cleaner passes (microseconds).
    pub clean_us: std::sync::atomic::AtomicU64,
}

/// Chunks of freed epochs due for deletion (`SegVolume::take_purge`). Needs
/// no volume: run it without holding any lock on one.
pub struct Purge {
    data: Client,
    ino: u64,
    /// (epoch, last segment, nodes by shard position).
    due: Vec<(u64, u64, Vec<u32>)>,
}

impl Purge {
    /// Epochs to delete.
    pub fn epochs(&self) -> usize {
        self.due.len()
    }

    /// Delete the chunks, 64 requests in flight (best effort: a failed
    /// delete leaves an orphan for scrub).
    pub async fn run(self) {
        let (data, ino) = (&self.data, self.ino);
        let mut dels = FuturesUnordered::new();
        for (e, last, nodes) in &self.due {
            for seg in 1..=*last {
                for (i, &n) in nodes.iter().enumerate() {
                    if n != NO_NODE {
                        let e = *e;
                        dels.push(async move { data.delete_shard(n, &seg_chunk(ino, e, seg, i)).await });
                    }
                    while dels.len() >= 64 {
                        dels.next().await;
                    }
                }
            }
        }
        while dels.next().await.is_some() {}
    }
}

/// A point-in-time copy of `SegCounters` plus space accounting.
#[derive(Debug, Default, Clone, Copy)]
pub struct SegStats {
    pub shard_bytes: u64,
    pub shards: u64,
    pub segments: u64,
    pub ckpt_shard_bytes: u64,
    pub checkpoints: u64,
    pub clean_blocks: u64,
    pub clean_epochs: u64,
    pub clean_passes: u64,
    pub clean_us: u64,
    /// Live blocks (in the map) and blocks of capacity in sealed epochs.
    pub live_blocks: u64,
    pub sealed_cap_blocks: u64,
    pub epochs: u64,
    pub map_extents: u64,
}

/// Everything a volume's readers, writers and log writer share.
struct State {
    /// When recently failed nodes were last given another chance.
    relaxed_at: Option<Instant>,
    size: u64,
    epochs: Vec<(u64, Vec<u32>)>,
    map: ExtentMap,
    /// Next (epoch, segment) replay looks at.
    cursor: (u64, u64),
    writer: Option<Writer>,
    is_writer: bool,
    /// Written but not yet cut into a segment: LBA -> block.
    pend: BTreeMap<u64, BlockRef>,
    /// Zeroed but not yet cut (always disjoint from `pend`).
    pend_holes: ExtentMap,
    avoid: HashMap<u32, Instant>,
    /// When avoided nodes were last probed to end a degraded epoch early
    /// (`readmit_avoided`).
    readmit_at: Option<Instant>,
    /// Opened as a read-only view of this snapshot.
    snapshot: Option<String>,
    /// Sealed epochs (epoch, last segment), from metadata.
    sealed: Vec<(u64, u64)>,
    /// An epoch this writer has left (or the previous writer's, when we
    /// just took over) and its last segment, recorded as sealed when the
    /// next epoch starts.
    to_seal: Option<(u64, u64)>,
    /// A segment was written degraded: the next one starts a new epoch.
    close_requested: bool,
    /// Epochs the cleaner freed in metadata, waiting out a grace period
    /// before their chunks are deleted (readers elsewhere may still have
    /// them mapped until they refresh): (freed at, epoch, last seg, nodes).
    doomed: Vec<(Instant, u64, u64, Vec<u32>, u64)>,
    /// Victims the cleaner emptied, waiting for a checkpoint before they
    /// are freed: (epoch, last segment, capacity in blocks).
    cleaned: Vec<(u64, u64, u64)>,
    /// Blocks the cleaner relocated to empty the victims in `cleaned`
    /// (their net gain is capacity minus this).
    cleaned_moved: u64,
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
    /// Newest segment position known durable and part of the log (applied
    /// cuts and directly written map segments).
    durable_tail: Option<(u64, u64)>,
    /// Replay stopped at a segment of an open epoch that may have been
    /// acknowledged but can't be read now: the map is incomplete, so reads
    /// fail (and retry the replay) until it can be read.
    replay_blocked: bool,
    /// When a read may next retry a blocked replay.
    replay_retry_at: Option<Instant>,
    /// Integrity tags by segment (W1): the summary of every tagged data
    /// segment reads have verified against (`None`: an untagged, v1
    /// segment). Filled by replay, else loaded on a segment's first read.
    /// Data reduction for new segments (the volume's setting).
    reduce: Reduce,
    /// Write integrity tags (summary v2) in data segments.
    tagged: bool,
    /// Dedup: recently written blocks by content hash.
    dedup: DedupIndex,
    /// Epochs the cleaner is emptying: dedup must not reference them.
    cleaning: HashSet<u64>,
    /// Encrypted volumes: (epoch, key generation), from metadata.
    epoch_keys: Vec<(u64, u8)>,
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
    /// Epochs each snapshot's map points into (snapshots never change).
    pin_cache: Mutex<HashMap<(String, u64, u64), HashSet<u64>>>,
    /// Test hook: the next segment put panics.
    panic_next_put: std::sync::atomic::AtomicBool,
    /// The log writer panicked and does nothing more: start a new one even
    /// if its task hasn't finished unwinding yet (a flush right after the
    /// panic otherwise waited forever for a writer that was never restarted).
    writer_dead: std::sync::atomic::AtomicBool,
    /// How long writes ride out unavailable nodes (milliseconds).
    patience_ms: std::sync::atomic::AtomicU64,
    /// Recent mean shard-read latency (ns, moving average): sets when a
    /// read gets hedged.
    read_lat_ns: std::sync::atomic::AtomicU64,
    /// Per-node moving mean of shard-read latency (ns), including reads
    /// abandoned to a hedge (their age when dropped): the slow-node signal.
    /// Every shard read updates it, from every worker: atomics under a
    /// read lock (the write lock only adds a node), never a mutex.
    node_lat: std::sync::RwLock<HashMap<u32, NodeLat>>,
    /// Start of the current `SLOW_WINDOW` (ns since `lat_base`).
    lat_window: std::sync::atomic::AtomicU64,
    lat_base: Instant,
    /// Budget of extra shard reads, in thousandths of a read: each primary
    /// shard read earns `HEDGE_EARN`, an extra read costs 1000, capped at
    /// `HEDGE_BURST`.
    hedge_milli: std::sync::atomic::AtomicI64,
    /// Reads to a slow node: every `SLOW_PROBE_EVERY`th still goes to it.
    slow_probe: std::sync::atomic::AtomicU64,
    /// Test hook: reads from this node (+1; 0 = none) take this long (ms).
    slow_node_for_test: std::sync::atomic::AtomicU64,
    /// Blocks whose data didn't match their integrity tag / of those, ones
    /// rebuilt correctly from the other shards (W1).
    bad_blocks: std::sync::atomic::AtomicU64,
    /// Segment summaries for read verification (W1). Its own lock, held
    /// only for a lookup or insert: kept out of `st`, which every read and
    /// the writer contend on. Lock order: `st` before `tags`.
    tags: Mutex<TagCache>,
    repaired_blocks: std::sync::atomic::AtomicU64,
    counters: SegCounters,
    /// Write-lease generation + 1 (0: none), sent with epoch starts,
    /// checkpoints and snapshots (design-fencing.md).
    fence: std::sync::atomic::AtomicU64,
}

impl Shared {
    fn fence(&self) -> Option<u64> {
        self.fence.load(std::sync::atomic::Ordering::Acquire).checked_sub(1)
    }

    /// Encrypted volume: its cipher and the key generation `epoch` was
    /// written with. None for a plaintext volume.
    fn epoch_cipher(&self, epoch: u64) -> Result<Option<(Arc<owfs_crypt::VolumeCipher>, u8)>, ClientError> {
        let Some(c) = self.data.cipher(self.ino) else { return Ok(None) };
        let g = self.st.lock().unwrap().epoch_keys.iter().find(|(e, _)| *e == epoch).map(|&(_, g)| g);
        let g = g.ok_or_else(|| ClientError::Crypt(format!("volume {}: epoch {epoch} names no key generation", self.ino)))?;
        Ok(Some((c, g)))
    }

    /// Integrity tags of an encrypted segment are stored masked,
    /// `crc32c(block) ^ tag_mask(gen, family, tag index)` (a one-time pad:
    /// a segment's place is written once), so plaintext summaries don't
    /// give away CRCs of plaintext blocks. XOR is its own inverse: this
    /// masks plain tags and unmasks stored ones. Plaintext volumes: no-op.
    fn xor_tag_masks(&self, epoch: u64, seg: u64, tags: &mut [u32]) -> Result<(), ClientError> {
        let Some((c, g)) = self.epoch_cipher(epoch)? else { return Ok(()) };
        let fam = self.seg_family(epoch, seg);
        for (i, t) in tags.iter_mut().enumerate() {
            *t ^= c.tag_mask(g, fam, i as u32).map_err(|e| ClientError::Crypt(e.to_string()))?;
        }
        Ok(())
    }

    /// A summary as read from storage, with plain tags (what reads check
    /// blocks against). Without the epoch's key the tags can't be checked:
    /// they are dropped (the segment counts as untagged) rather than
    /// reported as mismatches.
    fn unmask_summary(&self, mut s: Summary) -> Summary {
        if let Some(t) = s.tags.as_mut() {
            if let Err(e) = self.xor_tag_masks(s.epoch, s.seg, t) {
                tracing::warn!(ino = self.ino, epoch = s.epoch, seg = s.seg, error = %e, "can't unmask integrity tags");
                s.tags = None;
            }
        }
        s
    }

    /// The tweak family of segment `seg` of `epoch`: the same identity as
    /// its chunks (`SEG_STRIPE | epoch`, version = segment), so it can't
    /// collide with a stripe's. Blocks are numbered by slot.
    fn seg_family(&self, epoch: u64, seg: u64) -> owfs_crypt::Family {
        owfs_crypt::Family { ino: self.ino, stripe: SEG_STRIPE | epoch, version: seg }
    }

    /// Encrypt whole slots `first..` of a data segment in place.
    fn seal_slots(&self, epoch: u64, seg: u64, first: u32, buf: &mut [u8]) -> Result<(), ClientError> {
        let Some((c, g)) = self.epoch_cipher(epoch)? else { return Ok(()) };
        c.encrypt_blocks(g, self.seg_family(epoch, seg), first, buf).map_err(|e| ClientError::Crypt(e.to_string()))
    }

    /// Decrypt whole data slots `first..` of a segment in place (after
    /// their CRC checks / rebuild, before unpacking). No-op if plaintext.
    fn open_slots(&self, epoch: u64, seg: u64, first: u32, buf: &mut [u8]) -> Result<(), ClientError> {
        let Some((c, g)) = self.epoch_cipher(epoch)? else { return Ok(()) };
        c.decrypt_blocks(g, self.seg_family(epoch, seg), first, buf).map_err(|e| ClientError::Crypt(e.to_string()))
    }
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
/// A segment counts as written once `write_quorum` (k + 1) shards are
/// durable. If one gets fewer, the log writer lets everything in flight
/// finish, closes the epoch just before it (sealed there when the next
/// epoch starts, so replay never looks past it), and writes the failed
/// segment *and every later one* again in a new epoch, in order. Segments
/// in flight are always in the current epoch: before opening a new one the
/// log writer waits for them, so an epoch is sealed exactly at its last
/// durable segment.
pub struct SegVolume {
    sh: Arc<Shared>,
    driver: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Serializes read-modify-write of partially written blocks, so two
    /// concurrent writes to different bytes of one block both land.
    rmw: tokio::sync::Mutex<()>,
    /// Serializes replays started by reads (a blocked replay retried);
    /// `reload` replays under `&mut self`.
    replaying: tokio::sync::Mutex<()>,
    /// Linked clone: the snapshot this volume was cloned from (the inode's
    /// `origin`), or a mounted backup (`SegLog.remote`). Blocks this
    /// volume's own map has never seen (neither written nor zeroed) read
    /// from it. A base never changes, so it's opened once.
    base: Option<Base>,
}

/// What a volume's unwritten blocks read from.
enum Base {
    Snapshot(Arc<SegVolume>),
    Remote(Arc<crate::tier::RemoteImage>),
}

impl Base {
    fn size(&self) -> u64 {
        match self {
            Base::Snapshot(v) => v.size(),
            Base::Remote(r) => r.size(),
        }
    }
    fn read_blocks(&self, lba: u64, n: u64) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, ClientError>> + Send + '_>> {
        match self {
            Base::Snapshot(v) => Box::pin(v.read_blocks(lba, n)),
            Base::Remote(r) => Box::pin(r.read(lba * BLOCK as u64, n * BLOCK as u64)),
        }
    }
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
    /// Open a volume (replayed map). Boxed: a linked clone opens its base
    /// snapshot, which may itself be a clone (recursion).
    pub fn open(meta: MetaClient, data: Client, ino: u64) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Self, ClientError>> + Send>> {
        Box::pin(Self::open_inner(meta, data, ino))
    }

    async fn open_inner(meta: MetaClient, data: Client, ino: u64) -> Result<Self, ClientError> {
        // The volume's own layout (k, m, segment size), not the cluster's.
        let inode = meta.inode(ino).await?;
        let data = data.for_inode(&inode)?;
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
            readmit_at: None,
            snapshot: None,
            sealed: vec![],
            to_seal: None,
            close_requested: false,
            doomed: Vec::new(),
            cleaned: Vec::new(),
            cleaned_moved: 0,
            segs_since_ckpt: 0,
            checkpoint: None,
            cuts: VecDeque::new(),
            next_cut: 0,
            applied: 0,
            error: None,
            durable_tail: None,
            replay_blocked: false,
            replay_retry_at: None,
            relaxed_at: None,
            reduce: Reduce::default(),
            tagged: false,
            dedup: DedupIndex::from_env(),
            cleaning: HashSet::new(),
            epoch_keys: vec![],
        };
        let sh = Shared {
            patience_ms: std::sync::atomic::AtomicU64::new(write_patience().as_millis() as u64),
            read_lat_ns: Default::default(),
            node_lat: Default::default(),
            lat_window: Default::default(),
            lat_base: Instant::now(),
            hedge_milli: std::sync::atomic::AtomicI64::new(HEDGE_BURST),
            slow_probe: Default::default(),
            slow_node_for_test: Default::default(),
            bad_blocks: Default::default(),
            tags: Mutex::default(),
            repaired_blocks: Default::default(),
            fence: Default::default(),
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
            pin_cache: Mutex::default(),
            panic_next_put: Default::default(),
            writer_dead: Default::default(),
            counters: SegCounters::default(),
        };
        sh.data.ensure_tier(&sh.meta);
        let origin = inode.origin;
        let remote = inode.seg.as_ref().and_then(|s| s.remote.clone());
        let base = match (origin, remote) {
            (Some(o), _) => Some(Base::Snapshot(Arc::new(Self::open_snapshot(sh.meta.clone(), sh.data.clone(), o.ino, &o.snapshot).await?))),
            (None, Some(r)) => Some(Base::Remote(Arc::new(crate::tier::RemoteImage::open_with(&r, Some(&sh.meta)).await?))),
            (None, None) => None,
        };
        let v = Self { sh: Arc::new(sh), driver: Mutex::new(None), rmw: tokio::sync::Mutex::new(()), replaying: Default::default(), base };
        match v.replay_all().await {
            Ok(_) => {}
            // Open anyway: reads fail until the segment can be read, and
            // then the volume recovers by itself (a refusal to open would
            // need someone to retry it).
            Err(e) if v.st().replay_blocked => tracing::warn!(ino, error = %e, "volume opened with its replay blocked"),
            Err(e) => return Err(e),
        }
        Ok(v)
    }

    /// A linked clone (reads fall through to the snapshot it came from).
    pub fn is_clone(&self) -> bool {
        matches!(self.base, Some(Base::Snapshot(_)))
    }

    /// A mounted backup (reads of unwritten blocks go to the object store).
    pub fn is_mounted_backup(&self) -> bool {
        matches!(self.base, Some(Base::Remote(_)))
    }

    fn st(&self) -> std::sync::MutexGuard<'_, State> {
        self.sh.st.lock().unwrap()
    }

    /// The volume grew (online resize): new blocks read as zeros.
    pub fn adopt_size(&mut self, size: u64) {
        let mut st = self.st();
        if st.snapshot.is_none() && size > st.size {
            st.size = size;
        }
    }

    /// How long writes wait out unavailable nodes before failing (default
    /// 60 s or `OWFS_WRITE_PATIENCE` seconds).
    pub fn set_write_patience(&self, d: Duration) {
        self.sh.patience_ms.store(d.as_millis() as u64, std::sync::atomic::Ordering::Relaxed);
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

    /// A copy of the block map (snapshot diffs for incremental backups).
    pub fn block_map(&self) -> ExtentMap {
        self.st().map.clone()
    }

    /// Open snapshot `name` read-only: the map it pinned, nothing replayed.
    pub async fn open_snapshot(meta: MetaClient, data: Client, ino: u64, name: &str) -> Result<Self, ClientError> {
        let v = Self::open(meta, data, ino).await?;
        let (_, seg) = v.seglog().await?;
        let snap = seg.snapshot(name).cloned().ok_or(ClientError::Fs(FsError::NotFound))?;
        let map = v.load_checkpoint(&seg.epochs, &snap.ckpt).await?;
        {
            let mut st = v.st();
            st.map = map;
            st.size = snap.size;
            st.snapshot = Some(name.to_string());
        }
        Ok(v)
    }

    /// The write-lease generation this writer holds (from the lease grant).
    pub fn set_fence(&self, gen: Option<u64>) {
        self.sh.fence.store(gen.map_or(0, |g| g + 1), std::sync::atomic::Ordering::Release);
    }

    pub fn read_only(&self) -> bool {
        self.st().snapshot.is_some()
    }

    fn check_writable(&self) -> Result<(), ClientError> {
        match &self.st().snapshot {
            Some(s) => Err(ClientError::ReadOnly(s.clone())),
            None => Ok(()),
        }
    }

    fn require_writer(&self, what: &str) -> Result<(), ClientError> {
        self.check_writable()?;
        if !self.st().is_writer {
            return Err(ClientError::Meta(format!("{what} needs the writer (hold the write lease)")));
        }
        Ok(())
    }

    /// Take snapshot `name` of everything written so far (writer only):
    /// flush, checkpoint the map, and pin that checkpoint in metadata.
    pub async fn snapshot(&mut self, name: &str) -> Result<(), ClientError> {
        self.require_writer("snapshot")?;
        self.checkpoint().await?;
        let (ckpt, size) = {
            let st = self.st();
            (st.checkpoint.expect("just checkpointed"), st.size)
        };
        self.sh.meta.seg_snapshot_fenced(self.sh.ino, name, ckpt, size, self.sh.fence()).await
    }

    /// Make the volume's contents those of snapshot `name` again (writer
    /// only). Blocks written since become garbage for the cleaner. Rolling
    /// back across a shrink isn't supported (volumes only grow).
    pub async fn rollback(&mut self, name: &str) -> Result<(), ClientError> {
        self.require_writer("rollback")?;
        self.flush().await?;
        let (_, seg) = self.seglog().await?;
        let snap = seg.snapshot(name).cloned().ok_or(ClientError::Fs(FsError::NotFound))?;
        if snap.size > self.size() {
            return Err(ClientError::Meta(format!("volume {}: snapshot {name} is larger than the volume", self.sh.ino)));
        }
        let map = self.load_checkpoint(&seg.epochs, &snap.ckpt).await?;
        self.st().map = map;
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
            let cached = self.sh.pin_cache.lock().unwrap().get(&key).cloned();
            let epochs = match cached {
                Some(e) => e,
                None => {
                    let m = self.load_checkpoint(&seg.epochs, &s.ckpt).await?;
                    let e: HashSet<u64> = m
                        .iter()
                        .filter_map(|(_, _, t)| t.epoch())
                        .collect();
                    self.sh.pin_cache.lock().unwrap().insert(key, e.clone());
                    e
                }
            };
            pinned.extend(epochs);
        }
        Ok(pinned)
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
        // Encrypted volume: (re)load its keys (a no-op while current; picks
        // up a generation the writer added by rekeying).
        crate::cache::install_keys(&self.sh.meta, &self.sh.data, &i).await?;
        let seg = i.seg.ok_or_else(|| ClientError::Meta(format!("inode {} is not a segment volume", self.sh.ino)))?;
        Ok((i.size, seg))
    }

    // ------------------------------------------------------------ replay

    /// Replay from the latest checkpoint. Returns the replayed data
    /// segments that are missing shards near the end of their epoch (see
    /// `replay_forward`).
    /// Boxed: a cold path with deep futures that would otherwise be
    /// embedded in every read and write future.
    async fn replay_all(&self) -> Result<Vec<(u64, u64)>, ClientError> {
        Box::pin(self.replay_all_inner()).await
    }

    async fn replay_all_inner(&self) -> Result<Vec<(u64, u64)>, ClientError> {
        let (size, seg) = self.seglog().await?;
        if let Some(t) = self.sh.data.tier() {
            t.learn_epochs(self.sh.ino, &seg.tiered);
        }
        let (map, cursor) = match seg.checkpoint {
            Some(c) => (self.load_checkpoint(&seg.epochs, &c).await?, (c.epoch, c.first_seg + c.nsegs)),
            None => (ExtentMap::default(), (seg.epochs.first().map_or(0, |e| e.0), 1)),
        };
        {
            let mut st = self.st();
            st.size = size;
            st.epochs = seg.epochs;
            st.sealed = seg.sealed;
            st.epoch_keys = seg.epoch_keys;
            st.checkpoint = seg.checkpoint;
            st.map = map;
            st.cursor = cursor;
            st.reduce = seg.reduce;
            if !st.reduce.is_off() && self.sh.max_slots * BLOCK > u32::MAX as usize {
                tracing::warn!(ino = self.sh.ino, "segments of 4 GiB or more can't hold compressed units; data reduction off");
                st.reduce = Reduce::default();
            }
        }
        self.replay_forward().await
    }

    /// Apply every segment from the cursor on. A sealed epoch is replayed
    /// exactly to its last segment, and one that won't decode there is data
    /// loss (an error, not zeros); an open epoch ends at its first segment
    /// that won't decode *and* can't have reached the write quorum (an
    /// unacknowledged tail). One that won't decode but may have been
    /// acknowledged (holders unreachable) is an error: the cursor stays on
    /// it, and a new writer doesn't seal past it.
    ///
    /// Returns the **suspect** segments: in open epochs, data segments
    /// within the last `WINDOW` positions replayed that lack shards their
    /// epoch placed. Those may have been in flight when their writer died (a
    /// put cut short): they decode, but with less redundancy than promised.
    /// Boxed: a cold path with deep futures that would otherwise be
    /// embedded in every read and write future.
    async fn replay_forward(&self) -> Result<Vec<(u64, u64)>, ClientError> {
        let _g = self.replaying.lock().await;
        self.replay_forward_locked().await
    }

    /// `replay_forward` with `replaying` already held: replays never
    /// overlap (two would start from the same cursor, and one that stops
    /// early would set it back).
    async fn replay_forward_locked(&self) -> Result<Vec<(u64, u64)>, ClientError> {
        Box::pin(self.replay_forward_inner()).await
    }

    async fn replay_forward_inner(&self) -> Result<Vec<(u64, u64)>, ClientError> {
        let (cursor, epochs, sealed) = {
            let st = self.st();
            (st.cursor, st.epochs.iter().filter(|e| e.0 >= st.cursor.0).cloned().collect::<Vec<_>>(), st.sealed.clone())
        };
        // Summaries found, applied to the map in one go under the state lock
        // at the end: reads run concurrently with a replay (the blocked-replay
        // retry runs on the read path), and must never see a map that is
        // empty or only partly replayed.
        let mut found: Vec<Summary> = Vec::new();
        let mut cur = cursor;
        let mut suspects = Vec::new();
        let mut result = Ok(());
        let mut blocked = false;
        let mut tagged: Vec<((u64, u64), Option<Arc<Summary>>)> = Vec::new();
        'epochs: for (e, nodes) in epochs {
            let mut s = if e == cursor.0 { cursor.1 } else { 1 };
            let last = sealed.iter().find(|(x, _)| *x == e).map(|(_, n)| *n);
            let placed = nodes.iter().filter(|&&n| n != NO_NODE).count();
            let mut partial: Vec<u64> = Vec::new();
            loop {
                if last.is_some_and(|n| s > n) {
                    break; // a sealed epoch ends exactly here
                }
                let (got, not_written) = match last {
                    Some(_) => (self.sh.fetch_segment_on(e, s, &nodes).await, 0),
                    None => self.sh.fetch_segment_counted(e, s, &nodes).await,
                };
                match got {
                    Some(d) => {
                        if d.summary.kind == KIND_DATA {
                            let plain = d.summary.tags.is_some().then(|| self.sh.unmask_summary(d.summary.clone()));
                            tagged.push(((e, s), plain.filter(|p| p.tags.is_some()).map(Arc::new)));
                            found.push(d.summary);
                            if d.present < placed {
                                partial.push(s);
                            }
                        }
                        s += 1;
                    }
                    None if last.is_some() => {
                        result = Err(ClientError::Meta(format!(
                            "volume {}: epoch {e} segment {s} is unreadable (more than {} shards lost); data loss",
                            self.sh.ino, self.sh.m
                        )));
                        cur = (e, s);
                        break 'epochs;
                    }
                    // So few shards can exist that it never reached the
                    // write quorum: never acknowledged, the end of the log.
                    None if not_written > self.sh.k + self.sh.m - self.sh.write_quorum() => break,
                    // It may have been acknowledged and its holders are just
                    // unreachable: stopping here would serve older data (or
                    // zeros) for it, and a new writer would seal the epoch
                    // before it, losing it for good. Fail (the cursor stays
                    // here, so the next refresh tries again).
                    None => {
                        tracing::warn!(
                            ino = self.sh.ino,
                            epoch = e,
                            seg = s,
                            not_written,
                            "segment unreadable but possibly acknowledged (shard holders unreachable): not replaying past it"
                        );
                        result = Err(ClientError::Unreadable { stripe: SEG_STRIPE | e, got: 0, needed: self.sh.k });
                        blocked = true;
                        cur = (e, s);
                        break 'epochs;
                    }
                }
            }
            if last.is_none() {
                suspects.extend(partial.into_iter().filter(|&p| p + WINDOW as u64 >= s).map(|p| (e, p)));
            }
            cur = (e, s);
        }
        let mut st = self.st();
        for sum in &found {
            apply_summary(&mut st.map, sum);
        }
        st.cursor = cur;
        st.replay_blocked = blocked;
        {
            let mut tags = self.sh.tags.lock().unwrap();
            for (k, v) in tagged {
                tags.insert(k, v);
            }
        }
        st.replay_retry_at = blocked.then(|| Instant::now() + Duration::from_secs(1));
        result.map(|()| suspects)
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
    /// checkpoint or the cleaner freed an epoch). Does nothing while writes
    /// are buffered or in flight, or for a snapshot.
    ///
    /// Becoming the writer seals the previous writer's last epoch where our
    /// replay stopped, right away (by opening our first epoch): that is a
    /// **fence**. A writer that died may have had segments in flight whose
    /// shards still arrive after our replay; a later replay must never pick
    /// them up, or blocks we never wrote would change. Before that, blocks
    /// in segments the dead writer left short of shards are written again.
    pub async fn reload(&mut self, as_writer: bool) -> Result<(), ClientError> {
        {
            let st = self.st();
            if st.snapshot.is_some() || !st.pend.is_empty() || !st.pend_holes.is_empty() || !st.cuts.is_empty() {
                return Ok(());
            }
        }
        if as_writer {
            // Segment format v2 (integrity tags) once the whole cluster reads it.
            let v2 = self.sh.meta.level().await.is_ok_and(|l| l.level >= LEVEL_BLOCK_CRC);
            let suspects = self.replay_all().await?;
            {
                let mut st = self.st();
                st.tagged = v2 || !st.reduce.is_off();
            }
            {
                let mut st = self.st();
                st.writer = None;
                st.close_requested = false;
                // The previous writer's epoch ends at what replay could read.
                st.to_seal = st
                    .epochs
                    .last()
                    .filter(|(e, _)| st.sealed.iter().all(|(x, _)| x != e))
                    .map(|(e, _)| (*e, if st.cursor.0 == *e { st.cursor.1 - 1 } else { 0 }));
                st.is_writer = true;
                st.segs_since_ckpt = 0;
            }
            self.rewrite(&suspects).await?;
            if self.st().to_seal.is_some() {
                self.sh.open_epoch().await?;
            }
        } else {
            let (size, seg) = self.seglog().await?;
            let restart = {
                let st = self.st();
                seg.checkpoint != st.checkpoint || st.epochs.iter().any(|(e, _)| seg.nodes(*e).is_none())
            };
            if restart {
                return self.replay_all().await.map(|_| ());
            }
            {
                let mut st = self.st();
                st.size = size;
                st.epochs = seg.epochs;
                st.sealed = seg.sealed;
                st.epoch_keys = seg.epoch_keys;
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
            .filter(|(_, _, t)| t.segment().is_some_and(|s| want.contains(&s)))
            .map(|(s, l, _)| (s, l))
            .collect();
        tracing::info!(ino = self.sh.ino, segments = segs.len(), runs = runs.len(), "re-protecting segments a previous writer left incomplete");
        for (lba, n) in runs {
            let d = Box::pin(self.read_blocks(lba, n)).await?; // cold: takeover only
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
        // Too few shards readable is usually transient (a node restarting,
        // a request timeout or open circuit breaker on a loaded host):
        // retry with a backoff before failing the read (CI's 4-vCPU runner
        // failed reads with got 0 while every shard existed).
        let deadline = Instant::now() + READ_PATIENCE;
        let mut wait = Duration::from_millis(100);
        let mut blocks = loop {
            match self.read_blocks(first, last - first + 1).await {
                Err(e @ ClientError::Unreadable { .. }) if Instant::now() + wait < deadline => {
                    tracing::warn!(ino = self.sh.ino, off, len, error = %e, ?wait, "read: too few shards readable; retrying");
                    tokio::time::sleep(wait).await;
                    wait = (wait * 2).min(Duration::from_secs(2));
                }
                r => break r?,
            }
        };
        let a = (off - first * BLOCK as u64) as usize;
        if a == 0 && blocks.len() == len as usize {
            return Ok(blocks);
        }
        blocks.drain(..a);
        blocks.truncate(len as usize);
        Ok(blocks)
    }

    /// The replay is blocked (see `State::replay_blocked`): try it again,
    /// at most once a second; until it gets through, reads fail.
    async fn retry_blocked_replay(&self) -> Result<(), ClientError> {
        let blocked = || ClientError::Meta(format!("volume {}: replay blocked by an unreadable segment; retrying", self.sh.ino));
        let _g = self.replaying.lock().await;
        {
            let st = self.st();
            if !st.replay_blocked {
                return Ok(()); // another read got it through
            }
            if st.replay_retry_at.is_some_and(|t| Instant::now() < t) {
                return Err(blocked());
            }
        }
        // Map and cursor move together; other reads wait on the flag.
        self.replay_forward_locked().await.map(|_| ())
    }

    /// Whole blocks `[lba, lba + n)`.
    async fn read_blocks(&self, lba: u64, n: u64) -> Result<Vec<u8>, ClientError> {
        if self.st().replay_blocked {
            self.retry_blocked_replay().await?;
        }
        let end = lba + n;
        // One consistent snapshot: durable runs, then (newer) cut segments,
        // then (newest) pending blocks and holes.
        let (runs, cuts, pend, holes, gaps) = {
            let st = self.st();
            let mut runs: Vec<(u64, u64, Target, Vec<u32>)> = Vec::new();
            // Never written nor zeroed here: a clone reads its base there.
            let mut gaps: Vec<(u64, u64)> = Vec::new();
            for (s, len, t) in st.map.runs(lba, n) {
                if t.is_none() && self.base.is_some() {
                    gaps.push((s, len));
                }
                if let Some(epoch) = t.and_then(|t| t.epoch()) {
                    let t = t.unwrap();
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
            let pend: Vec<(u64, BlockRef)> = st.pend.range(lba..end).map(|(&b, d)| (b, d.clone())).collect();
            let holes: Vec<(u64, u64)> =
                st.pend_holes.runs(lba, n).into_iter().filter(|r| r.2.is_some()).map(|(s, l, _)| (s, l)).collect();
            (runs, cuts, pend, holes, gaps)
        };
        if cuts.is_empty() && pend.is_empty() && holes.is_empty() {
            match (runs.as_slice(), gaps.as_slice(), &self.base) {
                // A clone that hasn't touched this range: all from its base.
                ([], [(s, len)], Some(base)) if *s == lba && *len == n && end <= base.size().div_ceil(BLOCK as u64) => {
                    return Box::pin(base.read_blocks(lba, n)).await;
                }
                // Never written (and nothing to fall through to): zeros
                // without I/O (calloc'd, no fill).
                ([], [], _) => return Ok(vec![0u8; n as usize * BLOCK]),
                // One durable run covering the whole range (every random
                // 4 KiB read; reads of sequentially written data inside one
                // segment): the range read's buffer is the result.
                ([(s, len, t, nodes)], [], _) if *s == lba && *len == n => {
                    // A cold segment's tags load alongside the data, not after it.
                    let (d, ()) = tokio::join!(self.sh.read_run_owned(*t, *len, nodes), self.sh.prefetch_tags(*t, nodes));
                    let mut d = d?;
                    self.sh.verify_run(lba, *t, *len, nodes, &mut d).await?;
                    return Ok(d);
                }
                _ => {}
            }
        }
        let mut out = vec![0u8; n as usize * BLOCK];
        if let Some(base) = &self.base {
            // Past the base's end reads as zeros (the clone was grown).
            let base_blocks = base.size().div_ceil(BLOCK as u64);
            let reads = gaps.into_iter().filter(|&(s, _)| s < base_blocks).map(|(s, len)| {
                let len = len.min(base_blocks - s);
                async move { base.read_blocks(s, len).await.map(|d| (s, d)) }
            });
            for (s, d) in futures::future::try_join_all(reads).await? {
                let o = (s - lba) as usize * BLOCK;
                out[o..o + d.len()].copy_from_slice(&d);
            }
        }
        {
            // Each run reads straight into its own part of `out` (runs are
            // disjoint and in LBA order).
            let mut parts = Vec::with_capacity(runs.len());
            let mut rest: &mut [u8] = &mut out;
            let mut at = lba;
            for (s, len, t, nodes) in runs {
                let (_, tail) = std::mem::take(&mut rest).split_at_mut((s - at) as usize * BLOCK);
                let (dst, tail) = tail.split_at_mut(len as usize * BLOCK);
                rest = tail;
                at = s + len;
                parts.push(((s, dst), t, len, nodes));
            }
            let mut inflight = FuturesUnordered::new();
            let mut todo = group_packed(parts).into_iter();
            loop {
                while inflight.len() < READ_PARALLELISM {
                    let Some((items, nodes)) = todo.next() else { break };
                    inflight.push(self.sh.read_group(items, nodes));
                }
                match inflight.next().await {
                    Some(r) => r?,
                    None => break,
                }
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
                out[o..o + BLOCK].copy_from_slice(c.blocks[from + i].bytes());
            }
        }
        for (s, l) in holes {
            out[(s - lba) as usize * BLOCK..(s + l - lba) as usize * BLOCK].fill(0);
        }
        for (b, d) in pend {
            let o = (b - lba) as usize * BLOCK;
            out[o..o + BLOCK].copy_from_slice(d.bytes());
        }
        Ok(out)
    }

    // ------------------------------------------------------------- writes

    pub async fn write(&self, off: u64, data: &[u8]) -> Result<(), ClientError> {
        self.check_writable()?;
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
                // Boxed: keeps the read path out of every write future.
                edges.insert(b, Box::pin(self.read_blocks(b, 1)).await?);
            }
        }
        // Whole blocks: one slab, one copy of the caller's data.
        let full_first = if partial(first) { first + 1 } else { first };
        let full_end = if partial(last) && last >= full_first { last } else { last + 1 };
        let mut blocks: Vec<(u64, BlockRef)> = Vec::with_capacity((last - first + 1) as usize);
        if full_first < full_end {
            let a = (full_first * BLOCK as u64 - off) as usize;
            let slab: Arc<[u8]> = Arc::from(&data[a..a + (full_end - full_first) as usize * BLOCK]);
            blocks.extend((full_first..).zip(BlockRef::split(slab)));
        }
        for (b, mut block) in edges {
            let bs = b * BLOCK as u64;
            let (a, e) = ((off.max(bs) - bs) as usize, (end.min(bs + BLOCK as u64) - bs) as usize);
            let src = (bs + a as u64 - off) as usize;
            block[a..e].copy_from_slice(&data[src..src + (e - a)]);
            blocks.push((b, BlockRef { slab: Arc::from(block), off: 0 }));
        }
        {
            let mut st = self.st();
            for (b, r) in blocks {
                st.pend_holes.remove(b, 1);
                st.pend.insert(b, r);
            }
        }
        self.cut_now(false);
        self.throttle().await
    }

    /// Zero a range: whole blocks become holes (no data written), partial
    /// edge blocks are rewritten with zeros.
    pub async fn zero(&self, off: u64, len: u64) -> Result<(), ClientError> {
        self.check_writable()?;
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
        let queued = !st.cuts.is_empty();
        drop(st);
        if queued {
            self.ensure_driver(); // also restarts one that died
        }
        if cut_any || queued {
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
                if st.cuts.len() <= MAX_CUTS {
                    return Ok(());
                }
                // Too far behind and the log writer has stopped: only a
                // flush retries, so report it instead of waiting forever.
                if let Some(e) = &st.error {
                    return Err(e.clone().into());
                }
            }
            n.await;
        }
    }

    fn ensure_driver(&self) {
        use futures::FutureExt;
        let mut d = self.driver.lock().unwrap();
        let dead = self.sh.writer_dead.swap(false, std::sync::atomic::Ordering::SeqCst);
        if dead || d.as_ref().is_none_or(|h| h.is_finished()) {
            let sh = self.sh.clone();
            *d = Some(tokio::spawn(async move {
                if std::panic::AssertUnwindSafe(log_writer(sh.clone())).catch_unwind().await.is_err() {
                    sh.writer_died();
                }
            }));
        }
    }

    #[doc(hidden)]
    /// Test hook: make the next segment put panic (log-writer failure).
    /// Blocks read so far whose data didn't match their integrity tag, and
    /// how many of those were rebuilt correctly from the other shards.
    pub fn integrity_counts(&self) -> (u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (self.sh.bad_blocks.load(Relaxed), self.sh.repaired_blocks.load(Relaxed))
    }

    /// Test hook: every shard read from `node` first waits `delay`.
    pub fn slow_node_for_test(&self, node: u32, delay: Duration) {
        let v = (node as u64 + 1) << 32 | delay.as_millis().min(u32::MAX as u128) as u64;
        self.sh.slow_node_for_test.store(v, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn panic_next_put_for_test(&self) {
        self.sh.panic_next_put.store(true, std::sync::atomic::Ordering::SeqCst);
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
        let (segs, waiting) = {
            let st = self.st();
            (st.segs_since_ckpt, st.cleaned.iter().map(|c| c.2).sum::<u64>() * BLOCK as u64)
        };
        // A full map dump costs map_bytes: take one only once the log has
        // grown by several times that since the last (bounds the checkpoint
        // share of the writes), or the cleaner has a few times that waiting
        // to be freed.
        let map = self.map_bytes();
        let written = segs * (self.sh.max_slots * BLOCK) as u64;
        if segs > 0 && (force || (segs >= CKPT_AFTER_SEGS && (written >= CKPT_LOG_PER_MAP * map || waiting >= CKPT_FREE_PER_MAP * map))) {
            self.checkpoint().await?;
            self.free_after_checkpoint().await?;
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
            sh.meta.map_checkpoint_fenced(sh.ino, ckpt, sh.fence()).await?;
            let mut st = sh.st.lock().unwrap();
            st.checkpoint = Some(ckpt);
            st.segs_since_ckpt = 0;
            sh.counters.checkpoints.fetch_add(1, Relaxed);
            return Ok(());
        }
        Err(ClientError::Meta(format!("volume {}: could not write a map checkpoint", sh.ino)))
    }

    /// Space accounting per sealed epoch: (epoch, live blocks, capacity in
    /// blocks, last segment). Capacity counts every segment as full, so
    /// epochs of small flushed segments look emptier, which is what the
    /// cleaner wants (they waste the most).
    pub fn epoch_usage(&self) -> Vec<(u64, u64, u64, u64)> {
        let st = self.st();
        let live = live_blocks(&st.map);
        let per_seg = self.sh.max_slots as u64;
        st.sealed.iter().map(|&(e, last)| (e, live.get(&e).copied().unwrap_or(0), last * per_seg, last)).collect()
    }

    /// Check every durable block of `[lba, lba + n)` against the integrity
    /// tag its segment's summary stores (apart from the data: W1). A block
    /// that doesn't match (a lost or misdirected write the chunk server's
    /// own CRC can't see) is reported; with `repair` (writer only) the shard
    /// holding the wrong bytes is found (the block decodes to its tag
    /// without it), rebuilt from the others, checked, and put back in place.
    /// Pending (not yet durable) blocks are not checked: they are in memory.
    pub async fn verify(&self, lba: u64, n: u64, repair: bool) -> Result<VerifyReport, ClientError> {
        if repair {
            self.require_writer("repair")?;
        }
        let runs: Vec<(u64, u64, Target, Vec<u32>)> = {
            let st = self.st();
            st.map
                .runs(lba, n)
                .into_iter()
                .filter_map(|(s, l, t)| {
                    let t = t?;
                    let (epoch, _) = t.segment()?;
                    let nodes = st.epochs.iter().find(|e| e.0 == epoch).map(|e| e.1.clone()).unwrap_or_default();
                    Some((s, l, t, nodes))
                })
                .collect()
        };
        let mut rep = VerifyReport::default();
        let mut sums: HashMap<(u64, u64), Option<Arc<Summary>>> = HashMap::new();
        // Shards already rewritten in this pass: (epoch, segment, shard).
        let mut fixed: HashSet<(u64, u64, usize)> = HashSet::new();
        for (s, len, t, nodes) in runs {
            let key = t.segment().unwrap();
            if !sums.contains_key(&key) {
                let mut sum = self.sh.read_summary(key.0, key.1, &nodes).await?;
                if sum.is_none() {
                    // A damaged shard under the summary: decode without it.
                    for skip in 0..self.sh.k {
                        if let Some(d) = fetch_segment_on(&self.sh.data, self.sh.ino, self.sh.k, self.sh.m, key.0, key.1, &nodes, Some(skip)).await {
                            tracing::error!(ino = self.sh.ino, epoch = key.0, seg = key.1, shard = skip, "segment summary damaged in one shard");
                            rep.bad_summaries.push(key);
                            sum = Some(d.summary);
                            if repair && fixed.insert((key.0, key.1, skip)) {
                                self.sh.repair_shard(key.0, key.1, &nodes, skip).await;
                            }
                            break;
                        }
                    }
                }
                let sum = sum.map(|s| self.sh.unmask_summary(s));
                sums.insert(key, sum.filter(|s| s.tags.is_some()).map(Arc::new));
            }
            let Some(sum) = sums[&key].clone() else {
                rep.untagged += len;
                continue;
            };
            let tags = sum.tags.as_ref().unwrap();
            // Block by block (runs within one unit or slot range).
            let mut at = 0;
            while at < len {
                let take = (len - at).min(256);
                let tb = t.advance(at);
                let mut buf = vec![0u8; take as usize * BLOCK];
                // As stored: no healing here, or damage would go unseen.
                let readable = match tb {
                    Target::Packed { .. } => match self.sh.unit_bytes(tb, &nodes, false).await? {
                        Some(unit) => copy_unit_blocks(tb, take, &unit, &mut buf).is_some(),
                        None => false,
                    },
                    _ => {
                        self.sh.read_slots_with(tb, take, &nodes, &mut buf, false).await?;
                        // Tags are of plaintext: decrypt (no-op if plain).
                        match tb {
                            Target::At { epoch, seg, slot } => self.sh.open_slots(epoch, seg, slot, &mut buf).is_ok(),
                            _ => true,
                        }
                    }
                };
                for i in 0..take {
                    let ti = tb.advance(i);
                    let want = sum.tag_index(ti).and_then(|x| tags.get(x)).copied();
                    let got = crc32c::crc32c(&buf[i as usize * BLOCK..(i as usize + 1) * BLOCK]);
                    rep.checked += 1;
                    if readable && want == Some(got) {
                        continue;
                    }
                    let b = s + at + i;
                    tracing::error!(ino = self.sh.ino, lba = b, target = ?ti, "block does not match its integrity tag");
                    rep.bad.push((b, ti));
                    if repair {
                        // Find the damaged shard (the block decodes right
                        // without it) and rewrite it in place: that fixes
                        // the block for every map pointing at it (snapshots,
                        // clones, dedup references), not just this one.
                        if let Some((_, shard)) = self.sh.reconstruct_block(ti, &nodes, want).await {
                            let (e, sg) = ti.segment().unwrap();
                            if !fixed.contains(&(e, sg, shard)) && self.sh.repair_shard(e, sg, &nodes, shard).await {
                                fixed.insert((e, sg, shard));
                            }
                            if fixed.contains(&(e, sg, shard)) {
                                rep.repaired += 1;
                            }
                        }
                    }
                }
                at += take;
            }
        }
        Ok(rep)
    }

    /// How much the volume's mapped data is reduced (durable data only).
    pub fn reduce_stats(&self) -> ReduceStats {
        let st = self.st();
        let logical = st.map.iter().filter(|(_, _, t)| *t != Target::Hole).map(|(_, l, _)| l).sum();
        ReduceStats { logical_blocks: logical, stored_blocks: live_blocks(&st.map).values().sum() }
    }

    /// The data-reduction setting this writer uses for new segments.
    pub fn reduce_setting(&self) -> Reduce {
        self.st().reduce
    }

    /// Use `r` for new segments from now on (the setting in metadata is the
    /// caller's business: `MetaClient::seg_set_reduce`; a writer also picks
    /// it up when it reloads).
    pub fn set_reduce(&self, r: Reduce) {
        let mut st = self.st();
        st.reduce = if self.sh.max_slots * BLOCK > u32::MAX as usize { Reduce::default() } else { r };
        if !st.reduce.is_off() {
            st.tagged = true;
        }
        if !st.reduce.dedup {
            st.dedup.clear();
        }
    }

    /// Cleaner, all steps at once (tests, tools): plan a pass over up to
    /// `max_victims` epochs under `below` live, relocate their live blocks,
    /// checkpoint, free them; chunks of freed epochs are deleted once
    /// `grace` has passed (on this or a later call). Returns (epochs freed,
    /// blocks moved). The session's background cleaner runs the same steps
    /// separately, without blocking guest I/O (see `clean_plan`).
    pub async fn clean(&mut self, max_victims: usize, below: f64, grace: Duration) -> Result<(usize, u64), ClientError> {
        if !self.st().is_writer {
            return Ok((0, 0));
        }
        self.flush().await?;
        self.purge(grace).await;
        let mut moved = 0;
        if let Some(mut pass) = self.clean_plan(below, below, max_victims).await? {
            while !pass.done() {
                self.clean_batch(&mut pass, CLEAN_BATCH_SEGS).await?;
            }
            moved = self.clean_finish(pass).await?;
        }
        let freed = self.free_cleaned().await?;
        self.purge(grace).await;
        Ok((freed, moved))
    }

    /// Cleaner step 1: choose victims and list their live blocks. Victims
    /// are sealed epochs under `max_live` live (`released_max_live` for
    /// epochs released to the object tier) (never the newest, current,
    /// checkpoint or snapshot-pinned epoch, nor one already cleaned and
    /// waiting to be freed), best **cost-benefit** first, as in LFS:
    /// `(1 - u) × age / (1 + u)`, `u` the live fraction and `age` how many
    /// epochs ago it was opened: freeing `1 - u` costs reading `1` and
    /// writing `u`, and older data is less likely to die soon by itself.
    pub async fn clean_plan(&self, max_live: f64, released_max_live: f64, max_victims: usize) -> Result<Option<CleanPass>, ClientError> {
        self.clean_plan_within(max_live, released_max_live, max_victims, u64::MAX).await
    }

    /// `clean_plan`, taking victims (best first) only while their live
    /// blocks add up to at most `max_live_blocks` (always at least one).
    /// A pass writes all its relocations before anything is freed, and near
    /// full guest writes wait meanwhile: so the pass should be sized by what
    /// it moves, many cheap victims or few costly ones, not by a count.
    pub async fn clean_plan_within(&self, max_live: f64, released_max_live: f64, max_victims: usize, max_live_blocks: u64) -> Result<Option<CleanPass>, ClientError> {
        if !self.st().is_writer || max_victims == 0 {
            return Ok(None);
        }
        let pinned = self.pinned_epochs().await?;
        let usage = self.epoch_usage();
        let st = self.st();
        let newest = st.epochs.last().map(|e| e.0);
        let ckpt = st.checkpoint.map(|c| c.epoch);
        let current = st.writer.as_ref().map(|w| w.epoch);
        let waiting: HashSet<u64> = st.cleaned.iter().map(|c| c.0).collect();
        // Released epochs (data only in the object tier, no nodes) have
        // their own limit: cleaning pulls cold data back onto drives.
        let released: HashSet<u64> = st.epochs.iter().filter(|e| e.1.is_empty()).map(|e| e.0).collect();
        let top = newest.unwrap_or(0);
        let mut cands: Vec<(f64, u64, u64, u64, u64)> = usage
            .into_iter()
            .filter(|&(e, ..)| Some(e) != newest && Some(e) != ckpt && Some(e) != current && !pinned.contains(&e) && !waiting.contains(&e))
            .filter_map(|(e, live, cap, last)| {
                let u = if cap == 0 { 0.0 } else { live as f64 / cap as f64 };
                let age = (top.saturating_sub(e) + 1) as f64;
                let limit = if released.contains(&e) { released_max_live } else { max_live };
                (u < limit).then_some(((1.0 - u) * age / (1.0 + u), e, last, cap, live))
            })
            .collect();
        if cands.is_empty() {
            return Ok(None);
        }
        cands.sort_by(|a, b| b.0.total_cmp(&a.0));
        cands.truncate(max_victims);
        let mut sum = 0u64;
        let fit = cands
            .iter()
            .take_while(|c| {
                sum = sum.saturating_add(c.4);
                sum <= max_live_blocks
            })
            .count();
        cands.truncate(fit.max(1));
        let want: HashSet<u64> = cands.iter().map(|c| c.1).collect();
        let mut segs: BTreeMap<(u64, u64), Vec<(u64, Target)>> = BTreeMap::new();
        for (lba, len, t) in st.map.iter() {
            if let Some(sg) = t.segment().filter(|sg| want.contains(&sg.0)) {
                segs.entry(sg).or_default().extend((0..len).map(|i| (lba + i, t.advance(i))));
            }
        }
        let nodes = st.epochs.iter().filter(|e| want.contains(&e.0)).map(|e| (e.0, e.1.clone())).collect();
        drop(st);
        // Dedup must not point new writes into the victims while they are
        // emptied (cleared once the relocations are durable).
        self.st().cleaning = want;
        Ok(Some(CleanPass {
            victims: cands.iter().map(|c| (c.1, c.2, c.3)).collect(),
            todo: segs.into_iter().map(|((e, s), live)| (e, s, live)).collect(),
            nodes,
            moved: 0,
            t0: Instant::now(),
        }))
    }

    /// Cleaner step 2 (repeat until `pass.done()`): relocate the live blocks
    /// of up to `max_segs` victim segments. Runs concurrently with guest
    /// writes: a block is relocated only if, at that moment, the map still
    /// points at the copy read and no newer write (pending, cut, or a hole)
    /// is on its way; otherwise the newer write wins anyway. Relocated
    /// blocks go into segments of their own, in LBA order (cold data stays
    /// together, away from fresh writes), queued behind everything already
    /// cut, so log order still puts later guest writes after them.
    pub async fn clean_batch(&self, pass: &mut CleanPass, max_segs: usize) -> Result<(), ClientError> {
        let take: Vec<(u64, u64, Vec<(u64, Target)>)> = (0..max_segs.max(1)).map_while(|_| pass.todo.pop_front()).collect();
        let reads = futures::future::join_all(take.iter().map(|(e, s, live)| {
            let nodes = pass.nodes.get(e).cloned().unwrap_or_default();
            async move { (*e, *s, self.victim_blocks(*e, *s, &nodes, live).await) }
        }))
        .await;
        let mut blocks: Vec<(u64, Target, BlockRef)> = Vec::new();
        for (e, s, r) in reads {
            match r {
                Some(b) => blocks.extend(b),
                None => {
                    return Err(ClientError::Meta(format!("volume {}: cleaner cannot read epoch {e} segment {s}", self.sh.ino)));
                }
            }
        }
        blocks.sort_unstable_by_key(|b| b.0);
        let n = {
            let mut st = self.st();
            if !st.is_writer {
                return Err(ClientError::Meta(format!("volume {}: no longer the writer; cleaner pass abandoned", self.sh.ino)));
            }
            let keep: Vec<(u64, BlockRef)> = blocks
                .into_iter()
                .filter(|(b, t, _)| {
                    st.map.get(*b) == Some(*t)
                        && !st.pend.contains_key(b)
                        && st.pend_holes.get(*b).is_none()
                        && !st.cuts.iter().any(|c| c.lbas.binary_search(b).is_ok() || c.holes.iter().any(|&(h, n)| *b >= h && *b < h + n))
                })
                .map(|(b, _, r)| (b, r))
                .collect();
            let n = keep.len() as u64;
            self.sh.push_cuts(&mut st, keep);
            n
        };
        pass.moved += n;
        if n > 0 {
            self.ensure_driver();
            self.sh.kick.notify_one();
            self.throttle().await?;
        }
        Ok(())
    }

    /// The live blocks `live` (lba, target) of one victim segment. Plain
    /// slots come from whole data shards (a victim is mostly live: fewer,
    /// bigger reads than per-block range reads), decoded from any `k` shards
    /// if one is missing. Compressed units, and segments of released
    /// epochs (no shards on nodes), go through the read path, a run at a
    /// time; if a block moved meanwhile that reads the newer copy, and the
    /// relocation check in `clean_batch` then skips it.
    async fn victim_blocks(&self, epoch: u64, seg: u64, nodes: &[u32], live: &[(u64, Target)]) -> Option<Vec<(u64, Target, BlockRef)>> {
        let k = self.sh.k;
        let on_nodes = nodes.len() == k + self.sh.m;
        let (plain, other): (Vec<(u64, Target)>, Vec<(u64, Target)>) =
            live.iter().copied().partition(|(_, t)| on_nodes && matches!(t, Target::At { .. }));
        let slot = |t: &Target| match t {
            Target::At { slot, .. } => *slot as usize,
            _ => unreachable!(),
        };
        let mut out = Vec::with_capacity(live.len());
        if !plain.is_empty() {
            let ino = self.sh.ino;
            // Data shards that hold a live slot.
            let need: Vec<usize> = (0..k).filter(|i| plain.iter().any(|(_, t)| slot(t) % k == *i)).collect();
            let got = futures::future::join_all(need.iter().map(|&i| async move {
                let n = nodes[i];
                if n == NO_NODE {
                    return None;
                }
                self.sh.data.get_raw(n, &seg_chunk(ino, epoch, seg, i)).await
            }))
            .await;
            let shard = |t: &Target| need.iter().position(|&i| i == slot(t) % k).unwrap();
            let direct = plain.iter().all(|(_, t)| got[shard(t)].as_ref().is_some_and(|d| d.len() >= (slot(t) / k + 1) * BLOCK));
            let mut slab = Vec::with_capacity(plain.len() * BLOCK);
            if direct {
                for (_, t) in &plain {
                    let row = slot(t) / k;
                    slab.extend_from_slice(&got[shard(t)].as_ref().unwrap()[row * BLOCK..(row + 1) * BLOCK]);
                }
            } else {
                let d = self.sh.fetch_segment_on(epoch, seg, nodes).await?;
                for (_, t) in &plain {
                    if slot(t) >= d.summary.slots as usize {
                        return None;
                    }
                    slab.extend_from_slice(d.slot(slot(t)));
                }
            }
            let slab: Arc<[u8]> = slab.into();
            out.extend(plain.iter().zip(BlockRef::split(slab)).map(|((lba, t), r)| (*lba, *t, r)));
        }
        // The rest in runs of consecutive LBAs.
        let mut i = 0;
        while i < other.len() {
            let mut j = i + 1;
            while j < other.len() && other[j].0 == other[j - 1].0 + 1 && j - i < 256 {
                j += 1;
            }
            let d: Arc<[u8]> = Box::pin(self.read_blocks(other[i].0, (j - i) as u64)).await.ok()?.into();
            out.extend(other[i..j].iter().zip(BlockRef::split(d)).map(|((lba, t), r)| (*lba, *t, r)));
            i = j;
        }
        Some(out)
    }

    /// Give up a pass part-way (no room, lost the lease, an error): what
    /// was relocated stays relocated (valid copies); dedup may use the
    /// victims again.
    pub fn clean_abandon(&self, pass: CleanPass) {
        drop(pass);
        self.st().cleaning.clear();
    }

    /// Cleaner step 3: make the relocated blocks durable; victims now
    /// without live blocks wait for the next checkpoint to be freed
    /// (`free_cleaned`). Returns the blocks moved.
    pub async fn clean_finish(&self, pass: CleanPass) -> Result<u64, ClientError> {
        let r = self.flush().await;
        self.st().cleaning.clear();
        r?;
        let usage = self.epoch_usage();
        let mut st = self.st();
        st.cleaned_moved += pass.moved;
        for &(e, last, cap) in &pass.victims {
            match usage.iter().find(|u| u.0 == e) {
                Some(u) if u.1 == 0 => st.cleaned.push((e, last, cap)),
                Some(u) => tracing::warn!(ino = self.sh.ino, epoch = e, live = u.1, "cleaner left live blocks in a victim; retrying later"),
                None => {}
            }
        }
        drop(st);
        let c = &self.sh.counters;
        c.clean_blocks.fetch_add(pass.moved, Relaxed);
        c.clean_passes.fetch_add(1, Relaxed);
        c.clean_us.fetch_add(pass.t0.elapsed().as_micros() as u64, Relaxed);
        Ok(pass.moved)
    }

    /// Cleaner step 4: checkpoint the map, then free the cleaned victims in
    /// metadata (their chunks are deleted by `purge` after a grace period).
    /// The checkpoint is what makes this safe: replay starts from a map
    /// that no longer points into them, holes (TRIM) included, which live
    /// only in the map once a segment's hole entry is gone. Needs `&mut`
    /// like `checkpoint`. Returns the epochs freed.
    pub async fn free_cleaned(&mut self) -> Result<usize, ClientError> {
        if self.st().cleaned.is_empty() {
            return Ok(0);
        }
        self.checkpoint().await?;
        self.free_after_checkpoint().await
    }

    /// Free cleaned victims, right after a checkpoint (which covered
    /// everything cleaned before it).
    async fn free_after_checkpoint(&mut self) -> Result<usize, ClientError> {
        self.free_waiting(|_| true).await
    }

    /// Free the cleaned victims the **latest checkpoint already covers**,
    /// without taking a new one. A victim older than the checkpoint's epoch
    /// lies wholly before it in the log: the checkpoint's map holds every
    /// hole (TRIM) written there, and replay starts after the checkpoint,
    /// so it never needs the victim; the victim's live blocks were relocated
    /// (and checked empty in the current map), and their new copies are
    /// either in that map or later in the log. The cleaner picks old epochs
    /// first, so most victims qualify, and checkpoints (a full map dump,
    /// tens of MB on a randomly overwritten volume) are left to their own
    /// schedule instead of costing one per pass.
    pub async fn free_covered(&mut self) -> Result<usize, ClientError> {
        let Some(c) = self.st().checkpoint else { return Ok(0) };
        self.free_waiting(|e| e < c.epoch).await
    }

    /// Free the waiting victims `which` accepts (the caller guarantees a
    /// checkpoint covers them).
    async fn free_waiting(&mut self, which: impl Fn(u64) -> bool) -> Result<usize, ClientError> {
        let cleaned = {
            let mut st = self.st();
            let (go, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut st.cleaned).into_iter().partition(|c| which(c.0));
            // Moved blocks, attributed to what stays by capacity.
            let (all, kept) = (go.iter().chain(&keep).map(|c| c.2).sum::<u64>(), keep.iter().map(|c| c.2).sum::<u64>());
            st.cleaned_moved = if all == 0 { 0 } else { (st.cleaned_moved as u128 * kept as u128 / all as u128) as u64 };
            st.cleaned = keep;
            go
        };
        if cleaned.is_empty() {
            return Ok(0);
        }
        // A snapshot taken since the pass may pin a victim.
        let pinned = self.pinned_epochs().await?;
        let usage = self.epoch_usage();
        let mut freed = 0;
        for (e, last, cap) in cleaned {
            if pinned.contains(&e) || usage.iter().any(|u| u.0 == e && u.1 > 0) {
                continue;
            }
            let nodes = self.st().epochs.iter().find(|x| x.0 == e).map(|x| x.1.clone()).unwrap_or_default();
            match self.sh.meta.epoch_free(self.sh.ino, e).await {
                Ok(()) => {
                    let bytes = cap * BLOCK as u64 * (self.sh.k + self.sh.m) as u64 / self.sh.k as u64;
                    let mut st = self.st();
                    st.epochs.retain(|(x, _)| *x != e);
                    st.sealed.retain(|(x, _)| *x != e);
                    st.doomed.push((Instant::now(), e, last, nodes, bytes));
                    freed += 1;
                }
                Err(ClientError::Fs(FsError::Busy | FsError::NotFound)) => {} // became busy, or already gone
                Err(err) => return Err(err),
            }
        }
        self.sh.counters.clean_epochs.fetch_add(freed as u64, Relaxed);
        if freed > 0 {
            tracing::debug!(ino = self.sh.ino, freed, "segment cleaner freed epochs");
        }
        Ok(freed)
    }

    /// Bytes (data + parity, as full segments) certain to come back free
    /// shortly: freed epochs waiting out their grace period. Victims still
    /// waiting for a checkpoint don't count: they come back only once one
    /// covers them, and counting them made the cleaner relax (its pace is
    /// set from free space) while the drives were full.
    pub fn reclaimable_bytes(&self) -> u64 {
        self.st().doomed.iter().map(|d| d.4).sum::<u64>()
    }

    /// Dead blocks (capacity minus live) in sealed epochs: what cleaning
    /// could still win back, at whatever relocation cost.
    pub fn garbage_blocks(&self) -> u64 {
        self.epoch_usage().iter().map(|u| u.2.saturating_sub(u.1)).sum()
    }

    /// Blocks per full segment.
    pub fn segment_blocks(&self) -> u64 {
        self.sh.max_slots as u64
    }

    /// Victims waiting for a checkpoint: how many, their capacity, and
    /// their net gain (capacity minus the blocks relocated out of them;
    /// what freeing them wins back for guest writes), in data bytes.
    pub fn cleaned_waiting(&self) -> (usize, u64, u64) {
        let st = self.st();
        let cap = st.cleaned.iter().map(|c| c.2).sum::<u64>();
        (st.cleaned.len(), cap * BLOCK as u64, cap.saturating_sub(st.cleaned_moved) * BLOCK as u64)
    }

    /// Size of a map checkpoint now (bytes).
    pub fn map_bytes(&self) -> u64 {
        16 + 40 * self.st().map.len() as u64 + 4
    }

    /// (bytes used, bytes total) over the cluster's up chunk servers.
    pub async fn cluster_usage(&self) -> (u64, u64) {
        cluster_usage(&self.sh.data).await
    }

    /// A handle for asking the chunk servers about space without holding
    /// the volume (`cluster_usage`).
    pub fn data_client(&self) -> Client {
        self.sh.data.clone()
    }

    /// Delete the chunks of freed epochs whose grace period is over (best
    /// effort; scrub collects anything left as orphans).
    pub async fn purge(&self, grace: Duration) {
        self.take_purge(grace).run().await;
    }

    /// The freed epochs whose grace period is over, taken off the doomed
    /// list, for `Purge::run` to delete. Cheap and synchronous, so callers
    /// holding a lock on the volume can take the list under it and delete
    /// outside it: deletes against a silent node each wait for the request
    /// timeout, and must not hold up guest I/O meanwhile (W4).
    pub fn take_purge(&self, grace: Duration) -> Purge {
        let mut st = self.st();
        let (due, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut st.doomed).into_iter().partition(|d| d.0.elapsed() >= grace);
        st.doomed = keep;
        Purge { data: self.sh.data.clone(), ino: self.sh.ino, due: due.into_iter().map(|(_, e, last, nodes, _)| (e, last, nodes)).collect() }
    }

    /// Write/cleaner counters since open, and current space accounting.    /// Write/cleaner counters since open, and current space accounting.
    pub fn stats(&self) -> SegStats {
        let c = &self.sh.counters;
        let usage = self.epoch_usage();
        let st = self.st();
        SegStats {
            shard_bytes: c.shard_bytes.load(Relaxed),
            shards: c.shards.load(Relaxed),
            segments: c.segments.load(Relaxed),
            ckpt_shard_bytes: c.ckpt_shard_bytes.load(Relaxed),
            checkpoints: c.checkpoints.load(Relaxed),
            clean_blocks: c.clean_blocks.load(Relaxed),
            clean_epochs: c.clean_epochs.load(Relaxed),
            clean_passes: c.clean_passes.load(Relaxed),
            clean_us: c.clean_us.load(Relaxed),
            live_blocks: live_blocks(&st.map).values().sum(),
            sealed_cap_blocks: usage.iter().map(|u| u.2).sum(),
            epochs: st.epochs.len() as u64,
            map_extents: st.map.len() as u64,
        }
    }

    /// Distinct nodes holding this volume's segments (diagnostics, tests).
    pub fn nodes_used(&self) -> HashSet<u32> {
        self.st().epochs.iter().flat_map(|(_, n)| n.iter().copied()).collect()
    }
}

impl Shared {
    fn patience(&self) -> Duration {
        Duration::from_millis(self.patience_ms.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Read and decode a whole segment (needs any `k` of its shards).
    async fn fetch_segment_on(&self, epoch: u64, seg: u64, nodes: &[u32]) -> Option<Decoded> {
        if !nodes.is_empty() {
            if let Some(d) = fetch_segment_on(&self.data, self.ino, self.k, self.m, epoch, seg, nodes, None).await {
                return Some(d);
            }
        }
        // Released to (or also copied to) an object store. Only an epoch
        // that can be tiered: released (no nodes), sealed, or one the tier
        // reader knows. The tail of an open epoch fails to decode all the
        // time (replay stops there) and must not cost a metadata lookup.
        let sealed = self.st.lock().unwrap().sealed.iter().any(|(e, _)| *e == epoch);
        let known = self.data.tier().is_some_and(|t| t.knows_epoch(self.ino, epoch));
        if !(nodes.is_empty() || sealed || known) {
            return None;
        }
        self.tiered_segment(epoch, seg).await
    }

    /// `fetch_segment_on` from the shards only (no tier: open epochs are
    /// never tiered), plus how many shard positions are certainly not
    /// written (see `fetch_segment_counted`).
    async fn fetch_segment_counted(&self, epoch: u64, seg: u64, nodes: &[u32]) -> (Option<Decoded>, usize) {
        fetch_segment_counted(&self.data, self.ino, self.k, self.m, epoch, seg, nodes, None).await
    }

    /// A segment of a tiered epoch, from its object (cached).
    async fn tiered_segment(&self, epoch: u64, seg: u64) -> Option<Decoded> {
        let tier = self.data.tier()?;
        let r = tier.epoch_ref(self.ino, epoch).await?;
        match tier.read_segment(&r, seg).await {
            Ok(Some(slots)) => decoded_from_slots(self.ino, self.k, self.m, epoch, seg, &slots),
            Ok(None) => None, // past the epoch's last segment
            Err(e) => {
                tracing::warn!(ino = self.ino, epoch, seg, error = %e, "reading a tiered segment failed");
                None
            }
        }
    }

    /// The summary (with integrity tags) of segment `(epoch, seg)`: cached,
    /// else read from its first slots. None: untagged (v1) or unreadable.
    async fn seg_summary(&self, epoch: u64, seg: u64, nodes: &[u32]) -> Option<Arc<Summary>> {
        if let Some(c) = self.tags.lock().unwrap().get(&(epoch, seg)) {
            return c.clone();
        }
        let at = Target::At { epoch, seg, slot: 0 };
        // As stored: summaries stay plaintext on encrypted volumes.
        let quick = async {
            let mut first = vec![0u8; BLOCK];
            self.read_slots(at, 1, nodes, &mut first).await.ok()?;
            let n = summary_len(&first)?;
            let bytes = if n == 1 {
                first
            } else {
                let mut b = vec![0u8; n * BLOCK];
                self.read_slots(at, n as u64, nodes, &mut b).await.ok()?;
                b
            };
            decode_summary(self.ino, epoch, seg, &bytes)
        };
        // A summary shard with wrong bytes must not switch verification off:
        // fall back to decoding the segment around the bad shards.
        let sum = match quick.await {
            Some(s) => s,
            None => self.fetch_segment_counted(epoch, seg, nodes).await.0?.summary,
        };
        let sum = self.unmask_summary(sum);
        let v = sum.tags.is_some().then(|| Arc::new(sum));
        self.tags.lock().unwrap().insert((epoch, seg), v.clone());
        v
    }

    /// Load the tags of `t`'s segment if they aren't cached, so that
    /// `verify_run` finds them: run alongside the data read, a cold segment
    /// costs one extra (parallel) summary read, not a second round trip.
    async fn prefetch_tags(&self, t: Target, nodes: &[u32]) {
        let Some((epoch, seg)) = t.segment() else { return };
        if self.tags.lock().unwrap().get(&(epoch, seg)).is_some() {
            return;
        }
        Box::pin(self.seg_summary(epoch, seg, nodes)).await;
    }

    /// W1: check every block of a run read from `t` (LBAs from `lba`)
    /// against its integrity tag, which lives in the segment summary,
    /// erasure-coded across the other shards' drives, so it catches lost
    /// and misdirected writes the chunk server's own CRCs can't. A mismatch
    /// is rebuilt from the other shards until it matches (counted, logged,
    /// and rewritten by the writer); if nothing matches, an error: never
    /// data that fails its tag.
    async fn verify_run(&self, lba: u64, t: Target, len: u64, nodes: &[u32], data: &mut [u8]) -> Result<(), ClientError> {
        use std::sync::atomic::Ordering::Relaxed;
        let Some((epoch, seg)) = t.segment() else { return Ok(()) };
        // Cold paths (summary load, rebuild, repair) are boxed so the hot
        // read future stays small.
        let cached = self.tags.lock().unwrap().get(&(epoch, seg)).cloned();
        let sum = match cached {
            Some(c) => c,
            None => Box::pin(self.seg_summary(epoch, seg, nodes)).await,
        };
        let Some(sum) = sum else { return Ok(()) };
        let tags = sum.tags.as_deref().unwrap_or_default();
        let tag = |i: u64| sum.tag_index(t.advance(i)).and_then(|x| tags.get(x).copied());
        let block = |d: &[u8], i: u64| crc32c::crc32c(&d[i as usize * BLOCK..(i as usize + 1) * BLOCK]);
        let bad: Vec<u64> = (0..len).filter(|&i| tag(i).is_some_and(|g| block(data, i) != g)).collect();
        if bad.is_empty() {
            return Ok(());
        }
        self.bad_blocks.fetch_add(bad.len() as u64, Relaxed);
        Box::pin(self.fix_blocks(lba, t, nodes, data, &sum, bad)).await
    }

    /// `verify_run`'s repair of the blocks `bad` (indexes into the run).
    async fn fix_blocks(&self, lba: u64, t: Target, nodes: &[u32], data: &mut [u8], sum: &Summary, bad: Vec<u64>) -> Result<(), ClientError> {
        use std::sync::atomic::Ordering::Relaxed;
        let (epoch, seg) = t.segment().expect("a segment target");
        let tags = sum.tags.as_deref().unwrap_or_default();
        let tag = |i: u64| sum.tag_index(t.advance(i)).and_then(|x| tags.get(x).copied());
        // Shards of this segment already rewritten in place by this read
        // (true) or refused (false).
        let mut shard_fixed: HashMap<usize, bool> = HashMap::new();
        for i in bad {
            let (bt, want) = (t.advance(i), tag(i).unwrap());
            let (good, without) = match self.rebuild_block(bt, nodes, want).await {
                Ok(r) => r,
                // Shards couldn't be read: transient, the read is retried.
                Err(true) => return Err(ClientError::Unreadable { stripe: SEG_STRIPE | epoch, got: 0, needed: self.k }),
                Err(false) => {
                    tracing::error!(ino = self.ino, lba = lba + i, ?bt, "block fails its integrity tag and no k shards rebuild it");
                    return Err(ClientError::Meta(format!(
                        "volume {}: block {} fails its integrity tag and no k shards rebuild it (data lost)",
                        self.ino,
                        lba + i
                    )));
                }
            };
            tracing::warn!(ino = self.ino, lba = lba + i, ?bt, ?without, "block failed its integrity tag (lost or misdirected write); rebuilt from the other shards");
            self.repaired_blocks.fetch_add(1, Relaxed);
            data[i as usize * BLOCK..(i as usize + 1) * BLOCK].copy_from_slice(&good);
            // One bad shard: rewrite it in place (fixes every reference to
            // it: snapshots, clones, dedup). Two, or a refused shard repair:
            // rewrite this block through the write path instead.
            let fixed = match without[..] {
                [shard] if self.may_repair_shard(epoch) => match shard_fixed.get(&shard) {
                    Some(&ok) => ok,
                    None => {
                        let ok = self.repair_shard(epoch, seg, nodes, shard).await;
                        shard_fixed.insert(shard, ok);
                        ok
                    }
                },
                _ => false,
            };
            if !fixed {
                self.repair_block(lba + i, bt, good);
            }
        }
        Ok(())
    }

    /// Whether the read path may rewrite a shard of `epoch` in place: the
    /// writer only, and only for an epoch still in the volume and not being
    /// cleaned (a `put_shard` after `clean()` freed it would leave an
    /// orphan). Reduce's conditions; `repair_shard` re-verifies every tag
    /// of the segment and refuses otherwise.
    fn may_repair_shard(&self, epoch: u64) -> bool {
        let st = self.st.lock().unwrap();
        st.is_writer && st.snapshot.is_none() && !st.cleaning.contains(&epoch) && st.epochs.iter().any(|e| e.0 == epoch)
    }

    /// One block rebuilt from the other shards so that it matches `want`:
    /// without the shard suspected first, then without it and each other
    /// shard in turn (a second bad shard; m = 2 can still correct that).
    /// For a compressed unit the bad shard isn't known: each one holding the
    /// unit's slots is tried.
    /// Returns the block and the shards left out to get it.
    ///
    /// `Err(true)`: some way to rebuild it couldn't be read (shards
    /// unreachable or timing out: worth trying again); `Err(false)`: every
    /// way was read and none matches the tag (the data is lost).
    async fn rebuild_block(&self, t: Target, nodes: &[u32], want: u32) -> Result<(Vec<u8>, Vec<usize>), bool> {
        let (k, m) = (self.k, self.m);
        let mut unread = false;
        let tries = |suspects: &[usize]| -> Vec<Vec<usize>> {
            let mut v = Vec::new();
            for &d in suspects {
                v.push(vec![d]);
                if m >= 2 {
                    v.extend((0..k + m).filter(|&x| x != d).map(|x| vec![d, x]));
                }
            }
            v
        };
        match t {
            Target::At { epoch, seg, slot } => {
                let s0 = slot as usize;
                for avoid in tries(&[s0 % k]) {
                    let mut out = vec![0u8; BLOCK];
                    if self.read_degraded(epoch, seg, s0, 1, nodes, &avoid, &mut out).await.is_err() {
                        unread = true;
                        continue;
                    }
                    if self.open_slots(epoch, seg, slot, &mut out).is_ok() && crc32c::crc32c(&out) == want {
                        return Ok((out, avoid));
                    }
                }
                Err(unread)
            }
            Target::Packed { epoch, seg, pos, clen, alg, ulen, idx } => {
                let (pos, clen) = (pos as usize, clen as usize);
                let first = pos / BLOCK;
                let nslots = (pos + clen).div_ceil(BLOCK) - first;
                let mut suspects: Vec<usize> = (first..first + nslots).map(|s| s % k).collect();
                suspects.sort_unstable();
                suspects.dedup();
                for avoid in tries(&suspects) {
                    let mut buf = vec![0u8; nslots * BLOCK];
                    if self.read_degraded(epoch, seg, first, nslots, nodes, &avoid, &mut buf).await.is_err() {
                        unread = true;
                        continue;
                    }
                    if self.open_slots(epoch, seg, first as u32, &mut buf).is_err() {
                        continue;
                    }
                    let mut unit = vec![0u8; ulen as usize * BLOCK];
                    let off = pos - first * BLOCK;
                    if reduce::decompress(alg, &buf[off..off + clen], &mut unit).is_err() {
                        continue;
                    }
                    let Some(b) = unit.get(idx as usize * BLOCK..(idx as usize + 1) * BLOCK) else { return Err(false) };
                    if crc32c::crc32c(b) == want {
                        return Ok((b.to_vec(), avoid));
                    }
                }
                Err(unread)
            }
            Target::Hole => Err(false),
        }
    }

    /// Repair by rewrite (writer only): queue the rebuilt block as a new
    /// write of `lba` if the map still points it at the bad copy and no
    /// newer write of it is pending or in flight; the bad copy then simply
    /// dies like any overwritten block.
    fn repair_block(&self, lba: u64, t: Target, good: Vec<u8>) {
        let mut st = self.st.lock().unwrap();
        if !st.is_writer || st.snapshot.is_some() || st.map.get(lba) != Some(t) {
            return;
        }
        let newer = st.pend.contains_key(&lba)
            || st.pend_holes.get(lba).is_some()
            || st.cuts.iter().any(|c| c.lbas.binary_search(&lba).is_ok() || c.holes.iter().any(|&(s, l)| lba >= s && lba < s + l));
        if !newer {
            st.pend.insert(lba, BlockRef { slab: good.into(), off: 0 });
        }
    }

    /// When a shard read that has been running this long gets hedged.
    fn hedge_after(&self) -> Option<Duration> {
        let min = hedge_min()?;
        let mean = Duration::from_nanos(self.read_lat_ns.load(std::sync::atomic::Ordering::Relaxed));
        Some(min.max(mean * 4))
    }

    /// A primary shard read of `node` took `d`: the moving means, and the
    /// hedge budget it earns.
    fn note_read_latency(&self, node: u32, d: Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        let (old, new) = (self.read_lat_ns.load(Relaxed), d.as_nanos().min(u64::MAX as u128) as u64);
        // Racy on purpose: a lost update only nudges a moving average.
        self.read_lat_ns.store(if old == 0 { new } else { old - old / 8 + new / 8 }, Relaxed);
        self.note_node_latency(node, d);
        let mut m = self.hedge_milli.load(Relaxed);
        while m < HEDGE_BURST {
            match self.hedge_milli.compare_exchange_weak(m, (m + HEDGE_EARN).min(HEDGE_BURST), Relaxed, Relaxed) {
                Ok(_) => break,
                Err(now) => m = now,
            }
        }
    }

    fn note_node_latency(&self, node: u32, d: Duration) {
        let ns = d.as_nanos().min(u64::MAX as u128) as u64;
        let known = match self.node_lat.read().unwrap().get(&node) {
            Some(e) => {
                e.sum.fetch_add(ns, Relaxed);
                e.n.fetch_add(1, Relaxed);
                true
            }
            None => false,
        };
        if !known {
            let mut m = self.node_lat.write().unwrap();
            let e = m.entry(node).or_default();
            e.sum.fetch_add(ns, Relaxed);
            e.n.fetch_add(1, Relaxed);
        }
        // The first sample after a window ends closes it.
        let now = self.lat_base.elapsed().as_nanos() as u64;
        let start = self.lat_window.load(Relaxed);
        if now.saturating_sub(start) >= SLOW_WINDOW.as_nanos() as u64
            && self.lat_window.compare_exchange(start, now, Relaxed, Relaxed).is_ok()
        {
            self.close_lat_window();
        }
    }

    /// End a `SLOW_WINDOW`: each node's mean over it (a node without
    /// samples keeps its last), then which nodes are slower than their peers.
    fn close_lat_window(&self) {
        let m = self.node_lat.read().unwrap();
        for e in m.values() {
            let (sum, n) = (e.sum.swap(0, Relaxed), e.n.swap(0, Relaxed));
            if let Some(mean) = sum.checked_div(n) {
                e.mean.store(mean, Relaxed);
            }
        }
        // No allocation for clusters up to 64 nodes.
        let mut buf = [0u64; 64];
        let mut big = Vec::new();
        // Means of the nodes measured so far.
        let measured = m.values().map(|e| e.mean.load(Relaxed)).filter(|&x| x > 0);
        let means: &mut [u64] = if m.len() <= buf.len() {
            let mut n = 0;
            for x in measured {
                buf[n] = x;
                n += 1;
            }
            &mut buf[..n]
        } else {
            big.extend(measured);
            &mut big
        };
        for e in m.values() {
            let mine = e.mean.load(Relaxed);
            // The median of all measured nodes stands for the peers' (one
            // slow node doesn't move it; enough for the 4x and 1.5x tests).
            let median = if means.len() >= 3 {
                let mid = means.len() / 2;
                *means.select_nth_unstable(mid).1
            } else {
                0
            };
            let slow = median > 0 && mine > median.saturating_mul(SLOW_NODE_FACTOR) && mine >= SLOW_NODE_MIN.as_nanos() as u64;
            let streak = e.slow_streak.load(Relaxed);
            e.slow_streak.store(if slow { streak.saturating_add(1) } else { 0 }, Relaxed);
            // Unknown (too few nodes measured, or none of this one) counts
            // as above: a late read there may be hedged.
            e.not_above.store(median > 0 && mine > 0 && mine * 2 <= median * 3, Relaxed);
        }
    }

    /// Whether `node` is slow compared with its peers (`SLOW_NODE_FACTOR`,
    /// for `SLOW_WINDOWS` windows). Load that slows every node keeps them
    /// all near the median: no node is slow then, and nothing is rebuilt
    /// around.
    fn node_is_slow(&self, node: u32) -> bool {
        self.node_lat.read().unwrap().get(&node).is_some_and(|e| e.slow_streak.load(Relaxed) >= SLOW_WINDOWS)
    }

    /// Whether `node`'s mean latency is above 1.5x its peers' median in the
    /// last window (or unknown).
    fn above_peers(&self, node: u32) -> bool {
        self.node_lat.read().unwrap().get(&node).is_none_or(|e| !e.not_above.load(Relaxed))
    }

    /// Whether a read that has outlived the hedge delay on `node` is worth
    /// hedging: the node was above 1.5x its peers' median in the last
    /// window (unknown counts as yes), and the budget has the k shard reads.
    /// Under load that slows every node, a late read is queueing, and a
    /// rebuild from k other shards would only add to the queue.
    fn should_hedge(&self, nodes: &[u32]) -> bool {
        nodes.iter().any(|&n| self.above_peers(n)) && self.take_extra_reads(self.k)
    }

    /// Read around `node` up front (it's slow), except every
    /// `SLOW_PROBE_EVERY`th time.
    fn avoid_slow(&self, node: u32) -> bool {
        self.node_is_slow(node) && self.slow_probe.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % SLOW_PROBE_EVERY != 0
    }

    /// Take `reads` extra shard reads from the budget, if it has them.
    fn take_extra_reads(&self, reads: usize) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        let cost = reads as i64 * 1000;
        let mut m = self.hedge_milli.load(Relaxed);
        while m >= cost {
            match self.hedge_milli.compare_exchange_weak(m, m - cost, Relaxed, Relaxed) {
                Ok(_) => return true,
                Err(now) => m = now,
            }
        }
        false
    }

    /// One shard's rows `[row, row + rows)` (range read), recording its
    /// latency.
    async fn shard_rows(&self, node: u32, c: ChunkId, row: usize, rows: usize) -> Option<owfs_wire::RangeData> {
        let t = Instant::now(); // the test delay counts: it stands for a slow node
        let slow = self.slow_node_for_test.load(std::sync::atomic::Ordering::Relaxed);
        if slow != 0 && (slow >> 32) as u32 == node.wrapping_add(1) {
            tokio::time::sleep(Duration::from_millis(slow & 0xffff_ffff)).await;
        }
        let d = self.data.get_shard_range(node, &c, row as u32, rows as u32).await?;
        self.note_read_latency(node, t.elapsed());
        (d.len() == rows * BLOCK).then_some(d)
    }

    /// `len` consecutive slots of one segment as a new buffer. When they
    /// all sit in one shard (a single block, or k = 1) that is one range
    /// read whose reply buffer is returned as is: no zero-fill, no copy.
    async fn read_run_owned(&self, t: Target, len: u64, nodes: &[u32]) -> Result<Vec<u8>, ClientError> {
        if let Target::At { epoch, seg, slot } = t {
            if let Some(mut d) = self.read_slots_owned(epoch, seg, slot, len, nodes).await? {
                self.open_slots(epoch, seg, slot, &mut d)?;
                return Ok(d);
            }
        }
        let mut out = vec![0u8; len as usize * BLOCK];
        self.read_run(t, len, nodes, &mut out).await?;
        Ok(out)
    }

    /// `read_run_owned`'s fast path, as stored (ciphertext on an encrypted
    /// volume): slots held by one shard, returned in the range read's own
    /// buffer. None if the run spans shards or there is no placement.
    async fn read_slots_owned(&self, epoch: u64, seg: u64, slot: u32, len: u64, nodes: &[u32]) -> Result<Option<Vec<u8>>, ClientError> {
        {
            let (k, s0, n) = (self.k, slot as usize, len as usize);
            if (n == 1 || k == 1) && nodes.len() == k + self.m {
                let i = s0 % k;
                let avoid = [i];
                if self.avoid_slow(nodes[i]) {
                    // A slow node: rebuild from the others without waiting.
                    let mut out = vec![0u8; n * BLOCK];
                    self.read_degraded(epoch, seg, s0, n, nodes, &avoid, &mut out).await?;
                    return Ok(Some(out));
                }
                let started = Instant::now();
                let primary = self.shard_rows(nodes[i], seg_chunk(self.ino, epoch, seg, i), s0 / k, n);
                tokio::pin!(primary);
                let first = match self.hedge_after() {
                    Some(after) => tokio::time::timeout(after, &mut primary).await.ok(),
                    None => Some(primary.as_mut().await),
                };
                let failed = match first {
                    Some(Some(d)) => return Ok(Some(d.into_vec())),
                    Some(None) => true,
                    // Slow, but the hedge budget is spent: wait for it.
                    None if !self.should_hedge(&[nodes[i]]) => match primary.as_mut().await {
                        Some(d) => return Ok(Some(d.into_vec())),
                        None => true,
                    },
                    None => false, // still running: slow; hedge
                };
                let mut out = vec![0u8; n * BLOCK];
                match failed {
                    // Failed: reconstruct without that shard.
                    true => self.read_degraded(epoch, seg, s0, n, nodes, &avoid, &mut out).await?,
                    // Slow: hedge, first answer wins.
                    false => {
                        let hedge = self.read_degraded(epoch, seg, s0, n, nodes, &avoid, &mut out);
                        tokio::pin!(hedge);
                        tokio::select! {
                            d = &mut primary => match d {
                                Some(d) => return Ok(Some(d.into_vec())),
                                None => hedge.await?,
                            },
                            r = &mut hedge => {
                                if r.is_ok() {
                                    // The primary is dropped: its age so far is
                                    // what this node's latency is at least.
                                    self.note_node_latency(nodes[i], started.elapsed());
                                }
                                if r.is_err() {
                                    // The failed hedge is never polled again (an
                                    // unpolled future does nothing).
                                    if let Some(d) = primary.await {
                                        return Ok(Some(d.into_vec()));
                                    }
                                    r?;
                                }
                            }
                        }
                    }
                }
                return Ok(Some(out));
            }
        }
        Ok(None)
    }

    /// `len` consecutive slots of one segment: range reads of just those
    /// blocks from each shard involved (decompressing a packed unit).
    async fn read_run(&self, t: Target, len: u64, nodes: &[u32], out: &mut [u8]) -> Result<(), ClientError> {
        match t {
            Target::Packed { .. } => self.read_packed(t, len, nodes, out).await,
            Target::At { epoch, seg, slot } => {
                self.read_slots(t, len, nodes, out).await?;
                self.open_slots(epoch, seg, slot, out)
            }
            Target::Hole => self.read_slots(t, len, nodes, out).await,
        }
    }

    /// A segment's summary (reading just its summary slots), or None if it
    /// doesn't decode.
    async fn read_summary(&self, epoch: u64, seg: u64, nodes: &[u32]) -> Result<Option<Summary>, ClientError> {
        let mut first = vec![0u8; BLOCK];
        self.read_slots_with(Target::At { epoch, seg, slot: 0 }, 1, nodes, &mut first, false).await?;
        let Some(n) = summary_len(&first) else { return Ok(None) };
        let mut b = vec![0u8; n * BLOCK];
        b[..BLOCK].copy_from_slice(&first);
        if n > 1 {
            self.read_slots_with(Target::At { epoch, seg, slot: 1 }, n as u64 - 1, nodes, &mut b[BLOCK..], false).await?;
        }
        Ok(decode_summary(self.ino, epoch, seg, &b))
    }

    /// Rebuild the block at `t` from the segment's other shards: for each
    /// data shard the block's bytes touch, decode the segment without that
    /// shard and take the first result that matches `want` (its tag).
    async fn reconstruct_block(&self, t: Target, nodes: &[u32], want: Option<u32>) -> Option<(Vec<u8>, usize)> {
        let want = want?;
        let (epoch, seg) = t.segment()?;
        let slots: Vec<usize> = match t {
            Target::At { slot, .. } => vec![slot as usize],
            Target::Packed { pos, clen, .. } => (pos as usize / BLOCK..(pos as usize + clen as usize).div_ceil(BLOCK)).collect(),
            Target::Hole => return None,
        };
        let mut shards: Vec<usize> = slots.iter().map(|s| s % self.k).collect();
        shards.dedup();
        for skip in shards {
            let Some(d) = fetch_segment_on(&self.data, self.ino, self.k, self.m, epoch, seg, nodes, Some(skip)).await else { continue };
            let block = match t {
                Target::At { slot, .. } => {
                    let mut b = d.slot(slot as usize).to_vec();
                    self.open_slots(epoch, seg, slot, &mut b).ok()?;
                    b
                }
                Target::Packed { pos, clen, alg, ulen, idx, .. } => {
                    let mut bytes: Vec<u8> = slots.iter().flat_map(|&s| d.slot(s).to_vec()).collect();
                    self.open_slots(epoch, seg, slots[0] as u32, &mut bytes).ok()?;
                    let off = pos as usize - slots[0] * BLOCK;
                    let mut unit = vec![0u8; ulen as usize * BLOCK];
                    if reduce::decompress(alg, &bytes[off..off + clen as usize], &mut unit).is_err() {
                        continue;
                    }
                    unit[idx as usize * BLOCK..(idx as usize + 1) * BLOCK].to_vec()
                }
                Target::Hole => unreachable!(),
            };
            if crc32c::crc32c(&block) == want {
                return Some((block, skip));
            }
        }
        None
    }

    /// Rewrite shard `shard` of a segment from the others (a shard that
    /// holds wrong bytes): decode without it, check every tagged block of
    /// the result, re-encode (byte-identical to what the writer stored, as
    /// `rebuild_shard` does) and put it back on its node.
    async fn repair_shard(&self, epoch: u64, seg: u64, nodes: &[u32], shard: usize) -> bool {
        let Some(d) = fetch_segment_on(&self.data, self.ino, self.k, self.m, epoch, seg, nodes, Some(shard)).await else { return false };
        // Tags (unmasked) are of plaintext; the slots are checked decrypted
        // and written back as stored.
        let sum = self.unmask_summary(d.summary.clone());
        if let Some(tags) = &sum.tags {
            let mut bytes: Vec<u8> = (0..sum.slots as usize).flat_map(|s| d.slot(s).to_vec()).collect();
            let data_at = sum.sum_blocks as usize * BLOCK;
            if bytes.len() < data_at || self.open_slots(epoch, seg, sum.sum_blocks, &mut bytes[data_at..]).is_err() {
                return false;
            }
            let plain = sum.plain_slots() as usize;
            for i in 0..plain {
                let at = data_at + i * BLOCK;
                if bytes.get(at..at + BLOCK).is_none_or(|b| crc32c::crc32c(b) != tags[i]) {
                    return false;
                }
            }
            // Packed units: decompress and check each block.
            let mut pos = data_at + plain * BLOCK;
            let mut n = plain;
            for e in &sum.entries {
                if let Kind::Packed { alg, clen } = e.kind {
                    let mut unit = vec![0u8; e.count as usize * BLOCK];
                    let Some(src) = bytes.get(pos..pos + clen as usize) else { return false };
                    if reduce::decompress(alg, src, &mut unit).is_err() {
                        return false;
                    }
                    for (j, b) in unit.chunks_exact(BLOCK).enumerate() {
                        if crc32c::crc32c(b) != tags[n + j] {
                            return false;
                        }
                    }
                    pos += clen as usize;
                    n += e.count as usize;
                }
            }
        }
        let slots: Vec<u8> = (0..d.summary.slots as usize).flat_map(|s| d.slot(s).to_vec()).collect();
        let Ok(shards) = encode_segment(self.k, self.m, &slots) else { return false };
        let ok = self.data.put_shard(nodes[shard], &seg_chunk(self.ino, epoch, seg, shard), shards[shard].clone()).await;
        tracing::warn!(ino = self.ino, epoch, seg, shard, node = nodes[shard], ok, "rewrote a damaged segment shard");
        ok
    }

    /// Runs grouped by `group_packed`: a single run reads as usual; a group
    /// of compressed units of one segment is fetched with one ranged read
    /// of the slots it spans, then each unit is decompressed from that
    /// buffer. A unit that doesn't decompress takes the per-unit path,
    /// which decodes around a damaged shard.
    /// Every run is checked against its integrity tags (`verify_run`).
    async fn read_group(&self, mut items: Vec<((u64, &mut [u8]), Target, u64)>, nodes: Vec<u32>) -> Result<(), ClientError> {
        if items.len() == 1 {
            let ((lba, dst), t, len) = items.pop().unwrap();
            let (r, ()) = tokio::join!(self.read_run(t, len, &nodes, dst), self.prefetch_tags(t, &nodes));
            r?;
            return self.verify_run(lba, t, len, &nodes, dst).await;
        }
        let (epoch, seg) = items[0].1.segment().expect("grouped runs are packed");
        let (lo, hi) = items.iter().fold((usize::MAX, 0), |(lo, hi), i| {
            let (a, b) = packed_bytes(i.1);
            (lo.min(a), hi.max(b))
        });
        let (first, end) = (lo / BLOCK, hi.div_ceil(BLOCK));
        let mut buf = vec![0u8; (end - first) * BLOCK];
        let (r, ()) = tokio::join!(
            self.read_slots(Target::At { epoch, seg, slot: first as u32 }, (end - first) as u64, &nodes, &mut buf),
            self.prefetch_tags(items[0].1, &nodes)
        );
        r?;
        // Packed slots are ciphertext on an encrypted volume.
        self.open_slots(epoch, seg, first as u32, &mut buf)?;
        let bad_ref = || ClientError::Meta(format!("volume {}: segment {epoch}/{seg}: bad unit reference", self.ino));
        // Consecutive runs often share a unit (split at pending blocks).
        let mut last: Option<(u32, Vec<u8>)> = None;
        for ((lba, dst), t, len) in items {
            let Target::Packed { pos, clen, alg, ulen, .. } = t else { unreachable!() };
            if last.as_ref().map(|l| l.0) != Some(pos) {
                let o = pos as usize - first * BLOCK;
                let mut unit = vec![0u8; ulen as usize * BLOCK];
                if reduce::decompress(alg, &buf[o..o + clen as usize], &mut unit).is_err() {
                    last = None;
                    self.read_packed(t, len, &nodes, dst).await?;
                    self.verify_run(lba, t, len, &nodes, dst).await?;
                    continue;
                }
                last = Some((pos, unit));
            }
            copy_unit_blocks(t, len, &last.as_ref().unwrap().1, dst).ok_or_else(bad_ref)?;
            self.verify_run(lba, t, len, &nodes, dst).await?;
        }
        Ok(())
    }

    /// `len` blocks of one compressed unit: read the slots holding its
    /// bytes (range reads, degraded like any other slots), decompress,
    /// copy out the blocks wanted. A unit that won't decompress (a shard
    /// with wrong bytes) is decoded again without each shard it spans.
    async fn read_packed(&self, t: Target, len: u64, nodes: &[u32], out: &mut [u8]) -> Result<(), ClientError> {
        let Target::Packed { epoch, seg, pos, .. } = t else { unreachable!() };
        let unit = match self.unit_bytes(t, nodes, true).await? {
            Some(u) => u,
            None => self.unit_rebuilt(t, nodes).await.ok_or_else(|| {
                ClientError::Meta(format!("volume {}: segment {epoch}/{seg}: compressed unit at byte {pos} is corrupt", self.ino))
            })?,
        };
        copy_unit_blocks(t, len, &unit, out).ok_or_else(|| ClientError::Meta(format!("volume {}: segment {epoch}/{seg}: bad unit reference", self.ino)))
    }

    /// The decompressed unit `t` points into, or None if its bytes don't
    /// decompress.
    async fn unit_bytes(&self, t: Target, nodes: &[u32], hedge: bool) -> Result<Option<Vec<u8>>, ClientError> {
        let Target::Packed { epoch, seg, pos, clen, alg, ulen, .. } = t else { unreachable!() };
        let (pos, clen) = (pos as usize, clen as usize);
        let first = pos / BLOCK;
        let nslots = (pos + clen).div_ceil(BLOCK) - first;
        let mut buf = vec![0u8; nslots * BLOCK];
        self.read_slots_with(Target::At { epoch, seg, slot: first as u32 }, nslots as u64, nodes, &mut buf, hedge).await?;
        self.open_slots(epoch, seg, first as u32, &mut buf)?;
        let mut unit = vec![0u8; ulen as usize * BLOCK];
        let off = pos - first * BLOCK;
        Ok(reduce::decompress(alg, &buf[off..off + clen], &mut unit).is_ok().then_some(unit))
    }

    /// The unit `t` points into, decoded without each shard it spans in turn
    /// until it decompresses.
    async fn unit_rebuilt(&self, t: Target, nodes: &[u32]) -> Option<Vec<u8>> {
        let Target::Packed { epoch, seg, pos, clen, alg, ulen, .. } = t else { return None };
        let slots: Vec<usize> = (pos as usize / BLOCK..(pos as usize + clen as usize).div_ceil(BLOCK)).collect();
        let mut shards: Vec<usize> = slots.iter().map(|s| s % self.k).collect();
        shards.sort_unstable();
        shards.dedup();
        for skip in shards {
            let Some(d) = fetch_segment_on(&self.data, self.ino, self.k, self.m, epoch, seg, nodes, Some(skip)).await else { continue };
            if slots.last().is_some_and(|&l| l >= d.summary.slots as usize) {
                continue;
            }
            let mut bytes: Vec<u8> = slots.iter().flat_map(|&s| d.slot(s).to_vec()).collect();
            self.open_slots(epoch, seg, slots[0] as u32, &mut bytes).ok()?;
            let off = pos as usize - slots[0] * BLOCK;
            let mut unit = vec![0u8; ulen as usize * BLOCK];
            if reduce::decompress(alg, &bytes[off..off + clen as usize], &mut unit).is_ok() {
                tracing::error!(ino = self.ino, epoch, seg, shard = skip, "compressed unit damaged in one shard; decoded without it");
                return Some(unit);
            }
        }
        None
    }

    /// `len` consecutive slots of one segment from slot `t` (`Target::At`):
    /// range reads of just those blocks from each shard involved. Shards
    /// that fail, or are still out after the hedge delay, are rebuilt from
    /// the others (the slow ones keep running; first complete answer wins).
    async fn read_slots(&self, t: Target, len: u64, nodes: &[u32], out: &mut [u8]) -> Result<(), ClientError> {
        self.read_slots_with(t, len, nodes, out, true).await
    }

    /// `read_slots`; `hedge = false` waits for the shards that hold the
    /// slots instead of racing a rebuild past slow ones, so a scrub
    /// (`verify`) sees the bytes as stored, not healed ones. Shards that
    /// fail are still rebuilt.
    async fn read_slots_with(&self, t: Target, len: u64, nodes: &[u32], out: &mut [u8], hedge: bool) -> Result<(), ClientError> {
        let Target::At { epoch, seg, slot } = t else {
            out.fill(0);
            return Ok(());
        };
        let (s0, n) = (slot as usize, len as usize);
        if nodes.len() != self.k + self.m {
            // No usable placement (e.g. a released epoch): only the
            // degraded path (whole segment, tier object) can answer.
            return self.read_degraded(epoch, seg, s0, n, nodes, &[], out).await;
        }
        let k = self.k;
        // Shard i holds slots s0+j with (s0+j) % k == i: rows from
        // (s0+j) / k, one per k slots. Entry j (shards in slot order from
        // s0's) handles slots s0+j, s0+j+k, ...
        let shards = n.min(k);
        if hedge {
            // Slow nodes (compared with their peers) are read around up
            // front, as long as the others can rebuild their rows.
            let slow: Vec<usize> = (0..shards).map(|j| (s0 + j) % k).filter(|&i| self.avoid_slow(nodes[i])).collect();
            if !slow.is_empty() && slow.len() <= self.m {
                return self.read_degraded(epoch, seg, s0, n, nodes, &slow, out).await;
            }
        }
        let started = Instant::now();
        let mut pending = Batch::new((0..shards).map(|j| {
            let i = (s0 + j) % k;
            let c = seg_chunk(self.ino, epoch, seg, i);
            async move { (j, self.shard_rows(nodes[i], c, (s0 + j) / k, (n - 1 - j) / k + 1).await) }
        }));
        let mut got: Vec<Option<owfs_wire::RangeData>> = (0..shards).map(|_| None).collect();
        let mut failed = false;
        // One timer for the whole read (registering one costs a lock in
        // the timer driver; most reads finish long before it fires).
        let deadline = self.hedge_after().filter(|_| hedge).map(tokio::time::sleep);
        tokio::pin!(deadline);
        loop {
            let next = match deadline.as_mut().as_pin_mut() {
                Some(d) => tokio::select! {
                    biased;
                    x = pending.next() => x,
                    () = d => {
                        // Slow shard(s): hedge below, if the budget allows;
                        // else keep waiting for them.
                        if self.should_hedge(&(0..shards).filter(|&j| got[j].is_none()).map(|j| nodes[(s0 + j) % k]).collect::<Vec<_>>()) {
                            break;
                        }
                        deadline.set(None);
                        continue;
                    }
                },
                None => pending.next().await,
            };
            match next {
                Some((j, Some(d))) => got[j] = Some(d),
                Some((_, None)) => {
                    failed = true;
                    break;
                }
                None => break,
            }
        }
        let place = |j: usize, d: &[u8], out: &mut [u8]| {
            for (r, b) in d.chunks_exact(BLOCK).enumerate() {
                let o = (j + r * k) * BLOCK;
                out[o..o + BLOCK].copy_from_slice(b);
            }
        };
        if got.iter().all(Option::is_some) {
            for (j, d) in got.iter().enumerate() {
                place(j, d.as_deref().unwrap(), out);
            }
            return Ok(());
        }
        let missing: Vec<usize> = (0..shards).filter(|&j| got[j].is_none()).map(|j| (s0 + j) % k).collect();
        if failed || missing.len() > self.m {
            drop(pending);
            return self.read_degraded(epoch, seg, s0, n, nodes, &missing, out).await;
        }
        // Hedge: rebuild the run without the slow shards while they finish.
        let mut rebuilt = vec![0u8; n * BLOCK];
        let won = {
            let rebuild = self.read_degraded(epoch, seg, s0, n, nodes, &missing, &mut rebuilt);
            let rest = async move {
                let mut got = got;
                while let Some((j, d)) = pending.next().await {
                    got[j] = Some(d?);
                }
                Some(got)
            };
            tokio::pin!(rebuild, rest);
            tokio::select! {
                r = &mut rest => match r {
                    Some(g) => Ok(Some(g)),
                    None => rebuild.await.map(|()| None),
                },
                r = &mut rebuild => match r {
                    Ok(()) => Ok(None),
                    Err(e) => rest.await.map(Some).ok_or(e),
                },
            }
        };
        match won? {
            Some(got) => {
                for (j, d) in got.iter().enumerate() {
                    place(j, d.as_deref().unwrap(), out);
                }
            }
            None => {
                // The slow shards' reads were dropped: their age so far is
                // what those nodes' latency is at least.
                for &i in &missing {
                    self.note_node_latency(nodes[i], started.elapsed());
                }
                out.copy_from_slice(&rebuilt)
            }
        }
        Ok(())
    }

    /// Slots `s0..s0 + n` of a segment without reading shards `avoid`
    /// (failed or slow): range reads of just those rows from the other
    /// shards, decoding only those rows; if that can't be done, the whole
    /// segment from any k shards.
    #[allow(clippy::too_many_arguments)]
    async fn read_degraded(&self, epoch: u64, seg: u64, s0: usize, n: usize, nodes: &[u32], avoid: &[usize], out: &mut [u8]) -> Result<(), ClientError> {
        // Boxed: a cold path with deep futures (row rebuild, whole-segment
        // fetch, tier fallback) that would otherwise inflate every read.
        Box::pin(self.read_degraded_inner(epoch, seg, s0, n, nodes, avoid, out)).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_degraded_inner(&self, epoch: u64, seg: u64, s0: usize, n: usize, nodes: &[u32], avoid: &[usize], out: &mut [u8]) -> Result<(), ClientError> {
        let k = self.k;
        let (r0, rows) = (s0 / k, (s0 + n - 1) / k - s0 / k + 1);
        if let Some(d) = self.read_rows(epoch, seg, r0, rows, nodes, avoid).await {
            for s in s0..s0 + n {
                let o = ((s % k) * rows + s / k - r0) * BLOCK;
                out[(s - s0) * BLOCK..(s - s0 + 1) * BLOCK].copy_from_slice(&d[o..o + BLOCK]);
            }
            return Ok(());
        }
        let unreadable = || ClientError::Unreadable { stripe: SEG_STRIPE | epoch, got: 0, needed: self.k };
        let d = self.fetch_segment_on(epoch, seg, nodes).await.ok_or_else(unreadable)?;
        if s0 + n > d.summary.slots as usize {
            return Err(unreadable());
        }
        for s in s0..s0 + n {
            out[(s - s0) * BLOCK..(s - s0 + 1) * BLOCK].copy_from_slice(d.slot(s));
        }
        Ok(())
    }

    /// Rows `[r0, r0 + rows)` of every data shard of a segment (shard-major:
    /// shard i's rows at `i * rows * BLOCK`), from the first k shards (other
    /// than `avoid`) that answer a range read of those rows. A data shard
    /// that ends before them (a short segment's trimmed shard, answered
    /// with BadRequest) is read whole (it's short) and zero-padded, as the
    /// writer encoded it. None if fewer than k shards answer.
    async fn read_rows(&self, epoch: u64, seg: u64, r0: usize, rows: usize, nodes: &[u32], avoid: &[usize]) -> Option<Vec<u8>> {
        let (k, m) = (self.k, self.m);
        if nodes.len() != k + m {
            return None;
        }
        let want = rows * BLOCK;
        let mut pending: FuturesUnordered<_> = (0..k + m)
            .filter(|i| !avoid.contains(i) && nodes[*i] != NO_NODE)
            .map(|i| async move {
                let c = seg_chunk(self.ino, epoch, seg, i);
                let d = match self.data.get_shard_range_status(nodes[i], &c, r0 as u32, rows as u32).await {
                    Ok(d) if d.len() == want => Some(d.into_vec()),
                    Err(Some(owfs_wire::Status::BadRequest)) if i < k => {
                        // Trimmed: the shard ends inside (or before) these rows.
                        let Some(mut v) = self.data.get_raw(nodes[i], &c).await else { return (i, None) };
                        if v.len() % BLOCK != 0 || v.len() >= (r0 + rows) * BLOCK {
                            return (i, None);
                        }
                        v.resize((r0 + rows) * BLOCK, 0);
                        v.drain(..r0 * BLOCK);
                        Some(v)
                    }
                    _ => None,
                };
                (i, d)
            })
            .collect();
        let mut shards: Vec<Option<Vec<u8>>> = vec![None; k + m];
        let mut have = 0;
        while have < k {
            let (i, d) = pending.next().await?;
            if d.is_some() {
                shards[i] = d;
                have += 1;
            }
        }
        drop(pending);
        if shards[..k].iter().all(Option::is_some) {
            return Some(shards.into_iter().take(k).flatten().flatten().collect());
        }
        let layout = StripeLayout::new(k as u8, m as u8, want).ok()?;
        decode_stripe(&layout, shards, k * want).ok()
    }

    /// Queue `blocks` (ascending LBAs, none pending or cut) as cuts of their
    /// own, behind everything cut so far (the cleaner's relocations).
    fn push_cuts(&self, st: &mut State, blocks: Vec<(u64, BlockRef)>) {
        // Sized like `make_cut` (reduced segments need a slot of slack).
        let limit = self.max_slots - usize::from(!st.reduce.is_off());
        let tagged = st.tagged;
        let mut it = blocks.into_iter().peekable();
        while it.peek().is_some() {
            let (mut entries, mut lbas, mut refs): (Vec<Entry>, Vec<u64>, Vec<BlockRef>) = (vec![], vec![], vec![]);
            while let Some((b, _)) = it.peek() {
                let new_run = lbas.last().is_none_or(|&p| p + 1 != *b);
                let tags = if tagged { lbas.len() + 1 } else { 0 };
                if summary_blocks(entries.len() + usize::from(new_run), tags) + lbas.len() + 1 > limit {
                    break;
                }
                let (b, r) = it.next().unwrap();
                if new_run {
                    entries.push(Entry::data(b, 1));
                } else {
                    entries.last_mut().unwrap().count += 1;
                }
                lbas.push(b);
                refs.push(r);
            }
            let seq = st.next_cut;
            st.next_cut += 1;
            st.cuts.push_back(Arc::new(Cut { seq, entries, lbas, blocks: refs, holes: vec![] }));
        }
    }

    /// Take one segment's worth of pending holes and blocks (holes first:
    /// they take summary space only; then data runs in LBA order).
    fn make_cut(&self, st: &mut State) -> Cut {
        let mut entries: Vec<Entry> = Vec::new();
        let mut holes = Vec::new();
        // A reduced segment is never bigger than the unreduced one, except
        // for rounding (summary and packed area): one slot of slack.
        let limit = self.max_slots - usize::from(!st.reduce.is_off());
        // Encrypted volumes too: `put_segment` stores their tags masked.
        let tagged = st.tagged;
        let pend_holes: Vec<(u64, u64)> = st.pend_holes.iter().map(|(s, l, _)| (s, l)).collect();
        'holes: for (s, l) in pend_holes {
            // A huge hole is split into runs of u32 blocks.
            let mut at = 0;
            while at < l {
                let c = (l - at).min(u32::MAX as u64);
                if summary_blocks(entries.len() + 1, 0) + 1 > limit {
                    break 'holes;
                }
                entries.push(Entry::hole(s + at, c as u32));
                holes.push((s + at, c));
                at += c;
            }
        }
        let mut lbas: Vec<u64> = Vec::new();
        for &b in st.pend.keys() {
            let new_run = lbas.last().is_none_or(|&p| p + 1 != b);
            let ents = entries.len() + usize::from(new_run);
            let tags = if tagged { lbas.len() + 1 } else { 0 };
            if summary_blocks(ents, tags) + lbas.len() + 1 > limit {
                break;
            }
            if new_run {
                entries.push(Entry::data(b, 1));
            } else {
                entries.last_mut().unwrap().count += 1;
            }
            lbas.push(b);
        }
        let mut blocks = Vec::with_capacity(lbas.len());
        for b in &lbas {
            blocks.push(st.pend.remove(b).expect("pending block"));
        }
        for &(s, c) in &holes {
            st.pend_holes.remove(s, c);
        }
        let seq = st.next_cut;
        st.next_cut += 1;
        Cut { seq, entries, lbas, blocks, holes }
    }

    /// Turn a cut into what is stored: all-zero blocks become holes,
    /// duplicates (of a block in this cut, or one the dedup index knows and
    /// the map still points at) become references, and runs of the rest,
    /// split at `unit`-aligned LBAs, are compressed when that saves enough.
    /// Falls back to the plain layout (always fits: `make_cut` sized the cut
    /// for it) if the reduced one would not fit the segment.
    fn build(&self, cut: &Cut, epoch: u64, seg: u64, red: Reduce, tagged: bool) -> Built {
        let n = cut.blocks.len();
        let tags_of = |ix: &mut dyn Iterator<Item = usize>| ix.map(|i| crc32c::crc32c(cut.blocks[i].bytes())).collect::<Vec<u32>>();
        let plain_build = || {
            let entries = cut.entries.clone();
            let tags = tagged.then(|| tags_of(&mut (0..n)));
            let sum_blocks = summary_blocks(words(&entries), tags.as_ref().map_or(0, |t| t.len())) as u32;
            Built { entries, sum_blocks, plain: (0..n).collect(), packed: vec![], tags, hashes: vec![] }
        };
        if red.is_off() {
            return plain_build();
        }
        #[derive(Clone, Copy)]
        enum Class {
            Zero,
            Store,
            Ref(Target),
            DupOf(usize),
        }
        let mut class: Vec<Class> =
            cut.blocks.iter().map(|b| if red.zeros && reduce::is_zero(b.bytes()) { Class::Zero } else { Class::Store }).collect();
        let hashes: Vec<Option<Hash>> = cut
            .blocks
            .iter()
            .zip(&class)
            .map(|(b, c)| (red.dedup && !matches!(c, Class::Zero)).then(|| reduce::hash(b.bytes())))
            .collect();
        if red.dedup {
            let st = self.st.lock().unwrap();
            let mut local: HashMap<Hash, usize> = HashMap::new();
            for i in 0..n {
                let Some(h) = hashes[i] else { continue };
                if let Some(&j) = local.get(&h) {
                    class[i] = Class::DupOf(j);
                    continue;
                }
                // Only while the map still maps the LBA that wrote it into
                // that segment (so the location is live), and never into an
                // epoch the cleaner is emptying.
                let hit = st.dedup.get(&h).filter(|s| !st.cleaning.contains(&s.epoch)).and_then(|s| {
                    st.map.get(s.lba).filter(|t| t.segment() == Some((s.epoch, s.seg)) && !st.cleaning.contains(&s.epoch))
                });
                match hit {
                    Some(t) => class[i] = Class::Ref(t),
                    None => {
                        local.insert(h, i);
                    }
                }
            }
        }
        // Stored blocks: compressed units or plain slots.
        let unit = red.unit.clamp(1, reduce::MAX_UNIT as u8) as u64;
        let mut loc: Vec<Option<Loc>> = vec![None; n];
        let mut plain: Vec<usize> = Vec::new();
        let mut units: Vec<(usize, usize, u8, Vec<u8>)> = Vec::new(); // first block, blocks, alg, bytes
        let mut raw = Vec::with_capacity(unit as usize * BLOCK);
        let mut i = 0;
        while i < n {
            if !matches!(class[i], Class::Store) {
                i += 1;
                continue;
            }
            let mut j = i + 1;
            while j < n && matches!(class[j], Class::Store) && cut.lbas[j] == cut.lbas[j - 1] + 1 && cut.lbas[j] / unit == cut.lbas[i] / unit {
                j += 1;
            }
            let z = if red.compress != Compress::None {
                raw.clear();
                for b in &cut.blocks[i..j] {
                    raw.extend_from_slice(b.bytes());
                }
                reduce::compress(red.compress, &raw)
            } else {
                None
            };
            match z {
                Some((alg, bytes)) => {
                    for (k, x) in (i..j).enumerate() {
                        loc[x] = Some(Loc::Unit(units.len(), k as u8));
                    }
                    units.push((i, j - i, alg, bytes));
                }
                None => {
                    for x in i..j {
                        loc[x] = Some(Loc::Plain(plain.len()));
                        plain.push(x);
                    }
                }
            }
            i = j;
        }
        // Entries: the cut's holes, then every block in LBA order, merged
        // into runs where consecutive.
        enum P {
            Hole,
            Data(usize),
            Unit(usize),
            Ref(Loc),
        }
        let advance = |l: Loc, by: usize| -> Option<Loc> {
            match l {
                Loc::Plain(p) => Some(Loc::Plain(p + by)),
                Loc::Unit(u, k) => (k as usize + by < units[u].1).then(|| Loc::Unit(u, k + by as u8)),
                Loc::Fixed(t @ Target::Packed { ulen, idx, .. }) => (idx as usize + by < ulen as usize).then(|| Loc::Fixed(t.advance(by as u64))),
                Loc::Fixed(t) => Some(Loc::Fixed(t.advance(by as u64))),
            }
        };
        let mut runs: Vec<(u64, u32, P)> = Vec::new();
        for i in 0..n {
            let lba = cut.lbas[i];
            let p = match class[i] {
                Class::Zero => P::Hole,
                Class::Store => match loc[i].expect("stored block placed") {
                    Loc::Plain(x) => P::Data(x),
                    Loc::Unit(u, 0) => P::Unit(u),
                    Loc::Unit(..) => continue, // covered by its unit's entry
                    Loc::Fixed(_) => unreachable!(),
                },
                Class::Ref(t) => P::Ref(Loc::Fixed(t)),
                Class::DupOf(j) => P::Ref(loc[j].expect("first copy placed")),
            };
            if let Some((l0, c, p0)) = runs.last_mut() {
                let next = *l0 + *c as u64 == lba;
                let merge = next
                    && match (&*p0, &p) {
                        (P::Hole, P::Hole) => true,
                        (P::Data(a), P::Data(b)) => a + *c as usize == *b,
                        (P::Ref(a), P::Ref(b)) => advance(*a, *c as usize) == Some(*b),
                        _ => false,
                    };
                if merge {
                    *c += 1;
                    continue;
                }
            }
            let count = if let P::Unit(u) = p { units[u].1 as u32 } else { 1 };
            runs.push((lba, count, p));
        }
        let mut entries: Vec<Entry> = cut.entries.iter().filter(|e| e.kind == Kind::Hole).copied().collect();
        let nwords = words(&entries) + runs.iter().map(|r| if matches!(r.2, P::Ref(_)) { 2 } else { 1 }).sum::<usize>();
        let ntags = if tagged { plain.len() + units.iter().map(|u| u.1).sum::<usize>() } else { 0 };
        let sum_blocks = summary_blocks(nwords, ntags);
        let packed_start = (sum_blocks + plain.len()) * BLOCK;
        let mut unit_pos = Vec::with_capacity(units.len());
        let mut packed: Vec<u8> = Vec::with_capacity(units.iter().map(|u| u.3.len()).sum::<usize>() + BLOCK);
        for u in &units {
            unit_pos.push(packed_start + packed.len());
            packed.extend_from_slice(&u.3);
        }
        packed.resize(packed.len().div_ceil(BLOCK) * BLOCK, 0);
        if sum_blocks + plain.len() + packed.len() / BLOCK > self.max_slots || packed_start + packed.len() > u32::MAX as usize {
            return plain_build();
        }
        let resolve = |l: Loc| -> Target {
            match l {
                Loc::Plain(p) => Target::At { epoch, seg, slot: (sum_blocks + p) as u32 },
                Loc::Unit(u, k) => Target::Packed {
                    epoch,
                    seg,
                    pos: unit_pos[u] as u32,
                    clen: units[u].3.len() as u16,
                    alg: units[u].2,
                    ulen: units[u].1 as u8,
                    idx: k,
                },
                Loc::Fixed(t) => t,
            }
        };
        for (lba, count, p) in runs {
            let kind = match p {
                P::Hole => Kind::Hole,
                P::Data(_) => Kind::Data,
                P::Unit(u) => Kind::Packed { alg: units[u].2, clen: units[u].3.len() as u16 },
                P::Ref(l) => Kind::Ref(resolve(l)),
            };
            entries.push(Entry { lba, count, kind });
        }
        let tags = tagged.then(|| {
            let mut ix = plain.iter().copied().chain(units.iter().flat_map(|u| u.0..u.0 + u.1));
            tags_of(&mut ix)
        });
        let hashes = (0..n)
            .filter_map(|i| {
                let h = hashes[i]?;
                let at = match class[i] {
                    Class::Ref(t) => t.segment(),
                    _ => None,
                };
                Some((h, cut.lbas[i], at))
            })
            .collect();
        Built { entries, sum_blocks: sum_blocks as u32, plain, packed, tags, hashes }
    }

    /// Shards that must be durable before a segment counts as written: `k`
    /// to decode it plus one more, so it still survives another failure.
    /// (With every node up all `k + m` are written; fewer only while nodes
    /// are failing, and repair restores the rest.)
    fn write_quorum(&self) -> usize {
        (self.k + 1).min(self.k + self.m)
    }

    /// Up nodes not recently failed, in placement order for `epoch`.
    fn usable_nodes(&self, avoid: &HashMap<u32, Instant>, epoch: u64) -> Vec<u32> {
        let sid = StripeId { inode: self.ino, stripe: SEG_STRIPE | epoch };
        self.data.up_candidates(sid).into_iter().filter(|n| avoid.get(n).is_none_or(|t| t.elapsed() >= AVOID)).collect()
    }

    /// Does the next segment need a new epoch? (None yet, this one is full
    /// or was closed, or it is degraded and a full node set is usable.)
    fn needs_epoch(&self) -> bool {
        let st = self.st.lock().unwrap();
        match &st.writer {
            None => true,
            Some(w) => {
                w.next_seg > SEGS_PER_EPOCH
                    || st.close_requested
                    || (w.nodes.contains(&NO_NODE) && self.usable_nodes(&st.avoid, w.epoch + 1).len() >= self.k + self.m)
                    || self.spread_improvable(&w.nodes, &st.avoid, w.epoch + 1)
            }
        }
    }

    /// Most shards of `nodes` in one failure domain (`NO_NODE` skipped).
    fn worst_domain(&self, nodes: &[u32]) -> usize {
        owfs_core::placement::max_per_domain(nodes.iter().copied().filter(|&n| n != NO_NODE), |n| self.data.domain_key(n))
    }

    /// Up to `width` of `usable` (placement order), at most
    /// max(m, ceil(width / domains)) in any one failure domain, so losing a
    /// whole domain (a server) never takes more than `m` shards of a new
    /// epoch when the usable domains allow that. Fewer than `width` means a
    /// degraded epoch, which the writer leaves once a full spread is usable;
    /// that beats concentrating shards on one server while a node of
    /// another is briefly avoided.
    fn spread_pick(&self, usable: &[u32], width: usize) -> Vec<u32> {
        let domains: HashSet<String> = usable.iter().map(|&n| self.data.domain_key(n)).collect();
        let cap = self.m.max(width.div_ceil(domains.len().max(1)));
        let mut per: HashMap<String, usize> = HashMap::new();
        let mut out = Vec::with_capacity(width);
        for &n in usable {
            if out.len() == width {
                break;
            }
            let c = per.entry(self.data.domain_key(n)).or_insert(0);
            if *c < cap {
                *c += 1;
                out.push(n);
            }
        }
        out
    }

    /// The current epoch has more than `m` shards in one failure domain,
    /// and a new one would have fewer: worth moving on (the manager never
    /// moves the newest epoch, and an idle writer never fills it).
    fn spread_improvable(&self, nodes: &[u32], avoid: &HashMap<u32, Instant>, next: u64) -> bool {
        let worst = self.worst_domain(nodes);
        if worst <= self.m {
            return false;
        }
        let picked = self.spread_pick(&self.usable_nodes(avoid, next), self.k + self.m);
        picked.len() >= self.write_quorum() && self.worst_domain(&picked) < worst
    }

    /// Where the next segment goes (reserving it): the current epoch, or a
    /// new one. Nothing may be in flight when a new epoch is needed.
    async fn next_position(&self) -> Result<(u64, u64, Vec<u32>), ClientError> {
        if self.needs_epoch() {
            self.open_epoch().await?;
        }
        let mut st = self.st.lock().unwrap();
        let w = st.writer.as_mut().expect("epoch open");
        w.next_seg += 1;
        Ok((w.epoch, w.next_seg - 1, w.nodes.clone()))
    }

    /// Stop writing in the current epoch after segment `last`; it is sealed
    /// there when the next epoch starts.
    fn close_epoch(&self, last: Option<u64>) {
        let mut st = self.st.lock().unwrap();
        if let Some(w) = st.writer.take() {
            st.to_seal = Some((w.epoch, last.unwrap_or(w.next_seg - 1)));
        }
        st.close_requested = false;
    }

    /// Start a new epoch, sealing the one we're leaving (the current
    /// writer's, one closed after a failure, or the previous writer's when
    /// we just took over).
    async fn open_epoch(&self) -> Result<(), ClientError> {
        let width = self.k + self.m;
        let quorum = self.write_quorum();
        let (mut nodes, to_seal) = {
            let mut st = self.st.lock().unwrap();
            st.avoid.retain(|_, t| t.elapsed() < AVOID);
            let guess = st.epochs.last().map_or(1, |e| e.0 + 1);
            // Recently failed nodes stay out: re-trying them at once is what
            // made a cluster-wide outage burn hundreds of epochs a second.
            let mut nodes = self.usable_nodes(&st.avoid, guess);
            if nodes.len() < quorum && st.relaxed_at.is_none_or(|t| t.elapsed() >= RETRY_AFTER) {
                // Short of nodes: give recently failed ones another chance
                // (they may have just restarted), at most once per
                // RETRY_AFTER per volume. A node that's still dead then costs
                // one epoch every RETRY_AFTER, not one per retry.
                st.relaxed_at = Some(Instant::now());
                st.avoid.retain(|_, t| t.elapsed() < RETRY_AFTER);
                nodes = self.usable_nodes(&st.avoid, guess);
            }
            if let Some(w) = &st.writer {
                st.to_seal = Some((w.epoch, w.next_seg - 1));
            }
            (nodes, st.to_seal)
        };
        if nodes.len() < quorum {
            return Err(ClientError::WriteQuorum { stripe: SEG_STRIPE, acked: nodes.len(), needed: quorum });
        }
        // Spread over failure domains; if the cap leaves too few nodes to
        // write at all, availability first.
        let spread = self.spread_pick(&nodes, width);
        if spread.len() >= quorum {
            nodes = spread;
        }
        nodes.truncate(width);
        if nodes.len() < width {
            // Degraded epoch: the missing (parity-end) positions get no node.
            tracing::warn!(ino = self.ino, up = nodes.len(), width, "opening a degraded segment epoch");
            nodes.resize(width, NO_NODE);
        }
        let key_gen = self.data.cipher(self.ino).map(|c| c.current());
        let inode = self.meta.epoch_start_fenced(self.ino, nodes.clone(), to_seal, self.fence(), key_gen).await?.inode.ok_or(ClientError::Fs(FsError::NotFound))?;
        let seg = inode.seg.ok_or(ClientError::Fs(FsError::Invalid))?;
        let (epoch, recorded) = seg.epochs.last().cloned().ok_or(ClientError::Fs(FsError::Invalid))?;
        if recorded != nodes {
            return Err(ClientError::Meta("epoch raced with another writer".into()));
        }
        let mut st = self.st.lock().unwrap();
        st.to_seal = None;
        st.close_requested = false;
        st.epochs = seg.epochs;
        st.sealed = seg.sealed;
        st.epoch_keys = seg.epoch_keys;
        st.writer = Some(Writer { epoch, nodes, next_seg: 1 });
        Ok(())
    }

    /// Store one segment's shards at (epoch, seg) on `nodes` (positions
    /// without a node are skipped). Returns (shards acked, nodes failed).
    #[allow(clippy::too_many_arguments)]
    async fn put_segment(
        self: &Arc<Self>,
        nodes: &[u32],
        epoch: u64,
        seg: u64,
        kind: u8,
        entries: &[Entry],
        tags: Option<Vec<u32>>,
        payload: &[&[u8]],
        map_bytes: u64,
    ) -> (usize, Vec<u32>) {
        if self.panic_next_put.swap(false, std::sync::atomic::Ordering::SeqCst) {
            panic!("injected segment put failure (test hook)");
        }
        let sum_blocks = summary_blocks(words(entries), tags.as_ref().map_or(0, |t| t.len()));
        // Encrypted volume: tags stored masked (`xor_tag_masks`). The only
        // place summaries are written, so every writer (cuts, relocations)
        // masks.
        let mut tags = tags;
        if let Some(t) = tags.as_mut() {
            if let Err(e) = self.xor_tag_masks(epoch, seg, t) {
                tracing::error!(ino = self.ino, epoch, seg, error = %e, "can't mask a segment's integrity tags");
                return (0, nodes.iter().copied().filter(|&n| n != NO_NODE).collect());
            }
        }
        let summary = Summary {
            kind,
            epoch,
            seg,
            slots: (sum_blocks + payload.iter().map(|p| p.len() / BLOCK).sum::<usize>()) as u32,
            sum_blocks: sum_blocks as u32,
            map_bytes,
            entries: entries.to_vec(),
            tags,
        };
        let sum = encode_summary(self.ino, &summary);
        // Encrypted volume: data slots (plain and packed) as ciphertext;
        // summaries and map segments stay plaintext. A copy: the payload
        // borrows blocks readers may still be serving from memory.
        let enc: Vec<u8>;
        let sealed: [&[u8]; 1];
        let payload = if kind == KIND_DATA && self.data.cipher(self.ino).is_some() {
            let mut buf: Vec<u8> = payload.concat();
            if let Err(e) = self.seal_slots(epoch, seg, sum_blocks as u32, &mut buf) {
                tracing::error!(ino = self.ino, epoch, seg, error = %e, "can't encrypt a segment");
                return (0, nodes.iter().copied().filter(|&n| n != NO_NODE).collect());
            }
            enc = buf;
            sealed = [enc.as_slice()];
            &sealed[..]
        } else {
            payload
        };
        let mut parts: Vec<&[u8]> = Vec::with_capacity(1 + payload.len());
        parts.push(&sum);
        parts.extend_from_slice(payload);
        let Ok(shards) = encode_segment_parts(self.k, self.m, &parts) else {
            return (0, nodes.iter().copied().filter(|&n| n != NO_NODE).collect());
        };
        use futures::StreamExt;
        let start = Instant::now();
        // Every shard of a segment is the same size.
        let shard_len = shards.first().map_or(0, |s| s.len()) as u64;
        let mut puts: futures::stream::FuturesUnordered<_> = shards
            .into_iter()
            .enumerate()
            .filter(|(i, _)| nodes[*i] != NO_NODE)
            .map(|(i, sh)| {
                let c = seg_chunk(self.ino, epoch, seg, i);
                let (node, data) = (nodes[i], self.data.clone());
                async move { (i, node, data.put_shard(node, &c, sh).await) }
            })
            .collect();
        let mut waiting: Vec<u32> = nodes.iter().copied().filter(|&n| n != NO_NODE).collect();
        let (mut landed, mut failed) = (Vec::new(), Vec::new());
        // Once the quorum is in, the rest get a grace period (see
        // `straggler_grace`), not the full put timeout.
        let mut deadline: Option<tokio::time::Instant> = None;
        loop {
            let next = match deadline {
                None => puts.next().await,
                Some(d) => match tokio::time::timeout_at(d, puts.next()).await {
                    Ok(n) => n,
                    Err(_) => break,
                },
            };
            let Some((i, node, ok)) = next else { break };
            if let Some(w) = waiting.iter().position(|&n| n == node) {
                waiting.swap_remove(w);
            }
            if ok {
                landed.push((i, node));
                if landed.len() == self.write_quorum() {
                    deadline = Some(tokio::time::Instant::now() + straggler_grace(start.elapsed()));
                }
            } else {
                failed.push(node);
            }
        }
        let acked = landed.len();
        let c = &self.counters;
        c.shard_bytes.fetch_add(acked as u64 * shard_len, Relaxed);
        c.shards.fetch_add(acked as u64, Relaxed);
        c.segments.fetch_add(1, Relaxed);
        if kind == KIND_MAP {
            c.ckpt_shard_bytes.fetch_add(acked as u64 * shard_len, Relaxed);
        }
        if !puts.is_empty() {
            // Only reached at or above the quorum (below it every put was
            // waited for). The segment is acknowledged now; the stragglers
            // keep running. One that lands leaves the segment whole. One
            // that fails, or is still out after `STRAGGLER_SUSPECT`, gets
            // its node avoided and the epoch closed, as for any failed
            // shard (so a silent node stops getting new segments, and the
            // shards queued for it stay bounded); if it lands after all, the
            // node is usable again.
            tracing::debug!(ino = self.ino, epoch, seg, stragglers = ?waiting, acked, "segment at quorum; not waiting for the stragglers");
            let pending = std::mem::take(&mut puts);
            let sh = self.clone();
            let suspect_at = tokio::time::Instant::from_std(start) + STRAGGLER_SUSPECT;
            tokio::spawn(async move {
                let mut pending = pending;
                let mut suspected = false;
                loop {
                    let next = if suspected {
                        pending.next().await
                    } else {
                        match tokio::time::timeout_at(suspect_at, pending.next()).await {
                            Ok(n) => n,
                            Err(_) => {
                                suspected = true;
                                tracing::warn!(ino = sh.ino, epoch, seg, stragglers = ?waiting, "shard puts still out; avoiding the nodes, closing the epoch");
                                sh.avoid_nodes(&waiting);
                                sh.request_close(epoch);
                                continue;
                            }
                        }
                    };
                    let Some((_, node, ok)) = next else { break };
                    if ok {
                        let c = &sh.counters;
                        c.shard_bytes.fetch_add(shard_len, Relaxed);
                        c.shards.fetch_add(1, Relaxed);
                        if kind == KIND_MAP {
                            c.ckpt_shard_bytes.fetch_add(shard_len, Relaxed);
                        }
                        if suspected {
                            sh.st.lock().unwrap().avoid.remove(&node);
                        }
                    } else {
                        tracing::warn!(ino = sh.ino, epoch, seg, node, "straggling shard put failed; closing the epoch, repair fills it in");
                        sh.avoid_nodes(&[node]);
                        sh.request_close(epoch);
                    }
                }
            });
        } else if acked > 0 && acked < self.write_quorum() {
            // Below the quorum: never acknowledged here (it's written again
            // in a new epoch, or the write fails), so its chunk ids are never
            // used again. Remove the shards that did land, before reporting
            // the failure: replay must see "no such chunk" there to know the
            // log ends before this segment. Left in place with their other
            // holders unreachable, it would look possibly acknowledged and
            // block readers (replay_forward). Every put has finished here, so
            // none lands after this.
            futures::future::join_all(landed.iter().map(|&(i, node)| {
                let c = seg_chunk(self.ino, epoch, seg, i);
                async move { self.data.delete_shard(node, &c).await }
            }))
            .await;
        }
        (acked, failed)
    }

    /// While the current epoch is degraded (a position without a node),
    /// probe the nodes avoided after a failed write, at most once per
    /// `RETRY_AFTER` and only ones avoided at least that long: one that
    /// takes a write again leaves `avoid` at once instead of after `AVOID`,
    /// so `needs_epoch` moves the log back to a full node set at the next
    /// segment. Degraded epochs are what repair must fix later, and what a
    /// second failure turns into loss (chaos 1d); a restarted node used to
    /// sit out 15 s more of them. The probe writes and deletes a chunk of
    /// epoch 0 (epochs start at 1), so a node that still reads but can't
    /// write (a failing drive) stays out.
    async fn readmit_avoided(&self) {
        let probe: Vec<u32> = {
            let mut st = self.st.lock().unwrap();
            let degraded = st.writer.as_ref().is_some_and(|w| w.nodes.contains(&NO_NODE));
            if !degraded || st.avoid.is_empty() || st.readmit_at.is_some_and(|t| t.elapsed() < RETRY_AFTER) {
                return;
            }
            st.readmit_at = Some(Instant::now());
            st.avoid.iter().filter(|(_, t)| t.elapsed() >= RETRY_AFTER && t.elapsed() < AVOID).map(|(&n, _)| n).collect()
        };
        if probe.is_empty() {
            return;
        }
        let c = ChunkId { stripe: StripeId { inode: self.ino, stripe: SEG_STRIPE }, version: 0, index: 0 };
        let back: Vec<u32> = futures::future::join_all(probe.into_iter().map(|n| async move {
            let ok = self.data.put_shard(n, &c, vec![0u8; BLOCK]).await;
            if ok {
                self.data.delete_shard(n, &c).await;
            }
            ok.then_some(n)
        }))
        .await
        .into_iter()
        .flatten()
        .collect();
        if back.is_empty() {
            return;
        }
        tracing::info!(ino = self.ino, nodes = ?back, "nodes take writes again: leaving the degraded epoch at the next segment");
        let mut st = self.st.lock().unwrap();
        for n in back {
            st.avoid.remove(&n);
        }
    }

    /// Leave `epoch` if it's still the one being written (a shard of one of
    /// its segments failed after the segment was acknowledged).
    fn request_close(&self, epoch: u64) {
        let mut st = self.st.lock().unwrap();
        if st.writer.as_ref().is_some_and(|w| w.epoch == epoch) {
            st.close_requested = true;
        }
    }

    fn avoid_nodes(&self, failed: &[u32]) {
        let mut st = self.st.lock().unwrap();
        let now = Instant::now();
        for n in failed {
            st.avoid.insert(*n, now);
        }
    }

    /// Write one segment directly (map checkpoints, with the log writer
    /// idle). Succeeds once `write_quorum` shards are durable; a shard
    /// failure also closes the epoch so the next segment goes to healthy
    /// nodes. Below the quorum it retries in a new epoch, with a backoff.
    async fn write_segment(self: &Arc<Self>, kind: u8, entries: &[Entry], payload: &[u8], map_bytes: u64) -> Result<(u64, u64), ClientError> {
        let deadline = Instant::now() + self.patience();
        let mut attempt = 0;
        loop {
            if attempt > 0 {
                tokio::time::sleep(backoff(attempt)).await;
            }
            attempt += 1;
            self.readmit_avoided().await; // the log writer is idle here
            let (epoch, seg, nodes) = match self.next_position().await {
                Ok(p) => p,
                Err(e @ ClientError::WriteQuorum { .. }) if Instant::now() < deadline => {
                    tracing::warn!(ino = self.ino, error = %e, "too few nodes for a segment; waiting");
                    continue;
                }
                Err(e) => return Err(e),
            };
            let (acked, failed) = self.put_segment(&nodes, epoch, seg, kind, entries, None, &[payload], map_bytes).await;
            self.avoid_nodes(&failed);
            if acked >= self.write_quorum() {
                self.st.lock().unwrap().durable_tail = Some((epoch, seg));
                if !failed.is_empty() {
                    tracing::warn!(ino = self.ino, epoch, seg, ?failed, acked, "segment written degraded; closing the epoch");
                    self.close_epoch(None);
                }
                return Ok((epoch, seg));
            }
            tracing::warn!(ino = self.ino, epoch, seg, ?failed, acked, "segment write failed; retrying in a new epoch");
            self.close_epoch(Some(seg - 1));
            if Instant::now() >= deadline {
                return Err(ClientError::WriteQuorum { stripe: SEG_STRIPE | epoch, acked, needed: self.write_quorum() });
            }
        }
    }

    /// Move durable cuts into the map, in log order, as far as they go.
    fn apply_done(&self, done: &mut BTreeMap<u64, Landed>) {
        let mut st = self.st.lock().unwrap();
        let mut moved = false;
        while let Some(l) = done.remove(&st.applied) {
            let c = st.cuts.pop_front().expect("a cut for every applied seq");
            debug_assert_eq!(c.seq, st.applied);
            let (epoch, seg) = (l.epoch, l.seg);
            let summary = Summary {
                kind: KIND_DATA,
                epoch,
                seg,
                slots: 0,
                sum_blocks: l.sum_blocks,
                map_bytes: 0,
                entries: l.entries,
                tags: l.tags,
            };
            apply_summary(&mut st.map, &summary);
            // Reads verify against these tags: what the writer just wrote
            // needs no summary read (sequential reads would pay one per
            // segment). Untagged segments are cached as such too.
            let tagged = summary.tags.is_some().then(|| Arc::new(summary));
            self.tags.lock().unwrap().insert((epoch, seg), tagged);
            for (h, lba, at) in l.hashes {
                let (e, s) = at.unwrap_or((epoch, seg));
                st.dedup.insert(h, Seen { lba, epoch: e, seg: s });
            }
            st.durable_tail = Some((epoch, seg));
            st.applied += 1;
            st.segs_since_ckpt += 1;
            moved = true;
        }
        drop(st);
        if moved {
            self.progress.notify_waiters();
        }
    }

    /// The log writer panicked: segments it had in flight may or may not
    /// have landed, and the positions it reserved will never be filled. Seal
    /// the epoch at the last durable segment (replay never looks past it),
    /// and fail until the next flush starts a new log writer, which writes
    /// everything not yet applied again in a new epoch.
    fn writer_died(&self) {
        let mut st = self.st.lock().unwrap();
        if let Some(w) = st.writer.take() {
            let last = st.durable_tail.filter(|t| t.0 == w.epoch).map_or(0, |t| t.1);
            st.to_seal = Some((w.epoch, last));
        }
        st.close_requested = false;
        st.error = Some(LogError::Other(format!("volume {}: segment log writer failed", self.ino)));
        self.writer_dead.store(true, std::sync::atomic::Ordering::SeqCst);
        drop(st);
        tracing::error!(ino = self.ino, "segment log writer panicked; epoch sealed, writes retried on the next flush");
        self.progress.notify_waiters();
    }

    fn fail(&self, e: LogError) {
        self.st.lock().unwrap().error = Some(e);
        self.progress.notify_waiters();
    }
}

/// The log writer: writes cut segments in order, up to `WINDOW` at once
/// (each segment on its own task, so encoding runs in parallel too), and
/// applies them to the map in order. See `SegVolume`.
async fn log_writer(sh: Arc<Shared>) {
    type Done = (u64, u64, u64, usize, Vec<u32>, Landed); // seq, epoch, seg, acked, failed, what was written
    let mut inflight: tokio::task::JoinSet<Done> = tokio::task::JoinSet::new();
    // Durable but waiting for an earlier cut: seq -> what landed where.
    let mut done: BTreeMap<u64, Landed> = BTreeMap::new();
    let mut next_issue: Option<u64> = None;
    let mut attempts: HashMap<u64, (usize, Instant)> = HashMap::new();
    // Since when no epoch could be opened (too few usable nodes).
    let mut stalled: Option<(usize, Instant)> = None;
    let quorum = sh.write_quorum();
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
            // Before the check below, never between it and next_position:
            // readmitting a node can make the next segment need an epoch.
            sh.readmit_avoided().await;
            // An epoch is sealed at its last durable segment: let the ones
            // in flight land before leaving it.
            if !inflight.is_empty() && sh.needs_epoch() {
                break;
            }
            match sh.next_position().await {
                Ok((epoch, seg, nodes)) => {
                    stalled = None;
                    let sh = sh.clone();
                    next_issue = Some(cut.seq + 1);
                    inflight.spawn(async move {
                        let (red, tagged) = {
                            let st = sh.st.lock().unwrap();
                            (st.reduce, st.tagged)
                        };
                        let built = if !build_offloaded(cut.blocks.len() * BLOCK, !red.is_off()) {
                            sh.build(&cut, epoch, seg, red, tagged)
                        } else {
                            // Compression and hashing are CPU work: off the async workers.
                            let (sh, cut) = (sh.clone(), cut.clone());
                            match tokio::task::spawn_blocking(move || sh.build(&cut, epoch, seg, red, tagged)).await {
                                Ok(b) => b,
                                Err(e) => std::panic::resume_unwind(e.into_panic()),
                            }
                        };
                        let mut parts: Vec<&[u8]> = built.plain.iter().map(|&i| cut.blocks[i].bytes()).collect();
                        if !built.packed.is_empty() {
                            parts.push(&built.packed);
                        }
                        let (acked, failed) =
                            sh.put_segment(&nodes, epoch, seg, KIND_DATA, &built.entries, built.tags.clone(), &parts, 0).await;
                        let landed = Landed { epoch, seg, sum_blocks: built.sum_blocks, entries: built.entries, tags: built.tags, hashes: built.hashes };
                        (cut.seq, epoch, seg, acked, failed, landed)
                    });
                }
                Err(e) => {
                    next_issue = Some(cut.seq); // retry from here
                    let (n, since) = stalled.get_or_insert((0, Instant::now()));
                    *n += 1;
                    if matches!(e, ClientError::WriteQuorum { .. }) && since.elapsed() < sh.patience() {
                        // Ride out nodes restarting: wait and try again.
                        tracing::warn!(ino = sh.ino, error = %e, "segment log: too few nodes for an epoch; waiting");
                        let wait = backoff(*n);
                        if inflight.is_empty() {
                            tokio::time::sleep(wait).await;
                            continue;
                        }
                        break;
                    }
                    tracing::warn!(ino = sh.ino, error = %e, "segment log: cannot open an epoch");
                    stalled = None;
                    sh.fail(e.into());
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
        let (seq, epoch, seg, acked, failed, landed) = match inflight.join_next().await {
            Some(Ok(r)) => r,
            Some(Err(e)) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            _ => panic!("segment write task cancelled"),
        };
        sh.avoid_nodes(&failed);
        if acked >= quorum {
            if !failed.is_empty() {
                // Written, but short of shards: later segments go to a new
                // epoch on healthy nodes; repair fills this one in.
                tracing::warn!(ino = sh.ino, epoch, seg, ?failed, acked, "segment written degraded; closing the epoch");
                sh.st.lock().unwrap().close_requested = true;
            }
            done.insert(seq, landed);
            sh.apply_done(&mut done);
            continue;
        }
        // Not durable enough: let the rest finish, keep what precedes the
        // first failure, close the epoch just before it, and write that
        // segment and everything after it again in a new epoch.
        let (mut first_fail, mut fail_seg, mut nodes_failed) = (seq, seg, failed);
        while let Some(j) = inflight.join_next().await {
            let (s, e, g, a, f, l) = match j {
                Ok(r) => r,
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(_) => panic!("segment write task cancelled"),
            };
            debug_assert_eq!(e, epoch, "segments in flight share one epoch");
            sh.avoid_nodes(&f);
            if a >= quorum {
                done.insert(s, l);
            } else if s < first_fail {
                (first_fail, fail_seg) = (s, g);
            }
            nodes_failed.extend(f);
        }
        done.retain(|&s, _| s < first_fail);
        sh.apply_done(&mut done);
        tracing::warn!(ino = sh.ino, epoch, seg = fail_seg, failed = ?nodes_failed, "segment write failed; rewriting from it in a new epoch");
        sh.close_epoch(Some(fail_seg - 1));
        next_issue = Some(first_fail);
        let (a, since) = attempts.entry(first_fail).or_insert((0, Instant::now()));
        *a += 1;
        if since.elapsed() >= sh.patience() {
            attempts.remove(&first_fail);
            sh.fail(LogError::Quorum { stripe: SEG_STRIPE | epoch, acked, needed: quorum });
        } else {
            tokio::time::sleep(backoff(*a)).await;
        }
    }
}

/// Blocks each epoch physically holds for `map`: distinct slots (dedup lets
/// several LBAs share one) plus the bytes of distinct compressed units,
/// rounded up to blocks (one live block keeps its whole unit).
fn live_blocks(map: &ExtentMap) -> HashMap<u64, u64> {
    let mut slots: HashMap<(u64, u64), Vec<(u64, u64)>> = HashMap::new();
    let mut units: HashSet<(u64, u64, u32)> = HashSet::new();
    let mut unit_bytes: HashMap<u64, u64> = HashMap::new();
    for (_, len, t) in map.iter() {
        match t {
            Target::At { epoch, seg, slot } => slots.entry((epoch, seg)).or_default().push((slot as u64, slot as u64 + len)),
            Target::Packed { epoch, seg, pos, clen, .. } => {
                if units.insert((epoch, seg, pos)) {
                    *unit_bytes.entry(epoch).or_default() += clen as u64;
                }
            }
            Target::Hole => {}
        }
    }
    let mut live: HashMap<u64, u64> = HashMap::new();
    for ((epoch, _), mut iv) in slots {
        iv.sort_unstable();
        let (mut total, mut end) = (0u64, 0u64);
        for (a, b) in iv {
            let a = a.max(end);
            if b > a {
                total += b - a;
                end = b;
            }
        }
        *live.entry(epoch).or_default() += total;
    }
    for (epoch, bytes) in unit_bytes {
        *live.entry(epoch).or_default() += bytes.div_ceil(BLOCK as u64);
    }
    live
}

/// Data reduction of a volume's current contents (`SegVolume::reduce_stats`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReduceStats {
    /// Blocks the map points at data (not holes, not unmapped).
    pub logical_blocks: u64,
    /// Blocks those take in segments (shared and compressed counted once).
    pub stored_blocks: u64,
}

impl ReduceStats {
    /// logical / stored (1.0 when nothing is stored).
    pub fn ratio(&self) -> f64 {
        if self.stored_blocks == 0 {
            1.0
        } else {
            self.logical_blocks as f64 / self.stored_blocks as f64
        }
    }
}

/// Copy blocks `idx..idx + len` of a decompressed unit (`t` is Packed).
/// Byte range `[pos, pos + clen)` of a packed target in its segment.
fn packed_bytes(t: Target) -> (usize, usize) {
    match t {
        Target::Packed { pos, clen, .. } => (pos as usize, pos as usize + clen as usize),
        _ => unreachable!("not a packed target"),
    }
}

/// Group runs (in LBA order) for reading: consecutive compressed units of
/// the same segment whose bytes are adjacent (or the same unit) go into one
/// group, up to `MAX_GROUP_SLOTS` slots; everything else is a group of one.
#[allow(clippy::type_complexity)]
/// A few futures (one per shard of a read) polled together from one
/// allocation, each output returned as it completes. `FuturesUnordered`
/// allocates a task per future, freed later by whichever worker drops it;
/// on a read path doing ~10 shard reads per 512 KiB that was measurable
/// (contended allocator locks). Every pending future is polled on each wake,
/// which is cheap for k-sized sets.
struct Batch<F: std::future::Future> {
    futs: std::pin::Pin<Box<[futures::future::MaybeDone<F>]>>,
    left: usize,
}

impl<F: std::future::Future> Batch<F> {
    fn new(futs: impl IntoIterator<Item = F>) -> Self {
        let futs: Box<[_]> = futs.into_iter().map(futures::future::maybe_done).collect();
        let left = futs.len();
        Batch { futs: futs.into(), left }
    }

    /// The next output to complete, None once all are taken.
    async fn next(&mut self) -> Option<F::Output> {
        use futures::future::MaybeDone;
        use std::future::Future;
        std::future::poll_fn(|cx| {
            if self.left == 0 {
                return std::task::Poll::Ready(None);
            }
            for i in 0..self.futs.len() {
                // SAFETY: the slice is pinned in its box and never moved;
                // this projects to one element without moving it.
                let mut f = unsafe { self.futs.as_mut().map_unchecked_mut(|s| &mut s[i]) };
                // Outputs are taken as soon as they are ready, so an element
                // is either still running or already taken (`Gone`).
                if matches!(&*f, MaybeDone::Future(_)) && f.as_mut().poll(cx).is_ready() {
                    self.left -= 1;
                    return std::task::Poll::Ready(f.take_output());
                }
            }
            std::task::Poll::Pending
        })
        .await
    }
}

/// One node's shard-read latency (`Shared::node_lat`): this window's sum
/// and count, the last window's mean, and its standing against its peers.
#[derive(Default)]
struct NodeLat {
    sum: std::sync::atomic::AtomicU64,
    n: std::sync::atomic::AtomicU64,
    mean: std::sync::atomic::AtomicU64,
    /// Windows in a row this node was `SLOW_NODE_FACTOR` behind its peers.
    slow_streak: std::sync::atomic::AtomicU8,
    /// At most 1.5x the peers' median in the last window (false while
    /// unknown): a late read there is queueing, not worth a hedge.
    not_above: std::sync::atomic::AtomicBool,
}

fn group_packed<B>(parts: Vec<(B, Target, u64, Vec<u32>)>) -> Vec<(Vec<(B, Target, u64)>, Vec<u32>)> {
    let mut out: Vec<(Vec<(B, Target, u64)>, Vec<u32>)> = Vec::new();
    // Byte span of the open group (only when it is packed).
    let mut span: Option<(usize, usize)> = None;
    for (dst, t, len, nodes) in parts {
        if let (Some((lo, hi)), Target::Packed { .. }) = (span, t) {
            let (g, gnodes) = out.last_mut().unwrap();
            let (a, b) = packed_bytes(t);
            let (nlo, nhi) = (lo.min(a), hi.max(b));
            if g[0].1.segment() == t.segment()
                && *gnodes == nodes
                && a <= hi + BLOCK
                && b + BLOCK >= lo
                && nhi.div_ceil(BLOCK) - nlo / BLOCK <= MAX_GROUP_SLOTS
            {
                g.push((dst, t, len));
                span = Some((nlo, nhi));
                continue;
            }
        }
        span = matches!(t, Target::Packed { .. }).then(|| packed_bytes(t));
        out.push((vec![(dst, t, len)], nodes));
    }
    out
}

fn copy_unit_blocks(t: Target, len: u64, unit: &[u8], out: &mut [u8]) -> Option<()> {
    let Target::Packed { idx, .. } = t else { return None };
    let a = idx as usize * BLOCK;
    let b = a + len as usize * BLOCK;
    if b > unit.len() || out.len() != b - a {
        return None;
    }
    out.copy_from_slice(&unit[a..b]);
    Some(())
}

/// What `SegVolume::verify` found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerifyReport {
    /// Blocks checked against their integrity tag.
    pub checked: u64,
    /// Blocks in segments without tags (written before `LEVEL_BLOCK_CRC`).
    pub untagged: u64,
    /// Blocks whose data didn't match its tag: (lba, where it lives).
    pub bad: Vec<(u64, Target)>,
    /// Of those, rewritten from a reconstruction that matched (repair).
    pub repaired: u64,
    /// Segments whose summary only decoded without one of its shards (that
    /// shard is damaged): (epoch, segment).
    pub bad_summaries: Vec<(u64, u64)>,
}

/// Apply a data segment's summary to a map: data runs take consecutive
/// slots after the summary; packed units take consecutive bytes of the
/// packed area after the plain slots; hole runs map to zeros; references
/// map to where they point.
fn apply_summary(map: &mut ExtentMap, s: &Summary) {
    let mut slot = s.sum_blocks;
    let mut pos = (s.sum_blocks + s.plain_slots()) as usize * BLOCK;
    for e in &s.entries {
        let n = e.count as u64;
        match e.kind {
            Kind::Hole => map.insert(e.lba, n, Target::Hole),
            Kind::Data => {
                map.insert(e.lba, n, Target::At { epoch: s.epoch, seg: s.seg, slot });
                slot += e.count;
            }
            Kind::Packed { alg, clen } => {
                let t = Target::Packed { epoch: s.epoch, seg: s.seg, pos: pos as u32, clen, alg, ulen: e.count as u8, idx: 0 };
                map.insert(e.lba, n, t);
                pos += clen as usize;
            }
            Kind::Ref(t) => map.insert(e.lba, n, t),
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
    fn stripe_usage_follows_the_fullest_node() {
        // Balanced: same as the sum.
        assert_eq!(stripe_usage(&[(50, 100), (50, 100)]), (100, 200));
        // One node full: nothing is free for a stripe, whatever the rest has.
        assert_eq!(stripe_usage(&[(100, 100), (10, 100), (10, 100)]), (300, 300));
        // Mixed sizes: by fraction (the 10% free node), not by bytes.
        assert_eq!(stripe_usage(&[(90, 100), (100, 1000)]), (990, 1100));
        assert_eq!(stripe_usage(&[]), (0, 0));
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
    fn summary_v2_packed_refs_tags_roundtrip() {
        let pk = Target::Packed { epoch: 2, seg: 5, pos: 9000, clen: 3000, alg: 1, ulen: 8, idx: 3 };
        let mut s = Summary {
            kind: KIND_DATA,
            epoch: 3,
            seg: 9,
            slots: 0,
            sum_blocks: 0,
            map_bytes: 0,
            entries: vec![
                Entry::hole(0, 4),
                Entry::data(10, 2),
                Entry { lba: 16, count: 8, kind: Kind::Packed { alg: reduce::ALG_ZSTD, clen: 5000 } },
                Entry { lba: 30, count: 3, kind: Kind::Ref(at(1, 1, 7)) },
                Entry { lba: 40, count: 2, kind: Kind::Ref(pk) },
                Entry { lba: 50, count: 1, kind: Kind::Packed { alg: reduce::ALG_LZ4, clen: 100 } },
            ],
            tags: Some((0..11).collect()),
        };
        s.sum_blocks = summary_blocks(words(&s.entries), 11) as u32;
        s.slots = s.sum_blocks + 2 + 2;
        let b = encode_summary(42, &s);
        assert_eq!(b[4], 2);
        assert_eq!(summary_len(&b), Some(s.sum_blocks as usize));
        assert_eq!(decode_summary(42, 3, 9, &b), Some(s.clone()));
        // Tag order: plain slots, then units' blocks in entry order.
        assert_eq!(s.tag_index(at(3, 9, s.sum_blocks + 1)), Some(1));
        let p0 = (s.sum_blocks as usize + 2) * BLOCK;
        let unit = |pos: usize, idx| Target::Packed { epoch: 3, seg: 9, pos: pos as u32, clen: 5000, alg: 2, ulen: 8, idx };
        assert_eq!(s.tag_index(unit(p0, 5)), Some(7));
        assert_eq!(s.tag_index(unit(p0 + 5000, 0)), Some(10));
        assert_eq!(s.tag_index(at(3, 8, 1)), None, "another segment");
        // The map sees units, refs and plain slots where they are.
        let mut m = ExtentMap::default();
        apply_summary(&mut m, &s);
        assert_eq!(m.get(11), Some(at(3, 9, s.sum_blocks + 1)));
        assert_eq!(m.get(19), Some(unit(p0, 3)));
        assert_eq!(m.get(32), Some(at(1, 1, 9)));
        assert_eq!(m.get(41), Some(pk.advance(1)));
        assert_eq!(m.get(2), Some(Target::Hole));
        // Unknown flag bits or features are refused, not guessed at.
        let mut bad = b.clone();
        bad[SUM_HDR + 12] |= 8;
        bad[60..64].fill(0);
        let c = crc32c::crc32c(&bad);
        bad[60..64].copy_from_slice(&c.to_le_bytes());
        assert_eq!(decode_summary(42, 3, 9, &bad), None);
        let mut bad = b.clone();
        bad[6] |= 2;
        bad[60..64].fill(0);
        let c = crc32c::crc32c(&bad);
        bad[60..64].copy_from_slice(&c.to_le_bytes());
        assert_eq!(decode_summary(42, 3, 9, &bad), None);
        let mut newer = b.clone();
        newer[4] = 3;
        assert_eq!(summary_len(&newer), None);
        // Without packed/ref entries and tags: still v1, byte for byte.
        let v1 = Summary { entries: vec![Entry::data(1, 1)], tags: None, sum_blocks: 1, slots: 2, ..s.clone() };
        assert_eq!(encode_summary(42, &v1)[4], 1);
    }

    #[test]
    fn checkpoint_v2_only_with_packed_targets() {
        let mut m = ExtentMap::default();
        m.insert(0, 10, at(1, 1, 1));
        m.insert(20, 5, Target::Hole);
        let v1 = m.encode();
        assert_eq!(&v1[4..8], &1u32.to_le_bytes());
        assert_eq!(ExtentMap::decode(&v1), Some(m.clone()));
        let pk = Target::Packed { epoch: 4, seg: 2, pos: 123_456, clen: 65_000, alg: 2, ulen: 16, idx: 0 };
        m.insert(32, 16, pk);
        m.insert(36, 1, at(5, 1, 3)); // splits the unit: idx advances
        let v2 = m.encode();
        assert_eq!(&v2[4..8], &2u32.to_le_bytes());
        let back = ExtentMap::decode(&v2).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.get(40), Some(pk.advance(8)));
        let mut bad = v2.clone();
        let n = bad.len();
        bad[n - 10] ^= 1;
        assert_eq!(ExtentMap::decode(&bad), None);
    }

    #[test]
    fn straggler_grace_is_twice_the_time_to_quorum_with_a_floor() {
        assert_eq!(straggler_grace(Duration::from_micros(300)), GRACE_FLOOR);
        assert_eq!(straggler_grace(Duration::from_millis(20)), Duration::from_millis(40));
    }

    #[test]
    fn small_cuts_build_inline_big_reduced_cuts_offload() {
        // A 4k synced write never pays the blocking-pool handoff.
        assert!(!build_offloaded(BLOCK, true));
        assert!(!build_offloaded(REDUCE_OFFLOAD_BYTES - BLOCK, true));
        assert!(build_offloaded(REDUCE_OFFLOAD_BYTES, true));
        assert!(build_offloaded(MAX_GROUP_SLOTS * BLOCK, true));
        if std::env::var_os("OWFS_SEG_BUILD_OFFLOAD_KB").is_none() {
            // Plain builds stay inline by default, full segments included.
            assert!(!build_offloaded(MAX_GROUP_SLOTS * BLOCK, false));
        }
    }

    #[test]
    fn group_packed_merges_adjacent_units_of_one_segment() {
        let pk = |seg: u64, pos: u32, clen: u16, idx: u8| Target::Packed { epoch: 2, seg, pos, clen, alg: 1, ulen: 8, idx };
        let n = vec![1, 2, 3, 4, 5];
        let parts = vec![
            (0, pk(1, 8192, 3000, 0), 8, n.clone()),
            (1, pk(1, 11192, 2500, 0), 4, n.clone()), // adjacent bytes
            (2, pk(1, 11192, 2500, 5), 3, n.clone()), // same unit, after a pending block
            (3, at(2, 1, 40), 4, n.clone()),          // plain slots: alone
            (4, pk(1, 13692, 1000, 0), 8, n.clone()), // packed again: new group
            (5, pk(3, 13692 + 1000, 900, 0), 8, n.clone()), // other segment
            (6, pk(3, 200_000, 900, 0), 8, n.clone()), // same segment, far away
            (7, pk(3, 200_900, 900, 0), 8, vec![9, 9, 9, 9, 9]), // other nodes
        ];
        let g = group_packed(parts);
        let ids: Vec<Vec<i32>> = g.iter().map(|(items, _)| items.iter().map(|i| i.0).collect()).collect();
        assert_eq!(ids, vec![vec![0, 1, 2], vec![3], vec![4], vec![5], vec![6], vec![7]]);
        // The span cap: 300 back-to-back 4 KiB units can't be one read.
        let parts: Vec<_> = (0..300u32).map(|i| (i, pk(1, i * 4096, 4096, 0), 1, n.clone())).collect();
        let g = group_packed(parts);
        assert!(g.len() >= 2 && g.iter().all(|(items, _)| items.len() <= MAX_GROUP_SLOTS));
        assert_eq!(g.iter().map(|(items, _)| items.len()).sum::<usize>(), 300);
    }

    #[test]
    fn live_blocks_counts_shared_slots_and_units_once() {
        let mut m = ExtentMap::default();
        m.insert(0, 10, at(1, 1, 1));
        m.insert(100, 5, at(1, 1, 3)); // dedup: shares slots 3..8
        let pk = Target::Packed { epoch: 2, seg: 1, pos: 4096, clen: 5000, alg: 1, ulen: 8, idx: 0 };
        m.insert(200, 8, pk);
        m.insert(203, 1, Target::Hole); // splits the unit: still one unit
        let live = live_blocks(&m);
        assert_eq!(live[&1], 10);
        assert_eq!(live[&2], 2);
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
            entries: vec![Entry::data(7, 3), Entry::hole(100, 1 << 20)],
            tags: None,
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
