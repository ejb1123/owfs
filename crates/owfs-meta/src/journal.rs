//! Append-only metadata journal on a raw block device (via `IoEngine`). It
//! doubles as the Raft log: record seq == Raft log index.
//!
//! ```text
//! block 0         superblock: magic "OWJRNL04" | journal id u64 | version u32 | 0u32 |
//!                 features (compat, ro_compat, incompat: u64 each) | created_by [32] | ... | crc
//! block 1, 2      hard state slots (A/B): Raft term, vote, commit hint, active region
//! block 3..mid    region 0 \  records, each padded to whole blocks:
//! mid..end        region 1 /  [magic "OWJR" | len u32 | seq u64 | journal id u64 | payload crc u32 |
//!                              prev chain u32 | epoch u64 | kind u8 | reserved | header crc u32] payload...
//! ```
//!
//! **Compaction.** One region is active. A region starts with an optional
//! snapshot record (the whole state machine at index S) followed by entries
//! S+1, S+2, ... `compact` writes a fresh snapshot plus the entries it
//! doesn't cover into the *other* region, then flips the active region in
//! the hard state: a single atomic slot write. A crash before the flip
//! leaves the old region intact.
//!
//! **Chaining.** Each record stores the chain value of its predecessor
//! (chain = crc(prev chain, payload crc, epoch, seq)), seeded per region use
//! with the region generation, and the epoch goes up on every truncation.
//! Stale records (from a truncated suffix, or from the region's previous
//! use) can therefore never be replayed as successors.
//!
//! Replay stops at the first record that doesn't check out (torn write at
//! crash time, wrong seq/chain/journal id). `truncate` drops a suffix (a
//! Raft follower discarding conflicting entries).
//!
//! Hard state is written alternately to two slots with a counter, so a torn
//! write leaves the previous value intact. `sync` is the durability barrier
//! for appends (shared by concurrent callers through group commit).

use owfs_blockio::blockdev::{round_up, AlignedBuf, BLOCK};
use owfs_blockio::ioq::IoEngine;
use owfs_core::format::{self as ondisk, Access, Features, Support};
use std::io;
use thiserror::Error;

const SB_MAGIC: &[u8; 8] = b"OWJRNL04";
/// Major on-disk version. Journals written before the version field existed
/// read 0 there and are version 4 (the magic's number).
const VERSION: u32 = 4;
/// What this binary can open. The metadata service must write its journal,
/// so unknown `ro_compat` features refuse too (see `open`).
pub const SUPPORT: Support = Support { what: "metadata journal", oldest: 4, current: VERSION, known: Features::NONE };
const FORMAT_FEATURES: Features = Features::NONE;
const REC_MAGIC: &[u8; 4] = b"OWJR";
const HS_MAGIC: &[u8; 4] = b"OWHS";
const HDR: usize = 48;
/// Start of region 0 (after superblock + two hard state slots).
const RECORDS: u64 = 3 * BLOCK as u64;
const KIND_ENTRY: u8 = 0;
const KIND_SNAPSHOT: u8 = 1;

#[derive(Debug, Error)]
pub enum JournalError {
    #[error("journal device full")]
    Full,
    #[error("bad journal device: {0}")]
    BadDevice(&'static str),
    #[error("{0}")]
    Format(String),
    #[error("replay failed at record {seq}: {msg}")]
    Replay { seq: u64, msg: String },
    #[error("io: {0}")]
    Io(#[from] io::Error),
}

/// Raft state that must survive restarts, stored outside the log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HardState {
    pub term: u64,
    pub voted_for: Option<u32>,
    /// Highest index known committed (a lower bound; may lag).
    pub commit: u64,
}

/// A replayed record.
pub enum Record<'a> {
    /// State machine snapshot covering everything up to this seq.
    Snapshot(&'a [u8]),
    Entry(&'a [u8]),
}

struct Tail {
    region: u8,
    gen: u64,
    off: u64,
    next_seq: u64,
    /// Seq of the first *entry* in the region (snapshot seq + 1, or 1).
    base: u64,
    /// Device offset and chain value of each entry; [i] = seq base+i.
    offsets: Vec<u64>,
    chains: Vec<u32>,
    /// Chain value after the snapshot record (or the region seed).
    chain0: u32,
    epoch: u64,
}

/// On-disk format of an opened journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatInfo {
    pub version: u32,
    pub features: Features,
    /// owfs release that formatted it ("" before this was recorded).
    pub created_by: String,
}

pub struct Journal {
    io: IoEngine,
    id: u64,
    info: FormatInfo,
    tail: tokio::sync::Mutex<Tail>,
    hard: tokio::sync::Mutex<(HardState, u64)>, // value, slot counter
}

fn crc(b: &[u8]) -> u32 {
    crc32c::crc32c(b)
}
fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}
fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

fn chain(prev: u32, payload_crc: u32, epoch: u64, seq: u64) -> u32 {
    let mut b = [0u8; 24];
    b[0..4].copy_from_slice(&prev.to_le_bytes());
    b[4..8].copy_from_slice(&payload_crc.to_le_bytes());
    b[8..16].copy_from_slice(&epoch.to_le_bytes());
    b[16..24].copy_from_slice(&seq.to_le_bytes());
    crc(&b)
}

fn seed(id: u64, gen: u64) -> u32 {
    crc(&[id.to_le_bytes(), gen.to_le_bytes()].concat())
}

/// Hard state slot: magic | counter | term | vote | commit | region | gen | crc.
fn decode_hs(b: &[u8]) -> Option<(HardState, u8, u64, u64)> {
    if &b[0..4] != HS_MAGIC || crc(&b[..60]) != u32_at(b, 60) {
        return None;
    }
    let vote = u32_at(b, 20);
    let hs = HardState { term: u64_at(b, 12), voted_for: (vote != u32::MAX).then_some(vote), commit: u64_at(b, 24) };
    Some((hs, b[32], u64_at(b, 40), u64_at(b, 4)))
}

fn encode_record(id: u64, seq: u64, prev: u32, epoch: u64, kind: u8, payload: &[u8]) -> (AlignedBuf, u32) {
    let total = round_up(HDR + payload.len(), BLOCK);
    let pcrc = crc(payload);
    let mut buf = AlignedBuf::zeroed(total);
    buf[0..4].copy_from_slice(REC_MAGIC);
    buf[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    buf[8..16].copy_from_slice(&seq.to_le_bytes());
    buf[16..24].copy_from_slice(&id.to_le_bytes());
    buf[24..28].copy_from_slice(&pcrc.to_le_bytes());
    buf[28..32].copy_from_slice(&prev.to_le_bytes());
    buf[32..40].copy_from_slice(&epoch.to_le_bytes());
    buf[40] = kind;
    let hc = crc(&buf[..HDR - 4]);
    buf[HDR - 4..HDR].copy_from_slice(&hc.to_le_bytes());
    buf[HDR..HDR + payload.len()].copy_from_slice(payload);
    (buf, chain(prev, pcrc, epoch, seq))
}

impl Journal {
    fn region(&self, r: u8) -> (u64, u64) {
        let half = (self.io.len() - RECORDS) / 2 / BLOCK as u64 * BLOCK as u64;
        let start = RECORDS + r as u64 * half;
        (start, start + half)
    }

    /// Write an empty journal. Destroys whatever was on the device.
    pub async fn format(io: IoEngine) -> Result<Self, JournalError> {
        if io.len() < RECORDS + 2 * BLOCK as u64 {
            return Err(JournalError::BadDevice("device too small"));
        }
        // Unique per format, so records from a previous format never replay.
        let id = {
            let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
            crc(&t.as_nanos().to_le_bytes()) as u64 ^ ((std::process::id() as u64) << 32) ^ t.as_nanos() as u64
        };
        io.write(BLOCK as u64, AlignedBuf::zeroed(2 * BLOCK)).await?; // clear hard state
        let mut sb = AlignedBuf::zeroed(BLOCK);
        sb[0..8].copy_from_slice(SB_MAGIC);
        sb[8..16].copy_from_slice(&id.to_le_bytes());
        sb[16..20].copy_from_slice(&VERSION.to_le_bytes());
        FORMAT_FEATURES.encode(&mut sb[24..48]);
        ondisk::put_str(&mut sb[48..80], ondisk::BUILD);
        let c = crc(&sb[..BLOCK - 4]);
        sb[BLOCK - 4..].copy_from_slice(&c.to_le_bytes());
        io.flush().await?;
        io.write(0, sb).await?;
        io.flush().await?;
        Self::open(io, |_, _| Ok(())).await
    }

    /// Open the journal, feeding each record to `apply` in order: at most
    /// one snapshot first, then entries.
    pub async fn open(
        io: IoEngine,
        mut apply: impl FnMut(u64, Record<'_>) -> Result<(), String>,
    ) -> Result<Self, JournalError> {
        let sb = io.read(0, BLOCK).await?;
        if &sb[0..8] != SB_MAGIC {
            return Err(JournalError::BadDevice("no journal superblock (format first)"));
        }
        if crc(&sb[..BLOCK - 4]) != u32_at(&sb, BLOCK - 4) {
            return Err(JournalError::BadDevice("superblock checksum mismatch"));
        }
        let id = u64_at(&sb, 8);
        let info = FormatInfo {
            version: match u32_at(&sb, 16) {
                0 => 4,
                v => v,
            },
            features: Features::decode(&sb[24..48]),
            created_by: ondisk::get_str(&sb[48..80]),
        };
        match SUPPORT.check(info.version, info.features).map_err(|e| JournalError::Format(e.to_string()))? {
            Access::ReadWrite => {}
            Access::ReadOnly { unknown_ro_compat } => {
                return Err(JournalError::Format(format!(
                    "metadata journal uses features this owfs can't write (ro_compat {unknown_ro_compat:#x}); upgrade owfs"
                )))
            }
        }

        let slots = io.read(BLOCK as u64, 2 * BLOCK).await?;
        let (hard, region, gen, counter) = [decode_hs(&slots[..BLOCK]), decode_hs(&slots[BLOCK..])]
            .into_iter()
            .flatten()
            .max_by_key(|h| h.3)
            .unwrap_or((HardState::default(), 0, 0, 0));

        let mut j = Self {
            io,
            id,
            info,
            tail: tokio::sync::Mutex::new(Tail {
                region,
                gen,
                off: 0,
                next_seq: 1,
                base: 1,
                offsets: vec![],
                chains: vec![],
                chain0: 0,
                epoch: 0,
            }),
            hard: tokio::sync::Mutex::new((hard, counter)),
        };
        let (start, end) = j.region(region);
        let mut off = start;
        let mut prev = seed(id, gen);
        let mut chain0 = prev;
        let (mut expect, mut base, mut max_epoch) = (None::<u64>, 1u64, 0u64);
        let (mut offsets, mut chains) = (Vec::new(), Vec::new());
        while off + BLOCK as u64 <= end {
            let head = j.io.read(off, BLOCK).await?;
            let valid = &head[0..4] == REC_MAGIC
                && crc(&head[..HDR - 4]) == u32_at(&head, HDR - 4)
                && u64_at(&head, 16) == id
                && u32_at(&head, 28) == prev;
            if !valid {
                break;
            }
            let (seq, kind, epoch) = (u64_at(&head, 8), head[40], u64_at(&head, 32));
            match (expect, kind) {
                (None, KIND_SNAPSHOT) => {}
                (None, KIND_ENTRY) if seq == 1 => {}
                (Some(e), KIND_ENTRY) if seq == e => {}
                _ => break,
            }
            let len = u32_at(&head, 4) as usize;
            let total = round_up(HDR + len, BLOCK) as u64;
            if off + total > end {
                break;
            }
            let rec = if total as usize == BLOCK { head } else { j.io.read(off, total as usize).await? };
            let payload = &rec[HDR..HDR + len];
            if crc(payload) != u32_at(&rec, 24) {
                break; // torn payload: the record never committed
            }
            let r = if kind == KIND_SNAPSHOT { Record::Snapshot(payload) } else { Record::Entry(payload) };
            apply(seq, r).map_err(|msg| JournalError::Replay { seq, msg })?;
            prev = chain(prev, u32_at(&rec, 24), epoch, seq);
            if kind == KIND_SNAPSHOT {
                base = seq + 1;
                chain0 = prev;
            } else {
                offsets.push(off);
                chains.push(prev);
            }
            max_epoch = max_epoch.max(epoch);
            expect = Some(seq + 1);
            off += total;
        }
        let records = offsets.len();
        *j.tail.get_mut() =
            Tail { region, gen, off, next_seq: expect.unwrap_or(1), base, offsets, chains, chain0, epoch: max_epoch };
        tracing::info!(region, entries = records, first = base, "journal replayed");
        Ok(j)
    }

    /// Append an entry (not yet durable; call `sync`). Records land on the
    /// device in call order. Returns its sequence number.
    pub async fn write(&self, payload: &[u8]) -> Result<u64, JournalError> {
        let mut t = self.tail.lock().await;
        let (_, end) = self.region(t.region);
        if t.off + round_up(HDR + payload.len(), BLOCK) as u64 > end {
            return Err(JournalError::Full);
        }
        let seq = t.next_seq;
        let prev = t.chains.last().copied().unwrap_or(t.chain0);
        let (buf, link) = encode_record(self.id, seq, prev, t.epoch, KIND_ENTRY, payload);
        let total = buf.len() as u64;
        // Hold the tail lock until the write completes: a later record must
        // never be on the device while an earlier one isn't.
        self.io.write(t.off, buf).await?;
        let off = t.off;
        t.offsets.push(off);
        t.chains.push(link);
        t.off += total;
        t.next_seq += 1;
        Ok(seq)
    }

    /// Drop entries `from_seq..` (durably: done when this returns).
    pub async fn truncate(&self, from_seq: u64) -> Result<(), JournalError> {
        let mut t = self.tail.lock().await;
        if from_seq >= t.next_seq {
            return Ok(());
        }
        if from_seq < t.base {
            return Err(JournalError::BadDevice("cannot truncate into the snapshot"));
        }
        let i = (from_seq - t.base) as usize;
        let off = t.offsets[i];
        // Kill the first dropped record so replay stops before the stale
        // (but otherwise valid) records that follow it.
        self.io.write(off, AlignedBuf::zeroed(BLOCK)).await?;
        self.io.flush().await?;
        t.offsets.truncate(i);
        t.chains.truncate(i);
        t.off = off;
        t.next_seq = from_seq;
        t.epoch += 1; // new records can't chain onto the stale ones
        Ok(())
    }

    /// Replace the log with `snapshot` (state at `snap_seq`) followed by
    /// `keep` (entries snap_seq+1, snap_seq+2, ...), written into the other
    /// region and made active atomically.
    pub async fn compact(&self, snapshot: &[u8], snap_seq: u64, keep: &[Vec<u8>]) -> Result<(), JournalError> {
        let mut t = self.tail.lock().await;
        let (region, gen) = (1 - t.region, t.gen + 1);
        let (start, end) = self.region(region);
        let mut off = start;
        let mut prev = seed(self.id, gen);
        let (mut offsets, mut chains) = (Vec::new(), Vec::new());
        let (buf, link) = encode_record(self.id, snap_seq, prev, 0, KIND_SNAPSHOT, snapshot);
        if off + buf.len() as u64 > end {
            return Err(JournalError::Full);
        }
        let n = buf.len() as u64;
        self.io.write(off, buf).await?;
        off += n;
        prev = link;
        let chain0 = prev;
        for (k, e) in keep.iter().enumerate() {
            let seq = snap_seq + 1 + k as u64;
            let (buf, link) = encode_record(self.id, seq, prev, 0, KIND_ENTRY, e);
            if off + buf.len() as u64 > end {
                return Err(JournalError::Full);
            }
            let n = buf.len() as u64;
            self.io.write(off, buf).await?;
            offsets.push(off);
            chains.push(link);
            off += n;
            prev = link;
        }
        self.io.flush().await?;
        // The flip: from here on, replay reads the new region.
        let hs = self.hard.lock().await.0;
        self.write_slot(hs, region, gen).await?;
        *t = Tail {
            region,
            gen,
            off,
            next_seq: snap_seq + 1 + keep.len() as u64,
            base: snap_seq + 1,
            offsets,
            chains,
            chain0,
            epoch: 0,
        };
        tracing::info!(region, snap_seq, kept = keep.len(), "journal compacted");
        Ok(())
    }

    pub fn format_info(&self) -> &FormatInfo {
        &self.info
    }

    /// Sequence number of the last record (0 if empty).
    pub async fn last_seq(&self) -> u64 {
        self.tail.lock().await.next_seq - 1
    }

    pub async fn hard_state(&self) -> HardState {
        self.hard.lock().await.0
    }

    async fn write_slot(&self, hs: HardState, region: u8, gen: u64) -> Result<(), JournalError> {
        let mut h = self.hard.lock().await;
        let counter = h.1 + 1;
        let mut b = AlignedBuf::zeroed(BLOCK);
        b[0..4].copy_from_slice(HS_MAGIC);
        b[4..12].copy_from_slice(&counter.to_le_bytes());
        b[12..20].copy_from_slice(&hs.term.to_le_bytes());
        b[20..24].copy_from_slice(&hs.voted_for.unwrap_or(u32::MAX).to_le_bytes());
        b[24..32].copy_from_slice(&hs.commit.to_le_bytes());
        b[32] = region;
        b[40..48].copy_from_slice(&gen.to_le_bytes());
        let c = crc(&b[..60]);
        b[60..64].copy_from_slice(&c.to_le_bytes());
        let slot = BLOCK as u64 * (1 + counter % 2);
        self.io.write(slot, b).await?;
        self.io.flush().await?;
        *h = (hs, counter);
        Ok(())
    }

    /// Durably store Raft hard state (alternating slots).
    pub async fn save_hard_state(&self, hs: HardState) -> Result<(), JournalError> {
        let (region, gen) = {
            let t = self.tail.lock().await;
            (t.region, t.gen)
        };
        self.write_slot(hs, region, gen).await
    }

    /// Durability barrier for every record written so far.
    pub async fn sync(&self) -> Result<(), JournalError> {
        Ok(self.io.flush().await?)
    }

    /// (bytes used in the active region, region size)
    pub async fn usage(&self) -> (u64, u64) {
        let t = self.tail.lock().await;
        let (start, end) = self.region(t.region);
        (t.off - start, end - start)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use owfs_blockio::blockdev::FileDevice;
    use owfs_blockio::ioq::IoOptions;
    use std::path::Path;

    fn engine(p: &Path) -> IoEngine {
        IoEngine::start(FileDevice::open(p).unwrap(), IoOptions::default()).unwrap()
    }

    async fn replay(p: &Path) -> (Journal, Vec<Vec<u8>>) {
        let mut got = Vec::new();
        let j = Journal::open(engine(p), |_, r| {
            if let Record::Entry(e) = r {
                got.push(e.to_vec());
            }
            Ok(())
        })
        .await
        .unwrap();
        (j, got)
    }

    async fn patch_superblock(p: &Path, edit: impl FnOnce(&mut [u8])) {
        let io = engine(p);
        let mut sb = io.read(0, BLOCK).await.unwrap();
        edit(&mut sb[..]);
        let c = crc(&sb[..BLOCK - 4]);
        sb[BLOCK - 4..].copy_from_slice(&c.to_le_bytes());
        io.write(0, sb).await.unwrap();
        io.flush().await.unwrap();
    }

    #[tokio::test]
    async fn format_versions_and_features() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j");
        drop(FileDevice::create_image(&p, 1 << 20).unwrap());
        let j = Journal::format(engine(&p)).await.unwrap();
        assert_eq!(j.format_info().version, VERSION);
        assert_eq!(j.format_info().created_by, ondisk::BUILD);
        j.write(b"kept").await.unwrap();
        j.sync().await.unwrap();
        drop(j);

        // A journal from before the version field (zeros) is version 4 and opens.
        patch_superblock(&p, |b| b[16..80].fill(0)).await;
        let (j, got) = replay(&p).await;
        assert_eq!(j.format_info().version, 4);
        assert_eq!(got, vec![b"kept".to_vec()]);
        drop(j);

        let open_err = |p: std::path::PathBuf| async move {
            Journal::open(engine(&p), |_, _| Ok(())).await.err().expect("must refuse").to_string()
        };
        // Unknown ro_compat: the metadata service must write, so refuse.
        patch_superblock(&p, |b| b[32..40].copy_from_slice(&1u64.to_le_bytes())).await;
        assert!(open_err(p.clone()).await.contains("can't write"));
        // Unknown incompat: refuse.
        patch_superblock(&p, |b| {
            b[32..40].fill(0);
            b[40..48].copy_from_slice(&2u64.to_le_bytes());
        })
        .await;
        assert!(open_err(p.clone()).await.contains("doesn't know"));
        // Newer major version: refuse.
        patch_superblock(&p, |b| {
            b[40..48].fill(0);
            b[16..20].copy_from_slice(&(VERSION + 1).to_le_bytes());
        })
        .await;
        assert!(open_err(p.clone()).await.contains("newer"));
        // Unknown compat bit: fine.
        patch_superblock(&p, |b| {
            b[16..20].copy_from_slice(&VERSION.to_le_bytes());
            b[24..32].copy_from_slice(&8u64.to_le_bytes());
        })
        .await;
        let (_, got) = replay(&p).await;
        assert_eq!(got, vec![b"kept".to_vec()]);
    }

    #[tokio::test]
    async fn append_and_replay() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j");
        drop(FileDevice::create_image(&p, 1 << 20).unwrap());
        let j = Journal::format(engine(&p)).await.unwrap();
        j.write(b"one").await.unwrap();
        j.write(&vec![7u8; 10_000]).await.unwrap(); // multi-block record
        j.write(b"three").await.unwrap();
        j.sync().await.unwrap();
        drop(j);

        let (j, got) = replay(&p).await;
        assert_eq!(got, vec![b"one".to_vec(), vec![7u8; 10_000], b"three".to_vec()]);
        j.write(b"four").await.unwrap(); // appends continue after replay
        j.sync().await.unwrap();
        drop(j);
        assert_eq!(replay(&p).await.1.len(), 4);
    }

    #[tokio::test]
    async fn torn_tail_is_dropped_and_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j");
        drop(FileDevice::create_image(&p, 1 << 20).unwrap());
        let j = Journal::format(engine(&p)).await.unwrap();
        j.write(b"kept").await.unwrap();
        j.write(b"torn").await.unwrap();
        j.sync().await.unwrap();
        drop(j);

        // Damage the second record's payload, as a crash mid-write would.
        let mut raw = std::fs::read(&p).unwrap();
        raw[4 * BLOCK + HDR] ^= 0xFF;
        std::fs::write(&p, raw).unwrap();

        let (j, got) = replay(&p).await;
        assert_eq!(got, vec![b"kept".to_vec()]);
        j.write(b"after").await.unwrap();
        j.sync().await.unwrap();
        drop(j);
        assert_eq!(replay(&p).await.1, vec![b"kept".to_vec(), b"after".to_vec()]);
    }

    #[tokio::test]
    async fn reformat_ignores_old_records() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j");
        drop(FileDevice::create_image(&p, 1 << 20).unwrap());
        let j = Journal::format(engine(&p)).await.unwrap();
        j.write(b"old life").await.unwrap();
        j.sync().await.unwrap();
        drop(j);
        drop(Journal::format(engine(&p)).await.unwrap());
        assert!(replay(&p).await.1.is_empty(), "records from before the format must not replay");
    }

    #[tokio::test]
    async fn truncate_and_hard_state_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j");
        drop(FileDevice::create_image(&p, 1 << 20).unwrap());
        let j = Journal::format(engine(&p)).await.unwrap();
        for r in [b"1", b"2", b"3", b"4"] {
            j.write(r).await.unwrap();
        }
        j.sync().await.unwrap();
        j.truncate(3).await.unwrap(); // drop 3 and 4
        assert_eq!(j.write(b"3'").await.unwrap(), 3);
        j.sync().await.unwrap();
        let hs = HardState { term: 7, voted_for: Some(2), commit: 2 };
        j.save_hard_state(hs).await.unwrap();
        j.save_hard_state(HardState { term: 8, ..hs }).await.unwrap();
        drop(j);

        // Record "4" is still on disk with a valid checksum, but must not
        // come back: the truncate killed the record before it.
        let (j, got) = replay(&p).await;
        assert_eq!(got, vec![b"1".to_vec(), b"2".to_vec(), b"3'".to_vec()]);
        assert_eq!(j.hard_state().await, HardState { term: 8, voted_for: Some(2), commit: 2 });
        assert_eq!(j.last_seq().await, 3);
    }

    #[tokio::test]
    async fn compaction_flips_regions_and_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j");
        drop(FileDevice::create_image(&p, 1 << 20).unwrap());
        let j = Journal::format(engine(&p)).await.unwrap();
        for i in 1..=10u8 {
            assert_eq!(j.write(&[i]).await.unwrap(), i as u64);
        }
        j.sync().await.unwrap();
        // Snapshot covers 1..=7; 8, 9, 10 are kept.
        j.compact(b"state@7", 7, &[vec![8], vec![9], vec![10]]).await.unwrap();
        assert_eq!(j.write(&[11]).await.unwrap(), 11);
        j.sync().await.unwrap();
        j.save_hard_state(HardState { term: 3, voted_for: Some(1), commit: 9 }).await.unwrap();
        drop(j);

        let replay_all = |p: std::path::PathBuf| async move {
            let mut got = Vec::new();
            let j = Journal::open(engine(&p), |seq, r| {
                got.push(match r {
                    Record::Snapshot(s) => (seq, format!("snap:{}", String::from_utf8_lossy(s))),
                    Record::Entry(e) => (seq, format!("{}", e[0])),
                });
                Ok(())
            })
            .await
            .unwrap();
            (j, got)
        };
        let (j, got) = replay_all(p.clone()).await;
        let want: Vec<(u64, String)> =
            vec![(7, "snap:state@7".into()), (8, "8".into()), (9, "9".into()), (10, "10".into()), (11, "11".into())];
        assert_eq!(got, want);
        assert_eq!(j.hard_state().await, HardState { term: 3, voted_for: Some(1), commit: 9 });
        // Truncation works on the compacted log, and a second compaction flips back.
        j.truncate(10).await.unwrap();
        j.write(&[42]).await.unwrap();
        j.sync().await.unwrap();
        j.compact(b"state@9", 9, &[vec![42]]).await.unwrap();
        drop(j);
        let (_, got) = replay_all(p.clone()).await;
        assert_eq!(got, vec![(9, "snap:state@9".into()), (10, "42".into())]);
    }

    #[tokio::test]
    async fn full() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j");
        drop(FileDevice::create_image(&p, 9 * BLOCK as u64).unwrap()); // 3 blocks per region
        let j = Journal::format(engine(&p)).await.unwrap();
        j.write(b"a").await.unwrap();
        j.write(b"b").await.unwrap();
        j.write(b"c").await.unwrap();
        assert!(matches!(j.write(b"d").await, Err(JournalError::Full)));
    }
}
