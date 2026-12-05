//! Read-only access to a metadata journal for offline tools (`owfs-fsck`):
//! the snapshot and log entries exactly as replay sees them, and the state
//! machine rebuilt at any index. Opening a journal never writes to it.

use crate::fs::{Fs, Op};
use crate::journal::{self, HardState, Journal};
use crate::raft::{Entry, SnapshotBlob};
use crate::MetaError;
use owfs_blockio::ioq::IoEngine;

/// One metadata server's journal, replayed but not applied.
pub struct OfflineJournal {
    pub format: journal::FormatInfo,
    pub hard_state: HardState,
    /// Index and term of the snapshot the log starts from (0, 0: none).
    pub snapshot_index: u64,
    pub snapshot_term: u64,
    snapshot: Option<crate::fs::FsSnapshot>,
    /// Entries `snapshot_index + 1 ..`, in order.
    pub entries: Vec<Entry>,
}

impl OfflineJournal {
    /// Replay `io`'s journal records (no writes).
    pub async fn read(io: IoEngine) -> Result<Self, MetaError> {
        let mut snap: Option<(u64, SnapshotBlob)> = None;
        let mut entries = Vec::new();
        let j = Journal::open(io, |seq, rec| {
            match rec {
                journal::Record::Snapshot(b) => {
                    let blob: SnapshotBlob = serde_json::from_slice(b).map_err(|e| format!("snapshot at {seq}: {e}"))?;
                    snap = Some((seq, blob));
                }
                journal::Record::Entry(b) => {
                    entries.push(serde_json::from_slice::<Entry>(b).map_err(|e| format!("entry {seq}: {e}"))?)
                }
            }
            Ok(())
        })
        .await?;
        let hard_state = j.hard_state().await;
        let (snapshot_index, snapshot_term, snapshot) = match snap {
            Some((i, b)) => (i, b.term, Some(b.fs)),
            None => (0, 0, None),
        };
        Ok(Self { format: j.format_info().clone(), hard_state, snapshot_index, snapshot_term, snapshot, entries })
    }

    /// Index of the last entry (or the snapshot's, if the log is empty).
    pub fn last_index(&self) -> u64 {
        self.snapshot_index + self.entries.len() as u64
    }

    /// Term of the entry at `index` (the snapshot's term at its index;
    /// None outside the log).
    pub fn term_at(&self, index: u64) -> Option<u64> {
        if index == self.snapshot_index {
            return Some(self.snapshot_term);
        }
        index.checked_sub(self.snapshot_index + 1).and_then(|i| self.entries.get(i as usize)).map(|e| e.term)
    }

    pub fn last_term(&self) -> u64 {
        self.term_at(self.last_index()).unwrap_or(0)
    }

    /// Ops of the entries after `index` (the not-yet-known-committed tail
    /// when `index` is the commit hint).
    pub fn ops_after(&self, index: u64) -> impl Iterator<Item = &Op> {
        let skip = index.saturating_sub(self.snapshot_index) as usize;
        self.entries.iter().skip(skip).map(|e| &e.op)
    }

    /// The state machine after applying everything up to `index` (clamped
    /// to the log), exactly as a server replaying this journal would. Ops
    /// that fail their check are skipped, as on a live server.
    pub fn state_at(&self, index: u64) -> Fs {
        let mut fs = self.snapshot.clone().map(Fs::restore).unwrap_or_default();
        let upto = index.min(self.last_index());
        for e in self.entries.iter().take(upto.saturating_sub(self.snapshot_index) as usize) {
            let _ = crate::apply_op(&mut fs, e.op.clone());
        }
        fs
    }
}

/// Data `owfs-fsck` found unrecoverable (fewer than `k` good shards left),
/// as written by `owfs-fsck --lost FILE` and read by
/// `owfsctl fsck mark-lost FILE`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LostData {
    pub stripes: Vec<LostStripe>,
    pub segments: Vec<LostSegment>,
    /// Packed files' blocks in file-log segments that no longer decode.
    #[serde(default)]
    pub file_runs: Vec<LostFileRun>,
}

/// Blocks `blk..blk + len` of a packed file, in a file-log segment that
/// no longer decodes.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LostFileRun {
    pub ino: u64,
    pub path: String,
    pub blk: u64,
    pub len: u32,
    pub log: u64,
    pub epoch: u64,
    pub seg: u64,
}

/// A stripe version with too few good shards, and who reads it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LostStripe {
    /// Inode the chunks were written under.
    pub owner: u64,
    pub stripe: u64,
    pub version: u64,
    pub users: Vec<LostUser>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LostUser {
    pub ino: u64,
    pub path: String,
    /// The snapshot that uses it (None: the live file).
    pub snapshot: Option<String>,
}

/// A sealed segment of a segment volume that no longer decodes.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LostSegment {
    pub ino: u64,
    pub path: String,
    pub epoch: u64,
    pub seg: u64,
}
