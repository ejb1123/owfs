//! Copy-on-write stripe cache for one file or volume.
//!
//! Callers (FUSE, NBD, ...) issue small reads/writes at arbitrary offsets, but
//! erasure coding works on whole stripes. Writes patch an in-memory copy of
//! the stripe. `flush`:
//!   1. stores every dirty stripe as a *new version* (in parallel),
//!   2. commits all of them, plus the size, in one metadata operation,
//!   3. deletes the versions that were replaced.
//!
//! A crash or failure before step 2 leaves the previous versions untouched,
//! so a stripe never mixes old and new shards.
//!
//! Durability contract: data is durable only after `flush` returns Ok (like a
//! disk's volatile write cache). NBD FLUSH/FUA and fsync map onto it.
//!
//! **Write-ahead log (volumes).** With `enable_wal`, `flush` doesn't write
//! stripes back: it appends the byte ranges written since the last flush as
//! one record to 3 chunk servers and returns once 2 have it durable (one
//! round trip, no erasure coding, no metadata commit). Dirty stripes stay in
//! memory and `destage` writes them back later (cache pressure, idle,
//! handover, close), recording atomically in the same metadata commit how
//! far the log has been applied. After a writer crash, the next writer
//! replays the log tail; readers overlay it on what they read.
//!
//! The cached stripe map assumes this cache is the only writer of the file
//! (one mount per file; volume leases for block devices).

use crate::meta::MetaClient;
use crate::{Client, ClientError};
use futures::stream::{FuturesUnordered, StreamExt};
use owfs_core::{ChunkId, StripeId};
use owfs_meta::fs::{StripeLoc, StripeWrite, NO_NODE, WAL_STRIPE};
use owfs_meta::CommitReq;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

/// How often the node table is refreshed from the metadata service.
const NODE_REFRESH: Duration = Duration::from_secs(5);

/// Stripes written concurrently by one write-back batch
/// (`OWFS_WRITEBACK_PARALLEL`, default 32).
fn flush_parallelism() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| env_count("OWFS_WRITEBACK_PARALLEL", 32))
}
/// Write-back batches in flight at once (see `StripeCache::writeback`;
/// `OWFS_WRITEBACK_BATCHES`, default 2).
fn max_batches() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| env_count("OWFS_WRITEBACK_BATCHES", 2))
}
/// An inode and its stripe map as of one moment, as far as the write-ahead
/// log goes. A writer's commit can land between reading the map and
/// reading the log's `applied` mark: the old map plus a log that says those
/// records are already in stripes would hide acknowledged writes from a new
/// reader (it opens while the last writer's close is still writing back).
/// So read the log state on both sides of the map and retry if a commit
/// moved it. A writer committing nonstop: fall back to the log state read
/// before the map (replaying records the map already has shows those
/// blocks as of an earlier acknowledged write; readers may lag).
async fn consistent_view(meta: &MetaClient, ino: u64) -> Result<(owfs_meta::fs::Inode, Vec<(u64, StripeLoc)>), ClientError> {
    let mut before = meta.inode(ino).await?;
    for _ in 0..8 {
        let map = meta.stripes(ino).await?;
        // Tests: a commit landing right here.
        let _ = owfs_fault::point_async("cache.view.after_map").await;
        let after = meta.inode(ino).await?;
        if after.wal == before.wal {
            return Ok((after, map));
        }
        before = after;
    }
    let map = meta.stripes(ino).await?;
    let after = meta.inode(ino).await?;
    Ok((owfs_meta::fs::Inode { wal: before.wal, ..after }, map))
}

fn env_count(var: &str, default: usize) -> usize {
    std::env::var(var).ok().and_then(|v| v.trim().parse().ok()).filter(|&n: &usize| (1..=1024).contains(&n)).unwrap_or(default)
}
/// Stripes fetched concurrently for one large read.
const READ_PARALLELISM: usize = 16;
/// Clean stripes kept in memory (recently read or written).
const CLEAN_CAPACITY: usize = 256;
/// Write-ahead-log replicas per record, and how many must be durable.
const WAL_COPIES: usize = 3;
const WAL_QUORUM: usize = 2;
/// Records appended before the log is folded into stripes regardless.
const WAL_MAX_RECORDS: u64 = 1024;
/// Records one flush may append (in parallel). Beyond this, write back.
const WAL_RECORDS_PER_FLUSH: usize = 16;

/// Write-ahead-log state of a writable cache.
#[derive(Default)]
struct WalState {
    /// 0 = no epoch started yet (started lazily at the first append).
    epoch: u64,
    nodes: Vec<u32>,
    /// Last record appended / last record covered by a write-back.
    seq: u64,
    applied: u64,
    /// Ranges written since the last record (or write-back).
    pending: Vec<(u64, Vec<u8>)>,
    pending_bytes: usize,
    /// Too much (or something unloggable, like a TRIM) since the last
    /// record: the next flush must write back instead.
    overflow: bool,
    /// An append failed part-way in this (epoch, highest attempted seq):
    /// some of its records may exist. The epoch is never appended to again;
    /// the next write-back marks it applied up to that seq, which kills any
    /// partial records, and the next append starts a fresh epoch.
    retire: Option<(u64, u64)>,
    /// Nodes that recently failed a log write: skipped when choosing the
    /// next epoch's nodes, until they've been quiet for a while (the
    /// manager may not have marked them down yet).
    avoid: HashMap<u32, Instant>,
}

/// How long a node that failed a log write is avoided for new epochs.
const WAL_AVOID: Duration = Duration::from_secs(60);

fn wal_chunk(ino: u64, epoch: u64, seq: u64, replica: usize) -> ChunkId {
    ChunkId { stripe: StripeId { inode: ino, stripe: WAL_STRIPE | epoch }, version: seq, index: replica as u8 }
}

/// Write-ahead-log record (stored as a chunk on 3 chunk servers):
/// `"OWWL" | version u16 | incompat flags u16 | count u32 | (offset u64 | len u32 | bytes)*`.
/// Records written before the header existed start directly with the count;
/// they're still read (their count can't collide with the magic).
const WAL_MAGIC: &[u8; 4] = b"OWWL";
const WAL_VERSION: u16 = 1;
/// Incompat flag: the body after the 8-byte header is sealed with the
/// volume's key (`VolumeCipher::seal`, bound to inode, epoch and sequence).
const WAL_ENCRYPTED: u16 = 1;
/// Flags this build understands; a record with others is refused (replay
/// stops with an error rather than applying something it misreads).
const WAL_KNOWN_FLAGS: u16 = WAL_ENCRYPTED;

fn wal_aad(ino: u64, epoch: u64, seq: u64) -> Vec<u8> {
    let mut a = b"owfs-wal".to_vec();
    for v in [ino, epoch, seq] {
        a.extend_from_slice(&v.to_le_bytes());
    }
    a
}

/// Encrypt a record made by `encode_record`.
fn seal_record(c: &owfs_crypt::VolumeCipher, ino: u64, epoch: u64, seq: u64, plain: &[u8]) -> Vec<u8> {
    let mut b = Vec::with_capacity(plain.len() + 8 + 1 + owfs_crypt::SEAL_OVERHEAD);
    b.extend_from_slice(WAL_MAGIC);
    b.extend_from_slice(&WAL_VERSION.to_le_bytes());
    b.extend_from_slice(&WAL_ENCRYPTED.to_le_bytes());
    b.extend_from_slice(&c.seal(&wal_aad(ino, epoch, seq), &plain[8..]));
    b
}

fn encode_record(entries: &[(u64, Vec<u8>)]) -> Vec<u8> {
    let mut b = Vec::with_capacity(12 + entries.iter().map(|e| 12 + e.1.len()).sum::<usize>());
    b.extend_from_slice(WAL_MAGIC);
    b.extend_from_slice(&WAL_VERSION.to_le_bytes());
    b.extend_from_slice(&0u16.to_le_bytes());
    b.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for (off, data) in entries {
        b.extend_from_slice(&off.to_le_bytes());
        b.extend_from_slice(&(data.len() as u32).to_le_bytes());
        b.extend_from_slice(data);
    }
    b
}

#[derive(Debug, PartialEq, Eq)]
enum WalDecode {
    Ok(Vec<(u64, Vec<u8>)>),
    /// Truncated or garbled (or, encrypted, failed authentication).
    Bad,
    /// Written by a newer owfs (version or flags this build doesn't know).
    TooNew,
    /// Encrypted and no key to open it with.
    NoKey,
}

#[cfg(test)]
fn decode_record(b: &[u8]) -> WalDecode {
    decode_record_with(b, None)
}

/// `open`: the volume's cipher and the record's AAD, for encrypted records.
fn decode_record_with(b: &[u8], open: Option<(&owfs_crypt::VolumeCipher, &[u8])>) -> WalDecode {
    let opened;
    let body = match b.get(0..4) {
        Some(m) if m == WAL_MAGIC => {
            let (Some(v), Some(f)) = (b.get(4..6), b.get(6..8)) else { return WalDecode::Bad };
            let (version, flags) = (u16::from_le_bytes([v[0], v[1]]), u16::from_le_bytes([f[0], f[1]]));
            if version != WAL_VERSION || flags & !WAL_KNOWN_FLAGS != 0 {
                return WalDecode::TooNew;
            }
            if flags & WAL_ENCRYPTED != 0 {
                let Some((c, aad)) = open else { return WalDecode::NoKey };
                match c.open(aad, &b[8..]) {
                    Ok(p) => opened = p,
                    Err(owfs_crypt::CryptError::NoKey(_)) => return WalDecode::NoKey,
                    Err(_) => return WalDecode::Bad, // another replica may be intact
                }
                &opened[..]
            } else {
                &b[8..]
            }
        }
        _ => b, // legacy: no header
    };
    match decode_entries(body) {
        Some(e) => WalDecode::Ok(e),
        None => WalDecode::Bad,
    }
}

fn decode_entries(b: &[u8]) -> Option<Vec<(u64, Vec<u8>)>> {
    let n = u32::from_le_bytes(b.get(0..4)?.try_into().ok()?) as usize;
    let mut out = Vec::with_capacity(n.min(1024));
    let mut p = 4;
    for _ in 0..n {
        let off = u64::from_le_bytes(b.get(p..p + 8)?.try_into().ok()?);
        let len = u32::from_le_bytes(b.get(p + 8..p + 12)?.try_into().ok()?) as usize;
        out.push((off, b.get(p + 12..p + 12 + len)?.to_vec()));
        p += 12 + len;
    }
    Some(out)
}

/// Recently used clean stripes, keyed by (stripe, version): a rewritten
/// stripe has a new version, so a stale copy can never be returned.
#[derive(Default)]
struct CleanCache {
    map: HashMap<(u64, u64), std::sync::Arc<Vec<u8>>>,
    order: std::collections::VecDeque<(u64, u64)>,
}

impl CleanCache {
    fn get(&self, k: (u64, u64)) -> Option<std::sync::Arc<Vec<u8>>> {
        self.map.get(&k).cloned()
    }
    fn insert(&mut self, k: (u64, u64), v: std::sync::Arc<Vec<u8>>) {
        if self.map.insert(k, v).is_none() {
            self.order.push_back(k);
        }
        while self.order.len() > CLEAN_CAPACITY {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
    }
    fn clear(&mut self) {
        self.map.clear();
        self.order.clear();
    }
}

enum Slot {
    Data(Vec<u8>),
    /// Zeroed whole stripe: committed as a hole (version 0), freeing space.
    Hole,
}

/// Dirty stripes cut for write-back: their shards are being written in the
/// background; the metadata commit happens in order, in the foreground.
struct Batch {
    slots: std::sync::Arc<BTreeMap<u64, Slot>>,
    size: u64,
    size_dirty: bool,
    /// Log records covered by this batch (taken when it was cut).
    wal_mark: Option<(u64, u64)>,
    retiring: bool,
    /// Every write up to this ticket is in this batch or older ones.
    cut: u64,
    /// Versions written, and the first failure.
    task: tokio::task::JoinHandle<(Vec<StripeWrite>, Option<ClientError>)>,
}

/// What a flush needs next (`StripeCache::flush_begin`).
// A short-lived return value: its size doesn't matter.
#[allow(clippy::large_enum_variant)]
pub enum FlushStep {
    /// Everything up to the ticket is durable.
    Done,
    /// Another caller's log append is in flight: wait for it to end (the
    /// receiver changes), then call `flush_begin` again.
    Wait(tokio::sync::watch::Receiver<u64>),
    /// Run this append (no lock needed), then hand it to `flush_end`.
    Append(WalJob),
}

/// One write-ahead-log append, prepared under the cache lock and run
/// without it, so writes keep landing in the cache meanwhile and later
/// flushes queue up behind it to share the next append (group commit).
pub struct WalJob {
    data: Client,
    ino: u64,
    epoch: u64,
    first: u64,
    nodes: Vec<u32>,
    records: Vec<Vec<u8>>,
    /// Writes up to this ticket are durable once it succeeds.
    cut: u64,
    /// (record, node, ok) per put, filled by `run`.
    acks: Vec<(usize, u32, bool)>,
    guard: JobGuard,
}

/// Shared between a cache and its append in flight.
#[derive(Clone, Default)]
struct AppendState {
    running: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// (epoch, last seq) of an append dropped before `flush_end` (its caller
    /// was cancelled): handled like a failed append by the next flush.
    abandoned: std::sync::Arc<std::sync::Mutex<Option<(u64, u64)>>>,
    /// (epoch, node) of log copies that straggled past an append's return
    /// and then failed or stayed out (`WalJob::run`): the next flush avoids
    /// the node and closes that epoch.
    suspect: std::sync::Arc<std::sync::Mutex<Vec<(u64, u32)>>>,
    /// Bumped whenever an append ends, so waiting flushes retry.
    ended: std::sync::Arc<tokio::sync::watch::Sender<u64>>,
}

impl AppendState {
    fn end(&self) {
        self.running.store(false, std::sync::atomic::Ordering::Release);
        self.ended.send_modify(|n| *n += 1);
    }
}

struct JobGuard {
    state: AppendState,
    epoch: u64,
    last: u64,
    done: bool,
}

impl Drop for JobGuard {
    fn drop(&mut self) {
        if !self.done {
            *self.state.abandoned.lock().unwrap() = Some((self.epoch, self.last));
            self.state.end();
        }
    }
}

impl WalJob {
    /// Put every record on its nodes, all in parallel. Once every record
    /// has its quorum the remaining copies get `straggler_grace`, not the
    /// whole put timeout (W4: a silent log node held every synced write
    /// 10 s). A copy still out then finishes in the background; if it fails
    /// or is still out after `STRAGGLER_SUSPECT`, its node is reported
    /// (`AppendState::suspect`) and the next flush closes the epoch, so
    /// later appends go to other nodes.
    pub async fn run(mut self) -> WalJob {
        let (ino, epoch, first) = (self.ino, self.epoch, self.first);
        let start = Instant::now();
        let mut puts: FuturesUnordered<_> = self
            .records
            .iter()
            .enumerate()
            .flat_map(|(k, rec)| self.nodes.iter().enumerate().map(move |(replica, &node)| (k, replica, node, rec)))
            .map(|(k, replica, node, rec)| {
                let put = self.data.put_shard_owned(node, wal_chunk(ino, epoch, first + k as u64, replica), rec.clone());
                async move { (k, node, put.await) }
            })
            .collect();
        let need = WAL_QUORUM.min(self.nodes.len());
        let mut ok_per_record = vec![0usize; self.records.len()];
        let mut short = self.records.len(); // records below their quorum
        let mut deadline: Option<tokio::time::Instant> = None;
        let mut out: Vec<(usize, u32)> = (0..self.records.len()).flat_map(|k| self.nodes.iter().map(move |&n| (k, n))).collect();
        loop {
            let next = match deadline {
                None => puts.next().await,
                Some(d) => match tokio::time::timeout_at(d, puts.next()).await {
                    Ok(n) => n,
                    Err(_) => break,
                },
            };
            let Some((k, node, ok)) = next else { break };
            if let Some(p) = out.iter().position(|&(j, n)| j == k && n == node) {
                out.swap_remove(p);
            }
            self.acks.push((k, node, ok));
            if ok {
                ok_per_record[k] += 1;
                if ok_per_record[k] == need {
                    short -= 1;
                    if short == 0 {
                        deadline = Some(tokio::time::Instant::now() + crate::straggler_grace(start.elapsed()));
                    }
                }
            }
        }
        if !puts.is_empty() {
            // Every record has its quorum (below it every put was waited
            // for); the stragglers' records are durable already.
            let suspect = self.guard.state.suspect.clone();
            let suspect_at = tokio::time::Instant::from_std(start) + crate::STRAGGLER_SUSPECT;
            tokio::spawn(async move {
                let mut reported = false;
                loop {
                    let next = if reported {
                        puts.next().await
                    } else {
                        match tokio::time::timeout_at(suspect_at, puts.next()).await {
                            Ok(n) => n,
                            Err(_) => {
                                reported = true;
                                let mut nodes: Vec<u32> = out.iter().map(|&(_, n)| n).collect();
                                nodes.sort_unstable();
                                nodes.dedup();
                                tracing::warn!(ino, epoch, ?nodes, "write-ahead log copies still out; closing the epoch");
                                suspect.lock().unwrap().extend(nodes.into_iter().map(|n| (epoch, n)));
                                continue;
                            }
                        }
                    };
                    let Some((k, node, ok)) = next else { break };
                    if !ok {
                        tracing::warn!(ino, epoch, record = first + k as u64, node, "straggling write-ahead log copy failed; closing the epoch");
                        suspect.lock().unwrap().push((epoch, node));
                    }
                }
            });
        }
        self
    }
}

pub struct StripeCache {
    meta: MetaClient,
    data: Client,
    ino: u64,
    size: u64,
    size_dirty: bool,
    /// Volumes have a fixed size; files grow on write past the end.
    growable: bool,
    /// Committed stripe versions and their placements. Behind a lock so a
    /// read can refresh an entry after the manager moved shards.
    map: std::sync::Mutex<HashMap<u64, StripeLoc>>,
    last_refresh: Instant,
    dirty: BTreeMap<u64, Slot>,
    /// Write-back batches in flight, oldest first. Newer than the map,
    /// older than `dirty`.
    batches: std::collections::VecDeque<Batch>,
    max_dirty: usize,
    /// Read-only view of a snapshot (writes are refused).
    snapshot: Option<String>,
    clean: std::sync::Mutex<CleanCache>,
    wal: Option<WalState>,
    /// Log data replayed for reading (we're not the writer): stripe -> full
    /// contents including logged-but-not-written-back bytes.
    overlay: HashMap<u64, Vec<u8>>,
    /// Write-lease generation sent with commits and WAL starts, so a writer
    /// whose lease went to someone else is refused (design-fencing.md).
    fence: Option<u64>,
    /// Writes (and zeroings) accepted so far, and how many of the first of
    /// them are durable (in committed stripes or in log records).
    ticket: u64,
    durable: u64,
    /// A log append running without the lock (`WalJob`).
    append: AppendState,
}

/// Make `data` encrypt/decrypt file `inode` with its current keys (or not,
/// for a plain file). Keys are unwrapped only when the generations changed.
pub(crate) async fn install_keys(meta: &MetaClient, data: &Client, inode: &owfs_meta::fs::Inode) -> Result<(), ClientError> {
    match &inode.crypt {
        None => data.set_cipher(inode.ino, None),
        Some(c) => {
            let fresh = data.cipher(inode.ino).is_some_and(|h| {
                c.keys.iter().all(|k| h.has(k.gen)) && c.keys.iter().map(|k| k.gen).max() == Some(h.current())
            });
            if !fresh {
                data.set_cipher(inode.ino, Some(crate::crypt::cipher(meta, inode.ino, c).await?));
            }
        }
    }
    Ok(())
}

impl StripeCache {
    /// The write-lease generation this writer holds (from the lease grant).
    pub fn set_fence(&mut self, gen: Option<u64>) {
        self.fence = gen;
    }

    pub async fn open(
        meta: MetaClient,
        data: Client,
        ino: u64,
        growable: bool,
        max_dirty: usize,
    ) -> Result<Self, ClientError> {
        data.ensure_tier(&meta);
        let view = consistent_view(&meta, ino).await?;
        let data = data.for_inode(&view.0)?; // the file's own layout
        let mut cache = Self {
            meta,
            data,
            ino,
            size: view.0.size,
            size_dirty: false,
            growable,
            map: Default::default(),
            last_refresh: Instant::now(),
            dirty: BTreeMap::new(),
            batches: Default::default(),
            max_dirty: max_dirty.max(1),
            snapshot: None,
            clean: Default::default(),
            wal: None,
            overlay: HashMap::new(),
            fence: None,
            ticket: 0,
            durable: 0,
            append: AppendState { ended: std::sync::Arc::new(tokio::sync::watch::channel(0).0), ..Default::default() },
        };
        // A writer may have crashed with acknowledged writes only in its log.
        cache.install_view(false, view).await?;
        Ok(cache)
    }

    /// Use a write-ahead log for `flush` (volumes; see module docs).
    pub fn enable_wal(&mut self) {
        if self.wal.is_none() && self.snapshot.is_none() {
            self.wal = Some(WalState::default());
        }
    }

    /// Read-only view of snapshot `name` of a file or volume.
    pub async fn open_snapshot(meta: MetaClient, data: Client, ino: u64, name: &str) -> Result<Self, ClientError> {
        data.ensure_tier(&meta);
        let inode = meta.inode(ino).await?;
        let data = data.for_inode(&inode)?; // the file's own layout
        let snap = meta.snapshot_map(ino, name).await?;
        install_keys(&meta, &data, &inode).await?;
        Ok(Self {
            meta,
            data,
            ino,
            size: snap.size,
            size_dirty: false,
            growable: false,
            map: std::sync::Mutex::new(snap.stripes.into_iter().collect()),
            last_refresh: Instant::now(),
            dirty: BTreeMap::new(),
            batches: Default::default(),
            max_dirty: 1,
            snapshot: Some(name.to_string()),
            clean: Default::default(),
            wal: None,
            overlay: HashMap::new(),
            fence: None,
            ticket: 0,
            durable: 0,
            append: AppendState { ended: std::sync::Arc::new(tokio::sync::watch::channel(0).0), ..Default::default() },
        })
    }

    /// Re-read size and stripe map from the metadata service (only when
    /// nothing is buffered). Called when this client becomes the writer, so
    /// it never patches a stripe based on another writer's stale contents.
    ///
    /// `as_writer`: we're taking over writing. Any log records a previous
    /// writer left (e.g. it crashed) are replayed into our dirty stripes and
    /// written back, and our own log starts a fresh epoch. As a reader, log
    /// records are overlaid on reads instead.
    pub async fn reload(&mut self, as_writer: bool) -> Result<(), ClientError> {
        if !self.dirty.is_empty() || !self.batches.is_empty() || self.size_dirty || self.snapshot.is_some() {
            return Ok(());
        }
        let view = consistent_view(&self.meta, self.ino).await?;
        self.install_view(as_writer, view).await
    }

    /// Take `view` (from `consistent_view`) as ours and replay the log on
    /// top of it. The log records are read after the view: a writer closing
    /// meanwhile can commit them and delete them in between, and the replay
    /// would stop at the hole as if the log ended there, hiding acknowledged
    /// writes from a reader (metashard's reproducer under load: the next
    /// connection read the old block). Records are deleted only once the
    /// log's `applied` mark has passed them, so read the mark again after
    /// the replay: if it is still in the same epoch and not past the last
    /// record we found, the hole we stopped at was the real end. Otherwise
    /// take a fresh view. A writer holds the lease, so its log can't move.
    async fn install_view(&mut self, as_writer: bool, mut view: (owfs_meta::fs::Inode, Vec<(u64, StripeLoc)>)) -> Result<(), ClientError> {
        for _ in 0..16 {
            let (inode, map) = view;
            install_keys(&self.meta, &self.data, &inode).await?; // picks up a rekey
            self.size = inode.size;
            *self.map.lock().unwrap() = map.into_iter().collect();
            self.clean.lock().unwrap().clear();
            self.overlay.clear();
            // Tests: a writer's commit and log cleanup landing right here.
            let _ = owfs_fault::point_async("cache.view.before_replay").await;
            let last = self.replay_wal(as_writer, inode.wal.clone()).await?;
            if as_writer {
                return Ok(());
            }
            let now = self.meta.inode(self.ino).await?;
            let unmoved = match (&inode.wal, &now.wal) {
                (None, None) => true,
                (Some(w), Some(n)) => n.epoch == w.epoch && n.applied <= last,
                _ => false,
            };
            if unmoved {
                return Ok(());
            }
            view = consistent_view(&self.meta, self.ino).await?;
        }
        // A writer committing faster than we can read its log: no view we
        // can vouch for. The caller keeps its old one (or fails to open).
        Err(ClientError::Fs(owfs_meta::fs::FsError::Busy))
    }

    /// Replay log records after the last write-back (see `reload`). `wal`
    /// must be the log state that goes with the map just loaded
    /// (`consistent_view`). Returns the sequence number of the last record
    /// found (the log's mark when there were none).
    async fn replay_wal(&mut self, as_writer: bool, wal: Option<owfs_meta::fs::Wal>) -> Result<u64, ClientError> {
        let Some(w) = wal else { return Ok(0) };
        let mut records = Vec::new();
        let mut seq = w.applied + 1;
        'records: loop {
            for (replica, &node) in w.nodes.iter().enumerate() {
                if let Some(b) = self.data.get_raw(node, &wal_chunk(self.ino, w.epoch, seq, replica)).await {
                    let (cipher, aad) = (self.data.cipher(self.ino), wal_aad(self.ino, w.epoch, seq));
                    match decode_record_with(&b, cipher.as_deref().map(|c| (c, &aad[..]))) {
                        WalDecode::Ok(r) => {
                            records.push(r);
                            seq += 1;
                            continue 'records;
                        }
                        // Never treat it as the end of the log: that would
                        // drop acknowledged writes.
                        WalDecode::TooNew => {
                            return Err(ClientError::TooNew(format!("write-ahead log record {seq} of inode {}", self.ino)))
                        }
                        WalDecode::NoKey => {
                            return Err(ClientError::Crypt(format!(
                                "write-ahead log record {seq} of inode {} is encrypted with a key this client doesn't have",
                                self.ino
                            )))
                        }
                        WalDecode::Bad => {}
                    }
                }
            }
            break; // records are contiguous: the first gap is the end
        }
        let last = seq - 1;
        if records.is_empty() {
            return Ok(last);
        }
        tracing::info!(ino = self.ino, epoch = w.epoch, records = records.len(), as_writer, "replaying write-ahead log");
        let sb = self.sb() as usize;
        for (off, data) in records.into_iter().flatten() {
            let mut src = 0;
            for (stripe, a, b) in self.pieces(off, data.len() as u64) {
                let mut buf = match (as_writer, self.dirty.get(&stripe), self.overlay.get(&stripe)) {
                    (true, Some(Slot::Data(d)), _) => d.clone(),
                    (false, _, Some(o)) => o.clone(),
                    _ => self.load(stripe).await?.as_ref().clone(),
                };
                buf.resize(sb, 0);
                buf[a..b].copy_from_slice(&data[src..src + (b - a)]);
                src += b - a;
                if as_writer {
                    self.dirty.insert(stripe, Slot::Data(buf));
                } else {
                    self.overlay.insert(stripe, buf);
                }
            }
        }
        if as_writer {
            // Fold the old epoch into stripes; our own appends start a new one.
            let mut st = WalState { epoch: w.epoch, nodes: w.nodes.clone(), seq: last, applied: w.applied, ..Default::default() };
            std::mem::swap(self.wal.get_or_insert_with(WalState::default), &mut st);
            self.destage().await?;
            if let Some(cur) = self.wal.as_mut() {
                *cur = WalState::default();
            }
        }
        Ok(last)
    }

    pub fn ino(&self) -> u64 {
        self.ino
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

    /// The volume grew elsewhere (online resize): take the larger size, unless
    /// this cache has a size change of its own pending.
    pub fn adopt_size(&mut self, size: u64) {
        if size > self.size && !self.size_dirty {
            self.size = size;
        }
    }

    /// Shard bytes this cache's data client has read from chunk servers.
    pub fn data_client_bytes(&self) -> u64 {
        self.data.shard_bytes_read()
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn dirty_stripes(&self) -> usize {
        self.dirty.len() + self.batches.iter().map(|b| b.slots.len()).sum::<usize>()
    }

    fn sb(&self) -> u64 {
        self.data.layout().stripe_bytes() as u64
    }

    /// Full-length (zero-padded) current contents of one stripe. Shared,
    /// not copied: a stripe read from the cluster goes into the clean cache
    /// and to the caller as the same buffer.
    async fn load(&self, stripe: u64) -> Result<std::sync::Arc<Vec<u8>>, ClientError> {
        let sb = self.sb() as usize;
        match self.buffered(stripe) {
            Some(Slot::Data(d)) => return Ok(std::sync::Arc::new(d.clone())),
            Some(Slot::Hole) => return Ok(std::sync::Arc::new(vec![0; sb])),
            None => {}
        }
        if let Some(o) = self.overlay.get(&stripe) {
            return Ok(std::sync::Arc::new(o.clone()));
        }
        let start = stripe * sb as u64;
        let cached = self.map.lock().unwrap().get(&stripe).cloned();
        let Some(loc) = cached.filter(|_| start < self.size) else {
            return Ok(std::sync::Arc::new(vec![0; sb]));
        };
        if let Some(hit) = self.clean.lock().unwrap().get((stripe, loc.version)) {
            crate::obs::STRIPE_CACHE_HITS.inc();
            return Ok(hit);
        }
        crate::obs::STRIPE_CACHE_MISSES.inc();
        let len = (self.size - start).min(sb as u64) as usize;
        let mut v = match self.data.read_stripe(self.ino, stripe, &loc, len).await {
            Ok(v) => v,
            // The manager may have moved shards (rebuild/rebalance) or the
            // node table changed since we loaded: refresh both, retry once.
            Err(ClientError::Unreadable { .. }) => {
                self.data.update_nodes(&self.meta.config().await?.nodes);
                let map = match &self.snapshot {
                    Some(name) => self.meta.snapshot_map(self.ino, name).await?.stripes,
                    None => self.meta.stripes(self.ino).await?,
                };
                let fresh = map.into_iter().find(|(s, _)| *s == stripe).map(|(_, l)| l);
                let Some(fresh) = fresh else { return Ok(std::sync::Arc::new(vec![0; sb])) };
                self.map.lock().unwrap().insert(stripe, fresh.clone());
                self.data.read_stripe(self.ino, stripe, &fresh, len).await?
            }
            Err(e) => return Err(e),
        };
        v.resize(sb, 0);
        let v = std::sync::Arc::new(v);
        let version = self.map.lock().unwrap().get(&stripe).map_or(0, |l| l.version);
        if version != 0 {
            self.clean.lock().unwrap().insert((stripe, version), v.clone());
        }
        Ok(v)
    }

    /// Read, without the exclusive lock, the stored stripes that a write of
    /// `off..off+len` would have to patch (partly covered, not buffered),
    /// all at once, into the clean cache. The write that follows finds them
    /// there instead of reading them one by one while holding the cache
    /// exclusively. Best effort: a failure here is retried by the write.
    pub async fn prefetch_for_write(&self, off: u64, len: u64) {
        if self.snapshot.is_some() || self.check_range(off, len).is_err() {
            return;
        }
        let sb = self.sb() as usize;
        let todo: Vec<u64> = self
            .pieces(off, len)
            .into_iter()
            .filter(|&(s, a, b)| !(a == 0 && b == sb) && self.buffered(s).is_none() && self.needs_fetch(s))
            .map(|p| p.0)
            .collect();
        if todo.is_empty() {
            return;
        }
        let loads: FuturesUnordered<_> = todo.into_iter().map(|s| self.load(s)).collect();
        let _ = loads.collect::<Vec<_>>().await;
    }

    /// A stripe whose contents would come from chunk servers (stored, not
    /// in the clean cache or the log overlay).
    fn needs_fetch(&self, stripe: u64) -> bool {
        if self.overlay.contains_key(&stripe) || stripe * self.sb() >= self.size {
            return false;
        }
        let version = match self.map.lock().unwrap().get(&stripe) {
            Some(l) if l.version != 0 => l.version,
            _ => return false,
        };
        self.clean.lock().unwrap().get((stripe, version)).is_none()
    }

    /// Bytes `a..b` of a stored stripe, reading only the 4 KiB blocks of the
    /// data shards that hold them (range reads, verified end to end). A
    /// shard that is down or unreadable has just those blocks rebuilt from
    /// k others (`read_range_degraded`). None means "use the whole-stripe
    /// path": fewer than k shards answer, log records overlaid, or nothing
    /// gained.
    async fn load_part(&self, stripe: u64, a: usize, b: usize) -> Option<Vec<u8>> {
        if self.overlay.contains_key(&stripe) {
            return None;
        }
        let sb = self.sb();
        let start = stripe * sb;
        let loc = self.map.lock().unwrap().get(&stripe).cloned();
        let Some(loc) = loc.filter(|l| start < self.size && l.version != 0) else {
            return Some(vec![0; b - a]); // hole or past the end
        };
        if let Some(hit) = self.clean.lock().unwrap().get((stripe, loc.version)) {
            crate::obs::STRIPE_CACHE_HITS.inc();
            return Some(hit[a..b].to_vec());
        }
        crate::obs::STRIPE_CACHE_MISSES.inc();
        // Bytes at or past the file size read as zeros (a shrink leaves old
        // data behind in the last stripe).
        let hi = b.min((self.size - start) as usize);
        let mut out = Vec::with_capacity(b - a);
        if a < hi {
            const BLK: usize = owfs_wire::RANGE_BLOCK;
            let cs = self.data.layout().chunk_size();
            let mut reads = Vec::new();
            let loc = &loc;
            for i in a / cs..=(hi - 1) / cs {
                let (lo_i, hi_i) = (a.max(i * cs) - i * cs, hi.min((i + 1) * cs) - i * cs);
                let node = *loc.nodes.get(i)?;
                let first = lo_i / BLK;
                let count = hi_i.div_ceil(BLK) - first;
                let c = ChunkId { stripe: StripeId { inode: loc.ino, stripe }, version: loc.version, index: i as u8 };
                reads.push(async move {
                    let (lo, hi) = (lo_i - first * BLK, hi_i - first * BLK);
                    let direct = match node {
                        NO_NODE => None,
                        _ => self.data.get_shard_range(node, &c, first as u32, count as u32).await,
                    };
                    let encrypted = self.data.cipher(self.ino).is_some();
                    let mut d = match direct {
                        Some(d) if !encrypted => return d.get(lo..hi).map(|s| s.to_vec()),
                        Some(d) => d.into_vec(),
                        // Shard down or unreadable: rebuild just these
                        // blocks from the same blocks of k other shards
                        // instead of falling back to the whole stripe
                        // (16 × 4 KiB, not 16 × 64 KiB, for a 4 KiB read on
                        // 16+2). Parity covers the ciphertext, so rebuilt
                        // rows decrypt like stored ones.
                        None => self.data.read_range_degraded(c.stripe, loc, i, first as u32, count as u32).await?,
                    };
                    // Whole 4 KiB blocks (shards are padded to chunk size).
                    self.data.decrypt_shard(self.ino, &c, first as u32, &mut d).ok()?;
                    d.get(lo..hi).map(|s| s.to_vec())
                });
            }
            for part in futures::future::join_all(reads).await {
                out.extend_from_slice(&part?);
            }
        }
        out.resize(b - a, 0);
        Some(out)
    }

    fn check_range(&self, off: u64, len: u64) -> Result<(), ClientError> {
        if !self.growable && off.checked_add(len).is_none_or(|end| end > self.size) {
            return Err(ClientError::OutOfRange { off, len, size: self.size });
        }
        Ok(())
    }

    /// (stripe, start-in-stripe, end-in-stripe) pieces of a byte range.
    fn pieces(&self, off: u64, len: u64) -> Vec<(u64, usize, usize)> {
        if len == 0 {
            return vec![];
        }
        let sb = self.sb();
        let end = off + len;
        (off / sb..=(end - 1) / sb)
            .map(|s| {
                let s0 = s * sb;
                (s, (off.max(s0) - s0) as usize, (end.min(s0 + sb) - s0) as usize)
            })
            .collect()
    }

    pub async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        let len = if self.growable { len.min(self.size.saturating_sub(off)) } else { len };
        self.check_range(off, len)?;
        let pieces = self.pieces(off, len);
        let sb = self.sb() as usize;
        // Small pieces (up to a quarter stripe): read just their blocks.
        let mut parts: HashMap<u64, Vec<u8>> = HashMap::new();
        let mut tries: FuturesUnordered<_> = pieces
            .iter()
            .filter(|(s, a, b)| self.buffered(*s).is_none() && (b - a) * 4 <= sb)
            .map(|&(s, a, b)| async move { (s, self.load_part(s, a, b).await) })
            .collect();
        while let Some((s, r)) = tries.next().await {
            if let Some(v) = r {
                parts.insert(s, v);
            }
        }
        drop(tries);
        // Fetch every other non-dirty stripe the range touches, concurrently.
        let mut loaded: HashMap<u64, std::sync::Arc<Vec<u8>>> = HashMap::new();
        let mut todo = pieces.iter().map(|p| p.0).filter(|s| self.buffered(*s).is_none() && !parts.contains_key(s));
        let mut inflight = FuturesUnordered::new();
        loop {
            while inflight.len() < READ_PARALLELISM {
                let Some(s) = todo.next() else { break };
                inflight.push(async move { (s, self.load(s).await) });
            }
            match inflight.next().await {
                Some((s, r)) => {
                    loaded.insert(s, r?);
                }
                None => break,
            }
        }
        let mut out = Vec::with_capacity(len as usize);
        for (stripe, a, b) in pieces {
            match (self.buffered(stripe), parts.get(&stripe)) {
                (Some(Slot::Data(d)), _) => out.extend_from_slice(&d[a..b]),
                (Some(Slot::Hole), _) => out.resize(out.len() + (b - a), 0),
                (None, Some(p)) => out.extend_from_slice(p),
                (None, None) => out.extend_from_slice(&loaded[&stripe][a..b]),
            }
        }
        Ok(out)
    }

    pub async fn write(&mut self, off: u64, data: &[u8]) -> Result<(), ClientError> {
        self.check_writable()?;
        self.check_range(off, data.len() as u64)?;
        let sb = self.sb() as usize;
        let mut src = 0;
        for (stripe, a, b) in self.pieces(off, data.len() as u64) {
            if !matches!(self.dirty.get(&stripe), Some(Slot::Data(_))) {
                // A write covering the whole stripe doesn't need the old
                // contents: take the new bytes as they are.
                if a == 0 && b == sb {
                    self.dirty.insert(stripe, Slot::Data(data[src..src + sb].to_vec()));
                    src += sb;
                    continue;
                }
                let buf = self.load(stripe).await?;
                let buf = std::sync::Arc::try_unwrap(buf).unwrap_or_else(|a| a.as_ref().clone());
                self.dirty.insert(stripe, Slot::Data(buf));
            }
            if let Some(Slot::Data(d)) = self.dirty.get_mut(&stripe) {
                d[a..b].copy_from_slice(&data[src..src + (b - a)]);
            }
            src += b - a;
        }
        let end = off + data.len() as u64;
        if end > self.size {
            self.size = end;
            self.size_dirty = true;
        }
        self.ticket += 1;
        let flush_max = self.data.layout().chunk_size().saturating_sub(64) * WAL_RECORDS_PER_FLUSH;
        if let Some(w) = self.wal.as_mut() {
            if !w.overflow {
                w.pending_bytes += 12 + data.len();
                if w.pending_bytes > flush_max {
                    w.overflow = true; // too big for one record: write back instead
                    w.pending.clear();
                } else {
                    w.pending.push((off, data.to_vec()));
                }
            }
        }
        if self.dirty.len() > self.max_dirty {
            self.writeback().await?;
        }
        Ok(())
    }

    /// Zero a range. Whole stripes become holes (space freed at flush);
    /// partial stripes are written as zeros. Backs NBD TRIM / WRITE_ZEROES.
    pub async fn zero(&mut self, off: u64, len: u64) -> Result<(), ClientError> {
        self.check_writable()?;
        self.check_range(off, len)?;
        let sb = self.sb();
        for (stripe, a, b) in self.pieces(off, len) {
            let stripe_end = ((stripe + 1) * sb).min(self.size);
            let covers_rest = stripe * sb + b as u64 >= stripe_end;
            if a == 0 && (b as u64 == sb || covers_rest) {
                self.dirty.insert(stripe, Slot::Hole);
            } else {
                let zeros = vec![0u8; b - a];
                self.write(stripe * sb + a as u64, &zeros).await?;
            }
        }
        self.ticket += 1;
        if let Some(w) = self.wal.as_mut() {
            w.overflow = true; // holes aren't logged: next flush writes back
            w.pending.clear();
            w.pending_bytes = 0;
        }
        if self.dirty.len() > self.max_dirty {
            self.writeback().await?;
        }
        Ok(())
    }

    /// Change the size (files only) and commit it immediately.
    pub async fn truncate(&mut self, new_size: u64) -> Result<(), ClientError> {
        if !self.growable {
            return Err(ClientError::OutOfRange { off: new_size, len: 0, size: self.size });
        }
        self.wait_batches().await?;
        let sb = self.sb();
        if new_size < self.size {
            let first_gone = new_size.div_ceil(sb);
            self.dirty.retain(|&s, _| s < first_gone);
            // Zero the tail of the new last stripe, so a later extend reads
            // zeros. (Stripes wholly past the end are freed by the commit.)
            if new_size % sb != 0 {
                let last = new_size / sb;
                let mut buf = self.load(last).await?.as_ref().clone();
                buf[(new_size % sb) as usize..].fill(0);
                self.dirty.insert(last, Slot::Data(buf));
            }
        }
        self.size = new_size;
        self.size_dirty = true;
        self.destage().await
    }

    /// Make everything written so far durable. With a write-ahead log this
    /// appends one small record; otherwise (or if logging isn't possible) it
    /// writes the dirty stripes back.
    pub async fn flush(&mut self) -> Result<(), ClientError> {
        let upto = self.ticket;
        loop {
            match self.flush_begin(upto).await? {
                FlushStep::Done => return Ok(()),
                FlushStep::Append(job) => {
                    let job = job.run().await;
                    if let Err(e) = self.flush_end(job) {
                        tracing::warn!(error = %e, "write-ahead log append failed; writing back instead");
                    }
                }
                // Only a caller that released the lock mid-append (the
                // volume session) can leave one running.
                FlushStep::Wait(_) => return Err(ClientError::Meta("flush raced a log append in flight".into())),
            }
        }
    }

    /// Log records appended in the current epoch (tests, metrics).
    pub fn wal_records(&self) -> u64 {
        self.wal.as_ref().map_or(0, |w| w.seq)
    }

    /// Writes accepted so far: `flush_begin(last_ticket())` covers them all.
    pub fn last_ticket(&self) -> u64 {
        self.ticket
    }

    /// Next step towards making every write up to `upto` (a `last_ticket`)
    /// durable. Volume sessions run an `Append` without the cache lock and
    /// finish it with `flush_end`, so concurrent FUA writes and flushes
    /// share one log append per round trip (group commit) instead of each
    /// appending its own record under the exclusive lock.
    ///
    /// Write-back batches are committed first: an append covers the log
    /// pending since the last batch was cut, so it makes writes durable only
    /// once everything cut before is committed. Batches cut while an append
    /// runs are fine: their log mark excludes the records in flight (they
    /// get folded in by a later write-back), and they hold every byte those
    /// records do.
    pub async fn flush_begin(&mut self, upto: u64) -> Result<FlushStep, ClientError> {
        if self.durable >= upto {
            return Ok(FlushStep::Done);
        }
        if self.append.running.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(FlushStep::Wait(self.append.ended.subscribe()));
        }
        let suspects = std::mem::take(&mut *self.append.suspect.lock().unwrap());
        if let Some(w) = self.wal.as_mut() {
            for (epoch, node) in suspects {
                w.avoid.insert(node, Instant::now());
                // Its records are durable (they had their quorum); close it
                // the way a failed append does, so the next append starts an
                // epoch on other nodes once a write-back has folded this one.
                if w.epoch == epoch {
                    w.retire = Some((epoch, w.seq));
                    w.epoch = 0;
                    w.overflow = true;
                }
            }
        }
        if let Some((epoch, last)) = self.append.abandoned.lock().unwrap().take() {
            // Some of its records may exist: never reuse those seqs.
            if let Some(w) = self.wal.as_mut() {
                if w.epoch == epoch {
                    w.retire = Some((epoch, last));
                    w.epoch = 0;
                }
                w.overflow = true;
            }
        }
        self.wait_batches().await?;
        let logable = !self.size_dirty
            && self.wal.as_ref().is_some_and(|w| !w.overflow && w.seq - w.applied < WAL_MAX_RECORDS);
        let pending = self.wal.as_ref().is_some_and(|w| !w.pending.is_empty());
        if !logable {
            // Write back instead; its commit covers every write so far.
            self.destage().await?;
            self.durable = self.durable.max(self.ticket);
            return Ok(FlushStep::Done);
        }
        if !pending {
            // Every write is in committed stripes or in log records already
            // (a failed append would have set `overflow`).
            self.durable = self.durable.max(self.ticket);
            return Ok(FlushStep::Done);
        }
        let ino = self.ino;
        if self.wal.as_ref().is_some_and(|w| w.epoch == 0) {
            let w = self.wal.as_mut().unwrap();
            w.avoid.retain(|_, t| t.elapsed() < WAL_AVOID);
            let avoid: Vec<u32> = w.avoid.keys().copied().collect();
            let nodes: Vec<u32> = self
                .data
                .up_candidates(StripeId { inode: ino, stripe: WAL_STRIPE })
                .into_iter()
                .filter(|n| !avoid.contains(n))
                .take(WAL_COPIES)
                .collect();
            if nodes.len() < WAL_QUORUM {
                // Can't log: write back instead.
                self.wal.as_mut().unwrap().overflow = true;
                return Box::pin(self.flush_begin(upto)).await;
            }
            let inode = self.meta.wal_start_fenced(ino, nodes, self.fence).await?.inode.expect("inode exists");
            let started = inode.wal.expect("wal just started");
            let w = self.wal.as_mut().unwrap();
            (w.epoch, w.nodes, w.seq, w.applied) = (started.epoch, started.nodes, 0, 0);
            w.retire = None; // metadata now points at the new epoch
        }
        let record_max = self.data.layout().chunk_size().saturating_sub(64);
        let w = self.wal.as_mut().unwrap();
        let (epoch, first, nodes) = (w.epoch, w.seq + 1, w.nodes.clone());
        let pending = std::mem::take(&mut w.pending);
        w.pending_bytes = 0;
        // Split into records that each fit one chunk.
        let mut records: Vec<Vec<u8>> = Vec::new();
        let mut batch: Vec<(u64, Vec<u8>)> = Vec::new();
        let mut size = 4;
        for (off, d) in pending {
            if size + 12 + d.len() > record_max && !batch.is_empty() {
                records.push(encode_record(&batch));
                batch.clear();
                size = 4;
            }
            size += 12 + d.len();
            batch.push((off, d));
        }
        records.push(encode_record(&batch));
        if let Some(c) = self.data.cipher(ino) {
            for (k, r) in records.iter_mut().enumerate() {
                *r = seal_record(&c, ino, epoch, first + k as u64, r);
            }
        }
        self.append.running.store(true, std::sync::atomic::Ordering::Release);
        let last = first + records.len() as u64 - 1;
        let guard = JobGuard { state: self.append.clone(), epoch, last, done: false };
        Ok(FlushStep::Append(WalJob { data: self.data.clone(), ino, epoch, first, nodes, records, cut: self.ticket, acks: Vec::new(), guard }))
    }

    /// Record the outcome of an append from `flush_begin`. Each record needs
    /// 2 of its 3 copies; replay stops at the first missing record, so a
    /// crash mid-append leaves a clean prefix. On failure the epoch is
    /// retired and the next flush writes back instead (the appended data
    /// left the pending list, so it must not be logged as if it hadn't).
    pub fn flush_end(&mut self, mut job: WalJob) -> Result<(), ClientError> {
        job.guard.done = true;
        job.guard.state.end();
        let Some(w) = self.wal.as_mut() else { return Ok(()) };
        for (_, node, ok) in &job.acks {
            if !ok {
                w.avoid.insert(*node, Instant::now());
            }
        }
        let last = job.first + job.records.len() as u64 - 1;
        let need = WAL_QUORUM.min(job.nodes.len());
        for k in 0..job.records.len() {
            let acked = job.acks.iter().filter(|(i, _, ok)| *i == k && *ok).count();
            if acked < need {
                if w.epoch == job.epoch {
                    w.retire = Some((job.epoch, last));
                    w.epoch = 0;
                }
                w.overflow = true;
                return Err(ClientError::WriteQuorum { stripe: WAL_STRIPE | job.epoch, acked, needed: need });
            }
        }
        if w.epoch == job.epoch {
            w.seq = w.seq.max(last);
        }
        self.durable = self.durable.max(job.cut);
        Ok(())
    }

    /// The newest buffered copy of a stripe: dirty, or in a write-back
    /// batch still in flight.
    fn buffered(&self, stripe: u64) -> Option<&Slot> {
        self.dirty.get(&stripe).or_else(|| self.batches.iter().rev().find_map(|b| b.slots.get(&stripe)))
    }

    /// Write back every dirty stripe and the size (and fold the log in).
    /// Durable when Ok.
    pub async fn destage(&mut self) -> Result<(), ClientError> {
        if !self.dirty.is_empty() || self.size_dirty {
            self.cut_batch().await;
        }
        self.wait_batches().await
    }

    /// Too much dirty: start writing it back without waiting for it (at
    /// most `max_batches()` in flight), so writers keep going while shards
    /// are written. A flush or destage waits for every batch.
    async fn writeback(&mut self) -> Result<(), ClientError> {
        while self.batches.len() >= max_batches() {
            self.commit_oldest().await?;
        }
        self.cut_batch().await;
        Ok(())
    }

    /// Commit every batch in flight, in order.
    async fn wait_batches(&mut self) -> Result<(), ClientError> {
        while !self.batches.is_empty() {
            self.commit_oldest().await?;
        }
        Ok(())
    }

    /// Move everything dirty (and the size) into a new batch and start
    /// writing its stripes.
    ///
    /// The batch covers log records up to the last one appended: their data
    /// was written to these (or earlier) stripes before the record. An
    /// append starts only with no batch in flight (`flush_begin` commits
    /// them first) and one running isn't counted until it ends, so a batch's
    /// mark never covers data it doesn't hold.
    async fn cut_batch(&mut self) {
        if self.last_refresh.elapsed() > NODE_REFRESH {
            // Pick up node state changes (Down/Out/new nodes) before placing.
            if let Ok(cfg) = self.meta.config().await {
                self.data.update_nodes(&cfg.nodes);
            }
            self.last_refresh = Instant::now();
        }
        let slots = std::sync::Arc::new(std::mem::take(&mut self.dirty));
        let (sb, size, ino) = (self.sb(), self.size, self.ino);
        let wal_mark = self.wal.as_ref().and_then(|w| {
            w.retire.or_else(|| (w.epoch > 0 && w.seq > w.applied).then_some((w.epoch, w.seq)))
        });
        let retiring = self.wal.as_ref().is_some_and(|w| w.retire.is_some());
        if let Some(w) = self.wal.as_mut() {
            // Everything written so far is in a batch now; a flush waits
            // for it, so nothing needs logging until the next write.
            w.pending.clear();
            w.pending_bytes = 0;
            w.overflow = false;
        }
        let size_dirty = std::mem::take(&mut self.size_dirty);

        // New versions for every dirty data stripe (holes need no data), up
        // to `flush_parallelism()` at a time, each on its own task so encoding
        // runs on several cores.
        let (data, all) = (self.data.clone(), slots.clone());
        let task = tokio::spawn(async move {
            let mut written = Vec::with_capacity(all.len());
            let mut stripes = all.keys().copied();
            let mut inflight = tokio::task::JoinSet::new();
            let mut failure = None;
            loop {
                while failure.is_none() && inflight.len() < flush_parallelism() {
                    let Some(stripe) = stripes.next() else { break };
                    let (data, all) = (data.clone(), all.clone());
                    inflight.spawn(async move { write_slot(&data, ino, stripe, &all[&stripe], size, sb).await });
                }
                match inflight.join_next().await {
                    Some(Ok(Ok(w))) => written.push(w),
                    Some(Ok(Err(e))) => failure = failure.or(Some(e)),
                    Some(Err(e)) => std::panic::resume_unwind(e.into_panic()),
                    None => break,
                }
            }
            (written, failure)
        });
        let cut = self.ticket;
        self.batches.push_back(Batch { slots, size, size_dirty, wal_mark, retiring, cut, task });
    }

    /// Wait for the oldest batch's stripes and commit them (the commit
    /// point), then free what they replaced. If its writes or commit fail,
    /// nothing in flight is committed: every batch's data goes back into
    /// the dirty set (newest copy wins) for a retry, and the previous
    /// versions stay intact.
    async fn commit_oldest(&mut self) -> Result<(), ClientError> {
        let Some(Batch { slots, size, size_dirty, wal_mark, retiring, cut, task }) = self.batches.pop_front() else { return Ok(()) };
        let ino = self.ino;
        let (written, failure) = task.await.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()));
        let e = match failure {
            Some(e) => {
                // Versions that did get written are orphans for scrub.
                e
            }
            None => {
                let req = CommitReq { ino, stripes: written.clone(), size: size_dirty.then_some(size), wal: wal_mark, fence: self.fence };
                match self.meta.commit(req).await {
                    Ok(m) => {
                        self.committed(slots, size, wal_mark, retiring, written, m);
                        self.durable = self.durable.max(cut);
                        return Ok(());
                    }
                    // Never delete the versions here. An error doesn't mean
                    // the commit wasn't applied: the reply may have been lost
                    // (leader crash after apply, a partition, the request
                    // timeout), and the client retries timed-out requests, so
                    // even a refusal may answer a retry of an applied one. If
                    // it was applied, the inode points at these versions and
                    // its log mark has released the log records: deleting
                    // them would lose acknowledged writes (durability.md 6a).
                    // Unreferenced, they are orphans the manager collects
                    // after its grace period; the batch is rewritten below.
                    Err(e) => e,
                }
            }
        };
        if matches!(e, ClientError::Fs(owfs_meta::fs::FsError::Stale)) && self.fence.is_some() {
            // Fenced off: another writer holds the lease now. Retrying would
            // never succeed (and must not): drop what's in flight. Whatever
            // was acknowledged is in the log the new writer replayed.
            for b in self.batches.drain(..).collect::<Vec<_>>() {
                let _ = b.task.await; // its versions become orphans
            }
            tracing::error!(ino, "write-back refused: the write lease belongs to another writer now");
            return Err(e);
        }
        // Undo: oldest first, so newer copies overwrite older ones; the
        // current dirty set is newest of all.
        let mut back: BTreeMap<u64, Slot> = BTreeMap::new();
        let mut size_dirty = size_dirty;
        let mut all = vec![slots];
        for b in self.batches.drain(..).collect::<Vec<_>>() {
            let _ = b.task.await; // its versions become orphans
            size_dirty |= b.size_dirty;
            all.push(b.slots);
        }
        for slots in all {
            back.extend(std::sync::Arc::try_unwrap(slots).unwrap_or_else(|a| clone_slots(&a)));
        }
        back.extend(std::mem::take(&mut self.dirty));
        self.dirty = back;
        self.size_dirty |= size_dirty;
        // The log must cover all of it again before the next flush returns.
        if let Some(w) = self.wal.as_mut() {
            w.overflow = true;
            w.pending.clear();
            w.pending_bytes = 0;
        }
        Err(e)
    }

    /// Bookkeeping after a batch's commit.
    fn committed(&mut self, slots: std::sync::Arc<BTreeMap<u64, Slot>>, size: u64, wal_mark: Option<(u64, u64)>, retiring: bool, written: Vec<StripeWrite>, m: owfs_meta::Mutated) {
        let (ino, sb) = (self.ino, self.sb());
        {
            let mut map = self.map.lock().unwrap();
            for w in written {
                if w.version == 0 {
                    map.remove(&w.stripe);
                } else {
                    map.insert(w.stripe, StripeLoc { ino, version: w.version, nodes: w.nodes, tier: None, crcs: w.crcs });
                }
            }
            let first_gone = size.div_ceil(sb);
            map.retain(|&s, _| s < first_gone);
        }

        // Just-written stripes are the freshest copies: keep them for reads.
        // The batch's tasks are done, so the buffers are ours to move.
        {
            let slots = std::sync::Arc::try_unwrap(slots).unwrap_or_else(|a| clone_slots(&a));
            let map = self.map.lock().unwrap();
            let mut clean = self.clean.lock().unwrap();
            for (stripe, slot) in slots {
                if let Slot::Data(buf) = slot {
                    if let Some(l) = map.get(&stripe) {
                        clean.insert((stripe, l.version), std::sync::Arc::new(buf));
                    }
                }
            }
        }

        // The log up to `wal_mark` is now in stripes: its records can go.
        let mut wal_garbage = Vec::new();
        if let Some(w) = self.wal.as_mut() {
            if retiring {
                w.retire = None; // its leftovers are dead now; scrub collects them
            } else if let Some((epoch, seq)) = wal_mark {
                for s in w.applied + 1..=seq {
                    for (replica, &node) in w.nodes.iter().enumerate() {
                        wal_garbage.push((node, wal_chunk(ino, epoch, s, replica)));
                    }
                }
                w.applied = w.applied.max(seq);
            }
        }

        // Garbage-collect replaced versions and applied log records in the
        // background (best effort; scrub catches anything missed).
        let data = self.data.clone();
        tokio::spawn(async move {
            let _ = data.delete_freed(&m.freed).await;
            for (node, c) in wal_garbage {
                data.delete_shard(node, &c).await;
            }
        });
    }
}

impl Drop for StripeCache {
    fn drop(&mut self) {
        // Uncommitted write-back: its versions are orphans for scrub.
        for b in &self.batches {
            b.task.abort();
        }
    }
}

fn clone_slots(m: &BTreeMap<u64, Slot>) -> BTreeMap<u64, Slot> {
    m.iter()
        .map(|(&k, v)| {
            (
                k,
                match v {
                    Slot::Data(d) => Slot::Data(d.clone()),
                    Slot::Hole => Slot::Hole,
                },
            )
        })
        .collect()
}

/// Store one dirty slot as a new version (version 0 for holes).
async fn write_slot(data: &Client, ino: u64, stripe: u64, slot: &Slot, size: u64, sb: u64) -> Result<StripeWrite, ClientError> {
    let hole = StripeWrite { stripe, version: 0, nodes: vec![], crcs: vec![] };
    match slot {
        Slot::Hole => Ok(hole),
        Slot::Data(buf) => {
            let len = size.saturating_sub(stripe * sb).min(sb) as usize;
            if len == 0 {
                return Ok(hole); // beyond EOF after a truncate
            }
            let version = data.new_version_for(ino); // carries the key generation if encrypted
            let (nodes, crcs) = data.write_stripe_crc(ino, stripe, version, &buf[..len]).await?;
            Ok(StripeWrite { stripe, version, nodes, crcs })
        }
    }
}

#[cfg(test)]
mod wal_format_tests {
    use super::*;

    #[test]
    fn wal_records_are_versioned() {
        let e = vec![(4096u64, vec![1u8, 2, 3]), (0, vec![9; 10])];
        let b = encode_record(&e);
        assert_eq!(&b[0..4], WAL_MAGIC);
        assert_eq!(decode_record(&b), WalDecode::Ok(e.clone()));
        // Headerless records from before versioning still decode.
        assert_eq!(decode_record(&b[8..]), WalDecode::Ok(e.clone()));
        // Newer version or unknown flag: refused, never misread.
        let mut v2 = b.clone();
        v2[4..6].copy_from_slice(&2u16.to_le_bytes());
        assert_eq!(decode_record(&v2), WalDecode::TooNew);
        let mut flagged = b.clone();
        flagged[6..8].copy_from_slice(&2u16.to_le_bytes());
        assert_eq!(decode_record(&flagged), WalDecode::TooNew);
        // Truncated: bad (a torn record ends the log).
        assert_eq!(decode_record(&b[..b.len() - 1]), WalDecode::Bad);
    }

    #[test]
    fn encrypted_wal_records() {
        let mut k = vec![0u8; 64];
        k.iter_mut().enumerate().for_each(|(i, x)| *x = i as u8);
        let c = owfs_crypt::VolumeCipher::new(owfs_crypt::FORMAT, [(1, zeroize_vec(k))]).unwrap();
        let e = vec![(4096u64, b"secret bytes".to_vec())];
        let sealed = seal_record(&c, 7, 2, 5, &encode_record(&e));
        assert_eq!(u16::from_le_bytes([sealed[6], sealed[7]]), WAL_ENCRYPTED);
        assert!(!sealed.windows(6).any(|w| w == b"secret"));
        let aad = wal_aad(7, 2, 5);
        assert_eq!(decode_record_with(&sealed, Some((&c, &aad))), WalDecode::Ok(e));
        // No key: an error, never "end of log" (that would drop acked writes).
        assert_eq!(decode_record(&sealed), WalDecode::NoKey);
        // Another record's place, or a flipped bit: fails authentication.
        assert_eq!(decode_record_with(&sealed, Some((&c, &wal_aad(7, 2, 6)))), WalDecode::Bad);
        let mut bad = sealed.clone();
        bad[20] ^= 1;
        assert_eq!(decode_record_with(&bad, Some((&c, &aad))), WalDecode::Bad);
    }

    fn zeroize_vec(v: Vec<u8>) -> owfs_crypt::zeroize::Zeroizing<Vec<u8>> {
        owfs_crypt::zeroize::Zeroizing::new(v)
    }
}
