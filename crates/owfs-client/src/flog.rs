//! File logs: segment logs that clients pack file blocks into (P3,
//! docs/design-posixfs.md §3).
//!
//! A `FileLog` is one client's writer for one file log: it holds the log's
//! write lease (renewed in the background), opens epochs, and appends
//! segments holding blocks of any number of files. It returns where each
//! run landed; the caller commits those runs per file with `FileWrite`.
//! Readers don't need a `FileLog`: [`read_runs`] goes from a file's extents
//! straight to the chunk servers (range reads; degraded reads decode).
//!
//! Segment format: the usual segment (summary first, then data slots, row
//! by row over `k` shards, `m` parity), summary v2 with
//! `FEAT_FILE_ENTRIES`: each run is `(file block, count, 0)` +
//! `(file inode, 0)`. Every shard is stored, empty ones as zero-length
//! chunks, so repair and scrub treat file logs like any segment log.
//!
//! A segment counts as written when all `k + m` shards are durable; any
//! failure abandons the epoch (sealed at its last good segment) and the
//! segment is written again in a new one that avoids the failed nodes.
//!
//! Encrypted logs (`Inode.crypt`, `LEVEL_FILE_CRYPT`): as encrypted segment
//! volumes, each epoch names the key generation it is written with
//! (`EpochStart.key_gen`) and data slots are AES-XTS ciphertext, tweaked by
//! (log, `SEG_STRIPE | epoch`, segment, slot). Slots are written once, so
//! tweaks never repeat. Summaries stay plaintext (file inodes and block
//! numbers, no data or tags). The cleaner reads (decrypts) and appends
//! (encrypts with the current generation), so cleaning an old-generation
//! epoch rekeys its live data.

use crate::meta::MetaClient;
use crate::seglog::{encode_segment_parts, fetch_segment_on, seg_chunk, summary_blocks, BLOCK, ENTRY, FEAT_FILE_ENTRIES, KIND_DATA, SUM_HDR, SUM_MAGIC};
use crate::{Client, ClientError};
use owfs_core::StripeId;
use owfs_meta::files_api::FileRelocateReq;
use owfs_crypt::{Family, VolumeCipher};
use owfs_meta::fs::{FExt, FMove, FsError, LiveRun, VolCrypt, NO_NODE, SEG_STRIPE};
use futures::stream::{FuturesUnordered, StreamExt};
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// Segments per epoch before a new one (and a new node set).
pub const SEGS_PER_EPOCH: u64 = 256;
/// Rows of a segment: one shard is at most one chunk of the log's layout,
/// as for segment volumes (1 MiB chunks: 256 rows, 4 MiB of data at 4+2).
fn rows(l: &owfs_meta::fs::Layout) -> usize {
    (l.chunk_size as usize / BLOCK).max(2)
}
const WRITE_ATTEMPTS: usize = 4;
/// Nodes that failed a write are skipped for new epochs this long.
const AVOID: Duration = Duration::from_secs(15);

/// One run to append: `blocks` (whole 4 KiB blocks) of file `ino` from
/// file block `blk`.
#[derive(Debug, Clone, Copy)]
pub struct Run<'a> {
    pub ino: u64,
    pub blk: u64,
    pub blocks: &'a [u8],
}

struct Epoch {
    epoch: u64,
    /// Key generation its data is encrypted with (encrypted logs).
    gen: Option<u8>,
    nodes: Vec<u32>,
    /// Last segment written (0: none yet).
    last: u64,
    /// Don't append here any more; the next epoch seals this one at `last`
    /// (the previous writer's epoch of an adopted log, or one a write failed in).
    foreign: bool,
}

pub struct FileLog {
    meta: MetaClient,
    data: Client,
    ino: u64,
    holder: String,
    fence: Option<u64>,
    k: usize,
    m: usize,
    /// Rows per segment.
    rows: usize,
    /// Encrypted log: its keys (as of the last epoch start) and cipher.
    crypt: StdMutex<Option<(VolCrypt, Arc<VolumeCipher>)>>,
    state: Mutex<Option<Epoch>>,
    avoid: StdMutex<HashMap<u32, Instant>>,
    /// Epochs the cleaner freed: (when, epoch, last segment, nodes); their
    /// chunks go after the readers' grace period.
    doomed: StdMutex<Vec<(Instant, u64, u64, Vec<u32>)>>,
    renew: tokio::task::JoinHandle<()>,
}

impl Drop for FileLog {
    fn drop(&mut self) {
        self.renew.abort();
    }
}

impl FileLog {
    /// Become the writer of a file log of filesystem `fs`: adopt an idle one
    /// (its lease free), else create one. `holder` names this client.
    /// `crypt`: an encrypted log, created with these keys (adopted logs
    /// must be encrypted too, with their own keys); None: a plaintext log.
    pub async fn open(meta: MetaClient, data: Client, fs: u32, holder: &str, crypt: Option<VolCrypt>) -> Result<Self, ClientError> {
        for log in meta.flogs(fs).await? {
            // Plaintext and encrypted logs never mix.
            if meta.inode(log).await.is_ok_and(|i| i.crypt.is_some() == crypt.is_some()) {
                if let Ok(r) = meta.lease_acquire(log, holder, false).await {
                    return Self::start(meta, data, log, holder, r.gen).await;
                }
            }
        }
        let log = meta.flog_create(fs, crypt).await?.inode.ok_or_else(|| ClientError::Meta("flog create returned no inode".into()))?.ino;
        let r = Self::acquire_new(&meta, log, holder).await?;
        Self::start(meta, data, log, holder, r).await
    }

    /// A brand-new log right after a metadata failover may still be in the
    /// lease grace period: retry a little.
    async fn acquire_new(meta: &MetaClient, log: u64, holder: &str) -> Result<Option<u64>, ClientError> {
        let deadline = Instant::now() + Duration::from_secs(15); // one lease TTL + slack
        loop {
            match meta.lease_acquire(log, holder, false).await {
                Ok(r) => return Ok(r.gen),
                Err(ClientError::Fs(FsError::Busy)) if Instant::now() < deadline => tokio::time::sleep(Duration::from_millis(250)).await,
                Err(e) => return Err(e),
            }
        }
    }

    async fn start(meta: MetaClient, data: Client, ino: u64, holder: &str, fence: Option<u64>) -> Result<Self, ClientError> {
        let inode = meta.inode(ino).await?;
        let l = inode.layout.ok_or_else(|| ClientError::Meta(format!("file log {ino} has no layout")))?;
        let crypt = match &inode.crypt {
            Some(c) => Some((c.clone(), crate::crypt::cipher(&meta, ino, c).await?)),
            None => None,
        };
        // An adopted log: its newest epoch is sealed by our first one, at
        // the last segment that decodes (segments are contiguous from 1,
        // and all k + m shards of each are written before the next, so a
        // binary search finds it). Repair and the cleaner need it sealed.
        let mut state = None;
        if let Some(log) = &inode.seg {
            if let Some((e, nodes)) = log.epochs.last() {
                if log.sealed(*e).is_none() {
                    let (k, m) = (l.data as usize, l.parity as usize);
                    let decodes = |seg: u64| {
                        let (data, nodes) = (&data, nodes.clone());
                        async move { fetch_segment_on(data, ino, k, m, *e, seg, &nodes, None).await.is_some() }
                    };
                    let (mut lo, mut hi) = (0u64, SEGS_PER_EPOCH); // lo decodes (0 = none), hi+1 doesn't
                    if !decodes(1).await {
                        hi = 0;
                    }
                    while lo < hi {
                        let mid = (lo + hi).div_ceil(2);
                        if decodes(mid).await {
                            lo = mid;
                        } else {
                            hi = mid - 1;
                        }
                    }
                    state = Some(Epoch { epoch: *e, gen: log.key_gen(*e), nodes: nodes.clone(), last: lo, foreign: true });
                }
            }
        }
        let (m2, h) = (meta.clone(), holder.to_string());
        let renew = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(3)).await;
                if let Err(e) = m2.lease_acquire(ino, &h, true).await {
                    tracing::warn!(log = ino, error = %e, "file log lease renewal failed");
                }
            }
        });
        Ok(Self {
            meta,
            data,
            ino,
            holder: holder.to_string(),
            fence,
            k: l.data as usize,
            m: l.parity as usize,
            rows: rows(&l),
            crypt: StdMutex::new(crypt),
            state: Mutex::new(state),
            avoid: StdMutex::new(HashMap::new()),
            doomed: StdMutex::new(Vec::new()),
            renew,
        })
    }

    pub fn ino(&self) -> u64 {
        self.ino
    }

    /// Most data blocks one `append` takes (the rest is the caller's to split).
    pub fn max_blocks(&self) -> usize {
        (self.k * self.rows).saturating_sub(5)
    }

    /// Data blocks one segment holds alongside the summary of `runs` runs.
    pub fn capacity(&self, runs: usize) -> usize {
        (self.k * self.rows).saturating_sub(summary_blocks(runs * 2, 0))
    }

    /// Cleaner (design §3.4): for up to `max_victims` sealed epochs (not
    /// the one being written, not the newest) whose live fraction is below
    /// `below`, emptiest first: copy their live runs into new segments,
    /// sorted by (file, block) so files get contiguous again, move each
    /// file's runs with a conditional `FileRelocate`, and free the epoch
    /// once nothing points into it. Chunks of freed epochs are deleted by a
    /// later call after `grace` (readers that still hold the old extents
    /// get ESTALE and re-fetch the file's map). Returns (epochs freed,
    /// blocks moved). Runs rewritten meanwhile just leave a dead copy; an
    /// epoch still live afterwards waits for the next pass.
    pub async fn clean(&self, max_victims: usize, below: f64, grace: Duration) -> Result<(usize, u64), ClientError> {
        self.purge(grace).await;
        let seg = self.meta.inode(self.ino).await?.seg.unwrap_or_default();
        let current = self.state.lock().await.as_ref().map(|e| e.epoch);
        let newest = seg.epochs.last().map(|e| e.0);
        let usage: HashMap<u64, u64> = self.meta.flog_usage(self.ino).await?.into_iter().collect();
        let per_seg = (self.k * self.rows) as u64;
        let mut victims: Vec<(f64, u64, u64, Vec<u32>)> = seg
            .epochs
            .iter()
            .filter(|(e, _)| Some(*e) != current && Some(*e) != newest)
            .filter_map(|(e, nodes)| {
                let last = seg.sealed(*e)?;
                let cap = last * per_seg;
                let live = usage.get(e).copied().unwrap_or(0);
                let frac = if cap == 0 { 0.0 } else { live as f64 / cap as f64 };
                (frac < below).then(|| (frac, *e, last, nodes.clone()))
            })
            .collect();
        victims.sort_by(|a, b| a.0.total_cmp(&b.0));
        victims.truncate(max_victims);
        let (mut freed, mut moved) = (0, 0u64);
        for (_, e, last, nodes) in victims {
            let mut live = self.meta.flog_live(self.ino, e).await?;
            live.sort_by_key(|l| (l.ino, l.blk));
            moved += self.relocate(&live).await?;
            match self.meta.epoch_free(self.ino, e).await {
                Ok(()) => {
                    self.doomed.lock().unwrap().push((Instant::now(), e, last, nodes));
                    freed += 1;
                }
                // Still referenced (a run split by a concurrent write): later.
                Err(ClientError::Fs(FsError::Busy)) => {}
                Err(err) => return Err(err),
            }
        }
        if freed > 0 || moved > 0 {
            tracing::info!(log = self.ino, freed, moved, "file log cleaner pass");
        }
        Ok((freed, moved))
    }

    /// Copy `live` runs into new segments and point their files there.
    async fn relocate(&self, live: &[LiveRun]) -> Result<u64, ClientError> {
        let epochs = EpochCache::new();
        let mut moved = 0;
        let mut i = 0;
        while i < live.len() {
            // As many runs as one segment holds.
            let (mut j, mut blocks) = (i, 0usize);
            while j < live.len() && blocks + live[j].ext.len as usize <= self.capacity(j - i + 1) {
                blocks += live[j].ext.len as usize;
                j += 1;
            }
            if j == i {
                j = i + 1; // can't happen (a run came from one segment); append reports it
            }
            let batch = &live[i..j];
            let datas = futures::future::try_join_all(batch.iter().map(|l| read_run(&self.meta, &self.data, &epochs, l.ext))).await?;
            let runs: Vec<Run> = batch.iter().zip(&datas).map(|(l, d)| Run { ino: l.ino, blk: l.blk, blocks: d }).collect();
            let exts = self.append(&runs).await?;
            let mut by_file: HashMap<u64, Vec<FMove>> = HashMap::new();
            for (l, new) in batch.iter().zip(exts) {
                by_file.entry(l.ino).or_default().push(FMove { blk: l.blk, old: l.ext, new });
            }
            for (ino, moves) in by_file {
                match self.meta.file_relocate(&FileRelocateReq { ino, log: self.ino, moves }).await {
                    Ok(_) | Err(ClientError::Fs(FsError::NotFound)) => {} // deleted meanwhile
                    Err(e) => return Err(e),
                }
            }
            moved += blocks as u64;
            i = j;
        }
        Ok(moved)
    }

    /// Delete the chunks of freed epochs whose grace period is over (best
    /// effort; scrub collects anything left as orphans).
    async fn purge(&self, grace: Duration) {
        let due: Vec<_> = {
            let mut d = self.doomed.lock().unwrap();
            let (due, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut *d).into_iter().partition(|x| x.0.elapsed() >= grace);
            *d = keep;
            due
        };
        for (_, e, last, nodes) in due {
            let mut dels = FuturesUnordered::new();
            for seg in 1..=last {
                for (i, &n) in nodes.iter().enumerate() {
                    if n != NO_NODE {
                        let c = seg_chunk(self.ino, e, seg, i);
                        let data = &self.data;
                        dels.push(async move { data.delete_shard(n, &c).await });
                    }
                    while dels.len() >= 64 {
                        dels.next().await;
                    }
                }
            }
            while dels.next().await.is_some() {}
        }
    }

    /// Give the log up (it stays for another client to adopt).
    pub async fn close(self) {
        self.renew.abort();
        let _ = self.meta.lease_release(self.ino, &self.holder).await;
    }

    /// Append one segment holding `runs`; returns each run's location, in
    /// order. Durable on every shard when it returns.
    pub async fn append(&self, runs: &[Run<'_>]) -> Result<Vec<FExt>, ClientError> {
        let blocks: usize = runs.iter().map(|r| r.blocks.len() / BLOCK).sum();
        if runs.iter().any(|r| r.blocks.is_empty() || r.blocks.len() % BLOCK != 0) {
            return Err(ClientError::Meta("file log runs must be whole, non-empty 4 KiB blocks".into()));
        }
        let sum_blocks = summary_blocks(runs.len() * 2, 0);
        if blocks + sum_blocks > self.k * self.rows {
            return Err(ClientError::Meta(format!("{blocks} blocks don't fit one segment")));
        }
        let mut st = self.state.lock().await;
        let mut last_err = None;
        for attempt in 0..WRITE_ATTEMPTS {
            if st.as_ref().is_none_or(|e| e.foreign || e.last >= SEGS_PER_EPOCH) {
                *st = Some(self.new_epoch(st.as_ref()).await?);
            }
            let ep = st.as_mut().unwrap();
            let seg = ep.last + 1;
            let summary = encode_file_summary(self.ino, ep.epoch, seg, runs, sum_blocks, blocks);
            let mut parts: Vec<&[u8]> = vec![&summary];
            // Encrypted log: the data slots as ciphertext (a copy; the
            // caller's blocks stay plaintext).
            let sealed: Vec<u8>;
            match ep.gen {
                Some(g) => {
                    let c = self.cipher()?;
                    let mut buf: Vec<u8> = runs.iter().flat_map(|r| r.blocks.iter().copied()).collect();
                    c.encrypt_blocks(g, family(self.ino, ep.epoch, seg), sum_blocks as u32, &mut buf).map_err(|e| ClientError::Crypt(e.to_string()))?;
                    sealed = buf;
                    parts.push(&sealed);
                }
                None => parts.extend(runs.iter().map(|r| r.blocks)),
            }
            let shards = encode_segment_parts(self.k, self.m, &parts)?;
            let puts = shards.into_iter().enumerate().map(|(i, sh)| {
                let node = ep.nodes[i];
                let c = seg_chunk(self.ino, ep.epoch, seg, i);
                async move { (node, node != NO_NODE && self.data.put_shard(node, &c, sh).await) }
            });
            let results = futures::future::join_all(puts).await;
            let failed: Vec<u32> = results.iter().filter(|(_, ok)| !ok).map(|(n, _)| *n).collect();
            if failed.is_empty() {
                ep.last = seg;
                let mut slot = sum_blocks as u32;
                return Ok(runs
                    .iter()
                    .map(|r| {
                        let len = (r.blocks.len() / BLOCK) as u32;
                        let e = FExt { len, log: self.ino, epoch: ep.epoch, seg, slot };
                        slot += len;
                        e
                    })
                    .collect());
            }
            // Abandon the epoch; the next attempt opens one avoiding these.
            let now = Instant::now();
            self.avoid.lock().unwrap().extend(failed.iter().filter(|&&n| n != NO_NODE).map(|&n| (n, now)));
            tracing::warn!(log = self.ino, epoch = ep.epoch, ?failed, attempt, "file log segment write failed; new epoch");
            ep.foreign = true; // leave it: sealed at its last good segment
            last_err = Some(ClientError::Meta(format!("segment write failed on nodes {failed:?}")));
            tokio::time::sleep(Duration::from_millis(100 << attempt)).await;
        }
        Err(last_err.unwrap())
    }

    /// Open the next epoch on k + m up nodes (failure domains spread by the
    /// candidate order), sealing the previous one at its last segment.
    async fn new_epoch(&self, prev: Option<&Epoch>) -> Result<Epoch, ClientError> {
        let width = self.k + self.m;
        let next = prev.map_or(0, |e| e.epoch) + 1;
        let avoid: Vec<u32> = {
            let mut a = self.avoid.lock().unwrap();
            a.retain(|_, t| t.elapsed() < AVOID);
            a.keys().copied().collect()
        };
        let mut nodes: Vec<u32> = self.data.up_candidates(StripeId { inode: self.ino, stripe: SEG_STRIPE | next }).into_iter().filter(|n| !avoid.contains(n)).collect();
        nodes.truncate(width);
        if nodes.len() < width {
            return Err(ClientError::Meta(format!("file log {}: {} usable nodes, need {width}", self.ino, nodes.len())));
        }
        // Seal the epoch we leave (even an empty one: sealed epochs are what
        // repair rebuilds and the cleaner may free).
        let seal = prev.map(|e| (e.epoch, e.last.min(SEGS_PER_EPOCH)));
        // Encrypted log: the epoch uses the newest key generation. Keys may
        // have been rotated since we looked (ESTALE: the generation we know
        // was dropped): reload them first, and on a refusal.
        self.reload_keys().await?;
        let mut retried = false;
        let m = loop {
            let key_gen = self.crypt.lock().unwrap().as_ref().map(|(_, c)| c.current());
            match self.meta.epoch_start_fenced(self.ino, nodes.clone(), seal, self.fence, key_gen).await {
                Err(ClientError::Fs(FsError::Stale)) if key_gen.is_some() && !retried => {
                    retried = true;
                    self.reload_keys().await?;
                }
                r => break r?,
            }
        };
        let log = m.inode.and_then(|i| i.seg).ok_or_else(|| ClientError::Meta("epoch start returned no log".into()))?;
        let (epoch, nodes) = log.epochs.last().cloned().ok_or_else(|| ClientError::Meta("no epoch".into()))?;
        Ok(Epoch { epoch, gen: log.key_gen(epoch), nodes, last: 0, foreign: false })
    }

    /// The log's cipher (encrypted logs only).
    fn cipher(&self) -> Result<Arc<VolumeCipher>, ClientError> {
        self.crypt.lock().unwrap().as_ref().map(|(_, c)| c.clone()).ok_or_else(|| ClientError::Crypt(format!("file log {} has no keys", self.ino)))
    }

    /// Pick up rotated keys: the filesystem's key was rotated (derived
    /// keys: add a generation under its newest key, so new epochs use it),
    /// or someone else changed the log's keys.
    async fn reload_keys(&self) -> Result<(), ClientError> {
        let Some(known) = self.crypt.lock().unwrap().as_ref().map(|(c, _)| c.clone()) else { return Ok(()) };
        let mut now = self.meta.inode(self.ino).await?.crypt.ok_or_else(|| ClientError::Crypt(format!("file log {} lost its keys", self.ino)))?;
        if now.keys.iter().all(|k| k.provider == crate::crypt::DERIVED) {
            let want = crate::crypt::derived_rotate(&self.meta, owfs_meta::tenancy::fs_of(self.ino), &now).await?;
            if want != now {
                match self.meta.set_volume_keys(self.ino, now.gens(), want.clone()).await {
                    Ok(_) => now = want,
                    // Changed meanwhile: the next epoch start looks again.
                    Err(ClientError::Fs(FsError::Stale)) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        if now != known {
            let c = crate::crypt::cipher(&self.meta, self.ino, &now).await?;
            *self.crypt.lock().unwrap() = Some((now, c));
        }
        Ok(())
    }
}

/// The tweak family of a file-log segment: the identity of its chunks
/// (`SEG_STRIPE | epoch`, version = segment), as for segment volumes.
fn family(log: u64, epoch: u64, seg: u64) -> Family {
    Family { ino: log, stripe: SEG_STRIPE | epoch, version: seg }
}

/// The summary of a file-log segment (v2, `FEAT_FILE_ENTRIES`).
fn encode_file_summary(log: u64, epoch: u64, seg: u64, runs: &[Run<'_>], sum_blocks: usize, data_blocks: usize) -> Vec<u8> {
    let mut b = vec![0u8; sum_blocks * BLOCK];
    b[0..4].copy_from_slice(SUM_MAGIC);
    b[4] = 2;
    b[5] = KIND_DATA;
    b[6..8].copy_from_slice(&FEAT_FILE_ENTRIES.to_le_bytes());
    b[8..16].copy_from_slice(&log.to_le_bytes());
    b[16..24].copy_from_slice(&epoch.to_le_bytes());
    b[24..32].copy_from_slice(&seg.to_le_bytes());
    b[32..36].copy_from_slice(&((sum_blocks + data_blocks) as u32).to_le_bytes());
    b[36..40].copy_from_slice(&(sum_blocks as u32).to_le_bytes());
    b[40..44].copy_from_slice(&((runs.len() * 2) as u32).to_le_bytes());
    let mut o = SUM_HDR;
    for r in runs {
        b[o..o + 8].copy_from_slice(&r.blk.to_le_bytes());
        b[o + 8..o + 12].copy_from_slice(&((r.blocks.len() / BLOCK) as u32).to_le_bytes());
        b[o + 16..o + 24].copy_from_slice(&r.ino.to_le_bytes());
        o += 2 * ENTRY;
    }
    let c = crc32c::crc32c(&b);
    b[60..64].copy_from_slice(&c.to_le_bytes());
    b
}

/// Where a file log's epochs live: epoch -> nodes, cached per log; refreshed
/// when an epoch isn't known (new, or moved by repair/rebalance). For an
/// encrypted log also its cipher and each epoch's key generation.
#[derive(Default)]
pub struct EpochCache {
    logs: StdMutex<HashMap<u64, LogView>>,
}

#[derive(Clone)]
struct LogView {
    k: usize,
    m: usize,
    epochs: HashMap<u64, Vec<u32>>,
    keys: HashMap<u64, u8>,
    crypt: Option<(VolCrypt, Arc<VolumeCipher>)>,
}

/// Where one epoch is, and how to decrypt it (None: plaintext).
struct EpochView {
    k: usize,
    m: usize,
    nodes: Vec<u32>,
    open: Option<(Arc<VolumeCipher>, u8)>,
}

impl EpochCache {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    async fn epoch(&self, meta: &MetaClient, log: u64, epoch: u64, refresh: bool) -> Result<EpochView, ClientError> {
        let view = |v: &LogView| -> Option<Result<EpochView, ClientError>> {
            let nodes = v.epochs.get(&epoch)?.clone();
            let open = match &v.crypt {
                None => None,
                Some((_, c)) => match v.keys.get(&epoch) {
                    Some(&g) if c.has(g) => Some((c.clone(), g)),
                    _ => return None, // a generation we don't know yet: refresh
                },
            };
            Some(Ok(EpochView { k: v.k, m: v.m, nodes, open }))
        };
        let old = self.logs.lock().unwrap().get(&log).cloned();
        if !refresh {
            if let Some(r) = old.as_ref().and_then(view) {
                return r;
            }
        }
        let i = meta.inode(log).await?;
        let l = i.layout.ok_or_else(|| ClientError::Meta(format!("file log {log} has no layout")))?;
        let crypt = match i.crypt {
            None => None,
            // Reuse the cipher unless the keys changed (rotation).
            Some(c) => match old.and_then(|o| o.crypt).filter(|(k, _)| *k == c) {
                Some(kc) => Some(kc),
                None => {
                    let cipher = crate::crypt::cipher(meta, log, &c).await?;
                    Some((c, cipher))
                }
            },
        };
        let seg = i.seg.unwrap_or_default();
        let v = LogView {
            k: l.data as usize,
            m: l.parity as usize,
            keys: seg.epoch_keys.iter().copied().collect(),
            epochs: seg.epochs.into_iter().collect(),
            crypt,
        };
        let r = view(&v);
        self.logs.lock().unwrap().insert(log, v);
        match r {
            Some(r) => r,
            None if self.logs.lock().unwrap().get(&log).is_some_and(|v| v.epochs.contains_key(&epoch)) => {
                Err(ClientError::Crypt(format!("file log {log} epoch {epoch}: no key for its generation")))
            }
            None => Err(ClientError::Fs(FsError::Stale)),
        }
    }
}

/// Read the blocks of `ext` (a run in a file log): range reads of exactly
/// those slots, per shard; if any fails, decode the whole segment. ESTALE
/// if its epoch is gone (the cleaner moved it: re-fetch the file's map).
/// Encrypted logs: decrypted here (callers always get plaintext).
pub async fn read_run(meta: &MetaClient, data: &Client, epochs: &EpochCache, ext: FExt) -> Result<Vec<u8>, ClientError> {
    for refresh in [false, true] {
        let ev = match epochs.epoch(meta, ext.log, ext.epoch, refresh).await {
            Ok(x) => x,
            Err(ClientError::Fs(FsError::Stale)) if !refresh => continue,
            Err(e) => return Err(e),
        };
        let (k, m, nodes) = (ev.k, ev.m, &ev.nodes);
        let mut out = match read_slots(data, ext, k, nodes).await {
            Some(out) => out,
            // Degraded (or the epoch moved under us): whole-segment decode.
            None => match fetch_segment_on(data, ext.log, k, m, ext.epoch, ext.seg, nodes, None).await {
                Some(d) => {
                    let mut out = Vec::with_capacity(ext.len as usize * BLOCK);
                    for s in ext.slot..ext.slot + ext.len {
                        out.extend_from_slice(d.slot(s as usize));
                    }
                    out
                }
                None => continue,
            },
        };
        if let Some((c, g)) = &ev.open {
            c.decrypt_blocks(*g, family(ext.log, ext.epoch, ext.seg), ext.slot, &mut out).map_err(|e| ClientError::Crypt(e.to_string()))?;
        }
        return Ok(out);
    }
    Err(ClientError::Meta(format!("file log {} epoch {} segment {}: unreadable", ext.log, ext.epoch, ext.seg)))
}

/// The slots of `ext` straight from their data shards (one range read per
/// shard). None if any read fails or comes back short.
async fn read_slots(data: &Client, ext: FExt, k: usize, nodes: &[u32]) -> Option<Vec<u8>> {
    let (first, last) = (ext.slot as usize, (ext.slot + ext.len - 1) as usize);
    // Per data shard: the rows of the run it holds.
    let reads = (0..k).filter_map(|sh| {
        let rows: Vec<usize> = (first..=last).filter(|s| s % k == sh).map(|s| s / k).collect();
        let (r0, r1) = (*rows.first()?, *rows.last()?);
        Some((sh, r0, r1))
    });
    let fetched = futures::future::join_all(reads.map(|(sh, r0, r1)| async move {
        let node = *nodes.get(sh)?;
        if node == NO_NODE {
            return None;
        }
        let c = seg_chunk(ext.log, ext.epoch, ext.seg, sh);
        let body = data.get_shard_range(node, &c, r0 as u32, (r1 - r0 + 1) as u32).await?;
        let bytes = body.into_vec();
        (bytes.len() == (r1 - r0 + 1) * BLOCK).then_some((sh, r0, bytes))
    }))
    .await;
    let mut by_shard: HashMap<usize, (usize, Vec<u8>)> = HashMap::new();
    for f in fetched {
        let (sh, r0, b) = f?;
        by_shard.insert(sh, (r0, b));
    }
    let mut out = Vec::with_capacity(ext.len as usize * BLOCK);
    for s in first..=last {
        let (r0, b) = by_shard.get(&(s % k))?;
        let o = (s / k - r0) * BLOCK;
        out.extend_from_slice(&b[o..o + BLOCK]);
    }
    Some(out)
}
