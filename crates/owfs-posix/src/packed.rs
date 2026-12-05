//! Packed files (docs/design-posixfs.md §3): a file's blocks live in this
//! client's shared file log, its extents in metadata.
//!
//! - [`Packer`] (one per `PosixFs`): holds a file log per filesystem and
//!   writes the dirty blocks of every file flushing at the same time into
//!   shared segments (group commit: whoever gets the turn writes everything
//!   queued, so concurrent flushes of many small files share segments).
//! - [`PackedFile`]: one open file's buffered blocks (4 KiB, partial blocks
//!   read-modify-written) and its extent map, kept in step with what this
//!   client commits; other clients' writes are picked up by revalidation
//!   (change counter / cache grants), as for striped files.
//! - [`FileData`]: an open file is striped (the old layout, kept for files
//!   that already have stripes, encrypted files, volumes) or packed.

use crate::{Errno, Result};
use owfs_client::cache::StripeCache;
use owfs_client::flog::{read_run, EpochCache, FileLog, Run};
use owfs_client::meta::MetaClient;
use owfs_client::Client;
use owfs_meta::files_api::FileWriteReq;
use owfs_meta::fs::{FExt, Inode};
use owfs_meta::posix_api::PosixReq;
use owfs_meta::tenancy::fs_of;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::sync::{oneshot, Mutex};

const B: u64 = 4096;
const BU: usize = 4096;

/// Dirty blocks buffered per packed file before it writes back (8 MiB).
pub const PACKED_MAX_DIRTY: usize = 2048;
/// How often the cleaner looks at this client's file logs.
const CLEAN_EVERY: std::time::Duration = std::time::Duration::from_secs(30);
/// Epochs below this live fraction get cleaned.
const CLEAN_BELOW: f64 = 0.5;
/// Freed epochs' chunks are deleted after this (readers holding old
/// extents re-fetch the map on ESTALE well within it).
const CLEAN_GRACE: std::time::Duration = std::time::Duration::from_secs(60);
/// How long a filesystem's "may pack" answer is reused (it changes only
/// when someone turns `encrypt_new` on or off).
const PACKS_TTL: std::time::Duration = std::time::Duration::from_secs(30);

/// Runs of a file to store: (file block, whole blocks).
type Runs = Vec<(u64, Vec<u8>)>;
/// Where they went: the log and (file block, extent) per stored piece.
type Placed = (u64, Vec<(u64, FExt)>);

struct Pending {
    ino: u64,
    runs: Runs,
    tx: oneshot::Sender<Result<Placed>>,
}

pub(crate) struct Packer {
    meta: MetaClient,
    data: Client,
    epochs: Arc<EpochCache>,
    holder: String,
    logs: Mutex<HashMap<u32, Arc<FileLog>>>,
    queue: StdMutex<Vec<Pending>>,
    /// Held while writing a batch: callers queue up behind it.
    turn: Mutex<()>,
    /// Per filesystem: may its new files be packed, and when we asked.
    packs_cache: StdMutex<HashMap<u32, (std::time::Instant, bool)>>,
}

impl Packer {
    pub(crate) fn new(meta: MetaClient, data: Client, holder: String) -> Arc<Self> {
        let p = Arc::new(Self {
            meta,
            data,
            epochs: EpochCache::new(),
            holder,
            logs: Mutex::new(HashMap::new()),
            queue: StdMutex::new(Vec::new()),
            turn: Mutex::new(()),
            packs_cache: StdMutex::new(HashMap::new()),
        });
        // The cleaner: weak, so it ends when the filesystem is dropped.
        let w = Arc::downgrade(&p);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(CLEAN_EVERY).await;
                let Some(p) = w.upgrade() else { return };
                p.clean_once().await;
            }
        });
        p
    }

    /// One cleaner pass over the file logs this client writes.
    pub(crate) async fn clean_once(&self) {
        let logs: Vec<Arc<FileLog>> = self.logs.lock().await.values().cloned().collect();
        for l in logs {
            if let Err(e) = l.clean(2, CLEAN_BELOW, CLEAN_GRACE).await {
                tracing::warn!(log = l.ino(), error = %e, "file log cleaner pass failed");
            }
        }
    }

    /// May new files of filesystem `fs` be packed? Not when it encrypts
    /// new files (`encrypt_new`): file logs are plaintext and metadata
    /// refuses their `FileWrite`, so those files stay striped. Unknown
    /// filesystem (no tenancy entry): yes, as metadata's check says.
    /// Any other error: no (striped always works).
    pub(crate) async fn packs(&self, fs: u32) -> bool {
        if let Some(&(at, ok)) = self.packs_cache.lock().unwrap().get(&fs) {
            if at.elapsed() < PACKS_TTL {
                return ok;
            }
        }
        let ok = match self.meta.filesystem(fs).await {
            Ok(f) => !f.fs.crypt.is_some_and(|c| c.encrypt_new),
            Err(owfs_client::ClientError::Fs(owfs_meta::fs::FsError::NotFound)) => true,
            Err(e) => {
                tracing::debug!(fs, error = %e, "filesystem lookup failed: new files stay striped");
                false
            }
        };
        self.packs_cache.lock().unwrap().insert(fs, (std::time::Instant::now(), ok));
        ok
    }

    /// Forget `fs`'s answer (metadata refused a packed write).
    fn packs_forget(&self, fs: u32) {
        self.packs_cache.lock().unwrap().remove(&fs);
    }

    async fn log(&self, fs: u32) -> Result<Arc<FileLog>> {
        let mut logs = self.logs.lock().await;
        if let Some(l) = logs.get(&fs) {
            return Ok(l.clone());
        }
        let l = Arc::new(FileLog::open(self.meta.clone(), self.data.clone(), fs, &self.holder).await?);
        logs.insert(fs, l.clone());
        Ok(l)
    }

    /// Store `runs` of file `ino` durably (every shard written). Doesn't
    /// commit them: that's the caller's `FileWrite`.
    async fn place(&self, ino: u64, runs: Runs) -> Result<Placed> {
        let (tx, rx) = oneshot::channel();
        self.queue.lock().unwrap().push(Pending { ino, runs, tx });
        {
            let _turn = self.turn.lock().await;
            let batch = std::mem::take(&mut *self.queue.lock().unwrap());
            if !batch.is_empty() {
                self.write_batch(batch).await;
            }
        }
        rx.await.unwrap_or(Err(Errno::EIO))
    }

    async fn write_batch(&self, batch: Vec<Pending>) {
        let mut by_fs: HashMap<u32, Vec<Pending>> = HashMap::new();
        for p in batch {
            by_fs.entry(fs_of(p.ino)).or_default().push(p);
        }
        for (fs, ps) in by_fs {
            let r = match self.log(fs).await {
                Ok(log) => write_segments(&log, &ps).await.map(|placed| (log.ino(), placed)),
                Err(e) => Err(e),
            };
            match r {
                Ok((log, placed)) => {
                    for (p, pl) in ps.into_iter().zip(placed) {
                        let _ = p.tx.send(Ok((log, pl)));
                    }
                }
                Err(e) => {
                    // Start over with a (re)opened log next time: the lease
                    // may be gone.
                    if let Some(l) = self.logs.lock().await.remove(&fs) {
                        if let Ok(l) = Arc::try_unwrap(l) {
                            l.close().await;
                        }
                    }
                    for p in ps {
                        let _ = p.tx.send(Err(e));
                    }
                }
            }
        }
    }

    /// Give the file logs back (another client may adopt them).
    pub(crate) async fn close(&self) {
        let logs: Vec<_> = self.logs.lock().await.drain().map(|(_, l)| l).collect();
        for l in logs {
            if let Ok(l) = Arc::try_unwrap(l) {
                l.close().await;
            }
        }
    }
}

/// Fill segments with the pendings' runs, splitting runs at segment
/// boundaries. Returns each pending's placements, in its order.
async fn write_segments(log: &FileLog, ps: &[Pending]) -> Result<Vec<Vec<(u64, FExt)>>> {
    let mut out = vec![Vec::new(); ps.len()];
    let mut seg: Vec<(usize, u64, &[u8])> = Vec::new();
    let mut blocks = 0;
    for (i, p) in ps.iter().enumerate() {
        for (blk, bytes) in &p.runs {
            let (mut blk, mut rest) = (*blk, &bytes[..]);
            while !rest.is_empty() {
                let cap = log.capacity(seg.len() + 1).saturating_sub(blocks);
                if cap == 0 {
                    if seg.is_empty() {
                        return Err(Errno::EIO);
                    }
                    append(log, ps, &mut seg, &mut out).await?;
                    blocks = 0;
                    continue;
                }
                // Don't split a run that a fresh segment would hold whole
                // (one extent instead of two); only bigger runs split.
                let want = rest.len() / BU;
                if want > cap && !seg.is_empty() && want <= log.capacity(1) {
                    append(log, ps, &mut seg, &mut out).await?;
                    blocks = 0;
                    continue;
                }
                let n = want.min(cap);
                seg.push((i, blk, &rest[..n * BU]));
                blocks += n;
                blk += n as u64;
                rest = &rest[n * BU..];
            }
        }
    }
    if !seg.is_empty() {
        append(log, ps, &mut seg, &mut out).await?;
    }
    Ok(out)
}

async fn append(log: &FileLog, ps: &[Pending], seg: &mut Vec<(usize, u64, &[u8])>, out: &mut [Vec<(u64, FExt)>]) -> Result<()> {
    let runs: Vec<Run> = seg.iter().map(|&(i, blk, blocks)| Run { ino: ps[i].ino, blk, blocks }).collect();
    let exts = log.append(&runs).await?;
    for ((i, blk, _), e) in seg.drain(..).zip(exts) {
        out[i].push((blk, e));
    }
    Ok(())
}

pub(crate) struct PackedFile {
    p: Arc<Packer>,
    ino: u64,
    /// Size including buffered writes.
    size: u64,
    /// Committed extents: first file block -> run.
    map: BTreeMap<u64, FExt>,
    dirty: BTreeMap<u64, Vec<u8>>,
    /// Re-fetch the map before every read: other clients may write
    /// meanwhile and nothing (no cache grant) would tell us.
    refetch: bool,
    /// Empty in metadata and nothing committed by us yet: may still become
    /// striped (a big sequential write, see `FileData::write`).
    fresh: bool,
    /// Dirty stripes for the striped cache, if it switches.
    stripe_dirty: usize,
}

impl PackedFile {
    async fn open(p: Arc<Packer>, ino: u64, size: u64, stripe_dirty: usize) -> Result<Self> {
        // Size 0: no extents (truncate drops them all, every FileWrite sets
        // the size), so no map to fetch: a create costs one round trip less.
        let map = if size == 0 { BTreeMap::new() } else { p.meta.file_map(ino).await?.into_iter().collect() };
        Ok(Self { p, ino, fresh: size == 0 && map.is_empty(), size, map, dirty: BTreeMap::new(), refetch: false, stripe_dirty })
    }

    async fn reload_map(&mut self) -> Result<()> {
        self.map = self.p.meta.file_map(self.ino).await?.into_iter().collect();
        Ok(())
    }

    /// Bytes `[off, end)` (block-aligned or not), buffered writes included,
    /// unwritten blocks as zeros. Re-fetches the map once if an extent's
    /// epoch went (the cleaner moved it).
    async fn read_range(&mut self, off: u64, end: u64) -> Result<Vec<u8>> {
        if self.refetch {
            let i = self.p.meta.inode(self.ino).await?;
            self.reload_map().await?;
            if self.dirty.is_empty() {
                self.size = i.size;
            }
        }
        match self.read_inner(off, end).await {
            Err(Errno::ESTALE) => {
                self.reload_map().await?;
                self.read_inner(off, end).await
            }
            r => r,
        }
    }

    async fn read_inner(&self, off: u64, end: u64) -> Result<Vec<u8>> {
        if off >= end {
            return Ok(Vec::new());
        }
        let (b0, b1) = (off / B, (end - 1) / B);
        let mut buf = Vec::with_capacity(((b1 - b0 + 1) * B) as usize);
        let mut b = b0;
        while b <= b1 {
            if let Some(d) = self.dirty.get(&b) {
                buf.extend_from_slice(d);
                b += 1;
                continue;
            }
            let next_dirty = self.dirty.range(b..).next().map_or(u64::MAX, |(&k, _)| k);
            let stop = next_dirty.min(b1 + 1);
            match self.map.range(..=b).next_back().filter(|(&s, e)| b < s + e.len as u64) {
                Some((&s, &e)) => {
                    let n = (s + e.len as u64).min(stop) - b;
                    let run = e.skip((b - s) as u32).take(n as u32);
                    buf.extend_from_slice(&read_run(&self.p.meta, &self.p.data, &self.p.epochs, run).await?);
                    b += n;
                }
                None => {
                    let next_ext = self.map.range(b + 1..).next().map_or(u64::MAX, |(&k, _)| k);
                    let n = next_ext.min(stop) - b;
                    buf.resize(buf.len() + (n * B) as usize, 0);
                    b += n;
                }
            }
        }
        let start = (off - b0 * B) as usize;
        Ok(buf[start..start + (end - off) as usize].to_vec())
    }

    async fn write(&mut self, off: u64, data: &[u8]) -> Result<()> {
        let end = off.checked_add(data.len() as u64).ok_or(Errno::EFBIG)?;
        let mut pos = off;
        while pos < end {
            let (b, bo) = (pos / B, (pos % B) as usize);
            let n = (BU - bo).min((end - pos) as usize);
            let src = &data[(pos - off) as usize..][..n];
            if n == BU {
                self.dirty.insert(b, src.to_vec());
            } else {
                let mut blk = match self.dirty.remove(&b) {
                    Some(v) => v,
                    // Bytes past the size are zeros (truncate keeps it so).
                    None if b * B < self.size => self.read_range(b * B, (b + 1) * B).await?,
                    None => vec![0; BU],
                };
                blk[bo..bo + n].copy_from_slice(src);
                self.dirty.insert(b, blk);
            }
            pos += n as u64;
        }
        self.size = self.size.max(end);
        if self.dirty.len() >= PACKED_MAX_DIRTY {
            self.flush().await?;
        }
        Ok(())
    }

    /// Store the buffered blocks in the file log and commit them
    /// (`FileWrite`); durable when it returns.
    async fn flush(&mut self) -> Result<()> {
        if self.dirty.is_empty() {
            return Ok(());
        }
        let mut runs: Runs = Vec::new();
        for (b, v) in std::mem::take(&mut self.dirty) {
            match runs.last_mut() {
                Some((s, r)) if *s + (r.len() / BU) as u64 == b => r.extend_from_slice(&v),
                _ => runs.push((b, v)),
            }
        }
        // Keep a copy so a failed write leaves the data buffered.
        let backup = runs.clone();
        let r = async {
            let (log, exts) = self.p.place(self.ino, runs).await?;
            self.p.meta.file_write(&FileWriteReq { ino: self.ino, log, exts: exts.clone(), size: Some(self.size) }).await?;
            Ok::<_, Errno>(exts)
        }
        .await;
        match r {
            Ok(exts) => {
                self.fresh = false;
                for (blk, e) in exts {
                    self.unmap(blk, blk + e.len as u64);
                    self.map.insert(blk, e);
                }
                Ok(())
            }
            Err(e) => {
                for (s, r) in backup {
                    for (i, c) in r.chunks(BU).enumerate() {
                        self.dirty.entry(s + i as u64).or_insert_with(|| c.to_vec());
                    }
                }
                Err(e)
            }
        }
    }

    /// Drop the committed runs covering file blocks `[s, e)` (splitting
    /// runs that straddle the ends), as metadata's apply does.
    fn unmap(&mut self, s: u64, e: u64) {
        let hit: Vec<u64> = self.map.range(..e).rev().take_while(|(&k, x)| k + x.len as u64 > s).map(|(&k, _)| k).collect();
        for k in hit {
            let x = self.map.remove(&k).unwrap();
            let xe = k + x.len as u64;
            if k < s {
                self.map.insert(k, x.take((s - k) as u32));
            }
            if xe > e {
                self.map.insert(e, x.skip((e - k) as u32));
            }
        }
    }

    /// The buffered data, as a striped cache of the (still empty) file.
    #[allow(clippy::wrong_self_convention)] // drains the buffer: needs &mut
    async fn to_stripes(&mut self) -> Result<StripeCache> {
        let mut sc = StripeCache::open(self.p.meta.clone(), self.p.data.clone(), self.ino, true, self.stripe_dirty).await?;
        for (b, v) in std::mem::take(&mut self.dirty) {
            let off = b * B;
            let n = (self.size.saturating_sub(off)).min(B) as usize;
            if n > 0 {
                sc.write(off, &v[..n]).await?;
            }
        }
        if sc.size() < self.size {
            // A size set by a hole at the end (truncate up, nothing written there).
            sc.truncate(self.size).await?;
        }
        Ok(sc)
    }

    async fn truncate(&mut self, size: u64) -> Result<()> {
        let nb = size.div_ceil(B);
        self.dirty.split_off(&nb);
        if size < self.size && size % B != 0 {
            // Zero the tail of the last block now, so a later extension
            // reads zeros there.
            let b = size / B;
            let mut blk = match self.dirty.remove(&b) {
                Some(v) => v,
                None => self.read_range(b * B, (b + 1) * B).await?,
            };
            blk[(size % B) as usize..].fill(0);
            self.dirty.insert(b, blk);
        }
        self.size = self.size.min(size);
        self.flush().await?;
        let req = PosixReq::SetAttrs { ino: self.ino, mode: None, uid: None, gid: None, size: Some(size), atime: None, mtime: None };
        self.p.meta.posix(req).await?;
        self.fresh = false;
        self.unmap(nb, u64::MAX);
        self.size = size;
        Ok(())
    }
}

/// An open file's data.
// One per open file: a Box would add an indirection on every read and write.
#[allow(clippy::large_enum_variant)]
pub(crate) enum FileData {
    Stripes(StripeCache),
    Packed(PackedFile),
}

impl FileData {
    /// Open `ino`'s data: packed when `packer` is given and the file can be
    /// (empty or already packed; not encrypted, no stripes/log/WAL/origin).
    /// `known`: the inode, if the caller just fetched it (saves a round trip).
    pub(crate) async fn open(meta: &MetaClient, data: &Client, packer: Option<&Arc<Packer>>, ino: u64, max_dirty: usize, known: Option<&Inode>) -> Result<Self> {
        if let Some(p) = packer {
            let i = match known {
                Some(i) => i.clone(),
                None => meta.inode(ino).await?,
            };
            let plain = i.seg.is_none() && i.wal.is_none() && i.origin.is_none() && i.crypt.is_none();
            // An empty file is packed only where packing is allowed; a
            // file that already has extents stays packed.
            if plain && (i.size > 0 || p.packs(fs_of(ino)).await) {
                let f = PackedFile::open(p.clone(), ino, i.size, max_dirty).await?;
                // An empty map with a size: a striped file (or a sparse one,
                // which may as well stay striped).
                if !f.map.is_empty() || i.size == 0 {
                    return Ok(Self::Packed(f));
                }
            }
        }
        Ok(Self::Stripes(StripeCache::open(meta.clone(), data.clone(), ino, true, max_dirty).await?))
    }

    pub(crate) fn size(&self) -> u64 {
        match self {
            Self::Stripes(c) => c.size(),
            Self::Packed(f) => f.size,
        }
    }

    /// Buffered, uncommitted units (stripes or blocks).
    pub(crate) fn dirty(&self) -> usize {
        match self {
            Self::Stripes(c) => c.dirty_stripes(),
            Self::Packed(f) => f.dirty.len(),
        }
    }

    /// Without a cache grant (while grants are in use): packed files
    /// re-read their map on every read, as striped files read locations.
    pub(crate) fn set_refetch(&mut self, on: bool) {
        if let Self::Packed(f) = self {
            f.refetch = on;
        }
    }

    pub(crate) fn is_packed(&self) -> bool {
        matches!(self, Self::Packed(_))
    }

    pub(crate) async fn read(&mut self, off: u64, len: u64) -> Result<Vec<u8>> {
        match self {
            Self::Stripes(c) => Ok(c.read(off, len).await?),
            Self::Packed(f) => f.read_range(off, off + len).await,
        }
    }

    /// A file that was empty and would now write back its first full
    /// buffer (8 MiB) is a big sequential write: it becomes striped before
    /// anything of it is committed packed (no conversion needed later; big
    /// files don't fill metadata with extents). Smaller files, and files
    /// that grow slowly, stay packed.
    pub(crate) async fn write(&mut self, off: u64, data: &[u8]) -> Result<()> {
        if let Self::Packed(f) = self {
            if f.fresh && f.dirty.len() + data.len().div_ceil(BU) >= PACKED_MAX_DIRTY {
                let sc = f.to_stripes().await?;
                *self = Self::Stripes(sc);
            }
        }
        match self {
            Self::Stripes(c) => Ok(c.write(off, data).await?),
            Self::Packed(f) => f.write(off, data).await,
        }
    }

    pub(crate) async fn flush(&mut self) -> Result<()> {
        match self {
            Self::Stripes(c) => Ok(c.flush().await?),
            Self::Packed(f) => match f.flush().await {
                // Metadata refused the first packed write (the filesystem
                // started encrypting new files since we asked): the file
                // has nothing packed yet, so it becomes striped instead.
                Err(Errno::EINVAL) if f.fresh => {
                    f.p.packs_forget(fs_of(f.ino));
                    let mut sc = f.to_stripes().await?;
                    sc.flush().await?;
                    *self = Self::Stripes(sc);
                    Ok(())
                }
                r => r,
            },
        }
    }

    pub(crate) async fn truncate(&mut self, size: u64) -> Result<()> {
        match self {
            Self::Stripes(c) => Ok(c.truncate(size).await?),
            Self::Packed(f) => f.truncate(size).await,
        }
    }
}
