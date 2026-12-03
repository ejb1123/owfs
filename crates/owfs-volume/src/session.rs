//! One open volume, independent of how it's exported (NBD, ublk).
//!
//! A `Session` owns a write-back `StripeCache` (with the write-ahead log for
//! writable volumes) and the cluster-wide write lease. Front ends translate
//! their protocol's requests into `read` / `write` / `zero` / `flush`, call
//! `tick` periodically (lease renewal, handover, background write-back), and
//! `close` at the end.
//!
//! Concurrency: reads run in parallel (shared lock on the cache); writes,
//! zeroing, flushes and lease work are serialized (exclusive lock). Locks
//! are always taken lease first, then cache.

use crate::volume::{VolumeError, Volumes};
use owfs_client::cache::StripeCache;
use owfs_client::seglog::SegVolume;
use owfs_client::meta::MetaClient;
use owfs_client::ClientError;
use owfs_meta::fs::FsError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};

/// Why an export couldn't be opened.
#[derive(Debug)]
pub enum OpenError {
    /// No such volume or snapshot.
    Unknown(String),
    Invalid(String),
}

impl std::fmt::Display for OpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OpenError::Unknown(m) | OpenError::Invalid(m) => f.write_str(m),
        }
    }
}

/// Positive errno for a failed request.
pub fn errno(e: &ClientError) -> i32 {
    match e {
        ClientError::OutOfRange { .. } => 22, // EINVAL
        ClientError::ReadOnly(_) => 1,         // EPERM
        ClientError::WriteQuorum { .. } => 28, // ENOSPC
        other => {
            tracing::error!(error = %other, "volume I/O error");
            5 // EIO
        }
    }
}

pub struct Session {
    name: String,
    ino: u64,
    meta: MetaClient,
    read_only: bool,
    cache: RwLock<Data>,
    lease: Mutex<WriteLease>,
}

/// A volume's data path: stripes (write-back cache + write-ahead log) or a
/// segment log (4 KiB redirect-on-write).
pub enum Data {
    Stripes(StripeCache),
    Segments(SegVolume),
}

impl Data {
    fn read_only(&self) -> bool {
        match self {
            Data::Stripes(c) => c.read_only(),
            Data::Segments(v) => v.read_only(),
        }
    }
    fn size(&self) -> u64 {
        match self {
            Data::Stripes(c) => c.size(),
            Data::Segments(v) => v.size(),
        }
    }
    fn adopt_size(&mut self, size: u64) {
        match self {
            Data::Stripes(c) => c.adopt_size(size),
            Data::Segments(v) => v.adopt_size(size),
        }
    }
    async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        match self {
            Data::Stripes(c) => c.read(off, len).await,
            Data::Segments(v) => v.read(off, len).await,
        }
    }
    async fn write(&mut self, off: u64, data: &[u8]) -> Result<(), ClientError> {
        match self {
            Data::Stripes(c) => c.write(off, data).await,
            Data::Segments(v) => v.write(off, data).await,
        }
    }
    async fn zero(&mut self, off: u64, len: u64) -> Result<(), ClientError> {
        match self {
            Data::Stripes(c) => c.zero(off, len).await,
            Data::Segments(v) => v.zero(off, len).await,
        }
    }
    async fn flush(&mut self) -> Result<(), ClientError> {
        match self {
            Data::Stripes(c) => c.flush().await,
            Data::Segments(v) => v.flush().await,
        }
    }
    async fn reload(&mut self, as_writer: bool) -> Result<(), ClientError> {
        match self {
            Data::Stripes(c) => c.reload(as_writer).await,
            Data::Segments(v) => v.reload(as_writer).await,
        }
    }
    /// Everything durable in its final place (handover, close): stripes
    /// written back; a segment log flushed and its map checkpointed.
    async fn destage(&mut self) -> Result<(), ClientError> {
        match self {
            Data::Stripes(c) => c.destage().await,
            Data::Segments(v) => v.destage(true).await,
        }
    }
    /// Background work while idle.
    async fn idle_writeback(&mut self) -> Result<(), ClientError> {
        match self {
            Data::Stripes(c) => c.destage().await,
            Data::Segments(v) => v.destage(false).await,
        }
    }
    /// Background space reclaim (segment volumes: one cleaner step).
    async fn maintain(&mut self) -> Result<(), ClientError> {
        match self {
            Data::Stripes(_) => Ok(()),
            Data::Segments(v) => v.clean(CLEAN_EPOCHS_PER_TICK, CLEAN_BELOW, CLEAN_GRACE).await.map(|_| ()),
        }
    }
    fn dirty(&self) -> bool {
        match self {
            Data::Stripes(c) => c.dirty_stripes() > 0,
            Data::Segments(v) => v.dirty(),
        }
    }
}

impl Session {
    /// Open `volume` (read-write) or `volume@snapshot` (read-only).
    pub async fn open(vols: &Volumes, export: &str, max_dirty: usize) -> Result<Self, OpenError> {
        let (name, snap) = match export.split_once('@') {
            Some((v, s)) => (v, Some(s)),
            None => (export, None),
        };
        let vol = match vols.get(name).await {
            Ok(v) => v,
            Err(e @ (VolumeError::NotFound(_) | VolumeError::BadName(_))) => return Err(OpenError::Unknown(e.to_string())),
            Err(e) => return Err(OpenError::Invalid(e.to_string())),
        };
        let (meta, data) = (vols.meta().clone(), vols.data().clone());
        if vol.seg.is_some() {
            let v = match snap {
                Some(s) => SegVolume::open_snapshot(meta, data, vol.ino, s).await,
                None => SegVolume::open(meta, data, vol.ino).await,
            }
            .map_err(|e| match e {
                ClientError::Fs(FsError::NotFound) => OpenError::Unknown(format!("no snapshot {export}")),
                e => OpenError::Invalid(e.to_string()),
            })?;
            let lease = WriteLease::new(vols.meta().clone(), vol.ino, export);
            let read_only = v.read_only();
            return Ok(Self { name: export.to_string(), ino: vol.ino, meta: vols.meta().clone(), read_only, cache: RwLock::new(Data::Segments(v)), lease: Mutex::new(lease) });
        }
        let cache = match snap {
            Some(s) => StripeCache::open_snapshot(meta, data, vol.ino, s).await,
            None => StripeCache::open(meta, data, vol.ino, false, max_dirty).await.map(|mut c| {
                c.enable_wal();
                c
            }),
        }
        .map_err(|e| match e {
            ClientError::Fs(FsError::NotFound) => OpenError::Unknown(format!("no snapshot {export}")),
            e => OpenError::Invalid(e.to_string()),
        })?;
        let lease = WriteLease::new(vols.meta().clone(), vol.ino, export);
        Ok(Self { name: export.to_string(), ino: vol.ino, meta: vols.meta().clone(), read_only: cache.read_only(), cache: RwLock::new(Data::Stripes(cache)), lease: Mutex::new(lease) })
    }

    pub fn name(&self) -> &str {
        &self.name
    }
    pub fn ino(&self) -> u64 {
        self.ino
    }
    pub fn read_only(&self) -> bool {
        self.read_only
    }
    pub async fn size(&self) -> u64 {
        self.cache.read().await.size()
    }

    /// Pick up a size change made elsewhere (`owfsctl volume resize` while
    /// attached). Volumes only grow. Returns the new size if it changed.
    pub async fn refresh_size(&self) -> Result<Option<u64>, ClientError> {
        if self.read_only {
            return Ok(None);
        }
        let meta_size = self.meta.inode(self.ino).await?.size;
        let mut c = self.cache.write().await;
        let before = c.size();
        c.adopt_size(meta_size);
        Ok((c.size() != before).then(|| c.size()))
    }

    /// Readers that aren't the writer refresh their view about once a
    /// second, so they see another writer's changes. Call in request order
    /// before issuing a read.
    pub async fn refresh_if_due(&self) {
        let mut l = self.lease.lock().await;
        if l.reload_due() {
            l.before_read(&mut *self.cache.write().await).await;
        }
    }

    pub async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        self.cache.read().await.read(off, len).await
    }

    /// Write; with `fua`, durable before returning.
    pub async fn write(&self, off: u64, data: &[u8], fua: bool) -> Result<(), ClientError> {
        let mut l = self.lease.lock().await;
        let mut c = self.cache.write().await;
        l.ensure(&mut c).await?;
        c.write(off, data).await?;
        if fua {
            c.flush().await?;
        }
        Ok(())
    }

    /// Zero a range (TRIM, WRITE_ZEROES, DISCARD).
    pub async fn zero(&self, off: u64, len: u64, fua: bool) -> Result<(), ClientError> {
        let mut l = self.lease.lock().await;
        let mut c = self.cache.write().await;
        l.ensure(&mut c).await?;
        c.zero(off, len).await?;
        if fua {
            c.flush().await?;
        }
        Ok(())
    }

    /// Make every completed write durable.
    pub async fn flush(&self) -> Result<(), ClientError> {
        self.cache.write().await.flush().await
    }

    /// Periodic (every `RENEW_EVERY`): renew the lease, hand over if asked,
    /// write back logged data when idle.
    pub async fn tick(&self) {
        let mut l = self.lease.lock().await;
        l.tick(&mut *self.cache.write().await).await;
    }

    /// Write everything back and give up the lease. Buffered writes are only
    /// *promised* durable after a flush, but there's no reason to drop them.
    pub async fn close(&self) {
        let mut l = self.lease.lock().await;
        let mut c = self.cache.write().await;
        if c.dirty() {
            if let Err(e) = c.destage().await {
                tracing::error!(volume = %self.name, error = %e, "failed to write back on close");
            }
        }
        drop(c);
        l.release().await;
    }
}

/// Segment cleaner, per tick: at most this many epochs, only epochs less
/// than this fraction live, and freed epochs' chunks deleted after this
/// grace (readers elsewhere refresh within about a second).
const CLEAN_EPOCHS_PER_TICK: usize = 1;
const CLEAN_BELOW: f64 = 0.5;
const CLEAN_GRACE: Duration = Duration::from_secs(30);

/// How often `Session::tick` should run.
pub const RENEW_EVERY: Duration = Duration::from_millis(owfs_meta::LEASE_TTL.as_millis() as u64 / 3);
/// How long a would-be writer waits for the current holder to hand over.
const ACQUIRE_WAIT: Duration = Duration::from_secs(30);

/// The cluster-wide write lease for one session. Taken lazily on the first
/// write (so a live-migration target can connect early), renewed in the
/// background, and handed over cooperatively when another client asks.
struct WriteLease {
    meta: MetaClient,
    ino: u64,
    holder: String,
    holding: bool,
    last_reload: Instant,
}

impl WriteLease {
    fn new(meta: MetaClient, ino: u64, export: &str) -> Self {
        static CONN: AtomicU64 = AtomicU64::new(0);
        let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
            .map(|h| h.trim().to_string())
            .unwrap_or_else(|_| "host".into());
        let holder = format!("{host}:{}:{}:{export}", std::process::id(), CONN.fetch_add(1, Ordering::Relaxed));
        Self { meta, ino, holder, holding: false, last_reload: Instant::now() }
    }

    /// Become the writer, waiting for a current holder to hand over.
    async fn ensure(&mut self, cache: &mut Data) -> Result<(), ClientError> {
        if self.holding || cache.read_only() {
            return Ok(());
        }
        let deadline = Instant::now() + ACQUIRE_WAIT;
        loop {
            match self.meta.lease_acquire(self.ino, &self.holder, false).await {
                Ok(_) => break,
                Err(ClientError::Fs(FsError::Busy)) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(e) => return Err(e),
            }
        }
        self.holding = true;
        // The previous writer may have changed stripes since we loaded, or
        // crashed with acknowledged writes only in its log: take them over.
        cache.reload(true).await
    }

    /// Renew; hand over if asked and nothing is buffered.
    async fn tick(&mut self, cache: &mut Data) {
        if !self.holding {
            return;
        }
        match self.meta.lease_acquire(self.ino, &self.holder, true).await {
            Ok(r) if r.release_requested => {
                // Hand over with everything in stripes (not just the log).
                if cache.destage().await.is_ok() {
                    let _ = self.meta.lease_release(self.ino, &self.holder).await;
                    self.holding = false;
                    tracing::info!(holder = %self.holder, "write lease handed over");
                }
            }
            Ok(_) => {
                // Idle-ish: fold logged writes into stripes so logs stay short.
                if cache.dirty() {
                    if let Err(e) = cache.idle_writeback().await {
                        tracing::warn!(error = %e, "background write-back failed; will retry");
                    }
                }
                if let Err(e) = cache.maintain().await {
                    tracing::warn!(error = %e, "segment cleaner failed; will retry");
                }
            }
            Err(ClientError::Fs(FsError::Busy)) => {
                tracing::error!(holder = %self.holder, dirty = cache.dirty(), "write lease lost (renewal missed)");
                self.holding = false;
            }
            Err(e) => tracing::warn!(error = %e, "lease renewal failed; retrying"),
        }
    }

    fn reload_due(&self) -> bool {
        !self.holding && self.last_reload.elapsed() > Duration::from_secs(1)
    }

    async fn before_read(&mut self, cache: &mut Data) {
        if !self.holding && !cache.read_only() && self.last_reload.elapsed() > Duration::from_secs(1) {
            let _ = cache.reload(false).await;
            self.last_reload = Instant::now();
        }
    }

    async fn release(&mut self) {
        if self.holding {
            let _ = self.meta.lease_release(self.ino, &self.holder).await;
            self.holding = false;
        }
    }
}
