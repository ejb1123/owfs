//! One open volume, independent of how it's exported (NBD, ublk).
//!
//! A `Session` owns a write-back `StripeCache` (with the write-ahead log for
//! writable volumes) and the cluster-wide write lease. Front ends translate
//! their protocol's requests into `read` / `write` / `zero` / `flush`, call
//! `tick` periodically (lease renewal, handover, background write-back), and
//! `close` at the end.
//!
//! Concurrency: reads run in parallel (shared lock on the cache). On
//! segment-log volumes, writes, zeroing and flushes do too (the segment log
//! orders them itself); on stripe volumes they are serialized (exclusive
//! lock). Lease work (acquire, handover, reload) always takes the exclusive
//! lock. Locks are always taken lease first, then cache.
//!
//! The lease's `holding` flag only changes with the cache locked
//! exclusively, so a request that sees it set while holding the shared lock
//! knows the lease can't be handed over under it.
//!
//! **Fencing.** A writer that stops hearing from metadata may already have
//! lost its lease to a new writer, which seals our epoch (segments) or
//! starts its own log (stripes) and never looks at what we write after.
//! So a flush or FUA write is acknowledged only if it completes while the
//! lease is certainly still ours: before the time the last successful
//! acquire/renew *request was sent* plus the TTL, minus a margin.

use crate::volume::{VolumeError, Volumes};
use owfs_client::cache::{FlushStep, StripeCache};
use owfs_client::seglog::SegVolume;
use owfs_client::meta::MetaClient;
use owfs_client::ClientError;
use owfs_core::lat::{self, Stage};
use owfs_meta::fs::FsError;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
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

/// A change to a stripe volume (`Session::stripes_mutate`).
enum Mutation<'a> {
    Write(u64, &'a [u8]),
    Zero(u64, u64),
}

impl Mutation<'_> {
    async fn apply(self, c: &mut Data) -> Result<u64, ClientError> {
        match self {
            Mutation::Write(off, data) => c.write(off, data).await?,
            Mutation::Zero(off, len) => c.zero(off, len).await?,
        }
        Ok(match c {
            Data::Stripes(sc) => sc.last_ticket(),
            Data::Segments(_) => 0,
        })
    }
}

/// Positive errno for a failed request.
pub fn errno(e: &ClientError) -> i32 {
    match e {
        ClientError::OutOfRange { .. } => 22, // EINVAL
        ClientError::ReadOnly(_) => 1,         // EPERM
        // ENOSPC on purpose: QEMU's default werror=enospc pauses the VM
        // (resumable once the cluster is back) instead of handing EIO to
        // the guest's filesystem. Only after the write patience (60 s).
        ClientError::WriteQuorum { .. } => 28,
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
    /// Mirrors `WriteLease::holding` (see module docs).
    holding: Arc<AtomicBool>,
    /// `WriteLease::valid_until` (see module docs).
    valid_until: Arc<AtomicU64>,
    /// Every write and zeroing is durable before it's acknowledged (W11:
    /// the volume's write-through flag, or `OWFS_WRITE_THROUGH=1`).
    write_through: bool,
    stats: Arc<crate::metrics::VolumeStats>,
}

/// `OWFS_WRITE_THROUGH=1`: every volume this process opens is write-through
/// (for clusters below the level that stores the per-volume flag, and for
/// benchmarks).
fn write_through_env() -> bool {
    std::env::var("OWFS_WRITE_THROUGH").is_ok_and(|v| v == "1" || v == "true")
}

/// Milliseconds on a process-wide monotonic clock.
fn now_ms() -> u64 {
    static BASE: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    BASE.get_or_init(Instant::now).elapsed().as_millis() as u64
}

/// Safety margin under the lease TTL for acknowledging durable writes.
const LEASE_MARGIN: Duration = Duration::from_secs(1);

fn lease_lost() -> ClientError {
    ClientError::Meta("write lease lost (or not renewed in time): not acknowledging".into())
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
            Data::Stripes(c) => lat::timed(Stage::StripeRead, c.read(off, len)).await,
            Data::Segments(v) => lat::timed(Stage::SegRead, v.read(off, len)).await,
        }
    }
    async fn write(&mut self, off: u64, data: &[u8]) -> Result<(), ClientError> {
        match self {
            Data::Stripes(c) => lat::timed(Stage::StripeWrite, c.write(off, data)).await,
            Data::Segments(v) => lat::timed(Stage::SegWrite, v.write(off, data)).await,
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
            Data::Stripes(c) => lat::timed(Stage::StripeFlush, c.flush()).await,
            Data::Segments(v) => lat::timed(Stage::SegFlush, v.flush()).await,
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
    fn set_fence(&mut self, gen: Option<u64>) {
        match self {
            Data::Stripes(c) => c.set_fence(gen),
            Data::Segments(v) => v.set_fence(gen),
        }
    }
    /// Segment logs take writes through `&self`.
    fn shared(&self) -> Option<&SegVolume> {
        match self {
            Data::Segments(v) => Some(v),
            Data::Stripes(_) => None,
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
        let write_through = snap.is_none() && (crate::volume::is_write_through(&vol) || write_through_env());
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
            let (holding, valid_until) = (lease.holding.clone(), lease.valid_until.clone());
            let read_only = v.read_only();
            return Ok(Self {
                name: export.to_string(),
                ino: vol.ino,
                meta: vols.meta().clone(),
                read_only,
                cache: RwLock::new(Data::Segments(v)),
                lease: Mutex::new(lease),
                holding,
                valid_until,
                write_through,
                stats: crate::metrics::volume(export),
            });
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
        let (holding, valid_until) = (lease.holding.clone(), lease.valid_until.clone());
        Ok(Self {
            name: export.to_string(),
            ino: vol.ino,
            meta: vols.meta().clone(),
            read_only: cache.read_only(),
            cache: RwLock::new(Data::Stripes(cache)),
            lease: Mutex::new(lease),
            holding,
            valid_until,
            write_through,
            stats: crate::metrics::volume(export),
        })
    }

    /// Writes are acknowledged only once durable (see `write_through`).
    pub fn write_through(&self) -> bool {
        self.write_through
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
    /// attached), and a changed data-reduction setting (`owfsctl volume
    /// reduce`). Volumes only grow. Returns the new size if it changed.
    pub async fn refresh_size(&self) -> Result<Option<u64>, ClientError> {
        if self.read_only {
            return Ok(None);
        }
        let inode = self.meta.inode(self.ino).await?;
        let meta_size = inode.size;
        let mut c = self.cache.write().await;
        if let (Data::Segments(v), Some(seg)) = (&*c, &inode.seg) {
            if v.reduce_setting() != seg.reduce {
                v.set_reduce(seg.reduce);
            }
        }
        let before = c.size();
        c.adopt_size(meta_size);
        Ok((c.size() != before).then(|| c.size()))
    }

    /// Readers that aren't the writer refresh their view about once a
    /// second, so they see another writer's changes. Call in request order
    /// before issuing a read.
    pub async fn refresh_if_due(&self) {
        if self.holding.load(Ordering::Acquire) {
            return; // the writer's view is always current
        }
        let mut l = self.lease.lock().await;
        if l.reload_due() {
            l.before_read(&mut *self.cache.write().await).await;
        }
    }

    pub async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        use crate::metrics::Op;
        let op = self.stats.start(Op::Read);
        let r = lat::timed(Stage::SessRead, async { self.cache.read().await.read(off, len).await }).await;
        op.done(len, r.is_ok());
        r
    }

    /// Write; with `fua`, durable before returning.
    pub async fn write(&self, off: u64, data: &[u8], fua: bool) -> Result<(), ClientError> {
        let op = self.stats.start(crate::metrics::Op::Write);
        let r = lat::timed(Stage::SessWrite, self.write_inner(off, data, fua || self.write_through)).await;
        let r = self.fenced_off(r);
        op.done(data.len() as u64, r.is_ok());
        r
    }

    /// Zero a range (TRIM, WRITE_ZEROES, DISCARD).
    pub async fn zero(&self, off: u64, len: u64, fua: bool) -> Result<(), ClientError> {
        let op = self.stats.start(crate::metrics::Op::Zero);
        let r = self.zero_inner(off, len, fua || self.write_through).await;
        let r = self.fenced_off(r);
        op.done(len, r.is_ok());
        r
    }

    /// Make every completed write durable.
    pub async fn flush(&self) -> Result<(), ClientError> {
        let op = self.stats.start(crate::metrics::Op::Flush);
        let r = lat::timed(Stage::SessFlush, self.flush_inner()).await;
        let r = self.fenced_off(r);
        op.done(0, r.is_ok());
        r
    }

    async fn write_inner(&self, off: u64, data: &[u8], fua: bool) -> Result<(), ClientError> {
        let shared = {
            let c = self.cache.read().await;
            match c.shared().filter(|_| self.holding.load(Ordering::Acquire)) {
                Some(v) => {
                    lat::timed(Stage::SegWrite, v.write(off, data)).await?;
                    if fua {
                        lat::timed(Stage::SegFlush, v.flush()).await?;
                    }
                    true
                }
                None => {
                    // Stripes: fetch what the write must patch (RMW) while
                    // other requests can still run, not under the exclusive
                    // lock below, so concurrent partial writes read their
                    // stripes in parallel.
                    if let Data::Stripes(sc) = &*c {
                        sc.prefetch_for_write(off, data.len() as u64).await;
                    }
                    false
                }
            }
        };
        if !shared {
            let ticket = self.stripes_mutate(Mutation::Write(off, data)).await?;
            if fua {
                self.stripes_flush(Some(ticket)).await?;
            }
        }
        if fua {
            self.wait_fenced().await?;
        }
        Ok(())
    }

    /// Stripe volumes: apply a write or zeroing; returns its ticket. Holding
    /// the lease (which only changes with the cache locked exclusively), it
    /// takes the cache lock alone, so writes don't queue behind the lease
    /// mutex (lease renewals, a flush in progress). Otherwise it becomes the
    /// writer first (lease, then cache, as always).
    async fn stripes_mutate(&self, m: Mutation<'_>) -> Result<u64, ClientError> {
        {
            let mut c = self.cache.write().await;
            if self.holding.load(Ordering::Acquire) {
                return m.apply(&mut c).await;
            }
        }
        let mut l = self.lease.lock().await;
        let mut c = self.cache.write().await;
        l.ensure(&mut c).await?;
        m.apply(&mut c).await
    }

    /// Stripe volumes: make writes up to `upto` (default: all so far)
    /// durable. A log append runs without the cache lock; writes keep
    /// landing meanwhile and flushes arriving during it wait and then share
    /// the next append (group commit, `StripeCache::flush_begin`).
    async fn stripes_flush(&self, upto: Option<u64>) -> Result<(), ClientError> {
        loop {
            let step = {
                let mut c = self.cache.write().await;
                let Data::Stripes(sc) = &mut *c else { return c.flush().await };
                if !self.holding.load(Ordering::Acquire) {
                    // Not (or no longer) the writer: nothing of ours to make
                    // durable unless writes are still buffered.
                    return if sc.dirty_stripes() > 0 { Err(lease_lost()) } else { Ok(()) };
                }
                let upto = upto.unwrap_or_else(|| sc.last_ticket());
                sc.flush_begin(upto).await?
            };
            match step {
                FlushStep::Done => return Ok(()),
                FlushStep::Wait(mut ended) => {
                    let _ = ended.changed().await;
                }
                FlushStep::Append(job) => {
                    let job = job.run().await;
                    let mut c = self.cache.write().await;
                    if let Data::Stripes(sc) = &mut *c {
                        if let Err(e) = sc.flush_end(job) {
                            tracing::warn!(volume = %self.name, error = %e, "write-ahead log append failed; writing back instead");
                        }
                    }
                }
            }
        }
    }

    async fn zero_inner(&self, off: u64, len: u64, fua: bool) -> Result<(), ClientError> {
        let shared = {
            let c = self.cache.read().await;
            match c.shared().filter(|_| self.holding.load(Ordering::Acquire)) {
                Some(v) => {
                    v.zero(off, len).await?;
                    if fua {
                        v.flush().await?;
                    }
                    true
                }
                None => false,
            }
        };
        if !shared {
            let ticket = self.stripes_mutate(Mutation::Zero(off, len)).await?;
            if fua {
                self.stripes_flush(Some(ticket)).await?;
            }
        }
        if fua {
            self.wait_fenced().await?;
        }
        Ok(())
    }

    /// A session that isn't the writer has nothing of its own to flush;
    /// one that lost the lease with writes buffered must not claim them.
    async fn flush_inner(&self) -> Result<(), ClientError> {
        {
            let c = self.cache.read().await;
            if let Some(v) = c.shared() {
                if !self.holding.load(Ordering::Acquire) {
                    return if v.dirty() { Err(lease_lost()) } else { Ok(()) };
                }
                lat::timed(Stage::SegFlush, v.flush()).await?;
            } else {
                drop(c);
                self.stripes_flush(None).await?;
            }
        }
        // No locks held here: the renewal tick needs them.
        self.wait_fenced().await
    }

    /// Metadata refused us as a stale writer (ESTALE on a fenced op): the
    /// lease is someone else's now. Stop acknowledging at once.
    fn fenced_off<T>(&self, r: Result<T, ClientError>) -> Result<T, ClientError> {
        if let Err(ClientError::Fs(FsError::Stale)) = &r {
            if self.holding.swap(false, Ordering::AcqRel) {
                self.valid_until.store(0, Ordering::Release);
                tracing::error!(volume = %self.name, "fenced off: another client holds the write lease");
            }
        }
        r
    }

    /// Acknowledge only under a valid lease. If renewal is merely late (the
    /// metadata service is electing a leader or restarting), wait for it up
    /// to the write patience instead of failing the I/O; if the lease was
    /// lost to another holder, fail at once. Call without cache/lease locks.
    async fn wait_fenced(&self) -> Result<(), ClientError> {
        let deadline = Instant::now() + owfs_client::write_patience();
        loop {
            match self.fenced() {
                Ok(()) => return Ok(()),
                Err(e) if !self.holding.load(Ordering::Acquire) || Instant::now() >= deadline => return Err(e),
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }

    fn fenced(&self) -> Result<(), ClientError> {
        if self.holding.load(Ordering::Acquire) && now_ms() < self.valid_until.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(lease_lost())
        }
    }

    #[doc(hidden)]
    /// Test hook: write-ahead-log records this stripe writer has appended.
    pub async fn wal_records_for_test(&self) -> u64 {
        match &*self.cache.read().await {
            Data::Stripes(c) => c.wal_records(),
            Data::Segments(_) => 0,
        }
    }

    #[doc(hidden)]
    /// Test hook: act as if the lease ran out without being renewed.
    pub fn expire_lease_for_test(&self) {
        self.valid_until.store(0, Ordering::Release);
    }

    /// Periodic (every `RENEW_EVERY`): renew the lease, hand over if asked,
    /// write back logged data when idle.
    pub async fn tick(&self) {
        let mut l = self.lease.lock().await;
        // Renew without the cache lock: with the metadata service restarting
        // the renewal can take a while, and I/O shouldn't stall behind it.
        let renewal = l.renew().await;
        self.stats.lease_held.set(self.holding.load(Ordering::Acquire) as i64);
        let Some(renewal) = renewal else { return };
        let mut cache = self.cache.write().await;
        let t = lat::start();
        l.after_renewal(renewal, &mut cache).await;
        lat::record(Stage::SessTickLocked, t);
    }

    /// Write everything back and give up the lease. Buffered writes are only
    /// *promised* durable after a flush, but there's no reason to drop them.
    pub async fn close(&self) {
        let mut l = self.lease.lock().await;
        // Write back only while the lease is certainly ours. A writer that
        // was paused past its TTL may have been replaced: its write-back
        // would land over the new writer's data (durability.md, 2). Its
        // acknowledged writes are in the log, which the new writer replayed.
        if l.holding() && self.fenced().is_err() {
            if let Some(r) = l.renew().await {
                if r.is_err() {
                    tracing::error!(volume = %self.name, "write lease lost before close: not writing back");
                    l.set_holding(false);
                }
            }
        }
        let mut c = self.cache.write().await;
        if c.dirty() && !l.holding() {
            tracing::error!(volume = %self.name, "closing without the write lease: unflushed writes dropped");
        } else if c.dirty() {
            if let Err(e) = c.destage().await {
                tracing::error!(volume = %self.name, error = %e, "failed to write back on close");
            }
        }
        drop(c);
        l.release().await;
        self.stats.lease_held.set(0);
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
    /// Changed only with the cache locked exclusively.
    holding: Arc<AtomicBool>,
    /// `now_ms()` before which the lease is certainly ours: when the last
    /// successful acquire/renew request was sent, plus TTL, minus margin.
    valid_until: Arc<AtomicU64>,
    last_reload: Instant,
}

impl WriteLease {
    fn new(meta: MetaClient, ino: u64, export: &str) -> Self {
        static CONN: AtomicU64 = AtomicU64::new(0);
        let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
            .map(|h| h.trim().to_string())
            .unwrap_or_else(|_| "host".into());
        let holder = format!("{host}:{}:{}:{export}", std::process::id(), CONN.fetch_add(1, Ordering::Relaxed));
        Self { meta, ino, holder, holding: Arc::default(), valid_until: Arc::default(), last_reload: Instant::now() }
    }

    fn holding(&self) -> bool {
        self.holding.load(Ordering::Acquire)
    }

    /// The lease was granted or renewed by a request sent at `sent_ms`.
    fn renewed(&self, sent_ms: u64) {
        let ttl = owfs_meta::LEASE_TTL.saturating_sub(LEASE_MARGIN).as_millis() as u64;
        self.valid_until.store(sent_ms + ttl, Ordering::Release);
    }

    fn set_holding(&self, h: bool) {
        if !h {
            self.valid_until.store(0, Ordering::Release);
        }
        self.holding.store(h, Ordering::Release);
    }

    /// Become the writer, waiting for a current holder to hand over.
    async fn ensure(&mut self, cache: &mut Data) -> Result<(), ClientError> {
        if self.holding() || cache.read_only() {
            return Ok(());
        }
        let deadline = Instant::now() + ACQUIRE_WAIT;
        let (sent, gen) = loop {
            let sent = now_ms();
            match self.meta.lease_acquire(self.ino, &self.holder, false).await {
                Ok(r) => break (sent, r.gen),
                Err(ClientError::Fs(FsError::Busy)) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(e) => return Err(e),
            }
        };
        self.renewed(sent);
        // Everything we send as the writer carries the lease generation, so
        // once the lease moves on, metadata refuses us (design-fencing.md).
        cache.set_fence(gen);
        // The previous writer may have changed stripes since we loaded, or
        // crashed with acknowledged writes only in its log: take them over.
        cache.reload(true).await?;
        self.holding.store(true, Ordering::Release);
        Ok(())
    }

    /// Renew (if holding).
    async fn renew(&mut self) -> Option<Result<owfs_meta::LeaseResp, ClientError>> {
        if !self.holding() {
            return None;
        }
        let sent = now_ms();
        let renewal = self.meta.lease_acquire(self.ino, &self.holder, true).await;
        if renewal.is_ok() {
            self.renewed(sent);
        }
        Some(renewal)
    }

    /// Hand over if asked and nothing is buffered; write back when idle.
    async fn after_renewal(&mut self, renewal: Result<owfs_meta::LeaseResp, ClientError>, cache: &mut Data) {
        match renewal {
            Ok(r) if r.release_requested => {
                // Hand over with everything in stripes (not just the log).
                if cache.destage().await.is_ok() {
                    let _ = self.meta.lease_release(self.ino, &self.holder).await;
                    self.set_holding(false);
                    tracing::info!(holder = %self.holder, "write lease handed over");
                }
            }
            Ok(_) => {
                // Idle-ish: fold logged writes into stripes so logs stay short.
                if cache.dirty() {
                    match lat::timed(Stage::SessIdleWriteback, cache.idle_writeback()).await {
                        Ok(()) => {}
                        Err(e @ ClientError::Fs(FsError::Stale)) => {
                            tracing::error!(holder = %self.holder, error = %e, "write-back fenced off: lease lost");
                            self.set_holding(false);
                        }
                        Err(e) => tracing::warn!(error = %e, "background write-back failed; will retry"),
                    }
                }
                if let Err(e) = lat::timed(Stage::SessMaintain, cache.maintain()).await {
                    tracing::warn!(error = %e, "segment cleaner failed; will retry");
                }
            }
            Err(ClientError::Fs(FsError::Busy)) => {
                tracing::error!(holder = %self.holder, dirty = cache.dirty(), "write lease lost (renewal missed)");
                self.set_holding(false);
            }
            Err(e) => tracing::warn!(error = %e, "lease renewal failed; retrying"),
        }
    }

    fn reload_due(&self) -> bool {
        !self.holding() && self.last_reload.elapsed() > Duration::from_secs(1)
    }

    async fn before_read(&mut self, cache: &mut Data) {
        if !self.holding() && !cache.read_only() && self.last_reload.elapsed() > Duration::from_secs(1) {
            // A reader that can't refresh keeps serving what it has: say so
            // (durability.md 5: a reader's staleness is bounded only while
            // its refreshes succeed).
            if let Err(e) = cache.reload(false).await {
                tracing::warn!(error = %e, "reader refresh failed; serving the previous view");
            }
            self.last_reload = Instant::now();
        }
    }

    async fn release(&mut self) {
        if self.holding() {
            let _ = self.meta.lease_release(self.ino, &self.holder).await;
            self.set_holding(false);
        }
    }
}
