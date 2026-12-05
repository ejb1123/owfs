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
/// How much older than its last successful refresh a passive reader's
/// view may be when it serves a read (main's decision on the jepsen reader
/// violations). Past it, reads fail (EIO) until a refresh succeeds. Writer
/// and snapshot sessions are exempt: they are their own source of truth.
pub const READER_STALE_MAX: Duration = Duration::from_secs(5);

pub fn errno(e: &ClientError) -> i32 {
    match e {
        // Logged (rate-limited) by the session, not once per request.
        ClientError::Stale { .. } => 5, // EIO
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
    cache: Arc<RwLock<Data>>,
    lease: Mutex<WriteLease>,
    /// The background segment cleaner (writer, segment volumes only).
    cleaner: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Holds guest writes while the cluster is nearly full (set by the cleaner).
    space: Arc<SpaceGate>,
    segments: bool,
    /// Mirrors `WriteLease::holding` (see module docs).
    holding: Arc<AtomicBool>,
    /// `WriteLease::valid_until` (see module docs).
    valid_until: Arc<AtomicU64>,
    /// `WriteLease::fresh_ms`: when this view was last known current.
    fresh_ms: Arc<AtomicU64>,
    /// When a refused stale read was last logged (`now_ms()`).
    stale_logged_ms: AtomicU64,
    /// Every write and zeroing is durable before it's acknowledged (W11:
    /// the volume's write-through flag, or `OWFS_WRITE_THROUGH=1`).
    write_through: bool,
    stats: Arc<crate::metrics::VolumeStats>,
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some(h) = self.cleaner.lock().unwrap().take() {
            h.abort();
        }
    }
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
// One per open volume: size doesn't matter, and a Box would add an
// indirection on every I/O.
#[allow(clippy::large_enum_variant)]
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
        // Boxed: a cold path (lease changes, reader refresh) whose futures
        // (replay, takeover rewrite) would otherwise be part of every
        // write's future; debug builds overflowed a 2 MiB test stack.
        match self {
            Data::Stripes(c) => Box::pin(c.reload(as_writer)).await,
            Data::Segments(v) => Box::pin(v.reload(as_writer)).await,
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
        // The opened view is current as of when opening started (READER_STALE_MAX).
        let opened_at = now_ms();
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
            lease.fresh_ms.store(opened_at, Ordering::Release);
            let (holding, valid_until, fresh_ms) = (lease.holding.clone(), lease.valid_until.clone(), lease.fresh_ms.clone());
            let read_only = v.read_only();
            return Ok(Self {
                name: export.to_string(),
                ino: vol.ino,
                meta: vols.meta().clone(),
                read_only,
                cache: Arc::new(RwLock::new(Data::Segments(v))),
                cleaner: Default::default(),
                space: Default::default(),
                segments: true,
                lease: Mutex::new(lease),
                holding,
                valid_until,
                fresh_ms,
                stale_logged_ms: AtomicU64::new(0),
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
        lease.fresh_ms.store(opened_at, Ordering::Release);
        let (holding, valid_until, fresh_ms) = (lease.holding.clone(), lease.valid_until.clone(), lease.fresh_ms.clone());
        Ok(Self {
            name: export.to_string(),
            ino: vol.ino,
            meta: vols.meta().clone(),
            read_only: cache.read_only(),
            cache: Arc::new(RwLock::new(Data::Stripes(cache))),
            cleaner: Default::default(),
            space: Default::default(),
            segments: false,
            lease: Mutex::new(lease),
            holding,
            valid_until,
            fresh_ms,
            stale_logged_ms: AtomicU64::new(0),
            write_through,
            stats: crate::metrics::volume(export),
        })
    }

    /// Segment-log counters and space accounting (None for stripe volumes).
    pub async fn seg_stats(&self) -> Option<owfs_client::seglog::SegStats> {
        self.cache.read().await.shared().map(|v| v.stats())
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
        if let Err(e) = self.check_fresh() {
            op.done(len, false);
            return Err(e);
        }
        let r = lat::timed(Stage::SessRead, async { self.cache.read().await.read(off, len).await }).await;
        op.done(len, r.is_ok());
        r
    }

    /// A passive reader may serve its view only while it is at most
    /// `READER_STALE_MAX` older than its last successful refresh.
    fn check_fresh(&self) -> Result<(), ClientError> {
        if self.read_only || self.holding.load(Ordering::Acquire) {
            return Ok(());
        }
        let now = now_ms();
        let age_ms = now.saturating_sub(self.fresh_ms.load(Ordering::Acquire));
        if age_ms <= READER_STALE_MAX.as_millis() as u64 {
            return Ok(());
        }
        let last = self.stale_logged_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) >= 10_000
            && self.stale_logged_ms.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_ok()
        {
            tracing::warn!(volume = %self.name, age_ms, "reader view too old (refreshes failing): refusing reads");
        }
        self.stats.reader_stale_refused();
        Err(ClientError::Stale { age_ms })
    }

    /// Write; with `fua`, durable before returning.
    pub async fn write(&self, off: u64, data: &[u8], fua: bool) -> Result<(), ClientError> {
        let op = self.stats.start(crate::metrics::Op::Write);
        // Before any lock: the cleaner may need the exclusive one to free space.
        self.space.wait(data.len() as u64).await;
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
        // Just became the writer: a segment volume's cleaner (and its space
        // watcher) must run from the first write, not from the next tick.
        self.ensure_cleaner();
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

    #[doc(hidden)]
    /// Test hook: a reader's refreshes fail (as with metadata unreachable).
    pub async fn fail_refreshes_for_test(&self, on: bool) {
        self.lease.lock().await.fail_refresh_for_test = on;
    }

    /// Test hook: make each refresh take `d` longer (a loaded cluster).
    pub async fn slow_refreshes_for_test(&self, d: Duration) {
        self.lease.lock().await.slow_refresh_for_test = d;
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
        drop(cache);
        drop(l);
        self.ensure_cleaner();
    }

    /// Start the background cleaner if this session is a segment volume's
    /// writer and none is running (it stops by itself when the lease goes).
    fn ensure_cleaner(&self) {
        if !self.segments || self.read_only || !self.holding.load(Ordering::Acquire) {
            return;
        }
        let mut c = self.cleaner.lock().unwrap();
        if c.as_ref().is_none_or(|h| h.is_finished()) {
            let (cache, holding, space, ino) = (self.cache.clone(), self.holding.clone(), self.space.clone(), self.ino);
            *c = Some(tokio::spawn(cleaner_loop(cache, holding, space, ino)));
        }
    }

    fn stop_cleaner(&self) {
        if let Some(h) = self.cleaner.lock().unwrap().take() {
            h.abort();
        }
        self.space.reset();
    }

    /// Write everything back and give up the lease. Buffered writes are only
    /// *promised* durable after a flush, but there's no reason to drop them.
    pub async fn close(&self) {
        self.stop_cleaner();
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

/// Segment cleaner: most victim epochs per pass. A pass writes its
/// relocated blocks before anything is freed, so it takes as many as fit
/// in the room above the floor, counting each as a full epoch (at least
/// one; the per-batch room check stops it if that's still too many).
const CLEAN_VICTIMS: u64 = 8;
/// Guest writes leave this fraction of the cluster (plus two checkpoints)
/// free: each space poll grants what's above it as a write budget, and
/// writes wait while it's spent (or the cleaner has nothing left to free).
/// So near full, guest writes are metered by what the cleaner frees, poll
/// by poll, instead of an open/closed gate with hysteresis (which starved
/// them for seconds and then let them through in bursts). The reserve is
/// the cleaner's room to relocate, plus segments in flight and space freed
/// only after the grace period.
const SPACE_GATE_ON: f64 = 0.05;
/// How often the cleaner's watcher asks the chunk servers about space.
const SPACE_POLL: Duration = Duration::from_millis(250);
/// The cleaner never relocates into the last 1% of the cluster plus room
/// for two map checkpoints (`SpaceGate::ckpt_reserve`): freeing needs a
/// checkpoint, and the previous one stays until its epoch is freed too.
const CLEAN_FLOOR: f64 = 0.01;

/// Freed epochs' chunks are deleted after this grace (readers elsewhere
/// refresh their map within about a second, and before any read once
/// that's due). `OWFS_CLEAN_GRACE_MS` overrides it.
fn clean_grace() -> Duration {
    static G: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *G.get_or_init(|| {
        let ms = std::env::var("OWFS_CLEAN_GRACE_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10_000);
        Duration::from_millis(ms)
    })
}

/// Cleaner pacing from the cluster's free fraction (counting space already
/// reclaimed but not yet deleted): the highest live fraction a victim may
/// have, and the pause between passes. Plenty free: only epochs under half
/// live, one pass a second (cheap, keeps the overhead bounded). Less free:
/// continuously, and costlier victims as space runs out.
pub fn clean_policy(free: f64) -> (f64, Duration) {
    const RELAXED: f64 = 0.30;
    const URGENT: f64 = 0.05;
    if free >= RELAXED {
        (0.5, Duration::from_secs(1))
    } else if free <= URGENT {
        (0.98, Duration::ZERO)
    } else {
        (0.5 + (RELAXED - free) / (RELAXED - URGENT) * 0.48, Duration::ZERO)
    }
}

/// Holds guest writes while space is critically low.
struct SpaceGate {
    low: AtomicBool,
    freed: tokio::sync::Notify,
    /// Latest cluster usage (bytes), from the watcher.
    used: AtomicU64,
    total: AtomicU64,
    /// The cleaner has nothing to clean and nothing coming: never hold
    /// writes then (they'd only wait out the patience and fail anyway).
    nothing_to_free: AtomicBool,
    /// Raw bytes guest writes may still use before the gate closes: each
    /// poll grants (free − `SPACE_GATE_ON` × total), each write charges its
    /// size × `raw_per_byte`. So writes faster than the polls can't run the
    /// drives full between two polls (the cleaner's relocations aren't
    /// charged: the margin is their reserve). i64::MAX until the first poll.
    budget: std::sync::atomic::AtomicI64,
    /// Raw bytes per guest byte (parity and chunk headers), in 1/1024ths.
    raw_per_byte_k: AtomicU64,
    /// Raw bytes of two map checkpoints (set by the cleaner each step): kept
    /// free on top of both the guest reserve and the cleaner's floor. A
    /// randomly overwritten volume's map grows to tens of MB, more than a
    /// fixed percentage of a small cluster.
    ckpt_reserve: AtomicU64,
    /// When "nearly full" was last logged (ms since the epoch).
    warned_ms: AtomicU64,
}

impl Default for SpaceGate {
    fn default() -> Self {
        Self {
            low: AtomicBool::new(false),
            freed: tokio::sync::Notify::new(),
            used: AtomicU64::new(0),
            total: AtomicU64::new(0),
            nothing_to_free: AtomicBool::new(false),
            budget: std::sync::atomic::AtomicI64::new(i64::MAX),
            raw_per_byte_k: AtomicU64::new(2048),
            ckpt_reserve: AtomicU64::new(0),
            warned_ms: AtomicU64::new(0),
        }
    }
}

impl SpaceGate {
    /// No cleaner (lease gone, session closing): no budget, no gate.
    fn reset(&self) {
        self.budget.store(i64::MAX, Ordering::Relaxed);
        self.set(false);
    }

    fn set(&self, low: bool) {
        if low {
            // Metered poll by poll near full: log it once a minute, not on
            // every closing.
            if !self.low.swap(true, Ordering::AcqRel) {
                let now = now_ms();
                let last = self.warned_ms.load(Ordering::Relaxed);
                if now.saturating_sub(last) >= 60_000 && self.warned_ms.compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed).is_ok() {
                    tracing::warn!("cluster nearly full: guest writes are paced by the segment cleaner");
                }
            }
        } else if self.low.swap(false, Ordering::AcqRel) {
            self.freed.notify_waiters();
        }
    }

    /// Space watcher: refresh usage every `SPACE_POLL` and grant the next
    /// write budget, whatever the cleaner is busy with.
    async fn watch(self: Arc<Self>, data: owfs_client::Client) {
        let l = *data.layout();
        let (k, n, blocks) = (l.data_shards() as u64, (l.data_shards() + l.parity_shards()) as u64, (l.chunk_size() / 4096).max(1) as u64);
        // Parity, plus one 4 KiB chunk header per shard of `blocks` blocks.
        self.raw_per_byte_k.store(1024 * n * (blocks + 1) / (k * blocks), Ordering::Relaxed);
        loop {
            let (used, total) = owfs_client::seglog::cluster_usage(&data).await;
            self.used.store(used, Ordering::Relaxed);
            self.total.store(total, Ordering::Relaxed);
            if total == 0 {
                // Nobody answered: don't guess, don't hold writes.
                self.budget.store(i64::MAX, Ordering::Relaxed);
                self.set(false);
                tokio::time::sleep(SPACE_POLL).await;
                continue;
            }
            let free_bytes = total.saturating_sub(used);
            let ckpt = self.ckpt_reserve.load(Ordering::Relaxed);
            let reserve = (SPACE_GATE_ON * total as f64) as u64 + ckpt;
            let budget = free_bytes.saturating_sub(reserve).min(i64::MAX as u64) as i64;
            self.budget.store(budget, Ordering::Relaxed);
            self.set(budget == 0 && !self.nothing_to_free.load(Ordering::Acquire));
            tokio::time::sleep(SPACE_POLL).await;
        }
    }

    /// Charge a guest write of `len` bytes; wait (at most the write
    /// patience) while space is low or the budget is spent.
    async fn wait(&self, len: u64) {
        let raw = (len.saturating_mul(self.raw_per_byte_k.load(Ordering::Relaxed)) / 1024).min(i64::MAX as u64) as i64;
        let left = self.budget.fetch_sub(raw, Ordering::AcqRel).saturating_sub(raw);
        if left < 0 {
            // "Nothing to free" was the cleaner's verdict before these
            // writes: they may have made garbage. Close the gate and let the
            // cleaner's next step decide again (it reopens via the watcher).
            self.nothing_to_free.store(false, Ordering::Release);
            self.set(true);
        }
        if !self.low.load(Ordering::Acquire) {
            return;
        }
        let deadline = tokio::time::Instant::now() + owfs_client::write_patience();
        loop {
            let n = self.freed.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if !self.low.load(Ordering::Acquire) {
                return;
            }
            if tokio::time::timeout_at(deadline, n).await.is_err() {
                return; // let the write try (and fail) rather than hang
            }
        }
    }
}

/// The background segment cleaner of a writer session. Each step takes
/// the cache lock *shared* (guest I/O continues; the relocation checks make
/// that safe) and only briefly, so lease work and handover get through;
/// only freeing (checkpoint + `EpochFree`) takes it exclusively. Stops when
/// the session is no longer the writer.
async fn cleaner_loop(cache: Arc<RwLock<Data>>, holding: Arc<AtomicBool>, space: Arc<SpaceGate>, ino: u64) {
    let data = match &*cache.read().await {
        Data::Segments(v) => v.data_client(),
        Data::Stripes(_) => return,
    };
    // Run `f` on the volume under the shared lock, if still the writer.
    macro_rules! with_vol {
        (|$v:ident| $e:expr) => {{
            let c = cache.read().await;
            match &*c {
                Data::Segments($v) if holding.load(Ordering::Acquire) => Some($e),
                _ => None,
            }
        }};
    }
    struct AbortOnDrop(tokio::task::JoinHandle<()>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    // However the cleaner ends (returns, or aborted with the session), the
    // gate must not stay closed.
    struct ResetOnDrop(Arc<SpaceGate>);
    impl Drop for ResetOnDrop {
        fn drop(&mut self) {
            self.0.reset();
        }
    }
    // (Declared before the watcher: dropped after it, once it's aborted.)
    let _reset = ResetOnDrop(space.clone());
    let _watcher = AbortOnDrop(tokio::spawn(space.clone().watch(data.clone())));
    let mut failing = false;
    loop {
        // First usage reading (the watcher's first poll) before deciding.
        if space.total.load(Ordering::Relaxed) == 0 {
            let (used, total) = owfs_client::seglog::cluster_usage(&data).await;
            space.used.store(used, Ordering::Relaxed);
            space.total.store(total, Ordering::Relaxed);
        }
        let (used, total) = (space.used.load(Ordering::Relaxed), space.total.load(Ordering::Relaxed));
        let Some((reclaim, map_bytes, seg_blocks)) = with_vol!(|v| (v.reclaimable_bytes(), v.map_bytes(), v.segment_blocks())) else {
            space.reset();
            return;
        };
        let rk = space.raw_per_byte_k.load(Ordering::Relaxed);
        let ckpt = 2 * map_bytes * rk / 1024;
        space.ckpt_reserve.store(ckpt, Ordering::Relaxed);
        let free = if total > 0 { (total.saturating_sub(used) + reclaim).saturating_sub(ckpt).min(total) as f64 / total as f64 } else { 1.0 };
        let (max_live, pause) = clean_policy(free);
        let epoch_raw = (seg_blocks * owfs_client::seglog::SEGS_PER_EPOCH * 4096 * rk / 1024).max(1);
        let room = total.saturating_sub(used).saturating_sub((CLEAN_FLOOR * total as f64) as u64 + ckpt);
        let victims = (room / epoch_raw).clamp(1, CLEAN_VICTIMS) as usize;
        tracing::debug!(ino, used, total, reclaim, ckpt, free, max_live, gate = space.low.load(Ordering::Relaxed), "segment cleaner step");
        let mut idle = false;
        let mut starved = false;
        // What a pass may move: a quarter of the room (so space comes back,
        // and guest writes resume, every few hundred MB near full).
        let move_blocks = (room / 4) * 1024 / rk.max(1) / 4096;
        match with_vol!(|v| v.clean_plan_within(max_live, owfs_client::seglog::RELEASED_MAX_LIVE.min(max_live), victims, move_blocks).await) {
            None => return,
            Some(Ok(Some(mut pass))) => {
                space.nothing_to_free.store(false, Ordering::Release);
                let mut ok = true;
                while ok && !pass.done() {
                    // A pass writes its relocations before anything is
                    // freed: only go on while they fit above the floor kept
                    // for checkpoints. Otherwise let pending frees land first.
                    let (used, total) = (space.used.load(Ordering::Relaxed), space.total.load(Ordering::Relaxed));
                    let need = pass.remaining() * 4096 * rk / 1024;
                    if total > 0 && need + (CLEAN_FLOOR * total as f64) as u64 + ckpt > total.saturating_sub(used) {
                        tracing::debug!(ino, need, free = total.saturating_sub(used), "segment cleaner: no room for this pass yet");
                        starved = true;
                        ok = false;
                        break;
                    }
                    match with_vol!(|v| v.clean_batch(&mut pass, owfs_client::seglog::CLEAN_BATCH_SEGS).await) {
                        None => return,
                        Some(Err(e)) => {
                            tracing::warn!(ino, error = %e, "segment cleaner pass failed; will retry");
                            ok = false;
                        }
                        Some(Ok(())) => {}
                    }
                }
                if ok {
                    match with_vol!(|v| v.clean_finish(pass).await) {
                        None => return,
                        Some(Err(e)) => tracing::warn!(ino, error = %e, "segment cleaner pass failed; will retry"),
                        Some(Ok(_)) => {}
                    }
                } else if with_vol!(|v| v.clean_abandon(pass)).is_none() {
                    return;
                }
                failing = !ok && !starved;
            }
            Some(Ok(None)) => {
                idle = true;
                // No victim under the current limit isn't the same as
                // nothing to free: overwrites leave garbage the next, tighter
                // pass takes. Only with (almost) no garbage at all and nothing
                // coming back is holding writes pointless.
                let garbage = with_vol!(|v| v.garbage_blocks() >= v.segment_blocks()).unwrap_or(false);
                space.nothing_to_free.store(reclaim == 0 && !garbage, Ordering::Release);
            }
            Some(Err(e)) => {
                tracing::warn!(ino, error = %e, "segment cleaner failed; will retry");
                failing = true;
            }
        }
        // Free emptied victims. Those older than the latest checkpoint need
        // nothing more (`free_covered`); the rest need a new checkpoint, a
        // map dump that can be larger than what one nearly-full victim wins
        // back (a randomly overwritten map is tens of MB; a 90%-live victim
        // nets a tenth of its 48 MiB). So those wait until their net gain
        // covers two checkpoints, or the cleaner is out of room or of work
        // (or a periodic checkpoint covers them first).
        let Some((waiting, _, _)) = with_vol!(|v| v.cleaned_waiting()) else { return };
        if waiting > 0 {
            let mut c = cache.write().await;
            if let (Data::Segments(v), true) = (&mut *c, holding.load(Ordering::Acquire)) {
                if let Err(e) = v.free_covered().await {
                    tracing::warn!(ino, error = %e, "segment cleaner could not free epochs; will retry");
                }
                let (waiting, _, net) = v.cleaned_waiting();
                if waiting > 0 && (idle || starved || net * rk / 1024 >= ckpt) {
                    if let Err(e) = v.free_cleaned().await {
                        tracing::warn!(ino, error = %e, "segment cleaner could not free epochs; will retry");
                    }
                }
            }
        }
        // Take the due list under the cache lock, delete outside it: against
        // a silent node each delete batch waits for the request timeout, and
        // a held read lock queues the session's writer (and, behind it, every
        // guest write) for that long (W4).
        let Some(purge) = with_vol!(|v| v.take_purge(clean_grace())) else { return };
        if purge.epochs() > 0 {
            purge.run().await;
        }
        let wait = if failing || idle {
            Duration::from_secs(1)
        } else if starved {
            Duration::from_millis(200) // freed chunks come back after the grace
        } else {
            pause
        };
        if !wait.is_zero() {
            tokio::time::sleep(wait).await;
        }
    }
}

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
    /// The lease generation our writes carry (from the acquire).
    gen: Option<u64>,
    last_reload: Instant,
    /// `now_ms()` when the view was last known current: opened, refreshed
    /// successfully, or the lease changed hands (shared with `Session`).
    fresh_ms: Arc<AtomicU64>,
    /// Refreshes that failed in a row, and when that was last logged.
    refresh_failures: u64,
    refresh_logged: Option<Instant>,
    fail_refresh_for_test: bool,
    slow_refresh_for_test: Duration,
    /// The volume's metrics (observe's reader-staleness counters).
    stats: Arc<crate::metrics::VolumeStats>,
}

impl WriteLease {
    fn new(meta: MetaClient, ino: u64, export: &str) -> Self {
        static CONN: AtomicU64 = AtomicU64::new(0);
        let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
            .map(|h| h.trim().to_string())
            .unwrap_or_else(|_| "host".into());
        let holder = format!("{host}:{}:{}:{export}", std::process::id(), CONN.fetch_add(1, Ordering::Relaxed));
        Self {
            meta,
            ino,
            holder,
            holding: Arc::default(),
            valid_until: Arc::default(),
            gen: None,
            last_reload: Instant::now(),
            fresh_ms: Arc::new(AtomicU64::new(now_ms())), // opening replayed the log
            refresh_failures: 0,
            refresh_logged: None,
            fail_refresh_for_test: false,
            slow_refresh_for_test: Duration::ZERO,
            stats: crate::metrics::volume(export),
        }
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
        // Either way the view is current right now (a writer's always is).
        self.fresh_ms.store(now_ms(), Ordering::Release);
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
        self.gen = gen;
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
        match &renewal {
            // A new generation: the lease went to another writer and came
            // back (a renewal held up past a takeover, granted after the
            // other writer let go). Our view predates that writer's data:
            // let go, and take it over properly (replay) on the next write.
            Ok(r) if r.gen.is_some() && self.gen.is_some() && r.gen != self.gen => {
                tracing::error!(holder = %self.holder, ours = ?self.gen, granted = ?r.gen, "write lease was someone else's in between: dropping it");
                let _ = self.meta.lease_release(self.ino, &self.holder).await;
                return Some(Err(ClientError::Fs(FsError::Stale)));
            }
            Ok(_) => self.renewed(sent),
            Err(_) => {}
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
            }
            Err(ClientError::Fs(FsError::Busy | FsError::Stale)) => {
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
            // The refreshed view is current as of when the refresh started
            // (it sees everything acknowledged before then), not when it
            // ends: a refresh that takes seconds under load must not extend
            // the READER_STALE_MAX window by its own duration.
            let started = now_ms();
            if !self.slow_refresh_for_test.is_zero() {
                tokio::time::sleep(self.slow_refresh_for_test).await;
            }
            let r = match self.fail_refresh_for_test {
                true => Err(ClientError::Meta("refresh failure injected (test)".into())),
                false => cache.reload(false).await,
            };
            match r {
                Ok(()) => {
                    self.fresh_ms.fetch_max(started, Ordering::AcqRel);
                    self.stats.reader_refresh_ok();
                    if self.refresh_failures > 0 {
                        tracing::info!(ino = self.ino, failed = self.refresh_failures, "reader refresh works again");
                    }
                    self.refresh_failures = 0;
                }
                Err(e) => {
                    // Reads keep being served from the old view only up to
                    // READER_STALE_MAX (Session::check_fresh).
                    self.refresh_failures += 1;
                    self.stats.reader_refresh_failed();
                    if self.refresh_logged.is_none_or(|t| t.elapsed() >= Duration::from_secs(10)) {
                        self.refresh_logged = Some(Instant::now());
                        tracing::warn!(ino = self.ino, failed = self.refresh_failures, error = %e, "reader refresh failed");
                    }
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clean_policy_tightens_as_space_runs_out() {
        assert_eq!(clean_policy(0.5), (0.5, Duration::from_secs(1)));
        assert_eq!(clean_policy(0.05).0, 0.98);
        assert_eq!(clean_policy(0.01).1, Duration::ZERO);
        let (a, b) = (clean_policy(0.25).0, clean_policy(0.10).0);
        assert!(0.5 < a && a < b && b < 0.98, "{a} {b}");
    }

    /// Writes spend the budget a poll granted; once it's gone they wait
    /// (until freed, or the patience), unless the cleaner has nothing to
    /// free; a reset (no cleaner) opens the gate.
    #[tokio::test]
    async fn space_gate_budget() {
        owfs_client::set_write_patience(Duration::from_millis(200));
        let g = Arc::new(SpaceGate::default());
        g.raw_per_byte_k.store(1024, Ordering::Relaxed);
        g.budget.store(10_000, Ordering::Relaxed);
        g.wait(4096).await;
        g.wait(4096).await;
        assert!(!g.low.load(Ordering::Relaxed));
        let t = Instant::now();
        g.wait(4096).await; // over budget: closes, waits out the patience
        assert!(g.low.load(Ordering::Relaxed));
        assert!(t.elapsed() >= Duration::from_millis(150), "{:?}", t.elapsed());
        // Opened while waiting: the waiter goes at once.
        let w = {
            let g = g.clone();
            tokio::spawn(async move {
                let t = Instant::now();
                g.wait(1).await;
                t.elapsed()
            })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        g.reset();
        assert!(w.await.unwrap() < Duration::from_millis(150));
        assert_eq!(g.budget.load(Ordering::Relaxed), i64::MAX);
        // "Nothing to free" predates the writes that spend the budget: they
        // close the gate and clear it, for the cleaner to decide again.
        g.budget.store(0, Ordering::Relaxed);
        g.nothing_to_free.store(true, Ordering::Relaxed);
        g.wait(4096).await;
        assert!(g.low.load(Ordering::Relaxed));
        assert!(!g.nothing_to_free.load(Ordering::Relaxed));
    }
}
