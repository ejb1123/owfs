//! NBD (Network Block Device) server exporting owfs volumes.
//!
//! QEMU speaks NBD natively (`nbd+unix:///<volume>?socket=<path>`), so a VM
//! disk can go straight to owfs with no kernel block device in between. The
//! kernel client (`nbd-client`) gives a `/dev/nbdX` for host-side tools.
//!
//! Protocol: fixed newstyle handshake with OPT_GO / OPT_INFO / OPT_LIST /
//! OPT_EXPORT_NAME, simple replies; commands READ, WRITE (+FUA), FLUSH, TRIM,
//! WRITE_ZEROES, DISC. Spec: https://github.com/NetworkBlockDevice/nbd/blob/master/doc/proto.md
//!
//! Each connection gets a write-back `StripeCache`; FLUSH and FUA map to
//! `StripeCache::flush`, which is the durability point, matching a disk with a
//! volatile write cache. Any number of clients may connect to a volume, on
//! any host; a cluster-wide write lease (taken on first write, handed over
//! cooperatively) ensures one writer at a time. That's what VM live
//! migration needs: the target connects before the source stops writing.

use crate::volume::{VolumeError, Volumes};
use owfs_client::cache::StripeCache;
use owfs_client::ClientError;
use std::io;
use std::path::Path;
use std::sync::Arc;
use owfs_client::meta::MetaClient;
use owfs_meta::fs::FsError;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};

// Handshake
const NBDMAGIC: u64 = 0x4e42_444d_4147_4943; // "NBDMAGIC"
const IHAVEOPT: u64 = 0x4948_4156_454F_5054; // "IHAVEOPT"
const REPLY_MAGIC: u64 = 0x0003_e889_0455_65a9;
const FLAG_FIXED_NEWSTYLE: u16 = 1 << 0;
const FLAG_NO_ZEROES: u16 = 1 << 1;

const OPT_EXPORT_NAME: u32 = 1;
const OPT_ABORT: u32 = 2;
const OPT_LIST: u32 = 3;
const OPT_INFO: u32 = 6;
const OPT_GO: u32 = 7;

const REP_ACK: u32 = 1;
const REP_SERVER: u32 = 2;
const REP_INFO: u32 = 3;
const REP_ERR_UNSUP: u32 = (1 << 31) + 1;
const REP_ERR_INVALID: u32 = (1 << 31) + 3;
const REP_ERR_UNKNOWN: u32 = (1 << 31) + 6;

const INFO_EXPORT: u16 = 0;
const INFO_BLOCK_SIZE: u16 = 3;

// Transmission
const REQ_MAGIC: u32 = 0x2560_9513;
const SIMPLE_REPLY_MAGIC: u32 = 0x6744_6698;
const CMD_READ: u16 = 0;
const CMD_WRITE: u16 = 1;
const CMD_DISC: u16 = 2;
const CMD_FLUSH: u16 = 3;
const CMD_TRIM: u16 = 4;
const CMD_WRITE_ZEROES: u16 = 6;
const CMD_FLAG_FUA: u16 = 1 << 0;

const TF_HAS_FLAGS: u16 = 1 << 0;
const TF_READ_ONLY: u16 = 1 << 1;
const TF_SEND_FLUSH: u16 = 1 << 2;
const TF_SEND_FUA: u16 = 1 << 3;
const TF_SEND_TRIM: u16 = 1 << 5;
const TF_SEND_WRITE_ZEROES: u16 = 1 << 6;
const TRANSMISSION_FLAGS: u16 = TF_HAS_FLAGS | TF_SEND_FLUSH | TF_SEND_FUA | TF_SEND_TRIM | TF_SEND_WRITE_ZEROES;

const EPERM: u32 = 1;
const EIO: u32 = 5;
const EINVAL: u32 = 22;
const ENOSPC: u32 = 28;

/// Largest single request accepted (and advertised).
pub const MAX_REQUEST: u32 = 32 << 20;

pub struct NbdServer {
    vols: Volumes,
    max_dirty: usize,
}

fn proto(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn errno(e: &ClientError) -> u32 {
    match e {
        ClientError::OutOfRange { .. } => EINVAL,
        ClientError::ReadOnly(_) => EPERM,
        ClientError::WriteQuorum { .. } => ENOSPC,
        other => {
            tracing::error!(error = %other, "nbd I/O error");
            EIO
        }
    }
}

enum Opened {
    Abort,
    Go(String, StripeCache),
}

impl NbdServer {
    pub fn new(vols: Volumes) -> Self {
        Self { vols, max_dirty: 64 }
    }

    pub async fn serve_unix(self: Arc<Self>, path: &Path) -> io::Result<()> {
        let _ = std::fs::remove_file(path); // stale socket from a previous run
        let listener = tokio::net::UnixListener::bind(path)?;
        tracing::info!(socket = %path.display(), "nbd server listening");
        loop {
            let (s, _) = listener.accept().await?;
            let me = self.clone();
            tokio::spawn(async move { me.connection(s).await });
        }
    }

    pub async fn serve_tcp(self: Arc<Self>, addr: &str) -> io::Result<()> {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tracing::info!(addr, "nbd server listening");
        loop {
            let (s, peer) = listener.accept().await?;
            s.set_nodelay(true)?;
            tracing::debug!(%peer, "nbd connection");
            let me = self.clone();
            tokio::spawn(async move { me.connection(s).await });
        }
    }

    async fn connection<S: AsyncRead + AsyncWrite + Unpin>(&self, s: S) {
        let (r, w) = tokio::io::split(s);
        let (mut r, mut w) = (BufReader::new(r), BufWriter::new(w));
        match self.handshake(&mut r, &mut w).await {
            Ok(Opened::Go(name, cache)) => {
                tracing::info!(volume = %name, size = cache.size(), "nbd export opened");
                let wl = WriteLease::new(self.vols.meta().clone(), cache.ino(), &name);
                if let Err(e) = transmission(&mut r, &mut w, cache, wl).await {
                    tracing::warn!(volume = %name, error = %e, "nbd connection ended with error");
                }
                tracing::info!(volume = %name, "nbd export closed");
            }
            Ok(Opened::Abort) => {}
            Err(e) => tracing::warn!(error = %e, "nbd handshake failed"),
        }
    }

    /// Export names: `volume` (read-write) or `volume@snapshot` (read-only).
    async fn open(&self, export: &str) -> Result<StripeCache, (u32, String)> {
        let (name, snap) = match export.split_once('@') {
            Some((v, s)) => (v, Some(s)),
            None => (export, None),
        };
        let vol = match self.vols.get(name).await {
            Ok(v) => v,
            Err(e @ (VolumeError::NotFound(_) | VolumeError::BadName(_))) => return Err((REP_ERR_UNKNOWN, e.to_string())),
            Err(e) => return Err((REP_ERR_INVALID, e.to_string())),
        };
        let (meta, data) = (self.vols.meta().clone(), self.vols.data().clone());
        let cache = match snap {
            Some(s) => StripeCache::open_snapshot(meta, data, vol.ino, s).await,
            None => StripeCache::open(meta, data, vol.ino, false, self.max_dirty).await.map(|mut c| {
                c.enable_wal();
                c
            }),
        }
        .map_err(|e| match e {
            ClientError::Fs(owfs_meta::fs::FsError::NotFound) => (REP_ERR_UNKNOWN, format!("no snapshot {export}")),
            e => (REP_ERR_INVALID, e.to_string()),
        })?;
        Ok(cache)
    }

    async fn handshake<R, W>(&self, r: &mut R, w: &mut W) -> io::Result<Opened>
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        w.write_u64(NBDMAGIC).await?;
        w.write_u64(IHAVEOPT).await?;
        w.write_u16(FLAG_FIXED_NEWSTYLE | FLAG_NO_ZEROES).await?;
        w.flush().await?;
        let cflags = r.read_u32().await?;
        if cflags & FLAG_FIXED_NEWSTYLE as u32 == 0 {
            return Err(proto("client doesn't support fixed newstyle negotiation"));
        }
        let no_zeroes = cflags & FLAG_NO_ZEROES as u32 != 0;

        loop {
            if r.read_u64().await? != IHAVEOPT {
                return Err(proto("bad option magic"));
            }
            let opt = r.read_u32().await?;
            let len = r.read_u32().await?;
            if len > 64 * 1024 {
                return Err(proto("option too long"));
            }
            let mut data = vec![0u8; len as usize];
            r.read_exact(&mut data).await?;

            match opt {
                OPT_EXPORT_NAME => {
                    // Old-style selection: no way to report errors, just hang up.
                    let name = String::from_utf8_lossy(&data).into_owned();
                    let cache = self.open(&name).await.map_err(|(_, m)| proto(m))?;
                    w.write_u64(cache.size()).await?;
                    w.write_u16(flags_for(cache.read_only())).await?;
                    if !no_zeroes {
                        w.write_all(&[0u8; 124]).await?;
                    }
                    w.flush().await?;
                    return Ok(Opened::Go(name, cache));
                }
                OPT_ABORT => {
                    reply(w, opt, REP_ACK, &[]).await?;
                    return Ok(Opened::Abort);
                }
                OPT_LIST => {
                    match self.vols.list().await {
                        Ok(vols) => {
                            for v in vols {
                                let mut d = (v.name.len() as u32).to_be_bytes().to_vec();
                                d.extend_from_slice(v.name.as_bytes());
                                reply(w, opt, REP_SERVER, &d).await?;
                            }
                            reply(w, opt, REP_ACK, &[]).await?;
                        }
                        Err(e) => reply(w, opt, REP_ERR_INVALID, e.to_string().as_bytes()).await?,
                    }
                }
                OPT_INFO | OPT_GO => {
                    let Some((name, wants_block_size)) = parse_info_request(&data) else {
                        reply(w, opt, REP_ERR_INVALID, b"malformed request").await?;
                        continue;
                    };
                    // INFO only describes; GO also opens (and leases) the export.
                    let read_only = name.contains('@');
                    let opened = if opt == OPT_GO {
                        match self.open(&name).await {
                            Ok(c) => Some((c.size(), Some(c))),
                            Err((code, msg)) => {
                                reply(w, opt, code, msg.as_bytes()).await?;
                                continue;
                            }
                        }
                    } else {
                        match self.vols.get(name.split('@').next().unwrap_or_default()).await {
                            Ok(v) => Some((v.size, None)),
                            Err(e) => {
                                reply(w, opt, REP_ERR_UNKNOWN, e.to_string().as_bytes()).await?;
                                continue;
                            }
                        }
                    };
                    let (size, open) = opened.unwrap();

                    let mut d = INFO_EXPORT.to_be_bytes().to_vec();
                    d.extend_from_slice(&size.to_be_bytes());
                    d.extend_from_slice(&flags_for(read_only).to_be_bytes());
                    reply(w, opt, REP_INFO, &d).await?;
                    if wants_block_size {
                        let mut d = INFO_BLOCK_SIZE.to_be_bytes().to_vec();
                        d.extend_from_slice(&1u32.to_be_bytes()); // minimum
                        d.extend_from_slice(&4096u32.to_be_bytes()); // preferred
                        d.extend_from_slice(&MAX_REQUEST.to_be_bytes()); // maximum
                        reply(w, opt, REP_INFO, &d).await?;
                    }
                    reply(w, opt, REP_ACK, &[]).await?;
                    if let Some(cache) = open {
                        return Ok(Opened::Go(name, cache));
                    }
                }
                _ => reply(w, opt, REP_ERR_UNSUP, &[]).await?,
            }
        }
    }
}

fn flags_for(read_only: bool) -> u16 {
    if read_only {
        TRANSMISSION_FLAGS | TF_READ_ONLY
    } else {
        TRANSMISSION_FLAGS
    }
}

/// OPT_INFO/OPT_GO payload: u32 name length, name, u16 count, u16 info types.
fn parse_info_request(d: &[u8]) -> Option<(String, bool)> {
    let n = u32::from_be_bytes(d.get(0..4)?.try_into().ok()?) as usize;
    let name = std::str::from_utf8(d.get(4..4 + n)?).ok()?.to_string();
    let count = u16::from_be_bytes(d.get(4 + n..6 + n)?.try_into().ok()?) as usize;
    let mut wants_block_size = false;
    for i in 0..count {
        let o = 6 + n + 2 * i;
        if u16::from_be_bytes(d.get(o..o + 2)?.try_into().ok()?) == INFO_BLOCK_SIZE {
            wants_block_size = true;
        }
    }
    Some((name, wants_block_size))
}

async fn reply<W: AsyncWrite + Unpin>(w: &mut W, opt: u32, typ: u32, data: &[u8]) -> io::Result<()> {
    w.write_u64(REPLY_MAGIC).await?;
    w.write_u32(opt).await?;
    w.write_u32(typ).await?;
    w.write_u32(data.len() as u32).await?;
    w.write_all(data).await?;
    w.flush().await
}


/// The cluster-wide write lease for one NBD connection. Taken lazily on the
/// first write (so a live-migration target can connect early), renewed in
/// the background, and handed over cooperatively when another client asks.
struct WriteLease {
    meta: MetaClient,
    ino: u64,
    holder: String,
    holding: bool,
    last_reload: Instant,
}

/// How often a holder renews (and checks for handover requests).
const RENEW_EVERY: Duration = Duration::from_millis(owfs_meta::LEASE_TTL.as_millis() as u64 / 3);
/// How long a would-be writer waits for the current holder to hand over.
const ACQUIRE_WAIT: Duration = Duration::from_secs(30);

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
    async fn ensure(&mut self, cache: &mut StripeCache) -> Result<(), ClientError> {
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

    /// Periodic: renew; hand over if asked and nothing is buffered.
    async fn tick(&mut self, cache: &mut StripeCache) {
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
                if cache.dirty_stripes() > 0 {
                    if let Err(e) = cache.destage().await {
                        tracing::warn!(error = %e, "background write-back failed; will retry");
                    }
                }
            }
            Err(ClientError::Fs(FsError::Busy)) => {
                tracing::error!(holder = %self.holder, dirty = cache.dirty_stripes(), "write lease lost (renewal missed)");
                self.holding = false;
            }
            Err(e) => tracing::warn!(error = %e, "lease renewal failed; retrying"),
        }
    }

    /// Is a periodic refresh of a non-writer's view due?
    fn reload_due(&self) -> bool {
        !self.holding && self.last_reload.elapsed() > Duration::from_secs(1)
    }

    /// Readers that aren't the writer refresh their view periodically, so
    /// they see another writer's changes.
    async fn before_read(&mut self, cache: &mut StripeCache) {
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

/// Reads served concurrently per connection.
const READ_CONCURRENCY: usize = 64;

/// Serve NBD commands. READs run concurrently (shared lock on the cache, so
/// a 32 MiB read and many small ones overlap their network fetches); WRITE,
/// TRIM, FLUSH and lease work are applied in arrival order under the
/// exclusive lock. Replies go out as they complete, in any order, which NBD
/// allows (matched by handle).
async fn transmission<R, W>(r: &mut R, w: &mut W, cache: StripeCache, mut lease: WriteLease) -> io::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let cache = Arc::new(tokio::sync::RwLock::new(cache));
    let (tx, mut rx) = tokio::sync::mpsc::channel::<(u32, u64, Vec<u8>)>(256);

    let writer = async {
        while let Some((err, handle, data)) = rx.recv().await {
            w.write_u32(SIMPLE_REPLY_MAGIC).await?;
            w.write_u32(err).await?;
            w.write_u64(handle).await?;
            if err == 0 {
                w.write_all(&data).await?;
            }
            if rx.is_empty() {
                w.flush().await?;
            }
        }
        w.flush().await
    };

    let commands = async {
        let tx = tx; // dropped when this block ends, so the writer finishes
        let limit = Arc::new(tokio::sync::Semaphore::new(READ_CONCURRENCY));
        let mut reads = tokio::task::JoinSet::new();
        let mut next_renew = tokio::time::Instant::now() + RENEW_EVERY;
        let reply = |res: Result<(), ClientError>, handle: u64| (res.err().map_or(0, |e| errno(&e)), handle, Vec::new());

        let result: io::Result<()> = async {
            loop {
                while reads.try_join_next().is_some() {}
                // Wait for the next request without consuming it (fill_buf is
                // cancel-safe), renewing the lease if it takes a while.
                tokio::select! {
                    buf = r.fill_buf() => {
                        if buf?.is_empty() {
                            return Ok(()); // client went away
                        }
                    }
                    _ = tokio::time::sleep_until(next_renew) => {
                        lease.tick(&mut *cache.write().await).await;
                        next_renew = tokio::time::Instant::now() + RENEW_EVERY;
                        continue;
                    }
                }
                let magic = r.read_u32().await?;
                if magic != REQ_MAGIC {
                    return Err(proto("bad request magic"));
                }
                let flags = r.read_u16().await?;
                let typ = r.read_u16().await?;
                let handle = r.read_u64().await?;
                let off = r.read_u64().await?;
                let len = r.read_u32().await?;
                if matches!(typ, CMD_READ | CMD_WRITE) && len > MAX_REQUEST {
                    return Err(proto(format!("request of {len} bytes exceeds maximum")));
                }
                let fua = flags & CMD_FLAG_FUA != 0;

                match typ {
                    CMD_READ => {
                        if lease.reload_due() {
                            lease.before_read(&mut *cache.write().await).await;
                        }
                        let permit = limit.clone().acquire_owned().await.expect("semaphore open");
                        let (cache, tx) = (cache.clone(), tx.clone());
                        reads.spawn(async move {
                            let res = cache.read().await.read(off, len as u64).await;
                            let msg = match res {
                                Ok(d) => (0, handle, d),
                                Err(e) => (errno(&e), handle, Vec::new()),
                            };
                            let _ = tx.send(msg).await;
                            drop(permit);
                        });
                    }
                    CMD_WRITE => {
                        let mut data = vec![0u8; len as usize];
                        r.read_exact(&mut data).await?;
                        let mut c = cache.write().await;
                        let mut res = lease.ensure(&mut c).await;
                        if res.is_ok() {
                            res = c.write(off, &data).await;
                        }
                        if res.is_ok() && fua {
                            res = c.flush().await;
                        }
                        drop(c);
                        let _ = tx.send(reply(res, handle)).await;
                    }
                    CMD_FLUSH => {
                        let res = cache.write().await.flush().await;
                        let _ = tx.send(reply(res, handle)).await;
                    }
                    CMD_TRIM | CMD_WRITE_ZEROES => {
                        let mut c = cache.write().await;
                        let mut res = lease.ensure(&mut c).await;
                        if res.is_ok() {
                            res = c.zero(off, len as u64).await;
                        }
                        if res.is_ok() && fua {
                            res = c.flush().await;
                        }
                        drop(c);
                        let _ = tx.send(reply(res, handle)).await;
                    }
                    CMD_DISC => return Ok(()),
                    _ => {
                        let _ = tx.send((EINVAL, handle, Vec::new())).await;
                    }
                }
            }
        }
        .await;

        while reads.join_next().await.is_some() {}
        // Write back whatever is buffered, whether the client disconnected
        // cleanly or not (it's only *promised* durable after FLUSH, but
        // there's no reason to throw it away).
        let mut c = cache.write().await;
        if c.dirty_stripes() > 0 {
            // Write everything back (the log alone would leave the next
            // writer a replay to do).
            if let Err(e) = c.destage().await {
                tracing::error!(error = %e, "failed to write back on disconnect");
            }
        }
        drop(c);
        lease.release().await;
        result
    };

    let (cmd, wr) = tokio::join!(commands, writer);
    cmd.and(wr)
}

impl NbdServer {
    /// `serve_unix` taking an owned path, for `tokio::spawn`.
    pub async fn serve_unix_owned(self: Arc<Self>, path: std::path::PathBuf) -> io::Result<()> {
        self.serve_unix(&path).await
    }
}
