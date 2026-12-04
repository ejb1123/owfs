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

use crate::session::{OpenError, Session, RENEW_EVERY};
use crate::volume::Volumes;
use owfs_client::ClientError;
use std::io;
use std::path::Path;
use std::sync::Arc;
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

const EINVAL: u32 = 22;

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
    crate::session::errno(e) as u32
}

// One per connection, never in a hot collection: boxing would buy nothing.
#[allow(clippy::large_enum_variant)]
enum Opened {
    Abort,
    Go(Session),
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
            Ok(Opened::Go(session)) => {
                let name = session.name().to_string();
                let size = session.size().await;
                tracing::info!(volume = %name, size, "nbd export opened");
                if let Err(e) = transmission(&mut r, &mut w, Arc::new(session)).await {
                    tracing::warn!(volume = %name, error = %e, "nbd connection ended with error");
                }
                tracing::info!(volume = %name, "nbd export closed");
            }
            Ok(Opened::Abort) => {}
            Err(e) => tracing::warn!(error = %e, "nbd handshake failed"),
        }
    }

    /// Export names: `volume` (read-write) or `volume@snapshot` (read-only).
    async fn open(&self, export: &str) -> Result<Session, (u32, String)> {
        Session::open(&self.vols, export, self.max_dirty).await.map_err(|e| match e {
            OpenError::Unknown(m) => (REP_ERR_UNKNOWN, m),
            OpenError::Invalid(m) => (REP_ERR_INVALID, m),
        })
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
                    let session = self.open(&name).await.map_err(|(_, m)| proto(m))?;
                    w.write_u64(session.size().await).await?;
                    w.write_u16(flags_for(session.read_only())).await?;
                    if !no_zeroes {
                        w.write_all(&[0u8; 124]).await?;
                    }
                    w.flush().await?;
                    return Ok(Opened::Go(session));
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
                            Ok(c) => Some((c.size().await, Some(c))),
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
                    if let Some(session) = open {
                        return Ok(Opened::Go(session));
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


/// Reads served concurrently per connection.
const READ_CONCURRENCY: usize = 64;
/// Writes in flight per connection (their payloads are buffered here).
const WRITE_CONCURRENCY: usize = 64;

/// Serve NBD commands. READs and WRITEs run concurrently: reads under the
/// cache's shared lock (a 32 MiB read and many small ones overlap their
/// network fetches), writes as their own tasks, so the connection keeps
/// reading requests while a write waits for write-back, and the stripes
/// partial writes patch are fetched in parallel (the session serializes
/// the patching itself). The order of overlapping writes in flight is
/// undefined, as on a disk. FLUSH waits for every write in flight first
/// (it covers at least every write already replied to, as NBD requires),
/// TRIM / WRITE_ZEROES too, so a zeroing never races a write it followed.
/// Replies go out as they complete, in any order, which NBD allows
/// (matched by handle).
async fn transmission<R, W>(r: &mut R, w: &mut W, session: Arc<Session>) -> io::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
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
        let wlimit = Arc::new(tokio::sync::Semaphore::new(WRITE_CONCURRENCY));
        let mut writes = tokio::task::JoinSet::new();
        let mut next_renew = tokio::time::Instant::now() + RENEW_EVERY;
        let reply = |res: Result<(), ClientError>, handle: u64| (res.err().map_or(0, |e| errno(&e)), handle, Vec::new());

        // The size as last seen here: volumes only grow, so a request past
        // it is the only one that needs to look again (the kernel grew the
        // device after `owfsctl volume resize`, NBD_SET_SIZE). Kept locally
        // so the command loop never waits on the cache lock for it.
        let mut known_size = session.size().await;
        let result: io::Result<()> = async {
            loop {
                while reads.try_join_next().is_some() {}
                while writes.try_join_next().is_some() {}
                // Wait for the next request without consuming it (fill_buf is
                // cancel-safe), renewing the lease if it takes a while.
                tokio::select! {
                    buf = r.fill_buf() => {
                        if buf?.is_empty() {
                            return Ok(()); // client went away
                        }
                    }
                    _ = tokio::time::sleep_until(next_renew) => {
                        session.tick().await;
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
                if matches!(typ, CMD_READ | CMD_WRITE | CMD_TRIM | CMD_WRITE_ZEROES)
                    && off.saturating_add(len as u64) > known_size
                {
                    if let Err(e) = session.refresh_size().await {
                        tracing::warn!(volume = %session.name(), error = %e, "nbd: size refresh failed");
                    }
                    known_size = session.size().await;
                }

                match typ {
                    CMD_READ => {
                        session.refresh_if_due().await;
                        let permit = limit.clone().acquire_owned().await.expect("semaphore open");
                        let (session, tx) = (session.clone(), tx.clone());
                        reads.spawn(async move {
                            let msg = match session.read(off, len as u64).await {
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
                        let permit = wlimit.clone().acquire_owned().await.expect("semaphore open");
                        let (session, tx) = (session.clone(), tx.clone());
                        writes.spawn(async move {
                            let res = session.write(off, &data, fua).await;
                            let _ = tx.send(reply(res, handle)).await;
                            drop(permit);
                        });
                    }
                    CMD_FLUSH => {
                        while writes.join_next().await.is_some() {}
                        let _ = tx.send(reply(session.flush().await, handle)).await;
                    }
                    CMD_TRIM | CMD_WRITE_ZEROES => {
                        while writes.join_next().await.is_some() {}
                        let _ = tx.send(reply(session.zero(off, len as u64, fua).await, handle)).await;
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
        while writes.join_next().await.is_some() {}
        session.close().await;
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
