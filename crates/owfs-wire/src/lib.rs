//! owfs data-path wire protocol: binary, pipelined and multiplexed over a
//! few persistent TCP connections per (client, chunk server) pair. Replaces
//! HTTP for shard PUT/GET/DELETE; HTTP stays for admin endpoints.
//!
//! ```text
//! handshake  C->S  "OWD1" | token_len u16 | token | min_ver u16 | max_ver u16
//!            S->C  status u8 (0 = ok) | version u16 (chosen; server's max if none overlap)
//! request    C->S  op u8 | index u8 | 0u16 | len u32 | id u64 | inode u64 | stripe u64 | version u64 | payload[len]
//! response   S->C  id u64 | status u8 | 0u8 x3 | len u32 | payload[len]
//! ```
//! The magic names the protocol family; the version range is negotiated, so
//! old and new nodes can talk during a rolling upgrade as long as their
//! ranges overlap. Version 1 is the layout above (ops PUT 1, GET 2,
//! DELETE 3). Version 2 adds GET_RANGE (4): payload `first_block u32 |
//! count u32`, reply `n u32 | crc32c u32 × n | data` with the stored CRC of
//! each returned 4 KiB block, which the client checks (end to end). With a
//! v1 peer the client falls back to a whole GET. Version 3 appends the
//! chunk server's RDMA endpoint to a successful handshake reply:
//! `rdma_port u16 (0 = none) | host_len u8 | host` (empty host = the host
//! this TCP connection went to). Clients that can do RDMA move their
//! requests there (module `rdma`); TCP stays as the fallback. Version 4
//! appends extensions after that: `ext_len u16 | ext[ext_len]`, `ext` a
//! list of `kind u8 | len u8 | body[len]`; clients skip kinds they don't
//! know. Kind 1 (`EXT_OWX`) is the server's owx endpoint (AF_XDP / UDP,
//! module `xdp`): `port u16 | ipv4 [4]` (0.0.0.0 = the host this TCP
//! connection went to). See docs/on-disk-formats.md.
//!
//! All integers little-endian. Responses may come back in any order (matched
//! by `id`), so a slow GET never blocks the requests behind it. The chunk
//! server tells this protocol apart from HTTP on the same port by the magic.
//!
//! The framing is transport-agnostic: the RDMA transport carries the same
//! headers with the payload moved by the NIC.

pub mod metrics;
pub mod limits;
pub mod owx;
#[cfg(all(target_os = "linux", feature = "xdp"))]
pub mod xdp;
pub mod rdma;

use owfs_core::lat::{self, Stage};
use owfs_core::{ChunkId, StripeId};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::{oneshot, Semaphore};

pub const MAGIC: &[u8; 4] = b"OWD1";
/// Protocol versions this build speaks.
pub const PROTO_MIN: u16 = 1;
pub const PROTO_MAX: u16 = 4;
/// Block size for GET_RANGE.
pub const RANGE_BLOCK: usize = 4096;
pub(crate) const REQ_HDR: usize = 40;
pub(crate) const RESP_HDR: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Op {
    Put = 1,
    Get = 2,
    Delete = 3,
    GetRange = 4,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Status {
    Ok = 0,
    NotFound = 1,
    Corrupt = 2,
    TooLarge = 3,
    NoSpace = 4,
    Io = 5,
    Denied = 6,
    BadRequest = 7,
    /// The chunk store is read-only (unknown on-disk features).
    ReadOnly = 8,
    /// Handshake: no protocol version in common.
    Unsupported = 9,
}

impl Status {
    pub(crate) fn from_u8(b: u8) -> Self {
        match b {
            0 => Self::Ok,
            1 => Self::NotFound,
            2 => Self::Corrupt,
            3 => Self::TooLarge,
            4 => Self::NoSpace,
            6 => Self::Denied,
            7 => Self::BadRequest,
            8 => Self::ReadOnly,
            9 => Self::Unsupported,
            _ => Self::Io,
        }
    }
}

/// Highest version both ranges include.
fn negotiate(a: (u16, u16), b: (u16, u16)) -> Option<u16> {
    let (lo, hi) = (a.0.max(b.0), a.1.min(b.1));
    (lo <= hi).then_some(hi)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub(crate) fn encode_req(op: Op, c: &ChunkId, id: u64, len: u32) -> [u8; REQ_HDR] {
    let mut h = [0u8; REQ_HDR];
    h[0] = op as u8;
    h[1] = c.index;
    h[4..8].copy_from_slice(&len.to_le_bytes());
    h[8..16].copy_from_slice(&id.to_le_bytes());
    h[16..24].copy_from_slice(&c.stripe.inode.to_le_bytes());
    h[24..32].copy_from_slice(&c.stripe.stripe.to_le_bytes());
    h[32..40].copy_from_slice(&c.version.to_le_bytes());
    h
}

pub(crate) fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}
pub(crate) fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes(b[o..o + 4].try_into().unwrap())
}

/// Handshake extension (v4): the server's owx (AF_XDP) endpoint.
pub const EXT_OWX: u8 = 1;

/// Where a chunk server takes owx connections (UDP), as advertised in the
/// v4 handshake. An unspecified `ip` means the host the client reached
/// over TCP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct XdpEndpoint {
    pub ip: std::net::Ipv4Addr,
    pub port: u16,
}

/// What a chunk server advertises in its handshake reply.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Adverts {
    pub rdma: Option<RdmaEndpoint>,
    pub xdp: Option<XdpEndpoint>,
}

/// The v4 extension block, `ext_len` included.
fn encode_ext(a: &Adverts) -> Vec<u8> {
    let mut ext = Vec::new();
    if let Some(x) = &a.xdp {
        ext.extend_from_slice(&[EXT_OWX, 6]);
        ext.extend_from_slice(&x.port.to_le_bytes());
        ext.extend_from_slice(&x.ip.octets());
    }
    let mut b = (ext.len() as u16).to_le_bytes().to_vec();
    b.extend_from_slice(&ext);
    b
}

/// The extensions this build knows, from a v4 extension block (without
/// `ext_len`). Unknown kinds are skipped; a truncated entry ends the list.
fn decode_ext(mut ext: &[u8]) -> Option<XdpEndpoint> {
    let mut xdp = None;
    while ext.len() >= 2 {
        let (kind, len) = (ext[0], ext[1] as usize);
        let Some(body) = ext.get(2..2 + len) else { break };
        if kind == EXT_OWX && len >= 6 {
            let port = u16::from_le_bytes([body[0], body[1]]);
            if port != 0 {
                xdp = Some(XdpEndpoint { ip: std::net::Ipv4Addr::new(body[2], body[3], body[4], body[5]), port });
            }
        }
        ext = &ext[2 + len..];
    }
    xdp
}

/// Where a chunk server takes RDMA connections, as advertised in the
/// handshake. An empty `host` means the host the client reached over TCP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RdmaEndpoint {
    pub host: String,
    pub port: u16,
}

impl RdmaEndpoint {
    fn encode(ep: Option<&RdmaEndpoint>) -> Vec<u8> {
        let mut b = ep.map_or(0u16, |e| e.port).to_le_bytes().to_vec();
        let host = ep.map_or("", |e| e.host.as_str()).as_bytes();
        let host = &host[..host.len().min(255)];
        b.push(host.len() as u8);
        b.extend_from_slice(host);
        b
    }

    /// The socket address to connect to, given the TCP address used.
    pub async fn resolve(&self, tcp_addr: &str) -> io::Result<std::net::SocketAddr> {
        let host = if self.host.is_empty() {
            match tcp_addr.rsplit_once(':') {
                Some((h, _)) => h.trim_start_matches('[').trim_end_matches(']').to_string(),
                None => tcp_addr.to_string(),
            }
        } else {
            self.host.clone()
        };
        let found = tokio::net::lookup_host((host.as_str(), self.port)).await?.next();
        found.ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("no address for {host}")))
    }
}

// ---------------------------------------------------------------- framing

/// A reply body owned by whatever produced it (a Vec, or the store's
/// aligned read buffer), sent from where it is.
pub type Body = Box<dyn AsRef<[u8]> + Send + Sync>;

/// One outgoing frame: a header and up to two body parts, sent without
/// copying them into one buffer.
struct Frame {
    hdr: [u8; REQ_HDR],
    hlen: usize,
    a: Vec<u8>,
    b: Option<Body>,
}

impl Frame {
    fn new(hdr: &[u8], a: Vec<u8>, b: Option<Body>) -> Self {
        let mut h = [0u8; REQ_HDR];
        h[..hdr.len()].copy_from_slice(hdr);
        Self { hdr: h, hlen: hdr.len(), a, b }
    }
    fn slices(&self) -> impl Iterator<Item = &[u8]> {
        let b: &[u8] = self.b.as_ref().map_or(&[], |b| (**b).as_ref());
        [&self.hdr[..self.hlen], &self.a[..], b].into_iter().filter(|s| !s.is_empty())
    }
}

/// Socket read buffer. Small, on purpose: tokio's BufReader reads straight
/// into the destination when it is empty and the read is bigger than its
/// buffer, so bodies (shards, ranges) skip a copy; headers and small frames
/// are still read many per syscall.
const READ_BUF: usize = 16 * 1024;

/// Frames that fit in one writev (IOV_MAX is 1024; three slices a frame).
const SINK_BATCH: usize = 256;

/// Sends frames on a socket **from the task that has them**, instead of
/// handing each to a writer task (a wakeup, often a context switch, per
/// request). Flat combining: a sender queues its frame and, if no one else
/// is writing, writes everything queued with one non-blocking writev, then
/// checks again for frames queued meanwhile. Senders never await while
/// writing, so a cancelled request can't leave a half-written frame. Only
/// when the socket's buffer is full does a background task take over (it
/// owns ordering until it has drained everything).
struct FrameSink {
    w: tokio::net::tcp::OwnedWriteHalf,
    q: Mutex<SinkQueue>,
    /// Held (try_lock only) by the one sender writing right now.
    writing: Mutex<()>,
    /// Wakes the background writer. (It holds only this and a Weak, so the
    /// socket closes when the connection's owners are gone.)
    bg: Arc<tokio::sync::Notify>,
    /// The background writer drained everything.
    idle: tokio::sync::Notify,
    dead: AtomicBool,
    on_dead: Box<dyn Fn() + Send + Sync>,
}

#[derive(Default)]
struct SinkQueue {
    frames: std::collections::VecDeque<Frame>,
    /// Bytes of a batch the socket didn't take; written first.
    backlog: Vec<u8>,
    /// The background writer owns the socket until backlog and frames are
    /// empty; senders only queue.
    bg_busy: bool,
}

impl FrameSink {
    fn start(w: tokio::net::tcp::OwnedWriteHalf, on_dead: Box<dyn Fn() + Send + Sync>) -> Arc<Self> {
        let s = Arc::new(Self {
            w,
            q: Mutex::default(),
            writing: Mutex::new(()),
            bg: Arc::new(tokio::sync::Notify::new()),
            idle: tokio::sync::Notify::new(),
            dead: AtomicBool::new(false),
            on_dead,
        });
        tokio::spawn(Self::background(Arc::downgrade(&s), s.bg.clone()));
        s
    }

    fn die(&self) {
        if !self.dead.swap(true, Ordering::SeqCst) {
            (self.on_dead)();
        }
        self.bg.notify_one();
        self.idle.notify_waiters();
    }

    /// Stop the background writer (the connection is done).
    fn close(&self) {
        self.dead.store(true, Ordering::SeqCst);
        self.bg.notify_one();
    }

    /// Queue a frame and write what's queued, if no one else is.
    fn send(&self, f: Frame) -> io::Result<()> {
        if self.dead.load(Ordering::Relaxed) {
            return Err(broken("connection closed"));
        }
        {
            let mut q = self.q.lock().unwrap();
            q.frames.push_back(f);
            if q.bg_busy {
                drop(q);
                self.bg.notify_one();
                return Ok(());
            }
        }
        loop {
            let Ok(guard) = self.writing.try_lock() else {
                return Ok(()); // the writer re-checks the queue after it lets go
            };
            loop {
                let batch: Vec<Frame> = {
                    let mut q = self.q.lock().unwrap();
                    if q.bg_busy || q.frames.is_empty() {
                        break;
                    }
                    let n = q.frames.len().min(SINK_BATCH);
                    q.frames.drain(..n).collect()
                };
                let mut iov: Vec<std::io::IoSlice<'_>> = batch.iter().flat_map(|f| f.slices()).map(std::io::IoSlice::new).collect();
                let total: usize = iov.iter().map(|s| s.len()).sum();
                let mut done = 0;
                let mut slices = &mut iov[..];
                while done < total {
                    match self.w.try_write_vectored(slices) {
                        Ok(0) => {
                            self.die();
                            return Err(io::ErrorKind::WriteZero.into());
                        }
                        Ok(n) => {
                            done += n;
                            std::io::IoSlice::advance_slices(&mut slices, n);
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                        Err(e) => {
                            self.die();
                            return Err(e);
                        }
                    }
                }
                if done < total {
                    // Socket full: the rest goes to the background writer,
                    // ahead of anything queued since.
                    let mut rest = Vec::with_capacity(total - done);
                    for sl in slices.iter() {
                        rest.extend_from_slice(sl);
                    }
                    let mut q = self.q.lock().unwrap();
                    q.backlog = rest;
                    q.bg_busy = true;
                    drop(q);
                    self.bg.notify_one();
                    break;
                }
            }
            drop(guard);
            // A frame queued after our last look, whose sender found the lock
            // taken, is ours to send.
            let q = self.q.lock().unwrap();
            if q.bg_busy || q.frames.is_empty() {
                return Ok(());
            }
        }
    }

    async fn background(sink: std::sync::Weak<Self>, bell: Arc<tokio::sync::Notify>) {
        loop {
            bell.notified().await;
            let Some(this) = sink.upgrade() else { return };
            if !this.drain_backlog().await {
                return;
            }
        }
    }

    /// Write everything the senders handed over. False: stop for good.
    async fn drain_backlog(&self) -> bool {
        {
            loop {
                if self.dead.load(Ordering::SeqCst) {
                    self.idle.notify_waiters();
                    return false;
                }
                let (backlog, frames) = {
                    let mut q = self.q.lock().unwrap();
                    if !q.bg_busy {
                        break;
                    }
                    if q.backlog.is_empty() && q.frames.is_empty() {
                        q.bg_busy = false;
                        drop(q);
                        self.idle.notify_waiters();
                        break;
                    }
                    (std::mem::take(&mut q.backlog), q.frames.drain(..).collect::<Vec<_>>())
                };
                let mut parts: Vec<&[u8]> = vec![&backlog];
                parts.extend(frames.iter().flat_map(|f| f.slices()));
                for p in parts.chunks(3 * SINK_BATCH) {
                    if let Err(e) = self.write_all(p).await {
                        tracing::debug!(error = %e, "wire connection write failed");
                        self.die();
                        return false;
                    }
                }
            }
        }
        true
    }

    async fn write_all(&self, parts: &[&[u8]]) -> io::Result<()> {
        let mut iov: Vec<std::io::IoSlice<'_>> = parts.iter().filter(|p| !p.is_empty()).map(|p| std::io::IoSlice::new(p)).collect();
        let mut slices = &mut iov[..];
        while !slices.is_empty() {
            self.w.writable().await?;
            match self.w.try_write_vectored(slices) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => std::io::IoSlice::advance_slices(&mut slices, n),
                Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Wait until everything queued has been handed to the socket.
    async fn drain(&self) {
        loop {
            let n = self.idle.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            {
                let q = self.q.lock().unwrap();
                if self.dead.load(Ordering::SeqCst) || (!q.bg_busy && q.frames.is_empty()) {
                    return;
                }
            }
            n.await;
        }
    }
}

/// Read exactly `len` bytes into a new buffer (not zero-filled first).
async fn read_body<R: AsyncRead + Unpin>(r: &mut R, len: usize) -> io::Result<Vec<u8>> {
    let mut v = Vec::with_capacity(len);
    r.take(len as u64).read_to_end(&mut v).await?;
    if v.len() != len {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(v)
}

// ---------------------------------------------------------------- server

/// What a chunk server must provide to the protocol.
pub trait Backend: Clone + Send + Sync + 'static {
    fn put(&self, id: ChunkId, data: Vec<u8>) -> impl Future<Output = Status> + Send;
    fn get(&self, id: ChunkId) -> impl Future<Output = Result<Vec<u8>, Status>> + Send;
    fn delete(&self, id: ChunkId) -> impl Future<Output = Status> + Send;
    /// PUT from borrowed bytes (the RDMA transport passes its registered
    /// buffer). Default: copy into a Vec and `put`; override when the store
    /// takes a slice anyway.
    fn put_ref<'a>(&'a self, id: ChunkId, data: &'a [u8]) -> impl Future<Output = Status> + Send + 'a {
        async move { self.put(id, data.to_vec()).await }
    }
    /// `get_range`, the data in whatever buffer the store read it into
    /// (sent from there, no copy). Default: `get_range`'s Vec.
    fn get_range_body(&self, id: ChunkId, first: u32, count: u32) -> impl Future<Output = Result<(Body, Vec<u32>), Status>> + Send {
        async move { self.get_range(id, first, count).await.map(|(d, c)| (Box::new(d) as Body, c)) }
    }
    /// `count` 4 KiB blocks from block `first`, with each block's stored
    /// CRC32C. Default: whole GET, sliced (CRCs computed here).
    fn get_range(&self, id: ChunkId, first: u32, count: u32) -> impl Future<Output = Result<(Vec<u8>, Vec<u32>), Status>> + Send {
        async move {
            let data = self.get(id).await?;
            let lo = first as usize * RANGE_BLOCK;
            if count == 0 || lo >= data.len() {
                return Err(Status::BadRequest);
            }
            let hi = (lo + count as usize * RANGE_BLOCK).min(data.len());
            let d = data[lo..hi].to_vec();
            let crcs = d.chunks(RANGE_BLOCK).map(crc32c::crc32c).collect();
            Ok((d, crcs))
        }
    }
}

/// One request against the backend: (status, reply head, reply body).
/// Shared by the TCP and owx servers.
pub(crate) async fn dispatch<B: Backend>(backend: &B, op: u8, chunk: ChunkId, payload: Vec<u8>, version: u16) -> (Status, Vec<u8>, Option<Body>) {
    match op {
        1 => (backend.put(chunk, payload).await, vec![], None),
        2 => match backend.get(chunk).await {
            Ok(d) => (Status::Ok, vec![], Some(Box::new(d))),
            Err(s) => (s, vec![], None),
        },
        3 => (backend.delete(chunk).await, vec![], None),
        4 if version >= 2 && payload.len() == 8 => {
            match backend.get_range_body(chunk, u32_at(&payload, 0), u32_at(&payload, 4)).await {
                Ok((data, crcs)) => {
                    let mut head = Vec::with_capacity(4 + crcs.len() * 4);
                    head.extend_from_slice(&(crcs.len() as u32).to_le_bytes());
                    for c in &crcs {
                        head.extend_from_slice(&c.to_le_bytes());
                    }
                    (Status::Ok, head, Some(data))
                }
                Err(s) => (s, vec![], None),
            }
        }
        _ => (Status::BadRequest, vec![], None),
    }
}

/// Requests processed concurrently per connection.
const SERVER_CONCURRENCY: usize = 256;

/// Serve one connection whose first bytes are `MAGIC` (not yet consumed).
/// Aborting the future (e.g. node shutdown) aborts its in-flight requests.
pub async fn serve_conn<B: Backend>(stream: TcpStream, backend: B, token: Option<Arc<String>>, max_payload: usize) -> io::Result<()> {
    serve_conn_advertising(stream, backend, token, max_payload, None).await
}

/// `serve_conn`, telling v3 clients where this server takes RDMA connections.
pub async fn serve_conn_advertising<B: Backend>(
    stream: TcpStream,
    backend: B,
    token: Option<Arc<String>>,
    max_payload: usize,
    rdma: Option<RdmaEndpoint>,
) -> io::Result<()> {
    serve_conn_with(stream, backend, token, max_payload, Adverts { rdma, xdp: None }).await
}

/// `serve_conn`, advertising this server's other transports (RDMA to v3+
/// clients, owx to v4+).
pub async fn serve_conn_with<B: Backend>(stream: TcpStream, backend: B, token: Option<Arc<String>>, max_payload: usize, adverts: Adverts) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let (r, w) = stream.into_split();
    let mut r = BufReader::with_capacity(READ_BUF, r);
    let mut w = BufWriter::with_capacity(4096, w);

    // Handshake.
    let mut magic = [0u8; 4];
    r.read_exact(&mut magic).await?;
    let tlen = r.read_u16_le().await? as usize;
    let mut presented = vec![0u8; tlen];
    r.read_exact(&mut presented).await?;
    let (cmin, cmax) = (r.read_u16_le().await?, r.read_u16_le().await?);
    let mut ok = token.as_ref().is_none_or(|t| constant_time_eq(t.as_bytes(), &presented));
    // Not the cluster token: maybe a tenant capability (limited connection).
    let limit = if ok { None } else { limits::verify(&presented) };
    ok |= limit.is_some();
    let version = negotiate((cmin, cmax), (PROTO_MIN, PROTO_MAX));
    let status = match (ok, version) {
        (false, _) => Status::Denied,
        (true, None) => Status::Unsupported,
        (true, Some(_)) => Status::Ok,
    };
    w.write_u8(status as u8).await?;
    w.write_u16_le(version.unwrap_or(PROTO_MAX)).await?;
    if status == Status::Ok && version.is_some_and(|v| v >= 3) {
        w.write_all(&RdmaEndpoint::encode(adverts.rdma.as_ref())).await?;
    }
    if status == Status::Ok && version.is_some_and(|v| v >= 4) {
        w.write_all(&encode_ext(&adverts)).await?;
    }
    w.flush().await?;
    if magic != *MAGIC || status != Status::Ok {
        return Ok(());
    }
    let version = version.unwrap_or(1);

    // Replies are written by the task that produced them (see FrameSink);
    // a response body is (head, data), sent without concatenating.
    let sink = FrameSink::start(w.into_inner(), Box::new(|| {}));
    let tx = sink.clone();

    let rights = limit;
    let reader = async move {
        let limit = Arc::new(Semaphore::new(SERVER_CONCURRENCY));
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            let mut h = [0u8; REQ_HDR];
            match r.read_exact(&mut h).await {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Err(e) => return Err(e),
            }
            let t = lat::start();
            let len = u32_at(&h, 4) as usize;
            let id = u64_at(&h, 8);
            let chunk = ChunkId { stripe: StripeId { inode: u64_at(&h, 16), stripe: u64_at(&h, 24) }, version: u64_at(&h, 32), index: h[1] };
            if len > max_payload {
                return Err(io::Error::new(io::ErrorKind::InvalidData, format!("payload of {len} bytes exceeds {max_payload}")));
            }
            let payload = read_body(&mut r, len).await?;
            if let Some(l) = &rights {
                match l.check(h[0], chunk.stripe.inode) {
                    limits::Verdict::Allow => {}
                    limits::Verdict::Deny => {
                        let mut rh = [0u8; RESP_HDR];
                        rh[0..8].copy_from_slice(&id.to_le_bytes());
                        rh[8] = Status::Denied as u8;
                        let _ = tx.send(Frame::new(&rh, vec![], None));
                        continue;
                    }
                    limits::Verdict::Expired => break, // client reconnects with a fresh capability
                }
            }
            let permit = limit.clone().acquire_owned().await.expect("semaphore open");
            let (backend, tx) = (backend.clone(), tx.clone());
            let op = h[0];
            tasks.spawn(async move {
                lat::record(Stage::SrvTcpDispatch, t);
                let (status, head, body) = dispatch(&backend, op, chunk, payload, version).await;
                let blen = body.as_ref().map_or(0, |b| (**b).as_ref().len());
                let mut rh = [0u8; RESP_HDR];
                rh[0..8].copy_from_slice(&id.to_le_bytes());
                rh[8] = status as u8;
                rh[12..16].copy_from_slice(&((head.len() + blen) as u32).to_le_bytes());
                let _ = tx.send(Frame::new(&rh, head, body));
                lat::record(Stage::SrvTcpTotal, t);
                drop(permit);
            });
            while tasks.try_join_next().is_some() {} // reap finished ones
        }
        while tasks.join_next().await.is_some() {} // finish in-flight before closing
        Ok::<_, io::Error>(())
    };

    let rd = reader.await;
    sink.drain().await;
    sink.close();
    rd
}

// ---------------------------------------------------------------- client

type Reply = Result<(Status, Vec<u8>), io::Error>;

struct Conn {
    /// Negotiated protocol version.
    version: u16,
    /// The server's RDMA endpoint (v3+), if it has one.
    rdma: Option<RdmaEndpoint>,
    /// The server's owx endpoint (v4+), if it has one.
    xdp: Option<XdpEndpoint>,
    sink: Arc<FrameSink>,
    pending: Arc<Pending>,
    alive: Arc<AtomicBool>,
    /// Under TLS: how much this connection's keys have encrypted.
    budget: Option<TlsBudget>,
    /// The handshake token (the RDMA connect must present the same one).
    token: Option<String>,
    /// A capability connection takes no new requests from here on (3/4 of
    /// the capability's remaining life at connect), so it's replaced well
    /// before the server closes it at expiry; in-flight requests finish.
    retire_at: Option<std::time::Instant>,
}

/// TLS 1.3 with AES-GCM must not encrypt more than 2^24.5 records under
/// one key (RFC 8446 §5.5), and kernel TLS can't rekey through rustls, so a
/// TLS connection is retired (no new requests; in-flight ones finish) well
/// before that, and after an hour (so rotated certificates take over).
/// Records are over-counted: every frame may be split across two writes
/// (two records) plus one record per 16 KiB.
struct TlsBudget {
    tx: AtomicU64,
    rx: AtomicU64,
    born: std::time::Instant,
}

/// Records per direction before a TLS connection is retired.
pub const TLS_RECORD_BUDGET: u64 = 1 << 23;
static RECORD_BUDGET: AtomicU64 = AtomicU64::new(TLS_RECORD_BUDGET);

/// Lower the record budget (tests: exercise connection retirement).
#[doc(hidden)]
pub fn set_tls_record_budget(records: u64) {
    RECORD_BUDGET.store(records, Ordering::Relaxed);
}
/// Longest a TLS data connection takes new requests.
pub const TLS_MAX_AGE: Duration = Duration::from_secs(3600);

impl TlsBudget {
    fn records(bytes: usize) -> u64 {
        2 + (bytes / 16384) as u64
    }
    fn spent(&self) -> bool {
        let max = RECORD_BUDGET.load(Ordering::Relaxed);
        self.tx.load(Ordering::Relaxed) >= max || self.rx.load(Ordering::Relaxed) >= max
            || self.born.elapsed() >= TLS_MAX_AGE
    }
}

impl Conn {
    /// Takes new requests: alive, under TLS within its key budget, and
    /// with a tenant capability before its retirement time.
    fn usable(&self) -> bool {
        self.alive.load(Ordering::Relaxed)
            && !self.budget.as_ref().is_some_and(|b| b.spent())
            && self.retire_at.is_none_or(|t| std::time::Instant::now() < t)
    }
    fn charge_tx(&self, bytes: usize) {
        if let Some(b) = &self.budget {
            b.tx.fetch_add(TlsBudget::records(bytes), Ordering::Relaxed);
        }
    }
    fn charge_rx(&self, bytes: usize) {
        if let Some(b) = &self.budget {
            b.rx.fetch_add(TlsBudget::records(bytes), Ordering::Relaxed);
        }
    }
}

impl Drop for FrameSink {
    fn drop(&mut self) {
        self.bg.notify_one(); // the background writer sees it's gone and exits
    }
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.sink.close(); // the background writer lets go of the socket
    }
}

fn broken(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, msg.to_string())
}

impl Conn {
    async fn connect(addr: &str, token: Option<&str>) -> io::Result<Self> {
        // TLS below OWD1 when configured (kernel TLS: still a TcpStream),
        // and the OWD1 handshake, all inside one connect timeout: a host
        // that accepts but never answers (blackholed, wedged) must not hang
        // the caller.
        let host = addr.rsplit_once(':').map_or(addr, |(h, _)| h);
        let (mut r, w, status, version, rdma, xdp) = tokio::time::timeout(CONNECT_TIMEOUT, async {
            let s = TcpStream::connect(addr).await?;
            s.set_nodelay(true)?;
            let stream = owfs_tls::global().connect_data(s, host).await?;
            let (r, w) = stream.into_split();
            let mut r = BufReader::with_capacity(READ_BUF, r);
            let mut w = BufWriter::with_capacity(4096, w);
            let t = token.unwrap_or("").as_bytes();
            w.write_all(MAGIC).await?;
            w.write_u16_le(t.len() as u16).await?;
            w.write_all(t).await?;
            w.write_u16_le(PROTO_MIN).await?;
            w.write_u16_le(PROTO_MAX).await?;
            w.flush().await?;
            let status = Status::from_u8(r.read_u8().await?);
            let version = r.read_u16_le().await?;
            let mut rdma = None;
            if status == Status::Ok && version >= 3 {
                let port = r.read_u16_le().await?;
                let mut host = vec![0u8; r.read_u8().await? as usize];
                r.read_exact(&mut host).await?;
                if port != 0 {
                    rdma = Some(RdmaEndpoint { host: String::from_utf8_lossy(&host).into_owned(), port });
                }
            }
            let mut xdp = None;
            if status == Status::Ok && version >= 4 {
                let mut ext = vec![0u8; r.read_u16_le().await? as usize];
                r.read_exact(&mut ext).await?;
                xdp = decode_ext(&ext);
            }
            io::Result::Ok((r, w, status, version, rdma, xdp))
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timeout"))??;
        match status {
            Status::Ok => {}
            Status::Denied => {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, "chunk server rejected the cluster token"))
            }
            Status::Unsupported => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    format!(
                        "chunk server speaks data protocol up to v{version}, this client v{PROTO_MIN}..v{PROTO_MAX}: upgrade the older side"
                    ),
                ))
            }
            other => return Err(io::Error::other(format!("handshake failed: {other:?}"))),
        }

        let pending: Arc<Pending> = Arc::default();
        let alive = Arc::new(AtomicBool::new(true));
        // Requests are written by the requesting task (see FrameSink).
        let (p, a) = (pending.clone(), alive.clone());
        let sink = FrameSink::start(
            w.into_inner(),
            Box::new(move || {
                a.store(false, Ordering::Relaxed);
                fail_all(&p);
            }),
        );

        // Weak: dropping the Conn must drop the write half (FIN to the server).
        let (p, a, s) = (pending.clone(), alive.clone(), Arc::downgrade(&sink));
        tokio::spawn(async move {
            let res: io::Result<()> = async {
                loop {
                    let mut h = [0u8; RESP_HDR];
                    r.read_exact(&mut h).await?;
                    let id = u64_at(&h, 0);
                    let len = u32_at(&h, 12) as usize;
                    let body = read_body(&mut r, len).await?;
                    if let Some(w) = p.lock().unwrap().remove(&id) {
                        let _ = w.send(Ok((Status::from_u8(h[8]), body)));
                    }
                }
            }
            .await;
            let _ = res;
            a.store(false, Ordering::Relaxed);
            fail_all(&p);
            if let Some(s) = s.upgrade() {
                s.close();
            }
        });

        let budget = owfs_tls::global().data_tls().then(|| TlsBudget {
            tx: AtomicU64::new(0),
            rx: AtomicU64::new(0),
            born: std::time::Instant::now(),
        });
        let retire_at = limits::retire_at(token);
        Ok(Self { version, rdma, xdp, sink, pending, alive, budget, token: token.map(String::from), retire_at })
    }
}

/// Requests waiting for their reply, by request id.
type Pending = Mutex<HashMap<u64, oneshot::Sender<Reply>>>;

fn fail_all(p: &Pending) {
    for (_, w) in p.lock().unwrap().drain() {
        let _ = w.send(Err(broken("connection lost")));
    }
}

/// Which transport a `WireClient` is using.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Tcp,
    Rdma,
    /// owx over AF_XDP (feature `xdp`).
    Xdp,
}

/// When a `WireClient` uses RDMA.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RdmaPolicy {
    /// TCP only.
    Off,
    /// RDMA when the server advertises it and it connects; TCP otherwise
    /// (retried every `RDMA_RETRY`) and when an RDMA connection breaks.
    Auto,
    /// RDMA or an error (tests, benchmarks).
    Require,
}

/// How long a client stays on TCP after RDMA failed before trying again.
pub const RDMA_RETRY: Duration = Duration::from_secs(30);

enum RdmaState {
    /// Not tried yet (`None`), or not before this instant.
    Idle(Option<std::time::Instant>),
    On { target: std::net::SocketAddr, conns: Vec<Option<Arc<rdma::ClientConn>>> },
}

enum XdpState {
    /// Not tried yet (`None`), or not before this instant.
    Idle(Option<std::time::Instant>),
    On(Arc<XdpConn>),
}

#[cfg(all(target_os = "linux", feature = "xdp"))]
type XdpConn = xdp::client::ClientConn;

/// Without the `xdp` feature: never connects (so never constructed).
#[allow(dead_code)]
#[cfg(not(all(target_os = "linux", feature = "xdp")))]
struct XdpConn {
    version: u16,
}

#[cfg(not(all(target_os = "linux", feature = "xdp")))]
impl XdpConn {
    async fn connect(_: std::net::SocketAddrV4, _: Option<&str>, _: Duration) -> io::Result<XdpConn> {
        Err(io::Error::new(io::ErrorKind::Unsupported, "built without the xdp feature"))
    }
    fn alive(&self) -> bool {
        false
    }
    async fn request(&self, _: Op, _: &ChunkId, _: &[u8]) -> Reply {
        Err(io::Error::new(io::ErrorKind::Unsupported, "built without the xdp feature"))
    }
}

/// Whether clients use owx by default: built with `xdp`, `OWFS_XDP` isn't
/// `off`, and (owx isn't covered by TLS, like RDMA) data TLS is off or
/// `OWFS_TLS_RDMA=allow`.
fn xdp_client_enabled() -> bool {
    cfg!(all(target_os = "linux", feature = "xdp")) && std::env::var("OWFS_XDP").map_or(true, |v| v != "off" && v != "0") && owfs_tls::global().rdma_ok()
}

/// Where a client gets its handshake token, read on every (re)connect:
/// the cluster token, or a tenant capability that gets refreshed.
pub type TokenSource = Arc<dyn Fn() -> Option<String> + Send + Sync>;

/// Pooled, multiplexed client for one chunk server.
pub struct WireClient {
    addr: String,
    token: TokenSource,
    /// Live connections; requests only read-lock this.
    conns: std::sync::RwLock<Vec<Option<Arc<Conn>>>>,
    /// Held while (re)connecting, so concurrent requests don't all dial.
    connecting: tokio::sync::Mutex<()>,
    next: AtomicUsize,
    ids: AtomicU64,
    /// PUT/DELETE.
    timeout: Duration,
    /// GET/GET_RANGE.
    read_timeout: Duration,
    breaker: Breaker,
    policy: RdmaPolicy,
    rdma_cfg: rdma::RdmaConfig,
    rdma: Mutex<RdmaState>,
    /// Serializes RDMA connection attempts.
    rdma_connecting: tokio::sync::Mutex<()>,
    rdma_next: AtomicUsize,
    /// owx (AF_XDP): Off/Auto/Require like RDMA.
    xdp_policy: RdmaPolicy,
    xdp: Mutex<XdpState>,
    xdp_connecting: tokio::sync::Mutex<()>,
}

/// Connections per chunk server (requests are spread round-robin).
pub const POOL: usize = 4;

/// TCP connect + TLS + OWD1 handshake.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// PUT and DELETE (a put may wait on a group commit behind others).
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// GET and GET_RANGE, unless `OWFS_WIRE_READ_TIMEOUT_MS` says otherwise.
/// Short, because a reader has somewhere else to go (other shards).
pub const READ_TIMEOUT: Duration = Duration::from_secs(3);
/// Circuit breaker back-off after a node stops answering: first, and cap.
pub const BREAKER_MIN: Duration = Duration::from_secs(1);
pub const BREAKER_MAX: Duration = Duration::from_secs(10);

fn read_timeout_from_env() -> Duration {
    static T: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *T.get_or_init(|| {
        std::env::var("OWFS_WIRE_READ_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .map(Duration::from_millis)
            .unwrap_or(READ_TIMEOUT)
    })
}

/// Per-node circuit breaker. A node that doesn't answer in time (request
/// or connect timeout) costs one timeout, not one per request: for a
/// back-off (1 s doubling to 10 s) requests to it fail at once with
/// `TimedOut`, then a single probe request goes through; its success closes
/// the breaker, its timeout reopens it with twice the back-off. Only
/// timeouts trip it: a refused connection (restarting server) fails fast
/// already and must not keep a node out after it is back.
#[derive(Default)]
struct Breaker(Mutex<BreakerState>);

#[derive(Default)]
struct BreakerState {
    /// Open until then (None: closed).
    open_until: Option<std::time::Instant>,
    backoff: Duration,
    /// The half-open probe is in flight.
    probing: bool,
    /// When a request last timed out.
    last_fail: Option<std::time::Instant>,
}

/// Admitted to a node: whether this request is the half-open probe. A
/// guard: if the request is dropped before `done` (a caller's timeout, a
/// hedged read cancelling the slower one, a `select!`), the probe slot is
/// given back, so the next request after the back-off probes again instead
/// of the breaker staying open for good (durability.md 4b).
struct Admit<'a> {
    breaker: &'a Breaker,
    probe: bool,
}

impl Drop for Admit<'_> {
    fn drop(&mut self) {
        if self.probe {
            self.breaker.0.lock().unwrap().probing = false;
        }
    }
}

impl Breaker {
    fn admit(&self) -> io::Result<Admit<'_>> {
        let mut st = self.0.lock().unwrap();
        match st.open_until {
            None => Ok(Admit { breaker: self, probe: false }),
            Some(t) if std::time::Instant::now() >= t && !st.probing => {
                st.probing = true;
                Ok(Admit { breaker: self, probe: true })
            }
            Some(_) => {
                CLIENT_COUNTERS.breaker_rejects.fetch_add(1, Ordering::Relaxed);
                Err(io::Error::new(io::ErrorKind::TimedOut, "chunk server not answering (circuit open)"))
            }
        }
    }

    /// Whether a request timed out since `t` (callers that queued to dial
    /// behind a connect that timed out give up instead of dialing again).
    fn failed_since(&self, t: std::time::Instant) -> bool {
        self.0.lock().unwrap().last_fail.is_some_and(|f| f >= t)
    }

    fn done(&self, mut a: Admit<'_>, outcome: Outcome) {
        let mut st = self.0.lock().unwrap();
        // Released here, under the same lock as the outcome; the guard's
        // Drop then has nothing to do.
        let probe = std::mem::take(&mut a.probe);
        if probe {
            st.probing = false;
        }
        match outcome {
            Outcome::Answered => {
                if st.open_until.take().is_some() {
                    tracing::info!("chunk server answering again; circuit closed");
                }
                st.backoff = Duration::ZERO;
            }
            Outcome::TimedOut => {
                let now = std::time::Instant::now();
                st.last_fail = Some(now);
                // Only one doubling per open period (many requests time out
                // together when a node goes dark).
                if st.open_until.is_none() || probe {
                    st.backoff = (st.backoff * 2).clamp(BREAKER_MIN, BREAKER_MAX);
                    st.open_until = Some(now + st.backoff);
                    CLIENT_COUNTERS.breaker_trips.fetch_add(1, Ordering::Relaxed);
                }
            }
            Outcome::Other => {}
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    /// The node replied (any status) or a connect succeeded.
    Answered,
    TimedOut,
    /// Some other error (refused, reset, protocol): says nothing either way.
    Other,
}

fn outcome<T>(r: &io::Result<T>) -> Outcome {
    match r {
        Ok(_) => Outcome::Answered,
        Err(e) if e.kind() == io::ErrorKind::TimedOut => Outcome::TimedOut,
        Err(_) => Outcome::Other,
    }
}

/// Process-wide wire client counters.
#[derive(Default)]
pub struct WireCounters {
    /// Breaker opened (or reopened after a failed probe).
    pub breaker_trips: AtomicU64,
    /// Requests failed at once because a node's breaker was open.
    pub breaker_rejects: AtomicU64,
}

pub static CLIENT_COUNTERS: WireCounters = WireCounters { breaker_trips: AtomicU64::new(0), breaker_rejects: AtomicU64::new(0) };

impl WireClient {
    /// `addr` is `host:port` (the chunk server's HTTP port; same socket).
    /// Uses RDMA when available unless `OWFS_RDMA=off` (see `rdma`).
    pub fn new(addr: impl Into<String>, token: Option<String>) -> Self {
        Self {
            addr: addr.into(),
            token: Arc::new(move || token.clone()),
            conns: std::sync::RwLock::new((0..POOL).map(|_| None).collect()),
            connecting: tokio::sync::Mutex::new(()),
            next: AtomicUsize::new(0),
            ids: AtomicU64::new(1),
            timeout: WRITE_TIMEOUT,
            read_timeout: read_timeout_from_env(),
            breaker: Breaker::default(),
            // RDMA isn't covered by TLS: with data TLS on, only if OWFS_TLS_RDMA=allow.
            policy: if rdma::client_enabled() && owfs_tls::global().rdma_ok() { RdmaPolicy::Auto } else { RdmaPolicy::Off },
            rdma_cfg: rdma::RdmaConfig::from_env(),
            rdma: Mutex::new(RdmaState::Idle(None)),
            rdma_connecting: tokio::sync::Mutex::new(()),
            rdma_next: AtomicUsize::new(0),
            xdp_policy: if xdp_client_enabled() { RdmaPolicy::Auto } else { RdmaPolicy::Off },
            xdp: Mutex::new(XdpState::Idle(None)),
            xdp_connecting: tokio::sync::Mutex::new(()),
        }
    }

    /// From a node URL like `http://10.0.0.5:7100`.
    pub fn from_url(url: &str, token: Option<String>) -> Self {
        let hostport = url.trim_start_matches("http://").trim_start_matches("https://").trim_end_matches('/');
        Self::new(hostport, token)
    }

    /// Take the handshake token from `source` on every (re)connect (a
    /// tenant's capability, refreshed before it expires).
    pub fn with_token_source(mut self, source: TokenSource) -> Self {
        self.token = source;
        self
    }

    /// Override the request timeouts (writes, reads).
    pub fn with_timeouts(mut self, write: Duration, read: Duration) -> Self {
        self.timeout = write;
        self.read_timeout = read;
        self
    }

    /// Run one request through the node's circuit breaker.
    async fn guarded<T>(&self, f: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        let a = self.breaker.admit()?;
        let r = f.await;
        self.breaker.done(a, outcome(&r));
        r
    }

    /// Override the RDMA policy (and optionally its configuration).
    pub fn with_rdma(mut self, policy: RdmaPolicy, cfg: Option<rdma::RdmaConfig>) -> Self {
        self.policy = policy;
        if let Some(c) = cfg {
            self.rdma_cfg = c;
        }
        self
    }

    /// Override the owx (AF_XDP) policy.
    pub fn with_xdp(mut self, policy: RdmaPolicy) -> Self {
        self.xdp_policy = policy;
        self
    }

    /// The transport requests go over now (connecting if needed).
    pub async fn transport(&self) -> io::Result<Transport> {
        if self.rdma_conn().await?.is_some() {
            return Ok(Transport::Rdma);
        }
        Ok(match self.xdp_conn().await? {
            Some(_) => Transport::Xdp,
            None => Transport::Tcp,
        })
    }

    /// No owx: fine under `Auto`, an error under `Require`.
    fn no_xdp(&self, why: io::Error, retry: bool) -> io::Result<Option<Arc<XdpConn>>> {
        if retry {
            *self.xdp.lock().unwrap() = XdpState::Idle(Some(std::time::Instant::now() + RDMA_RETRY));
        }
        match self.xdp_policy {
            RdmaPolicy::Require => Err(why),
            _ => Ok(None),
        }
    }

    /// An owx connection to use, or None (RDMA or TCP).
    async fn xdp_conn(&self) -> io::Result<Option<Arc<XdpConn>>> {
        if self.xdp_policy == RdmaPolicy::Off {
            return Ok(None);
        }
        let pick = |st: &XdpState| match st {
            XdpState::On(c) if c.alive() => Some(c.clone()),
            _ => None,
        };
        if let Some(c) = pick(&self.xdp.lock().unwrap()) {
            return Ok(Some(c));
        }
        let _g = self.xdp_connecting.lock().await;
        {
            let st = self.xdp.lock().unwrap();
            if let Some(c) = pick(&st) {
                return Ok(Some(c));
            }
            if let XdpState::Idle(Some(t)) = &*st {
                if self.xdp_policy == RdmaPolicy::Auto && std::time::Instant::now() < *t {
                    drop(st);
                    return self.no_xdp(io::Error::new(io::ErrorKind::Unsupported, "owx unavailable (retrying later)"), false);
                }
            }
        }
        // A TCP handshake first, every time (as for RDMA): it carries the
        // advert, teaches a restarted server the capability digest, and the
        // owx connect presents the very token it used.
        let tcp = self.conn().await?;
        let Some(ep) = tcp.xdp else {
            return self.no_xdp(io::Error::new(io::ErrorKind::Unsupported, "chunk server offers no owx endpoint"), true);
        };
        let ip = if ep.ip.is_unspecified() {
            let found = tokio::net::lookup_host(self.addr.as_str()).await.ok().and_then(|mut a| a.find_map(|a| match a {
                std::net::SocketAddr::V4(v) => Some(*v.ip()),
                _ => None,
            }));
            match found {
                Some(ip) => ip,
                None => return self.no_xdp(io::Error::new(io::ErrorKind::NotFound, format!("no IPv4 address for {}", self.addr)), true),
            }
        } else {
            ep.ip
        };
        let target = std::net::SocketAddrV4::new(ip, ep.port);
        match XdpConn::connect(target, tcp.token.as_deref(), CONNECT_TIMEOUT).await {
            Ok(c) => {
                let c = Arc::new(c);
                *self.xdp.lock().unwrap() = XdpState::On(c.clone());
                tracing::debug!(server = %self.addr, %target, "data path over owx (AF_XDP)");
                Ok(Some(c))
            }
            Err(e) => {
                tracing::warn!(server = %self.addr, %target, error = %e, "owx connection failed; not using AF_XDP for {:?}", RDMA_RETRY);
                self.no_xdp(e, true)
            }
        }
    }

    /// Run a request over owx if possible. None: use TCP (no owx, or the
    /// connection broke under `Auto`).
    async fn try_xdp(&self, op: Op, chunk: &ChunkId, payload: &[u8]) -> io::Result<Option<(Status, Vec<u8>)>> {
        let Some(c) = self.xdp_conn().await? else { return Ok(None) };
        if op == Op::GetRange && c.version < 2 {
            return Ok(None);
        }
        match tokio::time::timeout(self.timeout_for(op), c.request(op, chunk, payload)).await {
            Ok(Ok(r)) => Ok(Some(r)),
            Ok(Err(e)) if self.xdp_policy != RdmaPolicy::Require => {
                tracing::debug!(server = %self.addr, error = %e, "owx request failed; retrying over TCP");
                Ok(None)
            }
            Ok(Err(e)) => Err(e),
            Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "request timed out")),
        }
    }

    async fn conn(&self) -> io::Result<Arc<Conn>> {
        let slot = self.next.fetch_add(1, Ordering::Relaxed) % POOL;
        // A retired connection (TLS budget, capability age) counts as dead here: new requests dial a
        // fresh one while the old one's in-flight requests finish.
        let live = |conns: &Vec<Option<Arc<Conn>>>| conns[slot].as_ref().filter(|c| c.usable()).cloned();
        if let Some(c) = live(&self.conns.read().unwrap()) {
            return Ok(c);
        }
        let queued = std::time::Instant::now();
        let _dialing = self.connecting.lock().await;
        if let Some(c) = live(&self.conns.read().unwrap()) {
            return Ok(c); // someone else just connected it
        }
        if self.breaker.failed_since(queued) {
            // The dial (or a request) ahead of us timed out: don't queue
            // up one connect timeout per waiting request.
            return Err(io::Error::new(io::ErrorKind::TimedOut, "chunk server not answering"));
        }
        let token = (self.token)();
        let c = Arc::new(Conn::connect(&self.addr, token.as_deref()).await?);
        self.conns.write().unwrap()[slot] = Some(c.clone());
        Ok(c)
    }

    /// No RDMA for this request: fine under `Auto`, an error under `Require`.
    fn no_rdma(&self, why: io::Error) -> io::Result<Option<Arc<rdma::ClientConn>>> {
        match self.policy {
            RdmaPolicy::Require => Err(why),
            _ => Ok(None),
        }
    }

    /// An RDMA connection to use, or None for TCP.
    async fn rdma_conn(&self) -> io::Result<Option<Arc<rdma::ClientConn>>> {
        if self.policy == RdmaPolicy::Off {
            return Ok(None);
        }
        let n = self.rdma_cfg.conns.max(1);
        let slot = self.rdma_next.fetch_add(1, Ordering::Relaxed) % n;
        let pick = |st: &RdmaState| match st {
            RdmaState::On { conns, .. } => conns[slot].as_ref().filter(|c| c.alive()).cloned(),
            RdmaState::Idle(_) => None,
        };
        if let Some(c) = pick(&self.rdma.lock().unwrap()) {
            return Ok(Some(c));
        }
        let _g = self.rdma_connecting.lock().await;
        let target = {
            let st = self.rdma.lock().unwrap();
            if let Some(c) = pick(&st) {
                return Ok(Some(c));
            }
            match &*st {
                RdmaState::On { target, .. } => Some(*target),
                RdmaState::Idle(Some(t)) if self.policy == RdmaPolicy::Auto && std::time::Instant::now() < *t => {
                    drop(st);
                    return self.no_rdma(io::Error::new(io::ErrorKind::Unsupported, "RDMA unavailable (retrying later)"));
                }
                RdmaState::Idle(_) => None,
            }
        };
        // A TCP handshake first, every time: a restarted chunk server learns
        // a capability (by digest) only from one, and the RDMA connect must
        // present the very token that handshake used.
        let tcp = self.conn().await?;
        let target = match target {
            Some(t) => t,
            None => {
                let resolved = match &tcp.rdma {
                    None => Err(io::Error::new(io::ErrorKind::Unsupported, "chunk server offers no RDMA endpoint")),
                    Some(ep) => ep.resolve(&self.addr).await,
                };
                match resolved {
                    Ok(t) => t,
                    Err(e) => {
                        *self.rdma.lock().unwrap() = RdmaState::Idle(Some(std::time::Instant::now() + RDMA_RETRY));
                        return self.no_rdma(e);
                    }
                }
            }
        };
        let token = tcp.token.clone();
        match rdma::ClientConn::connect(target, token.as_deref(), &self.rdma_cfg).await {
            Ok(c) => {
                let c = Arc::new(c);
                let mut st = self.rdma.lock().unwrap();
                if !matches!(&*st, RdmaState::On { target: t, .. } if *t == target) {
                    *st = RdmaState::On { target, conns: vec![None; n] };
                }
                if let RdmaState::On { conns, .. } = &mut *st {
                    conns[slot] = Some(c.clone());
                }
                tracing::debug!(server = %self.addr, %target, "data path over RDMA");
                Ok(Some(c))
            }
            Err(e) => {
                rdma::COUNTERS.connect_failures.fetch_add(1, Ordering::Relaxed);
                // A host without RDMA devices (ENODEV) is normal: say so once
                // per process. Other failures are worth a warning each time.
                if e.to_string().contains("(os error 19)") || e.kind() == std::io::ErrorKind::Unsupported {
                    static ONCE: std::sync::Once = std::sync::Once::new();
                    ONCE.call_once(|| tracing::info!(error = %e, "no usable RDMA device on this host; data path uses TCP"));
                } else {
                    tracing::warn!(server = %self.addr, %target, error = %e, "RDMA connection failed; using TCP");
                }
                *self.rdma.lock().unwrap() = RdmaState::Idle(Some(std::time::Instant::now() + RDMA_RETRY));
                self.no_rdma(e)
            }
        }
    }

    /// Run a request over RDMA if possible. None: use TCP (no RDMA, payload
    /// too big for the pool, or the RDMA connection broke under `Auto`).
    async fn try_rdma(&self, op: Op, chunk: &ChunkId, put: &[u8], inline: &[u8], cap: Option<usize>) -> io::Result<Option<(Status, Vec<u8>)>> {
        let Some(rc) = self.rdma_conn().await? else { return Ok(None) };
        if op == Op::GetRange && rc.version() < 2 {
            return Ok(None);
        }
        let max = rc.max_payload();
        let mut cap = cap.unwrap_or(max);
        if put.len() > max || cap > max {
            rdma::COUNTERS.tcp_fallbacks.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        }
        for _ in 0..2 {
            match rc.call(op, chunk, put, inline, cap, self.timeout_for(op)).await {
                // The chunk is bigger than the buffer offered: retry with its size.
                Ok((Status::TooLarge, b)) if op == Op::Get && b.len() == 8 => {
                    let need = u64::from_le_bytes(b.try_into().unwrap()) as usize;
                    if need > max || need <= cap {
                        return Ok(None);
                    }
                    cap = need;
                }
                Ok(r) => return Ok(Some(r)),
                Err(e) if e.kind() == io::ErrorKind::ConnectionAborted && self.policy != RdmaPolicy::Require => {
                    rdma::COUNTERS.tcp_fallbacks.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(server = %self.addr, error = %e, "RDMA request failed; retrying over TCP");
                    return Ok(None);
                }
                Err(e) => return Err(e),
            }
        }
        Ok(None)
    }

    /// GET_RANGE over RDMA, verified in the registered buffer and copied
    /// out once. None: use TCP.
    async fn try_rdma_range(&self, chunk: &ChunkId, args: &[u8], count: u32) -> io::Result<Option<Result<RangeData, Status>>> {
        let Some(rc) = self.rdma_conn().await? else { return Ok(None) };
        let cap = rdma::proto::range_capacity(count);
        if rc.version() < 2 || cap > rc.max_payload() {
            return Ok(None);
        }
        // Verified in the registered buffer, copied out once.
        let take = |b: &[u8]| verify_range(b).map(|off| RangeData { buf: b[off..].to_vec(), off: 0 });
        match rc.call_with(Op::GetRange, chunk, &[], args, cap, self.read_timeout, take).await {
            Ok((Status::Ok, r)) => Ok(Some(r.ok_or(Status::Corrupt))),
            Ok((s, _)) => Ok(Some(Err(s))),
            Err(e) if e.kind() == io::ErrorKind::ConnectionAborted && self.policy != RdmaPolicy::Require => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn timeout_for(&self, op: Op) -> Duration {
        match op {
            Op::Get | Op::GetRange => self.read_timeout,
            _ => self.timeout,
        }
    }

    async fn call(&self, op: Op, chunk: &ChunkId, payload: Vec<u8>) -> Reply {
        let conn = self.conn().await?;
        self.call_on(&conn, op, chunk, payload).await
    }

    async fn call_on(&self, conn: &Conn, op: Op, chunk: &ChunkId, payload: Vec<u8>) -> Reply {
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        conn.pending.lock().unwrap().insert(id, tx);
        let h = encode_req(op, chunk, id, payload.len() as u32);
        conn.charge_tx(REQ_HDR + payload.len());
        if conn.sink.send(Frame::new(&h, payload, None)).is_err() {
            conn.pending.lock().unwrap().remove(&id);
            return Err(broken("connection closed"));
        }
        match tokio::time::timeout(self.timeout_for(op), rx).await {
            Ok(Ok(r)) => {
                if let Ok((_, body)) = &r {
                    conn.charge_rx(RESP_HDR + body.len());
                }
                r
            }
            Ok(Err(_)) => Err(broken("connection lost")),
            Err(_) => {
                conn.pending.lock().unwrap().remove(&id);
                Err(io::Error::new(io::ErrorKind::TimedOut, "request timed out"))
            }
        }
    }

    async fn put_inner(&self, chunk: &ChunkId, data: Vec<u8>) -> io::Result<Status> {
        if let Some((s, _)) = self.try_rdma(Op::Put, chunk, &data, &[], Some(0)).await? {
            return Ok(s);
        }
        if let Some((s, _)) = self.try_xdp(Op::Put, chunk, &data).await? {
            return Ok(s);
        }
        Ok(self.call(Op::Put, chunk, data).await?.0)
    }

    pub async fn get(&self, chunk: &ChunkId) -> io::Result<Result<Vec<u8>, Status>> {
        self.get_sized(chunk, None).await
    }

    /// GET with the expected size, so RDMA reserves only that much of its
    /// pool (a bigger chunk still works, at the cost of a retry).
    async fn get_sized_inner(&self, chunk: &ChunkId, expect: Option<usize>) -> io::Result<Result<Vec<u8>, Status>> {
        let (s, body) = match self.try_rdma(Op::Get, chunk, &[], &[], expect).await? {
            Some(r) => r,
            None => match self.try_xdp(Op::Get, chunk, &[]).await? {
                Some(r) => r,
                None => self.call(Op::Get, chunk, vec![]).await?,
            },
        };
        Ok(if s == Status::Ok { Ok(body) } else { Err(s) })
    }

    async fn delete_inner(&self, chunk: &ChunkId) -> io::Result<Status> {
        if let Some((s, _)) = self.try_rdma(Op::Delete, chunk, &[], &[], Some(0)).await? {
            return Ok(s);
        }
        if let Some((s, _)) = self.try_xdp(Op::Delete, chunk, &[]).await? {
            return Ok(s);
        }
        Ok(self.call(Op::Delete, chunk, vec![]).await?.0)
    }

    /// `count` 4 KiB blocks of a chunk starting at block `first` (the last
    /// may be short). Each block is checked against the CRC the server
    /// stored with it; a mismatch is `Status::Corrupt`. Against a v1 server
    /// this fetches the whole chunk and slices it.
    async fn get_range_inner(&self, chunk: &ChunkId, first: u32, count: u32) -> io::Result<Result<RangeData, Status>> {
        let mut p = first.to_le_bytes().to_vec();
        p.extend_from_slice(&count.to_le_bytes());
        if let Some(r) = self.try_rdma_range(chunk, &p, count).await? {
            return Ok(r);
        }
        if let Some((s, body)) = self.try_xdp(Op::GetRange, chunk, &p).await? {
            return Ok(if s == Status::Ok { parse_range(body).ok_or(Status::Corrupt) } else { Err(s) });
        }
        let conn = self.conn().await?;
        if conn.version < 2 {
            let (s, body) = self.call_on(&conn, Op::Get, chunk, vec![]).await?;
            if s != Status::Ok {
                return Ok(Err(s));
            }
            let lo = first as usize * RANGE_BLOCK;
            if count == 0 || lo >= body.len() {
                return Ok(Err(Status::BadRequest));
            }
            let hi = (lo + count as usize * RANGE_BLOCK).min(body.len());
            let mut body = body;
            body.truncate(hi);
            return Ok(Ok(RangeData { buf: body, off: lo }));
        }
        let (s, body) = self.call_on(&conn, Op::GetRange, chunk, p).await?;
        if s != Status::Ok {
            return Ok(Err(s));
        }
        Ok(parse_range(body).ok_or(Status::Corrupt))
    }
}

/// The public calls, each timed as a latency stage (`owfs_core::lat`).
impl WireClient {
    pub async fn put(&self, chunk: &ChunkId, data: Vec<u8>) -> io::Result<Status> {
        lat::timed(Stage::WirePut, self.guarded(self.put_inner(chunk, data))).await
    }

    /// GET with the expected size, so RDMA reserves only that much of its
    /// pool (a bigger chunk still works, at the cost of a retry).
    pub async fn get_sized(&self, chunk: &ChunkId, expect: Option<usize>) -> io::Result<Result<Vec<u8>, Status>> {
        lat::timed(Stage::WireGet, self.guarded(self.get_sized_inner(chunk, expect))).await
    }

    pub async fn delete(&self, chunk: &ChunkId) -> io::Result<Status> {
        lat::timed(Stage::WireDelete, self.guarded(self.delete_inner(chunk))).await
    }

    /// `count` 4 KiB blocks of a chunk starting at block `first` (the last
    /// may be short). Each block is checked against the CRC the server
    /// stored with it; a mismatch is `Status::Corrupt`. Against a v1 server
    /// this fetches the whole chunk and slices it.
    pub async fn get_range(&self, chunk: &ChunkId, first: u32, count: u32) -> io::Result<Result<RangeData, Status>> {
        lat::timed(Stage::WireGetRange, self.guarded(self.get_range_inner(chunk, first, count))).await
    }
}

/// Blocks from a range read: the reply buffer and where the data starts
/// in it (no copy to strip the CRC prefix).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeData {
    buf: Vec<u8>,
    off: usize,
}

impl std::ops::Deref for RangeData {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.buf[self.off..]
    }
}

impl RangeData {
    pub fn into_vec(mut self) -> Vec<u8> {
        self.buf.drain(..self.off);
        self.buf
    }
}

/// Split a GET_RANGE reply and verify each block against its CRC.
fn parse_range(body: Vec<u8>) -> Option<RangeData> {
    let off = verify_range(&body)?;
    Some(RangeData { buf: body, off })
}

/// Where the data of a GET_RANGE reply starts, if every block matches its CRC.
fn verify_range(body: &[u8]) -> Option<usize> {
    let n = u32::from_le_bytes(body.get(0..4)?.try_into().ok()?) as usize;
    let crcs_end = 4 + 4 * n;
    let data = body.get(crcs_end..)?;
    if data.chunks(RANGE_BLOCK).count() != n {
        return None;
    }
    for (i, block) in data.chunks(RANGE_BLOCK).enumerate() {
        if crc32c::crc32c(block) != u32_at(body, 4 + 4 * i) {
            return None;
        }
    }
    Some(crcs_end)
}


#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    type Key = (u64, u64, u64, u8);

    #[derive(Clone, Default)]
    struct Mem(Arc<Mutex<HashMap<Key, Vec<u8>>>>);

    fn key(c: &ChunkId) -> Key {
        (c.stripe.inode, c.stripe.stripe, c.version, c.index)
    }

    impl Backend for Mem {
        async fn put(&self, id: ChunkId, data: Vec<u8>) -> Status {
            self.0.lock().unwrap().insert(key(&id), data);
            Status::Ok
        }
        async fn get(&self, id: ChunkId) -> Result<Vec<u8>, Status> {
            // Make some requests slow so responses come back out of order.
            if id.index.is_multiple_of(3) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            self.0.lock().unwrap().get(&key(&id)).cloned().ok_or(Status::NotFound)
        }
        async fn delete(&self, id: ChunkId) -> Status {
            match self.0.lock().unwrap().remove(&key(&id)) {
                Some(_) => Status::Ok,
                None => Status::NotFound,
            }
        }
    }

    /// Accept like a chunk server: TLS when the process is configured for
    /// it (OWFS_TLS=on runs this whole suite over kernel TLS).
    async fn tls_accept(s: TcpStream) -> TcpStream {
        match owfs_tls::global().accept(s).await.expect("TLS accept") {
            owfs_tls::Incoming::Tls { stream, .. } | owfs_tls::Incoming::Plain(stream) | owfs_tls::Incoming::PlainRefused(stream) => stream,
        }
    }

    async fn serve_tls<B: Backend>(s: TcpStream, b: B, token: Option<Arc<String>>, max: usize) -> io::Result<()> {
        serve_conn(tls_accept(s).await, b, token, max).await
    }

    async fn server(token: Option<&str>) -> (String, tokio::task::JoinHandle<()>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let token = token.map(|t| Arc::new(t.to_string()));
        let mem = Mem::default(); // shared by every connection, like a real server
        let h = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                let (s, _) = l.accept().await.unwrap();
                conns.spawn(serve_tls(s, mem.clone(), token.clone(), 1 << 20));
            }
        });
        (addr, h)
    }

    fn cid(i: u64) -> ChunkId {
        ChunkId { stripe: StripeId { inode: 7, stripe: i }, version: 3, index: (i % 6) as u8 }
    }

    /// A chunk of filesystem `fs` (inode numbers carry it in the top 24 bits).
    fn fs_cid(fs: u64, i: u64) -> ChunkId {
        ChunkId { stripe: StripeId { inode: (fs << 40) | 7, stripe: i }, version: 3, index: 1 }
    }

    #[test]
    fn handshake_extensions_roundtrip_and_skip_unknown_kinds() {
        let x = XdpEndpoint { ip: "10.1.2.3".parse().unwrap(), port: 7720 };
        let b = encode_ext(&Adverts { rdma: None, xdp: Some(x) });
        assert_eq!(u16::from_le_bytes([b[0], b[1]]) as usize, b.len() - 2);
        assert_eq!(decode_ext(&b[2..]), Some(x));
        assert_eq!(encode_ext(&Adverts::default()), vec![0, 0], "nothing to advertise: ext_len 0");
        // An unknown kind first, then ours; a truncated entry ends the list.
        let mut ext = vec![200, 3, 1, 2, 3];
        ext.extend_from_slice(&b[2..]);
        assert_eq!(decode_ext(&ext), Some(x));
        assert_eq!(decode_ext(&[EXT_OWX, 6, 1, 2]), None);
        assert_eq!(decode_ext(&[EXT_OWX, 6, 0, 0, 1, 2, 3, 4]), None, "port 0 = none");
    }

    #[tokio::test]
    async fn v4_handshake_carries_both_adverts_and_owx_falls_back_to_tcp() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let adverts = Adverts { rdma: Some(RdmaEndpoint { host: "rdma-host".into(), port: 7471 }), xdp: Some(XdpEndpoint { ip: "127.0.0.1".parse().unwrap(), port: 9 }) };
        let a = adverts.clone();
        tokio::spawn(async move {
            let mem = Mem::default();
            loop {
                let (s, _) = l.accept().await.unwrap();
                tokio::spawn(serve_conn_with(tls_accept(s).await, mem.clone(), None, 1 << 20, a.clone()));
            }
        });
        let c = Conn::connect(&addr, None).await.unwrap();
        assert_eq!((c.version, c.rdma.clone(), c.xdp), (4, adverts.rdma.clone(), adverts.xdp));
        // A client that can't do owx (built without it) tries under Auto and ends up on TCP.
        // (With the feature it would attach XDP to lo: the xdp tests cover that side.)
        let xp = if cfg!(feature = "xdp") { RdmaPolicy::Off } else { RdmaPolicy::Auto };
        let w = WireClient::new(addr, None).with_rdma(RdmaPolicy::Off, None).with_xdp(xp);
        assert_eq!(w.put(&cid(1), vec![7; 100]).await.unwrap(), Status::Ok);
        assert_eq!(w.get(&cid(1)).await.unwrap(), Ok(vec![7; 100]));
        assert_eq!(w.transport().await.unwrap(), Transport::Tcp);
    }

    #[tokio::test]
    async fn capability_connections_are_confined() {
        crate::limits::test_caps::install();
        let (addr, _h) = server(Some("secret")).await;
        let rw = WireClient::new(addr.clone(), Some(crate::limits::test_caps::token(3, false, 60)));
        assert_eq!(rw.put(&fs_cid(3, 1), vec![7; 100]).await.unwrap(), Status::Ok);
        assert_eq!(rw.get(&fs_cid(3, 1)).await.unwrap(), Ok(vec![7; 100]));
        assert_eq!(rw.get(&cid(1)).await.unwrap(), Err(Status::Denied), "filesystem 0");
        assert_eq!(rw.put(&fs_cid(4, 1), vec![1]).await.unwrap(), Status::Denied, "another filesystem");
        assert_eq!(rw.delete(&fs_cid(4, 1)).await.unwrap(), Status::Denied);
        let ro = WireClient::new(addr.clone(), Some(crate::limits::test_caps::token(3, true, 60)));
        assert_eq!(ro.get(&fs_cid(3, 1)).await.unwrap(), Ok(vec![7; 100]));
        assert_eq!(ro.put(&fs_cid(3, 2), vec![1]).await.unwrap(), Status::Denied, "read-only");
        assert_eq!(ro.delete(&fs_cid(3, 1)).await.unwrap(), Status::Denied, "read-only");
        // Expired, or not a capability at all: refused at the handshake.
        let old = format!("{}1.3.0.{}.x", crate::limits::CAPABILITY_PREFIX, 1);
        assert!(WireClient::new(addr.clone(), Some(old)).get(&fs_cid(3, 1)).await.is_err());
        assert!(WireClient::new(addr.clone(), Some("bogus".into())).get(&fs_cid(3, 1)).await.is_err());
        // The cluster token is unlimited, as before.
        assert_eq!(WireClient::new(addr, Some("secret".into())).get(&cid(1)).await.unwrap(), Err(Status::NotFound));
    }

    /// The client replaces a capability connection (fresh token from its
    /// source) before the server would close it: no request ever fails.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capability_connections_retire_before_expiry() {
        crate::limits::test_caps::install();
        let (addr, _h) = server(Some("secret")).await;
        let issued = Arc::new(AtomicUsize::new(0));
        let n = issued.clone();
        let src: TokenSource = Arc::new(move || {
            n.fetch_add(1, Ordering::Relaxed);
            Some(crate::limits::test_caps::token(3, false, 2))
        });
        let c = WireClient::new(addr, None).with_token_source(src);
        let end = std::time::Instant::now() + Duration::from_millis(4500);
        let mut i = 0u64;
        while std::time::Instant::now() < end {
            assert_eq!(c.put(&fs_cid(3, i), vec![i as u8; 64]).await.unwrap(), Status::Ok, "put {i}");
            assert_eq!(c.get(&fs_cid(3, i)).await.unwrap(), Ok(vec![i as u8; 64]), "get {i}");
            i += 1;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(issued.load(Ordering::Relaxed) >= 2 * POOL, "connections were replaced: {} tokens", issued.load(Ordering::Relaxed));
    }

    /// Server side: requests in flight when the capability expires finish;
    /// the next one ends the connection; the token gets no new one.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn expired_capability_connections_finish_in_flight_then_close() {
        #[derive(Clone)]
        struct Slow;
        impl Backend for Slow {
            async fn put(&self, _: ChunkId, _: Vec<u8>) -> Status {
                Status::Ok
            }
            async fn get(&self, _: ChunkId) -> Result<Vec<u8>, Status> {
                tokio::time::sleep(Duration::from_millis(1500)).await;
                Ok(vec![5; 10])
            }
            async fn delete(&self, _: ChunkId) -> Status {
                Status::Ok
            }
        }
        crate::limits::test_caps::install();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                tokio::spawn(serve_tls(s, Slow, Some(Arc::new("secret".into())), 1 << 20));
            }
        });
        let token = crate::limits::test_caps::token(3, false, 2);
        let w = WireClient::new(addr.clone(), None);
        let conn = Conn::connect(&addr, Some(&token)).await.unwrap();
        let chunk = fs_cid(3, 1);
        let slow = w.call_on(&conn, Op::Get, &chunk, vec![]);
        let (got, _) = tokio::join!(slow, tokio::time::sleep(Duration::from_millis(2200)));
        assert_eq!(got.unwrap(), (Status::Ok, vec![5; 10]), "in flight at expiry: completed");
        assert!(w.call_on(&conn, Op::Put, &fs_cid(3, 2), vec![1]).await.is_err(), "past expiry: connection ended");
        assert!(Conn::connect(&addr, Some(&token)).await.is_err(), "expired token: no new connection");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn pipelined_requests_out_of_order() {
        // One backend shared by all connections of this server.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let mem = Mem::default();
        tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                tokio::spawn(serve_tls(s, mem.clone(), None, 1 << 20));
            }
        });
        let c = Arc::new(WireClient::new(addr, None));
        let mut set = tokio::task::JoinSet::new();
        for i in 0..500u64 {
            let c = c.clone();
            set.spawn(async move {
                let data: Vec<u8> = (0..4096).map(|j| (i as u8).wrapping_add(j as u8)).collect();
                assert_eq!(c.put(&cid(i), data.clone()).await.unwrap(), Status::Ok);
                assert_eq!(c.get(&cid(i)).await.unwrap().unwrap(), data);
            });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        assert_eq!(c.get(&cid(9999)).await.unwrap(), Err(Status::NotFound));
        assert_eq!(c.delete(&cid(1)).await.unwrap(), Status::Ok);
        assert_eq!(c.get(&cid(1)).await.unwrap(), Err(Status::NotFound));
    }

    /// Big frames from many tasks at once fill the socket buffer, so the
    /// background writer takes over mid-batch; every byte must arrive in
    /// order, both ways.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn full_socket_buffers_keep_frames_whole_and_ordered() {
        let (addr, _h) = server(None).await;
        let c = Arc::new(WireClient::new(addr, None));
        let mut set = tokio::task::JoinSet::new();
        for i in 0..48u64 {
            let c = c.clone();
            set.spawn(async move {
                let data: Vec<u8> = (0..(1 << 20) - 1).map(|j: usize| (j as u64 * 31 + i) as u8).collect();
                assert_eq!(c.put(&cid(i), data.clone()).await.unwrap(), Status::Ok);
                assert_eq!(c.get(&cid(i)).await.unwrap().unwrap(), data, "chunk {i}");
            });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
    }

    #[tokio::test]
    async fn token_is_enforced() {
        let (addr, _h) = server(Some("secret")).await;
        let bad = WireClient::new(addr.clone(), Some("wrong".into()));
        let err = bad.get(&cid(1)).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        let good = WireClient::new(addr, Some("secret".into()));
        assert_eq!(good.get(&cid(1)).await.unwrap(), Err(Status::NotFound));
    }

    #[tokio::test]
    async fn range_reads_return_verified_blocks() {
        let (addr, _h) = server(None).await;
        let c = WireClient::new(addr, None);
        let data: Vec<u8> = (0..(3 * RANGE_BLOCK + 10)).map(|i| (i * 7) as u8).collect();
        assert_eq!(c.put(&cid(5), data.clone()).await.unwrap(), Status::Ok);
        assert_eq!(&*c.get_range(&cid(5), 1, 2).await.unwrap().unwrap(), &data[RANGE_BLOCK..3 * RANGE_BLOCK]);
        assert_eq!(&*c.get_range(&cid(5), 3, 1).await.unwrap().unwrap(), &data[3 * RANGE_BLOCK..], "short last block");
        assert_eq!(c.get_range(&cid(5), 4, 1).await.unwrap(), Err(Status::BadRequest));
        assert_eq!(c.get_range(&cid(6), 0, 1).await.unwrap(), Err(Status::NotFound));
    }

    #[test]
    fn range_replies_with_wrong_crcs_are_rejected() {
        let block = vec![9u8; RANGE_BLOCK];
        let mut body = 1u32.to_le_bytes().to_vec();
        body.extend_from_slice(&crc32c::crc32c(&block).to_le_bytes());
        body.extend_from_slice(&block);
        assert_eq!(parse_range(body.clone()).as_deref(), Some(&block[..]));
        let mut bad = body.clone();
        bad[100] ^= 1; // a flipped bit in transit or in memory
        assert_eq!(parse_range(bad), None);
        assert_eq!(parse_range(body[..body.len() - RANGE_BLOCK].to_vec()), None, "missing data");
    }

    #[test]
    fn version_negotiation() {
        assert_eq!(negotiate((1, 1), (1, 1)), Some(1));
        assert_eq!(negotiate((1, 3), (2, 5)), Some(3)); // highest in common
        assert_eq!(negotiate((1, 2), (3, 4)), None);
    }

    #[tokio::test]
    async fn handshake_refuses_versions_with_no_overlap() {
        let (addr, _h) = server(None).await;
        // A client from the future that only speaks v7..v9.
        let mut s = TcpStream::connect(&addr).await.unwrap();
        s.write_all(MAGIC).await.unwrap();
        s.write_u16_le(0).await.unwrap();
        s.write_u16_le(7).await.unwrap();
        s.write_u16_le(9).await.unwrap();
        assert_eq!(s.read_u8().await.unwrap(), Status::Unsupported as u8);
        assert_eq!(s.read_u16_le().await.unwrap(), PROTO_MAX); // tells it what we do speak
        // A client whose range includes ours gets our max.
        let mut s = TcpStream::connect(&addr).await.unwrap();
        s.write_all(MAGIC).await.unwrap();
        s.write_u16_le(0).await.unwrap();
        s.write_u16_le(PROTO_MIN).await.unwrap();
        s.write_u16_le(PROTO_MAX + 5).await.unwrap();
        assert_eq!(s.read_u8().await.unwrap(), Status::Ok as u8);
        assert_eq!(s.read_u16_le().await.unwrap(), PROTO_MAX);
    }

    #[tokio::test]
    async fn dead_server_fails_fast_and_reconnects_later() {
        let (addr, h) = server(None).await;
        let c = WireClient::new(addr.clone(), None);
        assert_eq!(c.put(&cid(1), vec![1]).await.unwrap(), Status::Ok);
        h.abort();
        let _ = h.await; // server and all its connections gone
        tokio::time::sleep(Duration::from_millis(20)).await;
        for _ in 0..POOL + 1 {
            assert!(c.get(&cid(1)).await.is_err(), "requests to a dead server must fail");
        }
        // A new server on the same address: the client reconnects by itself.
        let l = tokio::net::TcpListener::bind(&addr).await.unwrap();
        tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                tokio::spawn(serve_tls(s, Mem::default(), None, 1 << 20));
            }
        });
        let mut ok = false;
        for _ in 0..POOL + 1 {
            ok |= matches!(c.get(&cid(1)).await, Ok(Err(Status::NotFound)));
        }
        assert!(ok, "client should reconnect to the restarted server");
    }

    /// Under TLS, a connection past its record budget takes no new requests
    /// (a fresh one is dialed) and its in-flight requests still complete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn tls_connections_retire_without_failing_requests() {
        if !owfs_tls::global().data_tls() {
            return; // only meaningful with OWFS_TLS=on
        }
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let accepted = Arc::new(AtomicUsize::new(0));
        let (mem, n) = (Mem::default(), accepted.clone());
        tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                n.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(serve_tls(s, mem.clone(), None, 1 << 20));
            }
        });
        set_tls_record_budget(40);
        let c = Arc::new(WireClient::new(addr, None));
        let mut set = tokio::task::JoinSet::new();
        for i in 0..400u64 {
            let c = c.clone();
            set.spawn(async move {
                let data: Vec<u8> = (0..20000).map(|j: usize| (j as u64 + i) as u8).collect();
                assert_eq!(c.put(&cid(i), data.clone()).await.unwrap(), Status::Ok);
                assert_eq!(c.get(&cid(i)).await.unwrap().unwrap(), data);
            });
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        set_tls_record_budget(TLS_RECORD_BUDGET);
        assert!(accepted.load(Ordering::Relaxed) > 2 * POOL, "connections were retired and replaced");
    }

    /// A host that accepts TCP but never answers the handshake (blackholed,
    /// wedged) fails the request within the connect timeout instead of
    /// hanging it forever.
    #[tokio::test]
    async fn silent_host_fails_the_handshake_in_time() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let _keep = tokio::spawn(async move {
            let mut held = vec![];
            loop {
                let (s, _) = l.accept().await.unwrap();
                held.push(s); // never read, never write
            }
        });
        let c = WireClient::new(addr, None).with_rdma(RdmaPolicy::Off, None);
        let t = std::time::Instant::now();
        let e = c.get(&cid(1)).await.unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::TimedOut, "{e}");
        assert!(t.elapsed() < CONNECT_TIMEOUT + Duration::from_secs(1), "{:?}", t.elapsed());
        // The breaker is open now: the next request fails at once.
        let t = std::time::Instant::now();
        assert_eq!(c.get(&cid(1)).await.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(t.elapsed() < Duration::from_millis(100), "{:?}", t.elapsed());
    }

    /// A backend that stops answering GETs while `dark` is set.
    #[derive(Clone, Default)]
    struct Dark(Mem, Arc<AtomicBool>);

    impl Backend for Dark {
        async fn put(&self, id: ChunkId, data: Vec<u8>) -> Status {
            self.0.put(id, data).await
        }
        async fn get(&self, id: ChunkId) -> Result<Vec<u8>, Status> {
            while self.1.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            self.0.get(id).await
        }
        async fn delete(&self, id: ChunkId) -> Status {
            self.0.delete(id).await
        }
    }

    /// One timeout opens the breaker: requests fail at once (no timeout
    /// each) until the back-off ends; then one probe goes through, and once
    /// the node answers again the breaker closes.
    #[tokio::test]
    async fn breaker_fails_fast_then_probes_and_closes() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let b = Dark::default();
        let dark = b.1.clone();
        let bb = b.clone();
        let _srv = tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                tokio::spawn(serve_tls(s, bb.clone(), None, 1 << 20));
            }
        });
        let c = WireClient::new(addr, None)
            .with_rdma(RdmaPolicy::Off, None)
            .with_timeouts(Duration::from_secs(10), Duration::from_millis(200));
        let id = cid(0); // index 0: Mem delays it 5 ms, still well inside 200 ms
        assert_eq!(c.put(&id, b"x".to_vec()).await.unwrap(), Status::Ok);
        assert_eq!(c.get(&id).await.unwrap().unwrap(), b"x");

        dark.store(true, Ordering::Relaxed);
        // Many readers at once: each waits one read timeout at most, and the
        // breaker opens once.
        let t = std::time::Instant::now();
        let reads = (0..16).map(|_| c.get(&id));
        for r in futures_join_all(reads).await {
            assert_eq!(r.unwrap_err().kind(), io::ErrorKind::TimedOut);
        }
        assert!(t.elapsed() < Duration::from_millis(600), "{:?}", t.elapsed());
        // Open: instant failures, no request reaches the server.
        let t = std::time::Instant::now();
        for _ in 0..100 {
            assert_eq!(c.get(&id).await.unwrap_err().kind(), io::ErrorKind::TimedOut);
        }
        assert!(t.elapsed() < Duration::from_millis(100), "{:?}", t.elapsed());

        // Back again; after the back-off the probe succeeds and closes it.
        dark.store(false, Ordering::Relaxed);
        tokio::time::sleep(BREAKER_MIN + Duration::from_millis(50)).await;
        assert_eq!(c.get(&id).await.unwrap().unwrap(), b"x");
        for _ in 0..10 {
            assert_eq!(c.get(&id).await.unwrap().unwrap(), b"x");
        }
    }

    /// A half-open probe that is cancelled (its future dropped) gives the
    /// probe slot back: once the node answers, requests go through again
    /// (durability.md 4b: the breaker used to stay open for good).
    #[tokio::test]
    async fn breaker_recovers_after_a_dropped_probe() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let b = Dark::default();
        let dark = b.1.clone();
        let bb = b.clone();
        let _srv = tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                tokio::spawn(serve_tls(s, bb.clone(), None, 1 << 20));
            }
        });
        let c = WireClient::new(addr, None)
            .with_rdma(RdmaPolicy::Off, None)
            .with_timeouts(Duration::from_secs(10), Duration::from_millis(300));
        let id = cid(1);
        assert_eq!(c.put(&id, b"x".to_vec()).await.unwrap(), Status::Ok);
        dark.store(true, Ordering::Relaxed);
        assert_eq!(c.get(&id).await.unwrap_err().kind(), io::ErrorKind::TimedOut); // trips
        tokio::time::sleep(BREAKER_MIN + Duration::from_millis(50)).await;
        // The probe: cancelled by the caller before the read timeout.
        assert!(tokio::time::timeout(Duration::from_millis(50), c.get(&id)).await.is_err());
        dark.store(false, Ordering::Relaxed);
        // The breaker is still open (no outcome), but the probe slot is free:
        // the next request is the probe, the node answers, it closes.
        assert_eq!(c.get(&id).await.unwrap().unwrap(), b"x");
        for _ in 0..5 {
            assert_eq!(c.get(&id).await.unwrap().unwrap(), b"x");
        }
    }

    /// Refused connections (a restarting server) never open the breaker.
    #[tokio::test]
    async fn refused_connections_do_not_trip_the_breaker() {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        drop(l);
        let c = WireClient::new(addr.clone(), None).with_rdma(RdmaPolicy::Off, None);
        for _ in 0..3 {
            assert_ne!(c.get(&cid(1)).await.unwrap_err().kind(), io::ErrorKind::TimedOut);
        }
        // The server comes up on that port: the very next request works.
        let l = tokio::net::TcpListener::bind(&addr).await.unwrap();
        let m = Mem::default();
        let mm = m.clone();
        let _srv = tokio::spawn(async move {
            loop {
                let (s, _) = l.accept().await.unwrap();
                tokio::spawn(serve_tls(s, mm.clone(), None, 1 << 20));
            }
        });
        assert_eq!(c.get(&cid(1)).await.unwrap(), Err(Status::NotFound));
    }

    async fn futures_join_all<F: Future>(fs: impl Iterator<Item = F>) -> Vec<F::Output> {
        let mut set = vec![];
        for f in fs {
            set.push(f);
        }
        let mut out = Vec::with_capacity(set.len());
        // Poll all concurrently.
        let mut pinned: Vec<_> = set.into_iter().map(Box::pin).collect();
        let mut done: Vec<Option<F::Output>> = (0..pinned.len()).map(|_| None).collect();
        std::future::poll_fn(|cx| {
            let mut all = true;
            for (i, f) in pinned.iter_mut().enumerate() {
                if done[i].is_none() {
                    match f.as_mut().poll(cx) {
                        std::task::Poll::Ready(v) => done[i] = Some(v),
                        std::task::Poll::Pending => all = false,
                    }
                }
            }
            if all { std::task::Poll::Ready(()) } else { std::task::Poll::Pending }
        })
        .await;
        out.extend(done.into_iter().map(Option::unwrap));
        out
    }
}
