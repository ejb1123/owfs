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
//! requests there (module `rdma`); TCP stays as the fallback.
//!
//! All integers little-endian. Responses may come back in any order (matched
//! by `id`), so a slow GET never blocks the requests behind it. The chunk
//! server tells this protocol apart from HTTP on the same port by the magic.
//!
//! The framing is transport-agnostic: the RDMA transport carries the same
//! headers with the payload moved by the NIC.

pub mod rdma;

use owfs_core::{ChunkId, StripeId};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Semaphore};

pub const MAGIC: &[u8; 4] = b"OWD1";
/// Protocol versions this build speaks.
pub const PROTO_MIN: u16 = 1;
pub const PROTO_MAX: u16 = 3;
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

/// Bodies at least this big are written from their own buffer (one writev
/// with whatever small frames are gathered), not copied.
const DIRECT: usize = 16 * 1024;
/// Gathered small frames are written once this much is waiting.
const GATHER: usize = 256 * 1024;

/// Writes frames: small ones gathered into one buffer, big bodies straight
/// from the caller's buffers. `flush` when the queue runs dry.
struct FrameWriter<W> {
    w: W,
    buf: Vec<u8>,
}

impl<W: AsyncWrite + Unpin> FrameWriter<W> {
    fn new(w: W) -> Self {
        Self { w, buf: Vec::with_capacity(GATHER) }
    }

    async fn frame(&mut self, hdr: &[u8], parts: &[&[u8]]) -> io::Result<()> {
        self.buf.extend_from_slice(hdr);
        if parts.iter().map(|p| p.len()).sum::<usize>() < DIRECT {
            for p in parts {
                self.buf.extend_from_slice(p);
            }
            if self.buf.len() >= GATHER {
                self.flush().await?;
            }
            return Ok(());
        }
        let mut slices: Vec<std::io::IoSlice<'_>> = Vec::with_capacity(1 + parts.len());
        slices.push(std::io::IoSlice::new(&self.buf));
        slices.extend(parts.iter().filter(|p| !p.is_empty()).map(|p| std::io::IoSlice::new(p)));
        let mut slices = &mut slices[..];
        while !slices.is_empty() {
            let n = self.w.write_vectored(slices).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            std::io::IoSlice::advance_slices(&mut slices, n);
        }
        self.buf.clear();
        Ok(())
    }

    async fn flush(&mut self) -> io::Result<()> {
        if !self.buf.is_empty() {
            self.w.write_all(&self.buf).await?;
            self.buf.clear();
        }
        self.w.flush().await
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
    stream.set_nodelay(true)?;
    let (r, w) = stream.into_split();
    let mut r = BufReader::with_capacity(256 * 1024, r);
    let mut w = BufWriter::with_capacity(256 * 1024, w);

    // Handshake.
    let mut magic = [0u8; 4];
    r.read_exact(&mut magic).await?;
    let tlen = r.read_u16_le().await? as usize;
    let mut presented = vec![0u8; tlen];
    r.read_exact(&mut presented).await?;
    let (cmin, cmax) = (r.read_u16_le().await?, r.read_u16_le().await?);
    let ok = token.as_ref().is_none_or(|t| constant_time_eq(t.as_bytes(), &presented));
    let version = negotiate((cmin, cmax), (PROTO_MIN, PROTO_MAX));
    let status = match (ok, version) {
        (false, _) => Status::Denied,
        (true, None) => Status::Unsupported,
        (true, Some(_)) => Status::Ok,
    };
    w.write_u8(status as u8).await?;
    w.write_u16_le(version.unwrap_or(PROTO_MAX)).await?;
    if status == Status::Ok && version.is_some_and(|v| v >= 3) {
        w.write_all(&RdmaEndpoint::encode(rdma.as_ref())).await?;
    }
    w.flush().await?;
    if magic != *MAGIC || status != Status::Ok {
        return Ok(());
    }
    let version = version.unwrap_or(1);

    // Writer: batches responses, flushing only when the queue is empty.
    // A response body is (head, data), sent without concatenating.
    let (tx, mut rx) = mpsc::channel::<([u8; RESP_HDR], Vec<u8>, Vec<u8>)>(1024);
    let writer = async move {
        let mut w = FrameWriter::new(w.into_inner());
        while let Some((h, head, data)) = rx.recv().await {
            w.frame(&h, &[&head, &data]).await?;
            if rx.is_empty() {
                w.flush().await?;
            }
        }
        w.flush().await
    };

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
            let len = u32_at(&h, 4) as usize;
            let id = u64_at(&h, 8);
            let chunk = ChunkId { stripe: StripeId { inode: u64_at(&h, 16), stripe: u64_at(&h, 24) }, version: u64_at(&h, 32), index: h[1] };
            if len > max_payload {
                return Err(io::Error::new(io::ErrorKind::InvalidData, format!("payload of {len} bytes exceeds {max_payload}")));
            }
            let payload = read_body(&mut r, len).await?;
            let permit = limit.clone().acquire_owned().await.expect("semaphore open");
            let (backend, tx) = (backend.clone(), tx.clone());
            let op = h[0];
            tasks.spawn(async move {
                let (status, head, body) = match op {
                    1 => (backend.put(chunk, payload).await, vec![], vec![]),
                    2 => match backend.get(chunk).await {
                        Ok(d) => (Status::Ok, vec![], d),
                        Err(s) => (s, vec![], vec![]),
                    },
                    3 => (backend.delete(chunk).await, vec![], vec![]),
                    4 if version >= 2 && payload.len() == 8 => {
                        match backend.get_range(chunk, u32_at(&payload, 0), u32_at(&payload, 4)).await {
                            Ok((data, crcs)) => {
                                let mut head = Vec::with_capacity(4 + crcs.len() * 4);
                                head.extend_from_slice(&(crcs.len() as u32).to_le_bytes());
                                for c in &crcs {
                                    head.extend_from_slice(&c.to_le_bytes());
                                }
                                (Status::Ok, head, data)
                            }
                            Err(s) => (s, vec![], vec![]),
                        }
                    }
                    _ => (Status::BadRequest, vec![], vec![]),
                };
                let mut rh = [0u8; RESP_HDR];
                rh[0..8].copy_from_slice(&id.to_le_bytes());
                rh[8] = status as u8;
                rh[12..16].copy_from_slice(&((head.len() + body.len()) as u32).to_le_bytes());
                let _ = tx.send((rh, head, body)).await;
                drop(permit);
            });
            while tasks.try_join_next().is_some() {} // reap finished ones
        }
        while tasks.join_next().await.is_some() {} // finish in-flight before closing
        Ok::<_, io::Error>(())
    };

    let (wr, rd) = tokio::join!(writer, reader);
    rd.and(wr)
}

// ---------------------------------------------------------------- client

type Reply = Result<(Status, Vec<u8>), io::Error>;

struct Conn {
    /// Negotiated protocol version.
    version: u16,
    /// The server's RDMA endpoint (v3+), if it has one.
    rdma: Option<RdmaEndpoint>,
    tx: mpsc::Sender<([u8; REQ_HDR], Vec<u8>)>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Reply>>>>,
    alive: Arc<AtomicBool>,
}

fn broken(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, msg.to_string())
}

impl Conn {
    async fn connect(addr: &str, token: Option<&str>) -> io::Result<Self> {
        let stream = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timeout"))??;
        stream.set_nodelay(true)?;
        let (r, w) = stream.into_split();
        let mut r = BufReader::with_capacity(256 * 1024, r);
        let mut w = BufWriter::with_capacity(256 * 1024, w);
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

        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Reply>>>> = Arc::default();
        let alive = Arc::new(AtomicBool::new(true));
        let (tx, mut rx) = mpsc::channel::<([u8; REQ_HDR], Vec<u8>)>(1024);

        let (p, a) = (pending.clone(), alive.clone());
        tokio::spawn(async move {
            let res: io::Result<()> = async {
                let mut w = FrameWriter::new(w.into_inner());
                while let Some((h, body)) = rx.recv().await {
                    w.frame(&h, &[&body]).await?;
                    if rx.is_empty() {
                        w.flush().await?;
                    }
                }
                Ok(())
            }
            .await;
            if res.is_err() {
                a.store(false, Ordering::Relaxed);
                fail_all(&p);
            }
        });

        let (p, a) = (pending.clone(), alive.clone());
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
        });

        Ok(Self { version, rdma, tx, pending, alive })
    }
}

fn fail_all(p: &Mutex<HashMap<u64, oneshot::Sender<Reply>>>) {
    for (_, w) in p.lock().unwrap().drain() {
        let _ = w.send(Err(broken("connection lost")));
    }
}

/// Which transport a `WireClient` is using.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    Tcp,
    Rdma,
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

/// Pooled, multiplexed client for one chunk server.
pub struct WireClient {
    addr: String,
    token: Option<String>,
    /// Live connections; requests only read-lock this.
    conns: std::sync::RwLock<Vec<Option<Arc<Conn>>>>,
    /// Held while (re)connecting, so concurrent requests don't all dial.
    connecting: tokio::sync::Mutex<()>,
    next: AtomicUsize,
    ids: AtomicU64,
    timeout: Duration,
    policy: RdmaPolicy,
    rdma_cfg: rdma::RdmaConfig,
    rdma: Mutex<RdmaState>,
    /// Serializes RDMA connection attempts.
    rdma_connecting: tokio::sync::Mutex<()>,
    rdma_next: AtomicUsize,
}

/// Connections per chunk server (requests are spread round-robin).
pub const POOL: usize = 4;

impl WireClient {
    /// `addr` is `host:port` (the chunk server's HTTP port; same socket).
    /// Uses RDMA when available unless `OWFS_RDMA=off` (see `rdma`).
    pub fn new(addr: impl Into<String>, token: Option<String>) -> Self {
        Self {
            addr: addr.into(),
            token,
            conns: std::sync::RwLock::new((0..POOL).map(|_| None).collect()),
            connecting: tokio::sync::Mutex::new(()),
            next: AtomicUsize::new(0),
            ids: AtomicU64::new(1),
            timeout: Duration::from_secs(10),
            policy: if rdma::client_enabled() { RdmaPolicy::Auto } else { RdmaPolicy::Off },
            rdma_cfg: rdma::RdmaConfig::from_env(),
            rdma: Mutex::new(RdmaState::Idle(None)),
            rdma_connecting: tokio::sync::Mutex::new(()),
            rdma_next: AtomicUsize::new(0),
        }
    }

    /// From a node URL like `http://10.0.0.5:7100`.
    pub fn from_url(url: &str, token: Option<String>) -> Self {
        let hostport = url.trim_start_matches("http://").trim_start_matches("https://").trim_end_matches('/');
        Self::new(hostport, token)
    }

    /// Override the RDMA policy (and optionally its configuration).
    pub fn with_rdma(mut self, policy: RdmaPolicy, cfg: Option<rdma::RdmaConfig>) -> Self {
        self.policy = policy;
        if let Some(c) = cfg {
            self.rdma_cfg = c;
        }
        self
    }

    /// The transport requests go over now (connecting if needed).
    pub async fn transport(&self) -> io::Result<Transport> {
        Ok(match self.rdma_conn().await? {
            Some(_) => Transport::Rdma,
            None => Transport::Tcp,
        })
    }

    async fn conn(&self) -> io::Result<Arc<Conn>> {
        let slot = self.next.fetch_add(1, Ordering::Relaxed) % POOL;
        let live = |conns: &Vec<Option<Arc<Conn>>>| conns[slot].as_ref().filter(|c| c.alive.load(Ordering::Relaxed)).cloned();
        if let Some(c) = live(&self.conns.read().unwrap()) {
            return Ok(c);
        }
        let _dialing = self.connecting.lock().await;
        if let Some(c) = live(&self.conns.read().unwrap()) {
            return Ok(c); // someone else just connected it
        }
        let c = Arc::new(Conn::connect(&self.addr, self.token.as_deref()).await?);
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
        let target = match target {
            Some(t) => t,
            None => {
                let tcp = self.conn().await?;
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
        match rdma::ClientConn::connect(target, self.token.as_deref(), &self.rdma_cfg).await {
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
            match rc.call(op, chunk, put, inline, cap, self.timeout).await {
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
        match rc.call_with(Op::GetRange, chunk, &[], args, cap, self.timeout, take).await {
            Ok((Status::Ok, r)) => Ok(Some(r.ok_or(Status::Corrupt))),
            Ok((s, _)) => Ok(Some(Err(s))),
            Err(e) if e.kind() == io::ErrorKind::ConnectionAborted && self.policy != RdmaPolicy::Require => Ok(None),
            Err(e) => Err(e),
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
        if conn.tx.send((h, payload)).await.is_err() {
            conn.pending.lock().unwrap().remove(&id);
            return Err(broken("connection closed"));
        }
        match tokio::time::timeout(self.timeout, rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(broken("connection lost")),
            Err(_) => {
                conn.pending.lock().unwrap().remove(&id);
                Err(io::Error::new(io::ErrorKind::TimedOut, "request timed out"))
            }
        }
    }

    pub async fn put(&self, chunk: &ChunkId, data: Vec<u8>) -> io::Result<Status> {
        if let Some((s, _)) = self.try_rdma(Op::Put, chunk, &data, &[], Some(0)).await? {
            return Ok(s);
        }
        Ok(self.call(Op::Put, chunk, data).await?.0)
    }

    pub async fn get(&self, chunk: &ChunkId) -> io::Result<Result<Vec<u8>, Status>> {
        self.get_sized(chunk, None).await
    }

    /// GET with the expected size, so RDMA reserves only that much of its
    /// pool (a bigger chunk still works, at the cost of a retry).
    pub async fn get_sized(&self, chunk: &ChunkId, expect: Option<usize>) -> io::Result<Result<Vec<u8>, Status>> {
        let (s, body) = match self.try_rdma(Op::Get, chunk, &[], &[], expect).await? {
            Some(r) => r,
            None => self.call(Op::Get, chunk, vec![]).await?,
        };
        Ok(if s == Status::Ok { Ok(body) } else { Err(s) })
    }

    pub async fn delete(&self, chunk: &ChunkId) -> io::Result<Status> {
        if let Some((s, _)) = self.try_rdma(Op::Delete, chunk, &[], &[], Some(0)).await? {
            return Ok(s);
        }
        Ok(self.call(Op::Delete, chunk, vec![]).await?.0)
    }

    /// `count` 4 KiB blocks of a chunk starting at block `first` (the last
    /// may be short). Each block is checked against the CRC the server
    /// stored with it; a mismatch is `Status::Corrupt`. Against a v1 server
    /// this fetches the whole chunk and slices it.
    pub async fn get_range(&self, chunk: &ChunkId, first: u32, count: u32) -> io::Result<Result<RangeData, Status>> {
        let mut p = first.to_le_bytes().to_vec();
        p.extend_from_slice(&count.to_le_bytes());
        if let Some(r) = self.try_rdma_range(chunk, &p, count).await? {
            return Ok(r);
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

    #[derive(Clone, Default)]
    struct Mem(Arc<Mutex<HashMap<(u64, u64, u64, u8), Vec<u8>>>>);

    fn key(c: &ChunkId) -> (u64, u64, u64, u8) {
        (c.stripe.inode, c.stripe.stripe, c.version, c.index)
    }

    impl Backend for Mem {
        async fn put(&self, id: ChunkId, data: Vec<u8>) -> Status {
            self.0.lock().unwrap().insert(key(&id), data);
            Status::Ok
        }
        async fn get(&self, id: ChunkId) -> Result<Vec<u8>, Status> {
            // Make some requests slow so responses come back out of order.
            if id.index % 3 == 0 {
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

    async fn server(token: Option<&str>) -> (String, tokio::task::JoinHandle<()>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let token = token.map(|t| Arc::new(t.to_string()));
        let mem = Mem::default(); // shared by every connection, like a real server
        let h = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                let (s, _) = l.accept().await.unwrap();
                conns.spawn(serve_conn(s, mem.clone(), token.clone(), 1 << 20));
            }
        });
        (addr, h)
    }

    fn cid(i: u64) -> ChunkId {
        ChunkId { stripe: StripeId { inode: 7, stripe: i }, version: 3, index: (i % 6) as u8 }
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
                tokio::spawn(serve_conn(s, mem.clone(), None, 1 << 20));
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
                tokio::spawn(serve_conn(s, Mem::default(), None, 1 << 20));
            }
        });
        let mut ok = false;
        for _ in 0..POOL + 1 {
            ok |= matches!(c.get(&cid(1)).await, Ok(Err(Status::NotFound)));
        }
        assert!(ok, "client should reconnect to the restarted server");
    }
}
