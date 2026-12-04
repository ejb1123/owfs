//! Verbs + rdma_cm implementation (Linux). rdma-core is loaded at run time
//! by `rdma-mummy-sys`; without it every call fails with EOPNOTSUPP and the
//! client stays on TCP.
//!
//! Shape:
//! - one `Device` per RDMA device (protection domain, completion channel,
//!   and one completion-polling thread for all of its connections);
//! - per connection: an RC queue pair with one CQ, a ring of receive
//!   buffers for the small control messages, and a registered payload pool;
//! - rdma_cm events are read through tokio (`AsyncFd` on the event channel).
//!
//! Completions are handed to tokio through oneshot channels (client
//! responses, READ/WRITE+SEND completions) or an mpsc queue (server
//! requests).

use super::alloc::Extents;
use super::proto::{self, Accept, ConnectReq, Desc};
use super::{RdmaConfig, COUNTERS};
use crate::{encode_req, negotiate, u64_at, Backend, Op, Status, PROTO_MAX, PROTO_MIN, REQ_HDR};
use owfs_core::{ChunkId, StripeId};
use rdma_mummy_sys as sys;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, RawFd};
use std::ptr::null_mut;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};
use tokio::io::unix::AsyncFd;
use tokio::sync::{oneshot, Semaphore};

/// Receive buffer size: control messages are at most `proto::MAX_REQ`.
const RECV_BUF: usize = 128;
const RECV_BIT: u64 = 1 << 63;
/// Send queue entries per connection.
const SQ_DEPTH: u32 = 256;
const INLINE: u32 = 64;
/// At most this many SQ entries between signaled WRs.
const UNSIGNALED_MAX: u32 = 16;
const CM_TIMEOUT: Duration = Duration::from_secs(3);

fn os_err(what: &str) -> io::Error {
    let e = io::Error::last_os_error();
    io::Error::new(e.kind(), format!("{what}: {e}"))
}

fn check(r: i32, what: &str) -> io::Result<()> {
    if r == 0 {
        Ok(())
    } else if r > 0 {
        // Verbs calls return a positive errno instead of setting errno.
        let e = io::Error::from_raw_os_error(r);
        Err(io::Error::new(e.kind(), format!("{what}: {e}")))
    } else {
        Err(os_err(what))
    }
}

fn to_sockaddr(a: SocketAddr) -> libc::sockaddr_storage {
    let mut ss: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    match a {
        SocketAddr::V4(v4) => {
            let sin = unsafe { &mut *(&mut ss as *mut _ as *mut libc::sockaddr_in) };
            sin.sin_family = libc::AF_INET as _;
            sin.sin_port = v4.port().to_be();
            sin.sin_addr.s_addr = u32::from_ne_bytes(v4.ip().octets());
        }
        SocketAddr::V6(v6) => {
            let sin6 = unsafe { &mut *(&mut ss as *mut _ as *mut libc::sockaddr_in6) };
            sin6.sin6_family = libc::AF_INET6 as _;
            sin6.sin6_port = v6.port().to_be();
            sin6.sin6_addr.s6_addr = v6.ip().octets();
            sin6.sin6_scope_id = v6.scope_id();
        }
    }
    ss
}

/// RDMA devices present (and rdma-core loadable).
pub fn device_count() -> usize {
    unsafe {
        let mut n = 0;
        let list = sys::ibv_get_device_list(&mut n);
        if list.is_null() {
            return 0;
        }
        sys::ibv_free_device_list(list);
        n.max(0) as usize
    }
}

// ------------------------------------------------------------- rdma_cm

struct Fd(RawFd);
impl AsRawFd for Fd {
    fn as_raw_fd(&self) -> RawFd {
        self.0
    }
}

/// An rdma_cm event channel read through tokio.
struct CmChannel {
    afd: Option<AsyncFd<Fd>>,
    ch: *mut sys::rdma_event_channel,
}
unsafe impl Send for CmChannel {}
unsafe impl Sync for CmChannel {}

/// The parts of an rdma_cm event we use, copied out before the ack.
struct CmEvent {
    kind: u32,
    status: i32,
    id: *mut sys::rdma_cm_id,
    private: Vec<u8>,
    initiator_depth: u8,
    responder_resources: u8,
}
unsafe impl Send for CmEvent {}

impl CmChannel {
    fn new() -> io::Result<Arc<Self>> {
        let ch = unsafe { sys::rdma_create_event_channel() };
        if ch.is_null() {
            return Err(os_err("rdma_create_event_channel"));
        }
        let fd = unsafe { (*ch).fd };
        let mut me = Self { afd: None, ch };
        unsafe {
            let fl = libc::fcntl(fd, libc::F_GETFL);
            if fl < 0 || libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK) < 0 {
                return Err(os_err("fcntl"));
            }
        }
        #[allow(deprecated)] // `register` needs an owned fd; librdmacm owns this one
        let afd = AsyncFd::new(Fd(fd))?;
        me.afd = Some(afd);
        Ok(Arc::new(me))
    }

    fn create_id(self: &Arc<Self>) -> io::Result<CmId> {
        let mut id = null_mut();
        let r = unsafe { sys::rdma_create_id(self.ch, &mut id, null_mut(), sys::rdma_port_space::RDMA_PS_TCP) };
        if r != 0 {
            return Err(os_err("rdma_create_id"));
        }
        Ok(CmId { id, _ch: self.clone() })
    }

    async fn next(&self) -> io::Result<CmEvent> {
        let afd = self.afd.as_ref().expect("open channel");
        loop {
            let mut guard = afd.readable().await?;
            let mut ev = null_mut();
            if unsafe { sys::rdma_get_cm_event(self.ch, &mut ev) } == 0 {
                let e = unsafe {
                    let conn = &(*ev).param.conn;
                    let private = if conn.private_data.is_null() {
                        vec![]
                    } else {
                        std::slice::from_raw_parts(conn.private_data as *const u8, conn.private_data_len as usize).to_vec()
                    };
                    CmEvent {
                        kind: (*ev).event,
                        status: (*ev).status,
                        id: (*ev).id,
                        private,
                        initiator_depth: conn.initiator_depth,
                        responder_resources: conn.responder_resources,
                    }
                };
                unsafe { sys::rdma_ack_cm_event(ev) };
                return Ok(e);
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::WouldBlock {
                guard.clear_ready();
                continue;
            }
            return Err(err);
        }
    }

    /// Next event of kind `want` within the CM timeout; anything else is an error.
    async fn expect(&self, want: u32, what: &str) -> io::Result<CmEvent> {
        let ev = tokio::time::timeout(CM_TIMEOUT, self.next())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("rdma_cm: timed out waiting for {what}")))??;
        if ev.kind != want {
            return Err(cm_error(&ev, what));
        }
        Ok(ev)
    }
}

fn event_name(kind: u32) -> String {
    unsafe {
        let s = sys::rdma_event_str(kind);
        if s.is_null() {
            format!("event {kind}")
        } else {
            std::ffi::CStr::from_ptr(s).to_string_lossy().into_owned()
        }
    }
}

fn cm_error(ev: &CmEvent, what: &str) -> io::Error {
    use sys::rdma_cm_event_type::*;
    let kind = match ev.kind {
        RDMA_CM_EVENT_ADDR_ERROR | RDMA_CM_EVENT_ROUTE_ERROR | RDMA_CM_EVENT_UNREACHABLE => io::ErrorKind::HostUnreachable,
        RDMA_CM_EVENT_REJECTED => io::ErrorKind::ConnectionRefused,
        _ => io::ErrorKind::ConnectionAborted,
    };
    io::Error::new(kind, format!("rdma_cm: {} (status {}) while waiting for {what}", event_name(ev.kind), ev.status))
}

impl Drop for CmChannel {
    fn drop(&mut self) {
        drop(self.afd.take()); // deregister from the reactor before closing the fd
        unsafe { sys::rdma_destroy_event_channel(self.ch) };
    }
}

/// An rdma_cm id; destroys its QP (if any) and itself on drop.
struct CmId {
    id: *mut sys::rdma_cm_id,
    _ch: Arc<CmChannel>,
}
unsafe impl Send for CmId {}
unsafe impl Sync for CmId {}

impl Drop for CmId {
    fn drop(&mut self) {
        unsafe {
            if !(*self.id).qp.is_null() {
                sys::rdma_destroy_qp(self.id);
            }
            sys::rdma_destroy_id(self.id);
        }
    }
}

// ------------------------------------------------------------- devices

/// Limits of a device we size queues by.
#[derive(Clone, Copy)]
struct Limits {
    max_qp_wr: u32,
    max_cqe: u32,
    rd_atom: u8,
    init_rd_atom: u8,
    /// Work requests per shared receive queue (0: no SRQ support).
    max_srq_wr: u32,
}

/// One per RDMA device: shared PD; in the spinning modes, also a completion
/// channel and polling thread shared by all its connections (started on
/// first use).
struct Device {
    ctx: *mut sys::ibv_context,
    name: String,
    pd: *mut sys::ibv_pd,
    limits: Limits,
    thread: OnceLock<PollThread>,
    /// Shared payload pools (client, server) and the server's shared
    /// receive queue, created on first use and kept for the process.
    client_pool: Mutex<Option<Arc<Pool>>>,
    server_pool: Mutex<Option<Arc<Pool>>>,
    srq: Mutex<Option<Arc<Srq>>>,
}

/// A shared receive queue: one ring of control-message buffers for all of
/// a device's server connections.
struct Srq {
    srq: *mut sys::ibv_srq,
    bufs: Region,
}
unsafe impl Send for Srq {}
unsafe impl Sync for Srq {}

impl Srq {
    fn post(&self, i: usize) -> io::Result<()> {
        let mut sge = sys::ibv_sge { addr: self.bufs.ptr as u64 + (i * RECV_BUF) as u64, length: RECV_BUF as u32, lkey: self.bufs.lkey() };
        let mut wr = sys::ibv_recv_wr { wr_id: RECV_BIT | i as u64, next: null_mut(), sg_list: &mut sge, num_sge: 1 };
        let mut bad = null_mut();
        check(unsafe { sys::ibv_post_srq_recv(self.srq, &mut wr, &mut bad) }, "ibv_post_srq_recv")
    }
}

/// The polling thread of a device (spinning modes).
struct PollThread {
    comp: *mut sys::ibv_comp_channel,
    tx: Mutex<std::sync::mpsc::Sender<PollMsg>>,
    wake: RawFd,
}
unsafe impl Send for PollThread {}
unsafe impl Sync for PollThread {}
unsafe impl Send for Device {}
unsafe impl Sync for Device {}

enum PollMsg {
    Add(Arc<Conn>),
    Remove(usize),
}

static DEVICES: OnceLock<Mutex<HashMap<usize, Arc<Device>>>> = OnceLock::new();

impl Device {
    /// The device behind an rdma_cm id's verbs context (opened once per
    /// process by librdmacm). Devices live for the life of the process.
    fn get(ctx: *mut sys::ibv_context) -> io::Result<Arc<Device>> {
        if ctx.is_null() {
            return Err(io::Error::other("rdma_cm id has no device"));
        }
        let mut devs = DEVICES.get_or_init(Default::default).lock().unwrap();
        if let Some(d) = devs.get(&(ctx as usize)) {
            return Ok(d.clone());
        }
        let mut attr: sys::ibv_device_attr = unsafe { std::mem::zeroed() };
        check(unsafe { sys::ibv_query_device(ctx, &mut attr) }, "ibv_query_device")?;
        let limits = Limits {
            max_qp_wr: attr.max_qp_wr.max(1) as u32,
            max_cqe: attr.max_cqe.max(1) as u32,
            rd_atom: attr.max_qp_rd_atom.clamp(1, 16) as u8,
            init_rd_atom: attr.max_qp_init_rd_atom.clamp(1, 16) as u8,
            max_srq_wr: if attr.max_srq > 0 { attr.max_srq_wr.max(0) as u32 } else { 0 },
        };
        let pd = unsafe { sys::ibv_alloc_pd(ctx) };
        if pd.is_null() {
            return Err(os_err("ibv_alloc_pd"));
        }
        let name = unsafe { std::ffi::CStr::from_ptr(sys::ibv_get_device_name((*ctx).device)).to_string_lossy().into_owned() };
        tracing::info!(device = %name, "RDMA device ready");
        let dev = Arc::new(Device {
            ctx,
            name,
            pd,
            limits,
            thread: OnceLock::new(),
            client_pool: Mutex::new(None),
            server_pool: Mutex::new(None),
            srq: Mutex::new(None),
        });
        devs.insert(ctx as usize, dev.clone());
        Ok(dev)
    }

    /// The shared payload pool for clients or servers on this device.
    fn shared_pool(&self, server: bool, cfg: &RdmaConfig) -> io::Result<Arc<Pool>> {
        let slot = if server { &self.server_pool } else { &self.client_pool };
        let mut g = slot.lock().unwrap();
        if let Some(p) = &*g {
            return Ok(p.clone());
        }
        use sys::ibv_access_flags as A;
        let (bytes, access) = if server {
            (cfg.server_pool_bytes, A::IBV_ACCESS_LOCAL_WRITE)
        } else {
            (cfg.pool_bytes, A::IBV_ACCESS_LOCAL_WRITE | A::IBV_ACCESS_REMOTE_READ | A::IBV_ACCESS_REMOTE_WRITE)
        };
        let p = Arc::new(Pool::new(Region::new(self, bytes, access)?));
        tracing::info!(device = %self.name, server, mib = bytes >> 20, "RDMA payload pool registered (shared)");
        *g = Some(p.clone());
        Ok(p)
    }

    /// The device's shared receive queue (servers), all buffers posted.
    fn srq(&self, cfg: &RdmaConfig) -> io::Result<Arc<Srq>> {
        let mut g = self.srq.lock().unwrap();
        if let Some(s) = &*g {
            return Ok(s.clone());
        }
        let n = cfg.srq_depth.min(self.limits.max_srq_wr);
        if n == 0 {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "device has no shared receive queues"));
        }
        let mut init: sys::ibv_srq_init_attr = unsafe { std::mem::zeroed() };
        init.attr.max_wr = n;
        init.attr.max_sge = 1;
        let srq = unsafe { sys::ibv_create_srq(self.pd, &mut init) };
        if srq.is_null() {
            return Err(os_err("ibv_create_srq"));
        }
        let bufs = Region::new(self, n as usize * RECV_BUF, sys::ibv_access_flags::IBV_ACCESS_LOCAL_WRITE)?;
        let s = Arc::new(Srq { srq, bufs });
        for i in 0..n as usize {
            s.post(i)?;
        }
        tracing::info!(device = %self.name, buffers = n, "RDMA shared receive queue ready");
        *g = Some(s.clone());
        Ok(s)
    }

    /// The device's polling thread, started on first use.
    fn thread(&self, spin: Spin) -> io::Result<&PollThread> {
        if let Some(t) = self.thread.get() {
            return Ok(t);
        }
        let comp = unsafe { sys::ibv_create_comp_channel(self.ctx) };
        if comp.is_null() {
            return Err(os_err("ibv_create_comp_channel"));
        }
        let wake = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if wake < 0 {
            return Err(os_err("eventfd"));
        }
        set_nonblocking(unsafe { (*comp).fd });
        let (tx, rx) = std::sync::mpsc::channel();
        let (comp_fd, comp_ptr) = (unsafe { (*comp).fd }, comp as usize);
        let t = PollThread { comp, tx: Mutex::new(tx), wake };
        if self.thread.set(t).is_err() {
            // Lost a race: another connection started it (this channel leaks; once).
            return Ok(self.thread.get().unwrap());
        }
        std::thread::Builder::new()
            .name(format!("owfs-rdma-{}", self.name))
            .spawn(move || poll_loop(comp_ptr as *mut sys::ibv_comp_channel, comp_fd, wake, rx, spin))?;
        Ok(self.thread.get().unwrap())
    }

    fn send(&self, m: PollMsg) {
        if let Some(t) = self.thread.get() {
            let _ = t.tx.lock().unwrap().send(m);
            let one: u64 = 1;
            unsafe { libc::write(t.wake, &one as *const u64 as *const _, 8) };
        }
    }
}

fn set_nonblocking(fd: RawFd) {
    unsafe {
        let fl = libc::fcntl(fd, libc::F_GETFL);
        libc::fcntl(fd, libc::F_SETFL, fl | libc::O_NONBLOCK);
    }
}

/// Where completions are handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spin {
    /// `Adaptive(0)` (the default): on the tokio runtime, one task per
    /// connection woken through the connection's completion channel, so a
    /// completion wakes the waiting task directly. `Adaptive(d)`: a polling
    /// thread per device that spins `d` after the last completion, then
    /// sleeps on the completion channel.
    Adaptive(Duration),
    /// A polling thread per device that never sleeps (a dedicated core).
    Always,
}

impl Spin {
    fn on_tokio(self) -> bool {
        self == Spin::Adaptive(Duration::ZERO)
    }
}

/// The completion-polling thread of one device.
fn poll_loop(comp: *mut sys::ibv_comp_channel, comp_fd: RawFd, wake: RawFd, rx: std::sync::mpsc::Receiver<PollMsg>, spin: Spin) {
    tracing::info!(?spin, "RDMA polling thread started");
    let mut conns: Vec<Arc<Conn>> = Vec::new();
    let mut last = Instant::now();
    let mut wcs: [sys::ibv_wc; 32] = unsafe { std::mem::zeroed() };
    loop {
        while let Ok(m) = rx.try_recv() {
            match m {
                PollMsg::Add(c) => conns.push(c),
                PollMsg::Remove(cq) => {
                    for c in conns.iter().filter(|c| c.cq as usize == cq) {
                        while c.poll(&mut wcs) > 0 {} // flushes (shared receive queue buffers)
                    }
                    conns.retain(|c| c.cq as usize != cq)
                }
            }
        }
        let mut n = 0;
        for c in &conns {
            n += c.poll(&mut wcs);
        }
        if n > 0 {
            last = Instant::now();
            continue;
        }
        match spin {
            Spin::Always => {
                std::hint::spin_loop();
                continue;
            }
            Spin::Adaptive(d) if last.elapsed() < d => {
                std::hint::spin_loop();
                continue;
            }
            Spin::Adaptive(_) => {}
        }
        // Arm, then poll once more to close the race with a completion that
        // landed before arming.
        for c in &conns {
            unsafe { sys::ibv_req_notify_cq(c.cq, 0) };
        }
        for c in &conns {
            n += c.poll(&mut wcs);
        }
        if n > 0 {
            last = Instant::now();
            continue;
        }
        let mut fds = [
            libc::pollfd { fd: comp_fd, events: libc::POLLIN, revents: 0 },
            libc::pollfd { fd: wake, events: libc::POLLIN, revents: 0 },
        ];
        unsafe { libc::poll(fds.as_mut_ptr(), 2, 1000) };
        loop {
            let (mut cq, mut ctx) = (null_mut(), null_mut());
            if unsafe { sys::ibv_get_cq_event(comp, &mut cq, &mut ctx) } != 0 {
                break;
            }
            unsafe { sys::ibv_ack_cq_events(cq, 1) };
        }
        let mut buf = 0u64;
        unsafe { libc::read(wake, &mut buf as *mut u64 as *mut _, 8) };
        last = Instant::now();
    }
}

// ------------------------------------------------------------- memory

/// Page-aligned memory registered with a device.
struct Region {
    ptr: *mut u8,
    len: usize,
    mr: *mut sys::ibv_mr,
}
unsafe impl Send for Region {}
unsafe impl Sync for Region {}

impl Region {
    fn new(dev: &Device, len: usize, access: sys::ibv_access_flags) -> io::Result<Self> {
        let len = Extents::rounded(len);
        let layout = std::alloc::Layout::from_size_align(len, 4096).unwrap();
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        if ptr.is_null() {
            return Err(io::Error::new(io::ErrorKind::OutOfMemory, "RDMA buffer allocation"));
        }
        let mr = unsafe { sys::ibv_reg_mr(dev.pd, ptr as *mut _, len, access.0 as i32) };
        if mr.is_null() {
            let e = io::Error::last_os_error();
            unsafe { std::alloc::dealloc(ptr, layout) };
            return Err(io::Error::new(
                e.kind(),
                format!(
                    "ibv_reg_mr of {} MiB: {e} (raise the locked-memory limit: ulimit -l / LimitMEMLOCK=infinity)",
                    len >> 20
                ),
            ));
        }
        Ok(Self { ptr, len, mr })
    }
    fn lkey(&self) -> u32 {
        unsafe { (*self.mr).lkey }
    }
    fn rkey(&self) -> u32 {
        unsafe { (*self.mr).rkey }
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        unsafe {
            sys::ibv_dereg_mr(self.mr);
            std::alloc::dealloc(self.ptr, std::alloc::Layout::from_size_align(self.len, 4096).unwrap());
        }
    }
}

/// A connection's payload pool: one registration carved into extents.
struct Pool {
    region: Region,
    ext: Extents,
}

/// Part of a pool, returned to it on drop.
struct Slot {
    pool: Arc<Pool>,
    off: usize,
    len: usize,
}

impl Pool {
    fn new(region: Region) -> Self {
        COUNTERS.pool_bytes.fetch_add(region.len as u64, Ordering::Relaxed);
        Pool { ext: Extents::new(region.len), region }
    }

    async fn alloc(self: &Arc<Self>, len: usize) -> Option<Slot> {
        let off = self.ext.alloc(len).await?;
        COUNTERS.pool_in_use.fetch_add(Extents::rounded(len) as u64, Ordering::Relaxed);
        Some(Slot { pool: self.clone(), off, len })
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        COUNTERS.pool_bytes.fetch_sub(self.region.len as u64, Ordering::Relaxed);
    }
}

impl Slot {
    fn addr(&self) -> u64 {
        self.pool.region.ptr as u64 + self.off as u64
    }
    fn desc(&self, len: usize) -> Desc {
        Desc { addr: self.addr(), rkey: self.pool.region.rkey(), len: len as u32 }
    }
    fn write(&mut self, data: &[u8]) {
        self.write_at(0, data);
    }
    fn write_at(&mut self, at: usize, data: &[u8]) {
        assert!(at + data.len() <= self.len);
        unsafe { std::ptr::copy_nonoverlapping(data.as_ptr(), self.pool.region.ptr.add(self.off + at), data.len()) };
    }
    /// The first `n` bytes, borrowed; only valid once the NIC has finished
    /// with them (after the READ completed / the response arrived).
    fn bytes(&self, n: usize) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.pool.region.ptr.add(self.off), n.min(self.len)) }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        COUNTERS.pool_in_use.fetch_sub(Extents::rounded(self.len) as u64, Ordering::Relaxed);
        self.pool.ext.free(self.off, self.len);
    }
}

// ------------------------------------------------------------- connections

type Done = oneshot::Sender<Result<(), String>>;

/// A send-side work request, as plain data (built into verbs structs only
/// at post time, so futures holding it stay `Send`).
struct Wr {
    op: sys::ibv_wr_opcode::Type,
    local: u64,
    len: u32,
    lkey: u32,
    remote: Desc,
}

impl Wr {
    /// Inline SEND: the bytes are copied by `ibv_post_send`.
    fn send(msg: &[u8]) -> Self {
        Wr { op: sys::ibv_wr_opcode::IBV_WR_SEND, local: msg.as_ptr() as u64, len: msg.len() as u32, lkey: 0, remote: Desc::default() }
    }
    fn rdma(op: sys::ibv_wr_opcode::Type, slot: &Slot, len: usize, remote: Desc) -> Self {
        Wr { op, local: slot.addr(), len: len as u32, lkey: slot.pool.region.lkey(), remote }
    }
}

/// A posted signaled work request: SQ entries to give back, who to tell.
struct Waiter {
    permits: u32,
    tx: Option<Done>,
}

/// A client request awaiting its response; holds the slot the server may
/// still READ from or WRITE into, so it's only freed once the server is done
/// (or the connection is dead).
struct Pending {
    tx: oneshot::Sender<io::Result<(Status, u32, Option<Slot>)>>,
    slot: Option<Slot>,
}

/// Runs one server request (set by `Server::serve`, which knows the backend).
type OnRequest = Box<dyn Fn(&Arc<Conn>, Vec<u8>) + Send + Sync>;

enum Role {
    Client { pending: Mutex<HashMap<u64, Pending>> },
    /// Requests are spawned straight from the completion path into `tasks`
    /// (aborted on close). In flight per connection is bounded by the
    /// receive ring the client sees.
    Server { on_request: OnceLock<OnRequest>, tasks: Mutex<tokio::task::JoinSet<()>> },
}

struct Conn {
    dev: Arc<Device>,
    spin: Spin,
    /// This connection's own completion channel (tokio mode), else null.
    comp: *mut sys::ibv_comp_channel,
    /// Stops the tokio completion task.
    stop: tokio::sync::Notify,
    cq: *mut sys::ibv_cq,
    qp: *mut sys::ibv_qp,
    /// This connection's receive ring, or None when it receives through
    /// the device's shared receive queue.
    recv: Option<Region>,
    srq: Option<Arc<Srq>>,
    depth: usize,
    pool: Arc<Pool>,
    sq: Arc<Semaphore>,
    next_wr: AtomicU64,
    /// SQ entries posted unsignaled since the last signaled WR.
    unsignaled: Mutex<u32>,
    waiters: Mutex<HashMap<u64, Waiter>>,
    role: Role,
    dead: AtomicBool,
    closed: AtomicBool,
    /// Counted in `conns_open` (once established).
    counted: AtomicBool,
    /// Last: destroys the QP and the id after everything above is gone.
    id: CmId,
}
unsafe impl Send for Conn {}
unsafe impl Sync for Conn {}

impl Drop for Conn {
    fn drop(&mut self) {
        unsafe {
            sys::rdma_destroy_qp(self.id.id); // before its CQ
            sys::ibv_destroy_cq(self.cq);
            if !self.comp.is_null() {
                sys::ibv_destroy_comp_channel(self.comp); // after its CQ
            }
        }
    }
}

impl Conn {
    /// QP, CQ, receive ring and payload pool on `id`'s device; all receives posted.
    fn create(id: CmId, dev: Arc<Device>, cfg: &RdmaConfig, pool_access: sys::ibv_access_flags, role: Role) -> Result<Arc<Self>, (io::Error, Option<CmId>)> {
        let depth = (cfg.recv_depth as u32).min(dev.limits.max_qp_wr).max(4);
        let server = matches!(role, Role::Server { .. });
        let srq = if server && cfg.srq {
            match dev.srq(cfg) {
                Ok(s) => Some(s),
                Err(e) => {
                    tracing::warn!(error = %e, "no shared receive queue; a ring per connection");
                    None
                }
            }
        } else {
            None
        };
        let sq = SQ_DEPTH.min(dev.limits.max_qp_wr);
        let cqe = (sq + depth).min(dev.limits.max_cqe);
        let ctx = unsafe { (*id.id).verbs };
        let (own, channel) = if cfg.spin.on_tokio() {
            let c = unsafe { sys::ibv_create_comp_channel(ctx) };
            if c.is_null() {
                return Err((os_err("ibv_create_comp_channel"), Some(id)));
            }
            set_nonblocking(unsafe { (*c).fd });
            (c, c)
        } else {
            match dev.thread(cfg.spin) {
                Ok(t) => (null_mut(), t.comp),
                Err(e) => return Err((e, Some(id))),
            }
        };
        let destroy_own = |own: *mut sys::ibv_comp_channel| {
            if !own.is_null() {
                unsafe { sys::ibv_destroy_comp_channel(own) };
            }
        };
        let cq = unsafe { sys::ibv_create_cq(ctx, cqe as i32, null_mut(), channel, 0) };
        if cq.is_null() {
            let e = os_err("ibv_create_cq");
            destroy_own(own);
            return Err((e, Some(id)));
        }
        let mut attr: sys::ibv_qp_init_attr = unsafe { std::mem::zeroed() };
        attr.send_cq = cq;
        attr.recv_cq = cq;
        attr.qp_type = sys::ibv_qp_type::IBV_QPT_RC;
        attr.cap.max_send_wr = sq;
        attr.cap.max_recv_wr = if srq.is_some() { 0 } else { depth };
        if let Some(s) = &srq {
            attr.srq = s.srq;
        }
        attr.cap.max_send_sge = 1;
        attr.cap.max_recv_sge = 1;
        attr.cap.max_inline_data = INLINE;
        if unsafe { sys::rdma_create_qp(id.id, dev.pd, &mut attr) } != 0 {
            let e = os_err("rdma_create_qp");
            unsafe { sys::ibv_destroy_cq(cq) };
            destroy_own(own);
            return Err((e, Some(id)));
        }
        let qp = unsafe { (*id.id).qp };
        let undo = |e: io::Error, id: CmId| {
            unsafe {
                sys::rdma_destroy_qp(id.id);
                sys::ibv_destroy_cq(cq);
            }
            destroy_own(own);
            Err((e, Some(id)))
        };
        let recv = if srq.is_some() {
            None
        } else {
            match Region::new(&dev, depth as usize * RECV_BUF, sys::ibv_access_flags::IBV_ACCESS_LOCAL_WRITE) {
                Ok(r) => Some(r),
                Err(e) => return undo(e, id),
            }
        };
        let pool = if cfg.shared_pools {
            match dev.shared_pool(server, cfg) {
                Ok(p) => p,
                Err(e) => return undo(e, id),
            }
        } else {
            let bytes = if server { cfg.server_pool_bytes.min(cfg.pool_bytes) } else { cfg.pool_bytes };
            match Region::new(&dev, bytes, pool_access) {
                Ok(region) => Arc::new(Pool::new(region)),
                Err(e) => return undo(e, id),
            }
        };
        let conn = Arc::new(Conn {
            dev,
            spin: cfg.spin,
            comp: own,
            stop: tokio::sync::Notify::new(),
            cq,
            qp,
            recv,
            srq,
            depth: depth as usize,
            pool,
            sq: Arc::new(Semaphore::new(sq as usize)),
            next_wr: AtomicU64::new(1),
            unsignaled: Mutex::new(0),
            waiters: Mutex::default(),
            role,
            dead: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            counted: AtomicBool::new(false),
            id,
        });
        for i in 0..if conn.recv.is_some() { conn.depth } else { 0 } {
            if let Err(e) = conn.post_recv(i) {
                // Dropping the connection destroys the QP, CQ and id; the
                // peer sees its connect request rejected.
                return Err((e, None));
            }
        }
        Ok(conn)
    }

    fn post_recv(&self, i: usize) -> io::Result<()> {
        if let Some(s) = &self.srq {
            return s.post(i); // shared: always give the buffer back
        }
        let r = self.recv.as_ref().expect("own ring");
        let mut sge = sys::ibv_sge { addr: r.ptr as u64 + (i * RECV_BUF) as u64, length: RECV_BUF as u32, lkey: r.lkey() };
        let mut wr = sys::ibv_recv_wr { wr_id: RECV_BIT | i as u64, next: null_mut(), sg_list: &mut sge, num_sge: 1 };
        let mut bad = null_mut();
        check(unsafe { sys::ibv_post_recv(self.qp, &mut wr, &mut bad) }, "ibv_post_recv")
    }

    fn alive(&self) -> bool {
        !self.dead.load(Ordering::Acquire)
    }

    fn established(&self) {
        COUNTERS.conns_total.fetch_add(1, Ordering::Relaxed);
        COUNTERS.conns_open.fetch_add(1, Ordering::Relaxed);
        self.counted.store(true, Ordering::Release);
        if self.closed.load(Ordering::Acquire) && self.counted.swap(false, Ordering::AcqRel) {
            COUNTERS.conns_open.fetch_sub(1, Ordering::Relaxed); // closed meanwhile
        }
    }

    /// Start handling completions: a task on the current tokio runtime, or
    /// the device's polling thread.
    fn start(self: &Arc<Self>) {
        if self.spin.on_tokio() {
            tokio::spawn(cq_task(self.clone()));
        } else {
            self.dev.send(PollMsg::Add(self.clone()));
        }
    }

    /// Post a chain of send-side WRs; the last is signaled and reported to
    /// `tx` (if any). Takes one SQ entry per WR, returned on completion.
    async fn post(&self, wrs: &[Wr], tx: Option<Done>) -> io::Result<()> {
        if !self.alive() {
            return Err(dead());
        }
        let n = wrs.len() as u32;
        self.sq.acquire_many(n).await.map_err(|_| dead())?.forget();
        // Selective signaling: nobody waits for a fire-and-forget SEND, so
        // only every UNSIGNALED_MAX-th one makes a completion; it gives back
        // the SQ entries of the unsignaled ones before it (an RC send queue
        // completes in order). The lock keeps "count, then post" in SQ order.
        let mut unsignaled = self.unsignaled.lock().unwrap();
        if tx.is_none() && *unsignaled + n < UNSIGNALED_MAX {
            *unsignaled += n;
            let r = self.post_now(wrs, 0, false);
            if r != 0 {
                *unsignaled -= n;
                drop(unsignaled);
                self.sq.add_permits(n as usize);
                return check(r, "ibv_post_send");
            }
            return Ok(());
        }
        let permits = n + std::mem::take(&mut *unsignaled);
        let wr_id = self.next_wr.fetch_add(1, Ordering::Relaxed);
        self.waiters.lock().unwrap().insert(wr_id, Waiter { permits, tx });
        let r = self.post_now(wrs, wr_id, true);
        if r != 0 {
            *unsignaled = permits - n;
            drop(unsignaled);
            self.waiters.lock().unwrap().remove(&wr_id);
            self.sq.add_permits(n as usize);
            return check(r, "ibv_post_send");
        }
        Ok(())
    }

    fn post_now(&self, wrs: &[Wr], wr_id: u64, signaled: bool) -> i32 {
        let mut sges: Vec<sys::ibv_sge> = wrs.iter().map(|w| sys::ibv_sge { addr: w.local, length: w.len, lkey: w.lkey }).collect();
        let mut raw: Vec<sys::ibv_send_wr> = Vec::with_capacity(wrs.len());
        for (i, w) in wrs.iter().enumerate() {
            let mut wr: sys::ibv_send_wr = unsafe { std::mem::zeroed() };
            wr.opcode = w.op;
            wr.sg_list = &mut sges[i];
            wr.num_sge = 1;
            if w.op == sys::ibv_wr_opcode::IBV_WR_SEND {
                wr.send_flags = sys::ibv_send_flags::IBV_SEND_INLINE.0;
            } else {
                wr.wr.rdma = sys::rdma_t { remote_addr: w.remote.addr, rkey: w.remote.rkey };
            }
            raw.push(wr);
        }
        let last = raw.len() - 1;
        raw[last].wr_id = wr_id;
        if signaled {
            raw[last].send_flags |= sys::ibv_send_flags::IBV_SEND_SIGNALED.0;
        }
        let base = raw.as_mut_ptr();
        for (i, wr) in raw[..last].iter_mut().enumerate() {
            wr.next = unsafe { base.add(i + 1) };
        }
        let mut bad = null_mut();
        unsafe { sys::ibv_post_send(self.qp, base, &mut bad) }
    }

    /// Post and wait for completion.
    async fn post_wait(&self, wrs: &[Wr]) -> io::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.post(wrs, Some(tx)).await?;
        match rx.await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(io::Error::new(io::ErrorKind::ConnectionAborted, e)),
            Err(_) => Err(dead()),
        }
    }

    /// A small control message (copied inline when posted: `msg` may be
    /// freed as soon as this returns).
    async fn send_msg(&self, msg: &[u8]) -> io::Result<()> {
        self.post(&[Wr::send(msg)], None).await
    }

    /// RDMA-READ `remote` into `slot` and wait for it.
    async fn read(&self, slot: &Slot, remote: Desc) -> io::Result<()> {
        COUNTERS.bytes_read.fetch_add(remote.len as u64, Ordering::Relaxed);
        self.post_wait(&[Wr::rdma(sys::ibv_wr_opcode::IBV_WR_RDMA_READ, slot, remote.len as usize, remote)]).await
    }

    /// RDMA-WRITE `len` bytes of `slot` to `remote`, then SEND `msg`; waits
    /// until both are done (so the slot can be reused). The peer sees the
    /// message only after the data is in place (RC ordering).
    async fn write_send(&self, slot: &Slot, len: usize, remote: Desc, msg: &[u8]) -> io::Result<()> {
        COUNTERS.bytes_written.fetch_add(len as u64, Ordering::Relaxed);
        self.post_wait(&[Wr::rdma(sys::ibv_wr_opcode::IBV_WR_RDMA_WRITE, slot, len, remote), Wr::send(msg)]).await
    }

    /// Drain completions (polling thread only). Returns how many.
    fn poll(self: &Arc<Self>, wcs: &mut [sys::ibv_wc; 32]) -> usize {
        let n = unsafe { sys::ibv_poll_cq(self.cq, wcs.len() as i32, wcs.as_mut_ptr()) };
        if n < 0 {
            self.fail("ibv_poll_cq failed");
            return 0;
        }
        for wc in &wcs[..n as usize] {
            let ok = wc.status == sys::ibv_wc_status::IBV_WC_SUCCESS;
            if wc.wr_id & RECV_BIT != 0 {
                let i = (wc.wr_id & !RECV_BIT) as usize;
                if !ok {
                    if let Some(s) = &self.srq {
                        let _ = s.post(i); // flushed from a dying QP: back to the shared queue
                    }
                    self.fail(&wc_error(wc));
                    continue;
                }
                let base = match (&self.srq, &self.recv) {
                    (Some(s), _) => s.bufs.ptr,
                    (None, Some(r)) => r.ptr,
                    (None, None) => unreachable!("a connection always has receive buffers"),
                };
                let msg = unsafe { std::slice::from_raw_parts(base.add(i * RECV_BUF), (wc.byte_len as usize).min(RECV_BUF)) };
                match &self.role {
                    Role::Client { pending } => {
                        if let Some((id, status, len)) = proto::decode_response(msg) {
                            if let Some(p) = pending.lock().unwrap().remove(&id) {
                                let _ = p.tx.send(Ok((status, len, p.slot)));
                            }
                        }
                    }
                    Role::Server { on_request, .. } => {
                        if let Some(f) = on_request.get() {
                            f(self, msg.to_vec());
                        }
                    }
                }
                if self.alive() || self.srq.is_some() {
                    if let Err(e) = self.post_recv(i) {
                        self.fail(&e.to_string());
                    }
                }
            } else {
                if !ok {
                    self.fail(&wc_error(wc));
                }
                if let Some(w) = self.waiters.lock().unwrap().remove(&wc.wr_id) {
                    self.sq.add_permits(w.permits as usize);
                    if let Some(tx) = w.tx {
                        let _ = tx.send(if ok { Ok(()) } else { Err(wc_error(wc)) });
                    }
                }
            }
        }
        n as usize
    }

    /// The QP is in the error state (or about to be): nothing more will
    /// reach our memory, so outstanding slots can be released.
    fn fail(&self, why: &str) {
        if !self.dead.swap(true, Ordering::AcqRel) {
            tracing::debug!(why, "RDMA connection failed");
        }
        self.fail_all();
    }

    fn fail_all(&self) {
        if let Role::Client { pending } = &self.role {
            let drained: Vec<Pending> = pending.lock().unwrap().drain().map(|(_, p)| p).collect();
            for p in drained {
                let _ = p.tx.send(Err(dead()));
            }
        }
        let drained: Vec<Waiter> = self.waiters.lock().unwrap().drain().map(|(_, w)| w).collect();
        for w in drained {
            self.sq.add_permits(w.permits as usize);
            if let Some(tx) = w.tx {
                let _ = tx.send(Err("connection closed".into()));
            }
        }
    }

    /// Disconnect (the QP goes to error), stop polling, fail what's left.
    fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        if self.counted.load(Ordering::Acquire) {
            COUNTERS.conns_open.fetch_sub(1, Ordering::Relaxed);
        }
        self.dead.store(true, Ordering::Release);
        unsafe { sys::rdma_disconnect(self.id.id) };
        if self.spin.on_tokio() {
            self.stop.notify_one();
        } else {
            self.dev.send(PollMsg::Remove(self.cq as usize));
        }
        self.fail_all();
        if let Role::Server { tasks, .. } = &self.role {
            tasks.lock().unwrap().abort_all(); // after the QP left RTS: their slots can go
        }
    }
}

/// Completion handling on tokio (default mode): drain the CQ, arm it, poll
/// once more (a completion may have landed before arming), then sleep until
/// the connection's completion channel is readable.
async fn cq_task(conn: Arc<Conn>) {
    let afd = {
        #[allow(deprecated)] // the fd belongs to the completion channel
        let r = AsyncFd::new(Fd(unsafe { (*conn.comp).fd }));
        match r {
            Ok(a) => a,
            Err(e) => {
                conn.fail(&format!("completion channel: {e}"));
                return;
            }
        }
    };
    let mut wcs: Box<[sys::ibv_wc; 32]> = Box::new(unsafe { std::mem::zeroed() });
    'outer: loop {
        loop {
            let n = conn.poll(&mut wcs);
            if n == 0 {
                break;
            }
            if n == wcs.len() {
                tokio::task::consume_budget().await; // busy: let other tasks run
            }
        }
        if conn.closed.load(Ordering::Acquire) {
            break;
        }
        unsafe { sys::ibv_req_notify_cq(conn.cq, 0) };
        if conn.poll(&mut wcs) > 0 {
            continue;
        }
        tokio::select! {
            g = afd.readable() => {
                let Ok(mut g) = g else { break 'outer };
                let mut events = 0;
                loop {
                    let (mut cq, mut ctx) = (null_mut(), null_mut());
                    if unsafe { sys::ibv_get_cq_event(conn.comp, &mut cq, &mut ctx) } != 0 {
                        break;
                    }
                    events += 1;
                }
                if events > 0 {
                    unsafe { sys::ibv_ack_cq_events(conn.cq, events) };
                }
                g.clear_ready();
            }
            _ = conn.stop.notified() => break,
        }
    }
    // The QP is in the error state: requests it had already taken from the
    // shared receive queue come back as flush completions shortly; collect
    // them so their buffers return to the queue.
    if conn.srq.is_some() {
        let until = Instant::now() + Duration::from_millis(50);
        while Instant::now() < until {
            if conn.poll(&mut wcs) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
    drop(afd); // deregister before the channel (owned by `conn`) can close
}

fn wc_error(wc: &sys::ibv_wc) -> String {
    let s = unsafe { std::ffi::CStr::from_ptr(sys::ibv_wc_status_str(wc.status)).to_string_lossy().into_owned() };
    format!("work completion error: {s} (vendor {:#x})", wc.vendor_err)
}

fn dead() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, "RDMA connection lost")
}

fn conn_param(private: &[u8], initiator_depth: u8, responder_resources: u8) -> sys::rdma_conn_param {
    sys::rdma_conn_param {
        private_data: private.as_ptr() as *const _,
        private_data_len: private.len() as u8,
        responder_resources,
        initiator_depth,
        flow_control: 0,
        retry_count: 7,
        rnr_retry_count: 7, // infinite: a full receive ring just delays the sender
        srq: 0,
        qp_num: 0,
    }
}

// ------------------------------------------------------------- client

/// One RDMA connection from a client to a chunk server.
pub struct ClientConn {
    conn: Arc<Conn>,
    _ch: Arc<CmChannel>,
    inflight: Arc<Semaphore>,
    ids: AtomicU64,
    version: u16,
    max_payload: usize,
    watcher: tokio::task::JoinHandle<()>,
    /// Connected with a tenant capability: stop taking new requests at 3/4
    /// of its life (like TCP connections), so a fresh connection takes over
    /// before the server closes this one at expiry.
    retire_at: Option<std::time::Instant>,
}

impl ClientConn {
    pub async fn connect(addr: SocketAddr, token: Option<&str>, cfg: &RdmaConfig) -> io::Result<Self> {
        Self::connect_versions(addr, token, cfg, (PROTO_MIN, PROTO_MAX)).await
    }

    /// `connect` offering a given protocol version range (tests).
    pub async fn connect_versions(addr: SocketAddr, token: Option<&str>, cfg: &RdmaConfig, (min, max): (u16, u16)) -> io::Result<Self> {
        use sys::rdma_cm_event_type::*;
        let ch = CmChannel::new()?;
        let id = ch.create_id()?;
        let mut dst = to_sockaddr(addr);
        check(
            unsafe { sys::rdma_resolve_addr(id.id, null_mut(), &mut dst as *mut _ as *mut libc::sockaddr, 2000) },
            "rdma_resolve_addr",
        )?;
        ch.expect(RDMA_CM_EVENT_ADDR_RESOLVED, "address resolution").await?;
        check(unsafe { sys::rdma_resolve_route(id.id, 2000) }, "rdma_resolve_route")?;
        ch.expect(RDMA_CM_EVENT_ROUTE_RESOLVED, "route resolution").await?;
        let dev = Device::get(unsafe { (*id.id).verbs })?;
        let access = sys::ibv_access_flags::IBV_ACCESS_LOCAL_WRITE
            | sys::ibv_access_flags::IBV_ACCESS_REMOTE_READ
            | sys::ibv_access_flags::IBV_ACCESS_REMOTE_WRITE;
        let conn = Conn::create(id, dev.clone(), cfg, access, Role::Client { pending: Mutex::default() }).map_err(|(e, _)| e)?;
        conn.start();
        let fail = |e: io::Error| {
            conn.close();
            e
        };
        let req = ConnectReq { min, max, digest: proto::token_digest(token) }.encode();
        let connected = {
            let mut param = conn_param(&req, dev.limits.init_rd_atom, dev.limits.rd_atom);
            check(unsafe { sys::rdma_connect(conn.id.id, &mut param) }, "rdma_connect")
        };
        connected.map_err(fail)?;
        let ev = tokio::time::timeout(CM_TIMEOUT, ch.next())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "rdma_cm: connect timed out"))
            .and_then(|r| r)
            .map_err(fail)?;
        let accept = match ev.kind {
            RDMA_CM_EVENT_ESTABLISHED => Accept::decode(&ev.private).ok_or_else(|| fail(io::Error::other("RDMA accept without owfs data")))?,
            RDMA_CM_EVENT_REJECTED => {
                conn.close();
                return Err(match proto::decode_reject(&ev.private) {
                    Some((Status::Denied, _)) => {
                        io::Error::new(io::ErrorKind::PermissionDenied, "chunk server rejected the cluster token")
                    }
                    Some((Status::Unsupported, v)) => io::Error::new(
                        io::ErrorKind::Unsupported,
                        format!("chunk server speaks data protocol up to v{v}, this client v{min}..v{max}: upgrade the older side"),
                    ),
                    Some((s, _)) => io::Error::other(format!("RDMA connection rejected: {s:?}")),
                    None => cm_error(&ev, "connection"),
                });
            }
            _ => return Err(fail(cm_error(&ev, "connection"))),
        };
        conn.established();
        let inflight = (accept.recv_depth as usize).min(conn.depth).max(1);
        // Watch for the server going away.
        let (weak, ch2): (Weak<Conn>, _) = (Arc::downgrade(&conn), ch.clone());
        let watcher = tokio::spawn(async move {
            loop {
                match ch2.next().await {
                    Ok(ev) if ev.kind == RDMA_CM_EVENT_TIMEWAIT_EXIT => continue,
                    _ => break, // DISCONNECTED, DEVICE_REMOVAL, error...
                }
            }
            if let Some(c) = weak.upgrade() {
                c.close();
            }
        });
        Ok(Self {
            conn,
            _ch: ch,
            inflight: Arc::new(Semaphore::new(inflight)),
            ids: AtomicU64::new(1),
            version: accept.version,
            max_payload: accept.max_payload as usize,
            watcher,
            retire_at: crate::limits::retire_at(token),
        })
    }

    /// Usable for new requests (connected, and not retired).
    pub fn alive(&self) -> bool {
        self.conn.alive() && self.retire_at.is_none_or(|t| std::time::Instant::now() < t)
    }
    pub fn version(&self) -> u16 {
        self.version
    }
    /// Largest body this connection can carry (server limit and our pool).
    pub fn max_payload(&self) -> usize {
        self.max_payload.min(self.conn.pool.ext.capacity())
    }

    /// Free bytes in this connection's payload pool (metrics, tests).
    pub fn pool_available(&self) -> usize {
        self.conn.pool.ext.available()
    }

    /// One request. `put` is PUT's data; `cap` the reply capacity for GET
    /// and GET_RANGE. Returns the status and the reply body.
    pub async fn call(&self, op: Op, chunk: &ChunkId, put: &[u8], inline: &[u8], cap: usize, timeout: Duration) -> io::Result<(Status, Vec<u8>)> {
        self.call_with(op, chunk, put, inline, cap, timeout, |b| b.to_vec()).await
    }

    /// `call`, handing the reply body to `take` while it is still in the
    /// registered buffer (so callers can verify or place it without an
    /// intermediate copy). `take` sees an empty slice for bodiless replies,
    /// and the 8-byte needed size for `TooLarge`.
    #[allow(clippy::too_many_arguments)]
    pub async fn call_with<R>(
        &self,
        op: Op,
        chunk: &ChunkId,
        put: &[u8],
        inline: &[u8],
        cap: usize,
        timeout: Duration,
        take: impl FnOnce(&[u8]) -> R,
    ) -> io::Result<(Status, R)> {
        let _permit = self.inflight.acquire().await.map_err(|_| dead())?;
        let Role::Client { pending } = &self.conn.role else { unreachable!() };
        COUNTERS.requests.fetch_add(1, Ordering::Relaxed);
        let need = if op == Op::Put { put.len() } else { cap };
        let slot = if matches!(op, Op::Put | Op::Get | Op::GetRange) {
            let mut s = self
                .conn
                .pool
                .alloc(need)
                .await
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "payload larger than the RDMA pool"))?;
            if op == Op::Put {
                s.write(put);
            }
            Some(s)
        } else {
            None
        };
        let desc = slot.as_ref().map_or(Desc::default(), |s| s.desc(need));
        let id = self.ids.fetch_add(1, Ordering::Relaxed);
        let (msg, n) = proto::encode_request(&encode_req(op, chunk, id, 0), desc, inline);
        let (tx, rx) = oneshot::channel();
        pending.lock().unwrap().insert(id, Pending { tx, slot });
        // If this future is dropped before the request is posted, nobody
        // will ever answer it: take the entry (and its slot) back. (Posting
        // only waits for SQ credits, which in-flight limits keep available,
        // so this is a guard rather than a path seen in practice.)
        struct Unsent<'a>(&'a Mutex<HashMap<u64, Pending>>, u64);
        impl Drop for Unsent<'_> {
            fn drop(&mut self) {
                self.0.lock().unwrap().remove(&self.1);
            }
        }
        let unsent = Unsent(pending, id);
        self.conn.send_msg(&msg[..n]).await?; // on error `unsent` removes the entry
        std::mem::forget(unsent);
        // On timeout the entry (and its slot) stays until the server answers
        // or the connection dies: the server may still write into it.
        let (status, len, slot) = match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(r)) => r?,
            Ok(Err(_)) => return Err(dead()),
            Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "request timed out")),
        };
        let r = match (&slot, status) {
            (Some(s), Status::Ok) if op != Op::Put => {
                if len as usize > need {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "server wrote past the buffer"));
                }
                take(s.bytes(len as usize))
            }
            // TooLarge on a read: `len` is the size needed (caller retries).
            (_, Status::TooLarge) => take(&(len as u64).to_le_bytes()),
            _ => take(&[]),
        };
        Ok((status, r))
    }
}

impl Drop for ClientConn {
    fn drop(&mut self) {
        self.watcher.abort();
        self.conn.close();
    }
}

// ------------------------------------------------------------- server

/// A listening RDMA endpoint of a chunk server.
pub struct Server {
    ch: Arc<CmChannel>,
    /// Kept alive: dropping it stops listening.
    _listen: CmId,
    local: SocketAddr,
    cfg: RdmaConfig,
}

impl Server {
    pub fn bind(addr: SocketAddr, cfg: RdmaConfig) -> io::Result<Self> {
        let ch = CmChannel::new()?;
        let listen = ch.create_id()?;
        let mut sa = to_sockaddr(addr);
        check(unsafe { sys::rdma_bind_addr(listen.id, &mut sa as *mut _ as *mut libc::sockaddr) }, "rdma_bind_addr")?;
        check(unsafe { sys::rdma_listen(listen.id, 128) }, "rdma_listen")?;
        let port = unsafe {
            let a = &(*listen.id).route.addr.src_addr_union;
            if a.src_addr.sa_family as i32 == libc::AF_INET6 {
                u16::from_be(a.src_sin6.sin6_port)
            } else {
                u16::from_be(a.src_sin.sin_port)
            }
        };
        Ok(Self { ch, _listen: listen, local: SocketAddr::new(addr.ip(), port), cfg })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// Accept and serve connections until dropped (dropping disconnects all).
    pub async fn serve<B: Backend>(self, backend: B, token: Option<Arc<String>>, max_payload: usize) -> io::Result<()> {
        use sys::rdma_cm_event_type::*;
        struct Conns(HashMap<usize, Arc<Conn>>);
        impl Drop for Conns {
            fn drop(&mut self) {
                for (_, c) in self.0.drain() {
                    c.close(); // QP to error, then its request handlers are aborted
                }
            }
        }
        let digest = proto::token_digest(token.as_deref().map(|s| s.as_str()));
        let mut conns = Conns(HashMap::new());
        let rt = tokio::runtime::Handle::current();
        loop {
            let ev = self.ch.next().await?;
            match ev.kind {
                RDMA_CM_EVENT_CONNECT_REQUEST => {
                    let id = CmId { id: ev.id, _ch: self.ch.clone() };
                    let reject = |id: &CmId, s: Status| unsafe {
                        let r = proto::encode_reject(s, PROTO_MAX);
                        sys::rdma_reject(id.id, r.as_ptr() as *const _, r.len() as u8);
                    };
                    let Some(req) = ConnectReq::decode(&ev.private) else {
                        reject(&id, Status::BadRequest);
                        continue;
                    };
                    let mut token_ok = token.is_none() || crate::constant_time_eq(&req.digest, &digest);
                    // A tenant capability verified on this client's TCP handshake.
                    let limit = if token_ok { None } else { crate::limits::for_digest(&req.digest).map(Arc::new) };
                    token_ok |= limit.is_some();
                    let version = negotiate((req.min, req.max), (PROTO_MIN, PROTO_MAX));
                    let version = match (token_ok, version) {
                        (false, _) => {
                            reject(&id, Status::Denied);
                            continue;
                        }
                        (true, None) => {
                            reject(&id, Status::Unsupported);
                            continue;
                        }
                        (true, Some(v)) => v,
                    };
                    let dev = match Device::get(unsafe { (*id.id).verbs }) {
                        Ok(d) => d,
                        Err(e) => {
                            tracing::warn!(error = %e, "RDMA device setup failed");
                            reject(&id, Status::Io);
                            continue;
                        }
                    };
                    let role = Role::Server { on_request: OnceLock::new(), tasks: Mutex::new(tokio::task::JoinSet::new()) };
                    let conn = match Conn::create(id, dev.clone(), &self.cfg, sys::ibv_access_flags::IBV_ACCESS_LOCAL_WRITE, role) {
                        Ok(c) => c,
                        Err((e, id)) => {
                            tracing::warn!(error = %e, "RDMA connection setup failed");
                            if let Some(id) = id {
                                reject(&id, Status::Io);
                            }
                            continue;
                        }
                    };
                    let expires_in = limit.as_ref().map(|l| l.remaining());
                    if let Role::Server { on_request, .. } = &conn.role {
                        let (backend, rt) = (backend.clone(), rt.clone());
                        let f: OnRequest = Box::new(move |conn: &Arc<Conn>, msg: Vec<u8>| {
                            let Role::Server { tasks, .. } = &conn.role else { return };
                            let (c, b, limit) = (conn.clone(), backend.clone(), limit.clone());
                            let t = owfs_core::lat::start();
                            let mut tasks = tasks.lock().unwrap();
                            while tasks.try_join_next().is_some() {} // reap finished ones
                            tasks.spawn_on(
                                async move {
                                    use owfs_core::lat::{record, Stage};
                                    record(Stage::SrvRdmaDispatch, t);
                                    let t = owfs_core::lat::start();
                                    let r = handle(&c, &b, &msg, version, max_payload, limit.as_deref()).await;
                                    record(Stage::SrvRdmaTotal, t);
                                    if let Err(e) = r {
                                        tracing::debug!(error = %e, "RDMA request failed");
                                    }
                                },
                                &rt,
                            );
                        });
                        let _ = on_request.set(f);
                    }
                    conn.start();
                    let acc = Accept { version, recv_depth: conn.depth as u16, max_payload: max_payload as u32 }.encode();
                    let mut param = conn_param(
                        &acc,
                        dev.limits.init_rd_atom.min(ev.responder_resources.max(1)),
                        dev.limits.rd_atom.min(ev.initiator_depth.max(1)),
                    );
                    if let Err(e) = check(unsafe { sys::rdma_accept(conn.id.id, &mut param) }, "rdma_accept") {
                        tracing::warn!(error = %e, "RDMA accept failed");
                        conn.close();
                        continue;
                    }
                    conn.established();
                    if let Some(left) = expires_in {
                        // A capability connection ends when its capability
                        // does: QP to error, handlers aborted, the client
                        // reconnects (TCP handshake with a fresh one).
                        let weak = Arc::downgrade(&conn);
                        rt.spawn(async move {
                            tokio::time::sleep(left).await;
                            if let Some(c) = weak.upgrade() {
                                c.close();
                            }
                        });
                    }
                    tracing::debug!(version, "RDMA connection accepted");
                    conns.0.insert(conn.id.id as usize, conn);
                }
                RDMA_CM_EVENT_DISCONNECTED | RDMA_CM_EVENT_DEVICE_REMOVAL | RDMA_CM_EVENT_CONNECT_ERROR
                | RDMA_CM_EVENT_UNREACHABLE | RDMA_CM_EVENT_REJECTED => {
                    if let Some(c) = conns.0.remove(&(ev.id as usize)) {
                        c.close();
                    }
                }
                _ => {} // ESTABLISHED, TIMEWAIT_EXIT
            }
        }
    }
}

async fn handle<B: Backend>(
    conn: &Conn,
    backend: &B,
    msg: &[u8],
    version: u16,
    max_payload: usize,
    limit: Option<&crate::limits::Limit>,
) -> io::Result<()> {
    COUNTERS.requests.fetch_add(1, Ordering::Relaxed);
    let (h, desc, inline) = proto::decode_request(msg).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad request message"))?;
    let id = u64_at(&h, 8);
    let chunk = ChunkId { stripe: StripeId { inode: u64_at(&h, 16), stripe: u64_at(&h, 24) }, version: u64_at(&h, 32), index: h[1] };
    if let Some(l) = limit {
        match l.check(h[0], chunk.stripe.inode) {
            crate::limits::Verdict::Allow => {}
            crate::limits::Verdict::Deny => return conn.send_msg(&proto::encode_response(id, Status::Denied, 0)).await,
            crate::limits::Verdict::Expired => {
                // No reply: Denied would read as a real refusal. The pending
                // request fails as an aborted connection, which the client
                // retries (TCP, then a fresh RDMA connection).
                conn.close();
                return Ok(());
            }
        }
    }
    // GET_RANGE replies are assembled in the slot (`n | crcs | data`)
    // instead of in an intermediate body.
    if h[0] == 4 && version >= 2 && inline.len() == 8 {
        let (data, crcs) = match backend.get_range(chunk, crate::u32_at(inline, 0), crate::u32_at(inline, 4)).await {
            Ok(r) => r,
            Err(s) => return conn.send_msg(&proto::encode_response(id, s, 0)).await,
        };
        let len = 4 + 4 * crcs.len() + data.len();
        let slot = if len <= desc.len as usize { conn.pool.alloc(len).await } else { None };
        let Some(mut slot) = slot else {
            return conn.send_msg(&proto::encode_response(id, Status::TooLarge, len as u32)).await;
        };
        let mut hdr = Vec::with_capacity(4 + 4 * crcs.len());
        hdr.extend_from_slice(&(crcs.len() as u32).to_le_bytes());
        for c in &crcs {
            hdr.extend_from_slice(&c.to_le_bytes());
        }
        slot.write_at(0, &hdr);
        slot.write_at(hdr.len(), &data);
        return conn.write_send(&slot, len, desc, &proto::encode_response(id, Status::Ok, len as u32)).await;
    }
    let (status, body) = match h[0] {
        1 => {
            let len = desc.len as usize;
            match (len <= max_payload).then_some(()) {
                None => (Status::TooLarge, None),
                Some(()) => match conn.pool.alloc(len).await {
                    None => (Status::TooLarge, None),
                    Some(slot) => {
                        conn.read(&slot, desc).await?;
                        // Straight from the registered slot (no copy here).
                        (backend.put_ref(chunk, slot.bytes(len)).await, None)
                    }
                },
            }
        }
        2 => match backend.get(chunk).await {
            Ok(d) => (Status::Ok, Some(d)),
            Err(s) => (s, None),
        },
        3 => (backend.delete(chunk).await, None),
        _ => (Status::BadRequest, None),
    };
    match body {
        Some(b) if b.len() > desc.len as usize => conn.send_msg(&proto::encode_response(id, Status::TooLarge, b.len() as u32)).await,
        Some(b) if !b.is_empty() => {
            let Some(mut slot) = conn.pool.alloc(b.len()).await else {
                return conn.send_msg(&proto::encode_response(id, Status::TooLarge, b.len() as u32)).await;
            };
            slot.write(&b);
            conn.write_send(&slot, b.len(), desc, &proto::encode_response(id, Status::Ok, b.len() as u32)).await
        }
        _ => conn.send_msg(&proto::encode_response(id, status, 0)).await,
    }
}

const _: () = assert!(proto::MAX_REQ <= RECV_BUF && proto::MAX_REQ <= INLINE as usize && REQ_HDR == 40);
