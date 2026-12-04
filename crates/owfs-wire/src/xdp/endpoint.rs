//! An owx endpoint: its ports (an AF_XDP socket per receive queue plus the
//! XDP program steering its UDP port to them, or a DPDK port) driven by one
//! I/O thread that owns every owx connection on them. Tokio code talks to the thread through channels: `Sender` queues
//! messages (and wakes the thread through an eventfd), `Receiver` yields
//! whole messages in order, or why the connection ended.
//!
//! Handshake, outside the reliable stream (frames with kind CONNECT /
//! ACCEPT / REJECT, `conn` = the id the client picked):
//! ```text
//! CONNECT  C->S  rdma::proto::ConnectReq [42] | client isn u32
//! ACCEPT   S->C  version u16 | server isn u32
//! REJECT   S->C  status u8 | version u16 (server's max)
//! ```
//! The client repeats CONNECT every `connect_retry` until an answer or its
//! timeout; the server answers a repeated CONNECT for a connection it
//! already accepted with the same ACCEPT. A connection is identified by
//! (peer address, conn id).
//!
//! Liveness: either side sends a pure ACK after `keepalive` without hearing
//! from the peer; a connection with frames in flight and nothing heard for
//! `dead_after`, or silent for `idle_timeout`, ends with `TimedOut`. CLOSE
//! is sent once, best effort (the peer times out otherwise).

use super::frame::{self, Path, HEADERS};
use super::prog::{Mode, Program};
use super::{Xsk, XskConfig};
use crate::owx::conn::{Config, Conn};
use crate::owx::proto::{Header, Kind, HEADER_LEN};
use crate::rdma::proto::{ConnectReq, CONNECT_LEN};
use crate::Status;
use std::collections::HashMap;
use std::io;
use std::net::{Ipv4Addr, SocketAddrV4, UdpSocket};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc as tmpsc, oneshot};

/// (peer address, conn id).
pub type Key = (SocketAddrV4, u32);

/// Frames in and out of one queue: what the I/O thread drives.
pub trait Port: Send + 'static {
    /// Hand each received frame to `f`; returns how many.
    fn recv(&mut self, f: &mut dyn FnMut(&[u8])) -> u32;
    /// Build one frame in place (`build` returns its length, 0 for none)
    /// and queue it. False when there's no room right now.
    fn send_with(&mut self, build: &mut dyn FnMut(&mut [u8]) -> usize) -> bool;
    /// Hand queued frames to the device.
    fn flush(&mut self);
    /// Readable when frames arrive; None: the port is polled.
    fn wait_fd(&self) -> Option<RawFd>;
}

impl Port for Xsk {
    fn recv(&mut self, f: &mut dyn FnMut(&[u8])) -> u32 {
        Xsk::recv(self, f)
    }
    fn send_with(&mut self, build: &mut dyn FnMut(&mut [u8]) -> usize) -> bool {
        Xsk::send_with(self, build)
    }
    fn flush(&mut self) {
        Xsk::flush(self)
    }
    fn wait_fd(&self) -> Option<RawFd> {
        Some(self.as_raw_fd())
    }
}

#[derive(Clone, Debug)]
pub struct EndpointConfig {
    pub ifname: String,
    /// Our IPv4 address on `ifname` (the source of what we send).
    pub ip: Ipv4Addr,
    /// UDP port: 0 picks a free one (clients).
    pub port: u16,
    pub mode: Mode,
    /// Receive queues to serve, one AF_XDP socket each; empty = every RX
    /// queue of the interface. A NIC spreads flows over its queues (RSS),
    /// and an owx frame arriving on a queue without a socket goes to the
    /// kernel instead (ICMP port unreachable).
    pub queues: Vec<u32>,
    pub xsk: XskConfig,
    /// owx settings. `mtu_payload` is a cap, lowered to what the interface
    /// MTU and a UMEM frame hold (`new` sets no cap: the interface decides,
    /// so a jumbo link gets jumbo frames).
    pub conn: Config,
    pub connect_retry: Duration,
    /// Ports without a wakeup fd (DPDK) are polled: the I/O thread spins for
    /// `idle_spin` after the last activity, then sleeps `idle_sleep` at a
    /// time (the first frame after idling waits up to that long).
    pub idle_spin: Duration,
    pub idle_sleep: Duration,
    pub keepalive: Duration,
    pub dead_after: Duration,
    pub idle_timeout: Duration,
}

impl EndpointConfig {
    pub fn new(ifname: &str, ip: Ipv4Addr, port: u16) -> Self {
        Self {
            ifname: ifname.into(),
            ip,
            port,
            mode: Mode::Auto,
            queues: Vec::new(),
            xsk: XskConfig::default(),
            conn: Config { mtu_payload: u16::MAX as usize, ..Config::default() },
            connect_retry: Duration::from_millis(50),
            idle_spin: Duration::from_micros(50),
            idle_sleep: Duration::from_micros(200),
            keepalive: Duration::from_secs(5),
            dead_after: Duration::from_secs(2),
            idle_timeout: Duration::from_secs(30),
        }
    }
}

/// What the I/O thread tells a connection's owner.
#[derive(Debug)]
pub enum Event {
    Msg(Vec<u8>),
    Closed(io::Error),
}

/// A connection the server accepted.
pub struct Incoming {
    pub peer: SocketAddrV4,
    pub req: ConnectReq,
    pub version: u16,
    pub tx: Sender,
    pub rx: Receiver,
}

/// Decides a CONNECT: the version to speak, or the status to reject with.
pub type Authorizer = Box<dyn Fn(&ConnectReq) -> Result<u16, Status> + Send>;

enum Cmd {
    Send(Key, Vec<u8>),
    /// Finish what's queued, then close.
    Close(Key),
    /// `dst_mac` None: resolve the peer with ARP first (`arp` ports).
    Open { key: Key, dst_mac: Option<[u8; 6]>, req: ConnectReq, timeout: Duration, events: tmpsc::UnboundedSender<Event>, reply: oneshot::Sender<io::Result<u16>> },
}

struct EventFd(OwnedFd);

impl EventFd {
    fn new() -> io::Result<Self> {
        let fd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(unsafe { OwnedFd::from_raw_fd(fd) }))
    }
    fn wake(&self) {
        let one = 1u64;
        unsafe { libc::write(self.0.as_raw_fd(), &one as *const u64 as *const libc::c_void, 8) };
    }
    fn drain(&self) {
        let mut v = 0u64;
        unsafe { libc::read(self.0.as_raw_fd(), &mut v as *mut u64 as *mut libc::c_void, 8) };
    }
}

struct Shared {
    cmds: mpsc::Sender<Cmd>,
    wake: EventFd,
}

impl Shared {
    fn cmd(&self, c: Cmd) -> io::Result<()> {
        self.cmds.send(c).map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "owx endpoint stopped"))?;
        self.wake.wake();
        Ok(())
    }
}

/// Queues messages on one connection.
#[derive(Clone)]
pub struct Sender {
    key: Key,
    shared: Arc<Shared>,
}

impl Sender {
    pub fn send(&self, msg: Vec<u8>) -> io::Result<()> {
        self.shared.cmd(Cmd::Send(self.key, msg))
    }
    /// Close after everything queued has been acknowledged.
    pub fn close(&self) {
        let _ = self.shared.cmd(Cmd::Close(self.key));
    }
    pub fn peer(&self) -> SocketAddrV4 {
        self.key.0
    }
}

pub struct Receiver(tmpsc::UnboundedReceiver<Event>);

impl Receiver {
    /// The next message; None after the connection ended (the reason was
    /// the last `Event::Closed`).
    pub async fn recv(&mut self) -> Event {
        self.0.recv().await.unwrap_or_else(|| Event::Closed(io::Error::new(io::ErrorKind::BrokenPipe, "owx endpoint stopped")))
    }
}

pub struct Endpoint {
    shared: Arc<Shared>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
    pub local: SocketAddrV4,
    pub mac: [u8; 6],
    pub native: bool,
    /// Receive queues served (one AF_XDP socket each).
    pub queues: usize,
    /// Reserves the UDP port against kernel users while we own it (XSK).
    _port: Option<UdpSocket>,
}

impl Endpoint {
    /// Attach the XDP program to `cfg.ifname`, open the AF_XDP socket and
    /// start the I/O thread. `server`: accept CONNECTs (authorized by the
    /// given function) and hand them to the channel; None for a client.
    pub fn start(mut cfg: EndpointConfig, server: Option<(Authorizer, tmpsc::UnboundedSender<Incoming>)>) -> io::Result<Endpoint> {
        let port_sock = UdpSocket::bind(SocketAddrV4::new(cfg.ip, cfg.port))?;
        let port = match port_sock.local_addr()? {
            std::net::SocketAddr::V4(a) => a.port(),
            _ => unreachable!(),
        };
        let local = SocketAddrV4::new(cfg.ip, port);
        let mac = if_mac(&cfg.ifname)?;
        let mtu = if_mtu(&cfg.ifname)?;
        let fit = (mtu.saturating_sub(20 + 8)).min(cfg.xsk.frame_size as usize - HEADERS).saturating_sub(HEADER_LEN);
        if fit < 64 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("{}: MTU {mtu} too small for owx", cfg.ifname)));
        }
        cfg.conn.mtu_payload = cfg.conn.mtu_payload.min(fit);
        let queues = if cfg.queues.is_empty() { (0..rx_queues(&cfg.ifname)).collect() } else { cfg.queues.clone() };
        if let Some(q) = queues.iter().find(|&&q| q >= 64) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("{}: queue {q}: owx serves queues 0..63", cfg.ifname)));
        }
        let mut prog = Program::attach(&cfg.ifname, port, cfg.mode)?;
        let xcfg = per_queue(&cfg.xsk, queues.len());
        let mut xsks = Vec::with_capacity(queues.len());
        for &q in &queues {
            let x = Xsk::open(&cfg.ifname, q, &xcfg)?;
            prog.add_socket(q, &x)?;
            xsks.push(x);
        }
        let native = prog.native;
        let ports = xsks.into_iter().map(|x| Box::new(x) as Box<dyn Port>).collect();
        Self::launch(cfg, local, mac, ports, Box::new(prog), native, Some(port_sock), false, server)
    }

    /// Start the I/O thread on `ports` (`keep` lives as long as it does).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn launch(
        cfg: EndpointConfig,
        local: SocketAddrV4,
        mac: [u8; 6],
        ports: Vec<Box<dyn Port>>,
        keep: Box<dyn Send>,
        native: bool,
        port_sock: Option<UdpSocket>,
        arp: bool,
        server: Option<(Authorizer, tmpsc::UnboundedSender<Incoming>)>,
    ) -> io::Result<Endpoint> {
        let nq = ports.len();
        let port = local.port();
        let (cmds, cmd_rx) = mpsc::channel();
        let shared = Arc::new(Shared { cmds, wake: EventFd::new()? });
        let stop = Arc::new(AtomicBool::new(false));
        let io = Io {
            cfg,
            local,
            mac,
            ports,
            _keep: keep,
            idle_since: None,
            arp,
            neigh: HashMap::new(),
            raw_q: Vec::new(),
            shared: shared.clone(),
            cmd_rx,
            stop: stop.clone(),
            server,
            conns: HashMap::new(),
            opening: HashMap::new(),
            control_q: Vec::new(),
            start: Instant::now(),
            ip_id: 0,
            rng: seed(),
        };
        let thread = std::thread::Builder::new().name(format!("owx-{port}")).spawn(move || io.run())?;
        Ok(Endpoint { shared, stop, thread: Some(thread), local, mac, native, queues: nq, _port: port_sock })
    }

    /// Open a connection to `peer` (next hop `dst_mac`) with this CONNECT;
    /// returns the version the server chose.
    pub async fn connect(&self, peer: SocketAddrV4, dst_mac: [u8; 6], req: ConnectReq, timeout: Duration) -> io::Result<(Sender, Receiver, u16)> {
        self.open(peer, Some(dst_mac), req, timeout).await
    }

    /// `connect` on an endpoint that resolves its peers itself (DPDK: the
    /// peer must be on the port's subnet).
    pub async fn connect_resolving(&self, peer: SocketAddrV4, req: ConnectReq, timeout: Duration) -> io::Result<(Sender, Receiver, u16)> {
        self.open(peer, None, req, timeout).await
    }

    async fn open(&self, peer: SocketAddrV4, dst_mac: Option<[u8; 6]>, req: ConnectReq, timeout: Duration) -> io::Result<(Sender, Receiver, u16)> {
        let id = loop {
            let v = rand_u32();
            if v != 0 {
                break v;
            }
        };
        let key = (peer, id);
        let (etx, erx) = tmpsc::unbounded_channel();
        let (reply, answer) = oneshot::channel();
        self.shared.cmd(Cmd::Open { key, dst_mac, req, timeout, events: etx, reply })?;
        let version = answer.await.map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "owx endpoint stopped"))??;
        Ok((Sender { key, shared: self.shared.clone() }, Receiver(erx), version))
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.shared.wake.wake();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

struct Slot {
    conn: Conn,
    path: Path,
    /// The socket (queue) this connection sends on: where its CONNECT came
    /// in (server), or picked from its id (client).
    q: usize,
    events: tmpsc::UnboundedSender<Event>,
    last_rx: u64,
    last_ka: u64,
    closing: bool,
    /// Server: the ACCEPT payload, repeated for a repeated CONNECT.
    accept: Option<[u8; 6]>,
}

struct Opening {
    dst_mac: Option<[u8; 6]>,
    q: usize,
    payload: Vec<u8>,
    isn: u32,
    next_try: u64,
    deadline: u64,
    events: tmpsc::UnboundedSender<Event>,
    reply: oneshot::Sender<io::Result<u16>>,
}

struct Io {
    cfg: EndpointConfig,
    local: SocketAddrV4,
    mac: [u8; 6],
    /// One per receive queue; a connection sends on one of them (`Slot::q`).
    ports: Vec<Box<dyn Port>>,
    /// The XDP program, or the DPDK port: released when the thread ends.
    _keep: Box<dyn Send>,
    /// Polled ports: when the thread last had nothing to do.
    idle_since: Option<u64>,
    /// The ports own `local`'s address (DPDK): answer ARP for it and
    /// resolve peers here. False: the kernel does both (AF_XDP).
    arp: bool,
    /// IPv4 → MAC, learned from ARP (`arp` only).
    neigh: HashMap<Ipv4Addr, [u8; 6]>,
    /// Whole frames to send (ARP): (port, frame).
    raw_q: Vec<(usize, Vec<u8>)>,
    shared: Arc<Shared>,
    cmd_rx: mpsc::Receiver<Cmd>,
    stop: Arc<AtomicBool>,
    server: Option<(Authorizer, tmpsc::UnboundedSender<Incoming>)>,
    conns: HashMap<Key, Slot>,
    opening: HashMap<Key, Opening>,
    /// Control frames waiting for TX room: (socket, path, kind, conn, payload).
    control_q: Vec<(usize, Path, Kind, u32, Vec<u8>)>,
    start: Instant,
    ip_id: u16,
    rng: u64,
}

fn us(d: Duration) -> u64 {
    d.as_micros() as u64
}

impl Io {
    fn now(&self) -> u64 {
        self.start.elapsed().as_micros() as u64
    }

    fn run(mut self) {
        let mut buf = Vec::new();
        loop {
            if self.stop.load(Ordering::SeqCst) {
                self.shutdown();
                return;
            }
            let mut busy = self.commands();
            busy |= self.receive(&mut buf);
            let now = self.now();
            self.timers(now);
            busy |= self.transmit(now);
            for x in &mut self.ports {
                x.flush();
            }
            if busy {
                self.idle_since = None;
            } else {
                self.sleep();
            }
        }
    }

    /// Block until frames, a command or the next deadline.
    fn sleep(&mut self) {
        let now = self.now();
        let mut next = now + 100_000;
        for s in self.conns.values() {
            if let Some(t) = s.conn.next_timeout() {
                next = next.min(t);
            }
            next = next.min(s.last_rx + us(self.cfg.keepalive)).min(s.last_ka + us(self.cfg.keepalive));
        }
        for o in self.opening.values() {
            next = next.min(o.next_try).min(o.deadline);
        }
        if next <= now {
            return;
        }
        let mut wait = next - now;
        if self.ports.iter().any(|p| p.wait_fd().is_none()) {
            // Polled: spin a while after the last activity, then nap.
            let since = *self.idle_since.get_or_insert(now);
            if now - since < us(self.cfg.idle_spin) {
                return;
            }
            wait = wait.min(us(self.cfg.idle_sleep));
        }
        let ts = libc::timespec { tv_sec: (wait / 1_000_000) as libc::time_t, tv_nsec: ((wait % 1_000_000) * 1000) as libc::c_long };
        let mut fds: Vec<libc::pollfd> = std::iter::once(self.shared.wake.0.as_raw_fd())
            .chain(self.ports.iter().filter_map(|x| x.wait_fd()))
            .map(|fd| libc::pollfd { fd, events: libc::POLLIN, revents: 0 })
            .collect();
        unsafe { libc::ppoll(fds.as_mut_ptr(), fds.len() as libc::nfds_t, &ts, std::ptr::null()) };
        if fds[0].revents != 0 {
            self.shared.wake.drain();
        }
    }

    fn commands(&mut self) -> bool {
        let mut any = false;
        while let Ok(c) = self.cmd_rx.try_recv() {
            any = true;
            match c {
                Cmd::Send(key, msg) => {
                    if let Some(s) = self.conns.get_mut(&key) {
                        if !msg.is_empty() && !s.closing {
                            s.conn.send(msg);
                        }
                    }
                }
                Cmd::Close(key) => {
                    if let Some(s) = self.conns.get_mut(&key) {
                        s.closing = true;
                    }
                }
                Cmd::Open { key, dst_mac, req, timeout, events, reply } => {
                    let isn = self.next_rand();
                    let mut payload = req.encode().to_vec();
                    payload.extend_from_slice(&isn.to_le_bytes());
                    let now = self.now();
                    let q = key.1 as usize % self.ports.len();
                    self.opening.insert(key, Opening { dst_mac, q, payload, isn, next_try: now, deadline: now + us(timeout), events, reply });
                }
            }
        }
        any
    }

    fn next_rand(&mut self) -> u32 {
        self.rng ^= self.rng << 13;
        self.rng ^= self.rng >> 7;
        self.rng ^= self.rng << 17;
        (self.rng >> 16) as u32
    }

    fn receive(&mut self, buf: &mut Vec<(usize, Path, Header, Vec<u8>)>) -> bool {
        // DATA and ACK of open connections go straight from the UMEM frame
        // into `Conn` (which copies a DATA payload once, into its message).
        // Anything else needs all of `self`: copied out and handled after
        // the frames went back to the kernel, in arrival order.
        buf.clear();
        let (local, mac) = (self.local, self.mac);
        let now = self.now();
        let conns = &mut self.conns;
        let mut touched = Vec::new();
        let mut arps: Vec<(usize, Vec<u8>)> = Vec::new();
        let want_arp = self.arp;
        let mut n = 0;
        for (qi, port) in self.ports.iter_mut().enumerate() {
            n += port.recv(&mut |f| {
                if want_arp && f.len() >= frame::ETH_LEN + ARP_LEN && f[12..14] == [0x08, 0x06] {
                    arps.push((qi, f[..frame::ETH_LEN + ARP_LEN].to_vec()));
                    return;
                }
                let Some((src_mac, src, dst, payload)) = frame::parse(f) else { return };
                if dst != local {
                    return;
                }
                let Ok((h, p)) = Header::decode(payload) else { return };
                if matches!(h.kind, Kind::Data | Kind::Ack) && buf.is_empty() {
                    if let Some(s) = conns.get_mut(&(src, h.conn)) {
                        s.conn.on_frame(&h, p, now);
                        s.last_rx = now;
                        if h.kind == Kind::Data && touched.last() != Some(&(src, h.conn)) {
                            touched.push((src, h.conn));
                        }
                    }
                    return;
                }
                buf.push((qi, Path { src_mac: mac, dst_mac: src_mac, src: local, dst: src }, h, p.to_vec()));
            });
        }
        if n == 0 {
            return false;
        }
        for (qi, f) in arps {
            self.on_arp(qi, &f);
        }
        for (qi, path, h, p) in buf.drain(..) {
            let key = (path.dst, h.conn);
            match h.kind {
                Kind::Data | Kind::Ack => {
                    if let Some(s) = self.conns.get_mut(&key) {
                        s.conn.on_frame(&h, &p, now);
                        s.last_rx = now;
                        if h.kind == Kind::Data {
                            touched.push(key);
                        }
                    }
                }
                Kind::Connect => self.on_connect(qi, key, path, &p, now),
                Kind::Accept => {
                    if let Some(o) = self.opening.remove(&key) {
                        if p.len() < 6 {
                            let _ = o.reply.send(Err(io::Error::new(io::ErrorKind::InvalidData, "short owx ACCEPT")));
                            continue;
                        }
                        let version = u16::from_le_bytes([p[0], p[1]]);
                        let peer_isn = u32::from_le_bytes(p[2..6].try_into().unwrap());
                        let conn = Conn::new(self.cfg.conn.clone(), h.conn, o.isn, peer_isn);
                        let path = Path { dst_mac: o.dst_mac.unwrap_or(path.dst_mac), ..path };
                        self.conns.insert(key, Slot { conn, path, q: o.q, events: o.events, last_rx: now, last_ka: now, closing: false, accept: None });
                        let _ = o.reply.send(Ok(version));
                    }
                }
                Kind::Reject => {
                    if let Some(o) = self.opening.remove(&key) {
                        let status = p.first().map_or(Status::Io, |b| Status::from_u8(*b));
                        let kind = if status == Status::Denied { io::ErrorKind::PermissionDenied } else { io::ErrorKind::Unsupported };
                        let _ = o.reply.send(Err(io::Error::new(kind, format!("owx connect rejected: {status:?}"))));
                    }
                }
                Kind::Close => {
                    if let Some(s) = self.conns.remove(&key) {
                        let _ = s.events.send(Event::Closed(io::Error::new(io::ErrorKind::ConnectionReset, "owx peer closed")));
                    }
                }
            }
        }
        for key in touched {
            let Some(s) = self.conns.get_mut(&key) else { continue };
            let mut gone = false;
            while let Some(m) = s.conn.recv() {
                gone |= s.events.send(Event::Msg(m)).is_err();
            }
            if gone {
                // The owner dropped its Receiver: nobody wants this connection.
                s.closing = true;
            }
        }
        true
    }

    /// An ARP frame on an `arp` port: learn the sender if it's talking to
    /// us, answer a request for our address.
    fn on_arp(&mut self, q: usize, f: &[u8]) {
        let a = &f[frame::ETH_LEN..];
        if a[0..6] != [0, 1, 8, 0, 6, 4] {
            return; // not Ethernet/IPv4
        }
        let op = u16::from_be_bytes([a[6], a[7]]);
        let sha: [u8; 6] = a[8..14].try_into().unwrap();
        let spa = Ipv4Addr::new(a[14], a[15], a[16], a[17]);
        let tpa = Ipv4Addr::new(a[24], a[25], a[26], a[27]);
        let me = *self.local.ip();
        if tpa != me || spa.is_unspecified() {
            return;
        }
        self.neigh.insert(spa, sha);
        if op == 1 {
            let frame = arp_frame(2, self.mac, me, sha, spa);
            self.raw_q.push((q, frame));
        }
    }

    fn on_connect(&mut self, q: usize, key: Key, path: Path, p: &[u8], now: u64) {
        if let Some(s) = self.conns.get(&key) {
            if let Some(a) = s.accept {
                let q = s.q;
                self.control(q, path, Kind::Accept, key.1, a.to_vec()); // our ACCEPT got lost
            }
            return;
        }
        let Some((auth, _)) = &self.server else { return };
        let (Some(req), true) = (ConnectReq::decode(p), p.len() >= CONNECT_LEN + 4) else { return };
        let peer_isn = u32::from_le_bytes(p[CONNECT_LEN..CONNECT_LEN + 4].try_into().unwrap());
        let verdict = auth(&req);
        match verdict {
            Ok(version) => {
                let isn = self.next_rand();
                let Some((_, incoming)) = &self.server else { return };
                let mut a = [0u8; 6];
                a[0..2].copy_from_slice(&version.to_le_bytes());
                a[2..6].copy_from_slice(&isn.to_le_bytes());
                let (etx, erx) = tmpsc::unbounded_channel();
                let tx = Sender { key, shared: self.shared.clone() };
                if incoming.send(Incoming { peer: key.0, req, version, tx, rx: Receiver(erx) }).is_err() {
                    return; // server going away
                }
                let conn = Conn::new(self.cfg.conn.clone(), key.1, isn, peer_isn);
                self.conns.insert(key, Slot { conn, path, q, events: etx, last_rx: now, last_ka: now, closing: false, accept: Some(a) });
                self.control(q, path, Kind::Accept, key.1, a.to_vec());
            }
            Err(status) => {
                let mut r = vec![status as u8];
                r.extend_from_slice(&crate::PROTO_MAX.to_le_bytes());
                self.control(q, path, Kind::Reject, key.1, r);
            }
        }
    }

    /// Queue a control frame (sent before data at the next transmit).
    fn control(&mut self, q: usize, path: Path, kind: Kind, conn: u32, payload: Vec<u8>) {
        self.control_q.push((q, path, kind, conn, payload));
    }

    fn timers(&mut self, now: u64) {
        let (keepalive, dead, idle) = (us(self.cfg.keepalive), us(self.cfg.dead_after), us(self.cfg.idle_timeout));
        let mut ended = Vec::new();
        for (key, s) in self.conns.iter_mut() {
            if s.conn.next_timeout().is_some_and(|t| t <= now) {
                s.conn.on_timeout(now);
            }
            let quiet = now.saturating_sub(s.last_rx);
            if (s.conn.in_flight() > 0 && quiet > dead) || quiet > idle {
                ended.push((*key, false));
            } else if s.closing && s.conn.idle() {
                ended.push((*key, true));
            } else if quiet > keepalive && now.saturating_sub(s.last_ka) > keepalive {
                s.conn.ack_soon();
                s.last_ka = now;
            }
        }
        for (key, graceful) in ended {
            let s = self.conns.remove(&key).unwrap();
            if graceful {
                self.control(s.q, s.path, Kind::Close, key.1, vec![]);
                let _ = s.events.send(Event::Closed(io::Error::new(io::ErrorKind::ConnectionAborted, "owx connection closed")));
            } else {
                let _ = s.events.send(Event::Closed(io::Error::new(io::ErrorKind::TimedOut, "owx peer silent")));
            }
        }
        let mut retry = Vec::new();
        let mut expired = Vec::new();
        let mut who_has = Vec::new();
        for (key, o) in self.opening.iter_mut() {
            if now >= o.deadline {
                expired.push(*key);
            } else if now >= o.next_try {
                o.next_try = now + us(self.cfg.connect_retry);
                if o.dst_mac.is_none() {
                    o.dst_mac = self.neigh.get(key.0.ip()).copied();
                }
                match o.dst_mac {
                    Some(dst_mac) => retry.push((o.q, Path { src_mac: self.mac, dst_mac, src: self.local, dst: key.0 }, key.1, o.payload.clone())),
                    None => who_has.push((o.q, *key.0.ip())),
                }
            }
        }
        for (q, ip) in who_has {
            let frame = arp_frame(1, self.mac, *self.local.ip(), [0xff; 6], ip);
            self.raw_q.push((q, frame));
        }
        for key in expired {
            let o = self.opening.remove(&key).unwrap();
            let _ = o.reply.send(Err(io::Error::new(io::ErrorKind::TimedOut, "owx connect timeout")));
        }
        for (q, path, conn, payload) in retry {
            self.control(q, path, Kind::Connect, conn, payload);
        }
    }

    fn transmit(&mut self, now: u64) -> bool {
        let mut sent = false;
        // Whole frames (ARP) first, then control frames.
        while let Some((q, f)) = self.raw_q.first() {
            let (q, f) = (*q, f.clone());
            let ok = self.ports[q].send_with(&mut |buf| {
                buf[..f.len()].copy_from_slice(&f);
                f.len()
            });
            if !ok {
                return true;
            }
            self.raw_q.remove(0);
            sent = true;
        }
        while let Some((q, path, kind, conn, payload)) = self.control_q.first().cloned() {
            let h = Header { flags: 0, kind, conn, seq: 0, ack: 0, sack: 0, len: payload.len() as u16, win: 0 };
            self.ip_id = self.ip_id.wrapping_add(1);
            let id = self.ip_id;
            let ok = self.ports[q].send_with(&mut |f| {
                h.encode(&mut f[HEADERS..]);
                f[HEADERS + HEADER_LEN..HEADERS + HEADER_LEN + payload.len()].copy_from_slice(&payload);
                frame::write_headers(f, &path, HEADER_LEN + payload.len(), id)
            });
            if !ok {
                return true;
            }
            self.control_q.remove(0);
            sent = true;
        }
        // Then each connection in turn, a burst at a time, while its
        // socket's TX has room.
        const BURST: usize = 32;
        let mut full = vec![false; self.ports.len()];
        let mut progress = true;
        while progress {
            progress = false;
            for s in self.conns.values_mut() {
                if full[s.q] {
                    continue;
                }
                for _ in 0..BURST {
                    let mut wrote = false;
                    let path = s.path;
                    let id = self.ip_id.wrapping_add(1);
                    let ok = self.ports[s.q].send_with(&mut |f| match s.conn.poll_transmit(now, &mut f[HEADERS..]) {
                        Some(n) => {
                            wrote = true;
                            frame::write_headers(f, &path, n, id)
                        }
                        None => 0,
                    });
                    if !ok {
                        full[s.q] = true; // TX full: come back after completions
                        sent = true;
                        break;
                    }
                    if !wrote {
                        break;
                    }
                    self.ip_id = id;
                    sent = true;
                    progress = true;
                }
            }
        }
        sent
    }

    fn shutdown(&mut self) {
        for (key, s) in std::mem::take(&mut self.conns) {
            self.control(s.q, s.path, Kind::Close, key.1, vec![]);
            let _ = s.events.send(Event::Closed(io::Error::new(io::ErrorKind::BrokenPipe, "owx endpoint stopped")));
        }
        for (_, o) in std::mem::take(&mut self.opening) {
            let _ = o.reply.send(Err(io::Error::new(io::ErrorKind::BrokenPipe, "owx endpoint stopped")));
        }
        let now = self.now();
        self.transmit(now);
        for x in &mut self.ports {
            x.flush();
        }
    }
}

/// Receive queues of `ifname` (ethtool channels: combined + rx-only; 1 when
/// the driver doesn't say). An ioctl rather than sysfs: it answers for the
/// calling thread's network namespace.
pub fn rx_queues(ifname: &str) -> u32 {
    #[repr(C)]
    #[derive(Default)]
    struct Channels {
        cmd: u32,
        max_rx: u32,
        max_tx: u32,
        max_other: u32,
        max_combined: u32,
        rx: u32,
        tx: u32,
        other: u32,
        combined: u32,
    }
    const ETHTOOL_GCHANNELS: u32 = 0x3c;
    let mut ch = Channels { cmd: ETHTOOL_GCHANNELS, ..Default::default() };
    let mut ifr = ifreq(ifname);
    ifr.ifr_ifru.ifru_data = &mut ch as *mut Channels as *mut libc::c_char;
    match ioctl_sock(libc::SIOCETHTOOL, &mut ifr, "ETHTOOL_GCHANNELS") {
        Ok(()) => (ch.combined + ch.rx).max(1),
        Err(_) => 1,
    }
}

/// One queue's share of the socket memory: the frames split over the
/// queues (a power of two, at least 1024 each), rings to match.
fn per_queue(x: &XskConfig, queues: usize) -> XskConfig {
    let frames = (x.frames / queues.max(1) as u32).max(1024).min(x.frames);
    let frames = 1u32 << (31 - frames.leading_zeros());
    XskConfig { frames, ring: x.ring.min(frames / 2), ..x.clone() }
}

/// ARP body length (Ethernet/IPv4).
const ARP_LEN: usize = 28;

/// An ARP request (op 1, `tha` broadcast) or reply (op 2), padded to the
/// 60-byte Ethernet minimum.
fn arp_frame(op: u16, sha: [u8; 6], spa: Ipv4Addr, tha: [u8; 6], tpa: Ipv4Addr) -> Vec<u8> {
    let mut f = vec![0u8; 60];
    f[0..6].copy_from_slice(&tha);
    f[6..12].copy_from_slice(&sha);
    f[12..14].copy_from_slice(&[0x08, 0x06]);
    let a = &mut f[frame::ETH_LEN..];
    a[0..6].copy_from_slice(&[0, 1, 8, 0, 6, 4]);
    a[6..8].copy_from_slice(&op.to_be_bytes());
    a[8..14].copy_from_slice(&sha);
    a[14..18].copy_from_slice(&spa.octets());
    a[18..24].copy_from_slice(if op == 1 { &[0; 6] } else { &tha });
    a[24..28].copy_from_slice(&tpa.octets());
    f
}

fn seed() -> u64 {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos() as u64;
    (t ^ (std::process::id() as u64).rotate_left(32)) | 1
}

pub(crate) fn rand_u32() -> u32 {
    let mut b = [0u8; 4];
    if unsafe { libc::getrandom(b.as_mut_ptr() as *mut libc::c_void, 4, 0) } == 4 {
        u32::from_ne_bytes(b)
    } else {
        (seed() >> 13) as u32
    }
}

fn ifreq(ifname: &str) -> libc::ifreq {
    let mut ifr: libc::ifreq = unsafe { std::mem::zeroed() };
    for (d, c) in ifr.ifr_name.iter_mut().zip(ifname.bytes().take(libc::IFNAMSIZ - 1)) {
        *d = c as libc::c_char;
    }
    ifr
}

fn ioctl_sock(req: libc::c_ulong, ifr: &mut libc::ifreq, what: &str) -> io::Result<()> {
    let s = UdpSocket::bind("0.0.0.0:0")?;
    if unsafe { libc::ioctl(s.as_raw_fd(), req as _, ifr as *mut libc::ifreq) } != 0 {
        let e = io::Error::last_os_error();
        return Err(io::Error::new(e.kind(), format!("{what}: {e}")));
    }
    Ok(())
}

/// The interface's MAC address.
pub fn if_mac(ifname: &str) -> io::Result<[u8; 6]> {
    let mut ifr = ifreq(ifname);
    ioctl_sock(libc::SIOCGIFHWADDR, &mut ifr, ifname)?;
    let d = unsafe { ifr.ifr_ifru.ifru_hwaddr.sa_data };
    Ok([d[0] as u8, d[1] as u8, d[2] as u8, d[3] as u8, d[4] as u8, d[5] as u8])
}

pub fn if_mtu(ifname: &str) -> io::Result<usize> {
    let mut ifr = ifreq(ifname);
    ioctl_sock(libc::SIOCGIFMTU, &mut ifr, ifname)?;
    Ok(unsafe { ifr.ifr_ifru.ifru_mtu } as usize)
}

/// The interface's (first) IPv4 address.
pub fn if_ipv4(ifname: &str) -> io::Result<Ipv4Addr> {
    let mut ifr = ifreq(ifname);
    ioctl_sock(libc::SIOCGIFADDR, &mut ifr, ifname)?;
    let sa = unsafe { ifr.ifr_ifru.ifru_addr };
    let sin: libc::sockaddr_in = unsafe { std::mem::transmute_copy(&sa) };
    Ok(Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr)))
}

/// Whether `ifname` carries a default route in the calling thread's
/// namespace (`/proc/thread-self/net/route`): the host's own uplink, which
/// owx must not take over unless explicitly forced.
pub fn carries_default_route(ifname: &str) -> io::Result<bool> {
    let t = std::fs::read_to_string("/proc/thread-self/net/route")?;
    Ok(default_route_ifaces(&t).iter().any(|i| i == ifname))
}

/// Interfaces with a 0.0.0.0/0 route in `/proc/net/route` text.
pub fn default_route_ifaces(table: &str) -> Vec<String> {
    table
        .lines()
        .skip(1)
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            (f.len() >= 8 && f[1] == "00000000" && f[7] == "00000000").then(|| f[0].to_string())
        })
        .collect()
}

/// Refuse loopback and a default-route interface unless `force`.
pub fn check_interface(ifname: &str, force: bool) -> io::Result<()> {
    if force {
        return Ok(());
    }
    if ifname == "lo" || carries_default_route(ifname)? {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{ifname} is loopback or carries the default route: not attaching XDP to it (force to override)"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod unit {
    #[test]
    fn default_route_interfaces() {
        let t = "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\n\
ens3f0np0\t00000000\t0100A8C0\t0003\t0\t0\t100\t00000000\n\
owxa0\t0000EA0A\t00000000\t0001\t0\t0\t0\tFCFFFFFF\n";
        assert_eq!(super::default_route_ifaces(t), vec!["ens3f0np0".to_string()]);
    }
}
