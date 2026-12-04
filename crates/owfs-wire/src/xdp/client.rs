//! Client side of owx: one endpoint per interface for the whole process
//! (opened on first use, XDP program on that interface, ephemeral UDP
//! port), and `ClientConn`: requests matched to replies by id, like a TCP
//! `Conn`.
//!
//! The route to a server and the next hop's MAC come from the kernel
//! (`/proc/thread-self/net/{route,arp}`: the calling thread's network
//! namespace). The owfs client makes a TCP connection to the server first,
//! which resolves the neighbour; if it isn't resolved yet one kernel UDP
//! datagram to the discard port makes the kernel ARP for it.

use super::endpoint::{check_interface, if_ipv4, Endpoint, EndpointConfig, Event, Sender};
use crate::rdma::proto::{token_digest, ConnectReq};
use crate::{encode_req, u32_at, u64_at, Op, Status, PROTO_MAX, PROTO_MIN, RESP_HDR};
use owfs_core::ChunkId;
use std::collections::HashMap;
use std::io;
use std::net::{Ipv4Addr, SocketAddrV4, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;
use tokio::sync::oneshot;

/// (interface, gateway) for `dst` from `/proc/net/route` text: longest
/// prefix wins, then lowest metric. Gateway None = on-link.
pub fn route_from(table: &str, dst: Ipv4Addr) -> Option<(String, Option<Ipv4Addr>)> {
    // The kernel prints each address as a native-endian u32 of its network-order bytes.
    let hex = |s: &str| u32::from_str_radix(s, 16).ok().map(|v| u32::from_be_bytes(v.to_ne_bytes()));
    let d = u32::from(dst);
    let mut best: Option<(u32, u32, String, Option<Ipv4Addr>)> = None; // (prefix len, metric, ...)
    for line in table.lines().skip(1) {
        let f: Vec<&str> = line.split_whitespace().collect();
        if f.len() < 8 {
            continue;
        }
        let (Some(net), Some(gw), Some(mask)) = (hex(f[1]), hex(f[2]), hex(f[7])) else { continue };
        let flags = u32::from_str_radix(f[3], 16).unwrap_or(0);
        let metric: u32 = f[6].parse().unwrap_or(0);
        if flags & 1 == 0 || d & mask != net & mask {
            continue; // not up, or not this route
        }
        let plen = mask.count_ones();
        if best.as_ref().is_none_or(|b| plen > b.0 || (plen == b.0 && metric < b.1)) {
            let gw = (flags & 2 != 0 && gw != 0).then(|| Ipv4Addr::from(gw));
            best = Some((plen, metric, f[0].to_string(), gw));
        }
    }
    best.map(|b| (b.2, b.3))
}

/// `ip`'s MAC on `ifname` from `/proc/net/arp` text (complete entries only).
pub fn neighbour_from(table: &str, ip: Ipv4Addr, ifname: &str) -> Option<[u8; 6]> {
    for line in table.lines().skip(1) {
        let f: Vec<&str> = line.split_whitespace().collect();
        if f.len() < 6 || f[0].parse::<Ipv4Addr>().ok() != Some(ip) || f[5] != ifname {
            continue;
        }
        if u32::from_str_radix(f[2].trim_start_matches("0x"), 16).unwrap_or(0) & 2 == 0 {
            continue; // incomplete
        }
        let b: Vec<u8> = f[3].split(':').filter_map(|h| u8::from_str_radix(h, 16).ok()).collect();
        if b.len() == 6 && b.iter().any(|&x| x != 0) {
            return b.try_into().ok();
        }
    }
    None
}

/// Interface and next-hop MAC towards `dst`.
pub async fn next_hop(dst: Ipv4Addr) -> io::Result<(String, [u8; 6])> {
    let route = std::fs::read_to_string("/proc/thread-self/net/route")?;
    let (ifname, gw) = route_from(&route, dst).ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("no route to {dst}")))?;
    let hop = gw.unwrap_or(dst);
    for attempt in 0..20 {
        let arp = std::fs::read_to_string("/proc/thread-self/net/arp")?;
        if let Some(mac) = neighbour_from(&arp, hop, &ifname) {
            return Ok((ifname, mac));
        }
        if attempt == 0 {
            if let Ok(s) = UdpSocket::bind("0.0.0.0:0") {
                let _ = s.send_to(&[0], SocketAddrV4::new(dst, 9)); // makes the kernel resolve the neighbour
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    Err(io::Error::new(io::ErrorKind::NotFound, format!("no neighbour entry for {hop} on {ifname}")))
}

/// The process's client endpoint on `ifname`, opened on first use and
/// kept while any connection uses it (the last one closing detaches XDP).
pub fn endpoint(ifname: &str) -> io::Result<Arc<Endpoint>> {
    static EPS: OnceLock<Mutex<HashMap<String, Weak<Endpoint>>>> = OnceLock::new();
    let mut m = EPS.get_or_init(Default::default).lock().unwrap();
    if let Some(e) = m.get(ifname).and_then(Weak::upgrade) {
        return Ok(e);
    }
    // Like the server's --xdp-force: OWFS_XDP=force allows the uplink.
    check_interface(ifname, std::env::var("OWFS_XDP").is_ok_and(|v| v == "force"))?;
    let cfg = EndpointConfig::new(ifname, if_ipv4(ifname)?, 0);
    let e = Arc::new(Endpoint::start(cfg, None)?);
    m.insert(ifname.to_string(), Arc::downgrade(&e));
    Ok(e)
}

/// A DPDK endpoint for this process's owx connections (instead of the
/// kernel's route and an AF_XDP endpoint per interface): peers must be on
/// its port's subnet. Set once, before connecting.
pub fn use_endpoint(ep: Arc<Endpoint>) {
    *own_endpoint().lock().unwrap() = Some(ep);
}

fn own_endpoint() -> &'static Mutex<Option<Arc<Endpoint>>> {
    static OWN: OnceLock<Mutex<Option<Arc<Endpoint>>>> = OnceLock::new();
    OWN.get_or_init(Default::default)
}

type Reply = io::Result<(Status, Vec<u8>)>;
type Pending = Arc<Mutex<Option<HashMap<u64, oneshot::Sender<Reply>>>>>;

/// One owx connection to a chunk server.
pub struct ClientConn {
    tx: Sender,
    /// Keeps the endpoint (and its XDP program) while this connection lives.
    _ep: Arc<Endpoint>,
    pending: Pending,
    next_id: AtomicU64,
    alive: Arc<AtomicBool>,
    pub version: u16,
}

fn broken(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, why.to_string())
}

impl ClientConn {
    /// Connect to the owx endpoint `peer` presenting `token` (the exact
    /// string of this client's TCP handshake, so a capability's digest
    /// matches what the server verified there).
    pub async fn connect(peer: SocketAddrV4, token: Option<&str>, timeout: Duration) -> io::Result<ClientConn> {
        let req = ConnectReq { min: PROTO_MIN, max: PROTO_MAX, digest: token_digest(token) };
        let own = own_endpoint().lock().unwrap().clone();
        let (ep, (tx, mut rx, version)) = match own {
            Some(ep) => {
                let c = ep.connect_resolving(peer, req, timeout).await?;
                (ep, c)
            }
            None => {
                let (ifname, mac) = next_hop(*peer.ip()).await?;
                let ep = endpoint(&ifname)?;
                let c = ep.connect(peer, mac, req, timeout).await?;
                (ep, c)
            }
        };
        let pending: Pending = Arc::new(Mutex::new(Some(HashMap::new())));
        let alive = Arc::new(AtomicBool::new(true));
        let (p, a) = (pending.clone(), alive.clone());
        tokio::spawn(async move {
            let why = loop {
                match rx.recv().await {
                    Event::Msg(mut m) => {
                        if m.len() < RESP_HDR || m.len() - RESP_HDR != u32_at(&m, 12) as usize {
                            break io::Error::new(io::ErrorKind::InvalidData, "malformed owx response");
                        }
                        let id = u64_at(&m, 0);
                        let status = Status::from_u8(m[8]);
                        let w = p.lock().unwrap().as_mut().and_then(|q| q.remove(&id));
                        if let Some(w) = w {
                            m.drain(..RESP_HDR); // in place: no second buffer for a 1 MiB body
                            let _ = w.send(Ok((status, m)));
                        }
                    }
                    Event::Closed(e) => break e,
                }
            };
            a.store(false, Ordering::SeqCst);
            let waiting = p.lock().unwrap().take();
            for (_, w) in waiting.into_iter().flatten() {
                let _ = w.send(Err(io::Error::new(why.kind(), why.to_string())));
            }
        });
        Ok(ClientConn { tx, _ep: ep, pending, next_id: AtomicU64::new(1), alive, version })
    }

    pub fn alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    /// One request; the reply's status and body.
    pub async fn request(&self, op: Op, chunk: &ChunkId, payload: &[u8]) -> Reply {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (w, r) = oneshot::channel();
        match self.pending.lock().unwrap().as_mut() {
            Some(q) => q.insert(id, w),
            None => return Err(broken("owx connection closed")),
        };
        let mut m = Vec::with_capacity(crate::REQ_HDR + payload.len());
        m.extend_from_slice(&encode_req(op, chunk, id, payload.len() as u32));
        m.extend_from_slice(payload);
        if let Err(e) = self.tx.send(m) {
            self.pending.lock().unwrap().as_mut().map(|q| q.remove(&id));
            return Err(e);
        }
        let guard = Forget { pending: &self.pending, id };
        let out = r.await.unwrap_or_else(|_| Err(broken("owx connection closed")));
        std::mem::forget(guard);
        out
    }
}

/// Drops a cancelled request's waiter.
struct Forget<'a> {
    pending: &'a Pending,
    id: u64,
}

impl Drop for Forget<'_> {
    fn drop(&mut self) {
        if let Some(q) = self.pending.lock().unwrap().as_mut() {
            q.remove(&self.id);
        }
    }
}

impl Drop for ClientConn {
    fn drop(&mut self) {
        self.tx.close();
    }
}

#[cfg(test)]
mod unit {
    use super::*;

    const ROUTE: &str = "Iface\tDestination\tGateway \tFlags\tRefCnt\tUse\tMetric\tMask\t\tMTU\tWindow\tIRTT\n\
eth0\t00000000\t0100A8C0\t0003\t0\t0\t100\t00000000\t0\t0\t0\n\
eth0\t0000A8C0\t00000000\t0001\t0\t0\t100\t00FFFFFF\t0\t0\t0\n\
owxa0\t0000EA0A\t00000000\t0001\t0\t0\t0\tFCFFFFFF\t0\t0\t0\n";

    #[test]
    fn routes_pick_the_longest_prefix() {
        assert_eq!(route_from(ROUTE, "10.234.0.2".parse().unwrap()), Some(("owxa0".into(), None)));
        assert_eq!(route_from(ROUTE, "192.168.0.7".parse().unwrap()), Some(("eth0".into(), None)));
        assert_eq!(route_from(ROUTE, "8.8.8.8".parse().unwrap()), Some(("eth0".into(), Some("192.168.0.1".parse().unwrap()))));
    }

    #[test]
    fn neighbours_only_complete_entries_on_the_interface() {
        let arp = "IP address       HW type     Flags       HW address            Mask     Device\n\
10.234.0.2       0x1         0x2         aa:bb:cc:dd:ee:01     *        owxa0\n\
10.234.0.3       0x1         0x0         00:00:00:00:00:00     *        owxa0\n";
        let ip = |s: &str| s.parse().unwrap();
        assert_eq!(neighbour_from(arp, ip("10.234.0.2"), "owxa0"), Some([0xaa, 0xbb, 0xcc, 0xdd, 0xee, 1]));
        assert_eq!(neighbour_from(arp, ip("10.234.0.2"), "eth0"), None);
        assert_eq!(neighbour_from(arp, ip("10.234.0.3"), "owxa0"), None);
    }
}
