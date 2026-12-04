//! owx over a DPDK port (feature `dpdk`, docs/design-afxdp.md "DPDK"): the
//! same endpoint (connections, handshake, timers) as AF_XDP, with each
//! queue pair of a DPDK ethdev as a `Port`. The port has its own IPv4
//! address, which the kernel doesn't know: the endpoint answers ARP for it
//! and resolves peers itself (one subnet).
//!
//! The EAL is initialized once per process (`eal_init`), on a throwaway
//! thread so its CPU pinning doesn't land on the caller. DPDK's poll-mode
//! queues have no wakeup fd: the I/O thread polls them (`idle_spin`,
//! `idle_sleep` in `EndpointConfig`).

use super::endpoint::{Authorizer, Endpoint, EndpointConfig, Incoming, Port};
use crate::owx::proto::HEADER_LEN;
use std::ffi::{c_char, c_int, c_void, CString};
use std::io;
use std::net::SocketAddrV4;
use std::os::fd::RawFd;
use std::sync::{Arc, OnceLock};
use tokio::sync::mpsc as tmpsc;

extern "C" {
    fn owxd_eal_init(argc: c_int, argv: *mut *mut c_char) -> c_int;
    fn owxd_port_by_name(name: *const c_char, port: *mut u16) -> c_int;
    fn owxd_port_start(port: u16, nq: u16, ring: u16, mbufs: u32, mtu: *mut u16, mac: *mut u8) -> c_int;
    fn owxd_port_stop(port: u16);
    fn owxd_rx(port: u16, q: u16, bufs: *mut *mut c_void, n: u16) -> u16;
    fn owxd_data(m: *mut c_void, len: *mut u32) -> *const u8;
    fn owxd_free(m: *mut c_void);
    fn owxd_alloc(port: u16, data: *mut *mut u8, room: *mut u32) -> *mut c_void;
    fn owxd_set_len(m: *mut c_void, len: u32);
    fn owxd_tx(port: u16, q: u16, bufs: *mut *mut c_void, n: u16) -> u16;
}

fn errno(what: &str, r: c_int) -> io::Error {
    let e = io::Error::from_raw_os_error(-r);
    io::Error::new(e.kind(), format!("{what}: {e}"))
}

/// Initialize DPDK's EAL once for this process with `args` (after the
/// program name; `--in-memory`, a per-process `--file-prefix`, `-l 0` and
/// `--no-telemetry` are added unless given). Later calls return the first
/// call's result.
pub fn eal_init(args: &[String]) -> io::Result<()> {
    static EAL: OnceLock<Result<(), String>> = OnceLock::new();
    let r = EAL.get_or_init(|| {
        let mut argv: Vec<String> = vec!["owfs".into()];
        let has = |p: &str| args.iter().any(|a| a.starts_with(p));
        if !has("--in-memory") {
            argv.push("--in-memory".into());
        }
        if !has("--file-prefix") {
            argv.push(format!("--file-prefix=owfs-{}", std::process::id()));
        }
        if !has("-l") && !has("--lcores") {
            argv.extend(["-l".to_string(), "0".to_string()]);
        }
        if !has("--no-telemetry") {
            argv.push("--no-telemetry".into());
        }
        argv.extend(args.iter().cloned());
        std::thread::spawn(move || {
            let c: Vec<CString> = argv.iter().map(|a| CString::new(a.as_str()).unwrap()).collect();
            let mut ptrs: Vec<*mut c_char> = c.iter().map(|s| s.as_ptr() as *mut c_char).collect();
            let r = unsafe { owxd_eal_init(ptrs.len() as c_int, ptrs.as_mut_ptr()) };
            // The EAL keeps pointers into argv: never freed.
            std::mem::forget(c);
            if r < 0 {
                Err(format!("DPDK EAL init ({}): {}", argv.join(" "), io::Error::from_raw_os_error(-r)))
            } else {
                Ok(())
            }
        })
        .join()
        .unwrap_or_else(|_| Err("DPDK EAL init panicked".into()))
    });
    r.clone().map_err(io::Error::other)
}

#[derive(Clone, Debug)]
pub struct DpdkConfig {
    /// EAL arguments (e.g. `--no-pci --no-huge -m 256 --vdev
    /// net_af_packet0,iface=veth0`, or a VF's `-a 0000:41:00.2` with
    /// hugepages).
    pub eal: Vec<String>,
    /// The ethdev to use, by name (`net_af_packet0`, `0000:41:00.2`).
    pub device: String,
    /// Queue pairs (RSS over them when > 1).
    pub queues: u16,
    /// Descriptors per ring.
    pub ring: u16,
    /// Mbufs in the port's pool.
    pub mbufs: u32,
}

impl DpdkConfig {
    pub fn new(eal: Vec<String>, device: &str) -> Self {
        DpdkConfig { eal, device: device.into(), queues: 1, ring: 1024, mbufs: 8192 }
    }
}

/// A started ethdev; stopped and closed when the last queue is gone.
struct Dev(u16);

impl Drop for Dev {
    fn drop(&mut self) {
        unsafe { owxd_port_stop(self.0) };
    }
}

const BURST: usize = 32;
const TX_BATCH: usize = 64;

/// One queue pair of a DPDK port.
struct Queue {
    port: u16,
    q: u16,
    tx: Vec<*mut c_void>,
    _dev: Arc<Dev>,
}

// The mbufs are this queue's alone; DPDK's queue functions are safe from
// any one thread at a time.
unsafe impl Send for Queue {}

impl Port for Queue {
    fn recv(&mut self, f: &mut dyn FnMut(&[u8])) -> u32 {
        let mut bufs = [std::ptr::null_mut(); BURST];
        let n = unsafe { owxd_rx(self.port, self.q, bufs.as_mut_ptr(), BURST as u16) };
        for &m in &bufs[..n as usize] {
            let mut len = 0u32;
            let p = unsafe { owxd_data(m, &mut len) };
            if !p.is_null() {
                f(unsafe { std::slice::from_raw_parts(p, len as usize) });
            }
            unsafe { owxd_free(m) };
        }
        n as u32
    }

    fn send_with(&mut self, build: &mut dyn FnMut(&mut [u8]) -> usize) -> bool {
        if self.tx.len() >= TX_BATCH {
            self.flush();
            if self.tx.len() >= TX_BATCH {
                return false;
            }
        }
        let (mut data, mut room) = (std::ptr::null_mut(), 0u32);
        let m = unsafe { owxd_alloc(self.port, &mut data, &mut room) };
        if m.is_null() {
            self.flush(); // the pool refills as the device sends
            return false;
        }
        let len = build(unsafe { std::slice::from_raw_parts_mut(data, room as usize) });
        if len == 0 {
            unsafe { owxd_free(m) };
            return true;
        }
        assert!(len <= room as usize);
        unsafe { owxd_set_len(m, len as u32) };
        self.tx.push(m);
        true
    }

    fn flush(&mut self) {
        if self.tx.is_empty() {
            return;
        }
        let sent = unsafe { owxd_tx(self.port, self.q, self.tx.as_mut_ptr(), self.tx.len() as u16) };
        self.tx.drain(..sent as usize);
    }

    fn wait_fd(&self) -> Option<RawFd> {
        None
    }
}

impl Drop for Queue {
    fn drop(&mut self) {
        for m in self.tx.drain(..) {
            unsafe { owxd_free(m) };
        }
    }
}

impl Endpoint {
    /// An owx endpoint on a DPDK port: `cfg.ip`/`cfg.port` are the port's
    /// own address (port 0: an ephemeral one, for clients); `cfg.ifname`
    /// only names the endpoint in logs.
    pub fn start_dpdk(mut cfg: EndpointConfig, dpdk: &DpdkConfig, server: Option<(Authorizer, tmpsc::UnboundedSender<Incoming>)>) -> io::Result<Endpoint> {
        eal_init(&dpdk.eal)?;
        let name = CString::new(dpdk.device.as_str()).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let mut port = 0u16;
        let r = unsafe { owxd_port_by_name(name.as_ptr(), &mut port) };
        if r < 0 {
            return Err(errno(&format!("DPDK device {}", dpdk.device), r));
        }
        let nq = dpdk.queues.max(1);
        let (mut mtu, mut mac) = (0u16, [0u8; 6]);
        let r = unsafe { owxd_port_start(port, nq, dpdk.ring, dpdk.mbufs, &mut mtu, mac.as_mut_ptr()) };
        if r < 0 {
            return Err(errno(&format!("starting DPDK device {}", dpdk.device), r));
        }
        let dev = Arc::new(Dev(port));
        let fit = (mtu as usize).saturating_sub(20 + 8 + HEADER_LEN);
        if fit < 64 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("{}: MTU {mtu} too small for owx", dpdk.device)));
        }
        cfg.conn.mtu_payload = cfg.conn.mtu_payload.min(fit);
        if cfg.port == 0 {
            cfg.port = 49152 + (super::endpoint::rand_u32() % 16384) as u16;
        }
        let local = SocketAddrV4::new(cfg.ip, cfg.port);
        let ports = (0..nq).map(|q| Box::new(Queue { port, q, tx: Vec::with_capacity(TX_BATCH), _dev: dev.clone() }) as Box<dyn Port>).collect();
        Endpoint::launch(cfg, local, mac, ports, Box::new(dev), true, None, true, server)
    }
}
