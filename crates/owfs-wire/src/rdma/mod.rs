//! RDMA (RoCE v2 / InfiniBand) transport for the data protocol: the same
//! requests as TCP, with payloads moved by one-sided RDMA READ (PUT) and
//! RDMA WRITE (GET, GET_RANGE) between registered pools. See
//! docs/design-rdma.md and `proto` for the formats.
//!
//! Linux only (feature `rdma`, on by default). Elsewhere `Server::bind` and
//! `ClientConn::connect` return `Unsupported` and everything stays on TCP.
//!
//! Environment (both sides):
//! - `OWFS_RDMA`: `off` disables the client side (default: use RDMA when the
//!   server offers it and it connects);
//! - `OWFS_RDMA_POOL_MB`: client payload pool (default 64), shared by all
//!   connections on a device; `OWFS_RDMA_SERVER_POOL_MB` (default 256) the
//!   server's; `OWFS_RDMA_SHARED=0` makes them per connection (as before);
//! - `OWFS_RDMA_SRQ=0`: a receive ring per server connection instead of one
//!   shared receive queue per device (`OWFS_RDMA_SRQ_DEPTH`, default 8192);
//! - `OWFS_RDMA_CONNS`: RDMA connections per chunk server (client, default 2);
//! - `OWFS_RDMA_SPIN`: unset/0 (default) handles completions on the tokio
//!   runtime (a task per connection, woken by its completion channel);
//!   a number of microseconds, or `always`, uses one polling thread per
//!   device that spins that long (or forever) before sleeping.
//!
//! Registered memory counts against the locked-memory limit (`ulimit -l`,
//! systemd `LimitMEMLOCK`). If registration fails the client falls back to
//! TCP and logs why.

pub mod alloc;
pub mod proto;

#[cfg(all(target_os = "linux", feature = "rdma"))]
mod imp;
#[cfg(all(target_os = "linux", feature = "rdma"))]
pub use imp::{device_count, ClientConn, Server, Spin};

#[cfg(not(all(target_os = "linux", feature = "rdma")))]
mod stub;
#[cfg(not(all(target_os = "linux", feature = "rdma")))]
pub use stub::{device_count, ClientConn, Server, Spin};

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Process-wide RDMA counters (both roles), for `/rdma` and logs.
pub(crate) struct Counters {
    pub conns_open: AtomicU64,
    pub conns_total: AtomicU64,
    pub connect_failures: AtomicU64,
    pub requests: AtomicU64,
    pub bytes_read: AtomicU64,
    pub bytes_written: AtomicU64,
    pub pool_bytes: AtomicU64,
    pub pool_in_use: AtomicU64,
    pub tcp_fallbacks: AtomicU64,
}

pub(crate) static COUNTERS: Counters = Counters {
    conns_open: AtomicU64::new(0),
    conns_total: AtomicU64::new(0),
    connect_failures: AtomicU64::new(0),
    requests: AtomicU64::new(0),
    bytes_read: AtomicU64::new(0),
    bytes_written: AtomicU64::new(0),
    pool_bytes: AtomicU64::new(0),
    pool_in_use: AtomicU64::new(0),
    tcp_fallbacks: AtomicU64::new(0),
};

/// A snapshot of this process's RDMA counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// RDMA connections open now (client and server side).
    pub conns_open: u64,
    /// Connections ever established.
    pub conns_total: u64,
    /// Client connection attempts that failed (each means TCP for a while).
    pub connect_failures: u64,
    /// Requests sent (client) or served (server) over RDMA.
    pub requests: u64,
    /// Payload bytes moved by RDMA READ (server: PUT data pulled in).
    pub bytes_read: u64,
    /// Payload bytes moved by RDMA WRITE (server: GET replies pushed out).
    pub bytes_written: u64,
    /// Registered payload pool, all connections.
    pub pool_bytes: u64,
    /// Of which reserved by requests in flight.
    pub pool_in_use: u64,
    /// Client requests that went over TCP although RDMA was in use (too big
    /// for the pool, or the RDMA connection broke).
    pub tcp_fallbacks: u64,
}

pub fn stats() -> Stats {
    let c = &COUNTERS;
    let l = |a: &AtomicU64| a.load(Ordering::Relaxed);
    Stats {
        conns_open: l(&c.conns_open),
        conns_total: l(&c.conns_total),
        connect_failures: l(&c.connect_failures),
        requests: l(&c.requests),
        bytes_read: l(&c.bytes_read),
        bytes_written: l(&c.bytes_written),
        pool_bytes: l(&c.pool_bytes),
        pool_in_use: l(&c.pool_in_use),
        tcp_fallbacks: l(&c.tcp_fallbacks),
    }
}

impl Stats {
    /// `name value` pairs (JSON-able without a serde dependency here).
    pub fn fields(&self) -> [(&'static str, u64); 9] {
        [
            ("conns_open", self.conns_open),
            ("conns_total", self.conns_total),
            ("connect_failures", self.connect_failures),
            ("requests", self.requests),
            ("bytes_read", self.bytes_read),
            ("bytes_written", self.bytes_written),
            ("pool_bytes", self.pool_bytes),
            ("pool_in_use", self.pool_in_use),
            ("tcp_fallbacks", self.tcp_fallbacks),
        ]
    }
}

#[cfg(all(test, target_os = "linux", feature = "rdma"))]
mod tests;

#[derive(Debug, Clone)]
pub struct RdmaConfig {
    /// Client payload pool, bytes: shared by all of this process's
    /// connections on a device (`shared_pools`), else per connection.
    pub pool_bytes: usize,
    /// Server payload pool, bytes (shared per device; per connection
    /// `pool_bytes` otherwise).
    pub server_pool_bytes: usize,
    /// One registered pool per device and role instead of one per
    /// connection: pinned memory no longer grows with the connection count.
    pub shared_pools: bool,
    /// Server receives through one shared receive queue per device instead
    /// of a ring per connection.
    pub srq: bool,
    /// Receive buffers in that queue.
    pub srq_depth: u32,
    /// Receive buffers posted per connection (in-flight requests).
    pub recv_depth: u16,
    /// RDMA connections a client opens per chunk server.
    pub conns: usize,
    pub spin: Spin,
}

impl Default for RdmaConfig {
    fn default() -> Self {
        Self {
            pool_bytes: 64 << 20,
            server_pool_bytes: 256 << 20,
            shared_pools: true,
            srq: true,
            srq_depth: 8192,
            recv_depth: 128,
            conns: 2,
            spin: Spin::Adaptive(Duration::ZERO),
        }
    }
}

impl RdmaConfig {
    pub fn from_env() -> Self {
        let mut c = Self::default();
        let num = |k: &str| std::env::var(k).ok().and_then(|v| v.trim().parse::<u64>().ok());
        if let Some(mb) = num("OWFS_RDMA_POOL_MB") {
            c.pool_bytes = (mb.max(1) as usize) << 20;
        }
        if let Some(kb) = num("OWFS_RDMA_POOL_KB") {
            c.pool_bytes = (kb.max(64) as usize) << 10; // finer, for tests
        }
        if let Some(mb) = num("OWFS_RDMA_SERVER_POOL_MB") {
            c.server_pool_bytes = (mb.max(1) as usize) << 20;
        }
        let off = |k: &str| matches!(std::env::var(k).ok().as_deref().map(str::trim), Some("0" | "off" | "false" | "no"));
        c.shared_pools = !off("OWFS_RDMA_SHARED");
        c.srq = !off("OWFS_RDMA_SRQ");
        if let Some(n) = num("OWFS_RDMA_SRQ_DEPTH") {
            c.srq_depth = (n as u32).clamp(64, 1 << 20);
        }
        if let Some(n) = num("OWFS_RDMA_CONNS") {
            c.conns = (n as usize).clamp(1, 64);
        }
        match std::env::var("OWFS_RDMA_SPIN").ok().as_deref().map(str::trim) {
            Some("always") => c.spin = Spin::Always,
            Some(us) => {
                if let Ok(us) = us.parse::<u64>() {
                    c.spin = Spin::Adaptive(Duration::from_micros(us));
                }
            }
            None => {}
        }
        c
    }
}

/// Whether clients should try RDMA (`OWFS_RDMA` isn't `off`/`0`/`false`).
pub fn client_enabled() -> bool {
    !matches!(std::env::var("OWFS_RDMA").ok().as_deref().map(str::trim), Some("off" | "0" | "false" | "no"))
}

/// Whether this build and host can do RDMA at all.
pub fn available() -> bool {
    device_count() > 0
}
