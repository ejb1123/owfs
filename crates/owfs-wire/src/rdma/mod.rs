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
//! - `OWFS_RDMA_POOL_MB`: registered payload pool per connection (default 32);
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

use std::time::Duration;

#[cfg(all(test, target_os = "linux", feature = "rdma"))]
mod tests;

#[derive(Debug, Clone)]
pub struct RdmaConfig {
    /// Registered payload pool per connection, bytes.
    pub pool_bytes: usize,
    /// Receive buffers posted per connection (in-flight requests).
    pub recv_depth: u16,
    /// RDMA connections a client opens per chunk server.
    pub conns: usize,
    pub spin: Spin,
}

impl Default for RdmaConfig {
    fn default() -> Self {
        Self { pool_bytes: 32 << 20, recv_depth: 128, conns: 2, spin: Spin::Adaptive(Duration::ZERO) }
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
