//! Front-end (owfs-nbd, owfs-ublk) metrics per volume: requests, bytes,
//! latency and errors by op, requests in flight, whether this process holds
//! the write lease. Series are labelled `volume`; they live in
//! `owfs_metrics::global()`, so `owfs_metrics::serve` exports them.

use owfs_metrics::{Counter, Family, Gauge, Histogram, Timer, UpDown};
use std::sync::{Arc, OnceLock};

/// Volume I/O ops as the front ends see them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Read = 0,
    Write = 1,
    Zero = 2,
    Flush = 3,
}
const OPS: [(Op, &str); 4] = [(Op::Read, "read"), (Op::Write, "write"), (Op::Zero, "zero"), (Op::Flush, "flush")];

#[derive(Default)]
struct OpStats {
    ops: Counter,
    errors: Counter,
    bytes: Counter,
    latency: Histogram,
}

/// One volume's counters (shared by every session of that volume in this process).
#[derive(Default)]
pub struct VolumeStats {
    ops: [OpStats; 4],
    inflight: UpDown,
    pub(crate) lease_held: Gauge,
    /// Reader sessions (READER_STALE_MAX rule): refreshes that failed,
    /// reads refused as too stale, and when the last refresh succeeded
    /// (unix ms, 0 = never / not a reader).
    refresh_failures: Counter,
    stale_refused: Counter,
    last_refresh_ok_ms: Gauge,
}

fn unix_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

/// Hooks for the reader-staleness rule (non-writer, non-snapshot sessions).
impl VolumeStats {
    /// A reader's refresh (reload of the volume's map) succeeded.
    pub fn reader_refresh_ok(&self) {
        self.last_refresh_ok_ms.set(unix_ms());
    }
    /// A reader's refresh failed.
    pub fn reader_refresh_failed(&self) {
        self.refresh_failures.inc();
    }
    /// A read was refused because the view is older than READER_STALE_MAX.
    pub fn reader_stale_refused(&self) {
        self.stale_refused.inc();
    }
}

pub struct Started<'a> {
    v: &'a VolumeStats,
    s: &'a OpStats,
    t: Timer,
}

impl VolumeStats {
    #[inline]
    pub fn start(&self, op: Op) -> Started<'_> {
        self.inflight.inc();
        Started { v: self, s: &self.ops[op as usize], t: Timer::start() }
    }
}

impl Started<'_> {
    #[inline]
    pub fn done(self, bytes: u64, ok: bool) {
        self.s.ops.inc();
        if ok {
            self.s.bytes.add(bytes);
        } else {
            self.s.errors.inc();
        }
        self.s.latency.observe_since(self.t);
    }
}

impl Drop for Started<'_> {
    fn drop(&mut self) {
        self.v.inflight.dec();
    }
}

fn family() -> &'static Family<String, VolumeStats> {
    static F: OnceLock<Family<String, VolumeStats>> = OnceLock::new();
    F.get_or_init(|| {
        owfs_client::obs::register();
        owfs_metrics::global()
            .collect(|o| {
                for (name, v) in family().entries() {
                    for (op, on) in OPS {
                        let s = &v.ops[op as usize];
                        let l = [("volume", name.as_str()), ("op", on)];
                        o.counter("owfs_volume_requests_total", "Front-end requests (NBD/ublk) by op", &l, s.ops.get());
                        o.counter("owfs_volume_request_errors_total", "Front-end requests that failed", &l, s.errors.get());
                        o.counter("owfs_volume_bytes_total", "Bytes read, written or zeroed", &l, s.bytes.get());
                        o.histogram("owfs_volume_request_seconds", "Front-end request latency (from the session's view)", &l, &s.latency);
                    }
                    let l = [("volume", name.as_str())];
                    o.gauge("owfs_volume_inflight_requests", "Requests in progress", &l, v.inflight.get() as f64);
                    o.gauge("owfs_volume_lease_held", "1 if this process holds the volume's write lease", &l, v.lease_held.get() as f64);
                    o.counter("owfs_reader_refresh_failures_total", "Reader sessions: refreshes of the volume's view that failed", &l, v.refresh_failures.get());
                    o.counter("owfs_reader_stale_reads_refused_total", "Reader sessions: reads refused because the view was older than READER_STALE_MAX", &l, v.stale_refused.get());
                    let last = v.last_refresh_ok_ms.get();
                    if last > 0 && v.lease_held.get() == 0 {
                        let age = (unix_ms() - last).max(0) as f64 / 1000.0;
                        o.gauge("owfs_reader_view_age_seconds", "Reader sessions: seconds since the last successful refresh", &l, age);
                    }
                }
            })
            .forever();
        Family::new()
    })
}

/// The stats of `volume` (an export name: `vol` or `vol@snapshot`).
pub fn volume(volume: &str) -> Arc<VolumeStats> {
    family().get(volume)
}

/// Metrics export for a front-end process, from the environment:
/// - `OWFS_METRICS_ADDR=ip:port`: serve `/metrics` there;
/// - `OWFS_METRICS_TEXTFILE_DIR=/var/lib/node_exporter/textfile`: write
///   `<dir>/owfs-<name>.prom` every 15 s for node_exporter's textfile
///   collector (one `owfs-ublk` process per device can't share a port).
///
/// Keep the returned guard alive while serving. Failures are logged.
pub fn export_from_env(name: &str, addr: Option<&str>) -> Exporter {
    owfs_client::obs::register();
    let mut e = Exporter::default();
    let addr = addr.map(str::to_string).or_else(|| std::env::var("OWFS_METRICS_ADDR").ok()).filter(|a| !a.is_empty() && a != "off");
    if let Some(addr) = addr {
        match owfs_metrics::serve(&addr, vec![], owfs_auth::token()) {
            Ok(s) => {
                tracing::info!(addr = %s.local_addr(), "metrics on /metrics");
                e.server = Some(s);
            }
            Err(err) => tracing::warn!(%addr, error = %err, "metrics listener failed"),
        }
    }
    if let Ok(dir) = std::env::var("OWFS_METRICS_TEXTFILE_DIR") {
        let safe: String = name.chars().map(|c| if c.is_ascii_alphanumeric() || "-_.".contains(c) { c } else { '_' }).collect();
        let path = std::path::Path::new(&dir).join(format!("owfs-{safe}.prom"));
        match owfs_metrics::textfile(&path, vec![], std::time::Duration::from_secs(15)) {
            Ok(t) => e.file = Some(t),
            Err(err) => tracing::warn!(path = %path.display(), error = %err, "metrics textfile failed"),
        }
    }
    e
}

/// Keeps the metrics listener / textfile writer running.
#[derive(Default)]
pub struct Exporter {
    pub server: Option<owfs_metrics::Server>,
    pub file: Option<owfs_metrics::TextFile>,
}
