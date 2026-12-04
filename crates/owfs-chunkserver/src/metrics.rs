//! Chunk server metrics (`GET /metrics`): shard ops, bytes, latency and
//! errors by op and transport, in-flight requests, store capacity, device
//! flushes. Names: `docs/design-observability.md`.

use crate::store::ChunkStore;
use owfs_metrics::{Counter, Gauge, Histogram, Out, Registry, Timer};
use std::sync::Arc;

/// Shard operations of the data protocol.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Put = 0,
    Get = 1,
    GetRange = 2,
    Delete = 3,
}

const OPS: [(Op, &str); 4] = [(Op::Put, "put"), (Op::Get, "get"), (Op::GetRange, "get_range"), (Op::Delete, "delete")];

/// Transports a request can arrive on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transport {
    Tcp = 0,
    Rdma = 1,
}

const TRANSPORTS: [(Transport, &str); 2] = [(Transport::Tcp, "tcp"), (Transport::Rdma, "rdma")];

#[derive(Default)]
struct OpStats {
    ops: Counter,
    errors: Counter,
    bytes: Counter,
    latency: Histogram,
}

/// Per-server counters (one per `serve` call, so several chunk servers in
/// one test process keep separate numbers).
pub struct ChunkMetrics {
    ops: [[OpStats; 4]; 2],
    inflight: Gauge,
}

impl Default for ChunkMetrics {
    fn default() -> Self {
        Self { ops: Default::default(), inflight: Gauge::new() }
    }
}

/// An op in progress; finish it with [`Started::done`].
pub struct Started<'a> {
    m: &'a ChunkMetrics,
    t: Timer,
    s: &'a OpStats,
}

impl ChunkMetrics {
    #[inline]
    pub fn start(&self, transport: Transport, op: Op) -> Started<'_> {
        self.inflight.inc();
        Started { m: self, t: Timer::start(), s: &self.ops[transport as usize][op as usize] }
    }

    /// Register this server's series (and the store's gauges) in `reg`.
    pub fn register(self: &Arc<Self>, reg: &Registry, store: ChunkStore) {
        let m = self.clone();
        reg.collect(move |o| m.collect(o, &store)).forever();
    }

    fn collect(&self, o: &mut Out, store: &ChunkStore) {
        for (t, tn) in TRANSPORTS {
            for (op, on) in OPS {
                let s = &self.ops[t as usize][op as usize];
                let l = [("op", on), ("transport", tn)];
                o.counter("owfs_chunk_ops_total", "Shard operations served", &l, s.ops.get());
                o.counter("owfs_chunk_op_errors_total", "Shard operations that failed (not counting not-found)", &l, s.errors.get());
                o.counter("owfs_chunk_bytes_total", "Shard payload bytes written (put) or read (get, get_range)", &l, s.bytes.get());
                o.histogram("owfs_chunk_op_seconds", "Shard operation latency, including the device", &l, &s.latency);
            }
        }
        o.gauge("owfs_chunk_inflight_requests", "Shard operations in progress", &[], self.inflight.get() as f64);
        let (used, total) = store.usage();
        o.gauge("owfs_chunk_used_bytes", "Bytes of chunk data stored", &[], used as f64);
        o.gauge("owfs_chunk_capacity_bytes", "Bytes available for chunk data in total", &[], total as f64);
        o.gauge("owfs_chunk_chunks", "Chunks stored", &[], store.chunks() as f64);
        let fi = store.format_info();
        o.gauge("owfs_chunk_format_version", "On-disk format version of the device", &[], fi.version as f64);
        let st = store.io().stats();
        use std::sync::atomic::Ordering::Relaxed;
        o.counter("owfs_blockio_flush_requests_total", "Flushes requested from the I/O engine", &[], st.flush_requests.load(Relaxed));
        o.counter("owfs_blockio_device_flushes_total", "Flushes issued to the device (after group commit)", &[], st.device_flushes.load(Relaxed));
    }
}

impl Started<'_> {
    /// Record the op: `bytes` moved, `ok` false for a real error.
    #[inline]
    pub fn done(self, bytes: usize, ok: bool) {
        self.s.ops.inc();
        if bytes > 0 {
            self.s.bytes.add(bytes as u64);
        }
        if !ok {
            self.s.errors.inc();
        }
        self.s.latency.observe_since(self.t);
    }
}

impl Drop for Started<'_> {
    // Also when the request future is dropped before `done`.
    fn drop(&mut self) {
        self.m.inflight.dec();
    }
}

/// Export the drive's identity and health (`owfs_drive_*`) from its latest
/// reading (SMART/error log as of the last poll; store counters fresh).
/// Values the drive doesn't report (no SMART for images or without the
/// ioctl) are left out, never invented.
pub fn register_drive(reg: &Registry, d: Arc<crate::drive::DriveState>) {
    reg.collect(move |o| collect_drive(o, &d.info, &d.health())).forever();
}

pub(crate) fn collect_drive(o: &mut Out, i: &owfs_core::drive::DriveInfo, h: &owfs_core::drive::DriveHealth) {
    let s = |v: &Option<String>| v.clone().unwrap_or_default();
    let (model, serial, firmware, slot) = (s(&i.model), s(&i.serial), s(&i.firmware), s(&i.slot));
    let l = [("kind", i.kind.as_str()), ("dev", i.dev.as_str()), ("model", &model), ("serial", &serial), ("firmware", &firmware), ("slot", &slot)];
    o.gauge("owfs_drive_info", "The chunk server's drive (value 1)", &l, 1.0);
    o.gauge("owfs_drive_size_bytes", "Drive size", &[], i.size_bytes as f64);
    o.gauge("owfs_drive_health_timestamp_seconds", "When SMART and the error log were last read", &[], h.at as f64);
    o.gauge("owfs_drive_smart_available", "1 if the drive's SMART log could be read", &[], h.smart.is_some() as u8 as f64);
    o.counter("owfs_drive_errors_total", "Drive errors in the NVMe error log (I/O queue, media, integrity) since start", &[], h.drive_errors);
    if let Some(m) = &h.smart {
        use owfs_core::drive::{CRIT_FAILING, CRIT_TEMPERATURE};
        o.gauge("owfs_drive_critical_warning", "NVMe critical-warning bits (0 = fine)", &[], m.critical_warning as f64);
        o.gauge("owfs_drive_failing", "1 if a critical-warning bit says the drive is failing (spare, reliability, read-only, backup)", &[], (m.critical_warning & CRIT_FAILING != 0) as u8 as f64);
        o.gauge("owfs_drive_temperature_warning", "1 if the drive reports a temperature warning", &[], (m.critical_warning & CRIT_TEMPERATURE != 0) as u8 as f64);
        o.gauge("owfs_drive_temperature_celsius", "Composite temperature", &[], m.temperature_k as f64 - 273.15);
        o.gauge("owfs_drive_available_spare_ratio", "Spare capacity left (1 = all)", &[], m.available_spare as f64 / 100.0);
        o.gauge("owfs_drive_spare_threshold_ratio", "Spare level below which the drive warns", &[], m.spare_threshold as f64 / 100.0);
        o.gauge("owfs_drive_endurance_used_ratio", "Rated endurance used (can exceed 1)", &[], m.percentage_used as f64 / 100.0);
        o.counter("owfs_drive_media_errors_total", "Unrecovered data integrity errors (drive lifetime)", &[], m.media_errors);
        o.counter("owfs_drive_error_log_entries_total", "Error log entries (drive lifetime)", &[], m.error_log_entries);
        o.counter("owfs_drive_unsafe_shutdowns_total", "Unsafe shutdowns (drive lifetime)", &[], m.unsafe_shutdowns);
        o.counter("owfs_drive_power_on_seconds_total", "Power-on time (drive lifetime, hour resolution)", &[], m.power_on_hours.saturating_mul(3600));
        // NVMe data units are 1000 × 512 bytes.
        o.counter("owfs_drive_read_bytes_total", "Bytes read by the host (drive lifetime, 512 kB resolution)", &[], m.data_units_read.saturating_mul(512_000));
        o.counter("owfs_drive_written_bytes_total", "Bytes written by the host (drive lifetime, 512 kB resolution)", &[], m.data_units_written.saturating_mul(512_000));
        o.counter("owfs_drive_warning_temperature_seconds_total", "Time above the warning temperature (drive lifetime)", &[], m.warning_temp_minutes as u64 * 60);
    }
    if let Some(io) = &h.io {
        o.counter("owfs_drive_io_errors_total", "I/O errors the device returned to the store since start", &[], io.io_errors);
        o.counter("owfs_drive_checksum_errors_total", "Chunks that failed their checksum on read or scrub since start", &[], io.checksum_errors);
        o.gauge("owfs_drive_window_seconds", "Length of the store's latency window", &[], io.window_secs as f64);
        for (op, ops, p50, p99) in [("read", io.read_ops, io.read_p50_us, io.read_p99_us), ("write", io.write_ops, io.write_p50_us, io.write_p99_us)] {
            let l = [("op", op)];
            o.gauge("owfs_drive_window_ops", "Device ops in the store's latency window", &l, ops as f64);
            o.gauge("owfs_drive_window_p50_seconds", "Device latency p50 over the window (4 KiB-normalised)", &l, p50 as f64 / 1e6);
            o.gauge("owfs_drive_window_p99_seconds", "Device latency p99 over the window (4 KiB-normalised)", &l, p99 as f64 / 1e6);
        }
    }
    if let Some(on) = h.locate {
        o.gauge("owfs_drive_locate_led", "1 if the bay's locate LED is on", &[], on as u8 as f64);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use owfs_core::drive::{DriveHealth, DriveInfo, IoStats, Smart};

    fn render(i: DriveInfo, h: DriveHealth) -> String {
        let reg = Registry::new();
        let _r = reg.collect(move |o| collect_drive(o, &i, &h));
        owfs_metrics::render(&[&reg])
    }

    fn value(text: &str, series: &str) -> Option<f64> {
        text.lines().find_map(|l| l.strip_prefix(series)?.strip_prefix(' ')?.parse().ok())
    }

    #[test]
    fn drive_metrics_follow_the_reading() {
        let info = DriveInfo {
            kind: "nvme".into(),
            dev: "/dev/nvme1n1".into(),
            model: Some("KCD61LUL7T68".into()),
            serial: Some("31C0A0FYT7C8".into()),
            slot: Some("167".into()),
            size_bytes: 7_681_501_126_656,
            ..Default::default()
        };
        let smart = Smart {
            critical_warning: 0b0000_0100,
            temperature_k: 313,
            available_spare: 100,
            spare_threshold: 10,
            percentage_used: 3,
            data_units_read: 2,
            media_errors: 7,
            power_on_hours: 10,
            ..Default::default()
        };
        let io = IoStats { io_errors: 1, checksum_errors: 2, window_secs: 60, read_ops: 5000, read_p99_us: 2500, ..Default::default() };
        let h = DriveHealth { at: 1_700_000_000, smart: Some(smart), drive_errors: 4, io: Some(io), locate: Some(false), ..Default::default() };
        let t = render(info.clone(), h);
        assert!(t.contains("owfs_drive_info{kind=\"nvme\",dev=\"/dev/nvme1n1\",model=\"KCD61LUL7T68\",serial=\"31C0A0FYT7C8\",firmware=\"\",slot=\"167\"} 1\n"), "{t}");
        for (series, want) in [
            ("owfs_drive_smart_available", 1.0),
            ("owfs_drive_failing", 1.0),
            ("owfs_drive_temperature_warning", 0.0),
            ("owfs_drive_temperature_celsius", 39.85),
            ("owfs_drive_available_spare_ratio", 1.0),
            ("owfs_drive_spare_threshold_ratio", 0.1),
            ("owfs_drive_endurance_used_ratio", 0.03),
            ("owfs_drive_media_errors_total", 7.0),
            ("owfs_drive_errors_total", 4.0),
            ("owfs_drive_power_on_seconds_total", 36000.0),
            ("owfs_drive_read_bytes_total", 1_024_000.0),
            ("owfs_drive_io_errors_total", 1.0),
            ("owfs_drive_checksum_errors_total", 2.0),
            ("owfs_drive_window_ops{op=\"read\"}", 5000.0),
            ("owfs_drive_window_p99_seconds{op=\"read\"}", 0.0025),
            ("owfs_drive_locate_led", 0.0),
        ] {
            let got = value(&t, series).unwrap_or_else(|| panic!("missing {series}:\n{t}"));
            assert!((got - want).abs() < 1e-9, "{series} = {got}, want {want}");
        }
        // An image file: identity only, nothing invented.
        let t = render(DriveInfo { kind: "file".into(), dev: "/tmp/x.img".into(), ..Default::default() }, DriveHealth { smart_error: Some("not nvme".into()), ..Default::default() });
        assert!(t.contains("owfs_drive_smart_available 0"), "{t}");
        for absent in ["owfs_drive_failing", "owfs_drive_media_errors_total", "owfs_drive_io_errors_total", "owfs_drive_locate_led"] {
            assert!(!t.contains(absent), "{absent} invented:\n{t}");
        }
    }
}
