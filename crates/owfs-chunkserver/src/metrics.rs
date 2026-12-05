//! Chunk server metrics (`GET /metrics`): shard ops, bytes, latency and
//! errors by op and transport, in-flight requests, store capacity, device
//! flushes. Names: `docs/design-observability.md`.

use crate::store::ChunkStore;
use owfs_metrics::{Counter, Histogram, Out, Registry, Timer, UpDown};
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
    /// owx over AF_XDP.
    Xdp = 2,
}

const TRANSPORTS: [(Transport, &str); 3] = [(Transport::Tcp, "tcp"), (Transport::Rdma, "rdma"), (Transport::Xdp, "xdp")];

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
    ops: [[OpStats; 4]; 3],
    inflight: UpDown,
}

impl Default for ChunkMetrics {
    fn default() -> Self {
        Self { ops: Default::default(), inflight: UpDown::new() }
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
