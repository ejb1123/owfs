//! Per-stage latency histograms: where one request's microseconds go.
//!
//! Off by default and nearly free when off (one relaxed atomic load per
//! hook). Turned on per process by either:
//! - `OWFS_LATENCY=1` in the environment (on from the start), or
//! - the file `<dir>/enable` existing, checked once a second by a watcher
//!   thread that the first hook starts (so the shared cluster's daemons can
//!   be switched on and off without a restart). `<dir>` is
//!   `$OWFS_LATENCY_DIR`, default `/run/owfs/latency`.
//!   `OWFS_LATENCY=0` disables the watcher entirely.
//!
//! While on, the watcher writes the process's cumulative histograms every
//! second to `<dir>/<comm>.<pid>.json` (and once more after being switched
//! off). Counters only grow, so a benchmark takes a snapshot before and after
//! a job and subtracts: `scripts/lat-report.py` does that and prints the
//! breakdown per process type.
//!
//! Stages are a fixed list (below) so a hook is an array index, not a map
//! lookup. A hook is
//! ```ignore
//! let t = lat::start();          // None when off
//! ...                            // the stage's work
//! lat::record(Stage::WireGetRange, t);
//! ```
//! Histograms are log-linear: 8 sub-buckets per power of two of the
//! nanosecond value (≤ 12.5% bucket width), plus an exact count and sum, so
//! means are exact and percentiles are within a bucket.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Once, OnceLock};
use std::time::{Duration, Instant};

macro_rules! stages {
    ($($(#[$m:meta])* $v:ident = $name:literal,)*) => {
        /// One timed step of a request. See each variant for where it's measured.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        #[repr(usize)]
        pub enum Stage { $($(#[$m])* $v,)* }
        impl Stage {
            pub const ALL: &'static [Stage] = &[$(Stage::$v,)*];
            pub fn name(self) -> &'static str {
                match self { $(Stage::$v => $name,)* }
            }
        }
    };
}

stages! {
    // ---- owfs-ublk (client process)
    /// ublk: request taken from the kernel until its reply is committed
    /// back (everything the ublk server does for it).
    UblkTotal = "ublk.total",
    /// ublk: queue thread hands the request to tokio until its task runs.
    UblkToTokio = "ublk.queue_to_tokio",
    /// ublk: pread/pwrite on /dev/ublkcN (user copy).
    UblkUserCopy = "ublk.user_copy",
    /// ublk: the tokio task, start to reply sent (handler + copies).
    UblkTask = "ublk.task",
    /// Session read/write/flush/zero as the front end calls it (includes
    /// session locks and lease checks).
    SessRead = "session.read",
    SessWrite = "session.write",
    SessFlush = "session.flush",
    /// Session tick (lease renewal, every RENEW_EVERY): how long it holds
    /// the cache write lock, during which no read or write can run.
    SessTickLocked = "session.tick_locked",
    /// The segment cleaner step inside the tick (part of tick_locked).
    SessMaintain = "session.maintain",
    /// The idle write-back inside the tick (part of tick_locked).
    SessIdleWriteback = "session.idle_writeback",
    /// Segment-log volume, below the session.
    SegRead = "seglog.read",
    SegWrite = "seglog.write",
    SegFlush = "seglog.flush",
    /// Stripe volume (cache + WAL), below the session.
    StripeRead = "stripes.read",
    StripeWrite = "stripes.write",
    StripeFlush = "stripes.flush",
    /// Wire client: one call, from the caller's await to the reply (any
    /// transport, including fallback and retries).
    WirePut = "wire.put",
    WireGet = "wire.get",
    WireGetRange = "wire.get_range",
    WireDelete = "wire.delete",
    // ---- owfs-chunkserver
    /// TCP: request header read until its task starts.
    SrvTcpDispatch = "srv.tcp.dispatch",
    /// TCP: request header read until the reply is queued for the socket.
    SrvTcpTotal = "srv.tcp.total",
    /// RDMA: request completion seen until its task starts.
    SrvRdmaDispatch = "srv.rdma.dispatch",
    /// RDMA: request task start until the reply is posted (incl. the RDMA
    /// READ of a PUT's payload and the WRITE of a GET's data).
    SrvRdmaTotal = "srv.rdma.total",
    /// Chunk store calls.
    StorePut = "store.put",
    StoreGet = "store.get",
    StoreGetRange = "store.get_range",
    StoreDelete = "store.delete",
    /// I/O engine: the caller's await, request sent to the driver thread
    /// until the caller has the result.
    IoRead = "io.read",
    IoWrite = "io.write",
    IoFlush = "io.flush",
    /// I/O engine: request sent until the driver submits it to the queue.
    IoQueued = "io.queued",
    /// I/O engine: submitted to the queue (io_uring) until the driver reaps
    /// the completion: device time plus kernel and reaping delay.
    IoDevRead = "io.dev.read",
    IoDevWrite = "io.dev.write",
    IoDevFlush = "io.dev.flush",
}

const SUB: usize = 8; // sub-buckets per power of two
const BUCKETS: usize = SUB + (64 - 3) * SUB;

/// Bucket of a nanosecond value.
fn bucket(v: u64) -> usize {
    if v < SUB as u64 {
        return v as usize;
    }
    let e = 63 - v.leading_zeros() as usize; // >= 3
    let m = ((v >> (e - 3)) & (SUB as u64 - 1)) as usize;
    SUB + (e - 3) * SUB + m
}

/// Smallest value in bucket `i`.
pub fn bucket_low(i: usize) -> u64 {
    if i < SUB {
        return i as u64;
    }
    let (e, m) = ((i - SUB) / SUB + 3, (i - SUB) % SUB);
    ((SUB + m) as u64) << (e - 3)
}

struct Hist {
    count: AtomicU64,
    sum: AtomicU64,
    b: Box<[AtomicU64]>,
}

impl Hist {
    fn new() -> Self {
        Self { count: AtomicU64::new(0), sum: AtomicU64::new(0), b: (0..BUCKETS).map(|_| AtomicU64::new(0)).collect() }
    }
    fn add(&self, ns: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(ns, Ordering::Relaxed);
        self.b[bucket(ns)].fetch_add(1, Ordering::Relaxed);
    }
}

static ENABLED: AtomicBool = AtomicBool::new(false);
static WATCH: Once = Once::new();
static HISTS: OnceLock<Box<[Hist]>> = OnceLock::new();

fn hists() -> &'static [Hist] {
    HISTS.get_or_init(|| Stage::ALL.iter().map(|_| Hist::new()).collect())
}

/// A stage's start time, or None when recording is off.
pub type Stamp = Option<Instant>;

/// Start timing a stage (None, at the cost of one atomic load, when off).
#[inline]
pub fn start() -> Stamp {
    WATCH.call_once(watch);
    if ENABLED.load(Ordering::Relaxed) {
        Some(Instant::now())
    } else {
        None
    }
}

/// Record the time since `t` for `stage` (nothing if `t` is None).
#[inline]
pub fn record(stage: Stage, t: Stamp) {
    if let Some(t) = t {
        record_dur(stage, t.elapsed());
    }
}

/// Await `f`, timing it as `stage` (from its first poll to its output).
///
/// A plain future rather than an `async fn`: an async fn moves its
/// argument into a local when it starts and keeps the argument's space as
/// well, so it would be twice the size of `f`. Nested, that doubling took a
/// ublk read's future to 45 KB, copied in full at every box and spawn.
pub fn timed<F: std::future::Future>(stage: Stage, f: F) -> Timed<F> {
    Timed { f, stage, t: None }
}

/// The future [`timed`] returns.
pub struct Timed<F> {
    f: F,
    stage: Stage,
    /// Set at the first poll.
    t: Option<Stamp>,
}

impl<F: std::future::Future> std::future::Future for Timed<F> {
    type Output = F::Output;
    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<F::Output> {
        // SAFETY: `f` is structurally pinned: never moved out of `self`
        // (no Drop impl moves it, nothing hands out `&mut F` unpinned);
        // `stage` and `t` are plain data, never pinned.
        let this = unsafe { self.get_unchecked_mut() };
        let t = *this.t.get_or_insert_with(start);
        let r = unsafe { std::pin::Pin::new_unchecked(&mut this.f) }.poll(cx);
        if r.is_ready() {
            record(this.stage, t);
        }
        r
    }
}

/// Record an already measured duration (only while on).
pub fn record_dur(stage: Stage, d: Duration) {
    hists()[stage as usize].add(d.as_nanos().min(u64::MAX as u128) as u64);
}

/// Whether recording is on.
pub fn enabled() -> bool {
    WATCH.call_once(watch);
    ENABLED.load(Ordering::Relaxed)
}

/// Switch recording on or off in this process (tests, in-process benchmarks).
pub fn set_enabled(on: bool) {
    WATCH.call_once(watch);
    ENABLED.store(on, Ordering::Relaxed);
}

/// One stage's cumulative numbers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StageSnap {
    pub stage: Stage,
    pub count: u64,
    pub sum_ns: u64,
    /// (bucket index, count), non-empty buckets only.
    pub buckets: Vec<(usize, u64)>,
}

impl StageSnap {
    pub fn mean_ns(&self) -> u64 {
        self.sum_ns.checked_div(self.count).unwrap_or(0)
    }
    /// Lower bound of the bucket holding quantile `q` (0..=1).
    pub fn quantile_ns(&self, q: f64) -> u64 {
        let total: u64 = self.buckets.iter().map(|b| b.1).sum();
        let want = ((total as f64) * q).ceil().max(1.0) as u64;
        let mut seen = 0;
        for &(i, n) in &self.buckets {
            seen += n;
            if seen >= want {
                return bucket_low(i);
            }
        }
        0
    }
    /// What happened between `earlier` and `self`.
    pub fn since(&self, earlier: &StageSnap) -> StageSnap {
        let mut buckets = self.buckets.clone();
        for &(i, n) in &earlier.buckets {
            if let Some(b) = buckets.iter_mut().find(|b| b.0 == i) {
                b.1 = b.1.saturating_sub(n);
            }
        }
        buckets.retain(|b| b.1 > 0);
        StageSnap {
            stage: self.stage,
            count: self.count.saturating_sub(earlier.count),
            sum_ns: self.sum_ns.saturating_sub(earlier.sum_ns),
            buckets,
        }
    }
}

/// Every stage that has recorded anything.
pub fn snapshot() -> Vec<StageSnap> {
    let Some(h) = HISTS.get() else { return Vec::new() };
    Stage::ALL
        .iter()
        .zip(h.iter())
        .filter(|(_, h)| h.count.load(Ordering::Relaxed) > 0)
        .map(|(&stage, h)| StageSnap {
            stage,
            count: h.count.load(Ordering::Relaxed),
            sum_ns: h.sum.load(Ordering::Relaxed),
            buckets: h
                .b
                .iter()
                .enumerate()
                .filter_map(|(i, n)| Some((i, n.load(Ordering::Relaxed))).filter(|x| x.1 > 0))
                .collect(),
        })
        .collect()
}

/// `snap` as JSON: `{"pid":..,"comm":..,"stages":{"name":{"n":..,"sum":..,"b":[[i,n],..]}}}`.
pub fn to_json(snap: &[StageSnap]) -> String {
    use std::fmt::Write;
    let comm = std::fs::read_to_string("/proc/self/comm").map(|s| s.trim().to_string()).unwrap_or_else(|_| "unknown".into());
    let mut s = format!("{{\"pid\":{},\"comm\":\"{}\",\"stages\":{{", std::process::id(), comm.replace(['"', '\\'], "_"));
    for (k, st) in snap.iter().enumerate() {
        let _ = write!(s, "{}\"{}\":{{\"n\":{},\"sum\":{},\"b\":[", if k > 0 { "," } else { "" }, st.stage.name(), st.count, st.sum_ns);
        for (j, (i, n)) in st.buckets.iter().enumerate() {
            let _ = write!(s, "{}[{i},{n}]", if j > 0 { "," } else { "" });
        }
        s.push_str("]}");
    }
    s.push_str("}}\n");
    s
}

/// A human-readable table of `snap` (mean, p50, p99, p99.9 in µs).
pub fn table(snap: &[StageSnap]) -> String {
    let us = |ns: u64| ns as f64 / 1000.0;
    let mut s = format!("{:<20} {:>9} {:>9} {:>9} {:>9} {:>9}\n", "stage", "count", "mean us", "p50", "p99", "p99.9");
    for st in snap.iter().filter(|s| s.count > 0) {
        s += &format!(
            "{:<20} {:>9} {:>9.1} {:>9.1} {:>9.1} {:>9.1}\n",
            st.stage.name(),
            st.count,
            us(st.mean_ns()),
            us(st.quantile_ns(0.5)),
            us(st.quantile_ns(0.99)),
            us(st.quantile_ns(0.999))
        );
    }
    s
}

fn dir() -> std::path::PathBuf {
    std::env::var_os("OWFS_LATENCY_DIR").map_or_else(|| "/run/owfs/latency".into(), Into::into)
}

/// Started by the first hook: follows the enable file and writes snapshots.
fn watch() {
    match std::env::var("OWFS_LATENCY").as_deref() {
        Ok("0") | Ok("off") => return,
        Ok(_) => ENABLED.store(true, Ordering::Relaxed),
        Err(_) => {}
    }
    let forced = ENABLED.load(Ordering::Relaxed);
    let _ = std::thread::Builder::new().name("owfs-lat".into()).spawn(move || {
        let dir = dir();
        let file = dir.join(format!("{}.{}.json", comm_name(), std::process::id()));
        let mut was_on = false;
        loop {
            let on = forced || dir.join("enable").exists();
            if on != was_on && !forced {
                ENABLED.store(on, Ordering::Relaxed);
            }
            if on || was_on {
                let tmp = file.with_extension("tmp");
                if std::fs::write(&tmp, to_json(&snapshot())).is_ok() {
                    let _ = std::fs::rename(&tmp, &file);
                }
            }
            was_on = on;
            std::thread::sleep(Duration::from_secs(1));
        }
    });
}

fn comm_name() -> String {
    std::fs::read_to_string("/proc/self/comm")
        .map(|s| s.trim().replace(['/', ' '], "_"))
        .unwrap_or_else(|_| "owfs".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_are_ordered_and_tight() {
        let mut last = 0;
        for v in [0u64, 1, 7, 8, 9, 15, 16, 17, 100, 1000, 4095, 4096, 1 << 20, 123_456_789, u64::MAX] {
            let b = bucket(v);
            assert!(b < BUCKETS);
            assert!(b >= last, "{v}");
            last = b;
            let lo = bucket_low(b);
            assert!(lo <= v, "{v} {lo}");
            // Within 12.5% of the value (exact below 8).
            assert!(v - lo <= v / 8, "{v} {lo}");
            if b + 1 < BUCKETS {
                assert!(bucket_low(b + 1) > v, "{v}");
            }
        }
    }

    #[test]
    fn timed_adds_almost_nothing_and_passes_through() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        // A future that is pending once, then ready, holding a big buffer
        // (like a nested request state machine).
        struct Big {
            buf: [u8; 4096],
            polled: bool,
        }
        impl Future for Big {
            type Output = u8;
            fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u8> {
                if self.polled {
                    Poll::Ready(self.buf[7])
                } else {
                    self.polled = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        }
        let mut buf = [0u8; 4096];
        buf[7] = 42;
        let inner = std::mem::size_of::<Big>();
        let mut f = Box::pin(timed(Stage::IoDevFlush, Big { buf, polled: false }));
        let outer = std::mem::size_of_val(&*f);
        assert!(outer <= inner + 64, "timed is {outer} bytes around {inner}");
        // Nested, it still grows by a constant, not by doubling.
        let nested = std::mem::size_of_val(&timed(Stage::IoDevFlush, timed(Stage::IoDevFlush, async { 0u8 })));
        assert!(nested <= 160, "{nested}");
        let mut cx = Context::from_waker(Waker::noop());
        assert_eq!(f.as_mut().poll(&mut cx), Poll::Pending);
        assert_eq!(f.as_mut().poll(&mut cx), Poll::Ready(42));
    }

    #[test]
    fn records_only_while_on_and_diffs() {
        // Other tests in this binary don't use lat; still, use deltas.
        let before = snapshot().into_iter().find(|s| s.stage == Stage::IoDevFlush);
        set_enabled(false);
        record(Stage::IoDevFlush, start());
        set_enabled(true);
        for us in [10u64, 20, 30, 40, 1000] {
            record_dur(Stage::IoDevFlush, Duration::from_micros(us));
        }
        set_enabled(false);
        let after = snapshot().into_iter().find(|s| s.stage == Stage::IoDevFlush).unwrap();
        let d = match before {
            Some(b) => after.since(&b),
            None => after,
        };
        assert_eq!(d.count, 5);
        assert_eq!(d.sum_ns, 1_100_000);
        assert_eq!(d.mean_ns(), 220_000);
        let p50 = d.quantile_ns(0.5);
        assert!((26_000..=30_000).contains(&p50), "{p50}");
        assert!(d.quantile_ns(0.999) >= 900_000);
        let j = to_json(&[d]);
        assert!(j.contains("\"io.dev.flush\":{\"n\":5,\"sum\":1100000"), "{j}");
    }
}
