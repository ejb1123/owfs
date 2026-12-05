//! Lock-free Prometheus metrics for owfs. Standard library only, so every
//! crate (including `owfs-blockio` and `owfs-wire`) can use it.
//!
//! ```
//! use owfs_metrics::{Counter, Histogram, Timer};
//! static READS: Counter = Counter::new();
//! static READ_LAT: Histogram = Histogram::latency();
//! owfs_metrics::global().counter("owfs_demo_reads_total", "Reads served", &[], &READS);
//! owfs_metrics::global().histogram("owfs_demo_read_seconds", "Read latency", &[], &READ_LAT);
//!
//! let t = Timer::start();
//! READS.inc();
//! READ_LAT.observe_since(t);
//! assert!(owfs_metrics::render(&[owfs_metrics::global()]).contains("owfs_demo_reads_total 1"));
//! ```
//!
//! Updates are relaxed atomic adds on a per-thread shard (no locks, no
//! allocation). Registration and rendering take a mutex; they happen at
//! start-up and at scrape time. Design and naming conventions:
//! `docs/design-observability.md`.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Instant;

pub mod process;
mod serve;
pub use serve::{open_metrics, serve, textfile, Server, TextFile};

/// `Content-Type` of the Prometheus text exposition format.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Shards per counter / up-down counter / histogram. Threads are spread
/// over them round robin, so busy cores rarely share a cache line. 16: with
/// 8, 32 threads updating one per-I/O record cost 1.4 µs each
/// (benchmarks.md, "Metrics overhead").
pub const SHARDS: usize = 16;

static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static SHARD: Cell<usize> = const { Cell::new(usize::MAX) };
}

#[inline]
fn shard() -> usize {
    SHARD.with(|s| {
        let v = s.get();
        if v != usize::MAX {
            return v;
        }
        let v = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) % SHARDS;
        s.set(v);
        v
    })
}

#[repr(align(64))]
struct Padded(AtomicU64);

// ------------------------------------------------------------ Counter

/// A monotonically increasing count. `inc`/`add` cost one relaxed
/// `fetch_add` on this thread's shard.
pub struct Counter {
    shards: [Padded; SHARDS],
}

impl Counter {
    pub const fn new() -> Self {
        Self { shards: [const { Padded(AtomicU64::new(0)) }; SHARDS] }
    }
    #[inline]
    pub fn inc(&self) {
        self.add(1)
    }
    #[inline]
    pub fn add(&self, n: u64) {
        self.shards[shard()].0.fetch_add(n, Ordering::Relaxed);
    }
    /// Current total (sums the shards; not a hot-path call).
    pub fn get(&self) -> u64 {
        self.shards.iter().map(|s| s.0.load(Ordering::Relaxed)).fold(0u64, u64::wrapping_add)
    }
}

impl Default for Counter {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Counter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Counter({})", self.get())
    }
}

// ------------------------------------------------------------ Gauge

/// A value that goes up and down (queue depth, bytes in use). One atomic,
/// not sharded: use it for values one owner sets, or that change far less
/// often than per I/O. For per-I/O in-flight counts use [`UpDown`].
pub struct Gauge(AtomicI64);

impl Gauge {
    pub const fn new() -> Self {
        Self(AtomicI64::new(0))
    }
    #[inline]
    pub fn set(&self, v: i64) {
        self.0.store(v, Ordering::Relaxed)
    }
    #[inline]
    pub fn add(&self, v: i64) {
        self.0.fetch_add(v, Ordering::Relaxed);
    }
    #[inline]
    pub fn sub(&self, v: i64) {
        self.0.fetch_sub(v, Ordering::Relaxed);
    }
    #[inline]
    pub fn inc(&self) {
        self.add(1)
    }
    #[inline]
    pub fn dec(&self) {
        self.sub(1)
    }
    pub fn get(&self) -> i64 {
        self.0.load(Ordering::Relaxed)
    }
    /// `inc` now, `dec` when the guard drops (in-flight requests).
    #[inline]
    pub fn track(&self) -> GaugeGuard<'_> {
        self.inc();
        GaugeGuard(self)
    }
}

impl Default for Gauge {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for Gauge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Gauge({})", self.get())
    }
}

/// Decrements its gauge on drop. See [`Gauge::track`].
pub struct GaugeGuard<'a>(&'a Gauge);

impl Drop for GaugeGuard<'_> {
    fn drop(&mut self) {
        self.0.dec()
    }
}

// ------------------------------------------------------------ UpDown

/// A sharded count that goes up and down: requests in flight, updated on
/// every I/O from many threads. `inc`/`dec` cost one relaxed `fetch_add` on
/// this thread's shard (a shared [`Gauge`] makes every core fight over one
/// cache line); `get` sums the shards. A request may finish on another
/// thread than it started on, so single shards can go negative; the sum is
/// exact. Exposed as a gauge.
pub struct UpDown {
    shards: [Padded; SHARDS],
}

impl UpDown {
    pub const fn new() -> Self {
        Self { shards: [const { Padded(AtomicU64::new(0)) }; SHARDS] }
    }
    #[inline]
    pub fn add(&self, v: i64) {
        // Two's complement: wrapping adds of the shards sum to the exact value.
        self.shards[shard()].0.fetch_add(v as u64, Ordering::Relaxed);
    }
    #[inline]
    pub fn inc(&self) {
        self.add(1)
    }
    #[inline]
    pub fn dec(&self) {
        self.add(-1)
    }
    /// Current value (sums the shards; not a hot-path call).
    pub fn get(&self) -> i64 {
        self.shards.iter().map(|s| s.0.load(Ordering::Relaxed)).fold(0u64, u64::wrapping_add) as i64
    }
    /// `inc` now, `dec` when the guard drops (in-flight requests).
    #[inline]
    pub fn track(&self) -> UpDownGuard<'_> {
        self.inc();
        UpDownGuard(self)
    }
}

impl Default for UpDown {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for UpDown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "UpDown({})", self.get())
    }
}

/// Decrements its [`UpDown`] on drop. See [`UpDown::track`].
pub struct UpDownGuard<'a>(&'a UpDown);

impl Drop for UpDownGuard<'_> {
    fn drop(&mut self) {
        self.0.dec()
    }
}

// ------------------------------------------------------------ Histogram

/// Raw buckets: bucket `i` holds values `v` with `64 - v.leading_zeros() == i`,
/// that is `v` in `[2^(i-1), 2^i)` (bucket 0 holds 0).
const RAW: usize = 65;

#[repr(align(64))]
struct HistShard {
    buckets: [AtomicU64; RAW],
    sum: AtomicU64,
}

/// A distribution over power-of-two buckets. `observe` costs two relaxed
/// `fetch_add`s on this thread's shard (bucket and sum); the count is the
/// sum of the buckets.
///
/// Values are recorded in a raw unit (nanoseconds for [`Histogram::latency`])
/// and exposed divided by `div` (seconds). Exposed bucket bounds are
/// `2^lo / div ..= 2^hi / div`, plus `+Inf`.
pub struct Histogram {
    shards: [HistShard; SHARDS],
    lo: u8,
    hi: u8,
    div: f64,
}

impl Histogram {
    /// Exposed bounds `2^lo .. 2^hi` raw units, divided by `div`.
    pub const fn with(lo: u8, hi: u8, div: f64) -> Self {
        assert!(lo <= hi && hi < 64);
        Self {
            shards: [const { HistShard { buckets: [const { AtomicU64::new(0) }; RAW], sum: AtomicU64::new(0) } }; SHARDS],
            lo,
            hi,
            div,
        }
    }
    /// Observe nanoseconds, expose seconds: buckets ~1 µs (2^10 ns) to ~69 s (2^36 ns).
    pub const fn latency() -> Self {
        Self::with(10, 36, 1e9)
    }
    /// Observe bytes: buckets 512 B to 64 MiB.
    pub const fn bytes() -> Self {
        Self::with(9, 26, 1.0)
    }
    #[inline]
    pub fn observe(&self, v: u64) {
        let s = &self.shards[shard()];
        s.buckets[(64 - v.leading_zeros()) as usize].fetch_add(1, Ordering::Relaxed);
        s.sum.fetch_add(v, Ordering::Relaxed);
    }
    /// Observe the nanoseconds since `t`.
    #[inline]
    pub fn observe_since(&self, t: Timer) {
        self.observe(t.elapsed_ns())
    }
    pub fn observe_duration(&self, d: std::time::Duration) {
        self.observe(d.as_nanos().min(u64::MAX as u128) as u64)
    }
    /// A consistent-enough copy of the current state (not a hot-path call).
    pub fn snapshot(&self) -> HistogramSnapshot {
        let mut buckets = [0u64; RAW];
        let mut sum = 0u64;
        for s in &self.shards {
            for (b, a) in buckets.iter_mut().zip(&s.buckets) {
                *b = b.wrapping_add(a.load(Ordering::Relaxed));
            }
            sum = sum.wrapping_add(s.sum.load(Ordering::Relaxed));
        }
        HistogramSnapshot { buckets, sum, lo: self.lo, hi: self.hi, div: self.div }
    }
    pub fn count(&self) -> u64 {
        self.snapshot().count()
    }
}

/// A latency histogram (see [`Histogram::latency`]).
impl Default for Histogram {
    fn default() -> Self {
        Self::latency()
    }
}

impl std::fmt::Debug for Histogram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = self.snapshot();
        write!(f, "Histogram(count={}, sum={})", s.count(), s.sum)
    }
}

/// A point-in-time copy of a [`Histogram`].
#[derive(Clone, Debug, PartialEq)]
pub struct HistogramSnapshot {
    buckets: [u64; RAW],
    /// Sum of observed raw values.
    pub sum: u64,
    lo: u8,
    hi: u8,
    div: f64,
}

impl HistogramSnapshot {
    pub fn count(&self) -> u64 {
        self.buckets.iter().fold(0u64, |a, b| a.wrapping_add(*b))
    }
    /// Cumulative `(upper bound in exposed units, count)` pairs, `+Inf` last.
    pub fn cumulative(&self) -> Vec<(f64, u64)> {
        let mut out = Vec::with_capacity((self.hi - self.lo) as usize + 2);
        let mut acc: u64 = self.buckets[..=self.lo as usize].iter().sum();
        out.push(((1u64 << self.lo) as f64 / self.div, acc));
        for i in self.lo as usize + 1..=self.hi as usize {
            acc += self.buckets[i];
            out.push(((1u64 << i) as f64 / self.div, acc));
        }
        out.push((f64::INFINITY, self.count()));
        out
    }
    /// Approximate quantile `q` (0..=1) in exposed units: the upper bound
    /// of the bucket holding it (at most 2x high). None when empty.
    pub fn quantile(&self, q: f64) -> Option<f64> {
        let n = self.count();
        if n == 0 {
            return None;
        }
        let rank = ((q.clamp(0.0, 1.0) * n as f64).ceil() as u64).max(1);
        let mut acc = 0;
        for (i, b) in self.buckets.iter().enumerate() {
            acc += b;
            if acc >= rank {
                return Some(if i == 0 { 0.0 } else { (1u128 << i) as f64 / self.div });
            }
        }
        None
    }
    fn merge(&mut self, o: &HistogramSnapshot) {
        for (a, b) in self.buckets.iter_mut().zip(&o.buckets) {
            *a = a.wrapping_add(*b);
        }
        self.sum = self.sum.wrapping_add(o.sum);
    }
}

/// A start time for latency histograms.
#[derive(Clone, Copy, Debug)]
pub struct Timer(Instant);

impl Timer {
    #[inline]
    pub fn start() -> Self {
        Self(Instant::now())
    }
    #[inline]
    pub fn elapsed_ns(&self) -> u64 {
        self.0.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
    pub fn instant(&self) -> Instant {
        self.0
    }
}

// ------------------------------------------------------------ Family

/// Metrics keyed by a label value created on first use (per route, per
/// volume, per op kind). Lookups take a read lock (uncontended: tens of
/// nanoseconds); only a new key takes the write lock. For the per-I/O hot
/// path, resolve the entry once and keep the `Arc`.
pub struct Family<K, T> {
    map: std::sync::RwLock<std::collections::HashMap<K, Arc<T>>>,
}

impl<K: std::hash::Hash + Eq + Clone, T: Default> Family<K, T> {
    pub fn new() -> Self {
        Self { map: Default::default() }
    }
    /// The entry for `k`, created with `T::default()` if new.
    pub fn get<Q>(&self, k: &Q) -> Arc<T>
    where
        K: std::borrow::Borrow<Q>,
        Q: std::hash::Hash + Eq + ToOwned<Owned = K> + ?Sized,
    {
        if let Some(v) = self.map.read().unwrap_or_else(|e| e.into_inner()).get(k) {
            return v.clone();
        }
        self.map.write().unwrap_or_else(|e| e.into_inner()).entry(k.to_owned()).or_default().clone()
    }
    /// Every entry (scrape time).
    pub fn entries(&self) -> Vec<(K, Arc<T>)> {
        self.map.read().unwrap_or_else(|e| e.into_inner()).iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }
    pub fn remove<Q>(&self, k: &Q)
    where
        K: std::borrow::Borrow<Q>,
        Q: std::hash::Hash + Eq + ?Sized,
    {
        self.map.write().unwrap_or_else(|e| e.into_inner()).remove(k);
    }
}

impl<K: std::hash::Hash + Eq + Clone, T: Default> Default for Family<K, T> {
    fn default() -> Self {
        Self::new()
    }
}

// ------------------------------------------------------------ samples

/// Label pairs, as given to the registration calls.
pub type Labels<'a> = &'a [(&'a str, &'a str)];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Counter,
    Gauge,
    Histogram,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Histogram => "histogram",
        }
    }
}

#[derive(Clone, Debug)]
enum Value {
    Num(f64),
    Hist(Box<HistogramSnapshot>),
}

struct MetricFamily {
    help: String,
    kind: Kind,
    /// Formatted label set (`a="x",b="y"`, no braces) -> value.
    series: BTreeMap<String, Value>,
}

/// Where collectors write their samples at scrape time.
#[derive(Default)]
pub struct Out {
    families: BTreeMap<String, MetricFamily>,
}

impl Out {
    fn put(&mut self, name: &str, help: &str, kind: Kind, labels: String, v: Value) {
        let f = self.families.entry(name.to_string()).or_insert_with(|| MetricFamily {
            help: help.to_string(),
            kind,
            series: BTreeMap::new(),
        });
        if f.kind != kind {
            // A name registered with two types: keep the first, skip the rest.
            return;
        }
        if let Some(old) = f.series.get_mut(&labels) {
            match (old, &v) {
                (Value::Num(a), Value::Num(b)) if kind != Kind::Gauge => {
                    *a += b;
                    return;
                }
                (Value::Hist(a), Value::Hist(b)) => {
                    a.merge(b);
                    return;
                }
                _ => {}
            }
        }
        f.series.insert(labels, v);
    }
    /// A counter value. Series with the same name and labels add up.
    pub fn counter(&mut self, name: &str, help: &str, labels: Labels, v: u64) {
        self.put(name, help, Kind::Counter, fmt_labels(labels), Value::Num(v as f64));
    }
    /// A counter with a fractional value (CPU seconds).
    pub fn counter_f64(&mut self, name: &str, help: &str, labels: Labels, v: f64) {
        self.put(name, help, Kind::Counter, fmt_labels(labels), Value::Num(v));
    }
    /// A gauge value. The same name and labels again: the last one wins.
    pub fn gauge(&mut self, name: &str, help: &str, labels: Labels, v: f64) {
        self.put(name, help, Kind::Gauge, fmt_labels(labels), Value::Num(v));
    }
    pub fn histogram(&mut self, name: &str, help: &str, labels: Labels, h: &Histogram) {
        self.histogram_snapshot(name, help, labels, h.snapshot());
    }
    pub fn histogram_snapshot(&mut self, name: &str, help: &str, labels: Labels, s: HistogramSnapshot) {
        self.put(name, help, Kind::Histogram, fmt_labels(labels), Value::Hist(Box::new(s)));
    }
    fn render(&self, w: &mut String) {
        for (name, f) in &self.families {
            let _ = writeln!(w, "# HELP {name} {}", escape_help(&f.help));
            let _ = writeln!(w, "# TYPE {name} {}", f.kind.as_str());
            for (labels, v) in &f.series {
                match v {
                    Value::Num(x) => {
                        let _ = writeln!(w, "{name}{} {}", braces(labels), fmt_f64(*x));
                    }
                    Value::Hist(h) => {
                        for (le, c) in h.cumulative() {
                            let le = if le.is_infinite() { "+Inf".to_string() } else { fmt_f64(le) };
                            let sep = if labels.is_empty() { "" } else { "," };
                            let _ = writeln!(w, "{name}_bucket{{{labels}{sep}le=\"{le}\"}} {c}");
                        }
                        let _ = writeln!(w, "{name}_sum{} {}", braces(labels), fmt_f64(h.sum as f64 / h.div));
                        let _ = writeln!(w, "{name}_count{} {}", braces(labels), h.count());
                    }
                }
            }
        }
    }
    /// A value already written to this `Out` (tests, the web UI).
    pub fn value(&self, name: &str, labels: Labels) -> Option<f64> {
        match self.families.get(name)?.series.get(&fmt_labels(labels))? {
            Value::Num(x) => Some(*x),
            Value::Hist(h) => Some(h.count() as f64),
        }
    }
    /// Sum of every series of `name` (all label values).
    pub fn total(&self, name: &str) -> f64 {
        self.families.get(name).map_or(0.0, |f| {
            f.series
                .values()
                .map(|v| match v {
                    Value::Num(x) => *x,
                    Value::Hist(h) => h.count() as f64,
                })
                .sum()
        })
    }
}

fn braces(labels: &str) -> String {
    if labels.is_empty() {
        String::new()
    } else {
        format!("{{{labels}}}")
    }
}

fn fmt_labels(labels: Labels) -> String {
    let mut s = String::new();
    for (i, (k, v)) in labels.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(k);
        s.push_str("=\"");
        for c in v.chars() {
            match c {
                '\\' => s.push_str("\\\\"),
                '"' => s.push_str("\\\""),
                '\n' => s.push_str("\\n"),
                c => s.push(c),
            }
        }
        s.push('"');
    }
    s
}

fn escape_help(h: &str) -> String {
    h.replace('\\', "\\\\").replace('\n', "\\n")
}

fn fmt_f64(x: f64) -> String {
    if x.is_nan() {
        "NaN".into()
    } else if x.is_infinite() {
        if x > 0.0 { "+Inf".into() } else { "-Inf".into() }
    } else if x.fract() == 0.0 && x.abs() < 1e15 {
        format!("{}", x as i64)
    } else {
        format!("{x:e}")
    }
}

// ------------------------------------------------------------ Registry

type Collector = Box<dyn Fn(&mut Out) + Send + Sync>;

struct Inner {
    next: AtomicU64,
    collectors: Mutex<Vec<(u64, Arc<Collector>)>>,
}

/// A set of metrics rendered together. Cheap to clone (shared).
#[derive(Clone)]
pub struct Registry(Arc<Inner>);

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

/// Keeps a collector registered; dropping it unregisters the collector.
#[must_use = "dropping a Registration unregisters its metrics"]
pub struct Registration {
    reg: Weak<Inner>,
    id: u64,
}

impl Registration {
    /// Keep the collector registered for the life of the registry.
    pub fn forever(self) {
        std::mem::forget(self)
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if let Some(r) = self.reg.upgrade() {
            r.collectors.lock().unwrap_or_else(|e| e.into_inner()).retain(|(id, _)| *id != self.id);
        }
    }
}

fn owned_labels(labels: Labels) -> Vec<(String, String)> {
    labels.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

fn borrow_labels(l: &[(String, String)]) -> Vec<(&str, &str)> {
    l.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect()
}

impl Registry {
    pub fn new() -> Self {
        Self(Arc::new(Inner { next: AtomicU64::new(1), collectors: Mutex::new(Vec::new()) }))
    }

    /// Run `f` at every scrape to produce samples (values computed on
    /// demand: queue depths, Raft state, per-volume series).
    pub fn collect(&self, f: impl Fn(&mut Out) + Send + Sync + 'static) -> Registration {
        let id = self.0.next.fetch_add(1, Ordering::Relaxed);
        self.0.collectors.lock().unwrap_or_else(|e| e.into_inner()).push((id, Arc::new(Box::new(f))));
        Registration { reg: Arc::downgrade(&self.0), id }
    }

    /// Register a static counter for good.
    pub fn counter(&self, name: &str, help: &str, labels: Labels, c: &'static Counter) {
        let (name, help, labels) = (name.to_string(), help.to_string(), owned_labels(labels));
        self.collect(move |o| o.counter(&name, &help, &borrow_labels(&labels), c.get())).forever();
    }
    /// Register a static gauge for good.
    pub fn gauge(&self, name: &str, help: &str, labels: Labels, g: &'static Gauge) {
        let (name, help, labels) = (name.to_string(), help.to_string(), owned_labels(labels));
        self.collect(move |o| o.gauge(&name, &help, &borrow_labels(&labels), g.get() as f64)).forever();
    }
    /// Register a static histogram for good.
    pub fn histogram(&self, name: &str, help: &str, labels: Labels, h: &'static Histogram) {
        let (name, help, labels) = (name.to_string(), help.to_string(), owned_labels(labels));
        self.collect(move |o| o.histogram(&name, &help, &borrow_labels(&labels), h)).forever();
    }

    /// Run every collector.
    pub fn gather_into(&self, out: &mut Out) {
        // Clone the list so collectors may (un)register without deadlock.
        let cs: Vec<Arc<Collector>> =
            self.0.collectors.lock().unwrap_or_else(|e| e.into_inner()).iter().map(|(_, c)| c.clone()).collect();
        for c in cs {
            c(out);
        }
    }

    pub fn gather(&self) -> Out {
        let mut o = Out::default();
        self.gather_into(&mut o);
        o
    }

    pub fn len(&self) -> usize {
        self.0.collectors.lock().unwrap_or_else(|e| e.into_inner()).len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Process-wide metrics (library code: wire, RDMA, block I/O, process).
pub fn global() -> &'static Registry {
    static G: OnceLock<Registry> = OnceLock::new();
    G.get_or_init(Registry::new)
}

/// Render the given registries as one Prometheus text page. Series with the
/// same name are grouped; equal name+labels add up (counters, histograms).
pub fn render(regs: &[&Registry]) -> String {
    let mut o = Out::default();
    for r in regs {
        r.gather_into(&mut o);
    }
    let mut s = String::with_capacity(4096);
    o.render(&mut s);
    s
}

/// `render(&[global(), reg])` with the process metrics included: what each
/// daemon's `/metrics` returns.
pub fn render_with_global(reg: &Registry) -> String {
    process::register();
    render(&[global(), reg])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn up_down_sums_exactly_across_threads() {
        static U: UpDown = UpDown::new();
        // Up on some threads, down on others: shards go negative, the sum
        // doesn't.
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| (0..10_000).for_each(|_| U.inc()));
            }
        });
        assert_eq!(U.get(), 80_000);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| (0..19_999).for_each(|_| U.dec()));
            }
        });
        assert_eq!(U.get(), 4);
        {
            let _g = U.track();
            assert_eq!(U.get(), 5);
        }
        U.add(-10);
        assert_eq!(U.get(), -6);
    }

    #[test]
    fn counter_shards_sum() {
        static C: Counter = Counter::new();
        let hs: Vec<_> = (0..16)
            .map(|_| {
                std::thread::spawn(|| {
                    for _ in 0..10_000 {
                        C.inc()
                    }
                })
            })
            .collect();
        hs.into_iter().for_each(|h| h.join().unwrap());
        C.add(5);
        assert_eq!(C.get(), 160_005);
    }

    #[test]
    fn histogram_buckets() {
        let h = Histogram::with(2, 4, 1.0); // le 4, 8, 16, +Inf
        for v in [0, 1, 3, 4, 7, 8, 16, 100] {
            h.observe(v);
        }
        let s = h.snapshot();
        assert_eq!(s.count(), 8);
        assert_eq!(s.sum, 139);
        // <=4 holds 0,1,3 (4 is in [4,8) -> le 8).
        assert_eq!(s.cumulative(), vec![(4.0, 3), (8.0, 5), (16.0, 6), (f64::INFINITY, 8)]);
        assert_eq!(s.quantile(0.5), Some(8.0));
        assert_eq!(s.quantile(1.0), Some(128.0));
        assert_eq!(Histogram::latency().snapshot().quantile(0.5), None);
    }

    #[test]
    fn render_format() {
        let r = Registry::new();
        static C: Counter = Counter::new();
        static G: Gauge = Gauge::new();
        static H: Histogram = Histogram::with(10, 11, 1e9);
        r.counter("owfs_t_ops_total", "Ops", &[("op", "read")], &C);
        r.counter("owfs_t_ops_total", "Ops", &[("op", "wr\"ite")], &C);
        r.gauge("owfs_t_depth", "Depth", &[], &G);
        r.histogram("owfs_t_seconds", "Lat", &[("op", "x")], &H);
        C.add(3);
        G.set(-2);
        H.observe(1500);
        let text = render(&[&r]);
        let want = "\
# HELP owfs_t_depth Depth
# TYPE owfs_t_depth gauge
owfs_t_depth -2
# HELP owfs_t_ops_total Ops
# TYPE owfs_t_ops_total counter
owfs_t_ops_total{op=\"read\"} 3
owfs_t_ops_total{op=\"wr\\\"ite\"} 3
# HELP owfs_t_seconds Lat
# TYPE owfs_t_seconds histogram
owfs_t_seconds_bucket{op=\"x\",le=\"1.024e-6\"} 0
owfs_t_seconds_bucket{op=\"x\",le=\"2.048e-6\"} 1
owfs_t_seconds_bucket{op=\"x\",le=\"+Inf\"} 1
owfs_t_seconds_sum{op=\"x\"} 1.5e-6
owfs_t_seconds_count{op=\"x\"} 1
";
        assert_eq!(text, want);
    }

    #[test]
    fn same_series_add_up_and_registration_drops() {
        let r = Registry::new();
        let a = r.collect(|o| o.counter("x_total", "x", &[("n", "1")], 2));
        let _b = r.collect(|o| o.counter("x_total", "x", &[("n", "1")], 3));
        let _g1 = r.collect(|o| o.gauge("g", "g", &[], 1.0));
        let _g2 = r.collect(|o| o.gauge("g", "g", &[], 7.0));
        let o = r.gather();
        assert_eq!(o.value("x_total", &[("n", "1")]), Some(5.0));
        assert_eq!(o.value("g", &[]), Some(7.0));
        drop(a);
        assert_eq!(r.gather().value("x_total", &[("n", "1")]), Some(3.0));
        assert_eq!(r.len(), 3);
    }

    #[test]
    fn family() {
        let f: Family<String, Counter> = Family::new();
        f.get("a").inc();
        f.get("a").inc();
        f.get("b").add(5);
        let mut e: Vec<_> = f.entries().into_iter().map(|(k, v)| (k, v.get())).collect();
        e.sort();
        assert_eq!(e, vec![("a".to_string(), 2), ("b".to_string(), 5)]);
        f.remove("a");
        assert_eq!(f.entries().len(), 1);
    }

    #[test]
    fn gauge_guard() {
        let g = Gauge::new();
        {
            let _a = g.track();
            let _b = g.track();
            assert_eq!(g.get(), 2);
        }
        assert_eq!(g.get(), 0);
    }

    #[test]
    fn type_conflict_keeps_first() {
        let r = Registry::new();
        let _a = r.collect(|o| o.counter("dup", "d", &[], 1));
        let _b = r.collect(|o| o.gauge("dup", "d", &[("x", "y")], 1.0));
        let t = render(&[&r]);
        assert!(t.contains("# TYPE dup counter"));
        assert!(!t.contains("x=\"y\""));
    }
}
