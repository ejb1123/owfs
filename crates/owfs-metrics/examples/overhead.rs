//! Per-update cost of owfs-metrics, single- and multi-threaded, against a
//! plain shared AtomicU64 (what a naive counter costs under contention).
//!
//!   cargo run --release -p owfs-metrics --example overhead

use owfs_metrics::{Counter, Histogram, Timer};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

static C: Counter = Counter::new();
static H: Histogram = Histogram::latency();
static PLAIN: AtomicU64 = AtomicU64::new(0);

const N: u64 = 20_000_000;

fn run(threads: usize, name: &str, f: fn(u64)) {
    let t = Instant::now();
    std::thread::scope(|s| {
        for _ in 0..threads {
            s.spawn(|| {
                for i in 0..N / threads as u64 {
                    f(i)
                }
            });
        }
    });
    let ns = t.elapsed().as_nanos() as f64 / (N as f64 / threads as f64);
    println!("{name:<28} threads={threads:<3} {ns:7.2} ns/update (per thread)");
}

fn main() {
    let cpus = std::thread::available_parallelism().map_or(8, |n| n.get());
    for threads in [1, 8, cpus.min(32)] {
        run(threads, "plain shared AtomicU64", |_| {
            PLAIN.fetch_add(1, Ordering::Relaxed);
        });
        run(threads, "Counter::inc", |_| C.inc());
        run(threads, "Histogram::observe", |i| H.observe(i & 0xffff));
        run(threads, "Timer + observe_since", |_| H.observe_since(Timer::start()));
    }
    assert!(C.get() > 0 && H.count() > 0 && PLAIN.load(Ordering::Relaxed) > 0);
}
