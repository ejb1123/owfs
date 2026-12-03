//! Failpoints for fault-injection tests.
//!
//! Code under test marks interesting points:
//!
//! ```ignore
//! owfs_fault::point_async("chunk.put.after").await?;
//! owfs_fault::point("raft.compact")?;
//! ```
//!
//! Without the `enabled` feature both are empty `#[inline(always)]`
//! functions returning `Ok(())`: release builds carry nothing. With it, a
//! test configures rules (`cfg`) that make a point return an error, sleep,
//! hang, panic or call back into the test harness, optionally only on
//! threads whose name starts with a prefix (in-process test clusters run
//! each node on its own runtime with named threads), only a number of
//! times, or with a probability. See docs/design-chaos.md.

use std::fmt;

/// A failpoint fired with [`Action::Error`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fault(pub &'static str);

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "failpoint {}", self.0)
    }
}

impl std::error::Error for Fault {}

impl From<Fault> for std::io::Error {
    fn from(f: Fault) -> Self {
        std::io::Error::other(f.to_string())
    }
}

#[cfg(not(feature = "enabled"))]
mod imp {
    use super::Fault;

    /// A failpoint in synchronous code (compiled out).
    #[inline(always)]
    pub fn point(_name: &'static str) -> Result<(), Fault> {
        Ok(())
    }

    /// A failpoint in async code (compiled out).
    #[inline(always)]
    pub async fn point_async(_name: &'static str) -> Result<(), Fault> {
        Ok(())
    }

    /// A failpoint that changes behaviour instead of failing (compiled out):
    /// true when a rule fires.
    #[inline(always)]
    pub fn hit(_name: &'static str) -> bool {
        false
    }

    /// Whether failpoints are compiled in.
    pub const ENABLED: bool = false;
}

#[cfg(feature = "enabled")]
mod imp {
    use super::Fault;
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
    use std::time::Duration;

    pub const ENABLED: bool = true;

    /// What a point does when a rule matches.
    #[derive(Clone)]
    pub enum Action {
        /// Return `Err(Fault)`.
        Error,
        /// Sleep, then continue normally.
        Delay(Duration),
        /// Never return (until the rule is removed or replaced).
        Hang,
        /// Panic.
        Panic,
        /// Run the callback (with the point's name), then hang: "crash this
        /// node right here". The callback must not block; the harness cuts
        /// the node's network inside it and tears the node down elsewhere.
        Call(Arc<dyn Fn(&'static str) + Send + Sync>),
    }

    impl fmt::Debug for Action {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Action::Error => write!(f, "Error"),
                Action::Delay(d) => write!(f, "Delay({d:?})"),
                Action::Hang => write!(f, "Hang"),
                Action::Panic => write!(f, "Panic"),
                Action::Call(_) => write!(f, "Call"),
            }
        }
    }
    use std::fmt;

    /// When and where an action fires.
    #[derive(Clone, Debug)]
    pub struct Rule {
        pub action: Action,
        /// Only on threads whose name starts with this.
        pub node: Option<String>,
        /// Let this many matching hits pass first.
        pub skip: u64,
        /// Fire at most this many times (after `skip`).
        pub times: Option<u64>,
        /// Fire with this probability (0..=1) per matching hit.
        pub prob: f64,
    }

    impl Rule {
        pub fn new(action: Action) -> Self {
            Self { action, node: None, skip: 0, times: None, prob: 1.0 }
        }
        pub fn node(mut self, prefix: impl Into<String>) -> Self {
            self.node = Some(prefix.into());
            self
        }
        pub fn skip(mut self, n: u64) -> Self {
            self.skip = n;
            self
        }
        pub fn times(mut self, n: u64) -> Self {
            self.times = Some(n);
            self
        }
        pub fn prob(mut self, p: f64) -> Self {
            self.prob = p;
            self
        }
    }

    struct Entry {
        rule: Rule,
        /// Matching hits so far (thread filter passed).
        matched: u64,
        fired: u64,
        /// Bumped when the rule is replaced or removed: wakes hangs.
        generation: u64,
    }

    #[derive(Default)]
    struct Registry {
        rules: HashMap<&'static str, Entry>,
        /// Hits per point (any thread), configured or not, once tracking is on.
        hits: HashMap<&'static str, u64>,
        generation: u64,
        rng: u64,
    }

    /// Fast path: skip the lock entirely while nothing is configured.
    static ACTIVE: AtomicBool = AtomicBool::new(false);
    static GEN: AtomicU64 = AtomicU64::new(0);

    fn registry() -> MutexGuard<'static, Registry> {
        static R: OnceLock<Mutex<Registry>> = OnceLock::new();
        R.get_or_init(|| Mutex::new(Registry { rng: 0x9E37_79B9_7F4A_7C15, ..Default::default() }))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn notify() -> &'static tokio::sync::Notify {
        static N: OnceLock<tokio::sync::Notify> = OnceLock::new();
        N.get_or_init(tokio::sync::Notify::new)
    }

    fn name_matches(prefix: &Option<String>) -> bool {
        match prefix {
            None => true,
            Some(p) => std::thread::current().name().is_some_and(|n| n.starts_with(p.as_str())),
        }
    }

    /// Decide what `name` does on this hit. `None` = continue normally.
    fn decide(name: &'static str) -> Option<(Action, u64)> {
        if !ACTIVE.load(Ordering::Relaxed) {
            return None;
        }
        let mut r = registry();
        *r.hits.entry(name).or_default() += 1;
        // xorshift64*: deterministic given the seed and the hit order.
        let mut x = r.rng;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        r.rng = x;
        let roll = (x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 11) as f64 / (1u64 << 53) as f64;
        let e = r.rules.get_mut(name)?;
        if !name_matches(&e.rule.node) {
            return None;
        }
        e.matched += 1;
        if e.matched <= e.rule.skip {
            return None;
        }
        if e.rule.times.is_some_and(|t| e.fired >= t) {
            return None;
        }
        if roll >= e.rule.prob {
            return None;
        }
        e.fired += 1;
        Some((e.rule.action.clone(), e.generation))
    }

    fn still_configured(name: &'static str, generation: u64) -> bool {
        registry().rules.get(name).is_some_and(|e| e.generation == generation)
    }

    /// A failpoint in synchronous code. Delays and hangs block the thread.
    pub fn point(name: &'static str) -> Result<(), Fault> {
        let Some((action, generation)) = decide(name) else { return Ok(()) };
        match action {
            Action::Error => Err(Fault(name)),
            Action::Delay(d) => {
                std::thread::sleep(d);
                Ok(())
            }
            Action::Panic => panic!("failpoint {name}"),
            Action::Call(f) => {
                f(name);
                while still_configured(name, generation) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(())
            }
            Action::Hang => {
                while still_configured(name, generation) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(())
            }
        }
    }

    /// A failpoint in async code (tokio). Delays and hangs yield.
    pub async fn point_async(name: &'static str) -> Result<(), Fault> {
        let Some((action, generation)) = decide(name) else { return Ok(()) };
        let hang = || async {
            loop {
                let woken = notify().notified();
                if !still_configured(name, generation) {
                    return;
                }
                // Also poll now and then: a runtime being shut down never
                // gets here again, which is the point of a crash.
                let _ = tokio::time::timeout(Duration::from_millis(50), woken).await;
            }
        };
        match action {
            Action::Error => Err(Fault(name)),
            Action::Delay(d) => {
                tokio::time::sleep(d).await;
                Ok(())
            }
            Action::Panic => panic!("failpoint {name}"),
            Action::Call(f) => {
                f(name);
                hang().await;
                Ok(())
            }
            Action::Hang => {
                hang().await;
                Ok(())
            }
        }
    }

    /// A failpoint that changes behaviour instead of failing ("return an
    /// older version", "drop this write"): true when a rule fires. Any
    /// action counts as firing; `Delay`/`Hang` also wait first.
    pub fn hit(name: &'static str) -> bool {
        let Some((action, generation)) = decide(name) else { return false };
        match action {
            Action::Delay(d) => std::thread::sleep(d),
            Action::Hang => {
                while still_configured(name, generation) {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            _ => {}
        }
        true
    }

    /// Install (or replace) the rule for `name`.
    pub fn cfg(name: &'static str, rule: Rule) {
        let mut r = registry();
        r.generation += 1;
        let generation = r.generation;
        r.rules.insert(name, Entry { rule, matched: 0, fired: 0, generation });
        ACTIVE.store(true, Ordering::Relaxed);
        GEN.store(generation, Ordering::Relaxed);
        drop(r);
        notify().notify_waiters();
    }

    /// Remove the rule for `name`; hung callers continue.
    pub fn remove(name: &'static str) {
        registry().rules.remove(name);
        notify().notify_waiters();
    }

    /// Remove every rule and reset counters.
    pub fn clear() {
        let mut r = registry();
        r.rules.clear();
        r.hits.clear();
        drop(r);
        notify().notify_waiters();
    }

    /// Start counting hits of every point, configured or not.
    pub fn track() {
        ACTIVE.store(true, Ordering::Relaxed);
    }

    /// How often `name` was reached since tracking started (any thread).
    pub fn hits(name: &'static str) -> u64 {
        registry().hits.get(name).copied().unwrap_or(0)
    }

    /// How often `name`'s current rule fired.
    pub fn fired(name: &'static str) -> u64 {
        registry().rules.get(name).map_or(0, |e| e.fired)
    }

    /// Seed the probability RNG (runs reproduce under the same seed and the
    /// same hit order).
    pub fn seed(seed: u64) {
        registry().rng = seed | 1;
    }

    /// The failpoint registry is process-global: tests that configure it
    /// hold this guard for their whole duration (and get a clean registry).
    pub fn serial() -> Serial {
        static M: OnceLock<Mutex<()>> = OnceLock::new();
        let g = M.get_or_init(|| Mutex::new(())).lock().unwrap_or_else(|e| e.into_inner());
        clear();
        Serial(Some(g))
    }

    /// Guard from [`serial`]; clears all rules when dropped.
    pub struct Serial(Option<MutexGuard<'static, ()>>);

    impl Drop for Serial {
        fn drop(&mut self) {
            clear();
            self.0.take();
        }
    }
}

pub use imp::*;

#[cfg(all(test, feature = "enabled"))]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn error_times_skip_and_node_filter() {
        let _g = serial();
        cfg("t.err", Rule::new(Action::Error).skip(1).times(2));
        assert!(point("t.err").is_ok());
        assert_eq!(point("t.err"), Err(Fault("t.err")));
        assert!(point("t.err").is_err());
        assert!(point("t.err").is_ok(), "fired its 2 times");
        assert_eq!(fired("t.err"), 2);

        cfg("t.node", Rule::new(Action::Error).node("cs3"));
        assert!(point("t.node").is_ok(), "test thread isn't cs3");
        let h = std::thread::Builder::new().name("cs3-worker".into()).spawn(|| point("t.node")).unwrap();
        assert!(h.join().unwrap().is_err());
        let h = std::thread::Builder::new().name("cs4-worker".into()).spawn(|| point("t.node")).unwrap();
        assert!(h.join().unwrap().is_ok());
        assert!(point("t.unconfigured").is_ok());
        cfg("t.hit", Rule::new(Action::Error).times(1));
        assert!(hit("t.hit"));
        assert!(!hit("t.hit"));
    }

    #[test]
    fn probability_is_seeded() {
        let _g = serial();
        let run = || {
            seed(42);
            cfg("t.p", Rule::new(Action::Error).prob(0.5));
            (0..64).map(|_| point("t.p").is_err()).collect::<Vec<_>>()
        };
        let (a, b) = (run(), run());
        assert_eq!(a, b);
        let n = a.iter().filter(|x| **x).count();
        assert!((16..48).contains(&n), "{n}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hang_until_removed_and_call() {
        let _g = serial();
        cfg("t.hang", Rule::new(Action::Hang));
        let t = tokio::spawn(point_async("t.hang"));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!t.is_finished());
        remove("t.hang");
        assert!(tokio::time::timeout(Duration::from_secs(2), t).await.unwrap().unwrap().is_ok());

        let called = Arc::new(AtomicUsize::new(0));
        let c = called.clone();
        cfg(
            "t.call",
            Rule::new(Action::Call(Arc::new(move |n| {
                assert_eq!(n, "t.call");
                c.fetch_add(1, Ordering::SeqCst);
            })))
            .times(1),
        );
        let t = tokio::spawn(point_async("t.call"));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(called.load(Ordering::SeqCst), 1);
        assert!(!t.is_finished(), "a crash point never returns while configured");
        assert!(point_async("t.call").await.is_ok(), "times(1)");
        clear();
        assert!(tokio::time::timeout(Duration::from_secs(2), t).await.unwrap().unwrap().is_ok());

        cfg("t.delay", Rule::new(Action::Delay(Duration::from_millis(50))));
        let t0 = std::time::Instant::now();
        point_async("t.delay").await.unwrap();
        assert!(t0.elapsed() >= Duration::from_millis(50));
        track();
        assert!(hits("t.delay") >= 1);
    }
}
