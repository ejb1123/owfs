//! Concurrent clients on a block volume, recording a history for
//! [`crate::check`].
//!
//! One writer process holds the volume's session; `workers` tasks on it
//! write, read and flush. Worker `w` owns blocks `b ≡ w (mod workers)` and
//! writes each one at a time, so a block's versions are totally ordered.
//! Reader processes open their own (non-writer) sessions. A writer crash
//! (from the nemesis) kills the writer process mid-flight; a new one takes
//! over with a new session id.

use crate::check::{decode, encode, History, Op, Outcome, BLOCK};
use crate::process::Process;
use owfs_volume::session::{Session, RENEW_EVERY};
use owfs_volume::volume::Volumes;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Clone, Debug)]
pub struct WorkloadConfig {
    /// Id written into every block (several volumes can share a history).
    pub vol: u32,
    pub name: String,
    /// Blocks used (the volume must be at least this big).
    pub blocks: u64,
    pub workers: usize,
    pub readers: usize,
    /// Per write: probability of FUA; of WRITE_ZEROES instead of data.
    pub fua: f64,
    pub zero: f64,
    /// Per op: probability of a flush; of a read (else a write).
    pub flush: f64,
    pub read: f64,
    /// Ops slower than this are abandoned (recorded as unknown).
    pub op_timeout: Duration,
    pub seed: u64,
}

impl Default for WorkloadConfig {
    fn default() -> Self {
        Self {
            vol: 1,
            name: "v".into(),
            blocks: 256,
            workers: 4,
            readers: 1,
            fua: 0.1,
            zero: 0.03,
            flush: 0.1,
            read: 0.3,
            op_timeout: Duration::from_secs(90),
            seed: 1,
        }
    }
}

/// Deterministic per-task RNG (xorshift64*).
#[derive(Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    #[allow(clippy::should_implement_trait)] // an infinite PRNG, not an Iterator
    pub fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    pub fn f64(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    pub fn range(&mut self, lo: Duration, hi: Duration) -> Duration {
        lo + Duration::from_micros(self.below((hi - lo).as_micros() as u64 + 1))
    }
}

/// Handle to a running workload.
pub struct Workload {
    stop: Arc<AtomicBool>,
    crash: mpsc::UnboundedSender<()>,
    task: tokio::task::JoinHandle<()>,
}

struct Shared {
    cfg: WorkloadConfig,
    meta: String,
    history: Arc<History>,
    /// Next version per block (survives writer crashes).
    versions: Mutex<Vec<u64>>,
    stop: Arc<AtomicBool>,
    sessions: AtomicU32,
}

impl Workload {
    /// Start against the cluster at `meta` (comma-separated URLs). The
    /// volume must exist.
    pub fn start(meta: String, cfg: WorkloadConfig, history: Arc<History>) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let (crash, crash_rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            versions: Mutex::new(vec![0; cfg.blocks as usize]),
            cfg,
            meta,
            history,
            stop: stop.clone(),
            sessions: AtomicU32::new(1),
        });
        let task = tokio::spawn(supervise(shared, crash_rx));
        Self { stop, crash, task }
    }

    /// Crash the writer process now (a new one takes over).
    pub fn crash_writer(&self) {
        let _ = self.crash.send(());
    }

    /// Stop all clients (in-flight ops finish or time out) and wait.
    pub async fn stop(self) {
        self.stop.store(true, Ordering::Release);
        drop(self.crash);
        let _ = self.task.await;
    }
}

async fn supervise(sh: Arc<Shared>, mut crash: mpsc::UnboundedReceiver<()>) {
    let mut readers = Vec::new();
    for r in 0..sh.cfg.readers {
        let p = Process::start(&format!("reader{r}."));
        let sh2 = sh.clone();
        let id = sh.sessions.fetch_add(1, Ordering::Relaxed);
        p.spawn(move || reader(sh2, id, r));
        readers.push(p);
    }
    let mut gen = 0;
    loop {
        let id = sh.sessions.fetch_add(1, Ordering::Relaxed);
        let p = Process::start(&format!("writer{gen}."));
        gen += 1;
        let (done_tx, mut done_rx) = mpsc::unbounded_channel::<()>();
        let sh2 = sh.clone();
        p.spawn(move || writer(sh2, id, done_tx));
        tokio::select! {
            c = crash.recv() => {
                if c.is_none() {
                    // Stopping: let the writer finish.
                    while done_rx.recv().await.is_some() {}
                    break;
                }
                let i = sh.history.invoke(sh.cfg.vol, id, true, Op::Crash);
                p.crash();
                sh.history.complete(i, Outcome::Ok, None, None);
            }
            _ = done_rx.recv() => break,
        }
        if sh.stop.load(Ordering::Acquire) {
            break;
        }
    }
    drop(readers); // they exit on `stop`
}

async fn open(sh: &Shared) -> Session {
    loop {
        let r = async {
            let vols = Volumes::connect(&sh.meta).await.map_err(|e| e.to_string())?;
            Session::open(&vols, &sh.cfg.name, 64).await.map_err(|e| e.to_string())
        }
        .await;
        match r {
            Ok(s) => return s,
            Err(e) => {
                tracing::warn!(error = %e, "workload: open failed; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

async fn writer(sh: Arc<Shared>, id: u32, done: mpsc::UnboundedSender<()>) {
    let s = Arc::new(open(&sh).await);
    let t = s.clone();
    let ticker = tokio::task::spawn_local(async move {
        loop {
            tokio::time::sleep(RENEW_EVERY).await;
            t.tick().await;
        }
    });
    let mut workers = Vec::new();
    for w in 0..sh.cfg.workers {
        let (sh, s, done) = (sh.clone(), s.clone(), done.clone());
        workers.push(tokio::task::spawn_local(async move {
            worker(&sh, &s, id, w).await;
            drop(done);
        }));
    }
    for w in workers {
        let _ = w.await;
    }
    ticker.abort();
    s.close().await;
    drop(done);
}

async fn timed<T, E: std::fmt::Display>(
    d: Duration,
    f: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, String> {
    match tokio::time::timeout(d, f).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("timed out".into()),
    }
}

async fn worker(sh: &Shared, s: &Session, id: u32, w: usize) {
    let cfg = &sh.cfg;
    let h = &sh.history;
    let mut rng = Rng::new(cfg.seed ^ ((id as u64) << 32) ^ w as u64);
    let owned: Vec<u64> = (0..cfg.blocks).filter(|b| *b as usize % cfg.workers == w).collect();
    while !sh.stop.load(Ordering::Acquire) {
        let roll = rng.f64();
        if roll < cfg.flush {
            let i = h.invoke(cfg.vol, id, true, Op::Flush);
            match timed(cfg.op_timeout, s.flush()).await {
                Ok(()) => h.complete(i, Outcome::Ok, None, None),
                Err(e) => h.complete(i, Outcome::Info, Some(e), None),
            }
        } else if roll < cfg.flush + cfg.read {
            let b = rng.below(cfg.blocks);
            read_one(sh, s, id, true, b).await;
        } else if !owned.is_empty() {
            let b = owned[rng.below(owned.len() as u64) as usize];
            let version = {
                let mut v = sh.versions.lock().unwrap();
                v[b as usize] += 1;
                v[b as usize]
            };
            let fua = rng.f64() < cfg.fua;
            let zero = rng.f64() < cfg.zero;
            let i = h.invoke(cfg.vol, id, true, Op::Write { block: b, version, fua, zero });
            let off = b * BLOCK as u64;
            let r = if zero {
                timed(cfg.op_timeout, s.zero(off, BLOCK as u64, fua)).await
            } else {
                timed(cfg.op_timeout, s.write(off, &encode(cfg.vol, b, version, id), fua)).await
            };
            match r {
                Ok(()) => h.complete(i, Outcome::Ok, None, None),
                Err(e) => h.complete(i, Outcome::Info, Some(e), None),
            }
        }
        tokio::task::yield_now().await;
    }
}

async fn read_one(sh: &Shared, s: &Session, id: u32, writer: bool, b: u64) {
    let (cfg, h) = (&sh.cfg, &sh.history);
    let i = h.invoke(cfg.vol, id, writer, Op::Read { block: b, seen: None });
    match timed(cfg.op_timeout, s.read(b * BLOCK as u64, BLOCK as u64)).await {
        Ok(d) => h.complete(i, Outcome::Ok, None, Some(decode(cfg.vol, b, &d))),
        Err(e) => h.complete(i, Outcome::Info, Some(e), None),
    }
}

async fn reader(sh: Arc<Shared>, id: u32, r: usize) {
    let s = open(&sh).await;
    let mut rng = Rng::new(sh.cfg.seed ^ 0xabcd ^ r as u64);
    while !sh.stop.load(Ordering::Acquire) {
        s.refresh_if_due().await;
        let b = rng.below(sh.cfg.blocks);
        read_one(&sh, &s, id, false, b).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// After the run: read every block through a fresh session (as a reader,
/// so only the durability floor applies). Records into the history.
/// Returns blocks it could not read.
pub async fn final_read(meta: &str, cfg: &WorkloadConfig, history: &History) -> Vec<u64> {
    let vols = Volumes::connect(meta).await.expect("connect for the final read");
    let s = Session::open(&vols, &cfg.name, 64).await.expect("open for the final read");
    let id = u32::MAX - 1;
    let mut unreadable = Vec::new();
    for b in 0..cfg.blocks {
        let i = history.invoke(cfg.vol, id, false, Op::Read { block: b, seen: None });
        match timed(cfg.op_timeout, s.read(b * BLOCK as u64, BLOCK as u64)).await {
            Ok(d) => {
                history.complete(i, Outcome::Ok, None, Some(decode(cfg.vol, b, &d)));
            }
            Err(e) => {
                history.complete(i, Outcome::Info, Some(e), None);
                unreadable.push(b);
            }
        }
    }
    s.close().await;
    unreadable
}
