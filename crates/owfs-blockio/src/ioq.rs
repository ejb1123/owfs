//! Submission/completion I/O queues and the driver thread that owns them.
//!
//! This is the same model as io_uring and SPDK: put many ops on a submission
//! queue, collect results from a completion queue later, and let one
//! dedicated thread drive the device. The storage engine only sees
//! `IoEngine` (async read/write/flush), so backends are interchangeable:
//!
//! - `ThreadPoolQueue`: portable (macOS dev), worker threads doing pread/pwrite
//! - `UringQueue`: Linux io_uring, batched submission, no syscall per op
//! - later `SpdkQueue`: user-space NVMe driver, pure polling
//!
//! Buffers are *owned* by an in-flight op and handed back on completion. With
//! io_uring the kernel writes into our memory after `submit` returns, so a
//! borrowed slice could be freed or reused mid-I/O.
//!
//! Flush semantics: a flush makes durable every write that *completed* before
//! the flush was submitted. It doesn't order against writes still in flight
//! (same as fsync and NVMe FLUSH).

use crate::blockdev::{check_aligned, AlignedBuf, BlockDevice, FileDevice};
use std::collections::{HashMap, VecDeque};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use owfs_core::lat::{self, Stage, Stamp};
use tokio::sync::oneshot;

pub enum Op {
    Read { off: u64, buf: AlignedBuf },
    Write { off: u64, buf: AlignedBuf },
    Flush,
}

pub struct Completion {
    pub tag: u64,
    /// The op's buffer, returned to the caller (None for Flush).
    pub buf: Option<AlignedBuf>,
    pub result: io::Result<()>,
}

pub trait IoQueue: Send {
    fn name(&self) -> &'static str;
    /// Max ops in flight at once. The driver never exceeds it.
    fn capacity(&self) -> usize;
    fn inflight(&self) -> usize;
    /// Queue an op. It may not reach the device until the next `poll`.
    fn submit(&mut self, tag: u64, op: Op) -> io::Result<()>;
    /// Issue queued ops and append completions to `out`, blocking until at
    /// least `min` have arrived (`min = 0` never blocks).
    fn poll(&mut self, out: &mut Vec<Completion>, min: usize) -> io::Result<()>;
    /// Block until a completion arrives or the eventfd `bell` is written
    /// (new requests). Returns false if this queue can't wait on a bell.
    fn wait_or_bell(&mut self, _out: &mut Vec<Completion>, _bell: i32) -> io::Result<bool> {
        Ok(false)
    }
}

// ---------------------------------------------------------------- thread pool

pub struct ThreadPoolQueue {
    jobs: Option<mpsc::Sender<(u64, Op)>>,
    done: mpsc::Receiver<Completion>,
    workers: Vec<JoinHandle<()>>,
    inflight: usize,
    capacity: usize,
}

impl ThreadPoolQueue {
    pub fn new(dev: Arc<dyn BlockDevice>, threads: usize) -> Self {
        let (jobs_tx, jobs_rx) = mpsc::channel::<(u64, Op)>();
        let (done_tx, done) = mpsc::channel();
        let jobs_rx = Arc::new(Mutex::new(jobs_rx));
        let workers = (0..threads.max(1))
            .map(|i| {
                let (dev, jobs_rx, done_tx) = (dev.clone(), jobs_rx.clone(), done_tx.clone());
                std::thread::Builder::new()
                    .name(format!("owfs-io-{i}"))
                    .spawn(move || loop {
                        let job = jobs_rx.lock().unwrap().recv();
                        let Ok((tag, op)) = job else { break };
                        if done_tx.send(execute(&*dev, tag, op)).is_err() {
                            break;
                        }
                    })
                    .expect("spawn io worker")
            })
            .collect();
        Self { jobs: Some(jobs_tx), done, workers, inflight: 0, capacity: threads.max(1) * 4 }
    }
}

fn execute(dev: &dyn BlockDevice, tag: u64, op: Op) -> Completion {
    match op {
        Op::Read { off, mut buf } => {
            let result = dev.read_at(&mut buf, off);
            Completion { tag, buf: Some(buf), result }
        }
        Op::Write { off, buf } => {
            let result = dev.write_at(&buf, off);
            Completion { tag, buf: Some(buf), result }
        }
        Op::Flush => Completion { tag, buf: None, result: dev.flush() },
    }
}

impl IoQueue for ThreadPoolQueue {
    fn name(&self) -> &'static str {
        "threads"
    }
    fn capacity(&self) -> usize {
        self.capacity
    }
    fn inflight(&self) -> usize {
        self.inflight
    }

    fn submit(&mut self, tag: u64, op: Op) -> io::Result<()> {
        self.jobs
            .as_ref()
            .expect("queue open")
            .send((tag, op))
            .map_err(|_| io::Error::other("io workers exited"))?;
        self.inflight += 1;
        Ok(())
    }

    fn poll(&mut self, out: &mut Vec<Completion>, min: usize) -> io::Result<()> {
        let mut got = 0;
        loop {
            let c = if got < min {
                self.done.recv().map_err(|_| io::Error::other("io workers exited"))?
            } else {
                match self.done.try_recv() {
                    Ok(c) => c,
                    Err(mpsc::TryRecvError::Empty) => return Ok(()),
                    Err(mpsc::TryRecvError::Disconnected) => {
                        return Err(io::Error::other("io workers exited"))
                    }
                }
            };
            out.push(c);
            got += 1;
            self.inflight -= 1;
        }
    }
}

impl Drop for ThreadPoolQueue {
    fn drop(&mut self) {
        self.jobs.take(); // workers see a closed channel and exit
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
    }
}

// ------------------------------------------------------------------- io_uring

#[cfg(target_os = "linux")]
pub use uring::UringQueue;

#[cfg(target_os = "linux")]
mod uring {
    use super::*;
    use io_uring::{opcode, types, IoUring};
    use std::os::fd::{AsRawFd, RawFd};

    struct Slot {
        tag: u64,
        buf: Option<AlignedBuf>,
        expect: usize,
    }

    /// user_data of the doorbell read (never a slot index).
    const BELL: u64 = u64::MAX;

    pub struct UringQueue {
        ring: IoUring,
        fd: RawFd,
        _dev: Arc<FileDevice>, // keeps the fd open while the ring uses it
        slots: Vec<Option<Slot>>,
        free: Vec<usize>,
        inflight: usize,
        /// A read of the doorbell eventfd is outstanding (into `bell_buf`).
        bell_armed: bool,
        bell_buf: Box<[u8; 8]>,
    }

    impl UringQueue {
        /// Fails with ENOSYS/EPERM where io_uring is unavailable or blocked
        /// (old kernels, some container seccomp profiles).
        pub fn new(dev: Arc<FileDevice>, depth: u32) -> io::Result<Self> {
            // One extra entry for the doorbell read.
            let ring = IoUring::new(depth + 1)?;
            let fd = dev.as_raw_fd();
            let n = depth as usize;
            Ok(Self {
                ring,
                fd,
                _dev: dev,
                slots: (0..n).map(|_| None).collect(),
                free: (0..n).rev().collect(),
                inflight: 0,
                bell_armed: false,
                bell_buf: Box::new([0; 8]),
            })
        }
    }

    impl IoQueue for UringQueue {
        fn name(&self) -> &'static str {
            "io_uring"
        }
        fn capacity(&self) -> usize {
            self.slots.len()
        }
        fn inflight(&self) -> usize {
            self.inflight
        }

        fn submit(&mut self, tag: u64, op: Op) -> io::Result<()> {
            let idx = self.free.pop().ok_or_else(|| io::Error::other("io_uring queue full"))?;
            let fd = types::Fd(self.fd);
            // The AlignedBuf's heap allocation doesn't move when the struct
            // moves into `slots`, so the pointer stays valid until completion.
            let (sqe, slot) = match op {
                Op::Read { off, mut buf } => {
                    let e = opcode::Read::new(fd, buf.as_mut_ptr(), buf.len() as u32).offset(off).build();
                    (e, Slot { tag, expect: buf.len(), buf: Some(buf) })
                }
                Op::Write { off, buf } => {
                    let e = opcode::Write::new(fd, buf.as_ptr(), buf.len() as u32).offset(off).build();
                    (e, Slot { tag, expect: buf.len(), buf: Some(buf) })
                }
                Op::Flush => {
                    let e = opcode::Fsync::new(fd).flags(types::FsyncFlags::DATASYNC).build();
                    (e, Slot { tag, expect: 0, buf: None })
                }
            };
            self.slots[idx] = Some(slot);
            let sqe = sqe.user_data(idx as u64);
            // SAFETY: the buffer referenced by `sqe` is owned by `slots[idx]`
            // and is only released after its completion is reaped.
            unsafe {
                while self.ring.submission().push(&sqe).is_err() {
                    self.ring.submit()?; // SQ full: hand what we have to the kernel
                }
            }
            self.inflight += 1;
            Ok(())
        }

        fn poll(&mut self, out: &mut Vec<Completion>, min: usize) -> io::Result<()> {
            let mut got = 0;
            loop {
                let want = min.saturating_sub(got);
                // One syscall both submits pending SQEs and (optionally) waits.
                match self.ring.submit_and_wait(want) {
                    Ok(_) => {}
                    Err(e) if e.raw_os_error() == Some(libc::EINTR) => continue,
                    Err(e) => return Err(e),
                }
                for cqe in self.ring.completion() {
                    if cqe.user_data() == BELL {
                        self.bell_armed = false; // rung (or failed): re-armed on the next wait
                        continue;
                    }
                    let idx = cqe.user_data() as usize;
                    let slot = self.slots[idx].take().expect("completion for live slot");
                    self.free.push(idx);
                    self.inflight -= 1;
                    let res = cqe.result();
                    let result = if res < 0 {
                        Err(io::Error::from_raw_os_error(-res))
                    } else if res as usize != slot.expect {
                        Err(io::Error::new(io::ErrorKind::UnexpectedEof, format!("short I/O: {res} of {}", slot.expect)))
                    } else {
                        Ok(())
                    };
                    out.push(Completion { tag: slot.tag, buf: slot.buf, result });
                    got += 1;
                }
                if got >= min {
                    return Ok(());
                }
            }
        }

        fn wait_or_bell(&mut self, out: &mut Vec<Completion>, bell: i32) -> io::Result<bool> {
            if !self.bell_armed {
                let sqe = opcode::Read::new(types::Fd(bell), self.bell_buf.as_mut_ptr(), 8).build().user_data(BELL);
                // SAFETY: `bell_buf` is heap-allocated, owned by the queue,
                // and lives until the read completes (or the ring is dropped).
                unsafe {
                    while self.ring.submission().push(&sqe).is_err() {
                        self.ring.submit()?;
                    }
                }
                self.bell_armed = true;
            }
            let before = out.len();
            loop {
                match self.ring.submit_and_wait(1) {
                    Ok(_) => {}
                    Err(e) if e.raw_os_error() == Some(libc::EINTR) => continue,
                    Err(e) => return Err(e),
                }
                let rung = {
                    let was = self.bell_armed;
                    self.poll(out, 0)?;
                    was && !self.bell_armed
                };
                if rung || out.len() > before {
                    return Ok(true);
                }
            }
        }
    }
}

// ------------------------------------------------------------ direct reads

/// Reads in flight on the direct ring.
#[cfg(target_os = "linux")]
const DIRECT_DEPTH: u32 = 256;

#[cfg(target_os = "linux")]
mod direct {
    //! Reads submitted by the task that wants them, on a ring of their own,
    //! instead of handed to the driver thread and back (two thread
    //! switches per read). Tokio watches the ring's own fd (readable while
    //! completions are waiting; no extra eventfd); a reaper task completes
    //! the waiting reads. The
    //! submitter also takes completions already posted (reads the kernel
    //! finished during submission complete with no hand-off at all).
    //! Writes and flushes stay with the driver (group commit).
    use super::*;
    use io_uring::{opcode, types, IoUring};
    use std::os::fd::AsRawFd;
    use tokio::io::unix::AsyncFd;

    type Waiter = oneshot::Sender<io::Result<AlignedBuf>>;

    struct Ring {
        ring: IoUring,
        /// Buffer (owned until the kernel is done with it) and waiter per slot.
        slots: Vec<Option<(AlignedBuf, usize, Waiter, Instant)>>,
        free: Vec<usize>,
    }

    impl Drop for Ring {
        fn drop(&mut self) {
            // Reads still in the kernel (their requester gave up) write into
            // buffers we own: wait for them before anything is freed.
            while self.slots.iter().any(|s| s.is_some()) {
                if self.ring.submit_and_wait(1).is_err() {
                    break;
                }
                let done: Vec<u64> = self.ring.completion().map(|c| c.user_data()).collect();
                for idx in done {
                    if let Some(s) = self.slots.get_mut(idx as usize) {
                        s.take();
                    }
                }
            }
        }
    }

    pub struct DirectReads {
        /// None once shut down (taken and torn down synchronously).
        ring: std::sync::Mutex<Option<Ring>>,
        fd: i32,
        /// Released at shutdown, so the device closes when the engine drops.
        dev: std::sync::Mutex<Option<Arc<FileDevice>>>,
        /// The ring's fd, watched for completions (valid while `ring` is).
        ring_fd: i32,
        /// Wakes the reaper at shutdown.
        stop: tokio::sync::Notify,
        stats: Arc<IoStats>,
        limit: tokio::sync::Semaphore,
        reaper: std::sync::OnceLock<()>,
        closed: std::sync::atomic::AtomicBool,
    }

    impl DirectReads {
        pub fn new(dev: Arc<FileDevice>, depth: u32, stats: Arc<IoStats>) -> io::Result<Arc<Self>> {
            let ring = IoUring::new(depth)?;
            let ring_fd = ring.as_raw_fd();
            let n = depth as usize;
            Ok(Arc::new(Self {
                ring: std::sync::Mutex::new(Some(Ring { ring, slots: (0..n).map(|_| None).collect(), free: (0..n).rev().collect() })),
                fd: dev.as_raw_fd(),
                dev: std::sync::Mutex::new(Some(dev)),
                ring_fd,
                stop: tokio::sync::Notify::new(),
                stats,
                limit: tokio::sync::Semaphore::new(n),
                reaper: std::sync::OnceLock::new(),
                closed: Default::default(),
            }))
        }

        pub async fn read(self: &Arc<Self>, off: u64, mut buf: AlignedBuf) -> io::Result<AlignedBuf> {
            self.reaper.get_or_init(|| {
                tokio::spawn(self.clone().reap());
            });
            self.limit.acquire().await.map_err(|_| stopped())?.forget();
            let (tx, rx) = oneshot::channel();
            {
                let mut guard = self.ring.lock().unwrap();
                let Some(r) = guard.as_mut() else { return Err(stopped()) };
                let idx = r.free.pop().expect("a free slot per permit");
                let sqe = opcode::Read::new(types::Fd(self.fd), buf.as_mut_ptr(), buf.len() as u32).offset(off).build().user_data(idx as u64);
                let len = buf.len();
                // The buffer's heap memory doesn't move with the struct, so
                // the pointer stays valid while the slot owns it.
                r.slots[idx] = Some((buf, len, tx, Instant::now()));
                // SAFETY: the buffer is owned by slots[idx] until its
                // completion is reaped (or the ring is torn down).
                unsafe {
                    while r.ring.submission().push(&sqe).is_err() {
                        r.ring.submit()?;
                    }
                }
                r.ring.submit()?;
                let done = self.reap_locked(r);
                drop(guard);
                self.limit.add_permits(done);
            }
            match rx.await {
                Ok(res) => res,
                Err(_) => Err(stopped()),
            }
        }

        /// Complete every posted read. Returns how many.
        fn reap_locked(&self, r: &mut Ring) -> usize {
            let mut n = 0;
            let cqes: Vec<(u64, i32)> = r.ring.completion().map(|c| (c.user_data(), c.result())).collect();
            for (idx, res) in cqes {
                let idx = idx as usize;
                let Some((buf, len, tx, t0)) = r.slots[idx].take() else { continue };
                r.free.push(idx);
                n += 1;
                self.stats.read_latency.record(t0.elapsed());
                if res < 0 || res as usize != len {
                    self.stats.read_errors.fetch_add(1, Ordering::Relaxed);
                }
                let out = if res < 0 {
                    Err(io::Error::from_raw_os_error(-res))
                } else if res as usize != len {
                    Err(io::Error::new(io::ErrorKind::UnexpectedEof, format!("short read: {res} of {len}")))
                } else {
                    Ok(buf)
                };
                let _ = tx.send(out);
            }
            n
        }

        async fn reap(self: Arc<Self>) {
            // SAFETY: the ring fd stays open until `shut_down`, which takes
            // the ring only after waking us; we deregister (drop `afd`) on
            // the way out before touching anything else.
            let Ok(afd) = (unsafe { AsyncFd::register_with_interest(self.ring_fd, tokio::io::Interest::READABLE) }) else {
                tracing::error!("direct reads: cannot watch the ring");
                return;
            };
            loop {
                let mut ready = tokio::select! {
                    r = afd.readable() => match r { Ok(r) => r, Err(_) => return },
                    _ = self.stop.notified() => return,
                };
                // Clear readiness first, then drain: a completion posted
                // after the drain makes the fd readable again.
                ready.clear_ready();
                if self.closed.load(Ordering::SeqCst) {
                    return;
                }
                let done = {
                    let mut guard = self.ring.lock().unwrap();
                    let Some(r) = guard.as_mut() else { return };
                    self.reap_locked(r)
                };
                self.limit.add_permits(done);
            }
        }

        /// The engine is going away: tear the ring down now (waiting for
        /// reads still in the kernel), let go of the device so it closes
        /// before the engine's drop returns, and wake the reaper to exit.
        pub fn shut_down(&self) {
            self.closed.store(true, Ordering::SeqCst);
            self.stop.notify_one();
            let ring = self.ring.lock().unwrap().take();
            drop(ring);
            self.dev.lock().unwrap().take();
            self.limit.close();
        }
    }
}

// --------------------------------------------------------------- the engine

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// io_uring if the kernel allows it, else threads.
    Auto,
    Threads,
    IoUring,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollMode {
    /// Spin briefly for completions, then sleep in the kernel. Friendly to
    /// laptops and shared machines.
    Adaptive,
    /// Never sleep: the driver thread burns a full core polling, like WEKA's
    /// and SPDK's dedicated cores. Lowest latency.
    Spin,
}

#[derive(Debug, Clone, Copy)]
pub struct IoOptions {
    pub backend: Backend,
    pub poll: PollMode,
}

impl Default for IoOptions {
    fn default() -> Self {
        Self { backend: Backend::Auto, poll: PollMode::Adaptive }
    }
}

/// Counters for observing the engine (and for testing group commit).
#[derive(Debug, Default)]
pub struct IoStats {
    pub flush_requests: AtomicU64,
    pub device_flushes: AtomicU64,
    /// Device latency, handed to the device -> completed (not queueing in
    /// owfs): per op kind. For spotting a slow drive against its peers.
    pub read_latency: LatencyHist,
    pub write_latency: LatencyHist,
    pub flush_latency: LatencyHist,
    /// Failed I/Os by kind, and reads/writes that moved fewer bytes than asked.
    pub read_errors: AtomicU64,
    pub write_errors: AtomicU64,
    pub flush_errors: AtomicU64,
}

/// Buckets of a `LatencyHist`: bucket `i` counts latencies below 2^i us
/// (bucket 0: under 1 us), the last one everything from ~16 s up.
pub const LAT_BUCKETS: usize = 26;

/// A latency histogram with log2 microsecond buckets: lock-free, no
/// allocation, cheap enough for every I/O. Counters are cumulative; diff
/// two snapshots for a window.
#[derive(Debug, Default)]
pub struct LatencyHist {
    buckets: [AtomicU64; LAT_BUCKETS],
    /// Sum of all recorded latencies, in microseconds.
    sum_us: AtomicU64,
}

impl LatencyHist {
    pub fn record(&self, d: Duration) {
        let us = d.as_micros().min(u64::MAX as u128) as u64;
        let i = ((u64::BITS - us.leading_zeros()) as usize).min(LAT_BUCKETS - 1);
        self.buckets[i].fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
    }

    /// (bucket counts, sum of latencies in us).
    pub fn snapshot(&self) -> ([u64; LAT_BUCKETS], u64) {
        (std::array::from_fn(|i| self.buckets[i].load(Ordering::Relaxed)), self.sum_us.load(Ordering::Relaxed))
    }

    /// Upper bound (us) of the bucket holding quantile `q` of `counts`.
    pub fn quantile_us(counts: &[u64; LAT_BUCKETS], q: f64) -> Option<u64> {
        let total: u64 = counts.iter().sum();
        if total == 0 {
            return None;
        }
        let want = ((total as f64) * q).ceil().max(1.0) as u64;
        let mut seen = 0;
        for (i, &c) in counts.iter().enumerate() {
            seen += c;
            if seen >= want {
                return Some(1u64 << i);
            }
        }
        None
    }
}

enum Req {
    Read { off: u64, buf: AlignedBuf, tx: oneshot::Sender<(io::Result<()>, AlignedBuf)>, t: Stamp },
    Write { off: u64, buf: AlignedBuf, tx: oneshot::Sender<(io::Result<()>, AlignedBuf)>, t: Stamp },
    Flush { tx: oneshot::Sender<io::Result<()>>, t: Stamp },
}

enum Waiter {
    Buf(oneshot::Sender<(io::Result<()>, AlignedBuf)>, bool /* write */, Instant),
    Flush(Vec<oneshot::Sender<io::Result<()>>>, Instant),
}

/// Async handle to a device driven by a dedicated I/O thread. Cheap to clone.
/// When the last clone drops, the driver drains, exits, and closes the device
/// before the drop returns, so the device can be reopened immediately.
#[derive(Clone)]
pub struct IoEngine {
    inner: Arc<EngineInner>,
}

/// Wakes a driver blocked in its queue (io_uring) when a request arrives.
struct Bell {
    fd: i32,
    /// The driver is (about to be) blocked waiting: senders must ring.
    sleeping: std::sync::atomic::AtomicBool,
}

impl Bell {
    fn new() -> Option<Arc<Self>> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: plain syscall; the fd is owned by `Bell`.
            let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
            (fd >= 0).then(|| Arc::new(Self { fd, sleeping: Default::default() }))
        }
        #[cfg(not(target_os = "linux"))]
        None
    }
    fn ring(&self) {
        let one = 1u64.to_ne_bytes();
        // SAFETY: valid eventfd, 8-byte write.
        unsafe { libc::write(self.fd, one.as_ptr().cast(), 8) };
    }
}

impl Drop for Bell {
    fn drop(&mut self) {
        // SAFETY: we own the fd.
        unsafe { libc::close(self.fd) };
    }
}

struct EngineInner {
    tx: Option<mpsc::Sender<Req>>,
    bell: Option<Arc<Bell>>,
    /// Reads submitted by the caller itself (io_uring, adaptive mode).
    #[cfg(target_os = "linux")]
    direct: Option<Arc<direct::DirectReads>>,
    driver: Option<JoinHandle<()>>,
    len: u64,
    backend: &'static str,
    stats: Arc<IoStats>,
}

impl Drop for EngineInner {
    fn drop(&mut self) {
        #[cfg(target_os = "linux")]
        if let Some(d) = self.direct.take() {
            d.shut_down(); // its reaper exits and lets go of the ring and the device
        }
        self.tx.take(); // driver sees the channel close once in-flight I/O is done
        if let Some(h) = self.driver.take() {
            let _ = h.join();
        }
    }
}

fn stopped() -> io::Error {
    io::Error::other("io engine stopped")
}

impl IoEngine {
    pub fn start(dev: FileDevice, opts: IoOptions) -> io::Result<Self> {
        let len = dev.len();
        let dev = Arc::new(dev);
        #[cfg(target_os = "linux")]
        let read_dev = dev.clone();
        let queue: Box<dyn IoQueue> = match opts.backend {
            Backend::Threads => Box::new(ThreadPoolQueue::new(dev, 8)),
            #[cfg(target_os = "linux")]
            Backend::IoUring => Box::new(UringQueue::new(dev, 128)?),
            #[cfg(not(target_os = "linux"))]
            Backend::IoUring => {
                return Err(io::Error::new(io::ErrorKind::Unsupported, "io_uring requires Linux"))
            }
            #[cfg(target_os = "linux")]
            Backend::Auto => match UringQueue::new(dev.clone(), 128) {
                Ok(q) => Box::new(q),
                Err(e) => {
                    tracing::warn!(%e, "io_uring unavailable, using thread pool");
                    Box::new(ThreadPoolQueue::new(dev, 8))
                }
            },
            #[cfg(not(target_os = "linux"))]
            Backend::Auto => Box::new(ThreadPoolQueue::new(dev, 8)),
        };
        #[cfg(target_os = "linux")]
        let direct_dev = Some(read_dev);
        #[cfg(not(target_os = "linux"))]
        let direct_dev = None;
        Self::start_with(queue, len, opts, direct_dev)
    }

    /// Drive an already-built queue (e.g. owfs-spdk's `SpdkQueue`) of a
    /// device `len` bytes long. `opts.backend` is ignored; `opts.poll` applies.
    /// No direct reads: they need a file for their own ring, so every op
    /// goes through the queue.
    pub fn start_queue(queue: Box<dyn IoQueue>, len: u64, opts: IoOptions) -> io::Result<Self> {
        Self::start_with(queue, len, opts, None)
    }

    /// `read_dev`: the file behind an io_uring queue, for direct reads.
    fn start_with(queue: Box<dyn IoQueue>, len: u64, opts: IoOptions, read_dev: Option<Arc<FileDevice>>) -> io::Result<Self> {
        #[cfg(not(target_os = "linux"))]
        let _ = read_dev;
        let backend = queue.name();
        let (tx, rx) = mpsc::channel();
        let stats = Arc::new(IoStats::default());
        let st = stats.clone();
        // Adaptive mode on io_uring blocks in the ring instead of spinning;
        // new requests ring an eventfd the ring is also waiting on.
        let bell = if opts.poll == PollMode::Adaptive && backend == "io_uring" { Bell::new() } else { None };
        let b = bell.clone();
        let driver = std::thread::Builder::new()
            .name("owfs-io-driver".into())
            .spawn(move || {
                if let Err(e) = drive(queue, rx, opts.poll, &st, b.as_deref()) {
                    tracing::error!(%e, "io driver failed");
                }
            })?;
        // Reads skip the driver thread when they can: the caller submits
        // to a second ring and a reaper task on its runtime completes them.
        #[cfg(target_os = "linux")]
        let direct = match read_dev {
            Some(read_dev) if opts.poll == PollMode::Adaptive && backend == "io_uring" && std::env::var_os("OWFS_DIRECT_READS").is_none_or(|v| v != "0") => {
                match direct::DirectReads::new(read_dev, DIRECT_DEPTH, stats.clone()) {
                    Ok(d) => Some(d),
                    Err(e) => {
                        tracing::warn!(%e, "direct reads unavailable; reads go through the driver");
                        None
                    }
                }
            }
            _ => None,
        };
        tracing::info!(backend, poll = ?opts.poll, "io engine started");
        Ok(Self {
            inner: Arc::new(EngineInner {
                tx: Some(tx),
                bell,
                #[cfg(target_os = "linux")]
                direct,
                driver: Some(driver),
                len,
                backend,
                stats,
            }),
        })
    }

    pub fn len(&self) -> u64 {
        self.inner.len
    }
    pub fn is_empty(&self) -> bool {
        self.inner.len == 0
    }
    pub fn backend(&self) -> &'static str {
        self.inner.backend
    }
    pub fn stats(&self) -> &IoStats {
        &self.inner.stats
    }

    fn send(&self, r: Req) -> io::Result<()> {
        self.inner.tx.as_ref().expect("engine open").send(r).map_err(|_| stopped())?;
        // Pairs with the driver's store-then-recheck: either it sees our
        // request, or we see it sleeping and wake it.
        if let Some(b) = &self.inner.bell {
            if b.sleeping.load(Ordering::SeqCst) {
                b.ring();
            }
        }
        Ok(())
    }

    /// Read `len` bytes (rounded up to whole blocks) at `off`.
    pub async fn read(&self, off: u64, len: usize) -> io::Result<AlignedBuf> {
        let buf = AlignedBuf::zeroed(len);
        check_aligned(buf.as_ptr(), buf.len(), off)?;
        #[cfg(target_os = "linux")]
        if let Some(d) = &self.inner.direct {
            if tokio::runtime::Handle::try_current().is_ok() {
                return d.read(off, buf).await;
            }
        }
        let (tx, rx) = oneshot::channel();
        let t = lat::start();
        self.send(Req::Read { off, buf, tx, t })?;
        let (res, buf) = rx.await.map_err(|_| stopped())?;
        lat::record(Stage::IoRead, t);
        res.map(|()| buf)
    }

    pub async fn write(&self, off: u64, buf: AlignedBuf) -> io::Result<()> {
        check_aligned(buf.as_ptr(), buf.len(), off)?;
        if off + buf.len() as u64 > self.inner.len {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "write past end of device"));
        }
        let (tx, rx) = oneshot::channel();
        let t = lat::start();
        self.send(Req::Write { off, buf, tx, t })?;
        let r = rx.await.map_err(|_| stopped())?.0;
        lat::record(Stage::IoWrite, t);
        r
    }

    /// Durability barrier for all writes that have completed so far.
    pub async fn flush(&self) -> io::Result<()> {
        self.inner.stats.flush_requests.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let t = lat::start();
        self.send(Req::Flush { tx, t })?;
        let r = rx.await.map_err(|_| stopped())?;
        lat::record(Stage::IoFlush, t);
        r
    }
}

/// How long the adaptive mode spins on an idle completion queue before
/// blocking in the kernel.
const SPIN_BUDGET: Duration = Duration::from_micros(50);

fn drive(mut q: Box<dyn IoQueue>, rx: mpsc::Receiver<Req>, mode: PollMode, stats: &IoStats, bell: Option<&Bell>) -> io::Result<()> {
    let mut backlog: VecDeque<Req> = VecDeque::new();
    // Each in-flight op's waiter, and when it was submitted (latency stages).
    let mut waiters: HashMap<u64, (Waiter, Stamp, Stage)> = HashMap::new();
    let mut flush_queued: Stamp = None; // oldest flush request waiting
    let mut next_tag = 0u64;
    let mut flush_inflight = false;
    let mut flush_next: Vec<oneshot::Sender<io::Result<()>>> = Vec::new();
    let mut done = Vec::new();
    let mut idle_since: Option<Instant> = None;
    let mut closed = false;

    loop {
        // 1. Intake everything that's waiting, without blocking.
        loop {
            match rx.try_recv() {
                Ok(r) => backlog.push_back(r),
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    closed = true;
                    break;
                }
            }
        }

        // 2. Submit as much as the queue can take.
        while q.inflight() < q.capacity() {
            let Some(r) = backlog.pop_front() else { break };
            match r {
                Req::Read { off, buf, tx, t } => {
                    next_tag += 1;
                    lat::record(Stage::IoQueued, t);
                    q.submit(next_tag, Op::Read { off, buf })?;
                    waiters.insert(next_tag, (Waiter::Buf(tx, false, Instant::now()), t.map(|_| Instant::now()), Stage::IoDevRead));
                }
                Req::Write { off, buf, tx, t } => {
                    next_tag += 1;
                    lat::record(Stage::IoQueued, t);
                    q.submit(next_tag, Op::Write { off, buf })?;
                    waiters.insert(next_tag, (Waiter::Buf(tx, true, Instant::now()), t.map(|_| Instant::now()), Stage::IoDevWrite));
                }
                // Group commit: collect flush requests; one device flush
                // answers all of them.
                Req::Flush { tx, t } => {
                    flush_queued = flush_queued.or(t);
                    flush_next.push(tx)
                }
            }
        }
        // Requests that arrive while a flush is in flight may cover writes
        // that finished *after* it was issued, so they wait for the next one.
        if !flush_inflight && !flush_next.is_empty() && q.inflight() < q.capacity() {
            next_tag += 1;
            lat::record(Stage::IoQueued, flush_queued.take());
            q.submit(next_tag, Op::Flush)?;
            stats.device_flushes.fetch_add(1, Ordering::Relaxed);
            waiters.insert(next_tag, (Waiter::Flush(std::mem::take(&mut flush_next), Instant::now()), lat::start(), Stage::IoDevFlush));
            flush_inflight = true;
        }

        // 3. Nothing in flight: sleep until a request arrives (or shut down).
        if q.inflight() == 0 {
            if !backlog.is_empty() || !flush_next.is_empty() {
                continue;
            }
            if closed {
                return Ok(());
            }
            match rx.recv() {
                Ok(r) => backlog.push_back(r),
                Err(_) => closed = true,
            }
            continue;
        }

        // 4. Reap completions.
        if let Some(b) = bell {
            // No spinning: take what's ready; otherwise block in the ring
            // until a completion, or (if requests could still be submitted)
            // until a new request rings the bell. Step 2 submitted all it
            // could, so a backlog here means the queue is full.
            q.poll(&mut done, 0)?;
            if done.is_empty() {
                if !backlog.is_empty() || (!flush_next.is_empty() && !flush_inflight) {
                    q.poll(&mut done, 1)?;
                } else {
                    b.sleeping.store(true, Ordering::SeqCst);
                    match rx.try_recv() {
                        Ok(r) => backlog.push_back(r),
                        Err(mpsc::TryRecvError::Disconnected) => {
                            closed = true; // shutting down: just let in-flight I/O finish
                            q.poll(&mut done, 1)?;
                        }
                        Err(mpsc::TryRecvError::Empty) => {
                            q.wait_or_bell(&mut done, b.fd)?;
                        }
                    }
                    b.sleeping.store(false, Ordering::SeqCst);
                }
            }
        } else {
            // Spin, or after the spin budget block in the kernel.
            let min = match (mode, idle_since) {
                (PollMode::Adaptive, Some(t)) if t.elapsed() > SPIN_BUDGET => 1,
                _ => 0,
            };
            q.poll(&mut done, min)?;
            if done.is_empty() {
                idle_since.get_or_insert_with(Instant::now);
                std::hint::spin_loop();
                continue;
            }
            idle_since = None;
        }

        for c in done.drain(..) {
            let w = waiters.remove(&c.tag).map(|(w, t, stage)| {
                lat::record(stage, t);
                w
            });
            match w {
                Some(Waiter::Buf(tx, write, t0)) => {
                    let (hist, errs) = if write { (&stats.write_latency, &stats.write_errors) } else { (&stats.read_latency, &stats.read_errors) };
                    hist.record(t0.elapsed());
                    if c.result.is_err() {
                        errs.fetch_add(1, Ordering::Relaxed);
                    }
                    let _ = tx.send((c.result, c.buf.expect("read/write returns its buffer")));
                }
                Some(Waiter::Flush(txs, t0)) => {
                    stats.flush_latency.record(t0.elapsed());
                    if c.result.is_err() {
                        stats.flush_errors.fetch_add(1, Ordering::Relaxed);
                    }
                    flush_inflight = false;
                    for tx in txs {
                        let r = match &c.result {
                            Ok(()) => Ok(()),
                            Err(e) => Err(io::Error::new(e.kind(), e.to_string())),
                        };
                        let _ = tx.send(r);
                    }
                }
                None => tracing::error!(tag = c.tag, "completion with no waiter"),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) fn backends() -> Vec<Backend> {
        let mut v = vec![Backend::Threads];
        if cfg!(target_os = "linux") {
            v.push(Backend::IoUring);
        }
        v
    }

    #[tokio::test]
    async fn engine_roundtrip_every_backend() {
        for b in backends() {
            for poll in [PollMode::Adaptive, PollMode::Spin] {
                let dir = tempfile::tempdir().unwrap();
                let dev = FileDevice::create_image(dir.path().join("img"), 1 << 20).unwrap();
                let io = IoEngine::start(dev, IoOptions { backend: b, poll }).unwrap();

                let mut w = AlignedBuf::zeroed(8192);
                w[..4].copy_from_slice(b"ring");
                w[4096..4100].copy_from_slice(b"two!");
                io.write(4096, w).await.unwrap();
                io.flush().await.unwrap();
                let r = io.read(4096, 8192).await.unwrap();
                assert_eq!((&r[..4], &r[4096..4100]), (&b"ring"[..], &b"two!"[..]), "{b:?}/{poll:?}");

                assert!(io.read(100, 4096).await.is_err(), "unaligned must fail");
                assert!(io.write(1 << 20, AlignedBuf::zeroed(4096)).await.is_err(), "past end must fail");
            }
        }
    }

    /// Reads on the direct ring (io_uring): more at once than the ring
    /// holds, some abandoned by their requester, then the engine dropped
    /// with nothing left waiting. Every finished read returns its block.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn direct_reads_under_load_and_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let dev = FileDevice::create_image(dir.path().join("img"), 8 << 20).unwrap();
        let io = IoEngine::start(dev, IoOptions { backend: Backend::IoUring, poll: PollMode::Adaptive }).unwrap();
        for i in 0..1024u64 {
            let mut b = AlignedBuf::zeroed(4096);
            b[..8].copy_from_slice(&i.to_le_bytes());
            io.write(i * 4096, b).await.unwrap();
        }
        let mut set = tokio::task::JoinSet::new();
        for round in 0..4u64 {
            for i in 0..1024u64 {
                let io = io.clone();
                set.spawn(async move {
                    let r = io.read(i * 4096, 4096);
                    if (i + round) % 7 == 0 {
                        // Give up almost at once: the read may still be in the ring.
                        let _ = tokio::time::timeout(std::time::Duration::from_micros(1), r).await;
                    } else {
                        let b = r.await.unwrap();
                        assert_eq!(u64::from_le_bytes(b[..8].try_into().unwrap()), i);
                    }
                });
            }
        }
        while let Some(r) = set.join_next().await {
            r.unwrap();
        }
        drop(io); // waits for anything still in flight before freeing buffers
    }

    #[test]
    fn latency_histogram_buckets_and_quantiles() {
        let h = LatencyHist::default();
        for _ in 0..98 {
            h.record(Duration::from_micros(100)); // bucket 7 (64..128 us)
        }
        h.record(Duration::from_millis(30)); // bucket 15 (16..32 ms)
        h.record(Duration::from_secs(100)); // the last bucket
        let (b, sum) = h.snapshot();
        assert_eq!(b.iter().sum::<u64>(), 100);
        assert_eq!((b[7], b[15], b[LAT_BUCKETS - 1]), (98, 1, 1));
        assert_eq!(sum, 98 * 100 + 30_000 + 100_000_000);
        assert_eq!(LatencyHist::quantile_us(&b, 0.5), Some(128));
        assert_eq!(LatencyHist::quantile_us(&b, 0.99), Some(1 << 15), "the slow outlier");
        assert_eq!(LatencyHist::quantile_us(&[0; LAT_BUCKETS], 0.5), None);
        h.record(Duration::ZERO);
        assert_eq!(h.snapshot().0[0], 1, "under 1 us");
    }

    /// Every device op is timed, by kind, on every backend.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn engine_times_reads_writes_and_flushes() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let io = IoEngine::start(FileDevice::create_image(dir.path().join("img"), 1 << 20).unwrap(), IoOptions { backend: b, poll: PollMode::Adaptive }).unwrap();
            for i in 0..10u64 {
                io.write(i * 4096, AlignedBuf::zeroed(4096)).await.unwrap();
                io.read(i * 4096, 4096).await.unwrap();
            }
            io.flush().await.unwrap();
            let st = io.stats();
            let n = |h: &LatencyHist| h.snapshot().0.iter().sum::<u64>();
            assert_eq!((n(&st.write_latency), n(&st.read_latency), n(&st.flush_latency)), (10, 10, 1), "{b:?}");
            assert_eq!(st.read_errors.load(Ordering::Relaxed) + st.write_errors.load(Ordering::Relaxed), 0, "{b:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn group_commit_coalesces_flushes() {
        for b in backends() {
            let dir = tempfile::tempdir().unwrap();
            let dev = FileDevice::create_image(dir.path().join("img"), 4 << 20).unwrap();
            let io = IoEngine::start(dev, IoOptions { backend: b, poll: PollMode::Adaptive }).unwrap();

            let mut set = tokio::task::JoinSet::new();
            for i in 0..200u64 {
                let io = io.clone();
                set.spawn(async move {
                    io.write(i * 4096, AlignedBuf::zeroed(4096)).await.unwrap();
                    io.flush().await.unwrap();
                });
            }
            while let Some(r) = set.join_next().await {
                r.unwrap();
            }
            let req = io.stats().flush_requests.load(Ordering::Relaxed);
            let dev = io.stats().device_flushes.load(Ordering::Relaxed);
            assert_eq!(req, 200);
            assert!(dev < req, "{b:?}: expected coalescing, got {dev} device flushes for {req} requests");
        }
    }
}
