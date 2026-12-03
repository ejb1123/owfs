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

    pub struct UringQueue {
        ring: IoUring,
        fd: RawFd,
        _dev: Arc<FileDevice>, // keeps the fd open while the ring uses it
        slots: Vec<Option<Slot>>,
        free: Vec<usize>,
        inflight: usize,
    }

    impl UringQueue {
        /// Fails with ENOSYS/EPERM where io_uring is unavailable or blocked
        /// (old kernels, some container seccomp profiles).
        pub fn new(dev: Arc<FileDevice>, depth: u32) -> io::Result<Self> {
            let ring = IoUring::new(depth)?;
            let fd = dev.as_raw_fd();
            let n = depth as usize;
            Ok(Self {
                ring,
                fd,
                _dev: dev,
                slots: (0..n).map(|_| None).collect(),
                free: (0..n).rev().collect(),
                inflight: 0,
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
}

enum Req {
    Read { off: u64, buf: AlignedBuf, tx: oneshot::Sender<(io::Result<()>, AlignedBuf)> },
    Write { off: u64, buf: AlignedBuf, tx: oneshot::Sender<(io::Result<()>, AlignedBuf)> },
    Flush { tx: oneshot::Sender<io::Result<()>> },
}

enum Waiter {
    Buf(oneshot::Sender<(io::Result<()>, AlignedBuf)>),
    Flush(Vec<oneshot::Sender<io::Result<()>>>),
}

/// Async handle to a device driven by a dedicated I/O thread. Cheap to clone.
/// When the last clone drops, the driver drains, exits, and closes the device
/// before the drop returns, so the device can be reopened immediately.
#[derive(Clone)]
pub struct IoEngine {
    inner: Arc<EngineInner>,
}

struct EngineInner {
    tx: Option<mpsc::Sender<Req>>,
    driver: Option<JoinHandle<()>>,
    len: u64,
    backend: &'static str,
    stats: Arc<IoStats>,
}

impl Drop for EngineInner {
    fn drop(&mut self) {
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
        let backend = queue.name();
        let (tx, rx) = mpsc::channel();
        let stats = Arc::new(IoStats::default());
        let st = stats.clone();
        let driver = std::thread::Builder::new()
            .name("owfs-io-driver".into())
            .spawn(move || {
                if let Err(e) = drive(queue, rx, opts.poll, &st) {
                    tracing::error!(%e, "io driver failed");
                }
            })?;
        tracing::info!(backend, poll = ?opts.poll, "io engine started");
        Ok(Self {
            inner: Arc::new(EngineInner { tx: Some(tx), driver: Some(driver), len, backend, stats }),
        })
    }

    pub fn len(&self) -> u64 {
        self.inner.len
    }
    pub fn backend(&self) -> &'static str {
        self.inner.backend
    }
    pub fn stats(&self) -> &IoStats {
        &self.inner.stats
    }

    fn send(&self, r: Req) -> io::Result<()> {
        self.inner.tx.as_ref().expect("engine open").send(r).map_err(|_| stopped())
    }

    /// Read `len` bytes (rounded up to whole blocks) at `off`.
    pub async fn read(&self, off: u64, len: usize) -> io::Result<AlignedBuf> {
        let buf = AlignedBuf::zeroed(len);
        check_aligned(buf.as_ptr(), buf.len(), off)?;
        let (tx, rx) = oneshot::channel();
        self.send(Req::Read { off, buf, tx })?;
        let (res, buf) = rx.await.map_err(|_| stopped())?;
        res.map(|()| buf)
    }

    pub async fn write(&self, off: u64, buf: AlignedBuf) -> io::Result<()> {
        check_aligned(buf.as_ptr(), buf.len(), off)?;
        if off + buf.len() as u64 > self.inner.len {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "write past end of device"));
        }
        let (tx, rx) = oneshot::channel();
        self.send(Req::Write { off, buf, tx })?;
        rx.await.map_err(|_| stopped())?.0
    }

    /// Durability barrier for all writes that have completed so far.
    pub async fn flush(&self) -> io::Result<()> {
        self.inner.stats.flush_requests.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.send(Req::Flush { tx })?;
        rx.await.map_err(|_| stopped())?
    }
}

/// How long the adaptive mode spins on an idle completion queue before
/// blocking in the kernel.
const SPIN_BUDGET: Duration = Duration::from_micros(50);

fn drive(mut q: Box<dyn IoQueue>, rx: mpsc::Receiver<Req>, mode: PollMode, stats: &IoStats) -> io::Result<()> {
    let mut backlog: VecDeque<Req> = VecDeque::new();
    let mut waiters: HashMap<u64, Waiter> = HashMap::new();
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
                Req::Read { off, buf, tx } => {
                    next_tag += 1;
                    q.submit(next_tag, Op::Read { off, buf })?;
                    waiters.insert(next_tag, Waiter::Buf(tx));
                }
                Req::Write { off, buf, tx } => {
                    next_tag += 1;
                    q.submit(next_tag, Op::Write { off, buf })?;
                    waiters.insert(next_tag, Waiter::Buf(tx));
                }
                // Group commit: collect flush requests; one device flush
                // answers all of them.
                Req::Flush { tx } => flush_next.push(tx),
            }
        }
        // Requests that arrive while a flush is in flight may cover writes
        // that finished *after* it was issued, so they wait for the next one.
        if !flush_inflight && !flush_next.is_empty() && q.inflight() < q.capacity() {
            next_tag += 1;
            q.submit(next_tag, Op::Flush)?;
            stats.device_flushes.fetch_add(1, Ordering::Relaxed);
            waiters.insert(next_tag, Waiter::Flush(std::mem::take(&mut flush_next)));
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

        // 4. Reap completions: spin, or after the spin budget block in the kernel.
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

        for c in done.drain(..) {
            match waiters.remove(&c.tag) {
                Some(Waiter::Buf(tx)) => {
                    let _ = tx.send((c.result, c.buf.expect("read/write returns its buffer")));
                }
                Some(Waiter::Flush(txs)) => {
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
