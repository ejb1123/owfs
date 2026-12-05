//! The SPDK NVMe driver behind owfs-blockio's `IoQueue` (feature `spdk`).
//!
//! One process-wide SPDK environment (DPDK EAL: memory, PCI), one attached
//! controller per (transport id, namespace) shared by every queue on it, and
//! one I/O queue pair per `SpdkQueue`, i.e. per `IoEngine` driver thread
//! (qpairs are single-threaded; the engine has exactly one driver thread).
//!
//! Completions are polled (`spdk_nvme_qpair_process_completions`): no
//! interrupts, no syscalls on the data path for PCIe. The engine's driver
//! sleeps when nothing is in flight, so an idle device costs no CPU; with
//! `PollMode::Spin` it never sleeps (a dedicated core, as WEKA does).
//!
//! Buffers: SPDK can only DMA from memory it registered (hugepages from
//! `spdk_dma_malloc`); the store's `AlignedBuf`s are heap memory. Each op
//! goes through a pooled DMA bounce buffer (one memcpy per op).

use crate::spec::Spec;
use owfs_blockio::blockdev::AlignedBuf;
use owfs_blockio::ioq::{Completion, IoEngine, IoOptions, IoQueue, Op};
use std::collections::{HashMap, VecDeque};
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::io;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::thread::JoinHandle;
use std::time::Duration;

#[repr(C)]
struct RawInfo {
    ns_bytes: u64,
    sector: u32,
    max_xfer: u32,
    max_qdepth: u32,
    vwc: u32,
    pcie: u32,
    model: [c_char; 41],
    serial: [c_char; 21],
    firmware: [c_char; 9],
}

extern "C" {
    fn owfs_spdk_env_init(name: *const c_char, mem_mb: c_int, no_huge: c_int, no_pci: c_int, pci_allow: *const c_char) -> c_int;
    fn owfs_spdk_connect(trid: *const c_char, nsid: u32, info: *mut RawInfo, err: *mut c_char, errlen: usize) -> *mut c_void;
    fn owfs_spdk_detach(dev: *mut c_void);
    fn owfs_spdk_admin_poll(dev: *mut c_void) -> c_int;
    fn owfs_spdk_failed(dev: *mut c_void) -> c_int;
    fn owfs_spdk_get_log_page(dev: *mut c_void, lid: u8, out: *mut c_void, len: u32, timeout_ms: u32) -> c_int;
    fn owfs_spdk_qpair_alloc(dev: *mut c_void, depth: u32, requests: u32) -> *mut c_void;
    fn owfs_spdk_qpair_depth(dev: *mut c_void, depth: u32) -> u32;
    fn owfs_spdk_qpair_free(qp: *mut c_void);
    fn owfs_spdk_submit(dev: *mut c_void, qp: *mut c_void, op: c_int, buf: *mut c_void, lba: u64, count: u32, arg: *mut c_void) -> c_int;
    fn owfs_spdk_poll(qp: *mut c_void, max: u32) -> i32;
    fn owfs_spdk_dma_alloc(size: usize) -> *mut c_void;
    fn owfs_spdk_dma_free(buf: *mut c_void);
}

// ------------------------------------------------------------- environment

/// Settings for the process-wide SPDK environment, read once from the
/// environment when the first SPDK device is opened.
#[derive(Debug, Clone)]
pub struct EnvConfig {
    /// DPDK memory (MiB): DMA bounce buffers and SPDK's request pools.
    /// `OWFS_SPDK_MEM_MB`, default 256.
    pub mem_mb: u32,
    /// Run without hugepages (`OWFS_SPDK_NO_HUGE=1|0`). Default: only when
    /// not enough hugepages are free and no local PCIe drive is used. Fine
    /// for NVMe/TCP (no device DMA); PCIe drives need hugepages.
    pub no_huge: Option<bool>,
}

impl EnvConfig {
    pub fn from_env() -> Self {
        let mem_mb = std::env::var("OWFS_SPDK_MEM_MB").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(256);
        let no_huge = std::env::var("OWFS_SPDK_NO_HUGE").ok().map(|v| matches!(v.trim(), "1" | "true" | "yes"));
        Self { mem_mb, no_huge }
    }
}

/// Free hugepage memory in MiB (Linux /proc/meminfo).
fn free_hugepages_mb() -> u64 {
    let Ok(m) = std::fs::read_to_string("/proc/meminfo") else { return 0 };
    let field = |name: &str| {
        m.lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
            .unwrap_or(0)
    };
    field("HugePages_Free:") * field("Hugepagesize:") / 1024
}

static ENV: OnceLock<Result<EnvState, String>> = OnceLock::new();

// Exit barrier. DPDK's destructor (rte_eal_cleanup) unmaps SPDK's memory
// when the process exits, while admin pollers and engine driver threads may
// still be inside SPDK. Every SPDK call holds an `Active` guard; at exit
// (atexit runs before library destructors) new calls are refused and running
// ones are waited for.
static SHUTDOWN: AtomicBool = AtomicBool::new(false);
static ACTIVE: AtomicUsize = AtomicUsize::new(0);

struct Active;

impl Active {
    fn enter() -> Option<Active> {
        ACTIVE.fetch_add(1, Ordering::SeqCst);
        if SHUTDOWN.load(Ordering::SeqCst) {
            ACTIVE.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        Some(Active)
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        ACTIVE.fetch_sub(1, Ordering::SeqCst);
    }
}

extern "C" fn at_exit() {
    SHUTDOWN.store(true, Ordering::SeqCst);
    let t = std::time::Instant::now();
    while ACTIVE.load(Ordering::SeqCst) != 0 && t.elapsed() < Duration::from_secs(2) {
        std::thread::yield_now();
    }
}

#[derive(Debug)]
struct EnvState {
    no_pci: bool,
    pci_allow: Option<String>,
}

fn env_init(spec: &Spec) -> io::Result<()> {
    let st = ENV.get_or_init(|| {
        let cfg = EnvConfig::from_env();
        let pci = spec.pci_addr().map(str::to_string);
        let no_huge = cfg.no_huge.unwrap_or_else(|| pci.is_none() && free_hugepages_mb() < cfg.mem_mb as u64);
        if no_huge && pci.is_some() {
            return Err("a PCIe drive needs hugepages (reserve them, unset OWFS_SPDK_NO_HUGE)".into());
        }
        let name = CString::new(format!("owfs-{}", std::process::id())).unwrap();
        let allow = pci.as_deref().map(|p| CString::new(p).unwrap());
        // DPDK pins the thread that initializes it to its main lcore; this
        // may be a runtime worker, so put its affinity back afterwards.
        let saved = affinity_get();
        // SAFETY: called once per process (OnceLock); strings outlive the call.
        let rc = unsafe {
            owfs_spdk_env_init(
                name.as_ptr(),
                cfg.mem_mb as c_int,
                no_huge as c_int,
                pci.is_none() as c_int,
                allow.as_ref().map_or(std::ptr::null(), |a| a.as_ptr()),
            )
        };
        if let Some(set) = saved {
            affinity_set(&set);
        }
        std::mem::forget(name); // DPDK keeps the pointer (EAL --file-prefix etc.)
        if rc != 0 {
            return Err(format!("spdk_env_init failed: {}", io::Error::from_raw_os_error(-rc)));
        }
        // SAFETY: registering a plain extern "C" fn.
        unsafe { libc::atexit(at_exit) };
        tracing::info!(mem_mb = cfg.mem_mb, no_huge, pci = ?pci, "SPDK environment up");
        Ok(EnvState { no_pci: pci.is_none(), pci_allow: pci })
    });
    match st {
        Err(e) => Err(io::Error::other(e.clone())),
        Ok(st) => match spec.pci_addr() {
            Some(p) if st.no_pci || st.pci_allow.as_deref() != Some(p) => Err(io::Error::other(format!(
                "the SPDK environment of this process was set up for {:?}; one process drives one PCIe controller",
                st.pci_allow
            ))),
            _ => Ok(()),
        },
    }
}

fn affinity_get() -> Option<libc::cpu_set_t> {
    // SAFETY: plain syscall into a zeroed cpu_set_t.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        (libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) == 0).then_some(set)
    }
}

fn affinity_set(set: &libc::cpu_set_t) {
    // SAFETY: plain syscall.
    unsafe { libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), set) };
}

// -------------------------------------------------------------- controller

/// What the controller and namespace report.
#[derive(Debug, Clone)]
pub struct DeviceInfo {
    pub model: String,
    pub serial: String,
    pub firmware: String,
    pub ns_bytes: u64,
    pub sector: u32,
    /// Largest transfer per NVMe command (SPDK splits bigger ops).
    pub max_xfer: u32,
    pub max_qdepth: u32,
    /// Volatile write cache present (FLUSH does real work).
    pub vwc: bool,
    pub pcie: bool,
}

/// An attached NVMe controller and one of its namespaces.
pub struct SpdkDevice {
    raw: NonNull<c_void>,
    info: DeviceInfo,
    key: (String, u32),
    stop: Arc<AtomicBool>,
    admin: Option<JoinHandle<()>>,
}

// SAFETY: the controller handle is used from many threads only through
// SPDK calls that are thread-safe for it (admin queue polling, qpair
// alloc/free take the controller lock); each qpair has a single user.
unsafe impl Send for SpdkDevice {}
unsafe impl Sync for SpdkDevice {}

struct RawPtr(NonNull<c_void>);
// SAFETY: see SpdkDevice.
unsafe impl Send for RawPtr {}

/// Attached namespaces by (trid, nsid), so queues share one controller.
type Registry = HashMap<(String, u32), Weak<SpdkDevice>>;
static DEVICES: Mutex<Option<Registry>> = Mutex::new(None);

/// Attach (or reuse the attachment of) the controller and namespace `spec`
/// names. Window/qd in `spec` don't matter here.
pub fn open(spec: &Spec) -> io::Result<Arc<SpdkDevice>> {
    env_init(spec)?;
    let key = (spec.trid.clone(), spec.nsid);
    let mut reg = DEVICES.lock().unwrap();
    let reg = reg.get_or_insert_with(HashMap::new);
    if let Some(d) = reg.get(&key).and_then(Weak::upgrade) {
        return Ok(d);
    }
    let trid = CString::new(spec.trid.as_str()).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "NUL in trid"))?;
    let mut ri: RawInfo = unsafe { std::mem::zeroed() };
    let mut err = [0 as c_char; 256];
    // SAFETY: valid pointers for the duration of the call.
    let raw = unsafe { owfs_spdk_connect(trid.as_ptr(), spec.nsid, &mut ri, err.as_mut_ptr(), err.len()) };
    let Some(raw) = NonNull::new(raw) else {
        // SAFETY: the shim NUL-terminates `err`.
        let msg = unsafe { CStr::from_ptr(err.as_ptr()) }.to_string_lossy().into_owned();
        return Err(io::Error::new(io::ErrorKind::NotFound, msg));
    };
    let s = |b: &[c_char]| unsafe { CStr::from_ptr(b.as_ptr()) }.to_string_lossy().into_owned();
    let info = DeviceInfo {
        model: s(&ri.model),
        serial: s(&ri.serial),
        firmware: s(&ri.firmware),
        ns_bytes: ri.ns_bytes,
        sector: ri.sector,
        max_xfer: ri.max_xfer,
        max_qdepth: ri.max_qdepth,
        vwc: ri.vwc != 0,
        pcie: ri.pcie != 0,
    };
    // Admin queue poller: NVMe-oF keep-alive (targets drop silent hosts),
    // async events, controller failure detection.
    let stop = Arc::new(AtomicBool::new(false));
    let admin = {
        let (stop, p) = (stop.clone(), RawPtr(raw));
        std::thread::Builder::new().name("owfs-spdk-admin".into()).spawn(move || {
            let p = p;
            while !stop.load(Ordering::Relaxed) {
                let Some(_a) = Active::enter() else { break };
                // SAFETY: the device outlives this thread (joined in Drop).
                if unsafe { owfs_spdk_admin_poll(p.0.as_ptr()) } < 0 && unsafe { owfs_spdk_failed(p.0.as_ptr()) } != 0 {
                    tracing::error!("SPDK controller failed");
                    break;
                }
                drop(_a);
                std::thread::sleep(Duration::from_millis(20));
            }
        })?
    };
    tracing::info!(trid = %spec.trid, nsid = spec.nsid, model = %info.model, serial = %info.serial,
        bytes = info.ns_bytes, sector = info.sector, vwc = info.vwc, "SPDK NVMe namespace attached");
    let dev = Arc::new(SpdkDevice { raw, info, key: key.clone(), stop, admin: Some(admin) });
    reg.insert(key, Arc::downgrade(&dev));
    Ok(dev)
}

impl SpdkDevice {
    pub fn info(&self) -> &DeviceInfo {
        &self.info
    }

    pub fn failed(&self) -> bool {
        let Some(_a) = Active::enter() else { return true };
        // SAFETY: valid handle.
        unsafe { owfs_spdk_failed(self.raw.as_ptr()) != 0 }
    }

    /// NVMe Get Log Page `lid` (0x02 SMART/health, 0x01 error log, ...),
    /// `len` bytes (rounded up to 4), on the admin queue: the same pages
    /// the kernel's admin passthrough returns, for drive health while the
    /// drive is on vfio-pci. Blocks (polls) up to 5 s: call it off the
    /// async workers.
    pub fn log_page(&self, lid: u8, len: usize) -> io::Result<Vec<u8>> {
        let _a = Active::enter().ok_or_else(|| io::Error::other("process exiting"))?;
        let len4 = len.div_ceil(4) * 4;
        let n = u32::try_from(len4).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "log page too long"))?;
        let mut out = vec![0u8; len4];
        // SAFETY: valid handle; out holds len4 bytes and outlives the call
        // (the shim copies into it only after the command completed).
        let rc = unsafe { owfs_spdk_get_log_page(self.raw.as_ptr(), lid, out.as_mut_ptr().cast(), n, 5000) };
        match rc {
            0 => {
                out.truncate(len);
                Ok(out)
            }
            r if r < 0 => Err(io::Error::from_raw_os_error(-r)),
            r => Err(io::Error::other(format!("get log page {lid:#x}: NVMe status {r:#x}"))),
        }
    }

    /// An I/O queue pair on bytes `off..off + len` of the namespace.
    /// `depth`: queue entries (None: the controller's default).
    pub fn queue(self: &Arc<Self>, off: u64, len: u64, depth: Option<u32>) -> io::Result<SpdkQueue> {
        let sector = self.info.sector as u64;
        if !off.is_multiple_of(sector) || !len.is_multiple_of(sector) || len == 0 || off.checked_add(len).is_none_or(|e| e > self.info.ns_bytes) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("window {off}+{len} doesn't fit a namespace of {} bytes in {sector}-byte sectors", self.info.ns_bytes),
            ));
        }
        let _a = Active::enter().ok_or_else(|| io::Error::other("process exiting"))?;
        // SAFETY: valid handle.
        let depth = unsafe { owfs_spdk_qpair_depth(self.raw.as_ptr(), depth.unwrap_or(0)) }.max(2);
        // Request objects: big ops split into max_xfer pieces, each needing one.
        let split = (4u32 << 20).div_ceil(self.info.max_xfer.max(4096));
        let requests = depth.saturating_mul(split.max(1)).min(65536);
        // NVMe-oF: a qid freed a moment ago may still be torn down on the
        // target, which then refuses its reuse (Connect: sct 1, sc 1); SPDK
        // hands out the lowest free qid, so retry briefly.
        let mut qp = None;
        for attempt in 0..50 {
            // SAFETY: valid handle.
            qp = NonNull::new(unsafe { owfs_spdk_qpair_alloc(self.raw.as_ptr(), depth, requests) });
            if qp.is_some() || self.info.pcie || self.failed() {
                break;
            }
            std::thread::sleep(Duration::from_millis(2 + attempt));
        }
        let qp = qp.ok_or_else(|| io::Error::other("cannot allocate an NVMe I/O queue pair"))?;
        let cap = depth as usize;
        Ok(SpdkQueue {
            dev: self.clone(),
            qp,
            base_lba: off / sector,
            len,
            sector,
            slots: (0..cap).map(|_| None).collect(),
            free: (0..cap).rev().collect(),
            pending: VecDeque::new(),
            reaped: Box::new(std::cell::UnsafeCell::new(Vec::with_capacity(cap))),
            early: Vec::new(),
            seq: 0,
            failed: false,
            pool: DmaPool::new(),
        })
    }
}

impl Drop for SpdkDevice {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.admin.take() {
            let _ = h.join();
        }
        if let Some(reg) = DEVICES.lock().unwrap().as_mut() {
            if reg.get(&self.key).is_some_and(|w| w.strong_count() == 0) {
                reg.remove(&self.key);
            }
        }
        if let Some(_a) = Active::enter() {
            // SAFETY: last reference; every qpair (each holds an Arc) is freed.
            unsafe { owfs_spdk_detach(self.raw.as_ptr()) };
        }
    }
}

/// An engine on the namespace (or window) `spec` names.
pub fn engine(spec: &Spec, opts: IoOptions) -> io::Result<IoEngine> {
    let dev = open(spec)?;
    let len = match spec.len {
        Some(l) => l,
        None => dev.info.ns_bytes.checked_sub(spec.off).ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "off past the namespace end"))?,
    };
    let q = dev.queue(spec.off, len, spec.qd)?;
    IoEngine::start_queue(Box::new(q), len, opts)
}

// -------------------------------------------------------------- DMA buffers

struct DmaBuf {
    ptr: NonNull<u8>,
    cap: usize,
}

impl Drop for DmaBuf {
    fn drop(&mut self) {
        if let Some(_a) = Active::enter() {
            // SAFETY: allocated by spdk_dma_malloc, freed once.
            unsafe { owfs_spdk_dma_free(self.ptr.as_ptr().cast()) };
        }
    }
}

/// Bounce buffers by power-of-two size class (4 KiB, 8 KiB, ...).
struct DmaPool {
    free: Vec<Vec<DmaBuf>>,
    cached: usize,
    limit: usize,
}

impl DmaPool {
    fn new() -> Self {
        let mb = std::env::var("OWFS_SPDK_POOL_MB").ok().and_then(|v| v.trim().parse().ok()).unwrap_or(32usize);
        Self { free: Vec::new(), cached: 0, limit: mb << 20 }
    }

    fn class(len: usize) -> usize {
        (len.max(4096).next_power_of_two().trailing_zeros() - 12) as usize
    }

    fn get(&mut self, len: usize) -> Option<DmaBuf> {
        let c = Self::class(len);
        if let Some(b) = self.free.get_mut(c).and_then(Vec::pop) {
            self.cached -= b.cap;
            return Some(b);
        }
        let cap = 4096usize << c;
        let _a = Active::enter()?;
        // SAFETY: plain allocation; null on exhaustion.
        let p = unsafe { owfs_spdk_dma_alloc(cap) };
        NonNull::new(p.cast()).map(|ptr| DmaBuf { ptr, cap })
    }

    fn put(&mut self, b: DmaBuf) {
        if self.cached + b.cap > self.limit {
            return; // dropped: freed
        }
        let c = Self::class(b.cap);
        if self.free.len() <= c {
            self.free.resize_with(c + 1, Vec::new);
        }
        self.cached += b.cap;
        self.free[c].push(b);
    }
}

// -------------------------------------------------------------- the queue

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Read,
    Write,
    Flush,
}

struct Slot {
    tag: u64,
    kind: Kind,
    off: u64,
    user: Option<AlignedBuf>,
    dma: Option<DmaBuf>,
    /// Matches the ticket of the submission currently owning the slot.
    seq: u64,
}

/// Callback argument: identifies the slot and the submission.
struct Ticket {
    reaped: *mut Vec<(usize, u64, i32)>,
    idx: usize,
    seq: u64,
}

/// Called by the shim from inside `spdk_nvme_qpair_process_completions` (or
/// qpair teardown), always on the thread polling that qpair.
#[no_mangle]
extern "C" fn owfs_spdk_complete(arg: *mut c_void, status: c_int) {
    // SAFETY: `arg` is a Box<Ticket> leaked at submission, completed once;
    // `reaped` is owned by the queue, which outlives its qpair.
    unsafe {
        let t = Box::from_raw(arg as *mut Ticket);
        (*t.reaped).push((t.idx, t.seq, status));
    }
}

/// One NVMe I/O queue pair on a byte window of a namespace.
pub struct SpdkQueue {
    dev: Arc<SpdkDevice>,
    qp: NonNull<c_void>,
    base_lba: u64,
    len: u64,
    sector: u64,
    slots: Vec<Option<Slot>>,
    free: Vec<usize>,
    /// Slots waiting for a DMA buffer or SPDK request objects (-ENOMEM).
    pending: VecDeque<usize>,
    /// Completions pushed by the callback: (slot, seq, status).
    reaped: Box<std::cell::UnsafeCell<Vec<(usize, u64, i32)>>>,
    /// Ops finished without reaching the device: (slot, error).
    early: Vec<(usize, io::Error)>,
    seq: u64,
    /// The qpair failed (transport gone, controller dead): every op fails.
    failed: bool,
    pool: DmaPool,
}

// SAFETY: the qpair is used by one thread at a time (the queue moves to the
// engine's driver thread and stays there); raw pointers are owned.
unsafe impl Send for SpdkQueue {}

fn nvme_error(status: c_int) -> io::Error {
    if status < 0 {
        return io::Error::from_raw_os_error(-status);
    }
    io::Error::other(format!("NVMe error: status code type {:#x}, status code {:#x}", status >> 8, status & 0xff))
}

impl SpdkQueue {
    pub fn device(&self) -> &Arc<SpdkDevice> {
        &self.dev
    }

    fn inflight_count(&self) -> usize {
        self.slots.len() - self.free.len()
    }

    /// Hand a slot to SPDK. False: try again later (no DMA memory or no
    /// request objects); errors are queued as early completions.
    fn issue(&mut self, idx: usize) -> bool {
        let slot = self.slots[idx].as_mut().expect("live slot");
        let (op, nbytes) = match slot.kind {
            Kind::Read => (0, slot.user.as_ref().unwrap().len()),
            Kind::Write => (1, slot.user.as_ref().unwrap().len()),
            Kind::Flush => (2, 0),
        };
        if nbytes > 0 && slot.dma.is_none() {
            let Some(d) = self.pool.get(nbytes) else { return false };
            if slot.kind == Kind::Write {
                // SAFETY: d.cap >= nbytes; distinct allocations.
                unsafe { std::ptr::copy_nonoverlapping(slot.user.as_ref().unwrap().as_ptr(), d.ptr.as_ptr(), nbytes) };
            }
            slot.dma = Some(d);
        }
        self.seq += 1;
        slot.seq = self.seq;
        let ticket = Box::into_raw(Box::new(Ticket { reaped: self.reaped.get(), idx, seq: self.seq }));
        let buf = slot.dma.as_ref().map_or(std::ptr::null_mut(), |d| d.ptr.as_ptr().cast());
        let lba = self.base_lba + slot.off / self.sector;
        let count = (nbytes as u64 / self.sector) as u32;
        let active = Active::enter();
        // SAFETY: the DMA buffer stays in the slot until the completion; the
        // ticket is freed by the callback (or below if never submitted).
        let rc = if active.is_none() { -libc::ENXIO } else { unsafe { owfs_spdk_submit(self.dev.raw.as_ptr(), self.qp.as_ptr(), op, buf, lba, count, ticket.cast()) } };
        drop(active);
        if rc == 0 {
            return true;
        }
        // SAFETY: not submitted, so the callback will never see it.
        drop(unsafe { Box::from_raw(ticket) });
        if rc == -libc::ENOMEM {
            return false;
        }
        if rc == -libc::ENXIO {
            self.failed = true;
        }
        self.early.push((idx, nvme_error(rc)));
        true
    }

    fn retry_pending(&mut self) {
        while let Some(&idx) = self.pending.front() {
            if self.failed {
                self.pending.pop_front();
                self.early.push((idx, io::Error::other("NVMe queue pair failed")));
                continue;
            }
            if !self.issue(idx) {
                // Nothing in flight to free resources: give up on this op.
                if self.inflight_count() == self.pending.len() {
                    self.pending.pop_front();
                    self.early.push((idx, io::Error::new(io::ErrorKind::OutOfMemory, "no SPDK DMA memory (raise OWFS_SPDK_MEM_MB)")));
                    continue;
                }
                break;
            }
            self.pending.pop_front();
        }
    }

    fn finish(&mut self, idx: usize, result: io::Result<()>, out: &mut Vec<Completion>) {
        let mut slot = self.slots[idx].take().expect("live slot");
        self.free.push(idx);
        if let (Kind::Read, Ok(()), Some(d), Some(u)) = (slot.kind, &result, &slot.dma, slot.user.as_mut()) {
            // SAFETY: the read filled d[..u.len()]; distinct allocations.
            unsafe { std::ptr::copy_nonoverlapping(d.ptr.as_ptr(), u.as_mut_ptr(), u.len()) };
        }
        if let Some(d) = slot.dma.take() {
            self.pool.put(d);
        }
        out.push(Completion { tag: slot.tag, buf: slot.user, result });
    }

    /// Fail everything still owned by the device (after a qpair failure).
    fn fail_all(&mut self, out: &mut Vec<Completion>) {
        let live: Vec<usize> = (0..self.slots.len()).filter(|&i| self.slots[i].is_some()).collect();
        for idx in live {
            self.finish(idx, Err(io::Error::other("NVMe queue pair failed (controller or transport lost)")), out);
        }
        self.pending.clear();
        self.early.clear();
    }
}

impl IoQueue for SpdkQueue {
    fn name(&self) -> &'static str {
        "spdk"
    }
    fn capacity(&self) -> usize {
        self.slots.len()
    }
    fn inflight(&self) -> usize {
        self.inflight_count()
    }

    fn submit(&mut self, tag: u64, op: Op) -> io::Result<()> {
        let idx = self.free.pop().ok_or_else(|| io::Error::other("spdk queue full"))?;
        let (kind, off, user) = match op {
            Op::Read { off, buf } => (Kind::Read, off, Some(buf)),
            Op::Write { off, buf } => (Kind::Write, off, Some(buf)),
            Op::Flush => (Kind::Flush, 0, None),
        };
        self.slots[idx] = Some(Slot { tag, kind, off, user, dma: None, seq: 0 });
        if let Some(u) = &self.slots[idx].as_ref().unwrap().user {
            let n = u.len() as u64;
            if n == 0 || !off.is_multiple_of(self.sector) || !n.is_multiple_of(self.sector) || off.checked_add(n).is_none_or(|e| e > self.len) {
                self.early.push((
                    idx,
                    io::Error::new(io::ErrorKind::InvalidInput, format!("I/O {off}+{n} outside the device or not sector-aligned")),
                ));
                return Ok(());
            }
        }
        if self.failed {
            self.early.push((idx, io::Error::other("NVMe queue pair failed")));
        } else if !self.pending.is_empty() || !self.issue(idx) {
            self.pending.push_back(idx); // keep order behind earlier waiters
        }
        Ok(())
    }

    fn poll(&mut self, out: &mut Vec<Completion>, min: usize) -> io::Result<()> {
        let mut got = 0;
        loop {
            self.retry_pending();
            if !self.failed {
                let active = Active::enter();
                // SAFETY: the qpair is ours and used only from this thread.
                let rc = if active.is_none() { -libc::ENXIO } else { unsafe { owfs_spdk_poll(self.qp.as_ptr(), 0) } };
                drop(active);
                if rc < 0 {
                    tracing::error!(rc, "SPDK queue pair failed; failing all I/O on it");
                    self.failed = true;
                }
            }
            // SAFETY: callbacks only run inside owfs_spdk_poll/submit above.
            let reaped = std::mem::take(unsafe { &mut *self.reaped.get() });
            for (idx, seq, status) in reaped {
                if self.slots[idx].as_ref().is_some_and(|s| s.seq == seq) {
                    let r = if status == 0 { Ok(()) } else { Err(nvme_error(status)) };
                    self.finish(idx, r, out);
                    got += 1;
                }
            }
            for (idx, e) in std::mem::take(&mut self.early) {
                self.finish(idx, Err(e), out);
                got += 1;
            }
            if self.failed {
                let before = out.len();
                self.fail_all(out);
                got += out.len() - before;
            }
            if got >= min || self.inflight_count() == 0 {
                return Ok(());
            }
            std::hint::spin_loop();
        }
    }
}

impl Drop for SpdkQueue {
    fn drop(&mut self) {
        // Frees outstanding requests (their callbacks may run now and push to
        // `reaped`, which is still alive), then the slots' buffers drop.
        if let Some(_a) = Active::enter() {
            // SAFETY: the qpair is ours; freed once.
            unsafe { owfs_spdk_qpair_free(self.qp.as_ptr()) };
        }
    }
}
