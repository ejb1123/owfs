use clap::{Parser, Subcommand};
use io_uring::{opcode, types};
use libublk::ctrl::UblkCtrl;
use libublk::helpers::IoBuf;
use libublk::io::{UblkDev, UblkQueue};
use libublk::{BufDesc, UblkError, UblkFlags};
use crate::session::{errno, Session, RENEW_EVERY};
use crate::volume::Volumes;
use owfs_core::lat::{self, Stage};
use std::io::{BufRead, Write};
use std::os::fd::RawFd;
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::oneshot;

#[derive(Parser)]
#[command(about = "Map owfs volumes to local block devices (/dev/ublkbN) via ublk", version)]
struct Cli {
    /// Metadata service URL(s).
    #[arg(long, global = true, default_value_t = owfs_client::meta::default_meta_url())]
    meta: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create /dev/ublkbN for a volume (`name` or `name@snapshot`), print its
    /// path, and keep serving it in the background.
    Map {
        export: String,
        /// Hardware queues, one serving thread each (default: min(4, cores)).
        #[arg(long)]
        queues: Option<u16>,
        /// Requests in flight per queue.
        #[arg(long, default_value_t = 64)]
        depth: u16,
        /// Largest single request in bytes.
        #[arg(long, default_value_t = 512 << 10)]
        max_io: u32,
        /// Write-back buffer, in stripes.
        #[arg(long, default_value_t = 64)]
        max_dirty: usize,
        /// Stay in the foreground (logs to stderr).
        #[arg(long)]
        foreground: bool,
        /// Acknowledge writes only once they are durable in the cluster: the
        /// device presents no volatile write cache (sysfs `write_cache` reads
        /// "write through") and every write goes to the volume as FUA. Same
        /// as the volume's write-through property or `OWFS_WRITE_THROUGH=1`.
        #[arg(long)]
        write_through: bool,
    },
    /// Remove a mapped device: `/dev/ublkbN` or `N`. Buffered writes are
    /// written back and the write lease is released before it goes.
    Unmap { device: String },
    /// List ublk devices served by owfs.
    List,
    /// Serve every volume mapped on this host from one process and one
    /// runtime (`OWFS_THREADS` workers, `OWFS_CPUS`): while it runs, `map`
    /// hands volumes to it over its socket (`OWFS_UBLK_HOST_SOCK`, default
    /// /run/owfs/ublk-host.sock; `OWFS_UBLK_HOST=off` keeps a process per
    /// volume). SIGTERM unmaps every device cleanly (write-back, lease
    /// release) and exits. Stays in the foreground (logs to stderr).
    Host,
    /// Internal: stop device N (STOP_DEV) from a separate process. A mapped
    /// device's server runs this on SIGTERM so that it never blocks in a stop
    /// itself while it still holds the device.
    #[command(hide = true)]
    StopDev { id: i32 },
}

pub fn main() {
    let cli = Cli::parse();
    let code = match cli.cmd {
        Cmd::Map { export, queues, depth, max_io, max_dirty, foreground, write_through } => {
            let queues = queues.unwrap_or_else(default_queues);
            if write_through {
                // The session reads it too (the volume property's override).
                std::env::set_var("OWFS_WRITE_THROUGH", "1");
            }
            let opts = MapOpts { meta: cli.meta, export, queues, depth, max_io, max_dirty };
            if !foreground {
                // A running host daemon serves it; otherwise a process of its own.
                if let Some(code) = crate::ublk_host::try_map(&opts, write_through || write_through_env()) {
                    std::process::exit(code);
                }
            }
            if foreground {
                init_logging();
                serve(opts)
            } else {
                background(opts)
            }
        }
        Cmd::Unmap { device } => unmap(&device),
        Cmd::List => list(),
        Cmd::Host => {
            init_logging();
            crate::ublk_host::run(cli.meta)
        }
        Cmd::StopDev { id } => stop_dev(id),
    };
    std::process::exit(code);
}

/// One queue (thread + io_uring) per core up to 4: the kernel spreads
/// submitters over them; more than that only adds idle threads per volume.
pub(crate) fn default_queues() -> u16 {
    std::thread::available_parallelism().map_or(1, |n| n.get().min(4)) as u16
}

pub(crate) fn init_logging() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
}

pub(crate) struct MapOpts {
    pub(crate) meta: String,
    pub(crate) export: String,
    pub(crate) queues: u16,
    pub(crate) depth: u16,
    pub(crate) max_io: u32,
    pub(crate) max_dirty: usize,
}

/// Re-run ourselves in the foreground as a detached child, wait until it
/// reports the device (or fails), print the result and exit. The child keeps
/// serving; its log goes to /run/owfs/ublk-<export>.log (or /tmp).
fn background(o: MapOpts) -> i32 {
    use std::os::unix::process::CommandExt;
    let dir = if std::fs::create_dir_all("/run/owfs").is_ok() { "/run/owfs" } else { "/tmp" };
    let log_path = format!("{dir}/ublk-{}.log", o.export.replace('/', "_"));
    let log = match std::fs::OpenOptions::new().create(true).append(true).open(&log_path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("owfs-ublk: can't open log {log_path}: {e}");
            return 1;
        }
    };
    let exe = std::env::current_exe().expect("own path");
    let mut cmd = std::process::Command::new(exe);
    cmd.args(["--meta", &o.meta, "map", &o.export, "--foreground"])
        .args(["--queues", &o.queues.to_string(), "--depth", &o.depth.to_string()])
        .args(["--max-io", &o.max_io.to_string(), "--max-dirty", &o.max_dirty.to_string()])
        .env("OWFS_UBLK_READY_FD", "1") // OWFS_WRITE_THROUGH is inherited
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(log);
    // Own session: survives the caller's terminal going away.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("owfs-ublk: {e}");
            return 1;
        }
    };
    let mut line = String::new();
    let _ = std::io::BufReader::new(child.stdout.take().unwrap()).read_line(&mut line);
    match line.trim() {
        dev if dev.starts_with("/dev/") => {
            println!("{dev}");
            0
        }
        _ => {
            let _ = child.wait();
            let tail = std::fs::read_to_string(&log_path).unwrap_or_default();
            let last = tail.lines().rev().find(|l| !l.trim().is_empty()).unwrap_or("unknown error");
            eprintln!("owfs-ublk: failed to map {}: {last}", o.export);
            1
        }
    }
}

/// A request handed from a queue thread to the tokio side.
struct Req {
    op: u32,
    off: u64,
    len: u32,
    fua: bool,
    data: Data,
    reply: oneshot::Sender<(i32, Vec<u8>)>,
    /// Written once `reply` is filled: wakes the tag's task.
    efd: RawFd,
    /// When the queue thread handed it over (latency stages).
    t: lat::Stamp,
}

/// Where a request's data lives.
enum Data {
    /// Copy mode: the kernel copied a write's data into the tag buffer; it
    /// is handed over by pointer (the tag task doesn't touch the buffer until
    /// the reply) and a read's result is copied back by the tag task.
    Buf(*const u8),
    /// User-copy mode (`UBLK_F_USER_COPY`): the handler moves data between
    /// the request and its own buffers with pread/pwrite on /dev/ublkcN at
    /// `pos`: a write's data lands in the Vec given to the session, a read's
    /// Vec goes straight to the request, no tag buffer in between.
    User { cdev: RawFd, pos: u64 },
}
unsafe impl Send for Data {}

/// pread/pwrite all of `len` bytes at `pos` (the ublk char device may
/// return short counts).
fn rw_all(fd: RawFd, ptr: *mut u8, len: usize, pos: u64, write: bool) -> std::io::Result<()> {
    let mut done = 0;
    while done < len {
        let r = unsafe {
            if write {
                libc::pwrite(fd, ptr.add(done).cast(), len - done, (pos + done as u64) as libc::off_t)
            } else {
                libc::pread(fd, ptr.add(done).cast(), len - done, (pos + done as u64) as libc::off_t)
            }
        };
        match r {
            r if r > 0 => done += r as usize,
            0 => return Err(std::io::ErrorKind::UnexpectedEof.into()),
            _ => {
                let e = std::io::Error::last_os_error();
                if e.kind() != std::io::ErrorKind::Interrupted {
                    return Err(e);
                }
            }
        }
    }
    Ok(())
}

/// Wakes a tag's task when dropped: after the reply is sent, or if the
/// request's future is dropped unfinished (runtime shutting down), in which
/// case the tag sees no reply and completes the request with EIO instead
/// of waiting forever.
struct Wake(RawFd);
impl Drop for Wake {
    fn drop(&mut self) {
        let one = 1u64.to_ne_bytes();
        unsafe { libc::write(self.0, one.as_ptr().cast(), 8) };
    }
}

/// Run one request on the tokio side and wake the tag's task. The session's
/// request future is large (the whole segment read/write state machine);
/// it is boxed where it starts, on the worker, so that spawning this one
/// from the queue thread copies only a few words instead of all of it
/// (that copy was 14% of a host daemon's CPU at qd64).
async fn run_req(session: Arc<Session>, req: Req) {
    let _wake = Wake(req.efd); // dropped last: after `reply` is sent
    lat::record(Stage::UblkToTokio, req.t);
    let t = lat::start();
    let out = match req.data {
        Data::Buf(p) => {
            let data = if req.op == libublk::sys::UBLK_IO_OP_WRITE {
                // SAFETY: the tag buffer holds `len` bytes of this write and
                // is left alone by its task until we reply.
                unsafe { std::slice::from_raw_parts(p, req.len as usize) }
            } else {
                &[]
            };
            Box::pin(handle(&session, req.op, req.off, req.len, req.fua, data)).await
        }
        Data::User { cdev, pos } => {
            if req.op == libublk::sys::UBLK_IO_OP_WRITE {
                let mut v: Vec<u8> = Vec::with_capacity(req.len as usize);
                let tc = lat::start();
                let copied = rw_all(cdev, v.as_mut_ptr(), req.len as usize, pos, false);
                lat::record(Stage::UblkUserCopy, tc);
                match copied {
                    Ok(()) => {
                        unsafe { v.set_len(req.len as usize) }; // fully read above
                        Box::pin(handle(&session, req.op, req.off, req.len, req.fua, &v)).await
                    }
                    Err(e) => (-e.raw_os_error().unwrap_or(libc::EIO), Vec::new()),
                }
            } else {
                let (res, mut out) = Box::pin(handle(&session, req.op, req.off, req.len, req.fua, &[])).await;
                if res > 0 && !out.is_empty() {
                    let tc = lat::start();
                    let copied = rw_all(cdev, out.as_mut_ptr(), out.len(), pos, true);
                    lat::record(Stage::UblkUserCopy, tc);
                    if let Err(e) = copied {
                        tracing::warn!("ublk user copy: {e}");
                        (-libc::EIO, Vec::new())
                    } else {
                        (res, Vec::new())
                    }
                } else {
                    (res, out)
                }
            }
        }
    };
    let _ = req.reply.send(out);
    lat::record(Stage::UblkTask, t);
}

fn serve(o: MapOpts) -> i32 {
    owfs_core::cpus::init_process();
    let workers = owfs_core::worker_threads(4); // one process per volume
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .on_thread_start(owfs_core::cpus::worker_hook(workers))
        .enable_all()
        .build()
        .expect("tokio runtime");
    let vols = match rt.block_on(Volumes::connect(&o.meta)) {
        Ok(v) => v,
        Err(e) => {
            tracing::error!(export = %o.export, "{e}");
            return 1;
        }
    };
    // `OWFS_METRICS_ADDR` / `OWFS_METRICS_TEXTFILE_DIR` (see `metrics::export_from_env`).
    let _metrics = crate::metrics::export_from_env(&format!("ublk-{}", o.export), None);

    // Unmap stops the device from its own process; SIGTERM makes us start a
    // helper process that does. Either way run_target then returns.
    let stopper: Arc<std::sync::Mutex<Option<std::process::Child>>> = Arc::default();
    let (stopper_slot, handle) = (stopper.clone(), rt.handle().clone());
    let hooks = DeviceHooks {
        queue_rts: Vec::new(),
        ready: Box::new(|r| match r {
            Ok(path) => {
                if std::env::var_os("OWFS_UBLK_READY_FD").is_some() {
                    let mut out = std::io::stdout();
                    let _ = writeln!(out, "{path}");
                    let _ = out.flush();
                } else {
                    println!("{path}");
                }
            }
            Err(e) => tracing::error!("{e}"),
        }),
        created: Box::new(move |id| {
            handle.spawn(async move {
                let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
                tracing::info!("stopping device");
                if let Some(child) = spawn_stop_helper(id) {
                    *stopper_slot.lock().unwrap() = Some(child);
                }
            });
        }),
        // Let the stop helper (if a signal started one) finish before the
        // device is deleted.
        before_delete: Box::new(move || {
            if let Some(mut child) = stopper.lock().unwrap().take() {
                let _ = child.wait();
            }
        }),
    };
    run_device(rt.handle(), &vols, &o, write_through_env(), hooks)
}

/// The stop of device `id` runs in a helper process, never in the process
/// serving it: STOP_DEV waits for every in-flight request to be answered,
/// and only the serving process's queue threads and runtime answer them.
/// Had that process issued the stop and then exited (or been killed) while
/// it waited, its open /dev/ublkcN would keep the kernel from aborting those
/// requests: a circular wait that wedges the device in the kernel.
/// Meanwhile it keeps serving until the queues see ABORT and run_target
/// returns.
pub(crate) fn spawn_stop_helper(id: i32) -> Option<std::process::Child> {
    match std::process::Command::new(std::env::current_exe().expect("own path"))
        .args(["stop-dev", &id.to_string()])
        .stdin(std::process::Stdio::null())
        .spawn()
    {
        Ok(child) => Some(child),
        Err(e) => {
            tracing::error!("can't start the stop helper: {e} (stop with owfs-ublk unmap)");
            None
        }
    }
}

/// What the caller of `run_device` hears about and adds, per device.
pub(crate) struct DeviceHooks {
    /// Runtimes for the queue threads' requests, round robin per request
    /// (a host daemon's per-core runtimes for this device). Empty: the
    /// device's own runtime, as a volume process does.
    pub(crate) queue_rts: Vec<tokio::runtime::Handle>,
    /// The block device's path once it serves, or why it couldn't start.
    pub(crate) ready: Box<dyn FnOnce(Result<String, String>) + Send>,
    /// The device id, as soon as the device exists (before it serves).
    pub(crate) created: Box<dyn FnOnce(i32) + Send>,
    /// After every queue has unwound, before the device is deleted.
    pub(crate) before_delete: Box<dyn FnOnce() + Send>,
}

/// Open `o.export`, create its ublk device and serve it on `rt` until the
/// device is stopped (unmap, or a stop helper); then delete the device,
/// write back and release the lease. Blocks the calling thread, which must
/// not be one of `rt`'s workers. Everything here is this device's own:
/// session, lease ticker, resize watch, write-through, queue threads.
/// `write_through`: make the device write-through regardless of the
/// volume's flag (`map --write-through`, `OWFS_WRITE_THROUGH`).
pub(crate) fn run_device(rt: &tokio::runtime::Handle, vols: &Volumes, o: &MapOpts, write_through: bool, hooks: DeviceHooks) -> i32 {
    let DeviceHooks { queue_rts, ready, created, before_delete } = hooks;
    let ready = Arc::new(std::sync::Mutex::new(Some(ready)));
    let tell = {
        let ready = ready.clone();
        move |r: Result<String, String>| {
            if let Some(f) = ready.lock().unwrap().take() {
                f(r)
            }
        }
    };
    let session = match rt.block_on(Session::open(vols, &o.export, o.max_dirty)) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            tell(Err(format!("{}: {e}", o.export)));
            return 1;
        }
    };
    let size = rt.block_on(session.size());
    let read_only = session.read_only();
    // The volume's own flag (W11), or the caller's (--write-through / OWFS_WRITE_THROUGH).
    let write_through = !read_only && (write_through || session.write_through());
    if write_through {
        tracing::info!(export = %o.export, "write-through: no volatile cache, every write is FUA");
    }

    // Queue threads spawn each request straight onto the runtime.
    let queue_rts: Arc<[tokio::runtime::Handle]> = if queue_rts.is_empty() { Arc::new([rt.clone()]) } else { queue_rts.into() };
    let loads: Arc<[std::sync::atomic::AtomicUsize]> = queue_rts.iter().map(|_| Default::default()).collect();
    let spawner = Spawner { rts: queue_rts, loads, home: 0, next: Arc::default(), session: session.clone(), write_through };
    // Device id, once the device exists (for online resize).
    let dev_id = Arc::new(std::sync::atomic::AtomicI32::new(-1));
    let ticker = {
        let (session, dev_id) = (session.clone(), dev_id.clone());
        let export = o.export.clone();
        rt.spawn(async move {
            let mut t = tokio::time::interval(RENEW_EVERY);
            let mut last_log = std::time::Instant::now();
            let mut last = owfs_wire::rdma::stats();
            // SIGHUP: re-check the volume size now (the Proxmox plugin sends
            // it after a resize, so a mapped device grows before a VM opens it).
            let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).expect("signal");
            loop {
                tokio::select! {
                    _ = t.tick() => session.tick().await,
                    _ = hup.recv() => {}
                }
                // Data transport, once a minute when anything moved.
                if last_log.elapsed() >= std::time::Duration::from_secs(60) {
                    let now = owfs_wire::rdma::stats();
                    if now != last {
                        tracing::info!(
                            rdma_conns = now.conns_open,
                            rdma_requests = now.requests - last.requests,
                            tcp_fallbacks = now.tcp_fallbacks - last.tcp_fallbacks,
                            connect_failures = now.connect_failures - last.connect_failures,
                            pool_mib = now.pool_bytes >> 20,
                            pool_in_use_mib = now.pool_in_use >> 20,
                            "data transport (last minute)"
                        );
                    }
                    (last, last_log) = (now, std::time::Instant::now());
                }
                // Online resize: the volume grew (owfsctl volume resize while
                // attached); grow the kernel device to match.
                if let Ok(Some(size)) = session.refresh_size().await {
                    let id = dev_id.load(std::sync::atomic::Ordering::Relaxed);
                    if id >= 0 {
                        let r = tokio::task::spawn_blocking(move || UblkCtrl::new_simple(id).and_then(|c| c.update_size(size))).await;
                        match r {
                            Ok(Ok(_)) => tracing::info!(%export, size, "volume grew: device resized"),
                            Ok(Err(e)) => tracing::warn!(%export, size, "volume grew but the device can't be resized: {e} (remap to see the new size)"),
                            Err(e) => tracing::warn!("resize task: {e}"),
                        }
                    }
                }
            }
        })
    };

    // Ask for live resize (Linux 6.16+); older kernels reject the flag.
    let build = |flags: u64| {
        libublk::ctrl::UblkCtrlBuilder::default()
            .name("owfs")
            .id(-1)
            .nr_queues(o.queues)
            .depth(o.depth)
            .io_buf_bytes(o.max_io)
            .ctrl_flags(flags)
            .dev_flags(UblkFlags::UBLK_DEV_F_ADD_DEV)
            .build()
    };
    // User copy (Linux 6.4+) unless OWFS_UBLK_COPY=kernel; fall back to the
    // tag-buffer copy mode when the kernel refuses it. Also skip the kernel's
    // partition scan (Linux 6.17+): volumes are whole disks for VMs, and a
    // scan racing an early stop left devices stuck in del_gendisk, blocking
    // udev and every sync() on the host.
    const NO_AUTO_PART_SCAN: u64 = 1 << 18; // UBLK_F_NO_AUTO_PART_SCAN
    let user_copy = std::env::var("OWFS_UBLK_COPY").map_or(true, |v| v != "kernel");
    let uc = if user_copy { libublk::sys::UBLK_F_USER_COPY as u64 } else { 0 };
    let resize = libublk::sys::UBLK_F_UPDATE_SIZE as u64;
    // Newest flags first; drop them one by one until the kernel accepts.
    let mut built = build(uc | resize | NO_AUTO_PART_SCAN);
    for f in [uc | resize, uc, resize | NO_AUTO_PART_SCAN, resize, 0] {
        if built.is_ok() {
            break;
        }
        built = build(f);
    }
    let ctrl = match built {
        Ok(c) => c,
        Err(e) => {
            tell(Err(format!("creating ublk device failed: {e} (is ublk_drv loaded, and are we root?)")));
            ticker.abort();
            rt.block_on(session.close());
            return 1;
        }
    };
    let depth = o.depth;
    let tgt_init = move |dev: &mut UblkDev| {
        dev.set_default_params(size);
        let p = &mut dev.tgt.params;
        if write_through {
            // No volatile cache: the kernel sends neither FLUSH nor FUA, and
            // every completion means durable (see Spawner::send).
            p.basic.attrs &= !(libublk::sys::UBLK_ATTR_VOLATILE_CACHE | libublk::sys::UBLK_ATTR_FUA);
        } else {
            p.basic.attrs |= libublk::sys::UBLK_ATTR_VOLATILE_CACHE | libublk::sys::UBLK_ATTR_FUA;
        }
        if read_only {
            p.basic.attrs |= libublk::sys::UBLK_ATTR_READ_ONLY;
        } else {
            p.types |= libublk::sys::UBLK_PARAM_TYPE_DISCARD;
            p.discard.discard_granularity = 4096;
            p.discard.max_discard_sectors = u32::MAX >> 9;
            p.discard.max_write_zeroes_sectors = u32::MAX >> 9;
            p.discard.max_discard_segments = 1;
        }
        // Room for each tag's command plus its eventfd read.
        dev.tgt.sq_depth = depth * 2;
        dev.tgt.cq_depth = depth * 2;
        Ok(())
    };
    let export = o.export.clone();
    let tell_ready = tell.clone();
    let on_ready = move |c: &UblkCtrl| {
        let path = c.get_bdev_path();
        tracing::info!(device = %path, export = %export, size, read_only, "ublk device ready");
        tell_ready(Ok(path));
    };
    let user_copy = ctrl.dev_info().flags & libublk::sys::UBLK_F_USER_COPY as u64 != 0;
    tracing::info!(export = %o.export, queues = o.queues, depth = o.depth, user_copy, "ublk device created");
    let q_fn = move |qid: u16, dev: &UblkDev| {
        // Each queue has its own core.
        let tx = Spawner { home: qid as usize % spawner.rts.len(), next: Arc::default(), ..spawner.clone() };
        queue(qid, dev, tx, user_copy)
    };

    let id = ctrl.dev_info().dev_id as i32;
    dev_id.store(id, std::sync::atomic::Ordering::Relaxed);
    created(id);
    let result = ctrl.run_target(tgt_init, q_fn, on_ready);
    // Never ready (no-op if it was): whoever waits for the path hears why.
    tell(Err(match &result {
        Err(e) => format!("{}: ublk: {e}", o.export),
        Ok(_) => format!("{}: the device stopped before it was ready", o.export),
    }));
    // Every queue has unwound (each tag answered its request before it saw
    // ABORT) and the device's char file is closed.
    before_delete();
    drop(ctrl); // deletes the device

    ticker.abort();
    rt.block_on(session.close());
    tracing::info!(export = %o.export, "unmapped; buffered writes written back, lease released");
    match result {
        Ok(_) => 0,
        Err(e) => {
            tracing::error!(export = %o.export, "ublk: {e}");
            1
        }
    }
}

/// Serve one ublk request on the tokio side. Returns (result, read data):
/// result is bytes done, or a negative errno.
async fn handle(s: &Session, op: u32, off: u64, len: u32, fua: bool, data: &[u8]) -> (i32, Vec<u8>) {
    use libublk::sys::*;
    let done = |r: Result<(), owfs_client::ClientError>| match r {
        Ok(()) => (len as i32, Vec::new()),
        Err(e) => (-errno(&e), Vec::new()),
    };
    match op {
        UBLK_IO_OP_READ => {
            s.refresh_if_due().await;
            match s.read(off, len as u64).await {
                Ok(d) => (d.len() as i32, d),
                Err(e) => (-errno(&e), Vec::new()),
            }
        }
        UBLK_IO_OP_WRITE => done(s.write(off, data, fua).await),
        UBLK_IO_OP_FLUSH => match s.flush().await {
            Ok(()) => (0, Vec::new()),
            Err(e) => (-errno(&e), Vec::new()),
        },
        UBLK_IO_OP_DISCARD | UBLK_IO_OP_WRITE_ZEROES => done(s.zero(off, len as u64, fua).await),
        _ => (-libc::EOPNOTSUPP, Vec::new()),
    }
}

/// `OWFS_WRITE_THROUGH=1` (set by `map --write-through`, or by hand).
pub(crate) fn write_through_env() -> bool {
    std::env::var("OWFS_WRITE_THROUGH").is_ok_and(|v| v == "1" || v == "true")
}

/// FUA for one request: a write-through device makes every data-changing
/// request durable before it completes; reads and flushes are unchanged.
fn effective_fua(op: u32, fua: bool, write_through: bool) -> bool {
    use libublk::sys::*;
    fua || (write_through && matches!(op, UBLK_IO_OP_WRITE | UBLK_IO_OP_WRITE_ZEROES | UBLK_IO_OP_DISCARD))
}

/// Hands requests from queue threads to the tokio runtime(s).
#[derive(Clone)]
struct Spawner {
    /// One runtime (a volume process), or a host daemon's per-core runtimes
    /// for this device with their requests in flight (`loads`, same order).
    rts: Arc<[tokio::runtime::Handle]>,
    loads: Arc<[std::sync::atomic::AtomicUsize]>,
    /// This queue's own core (index into `rts`).
    home: usize,
    /// Round-robin position of the alternative core.
    next: Arc<std::sync::atomic::AtomicUsize>,
    session: Arc<Session>,
    /// Every write/zero/discard is FUA (the device has no volatile cache).
    write_through: bool,
}

impl Spawner {
    fn send(&self, mut req: Req) {
        req.fua = effective_fua(req.op, req.fua, self.write_through);
        let n = self.rts.len();
        if n == 1 {
            self.rts[0].spawn(run_req(self.session.clone(), req));
            return;
        }
        let i = pick_core(&self.loads, self.home, self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        let load = CoreLoad::new(self.loads.clone(), i);
        let session = self.session.clone();
        self.rts[i].spawn(async move {
            let _load = load;
            run_req(session, req).await
        });
    }
}

/// Two choices: the queue's own core, unless the next core in rotation has
/// at least `SPILL_MARGIN` fewer requests in flight. Even load (many
/// volumes) keeps every queue on its own core (locality: spilling on any
/// difference cost 25% of 4k read IOPS with 8 volumes); one busy queue (a
/// lone volume with one submitting CPU) spills onto the device's other
/// cores.
const SPILL_MARGIN: usize = 8;

fn pick_core(loads: &[std::sync::atomic::AtomicUsize], home: usize, turn: usize) -> usize {
    use std::sync::atomic::Ordering::Relaxed;
    let n = loads.len();
    let alt = (home + 1 + turn % (n - 1).max(1)) % n;
    if alt != home && loads[alt].load(Relaxed) + SPILL_MARGIN <= loads[home].load(Relaxed) {
        alt
    } else {
        home
    }
}

/// A request in flight on core `i` (counted while its future lives).
struct CoreLoad(Arc<[std::sync::atomic::AtomicUsize]>, usize);
impl CoreLoad {
    fn new(loads: Arc<[std::sync::atomic::AtomicUsize]>, i: usize) -> Self {
        loads[i].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        CoreLoad(loads, i)
    }
}
impl Drop for CoreLoad {
    fn drop(&mut self) {
        self.0[self.1].fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// One ublk queue: a local executor with one task per tag.
fn queue(qid: u16, dev: &UblkDev, tx: Spawner, user_copy: bool) {
    owfs_core::cpus::pin_thread();
    let q = Rc::new(match UblkQueue::new(qid, dev) {
        Ok(q) => q,
        Err(e) => {
            tracing::error!(qid, "queue setup failed: {e}");
            return;
        }
    });
    let exe = Rc::new(smol::LocalExecutor::new());
    let mut tasks = Vec::new();
    for tag in q.tags() {
        let (q, tx) = (q.clone(), tx.clone());
        tasks.push(exe.spawn(async move {
            match tag_task(&q, qid, tag, tx, user_copy).await {
                Err(UblkError::QueueIsDown) | Ok(()) => {}
                Err(e) => tracing::error!(tag, "ublk io task failed: {e}"),
            }
        }));
    }
    let e2 = exe.clone();
    smol::block_on(exe.run(async move {
        let run_ops = || while e2.try_tick() {};
        let done = || tasks.iter().all(|t| t.is_finished());
        if let Err(e) = libublk::wait_and_handle_io_events(&q, None, run_ops, done).await {
            tracing::error!(qid, "ublk queue loop: {e}");
        }
    }));
}

async fn tag_task(q: &UblkQueue<'_>, qid: u16, tag: u16, tx: Spawner, user_copy: bool) -> Result<(), UblkError> {
    let efd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
    if efd < 0 {
        return Err(UblkError::OtherError(-libc::EMFILE));
    }
    struct Fd(RawFd);
    impl Drop for Fd {
        fn drop(&mut self) {
            unsafe { libc::close(self.0) };
        }
    }
    let _guard = Fd(efd);

    // Copy mode: a buffer per tag the kernel copies into and out of.
    // User copy: none (the handler copies with pread/pwrite).
    let mut buf = (!user_copy).then(|| IoBuf::<u8>::new(q.dev.dev_info.max_io_buf_bytes as usize));
    let cdev = q.dev.tgt.fds[0];
    let pos = libublk::io::UblkIOCtx::ublk_user_copy_pos(qid, tag, 0);
    match &buf {
        Some(b) => q.submit_io_prep_cmd(tag, BufDesc::Slice(b.as_slice()), 0, Some(b)).await?,
        None => q.submit_io_prep_cmd(tag, BufDesc::Slice(&[]), 0, None).await?,
    };
    loop {
        let iod = q.get_iod(tag);
        let t = lat::start();
        let op = iod.op_flags & 0xff;
        let fua = iod.op_flags & libublk::sys::UBLK_IO_F_FUA != 0;
        let off = iod.start_sector << 9;
        let len = iod.nr_sectors << 9;
        let data = match &buf {
            Some(b) => Data::Buf(b.as_slice().as_ptr()),
            None => Data::User { cdev, pos },
        };

        let (reply, mut rx) = oneshot::channel();
        tx.send(Req { op, off, len, fua, data, reply, efd, t });
        // Wait, through this queue's io_uring, for the eventfd.
        let mut val = [0u8; 8];
        let sqe = opcode::Read::new(types::Fd(efd), val.as_mut_ptr(), 8).build();
        if let Err(e) = libublk::uring_async::ublk_submit_sqe_async(sqe, libublk::UblkUringData::Target as u64).await {
            // Never leave a request unanswered (a stop would wait on it
            // forever): wait for the reply synchronously, then commit.
            tracing::warn!(tag, "ublk: waiting for the reply via io_uring failed ({e}); blocking read");
            let mut v = [0u8; 8];
            while unsafe { libc::read(efd, v.as_mut_ptr().cast(), 8) } < 0
                && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
            {}
        }
        let res = match rx.try_recv() {
            Ok((res, out)) => {
                if let (Some(b), true) = (&mut buf, res > 0 && !out.is_empty()) {
                    b.as_mut_slice()[..out.len()].copy_from_slice(&out);
                }
                res
            }
            Err(_) => -libc::EIO, // tokio side gone (shutting down)
        };
        lat::record(Stage::UblkTotal, t);
        match &buf {
            Some(b) => q.submit_io_commit_cmd(tag, BufDesc::Slice(b.as_slice()), res).await?,
            None => q.submit_io_commit_cmd(tag, BufDesc::Slice(&[]), res).await?,
        };
    }
}

pub(crate) fn parse_dev(d: &str) -> Option<i32> {
    d.trim_start_matches("/dev/ublkb").trim_start_matches("/dev/ublkc").parse().ok()
}

fn unmap(device: &str) -> i32 {
    let Some(id) = parse_dev(device) else {
        eprintln!("owfs-ublk: {device:?} isn't /dev/ublkbN or N");
        return 1;
    };
    let pid = UblkCtrl::new_simple(id).ok().map(|c| c.dev_info().ublksrv_pid);
    let alive = |p: i32| p > 0 && unsafe { libc::kill(p, 0) } == 0;
    match pid {
        Some(pid) if alive(pid) => {
            // Stop from this process (as ublksrv's `ublk del` does): the
            // server keeps answering in-flight requests while we wait here,
            // then sees its queues abort, writes back, releases the lease and
            // deletes the device. Never kill it: a server blocked or busy in
            // a stop that dies leaves the device wedged in the kernel.
            if let Err(e) = UblkCtrl::new_simple(id).and_then(|c| c.kill_dev()) {
                eprintln!("owfs-ublk: stopping {device}: {e}");
            }
            if crate::ublk_host::is_host_pid(pid) {
                // A host daemon serves other devices too: wait for this one.
                return crate::ublk_host::wait_unmapped(id, device);
            }
            for _ in 0..1200 {
                if !alive(pid) {
                    return 0;
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            eprintln!(
                "owfs-ublk: device {id} is stopped but its server {pid} hasn't exited after 120s \
                 (still writing back?); not killing it: see /run/owfs/ublk-*.log"
            );
            1
        }
        _ => {
            // No live server (it crashed or was killed): delete the orphan,
            // which blocks udev and every sync() on the host otherwise.
            if !std::path::Path::new(&format!("/dev/ublkc{id}")).exists() {
                return 0;
            }
            match UblkCtrl::new_simple(id).and_then(|c| c.del_dev()) {
                Ok(_) => 0,
                Err(e) => {
                    eprintln!("owfs-ublk: {device}: {e}");
                    1
                }
            }
        }
    }
}

/// STOP_DEV for device `id`, from this (helper) process.
fn stop_dev(id: i32) -> i32 {
    match UblkCtrl::new_simple(id).and_then(|c| c.kill_dev()) {
        Ok(_) => 0,
        Err(e) => {
            eprintln!("owfs-ublk: stop device {id}: {e}");
            1
        }
    }
}

fn list() -> i32 {
    let Ok(rd) = std::fs::read_dir("/dev") else { return 1 };
    let mut ids: Vec<i32> = rd
        .flatten()
        .filter_map(|e| e.file_name().to_str().and_then(|n| n.strip_prefix("ublkc")).and_then(|n| n.parse().ok()))
        .collect();
    ids.sort();
    let hosted = crate::ublk_host::list_devices();
    for id in ids {
        if let Ok(c) = UblkCtrl::new_simple(id) {
            let info = c.dev_info();
            let log = format!("/proc/{}/cmdline", info.ublksrv_pid);
            let cmd = std::fs::read(&log).unwrap_or_default();
            let args: Vec<String> = cmd.split(|&b| b == 0).map(|a| String::from_utf8_lossy(a).into_owned()).collect();
            if let Some(export) = hosted.get(&id) {
                println!("/dev/ublkb{id}  {export}  pid {} (host)", info.ublksrv_pid);
                continue;
            }
            // Only ours: the export follows "map".
            if let Some(pos) = args.iter().position(|a| a == "map") {
                if args.first().is_some_and(|a| a.contains("owfs-ublk")) {
                    println!("/dev/ublkb{id}  {}  pid {}", args.get(pos + 1).map_or("?", |s| s.as_str()), info.ublksrv_pid);
                }
            }
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::{effective_fua, run_req, Req, Session};
    use std::sync::Arc;

    /// The future a queue thread spawns per request stays small (see
    /// `run_req`): its size from the function's type, no session needed.
    #[test]
    fn requests_stay_home_unless_another_core_has_fewer() {
        use super::pick_core;
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        let loads: Vec<AtomicUsize> = (0..4).map(|_| AtomicUsize::new(0)).collect();
        // Even load: always home.
        for turn in 0..8 {
            assert_eq!(pick_core(&loads, 1, turn), 1);
        }
        // Home a little busier: stay (locality).
        loads[1].store(super::SPILL_MARGIN - 1, Relaxed);
        assert_eq!(pick_core(&loads, 1, 0), 1);
        // Home busy: the alternative in rotation takes it (never home itself).
        loads[1].store(super::SPILL_MARGIN, Relaxed);
        let alts: Vec<usize> = (0..6).map(|t| pick_core(&loads, 1, t)).collect();
        assert_eq!(alts, [2, 3, 0, 2, 3, 0]);
        // An alternative busier than home: stay.
        loads[2].store(9, Relaxed);
        assert_eq!(pick_core(&loads, 1, 0), 1);
        // One core: always it.
        let one = [AtomicUsize::new(3)];
        assert_eq!(pick_core(&one, 0, 7), 0);
    }

    #[test]
    fn spawned_request_future_is_small() {
        fn ret_size<A, B, F>(_: fn(A, B) -> F) -> usize {
            std::mem::size_of::<F>()
        }
        let n = ret_size::<Arc<Session>, Req, _>(run_req);
        assert!(n <= 512, "run_req future is {n} bytes");
        // The boxed part: copied once per request into its box. It was
        // 45 KB while every `lat::timed` layer doubled what it wrapped.
        fn h_size<'a, F>(_: fn(&'a Session, u32, u64, u32, bool, &'a [u8]) -> F) -> usize {
            std::mem::size_of::<F>()
        }
        let h = h_size(super::handle);
        assert!(h <= 16 << 10, "handle future is {h} bytes (a wrapper doubling its inner future again?)");
    }
    use libublk::sys::{UBLK_IO_OP_DISCARD, UBLK_IO_OP_FLUSH, UBLK_IO_OP_READ, UBLK_IO_OP_WRITE, UBLK_IO_OP_WRITE_ZEROES};

    #[test]
    fn write_through_makes_every_data_change_fua() {
        for op in [UBLK_IO_OP_WRITE, UBLK_IO_OP_WRITE_ZEROES, UBLK_IO_OP_DISCARD] {
            assert!(effective_fua(op, false, true), "op {op}");
            assert!(!effective_fua(op, false, false), "op {op} write-back");
            assert!(effective_fua(op, true, false), "op {op} kernel FUA kept");
        }
        for op in [UBLK_IO_OP_READ, UBLK_IO_OP_FLUSH] {
            assert!(!effective_fua(op, false, true), "op {op}");
        }
    }
}
