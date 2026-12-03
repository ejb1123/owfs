use clap::{Parser, Subcommand};
use io_uring::{opcode, types};
use libublk::ctrl::UblkCtrl;
use libublk::helpers::IoBuf;
use libublk::io::{UblkDev, UblkQueue};
use libublk::{BufDesc, UblkError, UblkFlags};
use crate::session::{errno, Session, RENEW_EVERY};
use crate::volume::Volumes;
use std::io::{BufRead, Write};
use std::os::fd::RawFd;
use std::rc::Rc;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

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
        /// Hardware queues (one serving thread each).
        #[arg(long, default_value_t = 1)]
        queues: u16,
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
    },
    /// Remove a mapped device: `/dev/ublkbN` or `N`. Buffered writes are
    /// written back and the write lease is released before it goes.
    Unmap { device: String },
    /// List ublk devices served by owfs.
    List,
}

pub fn main() {
    let cli = Cli::parse();
    let code = match cli.cmd {
        Cmd::Map { export, queues, depth, max_io, max_dirty, foreground } => {
            let opts = MapOpts { meta: cli.meta, export, queues, depth, max_io, max_dirty };
            if foreground {
                init_logging();
                serve(opts)
            } else {
                background(opts)
            }
        }
        Cmd::Unmap { device } => unmap(&device),
        Cmd::List => list(),
    };
    std::process::exit(code);
}

fn init_logging() {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
}

struct MapOpts {
    meta: String,
    export: String,
    queues: u16,
    depth: u16,
    max_io: u32,
    max_dirty: usize,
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
        .env("OWFS_UBLK_READY_FD", "1")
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
    data: Vec<u8>,
    reply: oneshot::Sender<(i32, Vec<u8>)>,
    /// Written once `reply` is filled: wakes the tag's task.
    efd: RawFd,
}

fn serve(o: MapOpts) -> i32 {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(owfs_core::worker_threads(4)) // one process per volume
        .enable_all()
        .build()
        .expect("tokio runtime");
    let opened = rt.block_on(async {
        let vols = Volumes::connect(&o.meta).await.map_err(|e| e.to_string())?;
        let s = Session::open(&vols, &o.export, o.max_dirty).await.map_err(|e| e.to_string())?;
        Ok::<_, String>(Arc::new(s))
    });
    let session = match opened {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(export = %o.export, "{e}");
            return 1;
        }
    };
    let size = rt.block_on(session.size());
    let read_only = session.read_only();

    // Requests from every queue thread to tokio.
    let (tx, mut rx) = mpsc::unbounded_channel::<Req>();
    let worker = {
        let session = session.clone();
        rt.spawn(async move {
            while let Some(req) = rx.recv().await {
                let session = session.clone();
                tokio::spawn(async move {
                    let out = handle(&session, req.op, req.off, req.len, req.fua, &req.data).await;
                    let _ = req.reply.send(out);
                    let one = 1u64.to_ne_bytes();
                    unsafe { libc::write(req.efd, one.as_ptr().cast(), 8) };
                });
            }
        })
    };
    // Device id, once the device exists (for online resize).
    let dev_id = Arc::new(std::sync::atomic::AtomicI32::new(-1));
    let ticker = {
        let (session, dev_id) = (session.clone(), dev_id.clone());
        rt.spawn(async move {
            let mut t = tokio::time::interval(RENEW_EVERY);
            // SIGHUP: re-check the volume size now (the Proxmox plugin sends
            // it after a resize, so a mapped device grows before a VM opens it).
            let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).expect("signal");
            loop {
                tokio::select! {
                    _ = t.tick() => session.tick().await,
                    _ = hup.recv() => {}
                }
                // Online resize: the volume grew (owfsctl volume resize while
                // attached); grow the kernel device to match.
                if let Ok(Some(size)) = session.refresh_size().await {
                    let id = dev_id.load(std::sync::atomic::Ordering::Relaxed);
                    if id >= 0 {
                        let r = tokio::task::spawn_blocking(move || UblkCtrl::new_simple(id).and_then(|c| c.update_size(size))).await;
                        match r {
                            Ok(Ok(_)) => tracing::info!(size, "volume grew: device resized"),
                            Ok(Err(e)) => tracing::warn!(size, "volume grew but the device can't be resized: {e} (remap to see the new size)"),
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
    // Also skip the kernel's partition scan (Linux 6.17+): volumes are whole
    // disks for VMs, and a scan racing an early stop left devices stuck in
    // del_gendisk, blocking udev and every sync() on the host.
    const NO_AUTO_PART_SCAN: u64 = 1 << 18; // UBLK_F_NO_AUTO_PART_SCAN
    let resize = libublk::sys::UBLK_F_UPDATE_SIZE as u64;
    let ctrl = match build(resize | NO_AUTO_PART_SCAN).or_else(|_| build(resize)).or_else(|_| build(0)) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("creating ublk device failed: {e} (is ublk_drv loaded, and are we root?)");
            return 1;
        }
    };
    let depth = o.depth;
    let tgt_init = move |dev: &mut UblkDev| {
        dev.set_default_params(size);
        let p = &mut dev.tgt.params;
        p.basic.attrs |= libublk::sys::UBLK_ATTR_FUA;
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
    let on_ready = move |c: &UblkCtrl| {
        let path = c.get_bdev_path();
        tracing::info!(device = %path, export = %export, size, read_only, "ublk device ready");
        if std::env::var_os("OWFS_UBLK_READY_FD").is_some() {
            let mut out = std::io::stdout();
            let _ = writeln!(out, "{path}");
            let _ = out.flush();
        } else {
            println!("{path}");
        }
    };
    let q_fn = move |qid: u16, dev: &UblkDev| queue(qid, dev, tx.clone());

    // Unmap (or SIGTERM -> unmap) stops the device; run_target then returns.
    let id = ctrl.dev_info().dev_id as i32;
    dev_id.store(id, std::sync::atomic::Ordering::Relaxed);
    rt.spawn(async move {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
        tracing::info!("stopping device");
        // kill_dev blocks until the kernel has drained the device, which
        // needs in-flight requests answered by this runtime: never block a
        // worker on it.
        let _ = tokio::task::spawn_blocking(move || {
            if let Ok(c) = UblkCtrl::new_simple(id) {
                let _ = c.kill_dev();
            }
        })
        .await;
    });
    let result = ctrl.run_target(tgt_init, q_fn, on_ready);
    drop(ctrl); // deletes the device

    worker.abort();
    ticker.abort();
    rt.block_on(session.close());
    tracing::info!(export = %o.export, "unmapped; buffered writes written back, lease released");
    match result {
        Ok(_) => 0,
        Err(e) => {
            tracing::error!("ublk: {e}");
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

/// One ublk queue: a local executor with one task per tag.
fn queue(qid: u16, dev: &UblkDev, tx: mpsc::UnboundedSender<Req>) {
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
            match tag_task(&q, tag, tx).await {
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

async fn tag_task(q: &UblkQueue<'_>, tag: u16, tx: mpsc::UnboundedSender<Req>) -> Result<(), UblkError> {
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

    let mut buf = IoBuf::<u8>::new(q.dev.dev_info.max_io_buf_bytes as usize);
    q.submit_io_prep_cmd(tag, BufDesc::Slice(buf.as_slice()), 0, Some(&buf)).await?;
    loop {
        let iod = q.get_iod(tag);
        let op = iod.op_flags & 0xff;
        let fua = iod.op_flags & libublk::sys::UBLK_IO_F_FUA != 0;
        let off = iod.start_sector << 9;
        let len = iod.nr_sectors << 9;
        let data = if op == libublk::sys::UBLK_IO_OP_WRITE { buf.as_slice()[..len as usize].to_vec() } else { Vec::new() };

        let (reply, mut rx) = oneshot::channel();
        let res = if tx.send(Req { op, off, len, fua, data, reply, efd }).is_ok() {
            // Wait, through this queue's io_uring, for the eventfd.
            let mut val = [0u8; 8];
            let sqe = opcode::Read::new(types::Fd(efd), val.as_mut_ptr(), 8).build();
            libublk::uring_async::ublk_submit_sqe_async(sqe, libublk::UblkUringData::Target as u64).await?;
            match rx.try_recv() {
                Ok((res, out)) => {
                    if res > 0 && !out.is_empty() {
                        buf.as_mut_slice()[..out.len()].copy_from_slice(&out);
                    }
                    res
                }
                Err(_) => -libc::EIO,
            }
        } else {
            -libc::EIO // tokio side is gone (shutting down)
        };
        q.submit_io_commit_cmd(tag, BufDesc::Slice(buf.as_slice()), res).await?;
    }
}

fn parse_dev(d: &str) -> Option<i32> {
    d.trim_start_matches("/dev/ublkb").trim_start_matches("/dev/ublkc").parse().ok()
}

fn unmap(device: &str) -> i32 {
    let Some(id) = parse_dev(device) else {
        eprintln!("owfs-ublk: {device:?} isn't /dev/ublkbN or N");
        return 1;
    };
    // Ask the serving process to stop (it writes back, releases the lease
    // and deletes the device). If there's no live server (it crashed or was
    // killed), or it doesn't stop, delete the device here: an orphaned ublk
    // device blocks udev and every sync() on the host.
    let pid = UblkCtrl::new_simple(id).ok().map(|c| c.dev_info().ublksrv_pid);
    if let Some(pid) = pid.filter(|&p| p > 0 && unsafe { libc::kill(p, 0) } == 0) {
        unsafe { libc::kill(pid, libc::SIGTERM) };
        for _ in 0..600 {
            if unsafe { libc::kill(pid, 0) } != 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        if unsafe { libc::kill(pid, 0) } == 0 {
            eprintln!("owfs-ublk: server {pid} didn't stop within 60s; deleting the device");
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }
    if !std::path::Path::new(&format!("/dev/ublkc{id}")).exists() {
        return 0; // the server removed it
    }
    match UblkCtrl::new_simple(id).and_then(|c| c.del_dev()) {
        Ok(_) => 0,
        Err(e) => {
            eprintln!("owfs-ublk: {device}: {e}");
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
    for id in ids {
        if let Ok(c) = UblkCtrl::new_simple(id) {
            let info = c.dev_info();
            let log = format!("/proc/{}/cmdline", info.ublksrv_pid);
            let cmd = std::fs::read(&log).unwrap_or_default();
            let args: Vec<String> = cmd.split(|&b| b == 0).map(|a| String::from_utf8_lossy(a).into_owned()).collect();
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
