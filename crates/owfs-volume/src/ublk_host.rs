//! `owfs-ublk host`: one process and one tokio runtime serving every volume
//! mapped on this host (WEKA's per-host frontend), instead of a process and
//! a runtime per volume.
//!
//! Why: with 8 volumes on 32 CPUs, 1 worker per volume process instead of 4
//! cut client CPU per I/O by 18–40%, but capped a lone volume (85k instead
//! of 133k 4k reads). One process for the host was meant to get both. As
//! measured (docs/benchmarks.md "Small I/O", decisions.md), it doesn't yet:
//! a shared multi-thread runtime is slower than processes (work stealing
//! across all volumes); per-core runtimes (`OWFS_UBLK_HOST_CORES`) save
//! 10–15% client CPU at qd1 and serve a lone volume's reads 14–29% better,
//! but give up 10–20% of 4k read IOPS at qd16 with 8 volumes and 40% of a
//! lone volume's 1 MiB writes (its segment writer builds on one core). So
//! it stays opt-in; a volume process per volume is the default.
//!
//! What's shared: the runtime (`OWFS_THREADS` workers, placed by
//! `OWFS_CPUS`/`OWFS_PIN`; or `OWFS_UBLK_HOST_CORES=N` single-threaded
//! per-core runtimes) and the metrics exporter; with `OWFS_UBLK_HOST_SHARE=1`
//! also the metadata and data clients per metadata URL and filesystem. What stays per device (`ublk::run_device`): the
//! session, its lease ticker and resize watch, write-through, the ublk
//! queue threads, and a thread that owns the device. A device that fails
//! (fenced, lease lost, a panic on its thread or in its tasks) takes no
//! other device with it.
//!
//! `map` (without `--foreground`) connects to the socket
//! (`OWFS_UBLK_HOST_SOCK`, default /run/owfs/ublk-host.sock); with no
//! daemon there it serves the volume in a process of its own as before.
//! `OWFS_UBLK_HOST=off` skips the daemon. The daemon uses its own
//! environment (`OWFS_RDMA_*`, `OWFS_UBLK_COPY`...); a request carries the
//! caller's write-through (`--write-through`, `OWFS_WRITE_THROUGH`) and
//! filesystem (`OWFS_FS`). `unmap` stops a device from its own process as
//! always, then asks the daemon to say when that device has written back
//! and released its lease. SIGTERM to the daemon unmaps every device that
//! way (stop helpers, write-back, lease release) and exits.
//!
//! Protocol: one JSON request per connection, one JSON reply line.

use crate::ublk::{self, DeviceHooks, MapOpts};
use crate::volume::{Volumes, FS_ENV};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

/// Socket path override.
pub const SOCK_ENV: &str = "OWFS_UBLK_HOST_SOCK";
/// `off` (or 0/false/no): `map` never uses a host daemon.
pub const HOST_ENV: &str = "OWFS_UBLK_HOST";
pub const DEFAULT_SOCK: &str = "/run/owfs/ublk-host.sock";

const CLOSING: &str = "the host daemon is shutting down";

/// How long `unmap` waits for a device's write-back (as for a volume process).
const UNMAP_WAIT: Duration = Duration::from_secs(120);
/// How long `map` waits for the daemon to open and create a device (a large
/// volume's log replay can take a while); past it the daemon is wedged.
const MAP_WAIT: Duration = Duration::from_secs(600);

pub fn sock_path() -> PathBuf {
    std::env::var_os(SOCK_ENV).filter(|p| !p.is_empty()).map_or_else(|| PathBuf::from(DEFAULT_SOCK), PathBuf::from)
}

/// `OWFS_UBLK_HOST_SHARE=1`: devices share clients (metadata, data, wire
/// connections) per metadata URL and filesystem. Default: each device
/// connects its own, as a volume process does; sharing cost 9–10% of 4k
/// read IOPS with 8 volumes (fewer, busier connections).
fn share_clients() -> bool {
    matches!(std::env::var("OWFS_UBLK_HOST_SHARE").ok().as_deref().map(str::trim), Some("1" | "on" | "true" | "yes"))
}

fn host_disabled() -> bool {
    matches!(std::env::var(HOST_ENV).ok().as_deref().map(str::trim), Some("0" | "off" | "false" | "no"))
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Request {
    Map {
        export: String,
        meta: String,
        fs: Option<String>,
        queues: u16,
        depth: u16,
        max_io: u32,
        max_dirty: usize,
        write_through: bool,
    },
    /// Reply once device `id` is gone from this daemon (written back, lease
    /// released), or at once if it isn't served here.
    Wait { id: i32 },
    List,
}

#[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
struct Reply {
    ok: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    path: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    error: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    devices: Vec<(i32, String)>,
}

impl Reply {
    fn ok() -> Self {
        Reply { ok: true, ..Default::default() }
    }
    fn err(e: impl Into<String>) -> Self {
        Reply { ok: false, error: e.into(), ..Default::default() }
    }
}

// ------------------------------------------------------------ client side

fn send(mut s: UnixStream, req: &Request, timeout: Option<Duration>) -> std::io::Result<Reply> {
    s.set_read_timeout(timeout)?;
    let mut line = serde_json::to_vec(req).map_err(std::io::Error::other)?;
    line.push(b'\n');
    s.write_all(&line)?;
    let mut reply = String::new();
    BufReader::new(&s).read_line(&mut reply)?;
    if reply.is_empty() {
        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "the host daemon closed the connection"));
    }
    serde_json::from_str(&reply).map_err(std::io::Error::other)
}

fn request(req: &Request, timeout: Option<Duration>) -> std::io::Result<Reply> {
    send(UnixStream::connect(sock_path())?, req, timeout)
}

/// `map` through a running host daemon: `None` if there is none (or it is
/// switched off), so the caller serves the volume itself exactly as before;
/// otherwise the exit code, having printed the device path or the error.
pub(crate) fn try_map(o: &MapOpts, write_through: bool) -> Option<i32> {
    try_map_within(o, write_through, MAP_WAIT)
}

fn try_map_within(o: &MapOpts, write_through: bool, wait: Duration) -> Option<i32> {
    if host_disabled() {
        return None;
    }
    let s = UnixStream::connect(sock_path()).ok()?;
    let req = Request::Map {
        export: o.export.clone(),
        meta: o.meta.clone(),
        fs: std::env::var(FS_ENV).ok().filter(|f| !f.is_empty()),
        queues: o.queues,
        depth: o.depth,
        max_io: o.max_io,
        max_dirty: o.max_dirty,
        write_through,
    };
    // Connected: the daemon owns the request from here, even if it fails.
    Some(match send(s, &req, Some(wait)) {
        Ok(r) if r.ok => {
            println!("{}", r.path);
            0
        }
        Ok(r) => {
            eprintln!("owfs-ublk: failed to map {}: {}", o.export, r.error);
            1
        }
        Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {
            eprintln!(
                "owfs-ublk: failed to map {}: the host daemon ({}) didn't answer within {} s; see its log",
                o.export,
                sock_path().display(),
                wait.as_secs()
            );
            1
        }
        Err(e) => {
            eprintln!("owfs-ublk: failed to map {} through the host daemon ({}): {e}", o.export, sock_path().display());
            1
        }
    })
}

/// Is `args` (a process's command line) a host daemon?
fn is_host_cmdline(args: &[String]) -> bool {
    args.first().is_some_and(|a| a.contains("owfs-ublk")) && args.iter().any(|a| a == "host") && !args.iter().any(|a| a == "map")
}

pub(crate) fn is_host_pid(pid: i32) -> bool {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).unwrap_or_default();
    let args: Vec<String> = raw.split(|&b| b == 0).filter(|a| !a.is_empty()).map(|a| String::from_utf8_lossy(a).into_owned()).collect();
    is_host_cmdline(&args)
}

/// After `unmap` stopped device `id` that a host daemon serves: wait until
/// the daemon has written it back and released its lease.
pub(crate) fn wait_unmapped(id: i32, device: &str) -> i32 {
    match request(&Request::Wait { id }, Some(UNMAP_WAIT)) {
        Ok(r) if r.ok => 0,
        Ok(r) => {
            eprintln!("owfs-ublk: {device}: {}", r.error);
            1
        }
        Err(e) => {
            eprintln!(
                "owfs-ublk: device {id} is stopped, but the host daemon didn't confirm its write-back ({e}); \
                 not killing it: see its log"
            );
            1
        }
    }
}

/// Devices a running host daemon serves (id → export); empty without one.
pub(crate) fn list_devices() -> HashMap<i32, String> {
    match request(&Request::List, Some(Duration::from_secs(5))) {
        Ok(r) if r.ok => r.devices.into_iter().collect(),
        _ => HashMap::new(),
    }
}

// ------------------------------------------------------------ daemon side

struct Dev {
    export: String,
    /// Becomes true once the device is deleted and its session closed.
    done: tokio::sync::watch::Receiver<bool>,
    /// The stop helper the daemon's shutdown started for it.
    stopper: Arc<Mutex<Option<std::process::Child>>>,
}

#[derive(Default)]
struct Threads {
    /// Set by shutdown; no device starts after it.
    closing: bool,
    handles: Vec<std::thread::JoinHandle<()>>,
}

struct Host {
    rt: tokio::runtime::Handle,
    /// `OWFS_UBLK_HOST_CORES=N`: N single-threaded runtimes, one thread
    /// each (placed like workers). A device gets `queues` of them in a row
    /// (round robin over devices); its session lives on the first and its
    /// requests go round robin over all of them: no work stealing between
    /// threads, and a lone volume still spreads over several cores even when
    /// one CPU submits everything. Empty: every device on the shared
    /// multi-thread runtime.
    cores: Vec<tokio::runtime::Handle>,
    next_core: std::sync::atomic::AtomicUsize,
    devices: Mutex<HashMap<i32, Dev>>,
    /// Clients per (metadata URL, filesystem), shared by their devices
    /// (`OWFS_UBLK_HOST_SHARE=1`).
    vols: tokio::sync::Mutex<HashMap<(String, Option<String>), Volumes>>,
    threads: Mutex<Threads>,
}

impl Host {
    fn new(rt: tokio::runtime::Handle, cores: Vec<tokio::runtime::Handle>) -> Arc<Self> {
        Arc::new(Host {
            rt,
            cores,
            next_core: Default::default(),
            devices: Mutex::default(),
            vols: tokio::sync::Mutex::default(),
            threads: Mutex::default(),
        })
    }

    /// The device's home runtime and its queues' runtimes.
    fn place(&self, queues: u16) -> (tokio::runtime::Handle, Vec<tokio::runtime::Handle>) {
        if self.cores.is_empty() {
            return (self.rt.clone(), Vec::new());
        }
        let n = self.cores.len();
        let first = self.next_core.fetch_add(queues.max(1) as usize, std::sync::atomic::Ordering::Relaxed);
        let qs = (0..queues.max(1) as usize).map(|q| self.cores[(first + q) % n].clone()).collect();
        (self.cores[first % n].clone(), qs)
    }

    async fn volumes(&self, meta: &str, fs: Option<&str>) -> Result<Volumes, String> {
        if !share_clients() {
            return Volumes::connect_fs(meta, fs).await.map_err(|e| e.to_string());
        }
        let key = (meta.to_string(), fs.map(str::to_string));
        let mut vols = self.vols.lock().await;
        if let Some(v) = vols.get(&key) {
            return Ok(v.clone());
        }
        let v = Volumes::connect_fs(meta, fs).await.map_err(|e| e.to_string())?;
        vols.insert(key, v.clone());
        Ok(v)
    }

    async fn handle(self: &Arc<Self>, req: Request) -> Reply {
        match req {
            Request::Map { export, meta, fs, queues, depth, max_io, max_dirty, write_through } => {
                if self.threads.lock().unwrap().closing {
                    return Reply::err(CLOSING);
                }
                let vols = match self.volumes(&meta, fs.as_deref()).await {
                    Ok(v) => v,
                    Err(e) => return Reply::err(e),
                };
                let opts = MapOpts { meta, export, queues, depth, max_io, max_dirty };
                match self.start_device(vols, opts, write_through) {
                    Ok(rx) => match rx.await {
                        Ok(Ok(path)) => Reply { ok: true, path, ..Default::default() },
                        Ok(Err(e)) => Reply::err(e),
                        Err(_) => Reply::err("the device's thread failed before the device was ready (see the daemon's log)"),
                    },
                    Err(e) => Reply::err(e),
                }
            }
            Request::Wait { id } => {
                let done = self.devices.lock().unwrap().get(&id).map(|d| d.done.clone());
                if let Some(mut done) = done {
                    // An error means the sender is gone: the device is done too.
                    let _ = done.wait_for(|d| *d).await;
                }
                Reply::ok()
            }
            Request::List => {
                let mut devices: Vec<(i32, String)> =
                    self.devices.lock().unwrap().iter().map(|(id, d)| (*id, d.export.clone())).collect();
                devices.sort();
                Reply { ok: true, devices, ..Default::default() }
            }
        }
    }

    /// Serve one device on a thread of its own (`run_device` blocks until the
    /// device is stopped). The receiver yields its path once it serves.
    fn start_device(
        self: &Arc<Self>,
        vols: Volumes,
        opts: MapOpts,
        write_through: bool,
    ) -> Result<tokio::sync::oneshot::Receiver<Result<String, String>>, String> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (done_tx, done_rx) = tokio::sync::watch::channel(false);
        let stopper: Arc<Mutex<Option<std::process::Child>>> = Arc::default();
        let id_slot = Arc::new(std::sync::atomic::AtomicI32::new(-1));
        let export = opts.export.clone();
        let (home, queue_rts) = self.place(opts.queues);
        let hooks = DeviceHooks {
            queue_rts,
            ready: Box::new(move |r| {
                let _ = tx.send(r);
            }),
            created: Box::new({
                let (host, stopper, id_slot, export) = (self.clone(), stopper.clone(), id_slot.clone(), export.clone());
                move |id| {
                    id_slot.store(id, std::sync::atomic::Ordering::Relaxed);
                    host.devices.lock().unwrap().insert(id, Dev { export, done: done_rx, stopper: stopper.clone() });
                    // Created while the daemon shuts down: stop it too.
                    if host.threads.lock().unwrap().closing {
                        *stopper.lock().unwrap() = ublk::spawn_stop_helper(id);
                    }
                }
            }),
            before_delete: Box::new({
                let stopper = stopper.clone();
                move || {
                    if let Some(mut child) = stopper.lock().unwrap().take() {
                        let _ = child.wait();
                    }
                }
            }),
        };
        let host = self.clone();
        let mut threads = self.threads.lock().unwrap();
        if threads.closing {
            return Err(CLOSING.into());
        }
        threads.handles.retain(|h| !h.is_finished());
        let handle = std::thread::Builder::new()
            .name("ublk-dev".into())
            .spawn(move || {
                let rt = home;
                let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    ublk::run_device(&rt, &vols, &opts, write_through, hooks)
                }));
                if r.is_err() {
                    tracing::error!(export = %opts.export, "device thread panicked; the other devices keep serving");
                }
                let id = id_slot.load(std::sync::atomic::Ordering::Relaxed);
                if id >= 0 {
                    host.devices.lock().unwrap().remove(&id);
                }
                let _ = done_tx.send(true);
            })
            .map_err(|e| format!("can't start a device thread: {e}"))?;
        threads.handles.push(handle);
        Ok(rx)
    }

    /// Stop every device (helper processes, as for SIGTERM to a volume
    /// process) and wait until each is written back and deleted.
    fn shutdown(&self) {
        self.threads.lock().unwrap().closing = true;
        for (id, d) in self.devices.lock().unwrap().iter() {
            let mut slot = d.stopper.lock().unwrap();
            if slot.is_none() {
                *slot = ublk::spawn_stop_helper(*id);
            }
        }
        let handles = std::mem::take(&mut self.threads.lock().unwrap().handles);
        for h in handles {
            let _ = h.join();
        }
    }
}

/// Bind the daemon's socket, root-only. A socket file nobody answers on is
/// left over from a daemon that died: replace it. One that answers means a
/// daemon already runs.
///
/// No window in which others could connect, whatever the umask, and no
/// process-wide state touched (a temporary umask raced with other threads):
/// the socket is bound inside a fresh 0700 directory, made 0600, then
/// hard-linked into place (`link` fails if the path exists, so two daemons
/// starting at once can't both win).
fn bind(path: &Path) -> std::io::Result<std::os::unix::net::UnixListener> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
    std::fs::create_dir_all(dir)?;
    let in_use = || {
        std::io::Error::new(std::io::ErrorKind::AddrInUse, format!("a host daemon already serves {}", path.display()))
    };
    if path.exists() {
        if UnixStream::connect(path).is_ok() {
            return Err(in_use());
        }
        std::fs::remove_file(path)?;
    }
    let name = path.file_name().map_or_else(|| "sock".into(), |n| n.to_string_lossy().into_owned());
    let private = dir.join(format!(".{name}.{}.bind", std::process::id()));
    let _ = std::fs::remove_dir_all(&private); // ours, from an earlier attempt
    // 0700 and the umask can only take bits away: private from the start.
    std::fs::DirBuilder::new().mode(0o700).create(&private)?;
    let inner = private.join("s");
    let placed = (|| {
        let l = std::os::unix::net::UnixListener::bind(&inner)?;
        std::fs::set_permissions(&inner, std::fs::Permissions::from_mode(0o600))?;
        match std::fs::hard_link(&inner, path) {
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(in_use()),
            r => r.map(|()| l),
        }
    })();
    let _ = std::fs::remove_dir_all(&private);
    let l = placed?;
    l.set_nonblocking(true)?;
    Ok(l)
}

async fn serve_conn(host: Arc<Host>, stream: tokio::net::UnixStream) {
    let (rd, mut wr) = stream.into_split();
    let mut line = String::new();
    // One request per connection; requests are small.
    let mut rd = tokio::io::BufReader::new(tokio::io::AsyncReadExt::take(rd, 64 << 10));
    let reply = match rd.read_line(&mut line).await {
        Ok(0) => return,
        Ok(_) => match serde_json::from_str::<Request>(&line) {
            Ok(req) => host.handle(req).await,
            Err(e) => Reply::err(format!("bad request: {e}")),
        },
        Err(e) => Reply::err(format!("reading the request: {e}")),
    };
    let mut out = serde_json::to_vec(&reply).unwrap_or_default();
    out.push(b'\n');
    let _ = wr.write_all(&out).await;
}

/// `owfs-ublk host`: serve every volume mapped on this host until SIGTERM
/// or Ctrl-C, then unmap them all cleanly.
/// `OWFS_UBLK_HOST_CORES`: how many single-threaded per-core runtimes
/// (0 or unset: one multi-thread runtime of `OWFS_THREADS` workers).
fn host_cores() -> usize {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    std::env::var("OWFS_UBLK_HOST_CORES").ok().and_then(|v| v.trim().parse::<usize>().ok()).unwrap_or(0).min(cores)
}

/// Start `n` threads, each driving a single-threaded runtime until
/// `stop` drops (pinned like runtime workers under `OWFS_PIN`).
fn start_cores(n: usize) -> (Vec<tokio::runtime::Handle>, Vec<std::thread::JoinHandle<()>>, tokio::sync::watch::Sender<()>) {
    let (stop, rx) = tokio::sync::watch::channel(());
    let (mut handles, mut threads) = (Vec::new(), Vec::new());
    for i in 0..n {
        let (tx, hrx) = std::sync::mpsc::channel();
        let mut rx = rx.clone();
        threads.push(
            std::thread::Builder::new()
                .name(format!("owfs-core{i}"))
                .spawn(move || {
                    owfs_core::cpus::pin_thread();
                    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("tokio runtime");
                    let _ = tx.send(rt.handle().clone());
                    // Runs every task spawned here until the daemon stops.
                    rt.block_on(async move { while rx.changed().await.is_ok() {} });
                })
                .expect("core thread"),
        );
        handles.push(hrx.recv().expect("core runtime"));
    }
    (handles, threads, stop)
}

pub(crate) fn run(meta: String) -> i32 {
    owfs_core::cpus::init_process();
    let ncores = host_cores();
    // Per-core runtimes carry the devices; the shared one then only answers the socket.
    let workers = if ncores > 0 { 1 } else { owfs_core::worker_threads(4) };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .on_thread_start(owfs_core::cpus::worker_hook(workers))
        .enable_all()
        .build()
        .expect("tokio runtime");
    let _metrics = crate::metrics::export_from_env("ublk-host", None);
    let path = sock_path();
    let listener = match bind(&path).and_then(|l| {
        let _g = rt.enter();
        tokio::net::UnixListener::from_std(l)
    }) {
        Ok(l) => l,
        Err(e) => {
            tracing::error!(socket = %path.display(), "{e}");
            return 1;
        }
    };
    let (cores, core_threads, stop_cores) = start_cores(ncores);
    let host = Host::new(rt.handle().clone(), cores);
    // Check the metadata service now: a bad URL shows at start, not at the
    // first map (with shared clients, these are the ones devices will use).
    if let Err(e) = rt.block_on(host.volumes(&meta, std::env::var(FS_ENV).ok().filter(|f| !f.is_empty()).as_deref())) {
        tracing::warn!(%meta, "metadata service not reachable yet: {e}");
    }
    tracing::info!(socket = %path.display(), workers, cores = ncores, "ublk host daemon serving");
    println!("{}", path.display());
    let _ = std::io::stdout().flush();
    rt.block_on(async {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("signal");
        loop {
            tokio::select! {
                c = listener.accept() => match c {
                    Ok((s, _)) => {
                        tokio::spawn(serve_conn(host.clone(), s));
                    }
                    Err(e) => {
                        tracing::warn!("accept: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                },
                _ = term.recv() => break,
                _ = tokio::signal::ctrl_c() => break,
            }
        }
    });
    drop(listener);
    let _ = std::fs::remove_file(&path);
    let n = host.devices.lock().unwrap().len();
    tracing::info!(devices = n, "stopping every device");
    host.shutdown();
    drop(stop_cores);
    for t in core_threads {
        let _ = t.join();
    }
    tracing::info!("all devices unmapped; buffered writes written back, leases released");
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_and_replies_round_trip() {
        let reqs = [
            Request::Map {
                export: "vm-1@snap".into(),
                meta: "http://m:7500".into(),
                fs: Some("t/fs".into()),
                queues: 2,
                depth: 64,
                max_io: 512 << 10,
                max_dirty: 64,
                write_through: true,
            },
            Request::Wait { id: 7 },
            Request::List,
        ];
        for r in reqs {
            let line = serde_json::to_string(&r).unwrap();
            assert!(!line.contains('\n'));
            assert_eq!(serde_json::from_str::<Request>(&line).unwrap(), r);
        }
        let rep = Reply { ok: true, devices: vec![(3, "a".into())], ..Default::default() };
        assert_eq!(serde_json::from_str::<Reply>(&serde_json::to_string(&rep).unwrap()).unwrap(), rep);
        assert_eq!(serde_json::from_str::<Reply>(r#"{"ok":false,"error":"x"}"#).unwrap(), Reply::err("x"));
    }

    #[test]
    fn host_cmdline_is_told_from_volume_processes() {
        let v = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert!(is_host_cmdline(&v(&["/usr/bin/owfs-ublk", "--meta", "http://m", "host"])));
        assert!(is_host_cmdline(&v(&["owfs-ublk", "host"])));
        assert!(!is_host_cmdline(&v(&["/usr/bin/owfs-ublk", "--meta", "http://m", "map", "host", "--foreground"])));
        assert!(!is_host_cmdline(&v(&["/usr/bin/qemu", "host"])));
        assert!(!is_host_cmdline(&[]));
    }

    /// A socket path in a fresh directory of this test's own (removed with
    /// the guard); `sub` doesn't exist yet, as /run/owfs may not.
    fn temp_sock() -> (tempfile::TempDir, PathBuf) {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("sub").join("host.sock");
        (d, p)
    }

    #[test]
    fn bind_replaces_a_stale_socket_but_not_a_live_one() {
        use std::os::unix::fs::PermissionsExt;
        let (_dir, p) = temp_sock();
        let live = bind(&p).unwrap();
        assert_eq!(std::fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        let e = bind(&p).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::AddrInUse);
        drop(live); // the file stays, nobody answers: stale
        assert!(p.exists());
        let _again = bind(&p).unwrap();
        // The private directory it bound in is gone.
        let left: Vec<_> = std::fs::read_dir(p.parent().unwrap()).unwrap().flatten().map(|e| e.file_name()).collect();
        assert_eq!(left, [std::ffi::OsString::from("host.sock")]);
    }

    /// Many binds at once on other threads (as tests and a busy daemon
    /// do): none fails, each socket is 0600. A process-wide umask switch
    /// here once made a parallel test's bind fail with PermissionDenied.
    #[test]
    fn binds_on_many_threads_at_once_all_succeed() {
        use std::os::unix::fs::PermissionsExt;
        let threads: Vec<_> = (0..8)
            .map(|_| {
                std::thread::spawn(|| {
                    for _ in 0..25 {
                        let (_dir, p) = temp_sock();
                        let l = bind(&p).unwrap();
                        assert_eq!(std::fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
                        drop(l);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
    }

    /// The daemon's socket loop with no ublk devices: list, wait for an
    /// unknown device, a device that finishes later, and a bad request.
    #[test]
    fn daemon_answers_list_and_wait() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let (_dir, p) = temp_sock();
        let l = bind(&p).unwrap();
        let listener = {
            let _g = rt.enter();
            tokio::net::UnixListener::from_std(l).unwrap()
        };
        let host = Host::new(rt.handle().clone(), Vec::new());
        let (done_tx, done_rx) = tokio::sync::watch::channel(false);
        host.devices.lock().unwrap().insert(5, Dev { export: "vol5".into(), done: done_rx, stopper: Arc::default() });
        let h2 = host.clone();
        rt.spawn(async move {
            loop {
                let (s, _) = listener.accept().await.unwrap();
                tokio::spawn(serve_conn(h2.clone(), s));
            }
        });
        let ask = |r: &Request, t: Option<Duration>| send(UnixStream::connect(&p).unwrap(), r, t);

        let l = ask(&Request::List, None).unwrap();
        assert!(l.ok);
        assert_eq!(l.devices, vec![(5, "vol5".to_string())]);
        assert!(ask(&Request::Wait { id: 9 }, None).unwrap().ok, "unknown device: nothing to wait for");

        // Device 5 still serves: Wait blocks until it's done.
        let e = ask(&Request::Wait { id: 5 }, Some(Duration::from_millis(200))).unwrap_err();
        assert!(matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut), "{e}");
        let waiter = {
            let p = p.clone();
            std::thread::spawn(move || send(UnixStream::connect(&p).unwrap(), &Request::Wait { id: 5 }, None).unwrap())
        };
        std::thread::sleep(Duration::from_millis(100));
        assert!(!waiter.is_finished());
        host.devices.lock().unwrap().remove(&5);
        done_tx.send(true).unwrap();
        assert!(waiter.join().unwrap().ok);

        let mut s = UnixStream::connect(&p).unwrap();
        s.write_all(b"{\"op\":\"nope\"}\n").unwrap();
        let mut line = String::new();
        BufReader::new(&s).read_line(&mut line).unwrap();
        let r: Reply = serde_json::from_str(&line).unwrap();
        assert!(!r.ok && r.error.starts_with("bad request"), "{r:?}");

        // A map while shutting down is refused before anything starts.
        host.threads.lock().unwrap().closing = true;
        let r = rt.block_on(host.handle(Request::Map {
            export: "v".into(),
            meta: "http://127.0.0.1:1".into(),
            fs: None,
            queues: 1,
            depth: 8,
            max_io: 4096,
            max_dirty: 1,
            write_through: false,
        }));
        assert_eq!(r, Reply::err(CLOSING));
    }

    #[test]
    fn per_core_runtimes_place_queues_round_robin() {
        let (cores, threads, stop) = start_cores(3);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let host = Host::new(rt.handle().clone(), cores.clone());
        // Which thread runs tasks spawned on `h`.
        let id = |h: &tokio::runtime::Handle| {
            let (tx, rx) = std::sync::mpsc::channel();
            h.spawn(async move { tx.send(std::thread::current().name().unwrap().to_string()).unwrap() });
            rx.recv_timeout(Duration::from_secs(5)).unwrap()
        };
        let (home, qs) = host.place(2);
        assert_eq!(id(&home), "owfs-core0");
        assert_eq!(qs.iter().map(&id).collect::<Vec<_>>(), ["owfs-core0", "owfs-core1"]);
        let (home, qs) = host.place(4);
        assert_eq!(id(&home), "owfs-core2");
        assert_eq!(qs.iter().map(&id).collect::<Vec<_>>(), ["owfs-core2", "owfs-core0", "owfs-core1", "owfs-core2"]);
        // Without cores everything goes to the shared runtime.
        let plain = Host::new(rt.handle().clone(), Vec::new());
        assert!(plain.place(4).1.is_empty());
        drop(stop);
        for t in threads {
            t.join().unwrap();
        }
    }

    /// Both cases share the socket env, so one test: no daemon falls back to
    /// a process of its own; a daemon that never answers fails the map
    /// after the wait instead of hanging it.
    #[test]
    fn map_falls_back_without_a_daemon_and_gives_up_on_a_wedged_one() {
        let (_dir, p) = temp_sock();
        std::env::set_var(SOCK_ENV, &p);
        let o = MapOpts { meta: "http://m".into(), export: "v".into(), queues: 1, depth: 8, max_io: 4096, max_dirty: 1 };
        assert_eq!(try_map(&o, false), None, "nothing listens: serve it in-process");

        let wedged = bind(&p).unwrap(); // accepts (backlog), never answers
        let t = std::time::Instant::now();
        assert_eq!(try_map_within(&o, false, Duration::from_millis(300)), Some(1));
        assert!(t.elapsed() < Duration::from_secs(5), "{:?}", t.elapsed());
        drop(wedged);
        std::env::remove_var(SOCK_ENV);
    }
}
