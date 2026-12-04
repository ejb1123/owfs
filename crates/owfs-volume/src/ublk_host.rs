//! `owfs-ublk host`: one process and one tokio runtime serving every volume
//! mapped on this host (WEKA's per-host frontend), instead of a process and
//! a runtime per volume.
//!
//! Why: CPU per I/O falls when the client's threads stay busy. With 8 volumes
//! on 32 CPUs, 1 worker per volume process instead of 4 cut client CPU per
//! I/O by 18–40%, but caps a lone volume (85k instead of 133k 4k reads).
//! A shared runtime sized to the host gets both (docs/benchmarks.md
//! "Small I/O", decisions.md).
//!
//! What's shared: the runtime (`OWFS_THREADS` workers, placed by
//! `OWFS_CPUS`/`OWFS_PIN`), the metadata and data clients per metadata URL
//! and filesystem (so one wire client per chunk server for all volumes), the
//! metrics exporter. What stays per device (`ublk::run_device`): the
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

pub fn sock_path() -> PathBuf {
    std::env::var_os(SOCK_ENV).filter(|p| !p.is_empty()).map_or_else(|| PathBuf::from(DEFAULT_SOCK), PathBuf::from)
}

/// `OWFS_UBLK_HOST_SHARE=0`: each device connects clients of its own
/// (metadata, data, wire connections) instead of sharing them per
/// metadata URL and filesystem.
fn share_clients() -> bool {
    !matches!(std::env::var("OWFS_UBLK_HOST_SHARE").ok().as_deref().map(str::trim), Some("0" | "off" | "false" | "no"))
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
    Some(match send(s, &req, None) {
        Ok(r) if r.ok => {
            println!("{}", r.path);
            0
        }
        Ok(r) => {
            eprintln!("owfs-ublk: failed to map {}: {}", o.export, r.error);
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
    devices: Mutex<HashMap<i32, Dev>>,
    /// Clients per (metadata URL, filesystem), shared by their devices.
    vols: tokio::sync::Mutex<HashMap<(String, Option<String>), Volumes>>,
    threads: Mutex<Threads>,
}

impl Host {
    fn new(rt: tokio::runtime::Handle) -> Arc<Self> {
        Arc::new(Host { rt, devices: Mutex::default(), vols: tokio::sync::Mutex::default(), threads: Mutex::default() })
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
        let hooks = DeviceHooks {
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
                let rt = host.rt.clone();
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
fn bind(path: &Path) -> std::io::Result<std::os::unix::net::UnixListener> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    if path.exists() {
        if UnixStream::connect(path).is_ok() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                format!("a host daemon already serves {}", path.display()),
            ));
        }
        std::fs::remove_file(path)?;
    }
    let l = std::os::unix::net::UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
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
pub(crate) fn run(meta: String) -> i32 {
    owfs_core::cpus::init_process();
    let workers = owfs_core::worker_threads(4);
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
    let host = Host::new(rt.handle().clone());
    // Connect the default filesystem's clients now: a bad metadata URL shows
    // at start, not at the first map.
    if let Err(e) = rt.block_on(host.volumes(&meta, std::env::var(FS_ENV).ok().filter(|f| !f.is_empty()).as_deref())) {
        tracing::warn!(%meta, "metadata service not reachable yet: {e}");
    }
    tracing::info!(socket = %path.display(), workers, "ublk host daemon serving");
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

    fn temp_sock(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("owfs-ublk-host-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d.join("sub").join("host.sock")
    }

    #[test]
    fn bind_replaces_a_stale_socket_but_not_a_live_one() {
        use std::os::unix::fs::PermissionsExt;
        let p = temp_sock("bind");
        let live = bind(&p).unwrap();
        assert_eq!(std::fs::metadata(&p).unwrap().permissions().mode() & 0o777, 0o600);
        let e = bind(&p).unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::AddrInUse);
        drop(live); // the file stays, nobody answers: stale
        assert!(p.exists());
        let _again = bind(&p).unwrap();
        let _ = std::fs::remove_dir_all(p.parent().unwrap().parent().unwrap());
    }

    /// The daemon's socket loop with no ublk devices: list, wait for an
    /// unknown device, a device that finishes later, and a bad request.
    #[test]
    fn daemon_answers_list_and_wait() {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let p = temp_sock("daemon");
        let l = bind(&p).unwrap();
        let listener = {
            let _g = rt.enter();
            tokio::net::UnixListener::from_std(l).unwrap()
        };
        let host = Host::new(rt.handle().clone());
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
        let _ = std::fs::remove_dir_all(p.parent().unwrap().parent().unwrap());
    }

    #[test]
    fn map_without_a_daemon_falls_back() {
        // Nothing listens on this path: map serves the volume itself.
        let p = temp_sock("none");
        std::env::set_var(SOCK_ENV, &p);
        let o = MapOpts { meta: "http://m".into(), export: "v".into(), queues: 1, depth: 8, max_io: 4096, max_dirty: 1 };
        assert_eq!(try_map(&o, false), None);
        std::env::remove_var(SOCK_ENV);
    }
}
