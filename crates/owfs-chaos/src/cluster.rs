//! An in-process owfs cluster built for breaking: Raft metadata servers and
//! chunk servers, each on its own tokio runtime (threads named after the
//! node, for failpoint targeting) and reachable only through fault proxies.
//!
//! Killing a node shuts its runtime down: every task it ran (request
//! handlers, Raft replicators, background work) stops at its next await,
//! like a process crash. Its network is cut first, so nothing it does in
//! between can reach anyone. Restarting reopens the same device file.

use crate::net::{FaultProxy, Mode};
use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::drive::{DriveInfo, DriveState, HealthPoller, IoStats, System};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::meta::MetaClient;
use owfs_meta::fs::Layout;
use owfs_meta::raft::{RaftConfig, Role};
use owfs_meta::MetaService;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;

#[derive(Clone, Debug)]
pub struct Config {
    /// Metadata servers (1 = standalone, 3 = Raft).
    pub metas: usize,
    pub chunkservers: usize,
    pub layout: Layout,
    /// Bytes per chunk server device.
    pub cs_size: u64,
    /// Largest chunk a chunk server accepts (>= layout chunk size).
    pub max_chunk: usize,
    pub meta_size: u64,
    /// Raft compaction threshold (entries).
    pub compact_after: u64,
    pub election_timeout: (Duration, Duration),
    pub heartbeat: Duration,
    /// Optional topology: `servers[s]` = the chunk servers on server `s`,
    /// which also runs metadata server `s`. Metadata servers past
    /// `servers.len()` are witnesses (no chunk servers). Each server is a
    /// failure domain (`server<s>`). Empty: no grouping.
    pub servers: Vec<Vec<usize>>,
    /// Chunk server `i`'s proxy listens on 127.0.0.1:`base + i` (metadata
    /// stores chunk server URLs, so a cluster reopened from its devices in
    /// another process needs the same ones). None: any free port.
    pub cs_port_base: Option<u16>,
}

impl Config {
    /// `n` servers with `per` chunk servers each, plus `witnesses` metadata
    /// only servers (2 servers + 1 witness: `Config::servers(2, 3, 1)`).
    pub fn servers(n: usize, per: usize, witnesses: usize) -> Self {
        Self {
            metas: n + witnesses,
            chunkservers: n * per,
            servers: (0..n).map(|s| (s * per..(s + 1) * per).collect()).collect(),
            ..Self::default()
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            metas: 3,
            chunkservers: 6,
            layout: Layout { data: 4, parity: 2, chunk_size: 16384 },
            cs_size: 64 << 20,
            max_chunk: 65536,
            meta_size: 32 << 20,
            compact_after: 50_000,
            election_timeout: (Duration::from_millis(300), Duration::from_millis(600)),
            heartbeat: Duration::from_millis(60),
            servers: Vec::new(),
            cs_port_base: None,
        }
    }
}

/// Thread-name prefix of a node, for `owfs_fault::Rule::node`.
pub fn meta_name(i: usize) -> String {
    format!("meta{i}.")
}
pub fn cs_name(i: usize) -> String {
    format!("cs{i}.")
}

fn runtime(name: &str) -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(8)
        .thread_name(name)
        .enable_all()
        .build()
        .expect("node runtime")
}

fn stop(rt: &mut Option<Runtime>) {
    if let Some(rt) = rt.take() {
        rt.shutdown_background();
    }
}

struct MetaNode {
    dev: PathBuf,
    rt: Option<Runtime>,
    svc: Option<Arc<MetaService>>,
}

struct CsNode {
    dev: PathBuf,
    rt: Option<Runtime>,
    proxy: FaultProxy,
    drive: Drive,
}

/// Chunk server `i`'s drive as its health endpoint reports it (fsck's
/// `DriveState`): identity, plus I/O counters a test sets to make the drive
/// look failing or slow. Survives restarts of the chunk server.
#[derive(Clone)]
pub struct Drive {
    pub state: Arc<DriveState>,
    io_errors: Arc<AtomicU64>,
    read_p99_us: Arc<AtomicU64>,
}

impl Drive {
    fn new(i: usize) -> Self {
        let info = DriveInfo {
            kind: "nvme".into(),
            model: Some("CHAOSDRIVE".into()),
            serial: Some(format!("CHAOS{i:04}")),
            slot: Some(format!("{}", 200 + i)),
            ..Default::default()
        };
        let d = Self {
            state: DriveState::with_poller(System::default(), info, HealthPoller::new(None)),
            io_errors: Arc::new(AtomicU64::new(0)),
            read_p99_us: Arc::new(AtomicU64::new(200)),
        };
        let (e, p) = (d.io_errors.clone(), d.read_p99_us.clone());
        d.state.set_io_source(move || IoStats {
            io_errors: e.load(Ordering::SeqCst),
            // Per window: enough ops for a latency verdict.
            read_ops: 5000,
            read_p99_us: p.load(Ordering::SeqCst).min(u32::MAX as u64) as u32,
            ..Default::default()
        });
        d
    }

    /// Cumulative I/O errors the drive reports.
    pub fn set_io_errors(&self, n: u64) {
        self.io_errors.store(n, Ordering::SeqCst);
    }

    /// Read p99 the drive reports (µs).
    pub fn set_read_p99_us(&self, us: u64) {
        self.read_p99_us.store(us, Ordering::SeqCst);
    }
}

struct State {
    metas: Vec<MetaNode>,
    css: Vec<CsNode>,
}

/// See module docs. Cheap to clone (shared state); every method may be
/// called from any runtime.
#[derive(Clone)]
pub struct ChaosCluster {
    inner: Arc<Inner>,
}

struct Inner {
    cfg: Config,
    _dir: Option<tempfile_dir::Dir>,
    /// Runs the proxies: never killed.
    net: Mutex<Option<Runtime>>,
    /// `links[i][j]`: metadata server i's connection to j (i != j).
    links: Vec<Vec<Option<FaultProxy>>>,
    /// The clients' (and manager's) way to metadata server j.
    client_meta: Vec<FaultProxy>,
    state: Mutex<State>,
}

/// A temp dir that removes itself (kept small so the harness doesn't
/// depend on `tempfile` outside tests).
mod tempfile_dir {
    use std::path::{Path, PathBuf};
    pub struct Dir(pub PathBuf);
    impl Dir {
        pub fn new(prefix: &str) -> std::io::Result<Self> {
            static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let base = std::env::var_os("OWFS_CHAOS_DIR").map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
            let p = base.join(format!(
                "{prefix}-{}-{}",
                std::process::id(),
                N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&p)?;
            Ok(Self(p))
        }
        pub fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for Dir {
        fn drop(&mut self) {
            if std::env::var_os("OWFS_CHAOS_KEEP").is_none() {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        let mut st = self.state.lock().unwrap();
        for m in &mut st.metas {
            m.svc = None;
            stop(&mut m.rt);
        }
        for c in &mut st.css {
            stop(&mut c.rt);
        }
        drop(st);
        stop(&mut self.net.lock().unwrap());
    }
}

/// Run `f` on `rt` and wait for it from any runtime.
async fn on<T: Send + 'static>(rt: &Runtime, f: impl std::future::Future<Output = T> + Send + 'static) -> T {
    rt.spawn(f).await.expect("node task panicked")
}

async fn start_cs(rt: &Runtime, dev: PathBuf, size: u64, max_chunk: usize, format: bool, drive: Arc<DriveState>) -> SocketAddr {
    on(rt, async move {
        let store = if format && !dev.exists() {
            ChunkStore::create_image(&dev, size, max_chunk).await.expect("create chunk store")
        } else if format {
            let fd = FileDevice::open(&dev).expect("open chunk device");
            let io = IoEngine::start(fd, IoOptions::default()).expect("io engine");
            ChunkStore::format(io, max_chunk).await.expect("format chunk store")
        } else {
            let fd = FileDevice::open_with_wait(&dev, Duration::from_secs(10)).expect("reopen chunk device");
            let io = IoEngine::start(fd, IoOptions::default()).expect("io engine");
            ChunkStore::open(io).await.expect("reopen chunk store")
        };
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = owfs_chunkserver::serve_full(l, store, None, None, Some(drive)).await;
        });
        addr
    })
    .await
}

async fn start_meta(
    rt: &Runtime,
    dev: PathBuf,
    layout: Layout,
    raft: RaftConfig,
    format: bool,
) -> Result<(Arc<MetaService>, SocketAddr), String> {
    on(rt, async move {
        let fd = FileDevice::open_with_wait(&dev, Duration::from_secs(10)).map_err(|e| e.to_string())?;
        let io = IoEngine::start(fd, IoOptions::default()).map_err(|e| e.to_string())?;
        let svc = MetaService::start(io, layout, raft, format).await.map_err(|e| e.to_string())?;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let router = owfs_meta::router(svc.clone());
        tokio::spawn(async move {
            let _ = axum::serve(l, router).await;
        });
        Ok((svc, addr))
    })
    .await
}

impl ChaosCluster {
    /// Start a cluster on image files in a fresh temp dir (`OWFS_CHAOS_DIR`
    /// picks the parent; `OWFS_CHAOS_KEEP=1` keeps it).
    pub async fn start(cfg: Config) -> Self {
        let dir = tempfile_dir::Dir::new("owfs-chaos").expect("temp dir");
        let mut c = Self::start_in(cfg, dir.path().to_path_buf()).await;
        Arc::get_mut(&mut c.inner).expect("fresh").__set_dir(dir);
        c
    }

    /// Start a cluster on image files in `dir`.
    pub async fn start_in(cfg: Config, dir: PathBuf) -> Self {
        let metas = (0..cfg.metas).map(|i| dir.join(format!("meta{i}.img"))).collect();
        let css = (0..cfg.chunkservers).map(|i| dir.join(format!("cs{i}.img"))).collect();
        Self::start_on(cfg, metas, css, true).await
    }

    /// Start a cluster on the given devices (block devices or image files).
    /// `format`: a new cluster (devices formatted, chunk servers
    /// registered); otherwise reopen what is on them (after a crash or a
    /// power-loss replay).
    pub async fn start_on(cfg: Config, meta_devs: Vec<PathBuf>, cs_devs: Vec<PathBuf>, format: bool) -> Self {
        // Logs for test runs: RUST_LOG (default: warnings).
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()))
            .with_test_writer()
            .try_init();
        assert_eq!(meta_devs.len(), cfg.metas);
        assert_eq!(cs_devs.len(), cfg.chunkservers);
        let net = runtime("chaos-net.");
        let n = cfg.metas;
        let placeholder: SocketAddr = "127.0.0.1:9".parse().unwrap();

        // Proxies first (their addresses go into peer lists); targets are
        // filled in once the servers listen.
        let (links, client_meta, cs_proxies) = on(&net, {
            let ncs = cfg.chunkservers;
            let base = cfg.cs_port_base;
            async move {
                let mut links = Vec::new();
                for i in 0..n {
                    let mut row = Vec::new();
                    for j in 0..n {
                        row.push(if i == j { None } else { Some(FaultProxy::start(placeholder).await.unwrap()) });
                    }
                    links.push(row);
                }
                let mut client_meta = Vec::new();
                for _ in 0..n {
                    client_meta.push(FaultProxy::start(placeholder).await.unwrap());
                }
                let mut cs = Vec::new();
                for i in 0..ncs {
                    cs.push(match base {
                        Some(b) => FaultProxy::start_at(([127, 0, 0, 1], b + i as u16).into(), placeholder).await.unwrap(),
                        None => FaultProxy::start(placeholder).await.unwrap(),
                    });
                }
                (links, client_meta, cs)
            }
        })
        .await;

        let mut css = Vec::new();
        for (i, proxy) in cs_proxies.into_iter().enumerate() {
            let rt = runtime(&cs_name(i));
            let dev = cs_devs[i].clone();
            let drive = Drive::new(i);
            let addr = start_cs(&rt, dev.clone(), cfg.cs_size, cfg.max_chunk, format, drive.state.clone()).await;
            proxy.retarget(addr);
            css.push(CsNode { dev, rt: Some(rt), proxy, drive });
        }

        let inner = Inner {
            cfg: cfg.clone(),
            _dir: None,
            net: Mutex::new(Some(net)),
            links,
            client_meta,
            state: Mutex::new(State { metas: Vec::new(), css }),
        };
        let c = Self { inner: Arc::new(inner) };
        for dev in meta_devs {
            if format && !dev.exists() {
                drop(FileDevice::create_image(&dev, cfg.meta_size).expect("meta image"));
            }
            c.inner.state.lock().unwrap().metas.push(MetaNode { dev, rt: None, svc: None });
        }
        for i in 0..n {
            c.boot_meta(i, format).await.expect("boot metadata server");
        }
        c.wait_leader(Duration::from_secs(20)).await;
        if !format {
            return c; // chunk servers are registered under the same proxy ports
        }
        let meta = c.meta_client();
        for (i, p) in c.cs_urls().iter().enumerate() {
            let node = meta.add_node(p).await.expect("register chunk server");
            assert_eq!(node.id as usize, i, "node ids follow registration order");
        }
        // Failure domains need cluster level 2: raise first.
        meta.raise_level(None).await.expect("raise cluster level");
        for (srv, css) in cfg.servers.iter().enumerate() {
            for &i in css {
                meta.set_node_domain(i as u32, &format!("server{srv}")).await.expect("set failure domain");
            }
        }
        c
    }

    fn raft_config(&self, i: usize) -> RaftConfig {
        let cfg = &self.inner.cfg;
        let mut r = if cfg.metas == 1 {
            RaftConfig::standalone()
        } else {
            let peers = (0..cfg.metas)
                .map(|j| match &self.inner.links[i][j] {
                    Some(p) => p.url(),
                    None => self.inner.client_meta[i].url(), // own entry: only used as an identity
                })
                .collect();
            RaftConfig::cluster(i as u32, peers)
        };
        r.election_timeout = cfg.election_timeout;
        r.heartbeat = cfg.heartbeat;
        r.compact_after = cfg.compact_after;
        r
    }

    async fn boot_meta(&self, i: usize, format: bool) -> Result<(), String> {
        let dev = self.inner.state.lock().unwrap().metas[i].dev.clone();
        let rt = runtime(&meta_name(i));
        let (svc, addr) = start_meta(&rt, dev, self.inner.cfg.layout, self.raft_config(i), format).await?;
        self.inner.client_meta[i].retarget(addr);
        for j in 0..self.inner.cfg.metas {
            if let Some(p) = &self.inner.links[j][i] {
                p.retarget(addr);
            }
        }
        let mut st = self.inner.state.lock().unwrap();
        st.metas[i].svc = Some(svc);
        st.metas[i].rt = Some(rt);
        drop(st);
        self.set_meta_net(i, Mode::Up);
        Ok(())
    }

    /// All links to and from metadata server `i` (and clients' link to it).
    fn set_meta_net(&self, i: usize, mode: Mode) {
        self.inner.client_meta[i].set(mode);
        for j in 0..self.inner.cfg.metas {
            if let Some(p) = &self.inner.links[i][j] {
                p.set(mode);
            }
            if let Some(p) = &self.inner.links[j][i] {
                p.set(mode);
            }
        }
    }

    pub fn config(&self) -> &Config {
        &self.inner.cfg
    }

    /// Comma-separated metadata URLs as clients use them.
    pub fn meta_url(&self) -> String {
        self.inner.client_meta.iter().map(|p| p.url()).collect::<Vec<_>>().join(",")
    }

    pub fn meta_client(&self) -> MetaClient {
        MetaClient::new(&self.meta_url()).expect("meta client")
    }

    pub fn cs_urls(&self) -> Vec<String> {
        self.inner.state.lock().unwrap().css.iter().map(|c| c.proxy.url()).collect()
    }

    pub fn meta_svc(&self, i: usize) -> Option<Arc<MetaService>> {
        self.inner.state.lock().unwrap().metas[i].svc.clone()
    }

    pub fn meta_alive(&self, i: usize) -> bool {
        self.inner.state.lock().unwrap().metas[i].rt.is_some()
    }

    pub fn cs_alive(&self, i: usize) -> bool {
        self.inner.state.lock().unwrap().css[i].rt.is_some()
    }

    /// The server that is leader and can serve reads, if exactly one is.
    pub async fn leader(&self) -> Option<usize> {
        let n = self.inner.cfg.metas;
        let mut leaders = Vec::new();
        for i in 0..n {
            if let Some(s) = self.meta_svc(i) {
                if s.status().role == Role::Leader {
                    leaders.push((i, s));
                }
            }
        }
        // Several can think so during a partition; the one that can read wins.
        for (i, s) in leaders {
            if tokio::time::timeout(Duration::from_secs(1), s.config()).await.is_ok_and(|r| r.is_ok()) {
                return Some(i);
            }
        }
        None
    }

    pub async fn wait_leader(&self, max: Duration) -> usize {
        let deadline = Instant::now() + max;
        loop {
            if let Some(l) = self.leader().await {
                return l;
            }
            assert!(Instant::now() < deadline, "no metadata leader within {max:?}");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Crash metadata server `i`: cut its network, stop its runtime.
    pub fn kill_meta(&self, i: usize) {
        self.set_meta_net(i, Mode::Down);
        let mut st = self.inner.state.lock().unwrap();
        st.metas[i].svc = None;
        stop(&mut st.metas[i].rt);
    }

    /// Restart a killed metadata server from its journal.
    pub async fn restart_meta(&self, i: usize) -> Result<(), String> {
        assert!(!self.meta_alive(i), "meta{i} is running");
        self.boot_meta(i, false).await
    }

    /// Crash chunk server `i` (its device keeps what reached it).
    pub fn kill_cs(&self, i: usize) {
        let mut st = self.inner.state.lock().unwrap();
        st.css[i].proxy.set(Mode::Down);
        stop(&mut st.css[i].rt);
    }

    /// Restart chunk server `i` on its device.
    pub async fn restart_cs(&self, i: usize) {
        let (dev, proxy, drive) = {
            let st = self.inner.state.lock().unwrap();
            assert!(st.css[i].rt.is_none(), "cs{i} is running");
            (st.css[i].dev.clone(), st.css[i].proxy.clone(), st.css[i].drive.state.clone())
        };
        let rt = runtime(&cs_name(i));
        let cfg = &self.inner.cfg;
        let addr = start_cs(&rt, dev, cfg.cs_size, cfg.max_chunk, false, drive).await;
        proxy.retarget(addr);
        proxy.set(Mode::Up);
        self.inner.state.lock().unwrap().css[i].rt = Some(rt);
    }

    /// Chunk server `i`'s drive (health as the manager's eject pass sees it).
    pub fn drive(&self, i: usize) -> Drive {
        self.inner.state.lock().unwrap().css[i].drive.clone()
    }

    /// Whether chunk server `i` is running.
    pub fn cs_running(&self, i: usize) -> bool {
        self.inner.state.lock().unwrap().css[i].rt.is_some()
    }

    /// The fault proxy in front of chunk server `i`.
    pub fn cs_proxy(&self, i: usize) -> FaultProxy {
        self.inner.state.lock().unwrap().css[i].proxy.clone()
    }

    /// Clients' (and the manager's) link to metadata server `i`.
    pub fn client_meta_proxy(&self, i: usize) -> FaultProxy {
        self.inner.client_meta[i].clone()
    }

    /// Metadata server `i`'s link to `j`.
    pub fn link(&self, i: usize, j: usize) -> Option<FaultProxy> {
        self.inner.links[i][j].clone()
    }

    /// Split the metadata servers into groups: links across groups get
    /// `mode` (Down or Blackhole). Servers not listed form their own group.
    /// Clients keep reaching everyone (use `client_meta_proxy` to cut them).
    pub fn partition(&self, groups: &[&[usize]], mode: Mode) {
        let n = self.inner.cfg.metas;
        let group_of = |i: usize| groups.iter().position(|g| g.contains(&i)).unwrap_or(usize::MAX - i);
        for i in 0..n {
            for j in 0..n {
                if let Some(p) = &self.inner.links[i][j] {
                    let alive = self.meta_alive(i) && self.meta_alive(j);
                    p.set(if !alive {
                        Mode::Down
                    } else if group_of(i) == group_of(j) {
                        Mode::Up
                    } else {
                        mode
                    });
                }
            }
        }
    }

    /// Split the servers (see `Config::servers`) into side A and the rest
    /// (side B). Witnesses go with A if `witness_with_a`. Clients (and the
    /// manager: everything outside the cluster) sit on A if `client_on_a`:
    /// they lose the other side's metadata and chunk servers. Cut links get
    /// `mode` (Down or Blackhole).
    pub fn partition_servers(&self, a: &[usize], witness_with_a: bool, client_on_a: bool, mode: Mode) {
        let cfg = &self.inner.cfg;
        assert!(!cfg.servers.is_empty(), "no server topology configured");
        let nsrv = cfg.servers.len();
        let on_a = |meta: usize| if meta < nsrv { a.contains(&meta) } else { witness_with_a };
        let ga: Vec<usize> = (0..cfg.metas).filter(|&m| on_a(m)).collect();
        let gb: Vec<usize> = (0..cfg.metas).filter(|&m| !on_a(m)).collect();
        self.partition(&[&ga, &gb], mode);
        for m in 0..cfg.metas {
            if on_a(m) != client_on_a && self.meta_alive(m) {
                self.inner.client_meta[m].set(mode);
            }
        }
        for (srv, css) in cfg.servers.iter().enumerate() {
            if a.contains(&srv) != client_on_a {
                for &i in css {
                    if self.cs_alive(i) {
                        self.cs_proxy(i).set(mode);
                    }
                }
            }
        }
    }

    /// Crash a whole server: its chunk servers and its metadata server.
    pub fn kill_server(&self, srv: usize) {
        for &i in &self.inner.cfg.servers[srv].clone() {
            self.kill_cs(i);
        }
        self.kill_meta(srv);
    }

    pub async fn restart_server(&self, srv: usize) -> Result<(), String> {
        for &i in &self.inner.cfg.servers[srv].clone() {
            if !self.cs_alive(i) {
                self.restart_cs(i).await;
            }
        }
        if !self.meta_alive(srv) {
            self.restart_meta(srv).await?;
        }
        Ok(())
    }

    /// Every link back to normal (dead nodes stay unreachable).
    pub fn heal(&self) {
        let n = self.inner.cfg.metas;
        for i in 0..n {
            let alive_i = self.meta_alive(i);
            self.inner.client_meta[i].set(if alive_i { Mode::Up } else { Mode::Down });
            for j in 0..n {
                if let Some(p) = &self.inner.links[i][j] {
                    p.set(if alive_i && self.meta_alive(j) { Mode::Up } else { Mode::Down });
                }
            }
        }
        let st = self.inner.state.lock().unwrap();
        for c in &st.css {
            c.proxy.set(if c.rt.is_some() { Mode::Up } else { Mode::Down });
        }
    }

    /// A metadata server's thread-name prefix's crash hook for failpoints:
    /// `owfs_fault::Action::Call(cluster.crash_meta_hook(i))` crashes it at
    /// the point (network cut at once, runtime stopped right after).
    pub fn crash_meta_hook(&self, i: usize) -> Arc<dyn Fn(&'static str) + Send + Sync> {
        let c = self.clone();
        Arc::new(move |point| {
            tracing::warn!(point, "failpoint crash of meta{i}");
            c.set_meta_net(i, Mode::Down);
            let c = c.clone();
            // Stopping a runtime from one of its own threads isn't allowed.
            std::thread::spawn(move || c.kill_meta(i));
        })
    }

    pub fn crash_cs_hook(&self, i: usize) -> Arc<dyn Fn(&'static str) + Send + Sync> {
        let c = self.clone();
        Arc::new(move |point| {
            tracing::warn!(point, "failpoint crash of cs{i}");
            c.cs_proxy(i).set(Mode::Down);
            let c = c.clone();
            std::thread::spawn(move || c.kill_cs(i));
        })
    }
}

impl Inner {
    fn __set_dir(&mut self, d: tempfile_dir::Dir) {
        self._dir = Some(d);
    }
}
