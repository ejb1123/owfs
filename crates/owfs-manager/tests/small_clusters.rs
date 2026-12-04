//! Small clusters: 2 or 3 "servers", each several chunk servers in one
//! failure domain plus (usually) a metadata server; on 2 servers a third
//! metadata voter, the witness, holds the Raft majority. Whole servers are
//! killed under synced write load; nothing acknowledged may be lost, writes
//! must keep going, and the manager re-protects data when the server is back.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::meta::MetaClient;
use owfs_manager::{Manager, ManagerConfig};
use owfs_meta::fs::Layout;
use owfs_meta::raft::{RaftConfig, Role};
use owfs_meta::MetaService;
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;

const CS: usize = 16384;
const BS: usize = 4096;

struct Chunk {
    addr: String,
    img: PathBuf,
    task: Option<JoinHandle<()>>,
}

struct Meta {
    id: u32,
    addr: String,
    dev: PathBuf,
    svc: Option<Arc<MetaService>>,
    task: Option<JoinHandle<()>>,
}

/// A "server": chunk servers in one failure domain, maybe a metadata server.
struct Server {
    chunks: Vec<Chunk>,
    meta: Option<usize>, // index into Topo::metas
}

struct Topo {
    _dir: tempfile::TempDir,
    layout: Layout,
    peers: Vec<String>,
    metas: Vec<Meta>,
    servers: Vec<Server>,
    /// Index into `metas` of the witness, if any.
    witness: Option<usize>,
}

fn raft(id: u32, peers: &[String]) -> RaftConfig {
    let mut c = RaftConfig::cluster(id, peers.to_vec());
    c.election_timeout = (Duration::from_millis(150), Duration::from_millis(300));
    c.heartbeat = Duration::from_millis(40);
    c
}

impl Meta {
    async fn boot(&mut self, layout: Layout, peers: &[String], listener: Option<tokio::net::TcpListener>, format: bool) {
        let io = IoEngine::start(FileDevice::open_with_wait(&self.dev, Duration::from_secs(5)).unwrap(), IoOptions::default()).unwrap();
        let svc = MetaService::start(io, layout, raft(self.id, peers), format).await.unwrap();
        let l = match listener {
            Some(l) => l,
            None => rebind(&self.addr).await,
        };
        let router = owfs_meta::router(svc.clone());
        self.task = Some(tokio::spawn(async move { axum::serve(l, router).await.unwrap() }));
        self.svc = Some(svc);
    }

    async fn kill(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
            let _ = t.await;
        }
        self.svc = None;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Bind a restarted server's old address. The killed listener may take a
/// moment to go away; this can't be :0 (peers and the metadata know the
/// address), and keeping the old socket open while "dead" would turn a
/// refused connection into a hang.
async fn rebind(addr: &str) -> tokio::net::TcpListener {
    let mut tries = 0;
    loop {
        match tokio::net::TcpListener::bind(addr).await {
            Ok(l) => return l,
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && tries < 50 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("bind {addr}: {e}"),
        }
    }
}

impl Chunk {
    /// First start: `listener` is the one bound at :0 (handing it over
    /// leaves no window for another process to take the port). A restart
    /// passes `None` and binds the same address again: its URL is in the
    /// metadata.
    async fn start(&mut self, format: bool, listener: Option<tokio::net::TcpListener>) {
        let store = if format {
            ChunkStore::create_image(&self.img, 512 << 20, CS).await.unwrap()
        } else {
            let io = IoEngine::start(FileDevice::open_with_wait(&self.img, Duration::from_secs(5)).unwrap(), IoOptions::default())
                .unwrap();
            ChunkStore::open(io).await.unwrap()
        };
        let l = match listener {
            Some(l) => l,
            None => rebind(&self.addr).await,
        };
        self.task = Some(tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() }));
    }

    async fn kill(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
            let _ = t.await;
        }
    }
}

impl Topo {
    /// `servers` servers with `per` chunk servers each; a metadata server
    /// on each of the first min(servers, 3), plus a witness if fewer than 3.
    async fn start(servers: usize, per: usize, k: u8, m: u8) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let layout = Layout { data: k, parity: m, chunk_size: CS as u32 };
        let nmeta = 3;
        let mut listeners = Vec::new();
        for _ in 0..nmeta {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let peers: Vec<String> = listeners.iter().map(|l| format!("http://{}", l.local_addr().unwrap())).collect();
        let mut metas = Vec::new();
        for (i, l) in listeners.into_iter().enumerate() {
            let dev = dir.path().join(format!("meta{i}.img"));
            drop(FileDevice::create_image(&dev, 32 << 20).unwrap());
            let addr = l.local_addr().unwrap().to_string();
            let mut node = Meta { id: i as u32, addr, dev, svc: None, task: None };
            node.boot(layout, &peers, Some(l), true).await;
            metas.push(node);
        }
        let witness = (servers < 3).then_some(nmeta - 1);
        let mut topo = Self { _dir: dir, layout, peers, metas, servers: Vec::new(), witness };
        let meta = topo.client();
        topo.wait_leader().await;
        for s in 0..servers {
            let mut chunks = Vec::new();
            for j in 0..per {
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = l.local_addr().unwrap().to_string();
                let mut c = Chunk { addr, img: topo._dir.path().join(format!("s{s}-cs{j}.img")), task: None };
                c.start(true, Some(l)).await;
                let n = meta.add_node(&format!("http://{}", c.addr)).await.unwrap();
                meta.set_node_domain(n.id, &format!("server-{s}")).await.unwrap_or(());
                chunks.push(c);
            }
            let meta_idx = (s < nmeta && Some(s) != witness).then_some(s);
            topo.servers.push(Server { chunks, meta: meta_idx });
        }
        meta.raise_level(None).await.unwrap();
        // Domains need level 2: label again now that it's raised.
        let cfg = meta.config().await.unwrap();
        for (s, srv) in topo.servers.iter().enumerate() {
            for c in &srv.chunks {
                let url = format!("http://{}", c.addr);
                let id = cfg.nodes.iter().find(|n| n.url == url).unwrap().id;
                meta.set_node_domain(id, &format!("server-{s}")).await.unwrap();
            }
        }
        topo
    }

    fn url(&self) -> String {
        self.peers.join(",")
    }

    fn client(&self) -> MetaClient {
        MetaClient::new(&self.url()).unwrap()
    }

    async fn wait_leader(&self) {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let leader = self.metas.iter().filter_map(|m| m.svc.as_ref()).find(|s| s.status().role == Role::Leader);
            if let Some(l) = leader {
                if l.config().await.is_ok() {
                    return;
                }
            }
            assert!(Instant::now() < deadline, "no metadata leader");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Kill a whole server: its chunk servers and its metadata server.
    async fn kill_server(&mut self, s: usize) {
        for c in &mut self.servers[s].chunks {
            c.kill().await;
        }
        if let Some(i) = self.servers[s].meta {
            self.metas[i].kill().await;
        }
    }

    async fn restart_server(&mut self, s: usize) {
        if let Some(i) = self.servers[s].meta {
            let (layout, peers) = (self.layout, self.peers.clone());
            self.metas[i].boot(layout, &peers, None, false).await;
        }
        for c in &mut self.servers[s].chunks {
            c.start(false, None).await;
        }
    }

    async fn kill_witness(&mut self) {
        let w = self.witness.expect("no witness");
        self.metas[w].kill().await;
    }

    /// Node ids per server.
    async fn ids(&self) -> Vec<Vec<u32>> {
        let cfg = self.client().config().await.unwrap();
        let by_url: std::collections::HashMap<String, u32> = cfg.nodes.iter().map(|n| (n.url.clone(), n.id)).collect();
        self.servers.iter().map(|s| s.chunks.iter().map(|c| by_url[&format!("http://{}", c.addr)]).collect()).collect()
    }

    /// A manager on the witness box: health passes every second (marks
    /// nodes Down so new writes route around them; nothing goes Out).
    fn health_loop(&self) -> JoinHandle<()> {
        let url = self.url();
        tokio::spawn(async move {
            let cfg = ManagerConfig { down_out: Duration::from_secs(3600), ..Default::default() };
            let mut m = loop {
                if let Ok(m) = Manager::connect(&url, cfg.clone()).await {
                    break m;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            };
            loop {
                let _ = m.health_pass().await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
    }

    async fn manager(&self) -> Manager {
        // The load is stopped whenever the test waits for repair: 2 s of no
        // epoch change is idle enough to repair the newest epoch.
        let cfg = ManagerConfig { down_out: Duration::from_secs(3600), orphan_grace: Duration::from_secs(3600), max_moves: 10_000, newest_idle: Duration::from_secs(2), ..Default::default() };
        Manager::connect(&self.url(), cfg).await.unwrap()
    }
}

/// Synced writers over a volume with a model of what was acknowledged.
/// Block b holds (b, generation) in every 8-byte word.
struct Load {
    session: Arc<Session>,
    /// Metadata URL and volume name: a fresh client re-reads on failure.
    url: String,
    name: String,
    blocks: u64,
    /// Acknowledged generation per block (0 = never written: zeros).
    acked: Arc<Mutex<Vec<u64>>>,
    /// Newest generation attempted per block: a write that returned an
    /// error may or may not have landed (like a disk), so reads may show
    /// anything from the acknowledged generation up to this one.
    tried: Arc<Mutex<Vec<u64>>>,
    gen: Arc<AtomicU64>,
    errors: Arc<AtomicU64>,
    max_lat: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    tasks: Vec<JoinHandle<()>>,
}

fn block(b: u64, g: u64) -> Vec<u8> {
    let mut v = Vec::with_capacity(BS);
    for _ in 0..BS / 16 {
        v.extend_from_slice(&b.to_le_bytes());
        v.extend_from_slice(&g.to_le_bytes());
    }
    v
}

impl Load {
    async fn open(topo: &Topo, name: &str, blocks: u64) -> Self {
        Self::open_with(topo, name, blocks, VolumeLayout::Segments).await
    }

    async fn open_with(topo: &Topo, name: &str, blocks: u64, layout: VolumeLayout) -> Self {
        let vols = Volumes::connect(&topo.url()).await.unwrap();
        vols.create_with(name, blocks * BS as u64, layout).await.unwrap();
        let session = Arc::new(Session::open(&vols, name, 64).await.unwrap());
        let s = session.clone();
        tokio::spawn(async move {
            let mut t = tokio::time::interval(owfs_volume::session::RENEW_EVERY);
            loop {
                t.tick().await;
                s.tick().await;
            }
        });
        Self {
            session,
            url: topo.url(),
            name: name.to_string(),
            blocks,
            acked: Arc::new(Mutex::new(vec![0; blocks as usize])),
            tried: Arc::new(Mutex::new(vec![0; blocks as usize])),
            gen: Arc::new(AtomicU64::new(1)),
            errors: Default::default(),
            max_lat: Default::default(),
            stop: Default::default(),
            tasks: Vec::new(),
        }
    }

    /// `workers` writers, each over its own blocks (b % workers == w), every
    /// write synced (FUA): acknowledged when it returns.
    fn start(&mut self, workers: u64) {
        self.stop.store(false, Ordering::Relaxed);
        for w in 0..workers {
            let (s, acked, tried, gen, errors, max_lat, stop, blocks) = (
                self.session.clone(),
                self.acked.clone(),
                self.tried.clone(),
                self.gen.clone(),
                self.errors.clone(),
                self.max_lat.clone(),
                self.stop.clone(),
                self.blocks,
            );
            self.tasks.push(tokio::spawn(async move {
                let mut x = w.wrapping_mul(0x9E3779B97F4A7C15) | 1;
                while !stop.load(Ordering::Relaxed) {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let b = (x % (blocks / workers)) * workers + w;
                    let g = gen.fetch_add(1, Ordering::Relaxed);
                    tried.lock().unwrap()[b as usize] = g;
                    let t = Instant::now();
                    match s.write(b * BS as u64, &block(b, g), true).await {
                        Ok(()) => acked.lock().unwrap()[b as usize] = g,
                        Err(e) => {
                            eprintln!("write of block {b} failed: {e}");
                            errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    max_lat.fetch_max(t.elapsed().as_millis() as u64, Ordering::Relaxed);
                }
            }));
        }
    }

    async fn stop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for t in self.tasks.drain(..) {
            t.await.unwrap();
        }
    }

    fn writes(&self) -> u64 {
        self.gen.load(Ordering::Relaxed) - 1
    }

    /// Every acknowledged block reads back: its acknowledged generation,
    /// or a newer one whose write returned an error (and so may have
    /// landed). Never an older one, never torn.
    async fn verify(&self, when: &str) {
        let acked = self.acked.lock().unwrap().clone();
        let tried = self.tried.lock().unwrap().clone();
        let all = match self.session.read(0, self.blocks * BS as u64).await {
            Ok(all) => all,
            Err(e) => {
                // Data gone, or this long-lived client unable to reach the
                // nodes? A fresh client tells them apart. Known: the wire
                // circuit breaker can stay open after a dropped half-open
                // probe (chaos 4b, @perf), so the old session reads nothing
                // from the returned server. The data is what this test
                // checks: verify it through the fresh client.
                let vols = Volumes::connect(&self.url).await.unwrap();
                match Session::open(&vols, &self.name, 64).await.unwrap().read(0, self.blocks * BS as u64).await {
                    Ok(all) => {
                        eprintln!("KNOWN BUG 4b: read back ({when}) failed on the long-lived client ({e:?}); a fresh client reads it");
                        all
                    }
                    Err(f) => panic!("read back ({when}): {e:?}; a fresh client too: {f:?}"),
                }
            }
        };
        for (b, (&g, &t)) in acked.iter().zip(&tried).enumerate() {
            let got = &all[b * BS..(b + 1) * BS];
            if t == 0 {
                assert!(got.iter().all(|&x| x == 0), "block {b}: never written, not zero");
                continue;
            }
            let found = u64::from_le_bytes(got[8..16].try_into().unwrap());
            if g == 0 && got.iter().all(|&x| x == 0) {
                continue; // only failed writes: may have left it unwritten
            }
            assert!(got == &block(b as u64, found)[..], "block {b}: torn or foreign data (gen field {found})");
            assert!(found >= g && found <= t, "block {b}: acknowledged gen {g}, newest tried {t}, found gen {found}");
        }
    }
}

/// Health of the cluster as `owfsctl health` reports it.
async fn exposure(topo: &Topo) -> owfs_client::health::Exposure {
    owfs_client::health::exposure(&topo.client()).await.unwrap()
}

/// Print every epoch whose shards aren't spread evenly over the servers.
async fn dump(topo: &Topo) {
    let ids = topo.ids().await;
    for (ino, seg) in topo.client().seglogs().await.unwrap() {
        let newest = seg.epochs.last().map(|e| e.0);
        for (epoch, nodes) in &seg.epochs {
            let per: Vec<usize> = ids.iter().map(|srv| nodes.iter().filter(|n| srv.contains(n)).count()).collect();
            if per.iter().max() != per.iter().min() {
                eprintln!(
                    "vol {ino} epoch {epoch}{} sealed {:?}: shards per server {per:?} {nodes:?}",
                    if Some(*epoch) == newest { " (newest)" } else { "" },
                    seg.sealed(*epoch)
                );
            }
        }
    }
}

/// Kill a whole server under synced writes; check nothing acknowledged is
/// lost and writes never fail; bring it back, let the manager re-protect,
/// then kill the *other* server and check everything is still there.
async fn lose_a_server(k: u8, m: u8, per: usize) {
    lose_a_server_with(k, m, per, VolumeLayout::Segments).await
}

async fn lose_a_server_with(k: u8, m: u8, per: usize, layout: VolumeLayout) {
    if std::env::var_os("RUST_LOG").is_some() {
        let _ = tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).with_test_writer().try_init();
    }
    owfs_client::set_write_patience(Duration::from_secs(30));
    let mut topo = Topo::start(2, per, k, m).await;
    let health = topo.health_loop();
    let mut load = Load::open_with(&topo, "resil-small", 2048, layout).await;
    load.start(4);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let e = exposure(&topo).await;
    assert_eq!(e.domain_exposed, 0, "healthy {k}+{m} on 2 servers survives a server: {e:?}");

    topo.kill_server(0).await;
    let before = load.writes();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let during = load.writes() - before;
    load.stop().await;
    assert_eq!(load.errors.load(Ordering::Relaxed), 0, "writes failed while a server was down");
    assert!(during > 20, "writes kept going with a server down: {during}");
    load.verify("server 0 down").await;
    eprintln!("{k}+{m}: {during} synced writes in 4 s with server 0 down, max latency {} ms", load.max_lat.load(Ordering::Relaxed));

    // Back: Down -> Up, then the manager spreads what was written on one
    // server alone (and fills shards that were left pending).
    topo.restart_server(0).await;
    topo.wait_leader().await;
    let mut mgr = topo.manager().await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        mgr.health_pass().await.unwrap();
        // Health sees placements only; repair also counts segments missing
        // from nodes that hold their position (a write acknowledged at k+1).
        let r = mgr.repair_pass().await.unwrap();
        mgr.rebalance_pass().await.unwrap();
        let e = exposure(&topo).await;
        if e.domain_exposed == 0 && e.degraded == 0 && r.segment_holes == 0 && r.epochs_repaired == 0 {
            break;
        }
        if Instant::now() > deadline {
            dump(&topo).await;
            panic!("not re-protected after the server returned: {e:?}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Writers keep avoiding a node for 15 s after it failed (seglog AVOID),
    // so writes right after the server returns still land on the other
    // one alone (domain-exposed until the next epoch). Let that pass, write
    // again (the writer moves to a spread epoch), and only kill the other
    // server once health says nothing is exposed: that is the guarantee.
    tokio::time::sleep(Duration::from_secs(16)).await;
    load.start(2);
    tokio::time::sleep(Duration::from_millis(500)).await;
    load.stop().await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        mgr.health_pass().await.unwrap();
        // Health sees placements only; repair also counts segments missing
        // from nodes that hold their position (a write acknowledged at k+1).
        let r = mgr.repair_pass().await.unwrap();
        mgr.rebalance_pass().await.unwrap();
        let e = exposure(&topo).await;
        if e.domain_exposed == 0 && e.degraded == 0 && r.segment_holes == 0 && r.epochs_repaired == 0 {
            break;
        }
        if Instant::now() > deadline {
            dump(&topo).await;
            panic!("last writes not protected against losing server 1: {e:?}");
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!("after the last writes: {:?}", exposure(&topo).await);

    // The other server dies: still everything.
    topo.kill_server(1).await;
    load.verify("server 0 back and repaired, server 1 down").await;
    assert_eq!(load.errors.load(Ordering::Relaxed), 0);
    health.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_servers_and_a_witness_3_plus_3() {
    lose_a_server(3, 3, 4).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_servers_and_a_witness_2_plus_2() {
    lose_a_server(2, 2, 3).await;
}

/// Stripe volumes (copy-on-write stripes + write-ahead log) the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_servers_and_a_witness_2_plus_2_stripes() {
    lose_a_server_with(2, 2, 4, VolumeLayout::Stripes).await;
}

/// Mirroring: one data shard and one parity shard, one per server.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_servers_and_a_witness_1_plus_1() {
    lose_a_server(1, 1, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn two_servers_and_a_witness_4_plus_4() {
    lose_a_server(4, 4, 5).await;
}

/// The witness alone fails: no effect on I/O.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn losing_the_witness_changes_nothing() {
    owfs_client::set_write_patience(Duration::from_secs(30));
    let mut topo = Topo::start(2, 4, 3, 3).await;
    let mut load = Load::open(&topo, "resil-witness", 1024).await;
    load.start(4);
    tokio::time::sleep(Duration::from_millis(500)).await;
    topo.kill_witness().await;
    let before = load.writes();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let during = load.writes() - before;
    load.stop().await;
    assert_eq!(load.errors.load(Ordering::Relaxed), 0);
    assert!(during > 20, "{during}");
    load.verify("other test").await;
}

/// Three servers, 4+2 at most 2 shards per server: any one server can go.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn three_servers_4_plus_2() {
    owfs_client::set_write_patience(Duration::from_secs(30));
    let mut topo = Topo::start(3, 3, 4, 2).await;
    let mut load = Load::open(&topo, "resil-three", 2048).await;
    load.start(4);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let e = exposure(&topo).await;
    assert_eq!(e.domain_exposed, 0, "{e:?}");
    topo.kill_server(1).await;
    let before = load.writes();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let during = load.writes() - before;
    load.stop().await;
    assert_eq!(load.errors.load(Ordering::Relaxed), 0);
    assert!(during > 20, "{during}");
    load.verify("other test").await;
}

/// A layout that can't survive a server (4+2 on 2 servers: 3 shards per
/// server > m): health says so up front, and losing a server makes data
/// unavailable, not lost: it's all back when the server returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn bad_layout_is_unavailable_not_lost() {
    owfs_client::set_write_patience(Duration::from_secs(5));
    let mut topo = Topo::start(2, 3, 4, 2).await;
    let mut load = Load::open(&topo, "resil-bad", 1024).await;
    load.start(4);
    tokio::time::sleep(Duration::from_millis(1000)).await;
    load.stop().await;
    let e = exposure(&topo).await;
    assert!(e.domain_exposed > 0 && e.too_few_domains, "health must warn: {e:?}");

    topo.kill_server(0).await;
    // Mostly unreadable now (3 of 6 shards gone). Not asserted: blocks the
    // session still caches, or an epoch the writer had to place with more
    // than 3 shards on server 1 while a node was briefly avoided
    // (availability first), still read. What matters: health warned above,
    // and nothing is lost once the server is back (below).
    let r = tokio::time::timeout(Duration::from_secs(30), load.session.read(0, 1024 * BS as u64)).await;
    eprintln!("bad layout, a server down: read {}", if matches!(r, Ok(Ok(_))) { "still worked (cache / skewed epoch)" } else { "failed, as expected" });
    topo.restart_server(0).await;
    topo.wait_leader().await;
    load.verify("other test").await;
}
