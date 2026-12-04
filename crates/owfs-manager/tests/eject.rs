//! Drive health and auto-eject against an in-process cluster: a chunk
//! server whose drive reports errors gets ejected (drained, protection never
//! drops) and removed; nothing is lost. The safety rules hold: no eject
//! while the cluster is degraded, none for a held node, none with the
//! policy off, none from a manager without auto-eject.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::drive::{DriveInfo, DriveState, HealthPoller, IoStats, System};
use owfs_chunkserver::store::ChunkStore;
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::WriteQuorum;
use owfs_manager::{EjectConfig, Manager, ManagerConfig};
use owfs_meta::fs::{DriveIdent, EjectPolicy, Layout, NodeState, ROOT};
use owfs_meta::MetaService;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::task::JoinHandle;

struct Cluster {
    _dir: TempDir,
    meta_url: String,
    servers: Vec<(String, JoinHandle<()>, Arc<DriveState>, Arc<AtomicU64>)>,
}

impl Cluster {
    async fn start(n: usize) -> Self {
        Self::start_at(n, None).await
    }

    /// A cluster whose metadata servers only support up to `max_level`
    /// (`None`: this build's MAX_LEVEL), like one not yet raised to
    /// LEVEL_DRIVE.
    async fn start_at(n: usize, max_level: Option<u32>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut servers = Vec::new();
        for i in 0..n {
            let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 48 << 20, 16384).await.unwrap();
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            // A drive that looks like an NVMe one (identity), with I/O
            // counters the test can bump.
            let info = DriveInfo {
                kind: "nvme".into(),
                model: Some("TESTDRIVE".into()),
                serial: Some(format!("SN{i:04}")),
                slot: Some(format!("{}", 160 + i)),
                ..Default::default()
            };
            let drive = DriveState::with_poller(System::default(), info, HealthPoller::new(None));
            let errors = Arc::new(AtomicU64::new(0));
            let e = errors.clone();
            drive.set_io_source(move || IoStats { io_errors: e.load(Ordering::SeqCst), read_ops: 5000, read_p99_us: 300, ..Default::default() });
            let d = drive.clone();
            let task = tokio::spawn(async move { owfs_chunkserver::serve_full(l, store, None, None, Some(d)).await.unwrap() });
            servers.push((url, task, drive, errors));
        }
        let urls: Vec<String> = servers.iter().map(|s| s.0.clone()).collect();
        let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 8 << 20).unwrap(), IoOptions::default()).unwrap();
        let layout = Layout { data: 4, parity: 2, chunk_size: 16384 };
        let svc = match max_level {
            None => Arc::new(MetaService::format(io, layout, &urls).await.unwrap()),
            Some(max_level) => {
                let raft = owfs_meta::raft::RaftConfig { max_level, ..owfs_meta::raft::RaftConfig::standalone() };
                MetaService::start(io, layout, raft, true).await.unwrap()
            }
        };
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let meta_url = format!("http://{}", l.local_addr().unwrap());
        let router = owfs_meta::router(svc);
        tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
        if max_level.is_some() {
            let meta = MetaClient::new(&meta_url).unwrap();
            for u in &urls {
                meta.add_node(u).await.unwrap();
            }
        }
        Self { _dir: dir, meta_url, servers }
    }

    fn meta(&self) -> MetaClient {
        MetaClient::new(&self.meta_url).unwrap()
    }

    async fn manager(&self, enabled: bool) -> Manager {
        let cfg = ManagerConfig { down_out: Duration::from_secs(600), orphan_grace: Duration::ZERO, max_moves: 1000, ..Default::default() };
        let mut m = Manager::connect(&self.meta_url, cfg).await.unwrap();
        m.set_eject_config(EjectConfig { enabled, min_gap: Duration::from_secs(60), ..Default::default() });
        m
    }

    async fn kill(&mut self, i: usize) {
        self.servers[i].1.abort();
        let _ = (&mut self.servers[i].1).await;
    }

    async fn write_file(&self, name: &str, data: &[u8]) -> u64 {
        let meta = self.meta();
        let ino = meta.create(ROOT, name, 0o644).await.unwrap().inode.unwrap().ino;
        let dc = data_client(&meta.config().await.unwrap()).unwrap().with_quorum(WriteQuorum::All).unwrap();
        let mut c = StripeCache::open(meta, dc, ino, true, 1000).await.unwrap();
        c.write(0, data).await.unwrap();
        c.flush().await.unwrap();
        ino
    }

    async fn read_file(&self, ino: u64, len: u64) -> Vec<u8> {
        let meta = self.meta();
        let dc = data_client(&meta.config().await.unwrap()).unwrap();
        StripeCache::open(meta, dc, ino, false, 64).await.unwrap().read(0, len).await.unwrap()
    }
}

fn sample(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i.wrapping_mul(2654435761) >> 11) as u8).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_drive_is_ejected_drained_and_removed() {
    let mut c = Cluster::start(8).await;
    let meta = c.meta();
    let data = sample(1_000_000);
    let f = c.write_file("f", &data).await;
    let mut m = c.manager(true).await;

    // Healthy cluster: identities recorded, nothing judged.
    let r = m.eject_pass_at(1000).await.unwrap();
    assert_eq!((r.read, r.ejected.clone(), r.faulty.len()), (8, None, 0), "{r:?}");
    let n3 = meta.config().await.unwrap().nodes.into_iter().find(|n| n.id == 3).unwrap();
    assert_eq!(n3.drive, Some(DriveIdent { model: Some("TESTDRIVE".into()), serial: Some("SN0003".into()), slot: Some("163".into()), wwid: None }));

    // Node 3's drive starts failing I/O: suspect, then confirmed, ejected.
    c.servers[3].3.store(50, Ordering::SeqCst);
    let r = m.eject_pass_at(1010).await.unwrap();
    assert!(r.suspect.iter().any(|(id, _)| *id == 3) && r.ejected.is_none(), "one bad reading isn't a verdict: {r:?}");
    let r = m.eject_pass_at(1020).await.unwrap();
    assert_eq!(r.ejected.as_ref().map(|e| e.0), Some(3), "{r:?}");
    let n3 = meta.config().await.unwrap().nodes.into_iter().find(|n| n.id == 3).unwrap();
    assert!(n3.draining && n3.eject.as_ref().is_some_and(|e| e.reason.contains("I/O errors")), "{n3:?}");

    // Draining moves everything off; the next pass removes it.
    for _ in 0..10 {
        if m.drain_pass().await.unwrap().remaining == 0 {
            break;
        }
    }
    let r = m.eject_pass_at(1030).await.unwrap();
    assert_eq!(r.removed, vec![3], "{r:?}");
    assert!(meta.config().await.unwrap().nodes.iter().all(|n| n.id != 3));

    // Protection never dropped: lose node 3 and two more, data intact.
    c.kill(3).await;
    c.kill(0).await;
    c.kill(1).await;
    assert_eq!(c.read_file(f, data.len() as u64).await, data);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn safety_rules_defer_or_prevent_ejects() {
    let mut c = Cluster::start(8).await;
    let meta = c.meta();
    c.write_file("f", &sample(300_000)).await;

    // A manager without auto-eject judges but never acts.
    let mut watcher = c.manager(false).await;
    c.servers[2].3.store(0, Ordering::SeqCst);
    watcher.eject_pass_at(0).await.unwrap();
    c.servers[2].3.store(100, Ordering::SeqCst);
    watcher.eject_pass_at(10).await.unwrap();
    let r = watcher.eject_pass_at(20).await.unwrap();
    assert!(r.faulty.iter().any(|(id, _)| *id == 2) && r.ejected.is_none(), "{r:?}");
    assert!(r.deferred.as_deref().is_some_and(|d| d.contains("disabled")), "{r:?}");

    // Held: never auto-ejected.
    let mut m = c.manager(true).await;
    meta.set_node_hold(2, true).await.unwrap();
    c.servers[2].3.store(0, Ordering::SeqCst);
    m.eject_pass_at(0).await.unwrap();
    c.servers[2].3.store(100, Ordering::SeqCst);
    m.eject_pass_at(10).await.unwrap();
    assert_eq!(m.eject_pass_at(20).await.unwrap().ejected, None);
    meta.set_node_hold(2, false).await.unwrap();

    // Policy off: no eject; on again: ejects.
    meta.set_eject_policy(EjectPolicy { faulty: false, slow: false }).await.unwrap();
    assert_eq!(m.eject_pass_at(30).await.unwrap().ejected, None);
    meta.set_eject_policy(EjectPolicy::default()).await.unwrap();

    // Degraded (another node down): deferred until it's back.
    c.kill(7).await;
    m.health_pass().await.unwrap();
    assert_eq!(meta.config().await.unwrap().nodes.iter().find(|n| n.id == 7).unwrap().state, NodeState::Down);
    let r = m.eject_pass_at(40).await.unwrap();
    assert!(r.ejected.is_none() && r.deferred.as_deref().is_some_and(|d| d.contains("degraded")), "{r:?}");

    // A dead node is repair's job, not eject's: mark it out, repair, and the
    // drive-health pass may then eject node 2.
    meta.set_node_state(7, NodeState::Out).await.unwrap();
    m.repair_pass().await.unwrap();
    meta.remove_node(7).await.ok(); // Out and repaired: unregister it
    let r = m.eject_pass_at(50).await.unwrap();
    assert_eq!(r.ejected.as_ref().map(|e| e.0), Some(2), "{r:?}");

    // One at a time: another failing drive waits while node 2 drains.
    c.servers[5].3.store(0, Ordering::SeqCst);
    m.eject_pass_at(60).await.unwrap();
    c.servers[5].3.store(100, Ordering::SeqCst);
    m.eject_pass_at(200).await.unwrap();
    let r = m.eject_pass_at(210).await.unwrap();
    assert!(r.ejected.is_none() && r.deferred.as_deref().is_some_and(|d| d.contains("one at a time")), "{r:?}");

    // Operator uneject: node 2 takes data again.
    meta.eject_node(2, None).await.unwrap();
    let n2 = meta.config().await.unwrap().nodes.into_iter().find(|n| n.id == 2).unwrap();
    assert!(!n2.draining && n2.eject.is_none());
}

/// The shared cluster's situation: metadata below LEVEL_DRIVE. The manager
/// still judges (a failing drive is reported faulty) but records nothing
/// and ejects nothing, and the pass itself succeeds, so the manager's other
/// passes keep running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn below_level_drive_the_manager_only_judges() {
    let c = Cluster::start_at(6, Some(owfs_meta::fs::LEVEL_DRIVE - 1)).await;
    let meta = c.meta();
    assert!(meta.level().await.unwrap().level < owfs_meta::fs::LEVEL_DRIVE);
    let mut m = c.manager(true).await;
    m.eject_pass_at(0).await.unwrap();
    c.servers[1].3.store(100, Ordering::SeqCst);
    m.eject_pass_at(10).await.unwrap();
    let r = m.eject_pass_at(20).await.unwrap();
    assert!(r.faulty.iter().any(|(id, _)| *id == 1) && r.ejected.is_none(), "{r:?}");
    assert!(r.deferred.as_deref().is_some_and(|d| d.contains("below LEVEL_DRIVE")), "{r:?}");
    let nodes = meta.config().await.unwrap().nodes;
    assert!(nodes.iter().all(|n| n.drive.is_none() && !n.draining && n.eject.is_none()), "{nodes:?}");
}
