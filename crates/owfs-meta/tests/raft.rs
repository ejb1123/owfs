//! Raft replication of the metadata service: 3 in-process servers talking
//! real HTTP, each with its own journal device.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_meta::fs::{FsError, Layout, Op, MAX_LEVEL, ROOT};
use owfs_meta::raft::{AppendReq, Entry, RaftConfig, Role};
use owfs_meta::{MetaError, MetaService};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::task::JoinHandle;

const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };

fn cfg(id: u32, peers: &[String]) -> RaftConfig {
    let mut c = RaftConfig::cluster(id, peers.to_vec());
    c.election_timeout = (Duration::from_millis(150), Duration::from_millis(300));
    c.heartbeat = Duration::from_millis(40);
    c.compact_after = COMPACT_AFTER.load(std::sync::atomic::Ordering::Relaxed);
    c
}

static COMPACT_AFTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(50_000);

struct Node {
    svc: Option<Arc<MetaService>>,
    server: Option<JoinHandle<()>>,
    listener_addr: String,
    dev: PathBuf,
    /// Cluster feature level this node's "binary" supports.
    max_level: u32,
}

struct Cluster {
    _dir: TempDir,
    peers: Vec<String>,
    nodes: Vec<Node>,
}

impl Cluster {
    async fn start(n: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut listeners = Vec::new();
        for _ in 0..n {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let peers: Vec<String> = listeners.iter().map(|l| format!("http://{}", l.local_addr().unwrap())).collect();
        let mut nodes = Vec::new();
        for (i, l) in listeners.into_iter().enumerate() {
            let dev = dir.path().join(format!("meta{i}.img"));
            drop(FileDevice::create_image(&dev, 16 << 20).unwrap());
            let mut node = Node { svc: None, server: None, listener_addr: peers[i].clone(), dev, max_level: MAX_LEVEL };
            node.boot(i as u32, &peers, Some(l), true).await;
            nodes.push(node);
        }
        Self { _dir: dir, peers, nodes }
    }

    async fn wait_leader(&self) -> usize {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let leaders: Vec<usize> = (0..self.nodes.len())
                .filter(|&i| self.nodes[i].svc.as_ref().is_some_and(|s| s.status().role == Role::Leader))
                .collect();
            // A leader that can also serve reads (heard from a majority).
            if let [l] = leaders[..] {
                if self.svc(l).config().await.is_ok() {
                    return l;
                }
            }
            assert!(Instant::now() < deadline, "no single leader elected: {leaders:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn svc(&self, i: usize) -> &Arc<MetaService> {
        self.nodes[i].svc.as_ref().unwrap()
    }

    async fn kill(&mut self, i: usize) {
        self.nodes[i].kill().await;
    }

    async fn restart(&mut self, i: usize) {
        let peers = self.peers.clone();
        self.nodes[i].boot(i as u32, &peers, None, false).await;
    }

    /// Wait until every live node has applied the same prefix as `leader`.
    async fn wait_converged(&self, leader: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let want = self.svc(leader).status().commit;
            let done = self.nodes.iter().filter_map(|n| n.svc.as_ref()).all(|s| s.status().applied >= want);
            if done {
                return;
            }
            assert!(Instant::now() < deadline, "followers didn't catch up");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Node {
    async fn boot(&mut self, id: u32, peers: &[String], listener: Option<tokio::net::TcpListener>, format: bool) {
        self.try_boot(id, peers, listener, format).await.unwrap()
    }

    async fn try_boot(
        &mut self,
        id: u32,
        peers: &[String],
        listener: Option<tokio::net::TcpListener>,
        format: bool,
    ) -> Result<(), MetaError> {
        let io = IoEngine::start(FileDevice::open_with_wait(&self.dev, Duration::from_secs(5)).unwrap(), IoOptions::default()).unwrap();
        let mut cfg = cfg(id, peers);
        cfg.max_level = self.max_level;
        let svc = MetaService::start(io, L, cfg, format).await?;
        let listener = match listener {
            Some(l) => l,
            None => tokio::net::TcpListener::bind(self.listener_addr.trim_start_matches("http://")).await.unwrap(),
        };
        let router = owfs_meta::router(svc.clone());
        self.server = Some(tokio::spawn(async move { axum::serve(listener, router).await.unwrap() }));
        self.svc = Some(svc);
        Ok(())
    }

    async fn kill(&mut self) {
        if let Some(h) = self.server.take() {
            h.abort();
            let _ = h.await;
        }
        self.svc = None;
        tokio::time::sleep(Duration::from_millis(50)).await; // let tasks drop their refs
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn elects_a_leader_and_replicates_identically() {
    let c = Cluster::start(3).await;
    let l = c.wait_leader().await;
    let leader = c.svc(l);

    // Followers redirect to the leader.
    let f = (l + 1) % 3;
    match c.svc(f).create(ROOT, "x", 0o644).await {
        Err(MetaError::NotLeader(Some(url))) => assert_eq!(url, c.peers[l]),
        other => panic!("follower should redirect, got {other:?}"),
    }

    let home = leader.mkdir(ROOT, "home", 0o755).await.unwrap().inode.unwrap().ino;
    for i in 0..20 {
        leader.create(home, &format!("f{i}"), 0o644).await.unwrap();
    }
    leader.add_node("http://cs0").await.unwrap();
    assert!(matches!(leader.create(home, "f3", 0o644).await, Err(MetaError::Fs(FsError::Exists))));

    c.wait_converged(l).await;
    let want = leader.dump().await;
    for i in 0..3 {
        assert_eq!(c.svc(i).dump().await, want, "replica {i} diverged");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_failover_keeps_committed_data_and_old_leader_catches_up() {
    let mut c = Cluster::start(3).await;
    let l1 = c.wait_leader().await;
    for i in 0..10 {
        c.svc(l1).create(ROOT, &format!("before{i}"), 0o644).await.unwrap();
    }

    c.kill(l1).await;
    let l2 = c.wait_leader().await;
    assert_ne!(l1, l2);
    let names: Vec<String> = c.svc(l2).readdir(ROOT).await.unwrap().into_iter().map(|e| e.name).collect();
    assert_eq!(names.len(), 10, "every acknowledged create survives the leader's death");
    for i in 0..10 {
        c.svc(l2).create(ROOT, &format!("after{i}"), 0o644).await.unwrap();
    }

    // The old leader comes back from its journal and catches up.
    c.restart(l1).await;
    c.wait_converged(l2).await;
    assert_eq!(c.svc(l1).dump().await, c.svc(l2).dump().await);
    assert_eq!(c.svc(l1).status().role, Role::Follower);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_majority_no_writes() {
    let mut c = Cluster::start(3).await;
    let l = c.wait_leader().await;
    c.svc(l).create(ROOT, "ok", 0o644).await.unwrap();
    let survivor = l; // keep the leader, kill both followers
    for i in 0..3 {
        if i != survivor {
            c.kill(i).await;
        }
    }
    // It must step down (can't reach a majority) and refuse writes promptly
    // rather than acknowledging something that can never commit.
    let t = Instant::now();
    loop {
        match c.svc(survivor).create(ROOT, "lost", 0o644).await {
            Err(MetaError::NotLeader(_)) => break,
            Ok(_) => panic!("write acknowledged without a majority"),
            Err(e) => panic!("unexpected {e}"),
        }
    }
    assert!(t.elapsed() < Duration::from_secs(16));
    assert!(matches!(c.svc(survivor).config().await, Err(MetaError::NotLeader(_))), "no stale reads either");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_discards_conflicting_entries_durably() {
    // One server whose peers are unreachable stays a follower; drive its
    // AppendEntries by hand (terms far above its own election attempts).
    let dir = tempfile::tempdir().unwrap();
    let dev = dir.path().join("m.img");
    drop(FileDevice::create_image(&dev, 16 << 20).unwrap());
    let peers = vec!["http://127.0.0.1:9".to_string(), "http://127.0.0.1:1".into(), "http://127.0.0.1:2".into()];
    async fn open(dev: &std::path::Path, peers: &[String], format: bool) -> Arc<MetaService> {
        let io = IoEngine::start(FileDevice::open(dev).unwrap(), IoOptions::default()).unwrap();
        MetaService::start(io, L, cfg(0, peers), format).await.unwrap()
    }
    let mk = |name: &str, term| Entry {
        term,
        op: Op::Mkdir { parent: ROOT, name: name.into(), ino: 0, mode: 0o755, now: 1 },
    };
    let append = |term, prev_index, prev_term, entries, leader_commit| AppendReq {
        term,
        leader: 1,
        prev_index,
        prev_term,
        entries,
        leader_commit,
    };

    let s = open(&dev, &peers, true).await;
    // Old leader (term 1000) got a, b, c onto this follower; only `a` committed.
    let r = s.handle_append(append(1000, 0, 0, vec![mk("a", 1000), mk("b", 1000), mk("c", 1000)], 1)).await;
    assert!(r.success);
    // New leader (term 1001) never had b, c: it overwrites from index 2.
    let r = s.handle_append(append(1001, 1, 1000, vec![mk("d", 1001)], 2)).await;
    assert!(r.success && r.index == 2);
    let st = s.status();
    assert_eq!((st.last_index, st.commit, st.applied), (2, 2, 2));
    // A mismatched prev entry is refused with a retry hint.
    let r = s.handle_append(append(1001, 2, 999, vec![], 2)).await;
    assert!(!r.success);
    drop(s);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // After a restart the discarded entries stay gone; the commit hint is
    // a lower bound, the leader re-confirms the rest.
    let s = open(&dev, &peers, false).await;
    assert_eq!(s.status().last_index, 2);
    let r = s.handle_append(append(1002, 2, 1001, vec![], 2)).await;
    assert!(r.success);
    let names = s.dump().await;
    assert!(names.contains("\"a\"") && names.contains("\"d\""), "{names}");
    assert!(!names.contains("\"b\"") && !names.contains("\"c\""), "discarded entries came back: {names}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_follower_catches_up_from_a_snapshot() {
    // Compact aggressively. (Global knob: this is the only test that sets
    // it, and each test binary runs its tests in one process, so other
    // tests pick it up too, which only exercises compaction more.)
    COMPACT_AFTER.store(30, std::sync::atomic::Ordering::Relaxed);
    let mut c = Cluster::start(3).await;
    let l = c.wait_leader().await;
    let lagger = (l + 1) % 3;
    c.kill(lagger).await;

    for i in 0..150 {
        c.svc(l).create(ROOT, &format!("f{i}"), 0o644).await.unwrap();
    }
    let st = c.svc(l).status();
    assert!(st.snapshot_index > 60, "leader compacted its log: {st:?}");

    // The follower's log ends long before the leader's snapshot: the
    // entries it needs are gone, so it must be sent the snapshot.
    c.restart(lagger).await;
    c.wait_converged(l).await;
    assert_eq!(c.svc(lagger).dump().await, c.svc(l).dump().await);
    assert!(c.svc(lagger).status().snapshot_index > 0, "follower installed a snapshot");

    // And it keeps replicating normally afterwards.
    c.svc(l).create(ROOT, "after", 0o644).await.unwrap();
    c.wait_converged(l).await;
    assert_eq!(c.svc(lagger).dump().await, c.svc(l).dump().await);
}

/// Rolling upgrade: the cluster feature level only goes up once every
/// metadata server supports it, and a server too old for the level the
/// cluster reached refuses to start instead of misreading the log.
/// Servers built with `MAX_LEVEL` play "old"; `NEW` plays the next release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn feature_level_waits_for_every_server() {
    const OLD: u32 = MAX_LEVEL;
    const NEW: u32 = MAX_LEVEL + 1;
    let mut c = Cluster::start(3).await;
    let l = c.wait_leader().await;
    let info = c.svc(l).level_info().await.unwrap();
    assert_eq!(info.level, 1, "a cluster started without --format logic stays at level 1");
    assert!(info.servers.iter().all(|s| s.max_level == Some(OLD)), "{info:?}");
    // Every server supports OLD: raising to it works.
    assert_eq!(c.svc(l).raise_level(None).await.unwrap().level, OLD);

    // "Upgrade" two servers to the next release.
    let new = (0..3).filter(|&i| i != l).collect::<Vec<_>>();
    for &i in &new {
        c.kill(i).await;
        c.nodes[i].max_level = NEW;
        c.restart(i).await;
    }
    let l = c.wait_leader().await;
    let old = (0..3).find(|&i| c.nodes[i].max_level == OLD).unwrap();
    // One server is still old: raising is refused; by default nothing changes.
    match c.svc(l).raise_level(Some(NEW)).await {
        Err(MetaError::Upgrade(m)) => assert!(m.contains(&format!("supports only {OLD}")), "{m}"),
        other => panic!("expected refusal, got {other:?}"),
    }
    assert_eq!(c.svc(l).raise_level(None).await.unwrap().level, OLD);

    // The old server is down: refused too (can't prove it's upgraded).
    c.kill(old).await;
    c.nodes[old].max_level = NEW;
    let l = c.wait_leader().await;
    match c.svc(l).raise_level(Some(NEW)).await {
        Err(MetaError::Upgrade(m)) => assert!(m.contains("unreachable"), "{m}"),
        other => panic!("expected refusal, got {other:?}"),
    }

    // All upgraded: the level goes up and replicates.
    c.restart(old).await;
    let l = c.wait_leader().await;
    assert_eq!(c.svc(l).raise_level(None).await.unwrap().level, NEW);
    c.wait_converged(l).await;
    for i in 0..3 {
        assert_eq!(c.svc(i).fs_level().await, NEW, "server {i}");
    }
    // Writes still work at the new level.
    c.svc(l).mkdir(ROOT, "after-upgrade", 0o755).await.unwrap();

    // Downgrading one server's binary: it refuses to start, or halts as soon
    // as it reaches the raise in the log; it never applies past it.
    let f = (l + 1) % 3;
    c.kill(f).await;
    c.nodes[f].max_level = OLD;
    let peers = c.peers.clone();
    match c.nodes[f].try_boot(f as u32, &peers, None, false).await {
        Err(MetaError::Upgrade(m)) => assert!(m.contains(&format!("supports up to {OLD}")), "{m}"),
        Err(e) => panic!("unexpected error {e}"),
        Ok(()) => {
            let deadline = Instant::now() + Duration::from_secs(10);
            while c.svc(f).halted().is_none() {
                assert!(Instant::now() < deadline, "an old binary must not run on upgraded metadata");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(c.svc(f).halted().unwrap().contains(&format!("supports up to {OLD}")));
            assert_eq!(c.svc(f).fs_level().await, OLD, "must not apply the raise");
            assert!(matches!(c.svc(f).config().await, Err(MetaError::Upgrade(_))));
            // The other two keep the cluster running.
            let l = c.wait_leader().await;
            assert_ne!(l, f);
            c.svc(l).mkdir(ROOT, "still-writable", 0o755).await.unwrap();
        }
    }
}

/// Features gated on a level are refused until the cluster reaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ops_above_the_cluster_level_are_refused() {
    let c = Cluster::start(3).await;
    let l = c.wait_leader().await;
    c.svc(l).add_node("http://cs0").await.unwrap();
    // Level 1: failure domains (level 2) aren't available yet.
    assert!(matches!(c.svc(l).set_node_domain(0, "rack-a").await, Err(MetaError::Fs(FsError::NotSupported))));
    c.svc(l).raise_level(None).await.unwrap();
    c.svc(l).set_node_domain(0, "rack-a").await.unwrap();
    assert_eq!(c.svc(l).config().await.unwrap().nodes[0].domain, "rack-a");
}
