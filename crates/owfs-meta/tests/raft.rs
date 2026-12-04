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
    /// Started with --join (empty configuration, waits to be added).
    join: bool,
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
            let mut node = Node { svc: None, server: None, listener_addr: peers[i].clone(), dev, max_level: MAX_LEVEL, join: false };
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

    /// Start a new, empty server that waits to be added (`--join`).
    async fn spawn_joiner(&mut self) -> usize {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", l.local_addr().unwrap());
        let dev = self._dir.path().join(format!("meta{}.img", self.nodes.len()));
        drop(FileDevice::create_image(&dev, 16 << 20).unwrap());
        let mut node = Node { svc: None, server: None, listener_addr: url, dev, max_level: MAX_LEVEL, join: true };
        let peers = self.peers.clone();
        node.boot(0, &peers, Some(l), true).await;
        self.nodes.push(node);
        self.nodes.len() - 1
    }

    fn url(&self, i: usize) -> String {
        self.nodes[i].listener_addr.clone()
    }

    /// Index of the node serving `url`.
    fn index_of(&self, url: &str) -> usize {
        self.nodes.iter().position(|n| n.listener_addr == url).unwrap()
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
        if self.join {
            cfg.peers.clear();
            cfg.join = true;
            cfg.url = Some(self.listener_addr.clone());
        }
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
        leader_url: None,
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

fn voters(info: &owfs_meta::raft::MembersInfo) -> Vec<String> {
    let mut v: Vec<String> = info.members.iter().filter(|m| m.voter).map(|m| m.url.clone()).collect();
    v.sort();
    v
}

/// Membership changes need their feature level.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn membership_changes_need_their_level() {
    let mut c = Cluster::start(3).await;
    let l = c.wait_leader().await;
    let j = c.spawn_joiner().await;
    let url = c.url(j);
    assert!(matches!(c.svc(l).add_member(&url, false).await, Err(MetaError::Fs(FsError::NotSupported))));
    c.svc(l).raise_level(None).await.unwrap();
    c.svc(l).add_member(&url, false).await.unwrap();
}

/// Grow a 3-server group to 4 and 5 online, replace servers, shrink back,
/// with writes going on throughout; the configuration survives restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servers_are_added_and_removed_online() {
    let mut c = Cluster::start(3).await;
    let l = c.wait_leader().await;
    c.svc(l).raise_level(None).await.unwrap();

    // Writes keep flowing while the configuration changes.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let urls = c.peers.join(",");
        let stop = stop.clone();
        tokio::spawn(async move {
            let http = owfs_auth::http_builder().build().unwrap(); // carries the client feature header
            let mut n = 0u32;
            let mut urls: Vec<String> = urls.split(',').map(String::from).collect();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                for u in urls.clone() {
                    let r = http
                        .post(format!("{u}/mkdir"))
                        .json(&owfs_meta::NameReq { parent: ROOT, name: format!("w{n}"), mode: 0o755, layout: None })
                        .timeout(Duration::from_secs(5))
                        .send()
                        .await;
                    if let Ok(r) = r {
                        if r.status().is_success() {
                            n += 1;
                            break;
                        }
                        if let Ok(b) = r.json::<owfs_meta::ErrorBody>().await {
                            if let Some(l) = b.leader {
                                if !urls.contains(&l) {
                                    urls.push(l);
                                }
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            n
        })
    };

    // Add two servers: learner, catch up, voter.
    let a = c.spawn_joiner().await;
    let b = c.spawn_joiner().await;
    for j in [a, b] {
        let l = c.wait_leader().await;
        let info = c.svc(l).add_member(&c.url(j), false).await.unwrap();
        assert!(info.members.iter().any(|m| m.url == c.url(j) && m.voter), "{info:?}");
    }
    let l = c.wait_leader().await;
    assert_eq!(voters(&c.svc(l).members()).len(), 5);

    // Remove two of the original servers, one of them the leader itself.
    let follower = (0..3).find(|&i| i != l).unwrap();
    let fid = c.svc(l).members().members.iter().find(|m| m.url == c.url(follower)).unwrap().id;
    c.svc(l).remove_member(fid).await.unwrap();
    c.kill(follower).await;
    let lid = c.svc(l).members().members.iter().find(|m| m.url == c.url(l)).unwrap().id;
    c.svc(l).remove_member(lid).await.unwrap();
    // The old leader steps down once its removal commits; someone else leads.
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.svc(l).status().role == Role::Leader {
        assert!(Instant::now() < deadline, "removed leader kept leading");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    c.kill(l).await;
    let l2 = c.wait_leader().await;
    assert_ne!(l2, l);
    let info = c.svc(l2).members();
    assert_eq!(voters(&info).len(), 3, "{info:?}");
    assert!(!voters(&info).contains(&c.url(l)) && !voters(&info).contains(&c.url(follower)));

    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let written = writer.await.unwrap();
    assert!(written > 10, "writes went on during the changes: {written}");
    c.svc(l2).mkdir(ROOT, "after", 0o755).await.unwrap();
    c.wait_converged(l2).await;
    let live: Vec<usize> = (0..c.nodes.len()).filter(|&i| c.nodes[i].svc.is_some()).collect();
    assert_eq!(live.len(), 3);
    let want = c.svc(l2).dump().await;
    for &i in &live {
        assert_eq!(c.svc(i).dump().await, want, "server {i} diverged");
    }
    // No acknowledged write was lost.
    let names = c.svc(l2).readdir(ROOT).await.unwrap();
    assert!(names.len() as u32 >= written + 1);

    // Restart every live server: the configuration comes from the journal
    // (bootstrap servers' --peer lists are stale now).
    for &i in &live {
        c.kill(i).await;
    }
    for &i in &live {
        c.restart(i).await;
    }
    let l3 = c.wait_leader().await;
    assert_eq!(voters(&c.svc(l3).members()), voters(&info));
    c.svc(l3).mkdir(ROOT, "after-restart", 0o755).await.unwrap();
}

/// A new member far behind a compacted log gets the snapshot, which carries
/// the configuration; leadership can be handed over on request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joining_from_a_snapshot_and_leadership_transfer() {
    COMPACT_AFTER.store(30, std::sync::atomic::Ordering::Relaxed);
    let mut c = Cluster::start(3).await;
    let l = c.wait_leader().await;
    c.svc(l).raise_level(None).await.unwrap();
    for i in 0..100 {
        c.svc(l).create(ROOT, &format!("f{i}"), 0o644).await.unwrap();
    }
    assert!(c.svc(l).status().snapshot_index > 30);
    let j = c.spawn_joiner().await;
    c.svc(l).add_member(&c.url(j), false).await.unwrap();
    c.wait_converged(l).await;
    assert_eq!(c.svc(j).dump().await, c.svc(l).dump().await);
    assert!(c.svc(j).status().snapshot_index > 0, "joined through a snapshot");
    assert_eq!(voters(&c.svc(j).members()).len(), 4, "the joiner knows the configuration");

    // Hand leadership to the new server.
    let jid = c.svc(l).members().members.iter().find(|m| m.url == c.url(j)).unwrap().id;
    c.svc(l).transfer_leadership(Some(jid)).await.unwrap();
    let l2 = c.wait_leader().await;
    assert_eq!(l2, j);
    c.svc(j).create(ROOT, "from-new-leader", 0o644).await.unwrap();

    // Restart the joined server: its configuration comes from the journal.
    c.kill(j).await;
    let l3 = c.wait_leader().await;
    c.svc(l3).create(ROOT, "meanwhile", 0o644).await.unwrap();
    let peers = c.peers.clone();
    c.nodes[j].boot(0, &peers, None, false).await;
    c.wait_converged(l3).await;
    assert_eq!(c.svc(j).dump().await, c.svc(l3).dump().await);
    let _ = c.index_of(&c.url(j));
}

/// A standalone server becomes a replicated group by adding members.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standalone_grows_into_a_group() {
    let dir = tempfile::tempdir().unwrap();
    let l0 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url0 = format!("http://{}", l0.local_addr().unwrap());
    let dev = dir.path().join("s.img");
    drop(FileDevice::create_image(&dev, 16 << 20).unwrap());
    let mut solo = Node { svc: None, server: None, listener_addr: url0.clone(), dev, max_level: MAX_LEVEL, join: false };
    // Standalone, but with its own URL so it can be named in a configuration.
    {
        let io = IoEngine::start(FileDevice::open(&solo.dev).unwrap(), IoOptions::default()).unwrap();
        let mut cfg = cfg(0, &[]);
        cfg.url = Some(url0.clone());
        let svc = MetaService::start(io, L, cfg, true).await.unwrap();
        let router = owfs_meta::router(svc.clone());
        solo.server = Some(tokio::spawn(async move { axum::serve(l0, router).await.unwrap() }));
        solo.svc = Some(svc);
    }
    let s = solo.svc.clone().unwrap();
    s.raise_level(None).await.unwrap();
    s.mkdir(ROOT, "before", 0o755).await.unwrap();
    let mut c = Cluster { _dir: dir, peers: vec![], nodes: vec![solo] };
    let a = c.spawn_joiner().await;
    let b = c.spawn_joiner().await;
    s.add_member(&c.url(a), false).await.unwrap();
    s.add_member(&c.url(b), false).await.unwrap();
    assert_eq!(voters(&s.members()).len(), 3);
    s.mkdir(ROOT, "after", 0o755).await.unwrap();
    c.wait_converged(0).await;
    assert_eq!(c.svc(a).dump().await, s.dump().await);
    // It survives losing the original server now. (Drop our handle too:
    // a live service keeps heartbeating the others even without a listener.)
    drop(s);
    c.kill(0).await;
    let l = c.wait_leader().await;
    c.svc(l).mkdir(ROOT, "failover", 0o755).await.unwrap();
}
