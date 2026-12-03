//! Sharded metadata end to end: three in-process metadata servers (real
//! HTTP, each hosting the root group and a second group), buckets moved
//! between groups under a namespace, and `MetaClient` routing every call to
//! the right group. See docs/design-metashard.md.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_client::meta::MetaClient;
use owfs_client::ClientError;
use owfs_meta::fs::{FsError, Kind, Layout, StripeWrite, ROOT};
use owfs_meta::node::{node_router, MetaNode, NodeConfig};
use owfs_meta::raft::RaftConfig;
use owfs_meta::shard::{bucket_of, Buckets, GroupId, NBUCKETS};
use owfs_meta::{CloneReq, CommitReq, MetaService, SetAttrReq};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };

struct Server {
    url: String,
    dev: std::path::PathBuf,
    groups: std::path::PathBuf,
    node: Option<Arc<MetaNode>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

struct Cluster {
    _dir: TempDir,
    peers: Vec<String>,
    servers: Vec<Server>,
}

fn raft_cfg(id: u32, peers: &[String]) -> RaftConfig {
    let mut c = RaftConfig::cluster(id, peers.to_vec());
    c.election_timeout = (Duration::from_millis(150), Duration::from_millis(300));
    c.heartbeat = Duration::from_millis(40);
    c
}

impl Cluster {
    async fn start(n: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut listeners = Vec::new();
        for _ in 0..n {
            listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let peers: Vec<String> = listeners.iter().map(|l| format!("http://{}", l.local_addr().unwrap())).collect();
        let mut c = Cluster { _dir: dir, peers: peers.clone(), servers: vec![] };
        for (i, l) in listeners.into_iter().enumerate() {
            let dev = c._dir.path().join(format!("meta{i}.img"));
            drop(FileDevice::create_image(&dev, 32 << 20).unwrap());
            let groups = c._dir.path().join(format!("groups{i}"));
            let mut s = Server { url: peers[i].clone(), dev, groups, node: None, task: None };
            s.boot(i as u32, &peers, Some(l), true).await;
            c.servers.push(s);
        }
        c
    }

    fn client(&self) -> MetaClient {
        MetaClient::new(&self.peers.join(",")).unwrap()
    }
}

impl Server {
    async fn boot(&mut self, id: u32, peers: &[String], l: Option<tokio::net::TcpListener>, format: bool) {
        let io = IoEngine::start(FileDevice::open_with_wait(&self.dev, Duration::from_secs(5)).unwrap(), IoOptions::default()).unwrap();
        let raft = raft_cfg(id, peers);
        let root = MetaService::start(io, L, raft.clone(), format).await.unwrap();
        let node = MetaNode::start(
            root,
            NodeConfig {
                url: self.url.clone(),
                group_dir: self.groups.clone(),
                group_size: 32 << 20,
                layout: L,
                io: IoOptions::default(),
                raft,
                tick: Duration::from_millis(50),
            },
        );
        let l = match l {
            Some(l) => l,
            None => tokio::net::TcpListener::bind(self.url.trim_start_matches("http://")).await.unwrap(),
        };
        let router = node_router(node.clone());
        self.task = Some(tokio::spawn(async move { axum::serve(l, router).await.unwrap() }));
        self.node = Some(node);
    }

    async fn kill(&mut self) {
        if let Some(t) = self.task.take() {
            t.abort();
            let _ = t.await;
        }
        if let Some(n) = self.node.take() {
            n.stop();
            // Wait for the hosting loop to let go, so no replica of this
            // "process" keeps running against the journals we reopen.
            let deadline = Instant::now() + Duration::from_secs(30);
            while Arc::strong_count(&n) > 1 {
                assert!(Instant::now() < deadline, "node still referenced");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn eventually<F, Fut>(what: &str, secs: u64, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !f().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Everything reachable from ROOT: path -> (ino, kind, size, stripes).
async fn walk(m: &MetaClient) -> BTreeMap<String, (u64, Kind, u64, usize)> {
    let mut out = BTreeMap::new();
    let mut todo = vec![(ROOT, String::new())];
    while let Some((d, path)) = todo.pop() {
        for e in m.readdir(d).await.unwrap() {
            let p = format!("{path}/{}", e.name);
            let i = m.lookup(d, &e.name).await.unwrap();
            assert_eq!(i.ino, e.ino);
            assert_eq!(i.kind, e.kind, "{p}: readdir kind matches the inode");
            let stripes = if i.kind == Kind::File { m.stripes(i.ino).await.unwrap().len() } else { 0 };
            out.insert(p.clone(), (i.ino, i.kind, i.size, stripes));
            if i.kind == Kind::Dir {
                todo.push((i.ino, p));
            }
        }
    }
    out
}

async fn moves_done(m: &MetaClient) -> bool {
    m.routing().await.is_ok_and(|r| r.moves.is_empty())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn buckets_move_between_groups_and_clients_follow() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_env("OWFS_TEST_LOG").unwrap_or_else(|_| "warn".into()))
        .with_test_writer()
        .try_init();
    let mut c = Cluster::start(3).await;
    let m = c.client();
    eventually("a root leader", 10, || async { m.config().await.is_ok() }).await;
    for i in 0..6 {
        m.add_node(&format!("http://cs{i}")).await.unwrap();
    }
    m.raise_level(None).await.unwrap();

    // A namespace with stripes, snapshots and clones.
    for d in 0..8 {
        let dir = m.mkdir(ROOT, &format!("d{d}"), 0o755).await.unwrap().inode.unwrap().ino;
        for f in 0..12 {
            let ino = m.create(dir, &format!("f{f}"), 0o644).await.unwrap().inode.unwrap().ino;
            if f % 4 == 0 {
                m.setattr(SetAttrReq { ino, size: Some(1 << 20), ..Default::default() }).await.unwrap();
                let w = StripeWrite { stripe: 0, version: 10 + f, nodes: (0..6).collect() };
                m.commit(CommitReq { ino, stripes: vec![w], size: None, wal: None, fence: None }).await.unwrap();
            }
        }
        let f0 = m.lookup(dir, "f0").await.unwrap().ino;
        m.snapshot(f0, "s").await.unwrap();
        m.clone_file(CloneReq { src: f0, snapshot: "s".into(), parent: dir, name: "c".into(), mode: 0o600 }).await.unwrap();
    }
    let before = walk(&m).await;
    let stripes_before = m.all_stripes().await.unwrap().len();
    assert!(m.routing().await.unwrap().single_group());

    // A second group on all three servers.
    let g: GroupId = m.group_create(&c.peers).await.unwrap();
    eventually("group 1 elects a leader", 20, || async { m.group_members_of(g).await.is_ok_and(|i| i.leader.is_some()) }).await;

    // Move the even buckets of filesystem 0 there.
    let evens = Buckets::Some((0..NBUCKETS as u16).filter(|b| b % 2 == 0).collect());
    let ids = m.move_buckets(0, evens.clone(), g).await.unwrap();
    assert!(!ids.is_empty());
    eventually("the move to finish", 30, || async { moves_done(&m).await }).await;
    let map = m.routing().await.unwrap();
    assert!(!map.single_group());
    assert_eq!(map.group_of(2), g, "bucket 2 moved");
    assert_eq!(map.group_of(ROOT), 0, "ROOT (bucket 1) stayed");

    // Same namespace, now spread over two groups.
    let after = walk(&m).await;
    assert_eq!(after, before);
    assert_eq!(m.all_stripes().await.unwrap().len(), stripes_before, "scans cover every group");
    let moved = before.values().filter(|v| bucket_of(v.0) % 2 == 0).count();
    assert!(moved > 10 && moved < before.len(), "some inodes moved: {moved}");

    // Writes keep working on both sides, including new files.
    for d in 0..8 {
        let dir = m.lookup(ROOT, &format!("d{d}")).await.unwrap().ino;
        let ino = m.create(dir, "new", 0o644).await.unwrap().inode.unwrap().ino;
        m.setattr(SetAttrReq { ino, size: Some(4096), ..Default::default() }).await.unwrap();
        assert_eq!(m.lookup(dir, "new").await.unwrap().size, 4096);
        // A file in the directory's own group can go.
        m.unlink(dir, "new").await.unwrap();
    }

    // Ops whose keys span groups run as transactions through the root.
    let d0 = m.lookup(ROOT, "d0").await.unwrap().ino;
    let d1 = m.lookup(ROOT, "d1").await.unwrap().ino;
    let mut cross_file = None;
    for f in 4..12 {
        let i = m.lookup(d0, &format!("f{f}")).await.unwrap().ino;
        if map.group_of(i) != map.group_of(d0) {
            cross_file = Some((f, i));
            break;
        }
    }
    let (f, fino) = cross_file.expect("some file of d0 lives in the other group");
    // Unlink: entry in one group, inode in the other.
    m.unlink(d0, &format!("f{f}")).await.unwrap();
    assert!(matches!(m.lookup(d0, &format!("f{f}")).await, Err(ClientError::Fs(FsError::NotFound))));
    assert!(matches!(m.inode(fino).await, Err(ClientError::Fs(FsError::NotFound))));
    // Rename between directories in different groups, replacing a file.
    let g0 = map.group_of(d0);
    let mut far = None;
    for d in 1..8 {
        let di = m.lookup(ROOT, &format!("d{d}")).await.unwrap().ino;
        if map.group_of(di) != g0 {
            far = Some(di);
            break;
        }
    }
    let far = far.unwrap_or(d1);
    let f2 = m.lookup(d0, "f2").await.unwrap().ino;
    m.rename(d0, "f2", far, "f3").await.unwrap();
    assert_eq!(m.lookup(far, "f3").await.unwrap().ino, f2, "moved and replaced the old f3");
    assert!(m.lookup(d0, "f2").await.is_err());
    // Directory moves (cycle-checked by the coordinator).
    m.rename(ROOT, "d1", d0, "inner").await.unwrap();
    assert_eq!(m.inode(d1).await.unwrap().parent, d0);
    assert!(matches!(m.rename(ROOT, "d0", d1, "loop").await, Err(ClientError::Fs(FsError::Invalid))), "no cycles");
    m.rename(d0, "inner", ROOT, "d1").await.unwrap();
    // New directories in a split filesystem spread by hash.
    let mut groups_used = std::collections::BTreeSet::new();
    for k in 0..16 {
        let ino = m.mkdir(d0, &format!("sub{k}"), 0o755).await.unwrap().inode.unwrap().ino;
        groups_used.insert(map.group_of(ino));
        assert_eq!(m.inode(ino).await.unwrap().parent, d0);
        let fi = m.create(ino, "x", 0o644).await.unwrap().inode.unwrap().ino;
        assert_eq!(map.group_of(fi), map.group_of(ino), "files go with their directory");
    }
    assert_eq!(groups_used.len(), 2, "directories spread over both groups");
    assert_eq!(m.inode(d0).await.unwrap().nlink, 2 + 16, "nlink counts remote subdirectories");
    // Rmdir of a remote, non-empty then empty directory.
    for k in 0..16 {
        let sub = m.lookup(d0, &format!("sub{k}")).await.unwrap().ino;
        let r = m.rmdir(d0, &format!("sub{k}")).await;
        assert!(matches!(r, Err(ClientError::Fs(FsError::NotEmpty))), "sub{k} (group {}): {r:?}", map.group_of(sub));
        m.unlink(sub, "x").await.unwrap();
        m.rmdir(d0, &format!("sub{k}")).await.unwrap();
    }
    assert_eq!(m.inode(d0).await.unwrap().nlink, 2);
    // Clone into a directory of the other group.
    let f0 = m.lookup(d0, "f0").await.unwrap().ino;
    let cl = m.clone_file(CloneReq { src: f0, snapshot: "s".into(), parent: far, name: "xclone".into(), mode: 0o600 }).await.unwrap();
    let cl = cl.inode.unwrap();
    assert_eq!(bucket_of(cl.ino), bucket_of(f0), "clones live in their source's bucket");
    assert_eq!(m.stripes(cl.ino).await.unwrap().len(), 1);
    m.unlink(far, "xclone").await.unwrap();
    let after = walk(&m).await;

    // Restart every server: groups come back from their journals.
    for s in c.servers.iter_mut() {
        s.kill().await;
    }
    let peers = c.peers.clone();
    for (i, s) in c.servers.iter_mut().enumerate() {
        s.boot(i as u32, &peers, None, false).await;
    }
    let m = c.client();
    eventually("the cluster back", 20, || async { walk_ok(&m).await }).await;
    assert_eq!(walk(&m).await, after);

    // And everything moves back.
    m.move_buckets(0, Buckets::All, 0).await.unwrap();
    eventually("the move back", 30, || async { moves_done(&m).await }).await;
    assert!(m.routing().await.unwrap().single_group() || m.routing().await.unwrap().splits.is_empty());
    assert_eq!(walk(&m).await, after);
}

async fn walk_ok(m: &MetaClient) -> bool {
    let fut = async {
        let mut todo = vec![ROOT];
        while let Some(d) = todo.pop() {
            let es = m.readdir(d).await.map_err(|e| format!("readdir {d}: {e}"))?;
            for e in es {
                if e.kind == Kind::Dir {
                    todo.push(e.ino);
                }
                m.lookup(d, &e.name).await.map_err(|x| format!("lookup {d}/{}: {x}", e.name))?;
            }
        }
        Ok::<(), String>(())
    };
    match tokio::time::timeout(Duration::from_secs(5), fut).await {
        Ok(Ok(())) => true,
        Ok(Err(e)) => {
            eprintln!("walk: {e}");
            false
        }
        Err(_) => {
            eprintln!("walk: timed out");
            false
        }
    }
}

/// W6 measurement (run alone: `scripts/remote.sh bench 'cargo test --release
/// -p owfs-client --test metashard bench_groups -- --ignored --nocapture'`):
/// metadata creates+setattrs per second with everything in one group vs.
/// spread over three groups, 64 clients in parallel, same 3 servers.
#[tokio::test(flavor = "multi_thread", worker_threads = 16)]
#[ignore]
async fn bench_groups() {
    let c = Cluster::start(3).await;
    let m = c.client();
    eventually("a root leader", 10, || async { m.config().await.is_ok() }).await;
    m.raise_level(None).await.unwrap();
    let dirs: Vec<u64> = futures::future::join_all((0..64).map(|d| {
        let m = m.clone();
        async move { m.mkdir(ROOT, &format!("b{d}"), 0o755).await.unwrap().inode.unwrap().ino }
    }))
    .await;
    async fn run(m: &MetaClient, dirs: &[u64], tag: &str) -> f64 {
        let t = Instant::now();
        let n = 200;
        futures::future::join_all(dirs.iter().map(|&d| {
            let m = m.clone();
            let tag = tag.to_string();
            async move {
                for i in 0..n {
                    let ino = m.create(d, &format!("{tag}{i}"), 0o644).await.unwrap().inode.unwrap().ino;
                    m.setattr(SetAttrReq { ino, size: Some(4096), ..Default::default() }).await.unwrap();
                }
            }
        }))
        .await;
        (dirs.len() * n * 2) as f64 / t.elapsed().as_secs_f64()
    }
    let one = run(&m, &dirs, "a").await;
    let g1 = m.group_create(&c.peers).await.unwrap();
    let g2 = m.group_create(&c.peers).await.unwrap();
    for g in [g1, g2] {
        eventually("group leader", 20, || async { m.group_members_of(g).await.is_ok_and(|i| i.leader.is_some()) }).await;
    }
    // Spread leadership: one group led per server if the elections allow.
    m.move_buckets(0, Buckets::Some((0..NBUCKETS as u16).filter(|b| b % 3 == 1).collect()), g1).await.unwrap();
    m.move_buckets(0, Buckets::Some((0..NBUCKETS as u16).filter(|b| b % 3 == 2).collect()), g2).await.unwrap();
    eventually("moves", 60, || async { moves_done(&m).await }).await;
    let three = run(&m, &dirs, "b").await;
    println!("W6 bench: 1 group {one:.0} ops/s, 3 groups {three:.0} ops/s ({:.2}x)", three / one);
}
