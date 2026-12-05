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

/// Journal size per server and group (sparse image files). Compaction
/// starts after 50 000 entries, so the bench needs room for that many.
const JOURNAL: u64 = 1 << 30;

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
            drop(FileDevice::create_image(&dev, JOURNAL).unwrap());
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
                group_size: JOURNAL,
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
                let w = StripeWrite { stripe: 0, version: 10 + f, nodes: (0..6).collect(), crcs: vec![] };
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

    // /metrics on each server: the root group unlabeled, group g with
    // group="g"; exactly one leader per group across the servers.
    // A client op in a directory group g owns (removed again, so the walk
    // below still matches) gives g's leader a labeled proposal.
    let probe = before.values().find(|v| v.1 == Kind::Dir && map.group_of(v.0) == g).expect("a directory in group g").0;
    m.create(probe, "metrics-probe", 0o644).await.unwrap();
    m.unlink(probe, "metrics-probe").await.unwrap();
    let gl = format!("group=\"{g}\"");
    let (mut root_leaders, mut g_leaders, mut g_inodes) = (0.0, 0.0, 0.0f64);
    for s in &c.servers {
        let text = owfs_metrics::render(&[s.node.as_ref().unwrap().root.metrics().registry()]);
        let value = |series: &str| -> f64 {
            text.lines().find_map(|l| l.strip_prefix(series)?.strip_prefix(' ')?.parse().ok()).unwrap_or_else(|| panic!("no {series} in\n{text}"))
        };
        root_leaders += value("owfs_raft_is_leader");
        let lead = value(&format!("owfs_raft_is_leader{{{gl}}}"));
        g_leaders += lead;
        if lead == 1.0 {
            assert!(text.lines().any(|l| l.starts_with("owfs_meta_proposals_total{") && l.contains(&gl)), "{text}");
        }
        g_inodes = g_inodes.max(value(&format!("owfs_meta_inodes{{{gl}}}")));
        assert_eq!(value(&format!("owfs_raft_peers{{{gl}}}")), 3.0);
        assert!(!text.lines().any(|l| l.starts_with("owfs_meta_nodes{") && l.contains("group=")), "node table is root-only");
    }
    assert_eq!((root_leaders, g_leaders), (1.0, 1.0), "one leader per group");
    assert!(g_inodes > 0.0, "group {g} owns part of the namespace");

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
    for i in 0..6 {
        m.add_node(&format!("http://cs{i}")).await.unwrap(); // files need a placement
    }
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

/// The other features on a sharded cluster: a filesystem whose quota is
/// enforced after it moved to another group, write-lease fencing there,
/// POSIX ops (symlinks, hard links, sessions with open references), the
/// event log in the root group, and a cross-group POSIX link refused whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn features_work_on_a_sharded_cluster() {
    use owfs_meta::access::FsCreateReq;
    use owfs_meta::posix_api::PosixReq;
    use owfs_meta::tenancy::Quota;
    let c = Cluster::start(3).await;
    let m = c.client();
    eventually("a root leader", 10, || async { m.config().await.is_ok() }).await;
    for i in 0..6 {
        m.add_node(&format!("http://cs{i}")).await.unwrap();
    }
    m.raise_level(None).await.unwrap();
    let qfs = m.fs_create(&FsCreateReq { name: "q".into(), quota: Quota { bytes: None, inodes: Some(12) }, ..Default::default() }).await.unwrap();
    let (fsid, root) = (qfs.fs.id, qfs.root);
    for d in 0..6 {
        m.mkdir(ROOT, &format!("p{d}"), 0o755).await.unwrap();
    }
    let g = m.group_create(&c.peers).await.unwrap();
    eventually("group leader", 20, || async { m.group_members_of(g).await.is_ok_and(|i| i.leader.is_some()) }).await;
    m.move_buckets(fsid, Buckets::All, g).await.unwrap();
    m.move_buckets(0, Buckets::Some((0..NBUCKETS as u16).filter(|b| b % 2 == 0).collect()), g).await.unwrap();
    eventually("moves", 30, || async { moves_done(&m).await }).await;
    let map = m.routing().await.unwrap();
    assert_eq!(map.group_of(root), g, "the whole filesystem moved");

    // Fencing on a volume in the other group.
    let vol = m.create(root, "vol", 0o600).await.unwrap().inode.unwrap().ino;
    assert_eq!(map.group_of(vol), g);
    m.setattr(SetAttrReq { ino: vol, size: Some(1 << 20), ..Default::default() }).await.unwrap();
    let commit = |fence, version| CommitReq {
        ino: vol,
        stripes: vec![StripeWrite { stripe: 0, version, nodes: (0..6).collect(), crcs: vec![] }],
        size: None,
        wal: None,
        fence,
    };
    // The bucket just moved in: new leases wait out one TTL (holders from
    // the old group re-claim theirs first), like after a failover.
    let deadline = Instant::now() + Duration::from_secs(30);
    let ga = loop {
        match m.lease_acquire(vol, "a", false).await {
            Err(ClientError::Fs(FsError::Busy)) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(500)).await
            }
            r => break r.unwrap().gen.unwrap(),
        }
    };
    m.commit(commit(Some(ga), 2)).await.unwrap();
    m.lease_release(vol, "a").await.unwrap();
    let gb = m.lease_acquire(vol, "b", false).await.unwrap().gen.unwrap();
    assert_eq!(gb, ga + 1);
    assert!(matches!(m.commit(commit(Some(ga), 3)).await, Err(ClientError::Fs(FsError::Stale))));
    m.commit(commit(Some(gb), 4)).await.unwrap();

    // POSIX ops in the moved filesystem.
    let posix = |p| m.posix(p);
    let sl = posix(PosixReq::MkNode {
        parent: root,
        name: "link".into(),
        kind: Kind::Symlink,
        mode: 0o777,
        umask: 0,
        uid: 1000,
        gid: 1000,
        rdev: 0,
        target: Some("vol".into()),
        crypt: None,
    })
    .await
    .unwrap()
    .inode
    .unwrap();
    assert_eq!((sl.kind, sl.posix.target.as_deref()), (Kind::Symlink, Some("vol")));
    let f = m.create(root, "f", 0o644).await.unwrap().inode.unwrap().ino;
    posix(PosixReq::Link { ino: f, parent: root, name: "hard".into() }).await.unwrap();
    assert_eq!(m.inode(f).await.unwrap().nlink, 2);
    m.unlink(root, "f").await.unwrap();
    assert_eq!(m.lookup(root, "hard").await.unwrap().nlink, 1, "the other name keeps it");
    // Sessions span groups: an open reference on an inode in group g.
    let sess = m.session(0).await.unwrap().id;
    m.open_ref(sess, f).await.unwrap();
    m.close_ref(sess, f).await.unwrap();
    m.session_close(sess).await.unwrap();

    // Quota of the moved filesystem, enforced by group g (root, vol, link,
    // hard = 4 inodes so far of 12).
    let mut made = 0;
    let err = loop {
        match m.create(root, &format!("q{made}"), 0o644).await {
            Ok(_) => made += 1,
            Err(e) => break e,
        }
        assert!(made < 50, "quota never enforced");
    };
    assert!(matches!(err, ClientError::Fs(FsError::QuotaExceeded)), "{err:?}");
    assert_eq!(made, 8);

    // A POSIX link whose inode and directory live in different groups is
    // refused as a whole.
    let mut pair = None;
    for d in 0..6 {
        let dir = m.lookup(ROOT, &format!("p{d}")).await.unwrap().ino;
        for k in 0..20 {
            let i = m.create(dir, &format!("x{k}"), 0o644).await.unwrap().inode.unwrap().ino;
            for d2 in 0..6 {
                let other = m.lookup(ROOT, &format!("p{d2}")).await.unwrap().ino;
                if map.group_of(other) != map.group_of(i) {
                    pair = Some((i, other));
                }
            }
            if pair.is_some() {
                break;
            }
        }
        if pair.is_some() {
            break;
        }
    }
    let (i, other) = pair.expect("an inode and a directory in different groups");
    let r = m.posix(PosixReq::Link { ino: i, parent: other, name: "cross".into() }).await;
    assert!(matches!(r, Err(ClientError::Fs(FsError::CrossGroup))), "{r:?}");
    assert!(m.lookup(other, "cross").await.is_err());

    // The event log lives in the root group.
    let seq = m
        .post_event(&owfs_meta::events::NewEvent {
            time: 0,
            severity: Default::default(),
            kind: "test".into(),
            source: "metashard-test".into(),
            node: None,
            ino: Some(vol),
            message: "sharded".into(),
        })
        .await
        .unwrap();
    let page = m.events(0, 100).await.unwrap();
    assert!(page.events.iter().any(|e| e.seq == seq), "{page:?}");
}

/// `owfsctl meta rebalance`'s library half: with every write landing in
/// the root group, the plan moves about half of the busy buckets to the
/// idle group, and afterwards both groups take a fair share of the same
/// workload. The namespace is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rebalance_evens_out_write_load() {
    let c = Cluster::start(3).await;
    let m = c.client();
    eventually("a root leader", 10, || async { m.config().await.is_ok() }).await;
    for i in 0..6 {
        m.add_node(&format!("http://cs{i}")).await.unwrap();
    }
    m.raise_level(None).await.unwrap();
    let mut files = Vec::new();
    for d in 0..4 {
        let dir = m.mkdir(ROOT, &format!("d{d}"), 0o755).await.unwrap().inode.unwrap().ino;
        for f in 0..16 {
            files.push(m.create(dir, &format!("f{f}"), 0o644).await.unwrap().inode.unwrap().ino);
        }
    }
    let spread: std::collections::BTreeSet<u16> = files.iter().map(|&i| bucket_of(i)).collect();
    assert!(spread.len() >= 8, "files spread over buckets: {spread:?}");
    let g: GroupId = m.group_create(&c.peers).await.unwrap();
    eventually("group 1 elects a leader", 20, || async { m.group_members_of(g).await.is_ok_and(|i| i.leader.is_some()) }).await;
    let before = walk(&m).await;

    // The same workload throughout: sizes of every file, round and round.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let load = {
        let (m, files, stop) = (m.clone(), files.clone(), stop.clone());
        tokio::spawn(async move {
            let mut n = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                for &ino in &files {
                    n += 1;
                    // A bucket may be frozen mid-move for a moment.
                    let _ = m.setattr(SetAttrReq { ino, size: Some(n), ..Default::default() }).await;
                }
            }
        })
    };

    let (plan, writes) = m.rebalance_plan(Duration::from_secs(2), 8, 0.1).await.unwrap();
    assert!(writes > 100, "{writes} writes sampled");
    assert!(!plan.is_empty() && plan.iter().all(|p| p.from == 0 && p.to == g && p.fs == 0), "{plan:?}");
    let moved: u64 = plan.iter().map(|p| p.load).sum();
    assert!(moved * 10 >= writes * 3 && moved * 10 <= writes * 7, "about half the load moves: {moved} of {writes}");
    for p in &plan {
        m.move_buckets(p.fs, p.buckets.clone(), p.to).await.unwrap();
    }
    eventually("the moves to finish", 60, || async { moves_done(&m).await }).await;

    // Both groups now carry a share of the same workload.
    let share = |l: &[owfs_meta::shardsvc::BucketLoad], g: GroupId| {
        l.iter().find(|x| x.group == g).map_or(0, |x| x.buckets.iter().map(|b| b.2).sum::<u64>())
    };
    let a = m.bucket_load().await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let b = m.bucket_load().await.unwrap();
    let (root, other) = (share(&b, 0).saturating_sub(share(&a, 0)), share(&b, g).saturating_sub(share(&a, g)));
    assert!(root > 0 && other > 0, "both groups take writes: root {root}, group {g} {other}");
    let (lo, hi) = (root.min(other), root.max(other));
    assert!(hi <= lo * 3, "roughly even: root {root}, group {g} {other}");
    // Balanced now: a second plan has little or nothing left to do.
    let (again, w2) = m.rebalance_plan(Duration::from_secs(2), 8, 0.5).await.unwrap();
    assert!(again.iter().map(|p| p.load).sum::<u64>() * 4 <= w2, "{again:?} of {w2}");

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    load.await.unwrap();
    let after = walk(&m).await;
    assert_eq!(after.keys().collect::<Vec<_>>(), before.keys().collect::<Vec<_>>());
    assert!(after.iter().all(|(k, v)| v.0 == before[k].0), "same inodes");
}
