//! The gateways on a real (in-process) owfs cluster: the Vfs adapter, NFS
//! and S3 front ends over PosixFs, two gateways sharing the cluster, and
//! one protocol seeing another's writes.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_meta::fs::{Layout, ROOT};
use owfs_meta::MetaService;
use owfs_nfs::rpc::{Client, Cred};
use owfs_nfs::xdr::{Reader, Writer};
use owfs_posix::{Options, PosixFs};
use owfs_posixvfs::PosixVfs;
use owfs_vfs::*;
use std::sync::Arc;

const CS: usize = 16 * 1024;

struct Cluster {
    _dir: tempfile::TempDir,
    url: String,
}

async fn cluster() -> Cluster {
    owfs_client::set_write_patience(std::time::Duration::from_secs(2));
    let dir = tempfile::tempdir().unwrap();
    let mut urls = Vec::new();
    for i in 0..6 {
        let store = ChunkStore::create_image(dir.path().join(format!("cs{i}.img")), 64 << 20, CS).await.unwrap();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        urls.push(format!("http://{}", l.local_addr().unwrap()));
        tokio::spawn(async move { owfs_chunkserver::serve(l, store, None).await.unwrap() });
    }
    let io = IoEngine::start(FileDevice::create_image(dir.path().join("meta.img"), 16 << 20).unwrap(), IoOptions::default()).unwrap();
    let svc = MetaService::format(io, Layout { data: 4, parity: 2, chunk_size: CS as u32 }, &urls).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    Cluster { _dir: dir, url }
}

async fn gateway(c: &Cluster) -> Arc<PosixVfs> {
    let fs = PosixFs::connect(&c.url, Options::default()).await.unwrap();
    PosixVfs::new(Arc::new(fs), ROOT)
}

fn alice() -> Caller {
    Caller::new(1000, 1000)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vfs_semantics_on_a_cluster() {
    let c = cluster().await;
    let v = gateway(&c).await;
    let r = Caller::root();
    let tmp = v.mkdir(&r, v.root(), "tmp", 0o777).await.unwrap();
    v.setattr(&r, tmp.ino, SetAttr { mode: Some(0o1777), ..Default::default() }).await.unwrap();
    let (f, created) = v.create(&alice(), tmp.ino, "f", 0o644, true).await.unwrap();
    assert!(created && f.uid == 1000 && f.generation != 0);
    assert_eq!(v.create(&alice(), tmp.ino, "f", 0o644, true).await.unwrap_err(), VfsError::Exist);
    assert!(!v.create(&alice(), tmp.ino, "f", 0o644, false).await.unwrap().1);
    // Unstable writes are visible to reads at once and durable after commit.
    let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    let w = v.write(&alice(), f.ino, 0, &data, Stable::Unstable).await.unwrap();
    assert_eq!(w.count as usize, data.len());
    let (back, _) = v.read(&alice(), f.ino, 1000, 5000).await.unwrap();
    assert_eq!(back, &data[1000..6000]);
    let a = v.commit(&alice(), f.ino).await.unwrap();
    assert_eq!(a.size, data.len() as u64);
    // Another gateway sees the committed data.
    let v2 = gateway(&c).await;
    let (back, _) = v2.read(&Caller::root(), f.ino, 0, 300_000).await.unwrap();
    assert!(back == data);
    // Permissions: bob may read (0644), not write; sticky dir protects the file.
    let bob = Caller::new(1001, 1001);
    assert!(v.read(&bob, f.ino, 0, 1).await.is_ok());
    assert_eq!(v.write(&bob, f.ino, 0, b"x", Stable::Unstable).await.unwrap_err(), VfsError::Access);
    assert_eq!(v.unlink(&bob, tmp.ino, "f").await.unwrap_err(), VfsError::Perm);
    // Owner override: alice can write her own read-only file.
    v.setattr(&alice(), f.ino, SetAttr { mode: Some(0o444), ..Default::default() }).await.unwrap();
    v.write(&alice(), f.ino, 0, b"ok", Stable::FileSync).await.unwrap();
    // Lookup "." / "..", readdir paging.
    assert_eq!(v.lookup(&alice(), tmp.ino, "..").await.unwrap().ino, v.root());
    for i in 0..20 {
        v.create(&alice(), tmp.ino, &format!("n{i:02}"), 0o644, true).await.unwrap();
    }
    let mut names = Vec::new();
    let mut cookie = 0;
    loop {
        let p = v.readdir(&alice(), tmp.ino, cookie, 7, true).await.unwrap();
        names.extend(p.entries.iter().map(|e| e.name.clone()));
        if p.eof {
            break;
        }
        cookie = p.entries.last().unwrap().cookie;
    }
    assert_eq!(names.len(), 21);
    // xattrs (user.* needs write permission: restore it) and symlinks.
    v.setattr(&alice(), f.ino, SetAttr { mode: Some(0o644), ..Default::default() }).await.unwrap();
    v.setxattr(&alice(), f.ino, "user.s3.etag", b"x", XattrFlag::Create).await.unwrap();
    assert_eq!(v.getxattr(&alice(), f.ino, "user.s3.etag").await.unwrap(), b"x");
    let l = v.symlink(&alice(), tmp.ino, "l", "f").await.unwrap();
    assert_eq!(v.readlink(&alice(), l.ino).await.unwrap(), "f");
    // Open survives unlink.
    v.open(&alice(), f.ino, access::READ).await.unwrap();
    v.unlink(&alice(), tmp.ino, "f").await.unwrap();
    assert!(v.read(&Caller::root(), f.ino, 0, 2).await.is_ok());
    v.close(f.ino).await.unwrap();
    // Locks across gateways, per-client release.
    let (g, _) = v.create(&alice(), tmp.ino, "g", 0o644, true).await.unwrap();
    let o1 = LockOwner { client: b"c1".to_vec(), owner: b"o".to_vec() };
    let o2 = LockOwner { client: b"c2".to_vec(), owner: b"o".to_vec() };
    v.lock(g.ino, Lock { owner: o1.clone(), kind: LockKind::Write, start: 0, len: 100 }).await.unwrap();
    match v2.lock(g.ino, Lock { owner: o2.clone(), kind: LockKind::Read, start: 50, len: 1 }).await {
        Err(VfsError::LockConflict(h)) => assert_eq!((h.owner, h.start, h.len), (o1.clone(), 0, 100)),
        other => panic!("{other:?}"),
    }
    v2.lock(g.ino, Lock { owner: o2.clone(), kind: LockKind::Read, start: 100, len: 0 }).await.unwrap();
    v.unlock_client(b"c1").await.unwrap();
    v2.lock(g.ino, Lock { owner: o2, kind: LockKind::Write, start: 0, len: 10 }).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nfs_and_s3_share_files_on_a_cluster() {
    let c = cluster().await;
    let v = gateway(&c).await;
    // S3 gateway on one PosixFs, NFS on another.
    let users = owfs_s3gw::Users::new();
    let gw = owfs_s3gw::Gateway::new(v.clone(), "/s3", users, Some(Caller::root())).await.unwrap();
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(owfs_s3gw::serve(gw, l));
    let http = reqwest::Client::new();
    assert!(http.put(format!("{base}/bkt")).send().await.unwrap().status().is_success());
    let body = vec![7u8; 300_000];
    let r = http.put(format!("{base}/bkt/dir/obj")).body(body.clone()).send().await.unwrap();
    assert!(r.status().is_success(), "{:?}", r.text().await);

    let v2 = gateway(&c).await;
    let nfs = Arc::new(owfs_nfs::NfsServer::new(v2, vec![owfs_nfs::ExportConfig::parse("/:no_root_squash").unwrap()]).await.unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(owfs_nfs::rpc::serve(nfs, l));
    let mut rpc = Client::connect(addr).await.unwrap();
    let cred = Cred::Sys { stamp: 0, machine: "t".into(), uid: 0, gid: 0, gids: vec![] };
    let mut w = Writer::new();
    w.string("/s3/bkt/dir");
    let b = rpc.call(100005, 3, 1, &cred, &w.buf).await.unwrap();
    let mut rd = Reader::new(&b);
    assert_eq!(rd.u32().unwrap(), 0);
    let dir = rd.opaque().unwrap().to_vec();
    let mut w = Writer::new();
    w.opaque(&dir).string("obj");
    let b = rpc.call(100003, 3, 3, &cred, &w.buf).await.unwrap();
    let mut rd = Reader::new(&b);
    assert_eq!(rd.u32().unwrap(), 0);
    let fh = rd.opaque().unwrap().to_vec();
    // READ the object over NFS.
    let mut got = Vec::new();
    loop {
        let mut w = Writer::new();
        w.opaque(&fh).u64(got.len() as u64).u32(1 << 16);
        let b = rpc.call(100003, 3, 6, &cred, &w.buf).await.unwrap();
        let mut rd = Reader::new(&b);
        assert_eq!(rd.u32().unwrap(), 0);
        if rd.bool().unwrap() {
            for _ in 0..21 {
                rd.u32().unwrap();
            }
        }
        rd.u32().unwrap();
        let eof = rd.bool().unwrap();
        got.extend_from_slice(rd.opaque().unwrap());
        if eof {
            break;
        }
    }
    assert!(got == body);
    // Overwrite over NFS (FILE_SYNC); S3 sees new bytes and a new etag.
    let etag1 = http.head(format!("{base}/bkt/dir/obj")).send().await.unwrap().headers()["etag"].clone();
    let mut w = Writer::new();
    w.opaque(&fh).u64(0).u32(5).u32(2).opaque(b"HELLO");
    let b = rpc.call(100003, 3, 7, &cred, &w.buf).await.unwrap();
    assert_eq!(Reader::new(&b).u32().unwrap(), 0);
    let r = http.get(format!("{base}/bkt/dir/obj")).send().await.unwrap();
    let etag2 = r.headers()["etag"].clone();
    let got = r.bytes().await.unwrap();
    assert_eq!(&got[..6], b"HELLO\x07");
    assert_ne!(etag1, etag2);
}
