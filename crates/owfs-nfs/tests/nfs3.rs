//! NFSv3 + MOUNT over a real TCP connection against MemFs.

use owfs_nfs::rpc::{Client, Cred};
use owfs_nfs::xdr::{Reader, Writer};
use owfs_nfs::{ExportConfig, NfsServer};
use owfs_vfs::MemFs;
use std::net::SocketAddr;
use std::sync::Arc;

const NFS: u32 = 100003;
const MOUNT: u32 = 100005;

fn sys(uid: u32) -> Cred {
    Cred::Sys { stamp: 1, machine: "test".into(), uid, gid: uid, gids: vec![] }
}

async fn start(exports: Vec<ExportConfig>) -> SocketAddr {
    let srv = Arc::new(NfsServer::new(Arc::new(MemFs::new()), exports).await.unwrap());
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(owfs_nfs::rpc::serve(srv, l));
    addr
}

async fn mnt(c: &mut Client, cred: &Cred, path: &str) -> Result<Vec<u8>, u32> {
    let mut w = Writer::new();
    w.string(path);
    let b = c.call(MOUNT, 3, 1, cred, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    match r.u32().unwrap() {
        0 => {
            let fh = r.opaque().unwrap().to_vec();
            let n = r.u32().unwrap();
            assert_eq!((n, r.u32().unwrap()), (1, 1));
            Ok(fh)
        }
        e => Err(e),
    }
}

/// Skip a fattr3; returns (type, mode, uid, size, fileid).
fn fattr(r: &mut Reader) -> (u32, u32, u32, u64, u64) {
    let ty = r.u32().unwrap();
    let mode = r.u32().unwrap();
    let _nlink = r.u32().unwrap();
    let uid = r.u32().unwrap();
    let _gid = r.u32().unwrap();
    let size = r.u64().unwrap();
    let _used = r.u64().unwrap();
    r.u64().unwrap(); // rdev
    r.u64().unwrap(); // fsid
    let fileid = r.u64().unwrap();
    for _ in 0..3 {
        r.u64().unwrap();
    }
    (ty, mode, uid, size, fileid)
}

fn post_op(r: &mut Reader) -> Option<(u32, u32, u32, u64, u64)> {
    r.bool().unwrap().then(|| fattr(r))
}

fn wcc(r: &mut Reader) {
    if r.bool().unwrap() {
        r.u64().unwrap();
        r.u64().unwrap();
        r.u64().unwrap();
    }
    post_op(r);
}

fn sattr(w: &mut Writer, mode: Option<u32>, size: Option<u64>) {
    match mode {
        Some(m) => w.bool(true).u32(m),
        None => w.bool(false),
    };
    w.bool(false).bool(false);
    match size {
        Some(s) => w.bool(true).u64(s),
        None => w.bool(false),
    };
    w.u32(0).u32(0);
}

/// CREATE (UNCHECKED/GUARDED) → handle.
async fn create(c: &mut Client, cred: &Cred, dir: &[u8], name: &str, guarded: bool) -> Result<Vec<u8>, u32> {
    let mut w = Writer::new();
    w.opaque(dir).string(name).u32(guarded as u32);
    sattr(&mut w, Some(0o644), None);
    let b = c.call(NFS, 3, 8, cred, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    match r.u32().unwrap() {
        0 => {
            assert!(r.bool().unwrap());
            let fh = r.opaque().unwrap().to_vec();
            post_op(&mut r).unwrap();
            wcc(&mut r);
            Ok(fh)
        }
        e => Err(e),
    }
}

async fn mkdir(c: &mut Client, cred: &Cred, dir: &[u8], name: &str) -> Result<Vec<u8>, u32> {
    let mut w = Writer::new();
    w.opaque(dir).string(name);
    sattr(&mut w, Some(0o755), None);
    let b = c.call(NFS, 3, 9, cred, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    match r.u32().unwrap() {
        0 => {
            assert!(r.bool().unwrap());
            Ok(r.opaque().unwrap().to_vec())
        }
        e => Err(e),
    }
}

async fn write(c: &mut Client, cred: &Cred, fh: &[u8], off: u64, data: &[u8], stable: u32) -> Result<([u8; 8], u32), u32> {
    let mut w = Writer::new();
    w.opaque(fh).u64(off).u32(data.len() as u32).u32(stable).opaque(data);
    let b = c.call(NFS, 3, 7, cred, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    let st = r.u32().unwrap();
    wcc(&mut r);
    if st != 0 {
        return Err(st);
    }
    assert_eq!(r.u32().unwrap(), data.len() as u32);
    let committed = r.u32().unwrap();
    Ok((r.array::<8>().unwrap(), committed))
}

async fn read(c: &mut Client, cred: &Cred, fh: &[u8], off: u64, n: u32) -> Result<(Vec<u8>, bool), u32> {
    let mut w = Writer::new();
    w.opaque(fh).u64(off).u32(n);
    let b = c.call(NFS, 3, 6, cred, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    let st = r.u32().unwrap();
    post_op(&mut r);
    if st != 0 {
        return Err(st);
    }
    let count = r.u32().unwrap();
    let eof = r.bool().unwrap();
    let data = r.opaque().unwrap().to_vec();
    assert_eq!(count as usize, data.len());
    Ok((data, eof))
}

async fn lookup(c: &mut Client, cred: &Cred, dir: &[u8], name: &str) -> Result<(Vec<u8>, (u32, u32, u32, u64, u64)), u32> {
    let mut w = Writer::new();
    w.opaque(dir).string(name);
    let b = c.call(NFS, 3, 3, cred, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    match r.u32().unwrap() {
        0 => {
            let fh = r.opaque().unwrap().to_vec();
            let a = post_op(&mut r).unwrap();
            Ok((fh, a))
        }
        e => Err(e),
    }
}

async fn simple(c: &mut Client, cred: &Cred, proc_: u32, args: &Writer) -> u32 {
    let b = c.call(NFS, 3, proc_, cred, &args.buf).await.unwrap();
    Reader::new(&b).u32().unwrap()
}

/// All names via READDIR or READDIRPLUS, paging with `count`.
async fn list(c: &mut Client, cred: &Cred, dir: &[u8], plus: bool, count: u32) -> Vec<String> {
    let mut names = Vec::new();
    let mut cookie = 0u64;
    loop {
        let mut w = Writer::new();
        w.opaque(dir).u64(cookie).fixed(&[0; 8]).u32(count);
        if plus {
            w.u32(count * 4);
        }
        let b = c.call(NFS, 3, if plus { 17 } else { 16 }, cred, &w.buf).await.unwrap();
        let mut r = Reader::new(&b);
        assert_eq!(r.u32().unwrap(), 0);
        post_op(&mut r);
        r.array::<8>().unwrap();
        while r.bool().unwrap() {
            r.u64().unwrap();
            names.push(r.string().unwrap().to_string());
            cookie = r.u64().unwrap();
            if plus {
                post_op(&mut r).unwrap();
                assert!(r.bool().unwrap());
                r.opaque().unwrap();
            }
        }
        if r.bool().unwrap() {
            return names;
        }
    }
}

#[tokio::test]
async fn mount_io_and_namespace() {
    let addr = start(vec![ExportConfig::parse("/:no_root_squash").unwrap()]).await;
    let mut c = Client::connect(addr).await.unwrap();
    let root = sys(0);
    // NULL on both programs.
    c.call(NFS, 3, 0, &Cred::None, &[]).await.unwrap();
    c.call(MOUNT, 3, 0, &Cred::None, &[]).await.unwrap();
    let rfh = mnt(&mut c, &root, "/").await.unwrap();
    assert_eq!(mnt(&mut c, &root, "/nope").await.unwrap_err(), 2);

    let d = mkdir(&mut c, &root, &rfh, "dir").await.unwrap();
    assert_eq!(mkdir(&mut c, &root, &rfh, "dir").await.unwrap_err(), 17);
    // Mounting a subdirectory of an export works.
    let sub = mnt(&mut c, &root, "/dir").await.unwrap();
    assert_eq!(sub, d);
    assert_eq!(mnt(&mut c, &root, "/dir/../dir").await.unwrap_err(), 22);

    let f = create(&mut c, &root, &d, "f", true).await.unwrap();
    assert_eq!(create(&mut c, &root, &d, "f", true).await.unwrap_err(), 17);
    assert_eq!(create(&mut c, &root, &d, "f", false).await.unwrap(), f);
    let (v1, committed) = write(&mut c, &root, &f, 0, b"hello world", 0).await.unwrap();
    assert!(committed <= 2);
    let (v2, _) = write(&mut c, &root, &f, 6, b"there", 2).await.unwrap();
    assert_eq!(v1, v2, "write verifier is stable within a server instance");
    assert_eq!(read(&mut c, &root, &f, 0, 100).await.unwrap(), (b"hello there".to_vec(), true));
    assert_eq!(read(&mut c, &root, &f, 2, 3).await.unwrap(), (b"llo".to_vec(), false));
    // COMMIT returns the same verifier.
    let mut w = Writer::new();
    w.opaque(&f).u64(0).u32(0);
    let b = c.call(NFS, 3, 21, &root, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    assert_eq!(r.u32().unwrap(), 0);
    wcc(&mut r);
    assert_eq!(r.array::<8>().unwrap(), v1);

    // LOOKUP, "..", and ".." at the export root stays there.
    let (fh2, a) = lookup(&mut c, &root, &d, "f").await.unwrap();
    assert_eq!((fh2, a.0, a.3), (f.clone(), 1, 11));
    assert_eq!(lookup(&mut c, &root, &d, "..").await.unwrap().0, rfh);
    assert_eq!(lookup(&mut c, &root, &rfh, "..").await.unwrap().0, rfh);
    assert_eq!(lookup(&mut c, &root, &d, "missing").await.unwrap_err(), 2);

    // SETATTR truncate, then GETATTR.
    let mut w = Writer::new();
    w.opaque(&f);
    sattr(&mut w, Some(0o600), Some(5));
    w.bool(false);
    assert_eq!(simple(&mut c, &root, 2, &w).await, 0);
    let mut w = Writer::new();
    w.opaque(&f);
    let b = c.call(NFS, 3, 1, &root, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    assert_eq!(r.u32().unwrap(), 0);
    let (_, mode, _, size, _) = fattr(&mut r);
    assert_eq!((mode, size), (0o600, 5));

    // SYMLINK + READLINK.
    let mut w = Writer::new();
    w.opaque(&d).string("l");
    sattr(&mut w, None, None);
    w.string("f");
    let b = c.call(NFS, 3, 10, &root, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    assert_eq!(r.u32().unwrap(), 0);
    assert!(r.bool().unwrap());
    let l = r.opaque().unwrap().to_vec();
    let mut w = Writer::new();
    w.opaque(&l);
    let b = c.call(NFS, 3, 5, &root, &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    assert_eq!(r.u32().unwrap(), 0);
    post_op(&mut r);
    assert_eq!(r.string().unwrap(), "f");

    // LINK, RENAME, REMOVE.
    let mut w = Writer::new();
    w.opaque(&f).opaque(&rfh).string("hard");
    assert_eq!(simple(&mut c, &root, 15, &w).await, 0);
    let mut w = Writer::new();
    w.opaque(&rfh).string("hard").opaque(&d).string("moved");
    assert_eq!(simple(&mut c, &root, 14, &w).await, 0);
    assert_eq!(lookup(&mut c, &root, &d, "moved").await.unwrap().0, f);
    let mut w = Writer::new();
    w.opaque(&d).string("moved");
    assert_eq!(simple(&mut c, &root, 12, &w).await, 0);
    // RMDIR of a non-empty dir.
    let mut w = Writer::new();
    w.opaque(&rfh).string("dir");
    assert_eq!(simple(&mut c, &root, 13, &w).await, 66);

    // READDIR / READDIRPLUS with small pages see everything once.
    for i in 0..50 {
        create(&mut c, &root, &d, &format!("file-{i:02}"), true).await.unwrap();
    }
    for plus in [false, true] {
        let mut names = list(&mut c, &root, &d, plus, 600).await;
        assert_eq!(&names[..2], &[".", ".."]);
        names.sort();
        names.dedup();
        assert_eq!(names.len(), 2 + 2 + 50, "{names:?}");
    }

    // FSSTAT / FSINFO / PATHCONF answer.
    for p in [18, 19, 20] {
        let mut w = Writer::new();
        w.opaque(&rfh);
        assert_eq!(simple(&mut c, &root, p, &w).await, 0);
    }

    // Removing the file makes its handle stale.
    let mut w = Writer::new();
    w.opaque(&d).string("f");
    assert_eq!(simple(&mut c, &root, 12, &w).await, 0);
    assert_eq!(read(&mut c, &root, &f, 0, 1).await.unwrap_err(), 70);
    assert_eq!(read(&mut c, &root, &[1, 2, 3], 0, 1).await.unwrap_err(), 10001);
}

#[tokio::test]
async fn permissions_squash_and_read_only() {
    let addr = start(vec![ExportConfig::parse("/").unwrap()]).await; // root_squash by default
    let mut c = Client::connect(addr).await.unwrap();
    // The first export: root squashed to nobody, who can't write in "/".
    let rfh = mnt(&mut c, &sys(0), "/").await.unwrap();
    assert_eq!(mkdir(&mut c, &sys(0), &rfh, "x").await.unwrap_err(), 13);
    assert_eq!(mkdir(&mut c, &sys(1000), &rfh, "x").await.unwrap_err(), 13);

    // Unknown credential flavors are refused.
    let mut w = Writer::new();
    w.opaque(&rfh);
    assert!(c.call(NFS, 3, 1, &Cred::Other(6), &w.buf).await.is_err());
    // Wrong version → mismatch.
    assert!(c.call(NFS, 2, 0, &Cred::None, &[]).await.is_err());
    assert!(c.call(424242, 1, 0, &Cred::None, &[]).await.is_err());
    // Garbage arguments.
    assert!(c.call(NFS, 3, 1, &sys(0), &[0, 0]).await.is_err());

    // Read-only export.
    let addr = start(vec![ExportConfig::parse("/:ro,no_root_squash").unwrap()]).await;
    let mut c = Client::connect(addr).await.unwrap();
    let rfh = mnt(&mut c, &sys(0), "/").await.unwrap();
    assert_eq!(mkdir(&mut c, &sys(0), &rfh, "x").await.unwrap_err(), 30);
    // ACCESS strips write bits on a ro export.
    let mut w = Writer::new();
    w.opaque(&rfh).u32(0x3f);
    let b = c.call(NFS, 3, 4, &sys(0), &w.buf).await.unwrap();
    let mut r = Reader::new(&b);
    assert_eq!(r.u32().unwrap(), 0);
    post_op(&mut r);
    assert_eq!(r.u32().unwrap() & (0x04 | 0x08 | 0x10), 0);
}

#[tokio::test]
async fn client_allowlist() {
    let addr = start(vec![ExportConfig::parse("/:clients=10.0.0.0/8").unwrap()]).await;
    let mut c = Client::connect(addr).await.unwrap();
    assert_eq!(mnt(&mut c, &sys(0), "/").await.unwrap_err(), 13);
}

#[tokio::test]
async fn exclusive_create_is_idempotent() {
    let addr = start(vec![ExportConfig::parse("/:no_root_squash").unwrap()]).await;
    let mut c = Client::connect(addr).await.unwrap();
    let rfh = mnt(&mut c, &sys(0), "/").await.unwrap();
    let excl = |verf: [u8; 8]| {
        let mut w = Writer::new();
        w.opaque(&rfh).string("e").u32(2).fixed(&verf);
        w
    };
    let v = [1, 2, 3, 4, 5, 6, 7, 8];
    assert_eq!(simple(&mut c, &sys(0), 8, &excl(v)).await, 0);
    // A retransmission with the same verifier succeeds; another fails.
    assert_eq!(simple(&mut c, &sys(0), 8, &excl(v)).await, 0);
    assert_eq!(simple(&mut c, &sys(0), 8, &excl([9; 8])).await, 17);
}

#[tokio::test]
async fn concurrent_calls_on_one_connection() {
    let addr = start(vec![ExportConfig::parse("/:no_root_squash").unwrap()]).await;
    let mut c = Client::connect(addr).await.unwrap();
    let rfh = mnt(&mut c, &sys(0), "/").await.unwrap();
    let f = create(&mut c, &sys(0), &rfh, "big", true).await.unwrap();
    // 1 MiB writes from several connections, then read back.
    let mut tasks = Vec::new();
    for i in 0..8u64 {
        let f = f.clone();
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(addr).await.unwrap();
            let data = vec![i as u8 + 1; 1 << 20];
            write(&mut c, &sys(0), &f, i << 20, &data, 0).await.unwrap();
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    for i in 0..8u64 {
        let (d, _) = read(&mut c, &sys(0), &f, i << 20, 1 << 20).await.unwrap();
        assert!(d.len() == 1 << 20 && d.iter().all(|b| *b == i as u8 + 1));
    }
}
