//! owfs-posix against an in-process cluster (6 chunk servers on image
//! files, one metadata server): permissions, ACLs, hard links, symlinks,
//! xattrs, rename flags, readdir cookies, data, two clients.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{IoEngine, IoOptions};
use owfs_chunkserver::store::ChunkStore;
use owfs_meta::acl::ACL_DEFAULT;
use owfs_meta::fs::{Kind, Layout, XattrMode, LEVEL_POSIX, RENAME_EXCHANGE, RENAME_NOREPLACE, ROOT};
use owfs_meta::MetaService;
use owfs_posix::{Caller, Errno, Options, PosixFs, SetAttr, SetTime};
use std::sync::Arc;

const CS: usize = 16 * 1024;

struct Cluster {
    _dir: tempfile::TempDir,
    url: String,
}

async fn cluster(level: u32) -> Cluster {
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
    // format() already starts at the newest level.
    assert!(svc.fs_level().await >= level);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", l.local_addr().unwrap());
    let router = owfs_meta::router(Arc::new(svc));
    tokio::spawn(async move { axum::serve(l, router).await.unwrap() });
    Cluster { _dir: dir, url }
}

async fn fs(c: &Cluster) -> PosixFs {
    PosixFs::connect(&c.url, Options::default()).await.unwrap()
}

fn root() -> Caller {
    Caller::root()
}
fn alice() -> Caller {
    Caller { uid: 1000, gid: 1000, groups: vec![1000, 50], umask: Some(0o022) }
}
fn bob() -> Caller {
    Caller { uid: 1001, gid: 1001, groups: vec![1001], umask: Some(0o022) }
}

/// A world-writable sticky /tmp-like directory, like a fresh system.
async fn tmpdir(fs: &PosixFs) -> u64 {
    let d = fs.mkdir(&root(), ROOT, "tmp", 0o1777).await.unwrap();
    fs.setattr(&root(), d.ino, SetAttr { mode: Some(0o1777), ..Default::default() }, None).await.unwrap();
    d.ino
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ownership_modes_and_permissions() {
    let c = cluster(LEVEL_POSIX).await;
    let fs = fs(&c).await;
    let tmp = tmpdir(&fs).await;
    let a = fs.mkdir(&alice(), tmp, "a", 0o777).await.unwrap();
    assert_eq!((a.uid, a.gid, a.mode), (1000, 1000, 0o755), "owner from caller, umask applied");
    // Bob can't create in alice's 0755 directory, can look up in it.
    assert_eq!(fs.mkdir(&bob(), a.ino, "x", 0o755).await, Err(Errno::EACCES));
    let (f, h) = fs.create(&alice(), a.ino, "f", 0o640, libc::O_RDWR, true).await.unwrap();
    fs.release(h).await.unwrap();
    assert_eq!(fs.lookup(&bob(), a.ino, "f").await.unwrap().ino, f.ino);
    assert_eq!(fs.open(&bob(), f.ino, libc::O_RDONLY).await, Err(Errno::EACCES));
    // Group 50 member? alice is; the file's group is 1000.
    fs.setattr(&alice(), f.ino, SetAttr { gid: Some(50), ..Default::default() }, None).await.unwrap();
    assert_eq!(fs.setattr(&alice(), f.ino, SetAttr { gid: Some(7), ..Default::default() }, None).await, Err(Errno::EPERM));
    assert_eq!(fs.setattr(&alice(), f.ino, SetAttr { uid: Some(1001), ..Default::default() }, None).await, Err(Errno::EPERM));
    assert_eq!(fs.setattr(&bob(), f.ino, SetAttr { mode: Some(0o777), ..Default::default() }, None).await, Err(Errno::EPERM));
    // chown by root drops setuid.
    fs.setattr(&alice(), f.ino, SetAttr { mode: Some(0o4750), ..Default::default() }, None).await.unwrap();
    let f2 = fs.setattr(&root(), f.ino, SetAttr { uid: Some(1001), ..Default::default() }, None).await.unwrap();
    assert_eq!((f2.uid, f2.mode), (1001, 0o750));
    // A non-member setting setgid loses it.
    let (g, h) = fs.create(&bob(), tmp, "g", 0o644, libc::O_RDWR, true).await.unwrap();
    fs.release(h).await.unwrap();
    let g2 = fs.setattr(&bob(), g.ino, SetAttr { gid: None, mode: Some(0o2755), ..Default::default() }, None).await.unwrap();
    assert_eq!(g2.mode, 0o2755, "bob is in his own group");
    fs.setattr(&root(), g.ino, SetAttr { gid: Some(50), ..Default::default() }, None).await.unwrap();
    let g3 = fs.setattr(&bob(), g.ino, SetAttr { mode: Some(0o2755), ..Default::default() }, None).await.unwrap();
    assert_eq!(g3.mode, 0o755);
    // Sticky /tmp: alice can't delete or rename bob's file.
    assert_eq!(fs.unlink(&alice(), tmp, "g").await, Err(Errno::EPERM));
    assert_eq!(fs.rename(&alice(), tmp, "g", tmp, "g2", 0).await, Err(Errno::EPERM));
    fs.unlink(&bob(), tmp, "g").await.unwrap();
    // utimes: explicit times need ownership, "now" needs write access.
    assert_eq!(fs.setattr(&bob(), a.ino, SetAttr { mtime: Some(SetTime::At(5)), ..Default::default() }, None).await, Err(Errno::EPERM));
    assert_eq!(fs.setattr(&bob(), a.ino, SetAttr { mtime: Some(SetTime::Now), ..Default::default() }, None).await, Err(Errno::EACCES));
    let t = fs.setattr(&alice(), a.ino, SetAttr { atime: Some(SetTime::At(7)), mtime: Some(SetTime::At(9)), ..Default::default() }, None).await.unwrap();
    assert_eq!((t.atime_ns, t.mtime_ns), (7, 9));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn links_symlinks_specials_and_rename_flags() {
    let c = cluster(LEVEL_POSIX).await;
    let fs = fs(&c).await;
    let r = root();
    let (f, h) = fs.create(&r, ROOT, "f", 0o644, libc::O_RDWR, true).await.unwrap();
    fs.write(h, 0, b"hello").await.unwrap();
    fs.release(h).await.unwrap();
    let d = fs.mkdir(&r, ROOT, "d", 0o755).await.unwrap();
    let l = fs.link(&r, f.ino, d.ino, "g").await.unwrap();
    assert_eq!(l.nlink, 2);
    assert_eq!(fs.link(&r, d.ino, ROOT, "dd").await, Err(Errno::EPERM));
    fs.unlink(&r, ROOT, "f").await.unwrap();
    let h = fs.open(&r, f.ino, libc::O_RDONLY).await.unwrap();
    assert_eq!(fs.read(h, 0, 100).await.unwrap(), b"hello", "data survives while a link remains");
    fs.release(h).await.unwrap();
    assert_eq!(fs.getattr(f.ino).await.unwrap().nlink, 1);

    let long = "n".repeat(256);
    assert_eq!(fs.lookup(&r, ROOT, &long).await, Err(Errno::ENAMETOOLONG));
    assert_eq!(fs.rename(&r, d.ino, "g", ROOT, &long, 0).await, Err(Errno::ENAMETOOLONG));
    let s = fs.symlink(&r, ROOT, "s", "d/g").await.unwrap();
    assert_eq!((s.kind, s.size, s.st_mode()), (Kind::Symlink, 3, 0o120777));
    assert_eq!(fs.readlink(s.ino).await.unwrap(), "d/g");
    assert_eq!(fs.readlink(d.ino).await, Err(Errno::EINVAL));
    let p = fs.mknod(&r, ROOT, "p", libc::S_IFIFO as u32 | 0o600, 0).await.unwrap();
    assert_eq!(p.kind, Kind::Fifo);
    let cdev = fs.mknod(&r, ROOT, "null", libc::S_IFCHR as u32 | 0o666, 0x103).await.unwrap();
    assert_eq!((cdev.kind, cdev.rdev), (Kind::CharDev, 0x103));
    assert_eq!(fs.mknod(&alice(), ROOT, "x", libc::S_IFBLK as u32 | 0o600, 1).await, Err(Errno::EPERM));

    assert_eq!(fs.rename(&r, ROOT, "s", ROOT, "p", RENAME_NOREPLACE).await, Err(Errno::EEXIST));
    fs.rename(&r, ROOT, "s", d.ino, "g", RENAME_EXCHANGE).await.unwrap();
    assert_eq!(fs.lookup(&r, ROOT, "s").await.unwrap().ino, f.ino);
    assert_eq!(fs.lookup(&r, d.ino, "g").await.unwrap().ino, s.ino);
    // Plain rename over the last link of a file frees it.
    fs.rename(&r, ROOT, "p", ROOT, "s", 0).await.unwrap();
    assert_eq!(fs.getattr(f.ino).await, Err(Errno::ENOENT));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn xattrs_and_acls() {
    let c = cluster(LEVEL_POSIX).await;
    let fs = fs(&c).await;
    let tmp = tmpdir(&fs).await;
    let (f, h) = fs.create(&alice(), tmp, "f", 0o644, libc::O_RDWR, true).await.unwrap();
    fs.release(h).await.unwrap();
    fs.setxattr(&alice(), f.ino, "user.etag", b"abc", XattrMode::Create).await.unwrap();
    assert_eq!(fs.setxattr(&alice(), f.ino, "user.etag", b"x", XattrMode::Create).await, Err(Errno::EEXIST));
    assert_eq!(fs.getxattr(&bob(), f.ino, "user.etag").await.unwrap(), b"abc");
    assert_eq!(fs.setxattr(&bob(), f.ino, "user.etag", b"x", XattrMode::Any).await, Err(Errno::EACCES));
    assert_eq!(fs.setxattr(&alice(), f.ino, "trusted.x", b"x", XattrMode::Any).await, Err(Errno::EPERM));
    fs.setxattr(&root(), f.ino, "trusted.x", b"x", XattrMode::Any).await.unwrap();
    assert_eq!(fs.listxattr(&alice(), f.ino).await.unwrap(), vec!["user.etag".to_string()]);
    assert_eq!(fs.listxattr(&root(), f.ino).await.unwrap().len(), 2);
    assert_eq!(fs.getxattr(&alice(), f.ino, "user.nope").await, Err(Errno::ENODATA));
    fs.removexattr(&alice(), f.ino, "user.etag").await.unwrap();
    assert_eq!(fs.removexattr(&alice(), f.ino, "user.etag").await, Err(Errno::ENODATA));

    // An ACL grants bob read on alice's 0600 file.
    fs.setattr(&alice(), f.ino, SetAttr { mode: Some(0o600), ..Default::default() }, None).await.unwrap();
    assert_eq!(fs.open(&bob(), f.ino, libc::O_RDONLY).await, Err(Errno::EACCES));
    let grant = acl(&[(1, 6, 0), (2, 4, 1001), (4, 0, 0), (0x10, 4, 0), (0x20, 0, 0)]);
    fs.setxattr(&alice(), f.ino, "system.posix_acl_access", &grant, XattrMode::Any).await.unwrap();
    assert_eq!(fs.getattr(f.ino).await.unwrap().mode, 0o640, "mask shows as group bits");
    let h = fs.open(&bob(), f.ino, libc::O_RDONLY).await.unwrap();
    fs.release(h).await.unwrap();
    assert_eq!(fs.open(&bob(), f.ino, libc::O_WRONLY).await, Err(Errno::EACCES));
    // chmod g-r clears the mask: bob loses access.
    fs.setattr(&alice(), f.ino, SetAttr { mode: Some(0o600), ..Default::default() }, None).await.unwrap();
    assert_eq!(fs.open(&bob(), f.ino, libc::O_RDONLY).await, Err(Errno::EACCES));

    // Default ACL inheritance.
    let d = fs.mkdir(&alice(), tmp, "shared", 0o700).await.unwrap();
    let def = acl(&[(1, 7, 0), (2, 7, 1001), (4, 0, 0), (0x10, 7, 0), (0x20, 0, 0)]);
    fs.setxattr(&alice(), d.ino, ACL_DEFAULT, &def, XattrMode::Any).await.unwrap();
    fs.setxattr(&alice(), d.ino, "system.posix_acl_access", &def, XattrMode::Any).await.unwrap();
    let (g, h) = fs.create(&alice(), d.ino, "g", 0o666, libc::O_RDWR, true).await.unwrap();
    fs.release(h).await.unwrap();
    assert_eq!(g.mode, 0o660, "umask ignored, mask = mode's group bits");
    let h = fs.open(&bob(), g.ino, libc::O_RDWR).await.unwrap();
    fs.release(h).await.unwrap();
    let sub = fs.mkdir(&alice(), d.ino, "sub", 0o755).await.unwrap();
    let parsed = |b: &[u8]| owfs_meta::acl::Acl::parse(b).unwrap();
    assert_eq!(parsed(&fs.default_acl(sub.ino).await.unwrap().unwrap()), parsed(&def));
}

fn acl(entries: &[(u16, u16, u32)]) -> Vec<u8> {
    let mut b = 2u32.to_le_bytes().to_vec();
    for &(t, p, id) in entries {
        b.extend_from_slice(&t.to_le_bytes());
        b.extend_from_slice(&p.to_le_bytes());
        b.extend_from_slice(&id.to_le_bytes());
    }
    b
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readdir_pages_and_change_counter() {
    let c = cluster(LEVEL_POSIX).await;
    let fs = fs(&c).await;
    let r = root();
    let d = fs.mkdir(&r, ROOT, "d", 0o755).await.unwrap();
    for i in 0..50 {
        fs.mknod(&r, d.ino, &format!("e{i}"), 0o644, 0).await.unwrap();
    }
    let ch0 = fs.getattr(d.ino).await.unwrap().change;
    let mut names = Vec::new();
    let mut after = 0;
    loop {
        let page = fs.readdir(&r, d.ino, after, 7).await.unwrap();
        let Some(last) = page.last() else { break };
        after = last.cookie;
        names.extend(page.into_iter().map(|e| e.name));
    }
    names.sort();
    assert_eq!(names.len(), 50);
    fs.unlink(&r, d.ino, "e3").await.unwrap();
    assert!(fs.getattr(d.ino).await.unwrap().change > ch0, "directory change counter moves");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_close_to_open_between_clients() {
    let c = cluster(LEVEL_POSIX).await;
    let (a, b) = (fs(&c).await, fs(&c).await);
    let r = root();
    let (f, h) = a.create(&r, ROOT, "f", 0o644, libc::O_RDWR, true).await.unwrap();
    let data: Vec<u8> = (0..200_000u32).map(|i| ((i * 7) >> 3) as u8).collect();
    let w = a.write(h, 0, &data).await.unwrap();
    assert_eq!(w.size, data.len() as u64);
    let committed = a.commit(h).await.unwrap();
    assert!(committed.change > 0);
    a.release(h).await.unwrap();
    let hb = b.open(&r, f.ino, libc::O_RDWR).await.unwrap();
    assert_eq!(b.read(hb, 0, data.len() as u32 + 10).await.unwrap(), data);
    assert_eq!(b.read(hb, data.len() as u64, 10).await.unwrap(), b"");
    // Append mode writes at the end whatever the offset.
    b.release(hb).await.unwrap();
    let hb = b.open(&r, f.ino, libc::O_WRONLY | libc::O_APPEND).await.unwrap();
    b.write(hb, 0, b"tail").await.unwrap();
    b.release(hb).await.unwrap();
    let ha = a.open(&r, f.ino, libc::O_RDONLY).await.unwrap();
    assert_eq!(a.read(ha, data.len() as u64, 10).await.unwrap(), b"tail");
    assert_eq!(a.write(ha, 0, b"x").await, Err(Errno::EBADF));
    a.release(ha).await.unwrap();
    // O_TRUNC / ftruncate.
    let ha = a.open(&r, f.ino, libc::O_RDWR | libc::O_TRUNC).await.unwrap();
    assert_eq!(a.getattr(f.ino).await.unwrap().size, 0);
    a.setattr(&r, f.ino, SetAttr { size: Some(10_000), ..Default::default() }, Some(ha)).await.unwrap();
    assert_eq!(a.read(ha, 0, 20_000).await.unwrap(), vec![0u8; 10_000]);
    a.release(ha).await.unwrap();
}


#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn locks_between_clients() {
    let c = cluster(LEVEL_POSIX).await;
    let (a, b) = (Arc::new(fs(&c).await), Arc::new(fs(&c).await));
    let r = root();
    let (f, ha) = a.create(&r, ROOT, "db", 0o644, libc::O_RDWR, true).await.unwrap();
    let hb = b.open(&r, f.ino, libc::O_RDWR).await.unwrap();
    use owfs_posix::{LockKind::Posix, LockType::*};
    assert!(a.lock(f.ino, b"pa", Posix, Write, 0, 99, 11, false).await.unwrap().granted);
    let denied = b.lock(f.ino, b"pb", Posix, Read, 10, 10, 22, false).await.unwrap();
    assert!(!denied.granted);
    assert_eq!(denied.conflict.as_ref().map(|l| (l.pid, l.start, l.end)), Some((11, 0, 99)));
    assert_eq!(b.test_lock(f.ino, b"pb", Posix, Read, 100, 200, 22).await.unwrap(), None);
    // b blocks; a writes under its lock and unlocks: b gets the lock and
    // sees a's data (unlock flushes, lock revalidates).
    let b2 = b.clone();
    let waiter = tokio::spawn(async move { b2.lock(f.ino, b"pb", Posix, Write, 0, 9, 22, true).await });
    a.write(ha, 0, b"locked write").await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!waiter.is_finished());
    a.unlock(f.ino, b"pa", Posix, 0, owfs_posix::EOF).await.unwrap();
    assert!(waiter.await.unwrap().unwrap().granted);
    assert_eq!(b.read(hb, 0, 12).await.unwrap(), b"locked write");
    // Closing a's session releases everything it holds.
    assert!(a.lock(f.ino, b"pa", Posix, Write, 50, 60, 11, false).await.unwrap().granted);
    a.shutdown().await;
    assert!(b.lock(f.ino, b"pb", Posix, Write, 50, 60, 22, false).await.unwrap().granted);
    b.unlock_all(f.ino, b"pb").await.unwrap();
    b.release(hb).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unlinked_open_files_live_until_closed() {
    let c = cluster(LEVEL_POSIX).await;
    let (a, b) = (fs(&c).await, fs(&c).await);
    let r = root();
    let (f, ha) = a.create(&r, ROOT, "tmpfile", 0o644, libc::O_RDWR, true).await.unwrap();
    a.write(ha, 0, b"still here").await.unwrap();
    a.commit(ha).await.unwrap();
    // Another client unlinks it: a keeps reading and writing.
    b.unlink(&r, ROOT, "tmpfile").await.unwrap();
    assert_eq!(b.lookup(&r, ROOT, "tmpfile").await, Err(Errno::ENOENT));
    assert_eq!(a.read(ha, 0, 10).await.unwrap(), b"still here");
    a.write(ha, 10, b"!").await.unwrap();
    a.commit(ha).await.unwrap();
    assert_eq!(a.getattr(f.ino).await.unwrap().nlink, 0);
    // Rename over an open file keeps that one alive too.
    let (g, hg) = a.create(&r, ROOT, "g", 0o644, libc::O_RDWR, true).await.unwrap();
    a.write(hg, 0, b"old g").await.unwrap();
    a.commit(hg).await.unwrap();
    let (_n, hn) = b.create(&r, ROOT, "new", 0o644, libc::O_RDWR, true).await.unwrap();
    b.release(hn).await.unwrap();
    b.rename(&r, ROOT, "new", ROOT, "g", 0).await.unwrap();
    assert_eq!(a.read(hg, 0, 5).await.unwrap(), b"old g");
    // Last close frees them.
    a.release(ha).await.unwrap();
    a.release(hg).await.unwrap();
    assert_eq!(a.getattr(f.ino).await, Err(Errno::ENOENT));
    assert_eq!(a.getattr(g.ino).await, Err(Errno::ENOENT));
    // A client that goes away without closing: its orphans go with its session.
    let (h, hh) = b.create(&r, ROOT, "h", 0o644, libc::O_RDWR, true).await.unwrap();
    a.unlink(&r, ROOT, "h").await.unwrap();
    assert!(a.getattr(h.ino).await.is_ok());
    let _ = hh;
    b.shutdown().await;
    assert_eq!(a.getattr(h.ino).await, Err(Errno::ENOENT));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reader_caches_until_first_write_revokes() {
    let c = cluster(LEVEL_POSIX).await;
    let (a, b) = (Arc::new(fs(&c).await), Arc::new(fs(&c).await));
    a.start_caching();
    b.start_caching();
    let invalidated = Arc::new(std::sync::Mutex::new(Vec::new()));
    let seen = invalidated.clone();
    b.set_invalidator(Arc::new(move |ino| seen.lock().unwrap().push(ino)));
    let r = root();
    let (f, ha) = a.create(&r, ROOT, "shared", 0o644, libc::O_RDWR, true).await.unwrap();
    a.write(ha, 0, b"version 1").await.unwrap();
    a.release(ha).await.unwrap();

    // b reads and caches (holds a read grant across opens).
    let hb = b.open(&r, f.ino, libc::O_RDONLY).await.unwrap();
    assert!(b.keep_cache(f.ino).await);
    assert_eq!(b.read(hb, 0, 9).await.unwrap(), b"version 1");

    // a's first write revokes b's cache before it happens; b, still open,
    // sees the new data on its next read without reopening.
    let ha = a.open(&r, f.ino, libc::O_RDWR).await.unwrap();
    a.write(ha, 0, b"version 2").await.unwrap();
    assert!(!b.keep_cache(f.ino).await, "b's grant was revoked");
    assert_eq!(*invalidated.lock().unwrap(), vec![f.ino], "front end told to drop its pages");
    a.commit(ha).await.unwrap();
    assert_eq!(b.read(hb, 0, 9).await.unwrap(), b"version 2");

    // b reading again takes a read grant back, which revokes a's write
    // grant: a flushes first, so b sees a's buffered write too.
    a.write(ha, 0, b"version 3").await.unwrap();
    b.release(hb).await.unwrap();
    let hb = b.open(&r, f.ino, libc::O_RDONLY).await.unwrap();
    assert_eq!(b.read(hb, 0, 9).await.unwrap(), b"version 3");
    b.release(hb).await.unwrap();
    a.release(ha).await.unwrap();

    // A reader that goes away without answering delays a writer by at
    // most the session lease, never forever.
    let hb = b.open(&r, f.ino, libc::O_RDONLY).await.unwrap();
    let _ = hb;
    let gone = b.session_id().unwrap();
    drop(b); // no more polls or renewals from b
    let t = std::time::Instant::now();
    let ha = a.open(&r, f.ino, libc::O_RDWR).await.unwrap();
    a.write(ha, 0, b"version 4").await.unwrap();
    assert!(t.elapsed() < std::time::Duration::from_secs(25), "writer waited {:?} for unreachable reader {gone}", t.elapsed());
    a.release(ha).await.unwrap();
}

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(13).wrapping_add(seed)).collect()
}

/// P3: new files are packed into the client's file log; small files closed
/// together share segments; partial-block writes, truncate (tail zeroed),
/// holes, multi-segment files; striped files keep working beside them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn packed_files_share_segments() {
    let c = cluster(LEVEL_POSIX).await;
    let (a, b) = (Arc::new(fs(&c).await), fs(&c).await);
    let r = root();

    // 16 small files written and closed concurrently.
    let mut tasks = Vec::new();
    for n in 0..16u8 {
        let a = a.clone();
        tasks.push(tokio::spawn(async move {
            let (f, h) = a.create(&root(), ROOT, &format!("s{n}"), 0o644, libc::O_RDWR, true).await.unwrap();
            a.write(h, 0, &pattern(300 + n as usize * 700, n)).await.unwrap();
            assert_eq!(a.is_packed(f.ino).await, Some(true));
            a.release(h).await.unwrap();
            f.ino
        }));
    }
    let mut inos = Vec::new();
    for t in tasks {
        inos.push(t.await.unwrap());
    }
    let mut segs = std::collections::BTreeSet::new();
    for (n, &ino) in inos.iter().enumerate() {
        let map = a.meta().file_map(ino).await.unwrap();
        assert_eq!(map.len(), 1, "one run per small file");
        segs.insert((map[0].1.epoch, map[0].1.seg));
        let h = b.open(&r, ino, libc::O_RDONLY).await.unwrap();
        assert_eq!(b.read(h, 0, 1 << 20).await.unwrap(), pattern(300 + n * 700, n as u8), "file {n} via the other client");
        b.release(h).await.unwrap();
    }
    assert!(segs.len() < inos.len(), "concurrent flushes share segments ({} segments for {} files)", segs.len(), inos.len());
    assert_eq!(a.meta().flogs(0).await.unwrap().len(), 1, "one file log for the client");

    // A write straddling a block boundary (read-modify-write of both).
    let f0 = inos[15];
    let h = a.open(&r, f0, libc::O_RDWR).await.unwrap();
    a.write(h, 4090, b"0123456789AB").await.unwrap();
    a.release(h).await.unwrap();
    let mut want = pattern(300 + 15 * 700, 15);
    want[4090..4102].copy_from_slice(b"0123456789AB");
    let hb = b.open(&r, f0, libc::O_RDONLY).await.unwrap();
    assert_eq!(b.read(hb, 0, 1 << 20).await.unwrap(), want);
    b.release(hb).await.unwrap();

    // Truncate into a block, then extend: the old tail reads as zeros.
    let (t, h) = a.create(&r, ROOT, "t", 0o644, libc::O_RDWR, true).await.unwrap();
    a.write(h, 0, &[0xaa; 10_000]).await.unwrap();
    a.commit(h).await.unwrap();
    a.setattr(&r, t.ino, SetAttr { size: Some(5000), ..Default::default() }, Some(h)).await.unwrap();
    a.setattr(&r, t.ino, SetAttr { size: Some(9000), ..Default::default() }, Some(h)).await.unwrap();
    a.release(h).await.unwrap();
    let hb = b.open(&r, t.ino, libc::O_RDONLY).await.unwrap();
    let got = b.read(hb, 0, 20_000).await.unwrap();
    assert_eq!(got.len(), 9000);
    assert!(got[..5000].iter().all(|&x| x == 0xaa) && got[5000..].iter().all(|&x| x == 0), "tail zeroed by the truncate");
    b.release(hb).await.unwrap();

    // A hole, then 6 MiB (more than one segment holds at 4+2).
    let (big, h) = a.create(&r, ROOT, "big", 0o644, libc::O_RDWR, true).await.unwrap();
    let data = pattern(6 << 20, 7);
    for (i, piece) in data.chunks(128 << 10).enumerate() {
        a.write(h, (1 << 20) + (i << 17) as u64, piece).await.unwrap();
    }
    a.release(h).await.unwrap();
    assert!(a.meta().file_map(big.ino).await.unwrap().len() >= 2, "split over segments");
    let hb = b.open(&r, big.ino, libc::O_RDONLY).await.unwrap();
    assert_eq!(b.read(hb, 0, 1 << 20).await.unwrap(), vec![0u8; 1 << 20], "the hole");
    for off in [0usize, 4 << 20, (6 << 20) - 100_000] {
        assert_eq!(b.read(hb, (1 << 20) + off as u64, 100_000).await.unwrap(), data[off..off + 100_000].to_vec(), "at {off}");
    }
    b.release(hb).await.unwrap();

    // A big sequential write (past one 8 MiB write-back buffer) into a new
    // file goes striped before anything is committed packed.
    let (huge, h) = a.create(&r, ROOT, "huge", 0o644, libc::O_RDWR, true).await.unwrap();
    let data = pattern(10 << 20, 9);
    for (i, piece) in data.chunks(128 << 10).enumerate() {
        a.write(h, (i << 17) as u64, piece).await.unwrap();
    }
    assert_eq!(a.is_packed(huge.ino).await, Some(false), "switched to stripes");
    a.release(h).await.unwrap();
    assert!(a.meta().file_map(huge.ino).await.unwrap().is_empty(), "no extents in metadata");
    let hb = b.open(&r, huge.ino, libc::O_RDONLY).await.unwrap();
    for off in [0usize, (8 << 20) - 3000, (10 << 20) - 50_000] {
        assert_eq!(b.read(hb, off as u64, 50_000).await.unwrap(), data[off..off + 50_000].to_vec(), "at {off}");
    }
    b.release(hb).await.unwrap();

    // A client with packing off writes striped files; the packing client
    // keeps them striped.
    let s = PosixFs::connect(&c.url, Options { packed: false, ..Default::default() }).await.unwrap();
    let (sf, h) = s.create(&r, ROOT, "striped", 0o644, libc::O_RDWR, true).await.unwrap();
    s.write(h, 0, &pattern(50_000, 3)).await.unwrap();
    s.release(h).await.unwrap();
    assert!(a.meta().file_map(sf.ino).await.unwrap().is_empty());
    let h = a.open(&r, sf.ino, libc::O_RDWR).await.unwrap();
    assert_eq!(a.is_packed(sf.ino).await, Some(false));
    a.write(h, 50_000, b"more").await.unwrap();
    a.release(h).await.unwrap();
    let h = s.open(&r, sf.ino, libc::O_RDONLY).await.unwrap();
    let mut want = pattern(50_000, 3);
    want.extend_from_slice(b"more");
    assert_eq!(s.read(h, 0, 100_000).await.unwrap(), want);
    s.release(h).await.unwrap();
    a.shutdown().await;
}

/// Does any chunk server image hold `needle`?
fn on_disk(c: &Cluster, needle: &[u8]) -> bool {
    (0..6).any(|i| {
        let b = std::fs::read(c._dir.path().join(format!("cs{i}.img"))).unwrap();
        b.windows(needle.len()).any(|w| w == needle)
    })
}

/// A recognisable block pattern: `tag` repeated.
fn marked(tag: &[u8], len: usize) -> Vec<u8> {
    tag.iter().copied().cycle().take(len).collect()
}

/// Give filesystem 0 a key generation wrapped by the KMS master key
/// (as `owfsctl fs keys enable` / `new-generation` do).
async fn fs_key_gen(fs: &PosixFs, kms: &owfs_crypt::kms::Kms, gen: u8) {
    use base64::Engine;
    use owfs_meta::tenancy::{FsCrypt, FsKey, FS_CRYPT_FMT};
    let w = kms.wrap(owfs_crypt::kms::fs_key_ino(0), &owfs_crypt::kms::new_fs_key()).await.unwrap();
    let key = FsKey { gen, provider: w.provider.clone(), kek: w.kek.clone(), wrapped: base64::engine::general_purpose::STANDARD.encode(&w.wrapped), retired: false };
    let cur = fs.meta().filesystem(0).await.unwrap().fs.crypt;
    let expect_gens = cur.as_ref().map(|c| c.keys.iter().map(|k| k.gen).collect()).unwrap_or_default();
    let mut keys = cur.map(|c| c.keys).unwrap_or_default();
    keys.push(key);
    let crypt = FsCrypt { fmt: FS_CRYPT_FMT, keys, encrypt_new: true };
    fs.meta().fs_set_keys(0, &owfs_meta::access::FsKeysReq { expect_gens, crypt: Some(crypt) }).await.unwrap();
}

/// Encrypted filesystem (`LEVEL_FILE_CRYPT`): new POSIX files, packed and
/// striped, are ciphertext on the chunk servers; files written before
/// encryption was turned on stay plaintext and readable next to them;
/// after the filesystem key is rotated new file-log epochs use the new
/// generation and old data still reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_filesystem_files_are_ciphertext() {
    let c = cluster(LEVEL_POSIX).await;
    let kek_dir = c._dir.path().join("kek");
    owfs_crypt::kms::FileKms::generate(&kek_dir).unwrap();
    // The client side reads OWFS_KMS once per process; only this test in
    // this binary uses keys.
    std::env::set_var("OWFS_KMS", format!("file:{}", kek_dir.display()));
    let kms = owfs_crypt::kms::Kms::parse(&format!("file:{}", kek_dir.display()), &|_| None).unwrap();
    let r = root();
    let striped_opts = || Options { packed: false, ..Options::default() };

    // Before: one packed and one striped plaintext file.
    let a = fs(&c).await;
    let s0 = PosixFs::connect(&c.url, striped_opts()).await.unwrap();
    let old_p = marked(b"OLD-PLAIN-PACKED", 6000);
    let old_s = marked(b"OLD-PLAIN-STRIPE", 70000);
    let (fp, h) = a.create(&r, ROOT, "old-packed", 0o644, libc::O_RDWR, true).await.unwrap();
    a.write(h, 0, &old_p).await.unwrap();
    a.release(h).await.unwrap();
    let (fs_, h) = s0.create(&r, ROOT, "old-striped", 0o644, libc::O_RDWR, true).await.unwrap();
    s0.write(h, 0, &old_s).await.unwrap();
    s0.release(h).await.unwrap();

    fs_key_gen(&a, &kms, 1).await;

    // After: new clients (fresh caches) write encrypted files.
    let b = fs(&c).await;
    let s1 = PosixFs::connect(&c.url, striped_opts()).await.unwrap();
    let new_p = marked(b"NEW-SECRET-PACKD", 6000);
    let new_s = marked(b"NEW-SECRET-STRIP", 70000);
    let (np, h) = b.create(&r, ROOT, "new-packed", 0o644, libc::O_RDWR, true).await.unwrap();
    b.write(h, 0, &new_p).await.unwrap();
    assert_eq!(b.is_packed(np.ino).await, Some(true));
    b.release(h).await.unwrap();
    let (ns, h) = s1.create(&r, ROOT, "new-striped", 0o644, libc::O_RDWR, true).await.unwrap();
    s1.write(h, 0, &new_s).await.unwrap();
    assert_eq!(s1.is_packed(ns.ino).await, Some(false));
    s1.release(h).await.unwrap();

    // Metadata: both new files have keys; the packed one's log is encrypted.
    for ino in [np.ino, ns.ino] {
        assert!(b.meta().inode(ino).await.unwrap().crypt.is_some(), "new file {ino} has keys");
    }
    let map = b.meta().file_map(np.ino).await.unwrap();
    let log = b.meta().inode(map[0].1.log).await.unwrap();
    assert!(log.crypt.is_some(), "packed into an encrypted log");
    assert_eq!(log.seg.as_ref().unwrap().key_gen(map[0].1.epoch), Some(1));
    assert!(b.meta().inode(fp.ino).await.unwrap().crypt.is_none());

    // On disk: old data in the clear (so the scan works), new data never.
    assert!(on_disk(&c, b"OLD-PLAIN-PACKED") && on_disk(&c, b"OLD-PLAIN-STRIPE"), "plaintext of the old files is on disk");
    assert!(!on_disk(&c, b"NEW-SECRET-PACKD"), "packed plaintext on disk");
    assert!(!on_disk(&c, b"NEW-SECRET-STRIP"), "striped plaintext on disk");

    // Mixed filesystem: another client reads all four.
    let d = fs(&c).await;
    for (ino, want) in [(fp.ino, &old_p), (fs_.ino, &old_s), (np.ino, &new_p), (ns.ino, &new_s)] {
        let h = d.open(&r, ino, libc::O_RDONLY).await.unwrap();
        assert_eq!(&d.read(h, 0, 1 << 20).await.unwrap(), want, "file {ino}");
        d.release(h).await.unwrap();
    }
    // An old plaintext packed file rewritten now goes to an encrypted log.
    let h = d.open(&r, fp.ino, libc::O_RDWR).await.unwrap();
    d.write(h, 0, b"rewritten").await.unwrap();
    d.release(h).await.unwrap();
    let ext = d.meta().file_map(fp.ino).await.unwrap()[0].1;
    assert!(d.meta().inode(ext.log).await.unwrap().crypt.is_some());

    // Rotation: a second filesystem key generation. A client that opens
    // a log now adds a derived generation for it; new epochs use it.
    fs_key_gen(&a, &kms, 2).await;
    // Give the logs back so the next client adopts one (its first epoch
    // then reloads the keys).
    b.shutdown().await;
    d.shutdown().await;
    let e = fs(&c).await;
    let rot = marked(b"ROTATED-SECRET-X", 5000);
    let (fr, h) = e.create(&r, ROOT, "rotated", 0o644, libc::O_RDWR, true).await.unwrap();
    e.write(h, 0, &rot).await.unwrap();
    e.release(h).await.unwrap();
    let ext = e.meta().file_map(fr.ino).await.unwrap()[0].1;
    let log = e.meta().inode(ext.log).await.unwrap();
    let keys = &log.crypt.as_ref().unwrap().keys;
    assert_eq!(keys.iter().map(|k| (k.gen, k.kek.as_str())).collect::<Vec<_>>(), vec![(1, "0/1"), (2, "0/2")], "the adopted log picked up the new generation");
    assert_eq!(log.seg.as_ref().unwrap().key_gen(ext.epoch), Some(2));
    assert!(!on_disk(&c, b"ROTATED-SECRET-X"));
    for (ino, want) in [(np.ino, &new_p), (fr.ino, &rot)] {
        let h = e.open(&r, ino, libc::O_RDONLY).await.unwrap();
        assert_eq!(&e.read(h, 0, 1 << 20).await.unwrap(), want, "file {ino} after rotation");
        e.release(h).await.unwrap();
    }
}
