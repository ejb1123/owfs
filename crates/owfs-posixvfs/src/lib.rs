//! The gateways' backend on a real cluster: [`owfs_vfs::Vfs`] over
//! posixfs's [`owfs_posix::PosixFs`].
//!
//! Differences bridged here:
//! - `PosixFs` reads and writes through open handles; stateless protocols
//!   (NFSv3, S3) don't open. Each inode in use gets one I/O handle, opened
//!   as root and kept while it is busy (closed after [`IDLE`] without I/O,
//!   which also commits: close-to-open for other clients). Permission is
//!   checked per call, with the owner override NFS servers use.
//! - Protocol opens ([`Vfs::open`]) are real `PosixFs` opens, so an open file
//!   survives its unlink.
//! - Lock owners: `(client, owner)` becomes one opaque owner
//!   (`u16 len | client | owner`); per-client release is tracked here.

use owfs_meta::fs::{Kind, XattrMode};
use owfs_posix::{Caller as PCaller, Errno, Handle, LockKind, LockType, PosixFs, EOF};
use owfs_vfs::*;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

/// An I/O handle unused this long is closed (committing its writes).
pub const IDLE: Duration = Duration::from_secs(5);

const R: u32 = 4;
const W: u32 = 2;
const X: u32 = 1;

struct IoHandle {
    h: Handle,
    last: Instant,
    /// The inode's change counter when we last synced with it (open, our
    /// own commits). Anything else means another client changed the file.
    change: u64,
}

pub struct PosixVfs {
    fs: Arc<PosixFs>,
    root: Ino,
    io: Mutex<HashMap<Ino, IoHandle>>,
    pins: Mutex<HashMap<Ino, Vec<Handle>>>,
    /// client → (ino, opaque owner) locks were granted for.
    held: StdMutex<HashMap<Vec<u8>, HashSet<(Ino, Vec<u8>)>>>,
}

fn err(e: Errno) -> VfsError {
    match e.0 {
        libc::EPERM => VfsError::Perm,
        libc::ENOENT => VfsError::NoEnt,
        libc::EACCES => VfsError::Access,
        libc::EEXIST => VfsError::Exist,
        libc::EXDEV => VfsError::XDev,
        libc::ENOTDIR => VfsError::NotDir,
        libc::EISDIR => VfsError::IsDir,
        libc::EINVAL => VfsError::Inval,
        libc::EFBIG => VfsError::FBig,
        libc::ENOSPC => VfsError::NoSpc,
        libc::EROFS => VfsError::RoFs,
        libc::EMLINK => VfsError::MLink,
        libc::ENAMETOOLONG => VfsError::NameTooLong,
        libc::ENOTEMPTY => VfsError::NotEmpty,
        libc::EDQUOT => VfsError::DQuot,
        libc::ESTALE => VfsError::Stale,
        libc::EOPNOTSUPP => VfsError::NotSupp,
        libc::EBUSY | libc::EAGAIN => VfsError::Busy,
        libc::ELOOP => VfsError::Loop,
        libc::ENODATA => VfsError::NoData,
        libc::ERANGE | libc::E2BIG => VfsError::TooBig,
        n => VfsError::Io(format!("errno {n}")),
    }
}

fn kind(k: Kind) -> FileType {
    match k {
        Kind::File => FileType::File,
        Kind::Dir => FileType::Dir,
        Kind::Symlink => FileType::Symlink,
        Kind::Fifo => FileType::Fifo,
        Kind::Socket => FileType::Socket,
        Kind::CharDev => FileType::CharDev,
        Kind::BlockDev => FileType::BlockDev,
    }
}

fn attr(a: &owfs_posix::Attr) -> Attr {
    let rdev = a.rdev as libc::dev_t;
    Attr {
        ino: a.ino,
        generation: a.gen,
        kind: kind(a.kind),
        mode: a.mode & 0o7777,
        nlink: a.nlink,
        uid: a.uid,
        gid: a.gid,
        size: a.size,
        used: a.blocks * 512,
        rdev: (libc::major(rdev), libc::minor(rdev)),
        atime_ns: a.atime_ns,
        mtime_ns: a.mtime_ns,
        ctime_ns: a.ctime_ns,
        btime_ns: a.ctime_ns,
        change: a.change,
        // Tenancy puts the filesystem id in the inode's top bits.
        fsid: 1 + (a.ino >> 40),
    }
}

fn pc(c: &Caller) -> PCaller {
    PCaller { uid: c.uid, gid: c.gid, groups: c.groups.clone(), umask: None }
}

/// `(client, owner)` as one opaque lock owner.
fn opaque(o: &LockOwner) -> Vec<u8> {
    let mut v = Vec::with_capacity(2 + o.client.len() + o.owner.len());
    v.extend_from_slice(&(o.client.len().min(u16::MAX as usize) as u16).to_be_bytes());
    v.extend_from_slice(&o.client[..o.client.len().min(u16::MAX as usize)]);
    v.extend_from_slice(&o.owner);
    v
}

fn owner_of(l: &owfs_posix::Lock) -> LockOwner {
    let b = &l.owner.owner.0;
    if b.len() >= 2 {
        let n = u16::from_be_bytes([b[0], b[1]]) as usize;
        if b.len() >= 2 + n {
            return LockOwner { client: b[2..2 + n].to_vec(), owner: b[2 + n..].to_vec() };
        }
    }
    // Someone else's lock (FUSE mount): name it by its session.
    LockOwner { client: l.owner.session.to_be_bytes().to_vec(), owner: b.clone() }
}

fn range(start: u64, len: u64) -> (u64, u64) {
    let end = if len == 0 { EOF } else { start.saturating_add(len - 1).min(EOF) };
    (start, end)
}

fn lock_back(l: &owfs_posix::Lock) -> Lock {
    let len = if l.end == EOF { 0 } else { l.end - l.start + 1 };
    Lock {
        owner: owner_of(l),
        kind: if l.typ == LockType::Write { LockKind_::Write } else { LockKind_::Read },
        start: l.start,
        len,
    }
}

use owfs_vfs::LockKind as LockKind_;

impl PosixVfs {
    /// Serve `fs`; `root` is the directory the gateway sees as "/" (the
    /// cluster root, or a filesystem's root with tenancy).
    pub fn new(fs: Arc<PosixFs>, root: Ino) -> Arc<Self> {
        let me = Arc::new(PosixVfs {
            fs,
            root,
            io: Mutex::new(HashMap::new()),
            pins: Mutex::new(HashMap::new()),
            held: StdMutex::new(HashMap::new()),
        });
        tokio::spawn(reaper(Arc::downgrade(&me)));
        me
    }

    pub fn posix(&self) -> &PosixFs {
        &self.fs
    }

    /// The I/O handle for `ino`, opening one if needed. A handle whose
    /// file was changed by another client (another gateway, a FUSE mount)
    /// is closed and reopened, so cached data never goes stale: S3 needs
    /// read-after-write across gateways. Costs one metadata read per call.
    async fn io(&self, ino: Ino) -> Result<Handle> {
        let now = self.fs.getattr(ino).await.map_err(err)?.change;
        let stale = {
            let mut io = self.io.lock().await;
            match io.get_mut(&ino) {
                Some(h) if h.change == now => {
                    h.last = Instant::now();
                    return Ok(h.h);
                }
                Some(_) => io.remove(&ino).map(|h| h.h),
                None => None,
            }
        };
        if let Some(h) = stale {
            // Commits anything we buffered, then drops the stale cache.
            let _ = self.fs.release(h).await;
        }
        let h = self.fs.open(&PCaller::root(), ino, libc::O_RDWR).await.map_err(err)?;
        let change = self.fs.getattr(ino).await.map_err(err)?.change;
        let mut io = self.io.lock().await;
        if let Some(other) = io.get(&ino) {
            let o = other.h;
            drop(io);
            let _ = self.fs.release(h).await;
            return Ok(o);
        }
        io.insert(ino, IoHandle { h, last: Instant::now(), change });
        Ok(h)
    }

    /// We committed: our view is current again.
    async fn synced(&self, ino: Ino, change: u64) {
        if let Some(h) = self.io.lock().await.get_mut(&ino) {
            h.change = change;
        }
    }

    /// Close idle I/O handles (and all of them with `all`).
    pub async fn flush_idle(&self, all: bool) {
        let done: Vec<Handle> = {
            let mut io = self.io.lock().await;
            let now = Instant::now();
            let old: Vec<Ino> = io.iter().filter(|(_, h)| all || now - h.last > IDLE).map(|(i, _)| *i).collect();
            old.into_iter().filter_map(|i| io.remove(&i)).map(|h| h.h).collect()
        };
        for h in done {
            if let Err(e) = self.fs.release(h).await {
                tracing::warn!(error = %e, "closing an idle file failed");
            }
        }
    }

    /// Per-call permission for stateless I/O: mode/ACL check, owner override.
    async fn may(&self, c: &Caller, ino: Ino, want: u32) -> Result<()> {
        if c.uid == 0 {
            return Ok(());
        }
        match self.fs.access(&pc(c), ino, want).await {
            Ok(()) => Ok(()),
            Err(e) if e == Errno::EACCES => {
                let a = self.fs.getattr(ino).await.map_err(err)?;
                if a.uid == c.uid {
                    Ok(())
                } else {
                    Err(VfsError::Access)
                }
            }
            Err(e) => Err(err(e)),
        }
    }

    fn track(&self, o: &LockOwner, ino: Ino, opaque: Vec<u8>) {
        self.held.lock().unwrap().entry(o.client.clone()).or_default().insert((ino, opaque));
    }
}

/// Open the cluster a backend spec names: `owfs:<meta urls>[#<filesystem>]`
/// (comma-separated metadata URLs; a filesystem name for tenancy, default
/// the cluster's default filesystem). Auth: the cluster or tenant token
/// from `$OWFS_TOKEN`, `$OWFS_TOKEN_FILE` or /etc/owfs/token.
pub async fn connect(spec: &str) -> std::result::Result<Arc<PosixVfs>, String> {
    let rest = spec.strip_prefix("owfs:").ok_or_else(|| format!("backend {spec:?}: want owfs:<meta url>[#fs]"))?;
    let (urls, fsname) = match rest.split_once('#') {
        Some((u, f)) => (u, Some(f)),
        None => (rest, None),
    };
    let fs = PosixFs::connect(urls, owfs_posix::Options::default()).await.map_err(|e| format!("{urls}: {e}"))?;
    let root = match fsname {
        None | Some("") | Some("default") => owfs_meta::fs::ROOT,
        Some(name) => {
            let all = fs.meta().filesystems().await.map_err(|e| format!("listing filesystems: {e}"))?;
            all.iter().find(|f| f.fs.name == name).map(|f| f.root).ok_or_else(|| format!("no filesystem {name:?}"))?
        }
    };
    if !fs.posix_enabled() {
        tracing::warn!("cluster feature level below POSIX: no uid/gid, symlinks, xattrs or locks until `owfsctl cluster upgrade`");
    }
    Ok(PosixVfs::new(Arc::new(fs), root))
}

async fn reaper(me: Weak<PosixVfs>) {
    loop {
        tokio::time::sleep(IDLE / 2).await;
        match me.upgrade() {
            Some(v) => v.flush_idle(false).await,
            None => return,
        }
    }
}

impl Vfs for PosixVfs {
    fn root(&self) -> Ino {
        self.root
    }

    async fn getattr(&self, ino: Ino) -> Result<Attr> {
        self.fs.getattr(ino).await.map(|a| attr(&a)).map_err(err)
    }

    async fn setattr(&self, c: &Caller, ino: Ino, set: SetAttr) -> Result<Attr> {
        let s = owfs_posix::SetAttr {
            mode: set.mode,
            uid: set.uid,
            gid: set.gid,
            size: set.size,
            atime: set.atime.map(|t| match t {
                SetTime::Now => owfs_posix::SetTime::Now,
                SetTime::At(n) => owfs_posix::SetTime::At(n),
            }),
            mtime: set.mtime.map(|t| match t {
                SetTime::Now => owfs_posix::SetTime::Now,
                SetTime::At(n) => owfs_posix::SetTime::At(n),
            }),
        };
        // A size change goes through the I/O handle so buffered writes and
        // the truncate stay ordered.
        let h = if s.size.is_some() { self.io.lock().await.get(&ino).map(|h| h.h) } else { None };
        self.fs.setattr(&pc(c), ino, s, h).await.map(|a| attr(&a)).map_err(err)
    }

    async fn lookup(&self, c: &Caller, dir: Ino, name: &str) -> Result<Attr> {
        match name {
            "." | ".." => {
                self.fs.access(&pc(c), dir, X).await.map_err(err)?;
                let target = if name == "." || dir == self.root { dir } else { self.fs.parent(dir).await.map_err(err)? };
                self.getattr(target).await
            }
            _ => self.fs.lookup(&pc(c), dir, name).await.map(|a| attr(&a)).map_err(err),
        }
    }

    async fn access(&self, c: &Caller, ino: Ino, mask: u32) -> Result<u32> {
        let a = self.getattr(ino).await?;
        let dir = a.kind == FileType::Dir;
        let pcaller = pc(c);
        let mut can = 0u32;
        for bit in [R, W, X] {
            if self.fs.access(&pcaller, ino, bit).await.is_ok() {
                can |= bit;
            }
        }
        let mut out = 0;
        if mask & access::READ != 0 && can & R != 0 {
            out |= access::READ;
        }
        if mask & access::LOOKUP != 0 && dir && can & X != 0 {
            out |= access::LOOKUP;
        }
        if can & W != 0 {
            out |= mask & (access::MODIFY | access::EXTEND);
        }
        if mask & access::DELETE != 0 && dir && can & (W | X) == W | X {
            out |= access::DELETE;
        }
        if mask & access::EXECUTE != 0 && !dir && can & X != 0 {
            out |= access::EXECUTE;
        }
        Ok(out)
    }

    async fn read(&self, c: &Caller, ino: Ino, off: u64, len: u32) -> Result<(Vec<u8>, bool)> {
        self.may(c, ino, R).await?;
        let h = self.io(ino).await?;
        let d = self.fs.read(h, off, len).await.map_err(err)?;
        let eof = (d.len() as u32) < len;
        Ok((d, eof))
    }

    async fn write(&self, c: &Caller, ino: Ino, off: u64, data: &[u8], stable: Stable) -> Result<WriteResult> {
        self.may(c, ino, W).await?;
        let h = self.io(ino).await?;
        let r = self.fs.write(h, off, data).await.map_err(err)?;
        let (a, committed) = if stable == Stable::Unstable {
            (self.fs.getattr(ino).await.map_err(err)?, Stable::Unstable)
        } else {
            let a = self.fs.commit(h).await.map_err(err)?;
            self.synced(ino, a.change).await;
            (a, Stable::FileSync)
        };
        Ok(WriteResult { count: r.written, committed, attr: attr(&a) })
    }

    async fn commit(&self, _c: &Caller, ino: Ino) -> Result<Attr> {
        let h = self.io.lock().await.get(&ino).map(|h| h.h);
        match h {
            Some(h) => {
                let a = self.fs.commit(h).await.map_err(err)?;
                self.synced(ino, a.change).await;
                Ok(attr(&a))
            }
            None => {
                self.fs.flush_file(ino).await.map_err(err)?;
                self.getattr(ino).await
            }
        }
    }

    async fn create(&self, c: &Caller, dir: Ino, name: &str, mode: u32, exclusive: bool) -> Result<(Attr, bool)> {
        check_name(name)?;
        if !exclusive {
            match self.fs.lookup(&pc(c), dir, name).await {
                Ok(a) => {
                    return match a.kind {
                        Kind::File => Ok((attr(&a), false)),
                        Kind::Dir => Err(VfsError::IsDir),
                        _ => Err(VfsError::Exist),
                    }
                }
                Err(e) if e == Errno::ENOENT => {}
                Err(e) => return Err(err(e)),
            }
        }
        match self.fs.create(&pc(c), dir, name, mode & 0o7777, libc::O_RDWR, true).await {
            Ok((a, h)) => {
                // Keep the fresh handle as the file's I/O handle.
                let mut io = self.io.lock().await;
                match io.entry(a.ino) {
                    std::collections::hash_map::Entry::Vacant(v) => {
                        v.insert(IoHandle { h, last: Instant::now(), change: a.change });
                    }
                    std::collections::hash_map::Entry::Occupied(_) => {
                        drop(io);
                        let _ = self.fs.release(h).await;
                    }
                }
                Ok((attr(&a), true))
            }
            Err(e) if e == Errno::EEXIST && !exclusive => {
                let a = self.fs.lookup(&pc(c), dir, name).await.map_err(err)?;
                if a.kind != Kind::File {
                    return Err(if a.kind == Kind::Dir { VfsError::IsDir } else { VfsError::Exist });
                }
                Ok((attr(&a), false))
            }
            Err(e) => Err(err(e)),
        }
    }

    async fn mkdir(&self, c: &Caller, dir: Ino, name: &str, mode: u32) -> Result<Attr> {
        check_name(name)?;
        self.fs.mkdir(&pc(c), dir, name, mode & 0o7777).await.map(|a| attr(&a)).map_err(err)
    }

    async fn symlink(&self, c: &Caller, dir: Ino, name: &str, target: &str) -> Result<Attr> {
        check_name(name)?;
        self.fs.symlink(&pc(c), dir, name, target).await.map(|a| attr(&a)).map_err(err)
    }

    async fn mknod(&self, c: &Caller, dir: Ino, name: &str, kind: FileType, mode: u32, rdev: (u32, u32)) -> Result<Attr> {
        check_name(name)?;
        if !matches!(kind, FileType::Fifo | FileType::Socket | FileType::CharDev | FileType::BlockDev) {
            return Err(VfsError::Inval);
        }
        let dev = libc::makedev(rdev.0, rdev.1) as u64;
        self.fs.mknod(&pc(c), dir, name, kind.mode_bits() | (mode & 0o7777), dev).await.map(|a| attr(&a)).map_err(err)
    }

    async fn readlink(&self, _c: &Caller, ino: Ino) -> Result<String> {
        self.fs.readlink(ino).await.map_err(err)
    }

    async fn link(&self, c: &Caller, ino: Ino, dir: Ino, name: &str) -> Result<Attr> {
        check_name(name)?;
        self.fs.link(&pc(c), ino, dir, name).await.map(|a| attr(&a)).map_err(err)
    }

    async fn unlink(&self, c: &Caller, dir: Ino, name: &str) -> Result<()> {
        check_name(name)?;
        // Let go of our I/O handle on the victim so it can be reaped.
        if let Ok(a) = self.fs.lookup(&pc(c), dir, name).await {
            if a.nlink <= 1 {
                let h = self.io.lock().await.remove(&a.ino);
                if let Some(h) = h {
                    let _ = self.fs.release(h.h).await;
                }
            }
        }
        self.fs.unlink(&pc(c), dir, name).await.map_err(err)
    }

    async fn rmdir(&self, c: &Caller, dir: Ino, name: &str) -> Result<()> {
        check_name(name)?;
        self.fs.rmdir(&pc(c), dir, name).await.map_err(err)
    }

    async fn rename(&self, c: &Caller, from_dir: Ino, from: &str, to_dir: Ino, to: &str) -> Result<()> {
        check_name(from)?;
        check_name(to)?;
        self.fs.rename(&pc(c), from_dir, from, to_dir, to, 0).await.map_err(err)
    }

    async fn readdir(&self, c: &Caller, dir: Ino, cookie: u64, max: usize, with_attrs: bool) -> Result<ReadDir> {
        let mut page = self.fs.readdir(&pc(c), dir, cookie, max + 1).await.map_err(err)?;
        let eof = page.len() <= max;
        page.truncate(max);
        let entries = page
            .into_iter()
            .map(|e| {
                let a = attr(&e.attr);
                DirEntry { name: e.name, ino: a.ino, kind: a.kind, cookie: e.cookie, attr: with_attrs.then_some(a) }
            })
            .collect();
        Ok(ReadDir { entries, eof })
    }

    async fn statfs(&self, _ino: Ino) -> Result<StatFs> {
        let s = self.fs.statfs().await.map_err(err)?;
        let b = s.bsize as u64;
        Ok(StatFs {
            total_bytes: s.blocks * b,
            free_bytes: s.bfree * b,
            avail_bytes: s.bavail * b,
            total_files: s.files,
            free_files: s.ffree,
            avail_files: s.ffree,
            block_size: s.bsize,
            name_max: s.namelen,
        })
    }

    async fn open(&self, c: &Caller, ino: Ino, mask: u32) -> Result<Attr> {
        let flags = match (mask & access::READ != 0, mask & (access::MODIFY | access::EXTEND) != 0) {
            (_, true) if mask & access::READ != 0 => libc::O_RDWR,
            (_, true) => libc::O_WRONLY,
            _ => libc::O_RDONLY,
        };
        let a = self.fs.getattr(ino).await.map_err(err)?;
        let flags = if a.kind == Kind::File { flags } else { libc::O_RDONLY };
        let h = match self.fs.open(&pc(c), ino, flags).await {
            Ok(h) => h,
            // The owner may use a file it made read-only (NFS semantics).
            Err(e) if e == Errno::EACCES && c.uid == a.uid => self.fs.open(&PCaller::root(), ino, flags).await.map_err(err)?,
            Err(e) => return Err(err(e)),
        };
        self.pins.lock().await.entry(ino).or_default().push(h);
        Ok(attr(&a))
    }

    async fn close(&self, ino: Ino) -> Result<()> {
        let h = {
            let mut pins = self.pins.lock().await;
            let h = pins.get_mut(&ino).and_then(|v| v.pop());
            if pins.get(&ino).is_some_and(|v| v.is_empty()) {
                pins.remove(&ino);
            }
            h
        };
        match h {
            Some(h) => self.fs.release(h).await.map_err(err),
            None => Ok(()),
        }
    }

    async fn getxattr(&self, c: &Caller, ino: Ino, name: &str) -> Result<Vec<u8>> {
        self.fs.getxattr(&pc(c), ino, name).await.map_err(err)
    }

    async fn setxattr(&self, c: &Caller, ino: Ino, name: &str, value: &[u8], flag: XattrFlag) -> Result<()> {
        let mode = match flag {
            XattrFlag::Either => XattrMode::Any,
            XattrFlag::Create => XattrMode::Create,
            XattrFlag::Replace => XattrMode::Replace,
        };
        self.fs.setxattr(&pc(c), ino, name, value, mode).await.map_err(err)
    }

    async fn listxattr(&self, c: &Caller, ino: Ino) -> Result<Vec<String>> {
        self.fs.listxattr(&pc(c), ino).await.map_err(err)
    }

    async fn removexattr(&self, c: &Caller, ino: Ino, name: &str) -> Result<()> {
        self.fs.removexattr(&pc(c), ino, name).await.map_err(err)
    }

    async fn lock(&self, ino: Ino, lock: Lock) -> Result<()> {
        let o = opaque(&lock.owner);
        let (start, end) = range(lock.start, lock.len);
        let typ = if lock.kind == LockKind_::Write { LockType::Write } else { LockType::Read };
        let r = self.fs.lock(ino, &o, LockKind::Posix, typ, start, end, 0, false).await.map_err(err)?;
        if r.granted {
            self.track(&lock.owner, ino, o);
            return Ok(());
        }
        match r.conflict {
            Some(c) => Err(VfsError::LockConflict(lock_back(&c))),
            None => Err(VfsError::Grace),
        }
    }

    async fn test_lock(&self, ino: Ino, lock: Lock) -> Result<Option<Lock>> {
        let o = opaque(&lock.owner);
        let (start, end) = range(lock.start, lock.len);
        let typ = if lock.kind == LockKind_::Write { LockType::Write } else { LockType::Read };
        let r = self.fs.test_lock(ino, &o, LockKind::Posix, typ, start, end, 0).await.map_err(err)?;
        Ok(r.as_ref().map(lock_back))
    }

    async fn unlock(&self, ino: Ino, owner: &LockOwner, start: u64, len: u64) -> Result<()> {
        let (start, end) = range(start, len);
        self.fs.unlock(ino, &opaque(owner), LockKind::Posix, start, end).await.map_err(err)
    }

    async fn unlock_client(&self, client: &[u8]) -> Result<()> {
        let held = self.held.lock().unwrap().remove(client).unwrap_or_default();
        for (ino, o) in held {
            if let Err(e) = self.fs.unlock_all(ino, &o).await {
                tracing::warn!(ino, error = %e, "releasing a gone client's locks");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owners_round_trip() {
        let o = LockOwner { client: b"nfs4:42".to_vec(), owner: b"lo-1".to_vec() };
        let b = opaque(&o);
        let l = owfs_posix::Lock {
            owner: owfs_meta::locks::Owner { session: 7, owner: owfs_meta::locks::Opaque(b) },
            kind: LockKind::Posix,
            typ: LockType::Write,
            start: 10,
            end: 19,
            pid: 0,
        };
        let back = lock_back(&l);
        assert_eq!(back.owner, o);
        assert_eq!((back.start, back.len, back.kind), (10, 10, LockKind_::Write));
        assert_eq!(range(5, 0), (5, EOF));
        assert_eq!(range(5, 1), (5, 5));
    }
}
