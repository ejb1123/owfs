//! FUSE mount over `owfs-posix` (docs/design-posixfs.md §5).
//!
//! A thin adapter: every request is handed to the tokio runtime and
//! answered from there (fuser's reply objects are `Send`), so slow requests
//! (a write-back, a metadata round trip) never hold up the others. The
//! kernel checks permissions (`default_permissions`, POSIX ACLs) with the
//! owner/mode/ACL attributes we report; `owfs-posix` enforces the
//! filesystem-side rules (ACL inheritance, chown clearing setuid, ...).
//!
//! Consistency between mounts is close-to-open: `flush` (every close of a
//! descriptor) commits the file's buffered writes; `open` reads the latest
//! committed state.

use clap::Parser;
use fuser::consts::*;
use fuser::{
    FileAttr, FileType, Filesystem, KernelConfig, MountOption, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus,
    ReplyEmpty, ReplyEntry, ReplyLock, ReplyOpen, ReplyStatfs, ReplyWrite, ReplyXattr, Request, TimeOrNow,
};
use owfs_meta::fs::{Kind, XattrMode};
use owfs_posix::{Attr, Caller, Errno, Handle, LockKind, LockType, Options, PosixFs, SetAttr, SetTime, EOF};
use std::ffi::OsStr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Parser)]
#[command(about = "Mount an owfs cluster")]
struct Args {
    /// Metadata service URL(s), comma-separated.
    #[arg(long, default_value_t = owfs_client::meta::default_meta_url())]
    meta: String,
    /// Where to mount.
    mountpoint: std::path::PathBuf,
    /// Shards that must be stored before a write succeeds: "all" or "data+K".
    #[arg(long, default_value = "all")]
    write_quorum: String,
    /// Let other users (and root) use the mount (needs `user_allow_other`
    /// in /etc/fuse.conf unless mounting as root).
    #[arg(long)]
    allow_other: bool,
    /// How long the kernel caches attributes and names, in milliseconds.
    #[arg(long, default_value_t = 1000)]
    attr_ttl_ms: u64,
    /// Don't use cache grants (reader caching revoked on first write); plain
    /// close-to-open consistency instead.
    #[arg(long)]
    no_cache_grants: bool,
    /// Kernel writeback cache: writes are buffered in the page cache and
    /// sent in big chunks (fast small writes). Only for a mount that is the
    /// sole client of the files it uses: with it, Linux keeps a cached
    /// file's size and ignores the size the server reports
    /// (`fuse_change_attributes`), so another client's rewrite of a file
    /// this mount has cached is read at the old size. (Dirty pages are
    /// still written back before a revoke completes.)
    #[arg(long)]
    writeback_cache: bool,
}

pub fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let args = Args::parse();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    let quorum = match args.write_quorum.as_str() {
        "all" => owfs_client::WriteQuorum::All,
        s => match s.strip_prefix("data+").and_then(|k| k.parse().ok()) {
            Some(k) => owfs_client::WriteQuorum::DataPlus(k),
            None => return Err(format!("bad --write-quorum {s:?}").into()),
        },
    };
    let fs = rt.block_on(async {
        let meta = owfs_client::meta::MetaClient::new(&args.meta)?;
        let data = owfs_client::meta::data_client(&meta.config().await?)?.with_quorum(quorum)?;
        PosixFs::new(meta, data, Options { kernel_checks: true, writeback: args.writeback_cache, ..Default::default() }).await.map_err(|e| Box::new(e) as Box<dyn std::error::Error>)
    })?;
    tracing::info!(mountpoint = %args.mountpoint.display(), posix = fs.posix_enabled(), "mounting owfs");
    let mut opts = vec![MountOption::FSName("owfs".into()), MountOption::Subtype("owfs".into()), MountOption::DefaultPermissions];
    if args.allow_other {
        opts.push(MountOption::AllowOther);
    }
    let fs = Arc::new(fs);
    if !args.no_cache_grants {
        // Reader caching with revoke on first write (W7).
        let _guard = rt.enter();
        fs.start_caching();
    }
    let fuse = OwfsFuse { rt: rt.handle().clone(), fs: fs.clone(), ttl: Duration::from_millis(args.attr_ttl_ms), writeback: args.writeback_cache };
    let mut session = fuser::Session::new(fuse, &args.mountpoint, &opts)?;
    // A revoke drops the kernel's cached pages of the file. (Sent from a
    // tokio task, never from inside a request handler.)
    let notifier = session.notifier();
    fs.set_invalidator(Arc::new(move |ino| {
        if let Err(e) = notifier.inval_inode(ino, 0, 0) {
            tracing::debug!(ino, error = %e, "inval_inode");
        }
    }));
    session.run()?;
    drop(rt);
    Ok(())
}

struct OwfsFuse {
    rt: tokio::runtime::Handle,
    fs: Arc<PosixFs>,
    ttl: Duration,
    writeback: bool,
}

fn caller(req: &Request<'_>, umask: Option<u32>) -> Caller {
    Caller { uid: req.uid(), gid: req.gid(), groups: vec![], umask }
}

fn ts(ns: i64) -> SystemTime {
    if ns >= 0 {
        UNIX_EPOCH + Duration::from_nanos(ns as u64)
    } else {
        UNIX_EPOCH - Duration::from_nanos(ns.unsigned_abs())
    }
}

fn set_time(t: TimeOrNow) -> SetTime {
    match t {
        TimeOrNow::Now => SetTime::Now,
        TimeOrNow::SpecificTime(t) => SetTime::At(match t.duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_nanos() as i64,
            Err(e) => -(e.duration().as_nanos() as i64),
        }),
    }
}

fn file_type(k: Kind) -> FileType {
    match k {
        Kind::File => FileType::RegularFile,
        Kind::Dir => FileType::Directory,
        Kind::Symlink => FileType::Symlink,
        Kind::Fifo => FileType::NamedPipe,
        Kind::Socket => FileType::Socket,
        Kind::CharDev => FileType::CharDevice,
        Kind::BlockDev => FileType::BlockDevice,
    }
}

fn fattr(a: &Attr) -> FileAttr {
    FileAttr {
        ino: a.ino,
        size: a.size,
        blocks: a.blocks,
        atime: ts(a.atime_ns),
        mtime: ts(a.mtime_ns),
        ctime: ts(a.ctime_ns),
        crtime: ts(a.ctime_ns),
        kind: file_type(a.kind),
        perm: a.mode as u16,
        nlink: a.nlink,
        uid: a.uid,
        gid: a.gid,
        rdev: a.rdev as u32,
        blksize: a.blksize,
        flags: 0,
    }
}

fn name_of(n: &OsStr) -> Result<String, Errno> {
    n.to_str().map(str::to_string).ok_or(Errno::EINVAL)
}

/// Run `$body` (a `Result`) on the runtime. On success `$ok` answers with
/// the value; on error the reply carries the errno. `$body` may borrow the
/// reply (readdir fills it) but not consume it.
macro_rules! spawn {
    ($self:ident, $reply:ident, $ttl:ident, |$fs:ident| $body:expr, |$out:pat_param| $ok:expr) => {{
        let $fs = $self.fs.clone();
        #[allow(unused_variables)]
        let $ttl = $self.ttl;
        #[allow(unused_mut)]
        let mut $reply = $reply;
        $self.rt.spawn(async move {
            #[allow(clippy::redundant_closure_call)]
            let r: Result<_, Errno> = async { $body }.await;
            match r {
                Ok($out) => $ok,
                Err(e) => $reply.error(e.0),
            }
        });
    }};
}

impl Filesystem for OwfsFuse {
    fn init(&mut self, _req: &Request<'_>, cfg: &mut KernelConfig) -> Result<(), libc::c_int> {
        let mut caps = FUSE_ASYNC_READ | FUSE_BIG_WRITES | FUSE_PARALLEL_DIROPS | FUSE_DO_READDIRPLUS | FUSE_READDIRPLUS_AUTO
            | FUSE_CACHE_SYMLINKS | FUSE_MAX_PAGES | FUSE_ATOMIC_O_TRUNC;
        if self.fs.posix_enabled() {
            // Cluster-wide locks. fuser doesn't pass FUSE_LK_FLOCK, so a
            // flock arrives as a whole-file POSIX lock owned by the open
            // file: flock and fcntl locks interact, as on Linux NFS.
            caps |= FUSE_POSIX_LOCKS | FUSE_FLOCK_LOCKS;
        }
        if self.fs.posix_enabled() {
            caps |= FUSE_POSIX_ACL;
        }
        if self.writeback {
            caps |= FUSE_WRITEBACK_CACHE;
        }
        // Ask for each one; an older kernel just lacks some.
        for bit in 0..32 {
            let c = caps & (1 << bit);
            if c != 0 && cfg.add_capabilities(c).is_err() {
                tracing::info!(capability = format!("{c:#x}"), "kernel lacks FUSE capability");
            }
        }
        let _ = cfg.set_max_write(1 << 20);
        let _ = cfg.set_max_readahead(1 << 20);
        let _ = cfg.set_max_background(64);
        let _ = cfg.set_congestion_threshold(48);
        Ok(())
    }

    fn lookup(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let c = caller(req, None);
        let name = name_of(name);
        spawn!(self, reply, ttl, |fs| fs.lookup(&c, parent, &name?).await, |a| reply.entry(&ttl, &fattr(&a), a.gen));
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
        spawn!(self, reply, ttl, |fs| fs.getattr(ino).await, |a| reply.attr(&ttl, &fattr(&a)));
    }

    fn setattr(
        &mut self,
        req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        let c = caller(req, None);
        let s = SetAttr { mode: mode.map(|m| m & 0o7777), uid, gid, size, atime: atime.map(set_time), mtime: mtime.map(set_time) };
        spawn!(self, reply, ttl, |fs| fs.setattr(&c, ino, s, fh.map(Handle)).await, |a| reply.attr(&ttl, &fattr(&a)));
    }

    fn readlink(&mut self, _req: &Request<'_>, ino: u64, reply: ReplyData) {
        spawn!(self, reply, ttl, |fs| fs.readlink(ino).await, |t| reply.data(t.as_bytes()));
    }

    fn mknod(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, mode: u32, umask: u32, rdev: u32, reply: ReplyEntry) {
        let c = caller(req, Some(umask));
        let name = name_of(name);
        spawn!(self, reply, ttl, |fs| fs.mknod(&c, parent, &name?, mode, rdev as u64).await, |a| reply.entry(&ttl, &fattr(&a), a.gen));
    }

    fn mkdir(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, mode: u32, umask: u32, reply: ReplyEntry) {
        let c = caller(req, Some(umask));
        let name = name_of(name);
        spawn!(self, reply, ttl, |fs| fs.mkdir(&c, parent, &name?, mode).await, |a| reply.entry(&ttl, &fattr(&a), a.gen));
    }

    fn unlink(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let c = caller(req, None);
        let name = name_of(name);
        spawn!(self, reply, ttl, |fs| fs.unlink(&c, parent, &name?).await, |_| reply.ok());
    }

    fn rmdir(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let c = caller(req, None);
        let name = name_of(name);
        spawn!(self, reply, ttl, |fs| fs.rmdir(&c, parent, &name?).await, |_| reply.ok());
    }

    fn symlink(&mut self, req: &Request<'_>, parent: u64, link_name: &OsStr, target: &Path, reply: ReplyEntry) {
        let c = caller(req, None);
        let name = name_of(link_name);
        let target = name_of(target.as_os_str());
        spawn!(self, reply, ttl, |fs| fs.symlink(&c, parent, &name?, &target?).await, |a| reply.entry(&ttl, &fattr(&a), a.gen));
    }

    fn rename(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, newparent: u64, newname: &OsStr, flags: u32, reply: ReplyEmpty) {
        let c = caller(req, None);
        let (name, newname) = (name_of(name), name_of(newname));
        spawn!(self, reply, ttl, |fs| fs.rename(&c, parent, &name?, newparent, &newname?, flags).await, |_| reply.ok());
    }

    fn link(&mut self, req: &Request<'_>, ino: u64, newparent: u64, newname: &OsStr, reply: ReplyEntry) {
        let c = caller(req, None);
        let name = name_of(newname);
        spawn!(self, reply, ttl, |fs| fs.link(&c, ino, newparent, &name?).await, |a| reply.entry(&ttl, &fattr(&a), a.gen));
    }

    fn open(&mut self, req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        let c = caller(req, None);
        spawn!(
            self,
            reply,
            ttl,
            |fs| {
                let h = fs.open(&c, ino, flags).await?;
                // O_DIRECT bypasses the page cache; otherwise keep cached
                // pages across opens while we hold a cache grant (a revoke
                // invalidates them).
                let f = if flags & libc::O_DIRECT != 0 {
                    FOPEN_DIRECT_IO
                } else if fs.keep_cache(ino).await {
                    FOPEN_KEEP_CACHE
                } else {
                    0
                };
                Ok((h, f))
            },
            |(h, f)| reply.opened(h.0, f)
        );
    }

    fn read(&mut self, _req: &Request<'_>, _ino: u64, fh: u64, offset: i64, size: u32, _flags: i32, _lock: Option<u64>, reply: ReplyData) {
        spawn!(self, reply, ttl, |fs| fs.read(Handle(fh), offset.max(0) as u64, size).await, |d| reply.data(&d));
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        _ino: u64,
        fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock: Option<u64>,
        reply: ReplyWrite,
    ) {
        let data = data.to_vec();
        spawn!(self, reply, ttl, |fs| fs.write(Handle(fh), offset.max(0) as u64, &data).await, |w| reply.written(w.written));
    }

    fn flush(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, lock_owner: u64, reply: ReplyEmpty) {
        // close(2): commit (close-to-open) and drop the closing process's
        // POSIX locks on the file.
        spawn!(
            self,
            reply,
            ttl,
            |fs| {
                fs.flush_file(ino).await?;
                fs.unlock_all(ino, &lock_owner.to_le_bytes()).await
            },
            |_| reply.ok()
        );
    }

    fn release(&mut self, _req: &Request<'_>, ino: u64, fh: u64, _flags: i32, lock: Option<u64>, _flush: bool, reply: ReplyEmpty) {
        spawn!(
            self,
            reply,
            ttl,
            |fs| {
                if let Some(o) = lock {
                    fs.unlock_all(ino, &o.to_le_bytes()).await?; // flock of this open file
                }
                fs.release(Handle(fh)).await
            },
            |_| reply.ok()
        );
    }

    fn getlk(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, lock_owner: u64, start: u64, end: u64, typ: i32, pid: u32, reply: ReplyLock) {
        spawn!(
            self,
            reply,
            ttl,
            |fs| {
                let t = if typ == libc::F_WRLCK { LockType::Write } else { LockType::Read };
                fs.test_lock(ino, &lock_owner.to_le_bytes(), LockKind::Posix, t, start, lk_end(end), pid).await
            },
            |c| match c {
                Some(l) => {
                    let t = if l.typ == LockType::Write { libc::F_WRLCK } else { libc::F_RDLCK };
                    reply.locked(l.start, if l.end == EOF { i64::MAX as u64 } else { l.end }, t, l.pid)
                }
                None => reply.locked(start, end, libc::F_UNLCK, 0),
            }
        );
    }

    fn setlk(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, lock_owner: u64, start: u64, end: u64, typ: i32, pid: u32, sleep: bool, reply: ReplyEmpty) {
        let owner = lock_owner.to_le_bytes();
        spawn!(
            self,
            reply,
            ttl,
            |fs| {
                if typ == libc::F_UNLCK {
                    return fs.unlock(ino, &owner, LockKind::Posix, start, lk_end(end)).await;
                }
                let t = if typ == libc::F_WRLCK { LockType::Write } else { LockType::Read };
                let r = fs.lock(ino, &owner, LockKind::Posix, t, start, lk_end(end), pid, sleep).await?;
                if r.granted {
                    Ok(())
                } else {
                    Err(Errno::EAGAIN)
                }
            },
            |_| reply.ok()
        );
    }

    fn fsync(&mut self, _req: &Request<'_>, _ino: u64, fh: u64, _datasync: bool, reply: ReplyEmpty) {
        spawn!(self, reply, ttl, |fs| fs.commit(Handle(fh)).await, |_| reply.ok());
    }

    fn opendir(&mut self, req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        let c = caller(req, None);
        spawn!(self, reply, ttl, |fs| fs.open(&c, ino, libc::O_RDONLY).await, |h| reply.opened(h.0, 0));
    }

    fn readdir(&mut self, req: &Request<'_>, ino: u64, _fh: u64, offset: i64, reply: ReplyDirectory) {
        let c = caller(req, None);
        spawn!(
            self,
            reply,
            ttl,
            |fs| {
                // Offsets: "." 1, ".." 2, entries their cookie (≥ 3).
                if offset < 1 && reply.add(ino, 1, FileType::Directory, ".") {
                    return Ok(());
                }
                if offset < 2 {
                    let parent = fs.parent(ino).await?;
                    if reply.add(parent, 2, FileType::Directory, "..") {
                        return Ok(());
                    }
                }
                let mut after = if offset <= 2 { 0 } else { offset as u64 };
                loop {
                    let page = fs.readdir(&c, ino, after, 256).await?;
                    if page.is_empty() {
                        return Ok(());
                    }
                    for e in &page {
                        if reply.add(e.attr.ino, e.cookie as i64, file_type(e.attr.kind), &e.name) {
                            return Ok(()); // buffer full: the kernel asks again from the last offset
                        }
                        after = e.cookie;
                    }
                }
            },
            |()| reply.ok()
        );
    }

    fn readdirplus(&mut self, req: &Request<'_>, ino: u64, _fh: u64, offset: i64, reply: ReplyDirectoryPlus) {
        let c = caller(req, None);
        spawn!(
            self,
            reply,
            ttl,
            |fs| {
                if offset < 1 {
                    let me = fs.getattr(ino).await?;
                    if reply.add(ino, 1, ".", &ttl, &fattr(&me), me.gen) {
                        return Ok(());
                    }
                }
                if offset < 2 {
                    let p = fs.getattr(fs.parent(ino).await?).await?;
                    if reply.add(p.ino, 2, "..", &ttl, &fattr(&p), p.gen) {
                        return Ok(());
                    }
                }
                let mut after = if offset <= 2 { 0 } else { offset as u64 };
                loop {
                    let page = fs.readdir(&c, ino, after, 256).await?;
                    if page.is_empty() {
                        return Ok(());
                    }
                    for e in &page {
                        if reply.add(e.attr.ino, e.cookie as i64, &e.name, &ttl, &fattr(&e.attr), e.attr.gen) {
                            return Ok(());
                        }
                        after = e.cookie;
                    }
                }
            },
            |()| reply.ok()
        );
    }

    fn releasedir(&mut self, _req: &Request<'_>, _ino: u64, fh: u64, _flags: i32, reply: ReplyEmpty) {
        spawn!(self, reply, ttl, |fs| fs.release(Handle(fh)).await, |_| reply.ok());
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        spawn!(self, reply, ttl, |fs| fs.statfs().await, |s| reply.statfs(s.blocks, s.bfree, s.bavail, s.files, s.ffree, s.bsize, s.namelen, s.bsize));
    }

    fn setxattr(&mut self, req: &Request<'_>, ino: u64, name: &OsStr, value: &[u8], flags: i32, _position: u32, reply: ReplyEmpty) {
        let c = caller(req, None);
        let name = name_of(name);
        let value = value.to_vec();
        let mode = if flags & libc::XATTR_CREATE != 0 {
            XattrMode::Create
        } else if flags & libc::XATTR_REPLACE != 0 {
            XattrMode::Replace
        } else {
            XattrMode::Any
        };
        spawn!(self, reply, ttl, |fs| fs.setxattr(&c, ino, &name?, &value, mode).await, |_| reply.ok());
    }

    fn getxattr(&mut self, req: &Request<'_>, ino: u64, name: &OsStr, size: u32, reply: ReplyXattr) {
        let c = caller(req, None);
        let name = name_of(name);
        spawn!(self, reply, ttl, |fs| fit(fs.getxattr(&c, ino, &name?).await?, size), |v| xattr_reply(reply, v, size));
    }

    fn listxattr(&mut self, req: &Request<'_>, ino: u64, size: u32, reply: ReplyXattr) {
        let c = caller(req, None);
        spawn!(
            self,
            reply,
            ttl,
            |fs| {
                let mut buf = Vec::new();
                for n in fs.listxattr(&c, ino).await? {
                    buf.extend_from_slice(n.as_bytes());
                    buf.push(0);
                }
                fit(buf, size)
            },
            |v| xattr_reply(reply, v, size)
        );
    }

    fn removexattr(&mut self, req: &Request<'_>, ino: u64, name: &OsStr, reply: ReplyEmpty) {
        let c = caller(req, None);
        let name = name_of(name);
        spawn!(self, reply, ttl, |fs| fs.removexattr(&c, ino, &name?).await, |_| reply.ok());
    }

    fn access(&mut self, req: &Request<'_>, ino: u64, mask: i32, reply: ReplyEmpty) {
        let c = caller(req, None);
        spawn!(self, reply, ttl, |fs| fs.access(&c, ino, mask as u32).await, |_| reply.ok());
    }

    fn create(&mut self, req: &Request<'_>, parent: u64, name: &OsStr, mode: u32, umask: u32, flags: i32, reply: ReplyCreate) {
        let c = caller(req, Some(umask));
        let name = name_of(name);
        let open_flags = if flags & libc::O_DIRECT != 0 { FOPEN_DIRECT_IO } else { 0 };
        spawn!(
            self,
            reply,
            ttl,
            |fs| fs.create(&c, parent, &name?, mode, flags, flags & libc::O_EXCL != 0).await,
            |(a, h)| reply.created(&ttl, &fattr(&a), a.gen, h.0, open_flags)
        );
    }
}

/// getxattr/listxattr value checked against the caller's buffer: size 0
/// asks for the length, too small is ERANGE.
fn fit(v: Vec<u8>, size: u32) -> Result<Vec<u8>, Errno> {
    if size != 0 && v.len() > size as usize {
        Err(Errno::ERANGE)
    } else {
        Ok(v)
    }
}

fn xattr_reply(reply: ReplyXattr, v: Vec<u8>, size: u32) {
    if size == 0 {
        reply.size(v.len() as u32);
    } else {
        reply.data(&v);
    }
}

/// The kernel's "to end of file" is OFFSET_MAX.
fn lk_end(end: u64) -> u64 {
    if end >= i64::MAX as u64 {
        EOF
    } else {
        end
    }
}
