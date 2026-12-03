//! FUSE filesystem backed by the owfs metadata service + chunk servers.
//!
//! Each open file gets a copy-on-write `StripeCache` (shared with the NBD
//! server): writes buffer whole dirty stripes, and flush/fsync/close store
//! them as new stripe versions and commit them in one metadata operation.
//!
//! Single-mount semantics for now: there's no cross-client cache coherence,
//! so two mounts writing the same file can overwrite each other's stripes.

use clap::Parser;
use fuser::{
    FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory, ReplyEmpty,
    ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request, TimeOrNow,
};
use owfs_client::cache::StripeCache;
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::{Client, ClientError, WriteQuorum};
use owfs_meta::fs::{FreedStripe, FsError, Inode, Kind};
use owfs_meta::SetAttrReq;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TTL: Duration = Duration::from_secs(1);
/// Max dirty stripes buffered per file before forced write-back.
const MAX_DIRTY: usize = 64;

#[derive(Parser)]
#[command(about = "Mount an owfs cluster")]
struct Args {
    /// Metadata service URL.
    #[arg(long, default_value_t = owfs_client::meta::default_meta_url())]
    meta: String,
    /// Where to mount.
    mountpoint: std::path::PathBuf,
    /// Shards that must be stored before a write succeeds: "all" or "data+K".
    #[arg(long, default_value = "all")]
    write_quorum: String,
}

pub fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = Args::parse();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    let meta = MetaClient::new(&args.meta)?;
    let cfg = rt.block_on(meta.config())?;
    let quorum = match args.write_quorum.as_str() {
        "all" => WriteQuorum::All,
        s => match s.strip_prefix("data+").and_then(|k| k.parse().ok()) {
            Some(k) => WriteQuorum::DataPlus(k),
            None => return Err(format!("bad --write-quorum {s:?}").into()),
        },
    };
    let data = data_client(&cfg)?.with_quorum(quorum)?;
    let sb = data.layout().stripe_bytes();
    tracing::info!(
        layout = format!("{}+{}", cfg.layout.data, cfg.layout.parity),
        chunk_size = cfg.layout.chunk_size,
        nodes = cfg.nodes.len(),
        mountpoint = %args.mountpoint.display(),
        "mounting owfs"
    );

    // SAFETY: getuid/getgid can't fail.
    let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
    let fs = OwfsFuse { rt, meta, data, sb, uid, gid, files: HashMap::new(), next_fh: 1 };
    let opts = [MountOption::FSName("owfs".into()), MountOption::Subtype("owfs".into()), MountOption::DefaultPermissions];
    fuser::mount2(fs, &args.mountpoint, &opts)?;
    Ok(())
}

/// Per-inode state while a file is open.
struct OpenFile {
    opens: u32,
    cache: StripeCache,
}

struct OwfsFuse {
    rt: tokio::runtime::Runtime,
    meta: MetaClient,
    data: Client,
    sb: usize,
    uid: u32,
    gid: u32,
    files: HashMap<u64, OpenFile>,
    next_fh: u64,
}

fn errno(e: ClientError) -> i32 {
    match e {
        ClientError::Fs(FsError::NotFound) => libc::ENOENT,
        ClientError::Fs(FsError::Exists) => libc::EEXIST,
        ClientError::Fs(FsError::NotDir) => libc::ENOTDIR,
        ClientError::Fs(FsError::IsDir) => libc::EISDIR,
        ClientError::Fs(FsError::NotEmpty) => libc::ENOTEMPTY,
        ClientError::Fs(FsError::Invalid) => libc::EINVAL,
        ClientError::Fs(FsError::NameTooLong) => libc::ENAMETOOLONG,
        ClientError::Fs(FsError::NotSupported) => libc::EOPNOTSUPP,
        other => {
            tracing::error!(error = %other, "I/O error");
            libc::EIO
        }
    }
}

fn ts(ns: i64) -> SystemTime {
    UNIX_EPOCH + Duration::from_nanos(ns.max(0) as u64)
}

fn name_str(name: &OsStr) -> Result<&str, i32> {
    name.to_str().ok_or(libc::EINVAL)
}

impl OwfsFuse {
    fn attr(&self, i: &Inode) -> FileAttr {
        let size = self.files.get(&i.ino).map_or(i.size, |f| f.cache.size());
        FileAttr {
            ino: i.ino,
            size,
            blocks: size.div_ceil(512),
            atime: ts(i.mtime_ns),
            mtime: ts(i.mtime_ns),
            ctime: ts(i.ctime_ns),
            crtime: ts(i.ctime_ns),
            kind: match i.kind {
                Kind::Dir => FileType::Directory,
                Kind::File => FileType::RegularFile,
            },
            perm: (i.mode & 0o7777) as u16,
            nlink: i.nlink,
            uid: self.uid,
            gid: self.gid,
            rdev: 0,
            blksize: self.sb as u32, // hint: whole stripes are the efficient I/O size
            flags: 0,
        }
    }

    fn open_file(&mut self, ino: u64) -> Result<&mut OpenFile, i32> {
        if !self.files.contains_key(&ino) {
            let cache = self
                .rt
                .block_on(StripeCache::open(self.meta.clone(), self.data.clone(), ino, true, MAX_DIRTY))
                .map_err(errno)?;
            self.files.insert(ino, OpenFile { opens: 0, cache });
        }
        Ok(self.files.get_mut(&ino).unwrap())
    }

    fn ensure_open(&mut self, ino: u64) -> Result<(), i32> {
        self.open_file(ino).map(|_| ())
    }

    fn flush_file(&mut self, ino: u64) -> Result<(), i32> {
        match self.files.get_mut(&ino) {
            Some(f) => self.rt.block_on(f.cache.flush()).map_err(errno),
            None => Ok(()),
        }
    }

    fn free(&mut self, freed: &[FreedStripe]) {
        if let Err(e) = self.rt.block_on(self.data.delete_freed(freed)) {
            tracing::warn!(error = %e, "failed to free stripes (orphaned until scrub)");
        }
    }
}

impl Filesystem for OwfsFuse {
    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        let name = match name_str(name) {
            Ok(n) => n,
            Err(e) => return reply.error(e),
        };
        match self.rt.block_on(self.meta.lookup(parent, name)) {
            Ok(i) => reply.entry(&TTL, &self.attr(&i), 0),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, _fh: Option<u64>, reply: ReplyAttr) {
        match self.rt.block_on(self.meta.inode(ino)) {
            Ok(i) => reply.attr(&TTL, &self.attr(&i)),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn setattr(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<u64>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<u32>,
        reply: ReplyAttr,
    ) {
        if let Some(s) = size {
            let r = match self.ensure_open(ino) {
                Ok(()) => {
                    let f = self.files.get_mut(&ino).unwrap();
                    self.rt.block_on(f.cache.truncate(s)).map_err(errno)
                }
                Err(e) => Err(e),
            };
            if self.files.get(&ino).is_some_and(|f| f.opens == 0) {
                self.files.remove(&ino);
            }
            if let Err(e) = r {
                return reply.error(e);
            }
        }
        let mtime_ns = mtime.map(|t| {
            let t = match t {
                TimeOrNow::Now => SystemTime::now(),
                TimeOrNow::SpecificTime(t) => t,
            };
            t.duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos() as i64
        });
        if mode.is_some() || mtime_ns.is_some() {
            let req = SetAttrReq { ino, size: None, mode: mode.map(|m| m & 0o7777), mtime_ns };
            if let Err(e) = self.rt.block_on(self.meta.setattr(req)) {
                return reply.error(errno(e));
            }
        }
        match self.rt.block_on(self.meta.inode(ino)) {
            Ok(i) => reply.attr(&TTL, &self.attr(&i)),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn mkdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, mode: u32, umask: u32, reply: ReplyEntry) {
        let name = match name_str(name) {
            Ok(n) => n,
            Err(e) => return reply.error(e),
        };
        match self.rt.block_on(self.meta.mkdir(parent, name, mode & !umask & 0o7777)) {
            Ok(m) => reply.entry(&TTL, &self.attr(m.inode.as_ref().unwrap()), 0),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn create(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        mode: u32,
        umask: u32,
        _flags: i32,
        reply: ReplyCreate,
    ) {
        let name = match name_str(name) {
            Ok(n) => n,
            Err(e) => return reply.error(e),
        };
        match self.rt.block_on(self.meta.create(parent, name, mode & !umask & 0o7777)) {
            Ok(m) => {
                let i = m.inode.unwrap();
                match self.open_file(i.ino) {
                    Ok(f) => f.opens += 1,
                    Err(e) => return reply.error(e),
                }
                let fh = self.next_fh;
                self.next_fh += 1;
                reply.created(&TTL, &self.attr(&i), 0, fh, 0);
            }
            Err(e) => reply.error(errno(e)),
        }
    }

    fn open(&mut self, _req: &Request<'_>, ino: u64, _flags: i32, reply: ReplyOpen) {
        match self.open_file(ino) {
            Ok(f) => {
                f.opens += 1;
                let fh = self.next_fh;
                self.next_fh += 1;
                reply.opened(fh, 0);
            }
            Err(e) => reply.error(e),
        }
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        size: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        let r = match self.ensure_open(ino) {
            Ok(()) => {
                let f = self.files.get_mut(&ino).unwrap();
                self.rt.block_on(f.cache.read(offset as u64, size as u64)).map_err(errno)
            }
            Err(e) => Err(e),
        };
        match r {
            Ok(out) => reply.data(&out),
            Err(e) => reply.error(e),
        }
    }

    fn write(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        offset: i64,
        data: &[u8],
        _write_flags: u32,
        _flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyWrite,
    ) {
        let r = match self.ensure_open(ino) {
            Ok(()) => {
                let f = self.files.get_mut(&ino).unwrap();
                self.rt.block_on(f.cache.write(offset as u64, data)).map_err(errno)
            }
            Err(e) => Err(e),
        };
        if let Err(e) = r {
            return reply.error(e);
        }
        reply.written(data.len() as u32);
    }

    fn flush(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, _lock_owner: u64, reply: ReplyEmpty) {
        match self.flush_file(ino) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e),
        }
    }

    fn fsync(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, _datasync: bool, reply: ReplyEmpty) {
        match self.flush_file(ino) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e),
        }
    }

    fn release(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        _fh: u64,
        _flags: i32,
        _lock_owner: Option<u64>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let r = self.flush_file(ino);
        if let Some(f) = self.files.get_mut(&ino) {
            f.opens = f.opens.saturating_sub(1);
            if f.opens == 0 && f.cache.dirty_stripes() == 0 {
                self.files.remove(&ino);
            }
        }
        match r {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e),
        }
    }

    fn unlink(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let name = match name_str(name) {
            Ok(n) => n,
            Err(e) => return reply.error(e),
        };
        let ino = self.rt.block_on(self.meta.lookup(parent, name)).ok().map(|i| i.ino);
        match self.rt.block_on(self.meta.unlink(parent, name)) {
            Ok(m) => {
                if let Some(ino) = ino {
                    self.files.remove(&ino); // discard buffered writes to a deleted file
                }
                self.free(&m.freed);
                reply.ok()
            }
            Err(e) => reply.error(errno(e)),
        }
    }

    fn rmdir(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEmpty) {
        let name = match name_str(name) {
            Ok(n) => n,
            Err(e) => return reply.error(e),
        };
        match self.rt.block_on(self.meta.rmdir(parent, name)) {
            Ok(_) => reply.ok(),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn rename(
        &mut self,
        _req: &Request<'_>,
        parent: u64,
        name: &OsStr,
        newparent: u64,
        newname: &OsStr,
        _flags: u32,
        reply: ReplyEmpty,
    ) {
        let (name, newname) = match (name_str(name), name_str(newname)) {
            (Ok(a), Ok(b)) => (a, b),
            _ => return reply.error(libc::EINVAL),
        };
        let replaced = self.rt.block_on(self.meta.lookup(newparent, newname)).ok().map(|i| i.ino);
        match self.rt.block_on(self.meta.rename(parent, name, newparent, newname)) {
            Ok(m) => {
                if let Some(ino) = replaced.filter(|_| !m.freed.is_empty()) {
                    self.files.remove(&ino);
                }
                self.free(&m.freed);
                reply.ok()
            }
            Err(e) => reply.error(errno(e)),
        }
    }

    fn readdir(&mut self, _req: &Request<'_>, ino: u64, _fh: u64, offset: i64, mut reply: ReplyDirectory) {
        let (me, entries) = match self.rt.block_on(async { (self.meta.inode(ino).await, self.meta.readdir(ino).await) })
        {
            (Ok(me), Ok(e)) => (me, e),
            (Err(e), _) | (_, Err(e)) => return reply.error(errno(e)),
        };
        let mut all = vec![(ino, FileType::Directory, ".".to_string()), (me.parent, FileType::Directory, "..".to_string())];
        all.extend(entries.into_iter().map(|e| {
            let kind = if e.kind == Kind::Dir { FileType::Directory } else { FileType::RegularFile };
            (e.ino, kind, e.name)
        }));
        for (i, (ino, kind, name)) in all.into_iter().enumerate().skip(offset as usize) {
            if reply.add(ino, (i + 1) as i64, kind, name) {
                break; // reply buffer full; the kernel asks again with a new offset
            }
        }
        reply.ok();
    }

    fn statfs(&mut self, _req: &Request<'_>, _ino: u64, reply: ReplyStatfs) {
        // Real capacity reporting needs chunk server usage; placeholder numbers.
        let bsize = 4096u32;
        reply.statfs(1 << 30, 1 << 29, 1 << 29, 1 << 24, 1 << 23, bsize, 255, bsize);
    }
}
