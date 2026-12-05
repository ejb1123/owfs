//! owfs as a POSIX filesystem: the file API shared by the FUSE mount and
//! the NFS/SMB/S3 gateways (docs/design-posixfs.md §4).
//!
//! Inode-handle based and async. Every namespace call takes the [`Caller`]
//! (uid, gid, groups) and enforces mode bits, POSIX ACLs and the
//! chmod/chown/sticky rules, unless the front end says the kernel already
//! did (`Options::kernel_checks`, FUSE with `default_permissions`).
//!
//! Data goes through a per-file copy-on-write stripe cache (as the FUSE
//! mount always did); round 3 of the design moves files onto segment logs
//! behind the same API.

pub mod caching;
pub mod locking;
mod packed;
pub mod perm;

pub use caching::{Grant, Invalidator};
pub use locking::{Lock, LockKind, LockOutcome, LockType, EOF};

use packed::{FileData, FsModes, Packer};
use owfs_client::meta::{data_client, MetaClient};
use owfs_client::{Client, ClientError};
use owfs_meta::acl::{ACL_ACCESS, ACL_DEFAULT};
use owfs_meta::fs::{FsError, Inode, Kind, Xattr, XattrMode, LEVEL_FILE_CRYPT, LEVEL_FILE_SEGS, LEVEL_POSIX, RENAME_EXCHANGE, RENAME_NOREPLACE};
use owfs_meta::posix_api::PosixReq;
pub use owfs_meta::posix_api::SetTime;
use perm::{R, W, X};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::sync::Mutex;

/// A POSIX error number (Linux values).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Errno(pub i32);

impl Errno {
    pub const EPERM: Errno = Errno(libc::EPERM);
    pub const ENOENT: Errno = Errno(libc::ENOENT);
    pub const EIO: Errno = Errno(libc::EIO);
    pub const EBADF: Errno = Errno(libc::EBADF);
    pub const EACCES: Errno = Errno(libc::EACCES);
    pub const EBUSY: Errno = Errno(libc::EBUSY);
    pub const EEXIST: Errno = Errno(libc::EEXIST);
    pub const EXDEV: Errno = Errno(libc::EXDEV);
    pub const EDQUOT: Errno = Errno(libc::EDQUOT);
    pub const ENOTDIR: Errno = Errno(libc::ENOTDIR);
    pub const EISDIR: Errno = Errno(libc::EISDIR);
    pub const EINVAL: Errno = Errno(libc::EINVAL);
    pub const EFBIG: Errno = Errno(libc::EFBIG);
    pub const ENOSPC: Errno = Errno(libc::ENOSPC);
    pub const EMLINK: Errno = Errno(libc::EMLINK);
    pub const ERANGE: Errno = Errno(libc::ERANGE);
    pub const ENAMETOOLONG: Errno = Errno(libc::ENAMETOOLONG);
    pub const ENOTEMPTY: Errno = Errno(libc::ENOTEMPTY);
    pub const ENODATA: Errno = Errno(libc::ENODATA);
    pub const ESTALE: Errno = Errno(libc::ESTALE);
    pub const EOPNOTSUPP: Errno = Errno(libc::EOPNOTSUPP);
    pub const ELOOP: Errno = Errno(libc::ELOOP);
    pub const EDEADLK: Errno = Errno(libc::EDEADLK);
    pub const EAGAIN: Errno = Errno(libc::EAGAIN);
    pub const ENOLCK: Errno = Errno(libc::ENOLCK);
}

impl std::fmt::Display for Errno {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "errno {}", self.0)
    }
}

impl std::error::Error for Errno {}

impl From<FsError> for Errno {
    fn from(e: FsError) -> Self {
        match e {
            FsError::NotFound => Errno::ENOENT,
            FsError::Exists => Errno::EEXIST,
            FsError::NotDir => Errno::ENOTDIR,
            FsError::IsDir => Errno::EISDIR,
            FsError::NotEmpty => Errno::ENOTEMPTY,
            FsError::Invalid => Errno::EINVAL,
            FsError::NameTooLong => Errno::ENAMETOOLONG,
            FsError::Stale => Errno::ESTALE,
            FsError::Busy => Errno::EBUSY,
            FsError::NotSupported => Errno::EOPNOTSUPP,
            FsError::Perm => Errno::EPERM,
            FsError::Access => Errno::EACCES,
            FsError::NoData => Errno::ENODATA,
            FsError::Range => Errno::ERANGE,
            FsError::NoSpace => Errno::ENOSPC,
            FsError::TooManyLinks => Errno::EMLINK,
            FsError::Deadlock => Errno::EDEADLK,
            FsError::CrossDevice => Errno::EXDEV,
            FsError::QuotaExceeded => Errno::EDQUOT,
            // MetaClient retries these (refreshed routing / a transaction);
            // they only surface if that gave up.
            FsError::WrongGroup => Errno::EAGAIN,
            FsError::CrossGroup => Errno::EXDEV,
        }
    }
}

impl From<ClientError> for Errno {
    fn from(e: ClientError) -> Self {
        match e {
            ClientError::Fs(e) => e.into(),
            ClientError::OutOfRange { .. } => Errno::EINVAL,
            other => {
                tracing::error!(error = %other, "I/O error");
                Errno::EIO
            }
        }
    }
}

pub type Result<T> = std::result::Result<T, Errno>;

/// Closed files kept cached under a grant, per client.
pub const MAX_IDLE_CACHED: usize = 4096;

/// Longest name component (NAME_MAX).
pub const NAME_MAX: usize = 255;

/// A component longer than NAME_MAX is ENAMETOOLONG on every call, even
/// lookups of names that can't exist (POSIX; pjdfstest checks it).
fn check_len(name: &str) -> Result<()> {
    if name.len() > NAME_MAX {
        Err(Errno::ENAMETOOLONG)
    } else {
        Ok(())
    }
}

/// Who is asking. `groups` are the supplementary groups (the primary `gid`
/// may or may not be repeated). `umask` is applied to new inodes when the
/// parent has no default ACL (FUSE passes the process umask; protocols that
/// send final modes leave it `None`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Caller {
    pub uid: u32,
    pub gid: u32,
    pub groups: Vec<u32>,
    pub umask: Option<u32>,
}

impl Caller {
    pub fn root() -> Self {
        Self::default()
    }
    pub fn user(uid: u32, gid: u32) -> Self {
        Self { uid, gid, groups: vec![], umask: None }
    }
}

/// Attributes of an inode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attr {
    pub ino: u64,
    /// (ino, gen) identifies one incarnation of an inode (file handles).
    pub gen: u64,
    pub kind: Kind,
    /// Permission bits incl. setuid/setgid/sticky (no file type bits).
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    /// 512-byte blocks allocated.
    pub blocks: u64,
    pub nlink: u32,
    pub rdev: u64,
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    /// Bumped by every change to the inode (NFS change attribute).
    pub change: u64,
    /// Preferred I/O size.
    pub blksize: u32,
}

impl Attr {
    /// st_mode: type bits | permission bits.
    pub fn st_mode(&self) -> u32 {
        self.kind.ifmt() | self.mode
    }
}

/// What `setattr` changes (`None` = leave alone).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetAttr {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime: Option<SetTime>,
    pub mtime: Option<SetTime>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    /// Resume `readdir` after this entry by passing it as `after`.
    pub cookie: u64,
    pub name: String,
    pub attr: Attr,
}

/// Result of `write`: the file's size and change counter afterwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteReply {
    pub written: u32,
    pub size: u64,
    pub change: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatFs {
    pub blocks: u64,
    pub bfree: u64,
    pub bavail: u64,
    pub files: u64,
    pub ffree: u64,
    pub bsize: u32,
    pub namelen: u32,
}

/// An open file (or directory).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Handle(pub u64);

#[derive(Debug, Clone)]
pub struct Options {
    /// The front end checks permissions itself (FUSE `default_permissions`):
    /// skip our checks, saving a metadata round trip per call.
    pub kernel_checks: bool,
    /// Dirty stripes buffered per open (striped) file before write-back.
    pub max_dirty: usize,
    /// New files go into shared file logs (packed, design §3) when the
    /// cluster supports it; false keeps every file striped.
    pub packed: bool,
    /// The front end has a kernel writeback cache (FUSE): dirty pages can
    /// be in the kernel when a revoke comes (see `revoke`).
    pub writeback: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self { kernel_checks: false, max_dirty: 64, packed: true, writeback: false }
    }
}

struct OpenFile {
    opens: u32,
    cache: Arc<Mutex<FileData>>,
    /// The inode's change counter as of the last open/commit (buffered
    /// writes don't move it until they commit).
    change: Arc<AtomicU64>,
    /// Cache grant held for the file (W7), if any.
    grant: Option<Grant>,
}

struct HandleState {
    ino: u64,
    flags: i32,
}

pub struct PosixFs {
    meta: MetaClient,
    data: Client,
    opts: Options,
    /// Cluster runs the POSIX metadata ops (else: files and directories
    /// with modes only, everything owned by root).
    posix: bool,
    files: Mutex<HashMap<u64, OpenFile>>,
    handles: StdMutex<HashMap<u64, HandleState>>,
    next_fh: AtomicU64,
    /// Session with the metadata leader (locks); None on pre-POSIX clusters.
    session: Option<Arc<locking::Session>>,
    /// Cache grants in use (`start_caching`).
    caching: std::sync::atomic::AtomicBool,
    invalidator: StdMutex<Option<Invalidator>>,
    /// File logs for packed files (cluster at `LEVEL_FILE_SEGS`).
    packer: Option<Arc<Packer>>,
    /// Which filesystems encrypt new files (`LEVEL_FILE_CRYPT`).
    modes: Arc<FsModes>,
}

impl PosixFs {
    /// Connect to a cluster's metadata service (comma-separated URLs).
    pub async fn connect(meta_url: &str, opts: Options) -> Result<Self> {
        let meta = MetaClient::new(meta_url)?;
        let data = data_client(&meta.config().await?)?;
        Self::new(meta, data, opts).await
    }

    pub async fn new(meta: MetaClient, data: Client, opts: Options) -> Result<Self> {
        let level = meta.level().await?.level;
        let posix = level >= LEVEL_POSIX;
        let session = if posix { Some(locking::Session::open(meta.clone()).await?) } else { None };
        let modes = FsModes::new(meta.clone(), level >= LEVEL_FILE_CRYPT);
        let packer = match &session {
            Some(s) if opts.packed && level >= LEVEL_FILE_SEGS => Some(Packer::new(meta.clone(), data.clone(), format!("posix-session-{}", s.id()), modes.clone())),
            _ => None,
        };
        Ok(Self {
            packer,
            modes,
            session,
            caching: Default::default(),
            invalidator: StdMutex::new(None),
            meta,
            data,
            opts,
            posix,
            files: Mutex::new(HashMap::new()),
            handles: StdMutex::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
        })
    }

    pub fn meta(&self) -> &MetaClient {
        &self.meta
    }

    /// Whether the cluster supports the POSIX metadata ops.
    pub fn posix_enabled(&self) -> bool {
        self.posix
    }

    fn checks(&self) -> bool {
        !self.opts.kernel_checks
    }

    fn need_posix(&self) -> Result<()> {
        if self.posix {
            Ok(())
        } else {
            Err(Errno::EOPNOTSUPP)
        }
    }

    async fn inode(&self, ino: u64) -> Result<Inode> {
        Ok(self.meta.inode(ino).await?)
    }

    /// Attributes, with the size of buffered writes not yet committed.
    async fn attr_of(&self, i: &Inode) -> Attr {
        let size = match self.files.lock().await.get(&i.ino).map(|f| f.cache.clone()) {
            Some(c) => c.lock().await.size(),
            None => i.size,
        };
        let sb = self.data.layout().stripe_bytes() as u32;
        Attr {
            ino: i.ino,
            gen: i.posix.gen,
            kind: i.kind,
            mode: i.mode & 0o7777,
            uid: i.posix.uid,
            gid: i.posix.gid,
            size,
            blocks: size.div_ceil(512),
            nlink: i.nlink,
            rdev: i.posix.rdev,
            atime_ns: if i.posix.atime_ns != 0 { i.posix.atime_ns } else { i.mtime_ns },
            mtime_ns: i.mtime_ns,
            ctime_ns: i.ctime_ns,
            change: i.posix.change,
            blksize: if i.kind == Kind::File { sb } else { 4096 },
        }
    }

    // -------------------------------------------------------- namespace

    pub async fn getattr(&self, ino: u64) -> Result<Attr> {
        let i = self.inode(ino).await?;
        Ok(self.attr_of(&i).await)
    }

    /// Parent of a directory ("..").
    pub async fn parent(&self, dir: u64) -> Result<u64> {
        let i = self.inode(dir).await?;
        if i.kind != Kind::Dir {
            return Err(Errno::ENOTDIR);
        }
        Ok(i.parent)
    }

    pub async fn lookup(&self, c: &Caller, parent: u64, name: &str) -> Result<Attr> {
        check_len(name)?;
        if self.checks() {
            perm::check(c, &self.inode(parent).await?, X)?;
        }
        let i = self.meta.lookup(parent, name).await?;
        Ok(self.attr_of(&i).await)
    }

    /// May `c` access `ino` for `mask` (R_OK=4, W_OK=2, X_OK=1; 0 = exists)?
    pub async fn access(&self, c: &Caller, ino: u64, mask: u32) -> Result<()> {
        let i = self.inode(ino).await?;
        perm::check(c, &i, mask & 7)
    }

    async fn check_create(&self, c: &Caller, parent: u64) -> Result<()> {
        if self.checks() {
            let p = self.inode(parent).await?;
            if p.kind != Kind::Dir {
                return Err(Errno::ENOTDIR);
            }
            perm::check(c, &p, W | X)?;
        }
        Ok(())
    }

    async fn mknode(&self, c: &Caller, parent: u64, name: &str, kind: Kind, mode: u32, rdev: u64, target: Option<String>) -> Result<Attr> {
        let i = self.mknode_inode(c, parent, name, kind, mode, rdev, target).await?;
        Ok(self.attr_of(&i).await)
    }

    #[allow(clippy::too_many_arguments)]
    async fn mknode_inode(&self, c: &Caller, parent: u64, name: &str, kind: Kind, mode: u32, rdev: u64, target: Option<String>) -> Result<Inode> {
        check_len(name)?;
        self.check_create(c, parent).await?;
        let i = if self.posix {
            // A regular file in a filesystem that encrypts new files gets
            // its (derived) keys at create (`LEVEL_FILE_CRYPT`).
            let fs = owfs_meta::tenancy::fs_of(parent);
            let mut retried = false;
            loop {
                let crypt = match kind {
                    Kind::File => self.modes.new_file_crypt(fs).await,
                    _ => None,
                };
                let plain = crypt.is_none();
                let req = PosixReq::MkNode {
                    parent,
                    name: name.into(),
                    kind,
                    mode: mode & 0o7777,
                    umask: c.umask.unwrap_or(0),
                    uid: c.uid,
                    gid: c.gid,
                    rdev,
                    target: target.clone(),
                    crypt,
                };
                match self.meta.posix(req).await {
                    // Refused without keys: the cluster may have reached
                    // `LEVEL_FILE_CRYPT` (or the filesystem started
                    // encrypting) since we looked. Once more.
                    Err(ClientError::Fs(FsError::Invalid)) if kind == Kind::File && plain && !retried => {
                        retried = true;
                        self.modes.recheck_level().await;
                        self.modes.forget(fs);
                    }
                    r => break r?.inode,
                }
            }
        } else {
            let mode = mode & 0o7777 & !c.umask.unwrap_or(0);
            match kind {
                Kind::Dir => self.meta.mkdir(parent, name, mode).await?.inode,
                Kind::File => self.meta.create(parent, name, mode).await?.inode,
                _ => return Err(Errno::EOPNOTSUPP),
            }
        };
        i.ok_or(Errno::EIO)
    }

    pub async fn mkdir(&self, c: &Caller, parent: u64, name: &str, mode: u32) -> Result<Attr> {
        self.mknode(c, parent, name, Kind::Dir, mode, 0, None).await
    }

    pub async fn symlink(&self, c: &Caller, parent: u64, name: &str, target: &str) -> Result<Attr> {
        self.need_posix()?;
        self.mknode(c, parent, name, Kind::Symlink, 0o777, 0, Some(target.into())).await
    }

    /// mknod: `mode` includes the file type bits (S_IFREG, S_IFIFO, ...).
    pub async fn mknod(&self, c: &Caller, parent: u64, name: &str, mode: u32, rdev: u64) -> Result<Attr> {
        let kind = match mode & libc::S_IFMT as u32 {
            0 => Kind::File,
            m if m == libc::S_IFREG as u32 => Kind::File,
            m if m == libc::S_IFIFO as u32 => Kind::Fifo,
            m if m == libc::S_IFSOCK as u32 => Kind::Socket,
            m if m == libc::S_IFCHR as u32 => Kind::CharDev,
            m if m == libc::S_IFBLK as u32 => Kind::BlockDev,
            m if m == libc::S_IFDIR as u32 => Kind::Dir,
            _ => return Err(Errno::EINVAL),
        };
        if matches!(kind, Kind::CharDev | Kind::BlockDev) && !c.is_root() && self.checks() {
            return Err(Errno::EPERM);
        }
        if kind != Kind::File && kind != Kind::Dir {
            self.need_posix()?;
        }
        self.mknode(c, parent, name, kind, mode, rdev, None).await
    }

    /// Create and open a regular file. `excl`: fail if it exists (O_EXCL);
    /// otherwise an existing file is opened (with `flags`' O_TRUNC).
    pub async fn create(&self, c: &Caller, parent: u64, name: &str, mode: u32, flags: i32, excl: bool) -> Result<(Attr, Handle)> {
        match self.mknode_inode(c, parent, name, Kind::File, mode, 0, None).await {
            Ok(i) => {
                let h = self.open_inner(i.ino, flags & !libc::O_TRUNC, Some(&i)).await?;
                Ok((self.attr_of(&i).await, h))
            }
            Err(Errno::EEXIST) if !excl => {
                let a = self.lookup(c, parent, name).await?;
                if a.kind == Kind::Dir {
                    return Err(Errno::EISDIR);
                }
                let h = self.open(c, a.ino, flags).await?;
                Ok((self.getattr(a.ino).await?, h))
            }
            Err(e) => Err(e),
        }
    }

    pub async fn readlink(&self, ino: u64) -> Result<String> {
        let i = self.inode(ino).await?;
        match (i.kind, i.posix.target) {
            (Kind::Symlink, Some(t)) => Ok(t),
            _ => Err(Errno::EINVAL),
        }
    }

    pub async fn link(&self, c: &Caller, ino: u64, parent: u64, name: &str) -> Result<Attr> {
        check_len(name)?;
        self.need_posix()?;
        self.check_create(c, parent).await?;
        let i = self.meta.posix(PosixReq::Link { ino, parent, name: name.into() }).await?.inode.ok_or(Errno::EIO)?;
        Ok(self.attr_of(&i).await)
    }

    async fn check_remove(&self, c: &Caller, parent: u64, name: &str) -> Result<Inode> {
        check_len(name)?;
        let victim = self.meta.lookup(parent, name).await?;
        if self.checks() {
            perm::check_remove(c, &self.inode(parent).await?, &victim)?;
        }
        Ok(victim)
    }

    pub async fn unlink(&self, c: &Caller, parent: u64, name: &str) -> Result<()> {
        let victim = self.check_remove(c, parent, name).await?;
        if victim.kind == Kind::Dir {
            return Err(Errno::EISDIR);
        }
        let m = if self.posix {
            self.meta.posix(PosixReq::Unlink { parent, name: name.into() }).await?
        } else {
            self.meta.unlink(parent, name).await?
        };
        self.after_remove(victim.ino, &m).await;
        Ok(())
    }

    pub async fn rmdir(&self, c: &Caller, parent: u64, name: &str) -> Result<()> {
        let victim = self.check_remove(c, parent, name).await?;
        if victim.kind != Kind::Dir {
            return Err(Errno::ENOTDIR);
        }
        self.meta.rmdir(parent, name).await?;
        Ok(())
    }

    /// The inode lost a link: if it's gone, drop buffered writes to it and
    /// delete its data.
    async fn after_remove(&self, ino: u64, m: &owfs_meta::Mutated) {
        if self.meta.inode(ino).await.is_err() {
            self.files.lock().await.remove(&ino);
        }
        if let Err(e) = self.data.delete_freed(&m.freed).await {
            tracing::warn!(error = %e, "failed to free stripes (orphaned until scrub)");
        }
    }

    /// rename(2) / renameat2 with `RENAME_NOREPLACE` / `RENAME_EXCHANGE`.
    pub async fn rename(&self, c: &Caller, parent: u64, name: &str, new_parent: u64, new_name: &str, flags: u32) -> Result<()> {
        check_len(name)?;
        check_len(new_name)?;
        if flags & !(RENAME_NOREPLACE | RENAME_EXCHANGE) != 0 {
            return Err(Errno::EINVAL);
        }
        let src = self.meta.lookup(parent, name).await?;
        let dst = match self.meta.lookup(new_parent, new_name).await {
            Ok(d) => Some(d),
            Err(ClientError::Fs(FsError::NotFound)) => None,
            Err(e) => return Err(e.into()),
        };
        if self.checks() {
            let sp = self.inode(parent).await?;
            perm::check_remove(c, &sp, &src)?;
            let dp = if new_parent == parent { sp.clone() } else { self.inode(new_parent).await? };
            match &dst {
                Some(d) => perm::check_remove(c, &dp, d)?,
                None => perm::check(c, &dp, W | X)?,
            }
            // Moving a directory to a new parent rewrites its "..".
            if src.kind == Kind::Dir && new_parent != parent {
                perm::check(c, &src, W)?;
            }
            if flags & RENAME_EXCHANGE != 0 {
                if let Some(d) = &dst {
                    if d.kind == Kind::Dir && new_parent != parent {
                        perm::check(c, d, W)?;
                    }
                }
            }
        }
        let m = if flags != 0 || self.posix {
            self.need_posix()?;
            let req = PosixReq::Rename { parent, name: name.into(), new_parent, new_name: new_name.into(), flags };
            self.meta.posix(req).await?
        } else {
            self.meta.rename(parent, name, new_parent, new_name).await?
        };
        if let Some(d) = dst.filter(|d| d.ino != src.ino && flags & RENAME_EXCHANGE == 0) {
            self.after_remove(d.ino, &m).await;
        }
        Ok(())
    }

    /// Up to `limit` entries after cookie `after` (0 = from the start),
    /// without "." and "..". Cookies stay valid while the directory changes;
    /// the verifier is the directory's `change` from `getattr`.
    pub async fn readdir(&self, c: &Caller, ino: u64, after: u64, limit: usize) -> Result<Vec<DirEntry>> {
        if self.checks() {
            perm::check(c, &self.inode(ino).await?, R)?;
        }
        if !self.posix {
            // Old clusters: positional cookies (stable only while the
            // directory doesn't change).
            let all = self.meta.readdir(ino).await?;
            let mut out = Vec::new();
            for (n, e) in all.into_iter().enumerate().skip(after.saturating_sub(2) as usize).take(limit) {
                let i = self.inode(e.ino).await?;
                out.push(DirEntry { cookie: n as u64 + 3, name: e.name, attr: self.attr_of(&i).await });
            }
            return Ok(out);
        }
        let page = self.meta.readdir_plus(ino, after, limit).await?;
        let mut out = Vec::with_capacity(page.len());
        for e in page {
            out.push(DirEntry { cookie: e.cookie, name: e.name, attr: self.attr_of(&e.inode).await });
        }
        Ok(out)
    }

    /// setattr. `h`: the change comes through an open file (ftruncate):
    /// no write-permission check for the size.
    pub async fn setattr(&self, c: &Caller, ino: u64, mut s: SetAttr, h: Option<Handle>) -> Result<Attr> {
        let i = self.inode(ino).await?;
        if self.checks() {
            perm::check_setattr(c, &i, &mut s, h.is_some())?;
        } else if s.size.is_some() && i.kind == Kind::Dir {
            return Err(Errno::EISDIR);
        }
        if let Some(size) = s.size {
            if i.kind != Kind::File {
                return Err(Errno::EINVAL);
            }
            self.truncate(ino, size).await?;
        }
        let rest = SetAttr { size: None, ..s.clone() };
        if rest != SetAttr::default() {
            if self.posix {
                let req = PosixReq::SetAttrs {
                    ino,
                    mode: rest.mode.map(|m| m & 0o7777),
                    uid: rest.uid,
                    gid: rest.gid,
                    size: None,
                    atime: rest.atime,
                    mtime: rest.mtime,
                };
                self.meta.posix(req).await?;
            } else {
                if rest.uid.is_some() || rest.gid.is_some() {
                    return Err(Errno::EOPNOTSUPP);
                }
                let mtime_ns = rest.mtime.map(|t| match t {
                    SetTime::At(ns) => ns,
                    SetTime::Now => std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos() as i64,
                });
                let req = owfs_meta::SetAttrReq { ino, size: None, mode: rest.mode.map(|m| m & 0o7777), mtime_ns };
                self.meta.setattr(req).await?;
            }
        }
        self.getattr(ino).await
    }

    async fn truncate(&self, ino: u64, size: u64) -> Result<()> {
        let (cache, temp) = self.file_cache(ino).await?;
        // A truncate is a write: other clients' caches go first. (A grant
        // taken for a file that isn't open stays until someone revokes it.)
        self.ensure_write_grant(ino).await?;
        let r = cache.lock().await.truncate(size).await;
        if temp {
            self.drop_if_unused(ino).await;
        }
        r
    }

    // ----------------------------------------------------------- xattrs

    pub async fn getxattr(&self, c: &Caller, ino: u64, name: &str) -> Result<Vec<u8>> {
        let i = self.inode(ino).await?;
        if self.checks() {
            perm::check_getxattr(c, &i, name)?;
        }
        i.posix.xattrs.get(name).map(|v| v.0.clone()).ok_or(Errno::ENODATA)
    }

    pub async fn listxattr(&self, c: &Caller, ino: u64) -> Result<Vec<String>> {
        let i = self.inode(ino).await?;
        Ok(i.posix.xattrs.keys().filter(|n| !self.checks() || perm::lists_xattr(c, n)).cloned().collect())
    }

    pub async fn setxattr(&self, c: &Caller, ino: u64, name: &str, value: &[u8], mode: XattrMode) -> Result<()> {
        self.need_posix()?;
        if self.checks() {
            perm::check_setxattr(c, &self.inode(ino).await?, name)?;
        }
        self.meta.posix(PosixReq::SetXattr { ino, name: name.into(), value: Xattr(value.to_vec()), mode }).await?;
        Ok(())
    }

    pub async fn removexattr(&self, c: &Caller, ino: u64, name: &str) -> Result<()> {
        self.need_posix()?;
        if self.checks() {
            perm::check_setxattr(c, &self.inode(ino).await?, name)?;
        }
        self.meta.posix(PosixReq::RemoveXattr { ino, name: name.into() }).await?;
        Ok(())
    }

    /// The default ACL of a directory, if it has one (xattr bytes).
    pub async fn default_acl(&self, ino: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.inode(ino).await?.posix.xattrs.get(ACL_DEFAULT).map(|v| v.0.clone()))
    }

    /// The access ACL of an inode, if it has one beyond its mode.
    pub async fn access_acl(&self, ino: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.inode(ino).await?.posix.xattrs.get(ACL_ACCESS).map(|v| v.0.clone()))
    }

    // ------------------------------------------------------------- data

    /// The stripe cache of an open file; `true` if it was opened just for
    /// this call (drop it with `drop_if_unused`).
    /// Open the data of file `ino` (packed or striped).
    pub(crate) async fn open_data(&self, ino: u64) -> Result<FileData> {
        FileData::open(&self.meta, &self.data, self.packer.as_ref(), ino, self.opts.max_dirty, None).await
    }

    /// Whether `ino` is open (or cached) packed; None if not open here.
    pub async fn is_packed(&self, ino: u64) -> Option<bool> {
        let c = self.files.lock().await.get(&ino).map(|f| f.cache.clone())?;
        let packed = c.lock().await.is_packed();
        Some(packed)
    }

    /// Grants are in use and this file has none: nobody tells us about
    /// other clients' writes.
    pub(crate) fn ungranted(&self, granted: bool) -> bool {
        self.caching.load(Ordering::Relaxed) && !granted
    }

    async fn file_cache(&self, ino: u64) -> Result<(Arc<Mutex<FileData>>, bool)> {
        let mut files = self.files.lock().await;
        if let Some(f) = files.get(&ino) {
            return Ok((f.cache.clone(), false));
        }
        let cache = Arc::new(Mutex::new(self.open_data(ino).await?));
        files.insert(ino, OpenFile { opens: 0, cache: cache.clone(), change: Default::default(), grant: None });
        Ok((cache, true))
    }

    async fn drop_if_unused(&self, ino: u64) {
        let mut files = self.files.lock().await;
        if let Some(f) = files.get(&ino) {
            // Idle files holding a cache grant stay cached (see release).
            if f.opens == 0 && f.grant.is_none() && f.cache.lock().await.dirty() == 0 {
                files.remove(&ino);
            }
        }
    }

    /// `known`: the inode as the caller just fetched it. Only used without
    /// cache grants: with them, what we load must be read after the grant.
    async fn open_inner(&self, ino: u64, flags: i32, known: Option<&Inode>) -> Result<Handle> {
        let known = if self.caching.load(Ordering::Relaxed) { None } else { known };
        let mut files = self.files.lock().await;
        match files.get_mut(&ino) {
            Some(f) if f.opens == 0 => {
                // Opened for a truncate only so far: now really open.
                f.opens = 1;
                let ungranted = f.grant.is_none();
                drop(files);
                self.register_open(ino).await?;
                if ungranted {
                    self.grant_or_revalidate(ino).await;
                }
                return self.new_handle(ino, flags).await;
            }
            Some(f) => {
                f.opens += 1;
                let ungranted = f.grant.is_none();
                drop(files);
                if ungranted {
                    self.grant_or_revalidate(ino).await;
                }
            }
            None => {
                drop(files);
                // Grant first, so what we load is covered by it.
                let grant = self.acquire_read_grant(ino).await;
                let mut cache = FileData::open(&self.meta, &self.data, self.packer.as_ref(), ino, self.opts.max_dirty, known).await?;
                cache.set_refetch(self.ungranted(grant.is_some()));
                let change = match known {
                    Some(i) => i.posix.change,
                    None => self.inode(ino).await?.posix.change,
                };
                let change = Arc::new(AtomicU64::new(change));
                let mut files = self.files.lock().await;
                match files.get_mut(&ino) {
                    Some(f) => f.opens += 1, // a concurrent open won
                    None => {
                        files.insert(ino, OpenFile { opens: 1, cache: Arc::new(Mutex::new(cache)), change, grant });
                    }
                }
                drop(files);
                self.register_open(ino).await?;
                return self.new_handle(ino, flags).await;
            }
        }
        self.new_handle(ino, flags).await
    }

    /// Another open of a file we hold no grant on: try for one, else
    /// revalidate (close-to-open).
    async fn grant_or_revalidate(&self, ino: u64) {
        match self.acquire_read_grant(ino).await {
            Some(g) => {
                self.revalidate(ino).await;
                let cache = self.files.lock().await.get_mut(&ino).map(|f| {
                    f.grant.get_or_insert(g);
                    f.cache.clone()
                });
                if let Some(c) = cache {
                    c.lock().await.set_refetch(false);
                }
            }
            None => self.revalidate(ino).await,
        }
    }

    async fn new_handle(&self, ino: u64, flags: i32) -> Result<Handle> {
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        self.handles.lock().unwrap().insert(fh, HandleState { ino, flags });
        if flags & libc::O_TRUNC != 0 {
            self.truncate(ino, 0).await?;
        }
        Ok(Handle(fh))
    }

    /// Open a file (`flags` as open(2)). Directories open without data.
    pub async fn open(&self, c: &Caller, ino: u64, flags: i32) -> Result<Handle> {
        let i = self.inode(ino).await?;
        let acc = flags & libc::O_ACCMODE;
        if self.checks() {
            let mut want = 0;
            if acc == libc::O_RDONLY || acc == libc::O_RDWR {
                want |= R;
            }
            if acc == libc::O_WRONLY || acc == libc::O_RDWR || flags & libc::O_TRUNC != 0 {
                want |= W;
            }
            perm::check(c, &i, want)?;
        }
        match i.kind {
            Kind::File => self.open_inner(ino, flags, Some(&i)).await,
            Kind::Dir if acc != libc::O_RDONLY => Err(Errno::EISDIR),
            _ => {
                let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
                self.handles.lock().unwrap().insert(fh, HandleState { ino, flags: flags | libc::O_PATH });
                Ok(Handle(fh))
            }
        }
    }

    fn handle(&self, h: Handle) -> Result<(u64, i32)> {
        self.handles.lock().unwrap().get(&h.0).map(|s| (s.ino, s.flags)).ok_or(Errno::EBADF)
    }

    async fn cache_of(&self, ino: u64) -> Result<Arc<Mutex<FileData>>> {
        self.files.lock().await.get(&ino).map(|f| f.cache.clone()).ok_or(Errno::EBADF)
    }

    /// After taking a lock: drop cached data if another client changed the
    /// file since we loaded it (and we have nothing buffered).
    pub(crate) async fn revalidate(&self, ino: u64) {
        let Some((cache, change, granted)) = self.files.lock().await.get(&ino).map(|f| (f.cache.clone(), f.change.clone(), f.grant.is_some())) else { return };
        let Ok(i) = self.meta.inode(ino).await else { return };
        if i.posix.change == change.load(Ordering::Relaxed) {
            return;
        }
        let mut c = cache.lock().await;
        if c.dirty() != 0 {
            return;
        }
        if let Ok(mut fresh) = self.open_data(ino).await {
            fresh.set_refetch(self.ungranted(granted));
            *c = fresh;
            change.store(i.posix.change, Ordering::Relaxed);
        }
    }

    async fn change_of(&self, ino: u64) -> Option<Arc<AtomicU64>> {
        self.files.lock().await.get(&ino).map(|f| f.change.clone())
    }

    pub async fn read(&self, h: Handle, off: u64, len: u32) -> Result<Vec<u8>> {
        let (ino, flags) = self.handle(h)?;
        if flags & libc::O_PATH != 0 {
            return Err(Errno::EISDIR);
        }
        if flags & libc::O_ACCMODE == libc::O_WRONLY {
            return Err(Errno::EBADF);
        }
        let cache = self.cache_of(ino).await?;
        let mut c = cache.lock().await;
        let size = c.size();
        if off >= size {
            return Ok(vec![]);
        }
        c.read(off, (len as u64).min(size - off)).await
    }

    /// Write at `off` (with O_APPEND: at the end). Buffered until `commit`,
    /// `release`, or the stripe cache fills; O_SYNC/O_DSYNC commit now.
    pub async fn write(&self, h: Handle, off: u64, data: &[u8]) -> Result<WriteReply> {
        let (ino, flags) = self.handle(h)?;
        if flags & libc::O_ACCMODE == libc::O_RDONLY || flags & libc::O_PATH != 0 {
            return Err(Errno::EBADF);
        }
        self.ensure_write_grant(ino).await?;
        let cache = self.cache_of(ino).await?;
        let mut c = cache.lock().await;
        let off = if flags & libc::O_APPEND != 0 { c.size() } else { off };
        c.write(off, data).await?;
        let size = c.size();
        let sync = flags & (libc::O_SYNC | libc::O_DSYNC) != 0;
        if sync {
            c.flush().await?;
        }
        drop(c);
        let change = if sync {
            self.commit(h).await?.change
        } else {
            self.change_of(ino).await.map_or(0, |c| c.load(Ordering::Relaxed))
        };
        Ok(WriteReply { written: data.len() as u32, size, change })
    }

    /// Make everything written to the file durable: data on the chunk
    /// servers and the metadata committed (fsync, NFS COMMIT).
    pub async fn commit(&self, h: Handle) -> Result<Attr> {
        let (ino, _) = self.handle(h)?;
        if let Ok(cache) = self.cache_of(ino).await {
            cache.lock().await.flush().await?;
        }
        let a = self.getattr(ino).await?;
        if let Some(c) = self.change_of(ino).await {
            c.store(a.change, Ordering::Relaxed);
        }
        Ok(a)
    }

    /// close(2) of one descriptor: commit (close-to-open), forget the handle.
    pub async fn release(&self, h: Handle) -> Result<()> {
        let (ino, flags) = self.handle(h)?;
        let r = if flags & libc::O_PATH == 0 { self.flush_file(ino).await } else { Ok(()) };
        self.handles.lock().unwrap().remove(&h.0);
        if flags & libc::O_PATH == 0 {
            let mut last = false;
            let mut give_back = None;
            let mut files = self.files.lock().await;
            let idle_cached = files.values().filter(|f| f.opens == 0 && f.grant.is_some()).count();
            if let Some(f) = files.get_mut(&ino) {
                f.opens = f.opens.saturating_sub(1);
                last = f.opens == 0;
                // Last close: with a grant, keep the file cached (like an NFS
                // delegation) until a revoke, up to MAX_IDLE_CACHED files;
                // otherwise give the grant back and forget the data.
                if last && (f.grant.is_none() || idle_cached >= MAX_IDLE_CACHED) {
                    give_back = f.grant.take();
                    if f.cache.lock().await.dirty() == 0 {
                        files.remove(&ino);
                    }
                }
            }
            drop(files);
            if last {
                if give_back.is_some() {
                    self.forget_cached(ino, give_back).await;
                }
                self.unregister_open(ino).await;
            }
        }
        r
    }

    /// Commit buffered writes of `ino` (FUSE flush on every close of an fd).
    pub async fn flush_file(&self, ino: u64) -> Result<()> {
        if let Ok(cache) = self.cache_of(ino).await {
            cache.lock().await.flush().await?;
        }
        Ok(())
    }

    pub async fn statfs(&self) -> Result<StatFs> {
        // Capacity reporting needs chunk server usage (manager); until then
        // a large constant so tools don't refuse to write.
        Ok(StatFs { blocks: 1 << 32, bfree: 1 << 31, bavail: 1 << 31, files: 1 << 32, ffree: 1 << 31, bsize: 4096, namelen: 255 })
    }
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn s<T: Send + Sync>() {}
    s::<PosixFs>();
}
