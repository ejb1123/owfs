//! Protocol-neutral filesystem interface for owfs gateways.
//!
//! NFS, SMB (through the C ABI) and S3 front ends are written against
//! [`Vfs`]. The real filesystem (posixfs's `owfs-posix::PosixFs`) is adapted
//! to it; [`MemFs`] is a complete in-memory implementation used by every
//! protocol test. See docs/design-gateways.md.
//!
//! The interface is inode-handle based. Every call carries the [`Caller`];
//! the filesystem, not the protocol, checks permissions. Names are UTF-8.

use std::future::Future;

pub mod locks;
mod memfs;

pub use locks::{Lock, LockKind, LockOwner, LockTable};
pub use memfs::MemFs;

pub type Ino = u64;

/// Who is asking. `uid == 0` bypasses permission checks (after any
/// squashing the protocol applies).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Caller {
    pub uid: u32,
    pub gid: u32,
    pub groups: Vec<u32>,
}

impl Caller {
    pub fn root() -> Self {
        Caller { uid: 0, gid: 0, groups: Vec::new() }
    }
    pub fn new(uid: u32, gid: u32) -> Self {
        Caller { uid, gid, groups: Vec::new() }
    }
    pub fn in_group(&self, gid: u32) -> bool {
        self.gid == gid || self.groups.contains(&gid)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FileType {
    File,
    Dir,
    Symlink,
    BlockDev,
    CharDev,
    Fifo,
    Socket,
}

impl FileType {
    /// The `S_IFMT` bits for this type.
    pub fn mode_bits(self) -> u32 {
        match self {
            FileType::File => 0o100000,
            FileType::Dir => 0o040000,
            FileType::Symlink => 0o120000,
            FileType::BlockDev => 0o060000,
            FileType::CharDev => 0o020000,
            FileType::Fifo => 0o010000,
            FileType::Socket => 0o140000,
        }
    }
}

/// Attributes of an inode. Times are nanoseconds since the Unix epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attr {
    pub ino: Ino,
    /// Changes whenever an inode number is reused: (ino, generation) is a
    /// stable file identity (NFS file handles).
    pub generation: u64,
    pub kind: FileType,
    /// Permission bits only (0o7777).
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    /// Bytes allocated.
    pub used: u64,
    pub rdev: (u32, u32),
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub btime_ns: i64,
    /// Bumped by every change to the inode, data included (NFS `change`).
    pub change: u64,
    /// Filesystem id (tenancy: one per owfs filesystem).
    pub fsid: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetTime {
    Now,
    At(i64),
}

/// Attribute changes; `None` leaves a field alone.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetAttr {
    pub mode: Option<u32>,
    pub uid: Option<u32>,
    pub gid: Option<u32>,
    pub size: Option<u64>,
    pub atime: Option<SetTime>,
    pub mtime: Option<SetTime>,
}

impl SetAttr {
    pub fn is_empty(&self) -> bool {
        *self == SetAttr::default()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub name: String,
    pub ino: Ino,
    pub kind: FileType,
    /// Pass back to [`Vfs::readdir`] to continue after this entry. Stable
    /// for as long as the entry exists, whatever else changes in the
    /// directory. Never 0.
    pub cookie: u64,
    /// Filled when `readdir` was asked for attributes.
    pub attr: Option<Attr>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadDir {
    pub entries: Vec<DirEntry>,
    pub eof: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StatFs {
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub avail_bytes: u64,
    pub total_files: u64,
    pub free_files: u64,
    pub avail_files: u64,
    pub block_size: u32,
    pub name_max: u32,
}

/// How durable a write must be before it returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stable {
    /// May sit in the write-back buffer until [`Vfs::commit`].
    Unstable,
    DataSync,
    FileSync,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteResult {
    pub count: u32,
    pub committed: Stable,
    /// Attributes after the write (size, change counter).
    pub attr: Attr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum XattrFlag {
    Either,
    /// Fail with `Exist` if it exists.
    Create,
    /// Fail with `NoData` if it doesn't.
    Replace,
}

/// Access bits for [`Vfs::access`] (same values as NFSv3 ACCESS3_*).
pub mod access {
    pub const READ: u32 = 0x01;
    pub const LOOKUP: u32 = 0x02;
    pub const MODIFY: u32 = 0x04;
    pub const EXTEND: u32 = 0x08;
    pub const DELETE: u32 = 0x10;
    pub const EXECUTE: u32 = 0x20;
    pub const ALL: u32 = 0x3f;
}

/// Errors, by errno.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VfsError {
    Perm,
    NoEnt,
    Io(String),
    Access,
    Exist,
    XDev,
    NotDir,
    IsDir,
    Inval,
    FBig,
    NoSpc,
    RoFs,
    MLink,
    NameTooLong,
    NotEmpty,
    DQuot,
    Stale,
    NotSupp,
    Busy,
    Loop,
    /// No such xattr (ENODATA).
    NoData,
    /// Value too large (E2BIG / ERANGE).
    TooBig,
    /// A conflicting byte-range lock is held.
    LockConflict(Lock),
    /// Locks are temporarily refused (grace period after a restart).
    Grace,
}

impl VfsError {
    pub fn errno(&self) -> i32 {
        match self {
            VfsError::Perm => 1,
            VfsError::NoEnt => 2,
            VfsError::Io(_) => 5,
            VfsError::Access => 13,
            VfsError::Busy => 16,
            VfsError::Exist => 17,
            VfsError::XDev => 18,
            VfsError::NotDir => 20,
            VfsError::IsDir => 21,
            VfsError::Inval => 22,
            VfsError::FBig => 27,
            VfsError::NoSpc => 28,
            VfsError::RoFs => 30,
            VfsError::MLink => 31,
            VfsError::TooBig => 7,
            VfsError::NameTooLong => 36,
            VfsError::NotEmpty => 39,
            VfsError::Loop => 40,
            VfsError::NoData => 61,
            VfsError::Stale => 116,
            VfsError::DQuot => 122,
            VfsError::NotSupp => 95,
            VfsError::LockConflict(_) => 11,
            VfsError::Grace => 11,
        }
    }
}

impl std::fmt::Display for VfsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            VfsError::Io(m) => write!(f, "I/O error: {m}"),
            VfsError::LockConflict(l) => write!(f, "lock conflict with {:?}", l.owner),
            other => write!(f, "{other:?} (errno {})", other.errno()),
        }
    }
}

impl std::error::Error for VfsError {}

pub type Result<T> = std::result::Result<T, VfsError>;

/// Longest name component.
pub const NAME_MAX: usize = 255;

/// Reject names that can never be directory entries.
pub fn check_name(name: &str) -> Result<()> {
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\0') {
        return Err(VfsError::Inval);
    }
    if name.len() > NAME_MAX {
        return Err(VfsError::NameTooLong);
    }
    Ok(())
}

/// The filesystem as gateways see it. Implementations must be cheap to
/// share (`Arc`) and safe to call concurrently.
///
/// Conventions: `lookup` resolves "." and ".." too (".." of the root is the
/// root). `readdir` never returns "." or "..". `read` past EOF returns fewer
/// bytes; the bool is EOF. Locks never block: a conflict returns
/// `VfsError::LockConflict(holder)` and the protocol decides whether to
/// retry or call back.
pub trait Vfs: Send + Sync + 'static {
    /// The root directory of this filesystem.
    fn root(&self) -> Ino;

    fn getattr(&self, ino: Ino) -> impl Future<Output = Result<Attr>> + Send;
    fn setattr(&self, c: &Caller, ino: Ino, set: SetAttr) -> impl Future<Output = Result<Attr>> + Send;
    fn lookup(&self, c: &Caller, dir: Ino, name: &str) -> impl Future<Output = Result<Attr>> + Send;
    /// Which of the requested [`access`] bits the caller has.
    fn access(&self, c: &Caller, ino: Ino, mask: u32) -> impl Future<Output = Result<u32>> + Send;

    fn read(&self, c: &Caller, ino: Ino, off: u64, len: u32) -> impl Future<Output = Result<(Vec<u8>, bool)>> + Send;
    fn write(&self, c: &Caller, ino: Ino, off: u64, data: &[u8], stable: Stable)
        -> impl Future<Output = Result<WriteResult>> + Send;
    /// Make every earlier write to `ino` durable.
    fn commit(&self, c: &Caller, ino: Ino) -> impl Future<Output = Result<Attr>> + Send;

    /// Create a regular file. With `exclusive`, an existing name fails with
    /// `Exist`; otherwise the existing file is returned (as long as it is a
    /// regular file). Returns the attributes and whether it was created.
    fn create(&self, c: &Caller, dir: Ino, name: &str, mode: u32, exclusive: bool)
        -> impl Future<Output = Result<(Attr, bool)>> + Send;
    fn mkdir(&self, c: &Caller, dir: Ino, name: &str, mode: u32) -> impl Future<Output = Result<Attr>> + Send;
    fn symlink(&self, c: &Caller, dir: Ino, name: &str, target: &str) -> impl Future<Output = Result<Attr>> + Send;
    /// Special files: devices, fifos, sockets.
    fn mknod(&self, c: &Caller, dir: Ino, name: &str, kind: FileType, mode: u32, rdev: (u32, u32))
        -> impl Future<Output = Result<Attr>> + Send;
    fn readlink(&self, c: &Caller, ino: Ino) -> impl Future<Output = Result<String>> + Send;
    fn link(&self, c: &Caller, ino: Ino, dir: Ino, name: &str) -> impl Future<Output = Result<Attr>> + Send;
    fn unlink(&self, c: &Caller, dir: Ino, name: &str) -> impl Future<Output = Result<()>> + Send;
    fn rmdir(&self, c: &Caller, dir: Ino, name: &str) -> impl Future<Output = Result<()>> + Send;
    /// Atomically replaces an existing target (file over file, empty dir
    /// over dir).
    fn rename(&self, c: &Caller, from_dir: Ino, from: &str, to_dir: Ino, to: &str)
        -> impl Future<Output = Result<()>> + Send;
    /// Entries after `cookie` (0 = from the start), at most `max`.
    fn readdir(&self, c: &Caller, dir: Ino, cookie: u64, max: usize, with_attrs: bool)
        -> impl Future<Output = Result<ReadDir>> + Send;
    fn statfs(&self, ino: Ino) -> impl Future<Output = Result<StatFs>> + Send;

    /// Keep `ino` alive while it is open, even after its last unlink.
    fn open(&self, c: &Caller, ino: Ino, access_mask: u32) -> impl Future<Output = Result<Attr>> + Send;
    fn close(&self, ino: Ino) -> impl Future<Output = Result<()>> + Send;

    fn getxattr(&self, c: &Caller, ino: Ino, name: &str) -> impl Future<Output = Result<Vec<u8>>> + Send;
    fn setxattr(&self, c: &Caller, ino: Ino, name: &str, value: &[u8], flag: XattrFlag)
        -> impl Future<Output = Result<()>> + Send;
    fn listxattr(&self, c: &Caller, ino: Ino) -> impl Future<Output = Result<Vec<String>>> + Send;
    fn removexattr(&self, c: &Caller, ino: Ino, name: &str) -> impl Future<Output = Result<()>> + Send;

    /// Take (or convert, or extend) a byte-range lock. Never blocks.
    fn lock(&self, ino: Ino, lock: Lock) -> impl Future<Output = Result<()>> + Send;
    /// The first lock that would conflict with `lock`, if any.
    fn test_lock(&self, ino: Ino, lock: Lock) -> impl Future<Output = Result<Option<Lock>>> + Send;
    /// Release `[start, start+len)` held by `owner` (len 0 = to the end).
    fn unlock(&self, ino: Ino, owner: &LockOwner, start: u64, len: u64) -> impl Future<Output = Result<()>> + Send;
    /// Release every lock held by owners of `client` (client gone).
    fn unlock_client(&self, client: &[u8]) -> impl Future<Output = Result<()>> + Send;
}

/// POSIX permission check against `mode`/`uid`/`gid` for the rwx bits in
/// `want` (4 = read, 2 = write, 1 = execute/search).
pub fn mode_permits(c: &Caller, attr: &Attr, want: u32) -> bool {
    if c.uid == 0 {
        // Root may do anything except execute a file with no x bit at all.
        return want & 1 == 0 || attr.kind == FileType::Dir || attr.mode & 0o111 != 0;
    }
    let bits = if c.uid == attr.uid {
        (attr.mode >> 6) & 7
    } else if c.in_group(attr.gid) {
        (attr.mode >> 3) & 7
    } else {
        attr.mode & 7
    };
    bits & want == want
}

/// The default [`Vfs::access`] computation from mode bits.
pub fn access_from_mode(c: &Caller, attr: &Attr, mask: u32) -> u32 {
    let mut out = 0;
    let dir = attr.kind == FileType::Dir;
    if mask & access::READ != 0 && mode_permits(c, attr, 4) {
        out |= access::READ;
    }
    if mask & access::LOOKUP != 0 && dir && mode_permits(c, attr, 1) {
        out |= access::LOOKUP;
    }
    if mask & (access::MODIFY | access::EXTEND) != 0 && mode_permits(c, attr, 2) {
        out |= mask & (access::MODIFY | access::EXTEND);
    }
    if mask & access::DELETE != 0 && dir && mode_permits(c, attr, 3) {
        out |= access::DELETE;
    }
    if mask & access::EXECUTE != 0 && !dir && mode_permits(c, attr, 1) {
        out |= access::EXECUTE;
    }
    out
}
