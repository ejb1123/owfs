//! A complete in-memory [`Vfs`] with POSIX semantics: permissions,
//! sticky directories, set-id bits, hard links, symlinks, special files,
//! xattrs, open-unlinked files, byte-range locks. The reference
//! implementation the protocol tests run against.

use crate::locks::{Lock, LockOwner, LockTable};
use crate::*;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

const ROOT: Ino = 1;
const MAX_LINKS: u32 = 65000;
const XATTR_MAX: usize = 64 * 1024;
/// Cookies 0..=2 are reserved (start, and NFSv4's "." / "..").
const FIRST_COOKIE: u64 = 3;

pub struct MemFs {
    st: Mutex<State>,
}

struct State {
    nodes: HashMap<Ino, Node>,
    next_ino: Ino,
    next_gen: u64,
    change: u64,
    capacity: u64,
    used: u64,
    max_files: u64,
    locks: LockTable,
}

struct Node {
    attr: Attr,
    data: Data,
    xattrs: BTreeMap<String, Vec<u8>>,
    opens: u32,
}

enum Data {
    File(Vec<u8>),
    Dir(Dir),
    Symlink(String),
    Special,
}

struct Dir {
    parent: Ino,
    by_name: HashMap<String, (Ino, u64)>,
    by_cookie: BTreeMap<u64, String>,
    next_cookie: u64,
}

impl Dir {
    fn new(parent: Ino) -> Self {
        Dir { parent, by_name: HashMap::new(), by_cookie: BTreeMap::new(), next_cookie: FIRST_COOKIE }
    }
    fn insert(&mut self, name: &str, ino: Ino) {
        let cookie = self.next_cookie;
        self.next_cookie += 1;
        self.by_name.insert(name.to_string(), (ino, cookie));
        self.by_cookie.insert(cookie, name.to_string());
    }
    fn remove(&mut self, name: &str) -> Option<Ino> {
        let (ino, cookie) = self.by_name.remove(name)?;
        self.by_cookie.remove(&cookie);
        Some(ino)
    }
}

fn now_ns() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as i64).unwrap_or(0)
}

fn set_time(t: SetTime) -> i64 {
    match t {
        SetTime::Now => now_ns(),
        SetTime::At(ns) => ns,
    }
}

impl Default for MemFs {
    fn default() -> Self {
        Self::new()
    }
}

impl MemFs {
    /// An empty filesystem: root directory 0o755 owned by root, 1 GiB.
    pub fn new() -> Self {
        Self::with_capacity(1 << 30)
    }

    pub fn with_capacity(capacity: u64) -> Self {
        let now = now_ns();
        let root = Node {
            attr: Attr {
                ino: ROOT,
                generation: 1,
                kind: FileType::Dir,
                mode: 0o755,
                nlink: 2,
                uid: 0,
                gid: 0,
                size: 4096,
                used: 4096,
                rdev: (0, 0),
                atime_ns: now,
                mtime_ns: now,
                ctime_ns: now,
                btime_ns: now,
                change: 1,
                fsid: 1,
            },
            data: Data::Dir(Dir::new(ROOT)),
            xattrs: BTreeMap::new(),
            opens: 0,
        };
        let mut nodes = HashMap::new();
        nodes.insert(ROOT, root);
        MemFs {
            st: Mutex::new(State {
                nodes,
                next_ino: 2,
                next_gen: 2,
                change: 2,
                capacity,
                used: 0,
                max_files: 1 << 20,
                locks: LockTable::new(),
            }),
        }
    }

    fn st(&self) -> std::sync::MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Number of inodes (tests: check nothing leaks).
    pub fn inode_count(&self) -> usize {
        self.st().nodes.len()
    }
}

impl State {
    fn node(&self, ino: Ino) -> Result<&Node> {
        self.nodes.get(&ino).ok_or(VfsError::Stale)
    }
    fn node_mut(&mut self, ino: Ino) -> Result<&mut Node> {
        self.nodes.get_mut(&ino).ok_or(VfsError::Stale)
    }
    fn bump(&mut self) -> u64 {
        self.change += 1;
        self.change
    }
    /// Mark `ino` changed (metadata): new change counter and ctime.
    fn touch(&mut self, ino: Ino, now: i64) {
        let ch = self.bump();
        if let Some(n) = self.nodes.get_mut(&ino) {
            n.attr.change = ch;
            n.attr.ctime_ns = now;
        }
    }
    /// A directory's contents changed: mtime too.
    fn touch_dir(&mut self, ino: Ino, now: i64) {
        self.touch(ino, now);
        if let Some(n) = self.nodes.get_mut(&ino) {
            n.attr.mtime_ns = now;
        }
    }
    fn dir(&self, ino: Ino) -> Result<&Dir> {
        match &self.node(ino)?.data {
            Data::Dir(d) => Ok(d),
            _ => Err(VfsError::NotDir),
        }
    }
    fn dir_mut(&mut self, ino: Ino) -> Result<&mut Dir> {
        match &mut self.node_mut(ino)?.data {
            Data::Dir(d) => Ok(d),
            _ => Err(VfsError::NotDir),
        }
    }
    fn child(&self, dir: Ino, name: &str) -> Result<Ino> {
        self.dir(dir)?.by_name.get(name).map(|e| e.0).ok_or(VfsError::NoEnt)
    }
    /// Search permission on a directory.
    fn may_search(&self, c: &Caller, dir: Ino) -> Result<()> {
        let n = self.node(dir)?;
        if n.attr.kind != FileType::Dir {
            return Err(VfsError::NotDir);
        }
        if mode_permits(c, &n.attr, 1) {
            Ok(())
        } else {
            Err(VfsError::Access)
        }
    }
    /// Write + search on a directory (create/remove entries).
    fn may_modify(&self, c: &Caller, dir: Ino) -> Result<()> {
        let n = self.node(dir)?;
        if n.attr.kind != FileType::Dir {
            return Err(VfsError::NotDir);
        }
        if mode_permits(c, &n.attr, 3) {
            Ok(())
        } else {
            Err(VfsError::Access)
        }
    }
    /// Sticky-directory rule for removing/renaming `victim` out of `dir`.
    fn sticky_ok(&self, c: &Caller, dir: Ino, victim: Ino) -> Result<()> {
        let d = &self.node(dir)?.attr;
        let v = &self.node(victim)?.attr;
        if d.mode & 0o1000 != 0 && c.uid != 0 && c.uid != d.uid && c.uid != v.uid {
            return Err(VfsError::Perm);
        }
        Ok(())
    }
    fn new_node(&mut self, c: &Caller, dir: Ino, kind: FileType, mode: u32, data: Data) -> Result<Attr> {
        if self.nodes.len() as u64 >= self.max_files {
            return Err(VfsError::NoSpc);
        }
        let parent = self.node(dir)?.attr.clone();
        let sgid_dir = parent.mode & 0o2000 != 0;
        let gid = if sgid_dir { parent.gid } else { c.gid };
        let mut mode = mode & 0o7777;
        if kind == FileType::Dir && sgid_dir {
            mode |= 0o2000;
        }
        // A non-member may not create a setgid file.
        if kind != FileType::Dir && mode & 0o2000 != 0 && c.uid != 0 && !c.in_group(gid) {
            mode &= !0o2000;
        }
        let ino = self.next_ino;
        self.next_ino += 1;
        let generation = self.next_gen;
        self.next_gen += 1;
        let change = self.bump();
        let now = now_ns();
        let size = match &data {
            Data::Dir(_) => 4096,
            Data::Symlink(t) => t.len() as u64,
            _ => 0,
        };
        let attr = Attr {
            ino,
            generation,
            kind,
            mode,
            nlink: if kind == FileType::Dir { 2 } else { 1 },
            uid: c.uid,
            gid,
            size,
            used: size,
            rdev: (0, 0),
            atime_ns: now,
            mtime_ns: now,
            ctime_ns: now,
            btime_ns: now,
            change,
            fsid: parent.fsid,
        };
        self.nodes.insert(ino, Node { attr: attr.clone(), data, xattrs: BTreeMap::new(), opens: 0 });
        Ok(attr)
    }
    /// Link a fresh node into `dir` (counts, times).
    fn attach(&mut self, dir: Ino, name: &str, ino: Ino, is_dir: bool) -> Result<()> {
        self.dir_mut(dir)?.insert(name, ino);
        if is_dir {
            self.node_mut(dir)?.attr.nlink += 1;
        }
        self.touch_dir(dir, now_ns());
        Ok(())
    }
    /// Drop one link to `ino`; free it when nothing refers to it.
    fn drop_link(&mut self, ino: Ino) {
        let now = now_ns();
        let free = {
            let Some(n) = self.nodes.get_mut(&ino) else { return };
            if n.attr.kind == FileType::Dir {
                n.attr.nlink = 0;
            } else {
                n.attr.nlink = n.attr.nlink.saturating_sub(1);
            }
            n.attr.nlink == 0 && n.opens == 0
        };
        if free {
            self.free(ino);
        } else {
            self.touch(ino, now);
        }
    }
    fn free(&mut self, ino: Ino) {
        if let Some(n) = self.nodes.remove(&ino) {
            if let Data::File(d) = &n.data {
                self.used -= d.len() as u64;
            }
            self.locks.forget(ino);
        }
    }
    fn is_ancestor(&self, anc: Ino, mut ino: Ino) -> bool {
        loop {
            if ino == anc {
                return true;
            }
            match self.dir(ino) {
                Ok(d) if d.parent != ino => ino = d.parent,
                _ => return false,
            }
        }
    }
    fn create_check(&self, c: &Caller, dir: Ino, name: &str) -> Result<()> {
        check_name(name)?;
        self.may_modify(c, dir)?;
        if self.dir(dir)?.by_name.contains_key(name) {
            return Err(VfsError::Exist);
        }
        Ok(())
    }
    fn xattr_access(&self, c: &Caller, ino: Ino, name: &str, write: bool) -> Result<()> {
        if name.len() > NAME_MAX || name.is_empty() {
            return Err(VfsError::NameTooLong);
        }
        let a = &self.node(ino)?.attr;
        let ns = name.split('.').next().unwrap_or("");
        match ns {
            "user" => {
                if !matches!(a.kind, FileType::File | FileType::Dir) {
                    return Err(VfsError::Perm);
                }
                let want = if write { 2 } else { 4 };
                if !mode_permits(c, a, want) {
                    return Err(VfsError::Access);
                }
            }
            "trusted" => {
                if c.uid != 0 {
                    return Err(VfsError::Perm);
                }
            }
            "security" | "system" => {
                if write && c.uid != 0 && c.uid != a.uid {
                    return Err(VfsError::Perm);
                }
            }
            _ => return Err(VfsError::NotSupp),
        }
        Ok(())
    }
}

impl Vfs for MemFs {
    fn root(&self) -> Ino {
        ROOT
    }

    async fn getattr(&self, ino: Ino) -> Result<Attr> {
        Ok(self.st().node(ino)?.attr.clone())
    }

    async fn setattr(&self, c: &Caller, ino: Ino, set: SetAttr) -> Result<Attr> {
        let mut st = self.st();
        let a = st.node(ino)?.attr.clone();
        let owner = c.uid == 0 || c.uid == a.uid;
        if let Some(size) = set.size {
            match a.kind {
                FileType::Dir => return Err(VfsError::IsDir),
                FileType::File => {}
                _ => return Err(VfsError::Inval),
            }
            if !owner && !mode_permits(c, &a, 2) {
                return Err(VfsError::Access);
            }
            if size > (1 << 40) {
                return Err(VfsError::FBig);
            }
            let old = a.size;
            if size > old && st.used + (size - old) > st.capacity {
                return Err(VfsError::NoSpc);
            }
        }
        if set.mode.is_some() && !owner {
            return Err(VfsError::Perm);
        }
        if let Some(uid) = set.uid {
            if uid != a.uid && c.uid != 0 {
                return Err(VfsError::Perm);
            }
        }
        if let Some(gid) = set.gid {
            if gid != a.gid && c.uid != 0 && !(c.uid == a.uid && c.in_group(gid)) {
                return Err(VfsError::Perm);
            }
        }
        for t in [set.atime, set.mtime].into_iter().flatten() {
            match t {
                SetTime::At(_) if !owner => return Err(VfsError::Perm),
                SetTime::Now if !owner && !mode_permits(c, &a, 2) => return Err(VfsError::Access),
                _ => {}
            }
        }
        let now = now_ns();
        let ch = st.bump();
        let mut delta: i64 = 0;
        let n = st.node_mut(ino)?;
        if let Some(size) = set.size {
            if let Data::File(d) = &mut n.data {
                delta = size as i64 - d.len() as i64;
                d.resize(size as usize, 0);
                n.attr.size = size;
                n.attr.used = size;
                n.attr.mtime_ns = now;
            }
        }
        if let Some(mode) = set.mode {
            let mut mode = mode & 0o7777;
            if c.uid != 0 && n.attr.kind != FileType::Dir && !c.in_group(n.attr.gid) {
                mode &= !0o2000;
            }
            n.attr.mode = mode;
        }
        let chown = set.uid.is_some_and(|u| u != n.attr.uid) || set.gid.is_some_and(|g| g != n.attr.gid);
        if let Some(uid) = set.uid {
            n.attr.uid = uid;
        }
        if let Some(gid) = set.gid {
            n.attr.gid = gid;
        }
        if chown && n.attr.kind == FileType::File && set.mode.is_none() {
            n.attr.mode &= !0o4000;
            if n.attr.mode & 0o010 != 0 {
                n.attr.mode &= !0o2000;
            }
        }
        if let Some(t) = set.atime {
            n.attr.atime_ns = set_time(t);
        }
        if let Some(t) = set.mtime {
            n.attr.mtime_ns = set_time(t);
        }
        n.attr.ctime_ns = now;
        n.attr.change = ch;
        let out = n.attr.clone();
        st.used = (st.used as i64 + delta) as u64;
        Ok(out)
    }

    async fn lookup(&self, c: &Caller, dir: Ino, name: &str) -> Result<Attr> {
        let st = self.st();
        st.may_search(c, dir)?;
        let ino = match name {
            "." => dir,
            ".." => st.dir(dir)?.parent,
            _ => {
                if name.len() > NAME_MAX {
                    return Err(VfsError::NameTooLong);
                }
                st.child(dir, name)?
            }
        };
        Ok(st.node(ino)?.attr.clone())
    }

    async fn access(&self, c: &Caller, ino: Ino, mask: u32) -> Result<u32> {
        let st = self.st();
        Ok(access_from_mode(c, &st.node(ino)?.attr, mask))
    }

    async fn read(&self, c: &Caller, ino: Ino, off: u64, len: u32) -> Result<(Vec<u8>, bool)> {
        let st = self.st();
        let n = st.node(ino)?;
        match &n.data {
            Data::File(d) => {
                if c.uid != n.attr.uid && !mode_permits(c, &n.attr, 4) {
                    return Err(VfsError::Access);
                }
                let start = (off as usize).min(d.len());
                let end = start.saturating_add(len as usize).min(d.len());
                Ok((d[start..end].to_vec(), end == d.len()))
            }
            Data::Dir(_) => Err(VfsError::IsDir),
            _ => Err(VfsError::Inval),
        }
    }

    async fn write(&self, c: &Caller, ino: Ino, off: u64, data: &[u8], stable: Stable) -> Result<WriteResult> {
        let mut st = self.st();
        let n = st.node(ino)?;
        match &n.data {
            Data::File(_) => {}
            Data::Dir(_) => return Err(VfsError::IsDir),
            _ => return Err(VfsError::Inval),
        }
        if c.uid != n.attr.uid && !mode_permits(c, &n.attr, 2) {
            return Err(VfsError::Access);
        }
        let end = off.checked_add(data.len() as u64).ok_or(VfsError::FBig)?;
        if end > (1 << 40) {
            return Err(VfsError::FBig);
        }
        let grow = end.saturating_sub(n.attr.size);
        if st.used + grow > st.capacity {
            return Err(VfsError::NoSpc);
        }
        st.used += grow;
        let ch = st.bump();
        let now = now_ns();
        let n = st.node_mut(ino)?;
        if let Data::File(d) = &mut n.data {
            if d.len() < end as usize {
                d.resize(end as usize, 0);
            }
            d[off as usize..end as usize].copy_from_slice(data);
            n.attr.size = d.len() as u64;
            n.attr.used = n.attr.size;
        }
        if c.uid != 0 && n.attr.mode & 0o6000 != 0 {
            n.attr.mode &= !0o4000;
            if n.attr.mode & 0o010 != 0 {
                n.attr.mode &= !0o2000;
            }
        }
        n.attr.mtime_ns = now;
        n.attr.ctime_ns = now;
        n.attr.change = ch;
        // Memory is as durable as it gets: report what was asked for.
        Ok(WriteResult { count: data.len() as u32, committed: stable.max(Stable::FileSync), attr: n.attr.clone() })
    }

    async fn commit(&self, _c: &Caller, ino: Ino) -> Result<Attr> {
        Ok(self.st().node(ino)?.attr.clone())
    }

    async fn create(&self, c: &Caller, dir: Ino, name: &str, mode: u32, exclusive: bool) -> Result<(Attr, bool)> {
        let mut st = self.st();
        check_name(name)?;
        st.may_search(c, dir)?;
        if let Ok(ino) = st.child(dir, name) {
            if exclusive {
                return Err(VfsError::Exist);
            }
            let a = st.node(ino)?.attr.clone();
            return match a.kind {
                FileType::File => Ok((a, false)),
                FileType::Dir => Err(VfsError::IsDir),
                _ => Err(VfsError::Exist),
            };
        }
        st.create_check(c, dir, name)?;
        let a = st.new_node(c, dir, FileType::File, mode, Data::File(Vec::new()))?;
        st.attach(dir, name, a.ino, false)?;
        Ok((a, true))
    }

    async fn mkdir(&self, c: &Caller, dir: Ino, name: &str, mode: u32) -> Result<Attr> {
        let mut st = self.st();
        st.create_check(c, dir, name)?;
        let a = st.new_node(c, dir, FileType::Dir, mode, Data::Dir(Dir::new(dir)))?;
        st.attach(dir, name, a.ino, true)?;
        Ok(a)
    }

    async fn symlink(&self, c: &Caller, dir: Ino, name: &str, target: &str) -> Result<Attr> {
        let mut st = self.st();
        st.create_check(c, dir, name)?;
        if target.is_empty() || target.len() > 4096 {
            return Err(if target.is_empty() { VfsError::NoEnt } else { VfsError::NameTooLong });
        }
        let a = st.new_node(c, dir, FileType::Symlink, 0o777, Data::Symlink(target.to_string()))?;
        st.attach(dir, name, a.ino, false)?;
        Ok(a)
    }

    async fn mknod(&self, c: &Caller, dir: Ino, name: &str, kind: FileType, mode: u32, rdev: (u32, u32)) -> Result<Attr> {
        let mut st = self.st();
        match kind {
            FileType::Fifo | FileType::Socket => {}
            FileType::BlockDev | FileType::CharDev if c.uid == 0 => {}
            FileType::BlockDev | FileType::CharDev => return Err(VfsError::Perm),
            _ => return Err(VfsError::Inval),
        }
        st.create_check(c, dir, name)?;
        let mut a = st.new_node(c, dir, kind, mode, Data::Special)?;
        if matches!(kind, FileType::BlockDev | FileType::CharDev) {
            a.rdev = rdev;
            st.node_mut(a.ino)?.attr.rdev = rdev;
        }
        st.attach(dir, name, a.ino, false)?;
        Ok(a)
    }

    async fn readlink(&self, _c: &Caller, ino: Ino) -> Result<String> {
        match &self.st().node(ino)?.data {
            Data::Symlink(t) => Ok(t.clone()),
            _ => Err(VfsError::Inval),
        }
    }

    async fn link(&self, c: &Caller, ino: Ino, dir: Ino, name: &str) -> Result<Attr> {
        let mut st = self.st();
        let a = st.node(ino)?.attr.clone();
        if a.kind == FileType::Dir {
            return Err(VfsError::Perm);
        }
        if a.nlink == 0 {
            return Err(VfsError::NoEnt);
        }
        if a.nlink >= MAX_LINKS {
            return Err(VfsError::MLink);
        }
        st.create_check(c, dir, name)?;
        st.dir_mut(dir)?.insert(name, ino);
        st.node_mut(ino)?.attr.nlink += 1;
        let now = now_ns();
        st.touch(ino, now);
        st.touch_dir(dir, now);
        Ok(st.node(ino)?.attr.clone())
    }

    async fn unlink(&self, c: &Caller, dir: Ino, name: &str) -> Result<()> {
        let mut st = self.st();
        check_name(name)?;
        st.may_modify(c, dir)?;
        let ino = st.child(dir, name)?;
        if st.node(ino)?.attr.kind == FileType::Dir {
            return Err(VfsError::IsDir);
        }
        st.sticky_ok(c, dir, ino)?;
        st.dir_mut(dir)?.remove(name);
        st.touch_dir(dir, now_ns());
        st.drop_link(ino);
        Ok(())
    }

    async fn rmdir(&self, c: &Caller, dir: Ino, name: &str) -> Result<()> {
        let mut st = self.st();
        if name == "." {
            return Err(VfsError::Inval);
        }
        if name == ".." {
            return Err(VfsError::NotEmpty);
        }
        check_name(name)?;
        st.may_modify(c, dir)?;
        let ino = st.child(dir, name)?;
        if !st.dir(ino).map(|d| d.by_name.is_empty())? {
            return Err(VfsError::NotEmpty);
        }
        st.sticky_ok(c, dir, ino)?;
        st.dir_mut(dir)?.remove(name);
        st.node_mut(dir)?.attr.nlink -= 1;
        st.touch_dir(dir, now_ns());
        st.drop_link(ino);
        Ok(())
    }

    async fn rename(&self, c: &Caller, from_dir: Ino, from: &str, to_dir: Ino, to: &str) -> Result<()> {
        let mut st = self.st();
        check_name(from)?;
        check_name(to)?;
        st.may_modify(c, from_dir)?;
        st.may_modify(c, to_dir)?;
        let ino = st.child(from_dir, from)?;
        st.sticky_ok(c, from_dir, ino)?;
        let src = st.node(ino)?.attr.clone();
        let is_dir = src.kind == FileType::Dir;
        if is_dir && st.is_ancestor(ino, to_dir) {
            return Err(VfsError::Inval);
        }
        let target = st.dir(to_dir)?.by_name.get(to).map(|e| e.0);
        if let Some(t) = target {
            if t == ino {
                return Ok(()); // same file (also hard links to it): nothing to do
            }
            let ta = st.node(t)?.attr.clone();
            match (is_dir, ta.kind == FileType::Dir) {
                (true, false) => return Err(VfsError::NotDir),
                (false, true) => return Err(VfsError::IsDir),
                (true, true) if !st.dir(t)?.by_name.is_empty() => return Err(VfsError::NotEmpty),
                _ => {}
            }
            st.sticky_ok(c, to_dir, t)?;
        }
        if is_dir && from_dir != to_dir && !mode_permits(c, &src, 2) {
            return Err(VfsError::Access); // ".." changes
        }
        let now = now_ns();
        if let Some(t) = target {
            st.dir_mut(to_dir)?.remove(to);
            if st.node(t)?.attr.kind == FileType::Dir {
                st.node_mut(to_dir)?.attr.nlink -= 1;
            }
            st.drop_link(t);
        }
        st.dir_mut(from_dir)?.remove(from);
        st.dir_mut(to_dir)?.insert(to, ino);
        if is_dir && from_dir != to_dir {
            st.dir_mut(ino)?.parent = to_dir;
            st.node_mut(from_dir)?.attr.nlink -= 1;
            st.node_mut(to_dir)?.attr.nlink += 1;
        }
        st.touch_dir(from_dir, now);
        st.touch_dir(to_dir, now);
        st.touch(ino, now);
        Ok(())
    }

    async fn readdir(&self, c: &Caller, dir: Ino, cookie: u64, max: usize, with_attrs: bool) -> Result<ReadDir> {
        let st = self.st();
        let n = st.node(dir)?;
        if n.attr.kind != FileType::Dir {
            return Err(VfsError::NotDir);
        }
        if !mode_permits(c, &n.attr, 4) {
            return Err(VfsError::Access);
        }
        let d = st.dir(dir)?;
        let mut entries = Vec::new();
        let mut iter = d.by_cookie.range((Bound::Excluded(cookie), Bound::Unbounded)).peekable();
        while entries.len() < max {
            let Some((&ck, name)) = iter.next() else { break };
            let ino = d.by_name[name].0;
            let a = &st.node(ino)?.attr;
            entries.push(DirEntry {
                name: name.clone(),
                ino,
                kind: a.kind,
                cookie: ck,
                attr: with_attrs.then(|| a.clone()),
            });
        }
        let eof = iter.peek().is_none();
        Ok(ReadDir { entries, eof })
    }

    async fn statfs(&self, _ino: Ino) -> Result<StatFs> {
        let st = self.st();
        let free = st.capacity - st.used.min(st.capacity);
        let free_files = st.max_files - st.nodes.len() as u64;
        Ok(StatFs {
            total_bytes: st.capacity,
            free_bytes: free,
            avail_bytes: free,
            total_files: st.max_files,
            free_files,
            avail_files: free_files,
            block_size: 4096,
            name_max: NAME_MAX as u32,
        })
    }

    async fn open(&self, c: &Caller, ino: Ino, mask: u32) -> Result<Attr> {
        let mut st = self.st();
        let a = st.node(ino)?.attr.clone();
        let got = access_from_mode(c, &a, mask);
        if got & mask != mask && c.uid != a.uid {
            return Err(VfsError::Access);
        }
        st.node_mut(ino)?.opens += 1;
        Ok(a)
    }

    async fn close(&self, ino: Ino) -> Result<()> {
        let mut st = self.st();
        let free = {
            let n = st.node_mut(ino)?;
            n.opens = n.opens.saturating_sub(1);
            n.opens == 0 && n.attr.nlink == 0
        };
        if free {
            st.free(ino);
        }
        Ok(())
    }

    async fn getxattr(&self, c: &Caller, ino: Ino, name: &str) -> Result<Vec<u8>> {
        let st = self.st();
        st.xattr_access(c, ino, name, false)?;
        st.node(ino)?.xattrs.get(name).cloned().ok_or(VfsError::NoData)
    }

    async fn setxattr(&self, c: &Caller, ino: Ino, name: &str, value: &[u8], flag: XattrFlag) -> Result<()> {
        let mut st = self.st();
        st.xattr_access(c, ino, name, true)?;
        if value.len() > XATTR_MAX {
            return Err(VfsError::TooBig);
        }
        let exists = st.node(ino)?.xattrs.contains_key(name);
        match flag {
            XattrFlag::Create if exists => return Err(VfsError::Exist),
            XattrFlag::Replace if !exists => return Err(VfsError::NoData),
            _ => {}
        }
        st.node_mut(ino)?.xattrs.insert(name.to_string(), value.to_vec());
        st.touch(ino, now_ns());
        Ok(())
    }

    async fn listxattr(&self, c: &Caller, ino: Ino) -> Result<Vec<String>> {
        let st = self.st();
        let n = st.node(ino)?;
        Ok(n.xattrs.keys().filter(|k| c.uid == 0 || !k.starts_with("trusted.")).cloned().collect())
    }

    async fn removexattr(&self, c: &Caller, ino: Ino, name: &str) -> Result<()> {
        let mut st = self.st();
        st.xattr_access(c, ino, name, true)?;
        st.node_mut(ino)?.xattrs.remove(name).ok_or(VfsError::NoData)?;
        st.touch(ino, now_ns());
        Ok(())
    }

    async fn lock(&self, ino: Ino, lock: Lock) -> Result<()> {
        let mut st = self.st();
        st.node(ino)?;
        st.locks.lock(ino, lock).map_err(VfsError::LockConflict)
    }

    async fn test_lock(&self, ino: Ino, lock: Lock) -> Result<Option<Lock>> {
        let st = self.st();
        st.node(ino)?;
        Ok(st.locks.test(ino, &lock))
    }

    async fn unlock(&self, ino: Ino, owner: &LockOwner, start: u64, len: u64) -> Result<()> {
        let mut st = self.st();
        st.locks.unlock(ino, owner, start, len);
        Ok(())
    }

    async fn unlock_client(&self, client: &[u8]) -> Result<()> {
        self.st().locks.unlock_client(client);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(uid: u32) -> Caller {
        Caller::new(uid, uid)
    }

    #[tokio::test]
    async fn create_write_read_rename_unlink() {
        let fs = MemFs::new();
        let r = Caller::root();
        let root = fs.root();
        let d = fs.mkdir(&r, root, "d", 0o755).await.unwrap();
        let (f, created) = fs.create(&r, d.ino, "f", 0o644, true).await.unwrap();
        assert!(created);
        assert_eq!(fs.create(&r, d.ino, "f", 0o644, true).await.unwrap_err(), VfsError::Exist);
        assert!(!fs.create(&r, d.ino, "f", 0o644, false).await.unwrap().1);
        let w = fs.write(&r, f.ino, 10, b"hello", Stable::Unstable).await.unwrap();
        assert_eq!(w.attr.size, 15);
        assert!(w.attr.change > f.change);
        let (data, eof) = fs.read(&r, f.ino, 8, 100).await.unwrap();
        assert_eq!(data, b"\0\0hello");
        assert!(eof);
        fs.rename(&r, d.ino, "f", root, "g").await.unwrap();
        assert_eq!(fs.lookup(&r, root, "g").await.unwrap().ino, f.ino);
        assert_eq!(fs.lookup(&r, d.ino, "f").await.unwrap_err(), VfsError::NoEnt);
        assert_eq!(fs.lookup(&r, d.ino, "..").await.unwrap().ino, root);
        // Directory loops are refused.
        let sub = fs.mkdir(&r, d.ino, "sub", 0o755).await.unwrap();
        assert_eq!(fs.rename(&r, root, "d", sub.ino, "x").await.unwrap_err(), VfsError::Inval);
        assert_eq!(fs.rmdir(&r, root, "d").await.unwrap_err(), VfsError::NotEmpty);
        fs.rmdir(&r, d.ino, "sub").await.unwrap();
        fs.rmdir(&r, root, "d").await.unwrap();
        fs.unlink(&r, root, "g").await.unwrap();
        assert_eq!(fs.inode_count(), 1);
        assert_eq!(fs.getattr(root).await.unwrap().nlink, 2);
    }

    #[tokio::test]
    async fn links_and_open_unlinked() {
        let fs = MemFs::new();
        let r = Caller::root();
        let root = fs.root();
        let (f, _) = fs.create(&r, root, "a", 0o644, true).await.unwrap();
        fs.link(&r, f.ino, root, "b").await.unwrap();
        assert_eq!(fs.getattr(f.ino).await.unwrap().nlink, 2);
        fs.open(&r, f.ino, access::READ).await.unwrap();
        fs.unlink(&r, root, "a").await.unwrap();
        fs.unlink(&r, root, "b").await.unwrap();
        // Still readable while open.
        fs.write(&r, f.ino, 0, b"x", Stable::FileSync).await.unwrap();
        assert_eq!(fs.getattr(f.ino).await.unwrap().nlink, 0);
        fs.close(f.ino).await.unwrap();
        assert_eq!(fs.getattr(f.ino).await.unwrap_err(), VfsError::Stale);
        // Renaming over an existing file frees it.
        let (x, _) = fs.create(&r, root, "x", 0o644, true).await.unwrap();
        let (y, _) = fs.create(&r, root, "y", 0o644, true).await.unwrap();
        fs.rename(&r, root, "x", root, "y").await.unwrap();
        assert_eq!(fs.lookup(&r, root, "y").await.unwrap().ino, x.ino);
        assert_eq!(fs.getattr(y.ino).await.unwrap_err(), VfsError::Stale);
    }

    #[tokio::test]
    async fn permissions() {
        let fs = MemFs::new();
        let r = Caller::root();
        let root = fs.root();
        let (alice, bob) = (user(1000), user(1001));
        assert_eq!(fs.mkdir(&alice, root, "x", 0o755).await.unwrap_err(), VfsError::Access);
        let tmp = fs.mkdir(&r, root, "tmp", 0o777).await.unwrap();
        fs.setattr(&r, tmp.ino, SetAttr { mode: Some(0o1777), ..Default::default() }).await.unwrap();
        let (f, _) = fs.create(&alice, tmp.ino, "a", 0o600, true).await.unwrap();
        assert_eq!(f.uid, 1000);
        assert_eq!(fs.read(&bob, f.ino, 0, 1).await.unwrap_err(), VfsError::Access);
        // Sticky: bob can't remove alice's file.
        assert_eq!(fs.unlink(&bob, tmp.ino, "a").await.unwrap_err(), VfsError::Perm);
        assert_eq!(
            fs.setattr(&bob, f.ino, SetAttr { mode: Some(0o777), ..Default::default() }).await.unwrap_err(),
            VfsError::Perm
        );
        assert_eq!(
            fs.setattr(&alice, f.ino, SetAttr { uid: Some(1001), ..Default::default() }).await.unwrap_err(),
            VfsError::Perm
        );
        // The owner may write a file it made read-only (NFS owner override).
        fs.setattr(&alice, f.ino, SetAttr { mode: Some(0o400), ..Default::default() }).await.unwrap();
        fs.write(&alice, f.ino, 0, b"ok", Stable::Unstable).await.unwrap();
        assert_eq!(fs.access(&bob, f.ino, access::ALL).await.unwrap(), 0);
        assert_eq!(fs.access(&alice, f.ino, access::READ | access::MODIFY).await.unwrap(), access::READ);
        // setgid directories pass their group on.
        let g = fs.mkdir(&r, root, "g", 0o777).await.unwrap();
        fs.setattr(&r, g.ino, SetAttr { gid: Some(50), mode: Some(0o2777), ..Default::default() }).await.unwrap();
        let sub = fs.mkdir(&alice, g.ino, "s", 0o755).await.unwrap();
        assert_eq!((sub.gid, sub.mode & 0o2000), (50, 0o2000));
        // Writes by non-root clear setuid.
        let (s, _) = fs.create(&alice, g.ino, "suid", 0o4755, true).await.unwrap();
        assert_eq!(s.mode & 0o4000, 0o4000);
        let w = fs.write(&alice, s.ino, 0, b"x", Stable::Unstable).await.unwrap();
        assert_eq!(w.attr.mode & 0o4000, 0);
    }

    #[tokio::test]
    async fn readdir_cookies_are_stable() {
        let fs = MemFs::new();
        let r = Caller::root();
        let root = fs.root();
        for i in 0..10 {
            fs.create(&r, root, &format!("f{i}"), 0o644, true).await.unwrap();
        }
        let p1 = fs.readdir(&r, root, 0, 4, false).await.unwrap();
        assert_eq!(p1.entries.len(), 4);
        assert!(!p1.eof);
        // Removing an already-returned entry and adding one doesn't disturb paging.
        fs.unlink(&r, root, &p1.entries[0].name).await.unwrap();
        fs.create(&r, root, "new", 0o644, true).await.unwrap();
        let mut names: Vec<String> = p1.entries.iter().map(|e| e.name.clone()).collect();
        let mut cookie = p1.entries.last().unwrap().cookie;
        loop {
            let p = fs.readdir(&r, root, cookie, 4, true).await.unwrap();
            assert!(p.entries.iter().all(|e| e.attr.is_some()));
            names.extend(p.entries.iter().map(|e| e.name.clone()));
            if p.eof {
                break;
            }
            cookie = p.entries.last().unwrap().cookie;
        }
        assert_eq!(names.len(), 11);
        assert_eq!(names.last().unwrap(), "new");
    }

    #[tokio::test]
    async fn xattrs_symlinks_special() {
        let fs = MemFs::new();
        let r = Caller::root();
        let root = fs.root();
        let (f, _) = fs.create(&r, root, "f", 0o644, true).await.unwrap();
        fs.setxattr(&r, f.ino, "user.s3.etag", b"abc", XattrFlag::Create).await.unwrap();
        assert_eq!(
            fs.setxattr(&r, f.ino, "user.s3.etag", b"x", XattrFlag::Create).await.unwrap_err(),
            VfsError::Exist
        );
        assert_eq!(fs.getxattr(&r, f.ino, "user.s3.etag").await.unwrap(), b"abc");
        assert_eq!(fs.listxattr(&r, f.ino).await.unwrap(), vec!["user.s3.etag"]);
        assert_eq!(fs.getxattr(&user(5), f.ino, "user.nope").await.unwrap_err(), VfsError::NoData);
        assert_eq!(fs.setxattr(&user(5), f.ino, "user.a", b"", XattrFlag::Either).await.unwrap_err(), VfsError::Access);
        assert_eq!(fs.setxattr(&r, f.ino, "bogus", b"", XattrFlag::Either).await.unwrap_err(), VfsError::NotSupp);
        fs.removexattr(&r, f.ino, "user.s3.etag").await.unwrap();
        let l = fs.symlink(&r, root, "l", "f").await.unwrap();
        assert_eq!(l.kind, FileType::Symlink);
        assert_eq!(fs.readlink(&r, l.ino).await.unwrap(), "f");
        let p = fs.mknod(&r, root, "p", FileType::Fifo, 0o600, (0, 0)).await.unwrap();
        assert_eq!(p.kind, FileType::Fifo);
        assert_eq!(fs.mknod(&user(1), root, "d", FileType::CharDev, 0o600, (1, 3)).await.unwrap_err(), VfsError::Access);
        let dev = fs.mknod(&r, root, "d", FileType::CharDev, 0o600, (1, 3)).await.unwrap();
        assert_eq!(dev.rdev, (1, 3));
    }

    #[tokio::test]
    async fn capacity_and_truncate() {
        let fs = MemFs::with_capacity(100);
        let r = Caller::root();
        let (f, _) = fs.create(&r, fs.root(), "f", 0o644, true).await.unwrap();
        fs.write(&r, f.ino, 0, &[1; 60], Stable::Unstable).await.unwrap();
        assert_eq!(fs.write(&r, f.ino, 60, &[1; 60], Stable::Unstable).await.unwrap_err(), VfsError::NoSpc);
        fs.setattr(&r, f.ino, SetAttr { size: Some(10), ..Default::default() }).await.unwrap();
        assert_eq!(fs.statfs(f.ino).await.unwrap().free_bytes, 90);
        let (d, _) = fs.read(&r, f.ino, 0, 100).await.unwrap();
        assert_eq!(d.len(), 10);
    }
}
