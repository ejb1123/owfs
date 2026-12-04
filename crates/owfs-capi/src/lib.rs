//! `libowfs_gw`: a C ABI over [`owfs_vfs::Vfs`] (see include/owfs_gw.h).
//! Each handle owns a small tokio runtime; calls block the calling thread,
//! which is what Samba's VFS expects (async I/O runs on its thread pool).

#![allow(clippy::missing_safety_doc)]

use owfs_vfs::{Attr, Caller, FileType, Lock, LockKind, LockOwner, MemFs, SetAttr, SetTime, Stable, Vfs, VfsError, XattrFlag};
use std::ffi::{c_char, c_int, c_void, CStr};
use std::sync::Arc;

enum Backend {
    Mem(Arc<MemFs>),
    Owfs(Arc<owfs_posixvfs::PosixVfs>),
}

/// Run `$body` with `$fs` bound to the backend's Vfs.
macro_rules! with_fs {
    ($gw:expr, $fs:ident => $body:expr) => {
        match &$gw.backend {
            Backend::Mem(m) => {
                let $fs = &**m;
                $gw.rt.block_on(async { $body })
            }
            Backend::Owfs(p) => {
                let $fs = &**p;
                $gw.rt.block_on(async { $body })
            }
        }
    };
}

pub struct OwfsGw {
    rt: tokio::runtime::Runtime,
    backend: Backend,
}

#[repr(C)]
pub struct CCaller {
    pub uid: u32,
    pub gid: u32,
    pub ngroups: u32,
    pub groups: *const u32,
}

#[repr(C)]
#[derive(Default)]
pub struct CAttr {
    pub ino: u64,
    pub generation: u64,
    pub size: u64,
    pub used: u64,
    pub change: u64,
    pub fsid: u64,
    pub mode: u32,
    pub nlink: u32,
    pub uid: u32,
    pub gid: u32,
    pub rdev_major: u32,
    pub rdev_minor: u32,
    pub atime_ns: i64,
    pub mtime_ns: i64,
    pub ctime_ns: i64,
    pub btime_ns: i64,
}

#[repr(C)]
pub struct CSetAttr {
    pub mask: u32,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime_ns: i64,
    pub mtime_ns: i64,
}

#[repr(C)]
pub struct CDirent {
    pub ino: u64,
    pub cookie: u64,
    pub typ: u32,
    pub name: [c_char; 256],
}

#[repr(C)]
pub struct CStatFs {
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub avail_bytes: u64,
    pub total_files: u64,
    pub free_files: u64,
    pub avail_files: u64,
    pub block_size: u32,
    pub name_max: u32,
}

#[repr(C)]
pub struct CLock {
    pub typ: u32,
    pub start: u64,
    pub len: u64,
    pub owner_len: u32,
    pub owner: [u8; 64],
}

fn neg(e: VfsError) -> i32 {
    -e.errno()
}

unsafe fn caller(c: *const CCaller) -> Caller {
    if c.is_null() {
        return Caller::new(65534, 65534);
    }
    let c = &*c;
    let groups = if c.groups.is_null() || c.ngroups == 0 {
        Vec::new()
    } else {
        std::slice::from_raw_parts(c.groups, c.ngroups as usize).to_vec()
    };
    Caller { uid: c.uid, gid: c.gid, groups }
}

unsafe fn cstr<'a>(p: *const c_char) -> Result<&'a str, i32> {
    if p.is_null() {
        return Err(-libc::EFAULT);
    }
    CStr::from_ptr(p).to_str().map_err(|_| -libc::EINVAL)
}

fn fill(out: *mut CAttr, a: &Attr) {
    if out.is_null() {
        return;
    }
    let ty = a.kind.mode_bits();
    // SAFETY: caller passes a valid pointer or NULL (checked).
    unsafe {
        *out = CAttr {
            ino: a.ino,
            generation: a.generation,
            size: a.size,
            used: a.used,
            change: a.change,
            fsid: a.fsid,
            mode: ty | (a.mode & 0o7777),
            nlink: a.nlink,
            uid: a.uid,
            gid: a.gid,
            rdev_major: a.rdev.0,
            rdev_minor: a.rdev.1,
            atime_ns: a.atime_ns,
            mtime_ns: a.mtime_ns,
            ctime_ns: a.ctime_ns,
            btime_ns: a.btime_ns,
        };
    }
}

fn attr_ret(r: Result<Attr, VfsError>, out: *mut CAttr) -> c_int {
    match r {
        Ok(a) => {
            fill(out, &a);
            0
        }
        Err(e) => neg(e),
    }
}

fn dtype(k: FileType) -> u32 {
    (match k {
        FileType::File => libc::DT_REG,
        FileType::Dir => libc::DT_DIR,
        FileType::Symlink => libc::DT_LNK,
        FileType::BlockDev => libc::DT_BLK,
        FileType::CharDev => libc::DT_CHR,
        FileType::Fifo => libc::DT_FIFO,
        FileType::Socket => libc::DT_SOCK,
    }) as u32
}

fn owner_of(client: *const c_void, clen: usize, owner: *const c_void, olen: usize) -> LockOwner {
    let b = |p: *const c_void, n: usize| {
        if p.is_null() || n == 0 {
            Vec::new()
        } else {
            // SAFETY: caller guarantees p points to n bytes.
            unsafe { std::slice::from_raw_parts(p as *const u8, n).to_vec() }
        }
    };
    LockOwner { client: b(client, clen), owner: b(owner, olen) }
}

fn fill_lock(out: *mut CLock, l: &Lock) {
    if out.is_null() {
        return;
    }
    let mut owner = [0u8; 64];
    let n = l.owner.owner.len().min(64);
    owner[..n].copy_from_slice(&l.owner.owner[..n]);
    // SAFETY: checked non-null; caller passes a valid pointer.
    unsafe {
        *out = CLock {
            typ: if l.kind == LockKind::Write { 1 } else { 0 },
            start: l.start,
            len: l.len,
            owner_len: n as u32,
            owner,
        };
    }
}

/// Follow a path from `start` (absolute paths from the root), following
/// symlinks in the middle but not at the end.
async fn walk<V: Vfs>(fs: &V, c: &Caller, start: u64, path: &str) -> Result<Attr, VfsError> {
    let mut cur = if path.starts_with('/') { fs.root() } else { start };
    let mut comps: Vec<String> = path.split('/').filter(|s| !s.is_empty() && *s != ".").map(String::from).collect();
    comps.reverse();
    let mut hops = 0;
    let mut attr = fs.getattr(cur).await?;
    while let Some(name) = comps.pop() {
        let next = fs.lookup(c, cur, &name).await?;
        if next.kind == FileType::Symlink && !comps.is_empty() {
            hops += 1;
            if hops > 40 {
                return Err(VfsError::Loop);
            }
            let target = fs.readlink(c, next.ino).await?;
            if target.starts_with('/') {
                cur = fs.root();
            }
            comps.extend(target.split('/').filter(|s| !s.is_empty() && *s != ".").map(String::from).rev());
            attr = fs.getattr(cur).await?;
            continue;
        }
        if !comps.is_empty() && next.kind != FileType::Dir {
            return Err(VfsError::NotDir);
        }
        cur = next.ino;
        attr = next;
    }
    Ok(attr)
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_mount(spec: *const c_char, err: *mut c_char, errlen: usize) -> *mut OwfsGw {
    let report = |m: &str| {
        if !err.is_null() && errlen > 0 {
            let n = m.len().min(errlen - 1);
            std::ptr::copy_nonoverlapping(m.as_ptr(), err as *mut u8, n);
            *err.add(n) = 0;
        }
    };
    let spec = match cstr(spec) {
        Ok(s) => s,
        Err(_) => {
            report("bad spec");
            return std::ptr::null_mut();
        }
    };
    let rt = match tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            report(&format!("runtime: {e}"));
            return std::ptr::null_mut();
        }
    };
    let backend = match spec {
        "mem" => {
            // Test backend: a world-writable sticky root, like /tmp, so
            // unprivileged SMB users can work in it.
            let m = Arc::new(MemFs::with_capacity(4 << 30));
            let set = owfs_vfs::SetAttr { mode: Some(0o1777), ..Default::default() };
            if let Err(e) = rt.block_on(m.setattr(&Caller::root(), m.root(), set)) {
                report(&format!("mem backend: {e}"));
                return std::ptr::null_mut();
            }
            Backend::Mem(m)
        }
        s if s.starts_with("owfs:") => match rt.block_on(owfs_posixvfs::connect(s)) {
            Ok(v) => Backend::Owfs(v),
            Err(e) => {
                report(&e);
                return std::ptr::null_mut();
            }
        },
        other => {
            report(&format!("unknown backend {other:?}"));
            return std::ptr::null_mut();
        }
    };
    Box::into_raw(Box::new(OwfsGw { rt, backend }))
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_unmount(gw: *mut OwfsGw) {
    if !gw.is_null() {
        let gw = Box::from_raw(gw);
        gw.rt.shutdown_background();
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_root(gw: *mut OwfsGw) -> u64 {
    match &(*gw).backend {
        Backend::Mem(m) => m.root(),
        Backend::Owfs(p) => p.root(),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_getattr(gw: *mut OwfsGw, ino: u64, out: *mut CAttr) -> c_int {
    let gw = &*gw;
    attr_ret(with_fs!(gw, fs => fs.getattr(ino).await), out)
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_lookup(gw: *mut OwfsGw, c: *const CCaller, dir: u64, name: *const c_char, out: *mut CAttr) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    attr_ret(with_fs!(gw, fs => fs.lookup(&c, dir, name).await), out)
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_walk(gw: *mut OwfsGw, c: *const CCaller, start: u64, path: *const c_char, out: *mut CAttr) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let path = match cstr(path) {
        Ok(n) => n,
        Err(e) => return e,
    };
    attr_ret(with_fs!(gw, fs => walk(fs, &c, start, path).await), out)
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_setattr(gw: *mut OwfsGw, c: *const CCaller, ino: u64, set: *const CSetAttr, out: *mut CAttr) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let s = &*set;
    let m = s.mask;
    let sa = SetAttr {
        mode: (m & 1 != 0).then_some(s.mode & 0o7777),
        uid: (m & 2 != 0).then_some(s.uid),
        gid: (m & 4 != 0).then_some(s.gid),
        size: (m & 8 != 0).then_some(s.size),
        atime: if m & 64 != 0 {
            Some(SetTime::Now)
        } else {
            (m & 16 != 0).then_some(SetTime::At(s.atime_ns))
        },
        mtime: if m & 128 != 0 {
            Some(SetTime::Now)
        } else {
            (m & 32 != 0).then_some(SetTime::At(s.mtime_ns))
        },
    };
    attr_ret(with_fs!(gw, fs => fs.setattr(&c, ino, sa).await), out)
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_access(gw: *mut OwfsGw, c: *const CCaller, ino: u64, mask: u32) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    match with_fs!(gw, fs => fs.access(&c, ino, mask).await) {
        Ok(g) => g as c_int,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_read(gw: *mut OwfsGw, c: *const CCaller, ino: u64, off: u64, buf: *mut c_void, len: usize) -> i64 {
    let gw = &*gw;
    let c = caller(c);
    let mut done = 0usize;
    // The Vfs reads at most u32::MAX at a time.
    while done < len {
        let n = (len - done).min(1 << 30) as u32;
        match with_fs!(gw, fs => fs.read(&c, ino, off + done as u64, n).await) {
            Ok((d, eof)) => {
                std::ptr::copy_nonoverlapping(d.as_ptr(), (buf as *mut u8).add(done), d.len());
                done += d.len();
                if eof || d.is_empty() {
                    break;
                }
            }
            Err(e) => return neg(e) as i64,
        }
    }
    done as i64
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_write(gw: *mut OwfsGw, c: *const CCaller, ino: u64, off: u64, buf: *const c_void, len: usize, stable: c_int) -> i64 {
    let gw = &*gw;
    let c = caller(c);
    let data = std::slice::from_raw_parts(buf as *const u8, len);
    let st = if stable >= 2 { Stable::FileSync } else { Stable::Unstable };
    match with_fs!(gw, fs => fs.write(&c, ino, off, data, st).await) {
        Ok(r) => r.count as i64,
        Err(e) => neg(e) as i64,
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_commit(gw: *mut OwfsGw, c: *const CCaller, ino: u64) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    match with_fs!(gw, fs => fs.commit(&c, ino).await) {
        Ok(_) => 0,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_create(gw: *mut OwfsGw, c: *const CCaller, dir: u64, name: *const c_char, mode: u32, excl: c_int, out: *mut CAttr) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    match with_fs!(gw, fs => fs.create(&c, dir, name, mode & 0o7777, excl != 0).await) {
        Ok((a, created)) => {
            fill(out, &a);
            created as c_int
        }
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_mkdir(gw: *mut OwfsGw, c: *const CCaller, dir: u64, name: *const c_char, mode: u32, out: *mut CAttr) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    attr_ret(with_fs!(gw, fs => fs.mkdir(&c, dir, name, mode & 0o7777).await), out)
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_symlink(gw: *mut OwfsGw, c: *const CCaller, dir: u64, name: *const c_char, target: *const c_char, out: *mut CAttr) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let (name, target) = match (cstr(name), cstr(target)) {
        (Ok(a), Ok(b)) => (a, b),
        (Err(e), _) | (_, Err(e)) => return e,
    };
    attr_ret(with_fs!(gw, fs => fs.symlink(&c, dir, name, target).await), out)
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_mknod(
    gw: *mut OwfsGw,
    c: *const CCaller,
    dir: u64,
    name: *const c_char,
    typ: u32,
    mode: u32,
    major: u32,
    minor: u32,
    out: *mut CAttr,
) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    let kind = match typ & libc::S_IFMT as u32 {
        x if x == libc::S_IFIFO as u32 => FileType::Fifo,
        x if x == libc::S_IFSOCK as u32 => FileType::Socket,
        x if x == libc::S_IFCHR as u32 => FileType::CharDev,
        x if x == libc::S_IFBLK as u32 => FileType::BlockDev,
        _ => return -libc::EINVAL,
    };
    attr_ret(with_fs!(gw, fs => fs.mknod(&c, dir, name, kind, mode & 0o7777, (major, minor)).await), out)
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_readlink(gw: *mut OwfsGw, c: *const CCaller, ino: u64, buf: *mut c_char, len: usize) -> i64 {
    let gw = &*gw;
    let c = caller(c);
    match with_fs!(gw, fs => fs.readlink(&c, ino).await) {
        Ok(t) => {
            let n = t.len().min(len);
            std::ptr::copy_nonoverlapping(t.as_ptr(), buf as *mut u8, n);
            t.len() as i64
        }
        Err(e) => neg(e) as i64,
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_link(gw: *mut OwfsGw, c: *const CCaller, ino: u64, dir: u64, name: *const c_char) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    match with_fs!(gw, fs => fs.link(&c, ino, dir, name).await) {
        Ok(_) => 0,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_unlink(gw: *mut OwfsGw, c: *const CCaller, dir: u64, name: *const c_char) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    match with_fs!(gw, fs => fs.unlink(&c, dir, name).await) {
        Ok(()) => 0,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_rmdir(gw: *mut OwfsGw, c: *const CCaller, dir: u64, name: *const c_char) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    match with_fs!(gw, fs => fs.rmdir(&c, dir, name).await) {
        Ok(()) => 0,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_rename(gw: *mut OwfsGw, c: *const CCaller, fdir: u64, from: *const c_char, tdir: u64, to: *const c_char) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let (from, to) = match (cstr(from), cstr(to)) {
        (Ok(a), Ok(b)) => (a, b),
        (Err(e), _) | (_, Err(e)) => return e,
    };
    match with_fs!(gw, fs => fs.rename(&c, fdir, from, tdir, to).await) {
        Ok(()) => 0,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_readdir(
    gw: *mut OwfsGw,
    c: *const CCaller,
    dir: u64,
    cookie: u64,
    ents: *mut CDirent,
    max: u32,
    eof: *mut c_int,
) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    match with_fs!(gw, fs => fs.readdir(&c, dir, cookie, max as usize, false).await) {
        Ok(p) => {
            for (i, e) in p.entries.iter().enumerate() {
                let d = &mut *ents.add(i);
                d.ino = e.ino;
                d.cookie = e.cookie;
                d.typ = dtype(e.kind);
                let n = e.name.len().min(255);
                std::ptr::copy_nonoverlapping(e.name.as_ptr(), d.name.as_mut_ptr() as *mut u8, n);
                d.name[n] = 0;
            }
            if !eof.is_null() {
                *eof = p.eof as c_int;
            }
            p.entries.len() as c_int
        }
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_statfs(gw: *mut OwfsGw, ino: u64, out: *mut CStatFs) -> c_int {
    let gw = &*gw;
    match with_fs!(gw, fs => fs.statfs(ino).await) {
        Ok(s) => {
            *out = CStatFs {
                total_bytes: s.total_bytes,
                free_bytes: s.free_bytes,
                avail_bytes: s.avail_bytes,
                total_files: s.total_files,
                free_files: s.free_files,
                avail_files: s.avail_files,
                block_size: s.block_size,
                name_max: s.name_max,
            };
            0
        }
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_open(gw: *mut OwfsGw, c: *const CCaller, ino: u64, mask: u32) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    match with_fs!(gw, fs => fs.open(&c, ino, mask).await) {
        Ok(_) => 0,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_release(gw: *mut OwfsGw, ino: u64) -> c_int {
    let gw = &*gw;
    match with_fs!(gw, fs => fs.close(ino).await) {
        Ok(_) => 0,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_getxattr(gw: *mut OwfsGw, c: *const CCaller, ino: u64, name: *const c_char, buf: *mut c_void, len: usize) -> i64 {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e as i64,
    };
    match with_fs!(gw, fs => fs.getxattr(&c, ino, name).await) {
        Ok(v) => {
            if len == 0 {
                return v.len() as i64;
            }
            if v.len() > len {
                return -libc::ERANGE as i64;
            }
            std::ptr::copy_nonoverlapping(v.as_ptr(), buf as *mut u8, v.len());
            v.len() as i64
        }
        Err(e) => neg(e) as i64,
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_setxattr(gw: *mut OwfsGw, c: *const CCaller, ino: u64, name: *const c_char, value: *const c_void, len: usize, flag: c_int) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    let v = if len == 0 { &[][..] } else { std::slice::from_raw_parts(value as *const u8, len) };
    let f = match flag {
        1 => XattrFlag::Create,
        2 => XattrFlag::Replace,
        _ => XattrFlag::Either,
    };
    match with_fs!(gw, fs => fs.setxattr(&c, ino, name, v, f).await) {
        Ok(()) => 0,
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_listxattr(gw: *mut OwfsGw, c: *const CCaller, ino: u64, buf: *mut c_char, len: usize) -> i64 {
    let gw = &*gw;
    let c = caller(c);
    match with_fs!(gw, fs => fs.listxattr(&c, ino).await) {
        Ok(names) => {
            let mut all = Vec::new();
            for n in names {
                all.extend_from_slice(n.as_bytes());
                all.push(0);
            }
            if len == 0 {
                return all.len() as i64;
            }
            if all.len() > len {
                return -libc::ERANGE as i64;
            }
            std::ptr::copy_nonoverlapping(all.as_ptr(), buf as *mut u8, all.len());
            all.len() as i64
        }
        Err(e) => neg(e) as i64,
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_removexattr(gw: *mut OwfsGw, c: *const CCaller, ino: u64, name: *const c_char) -> c_int {
    let gw = &*gw;
    let c = caller(c);
    let name = match cstr(name) {
        Ok(n) => n,
        Err(e) => return e,
    };
    match with_fs!(gw, fs => fs.removexattr(&c, ino, name).await) {
        Ok(()) => 0,
        Err(e) => neg(e),
    }
}

fn mk_lock(owner: LockOwner, typ: u32, start: u64, len: u64) -> Lock {
    Lock { owner, kind: if typ == 1 { LockKind::Write } else { LockKind::Read }, start, len }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_lock(
    gw: *mut OwfsGw,
    ino: u64,
    client: *const c_void,
    clen: usize,
    owner: *const c_void,
    olen: usize,
    typ: u32,
    start: u64,
    len: u64,
    conflict: *mut CLock,
) -> c_int {
    let gw = &*gw;
    let l = mk_lock(owner_of(client, clen, owner, olen), typ, start, len);
    match with_fs!(gw, fs => fs.lock(ino, l).await) {
        Ok(()) => 0,
        Err(VfsError::LockConflict(h)) => {
            fill_lock(conflict, &h);
            -libc::EAGAIN
        }
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_testlock(
    gw: *mut OwfsGw,
    ino: u64,
    client: *const c_void,
    clen: usize,
    owner: *const c_void,
    olen: usize,
    typ: u32,
    start: u64,
    len: u64,
    conflict: *mut CLock,
) -> c_int {
    let gw = &*gw;
    let l = mk_lock(owner_of(client, clen, owner, olen), typ, start, len);
    match with_fs!(gw, fs => fs.test_lock(ino, l).await) {
        Ok(None) => 0,
        Ok(Some(h)) => {
            fill_lock(conflict, &h);
            1
        }
        Err(e) => neg(e),
    }
}

#[no_mangle]
pub unsafe extern "C" fn owfs_gw_unlock(
    gw: *mut OwfsGw,
    ino: u64,
    client: *const c_void,
    clen: usize,
    owner: *const c_void,
    olen: usize,
    start: u64,
    len: u64,
) -> c_int {
    let gw = &*gw;
    let o = owner_of(client, clen, owner, olen);
    match with_fs!(gw, fs => fs.unlock(ino, &o, start, len).await) {
        Ok(()) => 0,
        Err(e) => neg(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;

    #[test]
    fn c_api_round_trip() {
        unsafe {
            let spec = CString::new("mem").unwrap();
            let mut err = [0 as c_char; 128];
            let gw = owfs_gw_mount(spec.as_ptr(), err.as_mut_ptr(), err.len());
            assert!(!gw.is_null());
            let root = owfs_gw_root(gw);
            let c = CCaller { uid: 0, gid: 0, ngroups: 0, groups: std::ptr::null() };
            let mut a = CAttr::default();
            let d = CString::new("d").unwrap();
            assert_eq!(owfs_gw_mkdir(gw, &c, root, d.as_ptr(), 0o755, &mut a), 0);
            assert_eq!(a.mode & libc::S_IFMT as u32, libc::S_IFDIR as u32);
            let dir = a.ino;
            let f = CString::new("f").unwrap();
            assert_eq!(owfs_gw_create(gw, &c, dir, f.as_ptr(), 0o644, 1, &mut a), 1);
            let ino = a.ino;
            assert_eq!(owfs_gw_write(gw, &c, ino, 0, b"abc".as_ptr() as _, 3, 0), 3);
            let mut buf = [0u8; 8];
            assert_eq!(owfs_gw_read(gw, &c, ino, 1, buf.as_mut_ptr() as _, 8), 2);
            assert_eq!(&buf[..2], b"bc");
            let p = CString::new("/d/f").unwrap();
            assert_eq!(owfs_gw_walk(gw, &c, root, p.as_ptr(), &mut a), 0);
            assert_eq!(a.ino, ino);
            let l = CString::new("l").unwrap();
            let t = CString::new("d").unwrap();
            assert_eq!(owfs_gw_symlink(gw, &c, root, l.as_ptr(), t.as_ptr(), &mut a), 0);
            let p = CString::new("l/f").unwrap();
            assert_eq!(owfs_gw_walk(gw, &c, root, p.as_ptr(), &mut a), 0);
            assert_eq!(a.ino, ino);
            let mut ents: Vec<CDirent> = (0..4).map(|_| CDirent { ino: 0, cookie: 0, typ: 0, name: [0; 256] }).collect();
            let mut eof = 0;
            assert_eq!(owfs_gw_readdir(gw, &c, root, 0, ents.as_mut_ptr(), 4, &mut eof), 2);
            assert_eq!(eof, 1);
            let xn = CString::new("user.DOSATTRIB").unwrap();
            assert_eq!(owfs_gw_setxattr(gw, &c, ino, xn.as_ptr(), b"x".as_ptr() as _, 1, 0), 0);
            assert_eq!(owfs_gw_getxattr(gw, &c, ino, xn.as_ptr(), std::ptr::null_mut(), 0), 1);
            // Locks: two owners conflict.
            let mut cl = CLock { typ: 0, start: 0, len: 0, owner_len: 0, owner: [0; 64] };
            assert_eq!(owfs_gw_lock(gw, ino, b"c".as_ptr() as _, 1, b"o1".as_ptr() as _, 2, 1, 0, 10, &mut cl), 0);
            assert_eq!(owfs_gw_lock(gw, ino, b"c".as_ptr() as _, 1, b"o2".as_ptr() as _, 2, 1, 5, 1, &mut cl), -libc::EAGAIN);
            assert_eq!(&cl.owner[..cl.owner_len as usize], b"o1");
            assert_eq!(owfs_gw_unlock(gw, ino, b"c".as_ptr() as _, 1, b"o1".as_ptr() as _, 2, 0, 0), 0);
            assert_eq!(owfs_gw_testlock(gw, ino, b"c".as_ptr() as _, 1, b"o2".as_ptr() as _, 2, 1, 0, 0, &mut cl), 0);
            assert_eq!(owfs_gw_unlink(gw, &c, dir, f.as_ptr()), 0);
            assert_eq!(owfs_gw_getattr(gw, ino, &mut a), -116);
            owfs_gw_unmount(gw);
        }
    }
}
