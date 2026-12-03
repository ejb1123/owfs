//! NFS version 3 (RFC 1813): every procedure.

use crate::fh::Fh;
use crate::rpc::{Call, Reply};
use crate::xdr::{Reader, Writer, XResult, XdrError};
use crate::{Export, NfsServer};
use owfs_vfs::{access, Attr, Caller, FileType, SetAttr, SetTime, Stable, Vfs, VfsError};

pub const PROGRAM: u32 = 100003;

pub const NFS3_OK: u32 = 0;
pub const ERR_PERM: u32 = 1;
pub const ERR_NOENT: u32 = 2;
pub const ERR_IO: u32 = 5;
pub const ERR_ACCES: u32 = 13;
pub const ERR_EXIST: u32 = 17;
pub const ERR_XDEV: u32 = 18;
pub const ERR_NOTDIR: u32 = 20;
pub const ERR_ISDIR: u32 = 21;
pub const ERR_INVAL: u32 = 22;
pub const ERR_FBIG: u32 = 27;
pub const ERR_NOSPC: u32 = 28;
pub const ERR_ROFS: u32 = 30;
pub const ERR_MLINK: u32 = 31;
pub const ERR_NAMETOOLONG: u32 = 63;
pub const ERR_NOTEMPTY: u32 = 66;
pub const ERR_DQUOT: u32 = 69;
pub const ERR_STALE: u32 = 70;
pub const ERR_BADHANDLE: u32 = 10001;
pub const ERR_NOT_SYNC: u32 = 10002;
pub const ERR_NOTSUPP: u32 = 10004;
pub const ERR_TOOSMALL: u32 = 10005;
pub const ERR_SERVERFAULT: u32 = 10006;
pub const ERR_BADTYPE: u32 = 10007;
pub const ERR_JUKEBOX: u32 = 10008;

/// Largest READ/WRITE we offer.
pub const MAX_IO: u32 = 1 << 20;

pub fn status(e: &VfsError) -> u32 {
    match e {
        VfsError::Perm => ERR_PERM,
        VfsError::NoEnt => ERR_NOENT,
        VfsError::Io(m) => {
            tracing::warn!(error = %m, "I/O error");
            ERR_IO
        }
        VfsError::Access => ERR_ACCES,
        VfsError::Exist => ERR_EXIST,
        VfsError::XDev => ERR_XDEV,
        VfsError::NotDir => ERR_NOTDIR,
        VfsError::IsDir => ERR_ISDIR,
        VfsError::Inval | VfsError::Loop => ERR_INVAL,
        VfsError::FBig => ERR_FBIG,
        VfsError::NoSpc => ERR_NOSPC,
        VfsError::RoFs => ERR_ROFS,
        VfsError::MLink => ERR_MLINK,
        VfsError::NameTooLong => ERR_NAMETOOLONG,
        VfsError::NotEmpty => ERR_NOTEMPTY,
        VfsError::DQuot => ERR_DQUOT,
        VfsError::Stale => ERR_STALE,
        VfsError::NotSupp | VfsError::NoData | VfsError::TooBig => ERR_NOTSUPP,
        VfsError::Busy | VfsError::LockConflict(_) | VfsError::Grace => ERR_JUKEBOX,
    }
}

fn ftype(k: FileType) -> u32 {
    match k {
        FileType::File => 1,
        FileType::Dir => 2,
        FileType::BlockDev => 3,
        FileType::CharDev => 4,
        FileType::Symlink => 5,
        FileType::Socket => 6,
        FileType::Fifo => 7,
    }
}

pub fn time(w: &mut Writer, ns: i64) {
    let ns = ns.max(0);
    w.u32((ns / 1_000_000_000).min(u32::MAX as i64) as u32).u32((ns % 1_000_000_000) as u32);
}

fn read_time(r: &mut Reader) -> XResult<i64> {
    let s = r.u32()? as i64;
    let ns = r.u32()?;
    if ns >= 1_000_000_000 {
        return Err(XdrError);
    }
    Ok(s * 1_000_000_000 + ns as i64)
}

pub fn fattr3(w: &mut Writer, a: &Attr) {
    w.u32(ftype(a.kind)).u32(a.mode).u32(a.nlink).u32(a.uid).u32(a.gid).u64(a.size).u64(a.used);
    w.u32(a.rdev.0).u32(a.rdev.1).u64(a.fsid).u64(a.ino);
    time(w, a.atime_ns);
    time(w, a.mtime_ns);
    time(w, a.ctime_ns);
}

pub fn post_op_attr(w: &mut Writer, a: Option<&Attr>) {
    match a {
        Some(a) => {
            w.bool(true);
            fattr3(w, a);
        }
        None => {
            w.bool(false);
        }
    }
}

fn wcc(w: &mut Writer, pre: Option<&Attr>, post: Option<&Attr>) {
    match pre {
        Some(a) => {
            w.bool(true).u64(a.size);
            time(w, a.mtime_ns);
            time(w, a.ctime_ns);
        }
        None => {
            w.bool(false);
        }
    }
    post_op_attr(w, post);
}

fn post_op_fh(w: &mut Writer, export: u8, a: &Attr) {
    w.bool(true).opaque(&Fh::of(export, a).encode());
}

/// sattr3 → SetAttr.
pub fn sattr3(r: &mut Reader) -> XResult<SetAttr> {
    let mut s = SetAttr::default();
    if r.bool()? {
        s.mode = Some(r.u32()? & 0o7777);
    }
    if r.bool()? {
        s.uid = Some(r.u32()?);
    }
    if r.bool()? {
        s.gid = Some(r.u32()?);
    }
    if r.bool()? {
        s.size = Some(r.u64()?);
    }
    s.atime = match r.u32()? {
        0 => None,
        1 => Some(SetTime::Now),
        2 => Some(SetTime::At(read_time(r)?)),
        _ => return Err(XdrError),
    };
    s.mtime = match r.u32()? {
        0 => None,
        1 => Some(SetTime::Now),
        2 => Some(SetTime::At(read_time(r)?)),
        _ => return Err(XdrError),
    };
    Ok(s)
}

/// A request's target, resolved and authorized.
struct Target {
    export: Export,
    caller: Caller,
    attr: Attr,
}

fn err_body(st: u32, f: impl FnOnce(&mut Writer)) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(st);
    f(&mut w);
    w.into_inner()
}

impl<V: Vfs> NfsServer<V> {
    /// Decode and check a handle: export exists, client may use it,
    /// credential acceptable, inode alive with the same generation.
    async fn target(&self, call: &Call, fh: &[u8]) -> Result<Target, u32> {
        let fh = Fh::decode(fh).ok_or(ERR_BADHANDLE)?;
        let export = self.export(fh.export).ok_or(ERR_STALE)?.clone();
        if !export.allows(call.peer.ip()) {
            return Err(ERR_ACCES);
        }
        let caller = export.caller(&call.cred).ok_or(ERR_PERM)?;
        let attr = self.vfs.getattr(fh.ino).await.map_err(|e| status(&e))?;
        if attr.generation != fh.generation || attr.fsid != fh.fsid {
            return Err(ERR_STALE);
        }
        Ok(Target { export, caller, attr })
    }

    pub(crate) async fn nfs3(&self, call: &Call) -> Reply {
        if matches!(call.cred, crate::rpc::Cred::Other(_)) && call.proc_ != 0 {
            return Reply::AuthError(crate::rpc::auth_stat::TOOWEAK);
        }
        let r = match call.proc_ {
            0 => Ok(Vec::new()),
            1 => self.getattr(call).await,
            2 => self.setattr(call).await,
            3 => self.lookup(call).await,
            4 => self.access(call).await,
            5 => self.readlink(call).await,
            6 => self.read(call).await,
            7 => self.write(call).await,
            8 => self.create(call).await,
            9 => self.mkdir(call).await,
            10 => self.symlink(call).await,
            11 => self.mknod(call).await,
            12 | 13 => self.remove(call, call.proc_ == 13).await,
            14 => self.rename(call).await,
            15 => self.link(call).await,
            16 => self.readdir(call, false).await,
            17 => self.readdir(call, true).await,
            18 => self.fsstat(call).await,
            19 => self.fsinfo(call).await,
            20 => self.pathconf(call).await,
            21 => self.commit(call).await,
            _ => return Reply::ProcUnavail,
        };
        match r {
            Ok(body) => Reply::Success(body),
            Err(XdrError) => Reply::GarbageArgs,
        }
    }

    async fn getattr(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        Ok(match self.target(call, fh).await {
            Ok(t) => {
                let mut w = Writer::new();
                w.u32(NFS3_OK);
                fattr3(&mut w, &t.attr);
                w.into_inner()
            }
            Err(st) => err_body(st, |_| {}),
        })
    }

    async fn setattr(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let set = sattr3(&mut a)?;
        let guard = if a.bool()? { Some(read_time(&mut a)?) } else { None };
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| wcc(w, None, None))),
        };
        let pre = t.attr.clone();
        if t.export.cfg.read_only {
            return Ok(err_body(ERR_ROFS, |w| wcc(w, Some(&pre), Some(&pre))));
        }
        if let Some(g) = guard {
            if g != pre.ctime_ns {
                return Ok(err_body(ERR_NOT_SYNC, |w| wcc(w, Some(&pre), Some(&pre))));
            }
        }
        Ok(match self.vfs.setattr(&t.caller, pre.ino, set).await {
            Ok(post) => err_body(NFS3_OK, |w| wcc(w, Some(&pre), Some(&post))),
            Err(e) => {
                let post = self.vfs.getattr(pre.ino).await.ok();
                err_body(status(&e), |w| wcc(w, Some(&pre), post.as_ref()))
            }
        })
    }

    async fn lookup(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let name = a.string()?;
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| post_op_attr(w, None))),
        };
        // ".." at an export's root stays at the root.
        let name = if name == ".." && t.attr.ino == t.export.root { "." } else { name };
        Ok(match self.vfs.lookup(&t.caller, t.attr.ino, name).await {
            Ok(obj) => {
                let mut w = Writer::new();
                w.u32(NFS3_OK).opaque(&Fh::of(t.export.id, &obj).encode());
                post_op_attr(&mut w, Some(&obj));
                post_op_attr(&mut w, Some(&t.attr));
                w.into_inner()
            }
            Err(e) => err_body(status(&e), |w| post_op_attr(w, Some(&t.attr))),
        })
    }

    async fn access(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let mask = a.u32()?;
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| post_op_attr(w, None))),
        };
        Ok(match self.vfs.access(&t.caller, t.attr.ino, mask).await {
            Ok(mut got) => {
                if t.export.cfg.read_only {
                    got &= !(access::MODIFY | access::EXTEND | access::DELETE);
                }
                let mut w = Writer::new();
                w.u32(NFS3_OK);
                post_op_attr(&mut w, Some(&t.attr));
                w.u32(got);
                w.into_inner()
            }
            Err(e) => err_body(status(&e), |w| post_op_attr(w, Some(&t.attr))),
        })
    }

    async fn readlink(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| post_op_attr(w, None))),
        };
        Ok(match self.vfs.readlink(&t.caller, t.attr.ino).await {
            Ok(target) => {
                let mut w = Writer::new();
                w.u32(NFS3_OK);
                post_op_attr(&mut w, Some(&t.attr));
                w.string(&target);
                w.into_inner()
            }
            Err(e) => err_body(status(&e), |w| post_op_attr(w, Some(&t.attr))),
        })
    }

    async fn read(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let off = a.u64()?;
        let count = a.u32()?.min(MAX_IO);
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| post_op_attr(w, None))),
        };
        Ok(match self.vfs.read(&t.caller, t.attr.ino, off, count).await {
            Ok((data, eof)) => {
                let post = self.vfs.getattr(t.attr.ino).await.ok();
                let mut w = Writer::with_capacity(data.len() + 128);
                w.u32(NFS3_OK);
                post_op_attr(&mut w, post.as_ref());
                w.u32(data.len() as u32).bool(eof).opaque(&data);
                w.into_inner()
            }
            Err(e) => err_body(status(&e), |w| post_op_attr(w, Some(&t.attr))),
        })
    }

    async fn write(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let off = a.u64()?;
        let count = a.u32()?;
        let stable = match a.u32()? {
            0 => Stable::Unstable,
            1 => Stable::DataSync,
            2 => Stable::FileSync,
            _ => return Err(XdrError),
        };
        let data = a.opaque_max(MAX_IO as usize)?;
        if (count as usize) > data.len() {
            return Err(XdrError);
        }
        let data = &data[..count as usize];
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| wcc(w, None, None))),
        };
        let pre = t.attr.clone();
        if t.export.cfg.read_only {
            return Ok(err_body(ERR_ROFS, |w| wcc(w, Some(&pre), Some(&pre))));
        }
        Ok(match self.vfs.write(&t.caller, pre.ino, off, data, stable).await {
            Ok(res) => {
                let mut w = Writer::new();
                w.u32(NFS3_OK);
                wcc(&mut w, Some(&pre), Some(&res.attr));
                let committed = match res.committed {
                    Stable::Unstable => 0,
                    Stable::DataSync => 1,
                    Stable::FileSync => 2,
                };
                w.u32(res.count).u32(committed).fixed(&self.write_verf);
                w.into_inner()
            }
            Err(e) => {
                let post = self.vfs.getattr(pre.ino).await.ok();
                err_body(status(&e), |w| wcc(w, Some(&pre), post.as_ref()))
            }
        })
    }

    /// Shared tail of CREATE/MKDIR/SYMLINK/MKNOD.
    async fn created(&self, t: &Target, r: Result<Attr, VfsError>, extra: Option<SetAttr>) -> Vec<u8> {
        let dir_post = self.vfs.getattr(t.attr.ino).await.ok();
        match r {
            Ok(mut obj) => {
                if let Some(set) = extra.filter(|s| !s.is_empty()) {
                    match self.vfs.setattr(&t.caller, obj.ino, set).await {
                        Ok(a) => obj = a,
                        Err(e) => {
                            return err_body(status(&e), |w| wcc(w, Some(&t.attr), dir_post.as_ref()));
                        }
                    }
                }
                let mut w = Writer::new();
                w.u32(NFS3_OK);
                post_op_fh(&mut w, t.export.id, &obj);
                post_op_attr(&mut w, Some(&obj));
                wcc(&mut w, Some(&t.attr), dir_post.as_ref());
                w.into_inner()
            }
            Err(e) => err_body(status(&e), |w| wcc(w, Some(&t.attr), dir_post.as_ref())),
        }
    }

    async fn dir_target(&self, call: &Call, fh: &[u8], modify: bool) -> Result<Target, Vec<u8>> {
        match self.target(call, fh).await {
            Ok(t) if modify && t.export.cfg.read_only => {
                let a = t.attr.clone();
                Err(err_body(ERR_ROFS, |w| wcc(w, Some(&a), Some(&a))))
            }
            Ok(t) => Ok(t),
            Err(st) => Err(err_body(st, |w| wcc(w, None, None))),
        }
    }

    async fn create(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let name = a.string()?;
        let how = a.u32()?;
        let (set, verf) = match how {
            0 | 1 => (sattr3(&mut a)?, None),
            2 => (SetAttr::default(), Some(a.array::<8>()?)),
            _ => return Err(XdrError),
        };
        let t = match self.dir_target(call, fh, true).await {
            Ok(t) => t,
            Err(b) => return Ok(b),
        };
        let mode = set.mode.unwrap_or(0o644);
        let r = match verf {
            None => {
                let excl = how == 1;
                match self.vfs.create(&t.caller, t.attr.ino, name, mode, excl).await {
                    // UNCHECKED on an existing file: only the size applies (truncate).
                    Ok((attr, false)) => {
                        let s = SetAttr { size: set.size, ..Default::default() };
                        return Ok(self.created(&t, Ok(attr), Some(s)).await);
                    }
                    Ok((attr, true)) => {
                        let rest = SetAttr { mode: None, ..set };
                        return Ok(self.created(&t, Ok(attr), Some(rest)).await);
                    }
                    Err(e) => Err(e),
                }
            }
            Some(v) => {
                // Exclusive: the verifier lives in atime/mtime until the
                // client's follow-up SETATTR, so a retransmission matches.
                let at = u32::from_be_bytes(v[0..4].try_into().unwrap()) as i64 * 1_000_000_000;
                let mt = u32::from_be_bytes(v[4..8].try_into().unwrap()) as i64 * 1_000_000_000;
                match self.vfs.create(&t.caller, t.attr.ino, name, 0o600, true).await {
                    Ok((attr, _)) => {
                        let s = SetAttr { atime: Some(SetTime::At(at)), mtime: Some(SetTime::At(mt)), ..Default::default() };
                        self.vfs.setattr(&t.caller, attr.ino, s).await
                    }
                    Err(VfsError::Exist) => match self.vfs.lookup(&t.caller, t.attr.ino, name).await {
                        Ok(a) if a.kind == FileType::File && a.atime_ns == at && a.mtime_ns == mt => Ok(a),
                        Ok(_) => Err(VfsError::Exist),
                        Err(e) => Err(e),
                    },
                    Err(e) => Err(e),
                }
            }
        };
        Ok(self.created(&t, r, None).await)
    }

    async fn mkdir(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let name = a.string()?;
        let set = sattr3(&mut a)?;
        let t = match self.dir_target(call, fh, true).await {
            Ok(t) => t,
            Err(b) => return Ok(b),
        };
        let r = self.vfs.mkdir(&t.caller, t.attr.ino, name, set.mode.unwrap_or(0o755)).await;
        Ok(self.created(&t, r, Some(SetAttr { mode: None, size: None, ..set })).await)
    }

    async fn symlink(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let name = a.string()?;
        let set = sattr3(&mut a)?;
        let target = a.string()?;
        let t = match self.dir_target(call, fh, true).await {
            Ok(t) => t,
            Err(b) => return Ok(b),
        };
        let r = self.vfs.symlink(&t.caller, t.attr.ino, name, target).await;
        let extra = SetAttr { uid: set.uid, gid: set.gid, ..Default::default() };
        Ok(self.created(&t, r, Some(extra)).await)
    }

    async fn mknod(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let name = a.string()?;
        let ty = a.u32()?;
        let (kind, set, rdev) = match ty {
            3 | 4 => {
                let s = sattr3(&mut a)?;
                let rdev = (a.u32()?, a.u32()?);
                (if ty == 3 { FileType::BlockDev } else { FileType::CharDev }, s, rdev)
            }
            6 | 7 => (if ty == 6 { FileType::Socket } else { FileType::Fifo }, sattr3(&mut a)?, (0, 0)),
            _ => {
                let t = match self.dir_target(call, fh, false).await {
                    Ok(t) => t,
                    Err(b) => return Ok(b),
                };
                return Ok(err_body(ERR_BADTYPE, |w| wcc(w, Some(&t.attr), Some(&t.attr))));
            }
        };
        let t = match self.dir_target(call, fh, true).await {
            Ok(t) => t,
            Err(b) => return Ok(b),
        };
        let r = self.vfs.mknod(&t.caller, t.attr.ino, name, kind, set.mode.unwrap_or(0o644), rdev).await;
        Ok(self.created(&t, r, Some(SetAttr { mode: None, size: None, ..set })).await)
    }

    async fn remove(&self, call: &Call, dir: bool) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let name = a.string()?;
        let t = match self.dir_target(call, fh, true).await {
            Ok(t) => t,
            Err(b) => return Ok(b),
        };
        let r = if dir {
            self.vfs.rmdir(&t.caller, t.attr.ino, name).await
        } else {
            self.vfs.unlink(&t.caller, t.attr.ino, name).await
        };
        let post = self.vfs.getattr(t.attr.ino).await.ok();
        let st = match r {
            Ok(()) => NFS3_OK,
            Err(e) => status(&e),
        };
        Ok(err_body(st, |w| wcc(w, Some(&t.attr), post.as_ref())))
    }

    async fn rename(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let ffh = a.opaque_max(64)?;
        let from = a.string()?;
        let tfh = a.opaque_max(64)?;
        let to = a.string()?;
        let both_none = |st| {
            err_body(st, |w| {
                wcc(w, None, None);
                wcc(w, None, None);
            })
        };
        let f = match self.target(call, ffh).await {
            Ok(t) => t,
            Err(st) => return Ok(both_none(st)),
        };
        let t = match self.target(call, tfh).await {
            Ok(t) => t,
            Err(st) => return Ok(both_none(st)),
        };
        let st = if f.export.cfg.read_only || t.export.cfg.read_only {
            ERR_ROFS
        } else if f.export.id != t.export.id {
            ERR_XDEV
        } else {
            match self.vfs.rename(&f.caller, f.attr.ino, from, t.attr.ino, to).await {
                Ok(()) => NFS3_OK,
                Err(e) => status(&e),
            }
        };
        let fpost = self.vfs.getattr(f.attr.ino).await.ok();
        let tpost = self.vfs.getattr(t.attr.ino).await.ok();
        Ok(err_body(st, |w| {
            wcc(w, Some(&f.attr), fpost.as_ref());
            wcc(w, Some(&t.attr), tpost.as_ref());
        }))
    }

    async fn link(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let dfh = a.opaque_max(64)?;
        let name = a.string()?;
        let fail = |st, fa: Option<&Attr>| {
            err_body(st, |w| {
                post_op_attr(w, fa);
                wcc(w, None, None);
            })
        };
        let f = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(fail(st, None)),
        };
        let d = match self.target(call, dfh).await {
            Ok(t) => t,
            Err(st) => return Ok(fail(st, Some(&f.attr))),
        };
        let st = if d.export.cfg.read_only {
            ERR_ROFS
        } else if d.export.id != f.export.id {
            ERR_XDEV
        } else {
            match self.vfs.link(&d.caller, f.attr.ino, d.attr.ino, name).await {
                Ok(_) => NFS3_OK,
                Err(e) => status(&e),
            }
        };
        let fpost = self.vfs.getattr(f.attr.ino).await.ok();
        let dpost = self.vfs.getattr(d.attr.ino).await.ok();
        Ok(err_body(st, |w| {
            post_op_attr(w, fpost.as_ref());
            wcc(w, Some(&d.attr), dpost.as_ref());
        }))
    }

    async fn readdir(&self, call: &Call, plus: bool) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let cookie = a.u64()?;
        let _verf = a.array::<8>()?;
        let (dircount, maxcount) = if plus {
            let d = a.u32()?;
            (d, a.u32()?)
        } else {
            let c = a.u32()?;
            (c, c)
        };
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| post_op_attr(w, None))),
        };
        if t.attr.kind != FileType::Dir {
            return Ok(err_body(ERR_NOTDIR, |w| post_op_attr(w, Some(&t.attr))));
        }
        let maxcount = (maxcount as usize).clamp(512, MAX_IO as usize);
        let dircount = (dircount as usize).max(512);
        let dir = t.attr.ino;

        // "." and ".." first (cookies 1 and 2), then the directory's own.
        struct Ent {
            name: String,
            ino: u64,
            cookie: u64,
            attr: Option<Attr>,
        }
        let mut ents: Vec<Ent> = Vec::new();
        if cookie == 0 {
            ents.push(Ent { name: ".".into(), ino: dir, cookie: 1, attr: Some(t.attr.clone()) });
        }
        if cookie <= 1 {
            let up = if dir == t.export.root { "." } else { ".." };
            match self.vfs.lookup(&t.caller, dir, up).await {
                Ok(p) => ents.push(Ent { name: "..".into(), ino: p.ino, cookie: 2, attr: Some(p) }),
                Err(e) => return Ok(err_body(status(&e), |w| post_op_attr(w, Some(&t.attr)))),
            }
        }
        let from = if cookie <= 2 { 0 } else { cookie };
        // Rough upper bound of entries that can fit; trimmed below.
        let per = if plus { 160 } else { 32 };
        let want = (maxcount / per).clamp(4, 4096);
        let page = match self.vfs.readdir(&t.caller, dir, from, want, plus).await {
            Ok(p) => p,
            Err(e) => return Ok(err_body(status(&e), |w| post_op_attr(w, Some(&t.attr)))),
        };
        let mut eof = page.eof;
        ents.extend(page.entries.into_iter().map(|e| Ent { name: e.name, ino: e.ino, cookie: e.cookie, attr: e.attr }));

        let mut w = Writer::with_capacity(maxcount.min(64 * 1024));
        w.u32(NFS3_OK);
        post_op_attr(&mut w, Some(&t.attr));
        w.fixed(&[0u8; 8]); // cookie verifier: cookies stay valid, so none needed
        let mut used_dir = 0usize;
        let mut n = 0usize;
        let total = ents.len();
        for e in &ents {
            let name_len = (e.name.len() + 3) & !3;
            let dir_part = 4 + 8 + 4 + name_len + 8;
            let full = dir_part + if plus { 4 + 84 + 4 + 4 + 28 } else { 0 };
            if w.len() + full + 8 > maxcount || used_dir + dir_part > dircount {
                break;
            }
            used_dir += dir_part;
            w.bool(true).u64(e.ino).string(&e.name).u64(e.cookie);
            if plus {
                post_op_attr(&mut w, e.attr.as_ref());
                match &e.attr {
                    Some(a) => post_op_fh(&mut w, t.export.id, a),
                    None => {
                        w.bool(false);
                    }
                }
            }
            n += 1;
        }
        if n == 0 && total > 0 {
            return Ok(err_body(ERR_TOOSMALL, |w| post_op_attr(w, Some(&t.attr))));
        }
        if n < total {
            eof = false;
        }
        w.bool(false).bool(eof);
        Ok(w.into_inner())
    }

    async fn fsstat(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| post_op_attr(w, None))),
        };
        Ok(match self.vfs.statfs(t.attr.ino).await {
            Ok(s) => {
                let mut w = Writer::new();
                w.u32(NFS3_OK);
                post_op_attr(&mut w, Some(&t.attr));
                w.u64(s.total_bytes).u64(s.free_bytes).u64(s.avail_bytes);
                w.u64(s.total_files).u64(s.free_files).u64(s.avail_files).u32(0);
                w.into_inner()
            }
            Err(e) => err_body(status(&e), |w| post_op_attr(w, Some(&t.attr))),
        })
    }

    async fn fsinfo(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| post_op_attr(w, None))),
        };
        let mut w = Writer::new();
        w.u32(NFS3_OK);
        post_op_attr(&mut w, Some(&t.attr));
        w.u32(MAX_IO).u32(MAX_IO).u32(4096); // rtmax, rtpref, rtmult
        w.u32(MAX_IO).u32(MAX_IO).u32(4096); // wtmax, wtpref, wtmult
        w.u32(64 * 1024); // dtpref
        w.u64(1 << 50); // maxfilesize
        w.u32(0).u32(1); // time_delta: 1 ns
        w.u32(0x1 | 0x2 | 0x8 | 0x10); // LINK | SYMLINK | HOMOGENEOUS | CANSETTIME
        Ok(w.into_inner())
    }

    async fn pathconf(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| post_op_attr(w, None))),
        };
        let mut w = Writer::new();
        w.u32(NFS3_OK);
        post_op_attr(&mut w, Some(&t.attr));
        w.u32(65000).u32(owfs_vfs::NAME_MAX as u32);
        w.bool(true).bool(true).bool(false).bool(true); // no_trunc, chown_restricted, case_insensitive, case_preserving
        Ok(w.into_inner())
    }

    async fn commit(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let fh = a.opaque_max(64)?;
        let _off = a.u64()?;
        let _count = a.u32()?;
        let t = match self.target(call, fh).await {
            Ok(t) => t,
            Err(st) => return Ok(err_body(st, |w| wcc(w, None, None))),
        };
        Ok(match self.vfs.commit(&t.caller, t.attr.ino).await {
            Ok(post) => {
                let mut w = Writer::new();
                w.u32(NFS3_OK);
                wcc(&mut w, Some(&t.attr), Some(&post));
                w.fixed(&self.write_verf);
                w.into_inner()
            }
            Err(e) => err_body(status(&e), |w| wcc(w, Some(&t.attr), None)),
        })
    }
}
