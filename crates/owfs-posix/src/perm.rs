//! Permission checks: mode bits, POSIX ACLs, sticky directories, and the
//! rules for chmod/chown/utimes/xattrs. The same rules as Linux's VFS, so
//! FUSE (where the kernel checks too) and the gateways (where only we do)
//! agree.

use crate::{Caller, Errno};
use owfs_meta::acl::{Acl, ACL_ACCESS, ACL_DEFAULT};
use owfs_meta::fs::{Inode, Kind, S_ISGID};

pub const R: u32 = 4;
pub const W: u32 = 2;
pub const X: u32 = 1;

impl Caller {
    pub fn is_root(&self) -> bool {
        self.uid == 0
    }

    pub fn in_group(&self, gid: u32) -> bool {
        self.gid == gid || self.groups.contains(&gid)
    }

    fn all_groups(&self) -> Vec<u32> {
        let mut g = vec![self.gid];
        g.extend(self.groups.iter().copied().filter(|&x| x != self.gid));
        g
    }

    pub fn owns(&self, i: &Inode) -> bool {
        self.is_root() || self.uid == i.posix.uid
    }
}

/// May `c` access `i` for `want` (R|W|X bits)?
pub fn may(c: &Caller, i: &Inode, want: u32) -> bool {
    let acl = i.posix.xattrs.get(ACL_ACCESS).and_then(|v| Acl::parse(&v.0));
    if c.is_root() {
        // Root may do anything, except execute a file nobody may execute.
        if want & X != 0 && i.kind != Kind::Dir {
            let any_x = match &acl {
                Some(a) => a.entries.iter().any(|e| e.perm & 1 != 0),
                None => i.mode & 0o111 != 0,
            };
            return any_x;
        }
        return true;
    }
    if let Some(a) = acl {
        return a.permits(i.posix.uid, i.posix.gid, c.uid, &c.all_groups(), want as u16);
    }
    let bits = if c.uid == i.posix.uid {
        i.mode >> 6
    } else if c.in_group(i.posix.gid) {
        i.mode >> 3
    } else {
        i.mode
    };
    bits & want == want
}

pub fn check(c: &Caller, i: &Inode, want: u32) -> Result<(), Errno> {
    if may(c, i, want) {
        Ok(())
    } else {
        Err(Errno::EACCES)
    }
}

/// May `c` remove or rename `victim` out of directory `dir` (needs w+x on
/// the directory, and the sticky-bit rule)?
pub fn check_remove(c: &Caller, dir: &Inode, victim: &Inode) -> Result<(), Errno> {
    check(c, dir, W | X)?;
    if dir.mode & 0o1000 != 0 && !c.is_root() && c.uid != dir.posix.uid && c.uid != victim.posix.uid {
        return Err(Errno::EPERM);
    }
    Ok(())
}

/// What a setattr may change, after the chmod/chown rules (may clear
/// S_ISGID from a requested mode).
pub fn check_setattr(c: &Caller, i: &Inode, s: &mut crate::SetAttr, via_handle: bool) -> Result<(), Errno> {
    if let Some(uid) = s.uid {
        if !c.is_root() && (uid != i.posix.uid || c.uid != i.posix.uid) {
            return Err(Errno::EPERM);
        }
    }
    if let Some(gid) = s.gid {
        if !c.is_root() && (c.uid != i.posix.uid || !c.in_group(gid)) && gid != i.posix.gid {
            return Err(Errno::EPERM);
        }
        if !c.is_root() && c.uid != i.posix.uid {
            return Err(Errno::EPERM);
        }
    }
    if let Some(mode) = s.mode.as_mut() {
        if !c.owns(i) {
            return Err(Errno::EPERM);
        }
        let gid = s.gid.unwrap_or(i.posix.gid);
        if !c.is_root() && !c.in_group(gid) {
            *mode &= !S_ISGID;
        }
    }
    if s.size.is_some() {
        if i.kind == Kind::Dir {
            return Err(Errno::EISDIR);
        }
        if !via_handle {
            check(c, i, W)?;
        }
    }
    let explicit = |t: &Option<crate::SetTime>| matches!(t, Some(crate::SetTime::At(_)));
    if explicit(&s.atime) || explicit(&s.mtime) {
        if !c.owns(i) {
            return Err(Errno::EPERM);
        }
    } else if (s.atime.is_some() || s.mtime.is_some()) && !c.owns(i) && !may(c, i, W) {
        return Err(Errno::EACCES);
    }
    Ok(())
}

/// Reading xattr `name`.
pub fn check_getxattr(c: &Caller, i: &Inode, name: &str) -> Result<(), Errno> {
    if name.starts_with("trusted.") && !c.is_root() {
        return Err(Errno::ENODATA); // invisible, as on Linux
    }
    if name.starts_with("user.") {
        check(c, i, R)?;
    }
    Ok(())
}

/// Setting or removing xattr `name`.
pub fn check_setxattr(c: &Caller, i: &Inode, name: &str) -> Result<(), Errno> {
    if name.starts_with("trusted.") || name.starts_with("security.") {
        if !c.is_root() {
            return Err(Errno::EPERM);
        }
    } else if name == ACL_ACCESS || name == ACL_DEFAULT {
        if !c.owns(i) {
            return Err(Errno::EPERM);
        }
    } else if name.starts_with("user.") {
        if !matches!(i.kind, Kind::File | Kind::Dir) {
            return Err(Errno::EPERM);
        }
        // Sticky directories: only the owner may set user xattrs.
        if i.kind == Kind::Dir && i.mode & 0o1000 != 0 && !c.owns(i) {
            return Err(Errno::EPERM);
        }
        check(c, i, W)?;
    }
    Ok(())
}

/// Should `c` see xattr `name` in listxattr?
pub fn lists_xattr(c: &Caller, name: &str) -> bool {
    !name.starts_with("trusted.") || c.is_root()
}
