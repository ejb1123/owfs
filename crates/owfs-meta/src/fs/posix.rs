//! POSIX metadata (cluster level `LEVEL_POSIX`, docs/design-posixfs.md):
//! owners, atime, change counter, generation, symlinks and special files,
//! hard links, extended attributes, POSIX ACLs, rename flags, stable
//! readdir cookies.
//!
//! Kept apart from `fs.rs` so the core state machine stays readable; the
//! ops are variants of `Op` and dispatched from `Fs::check`/`Fs::apply`.

use super::*;
use crate::acl::{Acl, ACL_ACCESS, ACL_DEFAULT};

/// Cluster level of the POSIX metadata ops (placeholder: the main session
/// assigns the real number at merge, see LEVELS.md).
pub const LEVEL_POSIX: u32 = 6;

/// Longest symlink target.
pub const MAX_TARGET: usize = 4095;
pub const MAX_XATTR_NAME: usize = 255;
pub const MAX_XATTR_VALUE: usize = 64 * 1024;
/// All xattrs of one inode together (names + values): they live in Raft state.
pub const MAX_XATTR_TOTAL: usize = 256 * 1024;

pub const S_ISUID: u32 = 0o4000;
pub const S_ISGID: u32 = 0o2000;

/// `Rename2` flags (Linux values).
pub const RENAME_NOREPLACE: u32 = 1;
pub const RENAME_EXCHANGE: u32 = 2;
/// Internal (never from clients): a replaced file still open somewhere
/// becomes an orphan instead of being freed.
pub const RENAME_ORPHAN: u32 = 1 << 30;

/// POSIX attributes of an inode. Absent in inodes from before
/// `LEVEL_POSIX` (all defaults: root-owned, no xattrs).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Posix {
    pub uid: u32,
    pub gid: u32,
    pub atime_ns: i64,
    /// Bumped by every op that changes the inode (NFS change attribute,
    /// client cache validation). Counted from `LEVEL_POSIX` on.
    pub change: u64,
    /// Generation: (ino, gen) names one incarnation of an inode number
    /// (NFS file handles). The creating op's timestamp.
    pub gen: u64,
    pub rdev: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub xattrs: BTreeMap<String, Xattr>,
}

impl Posix {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    fn xattr_bytes(&self) -> usize {
        self.xattrs.iter().map(|(n, v)| n.len() + v.0.len()).sum()
    }
}

/// An xattr value; base64 in JSON (journal entries, routes).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Xattr(pub Vec<u8>);

impl Serialize for Xattr {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&b64::encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Xattr {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        b64::decode(&s).map(Xattr).ok_or_else(|| serde::de::Error::custom("bad base64"))
    }
}

/// How `SetXattr` treats an existing attribute (XATTR_CREATE / XATTR_REPLACE).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum XattrMode {
    #[default]
    Any,
    Create,
    Replace,
}

/// Directory entry with its readdir cookie and the entry's attributes
/// (readdirplus).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirEntryPlus {
    pub cookie: u64,
    pub name: String,
    pub inode: Inode,
}

/// Readdir cookie of a name: 63-bit FNV-1a, never 0..=2 (start, ".", "..").
/// Computed, never stored: it's stable for as long as the name exists,
/// whatever else changes in the directory.
pub fn cookie(name: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in name.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h >> 1).max(3)
}

fn check_xattr_name(name: &str) -> FsResult<()> {
    if name.is_empty() || name.len() > MAX_XATTR_NAME {
        return Err(FsError::Range);
    }
    let ok = ["user.", "trusted.", "security."].iter().any(|p| name.len() > p.len() && name.starts_with(p))
        || name == ACL_ACCESS
        || name == ACL_DEFAULT;
    if ok {
        Ok(())
    } else {
        Err(FsError::NotSupported)
    }
}

impl Kind {
    pub fn is_dir(self) -> bool {
        self == Kind::Dir
    }
    /// Kinds that only exist from `LEVEL_POSIX` on.
    pub fn is_posix_only(self) -> bool {
        !matches!(self, Kind::File | Kind::Dir)
    }
    /// The S_IFMT bits.
    pub fn ifmt(self) -> u32 {
        match self {
            Kind::File => 0o100000,
            Kind::Dir => 0o040000,
            Kind::Symlink => 0o120000,
            Kind::Fifo => 0o010000,
            Kind::Socket => 0o140000,
            Kind::CharDev => 0o020000,
            Kind::BlockDev => 0o060000,
        }
    }
}

impl Fs {
    /// Directory entries after readdir cookie `after` (0 = from the start),
    /// in cookie order, at most `limit`, each with its inode.
    pub fn readdir_plus(&self, ino: u64, after: u64, limit: usize) -> FsResult<Vec<DirEntryPlus>> {
        let dir = self.dir(ino)?;
        let mut all: Vec<(u64, &String, u64)> = dir.iter().map(|(n, &i)| (cookie(n), n, i)).filter(|e| e.0 > after).collect();
        all.sort();
        // Never split a group of names sharing a cookie across pages.
        let mut end = all.len().min(limit.max(1));
        while end < all.len() && end > 0 && all[end].0 == all[end - 1].0 {
            end += 1;
        }
        all.truncate(end);
        Ok(all.into_iter().map(|(c, n, i)| DirEntryPlus { cookie: c, name: n.clone(), inode: self.inodes[&i].clone() }).collect())
    }

    /// Inodes whose `change` an op bumps (looked up before it applies).
    pub(super) fn touched(&self, op: &Op) -> Vec<u64> {
        let entry = |p: u64, n: &str| self.dirs.get(&p).and_then(|d| d.get(n)).copied();
        let mut v = match op {
            Op::Mkdir { parent, ino, .. } | Op::Create { parent, ino, .. } | Op::MkNode { parent, ino, .. } => vec![*parent, *ino],
            Op::Clone { parent, ino, .. } => vec![*parent, *ino],
            Op::Link { ino, parent, .. } => vec![*ino, *parent],
            Op::Unlink { parent, name, .. } | Op::Rmdir { parent, name, .. } | Op::Orphan { parent, name, .. } => {
                let mut v = vec![*parent];
                v.extend(entry(*parent, name));
                v
            }
            Op::Rename { parent, name, new_parent, new_name, .. } | Op::Rename2 { parent, name, new_parent, new_name, .. } => {
                let mut v = vec![*parent, *new_parent];
                v.extend(entry(*parent, name));
                v.extend(entry(*new_parent, new_name));
                v
            }
            Op::SetAttr { ino, .. }
            | Op::SetAttrs { ino, .. }
            | Op::SetXattr { ino, .. }
            | Op::RemoveXattr { ino, .. }
            | Op::CommitStripes { ino, .. }
            | Op::FileWrite { ino, .. }
            | Op::FilePunch { ino, .. }
            | Op::Rollback { ino, .. } => vec![*ino],
            _ => vec![],
        };
        v.sort();
        v.dedup();
        v
    }

    /// Bump `change` of the inodes an op touched (from `LEVEL_POSIX` on, so
    /// every replica, whatever binary replayed older entries, agrees).
    pub(super) fn bump_change(&mut self, inos: &[u64]) {
        if self.level < LEVEL_POSIX {
            return;
        }
        for ino in inos {
            if let Some(i) = self.inodes.get_mut(ino) {
                i.posix.change += 1;
            }
        }
    }

    /// Remove one link to a non-directory. The inode (and its data) goes
    /// with its last link.
    pub(super) fn drop_link(&mut self, ino: u64, now: i64) -> Vec<FreedStripe> {
        let i = self.inodes.get_mut(&ino).unwrap();
        if i.nlink > 1 {
            i.nlink -= 1;
            i.ctime_ns = now;
            return vec![];
        }
        let freed = self.free_all(ino);
        self.inodes.remove(&ino);
        freed
    }

    /// Drop one link, keeping the inode (and its data) even at nlink 0.
    fn orphan_link(&mut self, ino: u64, now: i64) {
        let i = self.inodes.get_mut(&ino).unwrap();
        i.nlink = i.nlink.saturating_sub(1);
        i.ctime_ns = now;
    }

    /// Inodes without a name that are kept because they're open.
    pub fn orphans(&self) -> Vec<u64> {
        let mut v: Vec<u64> =
            self.inodes.values().filter(|i| i.nlink == 0 && i.kind != Kind::Dir && !self.is_flog(i.ino)).map(|i| i.ino).collect();
        v.sort();
        v
    }

    pub(super) fn check_posix(&self, op: &Op) -> FsResult<()> {
        match op {
            Op::MkNode { parent, name, kind, target, layout, crypt, .. } => {
                check_name(name)?;
                if self.dir(*parent)?.contains_key(name) {
                    return Err(FsError::Exists);
                }
                match kind {
                    Kind::Symlink => match target {
                        Some(t) if !t.is_empty() && t.len() <= MAX_TARGET && !t.contains('\0') => {}
                        Some(t) if t.len() > MAX_TARGET => return Err(FsError::NameTooLong),
                        _ => return Err(FsError::Invalid),
                    },
                    _ if target.is_some() => return Err(FsError::Invalid),
                    Kind::File if layout.is_none() => return Err(FsError::Invalid),
                    _ => {}
                }
                // Encryption of new regular files (`LEVEL_FILE_CRYPT`): in a
                // filesystem that encrypts new files, every regular file is
                // created with its key, so nothing reaches disk in plaintext.
                match crypt {
                    Some(_) if self.level < LEVEL_FILE_CRYPT => return Err(FsError::NotSupported),
                    Some(c) if *kind != Kind::File || !c.valid() => return Err(FsError::Invalid),
                    None if *kind == Kind::File && self.level >= LEVEL_FILE_CRYPT && self.fs_encrypts_new(fs_of(*parent)) => {
                        return Err(FsError::Invalid)
                    }
                    _ => {}
                }
            }
            Op::Link { ino, parent, name, .. } => {
                check_name(name)?;
                let i = self.get(*ino)?;
                if i.kind == Kind::Dir {
                    return Err(FsError::Perm);
                }
                if i.nlink == 0 {
                    return Err(FsError::NotFound);
                }
                if i.nlink >= u32::MAX - 1 {
                    return Err(FsError::TooManyLinks);
                }
                if self.dir(*parent)?.contains_key(name) {
                    return Err(FsError::Exists);
                }
            }
            Op::SetAttrs { ino, size, .. } => {
                let i = self.get(*ino)?;
                if size.is_some() {
                    match i.kind {
                        Kind::File => {}
                        Kind::Dir => return Err(FsError::IsDir),
                        _ => return Err(FsError::Invalid),
                    }
                    if i.seg.is_some() && size.is_some_and(|s| s < i.size) {
                        return Err(FsError::NotSupported);
                    }
                }
            }
            Op::SetXattr { ino, name, value, mode, .. } => {
                check_xattr_name(name)?;
                let i = self.get(*ino)?;
                if value.0.len() > MAX_XATTR_VALUE {
                    return Err(FsError::NoSpace);
                }
                let exists = i.posix.xattrs.contains_key(name);
                match mode {
                    XattrMode::Create if exists => return Err(FsError::Exists),
                    XattrMode::Replace if !exists => return Err(FsError::NoData),
                    _ => {}
                }
                if name == ACL_ACCESS || name == ACL_DEFAULT {
                    Acl::parse(&value.0).ok_or(FsError::Invalid)?;
                    if name == ACL_DEFAULT && i.kind != Kind::Dir {
                        return Err(FsError::Access);
                    }
                }
                if name.starts_with("user.") && !matches!(i.kind, Kind::File | Kind::Dir) {
                    return Err(FsError::Perm);
                }
                let old = i.posix.xattrs.get(name).map_or(0, |v| name.len() + v.0.len());
                if i.posix.xattr_bytes() - old + name.len() + value.0.len() > MAX_XATTR_TOTAL {
                    return Err(FsError::NoSpace);
                }
            }
            Op::RemoveXattr { ino, name, .. } => {
                check_xattr_name(name)?;
                if !self.get(*ino)?.posix.xattrs.contains_key(name) {
                    return Err(FsError::NoData);
                }
            }
            Op::Orphan { parent, name, now } => {
                self.check(&Op::Unlink { parent: *parent, name: name.clone(), now: *now })?;
            }
            Op::Reap { ino } => {
                let i = self.get(*ino)?;
                if i.nlink != 0 || i.kind == Kind::Dir {
                    return Err(FsError::Busy);
                }
            }
            Op::Rename2 { parent, name, new_parent, new_name, flags, now } => {
                let flags = &(flags & !RENAME_ORPHAN);
                if flags & !(RENAME_NOREPLACE | RENAME_EXCHANGE) != 0 || *flags == RENAME_NOREPLACE | RENAME_EXCHANGE {
                    return Err(FsError::Invalid);
                }
                if flags & RENAME_EXCHANGE != 0 {
                    check_name(new_name)?;
                    let a = self.lookup(*parent, name)?;
                    let b = self.lookup(*new_parent, new_name)?;
                    if a.ino == b.ino {
                        return Ok(());
                    }
                    if (a.kind == Kind::Dir && self.is_within(*new_parent, a.ino)?) || (b.kind == Kind::Dir && self.is_within(*parent, b.ino)?) {
                        return Err(FsError::Invalid);
                    }
                    return Ok(());
                }
                if flags & RENAME_NOREPLACE != 0 && self.dir(*new_parent)?.contains_key(new_name) {
                    // Renaming a name onto itself is still a no-op success.
                    if !(parent == new_parent && name == new_name) {
                        return Err(FsError::Exists);
                    }
                }
                self.check(&Op::Rename { parent: *parent, name: name.clone(), new_parent: *new_parent, new_name: new_name.clone(), now: *now })?;
            }
            _ => unreachable!("not a POSIX op"),
        }
        Ok(())
    }

    pub(super) fn apply_posix(&mut self, op: &Op) -> Vec<FreedStripe> {
        let mut freed = Vec::new();
        match op.clone() {
            Op::MkNode { parent, name, ino, kind, mode, umask, uid, gid, rdev, target, now, layout, crypt } => {
                let p = &self.inodes[&parent];
                let mut mode = mode & 0o7777;
                let mut gid = gid;
                let mut xattrs = BTreeMap::new();
                // setgid directories hand their group (and, to
                // subdirectories, the setgid bit) down.
                if p.mode & S_ISGID != 0 {
                    gid = p.posix.gid;
                    if kind == Kind::Dir {
                        mode |= S_ISGID;
                    }
                }
                match p.posix.xattrs.get(ACL_DEFAULT).and_then(|v| Acl::parse(&v.0)) {
                    Some(def) if kind != Kind::Symlink => {
                        let (access, bits) = def.inherit(mode);
                        mode = (mode & !0o777) | bits;
                        if !access.is_minimal() {
                            xattrs.insert(ACL_ACCESS.to_string(), Xattr(access.encode()));
                        }
                        if kind == Kind::Dir {
                            xattrs.insert(ACL_DEFAULT.to_string(), Xattr(def.encode()));
                        }
                    }
                    _ => mode &= !(umask & 0o777),
                }
                if kind == Kind::Symlink {
                    mode = 0o777;
                }
                let size = target.as_ref().map_or(0, |t| t.len() as u64);
                self.inodes.insert(
                    ino,
                    Inode {
                        ino,
                        kind,
                        mode,
                        size,
                        mtime_ns: now,
                        ctime_ns: now,
                        nlink: if kind == Kind::Dir { 2 } else { 1 },
                        parent: if kind == Kind::Dir { parent } else { 0 },
                        layout: if kind == Kind::File { layout } else { None },
                        origin: None,
                        wal: None,
                        seg: None,
                        posix: Posix { uid, gid, atime_ns: now, change: 0, gen: now as u64, rdev, target, xattrs },
                        lease_gen: 0,
                        lease_holder: String::new(),
                        crypt,
                        tier: None,
                    },
                );
                if kind == Kind::Dir {
                    self.dirs.insert(ino, BTreeMap::new());
                    self.inodes.get_mut(&parent).unwrap().nlink += 1;
                }
                self.link(parent, name, ino, now);
                self.note_ino(ino); // per-filesystem counter (tenancy)
            }
            Op::Link { ino, parent, name, now } => {
                self.link(parent, name, ino, now);
                let i = self.inodes.get_mut(&ino).unwrap();
                i.nlink += 1;
                i.ctime_ns = now;
            }
            Op::SetAttrs { ino, mode, uid, gid, size, atime_ns, mtime_ns, now } => {
                if let Some(s) = size {
                    freed.extend(self.free_beyond(ino, s));
                }
                let i = self.inodes.get_mut(&ino).unwrap();
                if let Some(s) = size {
                    i.size = s;
                    i.mtime_ns = now;
                }
                if let Some(u) = uid {
                    i.posix.uid = u;
                }
                if let Some(g) = gid {
                    i.posix.gid = g;
                }
                match mode {
                    Some(m) => i.mode = m & 0o7777,
                    // chown of a non-directory drops setuid, and setgid
                    // when it means "setgid" (group-executable), as Linux.
                    None if (uid.is_some() || gid.is_some()) && i.kind != Kind::Dir => {
                        i.mode &= !S_ISUID;
                        if i.mode & 0o010 != 0 {
                            i.mode &= !S_ISGID;
                        }
                    }
                    None => {}
                }
                if let Some(t) = atime_ns {
                    i.posix.atime_ns = t;
                }
                if let Some(t) = mtime_ns {
                    i.mtime_ns = t;
                }
                if mode.is_some() {
                    // The access ACL's mask follows chmod.
                    let m = i.mode;
                    if let Some(mut acl) = i.posix.xattrs.get(ACL_ACCESS).and_then(|v| Acl::parse(&v.0)) {
                        acl.chmod(m);
                        i.posix.xattrs.insert(ACL_ACCESS.into(), Xattr(acl.encode()));
                    }
                }
                i.ctime_ns = now;
            }
            Op::SetXattr { ino, name, value, now, .. } => {
                let i = self.inodes.get_mut(&ino).unwrap();
                if name == ACL_ACCESS {
                    // The mode follows the ACL; an ACL the mode says
                    // everything about isn't stored.
                    let acl = Acl::parse(&value.0).unwrap();
                    i.mode = (i.mode & !0o777) | acl.mode_bits();
                    if acl.is_minimal() {
                        i.posix.xattrs.remove(&name);
                    } else {
                        i.posix.xattrs.insert(name, Xattr(acl.encode()));
                    }
                } else if name == ACL_DEFAULT {
                    // Stored canonical (sorted, ids normalized), as Linux returns it.
                    i.posix.xattrs.insert(name, Xattr(Acl::parse(&value.0).unwrap().encode()));
                } else {
                    i.posix.xattrs.insert(name, value);
                }
                i.ctime_ns = now;
            }
            Op::RemoveXattr { ino, name, now } => {
                let i = self.inodes.get_mut(&ino).unwrap();
                i.posix.xattrs.remove(&name);
                i.ctime_ns = now;
            }
            Op::Rename2 { parent, name, new_parent, new_name, flags, now } if flags & RENAME_EXCHANGE != 0 => {
                let a = self.dirs[&parent][&name];
                let b = self.dirs[&new_parent][&new_name];
                if a == b {
                    return freed;
                }
                self.dirs.get_mut(&parent).unwrap().insert(name, b);
                self.dirs.get_mut(&new_parent).unwrap().insert(new_name, a);
                for (ino, dir, other) in [(a, new_parent, parent), (b, parent, new_parent)] {
                    let i = self.inodes.get_mut(&ino).unwrap();
                    i.ctime_ns = now;
                    if i.kind == Kind::Dir && dir != other {
                        i.parent = dir;
                        self.inodes.get_mut(&dir).unwrap().nlink += 1;
                        self.inodes.get_mut(&other).unwrap().nlink -= 1;
                    }
                }
                for p in [parent, new_parent] {
                    let p = self.inodes.get_mut(&p).unwrap();
                    p.mtime_ns = now;
                    p.ctime_ns = now;
                }
            }
            Op::Rename2 { parent, name, new_parent, new_name, flags, now } => {
                if flags & RENAME_ORPHAN != 0 {
                    let src = self.dirs[&parent][&name];
                    if let Some(&dst) = self.dirs[&new_parent].get(&new_name) {
                        if dst != src && self.inodes[&dst].kind != Kind::Dir {
                            // Take the replaced name away first, keeping
                            // its inode; the rename then has no target.
                            self.unlink_entry(new_parent, &new_name, now);
                            self.orphan_link(dst, now);
                        }
                    }
                }
                freed = self.apply_inner(&Op::Rename { parent, name, new_parent, new_name, now });
            }
            Op::Orphan { parent, name, now } => {
                let ino = self.unlink_entry(parent, &name, now);
                self.orphan_link(ino, now);
            }
            Op::Reap { ino } => {
                freed = self.free_all(ino);
                self.inodes.remove(&ino);
            }
            _ => unreachable!("not a POSIX op"),
        }
        freed
    }
}

/// Minimal base64 (RFC 4648, padded) for xattr values in JSON.
pub mod b64 {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    pub fn encode(b: &[u8]) -> String {
        let mut s = String::with_capacity(b.len().div_ceil(3) * 4);
        for c in b.chunks(3) {
            let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
            for i in 0..4 {
                if i <= c.len() {
                    s.push(A[(n >> (18 - 6 * i) & 63) as usize] as char);
                } else {
                    s.push('=');
                }
            }
        }
        s
    }

    pub fn decode(s: &str) -> Option<Vec<u8>> {
        let s = s.as_bytes();
        if s.len() % 4 != 0 {
            return None;
        }
        let val = |c: u8| A.iter().position(|&a| a == c).map(|p| p as u32);
        let mut out = Vec::with_capacity(s.len() / 4 * 3);
        for (q, c) in s.chunks(4).enumerate() {
            let last = q == s.len() / 4 - 1;
            let pad = c.iter().rev().take_while(|&&x| x == b'=').count();
            if pad > 2 || (pad > 0 && !last) {
                return None;
            }
            let mut n = 0u32;
            for &x in &c[..4 - pad] {
                n = n << 6 | val(x)?;
            }
            n <<= 6 * pad as u32;
            let bytes = [(n >> 16) as u8, (n >> 8) as u8, n as u8];
            out.extend_from_slice(&bytes[..3 - pad]);
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acl::{GROUP, GROUP_OBJ, MASK, OTHER, USER, USER_OBJ};

    const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };

    fn new_fs() -> Fs {
        let mut fs = Fs::new();
        run(&mut fs, Op::SetLevel { level: LEVEL_POSIX }).unwrap();
        fs
    }
    fn run(fs: &mut Fs, op: Op) -> FsResult<Vec<FreedStripe>> {
        let op = fs.resolve_ids(op);
        fs.check(&op)?;
        Ok(fs.apply(&op))
    }
    fn mk(fs: &mut Fs, parent: u64, name: &str, kind: Kind, mode: u32) -> FsResult<u64> {
        let ino = fs.next_ino();
        let target = (kind == Kind::Symlink).then(|| "somewhere".to_string());
        let layout = (kind == Kind::File).then_some(L);
        run(fs, Op::MkNode { parent, name: name.into(), ino, kind, mode, umask: 0o022, uid: 1000, gid: 100, rdev: 0, target, now: 10, layout, crypt: None })?;
        Ok(ino)
    }
    fn acl(entries: &[(u16, u16, u32)]) -> Xattr {
        let mut b = 2u32.to_le_bytes().to_vec();
        for &(t, p, id) in entries {
            b.extend_from_slice(&t.to_le_bytes());
            b.extend_from_slice(&p.to_le_bytes());
            b.extend_from_slice(&id.to_le_bytes());
        }
        Xattr(b)
    }
    fn setx(fs: &mut Fs, ino: u64, name: &str, v: Xattr, mode: XattrMode) -> FsResult<Vec<FreedStripe>> {
        run(fs, Op::SetXattr { ino, name: name.into(), value: v, mode, now: 20 })
    }

    #[test]
    fn needs_level() {
        let mut fs = Fs::new();
        let r = run(&mut fs, Op::Link { ino: ROOT, parent: ROOT, name: "x".into(), now: 1 });
        assert_eq!(r, Err(FsError::NotSupported));
    }

    #[test]
    fn mknode_kinds_owner_umask() {
        let mut fs = new_fs();
        let f = mk(&mut fs, ROOT, "f", Kind::File, 0o666).unwrap();
        let d = mk(&mut fs, ROOT, "d", Kind::Dir, 0o777).unwrap();
        let s = mk(&mut fs, ROOT, "s", Kind::Symlink, 0).unwrap();
        let p = mk(&mut fs, ROOT, "p", Kind::Fifo, 0o644).unwrap();
        let fi = fs.get(f).unwrap();
        assert_eq!((fi.mode, fi.posix.uid, fi.posix.gid, fi.nlink), (0o644, 1000, 100, 1));
        assert_eq!(fs.get(d).unwrap().mode, 0o755);
        assert_eq!(fs.get(d).unwrap().nlink, 2);
        assert_eq!(fs.get(ROOT).unwrap().nlink, 3);
        let si = fs.get(s).unwrap();
        assert_eq!((si.kind, si.posix.target.as_deref(), si.size, si.mode), (Kind::Symlink, Some("somewhere"), 9, 0o777));
        assert_eq!(fs.get(p).unwrap().kind, Kind::Fifo);
        assert_eq!(mk(&mut fs, ROOT, "f", Kind::File, 0o644), Err(FsError::Exists));
        assert_eq!(mk(&mut fs, f, "x", Kind::File, 0o644), Err(FsError::NotDir));
        // A symlink isn't a directory to create in.
        assert_eq!(mk(&mut fs, s, "x", Kind::File, 0o644), Err(FsError::NotDir));
        let long = "x".repeat(MAX_TARGET + 1);
        let r = run(&mut fs, Op::MkNode { parent: ROOT, name: "l".into(), ino: ALLOCATE, kind: Kind::Symlink, mode: 0, umask: 0, uid: 0, gid: 0, rdev: 0, target: Some(long), now: 1, layout: None, crypt: None });
        assert_eq!(r, Err(FsError::NameTooLong));
    }

    #[test]
    fn hard_links() {
        let mut fs = new_fs();
        let d = mk(&mut fs, ROOT, "d", Kind::Dir, 0o755).unwrap();
        let f = mk(&mut fs, ROOT, "f", Kind::File, 0o644).unwrap();
        run(&mut fs, Op::Link { ino: f, parent: d, name: "g".into(), now: 30 }).unwrap();
        assert_eq!(fs.get(f).unwrap().nlink, 2);
        assert_eq!(fs.get(f).unwrap().ctime_ns, 30);
        assert_eq!(fs.lookup(d, "g").unwrap().ino, f);
        assert_eq!(run(&mut fs, Op::Link { ino: d, parent: ROOT, name: "dd".into(), now: 1 }), Err(FsError::Perm));
        assert_eq!(run(&mut fs, Op::Link { ino: f, parent: d, name: "g".into(), now: 1 }), Err(FsError::Exists));
        // Unlinking one name keeps the inode.
        run(&mut fs, Op::Unlink { parent: ROOT, name: "f".into(), now: 40 }).unwrap();
        assert_eq!(fs.get(f).unwrap().nlink, 1);
        // Renaming over the last link removes it.
        let h = mk(&mut fs, ROOT, "h", Kind::File, 0o644).unwrap();
        run(&mut fs, Op::Link { ino: h, parent: ROOT, name: "h2".into(), now: 1 }).unwrap();
        run(&mut fs, Op::Rename { parent: ROOT, name: "h".into(), new_parent: d, new_name: "g".into(), now: 50 }).unwrap();
        assert!(fs.get(f).is_err(), "last link replaced: inode gone");
        assert_eq!(fs.get(h).unwrap().nlink, 2, "rename moves a link, doesn't add one");
        // Rename between two links of the same inode: nothing happens.
        run(&mut fs, Op::Rename { parent: ROOT, name: "h2".into(), new_parent: d, new_name: "g".into(), now: 60 }).unwrap();
        assert!(fs.lookup(ROOT, "h2").is_ok());
        run(&mut fs, Op::Unlink { parent: ROOT, name: "h2".into(), now: 1 }).unwrap();
        run(&mut fs, Op::Unlink { parent: d, name: "g".into(), now: 1 }).unwrap();
        assert!(fs.get(h).is_err());
    }

    #[test]
    fn setattrs_owner_and_suid() {
        let mut fs = new_fs();
        let f = mk(&mut fs, ROOT, "f", Kind::File, 0o644).unwrap();
        let set = |mode, uid, gid| Op::SetAttrs { ino: f, mode, uid, gid, size: None, atime_ns: Some(5), mtime_ns: None, now: 99 };
        run(&mut fs, set(Some(0o6755), None, None)).unwrap();
        assert_eq!(fs.get(f).unwrap().mode, 0o6755);
        run(&mut fs, set(None, Some(7), None)).unwrap();
        let i = fs.get(f).unwrap();
        assert_eq!((i.mode, i.posix.uid, i.posix.atime_ns, i.ctime_ns), (0o755, 7, 5, 99), "chown drops suid + sgid(with g+x)");
        run(&mut fs, set(Some(0o2745), None, None)).unwrap();
        run(&mut fs, set(None, None, Some(8))).unwrap();
        assert_eq!(fs.get(f).unwrap().mode, 0o2745, "sgid without g+x is mandatory locking, kept");
        let d = mk(&mut fs, ROOT, "d", Kind::Dir, 0o755).unwrap();
        run(&mut fs, Op::SetAttrs { ino: d, mode: Some(0o4755), uid: None, gid: None, size: None, atime_ns: None, mtime_ns: None, now: 1 }).unwrap();
        run(&mut fs, Op::SetAttrs { ino: d, mode: None, uid: Some(1), gid: None, size: None, atime_ns: None, mtime_ns: None, now: 1 }).unwrap();
        assert_eq!(fs.get(d).unwrap().mode, 0o4755, "directories keep their bits");
        let r = run(&mut fs, Op::SetAttrs { ino: d, mode: None, uid: None, gid: None, size: Some(0), atime_ns: None, mtime_ns: None, now: 1 });
        assert_eq!(r, Err(FsError::IsDir));
    }

    #[test]
    fn setgid_directory_inherits_group() {
        let mut fs = new_fs();
        let d = mk(&mut fs, ROOT, "d", Kind::Dir, 0o755).unwrap();
        run(&mut fs, Op::SetAttrs { ino: d, mode: Some(0o2775), uid: None, gid: Some(555), size: None, atime_ns: None, mtime_ns: None, now: 1 }).unwrap();
        let f = mk(&mut fs, d, "f", Kind::File, 0o644).unwrap();
        let sub = mk(&mut fs, d, "sub", Kind::Dir, 0o755).unwrap();
        assert_eq!(fs.get(f).unwrap().posix.gid, 555);
        assert_eq!(fs.get(sub).unwrap().posix.gid, 555);
        assert_eq!(fs.get(sub).unwrap().mode & S_ISGID, S_ISGID);
        assert_eq!(fs.get(f).unwrap().mode & S_ISGID, 0);
    }

    #[test]
    fn xattrs() {
        let mut fs = new_fs();
        let f = mk(&mut fs, ROOT, "f", Kind::File, 0o644).unwrap();
        setx(&mut fs, f, "user.a", Xattr(b"1".to_vec()), XattrMode::Create).unwrap();
        assert_eq!(setx(&mut fs, f, "user.a", Xattr(vec![]), XattrMode::Create), Err(FsError::Exists));
        assert_eq!(setx(&mut fs, f, "user.b", Xattr(vec![]), XattrMode::Replace), Err(FsError::NoData));
        setx(&mut fs, f, "user.a", Xattr(b"22".to_vec()), XattrMode::Replace).unwrap();
        assert_eq!(fs.get(f).unwrap().posix.xattrs["user.a"].0, b"22");
        assert_eq!(setx(&mut fs, f, "os2.x", Xattr(vec![]), XattrMode::Any), Err(FsError::NotSupported));
        assert_eq!(setx(&mut fs, f, "user.", Xattr(vec![]), XattrMode::Any), Err(FsError::NotSupported));
        assert_eq!(setx(&mut fs, f, "user.big", Xattr(vec![0; MAX_XATTR_VALUE + 1]), XattrMode::Any), Err(FsError::NoSpace));
        for n in 0..3 {
            setx(&mut fs, f, &format!("user.f{n}"), Xattr(vec![0; MAX_XATTR_VALUE]), XattrMode::Any).unwrap();
        }
        assert_eq!(setx(&mut fs, f, "user.f3", Xattr(vec![0; MAX_XATTR_VALUE]), XattrMode::Any), Err(FsError::NoSpace));
        run(&mut fs, Op::RemoveXattr { ino: f, name: "user.a".into(), now: 1 }).unwrap();
        assert_eq!(run(&mut fs, Op::RemoveXattr { ino: f, name: "user.a".into(), now: 1 }), Err(FsError::NoData));
        let s = mk(&mut fs, ROOT, "s", Kind::Symlink, 0).unwrap();
        assert_eq!(setx(&mut fs, s, "user.a", Xattr(vec![]), XattrMode::Any), Err(FsError::Perm));
        setx(&mut fs, s, "trusted.a", Xattr(vec![1]), XattrMode::Any).unwrap();
        // JSON round trip of values.
        let json = serde_json::to_string(&fs.get(f).unwrap()).unwrap();
        assert_eq!(&serde_json::from_str::<Inode>(&json).unwrap(), fs.get(f).unwrap());
    }

    #[test]
    fn acls_follow_mode_and_inherit() {
        let mut fs = new_fs();
        let f = mk(&mut fs, ROOT, "f", Kind::File, 0o644).unwrap();
        let a = acl(&[(USER_OBJ, 7, 0), (USER, 6, 42), (GROUP_OBJ, 4, 0), (MASK, 6, 0), (OTHER, 0, 0)]);
        setx(&mut fs, f, ACL_ACCESS, a, XattrMode::Any).unwrap();
        assert_eq!(fs.get(f).unwrap().mode, 0o760, "mode follows the ACL (mask as group)");
        run(&mut fs, Op::SetAttrs { ino: f, mode: Some(0o640), uid: None, gid: None, size: None, atime_ns: None, mtime_ns: None, now: 1 }).unwrap();
        let stored = Acl::parse(&fs.get(f).unwrap().posix.xattrs[ACL_ACCESS].0).unwrap();
        assert_eq!(stored.mode_bits(), 0o640, "chmod rewrites the mask");
        // A minimal ACL is just the mode.
        setx(&mut fs, f, ACL_ACCESS, acl(&[(USER_OBJ, 6, 0), (GROUP_OBJ, 0, 0), (OTHER, 0, 0)]), XattrMode::Any).unwrap();
        assert!(!fs.get(f).unwrap().posix.xattrs.contains_key(ACL_ACCESS));
        assert_eq!(fs.get(f).unwrap().mode, 0o600);
        assert_eq!(setx(&mut fs, f, ACL_ACCESS, Xattr(vec![1, 2, 3]), XattrMode::Any), Err(FsError::Invalid));
        assert_eq!(setx(&mut fs, f, ACL_DEFAULT, acl(&[(USER_OBJ, 7, 0), (GROUP_OBJ, 5, 0), (OTHER, 5, 0)]), XattrMode::Any), Err(FsError::Access));

        // Default ACL: inherited by files (masked by mode, umask ignored)
        // and by directories (also as their default).
        let d = mk(&mut fs, ROOT, "d", Kind::Dir, 0o755).unwrap();
        let def = acl(&[(USER_OBJ, 7, 0), (GROUP, 7, 9), (GROUP_OBJ, 5, 0), (MASK, 7, 0), (OTHER, 7, 0)]);
        setx(&mut fs, d, ACL_DEFAULT, def.clone(), XattrMode::Any).unwrap();
        let g = mk(&mut fs, d, "g", Kind::File, 0o666).unwrap();
        let gi = fs.get(g).unwrap();
        assert_eq!(gi.mode, 0o666, "umask 022 ignored under a default ACL");
        let ga = Acl::parse(&gi.posix.xattrs[ACL_ACCESS].0).unwrap();
        assert_eq!(ga.mode_bits(), 0o666);
        let sub = mk(&mut fs, d, "sub", Kind::Dir, 0o750).unwrap();
        assert_eq!(Acl::parse(&fs.get(sub).unwrap().posix.xattrs[ACL_DEFAULT].0), Acl::parse(&def.0));
        assert_eq!(fs.get(sub).unwrap().mode, 0o750);
        // Without a default ACL the umask applies.
        let h = mk(&mut fs, ROOT, "h", Kind::File, 0o666).unwrap();
        assert_eq!(fs.get(h).unwrap().mode, 0o644);
        let _ = GROUP;
    }

    #[test]
    fn rename_flags() {
        let mut fs = new_fs();
        let a = mk(&mut fs, ROOT, "a", Kind::Dir, 0o755).unwrap();
        let b = mk(&mut fs, ROOT, "b", Kind::Dir, 0o755).unwrap();
        let f = mk(&mut fs, a, "f", Kind::File, 0o644).unwrap();
        let sub = mk(&mut fs, b, "sub", Kind::Dir, 0o755).unwrap();
        let r2 = |fs: &mut Fs, p, n: &str, np, nn: &str, flags| {
            run(fs, Op::Rename2 { parent: p, name: n.into(), new_parent: np, new_name: nn.into(), flags, now: 77 })
        };
        assert_eq!(r2(&mut fs, a, "f", ROOT, "b", RENAME_NOREPLACE), Err(FsError::Exists));
        r2(&mut fs, a, "f", ROOT, "f2", RENAME_NOREPLACE).unwrap();
        assert_eq!(fs.lookup(ROOT, "f2").unwrap().ino, f);
        // Exchange a file in / with a directory in b: nlinks follow the dir.
        let (root_n, b_n) = (fs.get(ROOT).unwrap().nlink, fs.get(b).unwrap().nlink);
        r2(&mut fs, ROOT, "f2", b, "sub", RENAME_EXCHANGE).unwrap();
        assert_eq!(fs.lookup(ROOT, "f2").unwrap().ino, sub);
        assert_eq!(fs.lookup(b, "sub").unwrap().ino, f);
        assert_eq!(fs.get(sub).unwrap().parent, ROOT);
        assert_eq!(fs.get(ROOT).unwrap().nlink, root_n + 1);
        assert_eq!(fs.get(b).unwrap().nlink, b_n - 1);
        assert_eq!(r2(&mut fs, ROOT, "f2", b, "nope", RENAME_EXCHANGE), Err(FsError::NotFound));
        assert_eq!(r2(&mut fs, ROOT, "a", ROOT, "b", 3), Err(FsError::Invalid));
        // Exchanging a directory into its own subtree.
        let inner = mk(&mut fs, a, "inner", Kind::File, 0o644).unwrap();
        let _ = inner;
        assert_eq!(r2(&mut fs, ROOT, "a", a, "inner", RENAME_EXCHANGE), Err(FsError::Invalid));
    }

    #[test]
    fn change_counter_and_gen() {
        let mut fs = new_fs();
        let d = mk(&mut fs, ROOT, "d", Kind::Dir, 0o755).unwrap();
        let f = mk(&mut fs, d, "f", Kind::File, 0o644).unwrap();
        let c0 = fs.get(d).unwrap().posix.change;
        assert_eq!(fs.get(f).unwrap().posix.gen, 10);
        setx(&mut fs, f, "user.x", Xattr(vec![]), XattrMode::Any).unwrap();
        let cf = fs.get(f).unwrap().posix.change;
        run(&mut fs, Op::SetAttr { ino: f, size: Some(0), mode: None, mtime_ns: None, now: 1 }).unwrap();
        assert_eq!(fs.get(f).unwrap().posix.change, cf + 1, "old ops count too");
        mk(&mut fs, d, "g", Kind::File, 0o644).unwrap();
        assert_eq!(fs.get(d).unwrap().posix.change, c0 + 1);
        run(&mut fs, Op::Rename { parent: d, name: "g".into(), new_parent: d, new_name: "f".into(), now: 2 }).unwrap();
        assert_eq!(fs.get(d).unwrap().posix.change, c0 + 2);
        // Below the level nothing counts (old replicas wouldn't).
        let mut old = Fs::new();
        let ino = old.next_ino();
        old.check(&Op::Create { parent: ROOT, name: "x".into(), ino, mode: 0o644, now: 1, layout: L }).unwrap();
        old.apply(&Op::Create { parent: ROOT, name: "x".into(), ino, mode: 0o644, now: 1, layout: L });
        assert_eq!(old.get(ROOT).unwrap().posix.change, 0);
    }

    #[test]
    fn readdir_cookies_are_stable() {
        let mut fs = new_fs();
        let d = mk(&mut fs, ROOT, "d", Kind::Dir, 0o755).unwrap();
        for i in 0..100 {
            mk(&mut fs, d, &format!("n{i}"), Kind::File, 0o644).unwrap();
        }
        let page1 = fs.readdir_plus(d, 0, 30).unwrap();
        assert_eq!(page1.len(), 30);
        // The directory changes between pages: entries before the cookie
        // go away, new ones arrive. Nothing that stayed is skipped or repeated.
        for e in &page1[..10] {
            run(&mut fs, Op::Unlink { parent: d, name: e.name.clone(), now: 1 }).unwrap();
        }
        for i in 100..120 {
            mk(&mut fs, d, &format!("n{i}"), Kind::File, 0o644).unwrap();
        }
        let mut rest = vec![];
        let mut after = page1.last().unwrap().cookie;
        loop {
            let p = fs.readdir_plus(d, after, 25).unwrap();
            let Some(last) = p.last() else { break };
            after = last.cookie;
            rest.extend(p);
        }
        let mut seen: Vec<String> = page1.iter().chain(rest.iter()).map(|e| e.name.clone()).collect();
        let n = seen.len();
        seen.sort();
        seen.dedup();
        assert_eq!(seen.len(), n, "no duplicates");
        for i in 0..100 {
            let name = format!("n{i}");
            if fs.lookup(d, &name).is_ok() {
                assert!(seen.contains(&name), "{name} skipped");
            }
        }
        assert!(cookie("") >= 3);
    }

    #[test]
    fn orphans_live_until_reaped() {
        let mut fs = new_fs();
        let f = mk(&mut fs, ROOT, "f", Kind::File, 0o644).unwrap();
        run(&mut fs, Op::Orphan { parent: ROOT, name: "f".into(), now: 5 }).unwrap();
        assert!(fs.lookup(ROOT, "f").is_err());
        assert_eq!(fs.get(f).unwrap().nlink, 0);
        assert_eq!(fs.orphans(), vec![f]);
        assert_eq!(run(&mut fs, Op::Link { ino: f, parent: ROOT, name: "back".into(), now: 1 }), Err(FsError::NotFound));
        // Rename over an open file: it becomes an orphan too.
        let g = mk(&mut fs, ROOT, "g", Kind::File, 0o644).unwrap();
        let h = mk(&mut fs, ROOT, "h", Kind::File, 0o644).unwrap();
        run(&mut fs, Op::Rename2 { parent: ROOT, name: "g".into(), new_parent: ROOT, new_name: "h".into(), flags: RENAME_ORPHAN, now: 6 }).unwrap();
        assert_eq!(fs.lookup(ROOT, "h").unwrap().ino, g);
        assert_eq!(fs.orphans(), vec![f, h]);
        let live = mk(&mut fs, ROOT, "live", Kind::File, 0o644).unwrap();
        assert_eq!(run(&mut fs, Op::Reap { ino: live }), Err(FsError::Busy));
        run(&mut fs, Op::Reap { ino: f }).unwrap();
        run(&mut fs, Op::Reap { ino: h }).unwrap();
        assert!(fs.orphans().is_empty());
        assert!(fs.get(f).is_err());
    }

    #[test]
    fn base64_round_trip() {
        for n in 0..10 {
            let v: Vec<u8> = (0..n as u8).map(|i| i.wrapping_mul(97)).collect();
            assert_eq!(b64::decode(&b64::encode(&v)).unwrap(), v);
        }
        assert_eq!(b64::encode(b"foobar"), "Zm9vYmFy");
        assert_eq!(b64::encode(b"fo"), "Zm8=");
        assert!(b64::decode("Zm=v").is_none());
    }

    #[test]
    fn snapshot_round_trip_keeps_posix() {
        let mut fs = new_fs();
        let f = mk(&mut fs, ROOT, "f", Kind::File, 0o644).unwrap();
        setx(&mut fs, f, "user.k", Xattr(vec![0, 255, 7]), XattrMode::Any).unwrap();
        mk(&mut fs, ROOT, "s", Kind::Symlink, 0).unwrap();
        let json = serde_json::to_string(&fs.snapshot()).unwrap();
        let back = Fs::restore(serde_json::from_str(&json).unwrap());
        assert_eq!(back.dump(), fs.dump());
    }
}
