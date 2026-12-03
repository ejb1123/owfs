//! NFSv4 attributes (fattr4): bitmaps, encoding what we support, decoding
//! what clients may set.

use crate::fh::Fh;
use crate::xdr::{Reader, Writer, XResult, XdrError};
use owfs_vfs::{Attr, FileType, SetAttr, SetTime, StatFs};

pub const SUPPORTED_ATTRS: u32 = 0;
pub const TYPE: u32 = 1;
pub const FH_EXPIRE_TYPE: u32 = 2;
pub const CHANGE: u32 = 3;
pub const SIZE: u32 = 4;
pub const LINK_SUPPORT: u32 = 5;
pub const SYMLINK_SUPPORT: u32 = 6;
pub const NAMED_ATTR: u32 = 7;
pub const FSID: u32 = 8;
pub const UNIQUE_HANDLES: u32 = 9;
pub const LEASE_TIME: u32 = 10;
pub const RDATTR_ERROR: u32 = 11;
pub const ACLSUPPORT: u32 = 13;
pub const CANSETTIME: u32 = 15;
pub const CASE_INSENSITIVE: u32 = 16;
pub const CASE_PRESERVING: u32 = 17;
pub const CHOWN_RESTRICTED: u32 = 18;
pub const FILEHANDLE: u32 = 19;
pub const FILEID: u32 = 20;
pub const FILES_AVAIL: u32 = 21;
pub const FILES_FREE: u32 = 22;
pub const FILES_TOTAL: u32 = 23;
pub const HOMOGENEOUS: u32 = 26;
pub const MAXFILESIZE: u32 = 27;
pub const MAXLINK: u32 = 28;
pub const MAXNAME: u32 = 29;
pub const MAXREAD: u32 = 30;
pub const MAXWRITE: u32 = 31;
pub const MODE: u32 = 33;
pub const NO_TRUNC: u32 = 34;
pub const NUMLINKS: u32 = 35;
pub const OWNER: u32 = 36;
pub const OWNER_GROUP: u32 = 37;
pub const RAWDEV: u32 = 41;
pub const SPACE_AVAIL: u32 = 42;
pub const SPACE_FREE: u32 = 43;
pub const SPACE_TOTAL: u32 = 44;
pub const SPACE_USED: u32 = 45;
pub const TIME_ACCESS: u32 = 47;
pub const TIME_ACCESS_SET: u32 = 48;
pub const TIME_DELTA: u32 = 51;
pub const TIME_METADATA: u32 = 52;
pub const TIME_MODIFY: u32 = 53;
pub const TIME_MODIFY_SET: u32 = 54;
pub const MOUNTED_ON_FILEID: u32 = 55;
pub const SUPPATTR_EXCLCREAT: u32 = 75;

pub const LEASE_SECS: u32 = 90;
pub const MAX_IO: u64 = 1 << 20;

/// Attributes we can return.
pub const SUPPORTED: &[u32] = &[
    SUPPORTED_ATTRS, TYPE, FH_EXPIRE_TYPE, CHANGE, SIZE, LINK_SUPPORT, SYMLINK_SUPPORT, NAMED_ATTR, FSID,
    UNIQUE_HANDLES, LEASE_TIME, RDATTR_ERROR, ACLSUPPORT, CANSETTIME, CASE_INSENSITIVE, CASE_PRESERVING,
    CHOWN_RESTRICTED, FILEHANDLE, FILEID, FILES_AVAIL, FILES_FREE, FILES_TOTAL, HOMOGENEOUS, MAXFILESIZE,
    MAXLINK, MAXNAME, MAXREAD, MAXWRITE, MODE, NO_TRUNC, NUMLINKS, OWNER, OWNER_GROUP, RAWDEV, SPACE_AVAIL,
    SPACE_FREE, SPACE_TOTAL, SPACE_USED, TIME_ACCESS, TIME_ACCESS_SET, TIME_DELTA, TIME_METADATA, TIME_MODIFY,
    TIME_MODIFY_SET, MOUNTED_ON_FILEID, SUPPATTR_EXCLCREAT,
];

/// Attributes a client may set (SETATTR, OPEN/CREATE createattrs).
pub const SETTABLE: &[u32] = &[SIZE, MODE, OWNER, OWNER_GROUP, TIME_ACCESS_SET, TIME_MODIFY_SET];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bitmap(pub Vec<u32>);

impl Bitmap {
    pub fn from_attrs(a: &[u32]) -> Self {
        let mut b = Bitmap::default();
        for &x in a {
            b.set(x);
        }
        b
    }
    pub fn read(r: &mut Reader) -> XResult<Self> {
        let n = r.u32()? as usize;
        if n > 8 {
            return Err(XdrError);
        }
        Ok(Bitmap((0..n).map(|_| r.u32()).collect::<XResult<_>>()?))
    }
    pub fn write(&self, w: &mut Writer) {
        let mut v = self.0.clone();
        while v.last() == Some(&0) {
            v.pop();
        }
        w.u32(v.len() as u32);
        for x in v {
            w.u32(x);
        }
    }
    pub fn has(&self, a: u32) -> bool {
        self.0.get((a / 32) as usize).is_some_and(|w| w & (1 << (a % 32)) != 0)
    }
    pub fn set(&mut self, a: u32) {
        let i = (a / 32) as usize;
        if self.0.len() <= i {
            self.0.resize(i + 1, 0);
        }
        self.0[i] |= 1 << (a % 32);
    }
    /// Attribute numbers, ascending.
    pub fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        self.0.iter().enumerate().flat_map(|(i, w)| (0..32).filter(move |b| w & (1 << b) != 0).map(move |b| i as u32 * 32 + b))
    }
    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|w| *w == 0)
    }
}

pub fn ftype4(k: FileType) -> u32 {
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

pub fn time4(w: &mut Writer, ns: i64) {
    w.i64(ns.div_euclid(1_000_000_000)).u32(ns.rem_euclid(1_000_000_000) as u32);
}

pub fn read_time4(r: &mut Reader) -> XResult<i64> {
    let s = r.i64()?;
    let ns = r.u32()?;
    if ns >= 1_000_000_000 {
        return Err(XdrError);
    }
    Ok(s.saturating_mul(1_000_000_000).saturating_add(ns as i64))
}

/// Everything needed to encode one object's attributes.
pub struct Ctx<'a> {
    pub attr: &'a Attr,
    pub fh: Fh,
    pub statfs: Option<&'a StatFs>,
    /// fileid of the directory this is mounted on (export roots).
    pub mounted_on: u64,
}

/// Encode the requested attributes we have: (bitmap actually returned, attrlist).
pub fn encode(req: &Bitmap, c: &Ctx) -> (Bitmap, Vec<u8>) {
    let a = c.attr;
    let mut got = Bitmap::default();
    let mut w = Writer::new();
    for n in req.iter() {
        let before = w.len();
        match n {
            SUPPORTED_ATTRS => Bitmap::from_attrs(SUPPORTED).write(&mut w),
            TYPE => {
                w.u32(ftype4(a.kind));
            }
            FH_EXPIRE_TYPE => {
                w.u32(0); // persistent
            }
            CHANGE => {
                w.u64(a.change);
            }
            SIZE => {
                w.u64(a.size);
            }
            LINK_SUPPORT | SYMLINK_SUPPORT | UNIQUE_HANDLES | HOMOGENEOUS | CANSETTIME | CASE_PRESERVING
            | CHOWN_RESTRICTED | NO_TRUNC => {
                w.bool(true);
            }
            NAMED_ATTR | CASE_INSENSITIVE => {
                w.bool(false);
            }
            FSID => {
                w.u64(a.fsid).u64(0);
            }
            LEASE_TIME => {
                w.u32(LEASE_SECS);
            }
            RDATTR_ERROR => {
                w.u32(0);
            }
            ACLSUPPORT => {
                w.u32(0);
            }
            FILEHANDLE => {
                w.opaque(&c.fh.encode());
            }
            FILEID => {
                w.u64(a.ino);
            }
            FILES_AVAIL | FILES_FREE | FILES_TOTAL | SPACE_AVAIL | SPACE_FREE | SPACE_TOTAL => {
                let Some(s) = c.statfs else { continue };
                w.u64(match n {
                    FILES_AVAIL => s.avail_files,
                    FILES_FREE => s.free_files,
                    FILES_TOTAL => s.total_files,
                    SPACE_AVAIL => s.avail_bytes,
                    SPACE_FREE => s.free_bytes,
                    _ => s.total_bytes,
                });
            }
            MAXFILESIZE => {
                w.u64(1 << 50);
            }
            MAXLINK => {
                w.u32(65000);
            }
            MAXNAME => {
                w.u32(owfs_vfs::NAME_MAX as u32);
            }
            MAXREAD | MAXWRITE => {
                w.u64(MAX_IO);
            }
            MODE => {
                w.u32(a.mode & 0o7777);
            }
            NUMLINKS => {
                w.u32(a.nlink);
            }
            OWNER => {
                w.string(&a.uid.to_string());
            }
            OWNER_GROUP => {
                w.string(&a.gid.to_string());
            }
            RAWDEV => {
                w.u32(a.rdev.0).u32(a.rdev.1);
            }
            SPACE_USED => {
                w.u64(a.used);
            }
            TIME_ACCESS => time4(&mut w, a.atime_ns),
            TIME_DELTA => time4(&mut w, 1),
            TIME_METADATA => time4(&mut w, a.ctime_ns),
            TIME_MODIFY => time4(&mut w, a.mtime_ns),
            MOUNTED_ON_FILEID => {
                w.u64(c.mounted_on);
            }
            SUPPATTR_EXCLCREAT => Bitmap::from_attrs(&[SIZE, MODE, OWNER, OWNER_GROUP]).write(&mut w),
            _ => continue, // not supported: leave the bit clear
        }
        if w.len() > before || n == SUPPORTED_ATTRS || n == SUPPATTR_EXCLCREAT {
            got.set(n);
        }
    }
    (got, w.into_inner())
}

pub fn write_fattr(w: &mut Writer, req: &Bitmap, c: &Ctx) {
    let (got, list) = encode(req, c);
    got.write(w);
    w.opaque(&list);
}

#[derive(Debug, PartialEq, Eq)]
pub enum DecodeError {
    Xdr,
    /// A bit we can't set (NFS4ERR_ATTRNOTSUPP), or a read-only one (INVAL).
    NotSupp,
    Inval,
    BadOwner,
}

fn id_of(s: &str) -> Result<u32, DecodeError> {
    if let Ok(n) = s.parse::<u32>() {
        return Ok(n);
    }
    let name = s.split('@').next().unwrap_or("");
    match name {
        "root" => Ok(0),
        "nobody" | "nogroup" => Ok(65534),
        _ => Err(DecodeError::BadOwner),
    }
}

/// Decode an fattr4 the client wants applied.
pub fn decode_set(r: &mut Reader) -> Result<(Bitmap, SetAttr), DecodeError> {
    let bm = Bitmap::read(r).map_err(|_| DecodeError::Xdr)?;
    let list = r.opaque().map_err(|_| DecodeError::Xdr)?;
    let mut lr = Reader::new(list);
    let mut s = SetAttr::default();
    for n in bm.iter() {
        let x = |e: XdrError| -> DecodeError {
            let _ = e;
            DecodeError::Xdr
        };
        match n {
            SIZE => s.size = Some(lr.u64().map_err(x)?),
            MODE => s.mode = Some(lr.u32().map_err(x)? & 0o7777),
            OWNER => s.uid = Some(id_of(lr.string().map_err(x)?)?),
            OWNER_GROUP => s.gid = Some(id_of(lr.string().map_err(x)?)?),
            TIME_ACCESS_SET | TIME_MODIFY_SET => {
                let t = match lr.u32().map_err(x)? {
                    0 => SetTime::Now,
                    1 => SetTime::At(read_time4(&mut lr).map_err(x)?),
                    _ => return Err(DecodeError::Xdr),
                };
                if n == TIME_ACCESS_SET {
                    s.atime = Some(t);
                } else {
                    s.mtime = Some(t);
                }
            }
            n if SUPPORTED.contains(&n) => return Err(DecodeError::Inval),
            _ => return Err(DecodeError::NotSupp),
        }
    }
    Ok((bm, s))
}

/// Compare client-supplied attributes with the object's (VERIFY/NVERIFY):
/// `Ok(true)` when every given attribute matches.
pub fn matches(r: &mut Reader, c: &Ctx) -> Result<bool, DecodeError> {
    let bm = Bitmap::read(r).map_err(|_| DecodeError::Xdr)?;
    let list = r.opaque().map_err(|_| DecodeError::Xdr)?;
    if bm.has(RDATTR_ERROR) {
        return Err(DecodeError::Inval);
    }
    for n in bm.iter() {
        if !SUPPORTED.contains(&n) || n == TIME_ACCESS_SET || n == TIME_MODIFY_SET {
            return Err(DecodeError::NotSupp);
        }
    }
    let (got, ours) = encode(&bm, c);
    Ok(got == bm && ours == list)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitmaps() {
        let b = Bitmap::from_attrs(&[TYPE, SIZE, MODE, TIME_MODIFY_SET, SUPPATTR_EXCLCREAT]);
        assert_eq!(b.iter().collect::<Vec<_>>(), vec![TYPE, SIZE, MODE, TIME_MODIFY_SET, SUPPATTR_EXCLCREAT]);
        let mut w = Writer::new();
        b.write(&mut w);
        let buf = w.into_inner();
        assert_eq!(Bitmap::read(&mut Reader::new(&buf)).unwrap(), b);
        assert!(!b.has(FILEID));
    }

    #[test]
    fn set_round_trip() {
        let mut list = Writer::new();
        list.u64(10).u32(0o644).string("1000").string("nobody").u32(1).i64(5).u32(7);
        let mut w = Writer::new();
        Bitmap::from_attrs(&[SIZE, MODE, OWNER, OWNER_GROUP, TIME_MODIFY_SET]).write(&mut w);
        w.opaque(&list.buf);
        let buf = w.into_inner();
        let (_, s) = decode_set(&mut Reader::new(&buf)).unwrap();
        assert_eq!(s.size, Some(10));
        assert_eq!(s.mode, Some(0o644));
        assert_eq!((s.uid, s.gid), (Some(1000), Some(65534)));
        assert_eq!(s.mtime, Some(SetTime::At(5_000_000_007)));
        // Read-only attribute → INVAL.
        let mut w = Writer::new();
        Bitmap::from_attrs(&[FILEID]).write(&mut w);
        w.opaque(&[0; 8]);
        let buf = w.into_inner();
        assert_eq!(decode_set(&mut Reader::new(&buf)).unwrap_err(), DecodeError::Inval);
    }
}
