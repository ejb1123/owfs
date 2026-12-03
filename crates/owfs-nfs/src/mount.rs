//! MOUNT protocol v3 (RFC 1813 appendix I).

use crate::fh::Fh;
use crate::rpc::{Call, Reply};
use crate::xdr::{Writer, XResult, XdrError};
use crate::NfsServer;
use owfs_vfs::{FileType, Vfs, VfsError};

pub const PROGRAM: u32 = 100005;

const MNT3_OK: u32 = 0;
const MNT3ERR_NOENT: u32 = 2;
const MNT3ERR_ACCES: u32 = 13;
const MNT3ERR_NOTDIR: u32 = 20;
const MNT3ERR_INVAL: u32 = 22;
const MNT3ERR_NAMETOOLONG: u32 = 63;
const MNT3ERR_SERVERFAULT: u32 = 10006;

impl<V: Vfs> NfsServer<V> {
    pub(crate) async fn mount3(&self, call: &Call) -> Reply {
        let r: XResult<Vec<u8>> = match call.proc_ {
            0 => Ok(Vec::new()),
            1 => self.mnt(call).await,
            2 => Ok(vec![0, 0, 0, 0]), // DUMP: we keep no mount list
            3 | 4 => Ok(Vec::new()),   // UMNT, UMNTALL
            5 => Ok(self.export_list()),
            _ => return Reply::ProcUnavail,
        };
        match r {
            Ok(b) => Reply::Success(b),
            Err(XdrError) => Reply::GarbageArgs,
        }
    }

    async fn mnt(&self, call: &Call) -> XResult<Vec<u8>> {
        let mut a = call.args();
        let path = a.string_max(1024)?;
        let st = |s: u32| {
            let mut w = Writer::new();
            w.u32(s);
            Ok(w.into_inner())
        };
        if path.split('/').any(|c| c == "..") {
            return st(MNT3ERR_INVAL);
        }
        let norm = normalize(path);
        // Longest export that contains the path.
        let Some(ex) = self
            .exports
            .iter()
            .filter(|e| under(&norm, &e.cfg.path))
            .max_by_key(|e| e.cfg.path.len())
        else {
            return st(MNT3ERR_NOENT);
        };
        if !ex.allows(call.peer.ip()) {
            tracing::info!(peer = %call.peer, path, "mount refused: client not allowed");
            return st(MNT3ERR_ACCES);
        }
        let Some(caller) = ex.caller(&call.cred) else { return st(MNT3ERR_ACCES) };
        let rest = norm[ex.cfg.path.trim_end_matches('/').len()..].trim_start_matches('/');
        let mut attr = match self.vfs.getattr(ex.root).await {
            Ok(a) => a,
            Err(_) => return st(MNT3ERR_SERVERFAULT),
        };
        for comp in rest.split('/').filter(|c| !c.is_empty()) {
            attr = match self.vfs.lookup(&caller, attr.ino, comp).await {
                Ok(a) => a,
                Err(VfsError::NoEnt) => return st(MNT3ERR_NOENT),
                Err(VfsError::Access) | Err(VfsError::Perm) => return st(MNT3ERR_ACCES),
                Err(VfsError::NotDir) => return st(MNT3ERR_NOTDIR),
                Err(VfsError::NameTooLong) => return st(MNT3ERR_NAMETOOLONG),
                Err(_) => return st(MNT3ERR_INVAL),
            };
        }
        if attr.kind != FileType::Dir {
            return st(MNT3ERR_NOTDIR);
        }
        tracing::info!(peer = %call.peer, path, "mount");
        let mut w = Writer::new();
        w.u32(MNT3_OK).opaque(&Fh::of(ex.id, &attr).encode());
        w.u32(1).u32(crate::rpc::AUTH_SYS);
        Ok(w.into_inner())
    }

    fn export_list(&self) -> Vec<u8> {
        let mut w = Writer::new();
        for e in &self.exports {
            w.bool(true).string(&e.cfg.path);
            for c in &e.cfg.clients {
                w.bool(true).string(&c.to_string());
            }
            w.bool(false);
        }
        w.bool(false);
        w.into_inner()
    }
}

/// "/a//b/" → "/a/b"; always absolute.
pub fn normalize(p: &str) -> String {
    let parts: Vec<&str> = p.split('/').filter(|c| !c.is_empty() && *c != ".").collect();
    format!("/{}", parts.join("/"))
}

fn under(path: &str, export: &str) -> bool {
    let e = export.trim_end_matches('/');
    e.is_empty() || path == e || path.starts_with(&format!("{e}/"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths() {
        assert_eq!(normalize("//a/./b/"), "/a/b");
        assert_eq!(normalize("/"), "/");
        assert!(under("/a/b", "/a"));
        assert!(!under("/ab", "/a"));
        assert!(under("/x", "/"));
    }
}
