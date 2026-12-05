//! HTTP API of the POSIX metadata ops (docs/design-posixfs.md, round 1).
//!
//! One mutation route, `POST /posix`, taking a [`PosixReq`]: the op minus
//! what the server fills in (inode number, timestamp, file layout). Reads:
//! `GET /posix/readdir/{ino}?after=&limit=` (readdirplus with stable cookies).

use crate::fs::{DirEntryPlus, Kind, Op, Xattr, XattrMode, ALLOCATE};
use crate::{MetaError, MetaService, Mutated};
use axum::extract::{Path, Query, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Time to set: the server's clock now, or a given time (ns since epoch).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SetTime {
    Now,
    At(i64),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "req", rename_all = "snake_case")]
pub enum PosixReq {
    MkNode {
        parent: u64,
        name: String,
        kind: Kind,
        mode: u32,
        #[serde(default)]
        umask: u32,
        uid: u32,
        gid: u32,
        #[serde(default)]
        rdev: u64,
        #[serde(default)]
        target: Option<String>,
        /// A new regular file's encryption (`LEVEL_FILE_CRYPT`).
        #[serde(default)]
        crypt: Option<crate::fs::VolCrypt>,
    },
    Link { ino: u64, parent: u64, name: String },
    SetAttrs {
        ino: u64,
        #[serde(default)]
        mode: Option<u32>,
        #[serde(default)]
        uid: Option<u32>,
        #[serde(default)]
        gid: Option<u32>,
        #[serde(default)]
        size: Option<u64>,
        #[serde(default)]
        atime: Option<SetTime>,
        #[serde(default)]
        mtime: Option<SetTime>,
    },
    SetXattr {
        ino: u64,
        name: String,
        value: Xattr,
        #[serde(default)]
        mode: XattrMode,
    },
    RemoveXattr { ino: u64, name: String },
    Rename { parent: u64, name: String, new_parent: u64, new_name: String, flags: u32 },
    /// Unlink; an inode still open on some client is kept as an orphan.
    Unlink { parent: u64, name: String },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReaddirQuery {
    #[serde(default)]
    pub after: u64,
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Default and largest readdir page.
pub const READDIR_PAGE: usize = 1024;

impl MetaService {
    /// Commit one POSIX metadata op.
    pub async fn posix(&self, req: PosixReq) -> Result<Mutated, MetaError> {
        // The filesystem's default layout for new files, else the server's (tenancy).
        let layout = match &req {
            PosixReq::MkNode { parent, .. } => self.fs_layout(*parent).await,
            _ => self.layout,
        };
        // Removing the last name of an open file keeps it as an orphan
        // (decided here, where the open references are known).
        let req = match req {
            PosixReq::Rename { parent, name, new_parent, new_name, flags } => {
                let mut flags = flags & !crate::fs::RENAME_ORPHAN; // internal only
                if flags & crate::fs::RENAME_EXCHANGE == 0 && self.open_victim(new_parent, &new_name).await {
                    flags |= crate::fs::RENAME_ORPHAN;
                }
                PosixReq::Rename { parent, name, new_parent, new_name, flags }
            }
            r => r,
        };
        let orphan = match &req {
            PosixReq::Unlink { parent, name } => self.open_victim(*parent, name).await,
            _ => false,
        };
        let at = |t: Option<SetTime>, now: i64| {
            t.map(|t| match t {
                SetTime::Now => now,
                SetTime::At(ns) => ns,
            })
        };
        self.mutate(move |now| match req {
            PosixReq::MkNode { parent, name, kind, mode, umask, uid, gid, rdev, target, crypt } => Op::MkNode {
                parent,
                name,
                ino: ALLOCATE,
                kind,
                mode,
                umask,
                uid,
                gid,
                rdev,
                target,
                now,
                layout: (kind == Kind::File).then_some(layout),
                crypt,
            },
            PosixReq::Link { ino, parent, name } => Op::Link { ino, parent, name, now },
            PosixReq::SetAttrs { ino, mode, uid, gid, size, atime, mtime } => {
                Op::SetAttrs { ino, mode, uid, gid, size, atime_ns: at(atime, now), mtime_ns: at(mtime, now), now }
            }
            PosixReq::SetXattr { ino, name, value, mode } => Op::SetXattr { ino, name, value, mode, now },
            PosixReq::RemoveXattr { ino, name } => Op::RemoveXattr { ino, name, now },
            PosixReq::Rename { parent, name, new_parent, new_name, flags } => {
                Op::Rename2 { parent, name, new_parent, new_name, flags, now }
            }
            PosixReq::Unlink { parent, name } if orphan => Op::Orphan { parent, name, now },
            PosixReq::Unlink { parent, name } => Op::Unlink { parent, name, now },
        })
        .await
    }

    /// Would removing `name` drop the last link of a file some client has open?
    async fn open_victim(&self, parent: u64, name: &str) -> bool {
        let i = self.fs.lock().await.lookup(parent, name).ok().map(|i| (i.ino, i.nlink, i.kind));
        matches!(i, Some((ino, 1, k)) if k != Kind::Dir && self.is_open(ino))
    }

    /// Directory entries (with attributes) after readdir cookie `after`.
    pub async fn readdir_plus(&self, ino: u64, after: u64, limit: usize) -> Result<Vec<DirEntryPlus>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.readdir_plus(ino, after, limit.clamp(1, READDIR_PAGE))?)
    }
}

pub(crate) fn routes() -> Router<Arc<MetaService>> {
    Router::new()
        .route(
            "/posix",
            post(|State(s): State<Arc<MetaService>>, c: crate::Caller, Json(r): Json<PosixReq>| async move {
                for ino in r.inodes() {
                    s.allow(&c, crate::access::Access::Write(ino)).await?;
                }
                s.posix(r).await.map(Json)
            }),
        )
        .route(
            "/posix/readdir/{ino}",
            get(|State(s): State<Arc<MetaService>>, c: crate::Caller, Path(ino): Path<u64>, Query(q): Query<ReaddirQuery>| async move {
                s.allow(&c, crate::access::Access::Read(ino)).await?;
                s.readdir_plus(ino, q.after, q.limit.unwrap_or(READDIR_PAGE)).await.map(Json)
            }),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs::{Layout, ROOT, LEVEL_POSIX};
    use owfs_blockio::blockdev::FileDevice;
    use owfs_blockio::ioq::{IoEngine, IoOptions};

    const L: Layout = Layout { data: 4, parity: 2, chunk_size: 65536 };

    #[tokio::test]
    async fn posix_ops_replay_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.img");
        drop(FileDevice::create_image(&p, 4 << 20).unwrap());
        let engine = |p: &std::path::Path| IoEngine::start(FileDevice::open(p).unwrap(), IoOptions::default()).unwrap();
        let seeds: Vec<String> = (0..6).map(|i| format!("http://n{i}")).collect();
        let svc = MetaService::format(engine(&p), L, &seeds).await.unwrap();
        let mk = |name: &str, kind| PosixReq::MkNode {
            parent: ROOT,
            name: name.into(),
            kind,
            mode: 0o644,
            umask: 0o022,
            uid: 1000,
            gid: 1000,
            rdev: 0,
            target: (kind == Kind::Symlink).then(|| "/x".into()),
            crypt: None,
        };
        // A new cluster starts at the newest level.
        assert!(svc.fs_level().await >= LEVEL_POSIX);
        let f = svc.posix(mk("f", Kind::File)).await.unwrap().inode.unwrap();
        assert_eq!(f.layout, Some(L));
        assert_eq!(f.posix.uid, 1000);
        svc.posix(mk("s", Kind::Symlink)).await.unwrap();
        svc.posix(PosixReq::Link { ino: f.ino, parent: ROOT, name: "g".into() }).await.unwrap();
        svc.posix(PosixReq::SetXattr { ino: f.ino, name: "user.k".into(), value: Xattr(vec![1, 2, 3]), mode: XattrMode::Any })
            .await
            .unwrap();
        let a = svc
            .posix(PosixReq::SetAttrs { ino: f.ino, mode: None, uid: Some(5), gid: None, size: None, atime: Some(SetTime::At(42)), mtime: Some(SetTime::Now) })
            .await
            .unwrap()
            .inode
            .unwrap();
        assert_eq!((a.posix.uid, a.posix.atime_ns), (5, 42));
        svc.posix(PosixReq::Rename { parent: ROOT, name: "g".into(), new_parent: ROOT, new_name: "s".into(), flags: 2 }).await.unwrap();
        assert_eq!(svc.lookup(ROOT, "s").await.unwrap().ino, f.ino);
        let page = svc.readdir_plus(ROOT, 0, 2).await.unwrap();
        assert_eq!(page.len(), 2);
        let rest = svc.readdir_plus(ROOT, page[1].cookie, 10).await.unwrap();
        assert_eq!(page.len() + rest.len(), 3);
        let before = svc.dump().await;
        drop(svc);
        let svc = MetaService::open(engine(&p), L).await.unwrap();
        assert_eq!(svc.dump().await, before);
    }
}
