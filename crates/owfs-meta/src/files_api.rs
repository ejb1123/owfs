//! HTTP API of file logs and packed files (docs/design-posixfs.md §3,
//! `LEVEL_FILE_SEGS`). Every route authorizes like the rest (tenancy):
//! a file log belongs to one filesystem; its files' tenants may use it.
//!
//! | route | access |
//! |---|---|
//! | `POST /flog/create {fs}` | Write on the filesystem root |
//! | `GET /flogs/{fs}` | Read on the filesystem root |
//! | `GET /fmap/{ino}` | Read on the file |
//! | `POST /file/write {ino, log, exts, size}` | Write on file and log |
//! | `POST /file/punch {ino, start, len}` | Write on the file |
//! | `POST /file/relocate {ino, log, moves}` | Write on file and log |
//! | `GET /flog/{log}/usage` | Read on the log |
//! | `GET /flog/{log}/live/{epoch}` | Read on the log |

use crate::access::Access::{Read, Write};
use crate::fs::{FExt, FMove, LiveRun, Op, ALLOCATE};
use crate::tenancy::fs_root;
use crate::{Caller, MetaError, MetaService, Mutated};
use axum::extract::{Path, State};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FlogCreateReq {
    #[serde(default)]
    pub fs: u32,
    /// An encrypted log (`LEVEL_FILE_CRYPT`).
    #[serde(default)]
    pub crypt: Option<crate::fs::VolCrypt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileWriteReq {
    pub ino: u64,
    pub log: u64,
    pub exts: Vec<(u64, FExt)>,
    #[serde(default)]
    pub size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FilePunchReq {
    pub ino: u64,
    pub start: u64,
    pub len: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileRelocateReq {
    pub ino: u64,
    pub log: u64,
    pub moves: Vec<FMove>,
}

impl MetaService {
    /// A new file log in filesystem `fs`, with the filesystem's layout.
    pub async fn flog_create(&self, fs: u32, crypt: Option<crate::fs::VolCrypt>) -> Result<Mutated, MetaError> {
        let layout = self.fs_layout(fs_root(fs)).await;
        self.mutate(move |_| Op::FlogCreate { ino: ALLOCATE, layout, fs, crypt }).await
    }

    pub async fn flogs(&self, fs: u32) -> Result<Vec<u64>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.flogs().into_iter().filter(|&l| crate::tenancy::fs_of(l) == fs).collect())
    }

    pub async fn file_map(&self, ino: u64) -> Result<Vec<(u64, FExt)>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.file_map(ino)?)
    }

    pub async fn file_write(&self, r: FileWriteReq) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::FileWrite { ino: r.ino, log: r.log, exts: r.exts, size: r.size, now }).await
    }

    pub async fn file_punch(&self, r: FilePunchReq) -> Result<Mutated, MetaError> {
        self.mutate(|now| Op::FilePunch { ino: r.ino, start: r.start, len: r.len, now }).await
    }

    pub async fn file_relocate(&self, r: FileRelocateReq) -> Result<Mutated, MetaError> {
        self.mutate(|_| Op::FileRelocate { ino: r.ino, log: r.log, moves: r.moves }).await
    }

    pub async fn flog_usage(&self, log: u64) -> Result<Vec<(u64, u64)>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.flog_usage(log))
    }

    pub async fn flog_live(&self, log: u64, epoch: u64) -> Result<Vec<LiveRun>, MetaError> {
        self.check_read()?;
        Ok(self.fs.lock().await.flog_live(log, epoch))
    }
}

type Svc = State<Arc<MetaService>>;

pub(crate) fn routes() -> Router<Arc<MetaService>> {
    Router::new()
        .route(
            "/flog/create",
            post(|State(s): Svc, c: Caller, Json(r): Json<FlogCreateReq>| async move {
                s.allow(&c, Write(fs_root(r.fs))).await?;
                s.flog_create(r.fs, r.crypt).await.map(Json)
            }),
        )
        .route(
            "/flogs/{fs}",
            get(|State(s): Svc, c: Caller, Path(fs): Path<u32>| async move {
                s.allow(&c, Read(fs_root(fs))).await?;
                s.flogs(fs).await.map(Json)
            }),
        )
        .route(
            "/fmap/{ino}",
            get(|State(s): Svc, c: Caller, Path(ino): Path<u64>| async move {
                s.allow(&c, Read(ino)).await?;
                s.file_map(ino).await.map(Json)
            }),
        )
        .route(
            "/file/write",
            post(|State(s): Svc, c: Caller, Json(r): Json<FileWriteReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                s.allow(&c, Write(r.log)).await?;
                s.file_write(r).await.map(Json)
            }),
        )
        .route(
            "/file/punch",
            post(|State(s): Svc, c: Caller, Json(r): Json<FilePunchReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                s.file_punch(r).await.map(Json)
            }),
        )
        .route(
            "/file/relocate",
            post(|State(s): Svc, c: Caller, Json(r): Json<FileRelocateReq>| async move {
                s.allow(&c, Write(r.ino)).await?;
                s.allow(&c, Write(r.log)).await?;
                s.file_relocate(r).await.map(Json)
            }),
        )
        .route(
            "/flog/{log}/usage",
            get(|State(s): Svc, c: Caller, Path(log): Path<u64>| async move {
                s.allow(&c, Read(log)).await?;
                s.flog_usage(log).await.map(Json)
            }),
        )
        .route(
            "/flog/{log}/live/{epoch}",
            get(|State(s): Svc, c: Caller, Path((log, epoch)): Path<(u64, u64)>| async move {
                s.allow(&c, Read(log)).await?;
                s.flog_live(log, epoch).await.map(Json)
            }),
        )
}
