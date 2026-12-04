//! Volume management. A volume is a fixed-size, sparse owfs file under the
//! reserved directory `.volumes` of a filesystem's root, so it gets erasure
//! coding, placement and journaled metadata for free.
//!
//! Volumes live in a filesystem (docs/design-tenancy.md): `Volumes` works
//! in one (`$OWFS_FS`, else "default"), and any volume name may be written
//! `fs/vol` (or `tenant/fs/vol` with the cluster token) to name a volume in
//! another filesystem.

use owfs_client::meta::{data_client, MetaClient};
use owfs_client::{Client, ClientError};
use owfs_meta::fs::{FsError, Inode, NodeState, SnapshotInfo, ROOT};
use owfs_meta::{CloneReq, ClusterConfig, SetAttrReq};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const VOLUME_DIR: &str = ".volumes";

/// Extended attribute marking a write-through volume (W11): its sessions
/// treat every write as FUA, durable before it's acknowledged.
pub const WRITE_THROUGH_XATTR: &str = "trusted.owfs.write_through";

/// Whether a volume's inode is marked write-through.
pub fn is_write_through(i: &Inode) -> bool {
    i.posix.xattrs.get(WRITE_THROUGH_XATTR).is_some_and(|v| v.0 == b"1")
}

/// Environment variable naming the filesystem `Volumes::connect` uses.
pub const FS_ENV: &str = "OWFS_FS";

#[derive(Debug, Error)]
pub enum VolumeError {
    #[error("invalid volume name {0:?} (use letters, digits, '.', '_', '-')")]
    BadName(String),
    #[error("volume {0:?} not found")]
    NotFound(String),
    #[error("volume {0:?} already exists")]
    Exists(String),
    #[error("{0}")]
    Invalid(String),
    #[error("filesystem {0:?} not found")]
    NoFilesystem(String),
    #[error("volume quota exceeded in filesystem or tenant (owfsctl fs usage)")]
    Quota,
    #[error(transparent)]
    Client(#[from] ClientError),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeInfo {
    pub name: String,
    pub size: u64,
    pub ino: u64,
    /// Linked clone: the volume and snapshot it was cloned from (volume is
    /// None if the origin has since been deleted; the clone is unaffected).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<VolumeOrigin>,
    /// How the data is laid out.
    #[serde(default)]
    pub layout: VolumeLayout,
    /// Encrypted at rest: its key generations (empty = not encrypted).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub key_gens: Vec<u8>,
    /// Erasure coding, e.g. "16+2" (absent from older servers' answers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ec: Option<String>,
    /// Shard (chunk) size in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_size: Option<u32>,
    /// Data reduction of a segment volume (absent = off).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reduce: Option<owfs_meta::fs::Reduce>,
    /// Every write is durable before it's acknowledged (no volatile cache).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub write_through: bool,
}

/// How to create a volume.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct VolumeOptions {
    pub layout: VolumeLayout,
    /// Erasure-coding layout of its own (e.g. 16+2; chunk size 0 = the
    /// cluster's). None: the cluster default. Needs cluster feature level
    /// `LEVEL_FILE_LAYOUT` unless it equals the default.
    pub ec: Option<owfs_meta::fs::Layout>,
    /// Encrypt at rest (a new per-volume key wrapped by this host's key
    /// provider, `OWFS_KMS`; see docs/design-security.md).
    pub encrypt: bool,
}

/// Data layout of a volume.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VolumeLayout {
    /// Copy-on-write stripes with a write-ahead log (the default).
    #[default]
    Stripes,
    /// Segment log: 4 KiB redirect-on-write (needs cluster feature level 3;
    /// no snapshots, clones or shrinking yet).
    Segments,
}

impl std::str::FromStr for VolumeLayout {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "stripes" => Ok(Self::Stripes),
            "segments" => Ok(Self::Segments),
            _ => Err(format!("unknown layout {s:?} (stripes, segments)")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeOrigin {
    pub volume: Option<String>,
    pub snapshot: String,
}

/// Cluster capacity, in bytes of *user data* (EC overhead already removed).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Capacity {
    pub total: u64,
    pub used: u64,
    pub available: u64,
    pub nodes_up: usize,
    pub nodes_total: usize,
}

#[derive(Clone)]
pub struct Volumes {
    meta: MetaClient,
    data: Client,
    /// Root directory of the filesystem bare volume names refer to.
    root: u64,
}

fn check_name(name: &str) -> Result<(), VolumeError> {
    let ok = !name.is_empty()
        && name.len() <= 200
        && !name.starts_with('.')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(VolumeError::BadName(name.into()))
    }
}

fn map_err(name: &str, e: ClientError) -> VolumeError {
    match e {
        ClientError::Fs(FsError::NotFound) => VolumeError::NotFound(name.into()),
        ClientError::Fs(FsError::Exists) => VolumeError::Exists(name.into()),
        ClientError::Fs(FsError::QuotaExceeded) => VolumeError::Quota,
        ClientError::Fs(FsError::CrossDevice) => VolumeError::Invalid(format!("{name}: volumes can't move or clone between filesystems")),
        e => VolumeError::Client(e),
    }
}

impl Volumes {
    /// Connect, working in filesystem `$OWFS_FS` (default: "default").
    pub async fn connect(meta_url: &str) -> Result<Self, VolumeError> {
        let fs = std::env::var(FS_ENV).ok().filter(|f| !f.is_empty());
        Self::connect_fs(meta_url, fs.as_deref()).await
    }

    /// Connect, working in filesystem `fs` (`name` or `tenant/name`;
    /// None = the default filesystem).
    pub async fn connect_fs(meta_url: &str, fs: Option<&str>) -> Result<Self, VolumeError> {
        let meta = MetaClient::new(meta_url)?;
        let cfg = meta.config().await?;
        let data = data_client(&cfg)?;
        if owfs_client::meta::tenant_token_configured() {
            // Chunk servers take tenants' capabilities, not their tokens.
            data.set_wire_token_source(meta.capability_source().await?);
        }
        let v = Self { meta, data, root: ROOT };
        match fs {
            None => Ok(v),
            Some(f) => {
                let root = v.fs_root(f).await?;
                Ok(Self { root, ..v })
            }
        }
    }

    /// The same cluster, working in filesystem `fs`.
    pub async fn in_fs(&self, fs: &str) -> Result<Self, VolumeError> {
        Ok(Self { root: self.fs_root(fs).await?, ..self.clone() })
    }

    /// Root directory inode of the filesystem this works in.
    pub fn root(&self) -> u64 {
        self.root
    }

    async fn fs_root(&self, spec: &str) -> Result<u64, VolumeError> {
        if spec == owfs_meta::tenancy::DEFAULT_NAME {
            return Ok(ROOT);
        }
        match self.meta.filesystem_by_name(spec).await {
            Ok(f) => Ok(f.root),
            Err(ClientError::Fs(FsError::NotFound)) => Err(VolumeError::NoFilesystem(spec.into())),
            Err(e) => Err(e.into()),
        }
    }

    /// Split `[tenant/]fs/vol` into the volume directory to use and the
    /// bare volume name.
    async fn place<'a>(&self, name: &'a str) -> Result<(u64, &'a str), VolumeError> {
        let (root, vol) = match name.rsplit_once('/') {
            Some((fs, vol)) => {
                // `fs` or `tenant/fs`, each a tenancy object name: anything
                // else (`..`, empty parts) is a bad volume name, not a lookup.
                let ok = fs.split('/').count() <= 2 && fs.split('/').all(|p| owfs_meta::tenancy::check_object_name(p).is_ok());
                if !ok {
                    return Err(VolumeError::BadName(name.into()));
                }
                check_name(vol)?;
                (self.fs_root(fs).await?, vol)
            }
            None => (self.root, name),
        };
        check_name(vol)?;
        Ok((self.dir_in(root).await?, vol))
    }

    pub fn data(&self) -> &Client {
        &self.data
    }

    pub fn meta(&self) -> &MetaClient {
        &self.meta
    }

    async fn dir(&self) -> Result<u64, VolumeError> {
        self.dir_in(self.root).await
    }

    async fn dir_in(&self, root: u64) -> Result<u64, VolumeError> {
        match self.meta.lookup(root, VOLUME_DIR).await {
            Ok(i) => Ok(i.ino),
            Err(ClientError::Fs(FsError::NotFound)) => match self.meta.mkdir(root, VOLUME_DIR, 0o700).await {
                Ok(m) => Ok(m.inode.unwrap().ino),
                // Someone else created it concurrently.
                Err(ClientError::Fs(FsError::Exists)) => Ok(self.meta.lookup(root, VOLUME_DIR).await?.ino),
                Err(e) => Err(e.into()),
            },
            Err(e) => Err(e.into()),
        }
    }

    pub async fn get(&self, name: &str) -> Result<Inode, VolumeError> {
        let (dir, vol) = self.place(name).await?;
        self.meta.lookup(dir, vol).await.map_err(|e| map_err(name, e))
    }

    pub async fn info(&self, name: &str) -> Result<VolumeInfo, VolumeError> {
        let i = self.get(name).await?;
        let (dir, vol) = self.place(name).await?;
        let names = self.names(dir).await?;
        Ok(info_of(vol, &i, &names))
    }

    /// ino -> volume name in volume directory `dir`, for clone origins.
    async fn names(&self, dir: u64) -> Result<std::collections::HashMap<u64, String>, VolumeError> {
        Ok(self.meta.readdir(dir).await?.into_iter().map(|e| (e.ino, e.name)).collect())
    }

    /// Create a sparse volume: no space is used until blocks are written.
    /// Its layout is the filesystem's default volume layout.
    pub async fn create(&self, name: &str, size: u64) -> Result<VolumeInfo, VolumeError> {
        let (dir, _) = self.place(name).await?;
        let layout = match self.meta.filesystem(owfs_meta::tenancy::fs_of(dir)).await {
            Ok(f) if f.fs.volume_layout == owfs_meta::tenancy::VolumeLayout::Segments => VolumeLayout::Segments,
            _ => VolumeLayout::Stripes, // also: a server from before filesystems
        };
        self.create_with(name, size, layout).await
    }

    /// Create a sparse volume with the given data layout.
    pub async fn create_with(&self, full: &str, size: u64, layout: VolumeLayout) -> Result<VolumeInfo, VolumeError> {
        self.create_opts(full, size, VolumeOptions { layout, ..Default::default() }).await
    }

    /// The data layout a new volume `full` gets by default: its
    /// filesystem's volume layout (stripes on a server from before
    /// filesystems).
    pub async fn default_volume_layout(&self, full: &str) -> Result<VolumeLayout, VolumeError> {
        let (dir, _) = self.place(full).await?;
        Ok(match self.meta.filesystem(owfs_meta::tenancy::fs_of(dir)).await {
            Ok(f) if f.fs.volume_layout == owfs_meta::tenancy::VolumeLayout::Segments => VolumeLayout::Segments,
            _ => VolumeLayout::Stripes,
        })
    }

    /// Create a sparse volume with the given data layout and erasure coding
    /// (`opts.ec` None: the filesystem's default, else the cluster's).
    pub async fn create_opts(&self, full: &str, size: u64, opts: VolumeOptions) -> Result<VolumeInfo, VolumeError> {
        let layout = opts.layout;
        let (dir, name) = self.place(full).await?;
        // A filesystem with keys (W9) wraps its volumes' keys; with
        // `encrypt_new` every new volume in it is encrypted.
        let fs_id = owfs_meta::tenancy::fs_of(dir);
        let fs_crypt = match self.meta.filesystem(fs_id).await {
            Ok(f) => f.fs.crypt,
            Err(_) => None, // a server from before filesystem keys
        };
        let encrypt = opts.encrypt || fs_crypt.as_ref().is_some_and(|c| c.encrypt_new);
        if encrypt {
            owfs_client::crypt::kms()?; // fail before creating anything
        }
        if size == 0 {
            return Err(VolumeError::Invalid("size must be > 0".into()));
        }
        let created = match opts.ec {
            None => self.meta.create(dir, name, 0o600).await,
            Some(ec) => self.meta.create_with_layout(dir, name, 0o600, ec).await,
        };
        let created = created.map_err(|e| map_err(name, e))?.inode.unwrap();
        let ino = created.ino;
        if layout == VolumeLayout::Segments {
            if let Err(e) = self.meta.seg_init(ino).await {
                let _ = self.meta.unlink(dir, name).await;
                return Err(match e {
                    ClientError::Fs(FsError::NotSupported) => VolumeError::Invalid(
                        "segment volumes need cluster feature level 3: upgrade every metadata server, then `owfsctl cluster upgrade`".into(),
                    ),
                    e => e.into(),
                });
            }
        }
        let mut key_gens = Vec::new();
        if encrypt {
            // Before the size is set or anything written: an encrypted volume
            // never holds plaintext. On failure nothing is left behind.
            let keys = async {
                let kms = owfs_client::crypt::kms()?;
                let crypt = match &fs_crypt {
                    Some(fc) => owfs_client::crypt::new_crypt_in_fs(kms, &self.meta, fs_id, fc, ino).await?,
                    None => owfs_client::crypt::new_crypt_with(kms, ino).await?,
                };
                self.meta.set_volume_keys(ino, vec![], crypt).await
            };
            match keys.await {
                Ok(m) => key_gens = m.inode.and_then(|i| i.crypt).map(|c| c.gens()).unwrap_or_default(),
                Err(e) => {
                    let _ = self.meta.unlink(dir, name).await;
                    return Err(match e {
                        ClientError::Fs(FsError::NotSupported) if layout == VolumeLayout::Segments => {
                            VolumeError::Invalid("this metadata server can't encrypt segment volumes: upgrade it, or use --layout stripes".into())
                        }
                        ClientError::Fs(FsError::NotSupported) => VolumeError::Invalid(
                            "encryption needs a newer cluster feature level: upgrade every metadata server, then `owfsctl cluster upgrade`".into(),
                        ),
                        e => map_err(full, e),
                    });
                }
            }
        }
        if let Err(e) = self.meta.setattr(SetAttrReq { ino, size: Some(size), ..Default::default() }).await {
            // Over quota (or anything else): don't leave an empty volume.
            let _ = self.meta.unlink(dir, name).await;
            return Err(map_err(full, e));
        }
        let (ec, chunk_size) = ec_of(&created);
        Ok(VolumeInfo { name: name.into(), size, ino, origin: None, layout, ec, chunk_size, reduce: None, key_gens, write_through: false })
    }

    /// Key rotation for an encrypted volume. `kek_only`: re-wrap its keys
    /// with the key provider's current master key (nothing else changes).
    /// Otherwise: add a key generation; writers pick it up when they next
    /// load the volume and encrypt new data with it, while older data stays
    /// readable with the older generations.
    pub async fn rekey(&self, full: &str, kek_only: bool) -> Result<VolumeInfo, VolumeError> {
        let i = self.get(full).await?;
        let Some(c) = &i.crypt else { return Err(VolumeError::Invalid(format!("volume {full:?} is not encrypted"))) };
        let new = owfs_client::crypt::rotate(&self.meta, i.ino, c, kek_only).await?;
        // Conditional on the generations we read: a concurrent rekey makes
        // this fail with ESTALE instead of being overwritten.
        let m = self.meta.set_volume_keys(i.ino, c.gens(), new).await?;
        let (dir, vol) = self.place(full).await?;
        let names = self.names(dir).await?;
        Ok(info_of(vol, &m.inode.unwrap_or(i), &names))
    }

    /// Set a segment volume's data reduction (compression, zero blocks,
    /// dedup) for new writes. A writer attached now picks it up when it
    /// next reloads (lease handover, migration, `SIGHUP` to `owfs-ublk`).
    /// Make a volume write-through (every write durable before its ack) or
    /// write-back (the default: durable at flush/FUA, like a disk with a
    /// volatile cache). Sessions read it when they open the volume. Stored
    /// as an extended attribute, so it needs cluster level `LEVEL_POSIX`.
    pub async fn set_write_through(&self, name: &str, on: bool) -> Result<(), VolumeError> {
        use owfs_meta::posix_api::PosixReq;
        let i = self.get(name).await?;
        let req = if on {
            PosixReq::SetXattr {
                ino: i.ino,
                name: WRITE_THROUGH_XATTR.into(),
                value: owfs_meta::fs::Xattr(b"1".to_vec()),
                mode: owfs_meta::fs::XattrMode::Any,
            }
        } else {
            PosixReq::RemoveXattr { ino: i.ino, name: WRITE_THROUGH_XATTR.into() }
        };
        match self.meta.posix(req).await {
            Ok(_) | Err(ClientError::Fs(FsError::NoData)) => Ok(()),
            Err(ClientError::Fs(FsError::NotSupported)) => Err(VolumeError::Invalid(
                "write-through volumes need a newer cluster feature level: upgrade every metadata server and client, then `owfsctl cluster upgrade` (or set OWFS_WRITE_THROUGH=1 for owfs-nbd/owfs-ublk)".into(),
            )),
            Err(e) => Err(map_err(name, e)),
        }
    }

    pub async fn set_reduce(&self, name: &str, reduce: owfs_meta::fs::Reduce) -> Result<(), VolumeError> {
        let i = self.get(name).await?;
        if i.seg.is_none() {
            return Err(VolumeError::Invalid(format!("volume {name:?}: data reduction needs a segment volume (--layout segments)")));
        }
        self.meta.seg_set_reduce(i.ino, reduce).await.map_err(|e| match e {
            ClientError::Fs(FsError::NotSupported) => VolumeError::Invalid(
                "data reduction needs a newer cluster feature level: upgrade every metadata server and client, then `owfsctl cluster upgrade`".into(),
            ),
            ClientError::Fs(FsError::Invalid) => VolumeError::Invalid("invalid reduction setting (unit 1-16, zstd level 1-19)".into()),
            e => map_err(name, e),
        })?;
        Ok(())
    }

    pub async fn delete(&self, full: &str) -> Result<(), VolumeError> {
        let (dir, name) = self.place(full).await?;
        let m = self.meta.unlink(dir, name).await.map_err(|e| match e {
            ClientError::Fs(FsError::Busy) => {
                VolumeError::Invalid(format!("volume {name:?} has linked clones of its snapshots; delete those first"))
            }
            e => map_err(name, e),
        })?;
        self.data.delete_freed(&m.freed).await?;
        Ok(())
    }

    pub async fn list(&self) -> Result<Vec<VolumeInfo>, VolumeError> {
        let dir = self.dir().await?;
        let entries = self.meta.readdir(dir).await?;
        let names: std::collections::HashMap<u64, String> = entries.iter().map(|e| (e.ino, e.name.clone())).collect();
        let mut out = Vec::new();
        for e in entries {
            let i = self.meta.inode(e.ino).await?;
            out.push(info_of(&e.name, &i, &names));
        }
        Ok(out)
    }

    // ------------------------------------------------------- snapshots

    /// Instant, space-free snapshot (copy-on-write). For a segment volume
    /// this briefly becomes the writer (asking a running one to hand over,
    /// as live migration does), so a VM's writes pause for a few seconds.
    pub async fn snapshot(&self, name: &str, snap: &str) -> Result<(), VolumeError> {
        let i = self.get(name).await?;
        let what = format!("{name}@{snap}");
        if i.seg.is_some() {
            return self.as_seg_writer(i.ino, |mut v| async move { v.snapshot(snap).await }).await.map_err(|e| map_err(&what, e));
        }
        // A writer's last flush may be durable only in its write-ahead log,
        // which a snapshot (a copy of the stripe map) doesn't see: become the
        // writer, which folds the log into stripes, then snapshot.
        let meta = self.meta.clone();
        let ino = i.ino;
        self.as_stripe_writer(ino, |_| async move { meta.snapshot(ino, snap).await.map(|_| ()) }).await.map_err(|e| map_err(&what, e))
    }

    pub async fn delete_snapshot(&self, name: &str, snap: &str) -> Result<(), VolumeError> {
        let i = self.get(name).await?;
        if i.seg.is_some() {
            // Its blocks are reclaimed by the writer's cleaner.
            return self.meta.seg_snapshot_delete(i.ino, snap).await.map_err(|e| match e {
                ClientError::Fs(FsError::Busy) => {
                    VolumeError::Invalid(format!("snapshot {name}@{snap} has linked clones; delete those first"))
                }
                e => map_err(&format!("{name}@{snap}"), e),
            });
        }
        let m = self.meta.delete_snapshot(i.ino, snap).await.map_err(|e| map_err(&format!("{name}@{snap}"), e))?;
        self.data.delete_freed(&m.freed).await?;
        Ok(())
    }

    /// Revert the volume to a snapshot. The volume must not be in use (a
    /// running writer is made to hand over, and then reads the old contents).
    pub async fn rollback(&self, name: &str, snap: &str) -> Result<(), VolumeError> {
        let i = self.get(name).await?;
        let what = format!("{name}@{snap}");
        if i.seg.is_some() {
            return self.as_seg_writer(i.ino, |mut v| async move { v.rollback(snap).await }).await.map_err(|e| map_err(&what, e));
        }
        // Fold any write-ahead log into stripes first: records left over
        // from before the rollback would otherwise be replayed by the next
        // writer on top of the restored contents.
        let (meta, data) = (self.meta.clone(), self.data.clone());
        let ino = i.ino;
        self.as_stripe_writer(ino, |_| async move {
            let m = meta.rollback(ino, snap).await?;
            data.delete_freed(&m.freed).await
        })
        .await
        .map_err(|e| map_err(&what, e))
    }

    /// Run `f` as a segment volume's writer: take the write lease (a
    /// running writer is asked to hand over and does so within a tick),
    /// replay, run, release.
    async fn as_seg_writer<F, Fut>(&self, ino: u64, f: F) -> Result<(), ClientError>
    where
        F: FnOnce(owfs_client::seglog::SegVolume) -> Fut,
        Fut: std::future::Future<Output = Result<(), ClientError>>,
    {
        self.as_writer(ino, |_| async move {
            let mut v = owfs_client::seglog::SegVolume::open(self.meta.clone(), self.data.clone(), ino).await?;
            v.reload(true).await?;
            f(v).await
        })
        .await
    }

    /// Run `f` as a stripe volume's writer: take the write lease (a running
    /// writer hands over, writing everything back), fold any write-ahead log
    /// left behind into stripes, run, release.
    async fn as_stripe_writer<F, Fut>(&self, ino: u64, f: F) -> Result<(), ClientError>
    where
        F: FnOnce(owfs_client::cache::StripeCache) -> Fut,
        Fut: std::future::Future<Output = Result<(), ClientError>>,
    {
        self.as_writer(ino, |gen| async move {
            let mut c = owfs_client::cache::StripeCache::open(self.meta.clone(), self.data.clone(), ino, false, 64).await?;
            c.set_fence(gen);
            c.reload(true).await?;
            f(c).await
        })
        .await
    }

    /// Hold `ino`'s write lease around `f` (given the lease generation).
    async fn as_writer<F, Fut>(&self, ino: u64, f: F) -> Result<(), ClientError>
    where
        F: FnOnce(Option<u64>) -> Fut,
        Fut: std::future::Future<Output = Result<(), ClientError>>,
    {
        let host = std::fs::read_to_string("/proc/sys/kernel/hostname").map(|h| h.trim().to_string()).unwrap_or_else(|_| "host".into());
        let holder = format!("{host}:{}:admin", std::process::id());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let gen = loop {
            match self.meta.lease_acquire(ino, &holder, false).await {
                Ok(r) => break r.gen,
                Err(ClientError::Fs(FsError::Busy)) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
                Err(e) => return Err(e),
            }
        };
        let result = f(gen).await;
        let _ = self.meta.lease_release(ino, &holder).await;
        result
    }

    pub async fn snapshots(&self, name: &str) -> Result<Vec<SnapshotInfo>, VolumeError> {
        let i = self.get(name).await?;
        Ok(self.meta.snapshots(i.ino).await?)
    }

    /// Instant linked clone of `src@snap` as volume `dst` (same filesystem).
    pub async fn clone_volume(&self, src: &str, snap: &str, full_dst: &str) -> Result<VolumeInfo, VolumeError> {
        let s = self.get(src).await?;
        let (dir, dst) = self.place(full_dst).await?;
        let req = CloneReq { src: s.ino, snapshot: snap.into(), parent: dir, name: dst.into(), mode: 0o600 };
        let m = self.meta.clone_file(req).await.map_err(|e| match e {
            ClientError::Fs(FsError::NotFound) => VolumeError::NotFound(format!("{src}@{snap}")),
            ClientError::Fs(FsError::NotSupported) if s.seg.is_some() => VolumeError::Invalid(
                "linked clones of segment volumes need cluster feature level 4 (owfsctl cluster upgrade)".into(),
            ),
            e => map_err(dst, e),
        })?;
        let i = m.inode.unwrap();
        Ok(info_of(dst, &i, &[(s.ino, src.to_string())].into()))
    }

    pub async fn rename(&self, full_from: &str, full_to: &str) -> Result<(), VolumeError> {
        let (dir, from) = self.place(full_from).await?;
        let (to_dir, to) = self.place(full_to).await?;
        if self.meta.lookup(to_dir, to).await.is_ok() {
            return Err(VolumeError::Exists(full_to.into()));
        }
        self.meta.rename(dir, from, to_dir, to).await.map_err(|e| map_err(full_from, e))?;
        Ok(())
    }

    /// Grow a volume. Shrinking is refused: it would discard data a guest may
    /// still be using, and hypervisors only ever grow disks.
    pub async fn resize(&self, name: &str, size: u64) -> Result<VolumeInfo, VolumeError> {
        let i = self.get(name).await?;
        if size < i.size {
            return Err(VolumeError::Invalid(format!("shrinking {name} from {} to {size} is not supported", i.size)));
        }
        self.meta.setattr(SetAttrReq { ino: i.ino, size: Some(size), ..Default::default() }).await.map_err(|e| map_err(name, e))?;
        let (dir, vol) = self.place(name).await?;
        let names = self.names(dir).await?;
        Ok(VolumeInfo { size, ..info_of(vol, &i, &names) })
    }

    /// Capacity across chunk servers, scaled to user bytes by the default
    /// layout's EC ratio (volumes with a layout of their own use more or
    /// less raw space per byte; this is an estimate).
    pub async fn capacity(&self) -> Result<Capacity, VolumeError> {
        #[derive(Deserialize)]
        struct Usage {
            used_bytes: u64,
            total_bytes: u64,
        }
        let http = owfs_auth::http_builder().timeout(std::time::Duration::from_secs(3)).build().map_err(ClientError::from)?;
        let cfg: ClusterConfig = self.meta.config().await?;
        let members: Vec<_> = cfg.nodes.iter().filter(|n| n.state != NodeState::Out).collect();
        let (mut raw_total, mut raw_used, mut up) = (0u64, 0u64, 0usize);
        for n in &members {
            let r = http.get(format!("{}/usage", owfs_auth::url(n.url.trim_end_matches('/')))).send().await;
            if let Ok(u) = match r {
                Ok(r) => r.json::<Usage>().await,
                Err(e) => Err(e),
            } {
                raw_total += u.total_bytes;
                raw_used += u.used_bytes;
                up += 1;
            }
        }
        let l = cfg.layout;
        let scale = |b: u64| b / (l.data as u64 + l.parity as u64) * l.data as u64;
        let (total, used) = (scale(raw_total), scale(raw_used));
        Ok(Capacity { total, used, available: total.saturating_sub(used), nodes_up: up, nodes_total: members.len() })
    }
}

fn info_of(name: &str, i: &Inode, names: &std::collections::HashMap<u64, String>) -> VolumeInfo {
    VolumeInfo {
        name: name.into(),
        size: i.size,
        ino: i.ino,
        origin: i.origin.as_ref().map(|o| VolumeOrigin { volume: names.get(&o.ino).cloned(), snapshot: o.snapshot.clone() }),
        layout: if i.seg.is_some() { VolumeLayout::Segments } else { VolumeLayout::Stripes },
        key_gens: i.crypt.as_ref().map(|c| c.gens()).unwrap_or_default(),
        ec: ec_of(i).0,
        chunk_size: ec_of(i).1,
        reduce: i.seg.as_ref().map(|s| s.reduce).filter(|r| !r.is_off()),
        write_through: is_write_through(i),
    }
}

fn ec_of(i: &Inode) -> (Option<String>, Option<u32>) {
    (i.layout.map(|l| l.to_string()), i.layout.map(|l| l.chunk_size))
}
