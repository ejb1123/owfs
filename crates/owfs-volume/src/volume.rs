//! Volume management. A volume is a fixed-size, sparse owfs file under the
//! reserved directory `/.volumes`, so it gets erasure coding, placement and
//! journaled metadata for free.

use owfs_client::meta::{data_client, MetaClient};
use owfs_client::{Client, ClientError};
use owfs_meta::fs::{FsError, Inode, NodeState, SnapshotInfo, ROOT};
use owfs_meta::{CloneReq, ClusterConfig, SetAttrReq};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const VOLUME_DIR: &str = ".volumes";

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
        e => VolumeError::Client(e),
    }
}

impl Volumes {
    pub async fn connect(meta_url: &str) -> Result<Self, VolumeError> {
        let meta = MetaClient::new(meta_url)?;
        let cfg = meta.config().await?;
        let data = data_client(&cfg)?;
        Ok(Self { meta, data })
    }

    pub fn data(&self) -> &Client {
        &self.data
    }

    pub fn meta(&self) -> &MetaClient {
        &self.meta
    }

    async fn dir(&self) -> Result<u64, VolumeError> {
        match self.meta.lookup(ROOT, VOLUME_DIR).await {
            Ok(i) => Ok(i.ino),
            Err(ClientError::Fs(FsError::NotFound)) => match self.meta.mkdir(ROOT, VOLUME_DIR, 0o700).await {
                Ok(m) => Ok(m.inode.unwrap().ino),
                // Someone else created it concurrently.
                Err(ClientError::Fs(FsError::Exists)) => Ok(self.meta.lookup(ROOT, VOLUME_DIR).await?.ino),
                Err(e) => Err(e.into()),
            },
            Err(e) => Err(e.into()),
        }
    }

    pub async fn get(&self, name: &str) -> Result<Inode, VolumeError> {
        check_name(name)?;
        let dir = self.dir().await?;
        self.meta.lookup(dir, name).await.map_err(|e| map_err(name, e))
    }

    pub async fn info(&self, name: &str) -> Result<VolumeInfo, VolumeError> {
        let i = self.get(name).await?;
        let names = self.names().await?;
        Ok(info_of(name, &i, &names))
    }

    /// ino -> volume name, for resolving clone origins.
    async fn names(&self) -> Result<std::collections::HashMap<u64, String>, VolumeError> {
        let dir = self.dir().await?;
        Ok(self.meta.readdir(dir).await?.into_iter().map(|e| (e.ino, e.name)).collect())
    }

    /// Create a sparse volume: no space is used until blocks are written.
    pub async fn create(&self, name: &str, size: u64) -> Result<VolumeInfo, VolumeError> {
        self.create_with(name, size, VolumeLayout::Stripes).await
    }

    /// Create a sparse volume with the given data layout.
    pub async fn create_with(&self, name: &str, size: u64, layout: VolumeLayout) -> Result<VolumeInfo, VolumeError> {
        self.create_opts(name, size, layout, false).await
    }

    /// `create_with`, optionally encrypted at rest (a fresh volume key,
    /// wrapped by this host's key provider, `OWFS_KMS`).
    pub async fn create_opts(&self, name: &str, size: u64, layout: VolumeLayout, encrypt: bool) -> Result<VolumeInfo, VolumeError> {
        check_name(name)?;
        if encrypt {
            owfs_client::crypt::kms()?; // fail before creating anything
        }
        if size == 0 {
            return Err(VolumeError::Invalid("size must be > 0".into()));
        }
        let dir = self.dir().await?;
        let ino = self.meta.create(dir, name, 0o600).await.map_err(|e| map_err(name, e))?.inode.unwrap().ino;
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
                let crypt = owfs_client::crypt::new_crypt_with(owfs_client::crypt::kms()?, ino).await?;
                self.meta.set_volume_keys(ino, vec![], crypt).await
            };
            match keys.await {
                Ok(m) => key_gens = m.inode.and_then(|i| i.crypt).map(|c| c.gens()).unwrap_or_default(),
                Err(e) => {
                    let _ = self.meta.unlink(dir, name).await;
                    return Err(match e {
                        ClientError::Fs(FsError::NotSupported) if layout == VolumeLayout::Segments => {
                            VolumeError::Invalid("encrypted segment volumes aren't supported yet: use --layout stripes".into())
                        }
                        ClientError::Fs(FsError::NotSupported) => VolumeError::Invalid(
                            "encryption needs a newer cluster feature level: upgrade every metadata server, then `owfsctl cluster upgrade`".into(),
                        ),
                        e => e.into(),
                    });
                }
            }
        }
        self.meta.setattr(SetAttrReq { ino, size: Some(size), ..Default::default() }).await?;
        Ok(VolumeInfo { name: name.into(), size, ino, origin: None, layout, key_gens })
    }

    /// Key rotation for an encrypted volume. `kek_only`: re-wrap its keys
    /// with the key provider's current master key (nothing else changes).
    /// Otherwise: add a key generation; writers pick it up when they next
    /// load the volume and encrypt new data with it, while older data stays
    /// readable with the older generations.
    pub async fn rekey(&self, name: &str, kek_only: bool) -> Result<VolumeInfo, VolumeError> {
        let i = self.get(name).await?;
        let Some(c) = &i.crypt else { return Err(VolumeError::Invalid(format!("volume {name:?} is not encrypted"))) };
        let kms = owfs_client::crypt::kms()?;
        let new = if kek_only {
            owfs_client::crypt::rewrap_with(kms, i.ino, c).await?
        } else {
            owfs_client::crypt::add_generation_with(kms, i.ino, c).await?
        };
        // Conditional on the generations we read: a concurrent rekey makes
        // this fail with ESTALE instead of being overwritten.
        let m = self.meta.set_volume_keys(i.ino, c.gens(), new).await?;
        let names = self.names().await?;
        Ok(info_of(name, &m.inode.unwrap_or(i), &names))
    }

    pub async fn delete(&self, name: &str) -> Result<(), VolumeError> {
        check_name(name)?;
        let dir = self.dir().await?;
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
        self.meta.snapshot(i.ino, snap).await.map_err(|e| map_err(&what, e))?;
        Ok(())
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

    /// Revert the volume to a snapshot. The volume must not be in use.
    pub async fn rollback(&self, name: &str, snap: &str) -> Result<(), VolumeError> {
        let i = self.get(name).await?;
        let what = format!("{name}@{snap}");
        if i.seg.is_some() {
            return self.as_seg_writer(i.ino, |mut v| async move { v.rollback(snap).await }).await.map_err(|e| map_err(&what, e));
        }
        let m = self.meta.rollback(i.ino, snap).await.map_err(|e| map_err(&what, e))?;
        self.data.delete_freed(&m.freed).await?;
        Ok(())
    }

    /// Run `f` as a segment volume's writer: take the write lease (a
    /// running writer is asked to hand over and does so within a tick),
    /// replay, run, release.
    async fn as_seg_writer<F, Fut>(&self, ino: u64, f: F) -> Result<(), ClientError>
    where
        F: FnOnce(owfs_client::seglog::SegVolume) -> Fut,
        Fut: std::future::Future<Output = Result<(), ClientError>>,
    {
        let host = std::fs::read_to_string("/proc/sys/kernel/hostname").map(|h| h.trim().to_string()).unwrap_or_else(|_| "host".into());
        let holder = format!("{host}:{}:admin", std::process::id());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        loop {
            match self.meta.lease_acquire(ino, &holder, false).await {
                Ok(_) => break,
                Err(ClientError::Fs(FsError::Busy)) if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
                Err(e) => return Err(e),
            }
        }
        let result = async {
            let mut v = owfs_client::seglog::SegVolume::open(self.meta.clone(), self.data.clone(), ino).await?;
            v.reload(true).await?;
            f(v).await
        }
        .await;
        let _ = self.meta.lease_release(ino, &holder).await;
        result
    }

    pub async fn snapshots(&self, name: &str) -> Result<Vec<SnapshotInfo>, VolumeError> {
        let i = self.get(name).await?;
        Ok(self.meta.snapshots(i.ino).await?)
    }

    /// Instant linked clone of `src@snap` as volume `dst`.
    pub async fn clone_volume(&self, src: &str, snap: &str, dst: &str) -> Result<VolumeInfo, VolumeError> {
        check_name(dst)?;
        let s = self.get(src).await?;
        let dir = self.dir().await?;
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

    pub async fn rename(&self, from: &str, to: &str) -> Result<(), VolumeError> {
        check_name(from)?;
        check_name(to)?;
        let dir = self.dir().await?;
        if self.meta.lookup(dir, to).await.is_ok() {
            return Err(VolumeError::Exists(to.into()));
        }
        self.meta.rename(dir, from, dir, to).await.map_err(|e| map_err(from, e))?;
        Ok(())
    }

    /// Grow a volume. Shrinking is refused: it would discard data a guest may
    /// still be using, and hypervisors only ever grow disks.
    pub async fn resize(&self, name: &str, size: u64) -> Result<VolumeInfo, VolumeError> {
        let i = self.get(name).await?;
        if size < i.size {
            return Err(VolumeError::Invalid(format!("shrinking {name} from {} to {size} is not supported", i.size)));
        }
        self.meta.setattr(SetAttrReq { ino: i.ino, size: Some(size), ..Default::default() }).await?;
        let names = self.names().await?;
        Ok(VolumeInfo { size, ..info_of(name, &i, &names) })
    }

    /// Capacity across chunk servers, scaled to user bytes by the EC ratio.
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
    }
}
