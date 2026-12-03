//! The driver's bookkeeping, kept in the owfs namespace under `.csi` (in
//! the root of the filesystem the driver works in, next to `.volumes`) so
//! the controller is stateless and every record is replicated by Raft.
//! See docs/design-csi.md ("Bookkeeping in the namespace").
//!
//! Only existing metadata ops are used. "Create if absent, with a small
//! payload" is done with POSIX rename semantics: a directory holding one
//! entry (the payload is the entry's name) is built under `/.csi/tmp` and
//! renamed onto the target name. Rename onto a missing or empty directory
//! succeeds; onto a non-empty one it fails with ENOTEMPTY, atomically.

use owfs_client::meta::MetaClient;
use owfs_client::{Client, ClientError};
use owfs_meta::fs::{FsError, Inode};
use owfs_volume::volume::{Volumes, VOLUME_DIR};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const CSI_DIR: &str = ".csi";
const ATTACH: &str = "attach";
const SNAPSHOTS: &str = "snapshots";
const TRASH: &str = "trash";
const NODES: &str = "nodes";
const TMP: &str = "tmp";

/// Staging entries older than this are left over from a crash.
const TMP_STALE: Duration = Duration::from_secs(600);

/// Attachment entry modes: who may write, and whether others may attach.
const MODE_RW_EXCL: u32 = 0o600;
const MODE_RO_EXCL: u32 = 0o400;
const MODE_RW_SHARED: u32 = 0o644;
const MODE_RO_SHARED: u32 = 0o444;

type Result<T> = std::result::Result<T, ClientError>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attachment {
    pub node: String,
    pub readonly: bool,
    /// Published with a single-node access mode: no other node may attach.
    pub exclusive: bool,
}

impl Attachment {
    fn mode(&self) -> u32 {
        match (self.readonly, self.exclusive) {
            (false, true) => MODE_RW_EXCL,
            (true, true) => MODE_RO_EXCL,
            (false, false) => MODE_RW_SHARED,
            (true, false) => MODE_RO_SHARED,
        }
    }
    fn from_mode(node: String, mode: u32) -> Self {
        Self { node, readonly: mode & 0o200 == 0, exclusive: mode & 0o044 == 0 }
    }
}

/// Outcome of a publish.
#[derive(Debug, PartialEq, Eq)]
pub enum Publish {
    /// Recorded now, or already recorded with the same options.
    Done,
    /// This node already has it, with other options.
    Incompatible(Attachment),
    /// Another node has it and the access mode doesn't allow sharing.
    Taken(Vec<Attachment>),
}

/// A CSI snapshot's source, from the index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapSource {
    pub ino: u64,
    pub volume: String,
}

impl SnapSource {
    fn entry(&self) -> String {
        format!("{}:{}", self.ino, self.volume)
    }
    fn parse(s: &str) -> Option<Self> {
        let (ino, vol) = s.split_once(':')?;
        Some(Self { ino: ino.parse().ok()?, volume: vol.to_string() })
    }
}

#[derive(Clone)]
pub struct Store {
    vols: Volumes,
}

fn is(e: &ClientError, want: FsError) -> bool {
    matches!(e, ClientError::Fs(f) if *f == want)
}

fn now_ns() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
}

impl Store {
    pub fn new(vols: Volumes) -> Self {
        Self { vols }
    }

    pub fn volumes(&self) -> &Volumes {
        &self.vols
    }

    fn meta(&self) -> &MetaClient {
        self.vols.meta()
    }

    fn data(&self) -> &Client {
        self.vols.data()
    }

    /// `parent/name` as a directory, created if missing.
    async fn ensure_dir(&self, parent: u64, name: &str) -> Result<u64> {
        match self.meta().lookup(parent, name).await {
            Ok(i) => Ok(i.ino),
            Err(e) if is(&e, FsError::NotFound) => match self.meta().mkdir(parent, name, 0o700).await {
                Ok(m) => Ok(m.inode.expect("mkdir returns the inode").ino),
                Err(e) if is(&e, FsError::Exists) => Ok(self.meta().lookup(parent, name).await?.ino),
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        }
    }

    async fn sub(&self, name: &str) -> Result<u64> {
        let root = self.ensure_dir(self.vols.root(), CSI_DIR).await?;
        self.ensure_dir(root, name).await
    }

    /// The volume directory (`.volumes` in the filesystem's root).
    pub async fn volume_dir(&self) -> Result<u64> {
        self.ensure_dir(self.vols.root(), VOLUME_DIR).await
    }

    /// Entries of `parent/name`, or empty if it doesn't exist.
    async fn entries(&self, parent: u64, name: &str) -> Result<Vec<(String, u64)>> {
        let dir = match self.meta().lookup(parent, name).await {
            Ok(i) => i.ino,
            Err(e) if is(&e, FsError::NotFound) => return Ok(Vec::new()),
            Err(e) => return Err(e),
        };
        match self.meta().readdir(dir).await {
            Ok(es) => Ok(es.into_iter().map(|e| (e.name, e.ino)).collect()),
            Err(e) if is(&e, FsError::NotFound) => Ok(Vec::new()),
            Err(e) => Err(e),
        }
    }

    /// Atomically make `parent/name` a directory holding just `child`
    /// (mode `mode`), unless it already exists with entries. Returns false
    /// if it was already populated (nothing changed).
    async fn install(&self, parent: u64, name: &str, child: &str, mode: u32) -> Result<bool> {
        let tmp = self.sub(TMP).await?;
        self.sweep_tmp(tmp).await;
        let t = format!("{}-{}", now_ns(), std::process::id());
        let tdir = self.meta().mkdir(tmp, &t, 0o700).await?.inode.expect("mkdir returns the inode").ino;
        let result = async {
            self.meta().create(tdir, child, mode).await?;
            self.meta().rename(tmp, &t, parent, name).await
        }
        .await;
        match result {
            Ok(_) => Ok(true),
            Err(e) => {
                let _ = self.meta().unlink(tdir, child).await;
                let _ = self.meta().rmdir(tmp, &t).await;
                if is(&e, FsError::NotEmpty) {
                    Ok(false)
                } else {
                    Err(e)
                }
            }
        }
    }

    /// Remove staging directories a crash left behind.
    async fn sweep_tmp(&self, tmp: u64) {
        let Ok(es) = self.meta().readdir(tmp).await else { return };
        let now = now_ns();
        for e in es {
            let born = e.name.split('-').next().and_then(|t| t.parse::<u128>().ok()).unwrap_or(0);
            if now.saturating_sub(born) < TMP_STALE.as_nanos() {
                continue;
            }
            if let Ok(children) = self.meta().readdir(e.ino).await {
                for c in children {
                    let _ = self.meta().unlink(e.ino, &c.name).await;
                }
            }
            let _ = self.meta().rmdir(tmp, &e.name).await;
        }
    }

    // ------------------------------------------------------------ nodes

    /// Record that a node plugin runs on `node` (ControllerPublish checks it).
    pub async fn register_node(&self, node: &str) -> Result<()> {
        let dir = self.sub(NODES).await?;
        match self.meta().create(dir, node, 0o600).await {
            Ok(_) => Ok(()),
            Err(e) if is(&e, FsError::Exists) => Ok(()),
            Err(e) => Err(e),
        }
    }

    pub async fn node_known(&self, node: &str) -> Result<bool> {
        let dir = self.sub(NODES).await?;
        match self.meta().lookup(dir, node).await {
            Ok(_) => Ok(true),
            Err(e) if is(&e, FsError::NotFound) => Ok(false),
            Err(e) => Err(e),
        }
    }

    // ------------------------------------------------------ attachments

    pub async fn attachments(&self, vol: &str) -> Result<Vec<Attachment>> {
        let attach = self.sub(ATTACH).await?;
        let mut out = Vec::new();
        for (node, ino) in self.entries(attach, vol).await? {
            match self.meta().inode(ino).await {
                Ok(i) => out.push(Attachment::from_mode(node, i.mode)),
                Err(e) if is(&e, FsError::NotFound) => {} // just unpublished
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    /// Record `vol` as published to `want.node`. Exclusive publishes go in
    /// atomically (no other node can slip in); shared ones add an entry.
    pub async fn publish(&self, vol: &str, want: &Attachment) -> Result<Publish> {
        let attach = self.sub(ATTACH).await?;
        for _ in 0..5 {
            let have = self.attachments(vol).await?;
            if let Some(mine) = have.iter().find(|a| a.node == want.node) {
                return Ok(if mine == want { Publish::Done } else { Publish::Incompatible(mine.clone()) });
            }
            let others: Vec<_> = have.iter().filter(|a| a.node != want.node).cloned().collect();
            if !others.is_empty() && (want.exclusive || others.iter().any(|a| a.exclusive)) {
                return Ok(Publish::Taken(others));
            }
            if want.exclusive {
                if self.install(attach, vol, &want.node, want.mode()).await? {
                    return Ok(Publish::Done);
                }
                continue; // someone got there first: look again
            }
            let dir = self.ensure_dir(attach, vol).await?;
            match self.meta().create(dir, &want.node, want.mode()).await {
                // An exclusive publish may have replaced the (empty) directory
                // between our checks: confirm we're in the live one.
                Ok(_) => {
                    if self.attachments(vol).await?.iter().any(|a| a == want) {
                        return Ok(Publish::Done);
                    }
                }
                Err(e) if is(&e, FsError::Exists) || is(&e, FsError::NotFound) => {}
                Err(e) => return Err(e),
            }
        }
        Err(ClientError::Meta(format!("publishing {vol}: too much contention, retry")))
    }

    pub async fn unpublish(&self, vol: &str, node: &str) -> Result<()> {
        let attach = self.sub(ATTACH).await?;
        let dir = match self.meta().lookup(attach, vol).await {
            Ok(i) => i.ino,
            Err(e) if is(&e, FsError::NotFound) => return Ok(()),
            Err(e) => return Err(e),
        };
        match self.meta().unlink(dir, node).await {
            Ok(_) => {}
            Err(e) if is(&e, FsError::NotFound) => {}
            Err(e) => return Err(e),
        }
        match self.meta().rmdir(attach, vol).await {
            Ok(_) => Ok(()),
            Err(e) if is(&e, FsError::NotFound) || is(&e, FsError::NotEmpty) => Ok(()),
            Err(e) => Err(e),
        }
    }

    // --------------------------------------------------- snapshot index

    /// Record CSI snapshot `snap` as taken of `src`. Returns the existing
    /// source if the name is already taken (which may be `src` itself).
    pub async fn snap_put(&self, snap: &str, src: &SnapSource) -> Result<Option<SnapSource>> {
        let dir = self.sub(SNAPSHOTS).await?;
        loop {
            if let Some(have) = self.snap_get(snap).await? {
                return Ok(Some(have));
            }
            if self.install(dir, snap, &src.entry(), 0o600).await? {
                return Ok(None);
            }
        }
    }

    pub async fn snap_get(&self, snap: &str) -> Result<Option<SnapSource>> {
        let dir = self.sub(SNAPSHOTS).await?;
        Ok(self.entries(dir, snap).await?.into_iter().find_map(|(n, _)| SnapSource::parse(&n)))
    }

    pub async fn snap_del(&self, snap: &str) -> Result<()> {
        let dir = self.sub(SNAPSHOTS).await?;
        for (n, _) in self.entries(dir, snap).await? {
            if let Ok(d) = self.meta().lookup(dir, snap).await {
                let _ = self.meta().unlink(d.ino, &n).await;
            }
        }
        match self.meta().rmdir(dir, snap).await {
            Ok(_) => Ok(()),
            Err(e) if is(&e, FsError::NotFound) || is(&e, FsError::NotEmpty) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Every indexed snapshot, sorted by name.
    pub async fn snap_list(&self) -> Result<Vec<(String, SnapSource)>> {
        let dir = self.sub(SNAPSHOTS).await?;
        let mut out = Vec::new();
        let mut names: Vec<_> = self.meta().readdir(dir).await?.into_iter().map(|e| e.name).collect();
        names.sort();
        for snap in names {
            if let Some(src) = self.snap_get(&snap).await? {
                out.push((snap, src));
            }
        }
        Ok(out)
    }

    // ------------------------------------------------------------ trash

    /// Move a deleted volume out of `/.volumes` into the trash.
    pub async fn trash(&self, vol: &str, ino: u64) -> Result<()> {
        let (vdir, tdir) = (self.volume_dir().await?, self.sub(TRASH).await?);
        self.meta().rename(vdir, vol, tdir, &ino.to_string()).await?;
        Ok(())
    }

    pub async fn trashed(&self) -> Result<Vec<u64>> {
        let tdir = self.sub(TRASH).await?;
        Ok(self.meta().readdir(tdir).await?.into_iter().filter_map(|e| e.name.parse().ok()).collect())
    }

    /// Delete a trashed volume. Ok(false) if owfs still needs it (linked
    /// clones of its snapshots).
    pub async fn trash_delete(&self, ino: u64) -> Result<bool> {
        let tdir = self.sub(TRASH).await?;
        self.unlink_volume(tdir, &ino.to_string()).await
    }

    /// Unlink a volume file and free its data. Ok(false) on EBUSY.
    pub async fn unlink_volume(&self, dir: u64, name: &str) -> Result<bool> {
        match self.meta().unlink(dir, name).await {
            Ok(m) => {
                self.data().delete_freed(&m.freed).await?;
                Ok(true)
            }
            Err(e) if is(&e, FsError::Busy) => Ok(false),
            Err(e) if is(&e, FsError::NotFound) => Ok(true),
            Err(e) => Err(e),
        }
    }

    // ------------------------------------------- volumes by inode number

    pub async fn inode(&self, ino: u64) -> Result<Option<Inode>> {
        match self.meta().inode(ino).await {
            Ok(i) => Ok(Some(i)),
            Err(e) if is(&e, FsError::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Delete snapshot `snap` of volume `ino` (live or trashed). Ok(false)
    /// if a linked clone still uses it, Ok(true) if gone (or never there).
    pub async fn delete_snapshot(&self, ino: u64, snap: &str) -> Result<bool> {
        let Some(i) = self.inode(ino).await? else { return Ok(true) };
        let r = if i.seg.is_some() {
            self.meta().seg_snapshot_delete(ino, snap).await.map(|_| Vec::new())
        } else {
            self.meta().delete_snapshot(ino, snap).await.map(|m| m.freed)
        };
        match r {
            Ok(freed) => {
                self.data().delete_freed(&freed).await?;
                Ok(true)
            }
            Err(e) if is(&e, FsError::Busy) => Ok(false),
            Err(e) if is(&e, FsError::NotFound) => Ok(true),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attachment_modes_round_trip() {
        for readonly in [false, true] {
            for exclusive in [false, true] {
                let a = Attachment { node: "n".into(), readonly, exclusive };
                assert_eq!(Attachment::from_mode("n".into(), a.mode()), a);
            }
        }
    }

    #[test]
    fn snap_source_entry() {
        let s = SnapSource { ino: 42, volume: "pvc-1:x".into() };
        assert_eq!(SnapSource::parse(&s.entry()), Some(s));
        assert_eq!(SnapSource::parse("nope"), None);
    }
}
