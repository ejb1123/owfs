//! `owfsctl tier ...` and `owfsctl backup ...` (docs/design-tiering.md).

use clap::{Args, Subcommand};
use owfs_client::meta::MetaClient;
use owfs_meta::fs::{TierPolicy, TierTarget};
use owfs_tier::backup::{self, Manifest, Sink, Source, Store};
use owfs_tier::mover::{Mover, MoverConfig};
use owfs_tier::{human_duration, parse_duration, TierError};
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeError, VolumeLayout, VolumeOptions, Volumes};

#[derive(Subcommand)]
pub enum TierCmd {
    /// Object stores data can be tiered or backed up to.
    #[command(subcommand)]
    Target(TargetCmd),
    /// When a volume's cold data moves to an object store.
    #[command(subcommand)]
    Policy(PolicyCmd),
    /// Units on SSD / copied / released (only in the object store), per volume.
    Status { volume: Option<String> },
    /// Run one mover pass now (the `owfs-tier` daemon does this periodically).
    Run {
        /// Ignore read heat (write age only).
        #[arg(long)]
        no_heat: bool,
        /// Heat/age state file shared between runs (without it, every unit
        /// counts as first seen now, so only `--copy-after 0` copies). The
        /// daemon uses /var/lib/owfs-tier/state.json.
        #[arg(long)]
        state: Option<std::path::PathBuf>,
    },
    /// Bring every released part of a volume back to SSD. Clear its policy
    /// first, or the mover releases it again.
    Fetch { volume: String },
}

#[derive(Subcommand)]
pub enum TargetCmd {
    /// Add or replace a target. Credentials stay local: OWFS_S3_<NAME>_ACCESS_KEY_ID
    /// and _SECRET_ACCESS_KEY, or /etc/owfs/s3/<name> on every host.
    Add {
        name: String,
        #[arg(long)]
        endpoint: String,
        #[arg(long)]
        bucket: String,
        #[arg(long, default_value = "")]
        region: String,
        /// Key prefix (e.g. this cluster's name).
        #[arg(long, default_value = "")]
        prefix: String,
        /// bucket.host addressing (AWS) instead of host/bucket.
        #[arg(long)]
        virtual_host: bool,
    },
    List,
    Remove { name: String },
}

#[derive(Subcommand)]
pub enum PolicyCmd {
    Set {
        volume: String,
        #[arg(long)]
        target: String,
        /// Copy data not written or read for this long (e.g. 7d, 12h).
        #[arg(long, value_parser = parse_duration)]
        copy_after: u64,
        /// Drop the SSD copy of data cold this long (default: never, copy only).
        #[arg(long, value_parser = parse_duration)]
        release_after: Option<u64>,
    },
    Clear { volume: String },
    Show { volume: String },
}

/// Where backups go: a registered target, or one given on the command line
/// (disaster recovery into a cluster that doesn't know the bucket).
#[derive(Args, Clone)]
pub struct Where {
    /// A tier target registered with `owfsctl tier target add`.
    #[arg(long, global = true)]
    target: Option<String>,
    /// Or: an endpoint and bucket directly (credentials: OWFS_S3_<CREDS>_*,
    /// /etc/owfs/s3/<creds> or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY).
    #[arg(long, global = true)]
    endpoint: Option<String>,
    #[arg(long, global = true)]
    bucket: Option<String>,
    #[arg(long, global = true)]
    region: Option<String>,
    #[arg(long, global = true)]
    prefix: Option<String>,
    #[arg(long, global = true, default_value = "default")]
    creds: String,
}

#[derive(Subcommand)]
pub enum BackupCmd {
    /// Push VOLUME@SNAPSHOT to the object store.
    Push {
        volume: String,
        snapshot: String,
        /// Incremental against this earlier push (an id from `backup list`).
        #[arg(long)]
        from: Option<String>,
        /// Incremental against the volume's newest push.
        #[arg(long, conflicts_with = "from")]
        incremental: bool,
    },
    /// Pushes (all, or one volume's).
    List { volume: Option<String> },
    /// One push: VOLUME/ID.
    Show { backup: String },
    /// Check that every chunk of a push is in the bucket.
    Verify { backup: String },
    /// Restore VOLUME/ID into a new volume.
    Restore {
        backup: String,
        new_volume: String,
        #[arg(long, default_value = "stripes")]
        layout: VolumeLayout,
    },
    /// Mount VOLUME/ID as a new segment volume without copying it: blocks
    /// are read from the bucket until written (writes stay local);
    /// `owfsctl tier fetch` makes it fully local.
    Mount { backup: String, new_volume: String },
    /// Delete a push (its data goes at the next prune).
    Delete { backup: String },
    /// Delete data no push references any more.
    Prune {
        /// Keep unreferenced data younger than this.
        #[arg(long, value_parser = parse_duration, default_value = "24h")]
        grace: u64,
    },
}

fn err(e: TierError) -> VolumeError {
    match e {
        TierError::Client(c) => VolumeError::Client(c),
        e => VolumeError::Invalid(e.to_string()),
    }
}

fn print<T: serde::Serialize>(json: bool, v: &T, human: impl FnOnce(&T)) {
    if json {
        println!("{}", serde_json::to_string(v).unwrap());
    } else {
        human(v)
    }
}

async fn ino_of(vols: &Volumes, name: &str) -> Result<u64, VolumeError> {
    Ok(vols.get(name).await?.ino)
}

pub async fn tier(cmd: TierCmd, meta: &MetaClient, meta_url: &str, json: bool) -> Result<(), VolumeError> {
    match cmd {
        TierCmd::Target(TargetCmd::Add { name, endpoint, bucket, region, prefix, virtual_host }) => {
            let prefix = if prefix.is_empty() || prefix.ends_with('/') { prefix } else { format!("{prefix}/") };
            let t = TierTarget { endpoint: endpoint.trim_end_matches('/').into(), bucket, region, prefix, virtual_host };
            // Check it works from here before registering it.
            let s3 = owfs_client::tier::s3_for(&name, &t)?;
            if let Err(e) = s3.list_page(&t.prefix, None, 1).await {
                return Err(VolumeError::Invalid(format!("target {name}: {e}")));
            }
            meta.tier_target_set(&name, Some(t)).await?;
            if !json {
                println!("target {name} added");
            }
        }
        TierCmd::Target(TargetCmd::List) => {
            let ts = meta.tier_targets().await?;
            print(json, &ts, |ts| {
                for (n, t) in ts {
                    println!("{n:<16} {}/{}/{}", t.endpoint, t.bucket, t.prefix);
                }
            });
        }
        TierCmd::Target(TargetCmd::Remove { name }) => meta.tier_target_set(&name, None).await?,
        TierCmd::Policy(p) => {
            let vols = Volumes::connect(meta_url).await?;
            match p {
                PolicyCmd::Set { volume, target, copy_after, release_after } => {
                    let pol = TierPolicy { target, copy_after_secs: copy_after, release_after_secs: release_after.unwrap_or(0) };
                    meta.tier_policy_set(ino_of(&vols, &volume).await?, Some(pol)).await?;
                }
                PolicyCmd::Clear { volume } => meta.tier_policy_set(ino_of(&vols, &volume).await?, None).await?,
                PolicyCmd::Show { volume } => {
                    let p = vols.get(&volume).await?.tier;
                    print(json, &p, |p| match p {
                        None => println!("{volume}: no tiering policy"),
                        Some(p) => println!(
                            "{volume}: to {} after {} cold, {}",
                            p.target,
                            human_duration(p.copy_after_secs),
                            if p.release_after_secs == 0 { "SSD copy kept".to_string() } else { format!("SSD copy dropped after {}", human_duration(p.release_after_secs)) }
                        ),
                    });
                }
            }
        }
        TierCmd::Status { volume } => {
            let vols = Volumes::connect(meta_url).await?;
            let names: std::collections::HashMap<u64, String> = vols.list().await?.into_iter().map(|v| (v.ino, v.name)).collect();
            let want = match &volume {
                Some(v) => Some(ino_of(&vols, v).await?),
                None => None,
            };
            let st: Vec<_> = owfs_tier::mover::status(&meta.tier_view().await?).into_iter().filter(|s| want.is_none_or(|w| w == s.ino)).collect();
            print(json, &st, |st| {
                println!("{:<32} {:>8} {:>8} {:>8} {:>12}", "volume", "ssd", "copied", "released", "in objects");
                for s in st {
                    let n = names.get(&s.ino).cloned().unwrap_or_else(|| format!("(inode {})", s.ino));
                    println!("{n:<32} {:>8} {:>8} {:>8} {:>12}", s.ssd, s.copied, s.released, crate::human(s.object_bytes));
                }
            });
        }
        TierCmd::Run { no_heat, state } => {
            let data = owfs_client::meta::data_client(&meta.config().await?)?;
            let mut m = Mover::new(meta.clone(), data, MoverConfig { heat: !no_heat, state_path: state, ..Default::default() });
            let r = m.pass().await.map_err(err)?;
            print(json, &r, |r| {
                println!(
                    "copied {} units ({}) into {} objects, released {}, compacted {}, deleted {} objects",
                    r.copied_units,
                    crate::human(r.copied_bytes),
                    r.objects_written,
                    r.released_units,
                    r.compacted_objects,
                    r.objects_deleted
                );
                for e in &r.errors {
                    println!("error: {e}");
                }
            });
        }
        TierCmd::Fetch { volume } => {
            let vols = Volumes::connect(meta_url).await?;
            let ino = ino_of(&vols, &volume).await?;
            let data = owfs_client::meta::data_client(&meta.config().await?)?;
            let n = Mover::new(meta.clone(), data, MoverConfig::default()).rehydrate(ino).await.map_err(err)?;
            if !json {
                println!("{volume}: {n} units back on SSD");
            }
            // A mounted backup: copy every block it still reads from the bucket.
            if let Some(remote) = vols.get(&volume).await?.seg.and_then(|s| s.remote) {
                let img = owfs_client::tier::RemoteImage::open_with(&remote, Some(meta)).await?;
                let s = open(&vols, &volume).await?;
                let size = s.size().await;
                let both = SessionSource { s, size };
                let r = backup::hydrate(&img, &both, &both).await;
                let flushed = both.s.flush().await;
                both.s.close().await;
                let bytes = r.map_err(err)?;
                flushed?;
                meta.set_remote_base(ino, None).await?;
                if !json {
                    println!("{volume}: mounted backup copied in ({}), detached", crate::human(bytes));
                }
            }
        }
    }
    Ok(())
}

/// The backup store, plus the credentials name and bucket it uses.
async fn store_at(meta: &MetaClient, w: &Where) -> Result<(Store, String, TierTarget), VolumeError> {
    let (name, t) = match (&w.target, &w.endpoint, &w.bucket) {
        (Some(n), None, None) => {
            let ts = meta.tier_targets().await?;
            let t = ts.into_iter().find(|(x, _)| x == n).map(|(_, t)| t).ok_or_else(|| VolumeError::NotFound(format!("tier target {n}")))?;
            (n.clone(), t)
        }
        (None, Some(e), Some(b)) => (w.creds.clone(), owfs_tier::adhoc_target(e, b, w.region.as_deref(), w.prefix.as_deref())),
        _ => return Err(VolumeError::Invalid("give --target NAME, or --endpoint URL --bucket NAME".into())),
    };
    let s3 = owfs_client::tier::s3_for(&name, &t)?;
    Ok((Store::new(s3, &t.prefix), name, t))
}

fn split(b: &str) -> Result<(&str, &str), VolumeError> {
    b.split_once('/').ok_or_else(|| VolumeError::Invalid(format!("{b:?}: expected VOLUME/ID")))
}

struct SessionSource {
    s: Session,
    size: u64,
}
impl Source for SessionSource {
    fn size(&self) -> u64 {
        self.size
    }
    async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, TierError> {
        Ok(self.s.read(off, len).await?)
    }
}

impl Sink for SessionSource {
    async fn write(&self, off: u64, data: &[u8]) -> Result<(), TierError> {
        Ok(self.s.write(off, data, false).await?)
    }
}

struct SessionSink(Session);
impl Sink for SessionSink {
    async fn write(&self, off: u64, data: &[u8]) -> Result<(), TierError> {
        Ok(self.0.write(off, data, false).await?)
    }
}

async fn open(vols: &Volumes, export: &str) -> Result<Session, VolumeError> {
    Session::open(vols, export, 64).await.map_err(|e| match e {
        owfs_volume::session::OpenError::Unknown(m) => VolumeError::NotFound(m),
        owfs_volume::session::OpenError::Invalid(m) => VolumeError::Invalid(m),
    })
}

fn show(m: &Manifest) {
    println!("{}/{}  {}@{}  {} ({} chunks stored, {} uploaded){}", m.volume, m.id, m.volume, m.snapshot, crate::human(m.size), m.chunks.len(), crate::human(m.uploaded), m.parent.as_ref().map(|p| format!("  incremental from {p}")).unwrap_or_default());
}

pub async fn backup(cmd: BackupCmd, w: &Where, meta: &MetaClient, meta_url: &str, json: bool) -> Result<(), VolumeError> {
    let (st, creds, target) = store_at(meta, w).await?;
    match cmd {
        BackupCmd::Push { volume, snapshot, from, incremental } => {
            let vols = Volumes::connect(meta_url).await?;
            let inode = vols.get(&volume).await?;
            let snaps = vols.snapshots(&volume).await?;
            let snap = snaps.iter().find(|s| s.name == snapshot).ok_or_else(|| VolumeError::NotFound(format!("{volume}@{snapshot}")))?;
            let parent = match (from, incremental) {
                (Some(id), _) => Some(st.load(&volume, &id).await.map_err(err)?),
                (None, true) => st.latest(&volume).await.map_err(err)?,
                (None, false) => None,
            };
            // Metadata says what changed, if the parent's snapshot is still
            // the very same snapshot on this volume.
            let changed = match &parent {
                Some(p) if p.snapshot_created != 0 && snaps.iter().any(|s| s.name == p.snapshot && s.created_ns == p.snapshot_created) => {
                    backup::changed_ranges(vols.meta(), vols.data(), inode.ino, &p.snapshot, &snapshot).await.map_err(err)?
                }
                _ => None,
            };
            let s = open(&vols, &format!("{volume}@{snapshot}")).await?;
            let size = s.size().await;
            let layout = if inode.seg.is_some() { "segments" } else { "stripes" };
            // An encrypted volume's push is sealed: nothing reaches the
            // bucket in plaintext.
            let sealing = match &inode.crypt {
                Some(c) => {
                    let seal = owfs_client::crypt::BackupSeal(owfs_client::crypt::cipher(vols.meta(), inode.ino, c).await?);
                    Some(backup::Sealing { crypt: c.clone(), ino: inode.ino, seal })
                }
                None => None,
            };
            let src = SessionSource { s, size };
            let r = backup::push_sealed(&st, &src, &volume, &snapshot, snap.created_ns, layout, parent.as_ref(), changed.as_deref(), sealing.as_ref()).await;
            src.s.close().await;
            let (m, stats) = r.map_err(err)?;
            print(json, &(&m.id, &stats), |_| {
                show(&m);
                println!(
                    "read {}, skipped {} unchanged chunks{}, uploaded {}",
                    crate::human(stats.read),
                    stats.skipped_unchanged,
                    if changed.is_none() && parent.is_some() { " (parent snapshot gone: read everything)" } else { "" },
                    crate::human(stats.uploaded)
                );
            });
        }
        BackupCmd::List { volume } => {
            let l = st.list(volume.as_deref()).await.map_err(err)?;
            print(json, &l, |l| {
                for (v, id) in l {
                    println!("{v}/{id}");
                }
            });
        }
        BackupCmd::Show { backup: b } => {
            let (v, id) = split(&b)?;
            let m = st.load(v, id).await.map_err(err)?;
            print(json, &m, show);
        }
        BackupCmd::Verify { backup: b } => {
            let (v, id) = split(&b)?;
            let missing = backup::verify(&st, &st.load(v, id).await.map_err(err)?).await.map_err(err)?;
            if !missing.is_empty() {
                return Err(VolumeError::Invalid(format!("{b}: {} chunks missing: {}", missing.len(), missing.join(" "))));
            }
            if !json {
                println!("{b}: every chunk present");
            }
        }
        BackupCmd::Restore { backup: b, new_volume, layout } => {
            let (v, id) = split(&b)?;
            let m = st.load(v, id).await.map_err(err)?;
            let vols = Volumes::connect(meta_url).await?;
            // An encrypted push: opened with its keys (same key provider),
            // restored into a volume encrypted with keys of its own.
            let seal = match &m.crypt {
                Some(c) => Some(owfs_client::crypt::BackupSeal(owfs_client::crypt::cipher(vols.meta(), m.crypt_ino, c).await?)),
                None => None,
            };
            vols.create_opts(&new_volume, m.size, VolumeOptions { layout, encrypt: m.crypt.is_some(), ..Default::default() }).await?;
            let s = SessionSink(open(&vols, &new_volume).await?);
            let r = backup::restore_sealed(&st, &m, &s, seal.as_ref()).await;
            let flushed = s.0.flush().await;
            s.0.close().await;
            let r = r.map_err(err)?;
            flushed?;
            print(json, &r, |r| println!("restored {b} into {new_volume}: {} written", crate::human(r.bytes)));
        }
        BackupCmd::Mount { backup: b, new_volume } => {
            let (v, id) = split(&b)?;
            let m = st.load(v, id).await.map_err(err)?;
            let vols = Volumes::connect(meta_url).await?;
            // An encrypted push mounts as an encrypted volume (its own
            // writes encrypted; the base is opened with the push's keys).
            let encrypt = m.crypt.is_some();
            let info = vols.create_opts(&new_volume, m.size, VolumeOptions { layout: VolumeLayout::Segments, encrypt, ..Default::default() }).await?;
            let base = owfs_meta::fs::RemoteBase { store: target.clone(), creds: creds.clone(), manifest: st.manifest_key(v, id), size: m.size };
            if let Err(e) = meta.set_remote_base(info.ino, Some(base)).await {
                let _ = vols.delete(&new_volume).await;
                return Err(e.into());
            }
            if !json {
                println!("mounted {b} as {new_volume} ({}); `owfsctl tier fetch {new_volume}` makes it local", crate::human(m.size));
            }
        }
        BackupCmd::Delete { backup: b } => {
            let (v, id) = split(&b)?;
            st.delete(v, id).await.map_err(err)?;
        }
        BackupCmd::Prune { grace } => {
            let r = st.prune(grace).await.map_err(err)?;
            print(json, &r, |r| println!("{} pushes reference {} chunks; deleted {}, kept {} recent", r.manifests, r.referenced, r.deleted, r.kept_young));
        }
    }
    Ok(())
}
