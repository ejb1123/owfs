//! Snapshot-to-object: push a volume snapshot to a bucket (full, or
//! incremental against an earlier push) and restore it into a new volume.
//! See docs/design-tiering.md ("Snapshot-to-object").
//!
//! ```text
//! <prefix>backup/v1/chunks/<sha256[0..2]>/<sha256>     4 MiB of volume data (zero-padded at the end)
//! <prefix>backup/v1/manifests/<volume>/<id>.json        one push: every non-zero chunk's hash
//! <prefix>backup/v1/pending/<id>                         a push in progress (prune waits)
//! ```
//!
//! Chunks are content addressed, so identical data is stored once across
//! pushes and volumes. Every manifest is complete: restoring never needs
//! its parent. Reading the volume goes through [`Source`] and writing it
//! through [`Sink`] so any front end (the `owfs-volume` session) can supply
//! them; [`changed_ranges`] uses metadata to skip unchanged chunks.

use crate::TierError;
use futures::stream::{FuturesUnordered, StreamExt};
use owfs_client::crypt::BackupSeal;
use owfs_client::meta::MetaClient;
use owfs_client::seglog::{ExtentMap, SegVolume};
use owfs_client::{Client, ClientError};
use owfs_meta::fs::{FsError, VolCrypt};
use owfs_s3::{S3Error, S3};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::Future;

/// Bytes per backup chunk.
pub const CHUNK: u64 = 4 << 20;
pub const FORMAT: &str = "owfs-backup";
pub const VERSION: u32 = 1;
/// A pending marker younger than this blocks `prune`.
pub const PENDING_TTL_SECS: u64 = 24 * 3600;
const PARALLEL: usize = 8;

/// One push.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub format: String,
    pub version: u32,
    pub id: String,
    pub volume: String,
    pub snapshot: String,
    /// The snapshot's creation time (ns) on the volume: an incremental push
    /// diffs against the parent's snapshot only if it is still this one (a
    /// snapshot deleted and re-created under the same name is not).
    #[serde(default)]
    pub snapshot_created: i64,
    pub size: u64,
    pub chunk_size: u64,
    /// "stripes" or "segments" (informational; restore may choose either).
    pub layout: String,
    /// The push this one was incremental against.
    pub parent: Option<String>,
    /// Unix seconds.
    pub created: u64,
    /// (chunk index, sha256 hex) of every chunk that isn't all zeros.
    pub chunks: Vec<(u64, String)>,
    /// Bytes this push uploaded (new chunks).
    #[serde(default)]
    pub uploaded: u64,
    /// An encrypted volume's push: its wrapped keys (never key material;
    /// restoring needs the same key provider), bound to volume `crypt_ino`.
    /// Its chunks are sealed ([`BackupSeal`]): ids are keyed, not SHA-256.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypt: Option<VolCrypt>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub crypt_ino: u64,
}

fn is_zero(v: &u64) -> bool {
    *v == 0
}

/// How an encrypted volume's push is sealed: the volume's keys (as stored
/// in its inode, wrapped) and the cipher they unwrap to.
pub struct Sealing {
    pub crypt: VolCrypt,
    pub ino: u64,
    pub seal: BackupSeal,
}

impl Manifest {
    pub fn stored_bytes(&self) -> u64 {
        self.chunks.len() as u64 * self.chunk_size
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct PushStats {
    pub chunks: u64,
    pub read: u64,
    pub skipped_unchanged: u64,
    pub zero: u64,
    pub uploaded: u64,
    pub deduplicated: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct PruneReport {
    pub manifests: usize,
    pub referenced: usize,
    pub deleted: usize,
    pub kept_young: usize,
}

/// Reads a volume snapshot.
pub trait Source: Sync {
    fn size(&self) -> u64;
    fn read(&self, off: u64, len: u64) -> impl Future<Output = Result<Vec<u8>, TierError>> + Send;
}

/// Writes into a (new, empty) volume.
pub trait Sink: Sync {
    fn write(&self, off: u64, data: &[u8]) -> impl Future<Output = Result<(), TierError>> + Send;
}

fn sha_hex(b: &[u8]) -> String {
    owfs_s3::sigv4::hex(&Sha256::digest(b))
}

/// Sortable by time (nanoseconds), unique by a random suffix.
fn new_id() -> String {
    let d = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default();
    format!("{}-{:09}-{:04x}", owfs_s3::time::amz_date(d.as_secs()), d.subsec_nanos(), rand_u32() & 0xffff)
}

fn rand_u32() -> u32 {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos() as u64;
    owfs_core::mix64(t ^ ((std::process::id() as u64) << 32)) as u32
}

fn check_component(what: &str, s: &str) -> Result<(), TierError> {
    let ok = !s.is_empty() && s.len() <= 200 && !s.starts_with('.') && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(TierError::Other(format!("bad {what} {s:?}")))
    }
}

/// A bucket (and key prefix) holding backups.
#[derive(Clone, Debug)]
pub struct Store {
    s3: S3,
    prefix: String,
}

impl Store {
    /// `prefix`: "" or ending in `/`.
    pub fn new(s3: S3, prefix: &str) -> Self {
        let prefix = if prefix.is_empty() || prefix.ends_with('/') { prefix.to_string() } else { format!("{prefix}/") };
        Self { s3, prefix }
    }

    pub fn s3(&self) -> &S3 {
        &self.s3
    }

    fn chunk_key(&self, h: &str) -> String {
        format!("{}backup/v1/chunks/{}/{h}", self.prefix, &h[..2])
    }
    fn manifests(&self) -> String {
        format!("{}backup/v1/manifests/", self.prefix)
    }
    /// Object key of a push's manifest (what `backup mount` records).
    pub fn manifest_key(&self, volume: &str, id: &str) -> String {
        format!("{}{volume}/{id}.json", self.manifests())
    }
    fn pending_key(&self, id: &str) -> String {
        format!("{}backup/v1/pending/{id}", self.prefix)
    }

    /// (volume, id) of every push, oldest first per volume.
    pub async fn list(&self, volume: Option<&str>) -> Result<Vec<(String, String)>, TierError> {
        let base = self.manifests();
        let prefix = match volume {
            Some(v) => {
                check_component("volume", v)?;
                format!("{base}{v}/")
            }
            None => base.clone(),
        };
        let mut out: Vec<(String, String)> = self
            .s3
            .list(&prefix)
            .await?
            .into_iter()
            .filter_map(|o| {
                let rest = o.key.strip_prefix(&base)?;
                let (v, f) = rest.split_once('/')?;
                Some((v.to_string(), f.strip_suffix(".json")?.to_string()))
            })
            .collect();
        out.sort();
        Ok(out)
    }

    pub async fn load(&self, volume: &str, id: &str) -> Result<Manifest, TierError> {
        check_component("volume", volume)?;
        check_component("backup id", id)?;
        let b = match self.s3.get(&self.manifest_key(volume, id)).await {
            Err(S3Error::NotFound) => return Err(TierError::Other(format!("no backup {volume}/{id}"))),
            r => r?,
        };
        let m: Manifest = serde_json::from_slice(&b).map_err(|e| TierError::Other(format!("backup {volume}/{id}: bad manifest: {e}")))?;
        if m.format != FORMAT || m.version > VERSION {
            return Err(TierError::Other(format!("backup {volume}/{id}: format {} v{} (this build reads {FORMAT} v{VERSION})", m.format, m.version)));
        }
        // Chunk ids become object keys: SHA-256 hex, or (encrypted push)
        // `x<gen hex>-<HMAC hex>`.
        let hex64 = |h: &str| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit());
        let id_ok = |h: &str| match &m.crypt {
            None => hex64(h),
            Some(_) => BackupSeal::is_sealed_id(h) && h.len() == 68 && h.as_bytes()[3] == b'-' && h[1..3].bytes().all(|b| b.is_ascii_hexdigit()) && hex64(&h[4..]),
        };
        if m.chunk_size == 0 || m.chunks.iter().any(|(i, h)| !id_ok(h) || i * m.chunk_size >= m.size.max(1)) {
            return Err(TierError::Other(format!("backup {volume}/{id}: inconsistent manifest")));
        }
        Ok(m)
    }

    /// The newest push of a volume.
    pub async fn latest(&self, volume: &str) -> Result<Option<Manifest>, TierError> {
        match self.list(Some(volume)).await?.pop() {
            Some((v, id)) => Ok(Some(self.load(&v, &id).await?)),
            None => Ok(None),
        }
    }

    /// Remove a push (its chunks go at the next `prune`).
    pub async fn delete(&self, volume: &str, id: &str) -> Result<(), TierError> {
        self.load(volume, id).await?;
        self.s3.delete(&self.manifest_key(volume, id)).await?;
        Ok(())
    }

    /// Delete chunks no manifest references and that are older than
    /// `grace_secs`. Refuses while a push is in progress.
    pub async fn prune(&self, grace_secs: u64) -> Result<PruneReport, TierError> {
        let now = owfs_s3::time::now_secs();
        let pending = self.s3.list(&format!("{}backup/v1/pending/", self.prefix)).await?;
        if let Some(p) = pending.iter().find(|p| now.saturating_sub(p.last_modified) < PENDING_TTL_SECS) {
            return Err(TierError::Other(format!("a push is in progress ({}); try again later", p.key)));
        }
        let mut rep = PruneReport::default();
        let mut referenced: HashSet<String> = HashSet::new();
        for (v, id) in self.list(None).await? {
            let m = self.load(&v, &id).await?;
            rep.manifests += 1;
            referenced.extend(m.chunks.into_iter().map(|(_, h)| h));
        }
        rep.referenced = referenced.len();
        // A push writes its marker before its first chunk. One that started
        // after the first check may have chunks in this listing that no
        // manifest names yet: check for markers again before deleting.
        let chunks = self.s3.list(&format!("{}backup/v1/chunks/", self.prefix)).await?;
        let pending = self.s3.list(&format!("{}backup/v1/pending/", self.prefix)).await?;
        if pending.iter().any(|p| now.saturating_sub(p.last_modified) < PENDING_TTL_SECS) {
            return Err(TierError::Other("a push started during prune; try again later".into()));
        }
        for c in chunks {
            let h = c.key.rsplit('/').next().unwrap_or("");
            if referenced.contains(h) {
                continue;
            }
            if now.saturating_sub(c.last_modified) < grace_secs {
                rep.kept_young += 1;
                continue;
            }
            self.s3.delete(&c.key).await?;
            rep.deleted += 1;
        }
        for p in pending {
            self.s3.delete(&p.key).await?; // stale markers of crashed pushes
        }
        Ok(rep)
    }
}

/// Does `[a, b)` overlap any of `ranges` (sorted or not)?
fn overlaps(ranges: &[(u64, u64)], a: u64, b: u64) -> bool {
    ranges.iter().any(|&(off, len)| off < b && off + len > a)
}

/// Push snapshot `snapshot` of `volume` (read through `src`). With
/// `parent`, chunks outside `changed` (byte ranges that differ from the
/// parent's snapshot; None = unknown, read everything) reuse the parent's
/// hashes without being read.
#[allow(clippy::too_many_arguments)]
pub async fn push<S: Source>(
    store: &Store,
    src: &S,
    volume: &str,
    snapshot: &str,
    snapshot_created: i64,
    layout: &str,
    parent: Option<&Manifest>,
    changed: Option<&[(u64, u64)]>,
) -> Result<(Manifest, PushStats), TierError> {
    push_sealed(store, src, volume, snapshot, snapshot_created, layout, parent, changed, None).await
}

/// `push`, sealing every chunk when `sealing` is given (an encrypted
/// volume: nothing reaches the bucket in plaintext). An incremental push
/// needs a parent sealed the same way (encrypted or not).
#[allow(clippy::too_many_arguments)]
pub async fn push_sealed<S: Source>(
    store: &Store,
    src: &S,
    volume: &str,
    snapshot: &str,
    snapshot_created: i64,
    layout: &str,
    parent: Option<&Manifest>,
    changed: Option<&[(u64, u64)]>,
    sealing: Option<&Sealing>,
) -> Result<(Manifest, PushStats), TierError> {
    check_component("volume", volume)?;
    if let Some(p) = parent {
        if p.crypt.is_some() != sealing.is_some() {
            let what = if p.crypt.is_some() { "encrypted" } else { "not encrypted" };
            return Err(TierError::Other(format!("parent {} is {what}, unlike this push: push a full backup", p.id)));
        }
    }
    let size = src.size();
    let id = new_id();
    let pending = store.pending_key(&id);
    let marker = serde_json::json!({ "volume": volume, "snapshot": snapshot, "started": owfs_s3::time::now_secs() });
    store.s3.put(&pending, serde_json::to_vec(&marker).unwrap()).await?;
    let r = push_inner(store, src, size, parent, changed, sealing.map(|s| &s.seal)).await;
    let r = match r {
        Ok((chunks, stats)) => {
            let m = Manifest {
                format: FORMAT.into(),
                version: VERSION,
                id: id.clone(),
                volume: volume.into(),
                snapshot: snapshot.into(),
                snapshot_created,
                size,
                chunk_size: CHUNK,
                layout: layout.into(),
                parent: parent.map(|p| p.id.clone()),
                created: owfs_s3::time::now_secs(),
                chunks: chunks.into_iter().collect(),
                uploaded: stats.uploaded,
                crypt: sealing.map(|s| s.crypt.clone()),
                crypt_ino: sealing.map_or(0, |s| s.ino),
            };
            match store.s3.put(&store.manifest_key(volume, &id), serde_json::to_vec_pretty(&m).unwrap()).await {
                Ok(_) => Ok((m, stats)),
                Err(e) => Err(e.into()),
            }
        }
        Err(e) => Err(e),
    };
    let _ = store.s3.delete(&pending).await;
    r
}

async fn push_inner<S: Source>(
    store: &Store,
    src: &S,
    size: u64,
    parent: Option<&Manifest>,
    changed: Option<&[(u64, u64)]>,
    seal: Option<&BackupSeal>,
) -> Result<(BTreeMap<u64, String>, PushStats), TierError> {
    let n = size.div_ceil(CHUNK);
    let mut st = PushStats { chunks: n, ..Default::default() };
    let mut out: BTreeMap<u64, String> = BTreeMap::new();
    let mut known: HashSet<String> = HashSet::new();
    let parent_map: BTreeMap<u64, String> = parent.map(|p| p.chunks.iter().cloned().collect()).unwrap_or_default();
    if let Some(p) = parent {
        if p.chunk_size != CHUNK {
            return Err(TierError::Other(format!("parent {} has chunk size {}; push a full backup", p.id, p.chunk_size)));
        }
        known.extend(p.chunks.iter().map(|(_, h)| h.clone()));
    }
    // A size change makes the region between the sizes changed.
    let mut changed: Option<Vec<(u64, u64)>> = changed.map(|c| c.to_vec());
    if let (Some(c), Some(p)) = (changed.as_mut(), parent) {
        if p.size != size {
            let (a, b) = (p.size.min(size), p.size.max(size));
            c.push((a, b - a));
        }
    }
    let mut todo: Vec<u64> = Vec::new();
    for i in 0..n {
        let (a, b) = (i * CHUNK, ((i + 1) * CHUNK).min(size));
        match (&changed, parent) {
            (Some(c), Some(_)) if !overlaps(c, a, b) => {
                st.skipped_unchanged += 1;
                if let Some(h) = parent_map.get(&i) {
                    out.insert(i, h.clone());
                }
            }
            _ => todo.push(i),
        }
    }
    let known = std::sync::Mutex::new(known);
    let mut work = todo.into_iter();
    let mut inflight = FuturesUnordered::new();
    loop {
        while inflight.len() < PARALLEL {
            let Some(i) = work.next() else { break };
            let known = &known;
            inflight.push(async move {
                let off = i * CHUNK;
                let mut d = src.read(off, CHUNK.min(size - off)).await?;
                let read = d.len() as u64;
                if d.iter().all(|&b| b == 0) {
                    return Ok::<_, TierError>((i, None, read, 0u64, false));
                }
                d.resize(CHUNK as usize, 0);
                let h = match seal {
                    Some(s) => s.id(&d),
                    None => sha_hex(&d),
                };
                let fresh = known.lock().unwrap().insert(h.clone());
                let mut up = 0;
                let mut dedup = !fresh;
                if fresh {
                    let key = store.chunk_key(&h);
                    if store.s3.head(&key).await?.is_some() {
                        dedup = true;
                    } else {
                        let body = match seal {
                            Some(s) => s.seal(&h, &d),
                            None => d,
                        };
                        store.s3.put(&key, body).await?;
                        up = CHUNK;
                    }
                }
                Ok((i, Some(h), read, up, dedup))
            });
        }
        match inflight.next().await {
            Some(r) => {
                let (i, h, read, up, dedup) = r?;
                st.read += read;
                st.uploaded += up;
                match h {
                    Some(h) => {
                        st.deduplicated += u64::from(dedup);
                        out.insert(i, h);
                    }
                    None => st.zero += 1,
                }
            }
            None => break,
        }
    }
    Ok((out, st))
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct RestoreStats {
    pub chunks: u64,
    pub bytes: u64,
}

/// Write every chunk of `m` into `sink` (a new, empty volume of at least
/// `m.size` bytes), verifying each chunk's SHA-256. An encrypted push
/// needs its keys: [`restore_sealed`].
pub async fn restore<K: Sink>(store: &Store, m: &Manifest, sink: &K) -> Result<RestoreStats, TierError> {
    restore_sealed(store, m, sink, None).await
}

/// `restore`, opening sealed chunks with `seal` (the cipher of the
/// manifest's `crypt`, unwrapped for `crypt_ino`).
pub async fn restore_sealed<K: Sink>(store: &Store, m: &Manifest, sink: &K, seal: Option<&BackupSeal>) -> Result<RestoreStats, TierError> {
    if m.crypt.is_some() && seal.is_none() {
        return Err(TierError::Other(format!("backup {} is encrypted: restoring it needs its volume keys", m.id)));
    }
    let seal = seal.filter(|_| m.crypt.is_some());
    let mut st = RestoreStats::default();
    let mut work = m.chunks.iter();
    let mut inflight = FuturesUnordered::new();
    loop {
        while inflight.len() < PARALLEL {
            let Some((i, h)) = work.next() else { break };
            inflight.push(async move {
                let d = store.s3.get(&store.chunk_key(h)).await.map_err(|e| match e {
                    S3Error::NotFound => TierError::Other(format!("backup {}: chunk {h} is missing from the bucket", m.id)),
                    e => e.into(),
                })?;
                let d = match seal {
                    Some(s) => s.open(h, &d).map_err(|e| TierError::Other(format!("backup {}: {e}", m.id)))?.into(),
                    None if sha_hex(&d) != *h => return Err(TierError::Other(format!("backup {}: chunk {h} is corrupt", m.id))),
                    None => d,
                };
                let off = i * m.chunk_size;
                let len = m.chunk_size.min(m.size - off) as usize;
                sink.write(off, &d[..len.min(d.len())]).await?;
                Ok::<u64, TierError>(len as u64)
            });
        }
        match inflight.next().await {
            Some(r) => {
                st.bytes += r?;
                st.chunks += 1;
            }
            None => break,
        }
    }
    Ok(st)
}

/// Make a mounted backup local: every chunk that holds data is read
/// through the volume (`src`: the volume's own blocks where written, the
/// backup elsewhere) and written back (`sink`), so the volume no longer
/// needs the object store. The caller must hold the volume's write lease
/// (no concurrent writer), then detach the base (`set_remote_base(None)`).
pub async fn hydrate<S: Source, K: Sink>(img: &owfs_client::tier::RemoteImage, src: &S, sink: &K) -> Result<u64, TierError> {
    let cs = img.chunk_size();
    let size = src.size().min(img.size());
    let mut done = 0u64;
    let mut work = img.chunk_indexes().into_iter().filter(|i| i * cs < size);
    let mut inflight = FuturesUnordered::new();
    loop {
        while inflight.len() < PARALLEL {
            let Some(i) = work.next() else { break };
            inflight.push(async move {
                let off = i * cs;
                let d = src.read(off, cs.min(size - off)).await?;
                sink.write(off, &d).await?;
                Ok::<u64, TierError>(d.len() as u64)
            });
        }
        match inflight.next().await {
            Some(r) => done += r?,
            None => break,
        }
    }
    Ok(done)
}

/// Check every chunk of a push exists (HEAD each).
pub async fn verify(store: &Store, m: &Manifest) -> Result<Vec<String>, TierError> {
    let mut missing = Vec::new();
    let hashes: BTreeSet<&String> = m.chunks.iter().map(|(_, h)| h).collect();
    for h in hashes {
        if store.s3.head(&store.chunk_key(h)).await?.is_none() {
            missing.push(h.clone());
        }
    }
    Ok(missing)
}

// ------------------------------------------------------- snapshot diffs

/// Block ranges `(lba, count)` where two block maps differ, below `nblocks`.
pub fn diff_maps(a: &ExtentMap, b: &ExtentMap, nblocks: u64) -> Vec<(u64, u64)> {
    let mut cuts: BTreeSet<u64> = BTreeSet::from([0, nblocks]);
    for (s, l, _) in a.iter().chain(b.iter()) {
        cuts.insert(s.min(nblocks));
        cuts.insert((s + l).min(nblocks));
    }
    let cuts: Vec<u64> = cuts.into_iter().collect();
    let mut out: Vec<(u64, u64)> = Vec::new();
    for w in cuts.windows(2) {
        let (x, y) = (w[0], w[1]);
        if x >= y || a.get(x) == b.get(x) {
            continue;
        }
        match out.last_mut() {
            Some((s, l)) if *s + *l == x => *l += y - x,
            _ => out.push((x, y - x)),
        }
    }
    out
}

/// Byte ranges where snapshot `to` of volume `ino` may differ from snapshot
/// `from`, from metadata alone (no data read). None if `from` no longer
/// exists. Stripe volumes: stripes whose version differs. Segment volumes:
/// blocks whose location in the log differs.
pub async fn changed_ranges(meta: &MetaClient, data: &Client, ino: u64, from: &str, to: &str) -> Result<Option<Vec<(u64, u64)>>, TierError> {
    let inode = meta.inode(ino).await?;
    if inode.seg.is_some() {
        let a = match SegVolume::open_snapshot(meta.clone(), data.clone(), ino, from).await {
            Ok(v) => v,
            Err(ClientError::Fs(FsError::NotFound)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let b = SegVolume::open_snapshot(meta.clone(), data.clone(), ino, to).await?;
        let nblocks = a.size().max(b.size()).div_ceil(owfs_client::seglog::BLOCK as u64);
        let bs = owfs_client::seglog::BLOCK as u64;
        return Ok(Some(diff_maps(&a.block_map(), &b.block_map(), nblocks).into_iter().map(|(s, l)| (s * bs, l * bs)).collect()));
    }
    let a = match meta.snapshot_map(ino, from).await {
        Ok(m) => m,
        Err(ClientError::Fs(FsError::NotFound)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let b = meta.snapshot_map(ino, to).await?;
    let sb = data.for_inode(&inode)?.layout().stripe_bytes() as u64; // the file's own layout
    let am: BTreeMap<u64, (u64, u64)> = a.stripes.iter().map(|(s, l)| (*s, (l.ino, l.version))).collect();
    let bm: BTreeMap<u64, (u64, u64)> = b.stripes.iter().map(|(s, l)| (*s, (l.ino, l.version))).collect();
    let keys: BTreeSet<u64> = am.keys().chain(bm.keys()).copied().collect();
    let mut out: Vec<(u64, u64)> = Vec::new();
    for s in keys.into_iter().filter(|s| am.get(s) != bm.get(s)) {
        match out.last_mut() {
            Some((o, l)) if *o + *l == s * sb => *l += sb,
            _ => out.push((s * sb, sb)),
        }
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use owfs_client::seglog::Target;

    #[test]
    fn map_diff() {
        let at = |epoch, seg, slot| Target::At { epoch, seg, slot };
        let mut a = ExtentMap::default();
        a.insert(0, 10, at(1, 1, 1));
        a.insert(20, 5, at(1, 2, 1));
        let mut b = a.clone();
        assert!(diff_maps(&a, &b, 100).is_empty());
        b.insert(3, 2, at(2, 1, 1)); // overwrite inside a run
        b.insert(30, 1, Target::Hole); // a hole where nothing was
        b.remove(22, 1); // unmapped (clone gap) vs mapped
        assert_eq!(diff_maps(&a, &b, 100), vec![(3, 2), (22, 1), (30, 1)]);
        assert_eq!(diff_maps(&a, &b, 4), vec![(3, 1)], "clipped to the volume");
    }

    #[test]
    fn overlap() {
        assert!(overlaps(&[(10, 5)], 0, 11));
        assert!(!overlaps(&[(10, 5)], 0, 10));
        assert!(!overlaps(&[(10, 5)], 15, 20));
        assert!(overlaps(&[(0, 1), (14, 1)], 10, 15));
    }
}
