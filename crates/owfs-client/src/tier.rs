//! Reading tiered data back from an object store (docs/design-tiering.md).
//!
//! A tiered unit lives in one object:
//!
//! ```text
//! blocks (4 KiB each, decoded data only) | index | index length u64 | "OWTE"
//! index: "OWTI" | version u32 (1) | kind u8 (1 epoch, 2 stripe group) | 0u8 x3 | ino u64 | unit u64 |
//!        entries u32 | blocks u32 | entries | crc32c per block (u32 x blocks) | crc32c of the index so far
//!   epoch entry  (24 B): segment u64 | first block u64 | slots u32 | 0u32
//!   stripe entry (32 B): stripe u64 | version u64 | first block u64 | bytes u32 | 0u32
//! ```
//!
//! A stripe's `TierRef` names its bytes directly (`off`, `len`, `crc`), so a
//! stripe read is one ranged GET. An epoch's `TierRef` names the object
//! (`len` = object size, `crc` = the index's CRC); readers fetch the index
//! once, then whole segments (verified per block) as needed.
//!
//! [`TierReader`] reads objects in aligned 1 MiB pieces (partial
//! rehydration: a 4 KiB read fetches one piece, not the unit), caches them
//! (LRU, `OWFS_TIER_CACHE_MB`, default 256), collapses concurrent misses of
//! the same piece into one GET, and prefetches the next pieces of an object
//! read sequentially (`OWFS_TIER_PREFETCH`, default 4 pieces).

use crate::meta::MetaClient;
use crate::ClientError;
use owfs_meta::fs::{TierRef, TierTarget};
use owfs_s3::{Credentials, S3};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub const BLOCK: usize = 4096;
const INDEX_MAGIC: &[u8; 4] = b"OWTI";
const FOOTER_MAGIC: &[u8; 4] = b"OWTE";
pub const FOOTER_LEN: usize = 12;
const INDEX_HDR: usize = 40;
pub const KIND_EPOCH: u8 = 1;
pub const KIND_GROUP: u8 = 2;
/// Bytes per read piece of an object (WEKA's tiering unit).
pub const PIECE: u64 = 1 << 20;

// ----------------------------------------------------------------- format

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IndexEntry {
    /// A segment: `slots` blocks (summary first) from `first`.
    Segment { seg: u64, first: u64, slots: u32 },
    /// A stripe version: `bytes` bytes from block `first`.
    Stripe { stripe: u64, version: u64, first: u64, bytes: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjIndex {
    pub kind: u8,
    pub ino: u64,
    /// Epoch, or stripe group.
    pub unit: u64,
    pub entries: Vec<IndexEntry>,
    /// CRC-32C of every block of the object, in order.
    pub crcs: Vec<u32>,
}

impl ObjIndex {
    /// The serialized index followed by the footer, and the index's CRC.
    pub fn encode(&self) -> (Vec<u8>, u32) {
        let mut b = Vec::with_capacity(INDEX_HDR + self.entries.len() * 32 + self.crcs.len() * 4 + 16);
        b.extend_from_slice(INDEX_MAGIC);
        b.extend_from_slice(&1u32.to_le_bytes());
        b.push(self.kind);
        b.extend_from_slice(&[0; 3]);
        b.extend_from_slice(&self.ino.to_le_bytes());
        b.extend_from_slice(&self.unit.to_le_bytes());
        b.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        b.extend_from_slice(&(self.crcs.len() as u32).to_le_bytes());
        debug_assert_eq!(b.len(), INDEX_HDR - 4);
        for e in &self.entries {
            match *e {
                IndexEntry::Segment { seg, first, slots } => {
                    b.extend_from_slice(&seg.to_le_bytes());
                    b.extend_from_slice(&first.to_le_bytes());
                    b.extend_from_slice(&slots.to_le_bytes());
                    b.extend_from_slice(&[0; 4]);
                }
                IndexEntry::Stripe { stripe, version, first, bytes } => {
                    b.extend_from_slice(&stripe.to_le_bytes());
                    b.extend_from_slice(&version.to_le_bytes());
                    b.extend_from_slice(&first.to_le_bytes());
                    b.extend_from_slice(&bytes.to_le_bytes());
                    b.extend_from_slice(&[0; 4]);
                }
            }
        }
        for c in &self.crcs {
            b.extend_from_slice(&c.to_le_bytes());
        }
        let crc = crc32c::crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        let len = b.len() as u64;
        b.extend_from_slice(&len.to_le_bytes());
        b.extend_from_slice(FOOTER_MAGIC);
        (b, crc)
    }

    /// Parse an index (without the footer). Returns it and its CRC.
    pub fn decode(b: &[u8]) -> Option<(Self, u32)> {
        if b.len() < INDEX_HDR || &b[0..4] != INDEX_MAGIC || u32::from_le_bytes(b[4..8].try_into().ok()?) != 1 {
            return None;
        }
        let (body, tail) = b.split_at(b.len() - 4);
        let crc = u32::from_le_bytes(tail.try_into().ok()?);
        if crc32c::crc32c(body) != crc {
            return None;
        }
        let kind = b[8];
        let u64at = |o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
        let u32at = |o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
        let (ino, unit, n, nb) = (u64at(12), u64at(20), u32at(28) as usize, u32at(32) as usize);
        let esz = match kind {
            KIND_EPOCH => 24,
            KIND_GROUP => 32,
            _ => return None,
        };
        let mut o = 36;
        if body.len() != o + n * esz + nb * 4 {
            return None;
        }
        let mut entries = Vec::with_capacity(n);
        for _ in 0..n {
            entries.push(if kind == KIND_EPOCH {
                IndexEntry::Segment { seg: u64at(o), first: u64at(o + 8), slots: u32at(o + 16) }
            } else {
                IndexEntry::Stripe { stripe: u64at(o), version: u64at(o + 8), first: u64at(o + 16), bytes: u32at(o + 24) }
            });
            o += esz;
        }
        let crcs = (0..nb).map(|i| u32at(o + i * 4)).collect();
        Some((Self { kind, ino, unit, entries, crcs }, crc))
    }

    /// (first block, slots) of segment `seg`.
    pub fn segment(&self, seg: u64) -> Option<(u64, u32)> {
        self.entries.iter().find_map(|e| match *e {
            IndexEntry::Segment { seg: s, first, slots } if s == seg => Some((first, slots)),
            _ => None,
        })
    }
}

/// Parse the footer (last `FOOTER_LEN` bytes): the index length.
pub fn decode_footer(b: &[u8]) -> Option<u64> {
    if b.len() < FOOTER_LEN || &b[b.len() - 4..] != FOOTER_MAGIC {
        return None;
    }
    Some(u64::from_le_bytes(b[b.len() - 12..b.len() - 4].try_into().ok()?))
}

/// Key prefix of tier objects of one inode (under the target's prefix).
pub fn object_prefix(target: &TierTarget, ino: u64) -> String {
    format!("{}tier/v1/{ino}/", target.prefix)
}

/// A fresh object key for a unit (`e<epoch>` or `g<group>`).
pub fn object_key(target: &TierTarget, ino: u64, unit: &str) -> String {
    format!("{}{unit}-{:016x}", object_prefix(target, ino), rand_u64())
}

fn rand_u64() -> u64 {
    let t = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_nanos() as u64;
    static C: AtomicU64 = AtomicU64::new(0);
    owfs_core::mix64(t ^ owfs_core::mix64(C.fetch_add(1, Ordering::Relaxed)) ^ ((std::process::id() as u64) << 32))
}

/// An S3 client for a target, with credentials looked up locally.
pub fn s3_for(name: &str, t: &TierTarget) -> Result<S3, ClientError> {
    let creds = Credentials::lookup(name).ok_or_else(|| {
        ClientError::Meta(format!(
            "tier target {name}: no S3 credentials (set OWFS_S3_<NAME>_ACCESS_KEY_ID/_SECRET_ACCESS_KEY or write /etc/owfs/s3/{name})"
        ))
    })?;
    let cfg = owfs_s3::Config {
        endpoint: t.endpoint.trim_end_matches('/').to_string(),
        bucket: t.bucket.clone(),
        region: if t.region.is_empty() { "us-east-1".into() } else { t.region.clone() },
        virtual_host: t.virtual_host,
    };
    S3::new(cfg, creds).map_err(|e| ClientError::Meta(format!("tier target {name}: {e}")))
}

pub fn s3_err(e: owfs_s3::S3Error) -> ClientError {
    ClientError::Meta(format!("object store: {e}"))
}

// ------------------------------------------------------------------ cache

type Piece = Arc<Vec<u8>>;

/// LRU by bytes. Few, large entries (segments, stripes), so eviction scans.
struct Lru {
    cap: usize,
    used: usize,
    tick: u64,
    map: HashMap<(String, u64), (Piece, u64)>,
}

impl Lru {
    fn get(&mut self, k: &(String, u64)) -> Option<Piece> {
        self.tick += 1;
        let t = self.tick;
        self.map.get_mut(k).map(|e| {
            e.1 = t;
            e.0.clone()
        })
    }
    fn put(&mut self, k: (String, u64), v: Piece) {
        if v.len() > self.cap {
            return;
        }
        self.tick += 1;
        self.used += v.len();
        if let Some(old) = self.map.insert(k, (v, self.tick)) {
            self.used -= old.0.len();
        }
        while self.used > self.cap {
            let Some(oldest) = self.map.iter().min_by_key(|(_, e)| e.1).map(|(k, _)| k.clone()) else { break };
            let e = self.map.remove(&oldest).unwrap();
            self.used -= e.0.len();
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TierStats {
    pub gets: u64,
    pub bytes: u64,
    pub hits: u64,
}

/// Reads tiered units back (see the module docs). Shared by every clone of
/// a `Client` once installed (`Client::ensure_tier`).
pub struct TierReader {
    meta: Option<MetaClient>,
    clients: Mutex<HashMap<String, S3>>,
    cache: Mutex<Lru>,
    indexes: Mutex<HashMap<String, Arc<ObjIndex>>>,
    inflight: Mutex<HashMap<(String, u64), Arc<tokio::sync::OnceCell<Piece>>>>,
    /// Epoch refs learned from metadata (readers whose state predates a
    /// copy): (ino, epoch) -> ref.
    epoch_refs: Mutex<HashMap<(u64, u64), TierRef>>,
    /// Last piece read per object: sequential access triggers prefetch.
    last_piece: Mutex<HashMap<String, u64>>,
    prefetch: u64,
    gets: AtomicU64,
    bytes: AtomicU64,
    hits: AtomicU64,
}

impl TierReader {
    /// Targets come from metadata; credentials from the local host.
    pub fn new(meta: MetaClient) -> Self {
        Self::build(Some(meta))
    }

    /// Without metadata: only targets added with `add_target` work (tests,
    /// restore tools).
    pub fn standalone() -> Self {
        Self::build(None)
    }

    fn build(meta: Option<MetaClient>) -> Self {
        let mb = std::env::var("OWFS_TIER_CACHE_MB").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(256);
        Self {
            meta,
            clients: Mutex::default(),
            cache: Mutex::new(Lru { cap: mb << 20, used: 0, tick: 0, map: HashMap::new() }),
            indexes: Mutex::default(),
            inflight: Mutex::default(),
            epoch_refs: Mutex::default(),
            last_piece: Mutex::default(),
            prefetch: std::env::var("OWFS_TIER_PREFETCH").ok().and_then(|v| v.parse().ok()).unwrap_or(4),
            gets: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            hits: AtomicU64::new(0),
        }
    }

    pub fn with_cache_bytes(self, bytes: usize) -> Self {
        self.cache.lock().unwrap().cap = bytes;
        self
    }

    /// Use this client for target `name` (instead of metadata + local credentials).
    pub fn add_target(&self, name: &str, s3: S3) {
        self.clients.lock().unwrap().insert(name.to_string(), s3);
    }

    pub fn stats(&self) -> TierStats {
        TierStats { gets: self.gets.load(Ordering::Relaxed), bytes: self.bytes.load(Ordering::Relaxed), hits: self.hits.load(Ordering::Relaxed) }
    }

    /// The S3 client for a target.
    pub async fn s3(&self, target: &str) -> Result<S3, ClientError> {
        if let Some(c) = self.clients.lock().unwrap().get(target) {
            return Ok(c.clone());
        }
        let meta = self.meta.as_ref().ok_or_else(|| ClientError::Meta(format!("unknown tier target {target}")))?;
        let targets = meta.tier_targets().await?;
        let t = targets.iter().find(|(n, _)| n == target).map(|(_, t)| t).ok_or_else(|| ClientError::Meta(format!("unknown tier target {target}")))?;
        let s3 = s3_for(target, t)?;
        self.clients.lock().unwrap().insert(target.to_string(), s3.clone());
        Ok(s3)
    }

    pub fn with_prefetch(mut self, pieces: u64) -> Self {
        self.prefetch = pieces;
        self
    }

    /// Piece `i` of an object (cached; concurrent misses share one GET).
    /// The last piece of an object is short.
    async fn piece(&self, target: &str, key: &str, i: u64) -> Result<Piece, ClientError> {
        let ck = (key.to_string(), i);
        // Check the cache under the in-flight lock: a fetch puts its piece
        // in the cache before it drops its in-flight cell, so we either
        // join that fetch or find its piece, never fetch it again.
        let cell = {
            let mut inflight = self.inflight.lock().unwrap();
            if let Some(p) = self.cache.lock().unwrap().get(&ck) {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(p);
            }
            inflight.entry(ck.clone()).or_default().clone()
        };
        let res = cell
            .get_or_try_init(|| async {
                let s3 = self.s3(target).await?;
                let b = s3.get_range_upto(key, i * PIECE, PIECE).await.map_err(s3_err)?;
                self.gets.fetch_add(1, Ordering::Relaxed);
                self.bytes.fetch_add(b.len() as u64, Ordering::Relaxed);
                let p: Piece = Arc::new(b.to_vec());
                self.cache.lock().unwrap().put(ck.clone(), p.clone());
                Ok::<_, ClientError>(p)
            })
            .await
            .cloned();
        self.inflight.lock().unwrap().remove(&ck);
        res
    }

    /// Bytes `[off, off + len)` of an object (`size` if known), from its pieces.
    async fn range(self: &Arc<Self>, target: &str, key: &str, off: u64, len: u64, size: Option<u64>) -> Result<Vec<u8>, ClientError> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let (first, last) = (off / PIECE, (off + len - 1) / PIECE);
        let pieces = futures::future::try_join_all((first..=last).map(|i| self.piece(target, key, i))).await?;
        let mut out = Vec::with_capacity(len as usize);
        for (i, p) in (first..=last).zip(&pieces) {
            let a = if i == first { (off - first * PIECE) as usize } else { 0 };
            let b = if i == last { (off + len - last * PIECE) as usize } else { PIECE as usize };
            let part = p.get(a..b).ok_or_else(|| ClientError::Meta(format!("tiered object {key}: shorter than expected")))?;
            out.extend_from_slice(part);
        }
        self.maybe_prefetch(target, key, first, last, size);
        Ok(out)
    }

    /// Sequential reader of an object: fetch the next pieces in the background.
    fn maybe_prefetch(self: &Arc<Self>, target: &str, key: &str, first: u64, last: u64, size: Option<u64>) {
        let seq = {
            let mut m = self.last_piece.lock().unwrap();
            let prev = m.insert(key.to_string(), last);
            prev.is_some_and(|p| p + 1 == first || p == first)
        };
        if !seq || self.prefetch == 0 {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else { return };
        let end = size.map_or(u64::MAX, |s| s.div_ceil(PIECE)); // pieces in the object
        for i in (last + 1..=last + self.prefetch).filter(|&i| i < end) {
            if self.cache.lock().unwrap().map.contains_key(&(key.to_string(), i)) {
                continue;
            }
            let (me, target, key) = (self.clone(), target.to_string(), key.to_string());
            rt.spawn(async move {
                let _ = me.piece(&target, &key, i).await; // past the end: harmless 416
            });
        }
    }

    /// Forget cached pieces of `[off, off + len)` (after a checksum failure).
    fn drop_range(&self, key: &str, off: u64, len: u64) {
        let mut c = self.cache.lock().unwrap();
        for i in off / PIECE..=(off + len.max(1) - 1) / PIECE {
            if let Some(e) = c.map.remove(&(key.to_string(), i)) {
                c.used -= e.0.len();
            }
        }
    }

    /// `[off, off + len)` of an object, checked by `verify`; refetched once
    /// if the cached or fetched bytes don't verify.
    async fn verified(self: &Arc<Self>, r: &TierRef, size: Option<u64>, off: u64, len: u64, verify: impl Fn(&[u8]) -> bool) -> Result<Vec<u8>, ClientError> {
        for attempt in 0..2 {
            let b = self.range(&r.target, &r.key, off, len, size).await?;
            if verify(&b) {
                return Ok(b);
            }
            self.drop_range(&r.key, off, len);
            if attempt == 1 {
                break;
            }
        }
        Err(ClientError::Meta(format!("tiered object {} bytes {off}+{len}: checksum mismatch", r.key)))
    }

    /// A tiered stripe's data: its first `len` bytes (zero-padded).
    pub async fn read_stripe(self: &Arc<Self>, r: &TierRef, len: usize) -> Result<Vec<u8>, ClientError> {
        let crc = r.crc;
        let mut v = self.verified(r, None, r.off, r.len, |b| crc32c::crc32c(b) == crc).await?;
        v.truncate(len);
        v.resize(len, 0);
        Ok(v)
    }

    /// The index of an epoch object (fetched once, checked against `r.crc`).
    pub async fn index(&self, r: &TierRef) -> Result<Arc<ObjIndex>, ClientError> {
        if let Some(i) = self.indexes.lock().unwrap().get(&r.key) {
            return Ok(i.clone());
        }
        let s3 = self.s3(&r.target).await?;
        // Usually the whole index fits in the last 256 KiB.
        let tail_len = r.len.min(256 << 10);
        let tail = s3.get_range(&r.key, r.len - tail_len, tail_len).await.map_err(s3_err)?;
        self.gets.fetch_add(1, Ordering::Relaxed);
        let bad = || ClientError::Meta(format!("tiered object {}: bad index", r.key));
        let ilen = decode_footer(&tail).ok_or_else(bad)? as usize;
        let raw = if ilen + FOOTER_LEN <= tail.len() {
            tail[tail.len() - FOOTER_LEN - ilen..tail.len() - FOOTER_LEN].to_vec()
        } else {
            let at = r.len.checked_sub((ilen + FOOTER_LEN) as u64).ok_or_else(bad)?;
            self.gets.fetch_add(1, Ordering::Relaxed);
            s3.get_range(&r.key, at, ilen as u64).await.map_err(s3_err)?.to_vec()
        };
        let (idx, crc) = ObjIndex::decode(&raw).ok_or_else(bad)?;
        if crc != r.crc {
            return Err(bad());
        }
        let idx = Arc::new(idx);
        self.indexes.lock().unwrap().insert(r.key.clone(), idx.clone());
        Ok(idx)
    }

    /// The slots (summary and data blocks, as the writer laid them out) of
    /// segment `seg` of a tiered epoch, each block verified. None if the
    /// object has no such segment.
    pub async fn read_segment(self: &Arc<Self>, r: &TierRef, seg: u64) -> Result<Option<Piece>, ClientError> {
        let idx = self.index(r).await?;
        let Some((first, slots)) = idx.segment(seg) else { return Ok(None) };
        let crcs = idx.crcs.get(first as usize..first as usize + slots as usize).map(|c| c.to_vec());
        let Some(crcs) = crcs else { return Err(ClientError::Meta(format!("tiered object {}: bad index", r.key))) };
        let b = self
            .verified(r, Some(r.len), first * BLOCK as u64, slots as u64 * BLOCK as u64, |b| {
                b.chunks(BLOCK).zip(&crcs).all(|(blk, &c)| crc32c::crc32c(blk) == c)
            })
            .await?;
        Ok(Some(Arc::new(b)))
    }

    /// The object of a tiered epoch, asking metadata if it isn't known
    /// (a reader whose view predates the copy).
    pub async fn epoch_ref(&self, ino: u64, epoch: u64) -> Option<TierRef> {
        if let Some(r) = self.epoch_refs.lock().unwrap().get(&(ino, epoch)) {
            return Some(r.clone());
        }
        let seg = self.meta.as_ref()?.inode(ino).await.ok()?.seg?;
        let mut m = self.epoch_refs.lock().unwrap();
        for (e, r) in &seg.tiered {
            m.insert((ino, *e), r.clone());
        }
        m.get(&(ino, epoch)).cloned()
    }

    /// Is (ino, epoch) known to be tiered (no metadata lookup)?
    pub fn knows_epoch(&self, ino: u64, epoch: u64) -> bool {
        self.epoch_refs.lock().unwrap().contains_key(&(ino, epoch))
    }

    /// Remember epoch refs (from a replayed `SegLog`).
    pub fn learn_epochs(&self, ino: u64, tiered: &[(u64, TierRef)]) {
        let mut m = self.epoch_refs.lock().unwrap();
        for (e, r) in tiered {
            m.insert((ino, *e), r.clone());
        }
    }
}

// ------------------------------------------------- mounted backups

// ------------------------------------------------ encrypted backups

/// Backup manifest version of a plain push.
pub const BACKUP_VERSION_PLAIN: u32 = 1;
/// Backup manifest version of an encrypted push: readers from before
/// encrypted backups refuse it instead of returning ciphertext.
pub const BACKUP_VERSION_ENCRYPTED: u32 = 2;
/// `Family.version` of backup chunks: no live stripe or segment family
/// uses it, so a backup chunk never shares an XTS tweak with live data.
pub const BACKUP_FAMILY_VERSION: u64 = u64::MAX;

/// How the chunks of a push from an encrypted volume are encrypted: the
/// volume's wrapped keys (never a usable key), the inode they are bound
/// to (file-KMS wraps name it), and the generation every chunk uses.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BackupCrypt {
    pub ino: u64,
    pub gen: u8,
    pub keys: owfs_meta::fs::VolCrypt,
}

/// Encrypts and decrypts backup chunks: XTS per 4 KiB block, family
/// `(ino, chunk index, BACKUP_FAMILY_VERSION)`, block = index in the chunk.
/// Deterministic, so an unchanged chunk keeps its id (sha256 of the
/// ciphertext) across incremental pushes.
pub struct ChunkCipher {
    cipher: Arc<owfs_crypt::VolumeCipher>,
    crypt: BackupCrypt,
}

impl ChunkCipher {
    /// For a push of volume `ino` (keys `keys`): uses its current generation.
    pub async fn for_volume(meta: &MetaClient, ino: u64, keys: &owfs_meta::fs::VolCrypt) -> Result<Self, ClientError> {
        let cipher = crate::crypt::cipher(meta, ino, keys).await?;
        let gen = cipher.current();
        Ok(Self { cipher, crypt: BackupCrypt { ino, gen, keys: keys.clone() } })
    }

    /// For reading a push. `meta` (the cluster the push came from) is
    /// needed only for volumes whose keys are wrapped by a filesystem key.
    pub async fn for_backup(meta: Option<&MetaClient>, c: &BackupCrypt) -> Result<Self, ClientError> {
        let cipher = match meta {
            Some(m) => crate::crypt::cipher(m, c.ino, &c.keys).await?,
            None => crate::crypt::cipher_with(crate::crypt::kms()?, c.ino, &c.keys).await?,
        };
        if !cipher.has(c.gen) {
            return Err(ClientError::Crypt(format!("backup keys have no generation {}", c.gen)));
        }
        Ok(Self { cipher, crypt: c.clone() })
    }

    pub fn crypt(&self) -> &BackupCrypt {
        &self.crypt
    }

    fn family(&self, index: u64) -> owfs_crypt::Family {
        owfs_crypt::Family { ino: self.crypt.ino, stripe: index, version: BACKUP_FAMILY_VERSION }
    }

    /// Encrypt chunk `index` in place (a whole number of 4 KiB blocks).
    pub fn encrypt(&self, index: u64, buf: &mut [u8]) -> Result<(), ClientError> {
        self.cipher.encrypt_blocks(self.crypt.gen, self.family(index), 0, buf).map_err(|e| ClientError::Crypt(e.to_string()))
    }

    /// Inverse of [`encrypt`](Self::encrypt).
    pub fn decrypt(&self, index: u64, buf: &mut [u8]) -> Result<(), ClientError> {
        self.cipher.decrypt_blocks(self.crypt.gen, self.family(index), 0, buf).map_err(|e| ClientError::Crypt(e.to_string()))
    }
}

/// The parts of a backup manifest (`owfs_tier::backup::Manifest`, JSON)
/// a mounted volume needs.
#[derive(serde::Deserialize)]
struct RemoteManifest {
    format: String,
    version: u32,
    size: u64,
    chunk_size: u64,
    chunks: Vec<(u64, String)>,
    #[serde(default)]
    crypt: Option<BackupCrypt>,
}

/// A pushed snapshot read in place (`owfsctl backup mount`): the backing
/// image of a segment volume whose own log hasn't written a block yet.
/// Chunks are fetched on demand, checked against their SHA-256 (they are
/// content addressed) and cached (`OWFS_REMOTE_CACHE_MB`, default 64).
pub struct RemoteImage {
    s3: S3,
    prefix: String,
    size: u64,
    chunk: u64,
    chunks: HashMap<u64, String>,
    cache: Mutex<Lru>,
    inflight: Mutex<HashMap<u64, Arc<tokio::sync::OnceCell<Piece>>>>,
    /// Pushes from encrypted volumes: chunks are decrypted after the
    /// SHA-256 check (cached plaintext).
    cipher: Option<ChunkCipher>,
}

impl RemoteImage {
    /// `meta`: this cluster, for unwrapping keys of an encrypted push.
    pub async fn open(base: &owfs_meta::fs::RemoteBase, meta: &MetaClient) -> Result<Self, ClientError> {
        let s3 = s3_for(&base.creds, &base.store)?;
        let b = s3.get(&base.manifest).await.map_err(s3_err)?;
        let m: RemoteManifest = serde_json::from_slice(&b).map_err(|e| ClientError::Meta(format!("backup manifest {}: {e}", base.manifest)))?;
        let version_ok = match m.version {
            BACKUP_VERSION_PLAIN => m.crypt.is_none(),
            BACKUP_VERSION_ENCRYPTED => m.crypt.is_some(),
            _ => false,
        };
        if m.format != "owfs-backup" || !version_ok || m.chunk_size == 0 || m.chunk_size % 4096 != 0 || m.size != base.size {
            return Err(ClientError::Meta(format!("backup manifest {}: unsupported or inconsistent", base.manifest)));
        }
        let cipher = match &m.crypt {
            Some(c) => Some(ChunkCipher::for_backup(Some(meta), c).await?),
            None => None,
        };
        let mb = std::env::var("OWFS_REMOTE_CACHE_MB").ok().and_then(|v| v.parse::<usize>().ok()).unwrap_or(64);
        Ok(Self {
            s3,
            prefix: base.store.prefix.clone(),
            size: m.size,
            chunk: m.chunk_size,
            chunks: m.chunks.into_iter().collect(),
            cache: Mutex::new(Lru { cap: mb << 20, used: 0, tick: 0, map: HashMap::new() }),
            inflight: Mutex::default(),
            cipher,
        })
    }

    /// Whether the push came from an encrypted volume.
    pub fn encrypted(&self) -> bool {
        self.cipher.is_some()
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    /// Indexes of the chunks that hold data (the rest read as zeros).
    pub fn chunk_indexes(&self) -> Vec<u64> {
        let mut v: Vec<u64> = self.chunks.keys().copied().collect();
        v.sort();
        v
    }

    pub fn chunk_size(&self) -> u64 {
        self.chunk
    }

    /// Chunk `i`, verified; None if it is all zeros (not stored).
    async fn chunk(&self, i: u64) -> Result<Option<Piece>, ClientError> {
        let Some(h) = self.chunks.get(&i) else { return Ok(None) };
        let ck = (String::new(), i);
        let cell = {
            let mut inflight = self.inflight.lock().unwrap();
            if let Some(p) = self.cache.lock().unwrap().get(&ck) {
                return Ok(Some(p));
            }
            inflight.entry(i).or_default().clone()
        };
        let res = cell
            .get_or_try_init(|| async {
                let key = format!("{}backup/v1/chunks/{}/{h}", self.prefix, &h[..2.min(h.len())]);
                let b = self.s3.get(&key).await.map_err(s3_err)?;
                use sha2::Digest;
                if owfs_s3::sigv4::hex(&sha2::Sha256::digest(&b)) != *h {
                    return Err(ClientError::Meta(format!("backup chunk {h} is corrupt")));
                }
                let mut d = b.to_vec();
                if let Some(c) = &self.cipher {
                    c.decrypt(i, &mut d)?;
                }
                let p: Piece = Arc::new(d);
                self.cache.lock().unwrap().put(ck.clone(), p.clone());
                Ok(p)
            })
            .await
            .cloned();
        self.inflight.lock().unwrap().remove(&i);
        res.map(Some)
    }

    /// `len` bytes at `off` (zeros past the image's end and in zero chunks).
    pub async fn read(&self, off: u64, len: u64) -> Result<Vec<u8>, ClientError> {
        let mut out = vec![0u8; len as usize];
        let end = (off + len).min(self.size);
        if off >= end {
            return Ok(out);
        }
        let (first, last) = (off / self.chunk, (end - 1) / self.chunk);
        let got = futures::future::try_join_all((first..=last).map(|i| async move { self.chunk(i).await.map(|c| (i, c)) })).await?;
        for (i, c) in got {
            let Some(c) = c else { continue };
            let (cs, ce) = (i * self.chunk, (i + 1) * self.chunk);
            let (a, b) = (off.max(cs), end.min(ce));
            let src = c.get((a - cs) as usize..(b - cs) as usize).ok_or_else(|| ClientError::Meta("backup chunk too short".into()))?;
            out[(a - off) as usize..(b - off) as usize].copy_from_slice(src);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn index_roundtrip() {
        for kind in [KIND_EPOCH, KIND_GROUP] {
            let entries = if kind == KIND_EPOCH {
                vec![IndexEntry::Segment { seg: 1, first: 0, slots: 3 }, IndexEntry::Segment { seg: 2, first: 3, slots: 1 }]
            } else {
                vec![IndexEntry::Stripe { stripe: 5, version: 99, first: 0, bytes: 8192 }]
            };
            let idx = ObjIndex { kind, ino: 7, unit: 3, entries, crcs: vec![1, 2, 3, 4] };
            let (b, crc) = idx.encode();
            let ilen = decode_footer(&b).unwrap() as usize;
            assert_eq!(ilen + FOOTER_LEN, b.len());
            let (back, c2) = ObjIndex::decode(&b[..ilen]).unwrap();
            assert_eq!((back, c2), (idx.clone(), crc));
            let mut bad = b[..ilen].to_vec();
            bad[30] ^= 1;
            assert!(ObjIndex::decode(&bad).is_none(), "crc catches corruption");
        }
        let idx = ObjIndex { kind: KIND_EPOCH, ino: 1, unit: 1, entries: vec![IndexEntry::Segment { seg: 4, first: 9, slots: 2 }], crcs: vec![] };
        assert_eq!(idx.segment(4), Some((9, 2)));
        assert_eq!(idx.segment(5), None);
    }

    #[test]
    fn lru_evicts_oldest_by_bytes() {
        let mut l = Lru { cap: 10, used: 0, tick: 0, map: HashMap::new() };
        l.put(("a".into(), 0), Arc::new(vec![0; 4]));
        l.put(("b".into(), 0), Arc::new(vec![0; 4]));
        assert!(l.get(&("a".into(), 0)).is_some()); // a is now newer than b
        l.put(("c".into(), 0), Arc::new(vec![0; 4]));
        assert!(l.get(&("b".into(), 0)).is_none());
        assert!(l.get(&("a".into(), 0)).is_some());
        assert_eq!(l.used, 8);
        l.put(("huge".into(), 0), Arc::new(vec![0; 11]));
        assert!(l.get(&("huge".into(), 0)).is_none(), "bigger than the cache: not kept");
    }
}
