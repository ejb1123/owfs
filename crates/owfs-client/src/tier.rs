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
//! [`TierReader`] caches what it fetched (LRU, `OWFS_TIER_CACHE_MB`, default
//! 256) and collapses concurrent misses of the same piece into one GET.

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

    /// One cached, de-duplicated ranged GET, checked by `verify`.
    async fn piece(&self, r: &TierRef, off: u64, len: u64, verify: impl Fn(&[u8]) -> bool) -> Result<Piece, ClientError> {
        let key = (r.key.clone(), off);
        if let Some(p) = self.cache.lock().unwrap().get(&key) {
            if p.len() as u64 == len {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(p);
            }
        }
        let cell = self.inflight.lock().unwrap().entry(key.clone()).or_default().clone();
        let res = cell
            .get_or_try_init(|| async {
                let s3 = self.s3(&r.target).await?;
                let b = s3.get_range(&r.key, off, len).await.map_err(s3_err)?;
                self.gets.fetch_add(1, Ordering::Relaxed);
                self.bytes.fetch_add(len, Ordering::Relaxed);
                if !verify(&b) {
                    return Err(ClientError::Meta(format!("tiered object {} bytes {off}+{len}: checksum mismatch", r.key)));
                }
                let p: Piece = Arc::new(b.to_vec());
                self.cache.lock().unwrap().put(key.clone(), p.clone());
                Ok::<_, ClientError>(p)
            })
            .await
            .cloned();
        self.inflight.lock().unwrap().remove(&key);
        res
    }

    /// A tiered stripe's data: its first `len` bytes (zero-padded).
    pub async fn read_stripe(&self, r: &TierRef, len: usize) -> Result<Vec<u8>, ClientError> {
        let crc = r.crc;
        let p = self.piece(r, r.off, r.len, |b| crc32c::crc32c(b) == crc).await?;
        let mut v = p[..len.min(p.len())].to_vec();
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
    pub async fn read_segment(&self, r: &TierRef, seg: u64) -> Result<Option<Piece>, ClientError> {
        let idx = self.index(r).await?;
        let Some((first, slots)) = idx.segment(seg) else { return Ok(None) };
        let crcs = idx.crcs.get(first as usize..first as usize + slots as usize).map(|c| c.to_vec());
        let Some(crcs) = crcs else { return Err(ClientError::Meta(format!("tiered object {}: bad index", r.key))) };
        let p = self
            .piece(r, first * BLOCK as u64, slots as u64 * BLOCK as u64, |b| {
                b.chunks(BLOCK).zip(&crcs).all(|(blk, &c)| crc32c::crc32c(blk) == c)
            })
            .await?;
        Ok(Some(p))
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

    /// Remember epoch refs (from a replayed `SegLog`).
    pub fn learn_epochs(&self, ino: u64, tiered: &[(u64, TierRef)]) {
        let mut m = self.epoch_refs.lock().unwrap();
        for (e, r) in tiered {
            m.insert((ino, *e), r.clone());
        }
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
