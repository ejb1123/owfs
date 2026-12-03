//! Data reduction for segment volumes (docs/design-reduce.md): zero-block
//! detection, compression of block units, content hashes and the per-volume
//! dedup index. `seglog` decides where the results go; this module only
//! transforms bytes.

use owfs_meta::fs::Compress;
use std::cell::RefCell;
use std::collections::HashMap;

/// Algorithm ids as stored in segment summaries (4 bits).
pub const ALG_LZ4: u8 = 1;
pub const ALG_ZSTD: u8 = 2;

/// Largest unit (blocks) a summary can describe.
pub const MAX_UNIT: usize = 16;

/// Is the block all zeros? (Word-wise; the compiler vectorizes it.)
pub fn is_zero(b: &[u8]) -> bool {
    let (pre, words, post) = unsafe { b.align_to::<u64>() };
    pre.iter().all(|&x| x == 0) && words.iter().all(|&w| w == 0) && post.iter().all(|&x| x == 0)
}

/// Is a compressed size worth storing instead of `raw` bytes? It must save
/// at least an eighth (the read path pays decompression) and fit the
/// summary's 16-bit length field.
pub fn worth_it(clen: usize, raw: usize) -> bool {
    clen > 0 && clen <= raw - raw / 8 && clen <= u16::MAX as usize
}

thread_local! {
    static ZC: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> = const { RefCell::new(None) };
    static ZD: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

/// Compress `raw` with `c`: `Some((algorithm id, bytes))` if it's worth
/// storing compressed (see `worth_it`), else `None` (store it as is).
pub fn compress(c: Compress, raw: &[u8]) -> Option<(u8, Vec<u8>)> {
    let (alg, out) = match c {
        Compress::None => return None,
        Compress::Lz4 => (ALG_LZ4, lz4_flex::block::compress(raw)),
        Compress::Zstd { level } => {
            let out = ZC.with(|z| {
                let mut z = z.borrow_mut();
                if z.as_ref().is_none_or(|(l, _)| *l != level) {
                    *z = Some((level, zstd::bulk::Compressor::new(level).ok()?));
                }
                z.as_mut().unwrap().1.compress(raw).ok()
            })?;
            (ALG_ZSTD, out)
        }
    };
    worth_it(out.len(), raw.len()).then_some((alg, out))
}

/// Decompress `src` (algorithm `alg`) into exactly `out.len()` bytes.
pub fn decompress(alg: u8, src: &[u8], out: &mut [u8]) -> Result<(), String> {
    let n = match alg {
        ALG_LZ4 => lz4_flex::block::decompress_into(src, out).map_err(|e| e.to_string())?,
        ALG_ZSTD => ZD.with(|z| {
            let mut z = z.borrow_mut();
            if z.is_none() {
                *z = Some(zstd::bulk::Decompressor::new().map_err(|e| e.to_string())?);
            }
            z.as_mut().unwrap().decompress_to_buffer(src, out).map_err(|e| e.to_string())
        })?,
        a => return Err(format!("unknown compression algorithm {a}")),
    };
    if n != out.len() {
        return Err(format!("decompressed {n} bytes, expected {}", out.len()));
    }
    Ok(())
}

/// Content hash used for dedup: BLAKE3, first 128 bits. (Cryptographic on
/// purpose: a guest user must not be able to craft a block that collides
/// with another file's block. See the design doc.)
pub type Hash = [u8; 16];

pub fn hash(b: &[u8]) -> Hash {
    let h = blake3::hash(b);
    h.as_bytes()[..16].try_into().unwrap()
}

/// Where a hashed block was written: the LBA that wrote it and the segment
/// holding its data. Valid only while the map still maps `lba` into
/// `(epoch, seg)`; the caller checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Seen {
    pub lba: u64,
    pub epoch: u64,
    pub seg: u64,
}

/// Bounded, lossy hash -> `Seen` cache: two generations; when the young
/// one reaches half the capacity, the old one is dropped and the young one
/// becomes old. Recent data dedups; memory stays bounded.
pub struct DedupIndex {
    young: HashMap<Hash, Seen>,
    old: HashMap<Hash, Seen>,
    cap: usize,
}

/// Default index capacity (entries): ~48 MiB, 4 GiB of distinct recent data.
pub const DEFAULT_INDEX: usize = 1 << 20;

impl DedupIndex {
    pub fn new(cap: usize) -> Self {
        Self { young: HashMap::new(), old: HashMap::new(), cap: cap.max(2) }
    }

    /// Capacity from `OWFS_DEDUP_INDEX` (entries), else the default.
    pub fn from_env() -> Self {
        Self::new(std::env::var("OWFS_DEDUP_INDEX").ok().and_then(|v| v.parse().ok()).unwrap_or(DEFAULT_INDEX))
    }

    pub fn get(&self, h: &Hash) -> Option<Seen> {
        self.young.get(h).or_else(|| self.old.get(h)).copied()
    }

    pub fn insert(&mut self, h: Hash, s: Seen) {
        if self.young.len() >= self.cap / 2 && !self.young.contains_key(&h) {
            self.old = std::mem::take(&mut self.young);
        }
        self.young.insert(h, s);
    }

    pub fn len(&self) -> usize {
        self.young.len() + self.old.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn clear(&mut self) {
        self.young.clear();
        self.old.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_detection() {
        let mut b = vec![0u8; 4096];
        assert!(is_zero(&b));
        assert!(is_zero(&b[1..4001]), "unaligned edges");
        b[4095] = 1;
        assert!(!is_zero(&b));
        b[4095] = 0;
        b[3] = 1;
        assert!(!is_zero(&b[1..]));
    }

    #[test]
    fn compression_roundtrips_and_skips_incompressible() {
        let text: Vec<u8> = (0..32768).map(|i| b"the quick brown fox "[i % 20]).collect();
        for c in [Compress::Lz4, Compress::Zstd { level: 1 }, Compress::Zstd { level: 9 }] {
            let (alg, z) = compress(c, &text).expect("compressible");
            assert!(z.len() < 2000, "{c:?}: {}", z.len());
            let mut out = vec![0u8; text.len()];
            decompress(alg, &z, &mut out).unwrap();
            assert_eq!(out, text);
            // Wrong length is an error, not silent truncation.
            assert!(decompress(alg, &z, &mut vec![0u8; text.len() - 1]).is_err());
        }
        let mut x = 0x1234_5678_9abc_def0u64;
        let noise: Vec<u8> = (0..32768)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect();
        assert!(compress(Compress::Lz4, &noise).is_none());
        assert!(compress(Compress::Zstd { level: 3 }, &noise).is_none());
        assert!(compress(Compress::None, &text).is_none());
        assert!(decompress(9, &[1, 2], &mut [0u8; 4]).is_err());
    }

    #[test]
    fn index_is_bounded_and_keeps_recent_entries() {
        let mut ix = DedupIndex::new(8);
        let h = |i: u64| hash(&i.to_le_bytes());
        for i in 0..100u64 {
            ix.insert(h(i), Seen { lba: i, epoch: 1, seg: 1 });
            assert!(ix.len() <= 8);
        }
        assert_eq!(ix.get(&h(99)).map(|s| s.lba), Some(99));
        assert_eq!(ix.get(&h(0)), None);
        assert_ne!(hash(b"a"), hash(b"b"));
    }
}
