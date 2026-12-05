//! Encryption at rest for owfs volumes. See docs/design-security.md.
//!
//! Data is encrypted **in the client, before erasure coding**, with
//! XTS-AES-256 per 4 KiB block. The tweak is the block's *physical*
//! identity: the chunk family it is stored in (owner inode, stripe,
//! version: a `ChunkId` without the shard index) plus the block's index in
//! that family's data. So:
//!
//! - repair, rebalance and scrub move ciphertext without a key (ChunkIds,
//!   hence tweaks, don't change);
//! - every rewrite lands in a new version / segment, so identical data
//!   written twice encrypts differently;
//! - a reader decrypts with the identity of where it found the block.
//!
//! Write-ahead-log records are sealed with AES-256-GCM (a key derived from
//! the volume key), since they hold arbitrary byte ranges.
//!
//! A volume has key **generations** (1..=255); each stored unit records
//! which one encrypted it (stripes: the low byte of the version; segments:
//! per epoch, in metadata). [`VolumeCipher`] holds every live generation.

pub mod kms;
mod xts;

pub use xts::UNIT;
pub use zeroize;

use ring::aead;
use ring::rand::{SecureRandom, SystemRandom};
use std::collections::BTreeMap;
use std::sync::Arc;
use zeroize::Zeroizing;

/// `VolCrypt.fmt` this build reads and writes: XTS-AES-256, tweak =
/// trunc104(SHA-256("owfs-xts-v1" | ino | stripe | version)) | block u24,
/// WAL sealed with AES-256-GCM under HKDF(key, "owfs-wal-v1").
pub const FORMAT: u32 = 1;
pub const CIPHER: &str = "aes-256-xts";
/// Bytes of a volume key (two AES-256 keys).
pub const KEY_LEN: usize = 64;
/// Overhead of a sealed WAL record: nonce + tag.
pub const SEAL_OVERHEAD: usize = 12 + 16;

#[derive(Debug, thiserror::Error)]
pub enum CryptError {
    #[error("volume key generation {0} is not loaded")]
    NoKey(u8),
    #[error("encryption format {0} is newer than this build (knows {FORMAT}): upgrade owfs")]
    Format(u32),
    #[error("buffer of {0} bytes is not a whole number of 4 KiB blocks")]
    Unaligned(usize),
    #[error("bad volume key: {0}")]
    BadKey(&'static str),
    #[error("encrypted record failed authentication (wrong key or corrupted)")]
    Auth,
    #[error("key provider: {0}")]
    Kms(String),
}

/// Where a block lives: a chunk family (every shard of one stripe version
/// or segment). For stripes: `(owner ino, stripe, version)`; for segment
/// volumes: `(ino, SEG_STRIPE | epoch, segment)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Family {
    pub ino: u64,
    pub stripe: u64,
    pub version: u64,
}

impl Family {
    fn tweak_prefix(&self) -> [u8; 13] {
        let mut h = ring::digest::Context::new(&ring::digest::SHA256);
        h.update(b"owfs-xts-v1");
        h.update(&self.ino.to_le_bytes());
        h.update(&self.stripe.to_le_bytes());
        h.update(&self.version.to_le_bytes());
        let d = h.finish();
        d.as_ref()[..13].try_into().unwrap()
    }
}

/// Blocks per family are numbered in 24 bits (a 64 MiB stripe or segment
/// data area at most; the largest layout today is 16 × 4 MiB).
pub const MAX_BLOCKS: u32 = 1 << 24;

/// A fresh random volume key (both XTS halves differ, as required).
pub fn generate_key() -> Zeroizing<[u8; KEY_LEN]> {
    let rng = SystemRandom::new();
    let mut k = Zeroizing::new([0u8; KEY_LEN]);
    loop {
        rng.fill(&mut k[..]).expect("system RNG");
        if k[..32] != k[32..] {
            return k;
        }
    }
}

struct Gen {
    xts: xts::Xts,
    wal: aead::LessSafeKey,
    /// Masks integrity tags (see `tag_mask`).
    tag: aes::Aes256,
    /// Keyed content ids (see `content_id`).
    id: ring::hmac::Key,
}

impl Gen {
    fn new(key: &[u8]) -> Result<Self, CryptError> {
        let key: &[u8; KEY_LEN] = key.try_into().map_err(|_| CryptError::BadKey("must be 64 bytes"))?;
        let xts = xts::Xts::new(key).ok_or(CryptError::BadKey("XTS halves are equal"))?;
        let salt = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, b"owfs");
        let prk = salt.extract(key);
        let wal_info = [b"owfs-wal-v1".as_slice()];
        let okm = prk.expand(&wal_info, &aead::AES_256_GCM).map_err(|_| CryptError::BadKey("hkdf"))?;
        let wal = aead::LessSafeKey::new(aead::UnboundKey::from(okm));
        let mut tk = Zeroizing::new([0u8; 32]);
        let tag_info = [b"owfs-tag-v1".as_slice()];
        prk.expand(&tag_info, ring::hkdf::HKDF_SHA256)
            .and_then(|o| o.fill(&mut tk[..]))
            .map_err(|_| CryptError::BadKey("hkdf"))?;
        use aes::cipher::KeyInit;
        let tag = aes::Aes256::new((&tk[..]).into());
        let mut ik = Zeroizing::new([0u8; 32]);
        let id_info = [b"owfs-content-id-v1".as_slice()];
        prk.expand(&id_info, ring::hkdf::HKDF_SHA256)
            .and_then(|o| o.fill(&mut ik[..]))
            .map_err(|_| CryptError::BadKey("hkdf"))?;
        let id = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &ik[..]);
        Ok(Self { xts, wal, tag, id })
    }
}

/// The unwrapped keys of one volume (every live generation).
pub struct VolumeCipher {
    gens: BTreeMap<u8, Gen>,
    current: u8,
    rng: SystemRandom,
}

impl std::fmt::Debug for VolumeCipher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VolumeCipher").field("gens", &self.gens.keys().collect::<Vec<_>>()).field("current", &self.current).finish()
    }
}

impl VolumeCipher {
    /// From `(generation, key)` pairs; new data uses the highest generation.
    pub fn new(fmt: u32, keys: impl IntoIterator<Item = (u8, Zeroizing<Vec<u8>>)>) -> Result<Arc<Self>, CryptError> {
        if fmt != FORMAT {
            return Err(CryptError::Format(fmt));
        }
        let mut gens = BTreeMap::new();
        for (g, k) in keys {
            if g == 0 {
                return Err(CryptError::BadKey("generation 0"));
            }
            gens.insert(g, Gen::new(&k)?);
        }
        let current = *gens.keys().next_back().ok_or(CryptError::BadKey("no key generations"))?;
        Ok(Arc::new(Self { gens, current, rng: SystemRandom::new() }))
    }

    /// The generation new data is written with.
    pub fn current(&self) -> u8 {
        self.current
    }

    pub fn has(&self, gen: u8) -> bool {
        self.gens.contains_key(&gen)
    }

    fn gen(&self, g: u8) -> Result<&Gen, CryptError> {
        self.gens.get(&g).ok_or(CryptError::NoKey(g))
    }

    fn each_unit(
        &self,
        gen: u8,
        fam: Family,
        first_block: u32,
        buf: &mut [u8],
        f: impl Fn(&xts::Xts, &mut [u8], [u8; 16]),
    ) -> Result<(), CryptError> {
        if buf.len() % UNIT != 0 {
            return Err(CryptError::Unaligned(buf.len()));
        }
        let g = self.gen(gen)?;
        let prefix = fam.tweak_prefix();
        for (i, unit) in buf.chunks_exact_mut(UNIT).enumerate() {
            let b = first_block + i as u32;
            assert!(b < MAX_BLOCKS, "block {b} beyond the 24-bit tweak space");
            let mut tweak = [0u8; 16];
            tweak[..3].copy_from_slice(&b.to_le_bytes()[..3]);
            tweak[3..].copy_from_slice(&prefix);
            f(&g.xts, unit, tweak);
        }
        Ok(())
    }

    /// Encrypt whole 4 KiB blocks in place: `buf` holds blocks
    /// `first_block..` of `fam`'s data.
    pub fn encrypt_blocks(&self, gen: u8, fam: Family, first_block: u32, buf: &mut [u8]) -> Result<(), CryptError> {
        self.each_unit(gen, fam, first_block, buf, |x, u, t| x.encrypt_unit(u, t))
    }

    /// Inverse of [`encrypt_blocks`](Self::encrypt_blocks).
    pub fn decrypt_blocks(&self, gen: u8, fam: Family, first_block: u32, buf: &mut [u8]) -> Result<(), CryptError> {
        self.each_unit(gen, fam, first_block, buf, |x, u, t| x.decrypt_unit(u, t))
    }

    /// Mask for a per-block integrity tag stored in plaintext metadata
    /// (segment summaries, checkpoints): store `crc32c(plain 4K) ^ mask`.
    /// A CRC of plaintext would otherwise let anyone holding the metadata
    /// confirm guesses of block contents. The mask is a PRF of the block's
    /// place, and places are written once, so it is a one-time pad.
    pub fn tag_mask(&self, gen: u8, fam: Family, index: u32) -> Result<u32, CryptError> {
        use aes::cipher::BlockEncrypt;
        let g = self.gen(gen)?;
        let mut b = [0u8; 16];
        b[..13].copy_from_slice(&fam.tweak_prefix());
        b[13..].copy_from_slice(&index.to_le_bytes()[..3]);
        assert!(index < MAX_BLOCKS);
        let mut blk = aes::Block::from(b);
        g.tag.encrypt_block(&mut blk);
        Ok(u32::from_le_bytes(blk[..4].try_into().unwrap()))
    }

    /// A keyed content id of `data` (HMAC-SHA256 under a key derived from
    /// generation `gen`): equal data gives equal ids under one key (so
    /// content-addressed copies, e.g. backup chunks, still dedup), but
    /// unlike a plain hash it can't be used to confirm a guess of the data.
    pub fn content_id(&self, gen: u8, data: &[u8]) -> Result<[u8; 32], CryptError> {
        let t = ring::hmac::sign(&self.gen(gen)?.id, data);
        Ok(t.as_ref().try_into().expect("HMAC-SHA256 is 32 bytes"))
    }

    /// Seal a write-ahead-log record body with the current generation:
    /// `gen u8 | nonce[12] | ciphertext | tag[16]`. `aad` binds it to its
    /// place (e.g. ino, epoch, sequence).
    pub fn seal(&self, aad: &[u8], plain: &[u8]) -> Vec<u8> {
        let g = self.gen(self.current).expect("current generation is loaded");
        let mut nonce = [0u8; 12];
        self.rng.fill(&mut nonce).expect("system RNG");
        let mut out = Vec::with_capacity(1 + SEAL_OVERHEAD + plain.len());
        out.push(self.current);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(plain);
        let tag = g
            .wal
            .seal_in_place_separate_tag(aead::Nonce::assume_unique_for_key(nonce), aead::Aad::from(aad), &mut out[13..])
            .expect("AES-GCM seal");
        out.extend_from_slice(tag.as_ref());
        out
    }

    /// Open a sealed record (any loaded generation).
    pub fn open(&self, aad: &[u8], sealed: &[u8]) -> Result<Vec<u8>, CryptError> {
        if sealed.len() < 1 + SEAL_OVERHEAD {
            return Err(CryptError::Auth);
        }
        let g = self.gen(sealed[0])?;
        let nonce = aead::Nonce::try_assume_unique_for_key(&sealed[1..13]).map_err(|_| CryptError::Auth)?;
        let mut body = sealed[13..].to_vec();
        let n = g.wal.open_in_place(nonce, aead::Aad::from(aad), &mut body).map_err(|_| CryptError::Auth)?.len();
        body.truncate(n);
        Ok(body)
    }
}

/// Stripe versions of encrypted volumes carry their key generation in the
/// low byte (never 0, so never the hole version).
pub fn version_with_gen(random_version: u64, gen: u8) -> u64 {
    assert_ne!(gen, 0);
    (random_version & !0xff) | gen as u64
}

pub fn gen_of_version(version: u64) -> u8 {
    version as u8
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cipher(gens: &[u8]) -> Arc<VolumeCipher> {
        VolumeCipher::new(
            FORMAT,
            gens.iter().map(|&g| {
                let mut k = vec![0u8; 64];
                k.iter_mut().enumerate().for_each(|(i, b)| *b = (i as u8).wrapping_mul(g).wrapping_add(g));
                (g, Zeroizing::new(k))
            }),
        )
        .unwrap()
    }

    #[test]
    fn blocks_roundtrip_and_depend_on_place() {
        let c = cipher(&[1, 2]);
        assert_eq!(c.current(), 2);
        let fam = Family { ino: 7, stripe: 3, version: 0xabcdef01 };
        let plain: Vec<u8> = (0..4 * UNIT).map(|i| (i % 251) as u8).collect();
        let mut a = plain.clone();
        c.encrypt_blocks(2, fam, 10, &mut a).unwrap();
        assert_ne!(a, plain);
        // Encrypting blocks one at a time gives the same result.
        let mut b = plain.clone();
        for (i, u) in b.chunks_exact_mut(UNIT).enumerate() {
            c.encrypt_blocks(2, fam, 10 + i as u32, u).unwrap();
        }
        assert_eq!(a, b);
        // Same data elsewhere (other block, version, generation) differs.
        let mut x = plain[..UNIT].to_vec();
        c.encrypt_blocks(2, fam, 11, &mut x).unwrap();
        assert_ne!(x, a[..UNIT]);
        let mut y = plain[..UNIT].to_vec();
        c.encrypt_blocks(2, Family { version: fam.version + 1, ..fam }, 10, &mut y).unwrap();
        assert_ne!(y, a[..UNIT]);
        let mut z = plain[..UNIT].to_vec();
        c.encrypt_blocks(1, fam, 10, &mut z).unwrap();
        assert_ne!(z, a[..UNIT]);
        c.decrypt_blocks(2, fam, 10, &mut a).unwrap();
        assert_eq!(a, plain);
        assert!(matches!(c.encrypt_blocks(3, fam, 0, &mut b), Err(CryptError::NoKey(3))));
        assert!(matches!(c.encrypt_blocks(2, fam, 0, &mut b[..100]), Err(CryptError::Unaligned(100))));
    }

    #[test]
    fn content_ids_are_keyed() {
        let (c, d) = (cipher(&[1, 2]), cipher(&[3]));
        let a = c.content_id(2, b"same data").unwrap();
        assert_eq!(a, c.content_id(2, b"same data").unwrap(), "deterministic");
        assert_ne!(a, c.content_id(2, b"other data").unwrap());
        assert_ne!(a, c.content_id(1, b"same data").unwrap(), "per generation");
        assert_ne!(&a[..], &ring::digest::digest(&ring::digest::SHA256, b"same data").as_ref()[..], "not a plain hash");
        assert!(matches!(d.content_id(2, b"x"), Err(CryptError::NoKey(2))));
    }

    #[test]
    fn wal_seal_open() {
        let c = cipher(&[1, 4]);
        let s = c.seal(b"ino7/e1/s9", b"hello world");
        assert_eq!(s[0], 4);
        assert_eq!(s.len(), 11 + 1 + SEAL_OVERHEAD);
        assert_eq!(c.open(b"ino7/e1/s9", &s).unwrap(), b"hello world");
        assert!(matches!(c.open(b"ino7/e1/s10", &s), Err(CryptError::Auth)), "aad binds the record to its place");
        let mut bad = s.clone();
        bad[20] ^= 1;
        assert!(matches!(c.open(b"ino7/e1/s9", &bad), Err(CryptError::Auth)));
        assert_ne!(c.seal(b"a", b"same"), c.seal(b"a", b"same"), "random nonce");
        // An older generation still opens records it sealed.
        let old = cipher(&[1]);
        let s1 = old.seal(b"x", b"old data");
        assert_eq!(c.open(b"x", &s1).unwrap(), b"old data");
    }

    #[test]
    fn tag_masks_differ_by_place_and_key() {
        let c = cipher(&[1, 2]);
        let f = Family { ino: 1, stripe: 1 << 62 | 3, version: 9 };
        let m = c.tag_mask(2, f, 5).unwrap();
        assert_eq!(m, c.tag_mask(2, f, 5).unwrap(), "deterministic");
        assert_ne!(m, c.tag_mask(2, f, 6).unwrap());
        assert_ne!(m, c.tag_mask(1, f, 5).unwrap());
        assert_ne!(m, c.tag_mask(2, Family { version: 10, ..f }, 5).unwrap());
    }

    #[test]
    fn versions_carry_generation() {
        let v = version_with_gen(0x1234_5678_9abc_def0, 3);
        assert_eq!(gen_of_version(v), 3);
        assert_eq!(v >> 8, 0x1234_5678_9abc_def0 >> 8);
        assert_ne!(version_with_gen(0, 1), 0);
    }

    #[test]
    fn rejects_unknown_format_and_bad_keys() {
        assert!(matches!(VolumeCipher::new(2, [(1, Zeroizing::new(vec![1; 64]))]), Err(CryptError::Format(2))));
        assert!(VolumeCipher::new(FORMAT, [(1, Zeroizing::new(vec![1; 64]))]).is_err(), "equal halves");
        assert!(VolumeCipher::new(FORMAT, [(1, Zeroizing::new(vec![1; 32]))]).is_err());
        assert!(VolumeCipher::new(FORMAT, std::iter::empty()).is_err());
        let k = generate_key();
        assert_ne!(k[..32], k[32..]);
    }
}
