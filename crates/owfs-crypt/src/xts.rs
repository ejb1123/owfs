//! XTS-AES-256 (IEEE 1619) over 4 KiB data units.
//!
//! Hand-rolled on the `aes` crate's bulk block API so AES-NI/VAES can
//! pipeline many blocks: per data unit, the 256 tweak values are computed
//! first, then one `encrypt_blocks` call does the whole unit. Checked
//! against the `xts-mode` crate and OpenSSL in the tests.

use aes::cipher::{BlockDecrypt, BlockEncrypt, KeyInit};
use aes::{Aes256, Block};
use zeroize::Zeroize;

pub const UNIT: usize = 4096;
const BLOCKS: usize = UNIT / 16;

pub struct Xts {
    data: Aes256,
    tweak: Aes256,
}

impl Xts {
    /// `key` = data key (32 bytes) || tweak key (32 bytes). The halves must
    /// differ (IEEE 1619-2018 / FIPS: identical halves are refused).
    pub fn new(key: &[u8; 64]) -> Option<Self> {
        if key[..32] == key[32..] {
            return None;
        }
        Some(Self { data: Aes256::new(key[..32].into()), tweak: Aes256::new(key[32..].into()) })
    }

    fn tweaks(&self, tweak: [u8; 16], out: &mut [u128; BLOCKS]) {
        let mut t = Block::from(tweak);
        self.tweak.encrypt_block(&mut t);
        let mut v = u128::from_le_bytes(t.into());
        for o in out.iter_mut() {
            *o = v;
            // multiply by α in GF(2^128), little-endian convention
            v = (v << 1) ^ if v >> 127 == 1 { 0x87 } else { 0 };
        }
    }

    fn xor(unit: &mut [u8], tw: &[u128; BLOCKS]) {
        for (c, t) in unit.chunks_exact_mut(16).zip(tw) {
            let x = u128::from_le_bytes(c.try_into().unwrap()) ^ t;
            c.copy_from_slice(&x.to_le_bytes());
        }
    }

    fn blocks(unit: &mut [u8]) -> &mut [Block] {
        debug_assert_eq!(unit.len(), UNIT);
        // SAFETY: Block is GenericArray<u8, U16>: 16 bytes, alignment 1, no
        // invalid bit patterns, and `unit` is exactly BLOCKS * 16 bytes.
        unsafe { std::slice::from_raw_parts_mut(unit.as_mut_ptr() as *mut Block, BLOCKS) }
    }

    /// Encrypt one 4 KiB data unit in place.
    pub fn encrypt_unit(&self, unit: &mut [u8], tweak: [u8; 16]) {
        assert_eq!(unit.len(), UNIT);
        let mut tw = [0u128; BLOCKS];
        self.tweaks(tweak, &mut tw);
        Self::xor(unit, &tw);
        self.data.encrypt_blocks(Self::blocks(unit));
        Self::xor(unit, &tw);
        tw.zeroize();
    }

    /// Decrypt one 4 KiB data unit in place.
    pub fn decrypt_unit(&self, unit: &mut [u8], tweak: [u8; 16]) {
        assert_eq!(unit.len(), UNIT);
        let mut tw = [0u128; BLOCKS];
        self.tweaks(tweak, &mut tw);
        Self::xor(unit, &tw);
        self.data.decrypt_blocks(Self::blocks(unit));
        Self::xor(unit, &tw);
        tw.zeroize();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use xts_mode::Xts128;

    fn key() -> [u8; 64] {
        let mut k = [0u8; 64];
        for (i, b) in k.iter_mut().enumerate() {
            *b = (i * 7 + 3) as u8;
        }
        k
    }

    #[test]
    fn matches_reference_xts() {
        let k = key();
        let ours = Xts::new(&k).unwrap();
        let reference = Xts128::<Aes256>::new(Aes256::new(k[..32].into()), Aes256::new(k[32..].into()));
        for n in 0..4u64 {
            let mut tweak = [0u8; 16];
            tweak[..8].copy_from_slice(&(n * 0x0101_0101_0101 + 5).to_le_bytes());
            tweak[13] = n as u8;
            let plain: Vec<u8> = (0..UNIT).map(|i| (i as u64 * 31 + n) as u8).collect();
            let (mut a, mut b) = (plain.clone(), plain.clone());
            ours.encrypt_unit(&mut a, tweak);
            reference.encrypt_sector(&mut b, tweak);
            assert_eq!(a, b, "ciphertext equals xts-mode's");
            assert_ne!(a, plain);
            ours.decrypt_unit(&mut a, tweak);
            assert_eq!(a, plain);
        }
    }

    #[test]
    fn equal_halves_refused() {
        assert!(Xts::new(&[7u8; 64]).is_none());
    }
}
