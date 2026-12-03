//! Compatibility rules for everything owfs persists or speaks.
//!
//! Every on-device structure (chunk store, metadata journal) carries a major
//! **version** and three **feature masks**, the way ext4 does:
//!
//! | mask        | a reader that doesn't know a bit set here... |
//! |-------------|----------------------------------------------|
//! | `compat`    | ignores it: the change is invisible to old code |
//! | `ro_compat` | may read but must not write (it would corrupt the feature) |
//! | `incompat`  | must refuse: it can't even read correctly |
//!
//! A new on-disk feature picks the weakest mask that is safe, so most changes
//! never need a migration. A major version bump is for changes that can't be
//! expressed as a feature and need an offline conversion.
//!
//! Devices written before feature masks existed have zeros in those bytes,
//! which reads as "no features": they stay valid.

use thiserror::Error;

/// Release this binary was built from (recorded in superblocks for support).
pub const BUILD: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Features {
    pub compat: u64,
    pub ro_compat: u64,
    pub incompat: u64,
}

impl Features {
    pub const NONE: Self = Self { compat: 0, ro_compat: 0, incompat: 0 };

    /// 24 bytes, little-endian: compat, ro_compat, incompat.
    pub fn encode(&self, b: &mut [u8]) {
        b[0..8].copy_from_slice(&self.compat.to_le_bytes());
        b[8..16].copy_from_slice(&self.ro_compat.to_le_bytes());
        b[16..24].copy_from_slice(&self.incompat.to_le_bytes());
    }

    pub fn decode(b: &[u8]) -> Self {
        let at = |o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
        Self { compat: at(0), ro_compat: at(8), incompat: at(16) }
    }
}

/// How a structure may be opened by this binary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    ReadWrite,
    /// Readable, but a feature this binary doesn't know forbids writes.
    ReadOnly { unknown_ro_compat: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum FormatError {
    #[error("{what}: on-disk version {found} is newer than this owfs supports ({supported}); upgrade owfs")]
    TooNew { what: &'static str, found: u32, supported: u32 },
    #[error("{what}: on-disk version {found} is too old for this owfs (oldest supported {oldest}); run the upgrade tool from an older release first")]
    TooOld { what: &'static str, found: u32, oldest: u32 },
    #[error("{what}: uses features this owfs doesn't know (incompat bits {unknown:#x}); upgrade owfs")]
    Incompatible { what: &'static str, unknown: u64 },
}

/// What a binary understands for one kind of structure.
#[derive(Debug, Clone, Copy)]
pub struct Support {
    pub what: &'static str,
    /// Oldest major version this binary can open.
    pub oldest: u32,
    /// Version this binary writes on format.
    pub current: u32,
    /// Feature bits this binary understands.
    pub known: Features,
}

impl Support {
    /// Decide whether (and how) a structure with this header may be opened.
    pub fn check(&self, version: u32, have: Features) -> Result<Access, FormatError> {
        let what = self.what;
        if version > self.current {
            return Err(FormatError::TooNew { what, found: version, supported: self.current });
        }
        if version < self.oldest {
            return Err(FormatError::TooOld { what, found: version, oldest: self.oldest });
        }
        let unknown = have.incompat & !self.known.incompat;
        if unknown != 0 {
            return Err(FormatError::Incompatible { what, unknown });
        }
        let unknown_ro_compat = have.ro_compat & !self.known.ro_compat;
        Ok(if unknown_ro_compat != 0 { Access::ReadOnly { unknown_ro_compat } } else { Access::ReadWrite })
    }
}

/// Write a short string into a fixed field, zero padded (truncated if long).
pub fn put_str(b: &mut [u8], s: &str) {
    b.fill(0);
    let n = s.len().min(b.len());
    b[..n].copy_from_slice(&s.as_bytes()[..n]);
}

/// Read a zero-padded string field.
pub fn get_str(b: &[u8]) -> String {
    let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
    String::from_utf8_lossy(&b[..end]).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Support = Support {
        what: "test",
        oldest: 2,
        current: 3,
        known: Features { compat: 0b1, ro_compat: 0b1, incompat: 0b1 },
    };

    #[test]
    fn rules() {
        let f = |compat, ro_compat, incompat| Features { compat, ro_compat, incompat };
        assert_eq!(S.check(3, Features::NONE), Ok(Access::ReadWrite));
        assert_eq!(S.check(2, f(0b1, 0b1, 0b1)), Ok(Access::ReadWrite));
        // Unknown compat bits are harmless.
        assert_eq!(S.check(3, f(0b110, 0, 0)), Ok(Access::ReadWrite));
        // Unknown ro_compat: read only.
        assert_eq!(S.check(3, f(0, 0b101, 0)), Ok(Access::ReadOnly { unknown_ro_compat: 0b100 }));
        // Unknown incompat: refuse.
        assert!(matches!(S.check(3, f(0, 0, 0b10)), Err(FormatError::Incompatible { unknown: 0b10, .. })));
        assert!(matches!(S.check(4, Features::NONE), Err(FormatError::TooNew { .. })));
        assert!(matches!(S.check(1, Features::NONE), Err(FormatError::TooOld { .. })));
    }

    #[test]
    fn encoding() {
        let f = Features { compat: 1, ro_compat: 2, incompat: 3 };
        let mut b = [0u8; 24];
        f.encode(&mut b);
        assert_eq!(Features::decode(&b), f);
        assert_eq!(Features::decode(&[0u8; 24]), Features::NONE);
        let mut s = [0u8; 8];
        put_str(&mut s, "0.1.0");
        assert_eq!(get_str(&s), "0.1.0");
        put_str(&mut s, "much-too-long");
        assert_eq!(get_str(&s), "much-too");
    }
}
