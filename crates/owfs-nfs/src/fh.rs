//! File handles: `[version=1][export u8][fsid u64][ino u64][generation u64]`.
//! Valid on every gateway (no server state), so NFSv3 clients survive a
//! gateway failover.

use owfs_vfs::Attr;

pub const FH_LEN: usize = 26;
const VERSION: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Fh {
    pub export: u8,
    pub fsid: u64,
    pub ino: u64,
    pub generation: u64,
}

impl Fh {
    pub fn of(export: u8, a: &Attr) -> Self {
        Fh { export, fsid: a.fsid, ino: a.ino, generation: a.generation }
    }

    pub fn encode(&self) -> [u8; FH_LEN] {
        let mut b = [0u8; FH_LEN];
        b[0] = VERSION;
        b[1] = self.export;
        b[2..10].copy_from_slice(&self.fsid.to_be_bytes());
        b[10..18].copy_from_slice(&self.ino.to_be_bytes());
        b[18..26].copy_from_slice(&self.generation.to_be_bytes());
        b
    }

    /// `None` for a handle we never issued (BADHANDLE).
    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() != FH_LEN || b[0] != VERSION {
            return None;
        }
        Some(Fh {
            export: b[1],
            fsid: u64::from_be_bytes(b[2..10].try_into().unwrap()),
            ino: u64::from_be_bytes(b[10..18].try_into().unwrap()),
            generation: u64::from_be_bytes(b[18..26].try_into().unwrap()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let f = Fh { export: 3, fsid: 9, ino: 1 << 41 | 5, generation: 77 };
        assert_eq!(Fh::decode(&f.encode()), Some(f));
        assert_eq!(Fh::decode(&[0; 26]), None);
        assert_eq!(Fh::decode(&f.encode()[..20]), None);
    }
}
