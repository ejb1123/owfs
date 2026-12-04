//! owx frame header (docs/design-afxdp.md): 24 bytes after eth/ipv4/udp,
//! little-endian like the rest of owfs's wire formats.
//!
//! ```text
//! magic u16 | flags u8 | kind u8 | conn u32 | seq u32 | ack u32 | sack u32 | len u16 | win u16
//! ```
//!
//! `ack` is cumulative (every frame below it arrived), `sack` bit i means
//! frame `ack + 1 + i` arrived too, `win` is the receiver's free frames past
//! `ack`, `len` the payload bytes that follow the header.

pub const MAGIC: u16 = 0x584f; // "OX"
pub const HEADER_LEN: usize = 24;

/// Last frame of a message (requests and responses are messages).
pub const FLAG_END: u8 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    /// Handshake: payload = token digest + version range (as RDMA's).
    Connect = 1,
    Accept = 2,
    Reject = 3,
    Data = 4,
    /// Acknowledgement only (no payload).
    Ack = 5,
    Close = 6,
}

impl Kind {
    fn from_u8(v: u8) -> Option<Kind> {
        Some(match v {
            1 => Kind::Connect,
            2 => Kind::Accept,
            3 => Kind::Reject,
            4 => Kind::Data,
            5 => Kind::Ack,
            6 => Kind::Close,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub flags: u8,
    pub kind: Kind,
    pub conn: u32,
    pub seq: u32,
    pub ack: u32,
    pub sack: u32,
    pub len: u16,
    pub win: u16,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DecodeError {
    Short,
    Magic,
    Kind(u8),
    /// `len` claims more payload than the frame has.
    Length,
}

impl Header {
    pub fn encode(&self, out: &mut [u8]) {
        out[0..2].copy_from_slice(&MAGIC.to_le_bytes());
        out[2] = self.flags;
        out[3] = self.kind as u8;
        out[4..8].copy_from_slice(&self.conn.to_le_bytes());
        out[8..12].copy_from_slice(&self.seq.to_le_bytes());
        out[12..16].copy_from_slice(&self.ack.to_le_bytes());
        out[16..20].copy_from_slice(&self.sack.to_le_bytes());
        out[20..22].copy_from_slice(&self.len.to_le_bytes());
        out[22..24].copy_from_slice(&self.win.to_le_bytes());
    }

    /// Header and payload of one frame (the UDP payload).
    pub fn decode(frame: &[u8]) -> Result<(Header, &[u8]), DecodeError> {
        if frame.len() < HEADER_LEN {
            return Err(DecodeError::Short);
        }
        let u16_at = |i: usize| u16::from_le_bytes([frame[i], frame[i + 1]]);
        let u32_at = |i: usize| u32::from_le_bytes(frame[i..i + 4].try_into().unwrap());
        if u16_at(0) != MAGIC {
            return Err(DecodeError::Magic);
        }
        let kind = Kind::from_u8(frame[3]).ok_or(DecodeError::Kind(frame[3]))?;
        let h = Header {
            flags: frame[2],
            kind,
            conn: u32_at(4),
            seq: u32_at(8),
            ack: u32_at(12),
            sack: u32_at(16),
            len: u16_at(20),
            win: u16_at(22),
        };
        let payload = frame.get(HEADER_LEN..HEADER_LEN + h.len as usize).ok_or(DecodeError::Length)?;
        Ok((h, payload))
    }
}

/// Serial-number comparison: `a` is before `b`, across the u32 wrap.
pub fn seq_lt(a: u32, b: u32) -> bool {
    (a.wrapping_sub(b) as i32) < 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_roundtrip_and_rejects() {
        let h = Header { flags: FLAG_END, kind: Kind::Data, conn: 7, seq: u32::MAX, ack: 3, sack: 0x8000_0001, len: 5, win: 256 };
        let mut buf = [0u8; HEADER_LEN + 5];
        h.encode(&mut buf);
        buf[HEADER_LEN..].copy_from_slice(b"hello");
        let (d, p) = Header::decode(&buf).unwrap();
        assert_eq!(d, h);
        assert_eq!(p, b"hello");
        assert_eq!(Header::decode(&buf[..HEADER_LEN + 4]), Err(DecodeError::Length));
        assert_eq!(Header::decode(&buf[..10]), Err(DecodeError::Short));
        let mut bad = buf;
        bad[0] = 0;
        assert_eq!(Header::decode(&bad), Err(DecodeError::Magic));
        let mut bad = buf;
        bad[3] = 99;
        assert_eq!(Header::decode(&bad), Err(DecodeError::Kind(99)));
    }

    #[test]
    fn serial_comparison_wraps() {
        assert!(seq_lt(1, 2));
        assert!(!seq_lt(2, 2));
        assert!(seq_lt(u32::MAX, 0));
        assert!(seq_lt(u32::MAX - 5, 10));
        assert!(!seq_lt(10, u32::MAX - 5));
    }
}
