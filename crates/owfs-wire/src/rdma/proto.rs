//! RDMA message formats. Plain byte layouts, so they are tested on every
//! platform; the verbs code that moves them lives in `imp` (Linux).
//!
//! ```text
//! connect private data  C->S  "OWD1" | min_ver u16 | max_ver u16 | 0u8 x2 | sha256(token) [32]   (42 bytes)
//! accept private data   S->C  status u8 (0) | version u16 | recv_depth u16 | max_payload u32      (9 bytes)
//! reject private data   S->C  status u8 | version u16 (server's max)
//! request (SEND)        C->S  request header [40] | addr u64 | rkey u32 | len u32 | inline[hdr.len]
//! response (SEND)       S->C  response header [16]
//! ```
//! The request header is the TCP one; its `len` counts only the inline bytes
//! (GET_RANGE's `first u32 | count u32`). The descriptor names a region of
//! the client's registered pool: for PUT the shard to RDMA-READ (`len` =
//! its size); for GET and GET_RANGE where to RDMA-WRITE the reply body
//! (`len` = capacity). The response's `len` is the number of body bytes
//! written (the same body as on TCP), or for `TooLarge` the size needed.
//!
//! The token travels as a SHA-256 digest because rdma_cm leaves only 56
//! bytes of private data for a connect request. Like the TCP handshake this
//! authenticates the peer, it doesn't encrypt.

use crate::{u32_at, u64_at, REQ_HDR, RESP_HDR};
use sha2::{Digest, Sha256};

pub const CONNECT_LEN: usize = 42;
pub const ACCEPT_LEN: usize = 9;
pub const REJECT_LEN: usize = 3;
/// Request descriptor after the header.
pub const DESC_LEN: usize = 16;
/// Largest inline part of a request.
pub const MAX_INLINE: usize = 8;
pub const MAX_REQ: usize = REQ_HDR + DESC_LEN + MAX_INLINE;
pub const RESP_LEN: usize = RESP_HDR;

pub fn token_digest(token: Option<&str>) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(b"owfs-rdma-token\0");
    h.update(token.unwrap_or("").as_bytes());
    h.finalize().into()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectReq {
    pub min: u16,
    pub max: u16,
    pub digest: [u8; 32],
}

impl ConnectReq {
    pub fn encode(&self) -> [u8; CONNECT_LEN] {
        let mut b = [0u8; CONNECT_LEN];
        b[0..4].copy_from_slice(crate::MAGIC);
        b[4..6].copy_from_slice(&self.min.to_le_bytes());
        b[6..8].copy_from_slice(&self.max.to_le_bytes());
        b[10..42].copy_from_slice(&self.digest);
        b
    }

    /// None if it isn't an owfs connect request.
    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() < CONNECT_LEN || &b[0..4] != crate::MAGIC {
            return None;
        }
        Some(Self {
            min: u16::from_le_bytes([b[4], b[5]]),
            max: u16::from_le_bytes([b[6], b[7]]),
            digest: b[10..42].try_into().unwrap(),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Accept {
    pub version: u16,
    /// Receive buffers the server keeps posted: the client's in-flight limit.
    pub recv_depth: u16,
    /// Largest PUT/GET body the server takes.
    pub max_payload: u32,
}

impl Accept {
    pub fn encode(&self) -> [u8; ACCEPT_LEN] {
        let mut b = [0u8; ACCEPT_LEN];
        b[1..3].copy_from_slice(&self.version.to_le_bytes());
        b[3..5].copy_from_slice(&self.recv_depth.to_le_bytes());
        b[5..9].copy_from_slice(&self.max_payload.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8]) -> Option<Self> {
        if b.len() < ACCEPT_LEN || b[0] != 0 {
            return None;
        }
        Some(Self {
            version: u16::from_le_bytes([b[1], b[2]]),
            recv_depth: u16::from_le_bytes([b[3], b[4]]),
            max_payload: u32_at(b, 5),
        })
    }
}

pub fn encode_reject(status: crate::Status, version: u16) -> [u8; REJECT_LEN] {
    let v = version.to_le_bytes();
    [status as u8, v[0], v[1]]
}

/// (status, server's max version), if the reject came from an owfs server.
pub fn decode_reject(b: &[u8]) -> Option<(crate::Status, u16)> {
    (b.len() >= REJECT_LEN && b[0] != 0).then(|| (crate::Status::from_u8(b[0]), u16::from_le_bytes([b[1], b[2]])))
}

/// Where a request's data is (PUT) or goes (GET, GET_RANGE).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Desc {
    pub addr: u64,
    pub rkey: u32,
    pub len: u32,
}

/// A request message: the TCP header with `len` = inline bytes, the
/// descriptor, then the inline bytes.
pub fn encode_request(hdr: &[u8; REQ_HDR], desc: Desc, inline: &[u8]) -> ([u8; MAX_REQ], usize) {
    assert!(inline.len() <= MAX_INLINE);
    let mut b = [0u8; MAX_REQ];
    b[..REQ_HDR].copy_from_slice(hdr);
    b[4..8].copy_from_slice(&(inline.len() as u32).to_le_bytes());
    b[REQ_HDR..REQ_HDR + 8].copy_from_slice(&desc.addr.to_le_bytes());
    b[REQ_HDR + 8..REQ_HDR + 12].copy_from_slice(&desc.rkey.to_le_bytes());
    b[REQ_HDR + 12..REQ_HDR + 16].copy_from_slice(&desc.len.to_le_bytes());
    let n = REQ_HDR + DESC_LEN + inline.len();
    b[REQ_HDR + DESC_LEN..n].copy_from_slice(inline);
    (b, n)
}

/// Split a request message into (header, descriptor, inline bytes).
pub fn decode_request(m: &[u8]) -> Option<([u8; REQ_HDR], Desc, &[u8])> {
    if m.len() < REQ_HDR + DESC_LEN {
        return None;
    }
    let hdr: [u8; REQ_HDR] = m[..REQ_HDR].try_into().unwrap();
    let n = u32_at(&hdr, 4) as usize;
    let inline = m.get(REQ_HDR + DESC_LEN..REQ_HDR + DESC_LEN + n)?;
    let desc = Desc { addr: u64_at(m, REQ_HDR), rkey: u32_at(m, REQ_HDR + 8), len: u32_at(m, REQ_HDR + 12) };
    Some((hdr, desc, inline))
}

pub fn encode_response(id: u64, status: crate::Status, len: u32) -> [u8; RESP_LEN] {
    let mut rh = [0u8; RESP_LEN];
    rh[0..8].copy_from_slice(&id.to_le_bytes());
    rh[8] = status as u8;
    rh[12..16].copy_from_slice(&len.to_le_bytes());
    rh
}

/// (id, status, len)
pub fn decode_response(m: &[u8]) -> Option<(u64, crate::Status, u32)> {
    (m.len() >= RESP_LEN).then(|| (u64_at(m, 0), crate::Status::from_u8(m[8]), u32_at(m, 12)))
}

/// Body size of a GET_RANGE reply for `count` blocks (`n | crcs | data`).
pub fn range_capacity(count: u32) -> usize {
    4 + count as usize * (4 + crate::RANGE_BLOCK)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{encode_req, Op, Status};
    use owfs_core::{ChunkId, StripeId};

    #[test]
    fn connect_fits_rdma_cm_private_data() {
        // rdma_cm leaves 56 bytes for a REQ, 196 for a REP, 148 for a REJ.
        const _: () = assert!(CONNECT_LEN <= 56 && ACCEPT_LEN <= 196 && REJECT_LEN <= 148);
        let c = ConnectReq { min: 1, max: 3, digest: token_digest(Some("s3cret")) };
        assert_eq!(ConnectReq::decode(&c.encode()), Some(c));
        assert_eq!(ConnectReq::decode(b"HTTP/1.1 GET / and more bytes than forty-two..."), None);
        assert_ne!(token_digest(Some("a")), token_digest(Some("b")));
        assert_eq!(token_digest(None), token_digest(Some("")));
    }

    #[test]
    fn accept_and_reject_roundtrip() {
        let a = Accept { version: 3, recv_depth: 128, max_payload: 1 << 20 };
        assert_eq!(Accept::decode(&a.encode()), Some(a));
        let r = encode_reject(Status::Denied, 3);
        assert_eq!(decode_reject(&r), Some((Status::Denied, 3)));
        assert_eq!(Accept::decode(&r), None, "a reject is not an accept");
        assert_eq!(decode_reject(&[]), None, "a reject from rdma_cm itself has no owfs data");
    }

    #[test]
    fn request_and_response_roundtrip() {
        let c = ChunkId { stripe: StripeId { inode: 9, stripe: 8 }, version: 7, index: 3 };
        let hdr = encode_req(Op::GetRange, &c, 42, 0);
        let d = Desc { addr: 0xdead_beef_0000, rkey: 77, len: range_capacity(2) as u32 };
        let mut inline = 5u32.to_le_bytes().to_vec();
        inline.extend_from_slice(&2u32.to_le_bytes());
        let (m, n) = encode_request(&hdr, d, &inline);
        assert!(n <= MAX_REQ);
        let (h, d2, inl) = decode_request(&m[..n]).unwrap();
        assert_eq!((h[0], u64_at(&h, 8), d2, inl), (Op::GetRange as u8, 42, d, &inline[..]));
        assert!(decode_request(&m[..n - 1]).is_none(), "truncated inline part");
        let r = encode_response(42, Status::TooLarge, 123);
        assert_eq!(decode_response(&r), Some((42, Status::TooLarge, 123)));
    }
}
