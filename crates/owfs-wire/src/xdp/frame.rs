//! Ethernet + IPv4 + UDP around owx frames: built in place in a UMEM frame,
//! parsed straight out of one. No IP options, never fragmented (DF set);
//! UDP checksum 0 (allowed for IPv4; owx payloads carry their own CRCs
//! where it matters, as on TCP).

use std::net::{Ipv4Addr, SocketAddrV4};

pub const ETH_LEN: usize = 14;
pub const IP_LEN: usize = 20;
pub const UDP_LEN: usize = 8;
/// Bytes before the owx header.
pub const HEADERS: usize = ETH_LEN + IP_LEN + UDP_LEN;

/// One direction of a flow: our and the peer's addresses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Path {
    pub src_mac: [u8; 6],
    pub dst_mac: [u8; 6],
    pub src: SocketAddrV4,
    pub dst: SocketAddrV4,
}

fn ip_checksum(h: &[u8]) -> u16 {
    let mut sum: u32 = h.chunks(2).map(|c| u16::from_be_bytes([c[0], c[1]]) as u32).sum();
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}

/// Write the headers for a `payload_len`-byte UDP payload at the start of
/// `buf` (the payload goes at `buf[HEADERS..]`); returns the frame length.
pub fn write_headers(buf: &mut [u8], p: &Path, payload_len: usize, ip_id: u16) -> usize {
    let total = HEADERS + payload_len;
    buf[0..6].copy_from_slice(&p.dst_mac);
    buf[6..12].copy_from_slice(&p.src_mac);
    buf[12..14].copy_from_slice(&0x0800u16.to_be_bytes());
    let ip = &mut buf[ETH_LEN..ETH_LEN + IP_LEN];
    ip[0] = 0x45; // v4, 5 words
    ip[1] = 0;
    ip[2..4].copy_from_slice(&((IP_LEN + UDP_LEN + payload_len) as u16).to_be_bytes());
    ip[4..6].copy_from_slice(&ip_id.to_be_bytes());
    ip[6..8].copy_from_slice(&0x4000u16.to_be_bytes()); // DF
    ip[8] = 64; // TTL
    ip[9] = 17; // UDP
    ip[10..12].copy_from_slice(&[0, 0]);
    ip[12..16].copy_from_slice(&p.src.ip().octets());
    ip[16..20].copy_from_slice(&p.dst.ip().octets());
    let c = ip_checksum(ip);
    ip[10..12].copy_from_slice(&c.to_be_bytes());
    let udp = &mut buf[ETH_LEN + IP_LEN..HEADERS];
    udp[0..2].copy_from_slice(&p.src.port().to_be_bytes());
    udp[2..4].copy_from_slice(&p.dst.port().to_be_bytes());
    udp[4..6].copy_from_slice(&((UDP_LEN + payload_len) as u16).to_be_bytes());
    udp[6..8].copy_from_slice(&[0, 0]);
    total
}

/// A received IPv4/UDP frame: (source MAC, source, destination, payload).
/// None for anything else or a malformed frame.
pub fn parse(frame: &[u8]) -> Option<([u8; 6], SocketAddrV4, SocketAddrV4, &[u8])> {
    if frame.len() < HEADERS || frame[12..14] != [0x08, 0x00] {
        return None;
    }
    let ip = &frame[ETH_LEN..];
    if ip[0] != 0x45 || ip[9] != 17 {
        return None;
    }
    let ip_total = u16::from_be_bytes([ip[2], ip[3]]) as usize;
    let udp = &frame[ETH_LEN + IP_LEN..];
    let udp_len = u16::from_be_bytes([udp[4], udp[5]]) as usize;
    if ip_total < IP_LEN + UDP_LEN || ETH_LEN + ip_total > frame.len() || udp_len != ip_total - IP_LEN {
        return None;
    }
    let mac = frame[6..12].try_into().unwrap();
    let src = SocketAddrV4::new(Ipv4Addr::new(ip[12], ip[13], ip[14], ip[15]), u16::from_be_bytes([udp[0], udp[1]]));
    let dst = SocketAddrV4::new(Ipv4Addr::new(ip[16], ip[17], ip[18], ip[19]), u16::from_be_bytes([udp[2], udp[3]]));
    Some((mac, src, dst, &frame[HEADERS..ETH_LEN + ip_total]))
}

#[cfg(test)]
mod unit {
    use super::*;

    #[test]
    fn headers_roundtrip_with_valid_ip_checksum() {
        let p = Path {
            src_mac: [2, 0, 0, 0, 0, 1],
            dst_mac: [2, 0, 0, 0, 0, 2],
            src: "10.234.0.1:7000".parse().unwrap(),
            dst: "10.234.0.2:7001".parse().unwrap(),
        };
        let mut buf = [0u8; 128];
        let n = write_headers(&mut buf, &p, 5, 9);
        buf[HEADERS..n].copy_from_slice(b"hello");
        assert_eq!(n, HEADERS + 5);
        assert_eq!(ip_checksum(&buf[ETH_LEN..ETH_LEN + IP_LEN]), 0, "checksum over a valid header is 0");
        let (mac, src, dst, payload) = parse(&buf[..n + 10]).unwrap(); // trailing padding ignored
        assert_eq!((mac, src, dst, payload), (p.src_mac, p.src, p.dst, &b"hello"[..]));
        assert!(parse(&buf[..n - 1]).is_none());
    }
}
