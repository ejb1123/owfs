//! XDR (RFC 4506): big-endian, 4-byte aligned.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct XdrError;

impl std::fmt::Display for XdrError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("malformed XDR")
    }
}

impl std::error::Error for XdrError {}

pub type XResult<T> = Result<T, XdrError>;

/// Decoder over a borrowed buffer.
pub struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

fn pad(n: usize) -> usize {
    (4 - n % 4) % 4
}

impl<'a> Reader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }
    pub fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }
    pub fn pos(&self) -> usize {
        self.pos
    }
    fn take(&mut self, n: usize) -> XResult<&'a [u8]> {
        if self.remaining() < n {
            return Err(XdrError);
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    pub fn u32(&mut self) -> XResult<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn i32(&mut self) -> XResult<i32> {
        Ok(self.u32()? as i32)
    }
    pub fn u64(&mut self) -> XResult<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn i64(&mut self) -> XResult<i64> {
        Ok(self.u64()? as i64)
    }
    pub fn bool(&mut self) -> XResult<bool> {
        match self.u32()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(XdrError),
        }
    }
    /// Fixed-length opaque.
    pub fn fixed(&mut self, n: usize) -> XResult<&'a [u8]> {
        let s = self.take(n)?;
        self.take(pad(n))?;
        Ok(s)
    }
    pub fn array<const N: usize>(&mut self) -> XResult<[u8; N]> {
        Ok(self.fixed(N)?.try_into().unwrap())
    }
    /// Variable-length opaque with a maximum.
    pub fn opaque_max(&mut self, max: usize) -> XResult<&'a [u8]> {
        let n = self.u32()? as usize;
        if n > max {
            return Err(XdrError);
        }
        self.fixed(n)
    }
    pub fn opaque(&mut self) -> XResult<&'a [u8]> {
        self.opaque_max(usize::MAX)
    }
    /// A string; must be UTF-8 (owfs names are).
    pub fn string_max(&mut self, max: usize) -> XResult<&'a str> {
        std::str::from_utf8(self.opaque_max(max)?).map_err(|_| XdrError)
    }
    pub fn string(&mut self) -> XResult<&'a str> {
        self.string_max(usize::MAX)
    }
    /// The rest of the buffer (unparsed).
    pub fn rest(&mut self) -> &'a [u8] {
        let s = &self.buf[self.pos..];
        self.pos = self.buf.len();
        s
    }
}

/// Encoder into a growable buffer.
#[derive(Default)]
pub struct Writer {
    pub buf: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Writer { buf: Vec::with_capacity(256) }
    }
    pub fn with_capacity(n: usize) -> Self {
        Writer { buf: Vec::with_capacity(n) }
    }
    pub fn len(&self) -> usize {
        self.buf.len()
    }
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
    pub fn u32(&mut self, v: u32) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i32(&mut self, v: i32) -> &mut Self {
        self.u32(v as u32)
    }
    pub fn u64(&mut self, v: u64) -> &mut Self {
        self.buf.extend_from_slice(&v.to_be_bytes());
        self
    }
    pub fn i64(&mut self, v: i64) -> &mut Self {
        self.u64(v as u64)
    }
    pub fn bool(&mut self, v: bool) -> &mut Self {
        self.u32(v as u32)
    }
    pub fn fixed(&mut self, b: &[u8]) -> &mut Self {
        self.buf.extend_from_slice(b);
        self.buf.extend_from_slice(&[0u8; 3][..pad(b.len())]);
        self
    }
    pub fn opaque(&mut self, b: &[u8]) -> &mut Self {
        self.u32(b.len() as u32);
        self.fixed(b)
    }
    pub fn string(&mut self, s: &str) -> &mut Self {
        self.opaque(s.as_bytes())
    }
    /// Reserve a u32 to fill in later (lengths, counts).
    pub fn placeholder(&mut self) -> usize {
        let at = self.buf.len();
        self.u32(0);
        at
    }
    pub fn patch(&mut self, at: usize, v: u32) {
        self.buf[at..at + 4].copy_from_slice(&v.to_be_bytes());
    }
    pub fn into_inner(self) -> Vec<u8> {
        self.buf
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let mut w = Writer::new();
        w.u32(7).u64(1 << 40).bool(true).opaque(b"abcde").string("hi").fixed(&[1, 2, 3, 4, 5, 6, 7, 8]).i32(-3);
        assert_eq!(w.len() % 4, 0);
        let b = w.into_inner();
        let mut r = Reader::new(&b);
        assert_eq!(r.u32().unwrap(), 7);
        assert_eq!(r.u64().unwrap(), 1 << 40);
        assert!(r.bool().unwrap());
        assert_eq!(r.opaque().unwrap(), b"abcde");
        assert_eq!(r.string().unwrap(), "hi");
        assert_eq!(r.array::<8>().unwrap(), [1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(r.i32().unwrap(), -3);
        assert_eq!(r.remaining(), 0);
        assert!(r.u32().is_err());
    }

    #[test]
    fn rejects_bad_input() {
        let mut w = Writer::new();
        w.u32(100);
        let b = w.into_inner();
        assert!(Reader::new(&b).opaque().is_err()); // length beyond buffer
        assert!(Reader::new(&b).opaque_max(10).is_err());
        assert!(Reader::new(&[0, 0, 0, 2]).bool().is_err());
        let mut w = Writer::new();
        w.opaque(&[0xff, 0xfe]);
        assert!(Reader::new(&w.into_inner()).string().is_err());
    }
}
