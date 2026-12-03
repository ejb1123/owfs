//! AWS Signature Version 4 for S3 (header authentication), both sides:
//! [`sign`] for clients, [`verify`] for servers.
//!
//! Only what S3 needs: the payload hash travels in `x-amz-content-sha256`
//! (a hex SHA-256, or `UNSIGNED-PAYLOAD`), the path is encoded once (S3
//! doesn't double-encode), and the query is canonicalized from its decoded
//! pairs.

use sha2::{Digest, Sha256};

pub const ALGORITHM: &str = "AWS4-HMAC-SHA256";
pub const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// SHA-256 of the empty string.
pub const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

pub fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

pub fn hex(b: &[u8]) -> String {
    const H: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for &x in b {
        s.push(H[(x >> 4) as usize] as char);
        s.push(H[(x & 15) as usize] as char);
    }
    s
}

pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 64];
    if key.len() > 64 {
        k[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        k[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(k.map(|b| b ^ 0x36));
    inner.update(msg);
    let mut outer = Sha256::new();
    outer.update(k.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

/// URI-encode per SigV4: everything but `A-Za-z0-9-_.~` (and `/` when
/// `keep_slash`, for paths) becomes `%XX`.
pub fn uri_encode(s: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) || (keep_slash && b == b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Decode `%XX` (and `+` as a space in queries).
pub fn uri_decode(s: &str, plus_is_space: bool) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => {
                let h = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok());
                match h {
                    Some(v) => {
                        out.push(v);
                        i += 3;
                        continue;
                    }
                    None => out.push(b'%'),
                }
            }
            b'+' if plus_is_space => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Canonical query string from decoded (name, value) pairs.
pub fn canonical_query(pairs: &[(String, String)]) -> String {
    let mut enc: Vec<(String, String)> = pairs.iter().map(|(k, v)| (uri_encode(k, false), uri_encode(v, false))).collect();
    enc.sort();
    enc.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&")
}

/// Parse a raw query string into decoded pairs.
pub fn parse_query(q: &str) -> Vec<(String, String)> {
    q.split('&')
        .filter(|p| !p.is_empty())
        .map(|p| match p.split_once('=') {
            Some((k, v)) => (uri_decode(k, true), uri_decode(v, true)),
            None => (uri_decode(p, true), String::new()),
        })
        .collect()
}

/// What gets signed.
pub struct Request<'a> {
    pub method: &'a str,
    /// Already URI-encoded path, as sent (e.g. `/bucket/some%20key`).
    pub path: &'a str,
    /// Decoded query pairs.
    pub query: &'a [(String, String)],
    /// Headers to sign: (name, value). Names any case; `host`,
    /// `x-amz-date` and `x-amz-content-sha256` must be among them.
    pub headers: &'a [(String, String)],
    /// Hex SHA-256 of the body, or `UNSIGNED-PAYLOAD`.
    pub payload_hash: &'a str,
}

pub struct Signed {
    pub authorization: String,
    pub signature: String,
}

fn canonical(req: &Request) -> (String, String) {
    let mut hs: Vec<(String, String)> =
        req.headers.iter().map(|(k, v)| (k.to_ascii_lowercase(), v.split_whitespace().collect::<Vec<_>>().join(" "))).collect();
    hs.sort();
    let signed: Vec<&str> = hs.iter().map(|(k, _)| k.as_str()).collect();
    let signed = signed.join(";");
    let headers: String = hs.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let path = if req.path.is_empty() { "/" } else { req.path };
    let creq = format!("{}\n{}\n{}\n{}\n{}\n{}", req.method, path, canonical_query(req.query), headers, signed, req.payload_hash);
    (creq, signed)
}

fn signing_key(secret: &str, date: &str, region: &str) -> [u8; 32] {
    let k = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k = hmac_sha256(&k, region.as_bytes());
    let k = hmac_sha256(&k, b"s3");
    hmac_sha256(&k, b"aws4_request")
}

fn signature(req: &Request, amz_date: &str, region: &str, secret: &str) -> (String, String, String) {
    let date = &amz_date[..8.min(amz_date.len())];
    let scope = format!("{date}/{region}/s3/aws4_request");
    let (creq, signed) = canonical(req);
    let sts = format!("{ALGORITHM}\n{amz_date}\n{scope}\n{}", sha256_hex(creq.as_bytes()));
    let sig = hex(&hmac_sha256(&signing_key(secret, date, region), sts.as_bytes()));
    (sig, scope, signed)
}

/// Sign a request. `amz_date` is the `x-amz-date` value (`YYYYMMDDTHHMMSSZ`).
pub fn sign(req: &Request, amz_date: &str, region: &str, access_key: &str, secret: &str) -> Signed {
    let (sig, scope, signed) = signature(req, amz_date, region, secret);
    Signed { authorization: format!("{ALGORITHM} Credential={access_key}/{scope}, SignedHeaders={signed}, Signature={sig}"), signature: sig }
}

/// A parsed `Authorization` header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authorization {
    pub access_key: String,
    pub date: String,
    pub region: String,
    pub service: String,
    pub signed_headers: Vec<String>,
    pub signature: String,
}

pub fn parse_authorization(h: &str) -> Option<Authorization> {
    let rest = h.strip_prefix(ALGORITHM)?.trim();
    let (mut cred, mut signed, mut sig) = (None, None, None);
    for part in rest.split(',') {
        let (k, v) = part.trim().split_once('=')?;
        match k {
            "Credential" => cred = Some(v),
            "SignedHeaders" => signed = Some(v),
            "Signature" => sig = Some(v),
            _ => {}
        }
    }
    let c: Vec<&str> = cred?.split('/').collect();
    if c.len() != 5 || c[4] != "aws4_request" {
        return None;
    }
    Some(Authorization {
        access_key: c[0].into(),
        date: c[1].into(),
        region: c[2].into(),
        service: c[3].into(),
        signed_headers: signed?.split(';').map(String::from).collect(),
        signature: sig?.to_string(),
    })
}

/// Server side: check a request's signature. `lookup` maps an access key
/// to its secret. `headers` are every header received (any case); only the
/// signed ones are used.
pub fn verify(
    method: &str,
    path: &str,
    query: &[(String, String)],
    headers: &[(String, String)],
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<Authorization, &'static str> {
    let get = |name: &str| headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str());
    let auth = parse_authorization(get("authorization").ok_or("no Authorization header")?).ok_or("malformed Authorization")?;
    if auth.service != "s3" {
        return Err("wrong service");
    }
    let secret = lookup(&auth.access_key).ok_or("unknown access key")?;
    let amz_date = get("x-amz-date").ok_or("no x-amz-date")?;
    if !amz_date.starts_with(&auth.date) {
        return Err("date mismatch");
    }
    let payload = get("x-amz-content-sha256").ok_or("no x-amz-content-sha256")?;
    let signed: Vec<(String, String)> = auth
        .signed_headers
        .iter()
        .map(|h| get(h).map(|v| (h.clone(), v.to_string())).ok_or("signed header missing"))
        .collect::<Result<_, _>>()?;
    let req = Request { method, path, query, headers: &signed, payload_hash: payload };
    let (sig, _, _) = signature(&req, amz_date, &auth.region, &secret);
    // Constant time: compare every byte.
    let ok = sig.len() == auth.signature.len() && sig.bytes().zip(auth.signature.bytes()).fold(0u8, |a, (x, y)| a | (x ^ y)) == 0;
    if ok {
        Ok(auth)
    } else {
        Err("signature does not match")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AK: &str = "AKIAIOSFODNN7EXAMPLE";
    const SK: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

    fn h(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
    }

    /// AWS's published example: "GET Object" (S3 API reference, Signature
    /// Version 4, "Examples: Signature Calculations").
    #[test]
    fn aws_get_object_vector() {
        let headers = h(&[
            ("Host", "examplebucket.s3.amazonaws.com"),
            ("Range", "bytes=0-9"),
            ("x-amz-content-sha256", EMPTY_SHA256),
            ("x-amz-date", "20130524T000000Z"),
        ]);
        let req = Request { method: "GET", path: "/test.txt", query: &[], headers: &headers, payload_hash: EMPTY_SHA256 };
        let s = sign(&req, "20130524T000000Z", "us-east-1", AK, SK);
        assert_eq!(s.signature, "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41");
        assert_eq!(
            s.authorization,
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    /// AWS's published example: "GET Bucket (List Objects)" with a query.
    #[test]
    fn aws_list_objects_vector() {
        let headers = h(&[
            ("Host", "examplebucket.s3.amazonaws.com"),
            ("x-amz-content-sha256", EMPTY_SHA256),
            ("x-amz-date", "20130524T000000Z"),
        ]);
        let q = h(&[("max-keys", "2"), ("prefix", "J")]);
        let req = Request { method: "GET", path: "/", query: &q, headers: &headers, payload_hash: EMPTY_SHA256 };
        let s = sign(&req, "20130524T000000Z", "us-east-1", AK, SK);
        assert_eq!(s.signature, "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7");
    }

    #[test]
    fn verify_roundtrip_and_tamper() {
        let body_hash = sha256_hex(b"hello");
        let headers = h(&[("host", "127.0.0.1:9000"), ("x-amz-content-sha256", &body_hash), ("x-amz-date", "20261203T101500Z")]);
        let q = h(&[("partNumber", "1"), ("uploadId", "a b/c")]);
        let req = Request { method: "PUT", path: "/b/k%20ey", query: &q, headers: &headers, payload_hash: &body_hash };
        let s = sign(&req, "20261203T101500Z", "us-east-1", AK, SK);
        let mut got = headers.clone();
        got.push(("Authorization".into(), s.authorization.clone()));
        let lookup = |k: &str| (k == AK).then(|| SK.to_string());
        let a = verify("PUT", "/b/k%20ey", &q, &got, lookup).unwrap();
        assert_eq!(a.region, "us-east-1");
        assert!(verify("GET", "/b/k%20ey", &q, &got, lookup).is_err(), "method is signed");
        assert!(verify("PUT", "/b/other", &q, &got, lookup).is_err(), "path is signed");
        assert!(verify("PUT", "/b/k%20ey", &h(&[("partNumber", "2")]), &got, lookup).is_err(), "query is signed");
        assert!(verify("PUT", "/b/k%20ey", &q, &got, |_| Some("wrong".into())).is_err(), "secret matters");
    }

    #[test]
    fn encoding() {
        assert_eq!(uri_encode("a b/c~d+e", true), "a%20b/c~d%2Be");
        assert_eq!(uri_encode("a b/c", false), "a%20b%2Fc");
        assert_eq!(uri_decode("a%20b%2Fc+d", true), "a b/c d");
        assert_eq!(uri_decode("100%", false), "100%");
        assert_eq!(parse_query("list-type=2&prefix=a%2Fb&x"), h(&[("list-type", "2"), ("prefix", "a/b"), ("x", "")]));
        assert_eq!(canonical_query(&h(&[("b", "2"), ("a", "x y")])), "a=x%20y&b=2");
    }
}
