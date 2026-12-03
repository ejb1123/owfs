//! A small S3 client: AWS Signature V4, path-style (MinIO, Ceph RGW, most
//! on-premises stores) or virtual-host-style (AWS) addressing, the handful
//! of operations owfs needs (put, ranged get, head, delete, list v2,
//! multipart upload), retries with backoff on throttling and server errors.
//!
//! [`testserver`] (feature `server`) is an in-process S3 server for tests.
//! See docs/design-tiering.md.

pub mod sigv4;
pub mod time;
mod xml;
#[cfg(feature = "server")]
pub mod testserver;

use bytes::Bytes;
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum S3Error {
    #[error("not found")]
    NotFound,
    #[error("S3 {status}: {code}: {message}")]
    Http { status: u16, code: String, message: String },
    #[error("S3 transport: {0}")]
    Transport(String),
    #[error("{0}")]
    Invalid(String),
}

impl S3Error {
    fn retryable(&self) -> bool {
        match self {
            S3Error::Transport(_) => true,
            S3Error::Http { status, .. } => *status >= 500 || *status == 429 || *status == 408,
            _ => false,
        }
    }
}

pub type Result<T> = std::result::Result<T, S3Error>;

#[derive(Clone, PartialEq, Eq)]
pub struct Credentials {
    pub access_key: String,
    pub secret_key: String,
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Credentials({}, <secret>)", self.access_key)
    }
}

impl Credentials {
    pub fn new(access_key: &str, secret_key: &str) -> Self {
        Self { access_key: access_key.into(), secret_key: secret_key.into() }
    }

    /// Credentials for a named target, never from metadata:
    /// 1. env `OWFS_S3_<NAME>_ACCESS_KEY_ID` / `OWFS_S3_<NAME>_SECRET_ACCESS_KEY`
    ///    (name upper-cased, other than `[A-Z0-9]` → `_`);
    /// 2. file `$OWFS_S3_CREDENTIALS_DIR/<name>` (default `/etc/owfs/s3`):
    ///    `AWS_ACCESS_KEY_ID=...` and `AWS_SECRET_ACCESS_KEY=...` lines;
    /// 3. env `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`.
    pub fn lookup(target: &str) -> Option<Self> {
        let up: String = target.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_uppercase() } else { '_' }).collect();
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        if let (Some(a), Some(s)) = (env(&format!("OWFS_S3_{up}_ACCESS_KEY_ID")), env(&format!("OWFS_S3_{up}_SECRET_ACCESS_KEY"))) {
            return Some(Self { access_key: a, secret_key: s });
        }
        let dir = env("OWFS_S3_CREDENTIALS_DIR").unwrap_or_else(|| "/etc/owfs/s3".into());
        if !target.contains('/') && !target.starts_with('.') {
            if let Ok(text) = std::fs::read_to_string(std::path::Path::new(&dir).join(target)) {
                if let Some(c) = Self::parse(&text) {
                    return Some(c);
                }
            }
        }
        match (env("AWS_ACCESS_KEY_ID"), env("AWS_SECRET_ACCESS_KEY")) {
            (Some(a), Some(s)) => Some(Self { access_key: a, secret_key: s }),
            _ => None,
        }
    }

    /// `KEY=value` lines (`export ` prefixes, quotes and comments allowed).
    pub fn parse(text: &str) -> Option<Self> {
        let (mut a, mut s) = (None, None);
        for line in text.lines() {
            let line = line.trim();
            let line = line.strip_prefix("export ").unwrap_or(line);
            if line.starts_with('#') {
                continue;
            }
            let Some((k, v)) = line.split_once('=') else { continue };
            let v = v.trim().trim_matches('"').trim_matches('\'').to_string();
            match k.trim() {
                "AWS_ACCESS_KEY_ID" | "access_key" => a = Some(v),
                "AWS_SECRET_ACCESS_KEY" | "secret_key" => s = Some(v),
                _ => {}
            }
        }
        Some(Self { access_key: a?, secret_key: s? })
    }
}

/// Where a bucket is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// `http://host:port` or `https://host` (no path).
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    /// `bucket.host/key` instead of `host/bucket/key`.
    pub virtual_host: bool,
}

impl Config {
    pub fn new(endpoint: &str, bucket: &str) -> Self {
        Self { endpoint: endpoint.trim_end_matches('/').into(), bucket: bucket.into(), region: "us-east-1".into(), virtual_host: false }
    }
}

/// One object in a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectInfo {
    pub key: String,
    pub size: u64,
    /// Unix seconds.
    pub last_modified: u64,
    pub etag: String,
}

#[derive(Clone)]
pub struct S3 {
    cfg: Config,
    creds: Credentials,
    http: reqwest::Client,
    /// (scheme, host header value) of the endpoint, for signing.
    scheme: String,
    host: String,
    attempts: usize,
}

impl std::fmt::Debug for S3 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S3({}/{})", self.cfg.endpoint, self.cfg.bucket)
    }
}

fn backoff(attempt: usize) -> Duration {
    Duration::from_millis(100u64 << attempt.min(5)).min(Duration::from_secs(3))
}

impl S3 {
    pub fn new(cfg: Config, creds: Credentials) -> Result<Self> {
        let (scheme, rest) = cfg.endpoint.split_once("://").ok_or_else(|| S3Error::Invalid(format!("endpoint {:?}: no scheme", cfg.endpoint)))?;
        if scheme != "http" && scheme != "https" {
            return Err(S3Error::Invalid(format!("endpoint {:?}: http or https only", cfg.endpoint)));
        }
        #[cfg(not(feature = "https"))]
        if scheme == "https" {
            return Err(S3Error::Invalid("https endpoints need owfs-s3 built with the `https` feature".into()));
        }
        let authority = rest.split('/').next().unwrap_or("");
        if authority.is_empty() || cfg.bucket.is_empty() {
            return Err(S3Error::Invalid("endpoint host and bucket are required".into()));
        }
        // The Host header omits a default port.
        let host = match authority.rsplit_once(':') {
            Some((h, "80")) if scheme == "http" => h.to_string(),
            Some((h, "443")) if scheme == "https" => h.to_string(),
            _ => authority.to_string(),
        };
        let host = if cfg.virtual_host { format!("{}.{host}", cfg.bucket) } else { host };
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(300))
            .pool_idle_timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| S3Error::Transport(e.to_string()))?;
        Ok(Self { scheme: scheme.into(), host, cfg, creds, http, attempts: 5 })
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    /// Requests are tried this many times (throttling, 5xx, transport errors).
    pub fn with_attempts(mut self, n: usize) -> Self {
        self.attempts = n.max(1);
        self
    }

    fn path(&self, key: &str) -> String {
        let k = sigv4::uri_encode(key, true);
        if self.cfg.virtual_host {
            format!("/{k}")
        } else if key.is_empty() {
            format!("/{}", sigv4::uri_encode(&self.cfg.bucket, false))
        } else {
            format!("/{}/{k}", sigv4::uri_encode(&self.cfg.bucket, false))
        }
    }

    /// One signed request, retried. Returns the response (any status).
    async fn send(
        &self,
        method: reqwest::Method,
        key: &str,
        query: &[(String, String)],
        extra: &[(&str, String)],
        body: Bytes,
    ) -> Result<reqwest::Response> {
        let path = self.path(key);
        let qs = sigv4::canonical_query(query);
        let url = format!("{}://{}{}{}{}", self.scheme, self.host, path, if qs.is_empty() { "" } else { "?" }, qs);
        let payload = sigv4::sha256_hex(&body);
        let mut last = S3Error::Transport("no attempt".into());
        for attempt in 0..self.attempts {
            if attempt > 0 {
                tokio::time::sleep(backoff(attempt)).await;
            }
            let date = time::amz_date(time::now_secs());
            let mut headers: Vec<(String, String)> =
                vec![("host".into(), self.host.clone()), ("x-amz-content-sha256".into(), payload.clone()), ("x-amz-date".into(), date.clone())];
            for (k, v) in extra {
                headers.push((k.to_string(), v.clone()));
            }
            let req = sigv4::Request { method: method.as_str(), path: &path, query, headers: &headers, payload_hash: &payload };
            let signed = sigv4::sign(&req, &date, &self.cfg.region, &self.creds.access_key, &self.creds.secret_key);
            let mut rb = self.http.request(method.clone(), &url).header("authorization", signed.authorization).body(body.clone());
            for (k, v) in headers.iter().filter(|(k, _)| k != "host") {
                rb = rb.header(k.as_str(), v.as_str());
            }
            match rb.send().await {
                Ok(r) if r.status().is_server_error() || r.status().as_u16() == 429 => {
                    last = Self::error(r).await;
                }
                Ok(r) => return Ok(r),
                Err(e) => last = S3Error::Transport(e.to_string()),
            }
            if !last.retryable() {
                break;
            }
            tracing::debug!(attempt, error = %last, key, "S3 request failed, retrying");
        }
        Err(last)
    }

    async fn error(r: reqwest::Response) -> S3Error {
        let status = r.status().as_u16();
        if status == 404 {
            return S3Error::NotFound;
        }
        let text = r.text().await.unwrap_or_default();
        S3Error::Http {
            status,
            code: xml::tag(&text, "Code").map(xml::unescape).unwrap_or_default(),
            message: xml::tag(&text, "Message").map(xml::unescape).unwrap_or_else(|| text.chars().take(200).collect()),
        }
    }

    async fn ok(r: reqwest::Response) -> Result<reqwest::Response> {
        if r.status().is_success() {
            Ok(r)
        } else {
            Err(Self::error(r).await)
        }
    }

    async fn body(r: reqwest::Response) -> Result<Bytes> {
        Self::ok(r).await?.bytes().await.map_err(|e| S3Error::Transport(e.to_string()))
    }

    fn q(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    /// Create the bucket (tests, first-time setup). Already existing is fine.
    pub async fn create_bucket(&self) -> Result<()> {
        let r = self.send(reqwest::Method::PUT, "", &[], &[], Bytes::new()).await?;
        if r.status().is_success() || r.status().as_u16() == 409 {
            return Ok(());
        }
        Err(Self::error(r).await)
    }

    /// Store an object. Returns its ETag.
    pub async fn put(&self, key: &str, body: impl Into<Bytes>) -> Result<String> {
        let r = Self::ok(self.send(reqwest::Method::PUT, key, &[], &[], body.into()).await?).await?;
        Ok(etag(&r))
    }

    pub async fn get(&self, key: &str) -> Result<Bytes> {
        Self::body(self.send(reqwest::Method::GET, key, &[], &[], Bytes::new()).await?).await
    }

    /// `len` bytes from `off`. Fails unless exactly that many come back.
    pub async fn get_range(&self, key: &str, off: u64, len: u64) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let range = format!("bytes={off}-{}", off + len - 1);
        let b = Self::body(self.send(reqwest::Method::GET, key, &[], &[("range", range)], Bytes::new()).await?).await?;
        if b.len() as u64 != len {
            return Err(S3Error::Invalid(format!("{key}: asked for {len} bytes at {off}, got {}", b.len())));
        }
        Ok(b)
    }

    /// Up to `len` bytes from `off`: fewer if the object ends first.
    pub async fn get_range_upto(&self, key: &str, off: u64, len: u64) -> Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        let range = format!("bytes={off}-{}", off + len - 1);
        let r = self.send(reqwest::Method::GET, key, &[], &[("range", range)], Bytes::new()).await?;
        let full = r.status().as_u16() == 200; // a server that ignores Range
        let b = Self::body(r).await?;
        if full {
            let a = (off as usize).min(b.len());
            return Ok(b.slice(a..(a + len as usize).min(b.len())));
        }
        if b.len() as u64 > len {
            return Err(S3Error::Invalid(format!("{key}: asked for at most {len} bytes at {off}, got {}", b.len())));
        }
        Ok(b)
    }

    /// Size and ETag, or None if there's no such object.
    pub async fn head(&self, key: &str) -> Result<Option<ObjectInfo>> {
        let r = self.send(reqwest::Method::HEAD, key, &[], &[], Bytes::new()).await?;
        if r.status().as_u16() == 404 {
            return Ok(None);
        }
        let r = Self::ok(r).await?;
        let size = r.headers().get("content-length").and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok()).unwrap_or(0);
        Ok(Some(ObjectInfo { key: key.into(), size, last_modified: 0, etag: etag(&r) }))
    }

    /// Delete an object (missing is fine).
    pub async fn delete(&self, key: &str) -> Result<()> {
        let r = self.send(reqwest::Method::DELETE, key, &[], &[], Bytes::new()).await?;
        if r.status().is_success() || r.status().as_u16() == 404 {
            return Ok(());
        }
        Err(Self::error(r).await)
    }

    /// One page of ListObjectsV2. Returns the objects and the continuation
    /// token for the next page, if any.
    pub async fn list_page(&self, prefix: &str, token: Option<&str>, max: usize) -> Result<(Vec<ObjectInfo>, Option<String>)> {
        let max = max.clamp(1, 1000).to_string();
        let mut q = Self::q(&[("list-type", "2"), ("prefix", prefix), ("max-keys", &max)]);
        if let Some(t) = token {
            q.push(("continuation-token".into(), t.into()));
        }
        let b = Self::body(self.send(reqwest::Method::GET, "", &q, &[], Bytes::new()).await?).await?;
        let text = String::from_utf8_lossy(&b);
        let mut out = Vec::new();
        for c in xml::tags(&text, "Contents") {
            let key = xml::tag(c, "Key").map(xml::unescape).ok_or_else(|| S3Error::Invalid("listing without Key".into()))?;
            out.push(ObjectInfo {
                key,
                size: xml::tag(c, "Size").and_then(|s| s.trim().parse().ok()).unwrap_or(0),
                last_modified: xml::tag(c, "LastModified").and_then(|s| time::parse_iso8601(s.trim())).unwrap_or(0),
                etag: xml::tag(c, "ETag").map(xml::unescape).unwrap_or_default().trim_matches('"').to_string(),
            });
        }
        let truncated = xml::tag(&text, "IsTruncated").is_some_and(|t| t.trim() == "true");
        let next = xml::tag(&text, "NextContinuationToken").map(xml::unescape);
        Ok((out, if truncated { next } else { None }))
    }

    /// Every object under `prefix`.
    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>> {
        let mut all = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let (page, next) = self.list_page(prefix, token.as_deref(), 1000).await?;
            all.extend(page);
            match next {
                Some(t) => token = Some(t),
                None => return Ok(all),
            }
        }
    }

    pub async fn create_multipart(&self, key: &str) -> Result<String> {
        let b = Self::body(self.send(reqwest::Method::POST, key, &Self::q(&[("uploads", "")]), &[], Bytes::new()).await?).await?;
        let text = String::from_utf8_lossy(&b);
        xml::tag(&text, "UploadId").map(xml::unescape).ok_or_else(|| S3Error::Invalid("CreateMultipartUpload: no UploadId".into()))
    }

    /// Upload part `n` (1-based). Returns its ETag.
    pub async fn upload_part(&self, key: &str, upload: &str, n: u32, body: impl Into<Bytes>) -> Result<String> {
        let q = Self::q(&[("partNumber", &n.to_string()), ("uploadId", upload)]);
        let r = Self::ok(self.send(reqwest::Method::PUT, key, &q, &[], body.into()).await?).await?;
        Ok(etag(&r))
    }

    pub async fn complete_multipart(&self, key: &str, upload: &str, parts: &[(u32, String)]) -> Result<()> {
        let mut x = String::from("<CompleteMultipartUpload>");
        for (n, e) in parts {
            x += &format!("<Part><PartNumber>{n}</PartNumber><ETag>\"{}\"</ETag></Part>", xml::escape(e));
        }
        x += "</CompleteMultipartUpload>";
        let b = Self::body(self.send(reqwest::Method::POST, key, &Self::q(&[("uploadId", upload)]), &[], Bytes::from(x)).await?).await?;
        // S3 may answer 200 with an <Error> body.
        let text = String::from_utf8_lossy(&b);
        if let Some(code) = xml::tag(&text, "Code").filter(|_| xml::tag(&text, "Error").is_some()) {
            return Err(S3Error::Http { status: 200, code: xml::unescape(code), message: xml::tag(&text, "Message").map(xml::unescape).unwrap_or_default() });
        }
        Ok(())
    }

    pub async fn abort_multipart(&self, key: &str, upload: &str) -> Result<()> {
        let r = self.send(reqwest::Method::DELETE, key, &Self::q(&[("uploadId", upload)]), &[], Bytes::new()).await?;
        if r.status().is_success() || r.status().as_u16() == 404 {
            return Ok(());
        }
        Err(Self::error(r).await)
    }

    /// Start a streamed upload of `key` (see [`Upload`]).
    pub fn upload(&self, key: &str, part_size: usize, parallel: usize) -> Upload {
        Upload {
            s3: self.clone(),
            key: key.into(),
            part_size: part_size.max(5 << 20),
            parallel: parallel.max(1),
            buf: Vec::new(),
            upload: None,
            parts: Vec::new(),
            inflight: tokio::task::JoinSet::new(),
            total: 0,
        }
    }
}

fn etag(r: &reqwest::Response) -> String {
    r.headers().get("etag").and_then(|v| v.to_str().ok()).unwrap_or("").trim_matches('"').to_string()
}

/// A streamed object upload: small objects become one PUT, large ones a
/// multipart upload with up to `parallel` parts in flight. Dropping it
/// without `finish` leaves an incomplete multipart upload; call `abort`.
pub struct Upload {
    s3: S3,
    key: String,
    part_size: usize,
    parallel: usize,
    buf: Vec<u8>,
    upload: Option<String>,
    parts: Vec<(u32, String)>,
    inflight: tokio::task::JoinSet<Result<(u32, String)>>,
    total: u64,
}

impl Upload {
    pub fn key(&self) -> &str {
        &self.key
    }
    /// Bytes written so far.
    pub fn len(&self) -> u64 {
        self.total
    }
    pub fn is_empty(&self) -> bool {
        self.total == 0
    }

    pub async fn write(&mut self, mut data: &[u8]) -> Result<()> {
        self.total += data.len() as u64;
        while !data.is_empty() {
            let take = (self.part_size - self.buf.len()).min(data.len());
            self.buf.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.buf.len() == self.part_size {
                self.send_part().await?;
            }
        }
        Ok(())
    }

    async fn send_part(&mut self) -> Result<()> {
        if self.upload.is_none() {
            self.upload = Some(self.s3.create_multipart(&self.key).await?);
        }
        while self.inflight.len() >= self.parallel {
            self.reap_one().await?;
        }
        let n = (self.parts.len() + self.inflight.len() + 1) as u32;
        let body = Bytes::from(std::mem::replace(&mut self.buf, Vec::with_capacity(self.part_size)));
        let (s3, key, id) = (self.s3.clone(), self.key.clone(), self.upload.clone().unwrap());
        self.inflight.spawn(async move { s3.upload_part(&key, &id, n, body).await.map(|e| (n, e)) });
        Ok(())
    }

    async fn reap_one(&mut self) -> Result<()> {
        match self.inflight.join_next().await {
            Some(Ok(r)) => {
                self.parts.push(r?);
                Ok(())
            }
            Some(Err(e)) => Err(S3Error::Transport(format!("upload task: {e}"))),
            None => Ok(()),
        }
    }

    /// Finish the object. Returns its size.
    pub async fn finish(mut self) -> Result<u64> {
        if self.upload.is_none() {
            let body = std::mem::take(&mut self.buf);
            self.s3.put(&self.key, body).await?;
            return Ok(self.total);
        }
        let r = async {
            if !self.buf.is_empty() {
                self.send_part().await?;
            }
            while !self.inflight.is_empty() {
                self.reap_one().await?;
            }
            self.parts.sort_by_key(|p| p.0);
            self.s3.complete_multipart(&self.key, self.upload.as_ref().unwrap(), &self.parts).await
        }
        .await;
        if let Err(e) = r {
            let _ = self.s3.abort_multipart(&self.key, self.upload.as_ref().unwrap()).await;
            return Err(e);
        }
        Ok(self.total)
    }

    /// Give up: abort a started multipart upload.
    pub async fn abort(mut self) {
        self.inflight.abort_all();
        if let Some(id) = self.upload.take() {
            let _ = self.s3.abort_multipart(&self.key, &id).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_parse_and_lookup() {
        let c = Credentials::parse("# comment\nexport AWS_ACCESS_KEY_ID=\"ak\"\nAWS_SECRET_ACCESS_KEY='sk'\n").unwrap();
        assert_eq!(c, Credentials::new("ak", "sk"));
        assert!(Credentials::parse("AWS_ACCESS_KEY_ID=ak").is_none());
        assert_eq!(format!("{c:?}"), "Credentials(ak, <secret>)", "never print the secret");
        // Names unique to this test.
        std::env::set_var("OWFS_S3_LOOKUP_T_1_ACCESS_KEY_ID", "a1");
        std::env::set_var("OWFS_S3_LOOKUP_T_1_SECRET_ACCESS_KEY", "s1");
        assert_eq!(Credentials::lookup("lookup-t.1"), Some(Credentials::new("a1", "s1")));
    }

    #[test]
    fn config_validation() {
        let c = |e: &str| S3::new(Config::new(e, "b"), Credentials::new("a", "s"));
        assert!(c("ftp://x").is_err());
        assert!(c("localhost:9000").is_err());
        assert_eq!(c("http://h:80").unwrap().host, "h");
        assert_eq!(c("http://h:9000/").unwrap().host, "h:9000");
        let s = c("http://h:9000").unwrap();
        assert_eq!(s.path("a b/c"), "/b/a%20b/c");
        assert_eq!(s.path(""), "/b");
    }
}
