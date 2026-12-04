//! An in-process S3 server for tests: path-style buckets in memory, SigV4
//! checked when credentials are configured, ranged GET, HEAD, DELETE,
//! ListObjectsV2 and multipart upload. Plus test hooks: request counters
//! and injected failures.

use crate::{sigv4, time, xml};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct Obj {
    data: Bytes,
    modified: u64,
    etag: String,
}

#[derive(Default)]
struct Store {
    buckets: HashSet<String>,
    objects: BTreeMap<(String, String), Obj>,
    uploads: HashMap<String, (String, String, BTreeMap<u32, (Bytes, String)>)>,
}

#[derive(Default)]
pub struct Stats {
    pub gets: AtomicU64,
    pub puts: AtomicU64,
    pub deletes: AtomicU64,
    pub lists: AtomicU64,
    pub bytes_out: AtomicU64,
}

struct Inner {
    store: Mutex<Store>,
    creds: Option<(String, String)>,
    /// Requests left to fail with 500 (any method).
    fail: AtomicU64,
    stats: Stats,
}

/// A running server. Stops when dropped.
pub struct TestServer {
    pub addr: SocketAddr,
    inner: Arc<Inner>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl TestServer {
    /// Start on 127.0.0.1 (a free port). With `creds`, every request must
    /// be signed with them; buckets in `buckets` exist from the start.
    pub async fn start(creds: Option<(&str, &str)>, buckets: &[&str]) -> std::io::Result<Self> {
        Self::start_on("127.0.0.1:0", creds, buckets).await
    }

    pub async fn start_on(listen: &str, creds: Option<(&str, &str)>, buckets: &[&str]) -> std::io::Result<Self> {
        let inner = Arc::new(Inner {
            store: Mutex::new(Store { buckets: buckets.iter().map(|b| b.to_string()).collect(), ..Default::default() }),
            creds: creds.map(|(a, s)| (a.to_string(), s.to_string())),
            fail: AtomicU64::new(0),
            stats: Stats::default(),
        });
        let app = axum::Router::new().fallback(handle).layer(axum::extract::DefaultBodyLimit::max(1 << 30)).with_state(inner.clone());
        let listener = tokio::net::TcpListener::bind(listen).await?;
        let addr = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self { addr, inner, task })
    }

    pub fn endpoint(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn stats(&self) -> &Stats {
        &self.inner.stats
    }

    /// The next `n` requests fail with 500 InternalError.
    pub fn fail_next(&self, n: u64) {
        self.inner.fail.store(n, Ordering::SeqCst);
    }

    /// Keys in a bucket (tests).
    pub fn keys(&self, bucket: &str) -> Vec<String> {
        self.inner.store.lock().unwrap().objects.keys().filter(|(b, _)| b == bucket).map(|(_, k)| k.clone()).collect()
    }

    /// Raw object bytes (tests).
    pub fn object(&self, bucket: &str, key: &str) -> Option<Vec<u8>> {
        self.inner.store.lock().unwrap().objects.get(&(bucket.to_string(), key.to_string())).map(|o| o.data.to_vec())
    }

    /// Replace an object's bytes behind the client's back (corruption tests).
    pub fn set_object(&self, bucket: &str, key: &str, data: Vec<u8>) {
        let mut st = self.inner.store.lock().unwrap();
        let o = Obj { etag: sigv4::sha256_hex(&data)[..32].to_string(), data: data.into(), modified: time::now_secs() };
        st.objects.insert((bucket.to_string(), key.to_string()), o);
    }

    /// Pretend an object was written `secs` ago (age-based GC tests).
    pub fn age_object(&self, bucket: &str, key: &str, secs: u64) {
        if let Some(o) = self.inner.store.lock().unwrap().objects.get_mut(&(bucket.to_string(), key.to_string())) {
            o.modified = o.modified.saturating_sub(secs);
        }
    }

    /// Incomplete multipart uploads (tests: aborts clean up).
    pub fn pending_uploads(&self) -> usize {
        self.inner.store.lock().unwrap().uploads.len()
    }
}

fn err(status: StatusCode, code: &str, msg: &str) -> Response {
    let body = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>{}</Message></Error>", xml::escape(msg));
    (status, [("content-type", "application/xml")], body).into_response()
}

fn xml_ok(body: String) -> Response {
    (StatusCode::OK, [("content-type", "application/xml")], format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>{body}")).into_response()
}

async fn handle(State(s): State<Arc<Inner>>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    if s.fail.load(Ordering::SeqCst) > 0 {
        s.fail.fetch_sub(1, Ordering::SeqCst);
        return err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "injected failure");
    }
    let raw_path = uri.path().to_string();
    let query = sigv4::parse_query(uri.query().unwrap_or(""));
    let q = |k: &str| query.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    if let Some((ak, sk)) = &s.creds {
        let hs: Vec<(String, String)> = headers.iter().map(|(k, v)| (k.as_str().to_string(), v.to_str().unwrap_or("").to_string())).collect();
        if let Err(e) = sigv4::verify(method.as_str(), &raw_path, &query, &hs, |k| (k == ak).then(|| sk.clone())) {
            return err(StatusCode::FORBIDDEN, "SignatureDoesNotMatch", e);
        }
        let claimed = headers.get("x-amz-content-sha256").and_then(|v| v.to_str().ok()).unwrap_or("");
        if claimed != sigv4::UNSIGNED_PAYLOAD && claimed != sigv4::sha256_hex(&body) {
            return err(StatusCode::BAD_REQUEST, "XAmzContentSHA256Mismatch", "payload hash mismatch");
        }
    }
    let path = sigv4::uri_decode(raw_path.trim_start_matches('/'), false);
    let (bucket, key) = match path.split_once('/') {
        Some((b, k)) => (b.to_string(), k.to_string()),
        None => (path.clone(), String::new()),
    };
    let mut st = s.store.lock().unwrap();
    if key.is_empty() {
        return match method {
            Method::PUT => {
                if !st.buckets.insert(bucket) {
                    return err(StatusCode::CONFLICT, "BucketAlreadyOwnedByYou", "exists");
                }
                StatusCode::OK.into_response()
            }
            Method::GET if st.buckets.contains(&bucket) => {
                s.stats.lists.fetch_add(1, Ordering::Relaxed);
                let prefix = q("prefix").unwrap_or_default();
                let max = q("max-keys").and_then(|m| m.parse::<usize>().ok()).unwrap_or(1000).clamp(1, 1000);
                let after = q("continuation-token").or_else(|| q("start-after")).unwrap_or_default();
                let lo = (bucket.clone(), after.clone());
                let mut items: Vec<(&String, &Obj)> = st
                    .objects
                    .range(lo..)
                    .take_while(|((b, _), _)| *b == bucket)
                    .filter(|((_, k), _)| k.starts_with(&prefix) && *k > after)
                    .map(|((_, k), o)| (k, o))
                    .take(max + 1)
                    .collect();
                let truncated = items.len() > max;
                items.truncate(max);
                let mut x = format!("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{bucket}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{max}</MaxKeys><IsTruncated>{truncated}</IsTruncated>", xml::escape(&prefix), items.len());
                if truncated {
                    x += &format!("<NextContinuationToken>{}</NextContinuationToken>", xml::escape(items.last().unwrap().0));
                }
                for (k, o) in &items {
                    x += &format!(
                        "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>\"{}\"</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                        xml::escape(k),
                        time::iso8601(o.modified),
                        o.etag,
                        o.data.len()
                    );
                }
                xml_ok(x + "</ListBucketResult>")
            }
            Method::HEAD if st.buckets.contains(&bucket) => StatusCode::OK.into_response(),
            _ => err(StatusCode::NOT_FOUND, "NoSuchBucket", &bucket),
        };
    }
    if !st.buckets.contains(&bucket) {
        return err(StatusCode::NOT_FOUND, "NoSuchBucket", &bucket);
    }
    let id = (bucket.clone(), key.clone());
    match method {
        Method::POST if q("uploads").is_some() => {
            let upload = format!("{:032x}", rand::random::<u128>());
            st.uploads.insert(upload.clone(), (bucket.clone(), key.clone(), BTreeMap::new()));
            xml_ok(format!("<InitiateMultipartUploadResult><Bucket>{bucket}</Bucket><Key>{}</Key><UploadId>{upload}</UploadId></InitiateMultipartUploadResult>", xml::escape(&key)))
        }
        Method::POST if q("uploadId").is_some() => {
            let upload = q("uploadId").unwrap();
            let Some((b, k, parts)) = st.uploads.get(&upload).cloned() else {
                return err(StatusCode::NOT_FOUND, "NoSuchUpload", &upload);
            };
            if (b, k) != id {
                return err(StatusCode::BAD_REQUEST, "InvalidRequest", "upload is for another key");
            }
            let text = String::from_utf8_lossy(&body);
            let mut data = Vec::new();
            let listed = xml::tags(&text, "Part");
            if listed.is_empty() {
                return err(StatusCode::BAD_REQUEST, "MalformedXML", "no parts");
            }
            let mut prev = 0u32;
            for (i, p) in listed.iter().enumerate() {
                let n: u32 = xml::tag(p, "PartNumber").and_then(|n| n.trim().parse().ok()).unwrap_or(0);
                let e = xml::unescape(xml::tag(p, "ETag").unwrap_or("")).trim_matches('"').to_string();
                if n <= prev {
                    return err(StatusCode::BAD_REQUEST, "InvalidPartOrder", "parts must ascend");
                }
                prev = n;
                let Some((d, pe)) = parts.get(&n) else { return err(StatusCode::BAD_REQUEST, "InvalidPart", "unknown part") };
                if *pe != e {
                    return err(StatusCode::BAD_REQUEST, "InvalidPart", "etag mismatch");
                }
                if i + 1 < listed.len() && d.len() < 5 << 20 {
                    return err(StatusCode::BAD_REQUEST, "EntityTooSmall", "parts but the last must be >= 5 MiB");
                }
                data.extend_from_slice(d);
            }
            st.uploads.remove(&upload);
            let etag = format!("{}-{}", &sigv4::sha256_hex(&data)[..32], listed.len());
            s.stats.puts.fetch_add(1, Ordering::Relaxed);
            st.objects.insert(id, Obj { data: data.into(), modified: time::now_secs(), etag: etag.clone() });
            xml_ok(format!("<CompleteMultipartUploadResult><Key>{}</Key><ETag>\"{etag}\"</ETag></CompleteMultipartUploadResult>", xml::escape(&key)))
        }
        Method::PUT if q("uploadId").is_some() => {
            let upload = q("uploadId").unwrap();
            let n: u32 = q("partNumber").and_then(|n| n.parse().ok()).unwrap_or(0);
            if !(1..=10_000).contains(&n) {
                return err(StatusCode::BAD_REQUEST, "InvalidArgument", "partNumber");
            }
            let Some(u) = st.uploads.get_mut(&upload) else { return err(StatusCode::NOT_FOUND, "NoSuchUpload", &upload) };
            let etag = sigv4::sha256_hex(&body)[..32].to_string();
            u.2.insert(n, (body, etag.clone()));
            (StatusCode::OK, [("etag", format!("\"{etag}\""))]).into_response()
        }
        Method::DELETE if q("uploadId").is_some() => {
            st.uploads.remove(&q("uploadId").unwrap());
            StatusCode::NO_CONTENT.into_response()
        }
        Method::PUT => {
            let etag = sigv4::sha256_hex(&body)[..32].to_string();
            s.stats.puts.fetch_add(1, Ordering::Relaxed);
            st.objects.insert(id, Obj { data: body, modified: time::now_secs(), etag: etag.clone() });
            (StatusCode::OK, [("etag", format!("\"{etag}\""))]).into_response()
        }
        Method::DELETE => {
            s.stats.deletes.fetch_add(1, Ordering::Relaxed);
            st.objects.remove(&id);
            StatusCode::NO_CONTENT.into_response()
        }
        Method::GET | Method::HEAD => {
            let Some(o) = st.objects.get(&id).cloned() else { return err(StatusCode::NOT_FOUND, "NoSuchKey", &key) };
            drop(st);
            let len = o.data.len() as u64;
            let common = [("etag".to_string(), format!("\"{}\"", o.etag)), ("last-modified".to_string(), time::http_date(o.modified))];
            if method == Method::HEAD {
                let mut r = StatusCode::OK.into_response();
                for (k, v) in common {
                    r.headers_mut().insert(axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(), v.parse().unwrap());
                }
                r.headers_mut().insert("content-length", len.into());
                return r;
            }
            let range = headers.get("range").and_then(|v| v.to_str().ok()).and_then(|r| r.strip_prefix("bytes=")).map(|r| r.to_string());
            let (status, a, b) = match range {
                None => (StatusCode::OK, 0, len),
                Some(r) => {
                    let (x, y) = r.split_once('-').unwrap_or((&r, ""));
                    let a: u64 = x.parse().unwrap_or(u64::MAX);
                    let b: u64 = if y.is_empty() { len } else { y.parse::<u64>().map(|v| v + 1).unwrap_or(0).min(len) };
                    if a >= len || a >= b {
                        return err(StatusCode::RANGE_NOT_SATISFIABLE, "InvalidRange", &r);
                    }
                    (StatusCode::PARTIAL_CONTENT, a, b)
                }
            };
            s.stats.gets.fetch_add(1, Ordering::Relaxed); // served GETs only
            s.stats.bytes_out.fetch_add(b - a, Ordering::Relaxed);
            let mut r = (status, o.data.slice(a as usize..b as usize)).into_response();
            for (k, v) in common {
                r.headers_mut().insert(axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(), v.parse().unwrap());
            }
            if status == StatusCode::PARTIAL_CONTENT {
                r.headers_mut().insert("content-range", format!("bytes {a}-{}/{len}", b - 1).parse().unwrap());
            }
            r
        }
        _ => err(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed", method.as_str()),
    }
}
