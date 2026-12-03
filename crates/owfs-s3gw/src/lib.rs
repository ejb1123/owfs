//! S3 front end for owfs on the `s3s` crate. Buckets are directories under
//! a root directory, objects are files, metadata lives in `user.s3.*`
//! xattrs. Every protocol sees the same files. See docs/design-gateways.md.

pub mod auth;
pub mod keys;
pub mod list;

use bytes::Bytes;
use futures::StreamExt;
use keys::{KeyError, TMP_DIR, UPLOADS_DIR};
use list::{After, Item, Params};
use md5::{Digest, Md5};
use owfs_vfs::{Attr, Caller, FileType, Ino, SetAttr, Stable, Vfs, VfsError, XattrFlag};
use s3s::dto::*;
use s3s::{s3_error, S3Error, S3ErrorCode, S3Request, S3Response, S3Result, S3};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

pub use auth::Users;

const ETAG_XATTR: &str = "user.s3.etag";
const KEY_XATTR: &str = "user.s3.key";
const CT_XATTR: &str = "user.s3.content-type";
const META_PREFIX: &str = "user.s3.meta.";
const HDR_PREFIX: &str = "user.s3.h.";
const TAG_PREFIX: &str = "user.s3.tag.";
/// Write granularity when streaming bodies in.
const CHUNK: usize = 1 << 20;
const MIN_PART: u64 = 5 << 20;

pub struct Gateway<V: Vfs> {
    vfs: Arc<V>,
    /// Directory holding the buckets.
    root: Ino,
    users: Arc<Users>,
    /// Identity for unsigned requests when no auth is configured.
    anonymous: Option<Caller>,
    /// Minimum size of all but the last multipart part (5 MiB, like AWS).
    min_part: u64,
}

fn vfs_err(e: VfsError) -> S3Error {
    match e {
        VfsError::NoEnt | VfsError::Stale => s3_error!(NoSuchKey),
        VfsError::Access | VfsError::Perm => s3_error!(AccessDenied),
        VfsError::NameTooLong => s3_error!(KeyTooLongError),
        VfsError::NoSpc | VfsError::DQuot => s3_error!(InternalError, "no space left"),
        VfsError::RoFs => s3_error!(AccessDenied, "read-only"),
        VfsError::Busy | VfsError::Grace | VfsError::LockConflict(_) => s3_error!(SlowDown),
        other => s3_error!(InternalError, "{other}"),
    }
}

fn key_err(e: KeyError) -> S3Error {
    match e {
        KeyError::TooLong => s3_error!(KeyTooLongError),
        KeyError::Invalid => s3_error!(InvalidArgument, "object key can't be stored as a path"),
    }
}

fn ts(ns: i64) -> Timestamp {
    Timestamp::from(UNIX_EPOCH + Duration::from_nanos(ns.max(0) as u64))
}

fn ns_of(t: &Timestamp) -> i64 {
    let odt: time::OffsetDateTime = t.clone().into();
    odt.unix_timestamp_nanos().clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

/// The record stored with an object: size, mtime and MD5 at write time.
/// If the file changed since (over NFS or SMB), the record no longer
/// matches and a derived etag is used.
fn etag_record(a: &Attr, etag: &str) -> String {
    format!("{} {} {}", a.size, a.mtime_ns, etag)
}

fn derived_etag(a: &Attr) -> String {
    let mut h = Md5::new();
    h.update(a.ino.to_be_bytes());
    h.update(a.generation.to_be_bytes());
    h.update(a.size.to_be_bytes());
    h.update(a.mtime_ns.to_be_bytes());
    hex::encode(h.finalize())
}

struct ObjMeta {
    content_type: Option<String>,
    meta: HashMap<String, String>,
    headers: Vec<(&'static str, String)>,
}

impl<V: Vfs> Gateway<V> {
    /// Serve buckets under `root` (a directory, created if missing).
    /// A root the gateway creates is mode 1777 (like /tmp): every user may
    /// create buckets, only a bucket's owner may delete it. An existing
    /// directory keeps its mode, so an admin can restrict bucket creation.
    pub async fn new(vfs: Arc<V>, root_path: &str, users: Users, anonymous: Option<Caller>) -> Result<Self, VfsError> {
        let c = Caller::root();
        let mut ino = vfs.root();
        let comps: Vec<&str> = root_path.split('/').filter(|s| !s.is_empty()).collect();
        for (i, comp) in comps.iter().enumerate() {
            ino = match vfs.lookup(&c, ino, comp).await {
                Ok(a) => a.ino,
                Err(VfsError::NoEnt) => {
                    let a = vfs.mkdir(&c, ino, comp, 0o755).await?;
                    if i + 1 == comps.len() {
                        vfs.setattr(&c, a.ino, SetAttr { mode: Some(0o1777), ..Default::default() }).await?;
                    }
                    a.ino
                }
                Err(e) => return Err(e),
            };
        }
        if vfs.getattr(ino).await?.kind != FileType::Dir {
            return Err(VfsError::NotDir);
        }
        Ok(Gateway { vfs, root: ino, users: Arc::new(users), anonymous, min_part: MIN_PART })
    }

    /// Tests: allow small multipart parts.
    pub fn with_min_part(mut self, n: u64) -> Self {
        self.min_part = n;
        self
    }

    pub fn users(&self) -> Arc<Users> {
        self.users.clone()
    }

    fn caller<T>(&self, req: &S3Request<T>) -> S3Result<Caller> {
        match &req.credentials {
            Some(cred) => self.users.caller(&cred.access_key).ok_or_else(|| s3_error!(InvalidAccessKeyId)),
            None => self.anonymous.clone().ok_or_else(|| s3_error!(AccessDenied)),
        }
    }

    async fn bucket(&self, c: &Caller, name: &str) -> S3Result<Ino> {
        if name.starts_with('.') {
            return Err(s3_error!(NoSuchBucket));
        }
        match self.vfs.lookup(c, self.root, name).await {
            Ok(a) if a.kind == FileType::Dir => Ok(a.ino),
            Ok(_) | Err(VfsError::NoEnt) => Err(s3_error!(NoSuchBucket)),
            Err(e) => Err(vfs_err(e)),
        }
    }

    /// The file (or marked directory) a key names.
    async fn object(&self, c: &Caller, bucket: Ino, key: &str) -> S3Result<Attr> {
        let kp = keys::parse(key).map_err(|_| s3_error!(NoSuchKey))?;
        let mut dir = bucket;
        for d in &kp.dirs {
            dir = match self.vfs.lookup(c, dir, d).await {
                Ok(a) if a.kind == FileType::Dir => a.ino,
                Ok(_) | Err(VfsError::NoEnt) | Err(VfsError::NotDir) => return Err(s3_error!(NoSuchKey)),
                Err(e) => return Err(vfs_err(e)),
            };
        }
        match kp.name {
            Some(n) => match self.vfs.lookup(c, dir, n).await {
                Ok(a) if a.kind == FileType::File => Ok(a),
                Ok(_) | Err(VfsError::NoEnt) => Err(s3_error!(NoSuchKey)),
                Err(e) => Err(vfs_err(e)),
            },
            None => {
                if kp.dirs.is_empty() || self.vfs.getxattr(c, dir, list::MARKER_XATTR).await.is_err() {
                    return Err(s3_error!(NoSuchKey));
                }
                self.vfs.getattr(dir).await.map_err(vfs_err)
            }
        }
    }

    async fn etag(&self, c: &Caller, a: &Attr) -> String {
        if let Ok(v) = self.vfs.getxattr(c, a.ino, ETAG_XATTR).await {
            if let Ok(s) = String::from_utf8(v) {
                let mut it = s.splitn(3, ' ');
                if let (Some(sz), Some(mt), Some(tag)) = (it.next(), it.next(), it.next()) {
                    if sz.parse() == Ok(a.size) && mt.parse() == Ok(a.mtime_ns) {
                        return tag.to_string();
                    }
                }
            }
        }
        derived_etag(a)
    }

    async fn read_meta(&self, c: &Caller, ino: Ino) -> ObjMeta {
        let mut m = ObjMeta { content_type: None, meta: HashMap::new(), headers: Vec::new() };
        let Ok(names) = self.vfs.listxattr(c, ino).await else { return m };
        for n in names {
            let Ok(v) = self.vfs.getxattr(c, ino, &n).await else { continue };
            let Ok(v) = String::from_utf8(v) else { continue };
            if n == CT_XATTR {
                m.content_type = Some(v);
            } else if let Some(k) = n.strip_prefix(META_PREFIX) {
                m.meta.insert(k.to_string(), v);
            } else if let Some(h) = n.strip_prefix(HDR_PREFIX) {
                if let Some(h) = ["cache-control", "content-disposition", "content-encoding", "content-language", "expires"]
                    .into_iter()
                    .find(|x| *x == h)
                {
                    m.headers.push((h, v));
                }
            }
        }
        m
    }

    async fn write_meta(&self, c: &Caller, ino: Ino, m: &ObjMeta) -> S3Result<()> {
        let set = |name: String, v: String| async move {
            self.vfs.setxattr(c, ino, &name, v.as_bytes(), XattrFlag::Either).await.map_err(vfs_err)
        };
        if let Some(ct) = &m.content_type {
            set(CT_XATTR.into(), ct.clone()).await?;
        }
        for (k, v) in &m.meta {
            set(format!("{META_PREFIX}{}", k.to_ascii_lowercase()), v.clone()).await?;
        }
        for (h, v) in &m.headers {
            set(format!("{HDR_PREFIX}{h}"), v.clone()).await?;
        }
        Ok(())
    }

    /// A gateway directory (`.owfs-s3-tmp`, `.owfs-s3-uploads`) in a bucket,
    /// created world-writable and sticky like /tmp.
    async fn hidden_dir(&self, bucket: Ino, name: &str) -> S3Result<Ino> {
        let r = Caller::root();
        match self.vfs.lookup(&r, bucket, name).await {
            Ok(a) => Ok(a.ino),
            Err(VfsError::NoEnt) => {
                let a = match self.vfs.mkdir(&r, bucket, name, 0o777).await {
                    Ok(a) => a,
                    Err(VfsError::Exist) => return Ok(self.vfs.lookup(&r, bucket, name).await.map_err(vfs_err)?.ino),
                    Err(e) => return Err(vfs_err(e)),
                };
                let set = SetAttr { mode: Some(0o1777), ..Default::default() };
                self.vfs.setattr(&r, a.ino, set).await.map_err(vfs_err)?;
                Ok(a.ino)
            }
            Err(e) => Err(vfs_err(e)),
        }
    }

    async fn new_tmp(&self, c: &Caller, bucket: Ino) -> S3Result<(Ino, String, Attr)> {
        let dir = self.hidden_dir(bucket, TMP_DIR).await?;
        let name = format!("{:032x}", rand::random::<u128>());
        let (a, _) = self.vfs.create(c, dir, &name, 0o644, true).await.map_err(vfs_err)?;
        Ok((dir, name, a))
    }

    /// Stream a body into `ino` at `off`; returns (bytes, MD5).
    async fn write_body(&self, c: &Caller, ino: Ino, mut off: u64, body: Option<StreamingBlob>, md5: &mut Md5) -> S3Result<u64> {
        let Some(mut body) = body else { return Ok(0) };
        let start = off;
        let mut buf: Vec<u8> = Vec::with_capacity(CHUNK);
        while let Some(chunk) = body.next().await {
            let chunk = chunk.map_err(|e| s3_error!(IncompleteBody, "{e}"))?;
            md5.update(&chunk);
            buf.extend_from_slice(&chunk);
            while buf.len() >= CHUNK {
                let rest = buf.split_off(CHUNK);
                self.vfs.write(c, ino, off, &buf, Stable::Unstable).await.map_err(vfs_err)?;
                off += buf.len() as u64;
                buf = rest;
            }
        }
        if !buf.is_empty() {
            self.vfs.write(c, ino, off, &buf, Stable::Unstable).await.map_err(vfs_err)?;
            off += buf.len() as u64;
        }
        Ok(off - start)
    }

    /// Directories for `dirs` under the bucket (mkdir -p). A component that
    /// is a file can't also be a prefix.
    async fn ensure_dirs(&self, c: &Caller, bucket: Ino, dirs: &[&str]) -> S3Result<Ino> {
        let mut d = bucket;
        for comp in dirs {
            d = match self.vfs.lookup(c, d, comp).await {
                Ok(a) if a.kind == FileType::Dir => a.ino,
                Ok(_) => return Err(s3_error!(InvalidRequest, "a prefix of this key is an object")),
                Err(VfsError::NoEnt) => match self.vfs.mkdir(c, d, comp, 0o755).await {
                    Ok(a) => a.ino,
                    Err(VfsError::Exist) => self.vfs.lookup(c, d, comp).await.map_err(vfs_err)?.ino,
                    Err(e) => return Err(vfs_err(e)),
                },
                Err(e) => return Err(vfs_err(e)),
            };
        }
        Ok(d)
    }

    /// Commit a finished temp file, label it, and move it over `key`.
    async fn publish(&self, c: &Caller, bucket: Ino, key: &str, tmp: (Ino, &str, Ino), etag: &str, meta: &ObjMeta) -> S3Result<Attr> {
        let (tmp_dir, tmp_name, ino) = tmp;
        let res = async {
            let a = self.vfs.commit(c, ino).await.map_err(vfs_err)?;
            self.vfs.setxattr(c, ino, ETAG_XATTR, etag_record(&a, etag).as_bytes(), XattrFlag::Either).await.map_err(vfs_err)?;
            self.write_meta(c, ino, meta).await?;
            let kp = keys::parse(key).map_err(key_err)?;
            let name = kp.name.ok_or_else(|| s3_error!(InvalidRequest, "directory markers carry no data"))?;
            let dir = self.ensure_dirs(c, bucket, &kp.dirs).await?;
            match self.vfs.rename(c, tmp_dir, tmp_name, dir, name).await {
                Ok(()) => Ok(a),
                Err(VfsError::IsDir) | Err(VfsError::NotEmpty) => {
                    Err(s3_error!(InvalidRequest, "key is a prefix of other objects"))
                }
                Err(e) => Err(vfs_err(e)),
            }
        }
        .await;
        if res.is_err() {
            let _ = self.vfs.unlink(c, tmp_dir, tmp_name).await;
        }
        res
    }

    /// Remove empty, unmarked directories from `dirs` upward.
    async fn prune(&self, c: &Caller, bucket: Ino, dirs: &[&str]) {
        let mut chain = vec![bucket];
        for d in dirs {
            match self.vfs.lookup(c, *chain.last().unwrap(), d).await {
                Ok(a) => chain.push(a.ino),
                Err(_) => return,
            }
        }
        for i in (0..dirs.len()).rev() {
            let ino = chain[i + 1];
            if self.vfs.getxattr(c, ino, list::MARKER_XATTR).await.is_ok() {
                return;
            }
            if self.vfs.rmdir(c, chain[i], dirs[i]).await.is_err() {
                return;
            }
        }
    }

    async fn put_marker(&self, c: &Caller, bucket: Ino, key: &str, meta: &ObjMeta) -> S3Result<String> {
        let kp = keys::parse(key).map_err(key_err)?;
        let dir = self.ensure_dirs(c, bucket, &kp.dirs).await?;
        list::set_marker(&*self.vfs, c, dir).await.map_err(vfs_err)?;
        self.write_meta(c, dir, meta).await?;
        Ok(hex::encode(Md5::new().finalize()))
    }

    fn check_conditions(
        etag: &str,
        mtime: i64,
        if_match: Option<&ETagCondition>,
        if_none_match: Option<&ETagCondition>,
        if_modified_since: Option<&Timestamp>,
        if_unmodified_since: Option<&Timestamp>,
    ) -> S3Result<()> {
        let matches = |c: &ETagCondition| match c {
            ETagCondition::Any => true,
            ETagCondition::ETag(t) => t.value() == etag,
        };
        let secs = mtime.div_euclid(1_000_000_000);
        if let Some(c) = if_match {
            if !matches(c) {
                return Err(s3_error!(PreconditionFailed));
            }
        } else if let Some(t) = if_unmodified_since {
            if secs > ns_of(t).div_euclid(1_000_000_000) {
                return Err(s3_error!(PreconditionFailed));
            }
        }
        if let Some(c) = if_none_match {
            if matches(c) {
                return Err(s3_error!(NotModified));
            }
        } else if let Some(t) = if_modified_since {
            if secs <= ns_of(t).div_euclid(1_000_000_000) {
                return Err(s3_error!(NotModified));
            }
        }
        Ok(())
    }

    /// Stream `[start, end)` of a file. A task reads ahead one chunk; the
    /// channel makes the body `Sync`, as s3s requires.
    fn body(&self, c: Caller, ino: Ino, start: u64, end: u64) -> StreamingBlob {
        let vfs = self.vfs.clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Result<Bytes, VfsError>>(2);
        tokio::spawn(async move {
            let mut off = start;
            while off < end {
                let n = (end - off).min(CHUNK as u64) as u32;
                let item = match vfs.read(&c, ino, off, n).await {
                    Ok((d, _)) if d.is_empty() => break,
                    Ok((d, _)) => {
                        off += d.len() as u64;
                        Ok(Bytes::from(d))
                    }
                    Err(e) => {
                        off = end;
                        Err(e)
                    }
                };
                if tx.send(item).await.is_err() {
                    break; // client went away
                }
            }
        });
        StreamingBlob::wrap(futures::stream::poll_fn(move |cx| rx.poll_recv(cx)))
    }

    async fn upload_dir(&self, c: &Caller, bucket: Ino, key: &str, id: &str) -> S3Result<Ino> {
        if id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(s3_error!(NoSuchUpload));
        }
        let ups = self.vfs.lookup(c, bucket, UPLOADS_DIR).await.map_err(|_| s3_error!(NoSuchUpload))?;
        let d = self.vfs.lookup(c, ups.ino, id).await.map_err(|_| s3_error!(NoSuchUpload))?;
        let k = self.vfs.getxattr(c, d.ino, KEY_XATTR).await.map_err(|_| s3_error!(NoSuchUpload))?;
        if k != key.as_bytes() {
            return Err(s3_error!(NoSuchUpload));
        }
        Ok(d.ino)
    }

    async fn remove_upload(&self, c: &Caller, bucket: Ino, id: &str, dir: Ino) {
        let mut cookie = 0;
        loop {
            let Ok(p) = self.vfs.readdir(c, dir, cookie, 1024, false).await else { break };
            for e in &p.entries {
                cookie = e.cookie;
                let _ = self.vfs.unlink(c, dir, &e.name).await;
            }
            if p.eof {
                break;
            }
        }
        if let Ok(ups) = self.vfs.lookup(c, bucket, UPLOADS_DIR).await {
            let _ = self.vfs.rmdir(c, ups.ino, id).await;
        }
    }

    async fn copy_data(&self, c: &Caller, src: Ino, dst: Ino, mut dst_off: u64, len: u64, md5: &mut Md5) -> S3Result<()> {
        let mut off = 0;
        while off < len {
            let n = (len - off).min(CHUNK as u64) as u32;
            let (d, _) = self.vfs.read(c, src, off, n).await.map_err(vfs_err)?;
            if d.is_empty() {
                return Err(s3_error!(InternalError, "source shrank while copying"));
            }
            md5.update(&d);
            self.vfs.write(c, dst, dst_off, &d, Stable::Unstable).await.map_err(vfs_err)?;
            off += d.len() as u64;
            dst_off += d.len() as u64;
        }
        Ok(())
    }

    async fn tags(&self, c: &Caller, ino: Ino) -> TagSet {
        let mut out = Vec::new();
        if let Ok(names) = self.vfs.listxattr(c, ino).await {
            for n in names {
                if let Some(k) = n.strip_prefix(TAG_PREFIX) {
                    if let Ok(v) = self.vfs.getxattr(c, ino, &n).await {
                        out.push(Tag { key: Some(k.to_string()), value: Some(String::from_utf8_lossy(&v).into_owned()) });
                    }
                }
            }
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        out
    }

    async fn clear_tags(&self, c: &Caller, ino: Ino) -> S3Result<()> {
        for t in self.tags(c, ino).await {
            let k = t.key.unwrap_or_default();
            self.vfs.removexattr(c, ino, &format!("{TAG_PREFIX}{k}")).await.map_err(vfs_err)?;
        }
        Ok(())
    }

    async fn set_tags(&self, c: &Caller, ino: Ino, tags: &[(String, String)]) -> S3Result<()> {
        if tags.len() > 10 {
            return Err(s3_error!(InvalidTag, "at most 10 tags"));
        }
        self.clear_tags(c, ino).await?;
        for (k, v) in tags {
            if k.is_empty() || k.len() > 128 || v.len() > 256 {
                return Err(s3_error!(InvalidTag));
            }
            self.vfs.setxattr(c, ino, &format!("{TAG_PREFIX}{k}"), v.as_bytes(), XattrFlag::Either).await.map_err(vfs_err)?;
        }
        Ok(())
    }
}

fn parse_tagging_header(h: &str) -> S3Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    for pair in h.split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        out.push((pct_decode(k)?, pct_decode(v)?));
    }
    Ok(out)
}

fn pct_decode(s: &str) -> S3Result<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => {
                let h = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok());
                out.push(h.ok_or_else(|| s3_error!(InvalidTag))?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| s3_error!(InvalidTag))
}

fn put_meta(content_type: Option<String>, metadata: Option<Metadata>, hdrs: [(&'static str, Option<String>); 5]) -> ObjMeta {
    ObjMeta {
        content_type,
        meta: metadata.unwrap_or_default(),
        headers: hdrs.into_iter().filter_map(|(h, v)| v.map(|v| (h, v))).collect(),
    }
}

fn to_strong(etag: &str) -> ETag {
    ETag::Strong(etag.to_string())
}

#[async_trait::async_trait]
impl<V: Vfs> S3 for Gateway<V> {
    async fn list_buckets(&self, req: S3Request<ListBucketsInput>) -> S3Result<S3Response<ListBucketsOutput>> {
        let c = self.caller(&req)?;
        let mut buckets = Vec::new();
        let mut cookie = 0;
        loop {
            let p = self.vfs.readdir(&c, self.root, cookie, 1024, true).await.map_err(vfs_err)?;
            for e in p.entries {
                cookie = e.cookie;
                if e.kind == FileType::Dir && !e.name.starts_with('.') {
                    let created = e.attr.map(|a| ts(a.btime_ns));
                    buckets.push(Bucket { name: Some(e.name), creation_date: created, ..Default::default() });
                }
            }
            if p.eof {
                break;
            }
        }
        buckets.sort_by(|a, b| a.name.cmp(&b.name));
        let owner = Owner { id: Some(c.uid.to_string()), display_name: Some(c.uid.to_string()) };
        Ok(S3Response::new(ListBucketsOutput { buckets: Some(buckets), owner: Some(owner), ..Default::default() }))
    }

    async fn create_bucket(&self, req: S3Request<CreateBucketInput>) -> S3Result<S3Response<CreateBucketOutput>> {
        let c = self.caller(&req)?;
        let name = &req.input.bucket;
        match self.vfs.mkdir(&c, self.root, name, 0o755).await {
            Ok(_) => Ok(S3Response::new(CreateBucketOutput { location: Some(format!("/{name}")), ..Default::default() })),
            Err(VfsError::Exist) => Err(s3_error!(BucketAlreadyOwnedByYou)),
            Err(e) => Err(vfs_err(e)),
        }
    }

    async fn delete_bucket(&self, req: S3Request<DeleteBucketInput>) -> S3Result<S3Response<DeleteBucketOutput>> {
        let c = self.caller(&req)?;
        let name = &req.input.bucket;
        let b = self.bucket(&c, name).await?;
        // Only the gateway's own empty scratch directories may remain.
        let p = self.vfs.readdir(&c, b, 0, 16, false).await.map_err(vfs_err)?;
        for e in &p.entries {
            if e.name == TMP_DIR || e.name == UPLOADS_DIR {
                let r = Caller::root();
                if self.vfs.rmdir(&r, b, &e.name).await.is_err() {
                    return Err(s3_error!(BucketNotEmpty));
                }
            } else {
                return Err(s3_error!(BucketNotEmpty));
            }
        }
        match self.vfs.rmdir(&c, self.root, name).await {
            Ok(()) => Ok(S3Response::new(DeleteBucketOutput::default())),
            Err(VfsError::NotEmpty) => Err(s3_error!(BucketNotEmpty)),
            Err(e) => Err(vfs_err(e)),
        }
    }

    async fn head_bucket(&self, req: S3Request<HeadBucketInput>) -> S3Result<S3Response<HeadBucketOutput>> {
        let c = self.caller(&req)?;
        self.bucket(&c, &req.input.bucket).await?;
        Ok(S3Response::new(HeadBucketOutput::default()))
    }

    async fn get_bucket_location(&self, req: S3Request<GetBucketLocationInput>) -> S3Result<S3Response<GetBucketLocationOutput>> {
        let c = self.caller(&req)?;
        self.bucket(&c, &req.input.bucket).await?;
        Ok(S3Response::new(GetBucketLocationOutput::default()))
    }

    async fn put_object(&self, req: S3Request<PutObjectInput>) -> S3Result<S3Response<PutObjectOutput>> {
        let c = self.caller(&req)?;
        let i = req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        keys::parse(&i.key).map_err(key_err)?;
        if i.if_match.is_some() || i.if_none_match.is_some() {
            let existing = self.object(&c, b, &i.key).await.ok();
            match (&i.if_none_match, &existing) {
                (Some(ETagCondition::Any), Some(_)) => return Err(s3_error!(PreconditionFailed)),
                _ => {}
            }
            if let Some(cond) = &i.if_match {
                let Some(a) = &existing else { return Err(s3_error!(NoSuchKey)) };
                let tag = self.etag(&c, a).await;
                if let ETagCondition::ETag(t) = cond {
                    if t.value() != tag {
                        return Err(s3_error!(PreconditionFailed));
                    }
                }
            }
        }
        let meta = put_meta(
            i.content_type,
            i.metadata,
            [
                ("cache-control", i.cache_control),
                ("content-disposition", i.content_disposition),
                ("content-encoding", i.content_encoding),
                ("content-language", i.content_language),
                ("expires", i.expires),
            ],
        );
        let tags = match &i.tagging {
            Some(t) => Some(parse_tagging_header(t)?),
            None => None,
        };
        if i.key.ends_with('/') {
            let mut md5 = Md5::new();
            // A marker's body must be empty: drain and check.
            if let Some(mut body) = i.body {
                while let Some(ch) = body.next().await {
                    let ch = ch.map_err(|e| s3_error!(IncompleteBody, "{e}"))?;
                    if !ch.is_empty() {
                        return Err(s3_error!(InvalidRequest, "keys ending in '/' are directories and carry no data"));
                    }
                    md5.update(&ch);
                }
            }
            let etag = self.put_marker(&c, b, &i.key, &meta).await?;
            return Ok(S3Response::new(PutObjectOutput { e_tag: Some(to_strong(&etag)), ..Default::default() }));
        }
        let (tdir, tname, ta) = self.new_tmp(&c, b).await?;
        let mut md5 = Md5::new();
        let written = self.write_body(&c, ta.ino, 0, i.body, &mut md5).await;
        if let Err(e) = written {
            let _ = self.vfs.unlink(&c, tdir, &tname).await;
            return Err(e);
        }
        let etag = hex::encode(md5.finalize());
        if let Some(t) = &tags {
            self.set_tags(&c, ta.ino, t).await?;
        }
        let a = self.publish(&c, b, &i.key, (tdir, &tname, ta.ino), &etag, &meta).await?;
        Ok(S3Response::new(PutObjectOutput {
            e_tag: Some(to_strong(&etag)),
            size: Some(a.size as i64),
            ..Default::default()
        }))
    }

    async fn get_object(&self, req: S3Request<GetObjectInput>) -> S3Result<S3Response<GetObjectOutput>> {
        let c = self.caller(&req)?;
        let i = &req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let a = self.object(&c, b, &i.key).await?;
        let etag = self.etag(&c, &a).await;
        Self::check_conditions(
            &etag,
            a.mtime_ns,
            i.if_match.as_ref(),
            i.if_none_match.as_ref(),
            i.if_modified_since.as_ref(),
            i.if_unmodified_since.as_ref(),
        )?;
        let size = if a.kind == FileType::Dir { 0 } else { a.size };
        let (start, end, content_range) = match &i.range {
            Some(r) => {
                let rr = r.check(size).map_err(|_| s3_error!(InvalidRange))?;
                (rr.start, rr.end, Some(format!("bytes {}-{}/{}", rr.start, rr.end.saturating_sub(1), size)))
            }
            None => (0, size, None),
        };
        let meta = self.read_meta(&c, a.ino).await;
        let tag_count = self.tags(&c, a.ino).await.len();
        let hdr = |h: &str| meta.headers.iter().find(|(k, _)| *k == h).map(|(_, v)| v.clone());
        let out = GetObjectOutput {
            body: Some(self.body(c.clone(), a.ino, start, end)),
            content_length: Some((end - start) as i64),
            content_range,
            accept_ranges: Some("bytes".into()),
            content_type: i.response_content_type.clone().or(meta.content_type.clone()),
            cache_control: i.response_cache_control.clone().or_else(|| hdr("cache-control")),
            content_disposition: i.response_content_disposition.clone().or_else(|| hdr("content-disposition")),
            content_encoding: i.response_content_encoding.clone().or_else(|| hdr("content-encoding")),
            content_language: i.response_content_language.clone().or_else(|| hdr("content-language")),
            expires: hdr("expires"),
            e_tag: Some(to_strong(&etag)),
            last_modified: Some(ts(a.mtime_ns)),
            metadata: (!meta.meta.is_empty()).then_some(meta.meta),
            tag_count: (tag_count > 0).then_some(tag_count as i32),
            ..Default::default()
        };
        let status = if out.content_range.is_some() { Some(hyper::StatusCode::PARTIAL_CONTENT) } else { None };
        let mut resp = S3Response::new(out);
        resp.status = status;
        Ok(resp)
    }

    async fn head_object(&self, req: S3Request<HeadObjectInput>) -> S3Result<S3Response<HeadObjectOutput>> {
        let c = self.caller(&req)?;
        let i = &req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let a = self.object(&c, b, &i.key).await?;
        let etag = self.etag(&c, &a).await;
        Self::check_conditions(
            &etag,
            a.mtime_ns,
            i.if_match.as_ref(),
            i.if_none_match.as_ref(),
            i.if_modified_since.as_ref(),
            i.if_unmodified_since.as_ref(),
        )?;
        let size = if a.kind == FileType::Dir { 0 } else { a.size };
        let meta = self.read_meta(&c, a.ino).await;
        let hdr = |h: &str| meta.headers.iter().find(|(k, _)| *k == h).map(|(_, v)| v.clone());
        Ok(S3Response::new(HeadObjectOutput {
            content_length: Some(size as i64),
            accept_ranges: Some("bytes".into()),
            content_type: meta.content_type.clone(),
            cache_control: hdr("cache-control"),
            content_disposition: hdr("content-disposition"),
            content_encoding: hdr("content-encoding"),
            content_language: hdr("content-language"),
            expires: hdr("expires"),
            e_tag: Some(to_strong(&etag)),
            last_modified: Some(ts(a.mtime_ns)),
            metadata: (!meta.meta.is_empty()).then_some(meta.meta),
            ..Default::default()
        }))
    }

    async fn delete_object(&self, req: S3Request<DeleteObjectInput>) -> S3Result<S3Response<DeleteObjectOutput>> {
        let c = self.caller(&req)?;
        let b = self.bucket(&c, &req.input.bucket).await?;
        self.delete_key(&c, b, &req.input.key).await?;
        Ok(S3Response::new(DeleteObjectOutput::default()))
    }

    async fn delete_objects(&self, req: S3Request<DeleteObjectsInput>) -> S3Result<S3Response<DeleteObjectsOutput>> {
        let c = self.caller(&req)?;
        let b = self.bucket(&c, &req.input.bucket).await?;
        let quiet = req.input.delete.quiet.unwrap_or(false);
        let mut deleted = Vec::new();
        let mut errors = Vec::new();
        for o in &req.input.delete.objects {
            match self.delete_key(&c, b, &o.key).await {
                Ok(()) => {
                    if !quiet {
                        deleted.push(DeletedObject { key: Some(o.key.clone()), ..Default::default() });
                    }
                }
                Err(e) => errors.push(Error {
                    key: Some(o.key.clone()),
                    code: Some(e.code().as_str().to_string()),
                    message: e.message().map(str::to_string),
                    ..Default::default()
                }),
            }
        }
        Ok(S3Response::new(DeleteObjectsOutput { deleted: Some(deleted), errors: Some(errors), ..Default::default() }))
    }

    async fn copy_object(&self, req: S3Request<CopyObjectInput>) -> S3Result<S3Response<CopyObjectOutput>> {
        let c = self.caller(&req)?;
        let i = req.input;
        let CopySource::Bucket { bucket: sb, key: sk, .. } = &i.copy_source else {
            return Err(s3_error!(NotImplemented, "only bucket/key copy sources"));
        };
        let sbi = self.bucket(&c, sb).await?;
        let src = self.object(&c, sbi, sk).await?;
        let src_etag = self.etag(&c, &src).await;
        Self::check_conditions(
            &src_etag,
            src.mtime_ns,
            i.copy_source_if_match.as_ref(),
            i.copy_source_if_none_match.as_ref(),
            i.copy_source_if_modified_since.as_ref(),
            i.copy_source_if_unmodified_since.as_ref(),
        )
        .map_err(|e| if *e.code() == S3ErrorCode::NotModified { s3_error!(PreconditionFailed) } else { e })?;
        let dbi = self.bucket(&c, &i.bucket).await?;
        let replace = i.metadata_directive.as_ref().is_some_and(|d| d.as_str() == "REPLACE");
        if !replace && sb.as_ref() == i.bucket.as_str() && sk.as_ref() == i.key.as_str() {
            return Err(s3_error!(InvalidRequest, "copying an object onto itself needs a metadata change"));
        }
        let meta = if replace {
            put_meta(
                i.content_type,
                i.metadata,
                [
                    ("cache-control", i.cache_control),
                    ("content-disposition", i.content_disposition),
                    ("content-encoding", i.content_encoding),
                    ("content-language", i.content_language),
                    ("expires", i.expires),
                ],
            )
        } else {
            self.read_meta(&c, src.ino).await
        };
        keys::parse(&i.key).map_err(key_err)?;
        if src.kind == FileType::Dir {
            let etag = self.put_marker(&c, dbi, &i.key, &meta).await?;
            return Ok(S3Response::new(CopyObjectOutput {
                copy_object_result: Some(CopyObjectResult { e_tag: Some(to_strong(&etag)), last_modified: Some(ts(src.mtime_ns)), ..Default::default() }),
                ..Default::default()
            }));
        }
        let (tdir, tname, ta) = self.new_tmp(&c, dbi).await?;
        let mut md5 = Md5::new();
        if let Err(e) = self.copy_data(&c, src.ino, ta.ino, 0, src.size, &mut md5).await {
            let _ = self.vfs.unlink(&c, tdir, &tname).await;
            return Err(e);
        }
        // A multipart source keeps its etag; a plain copy gets the MD5.
        let etag = if src_etag.contains('-') { src_etag.clone() } else { hex::encode(md5.finalize()) };
        let tagging_replace = i.tagging_directive.as_ref().is_some_and(|d| d.as_str() == "REPLACE");
        let tags: Vec<(String, String)> = if tagging_replace {
            i.tagging.as_deref().map(parse_tagging_header).transpose()?.unwrap_or_default()
        } else {
            self.tags(&c, src.ino).await.into_iter().map(|t| (t.key.unwrap_or_default(), t.value.unwrap_or_default())).collect()
        };
        self.set_tags(&c, ta.ino, &tags).await?;
        let a = self.publish(&c, dbi, &i.key, (tdir, &tname, ta.ino), &etag, &meta).await?;
        Ok(S3Response::new(CopyObjectOutput {
            copy_object_result: Some(CopyObjectResult { e_tag: Some(to_strong(&etag)), last_modified: Some(ts(a.mtime_ns)), ..Default::default() }),
            ..Default::default()
        }))
    }

    async fn list_objects(&self, req: S3Request<ListObjectsInput>) -> S3Result<S3Response<ListObjectsOutput>> {
        let c = self.caller(&req)?;
        let i = &req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let prefix = i.prefix.clone().unwrap_or_default();
        let max = i.max_keys.unwrap_or(1000).clamp(0, 1000) as usize;
        let after = i.marker.clone().filter(|m| !m.is_empty()).map(After::Key);
        let p = Params { prefix: &prefix, delimiter: i.delimiter.as_deref(), after, max };
        let (items, truncated) = list::list(&*self.vfs, &c, b, &p).await.map_err(vfs_err)?;
        let next_marker = (truncated && i.delimiter.is_some()).then(|| items.last().map(|x| x.key().to_string())).flatten();
        let (contents, prefixes) = self.split_items(&c, items).await;
        Ok(S3Response::new(ListObjectsOutput {
            name: Some(i.bucket.clone()),
            prefix: Some(prefix.clone()),
            marker: i.marker.clone(),
            max_keys: Some(max as i32),
            delimiter: i.delimiter.clone(),
            is_truncated: Some(truncated),
            next_marker,
            contents: Some(contents),
            common_prefixes: Some(prefixes),
            encoding_type: i.encoding_type.clone(),
            ..Default::default()
        }))
    }

    async fn list_objects_v2(&self, req: S3Request<ListObjectsV2Input>) -> S3Result<S3Response<ListObjectsV2Output>> {
        let c = self.caller(&req)?;
        let i = &req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let prefix = i.prefix.clone().unwrap_or_default();
        let max = i.max_keys.unwrap_or(1000).clamp(0, 1000) as usize;
        let after = match &i.continuation_token {
            Some(t) => match keys::token_decode(t) {
                Some(('k', k)) => Some(After::Key(k)),
                Some(('p', p)) => Some(After::Prefix(p)),
                _ => return Err(s3_error!(InvalidArgument, "bad continuation token")),
            },
            None => i.start_after.clone().filter(|s| !s.is_empty()).map(After::Key),
        };
        let p = Params { prefix: &prefix, delimiter: i.delimiter.as_deref(), after, max };
        let (items, truncated) = list::list(&*self.vfs, &c, b, &p).await.map_err(vfs_err)?;
        let next = truncated
            .then(|| {
                items.last().map(|x| match x {
                    Item::Object { key, .. } => keys::token_encode('k', key),
                    Item::Prefix(p) => keys::token_encode('p', p),
                })
            })
            .flatten();
        let n = items.len();
        let (contents, prefixes) = self.split_items(&c, items).await;
        Ok(S3Response::new(ListObjectsV2Output {
            name: Some(i.bucket.clone()),
            prefix: Some(prefix.clone()),
            max_keys: Some(max as i32),
            key_count: Some(n as i32),
            continuation_token: i.continuation_token.clone(),
            next_continuation_token: next,
            is_truncated: Some(truncated),
            delimiter: i.delimiter.clone(),
            start_after: i.start_after.clone(),
            encoding_type: i.encoding_type.clone(),
            contents: Some(contents),
            common_prefixes: Some(prefixes),
            ..Default::default()
        }))
    }

    async fn create_multipart_upload(&self, req: S3Request<CreateMultipartUploadInput>) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        let c = self.caller(&req)?;
        let i = req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let kp = keys::parse(&i.key).map_err(key_err)?;
        if kp.name.is_none() {
            return Err(s3_error!(InvalidRequest, "directory markers carry no data"));
        }
        let ups = self.hidden_dir(b, UPLOADS_DIR).await?;
        let id = format!("{:032x}", rand::random::<u128>());
        let d = self.vfs.mkdir(&c, ups, &id, 0o700).await.map_err(vfs_err)?;
        self.vfs.setxattr(&c, d.ino, KEY_XATTR, i.key.as_bytes(), XattrFlag::Create).await.map_err(vfs_err)?;
        let meta = put_meta(
            i.content_type,
            i.metadata,
            [
                ("cache-control", i.cache_control),
                ("content-disposition", i.content_disposition),
                ("content-encoding", i.content_encoding),
                ("content-language", i.content_language),
                ("expires", i.expires),
            ],
        );
        self.write_meta(&c, d.ino, &meta).await?;
        if let Some(t) = &i.tagging {
            self.set_tags(&c, d.ino, &parse_tagging_header(t)?).await?;
        }
        Ok(S3Response::new(CreateMultipartUploadOutput {
            bucket: Some(i.bucket),
            key: Some(i.key),
            upload_id: Some(id),
            ..Default::default()
        }))
    }

    async fn upload_part(&self, req: S3Request<UploadPartInput>) -> S3Result<S3Response<UploadPartOutput>> {
        let c = self.caller(&req)?;
        let i = req.input;
        if !(1..=10000).contains(&i.part_number) {
            return Err(s3_error!(InvalidArgument, "part numbers are 1 to 10000"));
        }
        let b = self.bucket(&c, &i.bucket).await?;
        let d = self.upload_dir(&c, b, &i.key, &i.upload_id).await?;
        let tmp = format!("{}.{:016x}", i.part_number, rand::random::<u64>());
        let (pa, _) = self.vfs.create(&c, d, &tmp, 0o600, true).await.map_err(vfs_err)?;
        let mut md5 = Md5::new();
        let r = async {
            self.write_body(&c, pa.ino, 0, i.body, &mut md5).await?;
            let a = self.vfs.commit(&c, pa.ino).await.map_err(vfs_err)?;
            let etag = hex::encode(md5.finalize());
            self.vfs.setxattr(&c, pa.ino, ETAG_XATTR, etag_record(&a, &etag).as_bytes(), XattrFlag::Either).await.map_err(vfs_err)?;
            self.vfs.rename(&c, d, &tmp, d, &i.part_number.to_string()).await.map_err(vfs_err)?;
            Ok::<_, S3Error>(etag)
        }
        .await;
        match r {
            Ok(etag) => Ok(S3Response::new(UploadPartOutput { e_tag: Some(to_strong(&etag)), ..Default::default() })),
            Err(e) => {
                let _ = self.vfs.unlink(&c, d, &tmp).await;
                Err(e)
            }
        }
    }

    async fn complete_multipart_upload(&self, req: S3Request<CompleteMultipartUploadInput>) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        let c = self.caller(&req)?;
        let i = req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let d = self.upload_dir(&c, b, &i.key, &i.upload_id).await?;
        let parts = i.multipart_upload.and_then(|m| m.parts).unwrap_or_default();
        if parts.is_empty() {
            return Err(s3_error!(MalformedXML, "no parts"));
        }
        // Check order, presence, etags and sizes first.
        let mut files = Vec::new();
        let mut last = 0;
        for (n, p) in parts.iter().enumerate() {
            let num = p.part_number.ok_or_else(|| s3_error!(InvalidPart))?;
            if num <= last {
                return Err(s3_error!(InvalidPartOrder));
            }
            last = num;
            let a = self.vfs.lookup(&c, d, &num.to_string()).await.map_err(|_| s3_error!(InvalidPart))?;
            let tag = self.etag(&c, &a).await;
            if let Some(want) = &p.e_tag {
                if want.value() != tag {
                    return Err(s3_error!(InvalidPart));
                }
            }
            if n + 1 < parts.len() && a.size < self.min_part {
                return Err(s3_error!(EntityTooSmall));
            }
            files.push((a, tag));
        }
        let (tdir, tname, ta) = self.new_tmp(&c, b).await?;
        let mut whole = Md5::new();
        let mut off = 0;
        for (a, tag) in &files {
            let mut ignore = Md5::new();
            if let Err(e) = self.copy_data(&c, a.ino, ta.ino, off, a.size, &mut ignore).await {
                let _ = self.vfs.unlink(&c, tdir, &tname).await;
                return Err(e);
            }
            off += a.size;
            whole.update(hex::decode(tag).unwrap_or_default());
        }
        let etag = format!("{}-{}", hex::encode(whole.finalize()), files.len());
        let meta = self.read_meta(&c, d).await;
        let tags: Vec<(String, String)> =
            self.tags(&c, d).await.into_iter().map(|t| (t.key.unwrap_or_default(), t.value.unwrap_or_default())).collect();
        self.set_tags(&c, ta.ino, &tags).await?;
        self.publish(&c, b, &i.key, (tdir, &tname, ta.ino), &etag, &meta).await?;
        self.remove_upload(&c, b, &i.upload_id, d).await;
        Ok(S3Response::new(CompleteMultipartUploadOutput {
            bucket: Some(i.bucket.clone()),
            key: Some(i.key.clone()),
            e_tag: Some(to_strong(&etag)),
            location: Some(format!("/{}/{}", i.bucket, i.key)),
            ..Default::default()
        }))
    }

    async fn abort_multipart_upload(&self, req: S3Request<AbortMultipartUploadInput>) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        let c = self.caller(&req)?;
        let i = &req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let d = self.upload_dir(&c, b, &i.key, &i.upload_id).await?;
        self.remove_upload(&c, b, &i.upload_id, d).await;
        Ok(S3Response::new(AbortMultipartUploadOutput::default()))
    }

    async fn list_parts(&self, req: S3Request<ListPartsInput>) -> S3Result<S3Response<ListPartsOutput>> {
        let c = self.caller(&req)?;
        let i = &req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let d = self.upload_dir(&c, b, &i.key, &i.upload_id).await?;
        let marker: i32 = i.part_number_marker.unwrap_or(0);
        let max = i.max_parts.unwrap_or(1000).clamp(1, 1000) as usize;
        let mut all = Vec::new();
        let mut cookie = 0;
        loop {
            let p = self.vfs.readdir(&c, d, cookie, 1024, true).await.map_err(vfs_err)?;
            for e in p.entries {
                cookie = e.cookie;
                if let (Ok(n), Some(a)) = (e.name.parse::<i32>(), e.attr) {
                    if n > marker {
                        all.push((n, a));
                    }
                }
            }
            if p.eof {
                break;
            }
        }
        all.sort_by_key(|x| x.0);
        let truncated = all.len() > max;
        all.truncate(max);
        let mut parts = Vec::new();
        for (n, a) in &all {
            parts.push(Part {
                part_number: Some(*n),
                size: Some(a.size as i64),
                e_tag: Some(to_strong(&self.etag(&c, a).await)),
                last_modified: Some(ts(a.mtime_ns)),
                ..Default::default()
            });
        }
        Ok(S3Response::new(ListPartsOutput {
            bucket: Some(i.bucket.clone()),
            key: Some(i.key.clone()),
            upload_id: Some(i.upload_id.clone()),
            max_parts: Some(max as i32),
            is_truncated: Some(truncated),
            part_number_marker: i.part_number_marker.clone(),
            next_part_number_marker: truncated.then(|| all.last().map(|x| x.0)).flatten(),
            parts: Some(parts),
            ..Default::default()
        }))
    }

    async fn list_multipart_uploads(&self, req: S3Request<ListMultipartUploadsInput>) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        let c = self.caller(&req)?;
        let i = &req.input;
        let b = self.bucket(&c, &i.bucket).await?;
        let prefix = i.prefix.clone().unwrap_or_default();
        let max = i.max_uploads.unwrap_or(1000).clamp(1, 1000) as usize;
        let mut all: Vec<(String, String, i64)> = Vec::new();
        if let Ok(ups) = self.vfs.lookup(&c, b, UPLOADS_DIR).await {
            let mut cookie = 0;
            loop {
                let p = self.vfs.readdir(&c, ups.ino, cookie, 1024, true).await.map_err(vfs_err)?;
                for e in p.entries {
                    cookie = e.cookie;
                    let Ok(k) = self.vfs.getxattr(&c, e.ino, KEY_XATTR).await else { continue };
                    let Ok(k) = String::from_utf8(k) else { continue };
                    if k.starts_with(&prefix) {
                        all.push((k, e.name, e.attr.map_or(0, |a| a.btime_ns)));
                    }
                }
                if p.eof {
                    break;
                }
            }
        }
        all.sort();
        if let Some(km) = &i.key_marker {
            let um = i.upload_id_marker.clone().unwrap_or_default();
            all.retain(|(k, id, _)| k > km || (k == km && !um.is_empty() && id > &um));
        }
        let truncated = all.len() > max;
        all.truncate(max);
        let uploads = all
            .iter()
            .map(|(k, id, t)| MultipartUpload {
                key: Some(k.clone()),
                upload_id: Some(id.clone()),
                initiated: Some(ts(*t)),
                ..Default::default()
            })
            .collect();
        Ok(S3Response::new(ListMultipartUploadsOutput {
            bucket: Some(i.bucket.clone()),
            prefix: i.prefix.clone(),
            max_uploads: Some(max as i32),
            is_truncated: Some(truncated),
            key_marker: i.key_marker.clone(),
            upload_id_marker: i.upload_id_marker.clone(),
            next_key_marker: truncated.then(|| all.last().map(|x| x.0.clone())).flatten(),
            next_upload_id_marker: truncated.then(|| all.last().map(|x| x.1.clone())).flatten(),
            uploads: Some(uploads),
            ..Default::default()
        }))
    }

    async fn get_object_tagging(&self, req: S3Request<GetObjectTaggingInput>) -> S3Result<S3Response<GetObjectTaggingOutput>> {
        let c = self.caller(&req)?;
        let b = self.bucket(&c, &req.input.bucket).await?;
        let a = self.object(&c, b, &req.input.key).await?;
        Ok(S3Response::new(GetObjectTaggingOutput { tag_set: self.tags(&c, a.ino).await, ..Default::default() }))
    }

    async fn put_object_tagging(&self, req: S3Request<PutObjectTaggingInput>) -> S3Result<S3Response<PutObjectTaggingOutput>> {
        let c = self.caller(&req)?;
        let b = self.bucket(&c, &req.input.bucket).await?;
        let a = self.object(&c, b, &req.input.key).await?;
        let tags: Vec<(String, String)> = req
            .input
            .tagging
            .tag_set
            .iter()
            .map(|t| (t.key.clone().unwrap_or_default(), t.value.clone().unwrap_or_default()))
            .collect();
        self.set_tags(&c, a.ino, &tags).await?;
        Ok(S3Response::new(PutObjectTaggingOutput::default()))
    }

    async fn delete_object_tagging(&self, req: S3Request<DeleteObjectTaggingInput>) -> S3Result<S3Response<DeleteObjectTaggingOutput>> {
        let c = self.caller(&req)?;
        let b = self.bucket(&c, &req.input.bucket).await?;
        let a = self.object(&c, b, &req.input.key).await?;
        self.clear_tags(&c, a.ino).await?;
        Ok(S3Response::new(DeleteObjectTaggingOutput::default()))
    }
}

impl<V: Vfs> Gateway<V> {
    async fn delete_key(&self, c: &Caller, b: Ino, key: &str) -> S3Result<()> {
        let Ok(kp) = keys::parse(key) else { return Ok(()) }; // can't exist
        let mut dir = b;
        for d in &kp.dirs {
            dir = match self.vfs.lookup(c, dir, d).await {
                Ok(a) if a.kind == FileType::Dir => a.ino,
                Ok(_) | Err(VfsError::NoEnt) | Err(VfsError::NotDir) => return Ok(()),
                Err(e) => return Err(vfs_err(e)),
            };
        }
        match kp.name {
            Some(n) => match self.vfs.lookup(c, dir, n).await {
                Ok(a) if a.kind == FileType::File => {
                    match self.vfs.unlink(c, dir, n).await {
                        Ok(()) | Err(VfsError::NoEnt) => {}
                        Err(e) => return Err(vfs_err(e)),
                    }
                    self.prune(c, b, &kp.dirs).await;
                }
                Ok(_) | Err(VfsError::NoEnt) => {}
                Err(e) => return Err(vfs_err(e)),
            },
            None => {
                if kp.dirs.is_empty() {
                    return Ok(());
                }
                match self.vfs.removexattr(c, dir, list::MARKER_XATTR).await {
                    Ok(()) | Err(VfsError::NoData) => {}
                    Err(e) => return Err(vfs_err(e)),
                }
                self.prune(c, b, &kp.dirs).await;
            }
        }
        Ok(())
    }

    async fn split_items(&self, c: &Caller, items: Vec<Item>) -> (Vec<Object>, Vec<CommonPrefix>) {
        let mut contents = Vec::new();
        let mut prefixes = Vec::new();
        for it in items {
            match it {
                Item::Object { key, attr } => {
                    let size = if attr.kind == FileType::Dir { 0 } else { attr.size };
                    contents.push(Object {
                        key: Some(key),
                        size: Some(size as i64),
                        e_tag: Some(to_strong(&self.etag(c, &attr).await)),
                        last_modified: Some(ts(attr.mtime_ns)),
                        storage_class: Some(ObjectStorageClass::from_static(ObjectStorageClass::STANDARD)),
                        owner: Some(Owner { id: Some(attr.uid.to_string()), display_name: Some(attr.uid.to_string()) }),
                        ..Default::default()
                    });
                }
                Item::Prefix(p) => prefixes.push(CommonPrefix { prefix: Some(p) }),
            }
        }
        (contents, prefixes)
    }
}

/// Serve the gateway on `listener` until the future is dropped.
pub async fn serve<V: Vfs>(gw: Gateway<V>, listener: tokio::net::TcpListener) -> std::io::Result<()> {
    let users = gw.users();
    let mut b = s3s::service::S3ServiceBuilder::new(gw);
    if !users.is_empty() {
        b.set_auth(auth::UsersAuth(users));
    }
    let service = b.build();
    loop {
        let (sock, peer) = listener.accept().await?;
        let svc = service.clone();
        tokio::spawn(async move {
            let io = hyper_util::rt::TokioIo::new(sock);
            let builder = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
            if let Err(e) = builder.serve_connection(io, svc).await {
                tracing::debug!(%peer, error = %e, "S3 connection ended");
            }
        });
    }
}
