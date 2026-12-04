//! The S3 gateway over HTTP (unsigned requests, anonymous = root) against
//! MemFs: buckets, objects, metadata, ranges, listing, multipart, copy,
//! tagging, and that objects are plain files in the shared namespace.

use owfs_s3gw::{Gateway, Users};
use owfs_vfs::{Caller, MemFs, Vfs};
use reqwest::{Client, Method, StatusCode};
use std::sync::Arc;

struct S {
    base: String,
    http: Client,
    fs: Arc<MemFs>,
}

async fn start() -> S {
    let fs = Arc::new(MemFs::with_capacity(1 << 30));
    let gw = Gateway::new(fs.clone(), "/s3", Users::new(), Some(Caller::root())).await.unwrap().with_min_part(4);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", l.local_addr().unwrap());
    tokio::spawn(owfs_s3gw::serve(gw, l));
    S { base, http: Client::new(), fs }
}

impl S {
    async fn req(&self, m: Method, path: &str, body: Option<Vec<u8>>, hdrs: &[(&str, &str)]) -> (StatusCode, reqwest::header::HeaderMap, Vec<u8>) {
        let mut r = self.http.request(m, format!("{}{}", self.base, path));
        for (k, v) in hdrs {
            r = r.header(*k, *v);
        }
        if let Some(b) = body {
            r = r.body(b);
        }
        let resp = r.send().await.unwrap();
        let st = resp.status();
        let h = resp.headers().clone();
        (st, h, resp.bytes().await.unwrap().to_vec())
    }
    async fn put(&self, path: &str, body: &[u8]) -> StatusCode {
        let (st, _, b) = self.req(Method::PUT, path, Some(body.to_vec()), &[]).await;
        if st != StatusCode::OK {
            eprintln!("PUT {path}: {st} {}", String::from_utf8_lossy(&b));
        }
        st
    }
    async fn get(&self, path: &str) -> (StatusCode, Vec<u8>) {
        let (s, _, b) = self.req(Method::GET, path, None, &[]).await;
        (s, b)
    }
    async fn text(&self, path: &str) -> String {
        let (s, b) = self.get(path).await;
        assert_eq!(s, StatusCode::OK, "{}", String::from_utf8_lossy(&b));
        String::from_utf8(b).unwrap()
    }
}

/// Values of `<tag>...</tag>` in order.
fn tags(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    xml.split(&open).skip(1).map(|s| s.split(&close).next().unwrap().to_string()).collect()
}

#[tokio::test]
async fn buckets_objects_and_files() {
    let s = start().await;
    assert_eq!(s.put("/bucket1", b"").await, StatusCode::OK);
    assert_eq!(s.put("/bucket1", b"").await, StatusCode::CONFLICT);
    assert_eq!(s.put("/bucket2", b"").await, StatusCode::OK);
    assert_eq!(tags(&s.text("/").await, "Name"), ["bucket1", "bucket2"]);

    // PUT with metadata, GET, HEAD.
    let (st, h, _) = s
        .req(
            Method::PUT,
            "/bucket1/dir/sub/hello.txt",
            Some(b"hello world".to_vec()),
            &[("content-type", "text/plain"), ("x-amz-meta-color", "blue")],
        )
        .await;
    assert_eq!(st, StatusCode::OK);
    let etag = h["etag"].to_str().unwrap().to_string();
    assert_eq!(etag, "\"5eb63bbbe01eeed093cb22bb8f5acdc3\""); // md5("hello world")
    let (st, h, b) = s.req(Method::GET, "/bucket1/dir/sub/hello.txt", None, &[]).await;
    assert_eq!((st, b.as_slice()), (StatusCode::OK, &b"hello world"[..]));
    assert_eq!(h["content-type"], "text/plain");
    assert_eq!(h["x-amz-meta-color"], "blue");
    assert_eq!(h["etag"].to_str().unwrap(), etag);
    let (st, h, _) = s.req(Method::HEAD, "/bucket1/dir/sub/hello.txt", None, &[]).await;
    assert_eq!((st, h["content-length"].to_str().unwrap()), (StatusCode::OK, "11"));

    // Ranges and conditionals.
    let (st, h, b) = s.req(Method::GET, "/bucket1/dir/sub/hello.txt", None, &[("range", "bytes=6-")]).await;
    assert_eq!((st, b.as_slice()), (StatusCode::PARTIAL_CONTENT, &b"world"[..]));
    assert_eq!(h["content-range"], "bytes 6-10/11");
    let (st, _, b) = s.req(Method::GET, "/bucket1/dir/sub/hello.txt", None, &[("range", "bytes=-3")]).await;
    assert_eq!((st, b.as_slice()), (StatusCode::PARTIAL_CONTENT, &b"rld"[..]));
    let (st, _, _) = s.req(Method::GET, "/bucket1/dir/sub/hello.txt", None, &[("range", "bytes=50-60")]).await;
    assert_eq!(st, StatusCode::RANGE_NOT_SATISFIABLE);
    let (st, _, _) = s.req(Method::GET, "/bucket1/dir/sub/hello.txt", None, &[("if-none-match", &etag)]).await;
    assert_eq!(st, StatusCode::NOT_MODIFIED);
    let (st, _, _) = s.req(Method::GET, "/bucket1/dir/sub/hello.txt", None, &[("if-match", "\"nope\"")]).await;
    assert_eq!(st, StatusCode::PRECONDITION_FAILED);

    // The object is a plain file in the namespace.
    let c = Caller::root();
    let mut ino = s.fs.root();
    for comp in ["s3", "bucket1", "dir", "sub", "hello.txt"] {
        ino = s.fs.lookup(&c, ino, comp).await.unwrap().ino;
    }
    let (d, _) = s.fs.read(&c, ino, 0, 100).await.unwrap();
    assert_eq!(d, b"hello world");
    // Changing it outside S3 changes its etag.
    s.fs.write(&c, ino, 0, b"HELLO", owfs_vfs::Stable::FileSync).await.unwrap();
    let (_, h, b) = s.req(Method::GET, "/bucket1/dir/sub/hello.txt", None, &[]).await;
    assert_eq!(b, b"HELLO world");
    assert_ne!(h["etag"].to_str().unwrap(), etag);

    // Overwrite replaces atomically; missing keys 404.
    assert_eq!(s.put("/bucket1/dir/sub/hello.txt", b"v2").await, StatusCode::OK);
    assert_eq!(s.get("/bucket1/dir/sub/hello.txt").await.1, b"v2");
    assert_eq!(s.get("/bucket1/nope").await.0, StatusCode::NOT_FOUND);
    assert_eq!(s.get("/nobucket/x").await.0, StatusCode::NOT_FOUND);
    // A key can't be both an object and a prefix.
    assert_eq!(s.put("/bucket1/dir", b"x").await, StatusCode::BAD_REQUEST);
    assert_eq!(s.put("/bucket1/dir/sub/hello.txt/x", b"x").await, StatusCode::BAD_REQUEST);
    // Hidden gateway names can't be addressed.
    assert_eq!(s.put("/bucket1/.owfs-s3-tmp/x", b"x").await, StatusCode::BAD_REQUEST);

    // DELETE removes the file and its now-empty directories.
    let (st, _, _) = s.req(Method::DELETE, "/bucket1/dir/sub/hello.txt", None, &[]).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let b1 = s.fs.lookup(&c, s.fs.lookup(&c, s.fs.root(), "s3").await.unwrap().ino, "bucket1").await.unwrap().ino;
    assert!(s.fs.lookup(&c, b1, "dir").await.is_err());
    let (st, _, _) = s.req(Method::DELETE, "/bucket1/never-existed", None, &[]).await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Bucket delete: only when empty (scratch dirs don't count).
    assert_eq!(s.put("/bucket2/k", b"1").await, StatusCode::OK);
    assert_eq!(s.req(Method::DELETE, "/bucket2", None, &[]).await.0, StatusCode::CONFLICT);
    s.req(Method::DELETE, "/bucket2/k", None, &[]).await;
    assert_eq!(s.req(Method::DELETE, "/bucket2", None, &[]).await.0, StatusCode::NO_CONTENT);
    assert_eq!(s.req(Method::HEAD, "/bucket2", None, &[]).await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn listing() {
    let s = start().await;
    s.put("/bkt", b"").await;
    for k in ["a/b", "a-c", "a/a/x", "b", "c/d/e", "c/d/f", "z"] {
        assert_eq!(s.put(&format!("/bkt/{k}"), k.as_bytes()).await, StatusCode::OK);
    }
    assert_eq!(s.put("/bkt/a/", b"").await, StatusCode::OK); // directory marker
    let all = ["a-c", "a/", "a/a/x", "a/b", "b", "c/d/e", "c/d/f", "z"];
    assert_eq!(tags(&s.text("/bkt?list-type=2").await, "Key"), all);
    let x = s.text("/bkt?list-type=2&delimiter=/").await;
    assert_eq!(tags(&x, "Key"), ["a-c", "b", "z"]);
    assert_eq!(tags(&x, "Prefix")[1..], ["a/", "c/"]); // [0] is the request's <Prefix>
    let x = s.text("/bkt?list-type=2&delimiter=/&prefix=a/").await;
    assert_eq!(tags(&x, "Key"), ["a/", "a/b"]);
    // Pagination with continuation tokens.
    let mut got = Vec::new();
    let mut tok: Option<String> = None;
    loop {
        let q = match &tok {
            Some(t) => format!("/bkt?list-type=2&max-keys=3&continuation-token={t}"),
            None => "/bkt?list-type=2&max-keys=3".to_string(),
        };
        let x = s.text(&q).await;
        got.extend(tags(&x, "Key"));
        match tags(&x, "NextContinuationToken").pop() {
            Some(t) => tok = Some(t),
            None => break,
        }
    }
    assert_eq!(got, all);
    // V1 with marker.
    assert_eq!(tags(&s.text("/bkt?marker=b").await, "Key"), ["c/d/e", "c/d/f", "z"]);
    // Deleting the marker keeps the directory's other objects.
    s.req(Method::DELETE, "/bkt/a/", None, &[]).await;
    assert_eq!(tags(&s.text("/bkt?list-type=2&prefix=a/").await, "Key"), ["a/a/x", "a/b"]);
    // Multi-object delete.
    let body = "<Delete><Object><Key>a/b</Key></Object><Object><Key>z</Key></Object></Delete>";
    let (st, _, b) = s.req(Method::POST, "/bkt?delete", Some(body.into()), &[]).await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&b));
    assert_eq!(tags(&s.text("/bkt?list-type=2").await, "Key"), ["a-c", "a/a/x", "b", "c/d/e", "c/d/f"]);
}

#[tokio::test]
async fn multipart_copy_tagging() {
    let s = start().await;
    s.put("/bkt", b"").await;
    let (st, _, b) = s.req(Method::POST, "/bkt/big/obj?uploads", None, &[("content-type", "app/x")]).await;
    assert_eq!(st, StatusCode::OK);
    let id = tags(&String::from_utf8(b).unwrap(), "UploadId").pop().unwrap();
    let mut etags = Vec::new();
    for (n, part) in [(1, b"aaaa".to_vec()), (2, b"bbbb".to_vec()), (3, b"cc".to_vec())] {
        let (st, h, _) = s.req(Method::PUT, &format!("/bkt/big/obj?partNumber={n}&uploadId={id}"), Some(part), &[]).await;
        assert_eq!(st, StatusCode::OK);
        etags.push(h["etag"].to_str().unwrap().to_string());
    }
    let x = s.text(&format!("/bkt/big/obj?uploadId={id}")).await;
    assert_eq!(tags(&x, "PartNumber"), ["1", "2", "3"]);
    let x = s.text("/bkt?uploads").await;
    assert_eq!(tags(&x, "UploadId"), std::slice::from_ref(&id));
    // The upload isn't visible as an object.
    assert_eq!(tags(&s.text("/bkt?list-type=2").await, "Key"), Vec::<String>::new());
    // Out-of-order parts are refused.
    let bad = format!(
        "<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
        etags[1], etags[0]
    );
    let (st, _, _) = s.req(Method::POST, &format!("/bkt/big/obj?uploadId={id}"), Some(bad.into()), &[]).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
    let body = format!(
        "<CompleteMultipartUpload>{}</CompleteMultipartUpload>",
        etags.iter().enumerate().map(|(i, e)| format!("<Part><PartNumber>{}</PartNumber><ETag>{e}</ETag></Part>", i + 1)).collect::<String>()
    );
    let (st, _, b) = s.req(Method::POST, &format!("/bkt/big/obj?uploadId={id}"), Some(body.into()), &[]).await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&b));
    let etag = tags(&String::from_utf8(b).unwrap(), "ETag").pop().unwrap();
    assert!(etag.ends_with("-3\"") || etag.ends_with("-3&quot;"), "{etag}");
    let (st, h, b) = s.req(Method::GET, "/bkt/big/obj", None, &[]).await;
    assert_eq!((st, b.as_slice()), (StatusCode::OK, &b"aaaabbbbcc"[..]));
    assert_eq!(h["content-type"], "app/x");
    assert_eq!(tags(&s.text("/bkt?uploads").await, "UploadId"), Vec::<String>::new());
    // Abort of an unknown upload.
    let (st, _, _) = s.req(Method::DELETE, &format!("/bkt/big/obj?uploadId={id}"), None, &[]).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Server-side copy keeps the data and (by default) the metadata.
    let (st, _, b) = s.req(Method::PUT, "/bkt/copy", None, &[("x-amz-copy-source", "/bkt/big/obj")]).await;
    assert_eq!(st, StatusCode::OK, "{}", String::from_utf8_lossy(&b));
    let (_, h, b) = s.req(Method::GET, "/bkt/copy", None, &[]).await;
    assert_eq!((b.as_slice(), h["content-type"].to_str().unwrap()), (&b"aaaabbbbcc"[..], "app/x"));

    // Tagging.
    let t = "<Tagging><TagSet><Tag><Key>k1</Key><Value>v1</Value></Tag></TagSet></Tagging>";
    let (st, _, _) = s.req(Method::PUT, "/bkt/copy?tagging", Some(t.into()), &[]).await;
    assert_eq!(st, StatusCode::OK);
    let x = s.text("/bkt/copy?tagging").await;
    assert_eq!((tags(&x, "Key"), tags(&x, "Value")), (vec!["k1".to_string()], vec!["v1".to_string()]));
    let (st, _, _) = s.req(Method::DELETE, "/bkt/copy?tagging", None, &[]).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    assert!(tags(&s.text("/bkt/copy?tagging").await, "Key").is_empty());
}

#[tokio::test]
async fn large_object_streams() {
    let s = start().await;
    s.put("/bkt", b"").await;
    let data: Vec<u8> = (0..(5 << 20) + 123).map(|i| (i * 7 % 251) as u8).collect();
    assert_eq!(s.put("/bkt/large", &data).await, StatusCode::OK);
    let (st, got) = s.get("/bkt/large").await;
    assert_eq!(st, StatusCode::OK);
    assert!(got == data);
    let (_, _, part) = s.req(Method::GET, "/bkt/large", None, &[("range", "bytes=1048570-1048580")]).await;
    assert_eq!(part, &data[1048570..=1048580]);
}
