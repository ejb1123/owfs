//! The client against the in-process server (signatures checked).

use owfs_s3::testserver::TestServer;
use owfs_s3::{Config, Credentials, S3Error, S3};

const AK: &str = "test-ak";
const SK: &str = "test-sk/with+chars";

async fn setup() -> (TestServer, S3) {
    let srv = TestServer::start(Some((AK, SK)), &[]).await.unwrap();
    let s3 = S3::new(Config::new(&srv.endpoint(), "bkt"), Credentials::new(AK, SK)).unwrap();
    s3.create_bucket().await.unwrap();
    s3.create_bucket().await.unwrap(); // idempotent
    (srv, s3)
}

#[tokio::test]
async fn put_get_range_head_delete() {
    let (_srv, s3) = setup().await;
    let key = "dir/a key+with spaces&amp;ü";
    let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
    s3.put(key, data.clone()).await.unwrap();
    assert_eq!(s3.get(key).await.unwrap(), data);
    assert_eq!(s3.get_range(key, 1000, 5000).await.unwrap(), data[1000..6000]);
    assert!(matches!(s3.get_range(key, 99_999, 2).await, Err(S3Error::Invalid(_))), "short range is an error");
    assert_eq!(s3.head(key).await.unwrap().unwrap().size, 100_000);
    assert!(s3.head("nope").await.unwrap().is_none());
    assert!(matches!(s3.get("nope").await, Err(S3Error::NotFound)));
    s3.delete(key).await.unwrap();
    s3.delete(key).await.unwrap(); // missing is fine
    assert!(s3.head(key).await.unwrap().is_none());
}

#[tokio::test]
async fn wrong_secret_is_refused() {
    let (srv, _) = setup().await;
    let bad = S3::new(Config::new(&srv.endpoint(), "bkt"), Credentials::new(AK, "wrong")).unwrap().with_attempts(1);
    match bad.put("x", vec![1]).await {
        Err(S3Error::Http { status: 403, code, .. }) => assert_eq!(code, "SignatureDoesNotMatch"),
        r => panic!("{r:?}"),
    }
}

#[tokio::test]
async fn list_pages() {
    let (_srv, s3) = setup().await;
    for i in 0..25 {
        s3.put(&format!("p/{i:03}"), vec![i as u8; i]).await.unwrap();
    }
    s3.put("q/other", vec![]).await.unwrap();
    let (page, next) = s3.list_page("p/", None, 10).await.unwrap();
    assert_eq!(page.len(), 10);
    assert!(next.is_some());
    let all = s3.list("p/").await.unwrap();
    assert_eq!(all.len(), 25);
    assert_eq!(all[7].key, "p/007");
    assert_eq!(all[7].size, 7);
    assert!(all[7].last_modified > 1_700_000_000);
    assert_eq!(s3.list("").await.unwrap().len(), 26);
}

#[tokio::test]
async fn retries_server_errors() {
    let (srv, s3) = setup().await;
    srv.fail_next(2);
    s3.put("r", vec![7; 10]).await.unwrap();
    srv.fail_next(100);
    assert!(matches!(s3.clone().with_attempts(2).get("r").await, Err(S3Error::Http { status: 500, .. })));
    srv.fail_next(0);
    assert_eq!(s3.get("r").await.unwrap(), vec![7; 10]);
}

#[tokio::test]
async fn multipart_streaming() {
    let (srv, s3) = setup().await;
    let data: Vec<u8> = (0..(13u32 << 20) + 12345).map(|i| (i.wrapping_mul(2654435761) >> 24) as u8).collect();
    let mut up = s3.upload("big", 5 << 20, 2);
    for c in data.chunks(1 << 20 | 7) {
        up.write(c).await.unwrap();
    }
    assert_eq!(up.finish().await.unwrap(), data.len() as u64);
    assert_eq!(s3.get("big").await.unwrap(), data);
    assert_eq!(srv.pending_uploads(), 0);

    // Small objects are a single PUT.
    let mut up = s3.upload("small", 5 << 20, 2);
    up.write(b"tiny").await.unwrap();
    up.finish().await.unwrap();
    assert_eq!(s3.get("small").await.unwrap(), &b"tiny"[..]);

    // Abort leaves no upload behind.
    let mut up = s3.upload("aborted", 5 << 20, 2);
    up.write(&data[..6 << 20]).await.unwrap();
    up.abort().await;
    assert_eq!(srv.pending_uploads(), 0);
    assert!(s3.head("aborted").await.unwrap().is_none());
}
