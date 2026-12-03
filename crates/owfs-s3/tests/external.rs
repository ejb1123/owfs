//! The client against a real S3 server (MinIO, Ceph RGW, AWS), when one is
//! configured; skipped (passes) otherwise:
//!
//!   OWFS_S3_TEST_ENDPOINT=http://127.0.0.1:9100 OWFS_S3_TEST_BUCKET=owfs-test \
//!   OWFS_S3_TEST_ACCESS_KEY=... OWFS_S3_TEST_SECRET_KEY=... cargo test -p owfs-s3 --test external
//!
//! The bucket is created if missing; objects go under a random prefix and
//! are deleted afterwards.

use owfs_s3::{Config, Credentials, S3Error, S3};

fn client() -> Option<S3> {
    let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let (e, b, a, s) = (env("OWFS_S3_TEST_ENDPOINT")?, env("OWFS_S3_TEST_BUCKET")?, env("OWFS_S3_TEST_ACCESS_KEY")?, env("OWFS_S3_TEST_SECRET_KEY")?);
    let mut cfg = Config::new(&e, &b);
    if let Some(r) = env("OWFS_S3_TEST_REGION") {
        cfg.region = r;
    }
    Some(S3::new(cfg, Credentials::new(&a, &s)).unwrap())
}

#[tokio::test]
async fn real_server_roundtrip() {
    let Some(s3) = client() else {
        eprintln!("OWFS_S3_TEST_ENDPOINT not set: skipped");
        return;
    };
    s3.create_bucket().await.unwrap();
    let p = format!("owfs-test-{:x}/", std::process::id() as u64 ^ owfs_s3::time::now_secs());
    // Keys with characters SigV4 must encode.
    let key = format!("{p}dir/a key+plus=eq&amp~tilde ü");
    let data: Vec<u8> = (0..300_000u32).map(|i| (i % 253) as u8).collect();
    s3.put(&key, data.clone()).await.unwrap();
    assert_eq!(s3.get(&key).await.unwrap(), data);
    assert_eq!(s3.get_range(&key, 12_345, 4096).await.unwrap(), data[12_345..12_345 + 4096]);
    assert_eq!(s3.head(&key).await.unwrap().unwrap().size, 300_000);
    assert!(s3.head(&format!("{p}missing")).await.unwrap().is_none());
    assert!(matches!(s3.get(&format!("{p}missing")).await, Err(S3Error::NotFound)));

    for i in 0..7 {
        s3.put(&format!("{p}list/{i}"), vec![i as u8; i]).await.unwrap();
    }
    let (page, next) = s3.list_page(&format!("{p}list/"), None, 3).await.unwrap();
    assert_eq!((page.len(), next.is_some()), (3, true));
    let all = s3.list(&format!("{p}list/")).await.unwrap();
    assert_eq!(all.len(), 7);
    assert_eq!(all[5].size, 5);
    assert!(all[0].last_modified > 1_700_000_000);

    let big: Vec<u8> = (0..(11u32 << 20) + 777).map(|i| (i.wrapping_mul(2654435761) >> 24) as u8).collect();
    let mut up = s3.upload(&format!("{p}big"), 5 << 20, 2);
    up.write(&big).await.unwrap();
    up.finish().await.unwrap();
    assert_eq!(s3.get(&format!("{p}big")).await.unwrap(), big);
    let mut up = s3.upload(&format!("{p}aborted"), 5 << 20, 2);
    up.write(&big[..6 << 20]).await.unwrap();
    up.abort().await;

    let bad = S3::new(s3.config().clone(), Credentials::new("nope", "nope")).unwrap().with_attempts(1);
    assert!(matches!(bad.put(&format!("{p}x"), vec![1]).await, Err(S3Error::Http { status: 403, .. })));

    for o in s3.list(&p).await.unwrap() {
        s3.delete(&o.key).await.unwrap();
    }
    assert!(s3.list(&p).await.unwrap().is_empty());
}
