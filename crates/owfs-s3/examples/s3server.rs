//! The in-process test S3 server as a process (scripts/e2e-tier.sh, local
//! experiments). Memory only. Not for production.
//!
//!   cargo run -p owfs-s3 --features server --example s3server -- 127.0.0.1:9100 AK SK bucket...

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    if a.len() < 3 {
        eprintln!("usage: s3server LISTEN ACCESS_KEY SECRET_KEY [BUCKET...]");
        std::process::exit(2);
    }
    let buckets: Vec<&str> = a[3..].iter().map(|s| s.as_str()).collect();
    let srv = owfs_s3::testserver::TestServer::start_on(&a[0], Some((&a[1], &a[2])), &buckets).await.expect("listen");
    println!("listening on {}", srv.endpoint());
    tokio::signal::ctrl_c().await.ok();
}
