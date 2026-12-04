//! A metadata commit that is applied, but whose reply never reaches the
//! client (leader crash after apply, a half partition, a timeout): the
//! client can't tell "applied" from "refused". Whatever it does next must
//! not destroy what the commit now points at (durability.md 6).

use owfs_chaos::check::{decode, encode, Seen, BLOCK};
use owfs_chaos::{ChaosCluster, Config, Mode, Process};
use owfs_fault::{Action, Rule};
use owfs_volume::session::Session;
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Stripes: the write-back's CommitStripes is applied, the reply is held
/// until the client gives up. The client then deletes the shards of the
/// version it "failed" to commit, which metadata now points at.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "known bug: commit_oldest deletes the versions of an applied commit (durability.md 6a)"]
async fn stripes_commit_applied_but_reply_lost() {
    let _g = owfs_fault::serial();
    owfs_client::set_write_patience(Duration::from_secs(3));
    let cluster = ChaosCluster::start(Config::default()).await;
    let meta = cluster.meta_url();
    let vols = Volumes::connect(&meta).await.unwrap();
    vols.create_with("v", 4 << 20, VolumeLayout::Stripes).await.unwrap();

    let a = Process::start("clientA.");
    let s = a
        .run({
            let meta = meta.clone();
            move || async move {
                let vols = Volumes::connect(&meta).await.unwrap();
                let s = Arc::new(Session::open(&vols, "v", 16).await.unwrap());
                s.write(0, &encode(1, 0, 1, 1), true).await.unwrap(); // acknowledged (WAL)
                s
            }
        })
        .await
        .unwrap();

    // Hold metadata replies from the moment the write-back commit is sent.
    owfs_fault::cfg("meta.commit", Rule::new(Action::Delay(Duration::from_millis(200))).node("clientA.").times(1));
    let s2 = s.clone();
    a.spawn(move || async move { s2.close().await });
    let t = Instant::now();
    while owfs_fault::fired("meta.commit") == 0 {
        assert!(t.elapsed() < Duration::from_secs(30), "write-back commit never sent");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for i in 0..cluster.config().metas {
        cluster.client_meta_proxy(i).set(Mode::HoldReplies);
    }
    // The client's request timeout (20 s) passes, then its close goes on.
    tokio::time::sleep(Duration::from_secs(45)).await;
    cluster.heal();
    drop(s);
    drop(a);

    let c = Session::open(&vols, "v", 16).await.expect("open after healing");
    let got = tokio::time::timeout(Duration::from_secs(60), c.read(0, BLOCK as u64)).await;
    let seen = match got {
        Ok(Ok(d)) => Some(decode(1, 0, &d)),
        _ => None,
    };
    assert_eq!(
        seen,
        Some(Seen::Version { version: 1, session: 1 }),
        "acknowledged write unreadable after a commit whose reply was lost"
    );
}
