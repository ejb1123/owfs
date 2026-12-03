//! Time-based write leases vs a paused writer (durability.md, assumption 2).
//!
//! Writer A is a separate "process" (own thread and runtime). It is frozen
//! at an exact point (a sync failpoint with a delay on A's thread blocks
//! A's whole runtime, like SIGSTOP or a frozen VM) for longer than the
//! lease TTL. Meanwhile B takes the lease over, writes and flushes. Then A
//! resumes. Nothing A does after resuming may undo B's acknowledged data,
//! and A must not acknowledge anything.

use owfs_chaos::check::{decode, encode, Seen, BLOCK};
use owfs_chaos::{ChaosCluster, Config, Process};
use owfs_fault::{Action, Rule};
use owfs_volume::session::{Session, RENEW_EVERY};
use owfs_volume::volume::{VolumeLayout, Volumes};
use std::sync::Arc;
use std::time::{Duration, Instant};

const PAUSE: Duration = Duration::from_secs(16); // > LEASE_TTL (10 s)

/// Open `vol` on process `p` and keep its lease renewed like a front end
/// does. Returns once the session is open.
async fn open_on(p: &Process, meta: String, vol: &'static str) -> Arc<Session> {
    let s = p
        .run(move || async move {
            let vols = Volumes::connect(&meta).await.unwrap();
            let s = Arc::new(Session::open(&vols, vol, 64).await.unwrap());
            let t = s.clone();
            tokio::task::spawn_local(async move {
                loop {
                    tokio::time::sleep(RENEW_EVERY).await;
                    t.tick().await;
                }
            });
            s
        })
        .await
        .unwrap();
    s
}

/// Run an op on the session living on process `p`.
async fn on<T: Send + 'static, Fut: std::future::Future<Output = T> + 'static>(
    p: &Process,
    s: &Arc<Session>,
    f: impl FnOnce(Arc<Session>) -> Fut + Send + 'static,
) -> T {
    let s = s.clone();
    p.run(move || f(s)).await.expect("process alive")
}

async fn wait_fired(name: &'static str, max: Duration) {
    let t = Instant::now();
    while owfs_fault::fired(name) == 0 {
        assert!(t.elapsed() < max, "failpoint {name} never reached");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn block(vol: u32, b: u64, version: u64, session: u32) -> Vec<u8> {
    encode(vol, b, version, session)
}

/// A paused writer whose write-back commit is sent after a new writer
/// flushed: the volume must keep the new writer's data.
async fn stale_writer_after_takeover(layout: VolumeLayout, point: &'static str) {
    let _g = owfs_fault::serial();
    owfs_client::set_write_patience(Duration::from_secs(5));
    let cluster = ChaosCluster::start(Config::default()).await;
    let meta = cluster.meta_url();
    let vols = Volumes::connect(&meta).await.unwrap();
    vols.create_with("v", 4 << 20, layout).await.unwrap();

    let a = Process::start("clientA.");
    let sa = open_on(&a, meta.clone(), "v").await;
    // A: version 1 durable, then version 2 flushed to its log (stripes:
    // WAL; segments: the segment log) with the write-back still to come.
    on(&a, &sa, |s| async move { s.write(0, &block(1, 0, 1, 1), true).await }).await.unwrap();
    on(&a, &sa, |s| async move { s.write(0, &block(1, 0, 2, 1), false).await }).await.unwrap();

    // Freeze A right before its next metadata update of `point`'s kind
    // (stripes: CommitStripes of the write-back; segments: the map
    // checkpoint or the epoch start), then make it happen.
    owfs_fault::cfg(point, Rule::new(Action::Delay(PAUSE)).node("clientA.").times(1));
    let sa2 = sa.clone();
    a.spawn(move || async move {
        let _ = sa2.flush().await;
        // Write-back / checkpoint on close, as a front end does on exit.
        sa2.close().await;
    });
    wait_fired(point, Duration::from_secs(30)).await;
    let frozen_at = Instant::now();

    // B takes over once A's lease runs out, writes version 3, flushes and
    // closes (everything written back).
    let b = Process::start("clientB.");
    let sb = open_on(&b, meta.clone(), "v").await;
    on(&b, &sb, |s| async move { s.write(0, &block(1, 0, 3, 2), true).await })
        .await
        .expect("B writes after A's lease expired");
    on(&b, &sb, |s| async move { s.flush().await }).await.unwrap();
    on(&b, &sb, |s| async move { s.close().await }).await;
    assert!(frozen_at.elapsed() < PAUSE, "B must finish while A is still frozen (raise PAUSE)");

    // A resumes and finishes whatever it was doing.
    tokio::time::sleep(PAUSE.saturating_sub(frozen_at.elapsed()) + Duration::from_secs(3)).await;

    // A fresh reader sees B's data.
    let c = Session::open(&vols, "v", 16).await.unwrap();
    let got = c.read(0, BLOCK as u64).await.unwrap();
    assert_eq!(
        decode(1, 0, &got[..BLOCK]),
        Seen::Version { version: 3, session: 2 },
        "{layout:?}: B's flushed write was overwritten by a stale writer resuming at {point}"
    );
    drop(a);
}

// VIOLATED (durability.md 2b): CommitStripes isn't fenced, so the stale
// commit lands. Enabled once lease fencing (design-fencing.md) is in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "known bug: unfenced CommitStripes (durability.md 2b)"]
async fn stripes_stale_commit_after_takeover() {
    stale_writer_after_takeover(VolumeLayout::Stripes, "meta.commit").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segments_stale_checkpoint_after_takeover() {
    stale_writer_after_takeover(VolumeLayout::Segments, "meta.checkpoint").await;
}

/// The writer is frozen right before a lease renewal is sent and resumes
/// after a takeover: the renewal must be refused and nothing acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn renewal_after_takeover_is_refused() {
    for layout in [VolumeLayout::Stripes, VolumeLayout::Segments] {
        let _g = owfs_fault::serial();
        owfs_client::set_write_patience(Duration::from_secs(5));
        let cluster = ChaosCluster::start(Config::default()).await;
        let meta = cluster.meta_url();
        let vols = Volumes::connect(&meta).await.unwrap();
        vols.create_with("v", 4 << 20, layout).await.unwrap();

        let a = Process::start("clientA.");
        let sa = open_on(&a, meta.clone(), "v").await;
        on(&a, &sa, |s| async move { s.write(0, &block(1, 0, 1, 1), true).await }).await.unwrap();
        // Buffered, not flushed.
        on(&a, &sa, |s| async move { s.write(BLOCK as u64, &block(1, 1, 2, 1), false).await }).await.unwrap();
        owfs_fault::cfg("meta.lease", Rule::new(Action::Delay(PAUSE)).node("clientA.").times(1));
        wait_fired("meta.lease", RENEW_EVERY * 3).await;
        let frozen_at = Instant::now();

        let b = Process::start("clientB.");
        let sb = open_on(&b, meta.clone(), "v").await;
        on(&b, &sb, |s| async move { s.write(0, &block(1, 0, 3, 2), true).await }).await.unwrap();
        on(&b, &sb, |s| async move { s.write(BLOCK as u64, &block(1, 1, 4, 2), true).await }).await.unwrap();
        assert!(frozen_at.elapsed() < PAUSE);
        tokio::time::sleep(PAUSE.saturating_sub(frozen_at.elapsed()) + RENEW_EVERY * 2).await;

        let late = on(&a, &sa, |s| async move { s.flush().await }).await;
        assert!(late.is_err(), "{layout:?}: stale writer acknowledged a flush");
        on(&a, &sa, |s| async move { s.close().await }).await;

        on(&b, &sb, |s| async move { s.close().await }).await;
        let c = Session::open(&vols, "v", 16).await.unwrap();
        let got = c.read(0, 2 * BLOCK as u64).await.unwrap();
        assert_eq!(decode(1, 0, &got[..BLOCK]), Seen::Version { version: 3, session: 2 }, "{layout:?}");
        assert_eq!(decode(1, 1, &got[BLOCK..]), Seen::Version { version: 4, session: 2 }, "{layout:?}");
    }
}
