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

// Was violated before lease fencing (durability.md 2b, design-fencing.md).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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

/// Leader change mid-renewal (durability.md 2d): A's renewal is held 1 s at
/// the client while the metadata leader is killed, so it reaches whoever
/// wins the election, during the new leader's lease grace. A and B both keep
/// writing block 0 (the lease may change hands cooperatively). What's left
/// must be a write no acknowledged write started after it completed: with
/// two writers at once, an older write lands over a newer acknowledged one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_change_mid_renewal_keeps_one_writer() {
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

        owfs_fault::cfg("meta.lease", Rule::new(Action::Delay(Duration::from_secs(1))).node("clientA.").times(1));
        wait_fired("meta.lease", RENEW_EVERY * 3).await;
        let old = cluster.leader().await.expect("a leader");
        cluster.kill_meta(old);
        let t0 = Instant::now();
        eprintln!("{layout:?}: A's renewal held; killed leader meta{old}");

        // B: one write attempt every 300 ms until told to stop.
        let b = Process::start("clientB.");
        let sb = open_on(&b, meta.clone(), "v").await;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let b_task = {
            let (sb, stop) = (sb.clone(), stop.clone());
            tokio::spawn(async move {
                let mut ops = Vec::new(); // (invoke, complete, version, session, acked)
                let mut v = 1000;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    v += 1;
                    let inv = Instant::now();
                    let r = on(&b, &sb, move |s| async move { s.write(0, &block(1, 0, v, 2), true).await }).await;
                    ops.push((inv, Instant::now(), v, 2u32, r.is_ok()));
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
                (ops, b)
            })
        };

        // A: keeps writing for 20 s across the leader change, then closes.
        let mut a_ops = Vec::new();
        let mut a_log = Vec::new(); // (invoke ms, complete ms, error)
        let mut v = 1;
        while t0.elapsed() < Duration::from_secs(20) {
            v += 1;
            let inv = Instant::now();
            let r = on(&a, &sa, move |s| async move { s.write(0, &block(1, 0, v, 1), true).await }).await;
            let done = Instant::now();
            a_log.push((inv.duration_since(t0).as_millis(), done.duration_since(t0).as_millis(), r.as_ref().err().map(|e| e.to_string())));
            a_ops.push((inv, done, v, 1u32, r.is_ok()));
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        on(&a, &sa, |s| async move { s.close().await }).await;
        let a_closed = Instant::now();
        tokio::time::sleep(Duration::from_secs(15)).await;
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let (b_ops, b) = b_task.await.unwrap();
        on(&b, &sb, |s| async move { s.close().await }).await;
        let ms = |t: Instant| t.saturating_duration_since(t0).as_millis();
        let acked = |ops: &Vec<(Instant, Instant, u64, u32, bool)>| ops.iter().filter(|o| o.4).count();
        eprintln!("{layout:?}: A {}/{} acked, closed at {} ms; B {}/{} acked", acked(&a_ops), a_ops.len(), ms(a_closed), acked(&b_ops), b_ops.len());
        // Handovers show up as writes that waited for the other's next renewal.
        let slow = |ops: &Vec<(Instant, Instant, u64, u32, bool)>| ops.iter().filter(|o| o.1 - o.0 > Duration::from_millis(1000)).count();
        let longest = |ops: &Vec<(Instant, Instant, u64, u32, bool)>| ops.iter().map(|o| (o.1 - o.0).as_millis()).max();
        eprintln!("{layout:?}: writes over 1 s: A {} (longest {:?} ms), B {} (longest {:?} ms)", slow(&a_ops), longest(&a_ops), slow(&b_ops), longest(&b_ops));
        if !a_ops.iter().any(|o| o.4 && o.0.duration_since(t0) > Duration::from_secs(5)) {
            for (i, d, e) in &a_log {
                eprintln!("{layout:?}:   A write {i}..{d} ms: {}", e.as_deref().unwrap_or("ok"));
            }
            let b_first = b_ops.iter().find(|o| o.4).map(|o| ms(o.1));
            panic!("{layout:?}: A acknowledged nothing it started after 5 s (B's first ack at {b_first:?} ms): locked out after a leader change mid-renewal");
        }
        assert!(b_ops.iter().any(|o| o.4 && o.0 > a_closed), "{layout:?}: B never wrote after A closed");

        let c = Session::open(&vols, "v", 16).await.unwrap();
        let got = c.read(0, BLOCK as u64).await.unwrap();
        c.close().await;
        let seen = decode(1, 0, &got[..BLOCK]);
        let all: Vec<_> = a_ops.iter().chain(b_ops.iter()).copied().collect();
        let last_ack_inv = all.iter().filter(|o| o.4).map(|o| o.0).max().unwrap();
        // Candidates: any write (acked or not) still in flight when the
        // last acknowledged write started.
        let ok = match seen {
            Seen::Version { version, session } => all.iter().any(|o| o.2 == version && o.3 == session && o.1 >= last_ack_inv),
            _ => false,
        };
        if !ok {
            let newest = all.iter().filter(|o| o.4).max_by_key(|o| o.0).unwrap();
            let found = all.iter().find(|o| matches!(seen, Seen::Version { version, session } if o.2 == version && o.3 == session));
            panic!(
                "{layout:?}: block 0 is {seen:?} (written {:?}), but session {} acknowledged version {} started at {} ms, after that write had finished",
                found.map(|o| (ms(o.0), ms(o.1), o.4)),
                newest.3,
                newest.2,
                ms(newest.0)
            );
        }
        cluster.restart_meta(old).await.unwrap();
    }
}

/// A's renewals stop reaching metadata and its data path is slow: a FUA
/// write whose data lands after A's lease has run out on the leader (where
/// B takes over) must not be acknowledged. The ack-time check is what a
/// client clock running slow would defeat; within the 1 s margin it holds
/// (durability.md 2e).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_write_past_lease_expiry_is_not_acknowledged() {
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
        // A's next renewal hangs; its last one was sent ~RENEW_EVERY ago.
        owfs_fault::cfg("meta.lease", Rule::new(Action::Delay(PAUSE)).node("clientA.").times(1));
        wait_fired("meta.lease", RENEW_EVERY * 3).await;
        let fired = Instant::now();
        let server_expiry = fired - RENEW_EVERY + owfs_meta::LEASE_TTL;
        tokio::time::sleep(Duration::from_secs(3)).await;

        // A's write reaches the chunk servers ~6 s later: after expiry.
        let n = cluster.config().chunkservers;
        for i in 0..n {
            cluster.cs_proxy(i).set(owfs_chaos::Mode::Delay(Duration::from_secs(6)));
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let sa2 = sa.clone();
        a.spawn(move || async move {
            let r = sa2.write(BLOCK as u64, &block(1, 1, 2, 1), true).await;
            let _ = tx.send((r.map_err(|e| e.to_string()), Instant::now()));
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        for i in 0..n {
            cluster.cs_proxy(i).set(owfs_chaos::Mode::Up);
        }

        let b = Process::start("clientB.");
        let sb = open_on(&b, meta.clone(), "v").await;
        on(&b, &sb, |s| async move { s.write(2 * BLOCK as u64, &block(1, 2, 3, 2), true).await }).await.expect("B writes after A's lease expired");
        on(&b, &sb, |s| async move { s.close().await }).await;
        let (ra, at) = tokio::time::timeout(Duration::from_secs(60), rx).await.expect("A's write never finished").unwrap();
        eprintln!("{layout:?}: A's slow write: {ra:?}, {:?} after the leader's expiry", at.checked_duration_since(server_expiry));
        if ra.is_ok() {
            assert!(at < server_expiry, "{layout:?}: A acknowledged a write {:?} after its lease expired on the leader", at - server_expiry);
        }

        let c = Session::open(&vols, "v", 16).await.unwrap();
        let got = c.read(0, 3 * BLOCK as u64).await.unwrap();
        c.close().await;
        assert_eq!(decode(1, 0, &got[..BLOCK]), Seen::Version { version: 1, session: 1 }, "{layout:?}");
        let b1 = decode(1, 1, &got[BLOCK..2 * BLOCK]);
        if ra.is_ok() {
            assert_eq!(b1, Seen::Version { version: 2, session: 1 }, "{layout:?}: A's acknowledged write lost");
        } else {
            assert!(matches!(b1, Seen::Version { version: 1 | 2, session: 1 } | Seen::Zero), "{layout:?}: block 1 {b1:?}");
        }
        assert_eq!(decode(1, 2, &got[2 * BLOCK..]), Seen::Version { version: 3, session: 2 }, "{layout:?}");
        drop(a);
    }
}
