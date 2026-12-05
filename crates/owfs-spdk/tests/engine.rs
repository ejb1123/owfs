//! SpdkQueue under owfs's IoEngine, on a real SPDK target. Skipped unless
//! OWFS_TEST_SPDK is set (scripts/spdk-target.sh start prints a value; the
//! default namespace is a malloc bdev over NVMe/TCP on 127.0.0.1).
#![cfg(feature = "spdk")]

use owfs_blockio::blockdev::AlignedBuf;
use owfs_blockio::ioq::{IoEngine, IoOptions, PollMode};
use owfs_spdk::testing::{image_engine, read_image, target, write_image};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;

fn image(dir: &tempfile::TempDir, name: &str, size: u64) -> PathBuf {
    let p = dir.path().join(name);
    std::fs::File::create(&p).unwrap().set_len(size).unwrap();
    p
}

fn eng(p: &Path, poll: PollMode) -> IoEngine {
    image_engine(p, IoOptions { poll, ..Default::default() }).unwrap()
}

macro_rules! need_target {
    () => {
        if target().is_none() {
            eprintln!("OWFS_TEST_SPDK not set: skipped");
            return;
        }
    };
}

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(13).wrapping_add(seed)).collect()
}

#[tokio::test]
async fn roundtrip_every_poll_mode() {
    need_target!();
    let dir = tempfile::tempdir().unwrap();
    for (i, poll) in [PollMode::Adaptive, PollMode::Spin].into_iter().enumerate() {
        let p = image(&dir, &format!("img{i}"), 1 << 20);
        let io = eng(&p, poll);
        assert_eq!(io.backend(), "spdk");
        assert_eq!(io.len(), 1 << 20);
        // A fresh window reads as zeros, like a fresh image file.
        assert!(io.read(0, 1 << 20).await.unwrap().iter().all(|&b| b == 0));

        let mut w = AlignedBuf::zeroed(8192);
        w[..4].copy_from_slice(b"spdk");
        w[4096..4100].copy_from_slice(b"two!");
        io.write(4096, w).await.unwrap();
        io.flush().await.unwrap();
        let r = io.read(4096, 8192).await.unwrap();
        assert_eq!((&r[..4], &r[4096..4100]), (&b"spdk"[..], &b"two!"[..]), "{poll:?}");

        assert!(io.read(100, 4096).await.is_err(), "unaligned must fail");
        assert!(io.write(1 << 20, AlignedBuf::zeroed(4096)).await.is_err(), "past end must fail");
        assert!(io.read((1 << 20) - 4096, 8192).await.is_err(), "read past end must fail");
        // The engine still works after refused ops.
        assert_eq!(&io.read(4096, 4096).await.unwrap()[..4], b"spdk");
    }
}

#[tokio::test]
async fn reopen_keeps_data_and_windows_are_isolated() {
    need_target!();
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (image(&dir, "a", 2 << 20), image(&dir, "b", 2 << 20));
    {
        let io = eng(&a, PollMode::Adaptive);
        let mut w = AlignedBuf::zeroed(2 << 20);
        w.copy_from_slice(&pattern(2 << 20, 7));
        io.write(0, w).await.unwrap();
        io.flush().await.unwrap();
    }
    // Same path: same window, data still there (crash-recovery tests rely on it).
    let io = eng(&a, PollMode::Adaptive);
    assert_eq!(&io.read(0, 2 << 20).await.unwrap()[..], &pattern(2 << 20, 7)[..]);
    // Another image: its own zeroed window.
    let iob = eng(&b, PollMode::Adaptive);
    assert!(iob.read(0, 2 << 20).await.unwrap().iter().all(|&x| x == 0));
    drop((io, iob));

    // Raw image access goes through the same windows.
    assert_eq!(read_image(&a).unwrap(), pattern(2 << 20, 7));
    let mut raw = read_image(&a).unwrap();
    raw[5000] ^= 0xff;
    write_image(&a, &raw).unwrap();
    let io = eng(&a, PollMode::Adaptive);
    assert_eq!(io.read(4096, 4096).await.unwrap()[5000 - 4096], pattern(2 << 20, 7)[5000] ^ 0xff);
}

/// 4 MiB ops are far above the target's max transfer (128 KiB): SPDK splits
/// them into child requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_ios_split_and_verify() {
    need_target!();
    let dir = tempfile::tempdir().unwrap();
    let p = image(&dir, "big", 32 << 20);
    let io = eng(&p, PollMode::Adaptive);
    let mut set = tokio::task::JoinSet::new();
    for i in 0..8u64 {
        let io = io.clone();
        set.spawn(async move {
            let data = pattern(4 << 20, i as u8);
            let mut w = AlignedBuf::zeroed(4 << 20);
            w.copy_from_slice(&data);
            io.write(i * (4 << 20), w).await.unwrap();
            assert_eq!(&io.read(i * (4 << 20), 4 << 20).await.unwrap()[..], &data[..]);
        });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
}

/// Far more concurrent ops than queue entries, some needing many requests:
/// the driver's backlog plus SpdkQueue's -ENOMEM backlog keep them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_concurrent_ops_beyond_queue_depth() {
    need_target!();
    let dir = tempfile::tempdir().unwrap();
    let p = image(&dir, "busy", 16 << 20);
    let io = eng(&p, PollMode::Spin);
    let mut set = tokio::task::JoinSet::new();
    for i in 0..2000u64 {
        let io = io.clone();
        set.spawn(async move {
            let blocks = 1 + (i % 4) as usize; // 4..16 KiB
            let off = (i % 1000) * 16384;
            if i < 1000 {
                let mut w = AlignedBuf::zeroed(blocks * 4096);
                w.copy_from_slice(&pattern(blocks * 4096, i as u8));
                io.write(off, w).await.unwrap();
            } else {
                io.read(off, blocks * 4096).await.unwrap();
            }
        });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
    io.flush().await.unwrap();
    for i in (0..1000u64).step_by(37) {
        let blocks = 1 + (i % 4) as usize;
        assert_eq!(&io.read((i % 1000) * 16384, blocks * 4096).await.unwrap()[..], &pattern(blocks * 4096, i as u8)[..]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_commit_coalesces_flushes() {
    need_target!();
    let dir = tempfile::tempdir().unwrap();
    let p = image(&dir, "gc", 4 << 20);
    let io = eng(&p, PollMode::Adaptive);
    let mut set = tokio::task::JoinSet::new();
    for i in 0..200u64 {
        let io = io.clone();
        set.spawn(async move {
            io.write(i * 4096, AlignedBuf::zeroed(4096)).await.unwrap();
            io.flush().await.unwrap();
        });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
    let req = io.stats().flush_requests.load(Ordering::Relaxed);
    let dev = io.stats().device_flushes.load(Ordering::Relaxed);
    assert_eq!(req, 200);
    assert!(dev < req, "expected coalescing, got {dev} device flushes for {req} requests");
}

/// Whole-namespace engine from a spec with a window, and the device info.
#[tokio::test]
async fn spec_window_engine_and_info() {
    need_target!();
    let mut spec = target().unwrap().clone();
    let dev = owfs_spdk::open(&spec).unwrap();
    let info = dev.info().clone();
    assert!(info.ns_bytes >= 64 << 20 && info.sector >= 512, "{info:?}");
    assert!(!info.pcie);
    // The last 1 MiB of the namespace: the image windows start at the front.
    spec.off = info.ns_bytes - (1 << 20);
    spec.len = None;
    spec.qd = Some(4);
    let io = owfs_spdk::engine(&spec, IoOptions::default()).unwrap();
    assert_eq!(io.len(), 1 << 20);
    let mut w = AlignedBuf::zeroed(4096);
    w[..3].copy_from_slice(b"end");
    io.write((1 << 20) - 4096, w).await.unwrap();
    assert_eq!(&io.read((1 << 20) - 4096, 4096).await.unwrap()[..3], b"end");
    // Bad windows are refused.
    spec.off = info.ns_bytes;
    assert!(owfs_spdk::engine(&spec, IoOptions::default()).is_err());
    spec.off = 0;
    spec.len = Some(info.ns_bytes + 4096);
    assert!(owfs_spdk::engine(&spec, IoOptions::default()).is_err());
}

/// Target loss: I/O fails with an error, nothing hangs. Needs a target this
/// test may kill: OWFS_TEST_SPDK_DOOMED=<spec>, OWFS_TEST_SPDK_KILL=<shell
/// command that stops it> (scripts/spdk-test.sh sets both).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn target_loss_fails_io_instead_of_hanging() {
    let (Ok(doomed), Ok(kill)) = (std::env::var("OWFS_TEST_SPDK_DOOMED"), std::env::var("OWFS_TEST_SPDK_KILL")) else {
        eprintln!("OWFS_TEST_SPDK_DOOMED/OWFS_TEST_SPDK_KILL not set: skipped");
        return;
    };
    let mut spec = owfs_spdk::Spec::parse(&doomed).unwrap();
    spec.len = Some(8 << 20);
    let io = owfs_spdk::engine(&spec, IoOptions::default()).unwrap();
    io.write(0, AlignedBuf::zeroed(4096)).await.unwrap();
    // Keep I/O running while the target dies.
    let busy = {
        let io = io.clone();
        tokio::spawn(async move {
            let mut errors = 0;
            for i in 0..1_000_000u64 {
                if io.write((i % 2048) * 4096, AlignedBuf::zeroed(4096)).await.is_err() {
                    errors += 1;
                    if errors > 10 {
                        return errors;
                    }
                }
            }
            errors
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let st = std::process::Command::new("sh").arg("-c").arg(&kill).status().unwrap();
    assert!(st.success(), "kill command failed");
    let errors = tokio::time::timeout(Duration::from_secs(60), busy).await.expect("I/O hung after target loss").unwrap();
    assert!(errors > 0);
    let r = tokio::time::timeout(Duration::from_secs(30), io.read(0, 4096)).await.expect("read hung");
    assert!(r.is_err(), "read after target loss must fail");
}

/// Drive health on an SPDK-owned drive: SMART (0x02) and the error log
/// (0x01) through the admin queue, sharing the engine's controller.
#[tokio::test(flavor = "multi_thread")]
async fn log_pages_on_the_admin_queue() {
    need_target!();
    let spec = target().unwrap().clone();
    // An engine first, as in the chunk server: Admin reuses its controller.
    let io = owfs_spdk::engine(&spec, IoOptions::default()).unwrap();
    let admin = owfs_spdk::Admin::open(&spec).unwrap();
    let smart = tokio::task::spawn_blocking(move || admin.log_page(0x02, 512)).await.unwrap().unwrap();
    assert_eq!(smart.len(), 512);
    let dev = owfs_spdk::open(&spec).unwrap();
    let errlog = dev.log_page(0x01, 64 * 64).unwrap();
    assert_eq!(errlog.len(), 64 * 64);
    // Odd lengths round up on the wire and come back as asked.
    assert_eq!(dev.log_page(0x02, 510).unwrap().len(), 510);
    // An unsupported log page is an NVMe status, not a hang or a crash.
    assert!(dev.log_page(0xbf, 512).is_err());
    // I/O still works alongside (admin and I/O queues are separate). Read
    // only: the other tests' windows share this namespace.
    assert_eq!(io.read(0, 4096).await.unwrap().len(), 4096);
}
