//! Devices for the chunk store tests. By default the image files the tests
//! create. With the `spdk` feature and `OWFS_TEST_SPDK=<spec>` set, every
//! image path is a window of that SPDK namespace instead (owfs-spdk's
//! `testing` module), so the whole suite runs on SpdkQueue:
//! `OWFS_TEST_SPDK="$(scripts/spdk-target.sh start)" cargo test -p
//! owfs-chunkserver --features spdk store::`.

use owfs_blockio::blockdev::FileDevice;
use owfs_blockio::ioq::{Backend, IoEngine, IoOptions, PollMode};
use std::path::Path;

fn spdk() -> bool {
    #[cfg(feature = "spdk")]
    {
        owfs_spdk::testing::target().is_some()
    }
    #[cfg(not(feature = "spdk"))]
    false
}

/// Backends to repeat backend-sensitive tests on (on SPDK: one pass, the
/// backend argument is ignored).
pub(crate) fn backends() -> Vec<Backend> {
    let mut v = vec![Backend::Threads];
    if cfg!(target_os = "linux") && !spdk() {
        v.push(Backend::IoUring);
    }
    v
}

pub(crate) fn engine(p: &Path, b: Backend) -> IoEngine {
    let opts = IoOptions { backend: b, poll: PollMode::Adaptive };
    #[cfg(feature = "spdk")]
    if spdk() {
        return owfs_spdk::testing::image_engine(p, opts).unwrap();
    }
    IoEngine::start(FileDevice::open(p).unwrap(), opts).unwrap()
}

/// The raw image bytes (tests that corrupt data behind the store's back).
pub(crate) fn raw_read(p: &Path) -> Vec<u8> {
    #[cfg(feature = "spdk")]
    if spdk() {
        return owfs_spdk::testing::read_image(p).unwrap();
    }
    std::fs::read(p).unwrap()
}

pub(crate) fn raw_write(p: &Path, data: &[u8]) {
    #[cfg(feature = "spdk")]
    if spdk() {
        return owfs_spdk::testing::write_image(p, data).unwrap();
    }
    std::fs::write(p, data).unwrap()
}
