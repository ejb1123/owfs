//! SPDK user-space NVMe backend for owfs's I/O engine.
//!
//! With the `spdk` feature, [`engine`] drives an NVMe namespace through
//! SPDK's polled user-space driver: a local drive bound to vfio-pci
//! (`trtype=PCIe`), or a remote/loopback NVMe-oF target (`trtype=TCP`).
//! It plugs into `owfs_blockio::ioq::IoEngine` as one more `IoQueue`
//! (`SpdkQueue`), so the chunk store above is unchanged.
//!
//! Without the feature (the default: no SPDK needed to build owfs) the crate
//! still parses `spdk:` device specs and [`engine`] returns `Unsupported`.
//! See docs/design-spdk.md.

pub mod spec;
pub use spec::Spec;

#[cfg(feature = "spdk")]
mod driver;
#[cfg(feature = "spdk")]
pub use driver::{open, DeviceInfo, EnvConfig, SpdkDevice, SpdkQueue};
#[cfg(feature = "spdk")]
pub mod testing;

use owfs_blockio::ioq::{IoEngine, IoOptions};
use std::io;

/// Whether this build can drive SPDK devices.
pub const ENABLED: bool = cfg!(feature = "spdk");

/// An I/O engine on the namespace (or byte window of it) `spec` names.
pub fn engine(spec: &Spec, opts: IoOptions) -> io::Result<IoEngine> {
    #[cfg(feature = "spdk")]
    {
        driver::engine(spec, opts)
    }
    #[cfg(not(feature = "spdk"))]
    {
        let _ = opts;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("{spec}: this owfs was built without SPDK support (cargo feature `spdk`)"),
        ))
    }
}

#[cfg(all(test, not(feature = "spdk")))]
mod tests {
    #[test]
    fn engine_without_feature_is_unsupported() {
        let s = super::Spec::parse("spdk:trtype=PCIe,traddr=0000:01:00.0").unwrap();
        let e = super::engine(&s, Default::default()).err().unwrap();
        assert_eq!(e.kind(), std::io::ErrorKind::Unsupported);
    }
}
