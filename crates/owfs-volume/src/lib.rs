//! owfs block volumes: volume management (`volume`), the per-volume session
//! shared by every front end (`session`), and an NBD server (`nbd`) that
//! exports volumes to QEMU or the kernel's nbd client.

/// Filesystem keys (W9): enable, rotate, load.
pub mod fskeys;
pub mod metrics;
pub mod nbd;
pub mod nodeadmin;
pub mod session;
/// `owfs-ublk`: volumes as /dev/ublkbN (Linux ublk driver).
#[cfg(target_os = "linux")]
pub mod ublk;
/// `owfs-ublk host`: one process serving every volume mapped on a host.
#[cfg(target_os = "linux")]
pub mod ublk_host;
pub mod volume;
