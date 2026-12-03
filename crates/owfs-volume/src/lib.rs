//! owfs block volumes: volume management (`volume`) and an NBD server
//! (`nbd`) that exports volumes to QEMU or the kernel's nbd client.

pub mod nbd;
pub mod volume;
