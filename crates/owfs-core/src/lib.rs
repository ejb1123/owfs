//! Core types shared by every owfs component: identifiers, stripe layout,
//! and stripe placement.

pub mod cpus;
pub mod drive;
pub mod format;
pub mod lat;
pub mod layout;
pub mod placement;

/// A storage node in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub u32);

/// Identifies one stripe of one file. Placement and EC both work per-stripe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StripeId {
    pub inode: u64,
    pub stripe: u64,
}

impl StripeId {
    /// Stable 64-bit key for hashing this stripe (used by placement).
    pub fn key(&self) -> u64 {
        mix64(self.inode ^ self.stripe.rotate_left(32))
    }
}

/// One shard (data or parity) of one *version* of a stripe.
///
/// Stripes are copy-on-write: every rewrite stores a new version, and the
/// metadata service records which version is current. Shards of different
/// versions can therefore never be mixed when decoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ChunkId {
    pub stripe: StripeId,
    pub version: u64,
    pub index: u8,
}

/// SplitMix64 finalizer: a fast, well-distributed, deterministic 64-bit mixer.
/// Deterministic across machines/builds, unlike `std::hash::DefaultHasher`.
pub fn mix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Async worker threads for a daemon: `OWFS_THREADS` if set, else
/// `default`, at most the number of cores. A daemon sharing a host with
/// several others (one chunk server per drive, a ublk process per volume)
/// burns far more CPU with a worker per core: idle workers keep waking,
/// stealing and parking. Measured on a 32-core server: 4 workers instead of
/// 32 cut random-write CPU per I/O by 2.7x at higher throughput.
pub fn worker_threads(default: usize) -> usize {
    let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
    std::env::var("OWFS_THREADS").ok().and_then(|v| v.parse().ok()).unwrap_or(default).clamp(1, cores.max(1))
}
