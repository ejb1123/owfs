//! Read heat for the tier mover (docs/design-tiering.md): what was read
//! recently. A key is a segment epoch (`stripe` = `SEG_STRIPE | epoch`) or
//! a stripe of an inode; the mover maps stripes to its 1 MiB units. `GET /heat?drain=1` returns and clears what was read since the
//! last drain; the mover drains every pass, so the map only holds units
//! read in the last few minutes.
//!
//! Cost per read: one hash and one uncontended lock of 64 shards, a no-op
//! when the unit was already touched this second. Bounded at 1M keys; past
//! that, new keys set `overflow` (the mover then treats everything as
//! read). Per process (production runs one chunk server per process).
//! `OWFS_HEAT=0` turns it off.

use owfs_core::ChunkId;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex};

const SHARDS: usize = 64;
const MAX_KEYS: usize = 1 << 20;
/// Same values as `owfs_meta::fs::{SEG_STRIPE, WAL_STRIPE}`.
const SEG_STRIPE: u64 = 1 << 62;
const WAL_STRIPE: u64 = 1 << 63;

struct Heat {
    on: bool,
    shards: Vec<Mutex<HashMap<(u64, u64), u64>>>,
    overflow: AtomicBool,
}

static HEAT: LazyLock<Heat> = LazyLock::new(|| Heat {
    on: std::env::var("OWFS_HEAT").map_or(true, |v| v != "0"),
    shards: (0..SHARDS).map(|_| Mutex::new(HashMap::new())).collect(),
    overflow: AtomicBool::new(false),
});

/// The tiering unit a chunk belongs to (None: not tierable, e.g. WAL records).
// Segment and stripe chunks map the same way today; the branches stay
// separate on purpose (one place to change when segments tier differently).
#[allow(clippy::if_same_then_else)]
pub fn unit(id: &ChunkId) -> Option<(u64, u64)> {
    let s = id.stripe.stripe;
    if s & WAL_STRIPE != 0 {
        None
    } else if s & SEG_STRIPE != 0 {
        Some((id.stripe.inode, s))
    } else {
        Some((id.stripe.inode, s))
    }
}

/// Record a read of `id`.
pub fn touch(id: &ChunkId) {
    let h = &*HEAT;
    if !h.on {
        return;
    }
    let Some(key) = unit(id) else { return };
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    let shard = (owfs_core::mix64(key.0 ^ key.1.rotate_left(29)) % SHARDS as u64) as usize;
    let mut m = h.shards[shard].lock().unwrap();
    if let Some(t) = m.get_mut(&key) {
        *t = now;
    } else if m.len() >= MAX_KEYS / SHARDS {
        h.overflow.store(true, Ordering::Relaxed);
    } else {
        m.insert(key, now);
    }
}

/// Everything read since the last drain: (overflowed, [(inode, unit, unix secs)]).
pub fn drain() -> (bool, Vec<(u64, u64, u64)>) {
    let h = &*HEAT;
    let mut out = Vec::new();
    for s in &h.shards {
        out.extend(std::mem::take(&mut *s.lock().unwrap()).into_iter().map(|((i, u), t)| (i, u, t)));
    }
    (h.overflow.swap(false, Ordering::Relaxed), out)
}

/// Without clearing (`GET /heat`).
pub fn peek() -> (bool, Vec<(u64, u64, u64)>) {
    let h = &*HEAT;
    let mut out = Vec::new();
    for s in &h.shards {
        out.extend(s.lock().unwrap().iter().map(|(&(i, u), &t)| (i, u, t)));
    }
    (h.overflow.load(Ordering::Relaxed), out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use owfs_core::StripeId;

    fn id(inode: u64, stripe: u64) -> ChunkId {
        ChunkId { stripe: StripeId { inode, stripe }, version: 1, index: 0 }
    }

    #[test]
    fn units_and_drain() {
        assert_eq!(unit(&id(5, 700)), Some((5, 700)));
        assert_eq!(unit(&id(5, SEG_STRIPE | 9)), Some((5, SEG_STRIPE | 9)));
        assert_eq!(unit(&id(5, WAL_STRIPE | 9)), None);
        touch(&id(77_001, 3));
        touch(&id(77_001, 3)); // again
        touch(&id(77_001, SEG_STRIPE | 2));
        let (_, keys) = peek();
        assert!(keys.iter().any(|k| k.0 == 77_001 && k.1 == 3));
        let (_, keys) = drain();
        let mine: Vec<_> = keys.iter().filter(|k| k.0 == 77_001).collect();
        assert_eq!(mine.len(), 2);
        assert!(drain().1.iter().all(|k| k.0 != 77_001), "drained");
    }
}
