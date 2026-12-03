//! Placement by capacity and load (WEKA task W5; docs/design-wide-stripes.md).
//!
//! New stripe versions and segment epochs go to the top of
//! [`Client::candidates`]. With every node equally weighted that is plain
//! rendezvous order (as before); here each node gets a weight from
//!
//! - **free space**: its free fraction from `GET /usage`, refreshed in the
//!   background at most every [`REFRESH`] and quantized to 1/16 steps, so
//!   equally full nodes weigh exactly the same (and rank exactly as plain
//!   rendezvous). A node under [`FULL`] free gets weight ~0: chosen only if
//!   nothing else is left;
//! - **load**: this client's shard writes in flight to it. Only a node well
//!   above the average (> 2x and > [`BUSY_MIN`]) is weighed down, by
//!   average / its count, at most 4x.
//!
//! and [`owfs_core::placement::rank_weighted`] ranks by those weights before
//! domain spreading (unchanged). Placement is stored in metadata, so a
//! weighted choice never needs recomputing. Until usage is known every
//! weight is 1. `OWFS_PLACE_BY_LOAD=0` turns it off.

use crate::Client;
use owfs_core::NodeId;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

/// How often free space is re-read from the chunk servers.
pub const REFRESH: Duration = Duration::from_secs(5);
/// Free fraction below which a node only takes data as a last resort.
pub const FULL: f64 = 0.05;
/// In-flight writes below which a node never counts as busy.
pub const BUSY_MIN: u32 = 8;
/// Weight of a node that is full or unreachable for usage: last resort.
const LAST_RESORT: f64 = 1e-3;
/// In-flight counters, indexed by node id modulo this.
const SLOTS: usize = 4096;

pub(crate) struct LoadTable {
    enabled: bool,
    /// Free fraction per node (quantized), from the last refresh.
    free: RwLock<HashMap<u32, f64>>,
    refreshed: Mutex<Option<Instant>>,
    refreshing: AtomicBool,
    inflight: Box<[AtomicU32]>,
}

impl Default for LoadTable {
    fn default() -> Self {
        Self {
            enabled: std::env::var("OWFS_PLACE_BY_LOAD").map_or(true, |v| v != "0"),
            free: RwLock::default(),
            refreshed: Mutex::new(None),
            refreshing: AtomicBool::new(false),
            inflight: (0..SLOTS).map(|_| AtomicU32::new(0)).collect(),
        }
    }
}

/// Counts one shard write to a node while alive.
pub(crate) struct InFlight<'a>(&'a AtomicU32);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl LoadTable {
    pub(crate) fn start_write(&self, node: u32) -> InFlight<'_> {
        let c = &self.inflight[node as usize % SLOTS];
        c.fetch_add(1, Ordering::Relaxed);
        InFlight(c)
    }

    fn inflight(&self, node: u32) -> u32 {
        self.inflight[node as usize % SLOTS].load(Ordering::Relaxed)
    }

    /// Weights for `nodes`, or None when they'd all be equal (then callers
    /// use plain rendezvous order, exactly as before).
    pub(crate) fn weights(&self, nodes: &[NodeId]) -> Option<HashMap<u32, f64>> {
        if !self.enabled || nodes.is_empty() {
            return None;
        }
        let free = self.free.read().unwrap();
        let loads: Vec<u32> = nodes.iter().map(|n| self.inflight(n.0)).collect();
        let avg = loads.iter().map(|&l| l as f64).sum::<f64>() / loads.len() as f64;
        let w: HashMap<u32, f64> = nodes
            .iter()
            .zip(&loads)
            .map(|(n, &l)| {
                let cap = match free.get(&n.0) {
                    None => 1.0, // not known yet: neutral
                    Some(&f) if f < FULL => LAST_RESORT,
                    Some(&f) => f,
                };
                let busy = l >= BUSY_MIN && l as f64 > 2.0 * avg;
                let load = if busy { (avg.max(1.0) / l as f64).max(0.25) } else { 1.0 };
                (n.0, cap * load)
            })
            .collect();
        let first = w.values().next().copied();
        if w.values().all(|&x| Some(x) == first) {
            return None;
        }
        Some(w)
    }

    fn stale(&self) -> bool {
        self.enabled && self.refreshed.lock().unwrap().is_none_or(|t| t.elapsed() >= REFRESH)
    }

    /// Record a free fraction (tests and the refresh task).
    pub(crate) fn set_free(&self, node: u32, used: u64, total: u64) {
        let f = if total == 0 { 0.0 } else { 1.0 - used.min(total) as f64 / total as f64 };
        // 1/16 steps: equally full nodes weigh the same.
        let q = (f * 16.0).floor() / 16.0;
        self.free.write().unwrap().insert(node, if f >= FULL { q.max(FULL) } else { f });
    }
}

impl Client {
    /// Start a background refresh of the nodes' free space if it's due and
    /// a tokio runtime is around. Never waits.
    pub(crate) fn maybe_refresh_load(&self) {
        if !self.load.stale() || self.load.refreshing.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            self.load.refreshing.store(false, Ordering::Release);
            return;
        };
        let me = self.clone();
        rt.spawn(async move {
            me.refresh_load().await;
            me.load.refreshing.store(false, Ordering::Release);
        });
    }

    /// Read every Up node's `GET /usage` now (2 s timeout each, in parallel).
    pub async fn refresh_load(&self) {
        #[derive(serde::Deserialize)]
        struct Usage {
            used_bytes: u64,
            total_bytes: u64,
        }
        *self.load.refreshed.lock().unwrap() = Some(Instant::now());
        let urls: Vec<(u32, String)> = {
            let t = self.nodes.read().unwrap();
            t.urls.iter().filter(|(id, _)| t.state.get(id) == Some(&owfs_meta::fs::NodeState::Up)).map(|(&id, u)| (id, u.clone())).collect()
        };
        let asks = urls.into_iter().map(|(id, url)| {
            let http = self.http.clone();
            async move {
                let r = http.get(format!("{url}/usage")).timeout(Duration::from_secs(2)).send().await.ok()?;
                let u: Usage = r.json().await.ok()?;
                Some((id, u.used_bytes, u.total_bytes))
            }
        });
        for (id, used, total) in futures::future::join_all(asks).await.into_iter().flatten() {
            self.load.set_free(id, used, total);
        }
    }

    /// Free fraction last seen for a node (quantized), if known.
    pub fn node_free(&self, node: u32) -> Option<f64> {
        self.load.free.read().unwrap().get(&node).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ids(n: u32) -> Vec<NodeId> {
        (0..n).map(NodeId).collect()
    }

    #[test]
    fn equal_or_unknown_nodes_mean_no_weights() {
        let t = LoadTable::default();
        assert!(t.weights(&ids(8)).is_none(), "nothing known");
        for n in 0..8 {
            t.set_free(n, 300 + n as u64, 1000); // 0.69..0.70 free: same 1/16 step
        }
        assert!(t.weights(&ids(8)).is_none(), "equally full");
    }

    #[test]
    fn fuller_and_busier_nodes_weigh_less() {
        let t = LoadTable::default();
        for n in 0..8 {
            t.set_free(n, if n < 2 { 900 } else { 100 }, 1000);
        }
        t.set_free(7, 990, 1000); // 1% free: last resort
        let w = t.weights(&ids(8)).unwrap();
        assert!(w[&0] < w[&2] / 4.0, "{w:?}");
        assert!(w[&7] < 0.01);
        // Node 3 has many writes in flight, the others none.
        let guards: Vec<_> = (0..20).map(|_| t.start_write(3)).collect();
        let w = t.weights(&ids(8)).unwrap();
        assert!(w[&3] < w[&4] && w[&3] >= w[&4] * 0.25 - 1e-9, "{w:?}");
        drop(guards);
        assert_eq!(t.inflight(3), 0);
    }
}
