//! Stripe placement: which nodes hold the shards of a given stripe.
//!
//! This is the heart of *distributed* erasure coding. Every stripe picks its
//! own set of `width` nodes, so when a node fails, the stripes it was part of
//! are spread across the whole cluster and every surviving node shares the
//! rebuild work.
//!
//! Requirements for `place_stripe`:
//!   1. Returns exactly `width` nodes, all distinct (a stripe must survive
//!      losing `parity` nodes, which breaks if one node holds two shards).
//!   2. Deterministic: same (key, nodes) -> same answer, on any machine, with
//!      no lookup table. Any client can compute where a chunk lives.
//!   3. Even: over many stripes, each node gets roughly the same share.
//!   4. Stable (nice to have): adding/removing one node should move as few
//!      existing shards as possible.

use crate::{mix64, NodeId};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PlacementError {
    #[error("stripe needs {width} distinct nodes but cluster has only {available}")]
    NotEnoughNodes { width: usize, available: usize },
}

/// Pick `width` distinct nodes for the stripe identified by `key`.
/// The position in the returned Vec is the shard index (0..data are data
/// shards, the rest are parity).
pub fn place_stripe(key: u64, nodes: &[NodeId], width: usize) -> Result<Vec<NodeId>, PlacementError> {
    if nodes.len() < width {
        return Err(PlacementError::NotEnoughNodes { width, available: nodes.len() });
    }

    // Rendezvous (highest-random-weight) hashing: every node gets a
    // per-stripe score; the top `width` scores win. A node's score for a
    // stripe never depends on which *other* nodes exist, so adding/removing
    // one node only changes stripes where that node enters/leaves the top set.
    // The node id is pre-mixed so adjacent ids don't produce correlated scores.
    let mut scored: Vec<(u64, NodeId)> = nodes
        .iter()
        .map(|&n| (mix64(key ^ mix64(n.0 as u64)), n))
        .collect();
    // Tie-break on NodeId so the result is a total order (fully deterministic).
    scored.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    Ok(scored.into_iter().take(width).map(|(_, n)| n).collect())
}

/// All nodes in rendezvous order for this key: the first `width` are the
/// preferred placement, the rest are fallbacks (used when a preferred node is
/// down, and as rebuild/rebalance targets).
pub fn rank_nodes(key: u64, nodes: &[NodeId]) -> Vec<NodeId> {
    let mut scored: Vec<(u64, NodeId)> = nodes.iter().map(|&n| (mix64(key ^ mix64(n.0 as u64)), n)).collect();
    scored.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
    scored.into_iter().map(|(_, n)| n).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    fn cluster(n: u32) -> Vec<NodeId> {
        (0..n).map(NodeId).collect()
    }

    #[test]
    fn distinct_and_correct_width() {
        let nodes = cluster(10);
        for key in 0..1000 {
            let p = place_stripe(key, &nodes, 6).unwrap();
            assert_eq!(p.len(), 6);
            assert_eq!(p.iter().collect::<HashSet<_>>().len(), 6, "duplicate node for key {key}");
        }
    }

    #[test]
    fn deterministic() {
        let nodes = cluster(12);
        assert_eq!(place_stripe(42, &nodes, 6).unwrap(), place_stripe(42, &nodes, 6).unwrap());
    }

    #[test]
    fn roughly_even() {
        let nodes = cluster(10);
        let mut counts: HashMap<NodeId, usize> = HashMap::new();
        let stripes = 20_000u64;
        for key in 0..stripes {
            for n in place_stripe(key, &nodes, 6).unwrap() {
                *counts.entry(n).or_default() += 1;
            }
        }
        let expected = (stripes as usize * 6) / nodes.len();
        for (node, c) in counts {
            let dev = (c as f64 - expected as f64).abs() / expected as f64;
            assert!(dev < 0.05, "{node:?} got {c}, expected ~{expected}");
        }
    }

    #[test]
    fn adding_a_node_moves_little() {
        // Growing 10 -> 11 nodes should move ~width/11 of shards, not most.
        let before = cluster(10);
        let after = cluster(11);
        let (mut moved, mut total) = (0usize, 0usize);
        for key in 0..10_000u64 {
            let a: HashSet<_> = place_stripe(key, &before, 6).unwrap().into_iter().collect();
            let b: HashSet<_> = place_stripe(key, &after, 6).unwrap().into_iter().collect();
            moved += a.difference(&b).count();
            total += 6;
        }
        let frac = moved as f64 / total as f64;
        assert!(frac < 0.15, "moved {:.1}% of shards", frac * 100.0);
    }

    #[test]
    fn ranking_extends_placement() {
        let nodes = cluster(9);
        for key in 0..100 {
            let ranked = rank_nodes(key, &nodes);
            assert_eq!(ranked.len(), 9);
            assert_eq!(&ranked[..6], &place_stripe(key, &nodes, 6).unwrap()[..]);
        }
    }

    #[test]
    fn too_few_nodes() {
        assert_eq!(
            place_stripe(1, &cluster(4), 6),
            Err(PlacementError::NotEnoughNodes { width: 6, available: 4 })
        );
    }
}
