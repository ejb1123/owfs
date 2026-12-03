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

/// All nodes in *weighted* rendezvous order for this key: node `n` with
/// weight `w > 0` scores `w / -ln(u)`, `u` its per-key hash in (0, 1)
/// (weighted rendezvous hashing). Over many keys a node is ranked first in
/// proportion to its weight, and like `rank_nodes` a node's score never
/// depends on the others, so changing one weight moves only that node's
/// share. Equal weights give exactly `rank_nodes`' order. Nodes with
/// weight 0 (or not finite) go last, in `rank_nodes` order: used only when
/// nothing else is left.
pub fn rank_weighted(key: u64, nodes: &[NodeId], weight: impl Fn(NodeId) -> f64) -> Vec<NodeId> {
    let mut scored: Vec<(f64, u64, NodeId)> = nodes
        .iter()
        .map(|&n| {
            let h = mix64(key ^ mix64(n.0 as u64));
            let w = weight(n);
            let score = if w > 0.0 && w.is_finite() {
                // u in (0, 1): top 53 bits, centered so it's never 0 or 1.
                let u = ((h >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
                // -ln(u) is decreasing in h, so equal weights keep h's order.
                w / -u.ln()
            } else {
                -1.0
            };
            (score, h, n)
        })
        .collect();
    scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1)).then(a.2.cmp(&b.2)));
    scored.into_iter().map(|(_, _, n)| n).collect()
}

/// Reorder a ranked candidate list so the front spans as many failure
/// domains as possible: each domain's best-ranked node first (in rank
/// order), then each domain's second-best, and so on. Deterministic and
/// stable, so with every node in its own domain it changes nothing.
///
/// Taking the first `width` then gives every domain at most
/// `ceil(width / domains)` shards of a stripe.
pub fn spread_domains<D: Eq + std::hash::Hash>(ranked: &[u32], domain: impl Fn(u32) -> D) -> Vec<u32> {
    let mut seen: std::collections::HashMap<D, usize> = std::collections::HashMap::new();
    let mut tiered: Vec<(usize, usize, u32)> = ranked
        .iter()
        .enumerate()
        .map(|(pos, &n)| {
            let c = seen.entry(domain(n)).or_insert(0);
            *c += 1;
            (*c - 1, pos, n)
        })
        .collect();
    tiered.sort_unstable();
    tiered.into_iter().map(|(_, _, n)| n).collect()
}

/// Largest number of a stripe's shards that sit in one failure domain
/// (`NO_NODE`-style placeholders are skipped by the caller's filter).
pub fn max_per_domain<D: Eq + std::hash::Hash>(nodes: impl IntoIterator<Item = u32>, domain: impl Fn(u32) -> D) -> usize {
    let mut count: std::collections::HashMap<D, usize> = std::collections::HashMap::new();
    for n in nodes {
        *count.entry(domain(n)).or_insert(0) += 1;
    }
    count.into_values().max().unwrap_or(0)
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

    #[test]
    fn weighted_ranking_matches_unweighted_with_equal_weights() {
        let nodes = cluster(24);
        for key in 0..500u64 {
            assert_eq!(rank_weighted(key, &nodes, |_| 1.0), rank_nodes(key, &nodes), "key {key}");
            assert_eq!(rank_weighted(key, &nodes, |_| 0.3), rank_nodes(key, &nodes), "key {key}");
        }
    }

    #[test]
    fn weighted_ranking_shares_follow_weights() {
        // Nodes 0..4 weigh 1/4 of the rest: they should lead ~1/4 as often.
        let nodes = cluster(12);
        let w = |n: NodeId| if n.0 < 4 { 0.25 } else { 1.0 };
        let mut first: HashMap<NodeId, usize> = HashMap::new();
        let keys = 40_000u64;
        for key in 0..keys {
            *first.entry(rank_weighted(key, &nodes, w)[0]).or_default() += 1;
        }
        let total_w = 4.0 * 0.25 + 8.0;
        for n in &nodes {
            let expect = keys as f64 * w(*n) / total_w;
            let got = first.get(n).copied().unwrap_or(0) as f64;
            assert!((got - expect).abs() / expect < 0.1, "{n:?}: {got} vs ~{expect}");
        }
        // Zero weight: always last, still present.
        for key in 0..200u64 {
            let r = rank_weighted(key, &nodes, |n| if n.0 == 3 { 0.0 } else { 1.0 });
            assert_eq!((r.len(), r[11]), (12, NodeId(3)));
        }
    }

    #[test]
    fn changing_one_weight_moves_only_that_node() {
        let nodes = cluster(16);
        for key in 0..2000u64 {
            let a = rank_weighted(key, &nodes, |_| 1.0);
            let b = rank_weighted(key, &nodes, |n| if n.0 == 5 { 0.2 } else { 1.0 });
            let strip = |v: &[NodeId]| v.iter().copied().filter(|n| n.0 != 5).collect::<Vec<_>>();
            assert_eq!(strip(&a), strip(&b), "others keep their relative order (key {key})");
        }
    }

    #[test]
    fn domains_spread_shards() {
        // 9 nodes in 3 domains of 3 (domain = id / 3); 4+2 stripes.
        let nodes = cluster(9);
        let dom = |n: u32| n / 3;
        for key in 0..2000u64 {
            let ranked: Vec<u32> = rank_nodes(key, &nodes).into_iter().map(|n| n.0).collect();
            let spread = spread_domains(&ranked, dom);
            assert_eq!(spread.len(), 9);
            assert_eq!(max_per_domain(spread[..6].iter().copied(), dom), 2, "key {key}: {spread:?}");
            // Within a tier, rendezvous order is kept (stability).
            let tier0: Vec<u32> = ranked.iter().copied().filter(|n| spread[..3].contains(n)).collect();
            assert_eq!(&spread[..3], &tier0[..]);
        }
        // Every node its own domain: no change at all.
        let ranked: Vec<u32> = rank_nodes(7, &nodes).into_iter().map(|n| n.0).collect();
        assert_eq!(spread_domains(&ranked, |n| n), ranked);
        // One domain: no change either.
        assert_eq!(spread_domains(&ranked, |_| 0), ranked);
    }

    #[test]
    fn uneven_domains_still_spread() {
        // Domains of sizes 5, 1, 1: the two small ones always get a shard.
        let nodes = cluster(7);
        let dom = |n: u32| if n < 5 { 0 } else { n };
        for key in 0..500u64 {
            let ranked: Vec<u32> = rank_nodes(key, &nodes).into_iter().map(|n| n.0).collect();
            let s = spread_domains(&ranked, dom);
            assert!(s[..6].contains(&5) && s[..6].contains(&6));
            assert_eq!(max_per_domain(s[..6].iter().copied(), dom), 4);
        }
    }
}
