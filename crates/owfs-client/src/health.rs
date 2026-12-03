//! Cluster exposure, as `owfsctl health` reports it: what is degraded now,
//! and what would become unreadable if one failure domain failed. Counts
//! stripes and segment-volume epochs alike.

use crate::meta::MetaClient;
use crate::ClientError;
use owfs_meta::fs::{NodeState, NO_NODE};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct Exposure {
    /// Stripes and segment epochs.
    pub groups: usize,
    pub stripes: usize,
    pub epochs: usize,
    /// Groups with a shard pending (`NO_NODE`) or on a node that isn't Up.
    pub degraded: usize,
    /// Groups that would be unreadable if one more failure domain failed:
    /// shards already lost plus the most in any one domain exceed parity.
    pub domain_exposed: usize,
    /// Failure domains with an Up node.
    pub domains: usize,
    /// The layout can't survive losing a domain on this many domains at
    /// all (domains × parity < width): no placement fixes it.
    pub too_few_domains: bool,
}

/// One group's (lost now, lost if its worst domain fails) given node
/// states and domains.
fn assess(nodes: &[u32], state: &HashMap<u32, NodeState>, dom: &HashMap<u32, String>) -> (usize, usize) {
    let live: Vec<u32> = nodes.iter().copied().filter(|n| *n != NO_NODE && state.get(n) == Some(&NodeState::Up)).collect();
    let lost = nodes.len() - live.len();
    let worst = owfs_core::placement::max_per_domain(live, |n| dom.get(&n).cloned().unwrap_or_default());
    (lost, lost + worst)
}

pub async fn exposure(meta: &MetaClient) -> Result<Exposure, ClientError> {
    let cfg = meta.config().await?;
    let state: HashMap<u32, NodeState> = cfg.nodes.iter().map(|n| (n.id, n.state)).collect();
    let dom: HashMap<u32, String> = cfg.nodes.iter().map(|n| (n.id, n.domain_key())).collect();
    let domains: HashSet<&String> = cfg.nodes.iter().filter(|n| n.state == NodeState::Up).map(|n| &dom[&n.id]).collect();
    let parity = cfg.layout.parity as usize;
    let width = (cfg.layout.data + cfg.layout.parity) as usize;
    let mut e = Exposure {
        domains: domains.len(),
        too_few_domains: domains.len() * parity < width,
        ..Default::default()
    };
    let mut add = |nodes: &[u32]| {
        let (lost, if_domain_fails) = assess(nodes, &state, &dom);
        e.groups += 1;
        e.degraded += usize::from(lost > 0);
        e.domain_exposed += usize::from(if_domain_fails > parity);
    };
    let stripes = meta.all_stripes().await?;
    for (_, _, l) in &stripes {
        add(&l.nodes);
    }
    let mut epochs = 0;
    for (_, seg) in meta.seglogs().await? {
        for (_, nodes) in &seg.epochs {
            if nodes.is_empty() {
                continue; // released to a tier: no shards on nodes
            }
            add(nodes);
            epochs += 1;
        }
    }
    e.stripes = stripes.len();
    e.epochs = epochs;
    Ok(e)
}
