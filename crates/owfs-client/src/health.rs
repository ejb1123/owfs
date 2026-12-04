//! Cluster exposure, as `owfsctl health` reports it: what is degraded now,
//! and what would become unreadable if one failure domain failed. Counts
//! stripes and segment-volume epochs alike, each against its own file's
//! layout (a 16+2 file next to 4+2 ones).

use crate::meta::MetaClient;
use crate::ClientError;
use owfs_meta::fs::{Layout, NodeState, NO_NODE};
use std::collections::{BTreeSet, HashMap, HashSet};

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
    /// Some exposed group's layout can't survive losing a domain on this
    /// many domains at all (domains × parity < width): no placement fixes it.
    pub too_few_domains: bool,
    /// Those layouts, as "4+2 needs 3".
    pub too_wide: Vec<String>,
}

pub async fn exposure(meta: &MetaClient) -> Result<Exposure, ClientError> {
    let cfg = meta.config().await?;
    let state: HashMap<u32, NodeState> = cfg.nodes.iter().map(|n| (n.id, n.state)).collect();
    let dom: HashMap<u32, String> = cfg.nodes.iter().map(|n| (n.id, n.domain_key())).collect();
    let domains: HashSet<&String> = cfg.nodes.iter().filter(|n| n.state == NodeState::Up).map(|n| &dom[&n.id]).collect();
    let mut e = Exposure { domains: domains.len(), ..Default::default() };
    let mut too_wide = BTreeSet::new();
    let mut add = |layout: Layout, nodes: &[u32], e: &mut Exposure| {
        let live: Vec<u32> = nodes.iter().copied().filter(|n| *n != NO_NODE && state.get(n) == Some(&NodeState::Up)).collect();
        let lost = nodes.len() - live.len();
        let worst = owfs_core::placement::max_per_domain(live, |n| dom.get(&n).cloned().unwrap_or_default());
        e.groups += 1;
        e.degraded += usize::from(lost > 0);
        if lost + worst > layout.parity as usize {
            e.domain_exposed += 1;
            if domains.len() < layout.domains_for_domain_loss() {
                too_wide.insert(format!("{layout} needs {}", layout.domains_for_domain_loss()));
            }
        }
    };
    let stripes = meta.all_stripes().await?;
    let seglogs = meta.seglogs().await?;
    // Each file's own layout, looked up once per file.
    let mut layouts: HashMap<u64, Layout> = HashMap::new();
    for ino in stripes.iter().map(|(i, _, _)| *i).chain(seglogs.iter().map(|(i, _)| *i)) {
        if !layouts.contains_key(&ino) {
            let l = meta.inode(ino).await.ok().and_then(|i| i.layout).unwrap_or(cfg.layout);
            layouts.insert(ino, l);
        }
    }
    for (ino, _, l) in &stripes {
        add(layouts[ino], &l.nodes, &mut e);
    }
    for (ino, seg) in &seglogs {
        for (_, nodes) in &seg.epochs {
            if nodes.is_empty() {
                continue; // released to a tier: no shards on nodes
            }
            add(layouts[ino], nodes, &mut e);
            e.epochs += 1;
        }
    }
    e.stripes = stripes.len();
    e.too_few_domains = !too_wide.is_empty();
    e.too_wide = too_wide.into_iter().collect();
    Ok(e)
}
