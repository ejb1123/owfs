//! Per-file erasure-coding layouts (docs/design-wide-stripes.md).
//!
//! Every file is encoded with the layout in its inode (`Inode.layout`), which
//! may differ from the cluster default (16+2 next to 4+2). A [`Client`] holds
//! one layout; [`Client::with_layout`] makes a clone with another that
//! shares the node table and connection pools, so a per-file client costs
//! one small allocation. Code that opens a file uses [`Client::for_inode`];
//! code that walks many files (repair, rebalance, health) keeps a
//! [`FileClients`].

use crate::meta::MetaClient;
use crate::{Client, ClientError, WriteQuorum};
use owfs_core::layout::StripeLayout;
use owfs_meta::fs::{Inode, Layout};
use std::collections::HashMap;

/// The client-side form of a metadata layout, or why this build can't use it.
pub fn stripe_layout(l: &Layout) -> Result<StripeLayout, ClientError> {
    StripeLayout::new(l.data, l.parity, l.chunk_size as usize)
        .map_err(|e| ClientError::Meta(format!("layout {l} (chunk {} bytes) is not supported by this client: {e}", l.chunk_size)))
}

/// The metadata form of a client layout.
pub fn meta_layout(l: &StripeLayout) -> Layout {
    Layout { data: l.data_shards() as u8, parity: l.parity_shards() as u8, chunk_size: l.chunk_size() as u32 }
}

impl Client {
    /// This client with another layout. Node table, connection pools and
    /// counters are shared. A relaxed write quorum `DataPlus(k)` is capped
    /// at the new layout's parity.
    pub fn with_layout(&self, layout: StripeLayout) -> Client {
        let quorum = match self.quorum {
            WriteQuorum::DataPlus(k) => WriteQuorum::DataPlus(k.min(layout.parity_shards() as u8)),
            q => q,
        };
        Client { layout, quorum, ..self.clone() }
    }

    /// The client for one file: its own layout if it has one (every file
    /// does; directories don't), else this client's.
    pub fn for_inode(&self, inode: &Inode) -> Result<Client, ClientError> {
        match &inode.layout {
            Some(l) => self.for_layout(l),
            None => Ok(self.clone()),
        }
    }

    /// This client with metadata layout `l` (itself if it already has it).
    pub fn for_layout(&self, l: &Layout) -> Result<Client, ClientError> {
        if meta_layout(&self.layout) == *l {
            return Ok(self.clone());
        }
        Ok(self.with_layout(stripe_layout(l)?))
    }
}

/// Per-file clients for code that walks many files: inode -> layout, looked
/// up once per inode, and one client per distinct layout.
pub struct FileClients {
    base: Client,
    layouts: HashMap<u64, Layout>,
    clients: HashMap<Layout, Client>,
}

impl FileClients {
    pub fn new(base: Client) -> Self {
        Self { base, layouts: HashMap::new(), clients: HashMap::new() }
    }

    /// The client for inode `ino`. For a stripe shared by clones use the
    /// *referencing* file's inode (the owner may have been deleted; clones
    /// have their origin's layout).
    pub async fn get(&mut self, meta: &MetaClient, ino: u64) -> Result<Client, ClientError> {
        let l = match self.layouts.get(&ino) {
            Some(l) => *l,
            None => {
                let i = meta.inode(ino).await?;
                let l = i.layout.unwrap_or_else(|| meta_layout(self.base.layout()));
                self.layouts.insert(ino, l);
                l
            }
        };
        self.for_layout(&l)
    }

    /// The client for layout `l`.
    pub fn for_layout(&mut self, l: &Layout) -> Result<Client, ClientError> {
        if let Some(c) = self.clients.get(l) {
            return Ok(c.clone());
        }
        let c = self.base.for_layout(l)?;
        self.clients.insert(*l, c.clone());
        Ok(c)
    }

    /// The client for a stripe owned by inode `owner` whose placement has
    /// `width` shards (manager walks: `all_stripes` names the owner). An
    /// owner deleted while linked clones still share its stripes has no
    /// inode left; then the one layout seen so far (or the default) with
    /// that width is used, and an ambiguous width is an error: never guess.
    pub async fn for_stripe(&mut self, meta: &MetaClient, owner: u64, width: usize) -> Result<Client, ClientError> {
        match self.get(meta, owner).await {
            Ok(c) if c.layout().width() == width => Ok(c),
            Ok(c) => Err(ClientError::Meta(format!(
                "inode {owner}: placement has {width} shards but its layout is {}",
                meta_layout(c.layout())
            ))),
            Err(ClientError::Fs(owfs_meta::fs::FsError::NotFound)) => {
                let base = meta_layout(self.base.layout());
                let mut seen: Vec<Layout> = self.layouts.values().copied().chain(std::iter::once(base)).filter(|l| l.width() == width).collect();
                seen.sort_by_key(|l| (l.data, l.parity, l.chunk_size));
                seen.dedup();
                match seen.as_slice() {
                    [l] => {
                        let l = *l;
                        self.for_layout(&l)
                    }
                    _ => Err(ClientError::Meta(format!(
                        "inode {owner} is gone and {} known layouts have width {width}: skipping its stripes",
                        seen.len()
                    ))),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// The layout of `ino`, if it has been looked up.
    pub fn layout_of(&self, ino: u64) -> Option<Layout> {
        self.layouts.get(&ino).copied()
    }

    /// Forget cached layouts (inode numbers may be reused after a delete,
    /// so long-lived walkers clear this every pass).
    pub fn clear(&mut self) {
        self.layouts.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Node;
    use owfs_core::NodeId;

    #[test]
    fn per_layout_clients_share_nodes() {
        let base = Client::new(vec![Node { id: NodeId(1), url: "http://a:1".into() }], StripeLayout::new(4, 2, 65536).unwrap())
            .unwrap()
            .with_quorum(WriteQuorum::DataPlus(2))
            .unwrap();
        let wide = base.for_layout(&Layout { data: 16, parity: 2, chunk_size: 16384 }).unwrap();
        assert_eq!((wide.layout().data_shards(), wide.layout().parity_shards(), wide.layout().chunk_size()), (16, 2, 16384));
        assert_eq!(wide.quorum, WriteQuorum::DataPlus(2));
        // Shared node table: an update through one is seen by the other.
        base.update_nodes(&[owfs_meta::fs::NodeInfo { id: 7, url: "http://b:2".into(), state: owfs_meta::fs::NodeState::Up, draining: false, domain: String::new(), drive: None, eject: None, hold: false }]);
        assert!(wide.nodes.read().unwrap().urls.contains_key(&7));
        // Same layout: same client config; unsupported layout: an error.
        assert_eq!(*base.for_layout(&meta_layout(base.layout())).unwrap().layout(), *base.layout());
        assert!(base.for_layout(&Layout { data: 20, parity: 2, chunk_size: 4096 }).is_err());
        let narrow = Client::new(vec![], StripeLayout::new(4, 4, 4096).unwrap()).unwrap().with_quorum(WriteQuorum::DataPlus(4)).unwrap();
        assert_eq!(narrow.with_layout(StripeLayout::new(3, 2, 4096).unwrap()).quorum, WriteQuorum::DataPlus(2));
    }
}
