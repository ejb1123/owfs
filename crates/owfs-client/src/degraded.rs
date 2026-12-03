//! Degraded range reads (docs/design-wide-stripes.md §7).
//!
//! Reed-Solomon works byte position by byte position: byte `j` of every
//! parity shard depends only on byte `j` of the data shards. So when one
//! data shard of a stripe is unreadable, the blocks a small read needs from
//! it can be rebuilt from *the same blocks* of any `k` other shards, without
//! reading or decoding whole chunks. For a 16+2 stripe with 64 KiB chunks a
//! degraded 4 KiB read then moves 16 × 4 KiB instead of 16 × 64 KiB.

use crate::Client;
use futures::stream::{FuturesUnordered, StreamExt};
use owfs_core::layout::StripeLayout;
use owfs_core::{ChunkId, StripeId};
use owfs_meta::fs::{StripeLoc, NO_NODE};
use owfs_wire::RANGE_BLOCK;

impl Client {
    /// Blocks `[first, first + count)` of data shard `index` of stripe
    /// version `loc`, rebuilt from the same blocks of `k` other shards (each
    /// verified against its stored CRCs). For when that shard's node is
    /// down or its read failed. None if fewer than `k` others answer.
    pub async fn read_range_degraded(&self, sid: StripeId, loc: &StripeLoc, index: usize, first: u32, count: u32) -> Option<Vec<u8>> {
        let (k, width) = (self.layout.data_shards(), self.layout.width());
        if loc.nodes.len() != width || index >= k || count == 0 {
            return None;
        }
        let rows = count as usize * RANGE_BLOCK;
        if (first as usize + count as usize) * RANGE_BLOCK > self.layout.chunk_size() {
            return None;
        }
        // Ask every other shard; the first k to answer decide (tail latency
        // is the k-th fastest node's).
        let mut gets: FuturesUnordered<_> = (0..width)
            .filter(|&i| i != index && loc.nodes[i] != NO_NODE)
            .map(|i| async move {
                let c = ChunkId { stripe: sid, version: loc.version, index: i as u8 };
                (i, self.get_shard_range(loc.nodes[i], &c, first, count).await)
            })
            .collect();
        let mut shards: Vec<Option<Vec<u8>>> = vec![None; width];
        let mut got = 0;
        while let Some((i, d)) = gets.next().await {
            if let Some(d) = d.filter(|d| d.len() == rows) {
                shards[i] = Some(d.into_vec());
                got += 1;
                if got == k {
                    break;
                }
            }
        }
        drop(gets);
        if got < k {
            return None;
        }
        // The rows form a k+m "stripe" of their own, `rows` bytes per shard.
        let rows_layout = StripeLayout::new(k as u8, (width - k) as u8, rows).ok()?;
        let mut data = owfs_ec::decode_stripe(&rows_layout, shards, (index + 1) * rows).ok()?;
        Some(data.split_off(index * rows))
    }
}
