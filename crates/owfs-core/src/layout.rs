//! Stripe layout: how many data + parity shards each stripe has.

use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum LayoutError {
    #[error("data shards must be in 1..=16, got {0}")]
    DataShards(u8),
    #[error("parity shards must be in 1..=4, got {0}")]
    ParityShards(u8),
    #[error("chunk size must be a non-zero multiple of 4096, got {0}")]
    ChunkSize(usize),
}

/// An N+P stripe layout: 1..=16 data and 1..=4 parity shards. WEKA's range
/// is 3+2 .. 16+4; smaller layouts (1+1 mirroring, 2+2) exist for clusters of
/// two servers, where no server may hold more than `parity` shards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StripeLayout {
    data: u8,
    parity: u8,
    chunk_size: usize,
}

impl StripeLayout {
    pub fn new(data: u8, parity: u8, chunk_size: usize) -> Result<Self, LayoutError> {
        if !(1..=16).contains(&data) {
            return Err(LayoutError::DataShards(data));
        }
        if !(1..=4).contains(&parity) {
            return Err(LayoutError::ParityShards(parity));
        }
        if chunk_size == 0 || !chunk_size.is_multiple_of(4096) {
            return Err(LayoutError::ChunkSize(chunk_size));
        }
        Ok(Self { data, parity, chunk_size })
    }

    pub fn data_shards(&self) -> usize {
        self.data as usize
    }
    pub fn parity_shards(&self) -> usize {
        self.parity as usize
    }
    /// Total shards per stripe (= number of distinct nodes a stripe needs).
    pub fn width(&self) -> usize {
        self.data_shards() + self.parity_shards()
    }
    pub fn chunk_size(&self) -> usize {
        self.chunk_size
    }
    /// User bytes held by one full stripe.
    pub fn stripe_bytes(&self) -> usize {
        self.chunk_size * self.data_shards()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_ranges() {
        assert!(StripeLayout::new(4, 2, 4096).is_ok());
        // Small clusters: 1+1 (mirroring) and 2+2 are allowed.
        assert!(StripeLayout::new(1, 1, 4096).is_ok() && StripeLayout::new(2, 2, 4096).is_ok());
        assert_eq!(StripeLayout::new(0, 2, 4096), Err(LayoutError::DataShards(0)));
        assert_eq!(StripeLayout::new(17, 2, 4096), Err(LayoutError::DataShards(17)));
        assert_eq!(StripeLayout::new(4, 0, 4096), Err(LayoutError::ParityShards(0)));
        assert_eq!(StripeLayout::new(4, 5, 4096), Err(LayoutError::ParityShards(5)));
        assert_eq!(StripeLayout::new(4, 2, 1000), Err(LayoutError::ChunkSize(1000)));
    }
}
