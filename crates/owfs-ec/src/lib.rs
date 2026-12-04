//! Reed-Solomon erasure coding for one stripe.
//!
//! `encode_stripe` splits up to `layout.stripe_bytes()` of user data into
//! `data` shards (zero-padded) and computes `parity` shards. `decode_stripe`
//! rebuilds the original bytes from any `data` surviving shards.

use owfs_core::layout::StripeLayout;
use reed_solomon_erasure::galois_8::ReedSolomon;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum EcError {
    #[error("input of {got} bytes exceeds stripe capacity of {cap}")]
    TooLarge { got: usize, cap: usize },
    #[error("expected {expected} shard slots, got {got}")]
    WrongShardCount { expected: usize, got: usize },
    #[error("reed-solomon: {0:?}")]
    Rs(reed_solomon_erasure::Error),
    #[error("shard transform: {0}")]
    Transform(String),
}

impl From<reed_solomon_erasure::Error> for EcError {
    fn from(e: reed_solomon_erasure::Error) -> Self {
        EcError::Rs(e)
    }
}

/// The codec for a k+m layout. Building one inverts matrices, so each
/// thread keeps the ones it has used.
fn codec(layout: &StripeLayout) -> Result<std::rc::Rc<ReedSolomon>, EcError> {
    codec_km(layout.data_shards(), layout.parity_shards())
}

/// Per-thread codecs by (data, parity) shard counts.
type CodecCache = std::cell::RefCell<Vec<((usize, usize), std::rc::Rc<ReedSolomon>)>>;

fn codec_km(k: usize, m: usize) -> Result<std::rc::Rc<ReedSolomon>, EcError> {
    thread_local! {
        static CODECS: CodecCache = const { std::cell::RefCell::new(Vec::new()) };
    }
    if let Some(c) = CODECS.with(|c| c.borrow().iter().find(|(km, _)| *km == (k, m)).map(|(_, r)| r.clone())) {
        return Ok(c);
    }
    let r = std::rc::Rc::new(ReedSolomon::new(k, m)?);
    CODECS.with(|c| c.borrow_mut().push(((k, m), r.clone())));
    Ok(r)
}

/// Compute the `m` parity shards of `shards` (`k` data shards then `m`
/// parity shards, all the same length) in place. For callers that lay out
/// the data shards themselves (no copy through `encode_stripe`).
pub fn encode_parity(k: usize, m: usize, shards: &mut [Vec<u8>]) -> Result<(), EcError> {
    if shards.len() != k + m {
        return Err(EcError::WrongShardCount { expected: k + m, got: shards.len() });
    }
    codec_km(k, m)?.encode(shards)?;
    Ok(())
}

/// Encode `data` into `layout.width()` shards, each `layout.chunk_size()` long.
pub fn encode_stripe(layout: &StripeLayout, data: &[u8]) -> Result<Vec<Vec<u8>>, EcError> {
    encode_stripe_with(layout, data, |_, _| Ok::<(), std::convert::Infallible>(()))
}

/// `encode_stripe`, transforming each data shard in place after it is
/// filled and before parity is computed (encryption at rest: parity then
/// covers ciphertext, and no extra pass over the data is needed).
/// `transform(i, shard)` gets data shard `i` (a whole `chunk_size`, zero
/// padded); an error aborts the encode.
pub fn encode_stripe_with<E>(
    layout: &StripeLayout,
    data: &[u8],
    mut transform: impl FnMut(usize, &mut [u8]) -> Result<(), E>,
) -> Result<Vec<Vec<u8>>, EcError>
where
    E: std::fmt::Display,
{
    let cap = layout.stripe_bytes();
    if data.len() > cap {
        return Err(EcError::TooLarge { got: data.len(), cap });
    }
    let cs = layout.chunk_size();
    let mut shards: Vec<Vec<u8>> = (0..layout.width())
        .map(|i| {
            if i >= layout.data_shards() {
                return vec![0u8; cs]; // parity, filled by the codec
            }
            // Copy, then zero only the padding: zero-filling the whole shard
            // first would be a second pass over every byte written.
            let start = (i * cs).min(data.len());
            let end = ((i + 1) * cs).min(data.len());
            let mut s = Vec::with_capacity(cs);
            s.extend_from_slice(&data[start..end]);
            s.resize(cs, 0);
            s
        })
        .collect();
    for (i, s) in shards.iter_mut().take(layout.data_shards()).enumerate() {
        transform(i, s).map_err(|e| EcError::Transform(e.to_string()))?;
    }
    codec(layout)?.encode(&mut shards)?;
    Ok(shards)
}

/// Rebuild the original `len` bytes. `None` marks a lost shard; at most
/// `layout.parity_shards()` may be missing.
pub fn decode_stripe(
    layout: &StripeLayout,
    mut shards: Vec<Option<Vec<u8>>>,
    len: usize,
) -> Result<Vec<u8>, EcError> {
    if shards.len() != layout.width() {
        return Err(EcError::WrongShardCount { expected: layout.width(), got: shards.len() });
    }
    codec(layout)?.reconstruct_data(&mut shards)?;
    let mut out = Vec::with_capacity(layout.stripe_bytes());
    for s in shards.into_iter().take(layout.data_shards()) {
        out.extend_from_slice(&s.expect("data shard reconstructed"));
    }
    out.truncate(len);
    Ok(out)
}

/// Rebuild *every* shard (data and parity) from any `data` survivors. Used by
/// repair to regenerate lost shards for new nodes.
pub fn reconstruct_all(layout: &StripeLayout, mut shards: Vec<Option<Vec<u8>>>) -> Result<Vec<Vec<u8>>, EcError> {
    if shards.len() != layout.width() {
        return Err(EcError::WrongShardCount { expected: layout.width(), got: shards.len() });
    }
    codec(layout)?.reconstruct(&mut shards)?;
    Ok(shards.into_iter().map(|s| s.expect("reconstructed")).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i * 31 % 251) as u8).collect()
    }

    #[test]
    fn roundtrip_no_loss() {
        let l = StripeLayout::new(4, 2, 4096).unwrap();
        let data = sample(10_000);
        let shards = encode_stripe(&l, &data).unwrap();
        let back = decode_stripe(&l, shards.into_iter().map(Some).collect(), data.len()).unwrap();
        assert_eq!(back, data);
    }

    #[test]
    fn data_shards_are_the_data_zero_padded() {
        let l = StripeLayout::new(4, 2, 4096).unwrap();
        let data = sample(10_000); // shards 0-1 full, 2 partial, 3 empty
        let shards = encode_stripe(&l, &data).unwrap();
        let mut padded = data.clone();
        padded.resize(4 * 4096, 0);
        for (i, s) in shards.iter().take(4).enumerate() {
            assert_eq!(s.len(), 4096);
            assert_eq!(&s[..], &padded[i * 4096..(i + 1) * 4096], "data shard {i}");
        }
        assert!(shards.iter().all(|s| s.len() == 4096));
    }

    #[test]
    fn survives_losing_parity_count_shards() {
        let l = StripeLayout::new(6, 3, 4096).unwrap();
        let data = sample(l.stripe_bytes());
        let shards = encode_stripe(&l, &data).unwrap();
        let mut opt: Vec<_> = shards.into_iter().map(Some).collect();
        opt[0] = None; // lose a data shard
        opt[4] = None; // another data shard
        opt[7] = None; // and a parity shard
        assert_eq!(decode_stripe(&l, opt, data.len()).unwrap(), data);
    }

    #[test]
    fn reconstruct_all_regenerates_parity_too() {
        let l = StripeLayout::new(4, 2, 4096).unwrap();
        let full = encode_stripe(&l, &sample(9000)).unwrap();
        let mut opt: Vec<_> = full.iter().cloned().map(Some).collect();
        opt[1] = None;
        opt[5] = None; // a parity shard
        assert_eq!(reconstruct_all(&l, opt).unwrap(), full);
    }

    #[test]
    fn fails_beyond_parity() {
        let l = StripeLayout::new(4, 2, 4096).unwrap();
        let shards = encode_stripe(&l, &sample(100)).unwrap();
        let mut opt: Vec<_> = shards.into_iter().map(Some).collect();
        opt[0] = None;
        opt[1] = None;
        opt[2] = None;
        assert!(decode_stripe(&l, opt, 100).is_err());
    }
}

#[cfg(test)]
mod bench {
    use super::*;

    fn mibs(bytes: usize, secs: f64) -> f64 {
        bytes as f64 / secs / (1 << 20) as f64
    }

    /// Encode, degraded-decode and rebuild throughput per core for narrow
    /// and wide layouts. Ignored by default:
    /// `cargo test --release -p owfs-ec ec_throughput -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn ec_throughput() {
        for (k, m) in [(3u8, 2u8), (4, 2), (8, 2), (16, 2), (16, 3), (16, 4)] {
            for cs in [4096usize, 64 * 1024] {
                let l = StripeLayout::new(k, m, cs).unwrap();
                let data: Vec<u8> = (0..l.stripe_bytes()).map(|i| (i * 131 % 251) as u8).collect();
                let n = (256 << 20) / l.stripe_bytes(); // ~256 MiB of user data per case
                let t = std::time::Instant::now();
                let mut shards = Vec::new();
                for _ in 0..n {
                    shards = std::hint::black_box(encode_stripe(&l, &data).unwrap());
                }
                let enc = mibs(n * l.stripe_bytes(), t.elapsed().as_secs_f64());
                // Degraded read: lose m data shards, decode the stripe.
                let lost = |sh: &Vec<Vec<u8>>| {
                    let mut o: Vec<Option<Vec<u8>>> = sh.iter().cloned().map(Some).collect();
                    for i in 0..l.parity_shards() {
                        o[i * 2 % l.data_shards()] = None;
                    }
                    o
                };
                let mut dec_t = 0.0;
                for _ in 0..n {
                    let o = lost(&shards);
                    let t = std::time::Instant::now();
                    std::hint::black_box(decode_stripe(&l, o, data.len()).unwrap());
                    dec_t += t.elapsed().as_secs_f64();
                }
                let dec = mibs(n * l.stripe_bytes(), dec_t);
                // Rebuild: one lost shard, regenerate it (repair).
                let mut reb_t = 0.0;
                for _ in 0..n {
                    let mut o: Vec<Option<Vec<u8>>> = shards.iter().cloned().map(Some).collect();
                    o[1] = None;
                    let t = std::time::Instant::now();
                    std::hint::black_box(reconstruct_all(&l, o).unwrap());
                    reb_t += t.elapsed().as_secs_f64();
                }
                // Rebuild rate in rebuilt-shard bytes: what a repair writes.
                let reb = mibs(n * cs, reb_t);
                eprintln!(
                    "{k:>2}+{m} chunk {:>3} KiB: encode {enc:>7.0} MiB/s data | decode (m data lost) {dec:>7.0} MiB/s data | rebuild 1 shard {reb:>6.0} MiB/s rebuilt",
                    cs / 1024
                );
            }
        }
    }
}
