//! Tiering to object storage and snapshot-to-object backups
//! (docs/design-tiering.md).
//!
//! - [`mover`]: the tier mover (one per cluster, `owfs-tier` daemon or
//!   `owfsctl tier run`): copies cold units to S3, releases SSD copies,
//!   compacts and garbage-collects objects, rehydrates volumes.
//! - [`backup`]: push a snapshot to a bucket (full or incremental), restore
//!   it into a new volume, prune unreferenced chunks.
//!
//! Reading tiered data back is in `owfs_client::tier` (every client does it).

pub mod backup;
pub mod mover;

use owfs_client::ClientError;
use owfs_meta::fs::TierTarget;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TierError {
    #[error(transparent)]
    Client(#[from] ClientError),
    #[error("object store: {0}")]
    S3(#[from] owfs_s3::S3Error),
    #[error("{0}")]
    Other(String),
}

/// An S3 client for a target defined on the command line (DR into a
/// cluster that has no target registered).
pub fn adhoc_target(endpoint: &str, bucket: &str, region: Option<&str>, prefix: Option<&str>) -> TierTarget {
    TierTarget {
        endpoint: endpoint.trim_end_matches('/').to_string(),
        bucket: bucket.to_string(),
        region: region.unwrap_or("").to_string(),
        prefix: prefix.map(|p| if p.is_empty() || p.ends_with('/') { p.to_string() } else { format!("{p}/") }).unwrap_or_default(),
        virtual_host: false,
    }
}

/// Parse durations like `30s`, `15m`, `12h`, `7d`, `2w` (bare = seconds).
pub fn parse_duration(s: &str) -> Result<u64, String> {
    let s = s.trim();
    let (num, mul) = match s.chars().last() {
        Some('s') => (&s[..s.len() - 1], 1),
        Some('m') => (&s[..s.len() - 1], 60),
        Some('h') => (&s[..s.len() - 1], 3600),
        Some('d') => (&s[..s.len() - 1], 86_400),
        Some('w') => (&s[..s.len() - 1], 7 * 86_400),
        _ => (s, 1),
    };
    num.parse::<u64>().map(|n| n * mul).map_err(|_| format!("bad duration {s:?} (e.g. 30s, 15m, 12h, 7d)"))
}

/// `7d`, `12h`, `5m`, `30s`.
pub fn human_duration(secs: u64) -> String {
    match secs {
        0 => "0".into(),
        s if s % 86_400 == 0 => format!("{}d", s / 86_400),
        s if s % 3600 == 0 => format!("{}h", s / 3600),
        s if s % 60 == 0 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("7d"), Ok(7 * 86_400));
        assert_eq!(parse_duration("90"), Ok(90));
        assert_eq!(parse_duration("2w"), Ok(14 * 86_400));
        assert!(parse_duration("x").is_err());
        assert_eq!(human_duration(7 * 86_400), "7d");
        assert_eq!(human_duration(90), "90s");
        assert_eq!(adhoc_target("http://h/", "b", None, Some("p")).prefix, "p/");
    }
}
