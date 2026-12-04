//! CSI names to owfs names, sizes, and small shared helpers.

use sha2::{Digest, Sha256};

pub const DRIVER_NAME: &str = "csi.owfs.io";
pub const TOPOLOGY_CLUSTER: &str = "topology.csi.owfs.io/cluster";
pub const TOPOLOGY_ZONE: &str = "topology.csi.owfs.io/zone";

/// Volume size when the request gives none.
pub const DEFAULT_SIZE: u64 = 1 << 30;
/// Volumes are whole 4 KiB blocks.
pub const BLOCK: u64 = 4096;

/// Prefix of the internal snapshot a clone-from-volume is made from.
pub const CLONE_SNAP_PREFIX: &str = "csi-clone-";

/// Is `s` usable as an owfs volume or snapshot name as-is?
pub fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 200
        && !s.starts_with('.')
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// The owfs name for a CSI-supplied name: itself when valid (Kubernetes'
/// `pvc-<uuid>` / `snapshot-<uuid>` are), otherwise a stable hash form.
pub fn owfs_name(csi_name: &str) -> String {
    if valid_name(csi_name) && !csi_name.starts_with(CLONE_SNAP_PREFIX) {
        return csi_name.to_string();
    }
    hashed("csi-", csi_name)
}

/// owfs snapshot names are at most 64 bytes (owfs-meta `check_snap_name`).
pub const MAX_SNAP_NAME: usize = 64;

fn hashed(prefix: &str, s: &str) -> String {
    let h = Sha256::digest(s.as_bytes());
    let hex: String = h.iter().take(16).map(|b| format!("{b:02x}")).collect();
    format!("{prefix}{hex}")
}

/// The owfs snapshot name for a CSI snapshot name (`snapshot-<uuid>` stays).
pub fn owfs_snap_name(csi_name: &str) -> String {
    let n = owfs_name(csi_name);
    if n.len() <= MAX_SNAP_NAME {
        n
    } else {
        hashed("csi-", csi_name)
    }
}

/// The internal snapshot a clone of a volume is made from.
pub fn clone_snap_name(new_volume: &str) -> String {
    let n = format!("{CLONE_SNAP_PREFIX}{new_volume}");
    if n.len() <= MAX_SNAP_NAME {
        n
    } else {
        hashed(CLONE_SNAP_PREFIX, new_volume)
    }
}

/// Size for a capacity range: at least `required` (or the default when
/// neither bound is set), rounded up to whole blocks, at most `limit`.
/// `floor` is a minimum from the content source (a clone can't be smaller).
pub fn pick_size(required: i64, limit: i64, floor: u64) -> Result<u64, String> {
    if required < 0 || limit < 0 {
        return Err("capacity range bounds must not be negative".into());
    }
    let (required, limit) = (required as u64, limit as u64);
    if limit != 0 && required > limit {
        return Err(format!("required_bytes {required} exceeds limit_bytes {limit}"));
    }
    let want = if required == 0 && limit == 0 {
        DEFAULT_SIZE.max(floor)
    } else if required == 0 {
        // Only a limit: as large as the source, or the default, within it.
        DEFAULT_SIZE.max(floor).min(limit)
    } else {
        required.max(floor)
    };
    let size = want.div_ceil(BLOCK) * BLOCK;
    if limit != 0 && size > limit {
        // Rounding pushed it over: fine only if the limit itself is usable.
        let down = limit / BLOCK * BLOCK;
        if down >= required.max(floor) && down > 0 {
            return Ok(down);
        }
        return Err(format!("no whole-block size between {} and {limit}", required.max(floor)));
    }
    Ok(size)
}

/// Does an existing volume of `size` bytes satisfy the range?
pub fn size_fits(size: u64, required: i64, limit: i64) -> bool {
    size >= required.max(0) as u64 && (limit <= 0 || size <= limit as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert_eq!(owfs_name("pvc-0a1b"), "pvc-0a1b");
        let h = owfs_name("weird name/with slash");
        assert!(h.starts_with("csi-") && valid_name(&h));
        assert_eq!(h, owfs_name("weird name/with slash"), "stable");
        assert_ne!(owfs_name(".hidden"), ".hidden");
        assert_ne!(owfs_name("csi-clone-x"), "csi-clone-x", "internal prefix is reserved");
        assert!(valid_name(&owfs_name(&"x".repeat(300))));
        assert_eq!(owfs_snap_name("snapshot-0b1c2d3e-aaaa-bbbb-cccc-0123456789ab"), "snapshot-0b1c2d3e-aaaa-bbbb-cccc-0123456789ab");
        let long = owfs_snap_name(&"a".repeat(128));
        assert!(long.len() <= MAX_SNAP_NAME && long.starts_with("csi-"));
        assert_eq!(clone_snap_name("pvc-1"), "csi-clone-pvc-1");
        assert!(clone_snap_name(&"v".repeat(200)).len() <= MAX_SNAP_NAME);
    }

    #[test]
    fn sizes() {
        assert_eq!(pick_size(0, 0, 0), Ok(DEFAULT_SIZE));
        assert_eq!(pick_size(1, 0, 0), Ok(4096));
        assert_eq!(pick_size(4097, 0, 0), Ok(8192));
        assert_eq!(pick_size(0, 4 << 20, 0), Ok(4 << 20));
        assert_eq!(pick_size(1 << 20, 0, 2 << 20), Ok(2 << 20), "clone floor");
        assert!(pick_size(10, 5, 0).is_err());
        assert!(pick_size(0, 100, 0).is_err(), "no whole block fits");
        assert_eq!(pick_size(5000, 9000, 0), Ok(8192));
        assert!(pick_size(1, 4096, 8192).is_err(), "source bigger than limit");
        assert!(size_fits(8192, 5000, 0) && !size_fits(8192, 9000, 0) && !size_fits(8192, 0, 4096));
    }
}
