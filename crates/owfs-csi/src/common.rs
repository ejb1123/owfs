//! Shared by the controller and node services: error mapping, per-volume
//! operation locks, volume capability checks.

use crate::csi::volume_capability::access_mode::Mode;
use crate::csi::volume_capability::AccessType;
use crate::csi::VolumeCapability;
use owfs_client::ClientError;
use owfs_meta::fs::FsError;
use owfs_volume::volume::VolumeError;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use tonic::Status;

pub fn client_status(e: ClientError) -> Status {
    match e {
        ClientError::Fs(FsError::NotFound) => Status::not_found("not found"),
        ClientError::Fs(FsError::Exists) => Status::already_exists("already exists"),
        ClientError::Fs(FsError::Busy) => Status::failed_precondition("in use (linked clones or a writer)"),
        ClientError::Fs(FsError::NotSupported) => {
            Status::failed_precondition("needs a higher owfs cluster feature level (owfsctl cluster upgrade)")
        }
        ClientError::Fs(FsError::QuotaExceeded) => Status::resource_exhausted("quota exceeded (owfsctl fs usage)"),
        ClientError::Fs(FsError::CrossDevice) => Status::invalid_argument("volumes can't be cloned between filesystems"),
        ClientError::Fs(e @ (FsError::Invalid | FsError::NameTooLong)) => Status::invalid_argument(e.to_string()),
        e @ (ClientError::Http(_) | ClientError::Meta(_)) => Status::unavailable(format!("owfs metadata service: {e}")),
        e => Status::internal(e.to_string()),
    }
}

pub fn volume_status(e: VolumeError) -> Status {
    match e {
        VolumeError::NotFound(m) => Status::not_found(format!("volume {m} not found")),
        VolumeError::Exists(m) => Status::already_exists(format!("volume {m} already exists")),
        VolumeError::BadName(m) => Status::not_found(format!("no volume {m:?} (not a valid owfs name)")),
        VolumeError::Invalid(m) => Status::failed_precondition(m),
        VolumeError::NoFilesystem(f) => Status::failed_precondition(format!("owfs filesystem {f:?} not found")),
        VolumeError::Quota => Status::resource_exhausted("owfs volume quota exceeded (owfsctl fs usage)"),
        VolumeError::Client(e) => client_status(e),
    }
}

/// One operation at a time per volume (or snapshot): a second concurrent
/// call for the same id gets ABORTED and is retried by the sidecar, as the
/// CSI spec recommends.
#[derive(Clone, Default)]
pub struct Locks(Arc<Mutex<HashSet<String>>>);

pub struct Guard {
    locks: Locks,
    key: String,
}

impl Locks {
    pub fn try_lock(&self, key: &str) -> Result<Guard, Status> {
        let mut held = self.0.lock().unwrap();
        if !held.insert(key.to_string()) {
            return Err(Status::aborted(format!("an operation on {key} is already in progress")));
        }
        Ok(Guard { locks: self.clone(), key: key.to_string() })
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.locks.0.lock().unwrap().remove(&self.key);
    }
}

pub const FS_TYPES: [&str; 2] = ["ext4", "xfs"];
pub const DEFAULT_FS: &str = "ext4";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Access {
    Block,
    Mount { fs_type: String, flags: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cap {
    pub access: Access,
    pub mode: Mode,
}

impl Cap {
    /// Only one node may have the volume.
    pub fn single_node(&self) -> bool {
        matches!(
            self.mode,
            Mode::SingleNodeWriter | Mode::SingleNodeReaderOnly | Mode::SingleNodeSingleWriter | Mode::SingleNodeMultiWriter
        )
    }
    pub fn read_only(&self) -> bool {
        matches!(self.mode, Mode::SingleNodeReaderOnly | Mode::MultiNodeReaderOnly)
    }
    pub fn is_block(&self) -> bool {
        self.access == Access::Block
    }
}

/// Check a capability; Err says why it's unsupported.
pub fn parse_cap(c: &VolumeCapability) -> Result<Cap, String> {
    let mode = c.access_mode.as_ref().ok_or("access_mode missing")?.mode;
    let mode = Mode::try_from(mode).map_err(|_| format!("unknown access mode {mode}"))?;
    let access = match c.access_type.as_ref().ok_or("access_type (block or mount) missing")? {
        AccessType::Block(_) => Access::Block,
        AccessType::Mount(m) => {
            let fs_type = if m.fs_type.is_empty() { DEFAULT_FS.to_string() } else { m.fs_type.clone() };
            if !FS_TYPES.contains(&fs_type.as_str()) {
                return Err(format!("filesystem {fs_type:?} not supported (ext4, xfs)"));
            }
            if !m.volume_mount_group.is_empty() {
                return Err("volume_mount_group is not supported".into());
            }
            Access::Mount { fs_type, flags: m.mount_flags.clone() }
        }
    };
    match mode {
        Mode::Unknown => return Err("access mode UNKNOWN".into()),
        // Two nodes writing one volume: only raw block, for applications
        // that coordinate themselves. owfs hands the write lease between
        // writers cooperatively, so it stays consistent, but a filesystem
        // mounted on two nodes would be corrupted.
        Mode::MultiNodeMultiWriter | Mode::MultiNodeSingleWriter if access != Access::Block => {
            return Err(format!("{} needs volumeMode Block (a filesystem can't be mounted on several nodes)", mode.as_str_name()))
        }
        _ => {}
    }
    Ok(Cap { access, mode })
}

pub fn parse_caps(cs: &[VolumeCapability]) -> Result<Vec<Cap>, Status> {
    if cs.is_empty() {
        return Err(Status::invalid_argument("volume_capabilities missing"));
    }
    cs.iter().map(|c| parse_cap(c).map_err(Status::invalid_argument)).collect()
}

pub fn require<'a>(v: &'a str, what: &str) -> Result<&'a str, Status> {
    if v.is_empty() {
        Err(Status::invalid_argument(format!("{what} missing")))
    } else {
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::csi::volume_capability::{AccessMode, BlockVolume, MountVolume};

    fn cap(mode: Mode, block: bool, fs: &str) -> VolumeCapability {
        VolumeCapability {
            access_mode: Some(AccessMode { mode: mode as i32 }),
            access_type: Some(if block {
                AccessType::Block(BlockVolume {})
            } else {
                AccessType::Mount(MountVolume { fs_type: fs.into(), ..Default::default() })
            }),
        }
    }

    #[test]
    fn capabilities() {
        let c = parse_cap(&cap(Mode::SingleNodeWriter, false, "")).unwrap();
        assert_eq!(c.access, Access::Mount { fs_type: "ext4".into(), flags: vec![] });
        assert!(c.single_node() && !c.read_only());
        assert!(parse_cap(&cap(Mode::SingleNodeWriter, false, "btrfs")).is_err());
        assert!(parse_cap(&cap(Mode::MultiNodeMultiWriter, false, "xfs")).is_err());
        assert!(parse_cap(&cap(Mode::MultiNodeMultiWriter, true, "")).is_ok());
        let ro = parse_cap(&cap(Mode::MultiNodeReaderOnly, false, "xfs")).unwrap();
        assert!(ro.read_only() && !ro.single_node());
        assert!(parse_cap(&cap(Mode::Unknown, true, "")).is_err());
        assert!(parse_cap(&VolumeCapability::default()).is_err());
    }

    #[test]
    fn locks() {
        let l = Locks::default();
        let g = l.try_lock("a").unwrap();
        assert_eq!(l.try_lock("a").err().unwrap().code(), tonic::Code::Aborted);
        let _b = l.try_lock("b").unwrap();
        drop(g);
        l.try_lock("a").unwrap();
    }
}
