//! Plain data about a physical drive, shared by the chunk server (which
//! reads it from the hardware) and the manager (which judges it). See
//! docs/design-drive-health.md.

use serde::{Deserialize, Serialize};

/// Who and where a drive is.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriveInfo {
    /// "nvme", "block" (another block device) or "file" (an image).
    pub kind: String,
    /// The device as opened, e.g. /dev/nvme0n1.
    pub dev: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serial: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub firmware: Option<String>,
    /// World-wide id as the kernel reports it (`eui.…`, `nvme.…`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wwid: Option<String>,
    /// Stable /dev/disk/by-id name (`nvme-<model>_<serial>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by_id: Option<String>,
    /// NVMe controller (`nvme0`), for SMART.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controller: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pci_addr: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub numa_node: Option<i32>,
    /// PCIe slot name (the bay on hot-plug backplanes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
    pub size_bytes: u64,
    /// The bay has a locate LED we can drive.
    #[serde(default)]
    pub locate_led: bool,
}

/// NVMe SMART / health information (log page 0x02), as the drive reports it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Smart {
    /// Bit 0 spare below threshold, 1 temperature, 2 reliability degraded,
    /// 3 read-only, 4 volatile memory backup failed, 5 PMR read-only.
    pub critical_warning: u8,
    pub temperature_k: u16,
    pub available_spare: u8,
    pub spare_threshold: u8,
    pub percentage_used: u8,
    pub data_units_read: u64,
    pub data_units_written: u64,
    pub power_on_hours: u64,
    pub unsafe_shutdowns: u64,
    pub media_errors: u64,
    pub error_log_entries: u64,
    pub warning_temp_minutes: u32,
    pub critical_temp_minutes: u32,
}

/// Critical-warning bits that mean the drive is failing (not temperature).
pub const CRIT_FAILING: u8 = 0b0001_1101;
pub const CRIT_TEMPERATURE: u8 = 0b0000_0010;

/// One health reading of the drive.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DriveHealth {
    /// Unix seconds of this reading.
    pub at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub smart: Option<Smart>,
    /// Why there's no SMART (not NVMe, no permission, …).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub smart_error: Option<String>,
    /// Drive errors (classified, see `ErrorEntry::is_drive_error`) seen in
    /// the error log since this chunk server started.
    pub drive_errors: u64,
    /// Highest error_count seen in the log.
    pub error_log_seen: u64,
    /// I/O counters from the chunk store (errors, checksum mismatches,
    /// latency), when the store provides them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub io: Option<IoStats>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locate: Option<bool>,
}

/// I/O health as the store sees it, over the last window.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct IoStats {
    /// Device I/O errors since start.
    pub io_errors: u64,
    /// Chunks that failed their checksum on read or scrub since start.
    pub checksum_errors: u64,
    /// Last window: seconds, ops, and latency percentiles in microseconds.
    pub window_secs: u32,
    pub read_ops: u64,
    pub read_p50_us: u32,
    pub read_p99_us: u32,
    pub write_ops: u64,
    pub write_p50_us: u32,
    pub write_p99_us: u32,
}

