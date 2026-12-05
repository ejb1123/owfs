//! The physical drive behind a chunk server: identity (sysfs), health (NVMe
//! SMART and error log through the admin passthrough ioctl), and the bay's
//! locate LED (kernel LED class). Design: docs/design-drive-health.md.
//!
//! Everything reads from a `root` ("/" in production, a fake tree in tests)
//! and reports only what the system actually exposes: absent fields stay
//! `None`, nothing is guessed. Image files are `kind: "file"`.

use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub use owfs_core::drive::*;

fn read_trim(p: &Path) -> Option<String> {
    let s = std::fs::read_to_string(p).ok()?;
    let s = s.trim().to_string();
    (!s.is_empty()).then_some(s)
}

/// Where sysfs-like paths are looked up (tests use a fake tree).
#[derive(Debug, Clone)]
pub struct System {
    pub root: PathBuf,
}

impl Default for System {
    fn default() -> Self {
        Self { root: PathBuf::from("/") }
    }
}

impl System {
    fn p(&self, rel: &str) -> PathBuf {
        self.root.join(rel.trim_start_matches('/'))
    }

    /// Identify the drive behind `device` (a /dev node, a by-id link, or
    /// an image file).
    pub fn inventory(&self, device: &Path) -> DriveInfo {
        if let Some(d) = self.spdk_inventory(&device.to_string_lossy()) {
            return d;
        }
        let resolved = self.resolve(device);
        let name = resolved.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_default();
        let mut d = DriveInfo { dev: resolved.display().to_string(), ..Default::default() };
        // A partition (nvme1n1p1) has no /sys/block entry of its own: it
        // sits under its disk (/sys/block/nvme1n1/nvme1n1p1). The drive's
        // identity, controller, bay and LED are the disk's; the size is
        // the partition's.
        let Some((disk, here)) = (!name.is_empty()).then(|| self.disk_of(&name)).flatten() else {
            d.kind = "file".into();
            d.size_bytes = std::fs::metadata(device).map(|m| m.len()).unwrap_or(0);
            return d;
        };
        let block = self.p(&format!("sys/block/{disk}"));
        d.size_bytes = read_trim(&here.join("size")).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0) * 512;
        d.wwid = read_trim(&block.join("wwid")).or_else(|| read_trim(&block.join("device/wwid")));
        d.by_id = self.by_id(&name);
        let ctrl = nvme_controller(&disk).filter(|c| self.p(&format!("sys/class/nvme/{c}")).exists());
        let Some(ctrl) = ctrl else {
            d.kind = "block".into();
            d.model = read_trim(&block.join("device/model"));
            d.serial = read_trim(&block.join("device/serial"));
            return d;
        };
        d.kind = "nvme".into();
        let c = self.p(&format!("sys/class/nvme/{ctrl}"));
        d.model = read_trim(&c.join("model"));
        d.serial = read_trim(&c.join("serial"));
        d.firmware = read_trim(&c.join("firmware_rev"));
        d.pci_addr = read_trim(&c.join("address"));
        d.numa_node = read_trim(&c.join("numa_node")).and_then(|s| s.parse().ok()).filter(|n: &i32| *n >= 0);
        d.controller = Some(ctrl);
        if let Some(addr) = &d.pci_addr {
            d.slot = self.slot_of(addr);
            d.locate_led = self.led(addr).exists();
        }
        d
    }

    /// A drive owned by SPDK (`spdk:trtype=PCIe,traddr=0000:5e:00.0,...`):
    /// bound to vfio-pci, so no /dev/nvme* and no SMART through the kernel,
    /// but its PCI function still names the bay (slot, locate LED, NUMA
    /// node). NVMe-oF specs (`trtype=TCP`/`RDMA`) are remote: kind `spdk`,
    /// nothing local to find. None: not an spdk: spec.
    fn spdk_inventory(&self, spec: &str) -> Option<DriveInfo> {
        let params = spec.strip_prefix("spdk:")?;
        let mut d = DriveInfo { kind: "spdk".into(), dev: spec.to_string(), ..Default::default() };
        let get = |k: &str| params.split(',').find_map(|kv| kv.split_once('=').filter(|(key, _)| key.eq_ignore_ascii_case(k)).map(|(_, v)| v.to_string()));
        if get("trtype").is_some_and(|t| t.eq_ignore_ascii_case("pcie")) {
            if let Some(addr) = get("traddr") {
                let dev = self.p(&format!("sys/bus/pci/devices/{addr}"));
                d.numa_node = read_trim(&dev.join("numa_node")).and_then(|s| s.parse().ok()).filter(|n: &i32| *n >= 0);
                d.slot = self.slot_of(&addr);
                d.locate_led = self.led(&addr).exists();
                d.pci_addr = Some(addr);
            }
        }
        Some(d)
    }

    /// The whole disk block device `name` is, or is a partition of, and
    /// its own sysfs directory (`sys/block/<disk>` or
    /// `sys/block/<disk>/<partition>`). None: not a block device.
    fn disk_of(&self, name: &str) -> Option<(String, PathBuf)> {
        let block = self.p(&format!("sys/block/{name}"));
        if block.exists() {
            return Some((name.to_string(), block));
        }
        let mut disks: Vec<String> =
            std::fs::read_dir(self.p("sys/block")).ok()?.flatten().map(|e| e.file_name().to_string_lossy().to_string()).collect();
        disks.sort();
        disks.into_iter().find_map(|disk| {
            let here = self.p(&format!("sys/block/{disk}/{name}"));
            here.join("partition").exists().then_some((disk, here))
        })
    }

    fn resolve(&self, device: &Path) -> PathBuf {
        // A by-id link (or any symlink) to the real node; in a fake tree
        // links are relative inside it, so canonicalize there.
        match std::fs::canonicalize(device) {
            Ok(p) => match p.strip_prefix(&self.root) {
                Ok(rel) if self.root != Path::new("/") => Path::new("/").join(rel),
                _ => p,
            },
            Err(_) => device.to_path_buf(),
        }
    }

    /// The `nvme-<model>_<serial>` by-id name pointing at block device `name`.
    fn by_id(&self, name: &str) -> Option<String> {
        let dir = self.p("dev/disk/by-id");
        let mut names: Vec<String> = std::fs::read_dir(&dir)
            .ok()?
            .flatten()
            .filter(|e| std::fs::read_link(e.path()).ok().and_then(|t| t.file_name().map(|f| f == name)).unwrap_or(false))
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| !n.starts_with("nvme-eui.") && !n.starts_with("nvme-nvme.") && !n.ends_with("_1"))
            .collect();
        names.sort_by_key(|n| (n.len(), n.clone()));
        names.into_iter().next()
    }

    /// PCIe slot whose address is this function's device (`0000:42:00` for
    /// `0000:42:00.0`).
    fn slot_of(&self, pci_addr: &str) -> Option<String> {
        let dev = pci_addr.rsplit_once('.').map_or(pci_addr, |(d, _)| d);
        let mut slots: Vec<(String, String)> = std::fs::read_dir(self.p("sys/bus/pci/slots"))
            .ok()?
            .flatten()
            .filter_map(|e| Some((e.file_name().to_string_lossy().to_string(), read_trim(&e.path().join("address"))?)))
            .collect();
        slots.sort();
        slots.into_iter().find(|(_, a)| a == dev).map(|(n, _)| n)
    }

    fn led(&self, pci_addr: &str) -> PathBuf {
        self.p(&format!("sys/class/leds/{pci_addr}:enclosure:locate"))
    }

    /// Locate LED state (None: no LED).
    pub fn locate_state(&self, d: &DriveInfo) -> Option<bool> {
        let addr = d.pci_addr.as_ref()?;
        read_trim(&self.led(addr).join("brightness")).map(|b| b != "0")
    }

    /// Turn the bay's locate LED on or off.
    pub fn set_locate(&self, d: &DriveInfo, on: bool) -> Result<(), String> {
        let addr = d.pci_addr.as_ref().filter(|_| d.locate_led).ok_or("locate LED not supported on this drive")?;
        let path = self.led(addr).join("brightness");
        std::fs::write(&path, if on { "1" } else { "0" }).map_err(|e| format!("{}: {e}", path.display()))
    }
}

/// `nvme0n1` → `nvme0` (namespace → controller); `nvme0c1n1` → `nvme0`.
fn nvme_controller(name: &str) -> Option<String> {
    let rest = name.strip_prefix("nvme")?;
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    let after = &rest[digits.len()..];
    (!digits.is_empty() && (after.starts_with('n') || after.starts_with('c'))).then(|| format!("nvme{digits}"))
}

// ------------------------------------------------------------------ SMART

fn le_u64(b: &[u8], o: usize) -> u64 {
    // 128-bit counters: the low 64 bits are plenty.
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

/// Parse a 512-byte SMART/health log page.
pub fn parse_smart(b: &[u8]) -> Option<Smart> {
    if b.len() < 512 {
        return None;
    }
    Some(Smart {
        critical_warning: b[0],
        temperature_k: u16::from_le_bytes([b[1], b[2]]),
        available_spare: b[3],
        spare_threshold: b[4],
        percentage_used: b[5],
        data_units_read: le_u64(b, 32),
        data_units_written: le_u64(b, 48),
        power_on_hours: le_u64(b, 128),
        unsafe_shutdowns: le_u64(b, 144),
        media_errors: le_u64(b, 160),
        error_log_entries: le_u64(b, 176),
        warning_temp_minutes: u32::from_le_bytes(b[192..196].try_into().unwrap()),
        critical_temp_minutes: u32::from_le_bytes(b[196..200].try_into().unwrap()),
    })
}

/// One error-log entry (log page 0x01, 64 bytes each).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorEntry {
    pub error_count: u64,
    pub sqid: u16,
    /// Status code type and status code (status field without the phase bit).
    pub sct: u8,
    pub sc: u8,
}

impl ErrorEntry {
    /// Does this entry say the *drive* misbehaved (media, data integrity,
    /// transfer or internal error), as opposed to a host sending a command
    /// the drive doesn't support (invalid opcode/field: harmless, and what
    /// fills most error logs)?
    pub fn is_drive_error(&self) -> bool {
        match (self.sct, self.sc) {
            (2, _) => true,                  // media and data integrity errors
            (0, 0x04) | (0, 0x06) => true,   // data transfer error, internal error
            (0, 0x01) | (0, 0x02) => false,  // invalid opcode / field
            (0, 0x0b) => false,              // invalid namespace or format
            _ => false,
        }
    }
}

/// Parse error-log entries (empty ones, error_count 0, are skipped).
pub fn parse_error_log(b: &[u8]) -> Vec<ErrorEntry> {
    b.chunks_exact(64)
        .filter_map(|e| {
            let error_count = le_u64(e, 0);
            if error_count == 0 {
                return None;
            }
            let sf = u16::from_le_bytes([e[12], e[13]]) >> 1;
            Some(ErrorEntry { error_count, sqid: u16::from_le_bytes([e[8], e[9]]), sct: ((sf >> 8) & 7) as u8, sc: (sf & 0xff) as u8 })
        })
        .collect()
}

/// Drive errors among entries newer than `seen` (an error_count).
pub fn new_drive_errors(entries: &[ErrorEntry], seen: u64) -> u64 {
    entries.iter().filter(|e| e.error_count > seen && e.is_drive_error()).count() as u64
}

/// Reads log pages from an NVMe controller (`/dev/nvmeX`). A trait so
/// tests feed captured pages.
pub trait LogSource: Send + Sync {
    fn log_page(&self, lid: u8, len: usize) -> Result<Vec<u8>, String>;
}

/// The real thing: `ioctl(NVME_IOCTL_ADMIN_CMD)` Get Log Page.
pub struct NvmeAdmin {
    pub dev: PathBuf,
}

#[cfg(target_os = "linux")]
impl LogSource for NvmeAdmin {
    fn log_page(&self, lid: u8, len: usize) -> Result<Vec<u8>, String> {
        use std::os::fd::AsRawFd;
        #[repr(C)]
        #[derive(Default)]
        struct PassthruCmd {
            opcode: u8,
            flags: u8,
            rsvd1: u16,
            nsid: u32,
            cdw2: u32,
            cdw3: u32,
            metadata: u64,
            addr: u64,
            metadata_len: u32,
            data_len: u32,
            cdw10: u32,
            cdw11: u32,
            cdw12: u32,
            cdw13: u32,
            cdw14: u32,
            cdw15: u32,
            timeout_ms: u32,
            result: u32,
        }
        const _: () = assert!(std::mem::size_of::<PassthruCmd>() == 72);
        // _IOWR('N', 0x41, struct nvme_passthru_cmd)
        const NVME_IOCTL_ADMIN_CMD: u64 = (3 << 30) | (72 << 16) | ((b'N' as u64) << 8) | 0x41;
        let len = len.div_ceil(4) * 4;
        let mut buf = vec![0u8; len];
        let f = std::fs::File::open(&self.dev).map_err(|e| format!("{}: {e}", self.dev.display()))?;
        let numd = (len / 4 - 1) as u32;
        let mut cmd = PassthruCmd {
            opcode: 0x02, // Get Log Page
            nsid: 0xffff_ffff,
            addr: buf.as_mut_ptr() as u64,
            data_len: len as u32,
            cdw10: ((numd & 0xffff) << 16) | lid as u32,
            cdw11: numd >> 16,
            timeout_ms: 5000,
            ..Default::default()
        };
        // SAFETY: valid fd; cmd and buf outlive the call; data_len matches buf.
        let r = unsafe { libc::ioctl(f.as_raw_fd(), NVME_IOCTL_ADMIN_CMD as _, &mut cmd as *mut PassthruCmd) };
        if r < 0 {
            return Err(format!("{}: get log page {lid:#x}: {}", self.dev.display(), std::io::Error::last_os_error()));
        }
        if r > 0 {
            return Err(format!("{}: get log page {lid:#x}: NVMe status {r:#x}", self.dev.display()));
        }
        Ok(buf)
    }
}

#[cfg(not(target_os = "linux"))]
impl LogSource for NvmeAdmin {
    fn log_page(&self, _lid: u8, _len: usize) -> Result<Vec<u8>, String> {
        Err("NVMe admin commands need Linux".into())
    }
}

/// A drive owned by SPDK (K2): the kernel's /dev/nvmeX is gone, so the same
/// log pages come from SPDK's admin queue, on the controller the I/O engine
/// already attached.
pub struct SpdkAdmin(owfs_spdk::Admin);

impl SpdkAdmin {
    /// None for specs this build can't open (no `spdk` feature, bad spec,
    /// controller gone): the poller then reports "not an NVMe drive".
    pub fn open(spec: &str) -> Option<Self> {
        let spec = owfs_spdk::Spec::parse(spec).ok()?;
        match owfs_spdk::Admin::open(&spec) {
            Ok(a) => Some(Self(a)),
            Err(e) => {
                tracing::warn!(%spec, error = %e, "no SMART for this SPDK drive");
                None
            }
        }
    }
}

impl LogSource for SpdkAdmin {
    fn log_page(&self, lid: u8, len: usize) -> Result<Vec<u8>, String> {
        self.0.log_page(lid, len).map_err(|e| format!("spdk: get log page {lid:#x}: {e}"))
    }
}

/// Error-log entries to read each poll (64 bytes each). The log is a ring
/// of `elpe + 1` entries; the newest come first, so a few pages suffice
/// between polls.
pub const ERROR_LOG_ENTRIES: usize = 64;

/// Polls a drive's SMART and error log, keeping the error-log cursor.
pub struct HealthPoller {
    src: Option<Box<dyn LogSource>>,
    seen: Option<u64>,
    drive_errors: u64,
}

impl HealthPoller {
    pub fn new(src: Option<Box<dyn LogSource>>) -> Self {
        Self { src, seen: None, drive_errors: 0 }
    }

    /// The real poller for `info` (None when it isn't an NVMe drive).
    pub fn for_drive(root: &Path, info: &DriveInfo) -> Self {
        if info.kind == "spdk" {
            return Self::new(SpdkAdmin::open(&info.dev).map(|a| Box::new(a) as Box<dyn LogSource>));
        }
        let src = info.controller.as_ref().map(|c| Box::new(NvmeAdmin { dev: root.join("dev").join(c) }) as Box<dyn LogSource>);
        Self::new(src)
    }

    pub fn poll(&mut self, now: u64) -> DriveHealth {
        let mut h = DriveHealth { at: now, ..Default::default() };
        let Some(src) = &self.src else {
            h.smart_error = Some("not an NVMe drive".into());
            return h;
        };
        match src.log_page(0x02, 512).map(|b| parse_smart(&b)) {
            Ok(Some(s)) => h.smart = Some(s),
            Ok(None) => h.smart_error = Some("short SMART log".into()),
            Err(e) => h.smart_error = Some(e),
        }
        if let Ok(b) = src.log_page(0x01, ERROR_LOG_ENTRIES * 64) {
            let entries = parse_error_log(&b);
            let top = entries.iter().map(|e| e.error_count).max().unwrap_or(0);
            // The first poll sets the baseline: errors from before this
            // process started (e.g. old admin-queue noise) don't count.
            if let Some(seen) = self.seen {
                self.drive_errors += new_drive_errors(&entries, seen);
            }
            self.seen = Some(self.seen.unwrap_or(0).max(top));
        }
        h.drive_errors = self.drive_errors;
        h.error_log_seen = self.seen.unwrap_or(0);
        h
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    /// A fake sysfs/dev tree shaped like the R6515's nvme0.
    fn fake_root() -> tempfile::TempDir {
        let t = tempfile::tempdir().unwrap();
        let r = t.path();
        let w = |p: &str, s: &str| {
            let p = r.join(p);
            std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            std::fs::write(p, s).unwrap();
        };
        w("sys/block/nvme0n1/size", "15002931888\n");
        w("sys/block/nvme0n1/wwid", "eui.8ce38ee205503f01\n");
        w("sys/class/nvme/nvme0/model", "KCD61LUL7T68                            \n");
        w("sys/class/nvme/nvme0/serial", "31C0A0FYT7C8        \n");
        w("sys/class/nvme/nvme0/firmware_rev", "8001    \n");
        w("sys/class/nvme/nvme0/address", "0000:42:00.0\n");
        w("sys/class/nvme/nvme0/numa_node", "-1\n");
        w("sys/bus/pci/slots/166/address", "0000:43:00\n");
        w("sys/bus/pci/slots/167/address", "0000:42:00\n");
        w("sys/class/leds/0000:42:00.0:enclosure:locate/brightness", "0\n");
        w("dev/nvme0n1", "");
        std::fs::create_dir_all(r.join("dev/disk/by-id")).unwrap();
        for n in ["nvme-KCD61LUL7T68_31C0A0FYT7C8", "nvme-KCD61LUL7T68_31C0A0FYT7C8_1", "nvme-eui.00000000000000008ce38ee205503f01"] {
            symlink("../../nvme0n1", r.join("dev/disk/by-id").join(n)).unwrap();
        }
        t
    }

    #[test]
    fn inventory_from_sysfs() {
        let t = fake_root();
        let sys = System { root: t.path().to_path_buf() };
        let d = sys.inventory(&t.path().join("dev/disk/by-id/nvme-KCD61LUL7T68_31C0A0FYT7C8"));
        assert_eq!(d.kind, "nvme");
        assert_eq!(d.dev, "/dev/nvme0n1");
        assert_eq!(d.model.as_deref(), Some("KCD61LUL7T68"));
        assert_eq!(d.serial.as_deref(), Some("31C0A0FYT7C8"));
        assert_eq!(d.firmware.as_deref(), Some("8001"));
        assert_eq!(d.wwid.as_deref(), Some("eui.8ce38ee205503f01"));
        assert_eq!(d.by_id.as_deref(), Some("nvme-KCD61LUL7T68_31C0A0FYT7C8"));
        assert_eq!(d.controller.as_deref(), Some("nvme0"));
        assert_eq!((d.pci_addr.as_deref(), d.slot.as_deref(), d.numa_node), (Some("0000:42:00.0"), Some("167"), None));
        assert_eq!(d.size_bytes, 15002931888 * 512);
        assert!(d.locate_led);

        assert_eq!(sys.locate_state(&d), Some(false));
        sys.set_locate(&d, true).unwrap();
        assert_eq!(sys.locate_state(&d), Some(true));
        sys.set_locate(&d, false).unwrap();
        assert_eq!(sys.locate_state(&d), Some(false));
    }

    /// The deployed chunk servers run on a partition of each drive
    /// (`...-part1`): identity, bay and LED are still the drive's.
    #[test]
    fn partitions_are_their_drive() {
        let t = fake_root();
        let r = t.path();
        std::fs::create_dir_all(r.join("sys/block/nvme0n1/nvme0n1p1")).unwrap();
        std::fs::write(r.join("sys/block/nvme0n1/nvme0n1p1/partition"), "1\n").unwrap();
        std::fs::write(r.join("sys/block/nvme0n1/nvme0n1p1/size"), "15002929152\n").unwrap();
        std::fs::write(r.join("dev/nvme0n1p1"), "").unwrap();
        symlink("../../nvme0n1p1", r.join("dev/disk/by-id/nvme-KCD61LUL7T68_31C0A0FYT7C8-part1")).unwrap();
        let sys = System { root: r.to_path_buf() };
        let d = sys.inventory(&r.join("dev/disk/by-id/nvme-KCD61LUL7T68_31C0A0FYT7C8-part1"));
        assert_eq!((d.kind.as_str(), d.dev.as_str()), ("nvme", "/dev/nvme0n1p1"), "{d:?}");
        assert_eq!((d.model.as_deref(), d.serial.as_deref()), (Some("KCD61LUL7T68"), Some("31C0A0FYT7C8")));
        assert_eq!((d.controller.as_deref(), d.slot.as_deref(), d.locate_led), (Some("nvme0"), Some("167"), true));
        assert_eq!(d.size_bytes, 15002929152 * 512, "the partition's size");
        assert_eq!(d.by_id.as_deref(), Some("nvme-KCD61LUL7T68_31C0A0FYT7C8-part1"));
    }

    #[test]
    fn spdk_drives_keep_their_bay() {
        let t = fake_root();
        let sys = System { root: t.path().to_path_buf() };
        // nvme0's PCI function, bound to vfio-pci for SPDK.
        let d = sys.inventory(Path::new("spdk:trtype=PCIe,traddr=0000:42:00.0,ns=1"));
        assert_eq!((d.kind.as_str(), d.pci_addr.as_deref(), d.slot.as_deref(), d.locate_led), ("spdk", Some("0000:42:00.0"), Some("167"), true), "{d:?}");
        assert_eq!(d.serial, None, "no kernel driver: no sysfs identity, none invented");
        // NVMe-oF: remote, nothing local.
        let d = sys.inventory(Path::new("spdk:trtype=TCP,adrfam=IPv4,traddr=10.0.0.5,trsvcid=4420,subnqn=nqn.x"));
        assert_eq!((d.kind.as_str(), d.pci_addr.as_deref(), d.slot.as_deref(), d.locate_led), ("spdk", None, None, false), "{d:?}");
    }

    #[test]
    fn image_files_are_files() {
        let t = tempfile::tempdir().unwrap();
        let img = t.path().join("cs0.img");
        std::fs::write(&img, vec![0u8; 8192]).unwrap();
        let sys = System { root: t.path().to_path_buf() };
        let d = sys.inventory(&img);
        assert_eq!((d.kind.as_str(), d.size_bytes, d.locate_led), ("file", 8192, false));
        assert!(sys.set_locate(&d, true).unwrap_err().contains("not supported"));
        assert_eq!(nvme_controller("nvme12n3").as_deref(), Some("nvme12"));
        assert_eq!(nvme_controller("nvme0c1n1").as_deref(), Some("nvme0"));
        assert_eq!(nvme_controller("sda"), None);
    }

    /// nvme0's real pages (2026-12-03): healthy SMART, 2386 admin-queue
    /// invalid-opcode entries. None of them is a drive error.
    fn nvme0_smart() -> Vec<u8> {
        let mut b = vec![0u8; 512];
        b[1..3].copy_from_slice(&309u16.to_le_bytes());
        b[3] = 100;
        b[4] = 36;
        b[5] = 1;
        b[128..136].copy_from_slice(&15115u64.to_le_bytes());
        b[144..152].copy_from_slice(&88u64.to_le_bytes());
        b[176..184].copy_from_slice(&2386u64.to_le_bytes());
        b
    }

    fn entry(count: u64, sqid: u16, status_field: u16) -> Vec<u8> {
        let mut e = vec![0u8; 64];
        e[0..8].copy_from_slice(&count.to_le_bytes());
        e[8..10].copy_from_slice(&sqid.to_le_bytes());
        e[12..14].copy_from_slice(&status_field.to_le_bytes());
        e
    }

    #[test]
    fn smart_and_error_log_parsing() {
        let s = parse_smart(&nvme0_smart()).unwrap();
        assert_eq!((s.critical_warning, s.temperature_k, s.available_spare, s.spare_threshold), (0, 309, 100, 36));
        assert_eq!((s.power_on_hours, s.unsafe_shutdowns, s.error_log_entries, s.media_errors), (15115, 88, 2386, 0));
        assert!(parse_smart(&[0u8; 100]).is_none());

        // 0x6002: status 0x3001 = generic, invalid opcode (with More set).
        let log: Vec<u8> = [entry(2386, 0, 0x6002), entry(0, 0, 0)].concat();
        let e = parse_error_log(&log);
        assert_eq!(e, vec![ErrorEntry { error_count: 2386, sqid: 0, sct: 0, sc: 1 }]);
        assert!(!e[0].is_drive_error());
        // Unrecovered read error (SCT 2, SC 0x81) on an I/O queue: a drive error.
        let media = parse_error_log(&entry(2387, 3, (0x0281 << 1) | 1));
        assert!(media[0].is_drive_error());
        assert_eq!(new_drive_errors(&media, 2386), 1);
        assert_eq!(new_drive_errors(&media, 2387), 0, "already seen");
    }

    struct Fake(std::sync::Mutex<Vec<Vec<u8>>>, Vec<u8>);
    impl LogSource for Fake {
        fn log_page(&self, lid: u8, _len: usize) -> Result<Vec<u8>, String> {
            Ok(if lid == 0x02 { self.1.clone() } else { self.0.lock().unwrap().remove(0) })
        }
    }

    #[test]
    fn poller_counts_only_new_drive_errors() {
        let pages = vec![
            entry(2386, 0, 0x6002),                                            // baseline: old noise
            [entry(2388, 2, (0x0281 << 1) | 1), entry(2387, 0, 0x6002)].concat(), // 1 media error, 1 noise
            entry(2388, 2, (0x0281 << 1) | 1),                                 // nothing new
        ];
        let mut p = HealthPoller::new(Some(Box::new(Fake(std::sync::Mutex::new(pages), nvme0_smart()))));
        let h = p.poll(1);
        assert_eq!((h.drive_errors, h.error_log_seen, h.smart.as_ref().unwrap().available_spare), (0, 2386, 100));
        assert_eq!(p.poll(2).drive_errors, 1);
        assert_eq!(p.poll(3).drive_errors, 1);
        let mut none = HealthPoller::new(None);
        assert!(none.poll(4).smart_error.is_some());
    }
}

// ------------------------------------------------------------- the server

/// A chunk server's drive: identity, the latest health reading, the LED.
pub struct DriveState {
    pub sys: System,
    pub info: DriveInfo,
    poller: std::sync::Mutex<HealthPoller>,
    health: std::sync::Mutex<DriveHealth>,
    /// Store-side I/O counters, when the store provides them.
    io: std::sync::Mutex<Option<Box<dyn Fn() -> IoStats + Send + Sync>>>,
    /// Test hook: adjust every reading (inject errors, latency…).
    inject: std::sync::Mutex<Option<Box<dyn Fn(&mut DriveHealth) + Send + Sync>>>,
}

fn unix_now() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

impl DriveState {
    /// The drive behind `device`, looked up under `sys`.
    pub fn open(sys: System, device: &Path) -> std::sync::Arc<Self> {
        let info = sys.inventory(device);
        let poller = HealthPoller::for_drive(&sys.root, &info);
        Self::with_poller(sys, info, poller)
    }

    pub fn with_poller(sys: System, info: DriveInfo, poller: HealthPoller) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            sys,
            info,
            poller: std::sync::Mutex::new(poller),
            health: Default::default(),
            io: Default::default(),
            inject: Default::default(),
        })
    }

    /// Where the store's I/O counters come from.
    pub fn set_io_source(&self, f: impl Fn() -> IoStats + Send + Sync + 'static) {
        *self.io.lock().unwrap() = Some(Box::new(f));
    }

    /// Test hook: every reading passes through `f`.
    pub fn inject(&self, f: impl Fn(&mut DriveHealth) + Send + Sync + 'static) {
        *self.inject.lock().unwrap() = Some(Box::new(f));
    }

    /// Take a fresh reading (SMART and error log are blocking ioctls: run
    /// this off the async workers, see `spawn_poller`).
    pub fn poll(&self) -> DriveHealth {
        let mut h = self.poller.lock().unwrap().poll(unix_now());
        self.refresh(&mut h);
        *self.health.lock().unwrap() = h.clone();
        h
    }

    /// The latest reading (polling now if there's none yet). SMART and the
    /// error log come from the last poll (ioctls, every `--drive-poll-secs`);
    /// the store counters, LED state and test hook are cheap and read fresh,
    /// so the manager's shorter pass sees I/O errors as they happen.
    pub fn health(&self) -> DriveHealth {
        let mut h = self.health.lock().unwrap().clone();
        if h.at == 0 {
            return self.poll();
        }
        self.refresh(&mut h);
        h
    }

    fn refresh(&self, h: &mut DriveHealth) {
        h.io = self.io.lock().unwrap().as_ref().map(|f| f());
        h.locate = self.sys.locate_state(&self.info);
        if let Some(f) = self.inject.lock().unwrap().as_ref() {
            f(h);
        }
    }

    /// Metric series for this drive (`owfs_drive_*`, labelled by serial,
    /// model and slot) from the last poll: a scrape never issues an ioctl.
    /// SMART series appear only when SMART was read (no invented zeros).
    pub fn collect(&self, o: &mut owfs_metrics::Out) {
        // SMART as of the last poll (no ioctl at scrape time); store
        // counters and LED read fresh, as `health()` does.
        let mut h = self.health.lock().unwrap().clone();
        if h.at != 0 {
            self.refresh(&mut h);
        }
        let i = &self.info;
        let (serial, model, slot) =
            (i.serial.as_deref().unwrap_or(""), i.model.as_deref().unwrap_or(""), i.slot.as_deref().unwrap_or(""));
        let l: &[(&str, &str)] = &[("serial", serial), ("model", model), ("slot", slot)];
        let fw = i.firmware.as_deref().unwrap_or("");
        o.gauge(
            "owfs_drive_info",
            "The chunk server's drive (always 1)",
            &[("serial", serial), ("model", model), ("slot", slot), ("firmware", fw), ("kind", &i.kind)],
            1.0,
        );
        if i.size_bytes > 0 {
            o.gauge("owfs_drive_size_bytes", "Drive capacity", l, i.size_bytes as f64);
        }
        if h.at == 0 {
            return; // not polled yet
        }
        o.gauge("owfs_drive_smart_ok", "1 if the last SMART read succeeded, 0 if it failed", l, if h.smart.is_some() { 1.0 } else { 0.0 });
        if let Some(sm) = &h.smart {
            o.gauge("owfs_drive_critical_warning", "NVMe critical warning bits (0 = none)", l, sm.critical_warning as f64);
            let failing = sm.critical_warning & owfs_core::drive::CRIT_FAILING != 0;
            o.gauge("owfs_drive_failing", "1 if a critical-warning bit says the drive is failing (spare, reliability, read-only, backup)", l, failing as u8 as f64);
            let hot = sm.critical_warning & owfs_core::drive::CRIT_TEMPERATURE != 0;
            o.gauge("owfs_drive_temperature_warning", "1 if the drive reports a temperature warning", l, hot as u8 as f64);
            o.gauge("owfs_drive_temperature_celsius", "Composite temperature", l, sm.temperature_k as f64 - 273.0);
            o.gauge("owfs_drive_available_spare_ratio", "Available spare capacity (0-1)", l, sm.available_spare as f64 / 100.0);
            o.gauge("owfs_drive_spare_threshold_ratio", "Spare threshold below which the drive reports a failure (0-1)", l, sm.spare_threshold as f64 / 100.0);
            o.gauge("owfs_drive_used_ratio", "Vendor estimate of life used (1 = rated endurance reached)", l, sm.percentage_used as f64 / 100.0);
            o.counter("owfs_drive_media_errors_total", "Unrecovered data integrity errors (SMART)", l, sm.media_errors);
            o.counter("owfs_drive_unsafe_shutdowns_total", "Unsafe shutdowns (SMART)", l, sm.unsafe_shutdowns);
            o.counter("owfs_drive_power_on_hours_total", "Power-on hours (SMART)", l, sm.power_on_hours);
            o.counter("owfs_drive_error_log_entries_total", "Error log entries, any kind (mostly harmless; see owfs_drive_errors_total)", l, sm.error_log_entries);
        }
        o.counter("owfs_drive_errors_total", "Error-log entries classified as drive errors since the chunk server started", l, h.drive_errors);
        if let Some(io) = &h.io {
            o.counter("owfs_drive_io_errors_total", "I/O errors the device returned to the store since start", l, io.io_errors);
            o.counter("owfs_drive_checksum_errors_total", "Chunks that failed their checksum on read or scrub since start", l, io.checksum_errors);
            o.gauge("owfs_drive_window_seconds", "Length of the store's latency window", l, io.window_secs as f64);
            for (op, ops, p50, p99) in [("read", io.read_ops, io.read_p50_us, io.read_p99_us), ("write", io.write_ops, io.write_p50_us, io.write_p99_us)] {
                let lo: &[(&str, &str)] = &[("serial", serial), ("model", model), ("slot", slot), ("op", op)];
                o.gauge("owfs_drive_window_ops", "Device ops in the store's latency window", lo, ops as f64);
                o.gauge("owfs_drive_window_p50_seconds", "Device latency p50 over the window (4 KiB-normalised)", lo, p50 as f64 / 1e6);
                o.gauge("owfs_drive_window_p99_seconds", "Device latency p99 over the window (4 KiB-normalised)", lo, p99 as f64 / 1e6);
            }
        }
        if let Some(on) = h.locate {
            o.gauge("owfs_drive_locate_led", "Bay locate LED on (1) or off (0)", l, if on { 1.0 } else { 0.0 });
        }
        o.gauge("owfs_drive_health_timestamp_seconds", "Unix time of the last drive health poll", l, h.at as f64);
    }

    /// Poll every `every` in the background.
    pub fn spawn_poller(self: &std::sync::Arc<Self>, every: std::time::Duration) -> tokio::task::JoinHandle<()> {
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                let m = me.clone();
                let h = tokio::task::spawn_blocking(move || m.poll()).await;
                if let Ok(h) = h {
                    if let Some(e) = &h.smart_error {
                        tracing::debug!(error = %e, "no SMART");
                    }
                }
                tokio::time::sleep(every).await;
            }
        })
    }
}

#[derive(Deserialize)]
struct LocateReq {
    on: bool,
}

/// `GET /drive`, `GET /drive/health`, `POST /drive/locate {on}`.
pub fn routes(d: std::sync::Arc<DriveState>) -> axum::Router {
    use axum::{http::StatusCode, routing::get, Json};
    axum::Router::new()
        .route(
            "/drive",
            get({
                let d = d.clone();
                move || async move {
                    let mut v = serde_json::to_value(&d.info).unwrap_or_default();
                    v["locate"] = serde_json::json!(d.sys.locate_state(&d.info));
                    Json(v)
                }
            }),
        )
        .route(
            "/drive/health",
            get({
                let d = d.clone();
                move || async move {
                    let d = d.clone();
                    Json(tokio::task::spawn_blocking(move || d.health()).await.unwrap_or_default())
                }
            }),
        )
        .route(
            "/drive/locate",
            axum::routing::post({
                let d = d.clone();
                move |Json(r): Json<LocateReq>| async move {
                    match d.sys.set_locate(&d.info, r.on) {
                        Ok(()) => {
                            tracing::info!(on = r.on, slot = ?d.info.slot, serial = ?d.info.serial, "locate LED");
                            (StatusCode::OK, Json(serde_json::json!({ "locate": r.on })))
                        }
                        Err(e) => (StatusCode::NOT_IMPLEMENTED, Json(serde_json::json!({ "error": e }))),
                    }
                }
            }),
        )
}

#[cfg(test)]
mod metric_tests {
    use super::*;

    #[test]
    fn drive_metrics_come_from_the_last_poll() {
        let info = DriveInfo {
            kind: "nvme".into(),
            model: Some("KCD61LUL7T68".into()),
            serial: Some("31C0A0FYT7C8".into()),
            slot: Some("167".into()),
            size_bytes: 7_681_501_126_656,
            ..Default::default()
        };
        let d = DriveState::with_poller(System::default(), info, HealthPoller::new(None));
        let reg = owfs_metrics::Registry::new();
        let m = d.clone();
        reg.collect(move |o| m.collect(o)).forever();
        let text = owfs_metrics::render(&[&reg]);
        assert!(text.contains(r#"owfs_drive_info{serial="31C0A0FYT7C8",model="KCD61LUL7T68",slot="167""#), "{text}");
        assert!(!text.contains("owfs_drive_smart_ok"), "nothing before the first poll: {text}");

        // A poll with SMART (injected, as from nvme0's real page) and errors.
        d.inject(|h| {
            h.smart = Some(Smart { temperature_k: 308, available_spare: 100, spare_threshold: 36, percentage_used: 1, error_log_entries: 2386, ..Default::default() });
            h.drive_errors = 2;
        });
        d.poll();
        let text = owfs_metrics::render(&[&reg]);
        // Value of one series (the renderer may use exponent notation).
        let value = |name: &str| -> f64 {
            let prefix = format!("{name}{{serial=\"31C0A0FYT7C8\",model=\"KCD61LUL7T68\",slot=\"167\"}} ");
            let line = text.lines().find(|l| l.starts_with(&prefix)).unwrap_or_else(|| panic!("missing {name}: {text}"));
            line[prefix.len()..].parse().unwrap()
        };
        assert_eq!(value("owfs_drive_smart_ok"), 1.0);
        assert_eq!(value("owfs_drive_temperature_celsius"), 35.0);
        assert_eq!(value("owfs_drive_spare_threshold_ratio"), 0.36);
        assert_eq!(value("owfs_drive_error_log_entries_total"), 2386.0);
        assert_eq!(value("owfs_drive_errors_total"), 2.0);
        assert_eq!(value("owfs_drive_failing"), 0.0);
        assert!(!text.contains("owfs_drive_io_errors_total"), "no store counters without a source: {text}");
        // A failing drive, and the store's counters (read fresh at scrape time).
        d.inject(|h| h.smart = Some(Smart { critical_warning: 0b0000_0100, ..Default::default() }));
        d.poll();
        d.set_io_source(|| IoStats { io_errors: 3, checksum_errors: 1, window_secs: 60, read_ops: 10, read_p99_us: 2500, ..Default::default() });
        let text = owfs_metrics::render(&[&reg]);
        let ids = r#"serial="31C0A0FYT7C8",model="KCD61LUL7T68",slot="167""#;
        for want in [
            format!("owfs_drive_failing{{{ids}}} 1\n"),
            format!("owfs_drive_temperature_warning{{{ids}}} 0\n"),
            format!("owfs_drive_io_errors_total{{{ids}}} 3\n"),
            format!("owfs_drive_checksum_errors_total{{{ids}}} 1\n"),
            format!("owfs_drive_window_ops{{{ids},op=\"read\"}} 10\n"),
            format!("owfs_drive_window_p99_seconds{{{ids},op=\"read\"}} 2.5e-3\n"),
        ] {
            assert!(text.contains(&want), "missing {want}{text}");
        }
        // No SMART (image files, no ioctl): the SMART series are absent, not zero.
        d.inject(|h| h.smart = None);
        d.poll();
        let text = owfs_metrics::render(&[&reg]);
        assert!(text.contains("owfs_drive_smart_ok{serial=\"31C0A0FYT7C8\",model=\"KCD61LUL7T68\",slot=\"167\"} 0"), "{text}");
        assert!(!text.contains("owfs_drive_temperature_celsius"), "{text}");
    }
}

/// Turns the store's cumulative device counters (`ChunkStore::health`,
/// perf's `DeviceStats`) into the `IoStats` the manager judges: error
/// counts stay cumulative (the manager diffs its own window), latency is
/// over the last `window` (bucket differences, so an idle window shows few
/// ops and gets no verdict).
pub struct StoreWindow {
    window: std::time::Duration,
    hist: std::sync::Mutex<std::collections::VecDeque<(std::time::Instant, crate::store::DeviceStats)>>,
}

impl StoreWindow {
    pub fn new(window: std::time::Duration) -> Self {
        Self { window, hist: Default::default() }
    }

    /// Feed a fresh snapshot taken at `now`; get the window ending there.
    pub fn sample(&self, now: std::time::Instant, cur: crate::store::DeviceStats) -> IoStats {
        use owfs_blockio::ioq::{LatencyHist, LAT_BUCKETS};
        let mut hist = self.hist.lock().unwrap();
        // Base: the newest snapshot at least `window` old (else the oldest).
        while hist.len() > 1 && hist[1].0 + self.window <= now {
            hist.pop_front();
        }
        let (base_at, base) = hist.front().cloned().unwrap_or_else(|| (now, cur.clone()));
        hist.push_back((now, cur.clone()));
        let diff = |new: &crate::store::OpLatency, old: &crate::store::OpLatency| {
            let mut b = [0u64; LAT_BUCKETS];
            for (i, v) in b.iter_mut().enumerate() {
                *v = new.buckets.get(i).copied().unwrap_or(0).saturating_sub(old.buckets.get(i).copied().unwrap_or(0));
            }
            let ops: u64 = b.iter().sum();
            let q = |q| LatencyHist::quantile_us(&b, q).map_or(0, |us| us.min(u32::MAX as u64) as u32);
            (ops, q(0.5), q(0.99))
        };
        let (read_ops, read_p50_us, read_p99_us) = diff(&cur.read, &base.read);
        let (write_ops, write_p50_us, write_p99_us) = diff(&cur.write, &base.write);
        IoStats {
            io_errors: cur.read_errors + cur.write_errors + cur.flush_errors,
            checksum_errors: cur.checksum_mismatches + cur.scrub_dropped,
            window_secs: now.saturating_duration_since(base_at).as_secs() as u32,
            read_ops,
            read_p50_us,
            read_p99_us,
            write_ops,
            write_p50_us,
            write_p99_us,
        }
    }
}

#[cfg(test)]
mod window_tests {
    use super::*;
    use crate::store::{DeviceStats, OpLatency};
    use std::time::{Duration, Instant};

    /// `n` ops all in bucket `b` (under 2^b us), added to `l`.
    fn add(l: &mut OpLatency, b: usize, n: u64) {
        l.buckets[b] += n;
        l.count += n;
    }

    fn empty() -> DeviceStats {
        let z = || OpLatency { count: 0, sum_us: 0, p50_us: None, p99_us: None, buckets: vec![0; owfs_blockio::ioq::LAT_BUCKETS] };
        DeviceStats { read: z(), write: z(), flush: z(), read_errors: 0, write_errors: 0, flush_errors: 0, checksum_mismatches: 0, scrub_dropped: 0 }
    }

    #[test]
    fn latency_is_over_the_window_and_errors_are_cumulative() {
        let w = StoreWindow::new(Duration::from_secs(60));
        let t0 = Instant::now();
        let mut s = empty();
        add(&mut s.read, 7, 10_000); // a fast past: ~128 us
        s.read_errors = 3;
        let first = w.sample(t0, s.clone());
        assert_eq!((first.read_ops, first.window_secs, first.io_errors), (0, 0, 3), "{first:?}");

        // 60 s later the drive turned slow (~16 ms): only the new ops count.
        add(&mut s.read, 14, 2000);
        s.write_errors = 2;
        s.checksum_mismatches = 1;
        let io = w.sample(t0 + Duration::from_secs(60), s.clone());
        assert_eq!((io.read_ops, io.window_secs, io.io_errors, io.checksum_errors), (2000, 60, 5, 1), "{io:?}");
        assert_eq!(io.read_p99_us, 1 << 14, "{io:?}");

        // Idle minute after: no ops in the window, so no latency verdict.
        let idle = w.sample(t0 + Duration::from_secs(120), s.clone());
        assert_eq!((idle.read_ops, idle.read_p99_us, idle.window_secs), (0, 0, 60), "{idle:?}");

        // Frequent samples (manager every 10 s) keep a full window.
        add(&mut s.read, 7, 5000);
        let io = w.sample(t0 + Duration::from_secs(130), s.clone());
        assert_eq!((io.read_ops, io.window_secs), (5000, 70), "{io:?}");
        // Still based on t=60 (the newest snapshot at least 60 s old): a
        // window is never shorter than asked, at most one sample gap longer.
        let io = w.sample(t0 + Duration::from_secs(140), s.clone());
        assert_eq!((io.read_ops, io.window_secs), (5000, 80), "{io:?}");
        let io = w.sample(t0 + Duration::from_secs(190), s);
        assert_eq!((io.read_ops, io.window_secs), (0, 60), "t=130 is the base now (the 5000 ops were before it): {io:?}");
    }
}
