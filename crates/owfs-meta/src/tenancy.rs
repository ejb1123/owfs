//! Filesystems, tenants, credentials and quotas: the replicated part.
//!
//! See docs/design-tenancy.md. Everything here is plain data owned by
//! [`crate::fs::Fs`]; the ops that change it are `Op::Tenant*`, `Op::Fs*`
//! and `Op::Cred*`, checked and applied by `Fs` like every other op.
//!
//! Inode numbers carry their filesystem: `ino = fs << FS_SHIFT | local`.
//! Filesystem 0 ("default", tenant 0) is the namespace every cluster had
//! before filesystems existed, so its inode numbers are unchanged.
//!
//! Usage counters (inodes, logical bytes per filesystem) are derived state:
//! `Fs` keeps them current in `apply` and rebuilds them on `restore`; they
//! are never serialized, so they can't drift between replicas.

use crate::fs::{FsError, FsResult, Layout, ROOT};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// Cluster feature level for every op in this module and for the new
/// meanings of existing ops (per-filesystem inode allocation, EDQUOT,
/// EXDEV). Placeholder: the main session assigns the real number at merge.
pub const LEVEL_TENANCY: u32 = 7;

/// Cluster feature level for per-filesystem keys (`Op::FsSetKeys`,
/// `Filesystem.crypt`; W9). Placeholder: the main session assigns it.
pub const LEVEL_FS_KEYS: u32 = 14;

/// Bits of an inode number that are local to its filesystem.
pub const FS_SHIFT: u32 = 40;
/// Filesystem ids are below this (24 bits).
pub const MAX_FS: u32 = 1 << 24;
/// The filesystem and tenant every cluster starts with.
pub const DEFAULT_FS: u32 = 0;
pub const DEFAULT_TENANT: u32 = 0;
pub const DEFAULT_NAME: &str = "default";

/// Filesystem an inode belongs to.
pub fn fs_of(ino: u64) -> u32 {
    (ino >> FS_SHIFT) as u32
}

/// Root directory of a filesystem.
pub fn fs_root(fs: u32) -> u64 {
    if fs == DEFAULT_FS {
        ROOT
    } else {
        ((fs as u64) << FS_SHIFT) | 1
    }
}

/// Is `ino` the root directory of some filesystem?
pub fn is_fs_root(ino: u64) -> bool {
    ino == fs_root(fs_of(ino))
}

/// Limits; `None` = unlimited.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Quota {
    /// Sum of the logical (provisioned) sizes of the files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// Number of inodes (files, directories, the root).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inodes: Option<u64>,
}

impl Quota {
    /// Would `usage` grown by `add` go over a limit?
    fn exceeded(&self, usage: Usage, add: Usage) -> bool {
        let over = |limit: Option<u64>, used: u64, more: u64| more > 0 && limit.is_some_and(|l| used.saturating_add(more) > l);
        over(self.bytes, usage.bytes, add.bytes) || over(self.inodes, usage.inodes, add.inodes)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub bytes: u64,
    pub inodes: u64,
}

impl std::ops::AddAssign for Usage {
    fn add_assign(&mut self, o: Usage) {
        self.bytes += o.bytes;
        self.inodes += o.inodes;
    }
}

/// Default data layout for new volumes in a filesystem.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VolumeLayout {
    #[default]
    Stripes,
    Segments,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tenant {
    pub id: u32,
    pub name: String,
    #[serde(default)]
    pub quota: Quota,
    #[serde(default)]
    pub created: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Filesystem {
    pub id: u32,
    pub name: String,
    pub tenant: u32,
    /// EC layout for new files; `None` = the cluster default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layout: Option<Layout>,
    #[serde(default)]
    pub volume_layout: VolumeLayout,
    #[serde(default)]
    pub quota: Quota,
    #[serde(default)]
    pub created: i64,
    /// Filesystem keys (W9), wrapped by the KMS: they wrap the data keys of
    /// the filesystem's volumes and derive its files' keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypt: Option<FsCrypt>,
}

/// A filesystem's keys, one per generation. Same JSON shape as
/// owfs-crypt's per-volume `VolCrypt` (docs/design-tenancy.md, W9).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsCrypt {
    pub fmt: u32,
    pub keys: Vec<FsKey>,
    /// Encrypt every volume and file created in the filesystem.
    #[serde(default)]
    pub encrypt_new: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsKey {
    pub gen: u8,
    /// KMS that wraps this generation (`file`, `vault`) and its key id.
    pub provider: String,
    pub kek: String,
    /// The wrapped filesystem key, base64.
    pub wrapped: String,
    #[serde(default)]
    pub retired: bool,
}

/// Format of `FsCrypt` this build understands.
pub const FS_CRYPT_FMT: u32 = 1;

/// `FsCrypt` well-formed: known format, distinct generations, every key
/// named and wrapped, at least one generation in use.
pub fn check_crypt(c: &FsCrypt) -> FsResult<()> {
    let mut gens = std::collections::HashSet::new();
    let b64 = |s: &str| !s.is_empty() && s.len() <= 4096 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"+/=-_".contains(&b));
    let ok = c.fmt == FS_CRYPT_FMT
        && !c.keys.is_empty()
        && c.keys.len() <= 255
        && c.keys.iter().any(|k| !k.retired)
        && c.keys.iter().all(|k| {
            gens.insert(k.gen)
                && !k.provider.is_empty()
                && k.provider.len() <= 64
                && !k.kek.is_empty()
                && k.kek.len() <= 256
                && b64(&k.wrapped)
        });
    if ok {
        Ok(())
    } else {
        Err(FsError::Invalid)
    }
}

impl std::str::FromStr for VolumeLayout {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, String> {
        match s {
            "stripes" => Ok(Self::Stripes),
            "segments" => Ok(Self::Segments),
            _ => Err(format!("unknown volume layout {s:?} (stripes, segments)")),
        }
    }
}

pub use owfs_auth::Role;

/// A tenant credential. The secret itself is never stored: only its
/// SHA-256 (hex), checked in constant time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Credential {
    pub id: u32,
    pub tenant: u32,
    pub name: String,
    pub role: Role,
    pub hash: String,
    #[serde(default)]
    pub created: i64,
}

/// A credential as listed (no hash).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialInfo {
    pub id: u32,
    pub tenant: u32,
    pub name: String,
    pub role: Role,
    pub created: i64,
}

impl From<&Credential> for CredentialInfo {
    fn from(c: &Credential) -> Self {
        Self { id: c.id, tenant: c.tenant, name: c.name.clone(), role: c.role, created: c.created }
    }
}

/// Persistent tenancy state (part of `FsSnapshot`). Absent in snapshots
/// from before filesystems existed: then only the defaults exist.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TenancyState {
    pub tenants: Vec<Tenant>,
    pub filesystems: Vec<Filesystem>,
    #[serde(default)]
    pub credentials: Vec<Credential>,
    pub next_tenant: u32,
    pub next_fs: u32,
    #[serde(default)]
    pub next_cred: u32,
}

impl Default for TenancyState {
    fn default() -> Self {
        Tenancy::default().state()
    }
}

/// In-memory tenancy state with derived usage counters.
#[derive(Debug, Clone)]
pub struct Tenancy {
    pub(crate) tenants: BTreeMap<u32, Tenant>,
    pub(crate) filesystems: BTreeMap<u32, Filesystem>,
    pub(crate) credentials: BTreeMap<u32, Credential>,
    pub(crate) next_tenant: u32,
    pub(crate) next_fs: u32,
    pub(crate) next_cred: u32,
    /// Per filesystem (derived, not serialized).
    pub(crate) usage: HashMap<u32, Usage>,
}

impl Default for Tenancy {
    fn default() -> Self {
        let tenant = Tenant { id: DEFAULT_TENANT, name: DEFAULT_NAME.into(), quota: Quota::default(), created: 0 };
        let fs = Filesystem {
            id: DEFAULT_FS,
            name: DEFAULT_NAME.into(),
            tenant: DEFAULT_TENANT,
            layout: None,
            volume_layout: VolumeLayout::Stripes,
            quota: Quota::default(),
            created: 0,
            crypt: None,
        };
        Self {
            tenants: BTreeMap::from([(DEFAULT_TENANT, tenant)]),
            filesystems: BTreeMap::from([(DEFAULT_FS, fs)]),
            credentials: BTreeMap::new(),
            next_tenant: 1,
            next_fs: 1,
            next_cred: 1,
            usage: HashMap::new(),
        }
    }
}

/// Names of tenants, filesystems and credentials: 1-63 of `[a-z0-9._-]`,
/// starting with a letter or digit (they appear in paths like `fs/vol`).
pub fn check_object_name(name: &str) -> FsResult<()> {
    let ok = !name.is_empty()
        && name.len() <= 63
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(FsError::Invalid)
    }
}

/// A filesystem's default layout must be one owfs can store
/// (`Layout::validate`). Below `LEVEL_FILE_LAYOUT`, `Fs::check` refuses any.
fn check_layout(l: &Option<Layout>) -> FsResult<()> {
    match l {
        Some(l) if l.validate().is_err() => Err(FsError::Invalid),
        _ => Ok(()),
    }
}

fn check_hash(h: &str) -> FsResult<()> {
    if h.len() == 64 && h.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        Ok(())
    } else {
        Err(FsError::Invalid)
    }
}

impl Tenancy {
    pub fn restore(s: TenancyState) -> Self {
        let mut t = Self {
            tenants: s.tenants.into_iter().map(|t| (t.id, t)).collect(),
            filesystems: s.filesystems.into_iter().map(|f| (f.id, f)).collect(),
            credentials: s.credentials.into_iter().map(|c| (c.id, c)).collect(),
            next_tenant: s.next_tenant,
            next_fs: s.next_fs,
            next_cred: s.next_cred.max(1),
            usage: HashMap::new(),
        };
        // The defaults always exist, even if a snapshot somehow lacks them.
        let d = Self::default();
        for (id, v) in d.tenants {
            t.tenants.entry(id).or_insert(v);
        }
        for (id, v) in d.filesystems {
            t.filesystems.entry(id).or_insert(v);
        }
        t
    }

    pub fn state(&self) -> TenancyState {
        TenancyState {
            tenants: self.tenants.values().cloned().collect(),
            filesystems: self.filesystems.values().cloned().collect(),
            credentials: self.credentials.values().cloned().collect(),
            next_tenant: self.next_tenant,
            next_fs: self.next_fs,
            next_cred: self.next_cred,
        }
    }

    pub fn tenant(&self, id: u32) -> FsResult<&Tenant> {
        self.tenants.get(&id).ok_or(FsError::NotFound)
    }

    pub fn filesystem(&self, id: u32) -> FsResult<&Filesystem> {
        self.filesystems.get(&id).ok_or(FsError::NotFound)
    }

    pub fn tenants(&self) -> Vec<Tenant> {
        self.tenants.values().cloned().collect()
    }

    pub fn filesystems(&self) -> Vec<Filesystem> {
        self.filesystems.values().cloned().collect()
    }

    pub fn credentials(&self) -> Vec<CredentialInfo> {
        self.credentials.values().map(Into::into).collect()
    }

    pub fn credential(&self, id: u32) -> Option<&Credential> {
        self.credentials.get(&id)
    }

    pub fn tenant_by_name(&self, name: &str) -> Option<&Tenant> {
        self.tenants.values().find(|t| t.name == name)
    }

    pub fn fs_by_name(&self, tenant: u32, name: &str) -> Option<&Filesystem> {
        self.filesystems.values().find(|f| f.tenant == tenant && f.name == name)
    }

    /// Tenant owning the filesystem `ino` is in.
    pub fn tenant_of_ino(&self, ino: u64) -> Option<u32> {
        self.filesystems.get(&fs_of(ino)).map(|f| f.tenant)
    }

    pub fn fs_usage(&self, fs: u32) -> Usage {
        self.usage.get(&fs).copied().unwrap_or_default()
    }

    pub fn tenant_usage(&self, tenant: u32) -> Usage {
        let mut u = Usage::default();
        for f in self.filesystems.values().filter(|f| f.tenant == tenant) {
            u += self.fs_usage(f.id);
        }
        u
    }

    /// Refuse (EDQUOT) growing filesystem `fs` by `add` past its quota or
    /// its tenant's.
    pub fn check_quota(&self, fs: u32, add: Usage) -> FsResult<()> {
        if add == Usage::default() {
            return Ok(());
        }
        let f = self.filesystem(fs)?;
        if f.quota.exceeded(self.fs_usage(fs), add) {
            return Err(FsError::QuotaExceeded);
        }
        let t = self.tenant(f.tenant)?;
        if t.quota.exceeded(self.tenant_usage(f.tenant), add) {
            return Err(FsError::QuotaExceeded);
        }
        Ok(())
    }

    /// Account a change to an inode: `before`/`after` = (is file, size) or
    /// None if it didn't / doesn't exist.
    pub(crate) fn account(&mut self, ino: u64, before: Option<(bool, u64)>, after: Option<(bool, u64)>) {
        let bytes = |s: Option<(bool, u64)>| s.map_or(0, |(file, size)| if file { size } else { 0 });
        let u = self.usage.entry(fs_of(ino)).or_default();
        // Saturating: this runs inside apply(), where a panic would take the
        // metadata server down; a miscount is a quota bug, not worth a crash.
        debug_assert!(u.inodes + after.is_some() as u64 >= before.is_some() as u64, "inode usage of fs {} below zero", fs_of(ino));
        u.inodes = (u.inodes + after.is_some() as u64).saturating_sub(before.is_some() as u64);
        u.bytes = (u.bytes + bytes(after)).saturating_sub(bytes(before));
    }

    pub(crate) fn check_tenant_create(&self, id: u32, name: &str) -> FsResult<()> {
        check_object_name(name)?;
        if self.tenants.contains_key(&id) || self.tenant_by_name(name).is_some() {
            return Err(FsError::Exists);
        }
        if id < self.next_tenant {
            return Err(FsError::Invalid); // ids are never reused
        }
        Ok(())
    }

    pub(crate) fn check_tenant_update(&self, id: u32, name: &Option<String>) -> FsResult<()> {
        self.tenant(id)?;
        if let Some(n) = name {
            check_object_name(n)?;
            if self.tenant_by_name(n).is_some_and(|t| t.id != id) {
                return Err(FsError::Exists);
            }
        }
        Ok(())
    }

    pub(crate) fn check_tenant_delete(&self, id: u32) -> FsResult<()> {
        self.tenant(id)?;
        if id == DEFAULT_TENANT {
            return Err(FsError::Invalid);
        }
        if self.filesystems.values().any(|f| f.tenant == id) {
            return Err(FsError::NotEmpty);
        }
        Ok(())
    }

    pub(crate) fn check_fs_create(&self, id: u32, tenant: u32, name: &str, layout: &Option<Layout>) -> FsResult<()> {
        check_object_name(name)?;
        check_layout(layout)?;
        self.tenant(tenant)?;
        if id >= MAX_FS || id < self.next_fs || self.filesystems.contains_key(&id) {
            return Err(FsError::Invalid);
        }
        if self.fs_by_name(tenant, name).is_some() {
            return Err(FsError::Exists);
        }
        Ok(())
    }

    pub(crate) fn check_fs_update(&self, id: u32, name: &Option<String>, layout: &Option<Layout>) -> FsResult<()> {
        let f = self.filesystem(id)?;
        if let Some(n) = name {
            check_object_name(n)?;
            if self.fs_by_name(f.tenant, n).is_some_and(|o| o.id != id) {
                return Err(FsError::Exists);
            }
        }
        check_layout(layout)?;
        Ok(())
    }

    pub(crate) fn check_cred_create(&self, id: u32, tenant: u32, name: &str, hash: &str) -> FsResult<()> {
        check_object_name(name)?;
        check_hash(hash)?;
        self.tenant(tenant)?;
        if id < self.next_cred || self.credentials.contains_key(&id) {
            return Err(FsError::Invalid);
        }
        if self.credentials.values().any(|c| c.tenant == tenant && c.name == name) {
            return Err(FsError::Exists);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inode_numbers_carry_the_filesystem() {
        assert_eq!(fs_of(ROOT), 0);
        assert_eq!(fs_of(12345), 0);
        assert_eq!(fs_root(0), ROOT);
        assert_eq!(fs_root(3), (3 << 40) | 1);
        assert_eq!(fs_of(fs_root(3)), 3);
        assert_eq!(fs_of(fs_root(MAX_FS - 1)), MAX_FS - 1);
        assert!(is_fs_root(ROOT) && is_fs_root(fs_root(7)) && !is_fs_root(fs_root(7) + 1));
    }

    #[test]
    fn names() {
        for ok in ["a", "acme", "vm-pool.2", "0day", &"x".repeat(63)] {
            assert!(check_object_name(ok).is_ok(), "{ok}");
        }
        for bad in ["", "-x", ".x", "Acme", "a/b", "a b", &"x".repeat(64)] {
            assert!(check_object_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn layouts_follow_widestripe_bounds() {
        let l = |data, parity, chunk_size| Some(Layout { data, parity, chunk_size });
        // Layout::validate's bounds: 1..=16 data, 1..=4 parity (2+2 and 1+1
        // for two-server clusters), chunks 4 KiB..=1 MiB in 4 KiB steps.
        for ok in [None, l(4, 2, 65536), l(16, 4, 1 << 20), l(3, 2, 4096), l(2, 2, 65536), l(1, 1, 4096)] {
            assert_eq!(check_layout(&ok), Ok(()), "{ok:?}");
        }
        for bad in [l(40, 1, 65536), l(4, 0, 65536), l(0, 2, 65536), l(4, 5, 65536), l(4, 2, 1000), l(4, 2, 2 << 20)] {
            assert_eq!(check_layout(&bad), Err(FsError::Invalid), "{bad:?}");
        }
    }

    #[test]
    fn quota_checks_fs_and_tenant() {
        let mut t = Tenancy::default();
        t.tenants.insert(1, Tenant { id: 1, name: "acme".into(), quota: Quota { bytes: Some(100), inodes: None }, created: 0 });
        for id in [1, 2] {
            let mut f = t.filesystems[&0].clone();
            f.id = id;
            f.tenant = 1;
            f.name = format!("fs{id}");
            t.filesystems.insert(id, f);
        }
        t.filesystems.get_mut(&1).unwrap().quota.inodes = Some(2);
        let ino1 = fs_root(1) + 1;
        t.account(fs_root(1), None, Some((false, 0)));
        t.account(ino1, None, Some((true, 60)));
        assert_eq!(t.fs_usage(1), Usage { bytes: 60, inodes: 2 });
        // fs 1 is at its inode limit; fs 2 isn't but shares the tenant's bytes.
        assert_eq!(t.check_quota(1, Usage { bytes: 0, inodes: 1 }), Err(FsError::QuotaExceeded));
        assert_eq!(t.check_quota(2, Usage { bytes: 40, inodes: 1 }), Ok(()));
        assert_eq!(t.check_quota(2, Usage { bytes: 41, inodes: 0 }), Err(FsError::QuotaExceeded));
        // Shrinking is always fine; nothing to add is always fine.
        t.account(ino1, Some((true, 60)), Some((true, 10)));
        assert_eq!(t.tenant_usage(1), Usage { bytes: 10, inodes: 2 });
        assert_eq!(t.check_quota(1, Usage::default()), Ok(()));
        // Default fs/tenant: unlimited.
        assert_eq!(t.check_quota(0, Usage { bytes: u64::MAX, inodes: u64::MAX }), Ok(()));
    }

    #[test]
    fn state_round_trips_and_old_snapshots_get_defaults() {
        let t = Tenancy::default();
        let s = t.state();
        let json = serde_json::to_string(&s).unwrap();
        assert_eq!(Tenancy::restore(serde_json::from_str(&json).unwrap()).state(), s);
        let empty = TenancyState { tenants: vec![], filesystems: vec![], credentials: vec![], next_tenant: 1, next_fs: 1, next_cred: 1 };
        let r = Tenancy::restore(empty);
        assert_eq!(r.filesystem(0).unwrap().name, "default");
        assert_eq!(r.tenant(0).unwrap().name, "default");
    }
}
