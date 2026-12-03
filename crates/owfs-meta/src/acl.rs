//! POSIX.1e access control lists in Linux's xattr encoding
//! (`system.posix_acl_access` / `system.posix_acl_default`).
//!
//! ```text
//! header: version u32 = 2
//! entry:  tag u16 | perm u16 | id u32     (little endian)
//! ```
//!
//! The metadata service stores ACLs as xattrs and keeps them consistent
//! with the mode (chmod rewrites the mask, setting an ACL rewrites the
//! mode, creation inherits the parent's default ACL). Permission checks
//! with ACLs live here too so every front end enforces the same rules.

pub const ACL_ACCESS: &str = "system.posix_acl_access";
pub const ACL_DEFAULT: &str = "system.posix_acl_default";

const VERSION: u32 = 2;
pub const USER_OBJ: u16 = 0x01;
pub const USER: u16 = 0x02;
pub const GROUP_OBJ: u16 = 0x04;
pub const GROUP: u16 = 0x08;
pub const MASK: u16 = 0x10;
pub const OTHER: u16 = 0x20;
/// id of entries without one.
const UNDEFINED_ID: u32 = u32::MAX;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct AclEntry {
    pub tag: u16,
    pub perm: u16,
    pub id: u32,
}

/// A parsed, validated ACL, entries sorted by (tag, id) as the kernel keeps them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Acl {
    pub entries: Vec<AclEntry>,
}

impl Acl {
    /// Parse and validate (exactly one USER_OBJ, GROUP_OBJ, OTHER; a MASK
    /// iff there are named entries; no duplicate named ids; perms ≤ 7).
    pub fn parse(b: &[u8]) -> Option<Self> {
        if b.len() < 4 || (b.len() - 4) % 8 != 0 || u32::from_le_bytes(b[0..4].try_into().ok()?) != VERSION {
            return None;
        }
        let mut entries: Vec<AclEntry> = b[4..]
            .chunks_exact(8)
            .map(|e| AclEntry {
                tag: u16::from_le_bytes([e[0], e[1]]),
                perm: u16::from_le_bytes([e[2], e[3]]),
                id: u32::from_le_bytes([e[4], e[5], e[6], e[7]]),
            })
            .collect();
        for e in entries.iter_mut() {
            if e.perm > 7 {
                return None;
            }
            match e.tag {
                USER_OBJ | GROUP_OBJ | MASK | OTHER => e.id = UNDEFINED_ID,
                USER | GROUP => {}
                _ => return None,
            }
        }
        entries.sort();
        let count = |t| entries.iter().filter(|e| e.tag == t).count();
        if count(USER_OBJ) != 1 || count(GROUP_OBJ) != 1 || count(OTHER) != 1 || count(MASK) > 1 {
            return None;
        }
        let named = count(USER) + count(GROUP);
        if named > 0 && count(MASK) == 0 {
            return None;
        }
        if entries.windows(2).any(|w| w[0].tag == w[1].tag && (w[0].tag == USER || w[0].tag == GROUP) && w[0].id == w[1].id) {
            return None;
        }
        Some(Self { entries })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(4 + self.entries.len() * 8);
        b.extend_from_slice(&VERSION.to_le_bytes());
        for e in &self.entries {
            b.extend_from_slice(&e.tag.to_le_bytes());
            b.extend_from_slice(&e.perm.to_le_bytes());
            b.extend_from_slice(&e.id.to_le_bytes());
        }
        b
    }

    /// The minimal ACL equivalent to `mode`.
    pub fn from_mode(mode: u32) -> Self {
        let e = |tag, shift: u32| AclEntry { tag, perm: ((mode >> shift) & 7) as u16, id: UNDEFINED_ID };
        Self { entries: vec![e(USER_OBJ, 6), e(GROUP_OBJ, 3), e(OTHER, 0)] }
    }

    fn get(&self, tag: u16) -> Option<&AclEntry> {
        self.entries.iter().find(|e| e.tag == tag)
    }

    fn get_mut(&mut self, tag: u16) -> Option<&mut AclEntry> {
        self.entries.iter_mut().find(|e| e.tag == tag)
    }

    /// Only the three base entries: the mode says everything.
    pub fn is_minimal(&self) -> bool {
        self.entries.len() == 3
    }

    /// Permission bits (0o777) this ACL implies: owner, mask (or group
    /// when there's no mask), other.
    pub fn mode_bits(&self) -> u32 {
        let p = |t| self.get(t).map_or(0, |e| e.perm as u32);
        let group = self.get(MASK).map_or(p(GROUP_OBJ), |m| m.perm as u32);
        (p(USER_OBJ) << 6) | (group << 3) | p(OTHER)
    }

    /// chmod: owner, other and the mask (or group without a mask) follow
    /// the new mode.
    pub fn chmod(&mut self, mode: u32) {
        if let Some(e) = self.get_mut(USER_OBJ) {
            e.perm = ((mode >> 6) & 7) as u16;
        }
        let g = ((mode >> 3) & 7) as u16;
        match self.get_mut(MASK) {
            Some(m) => m.perm = g,
            None => self.get_mut(GROUP_OBJ).unwrap().perm = g,
        }
        if let Some(e) = self.get_mut(OTHER) {
            e.perm = (mode & 7) as u16;
        }
    }

    /// Creating an inode under a directory with this default ACL: the new
    /// access ACL is the default masked by the requested mode
    /// (posix_acl_create). Returns (access ACL, new permission bits).
    pub fn inherit(&self, mode: u32) -> (Acl, u32) {
        let mut acl = self.clone();
        let m = |shift: u32| ((mode >> shift) & 7) as u16;
        if let Some(e) = acl.get_mut(USER_OBJ) {
            e.perm &= m(6);
        }
        match acl.get_mut(MASK) {
            Some(e) => e.perm &= m(3),
            None => acl.get_mut(GROUP_OBJ).unwrap().perm &= m(3),
        }
        if let Some(e) = acl.get_mut(OTHER) {
            e.perm &= m(0);
        }
        let bits = acl.mode_bits();
        (acl, bits)
    }

    /// POSIX.1e access check: may a caller with `uid`, in groups `groups`
    /// (primary first), get `want` (r=4 w=2 x=1) on an inode owned by
    /// `owner`/`group`? (Root is decided by the caller.)
    pub fn permits(&self, owner: u32, group: u32, uid: u32, groups: &[u32], want: u16) -> bool {
        if uid == owner {
            return self.get(USER_OBJ).is_some_and(|e| e.perm & want == want);
        }
        let mask = self.get(MASK).map_or(7, |m| m.perm);
        if let Some(e) = self.entries.iter().find(|e| e.tag == USER && e.id == uid) {
            return e.perm & mask & want == want;
        }
        let mut in_group = false;
        for e in &self.entries {
            let matches = match e.tag {
                GROUP_OBJ => groups.contains(&group),
                GROUP => groups.contains(&e.id),
                _ => false,
            };
            if matches {
                in_group = true;
                if e.perm & mask & want == want {
                    return true;
                }
            }
        }
        if in_group {
            return false;
        }
        self.get(OTHER).is_some_and(|e| e.perm & want == want)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn acl(entries: &[(u16, u16, u32)]) -> Acl {
        let mut b = VERSION.to_le_bytes().to_vec();
        for &(t, p, id) in entries {
            b.extend_from_slice(&t.to_le_bytes());
            b.extend_from_slice(&p.to_le_bytes());
            b.extend_from_slice(&id.to_le_bytes());
        }
        Acl::parse(&b).unwrap()
    }

    #[test]
    fn parse_validates() {
        assert!(Acl::parse(&Acl::from_mode(0o750).encode()).is_some());
        // named entry without mask
        let mut b = Acl::from_mode(0o750).encode();
        b.extend_from_slice(&USER.to_le_bytes());
        b.extend_from_slice(&7u16.to_le_bytes());
        b.extend_from_slice(&1000u32.to_le_bytes());
        assert!(Acl::parse(&b).is_none());
        assert!(Acl::parse(&[1, 0, 0, 0]).is_none());
        assert!(Acl::parse(&[2, 0, 0, 0, 1]).is_none());
    }

    #[test]
    fn mode_round_trip_and_chmod() {
        let a = Acl::from_mode(0o751);
        assert!(a.is_minimal());
        assert_eq!(a.mode_bits(), 0o751);
        let mut a = acl(&[(USER_OBJ, 7, 0), (USER, 6, 1000), (GROUP_OBJ, 5, 0), (MASK, 7, 0), (OTHER, 0, 0)]);
        assert_eq!(a.mode_bits(), 0o770);
        a.chmod(0o640);
        assert_eq!(a.mode_bits(), 0o640);
        assert_eq!(a.get(GROUP_OBJ).unwrap().perm, 5, "chmod changes the mask, not the group entry");
    }

    #[test]
    fn inherit_masks_by_mode() {
        let d = acl(&[(USER_OBJ, 7, 0), (GROUP, 7, 50), (GROUP_OBJ, 7, 0), (MASK, 7, 0), (OTHER, 5, 0)]);
        let (a, bits) = d.inherit(0o644);
        assert_eq!(bits, 0o644);
        assert_eq!(a.get(MASK).unwrap().perm, 4);
        assert_eq!(a.entries.iter().find(|e| e.tag == GROUP).unwrap().perm, 7);
    }

    #[test]
    fn permits_follows_posix_1e() {
        let a = acl(&[(USER_OBJ, 6, 0), (USER, 7, 1000), (GROUP_OBJ, 4, 0), (GROUP, 2, 77), (MASK, 6, 0), (OTHER, 0, 0)]);
        // owner 10, group 20
        assert!(a.permits(10, 20, 10, &[20], 6));
        assert!(!a.permits(10, 20, 10, &[20], 1));
        assert!(a.permits(10, 20, 1000, &[1], 6));
        assert!(!a.permits(10, 20, 1000, &[1], 1), "mask limits named users");
        assert!(a.permits(10, 20, 5, &[77], 2));
        assert!(!a.permits(10, 20, 5, &[77], 4));
        assert!(a.permits(10, 20, 5, &[20, 77], 4), "any matching group entry grants");
        assert!(!a.permits(10, 20, 5, &[1], 4));
    }
}
