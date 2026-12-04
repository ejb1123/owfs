//! File locks (docs/design-posixfs.md §2.2): POSIX record locks (fcntl,
//! OFD) and flock locks, per inode. Soft state in the metadata leader, not
//! journaled: a new leader rebuilds it from clients' reclaims during a
//! grace period.
//!
//! This module is the pure table (no time, no I/O), so the semantics can be
//! tested exhaustively; `posix_api` puts sessions, waiting and grace around it.

use crate::fs::b64;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Opaque owner bytes chosen by the client (FUSE lock_owner, NFSv4
/// lock-owner, SMB handle). Base64 in JSON.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Opaque(pub Vec<u8>);

impl Serialize for Opaque {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&b64::encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Opaque {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        b64::decode(&s).map(Opaque).ok_or_else(|| serde::de::Error::custom("bad base64"))
    }
}

/// Who holds a lock: a client session and the owner within it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Owner {
    pub session: u64,
    pub owner: Opaque,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockKind {
    /// fcntl / OFD byte-range locks: split and merged per owner.
    Posix,
    /// flock: whole file, independent of POSIX locks (as on Linux).
    Flock,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LockType {
    Read,
    Write,
}

/// End of a range that runs to the end of the file (and beyond).
pub const EOF: u64 = u64::MAX;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lock {
    pub owner: Owner,
    pub kind: LockKind,
    pub typ: LockType,
    /// First byte.
    pub start: u64,
    /// Last byte, inclusive (`EOF`: to the end).
    pub end: u64,
    /// Process id reported to F_GETLK (informational).
    pub pid: u32,
}

impl Lock {
    fn overlaps(&self, start: u64, end: u64) -> bool {
        self.start <= end && start <= self.end
    }

    /// Would `other` (a request) conflict with this held lock?
    fn conflicts(&self, other: &Lock) -> bool {
        self.kind == other.kind
            && self.owner != other.owner
            && (self.typ == LockType::Write || other.typ == LockType::Write)
            && self.overlaps(other.start, other.end)
    }
}

/// All locks, per inode.
#[derive(Debug, Default)]
pub struct LockTable {
    by_ino: HashMap<u64, Vec<Lock>>,
}

impl LockTable {
    pub fn locks(&self, ino: u64) -> &[Lock] {
        self.by_ino.get(&ino).map_or(&[], |v| v.as_slice())
    }

    /// The first held lock that conflicts with `req` (F_GETLK).
    pub fn test(&self, ino: u64, req: &Lock) -> Option<Lock> {
        self.locks(ino).iter().find(|l| l.conflicts(req)).cloned()
    }

    /// Every held lock conflicting with `req` (for deadlock detection).
    pub fn conflicts(&self, ino: u64, req: &Lock) -> Vec<Lock> {
        self.locks(ino).iter().filter(|l| l.conflicts(req)).cloned().collect()
    }

    /// Take `req` (F_SETLK) or report the conflicting lock. Re-locking a
    /// range one already holds converts it (read <-> write), as POSIX says.
    pub fn set(&mut self, ino: u64, req: Lock) -> Result<(), Lock> {
        if let Some(c) = self.test(ino, &req) {
            return Err(c);
        }
        self.remove(ino, &req.owner, req.kind, req.start, req.end);
        let v = self.by_ino.entry(ino).or_default();
        v.push(req);
        Self::merge(v);
        Ok(())
    }

    /// Unlock `[start, end]` of `owner`'s locks of `kind` (splitting a lock
    /// that straddles the range). Returns whether anything changed.
    pub fn remove(&mut self, ino: u64, owner: &Owner, kind: LockKind, start: u64, end: u64) -> bool {
        let Some(v) = self.by_ino.get_mut(&ino) else { return false };
        let mut out = Vec::with_capacity(v.len() + 1);
        let mut changed = false;
        for l in v.drain(..) {
            // flock is whole-file: any unlock of it drops it.
            let hit = l.owner == *owner && l.kind == kind && (kind == LockKind::Flock || l.overlaps(start, end));
            if !hit {
                out.push(l);
                continue;
            }
            changed = true;
            if kind == LockKind::Posix {
                if l.start < start {
                    out.push(Lock { end: start - 1, ..l.clone() });
                }
                if l.end > end {
                    out.push(Lock { start: end + 1, ..l.clone() });
                }
            }
        }
        if out.is_empty() {
            self.by_ino.remove(&ino);
        } else {
            *v = out;
        }
        changed
    }

    /// Drop every lock of `owner` on `ino` (close of the last descriptor a
    /// POSIX owner had on the file, or of an OFD/flock description).
    pub fn remove_owner(&mut self, ino: u64, owner: &Owner) -> bool {
        let Some(v) = self.by_ino.get_mut(&ino) else { return false };
        let before = v.len();
        v.retain(|l| l.owner != *owner);
        let changed = v.len() != before;
        if v.is_empty() {
            self.by_ino.remove(&ino);
        }
        changed
    }

    /// Drop every lock of a session (expired or closed). Returns the inodes
    /// that changed (to wake their waiters).
    pub fn remove_session(&mut self, session: u64) -> HashSet<u64> {
        let mut changed = HashSet::new();
        self.by_ino.retain(|&ino, v| {
            let before = v.len();
            v.retain(|l| l.owner.session != session);
            if v.len() != before {
                changed.insert(ino);
            }
            !v.is_empty()
        });
        changed
    }

    /// Merge adjacent or overlapping POSIX locks of the same owner and type.
    fn merge(v: &mut Vec<Lock>) {
        v.sort_by(|a, b| (&a.owner, a.kind as u8, a.typ as u8, a.start).cmp(&(&b.owner, b.kind as u8, b.typ as u8, b.start)));
        let mut out: Vec<Lock> = Vec::with_capacity(v.len());
        for l in v.drain(..) {
            if let Some(p) = out.last_mut() {
                if p.kind == LockKind::Posix && l.kind == LockKind::Posix && p.owner == l.owner && p.typ == l.typ && (p.end == EOF || l.start <= p.end + 1) {
                    p.end = p.end.max(l.end);
                    continue;
                }
            }
            out.push(l);
        }
        *v = out;
    }

    pub fn is_empty(&self) -> bool {
        self.by_ino.is_empty()
    }
}

/// Would `waiter` waiting on `holders` close a cycle? `waits_for(o)` lists
/// the owners `o` is itself blocked on. Only POSIX locks deadlock-detect
/// (as on Linux); flock waiters never get EDEADLK.
pub fn would_deadlock(waiter: &Owner, holders: &[Owner], waits_for: impl Fn(&Owner) -> Vec<Owner>) -> bool {
    let mut seen = HashSet::new();
    let mut stack: Vec<Owner> = holders.to_vec();
    while let Some(o) = stack.pop() {
        if o == *waiter {
            return true;
        }
        if seen.insert(o.clone()) {
            stack.extend(waits_for(&o));
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own(s: u64, o: u8) -> Owner {
        Owner { session: s, owner: Opaque(vec![o]) }
    }
    fn lk(o: &Owner, typ: LockType, start: u64, end: u64) -> Lock {
        Lock { owner: o.clone(), kind: LockKind::Posix, typ, start, end, pid: 1 }
    }
    use LockType::{Read as R, Write as W};

    #[test]
    fn readers_share_writers_exclude() {
        let mut t = LockTable::default();
        let (a, b) = (own(1, 1), own(2, 1));
        t.set(9, lk(&a, R, 0, 99)).unwrap();
        t.set(9, lk(&b, R, 50, 149)).unwrap();
        let c = t.set(9, lk(&b, W, 90, 95)).unwrap_err();
        assert_eq!(c.owner, a);
        t.set(9, lk(&b, W, 100, 200)).unwrap(); // b converts its own range
        assert!(t.test(9, &lk(&a, R, 120, 120)).is_some());
        assert!(t.test(10, &lk(&a, W, 0, EOF)).is_none(), "per inode");
        // Same session, different owner (two processes on one client) conflict.
        let a2 = own(1, 2);
        assert!(t.test(9, &lk(&a2, W, 0, 0)).is_some());
    }

    #[test]
    fn split_and_merge() {
        let mut t = LockTable::default();
        let a = own(1, 1);
        t.set(1, lk(&a, W, 0, 99)).unwrap();
        t.remove(1, &a, LockKind::Posix, 40, 59);
        let ranges: Vec<_> = t.locks(1).iter().map(|l| (l.start, l.end)).collect();
        assert_eq!(ranges, vec![(0, 39), (60, 99)]);
        t.set(1, lk(&a, W, 40, 59)).unwrap();
        assert_eq!(t.locks(1).len(), 1, "adjacent ranges merge");
        // Converting the middle to read splits into three.
        t.set(1, lk(&a, R, 10, 19)).unwrap();
        let mut ranges: Vec<_> = t.locks(1).iter().map(|l| (l.start, l.end, l.typ)).collect();
        ranges.sort_by_key(|r| r.0);
        assert_eq!(ranges, vec![(0, 9, W), (10, 19, R), (20, 99, W)]);
        t.set(1, lk(&a, W, 50, EOF)).unwrap();
        assert!(t.locks(1).iter().any(|l| l.end == EOF));
        t.remove(1, &a, LockKind::Posix, 0, EOF);
        assert!(t.is_empty());
    }

    #[test]
    fn flock_is_independent_and_whole_file() {
        let mut t = LockTable::default();
        let (a, b) = (own(1, 1), own(2, 2));
        t.set(1, lk(&a, W, 0, EOF)).unwrap();
        let f = Lock { owner: b.clone(), kind: LockKind::Flock, typ: W, start: 0, end: EOF, pid: 2 };
        t.set(1, f.clone()).unwrap();
        let f2 = Lock { owner: a.clone(), ..f.clone() };
        assert!(t.set(1, Lock { typ: R, ..f2 }).is_err());
        // Downgrade, then a shared flock fits.
        t.set(1, Lock { typ: R, ..f.clone() }).unwrap();
        t.set(1, Lock { owner: a.clone(), kind: LockKind::Flock, typ: R, start: 0, end: EOF, pid: 1 }).unwrap();
        assert!(t.remove(1, &b, LockKind::Flock, 0, 0), "flock unlock ignores ranges");
    }

    #[test]
    fn sessions_and_owners_go_away() {
        let mut t = LockTable::default();
        let (a, b) = (own(1, 1), own(2, 1));
        t.set(1, lk(&a, W, 0, 9)).unwrap();
        t.set(2, lk(&a, W, 0, 9)).unwrap();
        t.set(3, lk(&b, W, 0, 9)).unwrap();
        assert_eq!(t.remove_session(1), HashSet::from([1, 2]));
        assert!(t.remove_owner(3, &b));
        assert!(t.is_empty());
    }

    #[test]
    fn deadlock_cycles() {
        let (a, b, c) = (own(1, 1), own(2, 1), own(3, 1));
        // b waits for c, c waits for a: a waiting for b closes the cycle.
        let wf = |o: &Owner| if *o == b { vec![c.clone()] } else if *o == c { vec![a.clone()] } else { vec![] };
        assert!(would_deadlock(&a, std::slice::from_ref(&b), wf));
        assert!(!would_deadlock(&a, std::slice::from_ref(&b), |_| vec![]));
    }

    #[test]
    fn opaque_json() {
        let o = own(7, 200);
        let s = serde_json::to_string(&o).unwrap();
        assert_eq!(serde_json::from_str::<Owner>(&s).unwrap(), o);
    }
}
