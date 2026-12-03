//! POSIX byte-range lock semantics, shared by every implementation that
//! keeps locks itself (MemFs; a gateway-local table in front of a
//! filesystem without locks).
//!
//! Locks of one owner never conflict with each other: a new lock replaces
//! whatever that owner held in its range (splitting older locks), and
//! touching locks of the same kind merge, exactly like `fcntl(F_SETLK)`.

use std::collections::HashMap;

/// Who holds a lock. `client` names the protocol client (an NFSv4 client
/// id, an NLM host, an SMB session); `owner` the lock owner within it (an
/// NFSv4 lock-owner, an NLM `oh`+svid, an SMB file handle).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LockOwner {
    pub client: Vec<u8>,
    pub owner: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockKind {
    Read,
    Write,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Lock {
    pub owner: LockOwner,
    pub kind: LockKind,
    pub start: u64,
    /// 0 = to the end of the file (and beyond).
    pub len: u64,
}

impl Lock {
    /// Exclusive end.
    pub fn end(&self) -> u64 {
        range_end(self.start, self.len)
    }
    fn overlaps(&self, start: u64, end: u64) -> bool {
        self.start < end && start < self.end()
    }
    fn conflicts(&self, other: &Lock) -> bool {
        self.owner != other.owner
            && (self.kind == LockKind::Write || other.kind == LockKind::Write)
            && self.overlaps(other.start, other.end())
    }
}

pub fn range_end(start: u64, len: u64) -> u64 {
    if len == 0 {
        u64::MAX
    } else {
        start.saturating_add(len)
    }
}

fn len_of(start: u64, end: u64) -> u64 {
    if end == u64::MAX {
        0
    } else {
        end - start
    }
}

/// Locks per inode.
#[derive(Debug, Default)]
pub struct LockTable {
    by_ino: HashMap<u64, Vec<Lock>>,
}

impl LockTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// The first held lock conflicting with `want`.
    pub fn test(&self, ino: u64, want: &Lock) -> Option<Lock> {
        self.by_ino.get(&ino)?.iter().find(|l| l.conflicts(want)).cloned()
    }

    /// Take `want`, or return the conflicting holder.
    pub fn lock(&mut self, ino: u64, want: Lock) -> Result<(), Lock> {
        if let Some(c) = self.test(ino, &want) {
            return Err(c);
        }
        let v = self.by_ino.entry(ino).or_default();
        remove_range(v, &want.owner, want.start, want.end());
        v.push(want.clone());
        // Merge the owner's touching locks of the same kind.
        let (mut mine, mut rest): (Vec<Lock>, Vec<Lock>) =
            v.drain(..).partition(|l| l.owner == want.owner && l.kind == want.kind);
        mine.sort_by_key(|l| l.start);
        let mut merged: Vec<Lock> = Vec::new();
        for l in mine {
            if let Some(last) = merged.last_mut() {
                if l.start <= last.end() {
                    let end = last.end().max(l.end());
                    last.len = len_of(last.start, end);
                    continue;
                }
            }
            merged.push(l);
        }
        rest.extend(merged);
        *v = rest;
        Ok(())
    }

    pub fn unlock(&mut self, ino: u64, owner: &LockOwner, start: u64, len: u64) {
        if let Some(v) = self.by_ino.get_mut(&ino) {
            remove_range(v, owner, start, range_end(start, len));
            if v.is_empty() {
                self.by_ino.remove(&ino);
            }
        }
    }

    /// Drop every lock of `owner` on `ino` (close of an SMB handle).
    pub fn unlock_owner(&mut self, ino: u64, owner: &LockOwner) {
        self.unlock(ino, owner, 0, 0);
    }

    pub fn unlock_client(&mut self, client: &[u8]) {
        self.by_ino.retain(|_, v| {
            v.retain(|l| l.owner.client != client);
            !v.is_empty()
        });
    }

    /// Forget an inode (deleted).
    pub fn forget(&mut self, ino: u64) {
        self.by_ino.remove(&ino);
    }

    pub fn held(&self, ino: u64) -> Vec<Lock> {
        self.by_ino.get(&ino).cloned().unwrap_or_default()
    }
}

/// Cut `[start, end)` out of `owner`'s locks in `v`.
fn remove_range(v: &mut Vec<Lock>, owner: &LockOwner, start: u64, end: u64) {
    let mut out = Vec::with_capacity(v.len() + 1);
    for l in v.drain(..) {
        if &l.owner != owner || !l.overlaps(start, end) {
            out.push(l);
            continue;
        }
        let (ls, le) = (l.start, l.end());
        if ls < start {
            out.push(Lock { len: len_of(ls, start), ..l.clone() });
        }
        if le > end {
            out.push(Lock { start: end, len: len_of(end, le), ..l });
        }
    }
    *v = out;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn own(n: u8) -> LockOwner {
        LockOwner { client: vec![n], owner: vec![n] }
    }
    fn lk(n: u8, kind: LockKind, start: u64, len: u64) -> Lock {
        Lock { owner: own(n), kind, start, len }
    }

    #[test]
    fn conflicts_and_shared_reads() {
        let mut t = LockTable::new();
        t.lock(1, lk(1, LockKind::Read, 0, 100)).unwrap();
        t.lock(1, lk(2, LockKind::Read, 50, 100)).unwrap();
        let c = t.lock(1, lk(3, LockKind::Write, 99, 1)).unwrap_err();
        assert!(c.owner == own(1) || c.owner == own(2));
        t.lock(1, lk(3, LockKind::Write, 150, 0)).unwrap();
        assert!(t.test(1, &lk(1, LockKind::Read, 1000, 1)).is_some());
        assert!(t.test(2, &lk(1, LockKind::Write, 0, 0)).is_none());
    }

    #[test]
    fn same_owner_splits_and_merges() {
        let mut t = LockTable::new();
        t.lock(1, lk(1, LockKind::Write, 0, 100)).unwrap();
        // Downgrade the middle: three pieces.
        t.lock(1, lk(1, LockKind::Read, 40, 20)).unwrap();
        let mut h = t.held(1);
        h.sort_by_key(|l| l.start);
        assert_eq!(
            h.iter().map(|l| (l.kind, l.start, l.len)).collect::<Vec<_>>(),
            vec![(LockKind::Write, 0, 40), (LockKind::Read, 40, 20), (LockKind::Write, 60, 40)]
        );
        // Another owner can read-lock the middle only.
        t.lock(1, lk(2, LockKind::Read, 45, 5)).unwrap();
        assert!(t.lock(1, lk(2, LockKind::Read, 39, 2)).is_err());
        // Upgrade back to write over everything merges into one lock... but
        // owner 2 holds a read lock in the middle.
        assert!(t.lock(1, lk(1, LockKind::Write, 0, 100)).is_err());
        t.unlock(1, &own(2), 0, 0);
        t.lock(1, lk(1, LockKind::Write, 0, 100)).unwrap();
        assert_eq!(t.held(1).len(), 1);
        // Unlock a hole.
        t.unlock(1, &own(1), 10, 10);
        assert_eq!(t.held(1).len(), 2);
        t.unlock_client(&[1]);
        assert!(t.held(1).is_empty());
    }

    #[test]
    fn to_eof_ranges() {
        let mut t = LockTable::new();
        t.lock(1, lk(1, LockKind::Write, 10, 0)).unwrap();
        assert!(t.test(1, &lk(2, LockKind::Read, u64::MAX - 5, 1)).is_some());
        assert!(t.test(1, &lk(2, LockKind::Read, 0, 10)).is_none());
        t.lock(1, lk(1, LockKind::Write, 5, 5)).unwrap();
        assert_eq!(t.held(1), vec![lk(1, LockKind::Write, 5, 0)]);
    }
}
