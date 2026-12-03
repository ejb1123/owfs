//! First-fit extent allocator over one registered region, in 4 KiB pages.
//! Payload sizes vary from a 4 KiB range read to multi-MiB chunks, so fixed
//! slots would waste most of the region; extents coalesce on free. Callers
//! that don't fit wait (async) until something is freed: that is the
//! transport's back-pressure.

use std::collections::BTreeMap;
use std::sync::Mutex;
use tokio::sync::Notify;

pub const PAGE: usize = 4096;

pub struct Extents {
    /// Free extents: offset -> length (both multiples of PAGE).
    free: Mutex<BTreeMap<usize, usize>>,
    capacity: usize,
    freed: Notify,
}

impl Extents {
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity / PAGE * PAGE;
        let mut free = BTreeMap::new();
        if capacity > 0 {
            free.insert(0, capacity);
        }
        Self { free: Mutex::new(free), capacity, freed: Notify::new() }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Rounded size actually reserved for `len` bytes.
    pub fn rounded(len: usize) -> usize {
        len.max(1).div_ceil(PAGE) * PAGE
    }

    /// Offset of `len` bytes, or None if no free extent is big enough now.
    pub fn try_alloc(&self, len: usize) -> Option<usize> {
        let need = Self::rounded(len);
        let mut free = self.free.lock().unwrap();
        let (&off, &have) = free.iter().find(|(_, &l)| l >= need)?;
        free.remove(&off);
        if have > need {
            free.insert(off + need, have - need);
        }
        Some(off)
    }

    /// Wait until `len` bytes fit. None if they never can (bigger than the region).
    pub async fn alloc(&self, len: usize) -> Option<usize> {
        if Self::rounded(len) > self.capacity {
            return None;
        }
        loop {
            let notified = self.freed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable(); // register before checking: no lost wakeups
            if let Some(off) = self.try_alloc(len) {
                return Some(off);
            }
            notified.await;
        }
    }

    pub fn free(&self, off: usize, len: usize) {
        let mut len = Self::rounded(len);
        let mut off = off;
        {
            let mut free = self.free.lock().unwrap();
            if let Some((&poff, &plen)) = free.range(..off).next_back() {
                debug_assert!(poff + plen <= off, "double free");
                if poff + plen == off {
                    free.remove(&poff);
                    off = poff;
                    len += plen;
                }
            }
            if let Some(nlen) = free.remove(&(off + len)) {
                len += nlen;
            }
            free.insert(off, len);
        }
        self.freed.notify_waiters();
    }

    /// Bytes currently free (tests, metrics).
    pub fn available(&self) -> usize {
        self.free.lock().unwrap().values().sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn allocates_first_fit_and_coalesces() {
        let e = Extents::new(16 * PAGE);
        let a = e.try_alloc(1).unwrap();
        let b = e.try_alloc(3 * PAGE).unwrap();
        let c = e.try_alloc(PAGE + 1).unwrap();
        assert_eq!((a, b, c), (0, PAGE, 4 * PAGE));
        assert_eq!(e.try_alloc(11 * PAGE), None);
        e.free(b, 3 * PAGE);
        assert_eq!(e.try_alloc(2 * PAGE), Some(PAGE), "reuses the hole");
        e.free(PAGE, 2 * PAGE);
        e.free(a, 1);
        e.free(c, PAGE + 1);
        assert_eq!(e.available(), 16 * PAGE);
        assert_eq!(e.try_alloc(16 * PAGE), Some(0), "everything merged back into one extent");
    }

    #[tokio::test]
    async fn waits_for_space_and_refuses_impossible_sizes() {
        let e = Arc::new(Extents::new(4 * PAGE));
        assert_eq!(e.alloc(5 * PAGE).await, None);
        let a = e.alloc(3 * PAGE).await.unwrap();
        let e2 = e.clone();
        let waiter = tokio::spawn(async move { e2.alloc(2 * PAGE).await });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "must wait while the region is full");
        e.free(a, 3 * PAGE);
        assert_eq!(waiter.await.unwrap(), Some(0));
    }
}
