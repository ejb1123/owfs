//! Rate limiting for background data movement (rebuild, rebalance): a
//! shared budget of bytes per second so healing doesn't starve clients.

use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Token bucket in "virtual time": each `take(n)` reserves the next `n /
/// rate` seconds of the budget and sleeps until its reservation starts.
/// Idle time accrues up to `burst` of credit. Cheap to share (`Arc`).
#[derive(Debug)]
pub struct Pacer {
    /// Bytes per second; 0 = unlimited.
    rate: u64,
    burst: Duration,
    next: Mutex<Instant>,
}

impl Pacer {
    pub fn new(bytes_per_sec: u64) -> Self {
        Self { rate: bytes_per_sec, burst: Duration::from_millis(100), next: Mutex::new(Instant::now()) }
    }

    pub fn unlimited() -> Self {
        Self::new(0)
    }

    pub fn rate(&self) -> u64 {
        self.rate
    }

    /// Wait until `bytes` more may move.
    pub async fn take(&self, bytes: u64) {
        if self.rate == 0 {
            return;
        }
        let start = {
            let mut next = self.next.lock().unwrap();
            let now = Instant::now();
            let start = (*next).max(now.checked_sub(self.burst).unwrap_or(now));
            *next = start + Duration::from_secs_f64(bytes as f64 / self.rate as f64);
            start
        };
        let now = Instant::now();
        if start > now {
            tokio::time::sleep(start - now).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn limits_the_rate_after_a_burst() {
        let p = Pacer::new(10 << 20); // 10 MiB/s
        let t = Instant::now();
        for _ in 0..30 {
            p.take(64 << 10).await; // 30 x 64 KiB = 1.875 MiB
        }
        let el = t.elapsed().as_secs_f64();
        // 1.875 MiB at 10 MiB/s = 0.1875 s, minus up to 0.1 s of burst credit
        // (none here: the pacer is new, so no idle time has accrued).
        assert!(el > 0.15 && el < 0.5, "{el}");
        let u = Pacer::unlimited();
        let t = Instant::now();
        for _ in 0..1000 {
            u.take(1 << 30).await;
        }
        assert!(t.elapsed() < Duration::from_millis(50));
    }
}
