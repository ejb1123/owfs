//! Process-wide client metrics in `owfs_metrics::global()` (owfs-nbd,
//! owfs-ublk, owfs-fuse, the manager). Call [`register`] once at start-up.

use owfs_metrics::Counter;

/// Stripe cache: reads served from clean cached stripes.
pub static STRIPE_CACHE_HITS: Counter = Counter::new();
/// Stripe cache: reads that had to fetch shards from chunk servers.
pub static STRIPE_CACHE_MISSES: Counter = Counter::new();

/// Register the client series (idempotent).
pub fn register() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let g = owfs_metrics::global();
        let help = "Stripe cache lookups by result (clean cached stripe vs. fetched from chunk servers)";
        g.counter("owfs_client_stripe_cache_lookups_total", help, &[("result", "hit")], &STRIPE_CACHE_HITS);
        g.counter("owfs_client_stripe_cache_lookups_total", help, &[("result", "miss")], &STRIPE_CACHE_MISSES);
        owfs_wire::metrics::register();
    });
}
