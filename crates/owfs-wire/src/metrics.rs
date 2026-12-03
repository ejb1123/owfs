//! Process-wide wire/RDMA metrics in `owfs_metrics::global()`.

/// Process-wide RDMA counters (`owfs_wire::rdma::STATS`) as `owfs_rdma_*`.
pub fn register() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        owfs_metrics::global()
            .collect(|o| {
                let s = crate::rdma::stats();
                for (k, v) in s.fields() {
                    let (name, help, gauge) = match k {
                        "conns_open" => ("owfs_rdma_connections", "Open RDMA connections", true),
                        "conns_total" => ("owfs_rdma_connections_total", "RDMA connections established", false),
                        "connect_failures" => ("owfs_rdma_connect_failures_total", "RDMA connection attempts that failed", false),
                        "requests" => ("owfs_rdma_requests_total", "Requests carried over RDMA", false),
                        "bytes_read" => ("owfs_rdma_read_bytes_total", "Payload bytes read over RDMA", false),
                        "bytes_written" => ("owfs_rdma_written_bytes_total", "Payload bytes written over RDMA", false),
                        "pool_bytes" => ("owfs_rdma_pool_bytes", "Registered RDMA buffer pool bytes", true),
                        "pool_in_use" => ("owfs_rdma_pool_in_use_bytes", "Registered RDMA buffer bytes in use", true),
                        "tcp_fallbacks" => ("owfs_rdma_tcp_fallbacks_total", "Connections that fell back from RDMA to TCP", false),
                        _ => continue,
                    };
                    if gauge {
                        o.gauge(name, help, &[], v as f64);
                    } else {
                        o.counter(name, help, &[], v);
                    }
                }
            })
            .forever();
    });
}

