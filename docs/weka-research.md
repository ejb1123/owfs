# What we know about how WEKA works

Public sources only. Where something isn't stated anywhere, it says so.

## Sources

- WEKA NeuralMesh architecture paper (2025).
- US patent 11301433 (Weka.IO), on distributed data storage.
- Storage Field Day presentations (YouTube).
- WEKA architecture whitepaper (2023): fetch returned 403, not read.

## Findings

| Topic | What WEKA does | owfs today |
|---|---|---|
| Write layout | Redirect-on-write at 4 KiB granularity; no read-modify-write of stripes | Whole-stripe copy-on-write, WAL for synced small writes |
| Protection | Distributed erasure coding, wide stripes (up to 16+4) | Reed-Solomon, 4+2 default |
| Metadata | Spread over "buckets" (virtual metadata servers), each a shard, in groups of ~5 nodes; many thousands of shards | One Raft group |
| Metadata durability | Per-bucket journal with periodic checkpoints | Journal with compaction snapshots |
| Rebuild | Only rebuilds data actually lost, spread across the whole cluster | Rebuild per missing shard via manager |
| Network | DPDK (and RDMA), userspace | TCP |
| CPU | Dedicated cores, polling, own scheduler | Tokio, optional spin polling |
| Drives | Userspace NVMe (SPDK-like) | io_uring |
| Client | Kernel module (`wekafs`) | FUSE, NBD |

## Unknown

- Exactly when a write is acknowledged (which replicas/parity must be durable)
  is not stated in any source found. owfs acknowledges synced writes at 2 of
  3 WAL copies, and buffered writes at stripe commit in metadata.
