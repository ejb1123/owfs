# Gap analysis: owfs vs WEKA

Written 2026-12-03. Item status is tracked in [roadmap.md](roadmap.md); this
page explains *what* each gap is and *why* it matters.

Short version: the core is in place. Matching WEKA feature for feature is a
multi-year list. For the first goal (Proxmox block storage on one NVMe server,
then a cluster) it's much shorter.

## What we already have

- Placement and erasure coding: Reed-Solomon, copy-on-write stripes, snapshots and clones.
- Raw-device chunk store using io_uring.
- Binary data protocol.
- Metadata on Raft, with failover and compaction.
- Self-healing: repair, rebalance and scrub.
- Per-volume write-ahead log.
- Block devices over NBD, a FUSE mount, the Proxmox plugin, packaging, and token auth.

## What's left, by area

### 1. Data path (performance)

| WEKA has | owfs today | Work |
|---|---|---|
| SPDK userspace NVMe driver, polling on dedicated cores | io_uring through the kernel; SPDK backend built (feature `spdk`, `--device spdk:…`), tested on NVMe/TCP | measure on a real drive, core pinning, DMA arena (no bounce copy) |
| DPDK / RDMA networking | TCP | RDMA (RoCE v2) transport for the wire protocol; fits the ConnectX-5s |
| Writes placed in 4 KiB blocks, no read-modify-write | Whole-stripe copy-on-write (64 KiB slots) | Block allocator, a block map per file, garbage collection of dead blocks |
| Kernel client (`wekafs`) | FUSE (concurrent, POSIX: see design-posixfs.md) and NBD | A kernel module is a big job. A `ublk` block device (Linux 6.0+) is the practical step up from NBD for Proxmox |

### 2. Metadata at scale

- **Split metadata across many Raft groups.** WEKA uses thousands of shards.
  *(Done: groups hosted per server, 4096 buckets per filesystem moved
  between groups, clients route by key. Bucket placement is manual so far.)*
- **Raft membership changes**, so metadata servers can be added or removed online. *(Done.)*
- **Rename across shards.** Once metadata is split, a rename touches two
  shards, so it needs a distributed transaction. *(Done: 2PC, root group coordinates.)*

### 3. Data protection and layout

- **Failure domains** (drive, server, rack), so a stripe never puts two shards
  in the same domain. *(Done.)*
- **Wider stripes**, configurable per filesystem: 16+2 and 16+4. *(Per volume: done, `--ec 16+2`; per filesystem comes with multiple filesystems. See [design-wide-stripes.md](design-wide-stripes.md).)*
- **Rebuild priority.** Repair stripes that have lost two shards before those
  that have lost one. *(Done: most-lost first, stripes and segment epochs.)*
- **End-to-end checksums from the client.** Today: CRC per chunk, computed on
  the chunk server.

### 4. Features WEKA sells on

- **Tiering to S3** (cold data goes to object storage) and snapshot-to-object
  for backup and disaster recovery. A big one. *(In progress: see
  [design-tiering.md](design-tiering.md).)*
- **Protocol front ends:** NFS v3/v4, SMB and S3 *(in progress: [design-gateways.md](design-gateways.md))*. Plus full POSIX semantics:
  locks, xattrs, ACLs and `mmap` consistency.
- ~~**Multiple filesystems** with tenant isolation, quotas, and encryption at
  rest (keys from a key server).~~ Done ([design](design-tenancy.md)):
  filesystems with their own namespace, layout and quota; tenants with
  scoped tokens; every metadata route isolated (tenants reach only listed
  routes); chunk servers accept tenant capabilities limited to the
  tenant's filesystems. Encryption at rest: per-volume keys in the client
  ([design](design-security.md)), wrapped by per-filesystem keys, with
  the master key only in the KMS (W9).
- **TLS** between all nodes: in progress (rustls mTLS with a cluster CA;
  kernel TLS on the data path; `owfsctl tls`).
- ~~**Kubernetes CSI driver.**~~ Done (`csi.owfs.io`, design-csi.md).
  capabilities (data path), encryption at rest (security).
- **TLS** between all nodes.
- ~~**Kubernetes CSI driver.**~~ Done: `csi.owfs.io` ([design](design-csi.md)), csi-sanity clean, k3s end to end on ublk and NBD.

### 5. Operations

- **On-disk format versioning and migration.** The main blocker for real data:
  every format change so far meant a reformat. *(Done: see on-disk-formats.md.)*
- Rolling upgrades, adding and removing drives online. *(Drives: done, `owfsctl node add|drain|remove`; see design-drain-fsck.md.)*
- Metrics (Prometheus), alerts, an event log, and a web UI. *(Done: see monitoring.md.)*
- An offline `fsck` *(done: `owfs-fsck`)*, plus fault-injection and Jepsen-style testing.

## Recommended order for the first deployment

1. Commit to git. *(Done: `d61f3cc`.)*
2. On-disk format versioning, so data survives upgrades. *(Done.)*
   ublk client *(done)*: see benchmarks.md.
3. Failure domains. On one server each drive is its own domain; this matters
   once a second server is added. *(Done.)*
4. Validate on the NVMe server: real numbers, plus the Proxmox plugin against real VMs.
5. RDMA transport and a `ublk` client: the two biggest speedups for VM disks on 100 GbE.
6. 4 KiB placement, then SPDK.
7. Multi-Raft metadata, S3 tiering, NFS/SMB, only once past a few nodes or
   when file sharing is needed.

## Why these three matter most for speed

- WEKA's speed comes from three things together: no kernel on the data path
  (SPDK and DPDK), 4 KiB placement (no read-modify-write), and metadata spread
  across every node. owfs has the structure for all three, but each has only
  one implementation so far: io_uring, whole stripes, one Raft group.
- For Proxmox the client side matters as much as the cluster. NBD sends every
  I/O through a socket and userspace. `ublk` uses io_uring between the kernel
  and the owfs process, cutting per-I/O overhead without a kernel module.
