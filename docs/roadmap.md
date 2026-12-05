# Roadmap

Status: `done` · `wip` · `next` · `later`. Order within "Open" is priority
for the first deployment (one NVMe server feeding Proxmox, then a cluster).
The reasoning behind each open item is in [weka-gap.md](weka-gap.md).

## Done

| Area | Feature | Notes |
|---|---|---|
| Data | Reed-Solomon erasure coding (default 4+2, also 3+2 etc.) | `owfs-ec` |
| Data | Rendezvous placement, per-stripe placement stored in metadata | `owfs-core::placement` |
| Data | Copy-on-write versioned stripes, atomic commit | a failed write can't corrupt old data |
| Data | Raw-device chunk store, no filesystem, O_DIRECT, crash-safe | `owfs-chunkserver::store` |
| Data | I/O engine: io_uring + thread pool, group commit, polling | `owfs-blockio::ioq` |
| Data | Binary pipelined data protocol (`OWD1`) | `owfs-wire` |
| Data | Stripe cache, parallel fetch, write-back | `owfs-client::cache` |
| Data | Per-volume write-ahead log (3 copies, 2-of-3 quorum) | fast synced small writes |
| Metadata | Deterministic state machine + journal on a raw device | `owfs-meta::fs`, `journal` |
| Metadata | Raft (elections, leader leases, read safety) | 3 or 5 servers |
| Metadata | Log compaction + InstallSnapshot | `--compact-after` |
| Healing | Health (up/down/out), rebuild, rebalance, scrub | `owfs-manager` |
| Features | Snapshots, rollback, linked clones (refcounted stripes) | |
| Features | Cluster-wide write leases with handover | live migration |
| Clients | NBD server (QEMU + kernel), FUSE mount (Linux) | |
| Clients | ublk block devices: `owfs-ublk map/unmap/list`; Proxmox `owfs-attach ublk` | Linux 6.0+, `ublk_drv` |
| Clients | Proxmox storage plugin (API 10–12) | tested with stand-in PVE modules |
| Ops | `.deb` packages, systemd units, single-node setup script | |
| Security | Cluster token auth on every API; TLS 1.3 mTLS between nodes (kernel TLS on the data path) and per-volume encryption at rest: in progress (branch security, docs/design-security.md) | `OWFS_TLS`, `OWFS_KMS` |
| Ops | Versioned formats: feature masks, cluster feature level, protocol negotiation | `owfsctl cluster level/upgrade` |
| Data | Failure domains: per-node domain label, domain-spread placement, repair and rebalance | `owfsctl node domain` (cluster level 2) |

## Open

| # | Status | Area | Item | Why |
|---|---|---|---|---|
| 1 | done | Ops | Git repository | first commit `d61f3cc` |
| 2 | done | Ops | On-disk format versioning, feature flags, cluster feature level, wire version negotiation | see [on-disk-formats.md](on-disk-formats.md) |
| 3 | done | Data | Failure domains (drive / server / rack) | placement spreads, manager re-spreads, `owfsctl health` reports exposure |
| 4 | next | Validation | Run on the NVMe server: real numbers, real Proxmox | everything so far ran in a VM on RAM-backed files |
| 5 | done | Data | RDMA (RoCE v2) transport for the wire protocol ([design](design-rdma.md)) | ConnectX-5. Transport alone: ~12 GiB/s (line rate) vs 4.6–7.4 on TCP, 1.5–4.5× less CPU per GiB for large I/O (client and server); full stack (ublk, segments): +20–46% throughput, −7 to −35% CPU per GiB. Next: registered memory through the cache/store, SRQ, a second host |
| 6 | done | Clients | `ublk` block device (`owfs-ublk`) | 2× sequential read, 5× sequential write vs kernel NBD |
| 7 | wip | Data | 4 KiB redirect-on-write placement + allocator + GC ([design](design-4k-placement.md)) | **P1 done** (chunk store v3, range reads); **P2 steps 4–5 done** (segment log, epochs, block map, checkpoints + replay; `--layout segments`, opt-in); manager repair of sealed epochs, epoch sealing, degraded epochs and a v1 cleaner done; snapshots + rollback on maps done; epoch rebalance done; linked clones of segment volumes done (cluster level 4); next: cost-benefit cleaning, flattening clones; P3 files |
| 7a | done | Data | Partial-chunk reads (GET_RANGE, wire v2) | small reads fetch only their 4 KiB blocks, verified end to end |
| 8 | in progress (K2) | Data | SPDK userspace NVMe backend, core pinning | remove the kernel from the drive path. Backend built (`owfs-spdk`, feature `spdk`, `--device spdk:…`), chunk store suite green on NVMe/TCP; benchmarks and a real drive next (docs/design-spdk.md) |
| 9 | in progress | Security | TLS between nodes, encryption at rest, key management | docs/design-security.md |
| 10 | wip | Data | Wider stripes (16+2, 16+4), per-filesystem layout ([design](design-wide-stripes.md)) | capacity efficiency at scale. **Per-file layouts done** (`owfsctl volume create --ec 16+2`, cluster level `LEVEL_FILE_LAYOUT`): stripes and segment volumes, degraded and partial reads (degraded small reads move only their rows), snapshots/clones, domain-aware placement, tested on 18-24 chunk servers; next: manager repair per file (with resil), EC numbers, per-filesystem default (tenancy) |
| 11 | done | Healing | Rebuild priority (2-lost before 1-lost) | shortens the window of risk. Repair orders stripes and segment epochs by shards lost (per segment for holes), runs `--repair-parallel` at a time, throttled by `--rebuild-mib-s`; newest epochs under the write lease, at once when below the write quorum (benchmarks.md, "Rebuild, degraded reads") |
| 12 | done | Metadata | Raft membership changes (add/remove servers online) | learners, one voter at a time, leadership transfer; `owfsctl meta add/remove/transfer` (level 16) |
| 13 | done | Metadata | Metadata sharded over many Raft groups | groups per server, 4096 buckets per filesystem moved between groups by the root, clients route by key (level 17); design-metashard.md |
| 14 | done | Metadata | Cross-shard rename (distributed transaction) | 2PC with the root group as coordinator: rename, unlink, rmdir, mkdir, clone across groups |
| 15 | done | Features | S3 tiering, snapshot-to-object ([design](design-tiering.md)) | cold data and backup/DR. S3 client (SigV4), cluster level 12 ops, copy/release/rehydrate (sealed epochs; stripes in 1 MiB units packed into ≤ 64 MiB objects), 1 MiB read pieces with prefetch and cache, mover daemon `owfs-tier` (heat from chunk servers, early eviction above an SSD mark, compaction, GC), `owfsctl tier`, `owfsctl backup push/restore/mount/list/verify/prune` (full + incremental; mount a push in place in any cluster; encrypted volumes sealed). Not yet: tested against the in-process S3 server and owfs-s3d only (no AWS/MinIO run), no tiered-read benchmark |
| 16 | wip | Clients | NFS v3/v4, SMB, S3 front ends ([design](design-gateways.md)); full POSIX (locks, xattrs, ACLs) ([design](design-posixfs.md)) | POSIX metadata (owners, symlinks, special files, hard links, xattrs, POSIX ACLs, rename flags, stable readdir cookies), cluster-wide byte-range/flock locks with sessions and failover grace, open-unlinked files, `owfs-posix` library shared by FUSE and the gateways, concurrent FUSE (cluster level `LEVEL_POSIX`). Next: pjdfstest/xfstests through FUSE, files on segment logs (P3), FUSE writeback cache. Gateways (done): `owfs-nfsd` (NFSv3 + NLM, NFSv4.1/4.2), `owfs-s3d` (S3), Samba + `vfs_owfs` (SMB 2/3) on owfs-posix: Linux kernel NFS and CIFS clients, smbclient and boto3 pass on a 4+2 cluster (`scripts/gateway/cluster-e2e.sh`); systemd units and deb contents (`owfs-nfsd.service`, `owfs-s3d.service`, libowfs_gw). Next: gateway HA (VIPs), performance |
| 17 | done | Features | Multiple filesystems, quotas, tenants, encryption at rest | filesystems (own namespace, inode range, default layout), quotas (provisioned bytes + inodes, per fs and tenant, EDQUOT), tenants with scoped tokens, isolation on every metadata route (fail closed: `TENANT_ROUTES`) and on the data path (chunk server capabilities over TCP, RDMA and owx), filesystem keys between the KMS master key and volume keys (W9): [design](design-tenancy.md); per-volume encryption: security ([design](design-security.md)) |
| 18 | later | Ops | Prometheus metrics, alerts, event log, web UI | **Done** (observe branch): `/metrics` on every daemon (`owfs-metrics` crate), event log at `LEVEL_EVENTS`, `packaging/prometheus/owfs-alerts.yml`, UI on owfs-manager `--http`. See monitoring.md |
| 19 | wip | Ops | Rolling upgrades (uses #2), online drive add/remove | rolling restarts are invisible to clients (writes and leases wait up to 60 s; deploy restarts metadata servers one at a time); drives: `owfsctl node add` (probed), `node drain`/`remove` (manager copies everything off while it's readable; [design](design-drain-fsck.md)) |
| 20 | wip | Testing | Offline `fsck`, fault injection, Jepsen-style tests | `owfs-fsck`: journals + chunk stores offline, safe `--repair`, `owfsctl fsck mark-lost` ([design](design-drain-fsck.md)); fault injection/Jepsen: chaos agent |
| 21 | done | Clients | Kubernetes CSI driver `csi.owfs.io` ([design](design-csi.md)) | `crates/owfs-csi` + `deploy/csi`: dynamic provisioning, ext4/xfs and raw block, attach records, online expansion, snapshots, clones, topology; ublk (or NBD) device servers as host systemd units. csi-sanity v5.3.1: 76/76 run specs pass; k3s two-node e2e (`scripts/csi-vm.sh`) green on ublk and NBD (NBD devices grow live through the ioctl interface) |
| 22 | done | Clients | Online resize of attached disks | ublk grows live (UPDATE_SIZE, SIGHUP to re-check at once); QEMU's NBD client can't, so online resize needs `owfs-attach ublk`. Validated on real Proxmox |
| 23 | wip | Data | Data reduction on segment volumes: lz4/zstd compression, zero blocks, dedup ([design](design-reduce.md)) | per-volume `owfsctl volume reduce`; level `LEVEL_REDUCE`; also adds per-block integrity tags to segment summaries |

## Known limits today

- Chunk store slot table is held in RAM: about 1/1024 of capacity with 64 KiB
  slots. Fine for testing, too much for large drives; the 4 KiB allocator (#7)
  replaces it.
- Metadata starts as one Raft group; spreading it needs `owfsctl meta group-create` and `meta move` (no automatic rebalancing of buckets yet).
- TLS and encryption at rest are in progress (docs/design-security.md); until
  they land, keep the storage network private. RDMA is never encrypted by
  the transport.
