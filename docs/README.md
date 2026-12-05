# owfs docs

Kept in the repo so they change with the code.

## Using owfs

| Doc | What's in it |
|---|---|
| [user-guide.md](user-guide.md) | Install, Proxmox, ublk devices, failure domains, tenants, TLS, HA metadata, upgrades, building with Nix, CI |
| [small-clusters.md](small-clusters.md) | 2 servers + witness, 3 servers: layouts that survive a server, setup, what each failure does |
| [monitoring.md](monitoring.md) | Metrics endpoints and names, the event log, alert rules |
| [proxmox-validation.md](proxmox-validation.md) | The real Proxmox VE 9 test matrix and how to run it |
| [hardware.md](hardware.md) | The development NVMe server and its network |

## How it works

| Doc | What's in it |
|---|---|
| [architecture.md](architecture.md) | Components, read and write paths, metadata, healing |
| [durability.md](durability.md) | What an acknowledged write promises, every failure the tests inject, open and fixed bugs |
| [on-disk-formats.md](on-disk-formats.md) | Every persisted and wire format, versions, compatibility rules, cluster feature levels |
| [decisions.md](decisions.md) | Why things are the way they are (dated decision log) |

## Measurements and testing

| Doc | What's in it |
|---|---|
| [benchmarks.md](benchmarks.md) | Measured numbers, how they were taken, and their caveats |
| [testing.md](testing.md) | Test suites, what each end-to-end script proves, how to run them, CI |
| [perf-plan.md](perf-plan.md) | Toward line rate: ceilings, current numbers (CPU-s/GiB), open work |

## Subsystem designs

| Doc | Subsystem |
|---|---|
| [design-4k-placement.md](design-4k-placement.md) | 4 KiB redirect-on-write placement: chunk store v3, segment-log volumes, cleaner |
| [design-wide-stripes.md](design-wide-stripes.md) | Wide layouts (up to 16+4) and per-file / per-filesystem layouts |
| [design-metashard.md](design-metashard.md) | Metadata at scale: Raft membership changes, sharding, cross-shard transactions |
| [design-fencing.md](design-fencing.md) | Fencing stale writers with lease generations |
| [design-drain-fsck.md](design-drain-fsck.md) | Adding, draining and removing chunk servers online; the offline `owfs-fsck` |
| [design-drive-health.md](design-drive-health.md) | Drive identity, SMART and error logs, slow-drive detection, auto-eject, locate LEDs |
| [design-posixfs.md](design-posixfs.md) | The POSIX filesystem: metadata, locks, open files, file data on segment logs |
| [design-kernel-client.md](design-kernel-client.md) | Options for a faster file client than FUSE |
| [design-gateways.md](design-gateways.md) | NFS, SMB and S3 gateways |
| [design-csi.md](design-csi.md) | The Kubernetes CSI driver |
| [design-tenancy.md](design-tenancy.md) | Filesystems, quotas, tenants and tenant isolation |
| [design-security.md](design-security.md) | TLS between nodes, encryption at rest, key management |
| [design-tiering.md](design-tiering.md) | Tiering cold data to object storage, snapshot backups |
| [design-reduce.md](design-reduce.md) | Compression and deduplication for segment volumes |
| [design-rdma.md](design-rdma.md) | RDMA (RoCE v2) transport for the data protocol |
| [design-afxdp.md](design-afxdp.md) | AF_XDP and DPDK transports for links without RDMA |
| [design-spdk.md](design-spdk.md) | The SPDK userspace NVMe backend |
| [design-chaos.md](design-chaos.md) | Fault injection, Jepsen-style tests, power-loss tests |
| [design-observability.md](design-observability.md) | Metrics crate, event log and web UI design |

## Background

| Doc | What's in it |
|---|---|
| [weka-research.md](weka-research.md) | What is publicly known about how WEKA works, with sources |
| [weka-gap.md](weka-gap.md) | What WEKA has that owfs doesn't yet, by area |
| [roadmap.md](roadmap.md) | Gap analysis, what's done, what's next |
| [worklog.md](worklog.md) | Dated log of what was built and what broke |

**Keeping these current.** A change that adds a feature, changes a format, or
makes a design choice updates the matching doc in the same commit: the design
doc's status, a decisions entry, a format version or feature level, a worklog line.
