# owfs docs

Project notes, kept in the repo so they change with the code.

| Doc | What's in it |
|---|---|
| [weka-gap.md](weka-gap.md) | What WEKA has that owfs doesn't yet, by area, and why each gap matters |
| [perf-plan.md](perf-plan.md) | Toward line rate: ceilings, current numbers (CPU-s/GiB), who's doing what |
| [roadmap.md](roadmap.md) | Gap analysis against WEKA, what's done, what's next, in priority order |
| [design-4k-placement.md](design-4k-placement.md) | Proposed: 4 KiB redirect-on-write placement (chunk store v3, volume segment log, cleaner) |
| [small-clusters.md](small-clusters.md) | 2 servers + witness, 3 servers: layouts that survive a server, setup, what each failure does |
| [design-spdk.md](design-spdk.md) | Proposed: SPDK userspace NVMe backend behind the I/O engine, expected gains, testing without the cluster's drives |
| [design-rdma.md](design-rdma.md) | RDMA (RoCE v2) transport for the data protocol: design and as built |
| [design-drain-fsck.md](design-drain-fsck.md) | Adding, draining and removing chunk servers online; the offline `owfs-fsck` |
| [design-afxdp.md](design-afxdp.md) | Proposed: AF_XDP transport (then DPDK) for links without RDMA |
| [architecture.md](architecture.md) | How owfs works: components, write/read paths, metadata, healing |
| [on-disk-formats.md](on-disk-formats.md) | Every persisted and wire format, versions, and the compatibility rules |
| [decisions.md](decisions.md) | Why things are the way they are (dated decision log) |
| [benchmarks.md](benchmarks.md) | Measured numbers, how they were taken, and their caveats |
| [monitoring.md](monitoring.md) | Metrics endpoints and names, the event log, alert rules, the web UI |
| [design-observability.md](design-observability.md) | Metrics crate API and conventions, event log and UI design |
| [testing.md](testing.md) | Test suites, what each end-to-end script proves, how to run them |
| [hardware.md](hardware.md) | The target NVMe server and Proxmox network, and the deployment plan for it |
| [weka-research.md](weka-research.md) | What is publicly known about how WEKA works, with sources |
| [worklog.md](worklog.md) | Dated log of what was built and what broke |

**Keeping these current.** Any change that adds a feature, changes a format,
or makes a design choice updates the matching doc in the same commit:
roadmap status, a decisions entry, a format version bump, a worklog line.
