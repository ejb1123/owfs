# owfs

owfs is an open-source distributed storage system written in Rust. It pools
NVMe drives across servers into erasure-coded block volumes and a POSIX
filesystem, with Raft-replicated metadata. The design follows what WEKA has
described publicly about its architecture: 4 KiB redirect-on-write data
placement, erasure coding computed by the client, and acknowledgement from
stable storage with no write cache on the servers.

It serves Proxmox VE (a native storage plugin), Kubernetes (a CSI driver),
Linux hosts (`/dev/ublkbN` block devices or NBD), and files over FUSE, NFS,
SMB and S3.

## Status

owfs is pre-1.0. Every change runs a test suite of about 580 tests, including
fault-injection suites: Jepsen-style histories checked under node kills,
network partitions and writer crashes, k+1 acknowledgement tests, power-loss
replay and drive ejection under load. The Proxmox plugin passes a
78-case matrix on real Proxmox VE 9 nodes. So far it has been tested on one
NVMe server running a 5-node cluster and on nested Proxmox nodes, not yet on
a multi-server deployment. Don't put data on it that you can't afford to lose.

On-disk and wire formats are versioned. Features that change a format are
switched on with a cluster feature level once every server runs a release
that knows it (`owfsctl cluster upgrade`), so mixed releases interoperate
during a rolling upgrade.

## Features

**Data protection**
- Erasure coding from 1+1 up to 16+4, chosen per volume or per filesystem.
- Failure domains (server, rack): `owfsctl health` reports whether every
  stripe survives losing a whole domain.
- Background rebuild, most-degraded data first; rebalance; scrub with
  per-4 KiB checksums checked on every read.
- Drive health: SMART and error logs, slow-drive detection against peers,
  optional automatic ejection of faulty drives, locate LEDs.
- Small clusters: 2 servers plus a witness, or 3 servers
  ([small-clusters.md](docs/small-clusters.md)).

**Volumes**
- Two layouts: stripe volumes (large I/O, write-ahead log for synced writes)
  and segment-log volumes (4 KiB redirect-on-write, no read-modify-write).
- Snapshots, rollback to any snapshot, templates and linked clones, all
  metadata-only (no data copied).
- Online resize, cluster-wide write leases with fencing (one writer per
  volume, live migration by lease handover).
- Compression and deduplication on segment volumes.

**Files**
- POSIX filesystem over FUSE: hard links, symlinks, special files, xattrs,
  POSIX ACLs, byte-range and flock locks, open-unlinked files. pjdfstest
  passes 8798 of 8798.
- NFS and S3 gateways, and a Samba VFS module.

**Operations**
- Metadata on 3 or 5 Raft servers, sharded into groups; servers can be
  added and removed online.
- Tenants, filesystems and quotas, with tenant tokens that only reach their
  own data.
- TLS between all nodes; encryption at rest per volume or per filesystem.
- Tiering of cold data and snapshot backups to S3.
- Prometheus metrics on every daemon, alert rules, and a cluster event log.
- Transports: TCP and RDMA (RoCE v2).

## How it works

```
QEMU / Proxmox ──NBD──▶ owfs-nbd ─┐
/dev/ublkbN ──io_uring──▶ owfs-ublk ┤        ┌▶ owfs-chunkserver (one per drive, raw device)
FUSE / NFS / S3 ──▶ owfs-posix ─────┼─ client ┼▶ owfs-chunkserver
                                     │  (EC)   └▶ ...
                                     └──▶ owfs-meta (Raft) ◀── owfs-manager (heal, scrub)
```

The client computes the erasure code and writes the shards to the chunk
servers in parallel; a write is acknowledged once it is on at least k+1
shards, from which it is always recoverable, and the remaining shards finish
in the background. Chunk servers own raw NVMe devices with their own on-disk
format (no filesystem underneath). Metadata is a deterministic state machine
replicated with Raft. The manager detects failed nodes and rebuilds,
rebalances and scrubs.

The exact guarantees, including what an acknowledgement promises and which
failure each test injects, are in [durability.md](docs/durability.md).
[architecture.md](docs/architecture.md) covers the read and write paths.

## Getting started

**One server with several NVMe drives** (Debian, Ubuntu or Proxmox):

```sh
cargo build --release && packaging/build-deb.sh
sudo apt install ./target/debian/owfs-storage_*.deb
sudo owfs-setup-single-node --drives "/dev/nvme1n1 /dev/nvme2n1 /dev/nvme3n1 /dev/nvme4n1 /dev/nvme5n1" \
  --address 10.0.0.5                # prints the plan; add --apply to do it (it formats the drives)
sudo owfsctl status
sudo owfsctl volume create disk0 --size 100G
sudo owfs-ublk map disk0            # prints /dev/ublkbN
```

**Proxmox VE:** install `owfs-storage` on every node and
`libpve-storage-owfs-perl` on the Proxmox nodes, then add an `owfs` entry to
`/etc/pve/storage.cfg`. Configuration, attach modes (NBD or ublk) and the
supported storage API are in the [user guide](docs/user-guide.md#proxmox-ve).

**Kubernetes:** manifests and the driver image are in
[`deploy/csi/`](deploy/csi/) ([design-csi.md](docs/design-csi.md)).

**From source, for development:**

```sh
cargo test                                            # unit and integration tests
cargo run -p owfs-chunkserver -- --device ./nvme0.img --create-size 1G   # an image file stands in for a drive
nix develop                                           # optional: pinned toolchain and tools
```

The servers need Linux (io_uring, ublk, FUSE); macOS can build and run the
unit tests. The [user guide](docs/user-guide.md) covers multi-server setup,
highly available metadata, failure domains, tenants, TLS and upgrades.

## Documentation

- [User guide](docs/user-guide.md): install, configure and operate.
- [Architecture](docs/architecture.md) and [durability guarantees](docs/durability.md).
- [Benchmarks](docs/benchmarks.md): measured numbers and how they were taken.
- [Testing](docs/testing.md): every suite and end-to-end script.
- [On-disk and wire formats](docs/on-disk-formats.md), [decisions](docs/decisions.md).
- Design documents for each subsystem: see the [docs index](docs/README.md).

## Contributing

Bug reports, test results on your hardware and pull requests are welcome; see
[CONTRIBUTING.md](CONTRIBUTING.md). Report security problems privately as
described in [SECURITY.md](SECURITY.md).

## License

owfs is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)), or
- MIT license ([LICENSE-MIT](LICENSE-MIT)),

at your option. Unless you explicitly state otherwise, any contribution
intentionally submitted for inclusion in owfs, as defined in the Apache-2.0
license, is dual-licensed as above, without additional terms or conditions.

The Samba VFS module in `samba/` is a separate work under the GPL version 3
or later, Samba's license, and is not part of the owfs packages.

owfs is an independent project. It is not affiliated with or endorsed by
WEKA (WekaIO); "WEKA" is used only to describe the kind of system this is.
