# owfs (working name)

An open-source, WEKA-inspired distributed filesystem in Rust: distributed
erasure coding, sharded metadata, NVMe-first data path.

Design notes, roadmap, formats, benchmarks and decisions live in [`docs/`](docs/README.md).

## Layout

| Crate | Purpose |
|---|---|
| `owfs-auth` | Cluster token authentication for every API (`/etc/owfs/token`) |
| `owfs-wire` | Binary data protocol: pipelined, multiplexed shard I/O over persistent connections |
| `owfs-blockio` | Raw block devices (O_DIRECT), SQ/CQ I/O engine: io_uring + portable backends, group commit |
| `owfs-core` | IDs, stripe layout (N+P), stripe placement |
| `owfs-ec` | Reed-Solomon encode/decode of a stripe |
| `owfs-chunkserver` | Per-node daemon: owns a raw block device (no filesystem), serves chunks over HTTP |
| `owfs-client` | Write/read files as EC stripes across chunk servers; metadata client |
| `owfs-meta` | Metadata service: deterministic state machine, journaled on a raw device, replicated with Raft |
| `owfs-fuse` | POSIX mount (Linux) with stripe-aligned write-back buffering |
| `owfs-manager` | Health checks (up/down/out), shard rebuild, rebalance, scrub (checksums, missing shards, orphans) |
| `owfs-volume` | Block volumes: `owfs-nbd` (NBD server for QEMU / `/dev/nbdX`) and `owfsctl` (CLI) |
| `proxmox/` | Proxmox VE storage plugin (`PVE::Storage::Custom::OwfsPlugin`) |

## Roadmap

1. **Data path primitives** (done): layout, EC, placement
2. **Chunk server** (done): own on-disk format on raw devices, O_DIRECT, crash-safe without a filesystem
3. **Metadata service** (done): journal on raw device, exact replay; sharding across nodes next
4. **Client library** (done): write = stripe → encode → place → fan out
5. **FUSE mount** (done, Linux): cp/mv/rm/truncate/sparse files, survives metadata crash + 2 node failures
5b. **Copy-on-write stripes** (done): versioned stripes, atomic commits; a failed write can't corrupt data
5c. **Cluster map** (done): per-stripe placements in metadata, node registry (up/down/out), writes route around dead nodes
6. **Rebuild / rebalance / scrub** (done): `owfs-manager`; conditional moves never clobber concurrent writes
6b. **Block volumes** (done): sparse EC volumes over NBD (QEMU-native + kernel); ublk for faster host-side devices later
6c. **Proxmox storage plugin** (done, validated with stand-in PVE modules + real QEMU tools; needs a run on real Proxmox)
6d. **Snapshots, templates, linked clones** (done): copy-on-write, refcounted stripes; instant
6e. **Cluster-wide write leases** (done): one writer per volume, cooperative handover (live migration)
6f. **Packaging** (done): `.deb` packages + systemd units (`packaging/build-deb.sh`)
6g. **Authentication** (done): shared cluster token; TLS later
6h. **Metadata HA** (done): Raft across 3 or 5 metadata servers (`--peer`/`--id`); clients take a comma-separated list
6i. **Binary data path** (done): shard I/O off HTTP (same port, detected per connection); HTTP kept for admin
6j. **Raft log compaction** (done): namespace snapshots + InstallSnapshot for lagging followers
6k. **Write-ahead log for volumes** (done): synced small writes append one record to 3 chunk servers
    (2 must be durable) instead of rewriting stripes; written back later; replayed after a writer crash
6l. Next: 4K-granularity redirect-on-write placement, metadata sharding (many Raft groups), TLS, RDMA
7. **Kernel bypass**: SQ/CQ engine with group commit + polling (done), io_uring backend (done), SPDK (user-space NVMe) next
8. Later: S3 tiering, snapshots, DPDK networking

## Dev

```sh
cargo test
# dev: an image file stands in for a drive
cargo run -p owfs-chunkserver -- --device ./nvme0.img --create-size 1G
# Linux, real drive (destroys its contents):
# owfs-chunkserver --device /dev/nvme0n1 --format --io-backend uring --spin
```

### Linux backends from macOS

io_uring needs a Linux kernel. `scripts/vm.sh` runs the test suite in a Lima VM
with a raw virtual disk at `/dev/vdb`:

```sh
scripts/vm.sh test      # full suite in the VM, both backends, incl. raw /dev/vdb
scripts/vm.sh e2e       # 6 chunk servers + metadata + FUSE mount, crash and failure checks
scripts/vm.sh volumes   # NBD volumes: ext4 on /dev/nbd0, Proxmox plugin + qemu-img/qemu-io
scripts/vm.sh heal      # kill nodes under a running manager: rebuild, then rebalance onto a new node
scripts/vm.sh ha        # 3 metadata servers (Raft): kill leaders under load, catch-up, no split brain
```

## Proxmox VE

On every node: install `owfsctl` and `owfs-nbd` to `/usr/bin`, run
`owfs-nbd --meta http://<meta>:7000` as a service (socket `/run/owfs/nbd.sock`),
copy `proxmox/PVE/Storage/Custom/OwfsPlugin.pm` to
`/usr/share/perl5/PVE/Storage/Custom/`, then
`systemctl restart pvedaemon pveproxy pvestatd`. Add to `/etc/pve/storage.cfg`:

```
owfs: owfs
    owfs-meta http://10.0.0.1:7000
    content images
    shared 1
```

VM disks attach to QEMU as `nbd+unix:///vm-<id>-disk-<n>?socket=/run/owfs/nbd.sock`.
Or, on Linux 6.0+ with `owfs-attach ublk` in the storage entry, disks are mapped
to `/dev/ublkbN` by `owfs-ublk` on activation and QEMU opens `/dev/owfs/<volume>`
(faster for large I/O; see docs/benchmarks.md).
Implemented storage API (Proxmox VE 9, API up to 17): disks and container
volumes (`rootdir`), snapshots (incl. `volume_snapshot_info`), templates and
linked clones (stripes), rename, `raw+size` export/import (move-volume,
`pvesm export/import`), offline resize everywhere and **online resize with
`owfs-attach ublk`** (QEMU's NBD client can't grow a disk; the ublk device
grows live).
With `owfs-layout segments`, new disks use the segment-log layout (4 KiB
redirect-on-write: ~50× faster random writes; snapshots, rollback, templates
and linked clones work, linked clones from cluster feature level 4). Each
storage entry lists only disks of its own layout; an entry without
`owfs-layout` is stripes.
Supported: create/delete/list/resize/rename disks, snapshots (create/rollback/delete,
read-only `vol@snap` exports), templates + linked clones, move/import (qemu-img),
status, live migration (write lease handover). Easiest install: the `.deb`s below.

## Install (Debian / Ubuntu / Proxmox)

```sh
cargo build --release && packaging/build-deb.sh
apt install ./target/debian/owfs-storage_*.deb            # every node
apt install ./target/debian/libpve-storage-owfs-perl_*.deb   # Proxmox nodes
head -c 32 /dev/urandom | base64 > /etc/owfs/token  # once per cluster; copy to all nodes
```

Then configure `/etc/owfs/meta.env` and one `/etc/owfs/chunkserver-<name>.env`
per drive (examples in `/usr/share/doc/owfs/`), and enable `owfs-meta`,
`owfs-chunkserver@<name>`, `owfs-manager`, `owfs-nbd`.

## Upgrades

Formats are versioned (see [docs/on-disk-formats.md](docs/on-disk-formats.md)).
Upgrade one server at a time; mixed releases interoperate. Once every
metadata server runs the new release, `owfsctl cluster upgrade` enables
features that need it (not reversible). `owfs-chunkserver --device X --inspect`
shows a drive's format.

## ublk block devices (Linux 6.0+)

```sh
sudo modprobe ublk_drv
sudo owfs-ublk map vm-100-disk-0      # prints /dev/ublkbN; serves in the background
sudo owfs-ublk map vm-100-disk-0@s1   # read-only snapshot
sudo owfs-ublk map db-0 --write-through  # every write durable when it completes
sudo owfs-ublk list
sudo owfs-ublk unmap /dev/ublkb0      # writes back, releases the lease
sudo owfs-ublk host                    # optional: one process serves every volume mapped
                                       # while it runs (map uses it; SIGTERM unmaps all)
```

Faster than the kernel NBD client (see docs/benchmarks.md). By default a
device has a volatile write cache like a disk: writes are buffered until the
kernel sends FLUSH/FUA (fsync). `--write-through` (or `OWFS_WRITE_THROUGH=1`,
or the volume's write-through property) presents no volatile cache
(`/sys/block/ublkbN/queue/write_cache` reads "write through") and makes every
write FUA, for applications that don't fsync. Building needs
libclang (`apt install libclang-dev`).

## Failure domains

Label nodes with the server (or rack) they're in:
`owfsctl node domain <id> server-b`, or `owfsctl node add <url> --domain server-b`.
New stripes spread over domains; the manager re-spreads old ones.
`owfsctl health` reports whether every stripe survives losing a whole domain
(4+2 needs at least 3 domains).

## Filesystems, quotas, tenants

A cluster starts with one tenant and one filesystem, both `default`
(everything created before filesystems existed lives there). After
`owfsctl cluster upgrade`:

```sh
owfsctl tenant create acme --max-bytes 50T          # cluster token only
owfsctl fs create vms --tenant acme --volume-layout segments --max-bytes 20T
owfsctl token create ci --tenant acme --role user   # printed once
owfsctl --fs acme/vms volume create disk0 --size 100G   # or name it acme/vms/disk0
owfsctl fs usage acme/vms
```

Quotas count provisioned size (a 100 GiB sparse volume counts 100 GiB) and
objects; going over fails the create or resize with EDQUOT. A host given a
tenant token (in `/etc/owfs/token`) sees only that tenant's filesystems:
other tenants' volumes don't exist for it. Volume names take `fs/vol`
anywhere (owfs-nbd, the Proxmox plugin), or set `OWFS_FS`. Roles: `admin`
(manage the tenant's filesystems and tokens), `user`, `readonly`. See
[docs/design-tenancy.md](docs/design-tenancy.md). Chunk servers never see
tenant tokens: clients trade theirs for short-lived signed capabilities
that only reach their own filesystems' data.

## Security

Every API requires the cluster token (`Authorization: Bearer`, from
`$OWFS_TOKEN`, `$OWFS_TOKEN_FILE` or `/etc/owfs/token`), or on the metadata
service a tenant token (see above). It authenticates but
doesn't encrypt: keep the storage network private until TLS lands.

## Single storage server

`owfs-setup-single-node` (in the `owfs` package) configures one server with
several NVMe drives: one chunk server per drive, 3 Raft metadata servers on
small partitions of the first three drives, manager, NBD daemon, token. Dry
run by default:

```sh
owfs-setup-single-node --drives "/dev/nvme0n1 ... /dev/nvme5n1" --address 10.0.0.5          # show plan
owfs-setup-single-node --drives "..." --address 10.0.0.5 --apply                             # do it
scripts/bench-single-node.sh                                                                 # QEMU/NBD throughput
```

## Write-ahead log (VM disks)

Synced small writes (a guest's `fsync`, NBD FLUSH/FUA) don't rewrite stripes:
the bytes written since the last flush are appended as a record to a per-volume
log on 3 chunk servers and acknowledged once 2 have it durable. Dirty stripes
are written back (erasure coded) later: under cache pressure, when idle, on
lease handover and on disconnect. The write-back records how far the log is
applied, atomically with the stripe commit. If a writer crashes, the next one
replays the log; other readers overlay it, so acknowledged writes are never
invisible. A failed append retires its log epoch; scrub never collects live
log records.

## Highly available metadata

Run 3 (or 5) metadata servers, each with its own journal device, listing all
of them in the same order on every server:

```sh
owfs-meta --listen 0.0.0.0:7000 --device /dev/nvme1n1 --id 0 \
  --peer http://m0:7000 --peer http://m1:7000 --peer http://m2:7000
```

Clients and daemons take the list: `--meta http://m0:7000,http://m1:7000,http://m2:7000`
(or `OWFS_META`). Writes commit on a majority; any one server can fail.
The journal is compacted automatically (`--compact-after`, default 50k
changes): a namespace snapshot is written to the journal's other region and
made active atomically; followers too far behind receive the snapshot.
Not yet: adding/removing metadata servers online.

## Building with Nix

The flake pins the Rust release from `rust-toolchain.toml` (via rust-overlay)
and the native build tools: cmake and libclang for the RDMA shim
(rdma-mummy-sys) and libublk, perl with JSON for the Proxmox plugin tests,
fio, qemu-img, cargo-deny.

```sh
nix develop            # dev shell (Linux and macOS); then cargo build / cargo test as usual
nix build .#owfs       # every binary in ./result/bin (x86_64-linux, aarch64-linux)
nix flake check        # clippy, unit tests, license policy, Proxmox plugin, package build
```

macOS gets the dev shell only: the FUSE mount and owfs-ublk are Linux-only and
the servers need Linux I/O. `.deb` packages aren't built with Nix, because binaries
linked against Nix's glibc don't run on a stock Proxmox host. The release
workflow builds them on Debian 12 instead (below).

## CI

GitHub Actions (`.github/workflows/`), on every push and pull request:

| job | runs |
|---|---|
| clippy | `scripts/ci/clippy.sh`: warnings are errors except the short list in `scripts/ci/clippy-allow.txt` |
| build + test, chaos | `cargo build --bins`, `scripts/ci/test.sh --exclude owfs-chaos` on ubuntu-24.04; the slow owfs-chaos suites in a parallel job |
| Proxmox plugin | the plugin and `proxmox/t` compile against the stand-in PVE modules; `prove` |
| cargo-deny | licenses compatible with LGPL-3.0 (`deny.toml`), banned sources, RUSTSEC advisories |
| nix flake check | the flake's checks, and the dev shell starts |
| rustfmt | report only for now: the tree predates rustfmt |

A tag `v*` runs `release.yml`: `.deb`s for amd64 and arm64 (built on Debian 12)
plus the Proxmox plugin package, static musl binaries for x86_64 and aarch64
(TCP only: a static binary can't load rdma-core), and a GitHub release with
`SHA256SUMS`. Run the same checks before pushing:
`scripts/remote.sh run scripts/ci/clippy.sh` and `scripts/remote.sh run scripts/ci/test.sh`.
[docs/testing.md](docs/testing.md#continuous-integration) has the details.

## License

owfs is free software: you can redistribute it and/or modify it under the
terms of the GNU Lesser General Public License, version 3, as published by
the Free Software Foundation (`LGPL-3.0-only`). See [COPYING.LESSER](COPYING.LESSER)
and [COPYING](COPYING) (the GNU GPL v3, which the LGPL builds on).

owfs is an independent project. It is not affiliated with or endorsed by
WEKA (WekaIO); "WEKA" is used only to describe the kind of system this is.
