# Testing

## Where to run: the dev server

Builds and tests run on the Linux NVMe server, not the laptop
(`scripts/remote.sh`): it copies the current worktree to `~/dev/<dir>` on
`$OWFS_DEV_HOST` and runs cargo there (32 cores, Linux 7.0, io_uring and
ublk). Full workspace `cargo test`: ~40 s including the build.

```sh
scripts/remote.sh test                      # whole workspace
scripts/remote.sh test -p owfs-client --test seglog
scripts/remote.sh run 'OWFS_SEED=7 cargo test -p owfs-client --test seglog randomized'
```

**One lock, no skewed numbers.** Everything that runs on the server through
these scripts takes `/tmp/owfs-dev.lock`: builds and tests share it;
`remote.sh bench '...'`, `remote.sh e2e` and `deploy-server.sh` hold it
exclusively. A benchmark therefore waits for running builds and tests, and
nothing else starts until it's done. Run every benchmark through
`remote.sh bench`.

These tests use in-process clusters on temp files and never touch the
server's running owfs services or its drives.

`scripts/deploy-server.sh [--upgrade]` deploys the current worktree to the
server's running cluster (package, reinstall, rolling restart with readiness
checks). Plugin tests against that live cluster, with real QEMU:

```sh
scripts/remote.sh run 'cd proxmox && sudo OWFS_META=$(sudo grep -o "http[^ ]*" /etc/owfs/owfs.env | head -1) \
  prove -I t/lib -I . t/plugin.t t/plugin-segments.t'
```

## Unit and integration tests

```sh
cargo test                 # macOS or Linux (thread-pool I/O backend)
scripts/vm.sh test         # inside the Lima VM: both backends, incl. io_uring and a raw /dev/vdb
```

Last full run (2026-12-03, after failure domains): macOS 85 passed, Linux 86 passed, all four end-to-end suites pass.

Notable integration tests:

| Test | Proves |
|---|---|
| `owfs-meta/tests/raft.rs` | election, failover with catch-up, no writes without a majority, conflicting entries discarded, lagging follower catches up from a snapshot, feature level waits for every server and old binaries halt; membership: grow 3→5 and shrink under writes (leader removes itself), join through a snapshot, leadership transfer, standalone grows into a group |
| `owfs-client/tests/metashard.rs` | sharded metadata: 3 servers × 2 groups, buckets moved under a namespace, clients follow; cross-group unlink/rename/directory moves (no cycles)/mkdir spread/rmdir/clone as transactions; restart; move back |
| `owfs-volume/tests/nbd.rs` | NBD protocol, snapshots/clones over NBD, write-lease handover between two clients, WAL survives a writer crash |
| `owfs-manager/tests/wide.rs` | 16+2 / 16+4 files and segment volumes next to 4+2 on 18-24 chunk servers: parity-many losses, degraded range reads move only their rows (directly and through the stripe cache), 12 domains of 2 drives survive a server, create-time layout checks, filesystem default layouts, placement prefers emptier nodes (W5) |
| `owfs-volume/tests/wide.rs` | volumes with their own layout through `Session` (WAL, write-back, snapshot, linked clone) |
| `owfs-manager/tests/repair.rs` | rebuild, rebalance, scrub, scrub keeps live WAL records, failed WAL append retires the epoch safely, most-lost stripes repaired first, two lost shards of an epoch rebuilt in one pass |
| `owfs-manager/tests/small_clusters.rs` | 2 servers + witness (1+1, 2+2, 3+3, 4+4, stripes 2+2) and 3 servers (4+2): kill a whole server under synced writes, no errors, nothing acknowledged lost, re-protection when it returns, then the other server dies; witness loss; 4+2 on 2 servers unavailable but not lost (docs/small-clusters.md) |
| `proxmox/t/plugin.t` | 39 plugin tests against stand-in PVE modules (`prove -Iproxmox -Iproxmox/t/lib proxmox/t`) |

## RDMA

The RDMA tests (`owfs-wire` `rdma::tests`, `owfs-client/tests/rdma.rs`) need
an active RDMA device with an IPv4 address and skip (pass) without one:

```sh
scripts/remote.sh run 'sudo scripts/rdma-rxe-setup.sh'   # Soft-RoCE on a dummy netdev (10.233.0.1), once per boot
scripts/remote.sh test -p owfs-wire                       # uses the rxe device by itself
scripts/remote.sh run 'source ~/.cargo/env; OWFS_RDMA_TEST_IP=172.16.1.12 cargo test -p owfs-wire rdma::'   # real mlx5
```

They keep registered pools small and run one at a time, because registered
memory counts against `ulimit -l` (8 MiB for a normal login on the server).
Benchmarks run as root: `scripts/bench-rdma.sh` (transport alone) and
`scripts/bench-cpu-rdma.sh` (full stack on a throwaway cluster), both via
`remote.sh bench`. `bench-cpu-rdma.sh` options: `VERIFY=1` (fio CRC check
through every ublk device first), `QD1=1` (qd-1 latency, including reads of
never-written blocks = ublk + session overhead), `UBLK_ARGS`,
`OWFS_UBLK_COPY=kernel|user`, `PERF=1` (top symbols; with a frame-pointer
build in `BIN=` for call stacks). Last run (2026-12-03): all RDMA tests pass on rxe and on
mlx5; whole workspace passes.

## Chaos and durability (owfs-chaos)

`scripts/remote.sh test -p owfs-chaos` runs the fault-injection suites
(lease fencing, k+1 acknowledgement, wire timeouts, Jepsen-style runs;
`OWFS_SEED`, `OWFS_CHAOS_SECS`). Tests marked ignored are reproducers of
open bugs (docs/durability.md has the list and status). Power loss:
`scripts/remote.sh run 'cargo build --release -p owfs-chaos && sudo scripts/chaos/powerloss.sh segments 15 20 7'`
(dm-log-writes; logs on brd RAM disks; loop devices under /var/lib/owfs-chaos;
never touches /dev/nvme*). Design: design-chaos.md.

## Tiering and backups

```sh
scripts/remote.sh run 'source ~/.cargo/env; CARGO_PROFILE_DEV_DEBUG=0 cargo test -p owfs-s3 -p owfs-tier --features owfs-s3/server'
scripts/remote.sh run 'source ~/.cargo/env; scripts/e2e-tier.sh'   # real processes, no sudo, ports 17300+ (BASE=...)
```

`owfs-tier/tests/tier.rs` runs an in-process cluster with the in-process S3
server (`owfs_s3::testserver`); `tests/heat.rs` is separate because heat is
per process. `e2e-tier.sh` drives `owfsctl tier ...`, `owfsctl backup ...`
and the `owfs-tier` daemon against 6 chunk servers, a metadata server and
the test S3 server as a process (`cargo run -p owfs-s3 --features server
--example s3server`). `owfs-s3/tests/external.rs` runs the client against a
real S3 server when `OWFS_S3_TEST_ENDPOINT`, `_BUCKET`, `_ACCESS_KEY`,
`_SECRET_KEY` are set (skipped otherwise).

## SPDK backend

Default builds and `cargo test` don't touch SPDK (feature `spdk` is off).
The SPDK tests need the SPDK build tree on the dev server
(`/var/lib/spdk/src`, override with `SPDK_DIR`) and run against throwaway
NVMe/TCP targets on 127.0.0.1 (`nvmf_tgt`, malloc bdev, interrupt mode, no
hugepages, no PCI device):

    scripts/remote.sh run scripts/spdk-test.sh

That runs owfs-spdk's engine tests (incl. killing a second target mid-I/O),
the whole chunk store suite on `SpdkQueue`, and the chunk server binary on
`--device spdk:…`. By hand: `export OWFS_TEST_SPDK="$(scripts/spdk-target.sh
start)"`, then `cargo test -p owfs-chunkserver --features spdk store::`
(each image path a test creates becomes a zeroed window of the namespace);
`scripts/spdk-target.sh stop` afterwards.

## ublk teardown under load

`scripts/stress-ublk-unmap.sh [N] [rounds]` (default 8 devices, 20 rounds,
run alone: `remote.sh bench 'cargo build --release -q && sudo
scripts/stress-ublk-unmap.sh'`): a throwaway cluster, N segment volumes
through owfs-ublk, random reads at qd64 on all, then every device stopped
under load (odd rounds `owfs-ublk unmap`, even rounds SIGTERM to the
servers). Fails on any thread left in D state, any server that doesn't exit,
or any device left behind. Never test teardown by `kill -9` of an owfs-ublk
server: an orphaned device wedges the kernel until a reboot.

## Latency: benchmarks and per-stage timing

- `scripts/bench-latency.sh`: qd-1 fio through ublk on the shared cluster
  (segments and stripes, RDMA and TCP, 4k/64k reads and writes, write+fsync,
  O_DSYNC, reads of never-written blocks). Run with `remote.sh bench`.
- `examples/latbench.rs` + `scripts/bench-latency-session.sh`: the same
  requests against a volume `Session` with no block device in front.
- `examples/failbench.rs`: what a client sees when a chunk server is killed
  or goes silent (in-process cluster behind fault proxies; W4).
- `owfs_core::lat`: per-stage histograms, off by default. On with
  `OWFS_LATENCY=1`, or in running daemons while `/run/owfs/latency/enable`
  exists (each process then writes `<comm>.<pid>.json` there every second).
  `scripts/lat-report.py diff BEFORE AFTER [requests]` prints µs per request
  per stage and process type; `LAT=1` on the bench scripts does it per job.
  Tests: `owfs-core` lat unit tests, `owfs-volume/tests/latency.rs` (every
  layer records; stages nest).

## End-to-end (real processes)

On the dev server: `scripts/remote.sh e2e volumes|heal|ha|fuse` (release
build; processes on 127.0.0.1 while the live cluster listens on the storage
address; the metadata device is an image file). The Lima VM (`scripts/vm.sh`)
still works for offline use.

### Suites

| Command | Script | What it does |
|---|---|---|
| `scripts/vm.sh e2e` | `e2e-fuse.sh` | 6 chunk servers + metadata + FUSE mount; file ops, crash of metadata, loss of 2 nodes |
| `scripts/vm.sh volumes` | `e2e-volumes.sh` | NBD volumes: ext4 on `/dev/nbd0`, Proxmox plugin calls, `qemu-img`/`qemu-io`; ublk: ext4 on `/dev/ublkbN`, discard, remap, NBD cross-check, read-only snapshot device |
| `scripts/vm.sh bench-ublk` | `bench-ublk-vs-nbd.sh` | fio and qemu-img bench, same volume via kernel NBD, ublk, QEMU NBD |
| `scripts/vm.sh heal` | `e2e-heal.sh` | kill nodes under a running manager; rebuild, then rebalance onto a new node |
| `scripts/vm.sh ha` | `e2e-ha.sh` | 3 Raft metadata servers; kill leaders under load, catch-up from snapshot, no split brain |
| `scripts/remote.sh run 'cargo build --release -q && scripts/e2e-drain-fsck.sh'` | `e2e-drain-fsck.sh` | drain + remove a live node (`owfsctl node drain --wait --remove`), lose 3 nodes, data verifies; stop the cluster, `owfs-fsck` clean, damage a device, fsck finds it, `--repair` fixes it, restart and verify. Own ports (27400+) and temp dir, NBD only: fine under the shared lock |
| `remote.sh run 'sudo scripts/gateway/nfs-client-test.sh'` | | Linux kernel NFS client (v3, v4.1, v4.2) against `owfs-nfsd` on 127.0.0.1 (build `owfs-nfs --release` first) |
| `remote.sh run scripts/gateway/s3-client-test.sh` | | boto3 against `owfs-s3d` on 127.0.0.1 (build `owfs-s3gw --release` first) |
| `remote.sh run 'sudo scripts/gateway/smb-client-test.sh'` | | smbclient + kernel CIFS against Samba/`vfs_owfs` (after `build-samba.sh`) |
| `remote.sh run 'cargo build --release && sudo scripts/gateway/cluster-e2e.sh'` | | all three client suites on a private 4+2 cluster (`--backend owfs:`) |
| `remote.sh run 'cargo build --release && scripts/gateway/packaging-check.sh'` | | gateway units (`systemd-analyze verify`), clean SIGTERM stop, `--exports-file`, and the owfs deb's gateway contents (no GPLv3 module) |
| `remote.sh run 'cargo build --release && sudo scripts/gateway/package-upgrade-test.sh'` | | the `owfs` → `owfs-storage` rename in a throwaway dpkg root: old removed, files taken over, edited owfs.env kept; apt simulation of the 1-Wire swap when the host's lists carry it |

Each script sets a random `OWFS_TOKEN`. Last run (2026-12-03): all four pass.

## Pitfalls learned

- In the VM, `/tmp` is tmpfs. Put fake drives on disk (`~/fake-nvme`) for
  anything resembling a benchmark.
- Don't `pkill -f` with a pattern that matches your own shell command line.
  Use `$!` PIDs or `pkill -x`.
- io_uring teardown can hold a device lock briefly after `kill -9`; the chunk
  server waits up to 5 s for the lock.

`scripts/e2e-volumes.sh` also maps a segment and a stripe volume with
`--write-through`, checks sysfs `write_cache` is "write through", writes with
O_DIRECT and no flush, and reads the data back through a second mapping opened
afterwards (its own session, so it sees only what reached the cluster) while
the writer is still mapped.

AF_XDP (owfs-wire feature `xdp`): `scripts/test-xdp.sh` builds the tests,
creates a veth pair between two network namespaces (owx-a/owx-b,
10.234.0.0/30), runs the ignored `xdp::` tests as root and deletes the
namespaces. It touches no host interface. Besides raw frames, it runs an owx
chunk server (`xdp::server`) in owx-b against `ClientConn` in owx-a:
PUT/GET/GET_RANGE/DELETE up to 1.5 MiB, a wrong token rejected, and the client
noticing the server going away, and 16 connections over a second veth pair
with 4 queues each way (one AF_XDP socket per queue). The owx reliability layer itself is
tested without root or a network (`cargo test -p owfs-wire owx`).
`scripts/bench-xdp.sh [mem|store]` (through `scripts/remote.sh bench`)
compares TCP and owx on the same veth pair with `wirebench`.
owx over DPDK (feature `dpdk`): `scripts/test-dpdk.sh` builds against the DPDK
build in `target/dpdk` (or `DPDK_PKG_CONFIG_PATH`). In one namespace it runs a
DPDK chunk server on a veth end (`net_af_packet`, no PCI or hugepages),
reached by an AF_XDP client and by a DPDK client.

## Rules for ublk devices on shared hosts

Never `kill -9` an `owfs-ublk map` server. Stop it with `owfs-ublk unmap
<dev>`, which escalates and deletes the device if the server is dead or stuck.
The same holds for an `owfs-ublk host` daemon (it serves several devices):
unmap its devices one by one, or SIGTERM it to unmap them all.
`scripts/test-ublk-host.sh` tests it with real devices (exclusive run).
A ublk device without a server can wedge the kernel (udev, `sync`, shutdown).
On 2026-12-03 that took a forced reboot of the dev server. Check with
`owfs-ublk list` and `ls /dev/ublkb*` after tests.

## Deploying to the shared cluster

`scripts/deploy-server.sh` installs *your worktree's* build on the cluster
everyone uses. It waits for `/tmp/owfs-deploy.lock`, which the Proxmox lab
holds (shared) during a validation run, and records what's deployed:
`cat /var/lib/owfs-deployed`. Agents: deploy only to benchmark, and say so in
your report; the main session redeploys `phase2` afterwards.

## POSIX conformance (pjdfstest through FUSE)

`scripts/e2e-posix.sh [tests/<dir> ...]` starts a private cluster (6 chunk
servers on image files in /tmp, one metadata server, ports 17460–17466 or
`$OWFS_POSIX_PORT`), mounts it as root with `--allow-other`, and runs
pjdfstest (built from source into /var/lib/posixfs/pjdfstest on first use)
with `prove`. On the server, with the build output on tmpfs:

    scripts/remote.sh run 'export CARGO_TARGET_DIR=/tmp/owfs-target-posixfs; \
      cargo build --release -q -p owfs-meta -p owfs-chunkserver -p owfs-fuse && \
      BIN=$CARGO_TARGET_DIR/release scripts/e2e-posix.sh'

2026-12-03: all 238 files, 8798 tests pass.
## Kubernetes CSI driver

```sh
scripts/remote.sh test -p owfs-csi            # unit + controller integration tests (in-process cluster)
scripts/remote.sh cargo build --release -p owfs-csi -p owfs-volume -p owfs-meta -p owfs-chunkserver -p owfs-manager
ssh $OWFS_DEV_HOST 'cd dev/open-weka-csi && scripts/csi-vm.sh all'   # VMs, owfs, image, deploy, csi-sanity, k8s e2e
```

`scripts/csi-vm.sh` keeps everything under `/var/lib/csi` on the server:
two Ubuntu 26.04 VMs (`csi-k1` 10.78.0.11 runs the k3s server and a 6-drive
owfs cluster on image files; `csi-k2` 10.78.0.12 is a k3s agent) on their
own libvirt network `owfs-csi`. Subcommands: `up`, `owfs`, `image`,
`deploy`, `sanity [csi-sanity args]`, `e2e`, `ssh k1|k2 [cmd]`, `down`.
`sanity` runs csi-sanity (v5.3.1) against `owfs-csi --mode all` with the
direct launcher inside csi-k1 (`scripts/csi-sanity.sh`; the full log and a
JUnit report naming skipped specs stay in csi-k1:/var/lib/csi-sanity, and
cleanup only touches what that driver mapped); `e2e` runs `scripts/csi-e2e.sh` there:
filesystem volume written on one node and read on the other, online
expansion, snapshot + restore, clone of an in-use volume, raw block, a
segment volume on xfs, a node-plugin restart under mounted volumes, and a
teardown that must leave no PVs, attachments, owfs volumes or ublk/nbd devices. `ATTACH=nbd` (env) runs the nodes on
NBD instead of ublk.

## Continuous integration

GitHub Actions runs on every push and pull request to github.com/ejb1123/owfs
(`.github/workflows/ci.yml`; actions pinned by commit SHA, `contents: read`,
no secrets). Each job has a script you can run on the dev server first:

| job | what | reproduce |
|---|---|---|
| clippy | `-D warnings` on every target, minus `scripts/ci/clippy-allow.txt`; a second pass lints owfs-wire with `--features xdp` (off by default) | `scripts/remote.sh run scripts/ci/clippy.sh` |
| build + test | `cargo build --bins`, then the workspace tests minus owfs-chaos, on ubuntu-24.04 (4 vCPUs, no RDMA, no ublk, no raw devices; `sudo modprobe tls` for the kTLS test) | `scripts/remote.sh run 'scripts/ci/test.sh --exclude owfs-chaos'` |
| chaos | `cargo test -p owfs-chaos` (fault injection, Jepsen-style), in parallel with build + test | `scripts/remote.sh test -p owfs-chaos` |
| Proxmox plugin | `perl -c` of the plugin and `proxmox/t/*.t` against the stand-in PVE modules, then `prove` (the cluster suites skip without `OWFS_META`) | `cd proxmox && prove -It/lib -I. t/` |
| cargo-deny | licenses/bans/sources (`deny.toml`) and RUSTSEC advisories as two jobs | `cargo deny check` (in `nix develop`, or `cargo install cargo-deny`) |
| nix flake check | clippy, `cargo test --lib`, the license policy, the plugin check and the package build, all in the Nix sandbox | `nix flake check -L` |
| rustfmt | **report only**: counts hunks and warns; not enforced until a one-time reformat | `cargo fmt --all --check` |

**Rules for tests, so CI stays green on a plain runner.** A test that needs
something a GitHub runner doesn't have (root, `/dev/ublk-control`, an RDMA
device, a raw drive, Vault, the dev server's cluster) must skip by itself:
check for it at the top and `eprintln!("skipped: <why>")` + return, like
`owfs-wire` `rdma::tests` and `OWFS_TEST_DEVICE` in the chunk store. If it
can't detect that cheaply, mark it `#[ignore = "needs <what>"]` and say how
to run it (`cargo test -- --ignored`). Tests may use loopback ports, temp
files (O_DIRECT works on the runner's ext4), io_uring and kernel TLS.

**Lints.** The toolchain is pinned in `rust-toolchain.toml`, so a new stable
release can't make CI red by itself. Raising it is a deliberate commit that
also fixes what the new clippy finds. Allowing a lint workspace-wide means a line
with its reason in `scripts/ci/clippy-allow.txt`; for one place, use
`#[allow(clippy::...)]` with a comment.

**Formatting.** No rustfmt.toml yet; the tree has never been formatted
(3,314 hunks against defaults at the time CI was added). The fmt job only
reports. Enforcing it needs one reformat of phase2 at a quiet merge point;
after that, agents run `cargo fmt` on their branch before merging.

**Release builds** (`.github/workflows/release.yml`, on a tag `v*`):
`scripts/ci/deb-build.sh` in `debian:bookworm` (glibc 2.36, so the `.deb`s
install on Debian 12/13, Ubuntu 24.04, Proxmox VE 8/9) for amd64 and arm64,
and `scripts/ci/static-build.sh` in `alpine:3.22` for static musl binaries.
Static binaries can't `dlopen` rdma-core, so they use TCP; take the `.deb`s
for RDMA. The publish job (the only one with `contents: write`) attaches
everything plus `SHA256SUMS` to a GitHub release; tags with a `-` are
prereleases.

**Nix without Nix.** `flake.lock` can be refreshed with `nix flake update`
anywhere Nix runs. Where it doesn't (the dev server has no Nix),
`scripts/ci/nar-hash.py <github tarball>` computes the same narHash for a
lock entry. It was checked against hashes `nix` itself wrote.
