# Design: Kubernetes CSI driver (`owfs-csi`)

Status: done (csi-sanity clean; k3s e2e green on ublk and NBD). Owner: csi agent.

## Goal

Kubernetes pods get owfs block volumes as PersistentVolumes: dynamic
provisioning, filesystem (ext4/xfs) and raw block modes, attach/detach,
online expansion, snapshots, clones (from snapshots and from volumes), and
topology. Driver name: **`csi.owfs.io`**. CSI spec v1.10.

## Pieces

```
 kubelet ──CSI gRPC (unix socket)──▶ owfs-csi --mode node   (DaemonSet, privileged, hostPID)
                                         │  NodeStage: owfs-ublk map <vol> ──▶ /dev/ublkbN, mkfs, mount
                                         │  NodePublish: bind mount
 external-provisioner/attacher/
 resizer/snapshotter ──CSI gRPC──▶ owfs-csi --mode controller (Deployment, 1 replica + leader election in sidecars)
                                         │
                                         └──HTTP──▶ owfs-meta (Volumes API: create/delete/snapshot/clone/resize)
```

One binary, `owfs-csi`, crate `crates/owfs-csi`, built on `owfs-volume::volume::Volumes`
(no new metadata ops, no new feature level). gRPC via tonic; the CSI proto is
vendored (`crates/owfs-csi/proto/csi.proto`) and compiled with protox, so no
`protoc` is needed to build.

## Identifiers

| CSI | owfs |
|---|---|
| volume id | the owfs volume name. CSI names that are valid volume names (`pvc-<uuid>`) are used as-is; others become `csi-<sha256 prefix>` |
| snapshot id | `<volume>@<snapshot>`; the owfs snapshot name is the CSI snapshot name (or its hash form) |
| node id | `--node-id` (the Kubernetes node name) |

Volume and snapshot names must match `[A-Za-z0-9._-]{1,200}` and not start with `.`.

## Bookkeeping in the namespace: `/.csi`

The controller is stateless; everything it needs lives in the owfs namespace
under `/.csi` (a sibling of `/.volumes`, reserved for this driver). Only
existing ops are used (mkdir, create, rename, unlink, rmdir, readdir,
setattr). The trick for "create if absent, with a payload" is POSIX rename:
build `/.csi/tmp/<random>/<payload-name>` and rename the directory onto the
target name. Rename onto a missing or *empty* directory succeeds; onto a
non-empty one it fails with `ENOTEMPTY`. That gives an atomic
compare-and-set with a small payload (the child's name), replicated by Raft.

| Path | Meaning |
|---|---|
| `/.csi/attach/<vol>/<node>` | volume is published to node. File mode 0444 = read-only, 0644 = read-write. Single-node access modes install the directory with the rename trick (exclusive); multi-node modes add entries with plain `create` |
| `/.csi/snapshots/<snap>/<vol>` | CSI snapshot `<snap>` was taken of `<vol>` (global name index: idempotency + `ListSnapshots` without scanning volumes) |
| `/.csi/trash/<vol>` | deleted volume kept because snapshots or linked clones still need it |
| `/.csi/tmp/<random>/` | staging for the rename trick; stale entries are removed |

### Deletion and dependencies

owfs refuses to unlink a volume with linked clones (`EBUSY`), and unlinking a
volume with snapshots would drop the snapshots. CSI treats snapshots and
clones as independent objects, so:

- `DeleteVolume` of a volume that still has CSI snapshots or linked clones
  moves it into `/.csi/trash` (it disappears from `ListVolumes`) and returns
  success. Snapshot lookups also find sources in the trash.
- `DeleteSnapshot` deletes the owfs snapshot (refused with `EBUSY` while a
  linked clone uses it: the snapshot stays as an internal dependency, its
  index entry goes, so it's gone from CSI's point of view) and then garbage
  collects the trash.
- A trashed volume is deleted once it has no CSI snapshots left and owfs
  accepts the unlink. Collection runs after every delete and periodically.

### Clones

- From a snapshot: `Volumes::clone_volume(src, snap, new)` (instant, linked;
  segment volumes need feature level 4), then grow if a larger size was asked.
- From a volume: an internal snapshot `csi-clone-<new>` of the source, then
  the same. Deleting the clone deletes that internal snapshot afterwards.

## Volume parameters (StorageClass)

| parameter | values | default |
|---|---|---|
| `layout` | `stripes`, `segments` | `stripes` |
| `attach` (node) | `ublk`, `nbd` | node flag `--attach` (ublk) |

`csi.storage.k8s.io/fstype` picks ext4 (default) or xfs.

## Access modes

SINGLE_NODE_WRITER, SINGLE_NODE_SINGLE_WRITER, SINGLE_NODE_MULTI_WRITER and
SINGLE_NODE_READER_ONLY / MULTI_NODE_READER_ONLY are supported for both
modes. MULTI_NODE_MULTI_WRITER is offered only for raw block volumes (the
owfs write lease hands a volume over cooperatively, so two writers on two
nodes would ping-pong it; it's there for clustered apps doing their own
fencing, and documented as such). Mounting a non-clustered filesystem
read-write on two nodes is refused.

## Node side

- `NodeStageVolume`: map the volume to a block device on this node, then for
  filesystem volumes `mkfs` if the device has no filesystem (`blkid`), and
  mount it at the staging path. Read-only publish maps `vol` read-only.
- `NodePublishVolume`: bind mount the staging mount (filesystem) or the device
  node (block) onto the target path; `ro` when asked.
- `NodeUnpublish`/`NodeUnstage`: unmount, unmap (writes back, releases the
  lease). Everything is idempotent and keyed by state files in
  `--state-dir` (`/var/lib/owfs-csi/<vol>.json`: device, attach kind).
- `NodeExpandVolume`: grow the device (SIGHUP makes the ublk server re-read
  the size; NBD devices get `NBD_SET_SIZE`, and owfs-nbd picks up the new
  size on the first request past the old end), wait until the device has
  the new size, then `resize2fs` / `xfs_growfs`.
- `NodeGetVolumeStats`: `statvfs` for filesystems, device size for block.

### Device servers must outlive the plugin pod

A `owfs-ublk map` server killed with its container leaves a ublk device
without a server, which can wedge udev and `sync` on the host (see
testing.md). So with `--launcher systemd` (the default in the DaemonSet) the
node plugin copies its `owfs-ublk` binary to the host
(`/var/lib/owfs-csi/bin`) and starts each device server as a transient
systemd unit on the host (`nsenter -t 1 -m -- systemd-run --unit
owfs-csi-<vol> ...`, needs `hostPID`). Plugin restarts and upgrades don't
touch mapped volumes; on start the plugin re-reads its state files and
checks the devices. `--launcher direct` (tests, csi-sanity) runs servers as
children. The cluster token reaches servers as a file
(`OWFS_TOKEN_FILE`, mode 0600), never on a command line or in unit
properties. The units refuse `systemctl stop/restart` (`RefuseManualStop`):
needrestart on Ubuntu restarts services after `apt upgrade`, which would
pull a device from under a mounted filesystem. Servers are stopped by
`owfs-ublk unmap` / an NBD disconnect; host shutdown still stops them.

With NBD one `owfs-nbd` unit (`owfs-csi-nbd`, `Restart=always`) serves
every volume on the node through `/var/lib/owfs-csi/nbd.sock`. A signal
that ends it cleanly still brings it back, and every NodeStage checks that
the socket answers (and starts the unit) before mapping.

The kernel side of each NBD volume is connected through the nbd ioctl
interface, not netlink, because the kernel refuses `NBD_SET_SIZE` on
netlink-configured devices, so a netlink device couldn't grow live. In the
ioctl interface a process has to stay in `NBD_DO_IT` for as long as the
device is connected. That process is `owfs-csi nbd-connect <socket>
<volume> /dev/nbdN`, the plugin's own binary copied to the host. It does the
fixed-newstyle handshake (`NBD_OPT_GO`), sets the size, flags and socket,
and forks a child that stays in `NBD_DO_IT`. It runs as a host unit
(`owfs-csi-nbdc-<vol>`, `Type=forking`), like the ublk servers. Unmap is
`NBD_DISCONNECT`; the child returns and the unit goes away. The image no
longer needs `nbd-client`, apart from csi-sanity's cleanup.

## Topology

The node reports `topology.csi.owfs.io/cluster=<cluster name>` (`--cluster`),
plus `topology.csi.owfs.io/zone=<zone>` when `--zone` is set. Volumes are
reachable from every node that reaches the cluster, so `CreateVolume`
returns accessible topology `{cluster}`; StorageClasses can use
`allowedTopologies` to keep pods on nodes that can reach a given owfs
cluster (several clusters per Kubernetes cluster).

## Capacity

`GetCapacity` returns `Volumes::capacity().available` (user bytes after EC
overhead). Volumes are thin; Kubernetes' storage capacity tracking uses it.

## Packaging

`deploy/csi/`: Dockerfile (multi-stage: build, then a slim image with
`owfs-csi`, `owfs-ublk`, `owfs-nbd`, e2fsprogs, xfsprogs, nbd-client,
util-linux), CSIDriver, RBAC, controller Deployment (provisioner, attacher,
resizer, snapshotter sidecars), node DaemonSet (node-driver-registrar,
liveness probe), StorageClasses, VolumeSnapshotClass, a Secret template for
the cluster token and meta URLs.

## Testing

- Unit/integration (`cargo test -p owfs-csi`): controller against an
  in-process cluster through the real gRPC server on a unix socket.
- csi-sanity: against `owfs-csi --mode all` with an in-VM owfs cluster.
- A real Kubernetes (k3s) in a small VM under `/var/lib/csi` on the dev
  server (`scripts/csi-vm.sh`): the owfs cluster, the driver images and k3s
  all inside the VM; PVC → pod write/read, block mode, expansion, snapshot,
  restore, clone, pod rescheduled to the other node.
