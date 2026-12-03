# Proxmox VE validation (real PVE 9 cluster)

The plugin (`proxmox/PVE/Storage/Custom/OwfsPlugin.pm`, package
`libpve-storage-owfs-perl`) validated end to end on a real two-node Proxmox
VE 9 cluster, against the dev server's live owfs cluster.

## The lab

Two nested Proxmox VE 9.3 nodes on the dev server (KVM, nested virt),
scripted in `scripts/pvelab/` and re-runnable:

| | |
|---|---|
| nodes | `pve1` 10.77.0.11, `pve2` 10.77.0.12; 4 vCPU, 16 GiB, 64 GiB qcow2 each (`/var/lib/pvelab`, root fs) |
| network | libvirt NAT network `pvelab` 10.77.0.0/24 (bridge `virbr-pvelab`, gateway = server 10.77.0.1); the nodes reach the owfs cluster at 172.16.1.12 (7000-7002 metadata, 7100-7104 chunk servers) through the server |
| install | official ISO + `proxmox-auto-install-assistant prepare-iso --fetch-from iso` with a per-node answer file (static IP, ext4/LVM, lab ssh key); the installer powers off when done |
| cluster | `owfslab`, 2 votes, no qdevice. With one node down the other loses quorum: `pvecm expected 1` on the surviving node (lab only) |
| guests | VM ids 9100-9399; guests get 10.77.0.1xx via cloud-init and are reached from the server over ssh |
| secrets | `/var/lib/pvelab/secrets/` on the server (root): `id_ed25519` (root on the nodes, user `debian` in guests), `root-password` |

```sh
# from the laptop (worktree synced to ~/dev/<worktree> on the server)
scripts/remote.sh run 'sudo scripts/pvelab/up.sh'                 # network, 2 nodes, cluster (~5 min)
scripts/remote.sh run 'OWFS_COMMIT=$(git rev-parse --short HEAD) scripts/pvelab/install-owfs.sh'
ssh $OWFS_DEV_HOST 'cd dev/open-weka-pvelab && sudo scripts/pvelab/validate.sh'   # [owfs|owfs-seg|lxc|storage]
ssh $OWFS_DEV_HOST 'cd dev/open-weka-pvelab && sudo scripts/pvelab/validate.sh cleanup'
scripts/remote.sh run 'sudo scripts/pvelab/down.sh'               # remove the lab
# web UI: ssh -L 8006:10.77.0.11:8006 $OWFS_DEV_HOST, then https://localhost:8006 (root, password above)
```

`install-owfs.sh` builds the release `.deb`s from the synced tree, installs
`owfs` + `libpve-storage-owfs-perl` on both nodes, copies the server's
`/etc/owfs/token`, sets `OWFS_META` to all three metadata servers, starts
`owfs-nbd`, loads `ublk_drv`, and adds two storages:

```
owfs: owfs                      owfs: owfs-seg
    owfs-meta <3 URLs>              owfs-meta <3 URLs>
    content images,rootdir          content images,rootdir
    shared 1                        shared 1
                                    owfs-layout segments
                                    owfs-attach ublk
```

Notes from building it:

- Don't install Debian's `qemu-utils` on a PVE node: it conflicts with
  `pve-qemu-kvm` (which ships `qemu-img`), and apt then wants to remove
  `proxmox-ve` (blocked by PVE's apt hook).
- `pvecm add --use_ssh` right after `pvecm create`: the first node's
  `/root/.ssh/authorized_keys` lives on pmxcfs and is read-only until the new
  cluster is quorate.
- Binaries built on the Ubuntu 26.04 server need at most GLIBC 2.39, so they
  run on Debian 13 (2.41).

## Results

### Round 1: 2026-12-03, pve-manager 9.3.1 (kernel 7.0.14-30-pve), owfs 0.1.0 from phase2 `8b3996d`

**`owfs` (stripes, NBD): 17 of 17 pass, plus online resize refused as designed.**

| check | result | time | detail |
|---|---|---|---|
| create VM 9101, `qm create --scsi0 owfs:0,import-from=<Debian 13 genericcloud>` + cloud-init drive on owfs | PASS | 7s | |
| boot, guest write 64 MiB + fsync, drop caches, read back, compare | PASS | 20s | |
| snapshot without RAM | PASS | 1s | |
| snapshot with RAM (`--vmstate 1`, state volume on owfs) | PASS | 3s | |
| rollback to the RAM snapshot (`--start 1`): VM resumes, guest data at snapshot | PASS | 10s | |
| rollback to the disk-only snapshot, boot, guest data at snapshot | PASS | 22s | |
| delete both snapshots | PASS | 4s | |
| **live migration** pve1 → pve2 while the guest appends + fsyncs a counter every 50 ms | PASS | 16s | counter kept growing, no gaps (write lease handover) |
| offline migration back | PASS | 24s | |
| resize +1G stopped | PASS | 22s | guest sees 4G |
| resize +1G running | refused (expected) | 2s | `owfs: online resize needs 'owfs-attach ublk' (QEMU's NBD client can't grow a disk); shut the VM down to resize it` |
| move-disk while running owfs → local-lvm → owfs | PASS | 24s | guest I/O ok afterwards |
| vzdump (snapshot mode, zstd) to `local`, qmrestore onto owfs as a new VM, boot | PASS | 38s | |
| full clone, boot | PASS | 30s | |
| convert to template | PASS | 2s | `base-9103-disk-0` |
| linked clone of the template, boot, guest I/O | PASS | 23s | |
| pvesm status / list | PASS | 3s | |
| destroy all four VMs; no volumes left | PASS | 13s | |

**`owfs-seg` (segments, ublk) and containers: blocked by a plugin bug.**

| check | result | detail |
|---|---|---|
| create VM 9201 on owfs-seg | **FAIL** | `unable to create VM 9201 - Undefined subroutine &PVE::Tools::mkdir_p called at OwfsPlugin.pm line 151` (`ublk_map`). Real PVE has no `PVE::Tools::mkdir_p`; only the stand-in `proxmox/t/lib/PVE/Tools.pm` defines it. The `owfs-ublk map` daemon for `vm-9201-disk-0` kept running after PVE freed the volume (leak: the map succeeded, the link step died). |
| LXC 9301, rootfs on owfs (NBD) | **FAIL** | same error, line 493 (`map_volume`); `/dev/nbd0` stayed connected to the freed volume. |
| LXC 9311, rootfs on owfs-seg (ublk) | **FAIL** | same error, line 151; the ublk mapping leaked. |
| pvesm add / status (both nodes) / list / remove of a third owfs entry | PASS | |
| pvesm status on every node | PASS | |

Reported to the main session: replace `PVE::Tools::mkdir_p` with
`File::Path::make_path`, drop it from the stand-in so the unit tests catch
it, and undo the NBD/ublk device when map_volume/ublk_map fails after
connecting. Re-run of owfs-seg + LXC pending that fix.

### Round 2: 2026-12-03, same PVE, phase2 `961a1d9` (mkdir_p + leak fixes)

**`owfs-seg` (segments, ublk) VMs:** create/import, boot + guest fsync I/O,
snapshot with and without RAM, both rollbacks, delete snapshots, **live
migration while the guest fsyncs (no gaps)**, **online resize (the guest saw
the disk grow)**, vzdump + restore onto owfs-seg, full clone, template,
status/list and destroy all PASS. Linked clone refused as designed
(`Linked clone feature is not supported for 'owfs-seg:vm-9203-disk-0'`).

Findings (all sent to the main session):

| finding | evidence | status |
|---|---|---|
| Offline resize not seen by the VM on owfs-seg | `qm resize` on a stopped VM activates the volume first, so `ublk_map` creates a mapping at the old size; `volume_resize` grows only the metadata; `qm start` reuses the stale mapping. `owfs-ublk list` empty after `qm stop`, a mapping appears right after `qm resize`, `blockdev --getsize64` = old size after start (`scripts/pvelab/resize-repro.sh`). Still present in `46e9425`. | fix pending |
| `pct` runs Perl in taint mode (`#!/usr/bin/perl -T`; `qm`/`pvesm` don't) | owfs-seg CT create: `mkfs.ext4 ... /dev/ublkb0 failed: Insecure dependency in exec while running with -T switch`; owfs CT destroy: `failed to delete mountpoint volume owfs:vm-9301-disk-0: Insecure dependency in unlink ... OwfsPlugin.pm line 249`. The device and the volume leaked. | fixed in `46e9425` (plugin tests run under `perl -T`), re-run pending |
| CT rollback on owfs (NBD) returned NUL bytes | snapshot → change file → stop → rollback → start → `cat` gave NULs; then start after a restart-migration failed (`lxc.hook.pre-start ... status 32`, a mount failure). `/dev/nbd0` stayed connected on both nodes. | `46e9425`: rollback detaches the node's mapping first or refuses, re-run pending |
| Two storage entries on one cluster listed each other's volumes | `pvesm list owfs` showed owfs-seg's `vm-9311-disk-0` and vice versa | `46e9425`: each entry lists only its own layout |
| qmeventd `qm cleanup` holds the VM lock for 30 s after a RAM rollback | `aborting cleanup, VM is still running after 30 seconds`; the next `qm stop` timed out | PVE behaviour; `validate.sh` now waits for the lock (`settle`) |
| Writes failed during the server cluster's rolling redeploy | 17:01:26-37: `segment write failed; retrying in a new epoch`, `only 3 of 4 required shards were written`; a guest booting then never came up | main session: writes ride out chunk-server restarts for 60 s (pending) |

Passed: LXC on owfs (NBD): create (rootfs on `/dev/nbd0`), start, write/fsync/read
inside. Storage add/status/list/remove.

A full matrix run on `46e9425` was cut short: the dev server was rebooted
(orphaned ublk devices from other tests hung the kernel).

### Round 3: 2026-12-03 18:27, same PVE, phase2 `8319bdb` (packages from `6226d10`)

Full matrix, 52 checks: **43 PASS, 3 refused as designed, 6 FAIL**. All six
failures fall inside a rolling redeploy of the server cluster that overlapped
the run (chunk servers restarted from 18:29:36; the server's `owfs-manager`
logged "metadata service unreachable" 18:29:16-42 and 18:44:56-45:34).

| area | result |
|---|---|
| `owfs-seg` (segments, ublk) VMs | **19/19 PASS** (linked clone refused as designed): offline resize now visible (4G), online resize, live migration under fsync load (no gaps), offline migration, move-disk, vzdump/restore, full clone, template, leak check |
| LXC on `owfs-seg` | **all PASS**: create, I/O on `/dev/ublkb0`, snapshot + rollback (data correct), restart-migration both ways, destroy |
| LXC on `owfs` (NBD) | create, I/O, snapshot + rollback **PASS** (NUL bytes fixed); restart-migration **FAIL** (redeploy window): pve1's `/dev/nbd0` stayed connected after the CT stopped, so pve2's mount failed on ext4 MMP ("Device is already active on another node ... pve1") |
| `owfs` (stripes, NBD) VMs | all PASS except: live migration **FAIL** (redeploy window): target `owfs-nbd` "write lease lost (or not renewed in time)" right after taking over, guest dead; source "failed to write back on close ... only 4 of 5 required shards were written". Offline migration **FAIL**: cloud-init regeneration got `No space left on device` from NBD (a lease/write error surfaced as ENOSPC) |
| storage add/status/list/remove | PASS |
| offline resize repro (`resize-repro.sh`) | PASS (device 2 GiB after `qm resize` + start) |

Takeaway: the segments/ublk path rides out chunk-server restarts; the
stripes/NBD path did not (lease lost after handover, write-back on close
failed, NBD device left connected). Reported to the main session with the
log lines. Re-run of `owfs` + LXC planned once the cluster is quiet.
