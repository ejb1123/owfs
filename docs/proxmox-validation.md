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

### One node down (`scripts/pvelab/one-node.sh`)

A 2-node cluster without a qdevice has no majority when one node is down.
`one-node.sh` shuts pve2 down and checks what that means and how to get
pve1 working again (run 2026-12-05 03:31, phase2 `22bcffa`, all 8 checks
PASS):

| step | result |
|---|---|
| pve2 shut down | pve1 `Quorate: No` within ~20 s |
| `qm create` on pve1 | refused: `/etc/pve` (pmxcfs) is read-only without quorum, so no guest can be created, started or changed; running guests keep running |
| `pvecm expected 1` on pve1 | quorate again at once |
| VM 9395 with a 1 GiB disk on `owfs` and on `owfs-seg` | created, started, stopped, destroyed; no volume left behind |
| pve2 started | rejoins in ~25 s; expected votes go back to 2 by themselves; both owfs storages active on pve2 |

The owfs side needs nothing: storage state lives in the owfs cluster, not
on the node, so a single quorate node maps and allocates as usual.
`pvecm expected 1` is for a lab or a planned outage only: if both nodes
ran with it during a network split, each would think it was alone and
could start the same guest. owfs' write lease and its generation fencing
keep a volume from taking writes from two hosts at once, but the guest that
loses the lease then sees I/O errors. A production cluster wants a third vote (qdevice).

## Results

**Latest (round 23, 2026-12-05 07:18, pvelab `792f59a` = phase2 `b1f7b9f` + plugin explicit `--layout`; server cluster phase2 `bb65abb` at feature level 19):
all 78 checks green on three storages: 76 PASS + online resize refused on the two NBD storages** (by design). New since round 22: a third storage
`owfs-segnbd` (segments over NBD).

Round 4 (phase2 `3ea2680`) was the previous full run: 50 PASS + 2 refusals
(at the time, linked clones on segments were refused). Its table is below.

### What real Proxmox found (fixed on phase2)

| # | bug | found | fixed in |
|---|---|---|---|
| 1 | `PVE::Tools::mkdir_p` doesn't exist on real PVE (only in the stand-in): every ublk map and NBD `map_volume` (containers) died | round 1 | `961a1d9` |
| 2 | a map that failed after connecting leaked the kernel NBD device / owfs-ublk daemon | round 1 | `961a1d9` |
| 3 | `pct` runs Perl in taint mode (`-T`): exec/unlink of values from command output, files, globs died; devices and volumes leaked | round 2 | `46e9425` (plugin tests now run under `perl -T`) |
| 4 | container rollback with the NBD device still attached on the node returned NUL bytes | round 2 | `46e9425` |
| 5 | two storage entries on one cluster listed each other's volumes | round 2 | `46e9425` |
| 6 | offline resize invisible on owfs-seg: `qm resize` activates (maps) the volume at the old size, start reuses that mapping | round 2 | `8319bdb` |
| 7 | stripes/NBD during a rolling chunk-server restart: write lease lost after a migration handover, write-back on close failed, ENOSPC to QEMU, NBD device left connected after a CT stop (ext4 MMP blocks the other node) | round 3 | `3ea2680` |

PVE behaviour worth knowing: after `qm rollback` to a RAM snapshot, qmeventd's
`qm cleanup` for the old QEMU process holds the VM lock for up to 30 s
(`validate.sh` waits for it).

### Round 4: full table

| id | check | result | time | detail |
|---|---|---|---|---|
| owfs-create | owfs: create VM 9101, import Debian cloud image to owfs | PASS | 6s | created 9101 (owfs:vm-9101-disk-0) |
| owfs-boot | owfs: boot, guest write/fsync/read | PASS | 19s | write/fsync/read 64 MiB ok |
| owfs-snap | owfs: snapshot without RAM (s1) | PASS | 2s | ok |
| owfs-snap-ram | owfs: snapshot with RAM (s2, --vmstate 1) | PASS | 3s | ok |
| owfs-rollback-ram | owfs: rollback to s2 (RAM): VM resumes running | PASS | 33s | running, marker at-s2 |
| owfs-rollback | owfs: rollback to s1 (disk only), boot | PASS | 22s | marker before-s1 |
| owfs-delsnap | owfs: delete snapshots s1, s2 | PASS | 3s | ok |
| owfs-migrate-live | owfs: live migration pve1->pve2 while the guest writes | PASS | 15s | writer: 218 -> 257 lines, no gaps |
| owfs-migrate-offline | owfs: offline migration back to pve1 | PASS | 25s | ok |
| owfs-resize-offline | owfs: resize +1G while stopped | PASS | 21s | 4G |
| owfs-resize-online | owfs: resize +1G while running (expected only with ublk) | FAIL (expected) | 1s | TASK ERROR: owfs: online resize needs 'owfs-attach ublk' (QEMU's NBD client can't grow a disk); shut the VM down to resize it |
| owfs-move-disk | owfs: move-disk (running) owfs -> local-lvm -> owfs | PASS | 16s | owfs:vm-9101-disk-0 |
| owfs-vzdump | owfs: vzdump (snapshot mode) to local, restore onto owfs as 9104, boot | PASS | 34s | write/fsync/read 64 MiB ok |
| owfs-clone-full | owfs: full clone 9101 -> 9103, boot | PASS | 27s | write/fsync/read 64 MiB ok |
| owfs-template | owfs: convert 9103 to a template | PASS | 2s | scsi0: owfs:base-9103-disk-0,discard=on,size=4G |
| owfs-clone-linked | owfs: linked clone of template 9103 -> 9102, boot (segments: not offered) | PASS | 22s | write/fsync/read 64 MiB ok |
| owfs-status | owfs: pvesm status / list | PASS | 2s | 8 volumes |
| owfs-destroy | owfs: destroy 9102 9104 9103 9101, volumes gone | PASS | 20s | ok |
| owfs-leaks | owfs: no nbd/ublk devices or volumes left on any node | PASS | 2s | no devices or volumes left |
| owfs-seg-create | owfs-seg: create VM 9201, import Debian cloud image to owfs-seg | PASS | 8s | created 9201 (owfs-seg:vm-9201-disk-0) |
| owfs-seg-boot | owfs-seg: boot, guest write/fsync/read | PASS | 20s | write/fsync/read 64 MiB ok |
| owfs-seg-snap | owfs-seg: snapshot without RAM (s1) | PASS | 5s | ok |
| owfs-seg-snap-ram | owfs-seg: snapshot with RAM (s2, --vmstate 1) | PASS | 4s | ok |
| owfs-seg-rollback-ram | owfs-seg: rollback to s2 (RAM): VM resumes running | PASS | 33s | running, marker at-s2 |
| owfs-seg-rollback | owfs-seg: rollback to s1 (disk only), boot | PASS | 27s | marker before-s1 |
| owfs-seg-delsnap | owfs-seg: delete snapshots s1, s2 | PASS | 2s | ok |
| owfs-seg-migrate-live | owfs-seg: live migration pve1->pve2 while the guest writes | PASS | 16s | writer: 194 -> 233 lines, no gaps |
| owfs-seg-migrate-offline | owfs-seg: offline migration back to pve1 | PASS | 28s | ok |
| owfs-seg-resize-offline | owfs-seg: resize +1G while stopped | PASS | 26s | 4G |
| owfs-seg-resize-online | owfs-seg: resize +1G while running (expected only with ublk) | PASS | 5s |  |
| owfs-seg-move-disk | owfs-seg: move-disk (running) owfs-seg -> local-lvm -> owfs-seg | PASS | 23s | owfs-seg:vm-9201-disk-0 |
| owfs-seg-vzdump | owfs-seg: vzdump (snapshot mode) to local, restore onto owfs-seg as 9204, boot | PASS | 53s | write/fsync/read 64 MiB ok |
| owfs-seg-clone-full | owfs-seg: full clone 9201 -> 9203, boot | PASS | 44s | write/fsync/read 64 MiB ok |
| owfs-seg-template | owfs-seg: convert 9203 to a template | PASS | 3s | scsi0: owfs-seg:vm-9203-disk-0,discard=on,size=5G |
| owfs-seg-clone-linked | owfs-seg: linked clone of template 9203 -> 9202, boot (segments: not offered) | FAIL (expected) | 2s | Linked clone feature is not supported for 'owfs-seg:vm-9203-disk-0' (scsi0) |
| owfs-seg-status | owfs-seg: pvesm status / list | PASS | 2s | 6 volumes |
| owfs-seg-destroy | owfs-seg: destroy 9202 9204 9203 9201, volumes gone | PASS | 11s | ok |
| owfs-seg-leaks | owfs-seg: no nbd/ublk devices or volumes left on any node | PASS | 1s | no devices or volumes left |
| lxc-owfs-create | owfs: LXC container 9301 with rootfs on owfs (4G) | PASS | 7s |  |
| lxc-owfs-io | owfs: start container, write/fsync/read inside | PASS | 8s | /dev/nbd0 3.9G 604M 3.1G 17% / |
| lxc-owfs-snap | owfs: container snapshot + rollback | PASS | 56s | ok |
| lxc-owfs-migrate | owfs: container restart-migration to pve2 and back | PASS | 17s | ok |
| lxc-owfs-destroy | owfs: destroy container | PASS | 4s | ok |
| lxc-owfs-leaks | owfs: no nbd/ublk devices or volumes left on any node | PASS | 1s | no devices or volumes left |
| lxc-owfs-seg-create | owfs-seg: LXC container 9311 with rootfs on owfs-seg (4G) | PASS | 5s |  |
| lxc-owfs-seg-io | owfs-seg: start container, write/fsync/read inside | PASS | 8s | /dev/ublkb0 3.9G 604M 3.1G 17% / |
| lxc-owfs-seg-snap | owfs-seg: container snapshot + rollback | PASS | 57s | ok |
| lxc-owfs-seg-migrate | owfs-seg: container restart-migration to pve2 and back | PASS | 17s | ok |
| lxc-owfs-seg-destroy | owfs-seg: destroy container | PASS | 3s | ok |
| lxc-owfs-seg-leaks | owfs-seg: no nbd/ublk devices or volumes left on any node | PASS | 1s | no devices or volumes left |
| storage-add-remove | pvesm add/status/list/remove of a third entry (owfs-tmp) | PASS | 4s | ok |
| storage-status | pvesm status on every node | PASS | 2s | ok |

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

### Round 5: 2026-12-03 20:52, phase2 `5ef899e` (cluster level 4), stripes/NBD only

The ublk ban was in force on the server after a reboot (wedged ublk devices),
so only `owfs`, LXC on `owfs` and the storage suite ran: **26 PASS + online
resize refused as designed, no leaks**. A first attempt at 20:44 died
mid-run because the server's root filesystem filled up (libvirt paused pve1:
`vda: no space`); `validate.sh` now refuses to start with less than 10 GiB
free.

### Round 6: 2026-12-04 08:36, phase2 `1c3163b` (pvelab `e55165e`), full matrix

Same PVE (pve-manager 9.3.1). **51 PASS + online resize on `owfs` refused as
designed.** Changes from round 4: `owfs-seg-clone-linked` (linked clone of
template 9203 -> 9202, boot, guest write/fsync/read) now PASSes;
`owfs-seg-resize-online` PASSes as before. No ublk/nbd devices, VMs or CTs
left on either node. Raw logs: `/var/lib/pvelab/results/20261204-083602/`.

Found while checking the nodes: Debian trixie has an unrelated 1-Wire package
also named `owfs` (3.2p4+dfsg1-6), which outranks our 0.1.0, so a plain
`apt upgrade` on a Proxmox host would replace the storage package.
`install-owfs.sh` now pins it away (`/etc/apt/preferences.d/owfs-local`,
`o=Debian`, priority -1). For real users the package name or version needs a
fix (reported to the main session).

**Correction (2026-12-04 09:05):** round 6's NBD checks did not test
1c3163b's owfs-nbd. The package's default owfs.env had changed, and dpkg's
conffile prompt read the rest of `install-owfs.sh`'s node script (fed over
ssh stdin) as answers: the default owfs.env (`OWFS_META=127.0.0.1:7000`)
was installed and the owfs-nbd restart never ran, so the old process
(5ef899e) kept serving until the server's kernel reboot, when owfs-nbd came
up pointing at localhost. ublk checks were valid (a fresh owfs-ublk is
started per map). Fixed in pvelab `d2724be`: apt gets `</dev/null` and
`--force-confold`, and the node script must end with a correct OWFS_META and
print `INSTALL_OK`.

### Round 7: 2026-12-04 09:44, phase2 `1c3163b` (pvelab `e55165e`), full matrix

Packages reinstalled with the fixed script at 09:36 (owfs-nbd restarted,
OWFS_META verified). **51 PASS + online resize on `owfs` refused as
designed**, no leaks. Raw logs: `/var/lib/pvelab/results/20261204-094436/`.

### Round 8: 2026-12-04 10:16, phase2 `31fbb1c` (pvelab `3c45524`), full matrix

Packages built from 3c45524 (owfs-volume session/ublk/volume changes from
31fbb1c) and installed at 10:09 with the fixed script. **51 PASS + online
resize on `owfs` refused as designed**, no leaks. phase2 `d5173ff` (offbox,
spdk) changes no owfs-nbd/ublk/volume/client/packaging/plugin code since, so
this result stands for it. Raw logs: `/var/lib/pvelab/results/20261204-101608/`.

### Round 9: 2026-12-04 12:01, phase2 `97bc45d`, full matrix

Packages built from 97bc45d (owfs-client flog/seglog, owfs-volume ublk and
owfs-nbd changes). **51 PASS + online resize on `owfs` refused as
designed**, no leaks. Raw logs: `/var/lib/pvelab/results/20261204-120128/`.

### Round 10: 2026-12-04 12:32, phase2 `238cc41` (+gateway), full matrix

The gateway merge changes the package (owfs-nfsd, owfs-s3d, libowfs_gw.so,
a new default owfs.env) but not the Proxmox data path. The upgrade was the
first real test of the conffile fix: both nodes kept their OWFS_META, the
new default landed as `/etc/owfs/owfs.env.dpkg-dist`, and owfs-nbd restarted
(12:21). **51 PASS + online resize on `owfs` refused as designed**, no
leaks. Raw logs: `/var/lib/pvelab/results/20261204-123219/`.

### Round 11: 2026-12-04 13:35, phase2 `f55270a`, full matrix: 2 FAIL (data loss)

**49 PASS, online resize on `owfs` refused as designed, `lxc-owfs-snap` and
`lxc-owfs-migrate` FAIL.** A container on `owfs` (stripes, NBD) lost writes
around snapshots: after `pct rollback c1`, data written later (through
`pct mount` or a container start) was not in the next snapshot c2, and
rolling back to c2 gave c1's contents. Deterministic (6/6, then 3/3 on
`9d4cd6b`; `scripts/pvelab/ct-snap-loop.sh`). Narrowed without Proxmox
(`scripts/pvelab/nbd-rollback-repro.sh live`, owfsctl + nbd-client): a
snapshot taken while a stripe volume is mapped through owfs-nbd misses
writes that owfs-nbd had already acknowledged as flushed (they were in the
write-ahead log, not yet in the stripes); a rollback also left that log for
the next writer to replay. `owfs-seg` (segments/ublk) and VMs were not
affected. Fixed on stripes (`1e84b99`: snapshot and rollback run as the
writer and fold the log into the stripes first). On phase2 `7fa7f2a` +
stripes `4671095`: `live` repro 3/3, `ct-snap-loop` 5/5 on both storages,
full matrix **52/52** (`/var/lib/pvelab/results/20261204-155740/`).

### Round 12: 2026-12-04 17:39, phase2 `d9527ba`, reproducers + full matrix

Packages built from pvelab `6a14997` (= phase2 d9527ba, which carries the
stripes snapshot/rollback fix `1e84b99`/`f6200dd`/`8914c5a`), installed on
both nodes. `nbd-rollback-repro.sh live` 3/3 and default 1/1 PASS;
`ct-snap-loop.sh` 5/5 on `owfs` and 5/5 on `owfs-seg`. Full matrix
**51 PASS + online resize on `owfs` refused as designed**, no leaks; the
round 11 failures (`lxc-owfs-snap`, `lxc-owfs-migrate`) pass. Raw logs:
`/var/lib/pvelab/results/20261204-175353/`.

### Round 13: 2026-12-04 18:31, phase2 `aee91b7`, full matrix

Packages built from pvelab `48fd399` (= phase2 aee91b7: +rdma DPDK,
+latency). **51 PASS + online resize on `owfs` refused as designed**, no
leaks. Raw logs: `/var/lib/pvelab/results/20261204-184615/`.

### Round 14: 2026-12-04 19:12, phase2 `fa5adef`, full matrix

Packages built from pvelab `e411585` (= phase2 fa5adef: ublk host changes,
seglog). **51 PASS + online resize on `owfs` refused as designed**, no
leaks. Raw logs: `/var/lib/pvelab/results/20261204-192227/`.

### Round 15: 2026-12-04 20:11, phase2 `abb274b`, full matrix

Packages built from abb274b (lease generation fencing in the volume
session, ublk host daemon changes). **51 PASS + online resize on `owfs`
refused as designed**, no leaks. Raw logs:
`/var/lib/pvelab/results/20261204-201200/`.

### Round 16: 2026-12-04 21:13, phase2 `a63aeae`, full matrix

Packages built from a63aeae (ublk host daemon: socket bind without
touching the umask). **51 PASS + online resize on `owfs` refused as
designed**, no leaks. Raw logs: `/var/lib/pvelab/results/20261204-211342/`.

### Round 17: 2026-12-04 23:44, phase2 `f56b9aa`, full matrix

Packages built from f56b9aa (segment read path changes; the meta lease
handover fix lives in the shared cluster's meta servers, which this run
did not redeploy). **51 PASS + online resize on `owfs` refused as
designed**, no leaks. Raw logs: `/var/lib/pvelab/results/20261204-234437/`.

### Round 18: 2026-12-05 00:11, phase2 `a07ff2f`, full matrix

Packages built from pvelab `9b02b8f` (= phase2 a07ff2f: client cache
degraded small reads, manager newest-epoch repair). **51 PASS + online
resize on `owfs` refused as designed**, no leaks. Raw logs:
`/var/lib/pvelab/results/20261205-001157/`.

### Round 19: 2026-12-05 01:13, phase2 `c8240e7`, reproducers + full matrix

Packages built from c8240e7 (stripes: a reader rechecks the log mark after
replaying, the rollback race fix; seglog read hedging). Snapshot
reproducers: `nbd-rollback-repro.sh live` 3/3 and default 1/1 PASS,
`ct-snap-loop.sh` 5/5 on `owfs` and 5/5 on `owfs-seg`. Full matrix
**51 PASS + online resize on `owfs` refused as designed**, no leaks. Raw
logs: `/var/lib/pvelab/results/20261205-012644/`.

### Round 20: 2026-12-05 04:10, server cluster on phase2 `22bcffa`, full matrix

Same node packages as round 19 (c8240e7, whose client code equals
22bcffa's); the shared cluster had just been redeployed to phase2 22bcffa
(03:57), so for the first time its metadata servers carry the lease handover
fix (`f56b9aa`, a handed-over write lease is reserved for the client that
asked). Live migration is the check that exercises it: on `owfs` 20 s
(writer 200 → 236 lines, no gaps), on `owfs-seg` 17 s (151 → 170, no gaps);
offline and container migrations pass. **51 PASS + online resize on `owfs`
refused as designed**, no leaks. Raw logs:
`/var/lib/pvelab/results/20261205-041053/`.

### Round 21: 2026-12-05 05:36, phase2 `d62529e`, reproducers + full matrix

Packages built from d62529e (stripe writes return at k+1 durable shards,
seglog and session changes, cleaner purge fix) on both nodes; the server
cluster stays on 22bcffa. Snapshot reproducers: `nbd-rollback-repro.sh
live` 3/3 and default 1/1, `ct-snap-loop.sh` 5/5 on `owfs` and 5/5 on
`owfs-seg`. Full matrix **51 PASS + online resize on `owfs` refused as
designed**, no leaks. Raw logs: `/var/lib/pvelab/results/20261205-054939/`.

### Round 22: 2026-12-05 06:10, package rename `owfs` → `owfs-storage` (gateway `5f5da3c`), real upgrade + full matrix

Built from a local merge of pvelab `5a63d76` + gateway `5f5da3c` (phase2
d62529e + the package rename), not on phase2 yet. Both nodes had the old
`owfs` + plugin installed, owfs-nbd enabled and running, and an edited
`/etc/owfs/owfs.env`. Installed with deploy-server.sh's options
(`DEBIAN_FRONTEND=noninteractive apt-get install -y --force-confdef
--force-confold`, stdin /dev/null), both debs in one call:

| check | pve1 | pve2 |
|---|---|---|
| apt exit code, prompts | 0, none (19 s) | 0, none (20 s) |
| packages after | `owfs` config-files, `owfs-storage` installed, plugin upgraded | same |
| owfs-nbd | stopped by the old prerm, started by owfs-storage's postinst after 1.7 s ("owfs-storage: starting owfs-nbd.service ...") | same, 1.9 s |
| `owfs.env` | byte-identical (OWFS_META kept) | same |
| both owfs storages | active | active |
| `apt purge owfs` afterwards | | the old package's conffile is marked obsolete; `owfs.env` and the token stay, owfs-nbd keeps running |

Installing `owfs-storage` alone on a PVE node (as deploy-server.sh does on
the server, which has no plugin) makes apt remove `libpve-storage-owfs-perl`
together with the old `owfs` (`apt-get install -s`): on PVE, install both
debs in one call (install-owfs.sh does). Note that owfs-nbd restarts on
every package install anyway, so running NBD guests see a ~2 s pause.

Full matrix afterwards: **51 PASS + online resize on `owfs` refused as
designed**, no leaks. Raw logs: `/var/lib/pvelab/results/20261205-061201/`
(its summary header says "built from d62529e": that marker is written by
install-owfs.sh, which this manual install bypassed).

### Round 23: 2026-12-05 07:18, phase2 `b1f7b9f` on a level-19 cluster, three storages

First run against the shared cluster at its full feature level (19, deployed
phase2 bb65abb at 07:10). Node packages from pvelab `792f59a`: phase2 b1f7b9f
(first round on the renamed `owfs-storage` package from phase2 itself) plus
the plugin change for Track A (disks are always created with an explicit
`--layout`; an entry without `owfs-layout` is stripes).

New storage **`owfs-segnbd`: segments attached over NBD** (`--owfs-layout
segments`, default attach). Until now the lab ran segments only over ublk;
NBD is the plugin's default attach and what a storage created after Track A's
flip will use. It gets the full VM suite (921x) and an LXC suite (9321).

- Snapshot reproducers: `nbd-rollback-repro.sh live` 3/3 and default 1/1;
  `ct-snap-loop.sh` 5/5 on each of `owfs`, `owfs-seg`, `owfs-segnbd`.
- Full matrix, 78 checks: **76 PASS + online resize refused on `owfs` and
  `owfs-segnbd`** (QEMU's NBD client can't grow a disk; with `owfs-attach
  ublk` it works). On `owfs-segnbd` everything else passes: boot and guest
  I/O, snapshots with and without RAM, rollbacks, live migration while the
  guest writes, offline migration, offline resize, move-disk, vzdump +
  restore, full clone, template + linked clone, containers incl. snapshot,
  rollback and migration.
- New check `storage-default-layout`: a storage entry without `owfs-layout`
  creates a stripe volume and lists it.
- The summary marks `owfs-resize-online` as plain FAIL: validate.sh read the
  attach mode from the next storage entry. Fixed in validate.sh (it now reads
  the storage's own stanza); the refusal itself is the documented one.

Raw logs: `/var/lib/pvelab/results/20261205-073937/`.

