# Hardware and deployment plan

## Actual server: the dev server

- Ubuntu 26.04, kernel 7.0, 32 cores, 247 GB RAM.
- Data: 6 × KIOXIA CD6 7.68 TB. **nvme0n1 (KCD61LUL7T68, fw 8001) is faulty or
  misconfigured**: ~130× slower than the others, 2383 controller error-log
  entries. The other five (KCD6XLUL7T68, fw 8002/8003) do ~735k random-read
  IOPS and 2.8 GB/s each. All links negotiate PCIe Gen3 x4, not Gen4 (slot or
  riser), which caps each drive near 3 GB/s.
- Boot: 2 × Micron 9300 3.84 TB in md RAID1 + LVM (never used by owfs).
- Network: 2 × ConnectX-5 dual-port 100G (user: all four ports cabled).
  - Card 1 (PCIe 41:00.x): ens3f0np0 / ens3f1np1 = rocep65s0f0 / rocep65s0f1 (udev names; `mlx5_0` / `mlx5_1` on some boots: use `rdma link` to map netdev to device), link up
    at 100G over QSFP28 DAC (100G Base-CR4), 172.16.1.12 / .20 by DHCP,
    RoCE v2 works (ib_write_bw between the two ports: 111 Gb/s).
  - Card 2 (PCIe c4:00.x): ens2f0np0 / ens2f1np1 = mlx5_2 / mlx5_3 report
    **"No cable"**: no module detected in either QSFP cage (2026-12-03).
    Physical: reseat or swap the cables.
  - Each card is in a PCIe Gen3 x16 slot: 126 Gb/s per card, so one
    dual-port card can't run both ports at 100G at once. ~200G+ of traffic
    needs both cards.
  - Also Broadcom BCM57414 25G and BCM5720 1G ports.
- **Chassis: Dell PowerEdge R6515** (board 07PXPY), NVMe backplane. Drive
  bays are PCIe hot-plug slots 160–169 (`/sys/bus/pci/slots/*/address`):
  166 = 43:00 (nvme1), 167 = 42:00 (nvme0), 168 = 45:00 (nvme3), 169 = 44:00
  (nvme2), 164 = c8:00 (nvme7), 165 = c7:00 (nvme6), 160 = 81:00 (nvme5),
  161 = 82:00 (nvme4); 162/163 (c6:00, c5:00) empty. No slot attention
  indicator.
- **Locate LEDs**: one per bay through the kernel's PCIe NPEM/_DSM LED
  driver, `/sys/class/leds/<pci-addr>:enclosure:locate` (brightness 0/1,
  root). Only "locate" (no fail/ok indications). No ledmon/ledctl,
  ipmitool, racadm or SES enclosure on the host: the sysfs LED class is the
  way (`owfsctl drive locate`).
- **Drive identity and SMART** (read-only survey 2026-12-03): sysfs gives
  model/serial/firmware/PCI address/wwid without root; `nvme smart-log` /
  the admin ioctl give health (root). nvme0's SMART is clean (critical
  warning 0, media errors 0, spare 100 %, 15115 power-on hours, 88 unsafe
  shutdowns); its 2386 error-log entries are admin-queue invalid-opcode
  noise (nvme1, healthy, has 77 of the same). So SMART alone doesn't flag
  it: only its latency against its peers does (docs/design-drive-health.md).
- **owfs's own reader agrees** (`owfs-chunkserver --drive-info`, read-only,
  all 8 drives, 2026-12-04): every slot, PCI address and locate LED above
  resolves; SMART clean everywhere; error-log classification gives 0 drive
  errors on every drive (nvme0's 2386 entries included). Two things the
  policy has to live with: (1) nvme0 reports model **KCD61LUL7T68**, its
  five peers **KCD6XLUL7T68**, so "same-model peers" alone would leave it
  unjudged; the manager falls back to all loaded drives when a model has
  fewer than 2 peers. (2) `/dev/nvmeN` names move between boots (the boot
  Microns were nvme4/nvme7, now nvme4/nvme5): identity is serial + slot.
  The Microns' error log holds 63 entries (`seen` 63 of 64 counted).
- Deployed (2026-12-03): `owfs-setup-single-node`, 5 drives, 3+2, address
  172.16.1.12. Select drives by model (`/dev/disk/by-id`), never by index.

## Clients off the storage server

Production clients run on other hosts; storage CPUs should only do storage.
Until a second machine exists, `scripts/offbox-vm.sh` makes one inside
dev-server, and the benchmark scripts treat it like any other host.

### Stand-ins on dev-server until a second machine exists

**Both card-1 ports are off limits for passthrough.** Each carries a default
route via 172.16.1.190 (`ens3f0np0` is also the cluster's data port), and the
server's internet access, and with it ZeroTier (the only SSH path), depends
on them. Neither PF may be unbound from mlx5 or reconfigured. Card 2 has no
link.

- **Offbox VM (`scripts/offbox-vm.sh`), needs SR-IOV.** KVM, Ubuntu 26.04
  cloud image, 16 vCPUs pinned 1:1 to physical cores 8–15 and their SMT
  siblings (24–31), 16 GiB RAM, under `/var/lib/offbox`; plain QEMU (no
  libvirt, so the Proxmox lab VMs are untouched); an SR-IOV VF of
  `ens3f1np1` passed through (VFIO), RDMA inside the guest. The script
  refuses any device with a host address, route or link, and any PF unless
  told otherwise. **SR-IOV is off in card 1's firmware** (fw 16.26.4012: no
  SR-IOV capability in `lspci`, no `sriov_numvfs`). Turning it on is
  `mstconfig -d 41:00.0 set SRIOV_EN=1 NUM_OF_VFS=2` (mstflint) plus a
  firmware reset or reboot, which drops both ports and so the routes, the
  cluster and remote access for a minute. That needs a maintenance window
  and console access. After that, `echo 2 > sriov_numvfs` on the PF creates
  VFs without resetting its link.
- **Namespace clients (`scripts/offbox-netns.sh`), no NIC changes.** A
  network namespace with a macvlan on `ens3f1np1`, clients pinned to cores
  8–15/24–31. In the namespace the cluster's address isn't local, so TCP and
  RoCE go port 2 → switch → port 1: the real wire, not NIC loopback, but the
  same kernel. Two pinned entries make the path symmetric: a permanent
  neighbour for the cluster address (port 1's MAC) in the namespace, because
  with `arp_ignore=0` port 2 answers ARP for it too; and a /32 host route to
  the namespace's address via port 1, because the host otherwise answers via
  port 2, and a macvlan never receives its parent's own frames.
- **Pinned CPUs only** (`CLIENT_CPUS`, `STORAGE_CPUS`): clients and the
  cluster's services on disjoint cores, RDMA still via NIC loopback.
- While any of these runs, the cluster's services are confined to the other
  cores (0–7, 16–23) with `systemctl set-property --runtime ... AllowedCPUs=`,
  undone on exit. This CPU has one NUMA node, so there is no memory domain
  to split. Memory bandwidth, L3 and card 1's PCIe link (Gen3 x16, ~126 Gb/s
  each direction) stay shared.

```sh
sudo scripts/offbox-vm.sh image        # once (download + provision)
scripts/remote.sh bench 'sudo CLIENT_CPUS=8-15,24-31 STORAGE_CPUS=0-7,16-23 scripts/bench-cpu.sh 8'
scripts/remote.sh bench 'sudo scripts/offbox-netns.sh up && sudo CLIENT_NETNS=offbox CLIENT_CPUS=8-15,24-31 STORAGE_CPUS=0-7,16-23 scripts/bench-cpu.sh 8; sudo scripts/offbox-netns.sh down'
```

### What a real second (client) host needs

| | Need | Why |
|---|---|---|
| NIC | ConnectX-5 (or newer) 100G, RoCE v2; a ConnectX-4 Lx 25G works at its rate | RDMA data path; without RDMA clients fall back to TCP (~5–7 GiB/s per port, 2–3× the CPU) |
| PCIe | Gen3 x16 or Gen4 x8+ per card, slot on the CPU, not the chipset | one 100G port needs ~13 GB/s of PCIe |
| Cabling | QSFP28 100G DAC (≤ 3 m) or AOC/optics to the switch; or straight to a free port on the storage server (point-to-point /30, no switch) | card 2 on dev-server (ens2f0/ens2f1) is free once its cables are seated |
| Switch | 100G ports on the same L2 as the storage address (172.16.1.0/24 today). For RoCE under load: PFC on one priority (lossless) or ECN/DCQCN; jumbo frames (MTU 9000 → RoCE MTU 4096) set on switch, storage port and client together | today MTU is 1500 (RoCE MTU 1024) and the fabric is lossy: fine for one client, drops hurt with many |
| OS | Linux 6.x+ with `ublk_drv` (Ubuntu 26.04 like the server keeps the same glibc for copied binaries), `rdma-core`, `linux-modules-extra` (mlx5_ib) | ublk block devices, verbs |
| owfs | the `owfs` package (or `owfs-ublk` + `owfsctl` binaries of the cluster's version), `/etc/owfs/owfs.env` (`OWFS_META=` metadata URLs) and `/etc/owfs/token` copied from the cluster (mode 600) | clients find metadata and authenticate |
| Bench tools | `fio`, `sysstat` (pidstat), passwordless `sudo`, ssh from the storage server's root (key) | the benchmark scripts drive it from the storage server |

Check it before benchmarking:

```sh
rdma link                                      # port ACTIVE, LINK_UP
ib_write_bw -R -d <dev> -s 1048576 -q 4 172.16.1.12   # (server side: ib_write_bw -R -d rocep65s0f0) ~90+ Gb/s
sudo owfsctl health                            # reaches metadata with the token
sudo owfs-ublk map <test volume>               # then unmap
```

Run the benchmarks from the storage server, clients over ssh:

```sh
scripts/remote.sh bench 'sudo CLIENT_HOST=me@client CLIENT_SSH_OPTS="-i /root/.ssh/client" scripts/bench-cpu.sh 8'
scripts/remote.sh bench 'sudo CLIENT_HOST=me@client scripts/bench-aggregate.sh 8'
```

With several client hosts, the cluster's node labels don't change (clients
aren't nodes); what changes is load: run one `bench-*` per client host at
once and add the throughputs.

## Target storage server (first deployment)

- Separate boot disk.
- 6 NVMe drives for owfs.
- 2 × ConnectX-5, dual-port 100 GbE each.
- OS: Proxmox VE 9 (Debian 13), or plain Debian 13. Recent kernel needed for
  io_uring features and ublk.

Layout via `owfs-setup-single-node`:

- One chunk server per NVMe drive (6), erasure coding 4+2: any 2 drives can fail.
- 3 Raft metadata servers on small partitions of the first three drives.
- Manager, NBD daemon, cluster token.
- Failure domain on one server is the **drive** (no labels needed). With one
  server, losing the server loses access (not data).
- When servers are added: label every node with its server
  (`owfsctl node domain <id> <server>`). With 3+ servers, 4+2 stripes are
  spread 2 per server and the manager moves existing data to match;
  `owfsctl health` says when every stripe survives a whole-server failure.

```sh
owfs-setup-single-node --drives "/dev/nvme0n1 ... /dev/nvme5n1" --address <storage-ip>          # dry run
owfs-setup-single-node --drives "..." --address <storage-ip> --apply
scripts/bench-single-node.sh
```

## Existing Proxmox hosts

- Currently run Ceph over a Linux bridge.
- Dual ConnectX-4 per host, bonded for failover.
- Plan: owfs storage traffic on the same bonded storage network. Each Proxmox
  host runs `owfs-nbd` and the plugin (`libpve-storage-owfs-perl`).

## Validation checklist for the first run

- [ ] Raw NVMe sequential/random read/write per drive (fio baseline)
- [ ] `bench-single-node.sh` with io_uring, with and without `--spin`
- [ ] Pull a drive under load: rebuild completes, data verifies
- [ ] Proxmox: create VM on owfs, snapshot, rollback, linked clone, live migrate
- [ ] Network: NBD client on a Proxmox host over 100 GbE
- [ ] Later: RDMA transport, ublk
