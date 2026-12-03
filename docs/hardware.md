# Hardware and deployment plan

## Actual server: dev-server (dev-server)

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
- Deployed (2026-12-03): `owfs-setup-single-node`, 5 drives, 3+2, address
  172.16.1.12. Select drives by model (`/dev/disk/by-id`), never by index.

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
