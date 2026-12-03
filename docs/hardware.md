# Hardware and deployment plan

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
