#!/usr/bin/env bash
# Run owfs on Linux (io_uring, raw block devices) from macOS via a Lima VM.
#
#   scripts/vm.sh create   # one-time: raw 4 GiB disk + Ubuntu VM (repo mounted read-only)
#   scripts/vm.sh setup    # one-time: toolchain inside the VM
#   scripts/vm.sh test     # sync repo into the VM and run the full suite,
#                          # including the raw-device test against /dev/vdb
#   scripts/vm.sh e2e      # whole cluster + FUSE mount + crash/failure checks
#   scripts/vm.sh volumes  # NBD volumes, ext4 on /dev/nbd0, Proxmox plugin + QEMU tools
#   scripts/vm.sh heal     # self-healing: kill nodes, manager rebuilds + rebalances
#   scripts/vm.sh ha       # 3 metadata servers (Raft): kill leaders under load
#   scripts/vm.sh bench-ublk  # fio: same volume via kernel NBD vs ublk
#   scripts/vm.sh shell    # shell in the VM's copy of the repo
#
# The repo is copied to the VM's own disk before building: building on the
# host mount is slow, and the mount is read-only on purpose.
set -euo pipefail

VM=owfs
DISK=owfs-nvme
REPO="$(cd "$(dirname "$0")/.." && pwd)"
DEV=/dev/vdb

in_vm() { limactl shell --workdir / "$VM" -- bash -lc "$1"; }

case "${1:-test}" in
create)
  limactl disk create "$DISK" --size 4GiB --format raw
  limactl create --name="$VM" --vm-type=vz --cpus=4 --memory=6 --disk=30 \
    --mount-only "$REPO" \
    --set ".additionalDisks=[{\"name\":\"$DISK\",\"format\":false}]" \
    --tty=false template:ubuntu-lts
  limactl start "$VM" --tty=false
  ;;
setup)
  in_vm "sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq build-essential rsync fuse3 qemu-utils nbd-client libjson-perl libclang-dev clang >/dev/null"
  in_vm "command -v cargo >/dev/null || curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal >/dev/null"
  # Dev VM only: let the unprivileged user own the scratch disk.
  in_vm "sudo chown \$(id -u) $DEV"
  in_vm "cargo --version"
  ;;
test)
  in_vm "rsync -a --delete --exclude target '$REPO/' ~/owfs/"
  in_vm "sudo chown \$(id -u) $DEV"   # udev resets ownership on reboot
  in_vm "cd ~/owfs && cargo test 2>&1 | grep -E '^test |result:|panicked|error' "
  echo "--- raw block device ($DEV) on every backend"
  in_vm "cd ~/owfs && OWFS_TEST_DEVICE=$DEV cargo test -q -p owfs-chunkserver real_block_device -- --nocapture 2>&1 | grep -E 'real device|result:|panicked'"
  ;;
e2e)
  in_vm "rsync -a --delete --exclude target '$REPO/' ~/owfs/"
  in_vm "sudo chown \$(id -u) $DEV"
  in_vm "cd ~/owfs && cargo build -q --release && scripts/e2e-fuse.sh $DEV"
  ;;
volumes)
  in_vm "rsync -a --delete --exclude target '$REPO/' ~/owfs/"
  in_vm "sudo chown \$(id -u) $DEV"
  in_vm "cd ~/owfs && cargo build -q --release && scripts/e2e-volumes.sh $DEV"
  ;;
heal)
  in_vm "rsync -a --delete --exclude target '$REPO/' ~/owfs/"
  in_vm "sudo chown \$(id -u) $DEV"
  in_vm "cd ~/owfs && cargo build -q --release && scripts/e2e-heal.sh $DEV"
  ;;
ha)
  in_vm "rsync -a --delete --exclude target '$REPO/' ~/owfs/"
  in_vm "cd ~/owfs && cargo build -q --release && scripts/e2e-ha.sh"
  ;;
bench-ublk)
  in_vm "rsync -a --delete --exclude target '$REPO/' ~/owfs/"
  in_vm "sudo chown \$(id -u) $DEV"
  in_vm "cd ~/owfs && cargo build -q --release && scripts/bench-ublk-vs-nbd.sh $DEV"
  ;;
shell)
  limactl shell --workdir / "$VM" -- bash -lc "cd ~/owfs && exec bash"
  ;;
*)
  echo "usage: $0 {create|setup|test|e2e|volumes|heal|ha|bench-ublk|shell}" >&2
  exit 2
  ;;
esac
