#!/usr/bin/env bash
# Kubernetes test bed for the owfs CSI driver: two small VMs with k3s
# (server + agent) on their own libvirt network, an owfs cluster inside the
# first VM, the driver image built from this tree's release binaries.
# Everything lives under /var/lib/csi; nothing Kubernetes runs on the host.
#
# Run ON the dev server, from a synced tree (scripts/remote.sh syncs it):
#
#   scripts/csi-vm.sh up        # network, VMs, k3s, snapshot CRDs/controller
#   scripts/csi-vm.sh owfs      # (re)start the in-VM owfs cluster (k1, 10.78.0.11)
#   scripts/csi-vm.sh image     # build owfs/csi:dev from target/release, import on both nodes
#   scripts/csi-vm.sh deploy    # apply deploy/csi with the cluster secret
#   scripts/csi-vm.sh sanity    # csi-sanity against owfs-csi --mode all in k1
#   scripts/csi-vm.sh e2e       # PVC/pod tests (scripts/csi-e2e.sh) in the VMs
#   scripts/csi-vm.sh all       # all of the above
#   scripts/csi-vm.sh ssh k1|k2 [cmd]
#   scripts/csi-vm.sh down      # destroy VMs and network, keep the base image
#
# Release binaries first: scripts/remote.sh cargo build --release -p owfs-csi -p owfs-volume -p owfs-meta -p owfs-chunkserver
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
D=/var/lib/csi
NET=owfs-csi
BR=virbr-owfscsi
SUB=10.78.0
IMG_URL=https://cloud-images.ubuntu.com/releases/26.04/release/ubuntu-26.04-server-cloudimg-amd64.img
BASE=$D/images/ubuntu-26.04.img
KEY=$D/id_ed25519
VMS=(k1 k2)
declare -A IP=([k1]=$SUB.11 [k2]=$SUB.12)
declare -A MAC=([k1]=52:54:00:78:00:11 [k2]=52:54:00:78:00:12)
declare -A MEM=([k1]=8192 [k2]=4096)
declare -A CPU=([k1]=4 [k2]=2)
SNAP_VER=v8.2.1
# Device attach method on the nodes: nbd while owfs-ublk is banned on the
# dev server (board, 2026-12-03); ublk is the driver's default.
ATTACH=${ATTACH:-nbd}
REL=$ROOT/target/release

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
SSHO=(-i $KEY -o IdentitiesOnly=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o LogLevel=ERROR -o ConnectTimeout=5)
vssh() { local vm=$1; shift; ssh "${SSHO[@]}" csi@${IP[$vm]} "$@"; }
vscp() { local vm=$1; shift; local dst=$1; shift; scp -q "${SSHO[@]}" "$@" csi@${IP[$vm]}:$dst; }
kc() { vssh k1 sudo k3s kubectl "$@"; }

net_up() {
  if sudo virsh net-info $NET >/dev/null 2>&1; then
    sudo virsh net-start $NET >/dev/null 2>&1 || true
    return
  fi
  local hosts=""
  for vm in "${VMS[@]}"; do hosts+="<host mac='${MAC[$vm]}' name='csi-$vm' ip='${IP[$vm]}'/>"; done
  cat >$D/net.xml <<EOF
<network>
  <name>$NET</name>
  <forward mode='nat'/>
  <bridge name='$BR' stp='off' delay='0'/>
  <ip address='$SUB.1' netmask='255.255.255.0'>
    <dhcp><range start='$SUB.100' end='$SUB.200'/>$hosts</dhcp>
  </ip>
</network>
EOF
  sudo virsh net-define $D/net.xml >/dev/null
  sudo virsh net-start $NET >/dev/null
}

vm_up() {
  local vm=$1 name=csi-$1
  if sudo virsh dominfo $name >/dev/null 2>&1; then
    sudo virsh start $name >/dev/null 2>&1 || true
    return
  fi
  qemu-img create -q -f qcow2 -F qcow2 -b $BASE $D/vms/$name.qcow2 40G
  cat >$D/vms/$name-user-data <<EOF
#cloud-config
hostname: csi-$vm
users:
  - name: csi
    sudo: ALL=(ALL) NOPASSWD:ALL
    shell: /bin/bash
    ssh_authorized_keys: ["$(cat $KEY.pub)"]
ssh_pwauth: false
package_update: false
EOF
  sudo virt-install --name $name --memory ${MEM[$vm]} --vcpus ${CPU[$vm]} --cpu host-passthrough \
    --disk path=$D/vms/$name.qcow2,bus=virtio --import --osinfo detect=on,require=off \
    --network network=$NET,mac=${MAC[$vm]},model=virtio \
    --cloud-init user-data=$D/vms/$name-user-data --graphics none --noautoconsole >/dev/null
}

wait_ssh() {
  for _ in $(seq 120); do vssh $1 true 2>/dev/null && return; sleep 2; done
  echo "csi-$1 not reachable over ssh" >&2; exit 1
}

provision() {
  local vm=$1
  vssh $vm 'cloud-init status --wait >/dev/null 2>&1 || true
    if ! sudo modprobe ublk_drv 2>/dev/null || ! sudo modprobe nbd 2>/dev/null; then
      sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq linux-modules-extra-$(uname -r) >/dev/null
      sudo modprobe ublk_drv; sudo modprobe nbd
    fi
    printf "ublk_drv\nnbd\n" | sudo tee /etc/modules-load.d/owfs.conf >/dev/null
    command -v mkfs.xfs >/dev/null && command -v nbd-client >/dev/null || {
      sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq xfsprogs nbd-client >/dev/null; }'
}

k3s_up() {
  if ! vssh k1 'systemctl is-active --quiet k3s'; then
    vssh k1 "curl -sfL https://get.k3s.io | sudo INSTALL_K3S_EXEC='server --disable traefik --node-ip ${IP[k1]} --write-kubeconfig-mode 644' sh - >/dev/null"
  fi
  local tok; tok=$(vssh k1 sudo cat /var/lib/rancher/k3s/server/node-token)
  if ! vssh k2 'systemctl is-active --quiet k3s-agent'; then
    vssh k2 "curl -sfL https://get.k3s.io | sudo K3S_URL=https://${IP[k1]}:6443 K3S_TOKEN=$tok INSTALL_K3S_EXEC='agent --node-ip ${IP[k2]}' sh - >/dev/null"
  fi
  for _ in $(seq 60); do [ "$(kc get nodes --no-headers 2>/dev/null | grep -c ' Ready')" = 2 ] && break; sleep 2; done
  kc get nodes
  say "VolumeSnapshot CRDs + snapshot controller ($SNAP_VER)"
  local u=https://raw.githubusercontent.com/kubernetes-csi/external-snapshotter/$SNAP_VER
  for f in client/config/crd/snapshot.storage.k8s.io_volumesnapshotclasses.yaml \
           client/config/crd/snapshot.storage.k8s.io_volumesnapshotcontents.yaml \
           client/config/crd/snapshot.storage.k8s.io_volumesnapshots.yaml \
           deploy/kubernetes/snapshot-controller/rbac-snapshot-controller.yaml \
           deploy/kubernetes/snapshot-controller/setup-snapshot-controller.yaml; do
    kc apply -f $u/$f >/dev/null
  done
}

cmd_up() {
  sudo mkdir -p $D/images $D/vms && sudo chown -R "$(id -u):$(id -g)" $D
  [ -f $KEY ] || ssh-keygen -q -t ed25519 -N '' -f $KEY
  if [ ! -f $BASE ]; then say "downloading Ubuntu 26.04 cloud image"; curl -sfL -o $BASE.part $IMG_URL && mv $BASE.part $BASE; fi
  say "network $NET ($SUB.0/24) and VMs"
  net_up
  for vm in "${VMS[@]}"; do vm_up $vm; done
  for vm in "${VMS[@]}"; do wait_ssh $vm; provision $vm; done
  say "k3s"
  k3s_up
}

# owfs inside k1: 6 chunk servers on image files, one metadata server,
# a manager; systemd units so they survive VM reboots.
cmd_owfs() {
  say "owfs cluster in csi-k1 (${IP[k1]})"
  for vm in "${VMS[@]}"; do
    vscp $vm /tmp/ $REL/owfs-meta $REL/owfs-chunkserver $REL/owfs-manager $REL/owfsctl $REL/owfs-ublk $REL/owfs-nbd $REL/owfs-csi
    vssh $vm 'sudo install -m 755 /tmp/owfs-{meta,chunkserver,manager,ublk,nbd,csi} /tmp/owfsctl /usr/local/bin/'
  done
  local ip=${IP[k1]}
  vssh k1 "set -e
    sudo mkdir -p /var/lib/owfs /etc/owfs
    [ -s /etc/owfs/token ] || head -c 32 /dev/urandom | base64 | sudo tee /etc/owfs/token >/dev/null
    sudo chmod 600 /etc/owfs/token
    echo OWFS_META=http://$ip:7000 | sudo tee /etc/owfs/owfs.env >/dev/null
    for i in 1 2 3 4 5 6; do
      printf \"[Service]\\nExecStart=/usr/local/bin/owfs-chunkserver --listen $ip:720\$i --device /var/lib/owfs/cs\$i.img --create-size 4G\\nRestart=on-failure\\n[Install]\\nWantedBy=multi-user.target\\n\" | sudo tee /etc/systemd/system/owfs-cs\$i.service >/dev/null
    done
    CS=''; for i in 1 2 3 4 5 6; do CS=\"\$CS --chunkserver http://$ip:720\$i\"; done
    FMT=''; [ -f /var/lib/owfs/meta.img ] || { sudo truncate -s 512M /var/lib/owfs/meta.img; FMT=--format; }
    printf \"[Service]\nExecStart=/usr/local/bin/owfs-meta --listen $ip:7000 --device /var/lib/owfs/meta.img \$CS --layout 4+2\nRestart=on-failure\n[Install]\nWantedBy=multi-user.target\n\" | sudo tee /etc/systemd/system/owfs-meta.service >/dev/null
    printf '[Service]\nExecStart=/usr/local/bin/owfs-manager --meta http://$ip:7000\nRestart=on-failure\n[Install]\nWantedBy=multi-user.target\n' | sudo tee /etc/systemd/system/owfs-manager.service >/dev/null
    sudo systemctl daemon-reload
    for i in 1 2 3 4 5 6; do sudo systemctl enable -q owfs-cs\$i; sudo systemctl restart owfs-cs\$i; done
    for i in 1 2 3 4 5 6; do curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null http://$ip:720\$i/health; done
    if [ -n \"\$FMT\" ]; then
      sudo /usr/local/bin/owfs-meta --listen $ip:7000 --device /var/lib/owfs/meta.img \$CS --layout 4+2 --format &
      P=\$!; curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null http://$ip:7000/health; sudo kill \$P; wait \$P || true
    fi
    sudo systemctl enable -q owfs-meta owfs-manager; sudo systemctl restart owfs-meta owfs-manager
    curl -s --retry 50 --retry-connrefused --retry-delay 0 --retry-max-time 20 -o /dev/null http://$ip:7000/health
    sudo owfsctl status"
  # The token for k2 (and the Kubernetes secret).
  vssh k1 sudo cat /etc/owfs/token | vssh k2 'sudo mkdir -p /etc/owfs && sudo tee /etc/owfs/token >/dev/null && sudo chmod 600 /etc/owfs/token'
  vssh k2 "echo OWFS_META=http://$ip:7000 | sudo tee /etc/owfs/owfs.env >/dev/null"
}

cmd_image() {
  say "driver image owfs/csi:dev"
  local ctx; ctx=$(mktemp -d)
  cp $REL/owfs-csi $REL/owfs-ublk $REL/owfs-nbd $REL/owfsctl $ROOT/deploy/csi/Dockerfile.prebuilt $ctx/
  vssh k1 'command -v podman >/dev/null || { sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq podman >/dev/null; }; rm -rf ~/img && mkdir ~/img'
  vscp k1 '~/img/' $ctx/*
  rm -rf $ctx
  vssh k1 'cd ~/img && sudo podman build -q -f Dockerfile.prebuilt -t docker.io/owfs/csi:dev . >/dev/null && sudo podman save --format oci-archive -o /tmp/owfs-csi.tar docker.io/owfs/csi:dev && sudo chmod 644 /tmp/owfs-csi.tar && sudo k3s ctr images import /tmp/owfs-csi.tar >/dev/null'
  vssh k1 'cat /tmp/owfs-csi.tar' | vssh k2 'cat >/tmp/owfs-csi.tar && sudo k3s ctr images import /tmp/owfs-csi.tar >/dev/null'
  vssh k1 'sudo k3s ctr images ls -q | grep owfs/csi'
}

cmd_deploy() {
  say "deploy driver"
  local tok; tok=$(vssh k1 sudo cat /etc/owfs/token)
  vssh k1 'rm -rf ~/deploy && mkdir -p ~/deploy'
  vscp k1 '~/deploy/' $ROOT/deploy/csi/*.yaml
  kc apply -f /home/csi/deploy/namespace.yaml >/dev/null
  kc -n owfs-csi create secret generic owfs-cluster --from-literal=meta=http://${IP[k1]}:7000 --from-literal=token="$tok" \
    --dry-run=client -o yaml | kc apply -f - >/dev/null
  vssh k1 "sed -i 's|- --launcher=systemd|- --launcher=systemd\\n            - --attach=$ATTACH|' ~/deploy/node.yaml"
  kc apply -k /home/csi/deploy >/dev/null
  # Pick up a rebuilt image with the same tag.
  kc -n owfs-csi rollout restart deploy/owfs-csi-controller ds/owfs-csi-node >/dev/null
  kc -n owfs-csi rollout status deploy/owfs-csi-controller --timeout=180s
  kc -n owfs-csi rollout status ds/owfs-csi-node --timeout=180s
  kc get csinodes -o custom-columns=NODE:.metadata.name,DRIVERS:.spec.drivers[*].name
}

cmd_sanity() {
  say "csi-sanity (owfs-csi --mode all, direct launcher, in csi-k1)"
  vssh k1 'set -e
    if [ ! -x ~/go/bin/csi-sanity ]; then
      command -v go >/dev/null || { sudo apt-get update -qq && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq golang-go git >/dev/null; }
      GOFLAGS=-buildvcs=false go install github.com/kubernetes-csi/csi-test/v5/cmd/csi-sanity@v5.3.1
    fi'
  vssh k1 "set -e
    W=/var/lib/csi-sanity; sudo rm -rf \$W; sudo mkdir -p \$W; sudo chown csi \$W
    sudo env OWFS_TOKEN_FILE=/etc/owfs/token /usr/local/bin/owfs-csi --mode all --node-id sanity-node \
      --endpoint unix://\$W/csi.sock --meta http://${IP[k1]}:7000 --state-dir \$W/state --bin-dir /usr/local/bin --attach $ATTACH >\$W/driver.log 2>&1 &
    P=\$!
    trap 'sudo kill \$P; wait \$P 2>/dev/null; for d in \$(sudo owfs-ublk list | awk \"{print \\\$1}\"); do sudo owfs-ublk unmap \$d; done; for d in /sys/block/nbd*/pid; do [ -e \$d ] && sudo nbd-client -d /dev/\$(basename \$(dirname \$d)); done; sudo pkill -x owfs-nbd || true' EXIT
    for _ in \$(seq 50); do [ -S \$W/csi.sock ] && break; sleep 0.2; done
    sudo ~/go/bin/csi-sanity --csi.endpoint \$W/csi.sock --csi.stagingdir \$W/staging --csi.mountdir \$W/target \
      --csi.testvolumesize 67108864 --csi.testvolumeexpandsize 134217728 --ginkgo.v=false --ginkgo.junit-report=\$W/junit.xml ${SANITY_ARGS:-} 2>&1 | tee \$W/sanity.log | tail -40
    rc=\${PIPESTATUS[0]}
    echo \"--- driver log (errors) ---\"; grep -E 'ERROR|WARN' \$W/driver.log | tail -20 || true
    exit \$rc"
}

cmd_e2e() {
  say "Kubernetes end-to-end"
  vscp k1 '/tmp/' $ROOT/scripts/csi-e2e.sh
  vssh k1 'bash /tmp/csi-e2e.sh'
  local left; left=$(vssh k2 'ls /dev/ublkb* /sys/block/nbd*/pid 2>/dev/null | wc -l')
  [ "$left" = 0 ] && echo "  ok  no ublk/nbd devices left on csi-k2" || { echo "  FAIL $left ublk/nbd devices left on csi-k2"; exit 1; }
}

cmd_down() {
  for vm in "${VMS[@]}"; do
    sudo virsh destroy csi-$vm >/dev/null 2>&1 || true
    sudo virsh undefine csi-$vm --remove-all-storage >/dev/null 2>&1 || true
    rm -f $D/vms/csi-$vm*
  done
  sudo virsh net-destroy $NET >/dev/null 2>&1 || true
  sudo virsh net-undefine $NET >/dev/null 2>&1 || true
}

case "${1:-}" in
  up) cmd_up ;;
  owfs) cmd_owfs ;;
  image) cmd_image ;;
  deploy) cmd_deploy ;;
  sanity) shift; SANITY_ARGS="$*" cmd_sanity ;;
  e2e) cmd_e2e ;;
  all) cmd_up; cmd_owfs; cmd_image; cmd_deploy; cmd_sanity; cmd_e2e ;;
  ssh) shift; vm=$1; shift; vssh $vm "$@" ;;
  down) cmd_down ;;
  *) sed -n '2,22p' "$0"; exit 2 ;;
esac
