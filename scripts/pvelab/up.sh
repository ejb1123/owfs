#!/usr/bin/env bash
# Build the Proxmox VE lab on the dev server: two nested PVE 9 nodes on a
# private libvirt NAT network, installed unattended, joined into a cluster.
# Re-runnable: every step skips what is already done.
#
#   sudo scripts/pvelab/up.sh            # everything
#   sudo scripts/pvelab/up.sh host       # packages, downloads, network, keys
#   sudo scripts/pvelab/up.sh nodes      # install the two nodes
#   sudo scripts/pvelab/up.sh cluster    # post-install config + cluster
#
# Tear down: sudo scripts/pvelab/down.sh
set -euo pipefail
cd "$(dirname "$0")"
source ./lab.env
[ "$(id -u)" = 0 ] || { echo "run as root (sudo)" >&2; exit 1; }

host() {
  log "host packages"
  command -v virt-install >/dev/null && command -v xorriso >/dev/null || \
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq qemu-system-x86 qemu-utils \
      libvirt-daemon-system libvirt-clients virtinst xorriso >/dev/null
  grep -qE '^(1|Y)$' /sys/module/kvm_*/parameters/nested || { echo "nested virtualization is off" >&2; exit 1; }
  install -d -m 0711 "$LAB_DIR"; install -d -m 0700 "$LAB_DIR/secrets"

  local iso=$LAB_DIR/proxmox-ve_$PVE_ISO_VERSION.iso
  if [ ! -s "$iso" ]; then
    log "download $PVE_ISO_URL"
    curl -fL --retry 3 -o "$iso.part" "$PVE_ISO_URL"
    curl -fsSL "https://enterprise.proxmox.com/iso/SHA256SUMS" | \
      grep " proxmox-ve_$PVE_ISO_VERSION.iso\$" | awk '{print $1"  '"$iso.part"'"}' | sha256sum -c -
    mv "$iso.part" "$iso"
  fi
  if ! command -v proxmox-auto-install-assistant >/dev/null; then
    log "install proxmox-auto-install-assistant"
    curl -fsSL -o "$LAB_DIR/aia.deb" "$AIA_DEB_URL"
    apt-get install -y -qq "$LAB_DIR/aia.deb" >/dev/null
  fi

  [ -s "$SSH_KEY" ] || ssh-keygen -q -t ed25519 -N '' -C pvelab -f "$SSH_KEY"
  [ -s "$LAB_DIR/secrets/root-password" ] || { head -c 12 /dev/urandom | base64 | tr -d '/+=' > "$LAB_DIR/secrets/root-password"; }
  chmod 600 "$LAB_DIR/secrets/root-password"
  # the invoking user can reach the nodes too
  if [ -n "${SUDO_USER:-}" ]; then
    install -o "$SUDO_USER" -m 0600 "$SSH_KEY" "$(getent passwd "$SUDO_USER" | cut -d: -f6)/.ssh/pvelab_ed25519"
  fi

  # Host shutdown must never hang on the lab: ACPI shutdown, wait up to 60 s,
  # then destroy. Stops before libvirtd (ordered after it).
  cat > /usr/local/sbin/pvelab-stop <<SH
#!/bin/sh
for n in ${NODES[*]}; do virsh domstate \$n 2>/dev/null | grep -q running && virsh shutdown \$n >/dev/null 2>&1; done
for i in \$(seq 60); do
  up=0; for n in ${NODES[*]}; do virsh domstate \$n 2>/dev/null | grep -q running && up=1; done
  [ \$up = 0 ] && exit 0; sleep 1
done
for n in ${NODES[*]}; do virsh destroy \$n >/dev/null 2>&1; done
exit 0
SH
  chmod 755 /usr/local/sbin/pvelab-stop
  cat > /etc/systemd/system/pvelab-stop.service <<UNIT
[Unit]
Description=Stop the Proxmox lab VMs quickly at host shutdown (scripts/pvelab)
After=libvirtd.service virtqemud.service libvirt-guests.service network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/true
ExecStop=/usr/local/sbin/pvelab-stop
TimeoutStopSec=90

[Install]
WantedBy=multi-user.target
UNIT
  systemctl daemon-reload
  systemctl enable --now pvelab-stop.service >/dev/null 2>&1

  if ! virsh net-info "$NET_NAME" >/dev/null 2>&1; then
    log "libvirt network $NET_NAME ($NET_PREFIX.0/24, NAT)"
    cat > "$LAB_DIR/net.xml" <<XML
<network>
  <name>$NET_NAME</name>
  <forward mode='nat'/>
  <bridge name='$NET_BRIDGE' stp='off'/>
  <domain name='$DOMAIN' localOnly='yes'/>
  <ip address='$NET_GW' netmask='255.255.255.0'/>
</network>
XML
    virsh net-define "$LAB_DIR/net.xml" >/dev/null
    virsh net-autostart "$NET_NAME" >/dev/null
  fi
  virsh net-list --name | grep -qx "$NET_NAME" || virsh net-start "$NET_NAME" >/dev/null
}

answer_file() {
  local n=$1 mac=${NODE_MAC[$1]}
  cat <<TOML
[global]
keyboard = "en-us"
country = "us"
fqdn = "$n.$DOMAIN"
mailto = "root@localhost"
timezone = "UTC"
root-password = "$(cat "$LAB_DIR/secrets/root-password")"
root-ssh-keys = ["$(cat "$SSH_KEY.pub")"]
reboot-mode = "power-off"

[network]
source = "from-answer"
cidr = "${NODE_IP[$n]}/24"
dns = "$NET_GW"
gateway = "$NET_GW"
filter.ID_NET_NAME_MAC = "*${mac//:/}"

[disk-setup]
filesystem = "ext4"
disk-list = ["vda"]
lvm.swapsize = 2
lvm.maxroot = 24
TOML
}

install_node() {
  local n=$1
  if virsh dominfo "$n" >/dev/null 2>&1; then log "$n: already defined"; return; fi
  log "$n: build auto-install ISO"
  answer_file "$n" > "$LAB_DIR/secrets/$n-answer.toml"
  chmod 600 "$LAB_DIR/secrets/$n-answer.toml"
  proxmox-auto-install-assistant validate-answer "$LAB_DIR/secrets/$n-answer.toml" >/dev/null
  rm -f "$LAB_DIR/$n-auto.iso"
  proxmox-auto-install-assistant prepare-iso "$LAB_DIR/proxmox-ve_$PVE_ISO_VERSION.iso" \
    --fetch-from iso --answer-file "$LAB_DIR/secrets/$n-answer.toml" --output "$LAB_DIR/$n-auto.iso" >/dev/null
  chmod 600 "$LAB_DIR/$n-auto.iso"   # embeds the root password
  log "$n: virt-install (${NODE_VCPUS} vCPU, $((NODE_MEM_MB/1024)) GiB, ${NODE_DISK_GB} GiB disk)"
  virt-install --name "$n" --osinfo debian13 --virt-type kvm \
    --vcpus "$NODE_VCPUS" --memory "$NODE_MEM_MB" --cpu host-passthrough \
    --disk "path=$LAB_DIR/$n.qcow2,size=$NODE_DISK_GB,format=qcow2,bus=virtio,cache=none,discard=unmap" \
    --cdrom "$LAB_DIR/$n-auto.iso" --boot hd,cdrom \
    --network "network=$NET_NAME,mac=${NODE_MAC[$n]},model=virtio" \
    --graphics vnc,listen=127.0.0.1 --serial pty --noautoconsole --noreboot >/dev/null || {
    virsh undefine "$n" --remove-all-storage >/dev/null 2>&1 || true; echo "$n: virt-install failed" >&2; exit 1; }
}

wait_installed() {
  local n=$1 t=0
  # the installer powers the VM off when done (reboot-mode = power-off)
  if [ -f "$LAB_DIR/$n.installed" ]; then return; fi
  while [ "$(virsh domstate "$n")" != "shut off" ]; do
    sleep 10; t=$((t+10)); [ $t -lt 1800 ] || { echo "$n: install timed out" >&2; exit 1; }
  done
  log "$n: installed (${t}s), booting from disk"
  # detach the installer ISO so a later reset never reinstalls
  virsh change-media "$n" sda --eject --config >/dev/null 2>&1 || true
  touch "$LAB_DIR/$n.installed"
  virsh autostart "$n" >/dev/null
}

wait_ssh() {
  local n=$1 t=0
  [ "$(virsh domstate "$n")" = running ] || virsh start "$n" >/dev/null
  until nssh "$n" true 2>/dev/null; do
    sleep 5; t=$((t+5)); [ $t -lt 600 ] || { echo "$n: no ssh" >&2; exit 1; }
  done
}

nodes() {
  for n in "${NODES[@]}"; do install_node "$n"; done
  for n in "${NODES[@]}"; do wait_installed "$n"; done
  for n in "${NODES[@]}"; do wait_ssh "$n"; log "$n: up at ${NODE_IP[$n]}"; done
}

post_install() {
  local n=$1 hosts=""
  for m in "${NODES[@]}"; do hosts+="${NODE_IP[$m]} $m.$DOMAIN $m"$'\n'; done
  nssh "$n" bash -s <<SH
set -e
# no subscription: community repos instead of enterprise
for f in /etc/apt/sources.list.d/pve-enterprise.sources /etc/apt/sources.list.d/ceph.sources; do
  [ -f "\$f" ] && mv "\$f" "\$f.disabled"
done
cat > /etc/apt/sources.list.d/pve-no-subscription.sources <<SRC
Types: deb
URIs: http://download.proxmox.com/debian/pve
Suites: trixie
Components: pve-no-subscription
Signed-By: /usr/share/keyrings/proxmox-archive-keyring.gpg
SRC
cat >> /etc/hosts <<HOSTS
$hosts
HOSTS
awk '!seen[\$0]++' /etc/hosts > /etc/hosts.new && mv /etc/hosts.new /etc/hosts
if [ ! -f /var/lib/pvelab-pkgs ]; then
  # not qemu-utils: it conflicts with pve-qemu-kvm (which ships qemu-img)
  apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \
    nbd-client fuse3 gdisk libjson-perl jq >/dev/null && touch /var/lib/pvelab-pkgs
fi
SH
}

cluster() {
  for n in "${NODES[@]}"; do wait_ssh "$n"; post_install "$n"; log "$n: configured"; done
  local first=${NODES[0]}
  if ! nssh "$first" test -f /etc/pve/corosync.conf; then
    log "create cluster $CLUSTER_NAME on $first"
    nssh "$first" pvecm create "$CLUSTER_NAME" --link0 "${NODE_IP[$first]}"
  fi
  for n in "${NODES[@]:1}"; do
    nssh "$n" test -f /etc/pve/corosync.conf && continue
    log "join $n"
    # /root/.ssh/authorized_keys is on pmxcfs: writable once the new cluster is quorate
    for i in $(seq 30); do nssh "$first" 'pvecm status 2>/dev/null | grep -q "Quorate:.*Yes"' && break; sleep 2; done
    # pvecm add --use_ssh: the joining node's root key must be accepted by the first node
    nssh "$n" cat /root/.ssh/id_rsa.pub | nssh "$first" 'k=$(cat); grep -qF "$k" /root/.ssh/authorized_keys || echo "$k" >> /root/.ssh/authorized_keys'
    nssh "$n" "ssh-keyscan -t ed25519,rsa ${NODE_IP[$first]} $first >> /root/.ssh/known_hosts 2>/dev/null; \
      pvecm add ${NODE_IP[$first]} --use_ssh 1 --link0 ${NODE_IP[$n]}"
  done
  sleep 5
  nssh "$first" pvecm status | grep -E 'Quorate|Nodes:|Expected votes'
}

case "${1:-all}" in
  host) host ;;
  nodes) nodes ;;
  cluster) cluster ;;
  all) host; nodes; cluster ;;
  *) echo "usage: $0 [host|nodes|cluster|all]" >&2; exit 2 ;;
esac
