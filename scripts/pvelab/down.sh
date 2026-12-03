#!/usr/bin/env bash
# Remove the Proxmox lab from the dev server: both node VMs and their disks,
# the libvirt network. Keeps the downloaded ISO and the secrets unless --all.
#   sudo scripts/pvelab/down.sh [--all]
# Volumes the lab created on the owfs cluster (vm-9xxx-*) are not touched:
# remove them first with scripts/pvelab/validate.sh cleanup.
set -euo pipefail
cd "$(dirname "$0")"
source ./lab.env
[ "$(id -u)" = 0 ] || { echo "run as root (sudo)" >&2; exit 1; }
for n in "${NODES[@]}"; do
  virsh dominfo "$n" >/dev/null 2>&1 || continue
  virsh destroy "$n" >/dev/null 2>&1 || true
  virsh undefine "$n" --remove-all-storage >/dev/null && log "$n removed"
  rm -f "$LAB_DIR/$n.installed" "$LAB_DIR/$n-auto.iso" "$LAB_DIR/$n.qcow2"
done
if virsh net-info "$NET_NAME" >/dev/null 2>&1; then
  virsh net-destroy "$NET_NAME" >/dev/null 2>&1 || true
  virsh net-undefine "$NET_NAME" >/dev/null && log "network $NET_NAME removed"
fi
if [ "${1:-}" = --all ]; then
  systemctl disable --now pvelab-stop.service >/dev/null 2>&1 || true
  rm -f /etc/systemd/system/pvelab-stop.service /usr/local/sbin/pvelab-stop
  systemctl daemon-reload
fi
[ "${1:-}" = --all ] && rm -rf "$LAB_DIR" && log "$LAB_DIR removed"
exit 0
