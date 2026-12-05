#!/usr/bin/env bash
# Install owfs + the Proxmox plugin from this tree onto the lab nodes and
# add the two storage entries. Runs on the dev server, in the synced tree:
#   scripts/remote.sh run 'scripts/pvelab/install-owfs.sh'
# (builds the release binaries and .debs first; sudo for the lab key/token).
#
#   owfs      stripes layout, QEMU attaches over NBD (owfs-nbd socket)
#   owfs-seg  segments layout, disks mapped with owfs-ublk
set -euo pipefail
cd "$(dirname "$0")/../.."
source scripts/pvelab/lab.env
SUDO=; [ "$(id -u)" = 0 ] || SUDO=sudo

if [ "${SKIP_BUILD:-0}" != 1 ]; then
  log "cargo build --release + packaging/build-deb.sh"
  source ~/.cargo/env 2>/dev/null || true
  cargo build --release -q
  packaging/build-deb.sh >/dev/null
fi
# the synced tree has no .git: the caller passes the commit (OWFS_COMMIT)
echo "${OWFS_COMMIT:-unknown}" | $SUDO tee "$LAB_DIR/owfs-commit" >/dev/null
DEBS=(target/debian/owfs-storage_*_amd64.deb target/debian/libpve-storage-owfs-perl_*_all.deb)
ls "${DEBS[@]}" >/dev/null

# root-only files on the server (read, never modified)
TMP=$(mktemp -d); trap 'rm -rf "$TMP"' EXIT
$SUDO cat "$SSH_KEY" > "$TMP/key"; chmod 600 "$TMP/key"; SSH_KEY=$TMP/key
$SUDO cat /etc/owfs/token > "$TMP/token"; chmod 600 "$TMP/token"

for n in "${NODES[@]}"; do
  log "$n: install $(basename "${DEBS[0]}") $(basename "${DEBS[1]}")"
  nssh "$n" 'rm -rf /root/owfs-debs; mkdir -p /root/owfs-debs /etc/owfs'
  nscp "${DEBS[@]}" "root@${NODE_IP[$n]}:/root/owfs-debs/"
  nscp "$TMP/token" "root@${NODE_IP[$n]}:/etc/owfs/token"
  out=$(nssh "$n" bash -s <<SH
set -e
chmod 600 /etc/owfs/token
# Debian trixie ships an unrelated 1-Wire "owfs" (3.2p4 > our 0.1.0): without
# this pin an apt upgrade on the node replaces our storage package with it.
cat > /etc/apt/preferences.d/owfs-local <<'PIN'
# owfs here is the owfs storage package (built from source), not Debian's 1-Wire owfs.
Package: owfs owfs-common owserver owftpd owhttpd owfs-fuse ow-shell libow-3.2-4t64
Pin: release o=Debian
Pin-Priority: -1
PIN
# reinstall even when the version string is unchanged (dev builds)
# </dev/null and --force-conf*: this script arrives on stdin, and dpkg's conffile
# prompt (owfs.env changed in the package) used to read the rest of it as
# answers, so OWFS_META and the owfs-nbd restart below silently never ran.
APTOPTS=(-y -o Dpkg::Options::=--force-confdef -o Dpkg::Options::=--force-confold --reinstall)
DEBIAN_FRONTEND=noninteractive apt-get install -qq "\${APTOPTS[@]}" /root/owfs-debs/*.deb </dev/null >/dev/null 2>&1 || \
  DEBIAN_FRONTEND=noninteractive apt-get install "\${APTOPTS[@]}" /root/owfs-debs/*.deb </dev/null
if grep -q '^OWFS_META=' /etc/owfs/owfs.env; then
  sed -i 's#^OWFS_META=.*#OWFS_META=$OWFS_META_URLS#' /etc/owfs/owfs.env
else
  echo 'OWFS_META=$OWFS_META_URLS' >> /etc/owfs/owfs.env
fi
echo ublk_drv > /etc/modules-load.d/owfs-ublk.conf; modprobe ublk_drv
modprobe nbd
systemctl enable owfs-nbd >/dev/null 2>&1; systemctl restart owfs-nbd
systemctl restart pvedaemon pveproxy pvestatd
# reachability of the owfs cluster (metadata + chunk servers)
for p in 7000 7001 7002 7100 7101 7102 7103 7104; do
  timeout 3 bash -c "</dev/tcp/172.16.1.12/\$p" || { echo "$n: 172.16.1.12:\$p unreachable" >&2; exit 1; }
done
for i in \$(seq 20); do [ -S /run/owfs/nbd.sock ] && break; sleep 0.5; done
systemctl is-active owfs-nbd >/dev/null && [ -S /run/owfs/nbd.sock ] || { journalctl -u owfs-nbd -n 20 --no-pager; exit 1; }
grep -qx 'OWFS_META=$OWFS_META_URLS' /etc/owfs/owfs.env || { echo "$n: OWFS_META not set in /etc/owfs/owfs.env" >&2; exit 1; }
echo INSTALL_OK
SH
) || { printf '%s\n' "$out" >&2; exit 1; }
  printf '%s\n' "$out" | grep -v '^INSTALL_OK$' || true
  [[ $out == *INSTALL_OK* ]] || { log "$n: install script did not run to the end"; exit 1; }
  log "$n: owfs $(nssh "$n" "dpkg-query -W -f='\${Version}' owfs-storage"), owfs-nbd active, 172.16.1.12:7000-7002,7100-7104 reachable"
done

first=${NODES[0]}
add() {  # name, extra args
  local name=$1; shift
  if nssh "$first" "pvesm status --storage $name" >/dev/null 2>&1; then
    log "storage $name exists"
  else
    log "pvesm add owfs $name $*"
    nssh "$first" "pvesm add owfs $name --owfs-meta $OWFS_META_URLS --content images,rootdir --shared 1 $*"
  fi
}
add owfs
add owfs-seg --owfs-layout segments --owfs-attach ublk
add owfs-segnbd --owfs-layout segments   # segments over NBD: what a storage gets once segments are the default
nssh "$first" pvesm status
