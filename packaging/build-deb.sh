#!/usr/bin/env bash
# Build owfs_<ver>_<arch>.deb and libpve-storage-owfs-perl_<ver>_all.deb
# from a release build. Run on Linux (Debian/Ubuntu/Proxmox):
#   cargo build --release && packaging/build-deb.sh
# Building needs cmake and libclang (the RDMA transport's rdma-core shim);
# rdma-core itself is only loaded at run time.
set -euo pipefail
cd "$(dirname "$0")/.."
VERSION=$(grep -m1 '^version' Cargo.toml | cut -d'"' -f2)
ARCH=$(dpkg --print-architecture)
OUT=${OUT:-target/debian}
BIN=target/release
rm -rf "$OUT" && mkdir -p "$OUT"

# ---- owfs: binaries + systemd units
P=$OUT/owfs
install -d $P/DEBIAN $P/usr/bin $P/lib/systemd/system $P/etc/owfs $P/usr/share/doc/owfs
install -d -m 0700 $P/etc/owfs/s3   # S3 credentials per tier target (owfsctl tier target add)
for b in owfs-chunkserver owfs-meta owfs-manager owfs-tier owfs-nbd owfs-ublk owfs-fuse owfsctl owfs-nfsd owfs-s3d; do
  install -m 0755 $BIN/$b $P/usr/bin/
done
install -m 0644 packaging/systemd/*.service $P/lib/systemd/system/
# libowfs_gw: the C API the Samba module (vfs_owfs, GPLv3, built separately
# against the site's Samba) and other gateways link against.
install -d $P/usr/lib $P/usr/include
install -m 0644 $BIN/libowfs_gw.so $P/usr/lib/
install -m 0644 crates/owfs-capi/include/owfs_gw.h $P/usr/include/
install -d $P/usr/sbin
install -m 0755 packaging/owfs-setup-single-node $P/usr/sbin/
install -m 0644 packaging/etc/owfs.env $P/etc/owfs/
install -m 0644 packaging/etc/*.example $P/usr/share/doc/owfs/
install -m 0644 README.md $P/usr/share/doc/owfs/
install -d $P/usr/share/owfs/prometheus
install -m 0644 packaging/prometheus/*.yml $P/usr/share/owfs/prometheus/
cat > $P/DEBIAN/control <<CTL
Package: owfs
Version: $VERSION
Architecture: $ARCH
Maintainer: owfs developers
Section: admin
Priority: optional
Depends: libc6, fuse3, nbd-client, gdisk
Recommends: qemu-utils, ibverbs-providers, librdmacm1t64 | librdmacm1
Description: owfs - distributed erasure-coded storage on raw NVMe
 Chunk servers own raw block devices, the metadata service journals the
 namespace on a raw device, the manager rebuilds and rebalances, and volumes
 are exported over NBD (QEMU-native) or mounted with FUSE. The data path
 uses RDMA (RoCE/InfiniBand) when rdma-core and a device are present.
 Files are served over NFS v3/v4 (owfs-nfsd) and S3 (owfs-s3d); SMB goes
 through Samba with the separately built vfs_owfs module (libowfs_gw).
CTL
echo /etc/owfs/owfs.env > $P/DEBIAN/conffiles
cat > $P/DEBIAN/postinst <<'SH'
#!/bin/sh
set -e
if [ -d /run/systemd/system ]; then systemctl daemon-reload || true; fi
if [ ! -s /etc/owfs/token ]; then
  echo "owfs: no cluster token yet. On ONE node run:" >&2
  echo "  head -c 32 /dev/urandom | base64 > /etc/owfs/token && chmod 600 /etc/owfs/token" >&2
  echo "then copy /etc/owfs/token to every node." >&2
fi
SH
cat > $P/DEBIAN/prerm <<'SH'
#!/bin/sh
set -e
if [ -d /run/systemd/system ] && [ "$1" = remove ]; then
  systemctl stop owfs-nfsd owfs-s3d owfs-nbd owfs-tier owfs-manager owfs-meta 'owfs-chunkserver@*' 2>/dev/null || true
fi
SH
chmod 0755 $P/DEBIAN/postinst $P/DEBIAN/prerm
dpkg-deb --root-owner-group --build $P "$OUT/owfs_${VERSION}_${ARCH}.deb" >/dev/null

# ---- libpve-storage-owfs-perl: the Proxmox plugin
P=$OUT/pve
install -d $P/DEBIAN $P/usr/share/perl5/PVE/Storage/Custom
install -m 0644 proxmox/PVE/Storage/Custom/OwfsPlugin.pm $P/usr/share/perl5/PVE/Storage/Custom/
cat > $P/DEBIAN/control <<CTL
Package: libpve-storage-owfs-perl
Version: $VERSION
Architecture: all
Maintainer: owfs developers
Section: perl
Priority: optional
Depends: owfs (= $VERSION), libjson-perl
Description: Proxmox VE storage plugin for owfs
 VM disks as owfs volumes, attached to QEMU over NBD.
CTL
cat > $P/DEBIAN/postinst <<'SH'
#!/bin/sh
set -e
if [ -d /run/systemd/system ]; then
  systemctl enable --now owfs-nbd >/dev/null 2>&1 || true
  for s in pvedaemon pveproxy pvestatd; do
    systemctl try-restart $s 2>/dev/null || true
  done
fi
SH
chmod 0755 $P/DEBIAN/postinst
dpkg-deb --root-owner-group --build $P "$OUT/libpve-storage-owfs-perl_${VERSION}_all.deb" >/dev/null

ls -la "$OUT"/*.deb
