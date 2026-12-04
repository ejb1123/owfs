#!/usr/bin/env bash
# Build Samba with the owfs VFS module (vfs_owfs) into $PREFIX.
#
#   scripts/remote.sh run 'cargo build --release -p owfs-capi && sudo scripts/gateway/build-samba.sh'
#
# Samba's VFS ABI is tied to the exact Samba build, and its VFS headers
# aren't packaged, so the module is built inside a Samba source tree. For
# tests we build and run that Samba (bound to 127.0.0.1 only); a distro
# package build uses the distro's source package the same way.
#
# Needs: build-essential python3 bison flex perl pkg-config libgnutls28-dev
# zlib1g-dev libtirpc-dev (installed if missing).
set -euo pipefail
cd "$(dirname "$0")/../.."
SRC=$PWD
VER=${SAMBA_VERSION:-4.23.6}
PREFIX=${PREFIX:-/var/lib/gateway/samba}
WORK=${WORK:-/var/lib/gateway/build}
LIB=$PREFIX/owfs/lib
JOBS=${JOBS:-16}

need=()
for p in build-essential python3 bison flex perl pkg-config libgnutls28-dev zlib1g-dev libtirpc-dev libpopt-dev libicu-dev libacl1-dev libattr1-dev libparse-yapp-perl; do
  dpkg -s "$p" >/dev/null 2>&1 || need+=("$p")
done
if [ ${#need[@]} -gt 0 ]; then
  echo "installing build deps: ${need[*]}"
  DEBIAN_FRONTEND=noninteractive apt-get install -y -q "${need[@]}"
fi

mkdir -p "$WORK" "$LIB" "$PREFIX/owfs/include"
install -m 0755 target/release/libowfs_gw.so "$LIB/"
install -m 0644 crates/owfs-capi/include/owfs_gw.h "$PREFIX/owfs/include/"

cd "$WORK"
if [ ! -d samba-$VER ]; then
  curl -sfL "https://download.samba.org/pub/samba/stable/samba-$VER.tar.gz" -o samba.tgz
  tar xzf samba.tgz && rm samba.tgz
fi
cd samba-$VER
cp "$SRC/samba/vfs_owfs.c" source3/modules/
cp "$SRC/crates/owfs-capi/include/owfs_gw.h" source3/modules/
if ! grep -q vfs_owfs source3/modules/wscript_build; then
  cat >>source3/modules/wscript_build <<'EOF'

bld.SAMBA3_MODULE('vfs_owfs',
                 subsystem='vfs',
                 source='vfs_owfs.c',
                 deps='POSIXACL_XATTR samba-util owfs_gw',
                 init_function='',
                 internal_module=False,
                 enabled=bld.CONFIG_SET('HAVE_LIBOWFS_GW'))
EOF
fi
if ! grep -q owfs_gw source3/wscript; then
  # Register libowfs_gw as a system library next to the other optional VFS backends.
  python3 - <<'EOF'
import re
p = 'source3/wscript'
s = open(p).read()
anchor = "    conf.env['CFLAGS_CEPHFS']"
hook = ("    if conf.CHECK_LIB('owfs_gw', shlib=True) and conf.CHECK_HEADERS('owfs_gw.h'):\n"
        "        conf.DEFINE('HAVE_LIBOWFS_GW', 1)\n")
i = s.find(anchor)
if i < 0:
    raise SystemExit("can't find the CEPHFS block in source3/wscript")
s = s[:i] + hook + s[i:]
open(p, 'w').write(s)
p = 'source3/modules/wscript_build'
s = open(p).read()
s = s.replace("enabled=(bld.SAMBA3_IS_ENABLED_MODULE('vfs_ceph') or bld.SAMBA3_IS_ENABLED_MODULE('vfs_glusterfs')),",
              "enabled=(bld.SAMBA3_IS_ENABLED_MODULE('vfs_ceph') or bld.SAMBA3_IS_ENABLED_MODULE('vfs_glusterfs') or bld.CONFIG_SET('HAVE_LIBOWFS_GW')),")
open(p, 'w').write(s)
EOF
fi
export CPPFLAGS="-I$PREFIX/owfs/include"
export LDFLAGS="-L$LIB -Wl,-rpath,$LIB"
if [ ! -f bin/c4che/default_cache.py ] || [ "${RECONFIGURE:-0}" = 1 ]; then
  ./configure --prefix="$PREFIX" --without-ad-dc --without-ads --without-ldap --without-pam \
    --without-systemd --without-libarchive --disable-cups --disable-iprint --without-quotas \
    --without-json --disable-python --without-winbind --without-gpgme --without-ldb-lmdb \
    --with-shared-modules='!vfs_snapper,vfs_owfs' -j "$JOBS" >configure.log 2>&1 \
    || { tail -40 configure.log; exit 1; }
fi
grep -q "HAVE_LIBOWFS_GW" bin/default/include/config.h || { grep -i owfs configure.log | tail; echo "libowfs_gw not found by configure"; exit 1; }
make -j "$JOBS" >build.log 2>&1 || { grep -E "error|Error" build.log | head -30; tail -20 build.log; exit 1; }
make install >install.log 2>&1 || { tail -20 install.log; exit 1; }
ls -la "$PREFIX/lib/vfs/owfs.so" "$PREFIX/sbin/smbd"
echo "samba $VER with vfs_owfs installed in $PREFIX"
