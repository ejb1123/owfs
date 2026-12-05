#!/usr/bin/env bash
# The `owfs` -> `owfs-storage` package rename, checked without touching the
# host's packages or services:
#  1. dpkg --root into a throwaway directory: our old `owfs` deb installed,
#     then `owfs-storage` on top. It must remove `owfs`, own all the files,
#     and keep an edited /etc/owfs/owfs.env.
#  2. apt simulations (apt-get -s, a fake dpkg status, the host's package
#     lists): with old `owfs` 0.1 installed, does apt want to "upgrade" it to
#     the distro's 1-Wire `owfs`? With `owfs-storage` installed, it must not.
# Maintainer scripts are stripped from the test copies of the debs: the real
# prerm stops owfs services, which here would be the host's.
# Run after `cargo build --release` (sudo for dpkg's file ownership):
#   scripts/remote.sh run 'cargo build --release && sudo scripts/gateway/package-upgrade-test.sh'
set -euo pipefail
cd "$(dirname "$0")/../.."
BASE=${BASE:-/var/lib/gateway/pkgtest}
rm -rf "$BASE" && mkdir -p "$BASE"
trap 'rm -rf "$BASE"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

OUT="$BASE/debs" packaging/build-deb.sh >/dev/null
NEW=$(ls "$BASE"/debs/owfs-storage_*.deb)
VER=$(dpkg-deb -f "$NEW" Version)
ARCH=$(dpkg-deb -f "$NEW" Architecture)
[ "$(dpkg-deb -f "$NEW" Package)" = owfs-storage ] || fail "package name"
dpkg-deb -f "$NEW" Conflicts | grep -qx owfs || fail "no Conflicts: owfs"
dpkg-deb -f "$NEW" Replaces | grep -qx owfs || fail "no Replaces: owfs"
dpkg-deb -f "$BASE"/debs/libpve-storage-owfs-perl_*_all.deb Depends | grep -q "owfs-storage (= $VER)" \
  || fail "PVE plugin doesn't depend on owfs-storage"
echo "ok: control fields"

# strip DEB OUTDEB [sed script for control]: copy without maintainer scripts.
strip() {
  local d="$BASE/x" ; rm -rf "$d"
  dpkg-deb -R "$1" "$d"
  rm -f "$d"/DEBIAN/{preinst,postinst,prerm,postrm}
  [ -n "${3:-}" ] && sed -i "$3" "$d/DEBIAN/control"
  dpkg-deb --root-owner-group --build "$d" "$2" >/dev/null
}
# The pre-rename package: same files, called `owfs`, an older version.
strip "$NEW" "$BASE/old.deb" 's/^Package: owfs-storage$/Package: owfs/; /^Conflicts:/d; /^Replaces:/d; s/^Version: .*/Version: 0.0.9/'
strip "$NEW" "$BASE/new.deb"

# 1. dpkg in a throwaway root (dependencies like fuse3 aren't in it).
R="$BASE/root"
mkdir -p "$R"/var/lib/dpkg/{info,updates,triggers} "$R"/usr/bin "$R"/usr/sbin
: > "$R/var/lib/dpkg/status"; : > "$R/var/lib/dpkg/available"
D=(dpkg --root="$R" --force-depends --force-confdef --log=/dev/null)
"${D[@]}" -i "$BASE/old.deb" >/dev/null 2>&1 </dev/null
[ -x "$R/usr/bin/owfs-meta" ] || fail "old package didn't install"
echo 'OWFS_META=http://10.9.9.9:7000  # edited by the admin' > "$R/etc/owfs/owfs.env"
"${D[@]}" -i "$BASE/new.deb" </dev/null >"$BASE/dpkg.log" 2>&1 || { cat "$BASE/dpkg.log"; fail "installing owfs-storage over owfs"; }
st() { dpkg-query --admindir="$R/var/lib/dpkg" -W -f='${Status}' "$1" 2>/dev/null || true; }
[ "$(st owfs-storage)" = "install ok installed" ] || fail "owfs-storage not installed: $(st owfs-storage)"
# Removed by Conflicts+Replaces; dpkg may keep a config-files record (the
# conffile itself now belongs to owfs-storage). apt never upgrades that.
case "$(st owfs)" in ""|*not-installed*|*config-files) ;; *) fail "old owfs still there: $(st owfs)";; esac
for f in usr/bin/owfs-meta usr/bin/owfs-nfsd usr/bin/owfs-s3d usr/lib/libowfs_gw.so lib/systemd/system/owfs-meta.service; do
  [ -e "$R/$f" ] || fail "$f missing after the upgrade"
  dpkg-query --admindir="$R/var/lib/dpkg" -S "/$f" 2>/dev/null | grep -q '^owfs-storage:' || fail "/$f not owned by owfs-storage"
done
grep -q 10.9.9.9 "$R/etc/owfs/owfs.env" || fail "edited owfs.env was overwritten"
echo "ok: dpkg owfs -> owfs-storage (old removed, files taken over, edited conffile kept)"

# 2. apt simulations against the host's package lists (read-only).
if apt-cache show owfs 2>/dev/null | grep -q '^Version: [1-9]'; then
  distro=$(apt-cache show owfs | sed -n 's/^Version: //p' | sort -V | tail -1)
  fake() {  # fake STATUSFILE PACKAGE VERSION
    cat > "$1" <<ST
Package: $2
Status: install ok installed
Priority: optional
Section: admin
Maintainer: owfs developers
Architecture: $ARCH
Version: $3
Description: test

ST
  }
  sim() { apt-get -s -o Dir::State::status="$1" -o Debug::NoLocking=1 dist-upgrade 2>/dev/null; }
  fake "$BASE/status.old" owfs 0.1.0
  if sim "$BASE/status.old" | grep -q '^Inst owfs '; then
    echo "ok: repro: with our old 'owfs' 0.1.0, apt would upgrade it to the distro's $distro"
  else
    echo "note: apt didn't offer the distro owfs over 0.1.0 here (pinning?)"
  fi
  fake "$BASE/status.new" owfs-storage "$VER"
  sim "$BASE/status.new" | grep -E '^(Inst|Remv) owfs' && fail "apt would touch owfs-storage or install owfs"
  echo "ok: with owfs-storage installed, apt dist-upgrade leaves it alone"
else
  echo "skip: no distro 'owfs' package in this host's apt lists"
fi
echo "package-upgrade-test: all passed"
