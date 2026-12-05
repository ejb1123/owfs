#!/bin/sh
# The .debs, built on Debian 12 (glibc 2.36) so they install on Debian 12/13,
# Ubuntu 24.04 and Proxmox VE 8/9. The release workflow runs it in a container:
#   docker run --rm -v "$PWD:/src" -w /src debian:bookworm scripts/ci/deb-build.sh
# Output: target/debian/owfs-storage_<ver>_<arch>.deb, libpve-storage-owfs-perl_<ver>_all.deb
set -eu
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq --no-install-recommends ca-certificates curl build-essential cmake libclang-dev pkg-config dpkg-dev >/dev/null
export PATH="$HOME/.cargo/bin:$PATH"
command -v rustup >/dev/null || curl -sSf https://sh.rustup.rs | sh -s -- -y -q --profile minimal --default-toolchain none
rustup toolchain install # the release in rust-toolchain.toml
export CARGO_INCREMENTAL=0
# No --bins: the owfs deb also ships libowfs_gw.so (owfs-capi's cdylib).
cargo build --release --locked --workspace
packaging/build-deb.sh
