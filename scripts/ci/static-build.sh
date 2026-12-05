#!/bin/sh
# Static owfs binaries, built natively on Alpine (musl), so the C parts
# (the rdma-core shim, zstd, ring) see a real musl toolchain with kernel
# headers. The release workflow runs it in a container:
#   docker run --rm -v "$PWD:/src" -w /src alpine:3.22 scripts/ci/static-build.sh
# Output: target/dist/owfs-<version>-<arch>-linux-musl.tar.gz
#
# A static binary can't load rdma-core at run time, so RDMA is unavailable
# in these builds and the data path uses TCP (the .debs have RDMA).
set -eu
apk add --no-cache -q bash build-base cmake clang-dev linux-headers perl curl git tar
export PATH="$HOME/.cargo/bin:$PATH"
command -v rustup >/dev/null || curl -sSf https://sh.rustup.rs | sh -s -- -y -q --profile minimal --default-toolchain none
rustup toolchain install # the release in rust-toolchain.toml
arch=$(uname -m)
target="$arch-unknown-linux-musl"
export CARGO_INCREMENTAL=0
# The musl target links statically by default (crt-static).
cargo build --release --locked --workspace --bins --target "$target"
version=$(grep -m1 '^version' Cargo.toml | cut -d'"' -f2)
name="owfs-$version-$arch-linux-musl"
dir="target/dist/$name"
rm -rf "$dir" && mkdir -p "$dir"
find "target/$target/release" -maxdepth 1 -type f -perm -100 -name 'owfs*' -exec cp {} "$dir/" \;
strip "$dir"/*
for b in "$dir"/*; do
  if readelf -d "$b" 2>/dev/null | grep -q NEEDED; then
    echo "not static: $b" >&2; exit 1
  fi
done
cp README.md LICENSE-MIT LICENSE-APACHE "$dir/"
tar -C target/dist -czf "target/dist/$name.tar.gz" "$name"
ls -la target/dist
