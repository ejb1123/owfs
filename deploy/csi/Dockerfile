# owfs CSI driver image: owfs-csi plus the device servers it starts
# (owfs-ublk, owfs-nbd) and the tools the node plugin runs.
#
#   docker build -f deploy/csi/Dockerfile -t owfs/csi:dev .
#
# Built on Debian bookworm (glibc 2.36) on purpose: with --launcher systemd
# the node plugin copies owfs-ublk/owfs-nbd to the host and runs them there,
# so they must run on the host's (equal or newer) glibc.
FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends libclang-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cargo build --release -p owfs-csi -p owfs-volume --bin owfs-csi --bin owfs-ublk --bin owfs-nbd --bin owfsctl

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        e2fsprogs xfsprogs util-linux mount nbd-client kmod ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/owfs-csi /src/target/release/owfs-ublk \
     /src/target/release/owfs-nbd /src/target/release/owfsctl /usr/bin/
ENTRYPOINT ["/usr/bin/owfs-csi"]
