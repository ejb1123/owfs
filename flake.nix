{
  # owfs: distributed erasure-coded storage on raw NVMe.
  #
  #   nix develop              dev shell: the pinned Rust (rust-toolchain.toml),
  #                            cmake/libclang for the RDMA shim and libublk,
  #                            perl for the Proxmox plugin tests, fio, qemu-img,
  #                            cargo-deny
  #   nix build .#owfs         every binary (Linux), default features
  #   nix flake check          clippy (scripts/ci/clippy-allow.txt), the
  #                            workspace's unit tests, cargo-deny licenses,
  #                            the package build (Linux)
  #
  # Linux: x86_64 and aarch64. macOS: the dev shell only (owfs-posix's FUSE
  # mount and owfs-ublk are Linux-only, and the servers need Linux I/O).
  # .debs come from packaging/build-deb.sh on Debian (see the release
  # workflow), not from Nix: binaries linked against Nix's glibc don't run on
  # a stock Proxmox host. docs/decisions.md has the reasoning.
  description = "owfs: distributed erasure-coded storage on raw NVMe";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    crane.url = "github:ipetkov/crane";
  };

  outputs =
    {
      self,
      nixpkgs,
      rust-overlay,
      crane,
    }:
    let
      inherit (nixpkgs) lib;
      linuxSystems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      allSystems = linuxSystems ++ [
        "aarch64-darwin"
        "x86_64-darwin"
      ];

      version = (lib.importTOML ./Cargo.toml).workspace.package.version;

      # "lint   # reason" lines; the same list scripts/ci/clippy.sh reads.
      clippyAllow = lib.pipe (builtins.readFile ./scripts/ci/clippy-allow.txt) [
        (lib.splitString "\n")
        (map (l: builtins.head (lib.splitString " " l)))
        (lib.filter (l: l != "" && !lib.hasPrefix "#" l))
      ];

      pkgsFor =
        system:
        import nixpkgs {
          inherit system;
          overlays = [ rust-overlay.overlays.default ];
        };

      forSystems = systems: f: lib.genAttrs systems (system: f (pkgsFor system));

      # Everything a build needs, shared by the package and the checks.
      rustFor =
        pkgs:
        let
          toolchain = pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
          craneLib = (crane.mkLib pkgs).overrideToolchain (_: toolchain);
          src = lib.fileset.toSource {
            root = ./.;
            # crates/ whole: owfs-csi compiles proto/csi.proto, the manager
            # embeds ui/index.html, tests read fixtures next to them.
            fileset = lib.fileset.unions [
              ./Cargo.toml
              ./Cargo.lock
              ./rust-toolchain.toml
              ./deny.toml
              ./crates
            ];
          };
          args = {
            inherit src version;
            pname = "owfs";
            strictDeps = true;
            cargoExtraArgs = "--locked --workspace";
            nativeBuildInputs = [
              # rdma-mummy-sys builds its rdma-core shim with cmake and runs
              # bindgen; libublk-rs-sys runs bindgen over <linux/ublk_cmd.h>.
              pkgs.cmake
              pkgs.pkg-config
              pkgs.perl
              pkgs.rustPlatform.bindgenHook
            ];
            # cmake's setup hook would try to configure the workspace root.
            dontUseCmakeConfigure = true;
          };
        in
        {
          inherit toolchain craneLib args;
          cargoArtifacts = craneLib.buildDepsOnly args;
        };
    in
    {
      packages = forSystems linuxSystems (
        pkgs:
        let
          r = rustFor pkgs;
        in
        rec {
          owfs = r.craneLib.buildPackage (
            r.args
            // {
              inherit (r) cargoArtifacts;
              doCheck = false; # the checks run the tests
              meta = {
                description = "owfs servers, clients and tools (owfs-meta, owfs-chunkserver, owfs-manager, owfs-ublk, owfs-nbd, owfs-fuse, owfsctl, ...)";
                homepage = "https://github.com/ejb1123/owfs";
                license = with lib.licenses; [ mit asl20 ];
                platforms = lib.platforms.linux;
                mainProgram = "owfsctl";
              };
            }
          );
          default = owfs;
        }
      );

      checks = forSystems linuxSystems (
        pkgs:
        let
          r = rustFor pkgs;
        in
        {
          owfs = self.packages.${pkgs.stdenv.hostPlatform.system}.owfs;

          clippy = r.craneLib.cargoClippy (
            r.args
            // {
              inherit (r) cargoArtifacts;
              cargoClippyExtraArgs =
                "--all-targets -- -D warnings " + lib.concatMapStringsSep " " (l: "-A clippy::${l}") clippyAllow;
            }
          );

          # Unit tests only (--lib): no root, no devices, no network beyond
          # loopback, so they pass inside the build sandbox. The integration
          # suites run in GitHub Actions (cargo test --workspace).
          unit-tests = r.craneLib.cargoTest (
            r.args
            // {
              inherit (r) cargoArtifacts;
              cargoTestExtraArgs = "--lib";
            }
          );

          # License policy (deny.toml) against the locked dependency graph.
          # Advisories need the network, so they run in GitHub Actions only.
          licenses = r.craneLib.cargoDeny {
            inherit (r.args) src pname version;
            cargoDenyChecks = "bans licenses sources";
          };

          # The Proxmox plugin compiles against the stand-in PVE modules.
          proxmox-plugin =
            pkgs.runCommand "owfs-proxmox-plugin-check"
              {
                nativeBuildInputs = [ (pkgs.perl.withPackages (p: [ p.JSON ])) ];
              }
              ''
                cd ${./proxmox}
                perl -c -It/lib -I. PVE/Storage/Custom/OwfsPlugin.pm
                for t in t/*.t; do perl -c -It/lib -I. "$t"; done
                # Without OWFS_META (a live cluster) the suites skip.
                prove -It/lib -I. t/
                touch $out
              '';
        }
      );

      devShells = forSystems allSystems (
        pkgs:
        let
          toolchain = (pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml).override {
            extensions = [
              "rust-src"
              "rust-analyzer"
            ];
          };
        in
        {
          default = pkgs.mkShell {
            packages = [
              toolchain
              pkgs.cmake
              pkgs.pkg-config
              pkgs.rustPlatform.bindgenHook
              (pkgs.perl.withPackages (p: [ p.JSON ]))
              pkgs.fio
              pkgs.qemu-utils
              pkgs.cargo-deny
              pkgs.jq
              pkgs.rsync
            ]
            ++ lib.optionals pkgs.stdenv.hostPlatform.isLinux [
              pkgs.fuse3
              pkgs.nbd
              pkgs.gptfdisk
              pkgs.dpkg # packaging/build-deb.sh
            ];
          };
        }
      );

      formatter = forSystems allSystems (pkgs: pkgs.nixfmt);
    };
}
