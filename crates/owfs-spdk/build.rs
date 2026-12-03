//! With feature `spdk`: compile the C shim against SPDK's headers and link
//! SPDK's NVMe driver + DPDK env (shared libraries from an SPDK build tree,
//! found with pkg-config in $SPDK_DIR/build/lib/pkgconfig).
use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/shim.c");
    println!("cargo:rerun-if-env-changed=SPDK_DIR");
    if env::var_os("CARGO_FEATURE_SPDK").is_none() {
        return;
    }
    let dir = PathBuf::from(env::var("SPDK_DIR").unwrap_or_else(|_| "/var/lib/spdk/src".into()));
    let pc = dir.join("build/lib/pkgconfig");
    let out = Command::new("pkg-config")
        .env("PKG_CONFIG_PATH", &pc)
        .args(["--libs", "spdk_nvme", "spdk_env_dpdk", "spdk_syslibs"])
        .output()
        .expect("run pkg-config (install pkg-config)");
    if !out.status.success() {
        panic!(
            "feature `spdk`: SPDK not found under {} (set SPDK_DIR to an SPDK build tree): {}",
            dir.display(),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let mut libdirs = Vec::new();
    for flag in String::from_utf8(out.stdout).unwrap().split_whitespace() {
        if let Some(d) = flag.strip_prefix("-L") {
            println!("cargo:rustc-link-search=native={d}");
            libdirs.push(d.to_string());
        } else if let Some(l) = flag.strip_prefix("-l") {
            // SPDK's transports and DPDK's drivers register themselves from
            // library constructors, with no symbol we reference: keep them
            // even under --as-needed.
            if l.starts_with("spdk_") || l.starts_with("rte_") {
                println!("cargo:rustc-link-lib=dylib:-as-needed={l}");
            } else {
                println!("cargo:rustc-link-lib={l}");
            }
        }
    }
    // Run from the build tree without installing: rpath for this crate's own
    // tests; dependents read DEP_SPDK_LIBDIRS and add the same (see
    // owfs-chunkserver/build.rs).
    for d in &libdirs {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{d}");
    }
    println!("cargo:libdirs={}", libdirs.join(":"));
    cc::Build::new()
        .file("src/shim.c")
        .include(dir.join("include"))
        .flag_if_supported("-Wno-unused-parameter")
        .compile("owfs_spdk_shim");
}
