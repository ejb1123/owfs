// Compiles the owx XDP program (src/xdp/owx.bpf.c) when the `xdp` feature is
// on and the target is Linux. Needs clang with the BPF target; only kernel
// uapi headers are used. With `dpdk` also: the DPDK shim (src/xdp/owx_dpdk.c),
// linked statically against a DPDK build found with pkg-config in
// $DPDK_PKG_CONFIG_PATH (docs/design-afxdp.md "DPDK").
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/xdp/owx.bpf.c");
    println!("cargo:rerun-if-changed=src/xdp/owx_dpdk.c");
    println!("cargo:rerun-if-env-changed=DPDK_PKG_CONFIG_PATH");
    let linux = std::env::var("CARGO_CFG_TARGET_OS").is_ok_and(|o| o == "linux");
    #[cfg(feature = "dpdk")]
    if linux {
        dpdk();
    }
    let xdp = std::env::var_os("CARGO_FEATURE_XDP").is_some();
    if !(xdp && linux) {
        return;
    }
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR").unwrap()).join("owx.bpf.o");
    let clang = std::env::var("CLANG").unwrap_or_else(|_| "clang".into());
    let mut cmd = std::process::Command::new(&clang);
    cmd.args(["-O2", "-g", "-target", "bpfel", "-Wall", "-Werror", "-c", "src/xdp/owx.bpf.c", "-o"]).arg(&out);
    // <linux/types.h> includes <asm/types.h>, which Debian/Ubuntu keep under
    // the multiarch directory; clang -target bpf doesn't look there.
    let arch = std::env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();
    let triple = match arch.as_str() {
        "x86_64" => "x86_64-linux-gnu",
        "aarch64" => "aarch64-linux-gnu",
        _ => "",
    };
    let multiarch = format!("/usr/include/{triple}");
    if !triple.is_empty() && std::path::Path::new(&multiarch).exists() {
        cmd.arg(format!("-I{multiarch}"));
    }
    let status = cmd.status().unwrap_or_else(|e| panic!("running {clang} for the XDP program: {e} (the `xdp` feature needs clang with the BPF target)"));
    assert!(status.success(), "compiling src/xdp/owx.bpf.c failed");
}

#[cfg(feature = "dpdk")]
fn dpdk() {
    let pc = std::env::var("DPDK_PKG_CONFIG_PATH").unwrap_or_default();
    let run = |args: &[&str]| {
        let out = std::process::Command::new("pkg-config")
            .env("PKG_CONFIG_PATH", &pc)
            .args(args)
            .output()
            .expect("run pkg-config (install pkg-config)");
        if !out.status.success() {
            panic!(
                "feature `dpdk`: libdpdk not found (set DPDK_PKG_CONFIG_PATH to a DPDK build's pkgconfig dir, e.g. \
                 target/dpdk/install/lib/x86_64-linux-gnu/pkgconfig): {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        String::from_utf8(out.stdout).unwrap()
    };
    let mut cc = cc::Build::new();
    cc.file("src/xdp/owx_dpdk.c").flag_if_supported("-Wno-unused-parameter");
    for flag in run(&["--cflags", "libdpdk"]).split_whitespace() {
        if let Some(d) = flag.strip_prefix("-I") {
            cc.include(d);
        } else {
            cc.flag(flag);
        }
    }
    cc.compile("owx_dpdk");
    // Each library once (DPDK's .pc can name one twice), whole-archive if
    // any mention needs it, in first-seen order.
    let mut libs: Vec<(String, bool)> = Vec::new();
    for flag in run(&["--static", "--libs", "libdpdk"]).split_whitespace() {
        let (name, whole) = if let Some(d) = flag.strip_prefix("-L") {
            println!("cargo:rustc-link-search=native={d}");
            continue;
        } else if let Some(l) = flag.strip_prefix("-l:") {
            // -l:librte_x.a: DPDK's drivers (buses, mempool ops, PMDs)
            // register from constructors no symbol of ours references, so
            // whole archives.
            (l.trim_start_matches("lib").trim_end_matches(".a").to_string(), true)
        } else if let Some(l) = flag.strip_prefix("-l") {
            (l.to_string(), false)
        } else {
            continue;
        };
        match libs.iter_mut().find(|(n, _)| *n == name) {
            Some(e) => e.1 |= whole,
            None => libs.push((name, whole)),
        }
    }
    for (name, whole) in libs {
        if whole {
            println!("cargo:rustc-link-lib=static:+whole-archive,-bundle={name}");
        } else if name.starts_with("rte_") {
            println!("cargo:rustc-link-lib=static:-bundle={name}"); // only what's used
        } else {
            println!("cargo:rustc-link-lib={name}");
        }
    }
}
