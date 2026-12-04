// Compiles the owx XDP program (src/xdp/owx.bpf.c) when the `xdp` feature is
// on and the target is Linux. Needs clang with the BPF target; only kernel
// uapi headers are used.
fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/xdp/owx.bpf.c");
    let xdp = std::env::var_os("CARGO_FEATURE_XDP").is_some();
    let linux = std::env::var("CARGO_CFG_TARGET_OS").is_ok_and(|o| o == "linux");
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
