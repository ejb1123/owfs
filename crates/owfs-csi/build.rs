// Compile the vendored CSI spec (proto/csi.proto, v1.10.0) with protox, a
// pure-Rust protobuf compiler: building needs no `protoc`.
fn main() {
    println!("cargo:rerun-if-changed=proto/csi.proto");
    let fds = protox::compile(["csi.proto"], ["proto"]).expect("compile proto/csi.proto");
    tonic_build::configure()
        .build_client(true) // tests drive the server through the generated client
        .build_server(true)
        .compile_fds(fds)
        .expect("generate CSI gRPC code");
}
