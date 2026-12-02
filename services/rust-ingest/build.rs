fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc_path = protoc_bin_vendored::protoc_bin_path()?;
    std::env::set_var("PROTOC", protoc_path);

    let proto_file = "../../proto/puzzle/v1/pipeline.proto";
    println!("cargo:rerun-if-changed={proto_file}");

    tonic_build::configure()
        .build_client(false)
        .compile_protos(&[proto_file], &["../../proto"])?;
    Ok(())
}
