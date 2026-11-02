fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_file = "../../proto/dfs.proto";
    let proto_dir = "../../proto";

    println!("cargo:rerun-if-changed={}", proto_file);

    tonic_prost_build::configure()
        .compile_protos(&[proto_file], &[proto_dir])?;

    Ok(())
}
