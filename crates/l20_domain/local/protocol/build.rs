fn main() -> anyhow::Result<()> {
    let manifest = std::env::var("CARGO_MANIFEST_DIR")?;
    let root = std::path::Path::new(&manifest).join("../../../../proto");
    let descriptor =
        std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("local_descriptor.bin");
    pplx_space_common_proto_build::compile_protos_with_descriptor_set(
        tonic_prost_build::configure()
            .extern_path(".space.net.policy.v1", "::pplx_space_net_common::proto"),
        &descriptor,
        &[root.join("local/v1/local.proto")],
        &[root],
    )?;
    Ok(())
}
