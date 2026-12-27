fn main() -> anyhow::Result<()> {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR")?;
    let proto_root = std::path::Path::new(&manifest_dir).join("../../../../../proto");
    let shared_includes = [
        proto_root.clone(),
        pplx_space_spaced_build::protobuf_include_dir()?,
    ];
    let out_dir = std::env::var("OUT_DIR")?;
    pplx_space_common_proto_build::compile_protos_with_descriptor_set(
        tonic_prost_build::configure().boxed(".space.spaced.update.v1.StageRequest.part.header"),
        // A test reads the numbers of the volume calls from it.
        &std::path::Path::new(&out_dir).join("volumes_descriptor_set.bin"),
        &[
            proto_root.join("spaced/platform/v1/platform.proto"),
            proto_root.join("spaced/update/v1/update.proto"),
            proto_root.join("spaced/volumes/v1/volumes.proto"),
        ],
        &shared_includes,
    )?;
    let operations_proto = proto_root.join("spaced/operations/v1/operations.proto");
    let operations_builder = tonic_prost_build::configure()
        .type_attribute(
            ".space.spaced.operations.v1.SendInputRequest",
            "#[derive(zeroize::Zeroize, zeroize::ZeroizeOnDrop)]",
        )
        .skip_debug([".space.spaced.operations.v1.SendInputRequest"])
        .bytes(".space.spaced.operations.v1.FileChunk.data");
    pplx_space_common_proto_build::compile_protos(
        operations_builder,
        std::slice::from_ref(&operations_proto),
        &shared_includes,
    )?;

    let builder = tonic_prost_build::configure()
        .extern_path(".space.spaced.update.v1", "crate::proto::update")
        .extern_path(".space.spaced.operations.v1", "crate::proto::operations")
        .extern_path(".space.spaced.platform.v1", "crate::proto::platform")
        .extern_path(".space.spaced.volumes.v1", "crate::proto::volumes");
    pplx_space_common_proto_build::compile_protos(
        builder,
        &[
            proto_root.join("spaced/bridge/guest/v1/guest.proto"),
            proto_root.join("spaced/worker/v1/worker.proto"),
        ],
        &shared_includes,
    )?;
    Ok(())
}
