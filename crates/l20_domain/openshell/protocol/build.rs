fn main() -> anyhow::Result<()> {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR")?;
    let proto_dir = std::path::Path::new(&manifest_dir).join("../../../../proto/openshell/v0_1_13");
    let out_dir = std::env::var("OUT_DIR")?;
    let descriptor_path = std::path::Path::new(&out_dir).join("openshell_compute_descriptor.bin");

    let compute_driver_proto = proto_dir.join("compute_driver.proto");
    // The supervisor admission RPC subset the driver
    // calls on the gateway. It imports the pinned v0_1_13 sandbox.proto.
    let demo_dir = std::path::Path::new(&manifest_dir).join("../../../../proto/openshell/demo");
    let supervisor_admission_proto = demo_dir.join("supervisor_admission.proto");
    let proto_dirs = [
        proto_dir,
        demo_dir,
        pplx_space_spaced_build::protobuf_include_dir()?,
    ];
    let builder = tonic_prost_build::configure();
    pplx_space_common_proto_build::compile_protos_with_descriptor_set(
        builder,
        &descriptor_path,
        &[compute_driver_proto, supervisor_admission_proto],
        &proto_dirs,
    )?;

    Ok(())
}
