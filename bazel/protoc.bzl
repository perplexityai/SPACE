"""Hermetic prebuilt protoc and well-known protobuf include directory for build scripts."""

def _resolved_protoc_impl(ctx):
    protoc = ctx.toolchains["@protobuf//bazel/private:proto_toolchain_type"].proto.proto_compiler
    out = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.symlink(
        output = out,
        target_file = protoc.executable,
        is_executable = True,
    )
    return [
        DefaultInfo(
            files = depset([out]),
            executable = out,
            runfiles = ctx.runfiles(files = [out, protoc.executable]),
        ),
    ]

resolved_protoc = rule(
    implementation = _resolved_protoc_impl,
    executable = True,
    toolchains = ["@protobuf//bazel/private:proto_toolchain_type"],
)

def _protoc_include_dir_impl(ctx):
    out = ctx.actions.declare_directory(ctx.label.name)
    files = ctx.files.srcs
    if not files:
        fail("protoc_include_dir requires at least one source file")
    src_root = files[0].path.split("/google/protobuf/", 1)[0]
    ctx.actions.run_shell(
        inputs = files,
        outputs = [out],
        command = 'mkdir -p "$2/google/protobuf" && cp -RL "$1/google/protobuf"/. "$2/google/protobuf"/',
        arguments = [src_root, out.path],
        mnemonic = "ProtocIncludeDir",
        progress_message = "Staging hermetic protoc well-known proto includes",
    )
    return [DefaultInfo(files = depset([out]))]

protoc_include_dir = rule(
    implementation = _protoc_include_dir_impl,
    attrs = {
        "srcs": attr.label_list(
            allow_files = True,
            mandatory = True,
        ),
    },
)

def _protoc_vars_impl(ctx):
    return [
        platform_common.TemplateVariableInfo({
            "PROTOC": ctx.executable.protoc.path,
            "PROTOC_INCLUDE": ctx.file.include_dir.path,
        }),
    ]

protoc_vars = rule(
    implementation = _protoc_vars_impl,
    attrs = {
        "include_dir": attr.label(
            allow_single_file = True,
            mandatory = True,
        ),
        "protoc": attr.label(
            allow_single_file = True,
            cfg = "exec",
            executable = True,
            mandatory = True,
        ),
    },
)
