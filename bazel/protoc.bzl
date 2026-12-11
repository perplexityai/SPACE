"""Hermetic well-known protobuf include directory for protoc build scripts."""

def _protoc_include_dir_impl(ctx):
    out = ctx.actions.declare_directory(ctx.label.name)
    files = ctx.files.srcs
    if not files:
        fail("protoc_include_dir requires at least one source file")
    src_root = files[0].path.split("/include/", 1)[0] + "/include"
    ctx.actions.run_shell(
        inputs = files,
        outputs = [out],
        command = 'mkdir -p "$2" && cp -RL "$1"/. "$2"/',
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
