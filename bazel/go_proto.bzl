"""Helpers for rules_go go_proto_library codegen parity with checked-in shim .pb.go files."""

load("@rules_go//go:def.bzl", "GoInfo")
load("@rules_go//proto:compiler.bzl", "GoProtoCompiler")

def _executable_file_impl(ctx):
    out = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.symlink(
        output = out,
        target_file = ctx.file.src,
        is_executable = True,
    )
    return [
        DefaultInfo(
            files = depset([out]),
            executable = out,
            runfiles = ctx.runfiles(files = [ctx.file.src]),
        ),
    ]

executable_file = rule(
    implementation = _executable_file_impl,
    attrs = {
        "src": attr.label(
            allow_single_file = True,
            mandatory = True,
        ),
    },
    executable = True,
)

def _pinned_protoc_go_proto_compiler_impl(ctx):
    base = ctx.attr.compiler[GoProtoCompiler]
    internal = base.internal
    return [
        GoProtoCompiler(
            deps = base.deps,
            compile = base.compile,
            valid_archive = base.valid_archive,
            always_generates = base.always_generates,
            internal = struct(
                options = internal.options,
                suffix = internal.suffix,
                suffixes = internal.suffixes,
                protoc = ctx.attr.protoc[DefaultInfo].files_to_run,
                go_protoc = internal.go_protoc,
                plugin = internal.plugin,
                import_path_option = internal.import_path_option,
            ),
        ),
        ctx.attr.compiler[GoInfo],
    ]

pinned_protoc_go_proto_compiler = rule(
    implementation = _pinned_protoc_go_proto_compiler_impl,
    attrs = {
        "compiler": attr.label(
            mandatory = True,
            providers = [GoProtoCompiler, GoInfo],
        ),
        "protoc": attr.label(
            cfg = "exec",
            executable = True,
            mandatory = True,
        ),
    },
)

def _select_generated_file_impl(ctx):
    files = ctx.attr.src[OutputGroupInfo][ctx.attr.output_group].to_list()
    matches = [f for f in files if f.basename == ctx.attr.filename]
    if len(matches) != 1:
        fail(
            "Expected exactly 1 file named %r in %s output group %r, found: %r" % (
                ctx.attr.filename,
                ctx.attr.src.label,
                ctx.attr.output_group,
                [f.basename for f in files],
            ),
        )
    return [DefaultInfo(files = depset(matches))]

select_generated_file = rule(
    implementation = _select_generated_file_impl,
    attrs = {
        "filename": attr.string(mandatory = True),
        "output_group": attr.string(default = "go_generated_srcs"),
        "src": attr.label(mandatory = True),
    },
)
