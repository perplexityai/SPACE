"""Toolchain and executable target for the pinned squawk SQL migration linter."""

def _squawk_toolchain_impl(ctx):
    return [
        platform_common.ToolchainInfo(
            squawk = ctx.file.squawk,
        ),
    ]

squawk_toolchain = rule(
    implementation = _squawk_toolchain_impl,
    attrs = {
        "squawk": attr.label(
            allow_single_file = True,
            mandatory = True,
        ),
    },
)

def _resolved_squawk_impl(ctx):
    squawk_bin = ctx.toolchains["//bazel/squawk:toolchain_type"].squawk
    out = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.symlink(
        output = out,
        target_file = squawk_bin,
        is_executable = True,
    )
    return [
        DefaultInfo(
            files = depset([out]),
            executable = out,
            runfiles = ctx.runfiles(files = [out, squawk_bin]),
        ),
    ]

resolved_squawk = rule(
    implementation = _resolved_squawk_impl,
    executable = True,
    toolchains = ["//bazel/squawk:toolchain_type"],
)
