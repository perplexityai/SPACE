"""Expose the same pinned crane executable that rules_oci uses for oci_push."""

_TYPE = "@rules_oci//oci:crane_toolchain_type"

def _crane_impl(ctx):
    binary = ctx.toolchains[_TYPE].crane_info.binary
    return [DefaultInfo(files = depset([binary]), runfiles = ctx.runfiles(files = [binary]))]

crane = rule(
    implementation = _crane_impl,
    toolchains = [_TYPE],
)
