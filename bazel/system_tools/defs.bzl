"""Hermetic system tool trees for Bazel test targets."""

def _rel_up(short_path):
    depth = len(short_path.split("/")) - 1
    return "../" * depth

def _system_tools_tree_impl(ctx):
    outs = []
    runfiles_deps = list(ctx.attr.data)
    for tool_name, tool_target in ctx.attr.tools.items():
        tool_file = tool_target.files.to_list()[0]
        out = ctx.actions.declare_file("{}/bin/{}".format(ctx.label.name, tool_name))
        ctx.actions.symlink(
            output = out,
            target_file = tool_file,
            is_executable = True,
        )
        outs.append(out)
        runfiles_deps.append(tool_target)

    runfiles = ctx.runfiles(files = outs + ctx.files.data)
    for dep in runfiles_deps:
        runfiles = runfiles.merge(dep[DefaultInfo].default_runfiles)
    return [DefaultInfo(files = depset(outs), runfiles = runfiles)]

system_tools_tree = rule(
    implementation = _system_tools_tree_impl,
    attrs = {
        "data": attr.label_list(allow_files = True),
        "tools": attr.string_keyed_label_dict(allow_files = True, mandatory = True),
    },
)

def _system_tools_jq_impl(ctx):
    jq_bin = ctx.toolchains["@jq.bzl//jq/toolchain:type"].jqinfo.bin
    out = ctx.actions.declare_file("{}/bin/jq".format(ctx.label.name))
    ctx.actions.symlink(
        output = out,
        target_file = jq_bin,
        is_executable = True,
    )
    return [DefaultInfo(
        files = depset([out]),
        runfiles = ctx.runfiles(files = [out, jq_bin]),
    )]

system_tools_jq = rule(
    implementation = _system_tools_jq_impl,
    toolchains = ["@jq.bzl//jq/toolchain:type"],
)

def _system_tools_helm_impl(ctx):
    helm_bin = ctx.toolchains["@rules_helm//helm:toolchain_type"].helm
    out = ctx.actions.declare_file("{}/bin/helm".format(ctx.label.name))
    ctx.actions.symlink(
        output = out,
        target_file = helm_bin,
        is_executable = True,
    )
    return [DefaultInfo(
        files = depset([out]),
        runfiles = ctx.runfiles(files = [out, helm_bin]),
    )]

system_tools_helm = rule(
    implementation = _system_tools_helm_impl,
    toolchains = ["@rules_helm//helm:toolchain_type"],
)

def _write_rel_wrapper(ctx, out, target_file):
    rel_target = _rel_up(out.short_path) + target_file.short_path
    ctx.actions.write(
        output = out,
        content = "\n".join([
            "#!/bin/sh",
            "set -eu",
            'script_dir="${0%/*}"',
            'exec "${{script_dir}}/{}" "$@"'.format(rel_target),
            "",
        ]),
        is_executable = True,
    )

def _system_tools_python_impl(ctx):
    py_runtime = ctx.toolchains["@rules_python//python:toolchain_type"].py3_runtime
    wrapper = ctx.actions.declare_file("{}/bin/python3".format(ctx.label.name))
    _write_rel_wrapper(ctx, wrapper, py_runtime.interpreter)
    runfiles = ctx.runfiles(
        files = [wrapper, py_runtime.interpreter],
        transitive_files = py_runtime.files,
    )
    return [DefaultInfo(files = depset([wrapper]), runfiles = runfiles)]

system_tools_python = rule(
    implementation = _system_tools_python_impl,
    toolchains = ["@rules_python//python:toolchain_type"],
)

def _system_tools_rust_impl(ctx):
    cargo_file = ctx.attr.cargo.files.to_list()[0]
    rustc_file = ctx.attr.rustc.files.to_list()[0]
    rustfmt_file = ctx.attr.rustfmt.files.to_list()[0]

    # Wrap cargo and rustfmt via relative runfiles exec so their ELF
    # $ORIGIN/../lib RUNPATH resolves against the toolchain tree on RBE
    # (where ctx.actions.symlink materializes as a standalone file copy).
    cargo_out = ctx.actions.declare_file("{}/bin/cargo".format(ctx.label.name))
    _write_rel_wrapper(ctx, cargo_out, cargo_file)

    rustfmt_out = ctx.actions.declare_file("{}/bin/rustfmt".format(ctx.label.name))
    _write_rel_wrapper(ctx, rustfmt_out, rustfmt_file)

    # Linux rustc resolves /proc/self/exe out of Bazel's runfiles tree, so wrap
    # it with an explicit --sysroot pointing at the runfiles sysroot.
    rustc_out = ctx.actions.declare_file("{}/bin/rustc".format(ctx.label.name))
    rel_rustc = _rel_up(rustc_out.short_path) + rustc_file.short_path
    rel_sysroot = rel_rustc.rsplit("/", 2)[0]
    ctx.actions.write(
        output = rustc_out,
        content = "\n".join([
            "#!/bin/sh",
            "set -eu",
            'script_dir="${0%/*}"',
            'rustc_bin="${{script_dir}}/{}"'.format(rel_rustc),
            'sysroot="${{script_dir}}/{}"'.format(rel_sysroot),
            "has_sysroot=0",
            "is_compile=0",
            'for arg in "$@"; do',
            '  case "$arg" in',
            "    --sysroot|--sysroot=*) has_sysroot=1 ;;",
            "    --crate-name|--crate-name=*|--test|*.rs) is_compile=1 ;;",
            "  esac",
            "done",
            'if [ "$has_sysroot" -eq 0 ] && [ "$is_compile" -eq 1 ]; then',
            '  exec "$rustc_bin" --sysroot "$sysroot" -C linker-features=-lld -C link-self-contained=-linker "$@"',
            'elif [ "$has_sysroot" -eq 0 ]; then',
            '  exec "$rustc_bin" --sysroot "$sysroot" "$@"',
            'elif [ "$is_compile" -eq 1 ]; then',
            '  exec "$rustc_bin" -C linker-features=-lld -C link-self-contained=-linker "$@"',
            "else",
            '  exec "$rustc_bin" "$@"',
            "fi",
            "",
        ]),
        is_executable = True,
    )

    outs = [cargo_out, rustc_out, rustfmt_out]
    runfiles_deps = [ctx.attr.cargo, ctx.attr.rustc, ctx.attr.rustfmt] + list(ctx.attr.data)
    runfiles = ctx.runfiles(files = outs + [cargo_file, rustc_file, rustfmt_file] + ctx.files.data)
    for dep in runfiles_deps:
        runfiles = runfiles.merge(dep[DefaultInfo].default_runfiles)
    return [DefaultInfo(files = depset(outs), runfiles = runfiles)]

system_tools_rust = rule(
    implementation = _system_tools_rust_impl,
    attrs = {
        "cargo": attr.label(allow_files = True, mandatory = True),
        "data": attr.label_list(allow_files = True),
        "rustc": attr.label(allow_files = True, mandatory = True),
        "rustfmt": attr.label(allow_files = True, mandatory = True),
    },
)

def system_tools_env(system_tools, env = None, data = None):
    """Build env and data additions for a list of system_tools targets.

    Args:
      system_tools: List of labels to system_tools_* targets.
      env: Existing env dict or None.
      data: Existing data label list or None.

    Returns:
      struct(env = dict, data = list) with SPACE_BAZEL_SYSTEM_TOOLS_PATH populated.
    """
    merged_env = dict(env or {})
    merged_data = list(data or [])
    if not system_tools:
        return struct(env = merged_env, data = merged_data)

    rel_dirs = []
    for tool in system_tools:
        lbl = Label(tool)
        rel_dir = "{}/{}/bin".format(lbl.package, lbl.name) if lbl.package else "{}/bin".format(lbl.name)
        if rel_dir not in rel_dirs:
            rel_dirs.append(rel_dir)
        if tool not in merged_data:
            merged_data.append(tool)

    existing = merged_env.get("SPACE_BAZEL_SYSTEM_TOOLS_PATH", "")
    merged_env["SPACE_BAZEL_SYSTEM_TOOLS_PATH"] = ":".join(rel_dirs + ([existing] if existing else []))
    return struct(env = merged_env, data = merged_data)
