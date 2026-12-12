"""Native Bazel test rules for cargo-deny and cargo-vet dependency vetting."""

_RUNFILES_INIT = """\
# --- begin runfiles.bash initialization v3 ---
set -uo pipefail; set +e; f=bazel_tools/tools/bash/runfiles/runfiles.bash
# shellcheck disable=SC1090
source "${RUNFILES_DIR:-/dev/null}/$f" 2>/dev/null || \\
  source "$(grep -sm1 "^$f " "${RUNFILES_MANIFEST_FILE:-/dev/null}" | cut -f2- -d' ')" 2>/dev/null || \\
  source "$0.runfiles/$f" 2>/dev/null || \\
  source "$(grep -sm1 "^$f " "$0.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \\
  source "$(grep -sm1 "^$f " "$0.exe.runfiles_manifest" | cut -f2- -d' ')" 2>/dev/null || \\
  { echo>&2 "ERROR: cannot find $f"; exit 1; }; f=; set -e
# --- end runfiles.bash initialization v3 ---

resolve_runfile() {
  local path="$1"
  local resolved
  resolved="$(rlocation "${path}")"
  if [[ -z "${resolved}" || ! -e "${resolved}" ]]; then
    echo "cargo_vet.bzl: failed to resolve runfile: ${path}" >&2
    exit 1
  fi
  printf '%s\\n' "${resolved}"
}"""

def _shell_quote(value):
    return "'" + value.replace("'", "'\"'\"'") + "'"

def _rlocation_path(ctx, file):
    if file.short_path.startswith("../"):
        return file.short_path[3:]
    return ctx.workspace_name + "/" + file.short_path

def _write_vetting_launcher(ctx, command_lines, extra_targets = []):
    launcher = ctx.actions.declare_file(ctx.label.name + ".sh")
    lines = [
        "#!/usr/bin/env bash",
        _RUNFILES_INIT,
        "tool=\"$(resolve_runfile " + _shell_quote(_rlocation_path(ctx, ctx.file.tool)) + ")\"",
        "cargo_bin=\"$(resolve_runfile " + _shell_quote(_rlocation_path(ctx, ctx.file.cargo)) + ")\"",
        "rustc_bin=\"$(resolve_runfile " + _shell_quote(_rlocation_path(ctx, ctx.file.rustc)) + ")\"",
        "manifest_path=\"$(resolve_runfile " + _shell_quote(_rlocation_path(ctx, ctx.file.manifest)) + ")\"",
        "workspace_dir=\"$(cd \"$(dirname \"${manifest_path}\")\" && pwd -P)\"",
        "tmp_root=\"${TEST_TMPDIR:-$(mktemp -d)}\"",
        "export HOME=\"${tmp_root}/home\" CARGO_HOME=\"${tmp_root}/cargo-home\" CARGO_TARGET_DIR=\"${tmp_root}/target\"",
        "export CARGO=\"${cargo_bin}\" RUSTC=\"${rustc_bin}\"",
        "PATH=\"$(dirname \"${tool}\"):$(dirname \"${cargo_bin}\"):$(dirname \"${rustc_bin}\"):${PATH}\"",
        "export PATH",
        "mkdir -p \"${HOME}\" \"${CARGO_HOME}\" \"${CARGO_TARGET_DIR}\"",
        "cd \"${workspace_dir}\"",
    ] + command_lines

    ctx.actions.write(
        output = launcher,
        content = "\n".join(lines) + "\n",
        is_executable = True,
    )

    extra_files = []
    for target in extra_targets:
        extra_files.extend(target[DefaultInfo].files.to_list())

    runfiles = ctx.runfiles(
        files = [
            ctx.file.tool,
            ctx.file.cargo,
            ctx.file.rustc,
            ctx.file.manifest,
        ] + ctx.files.data + extra_files,
    ).merge_all(
        [
            ctx.attr._runfiles[DefaultInfo].default_runfiles,
            ctx.attr.tool[DefaultInfo].default_runfiles,
            ctx.attr.cargo[DefaultInfo].default_runfiles,
            ctx.attr.rustc[DefaultInfo].default_runfiles,
        ] + [
            dep[DefaultInfo].default_runfiles
            for dep in ctx.attr.data + extra_targets
        ],
    )
    return [
        DefaultInfo(
            executable = launcher,
            runfiles = runfiles,
        ),
    ]

def _cargo_deny_test_impl(ctx):
    return _write_vetting_launcher(
        ctx,
        command_lines = [
            "exec \"${tool}\" --locked --all-features check advisories licenses sources",
        ],
    )

def _cargo_vet_test_impl(ctx):
    copy_lines = [
        "store_dir=\"${tmp_root}/supply-chain\"",
        "mkdir -p \"${store_dir}\"",
    ]
    for supply_file in ctx.files.supply_chain:
        src_rloc = _shell_quote(_rlocation_path(ctx, supply_file))
        dst_name = _shell_quote(supply_file.basename)
        copy_lines.append("cp -L \"$(resolve_runfile " + src_rloc + ")\" \"${store_dir}/\"" + dst_name)
    copy_lines.extend([
        "chmod u+w \"${store_dir}\"/*",
        "exec \"${tool}\" vet --locked --store-path \"${store_dir}\" --cache-dir \"${tmp_root}/cargo-vet-cache\"",
    ])
    return _write_vetting_launcher(
        ctx,
        command_lines = copy_lines,
        extra_targets = ctx.attr.supply_chain,
    )

_COMMON_ATTRS = {
    "cargo": attr.label(
        allow_single_file = True,
        cfg = "exec",
        default = "@rules_rust//rust/toolchain:current_cargo_files",
        doc = "Hermetic cargo binary from the Bazel Rust toolchain.",
    ),
    "data": attr.label_list(
        allow_files = True,
        doc = "Workspace Cargo.lock, crate sources, and configuration files.",
        mandatory = True,
    ),
    "manifest": attr.label(
        allow_single_file = True,
        default = "//:Cargo.toml",
        doc = "Workspace root Cargo.toml.",
    ),
    "rustc": attr.label(
        allow_single_file = True,
        cfg = "exec",
        default = "@rules_rust//rust/toolchain:current_rustc_files",
        doc = "Hermetic rustc binary from the Bazel Rust toolchain.",
    ),
    "tool": attr.label(
        allow_single_file = True,
        cfg = "exec",
        doc = "Pinned cargo-deny or cargo-vet executable.",
        executable = True,
        mandatory = True,
    ),
    "_runfiles": attr.label(
        default = "@rules_shell//shell/runfiles",
        doc = "Bazel Bash runfiles library for rlocation resolution.",
    ),
}

cargo_deny_test = rule(
    implementation = _cargo_deny_test_impl,
    test = True,
    attrs = _COMMON_ATTRS,
    doc = "Runs `cargo-deny --locked --all-features check advisories licenses sources` using Bazel's Rust toolchain.",
)

cargo_vet_test = rule(
    implementation = _cargo_vet_test_impl,
    test = True,
    attrs = _COMMON_ATTRS | {
        "supply_chain": attr.label_list(
            allow_files = True,
            doc = "Checked-in supply-chain files (audits.toml, config.toml, imports.lock).",
            mandatory = True,
        ),
    },
    doc = "Runs `cargo-vet vet --locked` against the checked-in supply-chain store using Bazel's Rust toolchain.",
)
