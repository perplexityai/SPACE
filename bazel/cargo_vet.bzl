"""Native Bazel test rules for cargo-deny and cargo-vet dependency vetting."""

def _shell_quote(value):
    return "'" + value.replace("'", "'\"'\"'") + "'"

def _write_vetting_launcher(ctx, command_lines, extra_files = []):
    launcher = ctx.actions.declare_file(ctx.label.name + ".sh")
    lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "tool=\"$(realpath " + _shell_quote(ctx.file.tool.short_path) + ")\"",
        "cargo_bin=\"$(realpath " + _shell_quote(ctx.file.cargo.short_path) + ")\"",
        "rustc_bin=\"$(realpath " + _shell_quote(ctx.file.rustc.short_path) + ")\"",
        "workspace_dir=\"$(cd \"$(dirname " + _shell_quote(ctx.file.manifest.short_path) + ")\" && pwd -P)\"",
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

    runfiles = ctx.runfiles(
        files = [
            ctx.file.tool,
            ctx.file.cargo,
            ctx.file.rustc,
            ctx.file.manifest,
        ] + ctx.files.data + extra_files,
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
    return _write_vetting_launcher(
        ctx,
        command_lines = [
            "store_dir=\"${tmp_root}/supply-chain\"",
            "mkdir -p \"${store_dir}\"",
            "cp -L \"${workspace_dir}/supply-chain/\"* \"${store_dir}/\"",
            "chmod u+w \"${store_dir}\"/*",
            "exec \"${tool}\" vet --locked --store-path \"${store_dir}\" --cache-dir \"${tmp_root}/cargo-vet-cache\"",
        ],
        extra_files = ctx.files.supply_chain,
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
