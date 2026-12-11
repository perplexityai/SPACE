"""Bazel-native test rule running `archcheck` against the workspace tree."""

def _archcheck_test_impl(ctx):
    archcheck = ctx.executable.archcheck
    cargo = ctx.file._cargo
    rustc = ctx.file._rustc

    runner = ctx.actions.declare_file(ctx.label.name + ".sh")
    ctx.actions.write(
        output = runner,
        content = """#!/usr/bin/env bash
set -euo pipefail
ws="${{TEST_TMPDIR:?}}/workspace"
rm -rf "$ws"
mkdir -p "$ws"
for item in ARCHITECTURE.toml Cargo.lock Cargo.toml architecture-baseline.toml crates db; do
  cp -RL "$item" "$ws/$item"
done
cargo_bin="$(realpath "{cargo}")"
rustc_bin="$(realpath "{rustc}")"
archcheck_bin="$(realpath "{archcheck}")"
export PATH="$(dirname "$cargo_bin"):$(dirname "$rustc_bin"):$PATH"
exec "$archcheck_bin" --root "$ws"
""".format(
            archcheck = archcheck.short_path,
            cargo = cargo.short_path,
            rustc = rustc.short_path,
        ),
        is_executable = True,
    )

    runfiles = ctx.runfiles(files = ctx.files.data + [archcheck, cargo, rustc])
    runfiles = runfiles.merge_all([
        ctx.attr.archcheck[DefaultInfo].default_runfiles,
        ctx.attr._cargo[DefaultInfo].default_runfiles,
        ctx.attr._rustc[DefaultInfo].default_runfiles,
    ])
    return [DefaultInfo(executable = runner, runfiles = runfiles)]

archcheck_test = rule(
    implementation = _archcheck_test_impl,
    attrs = {
        "archcheck": attr.label(
            executable = True,
            cfg = "target",
            mandatory = True,
        ),
        "data": attr.label_list(
            allow_files = True,
            mandatory = True,
        ),
        "_cargo": attr.label(
            default = Label("@rules_rust//rust/toolchain:current_cargo_files"),
            allow_single_file = True,
        ),
        "_rustc": attr.label(
            default = Label("@rules_rust//rust/toolchain:current_rustc_files"),
            allow_single_file = True,
        ),
    },
    test = True,
)
