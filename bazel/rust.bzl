"""SPACE Rust compilation macros with per-target error policy checks."""

load("@rules_rs//rs:cargo_build_script.bzl", _cargo_build_script = "cargo_build_script")
load("@rules_rs//rs:rust_binary.bzl", _rust_binary = "rust_binary")
load("@rules_rs//rs:rust_library.bzl", _rust_library = "rust_library")
load("@rules_rs//rs:rust_proc_macro.bzl", _rust_proc_macro = "rust_proc_macro")
load("@rules_rs//rs:rust_test.bzl", _rust_test = "rust_test")

_REPO_ROOT = Label("//:Cargo.toml").workspace_root

# Matches [workspace.package].version in Cargo.toml and version in MODULE.bazel
# so targets without an explicit version attribute still receive CARGO_PKG_VERSION.
_WORKSPACE_VERSION = "0.8.2"

_LIBRARY_ROOTS = (
    "crates/l10_foundation/",
    "crates/l20_domain/",
    "crates/l30_storage/",
    "crates/l40_api/",
)

_ALL_ROOTS = _LIBRARY_ROOTS + (
    "crates/l50_app/",
    "crates/test_support/",
    "crates/tools/",
)

def _starts_with_any(path, prefixes):
    for prefix in prefixes:
        if path.startswith(prefix):
            return True
    return False

def _is_production_rust_file(file):
    if not file.is_source or not file.short_path.endswith(".rs"):
        return False
    path = file.short_path
    if not _starts_with_any(path, _ALL_ROOTS):
        return False
    if file.basename == "build.rs" or file.basename.endswith("tests.rs"):
        return False
    if "/tests/" in path or "/benches/" in path or "/examples/" in path:
        return False
    return True

def _shell_quote(value):
    return "'" + value.replace("'", "'\"'\"'") + "'"

def _rust_error_policy_test_impl(ctx):
    prod_srcs = [f for f in ctx.files.srcs if _is_production_rust_file(f)]
    lib_srcs = [f for f in prod_srcs if _starts_with_any(f.short_path, _LIBRARY_ROOTS)]

    script = ctx.actions.declare_file(ctx.label.name + ".sh")
    if not prod_srcs:
        ctx.actions.write(
            output = script,
            content = "#!/usr/bin/env bash\nexit 0\n",
            is_executable = True,
        )
        return [DefaultInfo(executable = script)]

    lib_args = " ".join([_shell_quote(f.short_path) for f in lib_srcs])
    all_args = " ".join([_shell_quote(f.short_path) for f in prod_srcs])

    lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "status=0",
    ]
    if lib_srcs:
        lines.extend([
            "lib_files=(" + lib_args + ")",
            'matches="$(grep -nE \'anyhow::|use[[:space:]]+anyhow\' -- "${lib_files[@]}" || true)"',
            'if [ -n "${matches}" ]; then',
            "    echo 'Error: production library code must return typed errors, not anyhow' >&2",
            '    echo "${matches}" >&2',
            "    status=1",
            "fi",
        ])
    lines.extend([
        "all_files=(" + all_args + ")",
        'matches="$(grep -nE \'impl[[:space:]]+(std::error::Error|Error)[[:space:]]+for[[:space:]]\' -- "${all_files[@]}" || true)"',
        'if [ -n "${matches}" ]; then',
        "    echo 'Error: derive thiserror::Error instead of implementing std::error::Error manually' >&2",
        '    echo "${matches}" >&2',
        "    status=1",
        "fi",
        'derive_without_debug="$(grep -nE \'#\\[derive\\([^]]*(thiserror::Error|Error)\' -- "${all_files[@]}" | grep -v \'Debug\' || true)"',
        'if [ -n "${derive_without_debug}" ]; then',
        "    echo 'Error: every thiserror-derived error must also derive Debug' >&2",
        '    echo "${derive_without_debug}" >&2',
        "    status=1",
        "fi",
        'exit "${status}"',
    ])

    ctx.actions.write(
        output = script,
        content = "\n".join(lines) + "\n",
        is_executable = True,
    )
    return [
        DefaultInfo(
            executable = script,
            runfiles = ctx.runfiles(files = prod_srcs),
        ),
    ]

rust_error_policy_test = rule(
    implementation = _rust_error_policy_test_impl,
    test = True,
    attrs = {
        "srcs": attr.label_list(
            allow_files = [".rs"],
            doc = "Rust source files checked against SPACE's error policy.",
        ),
    },
)

def _register_crate_sources():
    if native.package_name().startswith("crates/") and not native.existing_rule("crate_sources"):
        native.filegroup(
            name = "crate_sources",
            srcs = ["Cargo.toml"] + native.glob(
                [
                    "**/*.rs",
                    "**/*.sql",
                ],
                allow_empty = True,
            ),
            visibility = ["//:__pkg__"],
        )

def _emit_error_policy_test(name, visibility, srcs):
    rust_error_policy_test(
        name = name + "_error_policy_test",
        srcs = srcs,
        size = "small",
        visibility = visibility,
    )

def _prefix_manifest_dir(env):
    if not _REPO_ROOT or type(env) != "dict":
        return env
    manifest_dir = env.get("CARGO_MANIFEST_DIR")
    if not manifest_dir or manifest_dir.startswith("/") or manifest_dir.startswith(_REPO_ROOT + "/"):
        return env
    updated = dict(env)
    updated["CARGO_MANIFEST_DIR"] = _REPO_ROOT + "/" + manifest_dir
    return updated

def _with_manifest_dir(kwargs, attr_name):
    if attr_name in kwargs:
        kwargs = dict(kwargs)
        kwargs[attr_name] = _prefix_manifest_dir(kwargs[attr_name])
    return kwargs

def _library_impl(name, visibility, srcs, **kwargs):
    _emit_error_policy_test(name, visibility, srcs)
    _rust_library(
        name = name,
        visibility = visibility,
        srcs = srcs,
        **_with_manifest_dir(kwargs, "rustc_env")
    )

def _binary_impl(name, visibility, srcs, **kwargs):
    _emit_error_policy_test(name, visibility, srcs)
    _rust_binary(
        name = name,
        visibility = visibility,
        srcs = srcs,
        **_with_manifest_dir(kwargs, "rustc_env")
    )

def _test_impl(name, visibility, **kwargs):
    _rust_test(
        name = name,
        visibility = visibility,
        **_with_manifest_dir(kwargs, "rustc_env")
    )

_space_rust_library = macro(
    inherit_attrs = _rust_library,
    attrs = {
        "rustc_env": attr.string_dict(configurable = False),
        "srcs": attr.label_list(allow_files = [".rs"], mandatory = True),
        "version": attr.string(default = _WORKSPACE_VERSION),
    },
    implementation = _library_impl,
)

_space_rust_binary = macro(
    inherit_attrs = _rust_binary,
    attrs = {
        "rustc_env": attr.string_dict(configurable = False),
        "srcs": attr.label_list(allow_files = [".rs"], mandatory = True),
        "version": attr.string(default = _WORKSPACE_VERSION),
    },
    implementation = _binary_impl,
)

_space_rust_test = macro(
    inherit_attrs = _rust_test,
    attrs = {
        "rustc_env": attr.string_dict(configurable = False),
        "version": attr.string(default = _WORKSPACE_VERSION),
    },
    implementation = _test_impl,
)

def space_rust_library(name, **kwargs):
    _register_crate_sources()
    _space_rust_library(name = name, **kwargs)

def space_rust_binary(name, **kwargs):
    _register_crate_sources()
    _space_rust_binary(name = name, **kwargs)

def space_rust_test(name, **kwargs):
    _register_crate_sources()
    _space_rust_test(name = name, **kwargs)

# @rules_rs//rs:rust_proc_macro.bzl exports a Starlark function rather than a
# rule, so it cannot supply inherit_attrs to a symbolic macro.
def space_rust_proc_macro(name, srcs, visibility = None, version = _WORKSPACE_VERSION, **kwargs):
    _register_crate_sources()
    _emit_error_policy_test(name, visibility, srcs)
    _rust_proc_macro(
        name = name,
        srcs = srcs,
        version = version,
        visibility = visibility,
        **_with_manifest_dir(kwargs, "rustc_env")
    )

# @rules_rs//rs:cargo_build_script.bzl exports a Starlark wrapper function
# rather than a rule, so it cannot supply inherit_attrs to a symbolic macro.
def space_cargo_build_script(name, visibility = None, version = _WORKSPACE_VERSION, **kwargs):
    _cargo_build_script(
        name = name,
        version = version,
        visibility = visibility,
        **_with_manifest_dir(kwargs, "build_script_env")
    )
