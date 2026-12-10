"""Starlark macros for SPACE workspace Rust crates."""

load("@crates//:data.bzl", "DEP_DATA")
load("@rules_rs//rs:cargo_build_script.bzl", "cargo_build_script")
load("@rules_rs//rs:rust_binary.bzl", "rust_binary")
load("@rules_rs//rs:rust_library.bzl", "rust_library")
load("@rules_rs//rs:rust_proc_macro.bzl", "rust_proc_macro")
load("@rules_rs//rs:rust_test.bzl", "rust_test")

def _workspace_label(label):
    if label.startswith("//crates/"):
        return label.split(":")[0] + ":lib"
    return label

def _resolve_deps(data, kinds):
    kinds = [kinds] if type(kinds) == "string" else kinds
    shared = {_workspace_label(v): True for kind in kinds for v in data[kind]}
    platforms = {
        p: True
        for kind in kinds
        for p in data.get(kind + "_by_platform", {})
    }
    result = list(shared)
    if platforms:
        branches = {}
        for platform in platforms:
            branches[platform] = list({
                _workspace_label(v): True
                for kind in kinds
                for v in data.get(kind + "_by_platform", {}).get(platform, [])
                if _workspace_label(v) not in shared
            })
        branches["//conditions:default"] = []
        result += select(branches)
    return result

def _dep_keys(data, kinds):
    kinds = [kinds] if type(kinds) == "string" else kinds
    keys = {_workspace_label(v): True for kind in kinds for v in data[kind]}
    for kind in kinds:
        for values in data.get(kind + "_by_platform", {}).values():
            for v in values:
                keys[_workspace_label(v)] = True
    return keys

def _filter_aliases(aliases, dep_keys):
    return {k: v for k, v in aliases.items() if k in dep_keys}

# buildifier: disable=unnamed-macro
def space_rust_crate(
        package,
        version,
        env,
        library,
        binaries,
        integrations,
        examples,
        library_name,
        proc_macro = False,
        build_script = False,
        extra_build_script_data = [],
        extra_compile_data = [],
        extra_test_data = [],
        extra_test_env = {},
        test_crate_features = [],
        relative_manifest_dir = False,
        manual_unit_tests = False,
        manual_bin_tests = [],
        manual_integration_tests = True,
        unit_test_args = [],
        unit_test_tags = [],
        unit_test_timeout = None):
    """Declares Bazel targets for a SPACE Cargo workspace crate.

    Args:
      package: Cargo package name.
      version: Cargo package version string.
      env: Additional rustc environment variables.
      library: Library root path (for example "src/lib.rs"), or None.
      binaries: List of (name, root) tuples for crate binaries.
      integrations: List of (name, root) tuples for integration tests.
      examples: List of (name, root) tuples for crate examples.
      library_name: Rust crate identifier for the library target.
      proc_macro: Whether the library target is a proc-macro crate.
      build_script: Whether the crate has a build.rs script.
      extra_build_script_data: Additional data labels for build.rs.
      extra_compile_data: Additional compile_data labels for the crate.
      extra_test_data: Additional data labels for test targets.
      extra_test_env: Additional runtime env vars for test targets.
      test_crate_features: Extra crate features enabled only on test targets.
      relative_manifest_dir: Whether to pass a relative CARGO_MANIFEST_DIR.
      manual_unit_tests: Whether to tag unit_test as manual.
      manual_bin_tests: Binary names whose *_test targets are tagged manual.
      manual_integration_tests: Whether to tag integration tests as manual.
      unit_test_args: Extra CLI args passed to unit_test.
      unit_test_tags: Extra tags added to unit_test.
      unit_test_timeout: Optional Bazel timeout override for unit_test.
    """
    if not package:
        fail("space_rust_crate requires a non-empty package name")
    path = native.package_name()
    data = DEP_DATA[path]
    sources = native.glob(["**/*.rs"], allow_empty = True)
    files = native.glob(["**"], exclude = ["BUILD.bazel"], allow_empty = True)
    features = data["crate_features"]
    bin_features = [f for f in features if f not in ("test-hooks", "test-support")]
    test_features = list({f: True for f in features + test_crate_features})
    all_aliases = {_workspace_label(k): v for k, v in data["aliases"].items()}
    deps = _resolve_deps(data, "deps")
    test_deps = _resolve_deps(data, ["deps", "dev_deps"])
    lib_aliases = _filter_aliases(all_aliases, _dep_keys(data, "deps"))
    test_aliases = _filter_aliases(all_aliases, _dep_keys(data, ["deps", "dev_deps"]))

    if build_script:
        cargo_build_script(
            name = "build_script",
            srcs = ["build.rs"],
            build_script_env = {
                "CARGO_MANIFEST_DIR": path,
                "CARGO_WORKSPACE_DIR": "../" * len(path.split("/")),
                "PROTOC": "$(execpath //bazel:protoc)",
                "PROTOC_INCLUDE": "$(execpath //bazel:protoc_include_dir)",
            },
            crate_features = bin_features,
            crate_name = data["crate_name"] + "_build_script",
            data = files + [
                "//bazel:protoc_include_dir",
                "//bazel:protoc_includes",
            ] + extra_build_script_data,
            edition = data["edition"],
            rustc_env = env,
            tools = ["//bazel:protoc"],
            version = version,
            deps = _resolve_deps(data, "build_deps"),
        )
        deps = deps + [":build_script"]
        test_deps = test_deps + [":build_script"]

    rustc_env = dict(env, INSTA_WORKSPACE_ROOT = ".")
    if relative_manifest_dir:
        rustc_env["CARGO_MANIFEST_DIR"] = path
    common = dict(
        compile_data = files + extra_compile_data,
        crate_features = features,
        edition = data["edition"],
        rustc_env = rustc_env,
        srcs = sources,
        version = version,
        visibility = ["//visibility:public"],
    )
    bin_common = dict(common, crate_features = bin_features)
    test_common = dict(common, crate_features = test_features)

    native.filegroup(
        name = "sources",
        srcs = files,
        visibility = ["//visibility:public"],
    )

    test_data = files + extra_compile_data + extra_test_data
    test_env = dict({"CARGO_MANIFEST_DIR": path}, **extra_test_env)

    unit_test_extra = {}
    if unit_test_args:
        unit_test_extra["args"] = unit_test_args
    if unit_test_timeout:
        unit_test_extra["timeout"] = unit_test_timeout

    if library:
        rule = rust_proc_macro if proc_macro else rust_library
        rule(
            name = "lib",
            aliases = lib_aliases,
            crate_name = library_name,
            crate_root = library,
            deps = deps,
            **common
        )
        rust_test(
            name = "unit_test",
            aliases = test_aliases,
            crate_name = library_name,
            crate_root = library,
            data = test_data,
            env = test_env,
            tags = (["manual"] if manual_unit_tests else []) + unit_test_tags,
            deps = test_deps,
            **(test_common | unit_test_extra)
        )

    for name, entry in binaries.items():
        extra = [":lib"] if library else []
        bin_target = name if name != "lib" else name + "_bin"
        rust_binary(
            name = bin_target,
            aliases = lib_aliases,
            crate_name = name.replace("-", "_"),
            crate_root = entry,
            deps = deps + extra,
            **bin_common
        )
        rust_test(
            name = bin_target + "_test",
            aliases = test_aliases,
            crate_name = name.replace("-", "_"),
            crate_root = entry,
            data = test_data,
            env = test_env,
            tags = (["manual"] if (manual_unit_tests or name in manual_bin_tests) else []) + unit_test_tags,
            deps = test_deps + extra,
            **(test_common | unit_test_extra)
        )

    for name, spec in integrations.items():
        integration = dict(test_common)
        bin_targets = [b if b != "lib" else b + "_bin" for b in binaries]
        binary_labels = [":" + b for b in bin_targets]
        integration["compile_data"] = test_common["compile_data"] + binary_labels
        integration["rustc_env"] = dict(
            rustc_env,
            **{
                "CARGO_BIN_EXE_" + binary: "$(rootpath :" + (binary if binary != "lib" else binary + "_bin") + ")"
                for binary in binaries
            }
        )
        rust_test(
            name = "integration_" + name,
            aliases = test_aliases,
            crate_name = name.replace("-", "_"),
            crate_root = spec["path"],
            data = test_data + binary_labels,
            env = test_env,
            tags = ["manual"] if manual_integration_tests else [],
            use_libtest_harness = spec.get("harness", True),
            deps = test_deps + ([":lib"] if library else []),
            **integration
        )

    for name, entry in examples.items():
        rust_binary(
            name = "example_" + name,
            aliases = test_aliases,
            crate_name = name.replace("-", "_"),
            crate_root = entry,
            deps = test_deps + ([":lib"] if library else []),
            **bin_common
        )
