"""Hermetic Bazel guard and unit tests for downstream-consumable package loads."""

from __future__ import annotations

import os
from pathlib import Path

try:
    from python.runfiles import runfiles as _runfiles
except ImportError:
    _runfiles = None

from bazel.downstream_load_guard import find_violations

_MODULE = (
    'module(name = "space", version = "0.1.0")\n'
    'bazel_dep(name = "bazel_skylib", version = "1.9.2")\n'
    'bazel_dep(name = "rules_rs", version = "0.1.0")\n'
    'bazel_dep(name = "rules_python", version = "2.5.2", dev_dependency = True)\n'
    'bazel_dep(name = "rules_shell", version = "0.8.0", dev_dependency = True)\n'
    'dev_test_rules = use_extension("//bazel:dev_test_rules.bzl", "dev_test_rules")\n'
    'use_repo(dev_test_rules, "space_dev_test_rules")\n'
)


def _walk_workspace_files(root: Path) -> dict[str, str]:
    always_ignored = {".git", "__pycache__", "node_modules"}
    root_ignored = {".cache", ".terraform", ".venv", "bazel-bin", "bazel-out", "bazel-testlogs", "dist", "target", f"bazel-{root.name}"}
    return {
        (Path(dp) / fn).relative_to(root).as_posix(): (Path(dp) / fn).read_text(encoding="utf-8")
        for dp, dns, fns in os.walk(root)
        if not dns.__setitem__(
            slice(None),
            sorted(d for d in dns if d not in always_ignored and not (Path(dp) == root and d in root_ignored)),
        )
        for fn in sorted(fns)
        if fn in ("MODULE.bazel", "BUILD.bazel", "BUILD") or fn.endswith(".bzl")
    }


def _load_workspace_files() -> dict[str, str]:
    manifest_rloc = os.environ.get("SPACE_BAZEL_FILES_MANIFEST")
    if manifest_rloc and _runfiles is not None:
        rf = _runfiles.Create()
        assert rf is not None, "Bazel runfiles unavailable"
        manifest_path = rf.Rlocation(manifest_rloc)
        assert manifest_path, f"could not resolve {manifest_rloc}"
        repo_prefix = manifest_rloc.rsplit("/", 1)[0]
        return {
            rel: Path(rf.Rlocation(f"{repo_prefix}/files/{rel}.starlark")).read_text(encoding="utf-8")
            for rel in Path(manifest_path).read_text(encoding="utf-8").splitlines()
            if rel
        }
    return _walk_workspace_files(Path(__file__).resolve().parent.parent)


def _csv_env(name: str, default: str = "") -> tuple[str, ...]:
    return tuple(part.strip() for part in os.environ.get(name, default).split(",") if part.strip())


def test_workspace_downstream_loads_are_safe() -> None:
    violations = find_violations(
        files=_load_workspace_files(),
        seed_prefixes=_csv_env("SPACE_DOWNSTREAM_SEED_PREFIXES", "crates/,shim"),
        exclude_prefixes=_csv_env("SPACE_DOWNSTREAM_EXCLUDE_PREFIXES", "shim/tests"),
    )
    assert not violations, "Downstream Bzlmod load violations:\n" + "\n".join(violations)


def test_rejects_transitive_dev_repo_load_in_bzl() -> None:
    """Regression shape for #3547: crate loads .bzl that directly loads @rules_python."""
    files = {
        "MODULE.bazel": _MODULE,
        "bazel/rust_graph.bzl": (
            'load("@bazel_skylib//rules:common_settings.bzl", "BuildSettingInfo")\n'
            'load("@rules_python//python:py_test.bzl", "py_test")\n'
        ),
        "crates/app/svc/BUILD.bazel": (
            'load("//bazel:rust_graph.bzl", "rust_normal_graph")\n'
            'rust_binary(name = "svc", visibility = ["//visibility:public"])\n'
        ),
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert len(violations) == 1 and "bazel/rust_graph.bzl:2" in violations[0] and "@rules_python" in violations[0]


def test_rejects_direct_dev_repo_load_in_production_package() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "crates/lib/BUILD.bazel": (
            'load("@rules_shell//shell:sh_test.bzl", "sh_test")\n'
            'rust_library(name = "lib", visibility = ["//visibility:public"])\n'
        ),
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert len(violations) == 1 and "crates/lib/BUILD.bazel:1" in violations[0] and "@rules_shell" in violations[0]


def test_rejects_test_macro_load_in_non_crate_production_package() -> None:
    """Regression shape for #3593: production data package loading //bazel:sh_test.bzl."""
    files = {
        "MODULE.bazel": _MODULE,
        "bazel/sh_test.bzl": 'load("@space_dev_test_rules//:defs.bzl", "sh_test")\n',
        "crates/engine/BUILD.bazel": 'rust_library(name = "lib", data = ["//templates/seed:rootfs"], visibility = ["//visibility:public"])\n',
        "templates/seed/BUILD.bazel": 'load("//bazel:sh_test.bzl", "space_sh_test")\nfilegroup(name = "rootfs", srcs = ["seed.sh"], visibility = ["//visibility:public"])\n',
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert any("templates/seed/BUILD.bazel:1" in v and "sh_test.bzl" in v for v in violations)
    files["templates/seed/BUILD.bazel"] = 'filegroup(name = "rootfs", srcs = ["seed.sh"], visibility = ["//visibility:public"])\n'
    files["templates/seed/tests/BUILD.bazel"] = 'load("//bazel:sh_test.bzl", "space_sh_test")\n'
    assert find_violations(files, seed_prefixes=("crates/",)) == []


def test_allows_shimmed_crate_loads_and_dev_only_packages() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "bazel/rust.bzl": 'load("@space_dev_test_rules//:defs.bzl", "sh_test")\n',
        "bazel/BUILD.bazel": 'load("@rules_python//python:defs.bzl", "py_test")\n',
        "crates/lib/BUILD.bazel": (
            'load("//bazel:rust.bzl", "space_rust_library", "space_rust_test")\n'
            'space_rust_library(name = "lib", visibility = ["//visibility:public"])\n'
            'space_rust_test(name = "unit_test", data = ["//bazel:helper"])\n'
        ),
    }
    assert find_violations(files, seed_prefixes=("crates/",)) == []


def test_walk_preserves_nested_and_non_output_directories(tmp_path: Path) -> None:
    for rel in (
        "bazel-bin/BUILD.bazel",
        f"bazel-{tmp_path.name}/BUILD.bazel",
        "target/BUILD.bazel",
        "bazel-app/BUILD.bazel",
        "crates/bazel-helper/BUILD.bazel",
        "crates/app/target/rules.bzl",
    ):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text("# test\n", encoding="utf-8")
    walked = _walk_workspace_files(tmp_path)
    assert "bazel-bin/BUILD.bazel" not in walked and f"bazel-{tmp_path.name}/BUILD.bazel" not in walked and "target/BUILD.bazel" not in walked
    assert {"bazel-app/BUILD.bazel", "crates/bazel-helper/BUILD.bazel", "crates/app/target/rules.bzl"} <= set(walked)


def test_follows_constraint_label_dependencies() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "crates/lib/BUILD.bazel": 'rust_library(name = "lib", target_compatible_with = ["//platforms/custom:enabled"], visibility = ["//visibility:public"])\n',
        "platforms/custom/BUILD.bazel": 'load("@rules_python//python:defs.bzl", "py_test")\nconstraint_value(name = "enabled")\n',
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert len(violations) == 1 and "platforms/custom/BUILD.bazel:1" in violations[0]


def test_resolves_relative_loads_from_owning_package_and_without_colon() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "bazel/BUILD.bazel": "",
        "bazel/unsafe.bzl": 'load("@rules_python//python:defs.bzl", "py_test")\n',
        "bazel/sub/wrapper.bzl": 'load(":unsafe.bzl", "py_test")\n',
        "crates/a/BUILD.bazel": 'load("//bazel:sub/wrapper.bzl", "py_test")\nrust_library(name = "a", visibility = ["//visibility:public"])\n',
        "crates/b/BUILD.bazel": 'load("local.bzl", "x")\nrust_library(name = "b", visibility = ["//visibility:public"])\n',
        "crates/b/local.bzl": 'load("@rules_shell//shell:sh_test.bzl", "sh_test")\n',
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert any("bazel/unsafe.bzl:1" in v and "@rules_python" in v for v in violations)
    assert any("crates/b/local.bzl:1" in v and "@rules_shell" in v for v in violations)


def test_follows_bare_same_package_target_dependencies() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "crates/lib/BUILD.bazel": (
            'rust_library(name = "lib", data = ["helper"], visibility = ["//visibility:public"])\n'
            'filegroup(name = "helper", srcs = ["//templates/seed:rootfs"])\n'
        ),
        "templates/seed/BUILD.bazel": 'load("@rules_shell//shell:sh_test.bzl", "sh_test")\nfilegroup(name = "rootfs")\n',
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert len(violations) == 1 and "templates/seed/BUILD.bazel:1" in violations[0]


def test_skips_test_only_seed_packages_without_production_roots() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "crates/app/tests/BUILD.bazel": 'load("@rules_shell//shell:sh_test.bzl", "sh_test")\nsh_test(name = "smoke", srcs = ["smoke.sh"])\n',
    }
    assert find_violations(files, seed_prefixes=("crates/",)) == []


def test_ignores_metadata_attrs_for_bare_same_package_refs() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "crates/lib/BUILD.bazel": (
            'rust_library(name = "lib", tags = ["helper"], visibility = ["//visibility:public"])\n'
            'filegroup(name = "helper", srcs = ["//dev_only:asset"])\n'
        ),
        "dev_only/BUILD.bazel": 'load("@rules_shell//shell:sh_test.bzl", "sh_test")\nfilegroup(name = "asset")\n',
    }
    assert find_violations(files, seed_prefixes=("crates/",)) == []


def test_treats_public_exports_files_as_production_roots() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "crates/assets/BUILD.bazel": 'load("@rules_shell//shell:sh_test.bzl", "sh_test")\nexports_files(["a.txt"])\n',
        "crates/private/BUILD.bazel": (
            'load("@rules_shell//shell:sh_test.bzl", "sh_test")\n'
            'exports_files(["b.txt"], visibility = ["//visibility:private"])\n'
        ),
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert len(violations) == 1 and "crates/assets/BUILD.bazel:1" in violations[0]


def test_resolves_main_repo_at_prefix_loads() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "bazel/helper.bzl": 'load("@rules_python//python:defs.bzl", "py_test")\n',
        "crates/lib/BUILD.bazel": 'load("@//bazel:helper.bzl", "py_test")\nrust_library(name = "lib", visibility = ["//visibility:public"])\n',
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert len(violations) == 1 and "bazel/helper.bzl:1" in violations[0]


def test_follows_select_keys_in_configurable_metadata_attrs() -> None:
    files = {
        "MODULE.bazel": _MODULE,
        "crates/lib/BUILD.bazel": (
            'rust_library(name = "lib", features = select({"//build_config:enabled": ["f"], "//conditions:default": []}), '
            'visibility = ["//visibility:public"])\n'
        ),
        "build_config/BUILD.bazel": 'load("@rules_python//python:defs.bzl", "py_test")\nconfig_setting(name = "enabled")\n',
    }
    violations = find_violations(files, seed_prefixes=("crates/",))
    assert len(violations) == 1 and "build_config/BUILD.bazel:1" in violations[0]
