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
    root = Path(__file__).resolve().parent.parent
    ignored = {".cache", ".git", ".terraform", ".venv", "__pycache__", "dist", "node_modules", "target"}
    return {
        (Path(dp) / fn).relative_to(root).as_posix(): (Path(dp) / fn).read_text(encoding="utf-8")
        for dp, dns, fns in os.walk(root)
        if not dns.__setitem__(slice(None), sorted(d for d in dns if d not in ignored and not d.startswith("bazel-")))
        for fn in sorted(fns)
        if fn in ("MODULE.bazel", "BUILD.bazel", "BUILD") or fn.endswith(".bzl")
    }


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
