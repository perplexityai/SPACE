"""Verify Bazel Rust suite definitions stay in sync with `.config/nextest.toml`."""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path

try:
    from python.runfiles import runfiles as _runfiles
except ImportError:
    _runfiles = None


def _resolve_runfile(path_or_rloc: str) -> Path:
    if _runfiles is not None:
        rf = _runfiles.Create()
        if rf is not None:
            resolved = rf.Rlocation(path_or_rloc)
            if resolved and Path(resolved).is_file():
                return Path(resolved)
    direct = Path(path_or_rloc)
    if direct.is_file():
        return direct
    raise FileNotFoundError(f"unable to locate runfile: {path_or_rloc}")


def _repo_rel_dir(rloc_or_path: str) -> str:
    rel = rloc_or_path
    if not rel.startswith("crates/") and "/" in rel:
        rel = rel.split("/", 1)[1]
    return Path(rel).parent.as_posix()


def _extract_starlark_list(text: str, name: str) -> list[str]:
    match = re.search(rf"^{name}\s*=\s*\[(.*?)^\]", text, re.MULTILINE | re.DOTALL)
    if not match:
        raise AssertionError(f"missing {name} in rust_suites.bzl")
    return re.findall(r'"([^"]+)"', match.group(1))


def _label_packages(labels: list[str]) -> set[str]:
    return {label.split(":", 1)[0].lstrip("/") for label in labels}


def check_privileged_owners(expression, cargo_to_dir, harness_free, targets):
    # Package/test clauses are checked by each compiled unit inventory. The
    # whole-binary probes have no libtest harness: --list would run main().
    for package in set(re.findall(r"package\(([^)]+)\)", expression)):
        owner = f"//{cargo_to_dir[package]}"
        if not {owner + ":unit_test", owner + ":privileged_unit_test"} & targets:
            raise AssertionError(f"no privileged unit inventory for {package}")
    for binary in re.findall(r"binary_id\(([^)]+)\)", expression):
        package, _, name = binary.partition("::")
        label = f"//{cargo_to_dir[package]}:integration_{name}"
        if binary not in harness_free or label not in targets:
            raise AssertionError(f"binary_id({binary}) needs a privileged harness-free target {label}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--nextest-toml", required=True)
    parser.add_argument("--rust-suites-bzl", required=True)
    parser.add_argument("--cargo-toml", action="append", default=[])
    args = parser.parse_args()

    nextest_text = _resolve_runfile(args.nextest_toml).read_text(encoding="utf-8")
    nextest = tomllib.loads(nextest_text)
    suites_text = _resolve_runfile(args.rust_suites_bzl).read_text(encoding="utf-8")

    # Map Cargo package name -> workspace relative directory from Cargo.toml files.
    cargo_to_dir: dict[str, str] = {}
    harness_free = set()
    manifests = args.cargo_toml or (p.as_posix() for p in Path("crates").rglob("Cargo.toml"))
    for rloc in manifests:
        data = tomllib.loads(_resolve_runfile(rloc).read_text(encoding="utf-8"))
        pkg_name = data.get("package", {}).get("name")
        if pkg_name:
            cargo_to_dir[pkg_name] = _repo_rel_dir(rloc)
            harness_free.update(
                f"{pkg_name}::{test['name']}"
                for test in data.get("test", []) if test.get("harness") is False
            )

    # 1. Verify privileged group packages match PRIVILEGED_RBE_RUST_TESTS +
    #    PRIVILEGED_BTRFS_RUST_TESTS, and verify the two lists are disjoint.
    priv_overrides = [
        o for o in nextest.get("profile", {}).get("default", {}).get("overrides", [])
        if o.get("test-group") == "privileged"
    ]
    if not priv_overrides:
        raise AssertionError("no privileged test-group override found in .config/nextest.toml")
    priv_filter = "\n".join(o.get("filter", "") for o in priv_overrides)
    priv_pkgs = set(re.findall(r"package\(([^)]+)\)", priv_filter)) | {
        m.split("::", 1)[0] for m in re.findall(r"binary_id\(([^)]+)\)", priv_filter)
    }
    expected_priv_dirs = {cargo_to_dir.get(p, f"<missing:{p}>") for p in priv_pkgs}
    priv_rbe_targets = _extract_starlark_list(suites_text, "PRIVILEGED_RBE_RUST_TESTS")
    priv_btrfs_targets = _extract_starlark_list(suites_text, "PRIVILEGED_BTRFS_RUST_TESTS")
    if not priv_rbe_targets or not priv_btrfs_targets:
        raise AssertionError(
            "expected non-empty PRIVILEGED_RBE_RUST_TESTS and PRIVILEGED_BTRFS_RUST_TESTS"
        )
    overlap = set(priv_rbe_targets) & set(priv_btrfs_targets)
    if overlap:
        raise AssertionError(
            f"targets listed in both PRIVILEGED_RBE_RUST_TESTS and PRIVILEGED_BTRFS_RUST_TESTS: {sorted(overlap)}"
        )
    actual_priv_dirs = _label_packages(priv_rbe_targets + priv_btrfs_targets)
    if expected_priv_dirs != actual_priv_dirs:
        raise AssertionError(
            "PRIVILEGED_RBE_RUST_TESTS + PRIVILEGED_BTRFS_RUST_TESTS drift from .config/nextest.toml:\n"
            f"  missing: {sorted(expected_priv_dirs - actual_priv_dirs)}\n"
            f"  extra:   {sorted(actual_priv_dirs - expected_priv_dirs)}"
        )

    check_privileged_owners(priv_filter, cargo_to_dir, harness_free, set(priv_rbe_targets + priv_btrfs_targets))

    # 2. Verify Redis setup packages match REDIS_BACKED_RUST_TESTS.
    redis_scripts = [
        s for s in nextest.get("profile", {}).get("default", {}).get("scripts", [])
        if s.get("setup") == "redis"
    ]
    redis_filter = "\n".join(s.get("filter", "") for s in redis_scripts)
    redis_pkgs = set(re.findall(r"package\(([^)]+)\)", redis_filter))
    expected_redis_dirs = {cargo_to_dir.get(p, f"<missing:{p}>") for p in redis_pkgs}
    actual_redis_dirs = _label_packages(
        _extract_starlark_list(suites_text, "REDIS_BACKED_RUST_TESTS")
    )
    if expected_redis_dirs != actual_redis_dirs:
        raise AssertionError(
            "REDIS_BACKED_RUST_TESTS drift from .config/nextest.toml:\n"
            f"  missing: {sorted(expected_redis_dirs - actual_redis_dirs)}\n"
            f"  extra:   {sorted(actual_redis_dirs - expected_redis_dirs)}"
        )

    pg_targets = _extract_starlark_list(suites_text, "POSTGRES_BACKED_RUST_TESTS")
    if len(pg_targets) < 50:
        raise AssertionError(f"unexpectedly small POSTGRES_BACKED_RUST_TESTS: {len(pg_targets)}")

    print(
        f"Verified Bazel suite parity with .config/nextest.toml "
        f"({len(actual_priv_dirs)} privileged packages: {len(priv_rbe_targets)} Firecracker RBE + "
        f"{len(priv_btrfs_targets)} host-local btrfs; {len(actual_redis_dirs)} Redis packages; "
        f"{len(pg_targets)} Postgres-backed test targets)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
