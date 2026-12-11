#!/usr/bin/env python3
"""Verify Bazel Rust suite definitions stay in sync with `.config/nextest.toml`."""

from __future__ import annotations

import argparse
import re
import sys
import tomllib
from pathlib import Path


def _extract_starlark_list(text: str, name: str) -> list[str]:
    match = re.search(rf"^{name}\s*=\s*\[(.*?)^\]", text, re.MULTILINE | re.DOTALL)
    if not match:
        raise AssertionError(f"missing {name} in rust_suites.bzl")
    return re.findall(r'"([^"]+)"', match.group(1))


def _label_packages(labels: list[str]) -> set[str]:
    return {label.split(":", 1)[0].lstrip("/") for label in labels}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--nextest-toml", required=True, type=Path)
    parser.add_argument("--rust-suites-bzl", required=True, type=Path)
    args = parser.parse_args()

    nextest_text = args.nextest_toml.read_text(encoding="utf-8")
    nextest = tomllib.loads(nextest_text)
    suites_text = args.rust_suites_bzl.read_text(encoding="utf-8")

    # Map Cargo package name -> workspace relative directory from Cargo.toml files.
    cargo_to_dir: dict[str, str] = {}
    for toml_path in Path("crates").rglob("Cargo.toml"):
        data = tomllib.loads(toml_path.read_text(encoding="utf-8"))
        pkg_name = data.get("package", {}).get("name")
        if pkg_name:
            cargo_to_dir[pkg_name] = toml_path.parent.as_posix()

    # 1. Verify privileged group packages match PRIVILEGED_RUST_TESTS.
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
    actual_priv_dirs = _label_packages(_extract_starlark_list(suites_text, "PRIVILEGED_RUST_TESTS"))
    if expected_priv_dirs != actual_priv_dirs:
        raise AssertionError(
            "PRIVILEGED_RUST_TESTS drift from .config/nextest.toml:\n"
            f"  missing: {sorted(expected_priv_dirs - actual_priv_dirs)}\n"
            f"  extra:   {sorted(actual_priv_dirs - expected_priv_dirs)}"
        )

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
        f"({len(actual_priv_dirs)} privileged packages, {len(actual_redis_dirs)} Redis packages, "
        f"{len(pg_targets)} Postgres-backed test targets)."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
