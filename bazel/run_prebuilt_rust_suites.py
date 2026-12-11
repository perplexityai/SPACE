#!/usr/bin/env python3
"""Stage and execute prebuilt Bazel service-backed and privileged Rust test binaries.

Used by Bazel Shadow CI to run Rust test binaries built on BuildBuddy RBE
directly on a privileged runner without invoking Cargo.
"""

from __future__ import annotations

import argparse
import ast
import concurrent.futures
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time
import tomllib
from typing import Any


def parse_rust_suites_bzl(path: Path) -> dict[str, Any]:
    """Extract top-level list/dict constants from bazel/rust_suites.bzl."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    result: dict[str, Any] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name):
                value = ast.literal_eval(node.value)
                if isinstance(value, (list, dict)):
                    result[target.id] = value
    return result


def parse_privileged_nextest_clauses(
    nextest_toml: Path,
) -> tuple[set[tuple[str, str]], dict[str, list[dict[str, str]]]]:
    """Parse `[profile.default.overrides]` `test-group = "privileged"` clauses.

    Returns:
      - binary_ids: set of `(package_name, binary_name)` tuples where the whole
        binary belongs to the privileged group.
      - clauses_by_pkg: mapping of `package_name -> list[{"kind", "pattern", "raw"}]`.
    """
    data = tomllib.loads(nextest_toml.read_text(encoding="utf-8"))
    overrides = data.get("profile", {}).get("default", {}).get("overrides", [])
    priv_filter = None
    for override in overrides:
        if override.get("test-group") == "privileged":
            priv_filter = override.get("filter")
            break
    if not priv_filter:
        raise ValueError(f"No privileged test-group override found in {nextest_toml}")

    binary_ids: set[tuple[str, str]] = set()
    clauses_by_pkg: dict[str, list[dict[str, str]]] = {}
    for raw_line in priv_filter.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if line.startswith("or "):
            line = line[3:].strip()
        m_bin = re.fullmatch(r"binary_id\(([^:]+)::([^)]+)\)", line)
        if m_bin:
            binary_ids.add((m_bin.group(1), m_bin.group(2)))
            continue
        m_pkg = re.fullmatch(r"\(package\(([^)]+)\)\s+and\s+test\((.+)\)\)", line)
        if m_pkg:
            pkg, expr = m_pkg.group(1), m_pkg.group(2)
            if expr.startswith("="):
                clause = {"kind": "exact", "pattern": expr[1:], "raw": line}
            elif expr.startswith("/") and expr.endswith("/"):
                clause = {"kind": "regex", "pattern": expr[1:-1], "raw": line}
            else:
                clause = {"kind": "substring", "pattern": expr, "raw": line}
            clauses_by_pkg.setdefault(pkg, []).append(clause)
            continue
        raise ValueError(f"Unsupported privileged nextest clause: {line!r}")

    return binary_ids, clauses_by_pkg


def clause_matches(clause: dict[str, str], test_name: str) -> bool:
    kind = clause["kind"]
    pattern = clause["pattern"]
    if kind == "exact":
        return test_name == pattern
    if kind == "regex":
        return re.search(pattern, test_name) is not None
    if kind == "substring":
        return pattern in test_name
    raise ValueError(f"Unknown clause kind: {kind}")


def label_to_rel_path(label: str) -> tuple[str, str, str]:
    """Convert '//pkg/path:target' into ('pkg/path', 'target', 'pkg/path/target')."""
    if not label.startswith("//") or ":" not in label:
        raise ValueError(f"Expected canonical label '//pkg:target', got: {label}")
    pkg, name = label[2:].split(":", 1)
    rel = f"{pkg}/{name}" if pkg else name
    return pkg, name, rel


def cquery_path_to_rel(raw_path: str) -> str:
    """Strip Bazel output root prefix ('bazel-out/<cfg>/bin/' or 'bazel-bin/')."""
    p = raw_path.strip()
    if "/bin/" in p:
        return p.split("/bin/", 1)[1]
    if p.startswith("bazel-bin/"):
        return p[len("bazel-bin/") :]
    return p


def read_cargo_package_name(repo_root: Path, crate_dir: str) -> str:
    cargo_toml = repo_root / crate_dir / "Cargo.toml"
    data = tomllib.loads(cargo_toml.read_text(encoding="utf-8"))
    return str(data["package"]["name"])


def list_libtest_cases(binary: Path, repo_root: Path, env: dict[str, str]) -> list[str]:
    """Query a Rust libtest binary for its full test case inventory."""
    proc = subprocess.run(
        [str(binary), "--list", "--format=terse"],
        cwd=str(repo_root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=True,
    )
    cases: list[str] = []
    for line in proc.stdout.splitlines():
        if line.endswith(": test"):
            cases.append(line[: -len(": test")])
    return cases


def cmd_stage(args: argparse.Namespace) -> int:
    repo_root = Path(args.repo_root).resolve()
    suites = parse_rust_suites_bzl(Path(args.rust_suites_bzl))
    pg = set(suites["POSTGRES_BACKED_RUST_TESTS"])
    rd = set(suites["REDIS_BACKED_RUST_TESTS"])
    pr = set(suites["PRIVILEGED_RUST_TESTS"])
    custom_harness = set(suites["CUSTOM_HARNESS_RUST_TESTS"])
    extra_args_map: dict[str, list[str]] = suites.get("RUST_TEST_EXTRA_ARGS", {})
    helpers = list(suites["SERVICE_AND_PRIVILEGED_HELPER_BINS"])

    binary_ids, clauses_by_pkg = parse_privileged_nextest_clauses(
        Path(args.nextest_toml)
    )

    files_by_rel: dict[str, Path] = {}
    for line in Path(args.files_list).read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        rel = cquery_path_to_rel(line)
        files_by_rel[rel] = Path(line)

    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    all_tests = sorted(pg | rd | pr)
    manifest_tests: list[dict[str, Any]] = []
    manifest_helpers: list[dict[str, Any]] = []
    missing: list[str] = []

    def stage_binary(label: str) -> tuple[str, str, str] | None:
        pkg, target, rel = label_to_rel_path(label)
        src = files_by_rel.get(rel)
        if src is None or not src.is_file():
            missing.append(f"{label} (expected {rel})")
            return None
        dst = out_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        mode = dst.stat().st_mode
        dst.chmod(mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        return pkg, target, rel

    for label in all_tests:
        staged = stage_binary(label)
        if staged is None:
            continue
        pkg, target, rel = staged
        pkg_name = read_cargo_package_name(repo_root, pkg)
        test_suites: list[str] = []
        if label in pg:
            test_suites.append("postgres")
        if label in rd:
            test_suites.append("redis")
        if label in pr:
            test_suites.append("privileged")
        privileged_all = any(
            p == pkg_name and (target == f"integration_{b}" or target == b)
            for p, b in binary_ids
        )
        manifest_tests.append(
            {
                "label": label,
                "rel_path": rel,
                "crate_dir": pkg,
                "package_name": pkg_name,
                "suites": test_suites,
                "custom_harness": label in custom_harness,
                "extra_args": list(extra_args_map.get(label, [])),
                "privileged_all": privileged_all,
                "privileged_clauses": clauses_by_pkg.get(pkg_name, []),
            }
        )

    for label in helpers:
        staged = stage_binary(label)
        if staged is None:
            continue
        _, _, rel = staged
        manifest_helpers.append({"label": label, "rel_path": rel})

    if missing:
        print("ERROR: missing prebuilt binaries during staging:", file=sys.stderr)
        for item in missing:
            print(f"  - {item}", file=sys.stderr)
        return 1

    manifest = {
        "tests": manifest_tests,
        "helpers": manifest_helpers,
        "privileged_clauses_by_package": clauses_by_pkg,
    }
    (out_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    print(
        f"Staged {len(manifest_tests)} test binaries and {len(manifest_helpers)} "
        f"helper binaries into {out_dir}"
    )
    return 0


def run_one_test(
    entry: dict[str, Any],
    artifacts_dir: Path,
    repo_root: Path,
    suite: str,
    selected_cases: list[str] | None = None,
    test_threads: int | None = None,
) -> tuple[str, int, float, str]:
    label = entry["label"]
    binary = (artifacts_dir / entry["rel_path"]).resolve()
    if not os.access(binary, os.X_OK):
        return label, 127, 0.0, f"Binary not executable: {binary}"

    env = os.environ.copy()
    env["CARGO_MANIFEST_DIR"] = str((repo_root / entry["crate_dir"]).resolve())
    if suite == "service":
        # Shared-Postgres integration tests (`integration_nextest_postgres*`)
        # return early unless NEXTEST is set, while still asserting that
        # SPACE_TEST_POSTGRES_ADMIN_URL is provided.
        env["NEXTEST"] = "1"

    argv = [str(binary)]
    extra_args: list[str] = list(entry.get("extra_args", []))
    is_custom = bool(entry.get("custom_harness", False))

    if is_custom:
        argv.extend(extra_args)
    else:
        argv.append("--include-ignored")
        has_explicit_test_threads = any(
            arg == "--test-threads" or arg.startswith("--test-threads=")
            for arg in extra_args
        )
        if test_threads is not None and not has_explicit_test_threads:
            argv.append(f"--test-threads={test_threads}")
        if selected_cases is not None:
            argv.append("--exact")
            argv.extend(selected_cases)
        argv.extend(extra_args)

    if (
        suite == "privileged"
        and label == "//crates/l50_app/spaced/guest/worker:integration_embedding"
    ):
        env["SPACE_TEST_EXECUTION_PRIVATE_CGROUP_NS"] = "1"
        argv = [
            "unshare",
            "--cgroup",
            "--mount",
            "--fork",
            "bash",
            "-c",
            (
                "set -euo pipefail; "
                "mount --make-rprivate /; "
                "umount -l /sys/fs/cgroup 2>/dev/null || true; "
                "mount -t cgroup2 cgroup2 /sys/fs/cgroup; "
                'exec "$@"'
            ),
            "--",
            *argv,
        ]

    start = time.monotonic()
    proc = subprocess.run(
        argv,
        cwd=str(repo_root),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    elapsed = time.monotonic() - start
    return label, proc.returncode, elapsed, proc.stdout


def plan_all_suite_invocations(
    manifest: dict[str, Any],
    artifacts_dir: Path,
    repo_root: Path,
) -> dict[str, list[tuple[dict[str, Any], list[str] | None]]]:
    """Build exact per-binary case filters for both suites and verify full coverage."""
    service_invocations: list[tuple[dict[str, Any], list[str] | None]] = []
    privileged_invocations: list[tuple[dict[str, Any], list[str] | None]] = []

    matched_clauses: set[tuple[str, str]] = set()
    orphaned_binaries: list[str] = []
    uncovered_cases: list[tuple[str, list[str]]] = []

    for entry in manifest["tests"]:
        label = entry["label"]
        suites = entry["suites"]
        in_service_suite = "postgres" in suites or "redis" in suites
        in_privileged_suite = "privileged" in suites
        is_custom = bool(entry.get("custom_harness", False))
        is_priv_all = bool(entry.get("privileged_all", False))
        clauses = entry.get("privileged_clauses", [])

        if is_priv_all:
            if in_privileged_suite:
                privileged_invocations.append((entry, None))
            else:
                orphaned_binaries.append(label)
            continue

        if is_custom:
            scheduled = False
            if in_service_suite:
                service_invocations.append((entry, None))
                scheduled = True
            if in_privileged_suite:
                privileged_invocations.append((entry, None))
                scheduled = True
            if not scheduled:
                orphaned_binaries.append(label)
            continue

        if not clauses:
            if in_service_suite:
                service_invocations.append((entry, None))
            else:
                orphaned_binaries.append(label)
            continue

        # Libtest binary with privileged clauses: partition cases so privileged
        # cases run in `privileged` and all unmatched cases run in `service`,
        # both using exact case selection (`--exact`) to avoid libtest substring
        # matching hazards.
        binary = (artifacts_dir / entry["rel_path"]).resolve()
        env = os.environ.copy()
        env["CARGO_MANIFEST_DIR"] = str((repo_root / entry["crate_dir"]).resolve())
        all_cases = list_libtest_cases(binary, repo_root, env)
        pkg_name = entry["package_name"]

        priv_cases: list[str] = []
        unpriv_cases: list[str] = []
        for case in all_cases:
            hit = False
            for cl in clauses:
                if clause_matches(cl, case):
                    if in_privileged_suite:
                        matched_clauses.add((pkg_name, cl["raw"]))
                    hit = True
            if hit:
                priv_cases.append(case)
            else:
                unpriv_cases.append(case)

        service_covered: set[str] = set()
        privileged_covered: set[str] = set()

        if unpriv_cases:
            service_selected = list(unpriv_cases)
            service_invocations.append((entry, service_selected))
            service_covered.update(service_selected)

        if in_privileged_suite and priv_cases:
            privileged_selected = list(priv_cases)
            privileged_invocations.append((entry, privileged_selected))
            privileged_covered.update(privileged_selected)

        uncovered = [
            c
            for c in all_cases
            if c not in service_covered and c not in privileged_covered
        ]
        if uncovered:
            uncovered_cases.append((label, uncovered))

    errors: list[str] = []
    if orphaned_binaries:
        lines = "\n".join(f"  - {label}" for label in sorted(orphaned_binaries))
        errors.append(
            "Staged binaries assigned to neither service nor privileged suite:\n"
            + lines
        )

    if uncovered_cases:
        lines = "\n".join(
            f"  - {label}: {', '.join(cases)}"
            for label, cases in sorted(uncovered_cases)
        )
        errors.append(
            "Test cases covered by neither service nor privileged suite:\n" + lines
        )

    expected_clauses = {
        (pkg, cl["raw"])
        for pkg, cl_list in manifest.get("privileged_clauses_by_package", {}).items()
        for cl in cl_list
    }
    unmatched = sorted(expected_clauses - matched_clauses)
    if unmatched:
        lines = "\n".join(f"  - [{pkg}] {raw}" for pkg, raw in unmatched)
        errors.append(
            "Privileged nextest clause inventory mismatch — clauses matched 0 test cases:\n"
            + lines
        )

    if errors:
        raise RuntimeError("\n\n".join(errors))

    return {
        "service": service_invocations,
        "privileged": privileged_invocations,
    }


def plan_suite_invocations(
    manifest: dict[str, Any],
    artifacts_dir: Path,
    repo_root: Path,
    suite: str,
) -> list[tuple[dict[str, Any], list[str] | None]]:
    """Build exact per-binary case filters matching `.config/nextest.toml`."""
    if suite not in ("service", "privileged"):
        raise ValueError(f"Unsupported suite: {suite}")
    return plan_all_suite_invocations(manifest, artifacts_dir, repo_root)[suite]


def cmd_run(args: argparse.Namespace) -> int:
    artifacts_dir = Path(args.artifacts_dir).resolve()
    repo_root = Path(args.repo_root).resolve()
    manifest = json.loads((artifacts_dir / "manifest.json").read_text(encoding="utf-8"))

    created_links: list[Path] = []
    try:
        for helper in manifest.get("helpers", []):
            src = (artifacts_dir / helper["rel_path"]).resolve()
            dst = repo_root / helper["rel_path"]
            if not dst.exists():
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.symlink_to(src)
                created_links.append(dst)

        invocations = plan_suite_invocations(
            manifest, artifacts_dir, repo_root, args.suite
        )
        print(
            f"Running {len(invocations)} prebuilt {args.suite} Rust test binaries "
            f"with jobs={args.jobs}..."
        )
        failures: list[tuple[str, int, str]] = []
        passed = 0

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
            futures = [
                pool.submit(
                    run_one_test,
                    entry,
                    artifacts_dir,
                    repo_root,
                    args.suite,
                    selected_cases,
                    args.test_threads,
                )
                for entry, selected_cases in invocations
            ]
            for fut in concurrent.futures.as_completed(futures):
                label, rc, elapsed, output = fut.result()
                if rc == 0:
                    passed += 1
                    print(f"PASS {label} ({elapsed:.1f}s)", flush=True)
                else:
                    failures.append((label, rc, output))
                    print(f"FAIL {label} (exit {rc}, {elapsed:.1f}s)", flush=True)

        if failures:
            print(
                f"\n{len(failures)} / {len(invocations)} {args.suite} test binaries failed:",
                file=sys.stderr,
            )
            for label, rc, output in sorted(failures):
                print(f"\n===== {label} (exit {rc}) =====", file=sys.stderr)
                print(output, file=sys.stderr)
            return 1

        print(f"\nAll {passed} {args.suite} test binaries passed.")
        return 0
    finally:
        for link in created_links:
            if link.is_symlink():
                link.unlink()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_stage = sub.add_parser("stage", help="Stage prebuilt binaries and manifest.json")
    p_stage.add_argument("--rust-suites-bzl", required=True)
    p_stage.add_argument("--nextest-toml", default=".config/nextest.toml")
    p_stage.add_argument("--repo-root", default=".")
    p_stage.add_argument("--files-list", required=True)
    p_stage.add_argument("--output-dir", required=True)
    p_stage.set_defaults(func=cmd_stage)

    p_run = sub.add_parser("run", help="Execute a staged prebuilt Rust test suite")
    p_run.add_argument("--artifacts-dir", required=True)
    p_run.add_argument("--repo-root", default=".")
    p_run.add_argument("--suite", choices=["service", "privileged"], required=True)
    p_run.add_argument("--jobs", type=int, default=4)
    p_run.add_argument(
        "--test-threads",
        type=int,
        default=None,
        help="Optional --test-threads value passed to each libtest binary",
    )
    p_run.set_defaults(func=cmd_run)

    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
