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
import shutil
import stat
import subprocess
import sys
import time
from typing import Any


def parse_rust_suites_bzl(path: Path) -> dict[str, list[str]]:
    """Extract top-level string-list constants from bazel/rust_suites.bzl."""
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    result: dict[str, list[str]] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name):
                value = ast.literal_eval(node.value)
                if isinstance(value, list) and all(isinstance(x, str) for x in value):
                    result[target.id] = value
    return result


def label_to_rel_path(label: str) -> tuple[str, str]:
    """Convert '//pkg/path:target' into ('pkg/path', 'pkg/path/target')."""
    if not label.startswith("//") or ":" not in label:
        raise ValueError(f"Expected canonical label '//pkg:target', got: {label}")
    pkg, name = label[2:].split(":", 1)
    rel = f"{pkg}/{name}" if pkg else name
    return pkg, rel


def cquery_path_to_rel(raw_path: str) -> str:
    """Strip Bazel output root prefix ('bazel-out/<cfg>/bin/' or 'bazel-bin/')."""
    p = raw_path.strip()
    if "/bin/" in p:
        return p.split("/bin/", 1)[1]
    if p.startswith("bazel-bin/"):
        return p[len("bazel-bin/") :]
    return p


def cmd_stage(args: argparse.Namespace) -> int:
    suites = parse_rust_suites_bzl(Path(args.rust_suites_bzl))
    pg = set(suites["POSTGRES_BACKED_RUST_TESTS"])
    rd = set(suites["REDIS_BACKED_RUST_TESTS"])
    pr = set(suites["PRIVILEGED_RUST_TESTS"])
    custom_harness = set(suites["CUSTOM_HARNESS_RUST_TESTS"])
    helpers = list(suites["SERVICE_AND_PRIVILEGED_HELPER_BINS"])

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

    def stage_binary(label: str) -> tuple[str, str] | None:
        pkg, rel = label_to_rel_path(label)
        src = files_by_rel.get(rel)
        if src is None or not src.is_file():
            missing.append(f"{label} (expected {rel})")
            return None
        dst = out_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        mode = dst.stat().st_mode
        dst.chmod(mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        return pkg, rel

    for label in all_tests:
        staged = stage_binary(label)
        if staged is None:
            continue
        pkg, rel = staged
        test_suites: list[str] = []
        if label in pg:
            test_suites.append("postgres")
        if label in rd:
            test_suites.append("redis")
        if label in pr:
            test_suites.append("privileged")
        manifest_tests.append(
            {
                "label": label,
                "rel_path": rel,
                "crate_dir": pkg,
                "suites": test_suites,
                "custom_harness": label in custom_harness,
            }
        )

    for label in helpers:
        staged = stage_binary(label)
        if staged is None:
            continue
        _, rel = staged
        manifest_helpers.append({"label": label, "rel_path": rel})

    if missing:
        print("ERROR: missing prebuilt binaries during staging:", file=sys.stderr)
        for item in missing:
            print(f"  - {item}", file=sys.stderr)
        return 1

    manifest = {"tests": manifest_tests, "helpers": manifest_helpers}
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
) -> tuple[str, int, float, str]:
    label = entry["label"]
    binary = (artifacts_dir / entry["rel_path"]).resolve()
    if not os.access(binary, os.X_OK):
        return label, 127, 0.0, f"Binary not executable: {binary}"

    env = os.environ.copy()
    env["CARGO_MANIFEST_DIR"] = str((repo_root / entry["crate_dir"]).resolve())

    argv = [str(binary)]
    if suite == "privileged" and not entry.get("custom_harness", False):
        argv.append("--include-ignored")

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
            'mount --make-rprivate / && mount -t cgroup2 none /sys/fs/cgroup && exec "$@"',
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


def cmd_run(args: argparse.Namespace) -> int:
    artifacts_dir = Path(args.artifacts_dir).resolve()
    repo_root = Path(args.repo_root).resolve()
    manifest = json.loads((artifacts_dir / "manifest.json").read_text(encoding="utf-8"))

    if args.suite == "service":
        selected = [
            t
            for t in manifest["tests"]
            if ("postgres" in t["suites"] or "redis" in t["suites"])
            and "privileged" not in t["suites"]
        ]
    elif args.suite == "privileged":
        selected = [t for t in manifest["tests"] if "privileged" in t["suites"]]
    else:
        raise ValueError(f"Unsupported suite: {args.suite}")

    created_links: list[Path] = []
    try:
        for helper in manifest.get("helpers", []):
            src = (artifacts_dir / helper["rel_path"]).resolve()
            dst = repo_root / helper["rel_path"]
            if not dst.exists():
                dst.parent.mkdir(parents=True, exist_ok=True)
                dst.symlink_to(src)
                created_links.append(dst)

        print(
            f"Running {len(selected)} prebuilt {args.suite} Rust test binaries "
            f"with jobs={args.jobs}..."
        )
        failures: list[tuple[str, int, str]] = []
        passed = 0

        with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
            future_to_label = {
                pool.submit(run_one_test, entry, artifacts_dir, repo_root, args.suite): entry[
                    "label"
                ]
                for entry in selected
            }
            for future in concurrent.futures.as_completed(future_to_label):
                label, rc, elapsed, output = future.result()
                if rc == 0:
                    passed += 1
                    print(f"[PASS] ({elapsed:5.1f}s) {label}", flush=True)
                else:
                    print(f"[FAIL] ({elapsed:5.1f}s) {label} (exit {rc})", flush=True)
                    failures.append((label, rc, output))

        print(
            f"\nSummary ({args.suite}): {passed}/{len(selected)} passed, "
            f"{len(failures)} failed."
        )
        if failures:
            for label, rc, output in sorted(failures):
                print(f"\n=== FAILURE: {label} (exit {rc}) ===", file=sys.stderr)
                print(output, file=sys.stderr)
            return 1
        return 0
    finally:
        for link in created_links:
            try:
                link.unlink()
            except OSError:
                pass


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    stage_p = subparsers.add_parser("stage", help="Stage prebuilt test binaries + manifest")
    stage_p.add_argument("--rust-suites-bzl", default="bazel/rust_suites.bzl")
    stage_p.add_argument("--files-list", required=True)
    stage_p.add_argument("--output-dir", required=True)
    stage_p.set_defaults(func=cmd_stage)

    run_p = subparsers.add_parser("run", help="Run staged prebuilt test binaries")
    run_p.add_argument("--artifacts-dir", required=True)
    run_p.add_argument("--repo-root", default=".")
    run_p.add_argument("--suite", choices=["service", "privileged"], required=True)
    run_p.add_argument("--jobs", type=int, default=4)
    run_p.set_defaults(func=cmd_run)

    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
