#!/usr/bin/env python3
"""Hermetic Bazel test verifying Rust formatting with the toolchain's rustfmt."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import subprocess
import sys

_BATCH_SIZE = 64


def _collect_rs_files(roots: list[Path], extra_files: list[Path]) -> list[str]:
    files: set[str] = set()
    for root in roots:
        if not root.is_dir():
            raise AssertionError(f"expected source directory does not exist: {root}")
        for dirpath, _dirnames, filenames in os.walk(root):
            for name in filenames:
                if name.endswith(".rs"):
                    files.add(os.path.join(dirpath, name))
    for path in extra_files:
        if not path.is_file():
            raise AssertionError(f"expected Rust source file does not exist: {path}")
        files.add(str(path))
    if not files:
        raise AssertionError("no .rs files found to format-check")
    return sorted(files)


def _check_batch(rustfmt: str, edition: str, batch: list[str]) -> tuple[int, str, str]:
    proc = subprocess.run(
        [rustfmt, "--edition", edition, "--check", *batch],
        capture_output=True,
        text=True,
        check=False,
    )
    return proc.returncode, proc.stdout, proc.stderr


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rustfmt", required=True, type=Path)
    parser.add_argument("--edition", default="2024")
    parser.add_argument("--root", action="append", default=[], type=Path)
    parser.add_argument("--file", action="append", default=[], type=Path)
    args = parser.parse_args()

    rustfmt = str(args.rustfmt.resolve())
    files = _collect_rs_files(args.root, args.file)
    batches = [
        files[i : i + _BATCH_SIZE] for i in range(0, len(files), _BATCH_SIZE)
    ]

    failed = False
    workers = min(8, os.cpu_count() or 4, len(batches))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [
            pool.submit(_check_batch, rustfmt, args.edition, batch)
            for batch in batches
        ]
        for fut in futures:
            rc, out, err = fut.result()
            if rc != 0:
                failed = True
                if out:
                    sys.stdout.write(out)
                if err:
                    sys.stderr.write(err)

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
