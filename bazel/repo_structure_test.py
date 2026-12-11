#!/usr/bin/env python3
"""Hermetic Bazel test running `archcheck` against the workspace tree."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

_ROOT_FILES = (
    "ARCHITECTURE.toml",
    "Cargo.lock",
    "Cargo.toml",
    "architecture-baseline.toml",
)
_ROOT_DIRS = (
    "crates",
    "db",
)


def _materialize_workspace(src_root: Path, dst_root: Path) -> None:
    # Bazel's runfiles tree symlinks individual source files, while archcheck's
    # directory walker skips symlink entries (`is_file()` without following
    # symlinks). Materialize regular files into a temp workspace root.
    for name in _ROOT_FILES:
        shutil.copy2(src_root / name, dst_root / name, follow_symlinks=True)
    for dirname in _ROOT_DIRS:
        shutil.copytree(
            src_root / dirname,
            dst_root / dirname,
            symlinks=False,
            copy_function=shutil.copyfile,
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--archcheck", required=True, type=Path)
    parser.add_argument("--cargo", required=True, type=Path)
    parser.add_argument("--rustc", required=True, type=Path)
    args = parser.parse_args()

    env = os.environ.copy()
    tool_dirs = [
        str(args.cargo.resolve().parent),
        str(args.rustc.resolve().parent),
    ]
    existing_path = env.get("PATH", "")
    env["PATH"] = os.pathsep.join(
        tool_dirs + ([existing_path] if existing_path else [])
    )

    with tempfile.TemporaryDirectory(prefix="space-archcheck-") as tmp:
        dst_root = Path(tmp)
        _materialize_workspace(Path.cwd(), dst_root)
        proc = subprocess.run(
            [str(args.archcheck.resolve()), "--root", str(dst_root)],
            env=env,
            check=False,
        )
        return proc.returncode


if __name__ == "__main__":
    sys.exit(main())
