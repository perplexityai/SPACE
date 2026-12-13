#!/usr/bin/env python3
"""Compute the 16-character SHA-256 input hash for Firecracker guest kernel inputs.

Matches `templates/firecracker/kernel/ci.sh hash` byte-for-byte without requiring
git, network access, or host `sha256sum`/`sort` utilities.
"""

from __future__ import annotations

import argparse
import hashlib
import os
from pathlib import Path


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def compute_input_hash(paths: list[str], marker_format: str = "v1") -> str:
    manifest = hashlib.sha256()
    for rel_path in sorted(set(paths), key=lambda value: value.encode("utf-8")):
        file_path = Path(rel_path)
        mode = "executable" if os.access(file_path, os.X_OK) else "regular"
        line = f"{sha256_file(file_path)}  {rel_path} {mode}\n"
        manifest.update(line.encode("utf-8"))
    manifest.update(f"format: {marker_format}\n".encode("utf-8"))
    return manifest.hexdigest()[:16]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, help="Output file path")
    parser.add_argument("inputs", nargs="+", help="Relative paths of kernel inputs")
    args = parser.parse_args()

    result = compute_input_hash(args.inputs)
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(f"{result}\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
