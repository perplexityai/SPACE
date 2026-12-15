"""Extract [workspace.package] version from Cargo.toml into a tiny version file.

Decouples downstream seed rootfs builds from unrelated Cargo.toml edits so
only actual workspace version bumps invalidate the rootfs action cache.
"""

from __future__ import annotations

import argparse
import re
from pathlib import Path


def parse_workspace_version(cargo_toml_text: str) -> str:
    """Extract [workspace.package] version from Cargo.toml."""
    in_workspace_pkg = False
    for line in cargo_toml_text.splitlines():
        stripped = line.strip()
        if stripped == "[workspace.package]":
            in_workspace_pkg = True
            continue
        if stripped.startswith("["):
            in_workspace_pkg = False
            continue
        if in_workspace_pkg:
            m = re.match(r'^version\s*=\s*"([^"]+)"', stripped)
            if m:
                return m.group(1)
    raise ValueError("Could not find [workspace.package] version in Cargo.toml")


def extract_version_file(cargo_toml: Path, output: Path) -> str:
    """Read Cargo.toml, extract the workspace version, and write it to output."""
    version = parse_workspace_version(cargo_toml.read_text(encoding="utf-8"))
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(f"{version}\n", encoding="utf-8")
    return version


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo-toml", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    extract_version_file(args.cargo_toml, args.output)


if __name__ == "__main__":
    main()
