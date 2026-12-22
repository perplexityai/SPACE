"""Propagate WORKSPACE_VERSION from //bazel/core:version.bzl to files that cannot load it.

Bazel targets read the version from version.bzl directly. Cargo.toml,
MODULE.bazel and the Cargo lockfiles need a literal, so this tool rewrites
them from version.bzl:

    bazel run //bazel/version:sync_workspace_version                  # regenerate
    bazel run //bazel/version:sync_workspace_version -- --set 0.8.3   # bump

`--check` reports drift without writing;
//bazel/version:sync_workspace_version_test runs it in CI.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections.abc import Callable
from pathlib import Path

VERSION_BZL = "bazel/core/version.bzl"
CARGO_TOML = "Cargo.toml"
MODULE_BAZEL = "MODULE.bazel"
CARGO_LOCK = "Cargo.lock"
FUZZ_CARGO_LOCK = "fuzz/Cargo.lock"

# SemVer 2.0.0, as Cargo enforces it: no leading zeros in numeric identifiers and
# no empty identifiers.
_NUMERIC = r"(?:0|[1-9][0-9]*)"
_PRERELEASE = rf"(?:{_NUMERIC}|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
_BUILD = r"[0-9A-Za-z-]+"
_VERSION_RE = re.compile(
    rf"{_NUMERIC}\.{_NUMERIC}\.{_NUMERIC}"
    rf"(?:-{_PRERELEASE}(?:\.{_PRERELEASE})*)?"
    rf"(?:\+{_BUILD}(?:\.{_BUILD})*)?"
)
_BZL_LINE = re.compile(r'^(WORKSPACE_VERSION = ")([^"]*)(")$', re.M)
_VERSION_LINE = re.compile(r'^(\s*version\s*=\s*")([^"]*)(".*)$')


class VersionError(Exception):
    pass


def read_workspace_version(version_bzl: str) -> str:
    matches = _BZL_LINE.findall(version_bzl)
    if len(matches) != 1:
        raise VersionError(f"{VERSION_BZL} must define WORKSPACE_VERSION exactly once")
    return matches[0][1]


def set_workspace_version(version_bzl: str, version: str) -> str:
    return _BZL_LINE.sub(lambda m: m.group(1) + version + m.group(3), version_bzl, count=1)


def _replace_in_block(text: str, path: str, start: Callable[[str], bool], end: Callable[[str], bool], version: str) -> str:
    """Rewrites the first `version = "..."` line between a start line and an end line."""
    lines = text.splitlines(keepends=True)
    inside = False
    for index, line in enumerate(lines):
        stripped = line.strip()
        if not inside:
            inside = start(stripped)
            continue
        if end(stripped):
            break
        match = _VERSION_LINE.match(line.rstrip("\n"))
        if match:
            newline = "\n" if line.endswith("\n") else ""
            lines[index] = match.group(1) + version + match.group(3) + newline
            return "".join(lines)
    raise VersionError(f"{path}: version line not found")


def sync_cargo_toml(text: str, version: str) -> str:
    return _replace_in_block(
        text,
        CARGO_TOML,
        start=lambda line: line == "[workspace.package]",
        end=lambda line: line.startswith("["),
        version=version,
    )


def sync_module_bazel(text: str, version: str) -> str:
    return _replace_in_block(
        text,
        MODULE_BAZEL,
        start=lambda line: line == "module(",
        end=lambda line: line == ")",
        version=version,
    )


def _lock_packages(text: str) -> list[tuple[str, int, bool]]:
    """Returns (name, version line index, has source) per [[package]] entry."""
    packages = []
    name, version_index, has_source = None, None, False
    lines = text.splitlines()
    for index, line in enumerate(lines + ["[[package]]"]):
        if line == "[[package]]":
            if name is not None and version_index is not None:
                packages.append((name, version_index, has_source))
            name, version_index, has_source = None, None, False
        elif line.startswith("name = "):
            name = line.split('"')[1]
        elif line.startswith("version = "):
            version_index = index
        elif line.startswith("source = "):
            has_source = True
    return packages


def workspace_lock_members(cargo_lock: str) -> set[str]:
    """Path packages in the root lockfile; every root member inherits the workspace version."""
    return {name for name, _, has_source in _lock_packages(cargo_lock) if not has_source}


def sync_cargo_lock(text: str, version: str, members: set[str]) -> str:
    lines = text.splitlines(keepends=True)
    for name, index, has_source in _lock_packages(text):
        if not has_source and name in members:
            lines[index] = f'version = "{version}"\n'
    return "".join(lines)


def sync(root: Path, new_version: str | None, check: bool) -> list[str]:
    """Rewrites (or with check, compares) the generated version fields. Returns stale paths."""
    bzl_path = root / VERSION_BZL
    bzl = bzl_path.read_text(encoding="utf-8")
    if new_version is not None:
        bzl = set_workspace_version(bzl, new_version)
    version = read_workspace_version(bzl)
    if not _VERSION_RE.fullmatch(version):
        raise VersionError(f"WORKSPACE_VERSION {version!r} is not a semantic version")

    cargo_lock = (root / CARGO_LOCK).read_text(encoding="utf-8")
    members = workspace_lock_members(cargo_lock)
    expected = {
        VERSION_BZL: bzl,
        CARGO_TOML: sync_cargo_toml((root / CARGO_TOML).read_text(encoding="utf-8"), version),
        MODULE_BAZEL: sync_module_bazel((root / MODULE_BAZEL).read_text(encoding="utf-8"), version),
        CARGO_LOCK: sync_cargo_lock(cargo_lock, version, members),
    }
    if (root / FUZZ_CARGO_LOCK).exists():
        expected[FUZZ_CARGO_LOCK] = sync_cargo_lock(
            (root / FUZZ_CARGO_LOCK).read_text(encoding="utf-8"), version, members
        )

    stale = []
    for path, content in expected.items():
        target = root / path
        if target.read_text(encoding="utf-8") == content:
            continue
        stale.append(path)
        if not check:
            target.write_text(content, encoding="utf-8")
    return stale


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--set", dest="new_version", help="write this version to version.bzl first")
    parser.add_argument("--check", action="store_true", help="report drift without writing")
    parser.add_argument("--root", type=Path, help="repository root (defaults to the bazel run workspace)")
    args = parser.parse_args(argv)
    if args.check and args.new_version:
        parser.error("--check and --set are mutually exclusive")

    root = args.root or Path(os.environ.get("BUILD_WORKSPACE_DIRECTORY", Path(__file__).resolve().parents[2]))
    try:
        stale = sync(root, args.new_version, args.check)
    except VersionError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    if args.check and stale:
        print(
            "workspace version drifted from //bazel/core:version.bzl in: "
            + ", ".join(stale)
            + "\nrun: bazel run //bazel/version:sync_workspace_version",
            file=sys.stderr,
        )
        return 1
    for path in stale:
        print(f"updated {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
