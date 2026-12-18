#!/usr/bin/env python3
"""Fail when a non-test Rust target compiles a file the Kind path lists exclude.

A `!` line in a Kind path list (ci/kind-pull-paths.txt and its siblings)
keeps the files it matches from selecting the Kind smoke, because a file
named like a test is compiled only for tests and so cannot reach the release
images Kind runs. Nothing in the name makes that true.

Usage:
  check-kind-exclusions.py CARGO_JSON PATH_LIST...
  check-kind-exclusions.py --file-list FILE PATH_LIST...

In the default mode, CARGO_JSON holds the `--message-format=json` messages of a
workspace clippy pass run from the workspace root; this reads the dep-info rustc
wrote for every non-test workspace library, proc-macro, binary and build script.

In `--file-list` mode, FILE (or `-` for stdin) lists one checkout-relative input
path per line (for example, the `srcs`, `compile_data`, and build-script `data`
source files of all non-testonly Bazel Rust targets).

Exits 1 when a non-test target compiles an excluded file, 2 on input it cannot
check.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

# Cargo target kinds that release builds compile. Examples, tests and benches
# are not shipped, and `profile.test` marks every unit compiled with --test.
PRODUCTION_KINDS = {
    "lib",
    "rlib",
    "dylib",
    "cdylib",
    "staticlib",
    "proc-macro",
    "bin",
    "custom-build",
}


# Outputs named `lib<crate>-<hash><suffix>`, whose dep-info drops the `lib`.
LIBRARY_SUFFIXES = (".rmeta", ".rlib", ".so", ".dylib")


class InputError(Exception):
    pass


def exclusions(path_lists: list[str]) -> list[tuple[str, str]]:
    """`(list, glob)` for each `!` line, parsed as kind-pull-needed.sh does."""

    found = []
    for path_list in path_lists:
        for raw in Path(path_list).read_text().splitlines():
            line = raw.split("#", 1)[0].strip()
            if line.startswith("!"):
                found.append((path_list, line[1:]))
    return found


def excluded_files(root: Path, globs: list[tuple[str, str]]) -> dict[str, str]:
    """Each checkout file a glob matches, to the `list: !glob` that matches it.

    Git matches them, with the pathspec magic the selector uses, so the two
    cannot disagree on what a glob means."""

    files: dict[str, str] = {}
    for path_list, glob in globs:
        listed = subprocess.run(
            ["git", "-C", str(root), "ls-files", "-z", "--cached", "--others",
             "--exclude-standard", "--", f":(top,glob){glob}"],
            check=True, capture_output=True, text=True,
        ).stdout
        for path in filter(None, listed.split("\0")):
            files.setdefault(path, f"{path_list}: !{glob}")
    return files


def dep_info_path(filenames: list[str]) -> Path:
    """The dep-info rustc wrote beside a unit's first output: `libfoo-<hash>.rmeta`,
    or a proc-macro's `libfoo-<hash>.so`, has `foo-<hash>.d`, and a build script
    `build_script_build.d`."""

    if not filenames:
        raise InputError("a compiler-artifact message names no output")
    for filename in filenames:
        output = Path(filename)
        if output.suffix in LIBRARY_SUFFIXES and output.name.startswith("lib"):
            return output.with_name(output.stem[len("lib"):] + ".d")
    output = Path(filenames[0])
    return output.with_name(output.name + ".d")


def compiled_files(dep_info: Path, root: Path) -> set[str]:
    """The checkout-relative paths of every input a dep-info file lists."""

    files = set()
    for line in dep_info.read_text().splitlines():
        rule = re.match(r"^(?!#)(.*?[^\\]):(?:\s+(.*))?$", line)
        if not rule or not rule.group(2):
            continue
        for raw in re.split(r"(?<!\\)\s+", rule.group(2).strip()):
            resolved = Path(os.path.normpath(root / raw.replace("\\ ", " ")))
            if resolved.is_relative_to(root):
                files.add(resolved.relative_to(root).as_posix())
    return files


def violations(messages: str, root: Path, excluded: dict[str, str]) -> tuple[list[str], int]:
    """One report line per excluded file a non-test unit compiled, and how many
    units were checked."""

    found: dict[str, set[str]] = {}
    units = 0
    for line in messages.splitlines():
        if not line.startswith("{"):
            continue
        message = json.loads(line)
        if message.get("reason") != "compiler-artifact":
            continue
        # Workspace members are path packages; registry crates are not ours.
        if not message["package_id"].startswith("path+file://"):
            continue
        kinds = set(message["target"]["kind"])
        if message["profile"]["test"] or not kinds & PRODUCTION_KINDS:
            continue
        dep_info = dep_info_path(message["filenames"])
        if not dep_info.is_file():
            raise InputError(f"no dep-info at {dep_info} for {message['target']['name']}")
        compiled = compiled_files(dep_info, root)
        # A unit always compiles its own source, so an empty set means the
        # paths resolved somewhere else and the check would see nothing.
        if not compiled:
            raise InputError(f"{dep_info} lists no file in {root}")
        units += 1
        unit = f"{message['target']['name']} ({'/'.join(message['target']['kind'])})"
        for path in compiled & excluded.keys():
            found.setdefault(path, set()).add(unit)
    return [
        f"{path}: compiled by {', '.join(sorted(units_))}, but {excluded[path]} keeps "
        "a change to it from running the Kind smoke"
        for path, units_ in sorted(found.items())
    ], units


def file_list_violations(
    lines: str, root: Path, excluded: dict[str, str]
) -> tuple[list[str], int]:
    """Check one checkout-relative path per line against `excluded`."""

    paths: set[str] = set()
    for raw in lines.splitlines():
        entry = raw.strip()
        if not entry:
            continue
        resolved = Path(os.path.normpath(root / entry))
        if not resolved.is_relative_to(root):
            raise InputError(f"path escapes repository root: {entry}")
        paths.add(resolved.relative_to(root).as_posix())
    if not paths:
        raise InputError("file list contains no paths")
    return [
        f"{path}: listed as a non-test target input, but {excluded[path]} keeps "
        "a change to it from running the Kind smoke"
        for path in sorted(paths & excluded.keys())
    ], len(paths)


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    file_list_mode = bool(args) and args[0] == "--file-list"
    if file_list_mode:
        if len(args) < 3:
            print(__doc__.split("\n\n")[2], file=sys.stderr)
            return 2
        source, path_lists = args[1], args[2:]
    else:
        if len(args) < 2:
            print(__doc__.split("\n\n")[2], file=sys.stderr)
            return 2
        source, path_lists = args[0], args[1:]
    root = Path(
        subprocess.run(
            ["git", "rev-parse", "--show-toplevel"], check=True, capture_output=True, text=True
        ).stdout.strip()
    )
    globs = exclusions(path_lists)
    if not globs:
        print(f"No exclusion in {', '.join(path_lists)}; nothing to check.", file=sys.stderr)
        return 0
    excluded = excluded_files(root, globs)
    try:
        if file_list_mode:
            content = sys.stdin.read() if source == "-" else Path(source).read_text()
            found, count = file_list_violations(content, root, excluded)
        else:
            found, count = violations(Path(source).read_text(), root, excluded)
    except (InputError, OSError, KeyError, ValueError) as error:
        print(f"check-kind-exclusions: {error}", file=sys.stderr)
        return 2
    if count == 0:
        print(f"check-kind-exclusions: {source} reports no non-test workspace target",
              file=sys.stderr)
        return 2
    if found:
        print(
            "A non-test target compiles a file the Kind path lists exclude as test-only. "
            "Gate its module with #[cfg(test)], or narrow the exclusion:",
            file=sys.stderr,
        )
        for line in found:
            print(f"  {line}", file=sys.stderr)
        return 1
    if file_list_mode:
        print(
            f"None of {count} non-test target input files matches any of the "
            f"{len(excluded)} files the Kind path lists exclude.",
            file=sys.stderr,
        )
    else:
        print(
            f"No non-test target of {count} compiles any of the {len(excluded)} files "
            "the Kind path lists exclude.",
            file=sys.stderr,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
