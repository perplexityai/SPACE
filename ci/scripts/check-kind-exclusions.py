#!/usr/bin/env python3
"""Fail when a non-test Rust target compiles a file the Kind path lists exclude.

A `!` line in a Kind path list (ci/kind-pull-paths.txt and its siblings)
keeps the files it matches from selecting the Kind smoke, because a file
named like a test is compiled only for tests and so cannot reach the release
images Kind runs. Nothing in the name makes that true. This reads the
dep-info rustc wrote for every workspace library, proc-macro, binary and
build script that Rust clippy's workspace pass compiled outside test mode,
with every feature on, and reports each excluded file one of them compiled: a change to
it would reach a release build without running Kind.

Usage:
  check-kind-exclusions.py CARGO_JSON PATH_LIST...
  check-kind-exclusions.py --workspace PATH_LIST...

CARGO_JSON holds the `--message-format=json` messages of that clippy pass, run
from the workspace root: rustc writes dep-info paths relative to it, and this
resolves them against the root of the current Git checkout. With `--workspace`,
this discovers every non-test workspace Rust target from `Cargo.toml` manifests
and walks its non-`#[cfg(test)]` module and `include*!` tree directly. Exits 1
when a non-test target compiles an excluded file, 2 on input it cannot check.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tomllib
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


def _tokenize_rust(src: str):
    """Yield `(kind, value)` tokens (`ident`, `str`, `punct`), skipping comments."""

    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        if c.isspace():
            i += 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            nl = src.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if src[i] == "/" and i + 1 < n and src[i + 1] == "*":
                    depth += 1
                    i += 2
                elif src[i] == "*" and i + 1 < n and src[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        if c == "r" or (c in ("b", "c") and i + 1 < n and src[i + 1] == "r"):
            j = i + (2 if c in ("b", "c") else 1)
            hashes = 0
            while j < n and src[j] == "#":
                hashes += 1
                j += 1
            if j < n and src[j] == '"':
                end_marker = '"' + "#" * hashes
                end = src.find(end_marker, j + 1)
                if end == -1:
                    yield ("str", src[j + 1 :])
                    return
                yield ("str", src[j + 1 : end])
                i = end + len(end_marker)
                continue
        if c in ("b", "c") and i + 1 < n and src[i + 1] == '"':
            i += 1
            c = '"'
        if c == '"':
            j = i + 1
            buf = []
            while j < n and src[j] != '"':
                if src[j] == "\\" and j + 1 < n:
                    buf.append(src[j + 1])
                    j += 2
                else:
                    buf.append(src[j])
                    j += 1
            yield ("str", "".join(buf))
            i = j + 1
            continue
        if c == "'":
            if i + 1 < n and src[i + 1] == "\\":
                j = i + 2
                while j < n and src[j] != "'":
                    j += 1
                i = j + 1
                continue
            if i + 2 < n and src[i + 2] == "'":
                i += 3
                continue
            j = i + 1
            while j < n and (src[j].isalnum() or src[j] == "_"):
                j += 1
            i = j
            continue
        if c.isalpha() or c == "_":
            j = i + 1
            while j < n and (src[j].isalnum() or src[j] == "_"):
                j += 1
            yield ("ident", src[i:j])
            i = j
            continue
        yield ("punct", c)
        i += 1


def _split_top_level(toks: list[tuple[str, str]]) -> list[list[tuple[str, str]]]:
    parts: list[list[tuple[str, str]]] = []
    cur: list[tuple[str, str]] = []
    depth = 0
    for tok in toks:
        if tok == ("punct", "("):
            depth += 1
        elif tok == ("punct", ")"):
            depth -= 1
        if tok == ("punct", ",") and depth == 0:
            if cur:
                parts.append(cur)
                cur = []
        else:
            cur.append(tok)
    if cur:
        parts.append(cur)
    return parts


def _cfg_requires_test(attr_tokens: list[tuple[str, str]]) -> bool:
    """True when a `#[cfg(...)]` predicate can only hold under `cfg(test)`."""

    if len(attr_tokens) < 4 or attr_tokens[0] != ("ident", "cfg") or attr_tokens[1] != ("punct", "("):
        return False

    def eval_pred(toks: list[tuple[str, str]]) -> bool:
        if not toks:
            return False
        if len(toks) == 1 and toks[0] == ("ident", "test"):
            return True
        if toks[0] == ("ident", "all") and len(toks) >= 3 and toks[1] == ("punct", "(") and toks[-1] == ("punct", ")"):
            return any(eval_pred(arg) for arg in _split_top_level(toks[2:-1]))
        if toks[0] == ("ident", "any") and len(toks) >= 3 and toks[1] == ("punct", "(") and toks[-1] == ("punct", ")"):
            args = _split_top_level(toks[2:-1])
            return bool(args) and all(eval_pred(arg) for arg in args)
        return False

    return eval_pred(attr_tokens[2:-1])


def _extract_path_attr(attr_tokens: list[tuple[str, str]]) -> str | None:
    if (
        len(attr_tokens) == 3
        and attr_tokens[0] == ("ident", "path")
        and attr_tokens[1] == ("punct", "=")
        and attr_tokens[2][0] == "str"
    ):
        return attr_tokens[2][1]
    return None


_OUT_DIR_SENTINEL = object()


def _resolve_include_expr(
    expr_tokens: list[tuple[str, str]],
    manifest_dir: Path,
) -> str | object | None:
    """Resolve string-literal, `concat!(...)`, and `env!(...)` include expressions.

    Returns:
      - `str`: resolved path string (relative to declaring file or absolute if from CARGO_MANIFEST_DIR).
      - `_OUT_DIR_SENTINEL`: build-script output under `OUT_DIR` (never a tracked repo file).
      - `None`: unsupported/nonliteral expression that cannot be safely ignored.
    """

    # Strip trailing comma if present.
    while expr_tokens and expr_tokens[-1] == ("punct", ","):
        expr_tokens = expr_tokens[:-1]
    if not expr_tokens:
        return None
    if len(expr_tokens) == 1 and expr_tokens[0][0] == "str":
        return expr_tokens[0][1]
    if (
        len(expr_tokens) == 5
        and expr_tokens[0] == ("ident", "env")
        and expr_tokens[1] == ("punct", "!")
        and expr_tokens[2] == ("punct", "(")
        and expr_tokens[3][0] == "str"
        and expr_tokens[4] == ("punct", ")")
    ):
        var = expr_tokens[3][1]
        if var == "OUT_DIR":
            return _OUT_DIR_SENTINEL
        if var == "CARGO_MANIFEST_DIR":
            return str(manifest_dir.resolve())
        return None
    if (
        len(expr_tokens) >= 4
        and expr_tokens[0] == ("ident", "concat")
        and expr_tokens[1] == ("punct", "!")
        and expr_tokens[2] == ("punct", "(")
        and expr_tokens[-1] == ("punct", ")")
    ):
        inner = expr_tokens[3:-1]
        parts: list[list[tuple[str, str]]] = []
        cur: list[tuple[str, str]] = []
        depth = 0
        for t in inner:
            if t == ("punct", "("):
                depth += 1
                cur.append(t)
            elif t == ("punct", ")"):
                depth -= 1
                cur.append(t)
            elif t == ("punct", ",") and depth == 0:
                if cur:
                    parts.append(cur)
                    cur = []
            else:
                cur.append(t)
        if cur:
            parts.append(cur)
        resolved_parts: list[str] = []
        for part in parts:
            val = _resolve_include_expr(part, manifest_dir)
            if val is _OUT_DIR_SENTINEL:
                return _OUT_DIR_SENTINEL
            if not isinstance(val, str):
                return None
            resolved_parts.append(val)
        return "".join(resolved_parts)
    return None


def _walk_rust_file(
    file_path: Path,
    is_crate_root: bool,
    mod_dir: Path,
    manifest_dir: Path,
    visited: set[Path],
) -> None:
    resolved = file_path.resolve()
    if resolved in visited or not resolved.is_file():
        return
    visited.add(resolved)
    file_dir = resolved.parent
    tokens = list(_tokenize_rust(resolved.read_text(errors="replace")))
    n = len(tokens)

    def skip_balanced(idx: int, open_ch: str, close_ch: str) -> int:
        depth = 1
        idx += 1
        while idx < n and depth > 0:
            if tokens[idx] == ("punct", open_ch):
                depth += 1
            elif tokens[idx] == ("punct", close_ch):
                depth -= 1
            idx += 1
        return idx

    def walk_block(start: int, end: int, cur_dir: Path, top_level: bool) -> None:
        i = start
        pending_attrs: list[list[tuple[str, str]]] = []
        while i < end:
            tok = tokens[i]
            if tok == ("punct", "#") and i + 1 < end:
                if tokens[i + 1] == ("punct", "["):
                    j = skip_balanced(i + 1, "[", "]")
                    pending_attrs.append(tokens[i + 2 : j - 1])
                    i = j
                    continue
                if tokens[i + 1] == ("punct", "!") and i + 2 < end and tokens[i + 2] == ("punct", "["):
                    j = skip_balanced(i + 2, "[", "]")
                    if _cfg_requires_test(tokens[i + 3 : j - 1]):
                        return
                    i = j
                    continue

            is_test_only = any(_cfg_requires_test(a) for a in pending_attrs)
            path_override = None
            for attr in pending_attrs:
                p = _extract_path_attr(attr)
                if p is not None:
                    path_override = p

            if tok == ("ident", "pub"):
                i += 1
                if i < end and tokens[i] == ("punct", "("):
                    i = skip_balanced(i, "(", ")")
                continue

            if tok == ("ident", "mod") and i + 1 < end and tokens[i + 1][0] == "ident":
                mod_name = tokens[i + 1][1]
                k = i + 2
                pending_attrs = []
                if k < end and tokens[k] == ("punct", ";"):
                    if not is_test_only:
                        if path_override is not None:
                            # Rust resolves top-level `#[path]` relative to the
                            # declaring file's directory, not the nested module
                            # directory (`cur_dir`).
                            base = file_dir if top_level else cur_dir
                            child = base / path_override
                            _walk_rust_file(child, False, child.parent, manifest_dir, visited)
                        else:
                            cand1 = cur_dir / f"{mod_name}.rs"
                            cand2 = cur_dir / mod_name / "mod.rs"
                            if cand1.is_file():
                                _walk_rust_file(cand1, False, cur_dir / mod_name, manifest_dir, visited)
                            elif cand2.is_file():
                                _walk_rust_file(cand2, False, cur_dir / mod_name, manifest_dir, visited)
                    i = k + 1
                    continue
                if k < end and tokens[k] == ("punct", "{"):
                    body_end = skip_balanced(k, "{", "}")
                    if not is_test_only:
                        next_dir = (cur_dir / path_override) if path_override else (cur_dir / mod_name)
                        walk_block(k + 1, body_end - 1, next_dir, False)
                    i = body_end
                    continue

            if (
                tok[0] == "ident"
                and tok[1] in ("include", "include_str", "include_bytes")
                and i + 2 < end
                and tokens[i + 1] == ("punct", "!")
                and tokens[i + 2] == ("punct", "(")
            ):
                call_end = skip_balanced(i + 2, "(", ")")
                if not is_test_only:
                    arg_tokens = tokens[i + 3 : call_end - 1]
                    resolved_expr = _resolve_include_expr(arg_tokens, manifest_dir)
                    if resolved_expr is None:
                        raise ValueError(
                            f"{resolved}: unsupported nonliteral {tok[1]}!(...) path cannot be checked statically"
                        )
                    if isinstance(resolved_expr, str):
                        raw_path = Path(resolved_expr)
                        inc_path = (raw_path if raw_path.is_absolute() else (file_dir / raw_path)).resolve()
                        if tok[1] == "include":
                            _walk_rust_file(inc_path, False, inc_path.parent, manifest_dir, visited)
                        elif inc_path.is_file():
                            visited.add(inc_path)
                pending_attrs = []
                i = call_end
                continue

            if is_test_only and tok[0] == "ident" and tok[1] in (
                "fn",
                "struct",
                "enum",
                "trait",
                "impl",
                "const",
                "static",
                "type",
                "use",
                "extern",
                "macro_rules",
            ):
                pending_attrs = []
                while i < end:
                    if tokens[i] == ("punct", ";"):
                        i += 1
                        break
                    if tokens[i] == ("punct", "{"):
                        i = skip_balanced(i, "{", "}")
                        break
                    i += 1
                continue

            if tok == ("punct", "{"):
                pending_attrs = []
                body_end = skip_balanced(i, "{", "}")
                walk_block(i + 1, body_end - 1, cur_dir, False)
                i = body_end
                continue

            if tok == ("punct", ";"):
                pending_attrs = []
            elif tok[0] == "ident" and tok[1] not in ("unsafe", "async", "const", "extern", "default"):
                pending_attrs = []
            i += 1

    base_dir = file_dir if (is_crate_root or resolved.name == "mod.rs") else mod_dir
    walk_block(0, n, base_dir, True)


def workspace_violations(root: Path, excluded: dict[str, str]) -> tuple[list[str], int]:
    """Walk every non-test workspace Rust target's non-`#[cfg(test)]` module tree."""

    root_toml = tomllib.loads((root / "Cargo.toml").read_text())
    members = root_toml.get("workspace", {}).get("members", [])
    member_dirs: list[Path] = []
    for member in members:
        if any(ch in member for ch in "*?["):
            member_dirs.extend(sorted(root.glob(member)))
        else:
            member_dirs.append(root / member)

    targets: list[tuple[str, Path, Path]] = []
    for mdir in member_dirs:
        manifest = mdir / "Cargo.toml"
        if not manifest.is_file():
            continue
        data = tomllib.loads(manifest.read_text())
        pkg = data.get("package", {})
        pkg_name = pkg.get("name", mdir.name)
        if "lib" in data:
            entry = mdir / data["lib"].get("path", "src/lib.rs")
            if entry.is_file():
                targets.append((f"{pkg_name} (lib)", entry, mdir))
        elif (mdir / "src/lib.rs").is_file():
            targets.append((f"{pkg_name} (lib)", mdir / "src/lib.rs", mdir))
        if "bin" in data:
            for bin_entry in data["bin"]:
                bname = bin_entry.get("name", pkg_name)
                entry = mdir / bin_entry.get("path", f"src/bin/{bname}.rs")
                if entry.is_file():
                    targets.append((f"{bname} (bin)", entry, mdir))
        else:
            if (mdir / "src/main.rs").is_file():
                targets.append((f"{pkg_name} (bin)", mdir / "src/main.rs", mdir))
            if (mdir / "src/bin").is_dir():
                for entry in sorted((mdir / "src/bin").glob("*.rs")):
                    targets.append((f"{entry.stem} (bin)", entry, mdir))
                for entry in sorted((mdir / "src/bin").glob("*/main.rs")):
                    targets.append((f"{entry.parent.name} (bin)", entry, mdir))
        build = pkg.get("build", True)
        if isinstance(build, str):
            entry = mdir / build
            if entry.is_file():
                targets.append((f"{pkg_name} (custom-build)", entry, mdir))
        elif build is True and (mdir / "build.rs").is_file():
            targets.append((f"{pkg_name} (custom-build)", mdir / "build.rs", mdir))

    found: dict[str, set[str]] = {}
    root_resolved = root.resolve()
    for unit, entry, mdir in targets:
        visited: set[Path] = set()
        _walk_rust_file(entry, True, entry.parent, mdir, visited)
        for compiled in visited:
            if not compiled.is_relative_to(root_resolved):
                continue
            rel = compiled.relative_to(root_resolved).as_posix()
            if rel in excluded:
                found.setdefault(rel, set()).add(unit)

    return [
        f"{path}: compiled by {', '.join(sorted(units_))}, but {excluded[path]} keeps "
        "a change to it from running the Kind smoke"
        for path, units_ in sorted(found.items())
    ], len(targets)


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) < 2:
        print(__doc__.split("\n\n")[1], file=sys.stderr)
        return 2
    workspace_mode = args[0] == "--workspace"
    messages, path_lists = (None, args[1:]) if workspace_mode else (args[0], args[1:])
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
        if workspace_mode:
            found, units = workspace_violations(root, excluded)
        else:
            assert messages is not None
            found, units = violations(Path(messages).read_text(), root, excluded)
    except (InputError, OSError, KeyError, ValueError) as error:
        print(f"check-kind-exclusions: {error}", file=sys.stderr)
        return 2
    if units == 0:
        source = str(root / "Cargo.toml") if workspace_mode else str(messages)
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
    print(
        f"No non-test target of {units} compiles any of the {len(excluded)} files "
        "the Kind path lists exclude.",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
