"""Hermetic Bazel test enforcing SPACE's Rust error-handling policy."""

from __future__ import annotations

import os
from pathlib import Path
import re
import sys

try:
    from python.runfiles import runfiles
except ImportError:  # pragma: no cover - allows standalone pytest collection outside Bazel
    runfiles = None

_ANYHOW_RE = re.compile(r"anyhow::|use\s+anyhow")
_MANUAL_ERROR_IMPL_RE = re.compile(r"impl\s+(?:std::error::Error|Error)\s+for\s")
_DERIVE_ERROR_RE = re.compile(r"#\[derive\([^]]*(?:thiserror::Error|Error)")


def _resolve_runfile(rf: runfiles.Runfiles, rloc: str) -> Path:
    resolved = rf.Rlocation(rloc)
    if resolved and Path(resolved).is_file():
        return Path(resolved)
    direct = Path(rloc)
    if direct.is_file():
        return direct
    raise FileNotFoundError(f"Failed to resolve runfile: {rloc}")


def _display_path(rloc: str) -> str:
    return rloc.split("/", 1)[1] if "/" in rloc else rloc


def _read_rloc_list(env_var: str) -> list[str]:
    raw = os.environ.get(env_var, "")
    return [line.strip() for line in raw.splitlines() if line.strip()]


def main() -> int:
    all_rlocs = _read_rloc_list("RUST_ERROR_POLICY_ALL_SRCS")
    lib_rlocs = _read_rloc_list("RUST_ERROR_POLICY_LIB_SRCS")
    if not all_rlocs and not lib_rlocs:
        return 0

    if runfiles is None:
        raise RuntimeError("Bazel runfiles library is unavailable")
    rf = runfiles.Create()
    if rf is None:
        raise RuntimeError("Unable to initialize Bazel runfiles")

    status = 0

    anyhow_matches: list[str] = []
    for rloc in lib_rlocs:
        path = _resolve_runfile(rf, rloc)
        label = _display_path(rloc)
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if _ANYHOW_RE.search(line):
                anyhow_matches.append(f"{label}:{lineno}:{line}")
    if anyhow_matches:
        print(
            "Error: production library code must return typed errors, not anyhow",
            file=sys.stderr,
        )
        print("\n".join(anyhow_matches), file=sys.stderr)
        status = 1

    manual_impl_matches: list[str] = []
    derive_without_debug: list[str] = []
    for rloc in all_rlocs:
        path = _resolve_runfile(rf, rloc)
        label = _display_path(rloc)
        for lineno, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if _MANUAL_ERROR_IMPL_RE.search(line):
                manual_impl_matches.append(f"{label}:{lineno}:{line}")
            if _DERIVE_ERROR_RE.search(line) and "Debug" not in line:
                derive_without_debug.append(f"{label}:{lineno}:{line}")

    if manual_impl_matches:
        print(
            "Error: derive thiserror::Error instead of implementing std::error::Error manually",
            file=sys.stderr,
        )
        print("\n".join(manual_impl_matches), file=sys.stderr)
        status = 1

    if derive_without_debug:
        print(
            "Error: every thiserror-derived error must also derive Debug",
            file=sys.stderr,
        )
        print("\n".join(derive_without_debug), file=sys.stderr)
        status = 1

    return status


if __name__ == "__main__":
    raise SystemExit(main())
