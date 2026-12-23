#!/usr/bin/env python3
"""Verify that containerd-shim-space-v2 is a static linux/amd64 ELF matching its sha256."""

from __future__ import annotations

import hashlib
import struct
import sys
from pathlib import Path

try:
    from python.runfiles import Runfiles
except ImportError:  # pragma: no cover - allows standalone invocation outside Bazel
    Runfiles = None


def _resolve_runfile(raw_path: str) -> Path:
    direct = Path(raw_path)
    if direct.exists():
        return direct
    if Runfiles is not None:
        rf = Runfiles.Create()
        if rf is not None:
            resolved = rf.Rlocation(raw_path)
            if resolved:
                candidate = Path(resolved)
                if candidate.exists():
                    return candidate
    raise FileNotFoundError(f"failed to resolve runfile path: {raw_path}")


def main(argv: list[str]) -> int:
    if len(argv) != 3:
        raise SystemExit(f"usage: {argv[0]} <shim-bin> <shim-sha256>")

    shim_bin = _resolve_runfile(argv[1])
    shim_sha256 = _resolve_runfile(argv[2])

    data = shim_bin.read_bytes()
    if len(data) < 64 or data[:4] != b"\x7fELF":
        raise AssertionError(f"{shim_bin}: not an ELF binary")

    ei_class, ei_data = data[4], data[5]
    if ei_class != 2 or ei_data != 1:
        raise AssertionError(
            f"{shim_bin}: expected 64-bit little-endian ELF, got class={ei_class} data={ei_data}"
        )

    e_machine, _e_version, _e_entry, e_phoff, _e_shoff, _e_flags, _e_ehsize, e_phentsize, e_phnum = (
        struct.unpack_from("<HIQQQIHHH", data, 18)
    )
    if e_machine != 62:
        raise AssertionError(f"{shim_bin}: expected EM_X86_64 (62), got {e_machine}")

    for i in range(e_phnum):
        p_type = struct.unpack_from("<I", data, e_phoff + i * e_phentsize)[0]
        if p_type == 3:  # PT_INTERP
            raise AssertionError(f"{shim_bin}: expected static binary, found PT_INTERP")

    actual_sha = hashlib.sha256(data).hexdigest()
    recorded = shim_sha256.read_text(encoding="utf-8").strip()
    expected_line = f"{actual_sha}  containerd-shim-space-v2"
    if recorded != expected_line:
        raise AssertionError(
            f"{shim_sha256}: sha256 mismatch: expected {expected_line!r}, got {recorded!r}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
