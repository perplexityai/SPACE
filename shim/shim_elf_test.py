#!/usr/bin/env python3
"""Verify that containerd-shim-space-v2 is a static linux/amd64 ELF matching its sha256."""

from __future__ import annotations

import argparse
import hashlib
import struct
import sys
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--shim-bin", required=True, type=Path)
    parser.add_argument("--shim-sha256", required=True, type=Path)
    args = parser.parse_args()

    data = args.shim_bin.read_bytes()
    if len(data) < 64 or data[:4] != b"\x7fELF":
        raise AssertionError(f"{args.shim_bin}: not an ELF binary")
    ei_class, ei_data = data[4], data[5]
    if ei_class != 2 or ei_data != 1:
        raise AssertionError(
            f"{args.shim_bin}: expected 64-bit little-endian ELF, got class={ei_class} data={ei_data}"
        )
    e_machine, _e_version, _e_entry, e_phoff, _e_shoff, _e_flags, _e_ehsize, e_phentsize, e_phnum = (
        struct.unpack_from("<HIQQQIHHH", data, 18)
    )
    if e_machine != 62:
        raise AssertionError(f"{args.shim_bin}: expected EM_X86_64 (62), got {e_machine}")
    for i in range(e_phnum):
        p_type = struct.unpack_from("<I", data, e_phoff + i * e_phentsize)[0]
        if p_type == 3:  # PT_INTERP
            raise AssertionError(f"{args.shim_bin}: expected static binary, found PT_INTERP")

    actual_sha = hashlib.sha256(data).hexdigest()
    recorded = args.shim_sha256.read_text(encoding="utf-8").strip()
    expected_line = f"{actual_sha}  containerd-shim-space-v2"
    if recorded != expected_line:
        raise AssertionError(
            f"{args.shim_sha256}: sha256 mismatch: expected {expected_line!r}, got {recorded!r}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
