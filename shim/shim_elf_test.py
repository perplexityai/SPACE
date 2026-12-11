"""Verify that containerd-shim-space-v2 is a static linux/amd64 ELF matching its sha256."""

from __future__ import annotations

import hashlib
import os
import struct
from pathlib import Path


def test_shim_static_amd64_elf_and_sha256() -> None:
    shim_bin = Path(os.environ["SHIM_BIN"])
    shim_sha256 = Path(os.environ["SHIM_SHA256"])

    data = shim_bin.read_bytes()
    assert len(data) >= 64 and data[:4] == b"\x7fELF", f"{shim_bin}: not an ELF binary"

    ei_class, ei_data = data[4], data[5]
    assert ei_class == 2 and ei_data == 1, (
        f"{shim_bin}: expected 64-bit little-endian ELF, got class={ei_class} data={ei_data}"
    )

    e_machine, _e_version, _e_entry, e_phoff, _e_shoff, _e_flags, _e_ehsize, e_phentsize, e_phnum = (
        struct.unpack_from("<HIQQQIHHH", data, 18)
    )
    assert e_machine == 62, f"{shim_bin}: expected EM_X86_64 (62), got {e_machine}"

    for i in range(e_phnum):
        p_type = struct.unpack_from("<I", data, e_phoff + i * e_phentsize)[0]
        assert p_type != 3, f"{shim_bin}: expected static binary, found PT_INTERP"

    actual_sha = hashlib.sha256(data).hexdigest()
    recorded = shim_sha256.read_text(encoding="utf-8").strip()
    expected_line = f"{actual_sha}  containerd-shim-space-v2"
    assert recorded == expected_line, (
        f"{shim_sha256}: sha256 mismatch: expected {expected_line!r}, got {recorded!r}"
    )
