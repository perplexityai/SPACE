"""Unit tests for hermetic guest-kernel sysroot relocation and shebang rewriting."""

from __future__ import annotations

import os
import struct
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from sysroot import (
    MAX_SHEBANG_BYTES,
    _inspect_x86_64_elf,
    relocate_sysroot_elfs,
    rewrite_shebangs,
    verify_relocated_elfs,
)


def _make_elf64(
    *, e_type: int = 3, e_machine: int = 62, phdr_types: tuple[int, ...] = (2, 3)
) -> bytes:
    e_ehsize, e_phentsize = 64, 56
    e_phoff = e_ehsize if phdr_types else 0
    ident = b"\x7fELF" + bytes([2, 1, 1, 0]) + b"\x00" * 8
    header = ident + struct.pack(
        "<HHIQQQIHHHHHH",
        e_type, e_machine, 1, 0, e_phoff, 0, 0,
        e_ehsize, e_phentsize, len(phdr_types), 0, 0, 0,
    )
    phdrs = b"".join(struct.pack("<IIQQQQQQ", pt, 0, 0, 0, 0, 0, 0, 0) for pt in phdr_types)
    return header + phdrs


class SysrootHermeticityTest(unittest.TestCase):
    def test_inspect_x86_64_elf_filters_arch_and_type(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cases = [
                ("pie", _make_elf64(e_type=3, e_machine=62, phdr_types=(2, 3)), (True, True)),
                ("so", _make_elf64(e_type=3, e_machine=62, phdr_types=(2,)), (True, False)),
                ("arm", _make_elf64(e_type=3, e_machine=183, phdr_types=(2, 3)), (False, False)),
                ("obj", _make_elf64(e_type=1, e_machine=62, phdr_types=()), (False, False)),
                ("txt", b"not an elf\n", (False, False)),
            ]
            for name, payload, expected in cases:
                p = root / name
                p.write_bytes(payload)
                self.assertEqual(_inspect_x86_64_elf(p), expected, name)

    def test_relocate_sysroot_elfs_two_pass_order_and_hardlinks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp).resolve()
            sysroot = work / "sysroot"
            lib_dir = sysroot / "lib/x86_64-linux-gnu"
            bin_dir = sysroot / "usr/bin"
            lib_dir.mkdir(parents=True)
            bin_dir.mkdir(parents=True)

            ld_so = lib_dir / "ld-linux-x86-64.so.2"
            ld_so.write_bytes(_make_elf64(phdr_types=(2,)))
            (lib_dir / "libfoo.so").write_bytes(_make_elf64(phdr_types=(2,)))
            tool = bin_dir / "tool"
            tool.write_bytes(_make_elf64(phdr_types=(2, 3)))
            os.link(tool, bin_dir / "tool-hardlink")
            (bin_dir / "aarch64-obj").write_bytes(_make_elf64(e_machine=183))

            fake_patchelf = work / "patchelf"
            with mock.patch(
                "sysroot.subprocess.run",
                return_value=subprocess.CompletedProcess([], 0, "", ""),
            ) as mock_run:
                patched_execs = relocate_sysroot_elfs(sysroot, fake_patchelf)

            self.assertEqual(len(patched_execs), 1)
            self.assertIn(patched_execs[0].name, ("tool", "tool-hardlink"))

            calls_by_target: dict[str, list[list[str]]] = {}
            for call in mock_run.call_args_list:
                argv = call.args[0]
                self.assertEqual(argv[0], str(fake_patchelf))
                calls_by_target.setdefault(Path(argv[-1]).name, []).append(argv)

            tool_calls = calls_by_target.get("tool") or calls_by_target.get("tool-hardlink", [])
            self.assertEqual(len(tool_calls), 2)
            self.assertIn("--set-rpath", tool_calls[0])
            self.assertIn("--force-rpath", tool_calls[0])
            self.assertNotIn("--set-interpreter", tool_calls[0])
            self.assertEqual(tool_calls[1][1:3], ["--set-interpreter", str(ld_so)])
            self.assertNotIn("--set-rpath", tool_calls[1])
            self.assertEqual(len(calls_by_target.get("libfoo.so", [])), 1)
            self.assertNotIn("ld-linux-x86-64.so.2", calls_by_target)
            self.assertNotIn("aarch64-obj", calls_by_target)

    def test_verify_relocated_elfs_accepts_sysroot_and_rejects_host_leak(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            sysroot = Path(tmp).resolve() / "sysroot"
            sysroot.mkdir()
            exe = sysroot / "usr/bin/gcc"
            clean = (
                "\tlinux-vdso.so.1 (0x0)\n"
                f"\tlibc.so.6 => {sysroot}/lib/x86_64-linux-gnu/libc.so.6 (0x0)\n"
                f"\t{sysroot}/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2 (0x0)\n"
            )
            with mock.patch("sysroot.subprocess.run", return_value=subprocess.CompletedProcess([str(exe)], 0, clean, "")):
                verify_relocated_elfs([exe], sysroot)

            leaked = "\tlibc.so.6 => /lib/x86_64-linux-gnu/libc.so.6 (0x0)\n"
            with (
                mock.patch("sysroot.subprocess.run", return_value=subprocess.CompletedProcess([str(exe)], 0, leaked, "")),
                self.assertRaisesRegex(RuntimeError, "leaked host library"),
            ):
                verify_relocated_elfs([exe], sysroot)

            with (
                mock.patch("sysroot.subprocess.run", return_value=subprocess.CompletedProcess([str(exe)], -11, "", "segfault")),
                self.assertRaisesRegex(RuntimeError, "loader trace failed"),
            ):
                verify_relocated_elfs([exe], sysroot)

    def test_rewrite_shebangs_maps_to_sysroot_and_enforces_127_byte_limit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp).resolve()
            sysroot = work / "sysroot"
            (sysroot / "bin").mkdir(parents=True)
            (sysroot / "usr/bin").mkdir(parents=True)
            (sysroot / "bin/sh").write_text("", encoding="utf-8")
            (sysroot / "usr/bin/env").write_text("", encoding="utf-8")

            scripts = work / "scripts"
            scripts.mkdir()
            s1, s2, s3 = scripts / "a.sh", scripts / "b.pl", scripts / "c.txt"
            s1.write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
            s2.write_text("#!/usr/bin/env perl\nprint 1;\n", encoding="utf-8")
            s3.write_text("plain text\n", encoding="utf-8")

            self.assertEqual(rewrite_shebangs(scripts, sysroot), 2)
            self.assertEqual(s1.read_text(encoding="utf-8"), f"#!{sysroot}/bin/sh\necho hi\n")
            self.assertEqual(s2.read_text(encoding="utf-8"), f"#!{sysroot}/usr/bin/env perl\nprint 1;\n")
            self.assertEqual(s3.read_text(encoding="utf-8"), "plain text\n")
            self.assertEqual(rewrite_shebangs(scripts, sysroot), 0)

            long_sysroot = work / ("a" * 115) / "sysroot"
            (long_sysroot / "usr/bin").mkdir(parents=True)
            (long_sysroot / "usr/bin/env").write_text("", encoding="utf-8")
            too_long = work / "long_scripts"
            too_long.mkdir()
            (too_long / "x.py").write_text("#!/usr/bin/env python3\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, f"{MAX_SHEBANG_BYTES}-byte"):
                rewrite_shebangs(too_long, long_sysroot)


if __name__ == "__main__":
    unittest.main()
