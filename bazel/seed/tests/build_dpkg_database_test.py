from __future__ import annotations

import hashlib
import io
import tarfile
import tempfile
import unittest
from pathlib import Path

import build_dpkg_database


def _write_tar(path: Path, entries: dict[str, bytes | str | None]) -> None:
    """Write a gzip tar; bytes are files, str are hard link targets, None are directories."""
    with tarfile.open(path, "w:gz") as archive:
        for name, content in entries.items():
            member = tarfile.TarInfo(name)
            if content is None:
                member.type = tarfile.DIRTYPE
                member.mode = 0o755
                archive.addfile(member)
            elif isinstance(content, str):
                member.type = tarfile.LNKTYPE
                member.linkname = content
                archive.addfile(member)
            else:
                member.size = len(content)
                member.mode = 0o755 if name.endswith("postinst") else 0o644
                archive.addfile(member, io.BytesIO(content))


def _md5(content: bytes) -> str:
    return hashlib.md5(content, usedforsecurity=False).hexdigest()


LIBC_CONTROL = b"""Package: libc6
Version: 2.42-0ubuntu1
Architecture: amd64
Multi-Arch: same
Description: GNU C Library
 Shared libraries.
"""

LIBC_CONF = b"/usr/local/lib\n"

SYSTEMD_CONTROL = b"""Package: systemd
Version: 259-1ubuntu1
Architecture: amd64
Depends: libc6
Description: system and service manager
"""


class BuildDpkgDatabaseTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _package(self, name: str, control: dict[str, bytes], data: dict[str, bytes | str | None]):
        control_tar = self.tmp / f"{name}.control.tar.gz"
        data_tar = self.tmp / f"{name}.data.tar.gz"
        _write_tar(control_tar, {f"./{member}": content for member, content in control.items()})
        _write_tar(data_tar, data)
        return build_dpkg_database.read_package(control_tar, data_tar)

    def test_database_registers_every_package(self) -> None:
        libc = self._package(
            "libc6",
            {
                "control": LIBC_CONTROL,
                "md5sums": b"stale  usr/lib/x86_64-linux-gnu/libc.so.6\n",
                "conffiles": b"/etc/ld.so.conf.d/libc.conf\n",
                "postinst": b"#!/bin/sh\n",
                "triggers": b"interest-noawait /usr/lib/x86_64-linux-gnu\n",
            },
            {
                "./": None,
                "./etc/ld.so.conf.d/libc.conf": LIBC_CONF,
                "./usr/lib/x86_64-linux-gnu/libc.so.6": b"ELF",
                "./usr/lib/x86_64-linux-gnu/libc-link.so.6": "./usr/lib/x86_64-linux-gnu/libc.so.6",
            },
        )
        systemd = self._package(
            "systemd",
            {"control": SYSTEMD_CONTROL, "triggers": b"interest systemd-units\n"},
            {"./usr/lib/systemd/system/system-systemd\\x2dcryptsetup.slice": b"[Unit]\n"},
        )

        files = build_dpkg_database.build_dpkg_database([systemd, libc])

        status = files["var/lib/dpkg/status"][0].decode()
        self.assertEqual(
            status,
            "Package: libc6\n"
            "Status: install ok installed\n"
            "Version: 2.42-0ubuntu1\n"
            "Architecture: amd64\n"
            "Multi-Arch: same\n"
            "Conffiles:\n"
            f" /etc/ld.so.conf.d/libc.conf {_md5(LIBC_CONF)}\n"
            "Description: GNU C Library\n"
            " Shared libraries.\n"
            "\n"
            "Package: systemd\n"
            "Status: install ok installed\n"
            "Version: 259-1ubuntu1\n"
            "Architecture: amd64\n"
            "Depends: libc6\n"
            "Description: system and service manager\n"
            "\n",
        )
        self.assertEqual(files["var/lib/dpkg/info/format"][0], b"1\n")

        # Multi-Arch: same packages use architecture-qualified info names.
        self.assertEqual(
            files["var/lib/dpkg/info/libc6:amd64.list"][0].decode().splitlines(),
            [
                "/.",
                "/etc/ld.so.conf.d/libc.conf",
                "/usr/lib/x86_64-linux-gnu/libc-link.so.6",
                "/usr/lib/x86_64-linux-gnu/libc.so.6",
            ],
        )
        # Checksums come from the payload, conffiles are tracked in status instead.
        self.assertEqual(
            files["var/lib/dpkg/info/libc6:amd64.md5sums"][0].decode(),
            f"{_md5(b'ELF')}  usr/lib/x86_64-linux-gnu/libc-link.so.6\n"
            f"{_md5(b'ELF')}  usr/lib/x86_64-linux-gnu/libc.so.6\n",
        )
        self.assertEqual(files["var/lib/dpkg/info/libc6:amd64.postinst"], (b"#!/bin/sh\n", 0o755))
        self.assertIn(
            "/usr/lib/systemd/system/system-systemd\\x2dcryptsetup.slice",
            files["var/lib/dpkg/info/systemd.list"][0].decode().splitlines(),
        )

        self.assertEqual(
            files["var/lib/dpkg/triggers/File"][0],
            b"/usr/lib/x86_64-linux-gnu libc6:amd64/noawait\n",
        )
        self.assertEqual(files["var/lib/dpkg/triggers/systemd-units"][0], b"systemd\n")

    def test_tar_round_trips(self) -> None:
        package = self._package("systemd", {"control": SYSTEMD_CONTROL}, {"./usr/bin/true": b"x"})
        output = self.tmp / "dpkg.tar"
        build_dpkg_database.write_tar(output, build_dpkg_database.build_dpkg_database([package]))
        with tarfile.open(output) as archive:
            members = {member.name: member for member in archive}
            self.assertTrue(members["./var/lib/dpkg/updates"].isdir())
            self.assertEqual(
                archive.extractfile("./var/lib/dpkg/info/systemd.list").read(),
                b"/.\n/usr/bin/true\n",
            )
        self.assertEqual({(m.uid, m.gid, m.mtime) for m in members.values()}, {(0, 0, 0)})

    def test_rejects_unsafe_payload_paths(self) -> None:
        for path in ("./usr/../etc/passwd", "./usr/bin/a\\b", "./var/lib/dpkg/status"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                self._package("systemd", {"control": SYSTEMD_CONTROL}, {path: b"x"})

    def test_rejects_reserved_trigger_names(self) -> None:
        package = self._package(
            "systemd",
            {"control": SYSTEMD_CONTROL, "triggers": b"interest File\n"},
            {"./a": b"x"},
        )
        with self.assertRaisesRegex(ValueError, "unsafe trigger name"):
            build_dpkg_database.build_dpkg_database([package])

    def test_rejects_duplicate_registration(self) -> None:
        first = self._package("one", {"control": SYSTEMD_CONTROL}, {"./a": b"x"})
        second = self._package("two", {"control": SYSTEMD_CONTROL}, {"./b": b"x"})
        with self.assertRaisesRegex(ValueError, "registered twice"):
            build_dpkg_database.build_dpkg_database([first, second])


if __name__ == "__main__":
    unittest.main()
