"""Unit tests for deb_layer."""

from __future__ import annotations

import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path

import deb_layer
from oci_test_images import _layer, _member, make_config, write_oci_layout

STATUS = b"""Package: libc6
Status: install ok installed
Architecture: amd64
Multi-Arch: same
Version: 2.36-9+deb12u10

Package: mawk
Status: install ok installed
Architecture: amd64
Multi-Arch: foreign
Version: 1.3.4-1
Provides: awk

Package: python3
Status: install ok installed
Architecture: amd64
Multi-Arch: allowed
Version: 3.11.2-1

Package: gone
Status: deinstall ok config-files
Version: 1.0
Provides: gone-virtual
"""
# Both spellings dpkg accepts; Ubuntu's base uses "path-exclude=/...".
FILTERS = b"""path-exclude /usr/share/doc/*
path-include=/usr/share/doc/*/copyright
path-exclude=/usr/share/man/*
"""


def _base(root: Path) -> Path:
    oci = root / "base"
    layer = _layer(
        [
            _member("usr", kind=tarfile.DIRTYPE, mode=0o755),
            _member("usr/lib", kind=tarfile.DIRTYPE, mode=0o755),
            _member("usr/lib/bar", kind=tarfile.DIRTYPE, mode=0o755),
            _member("usr/lib/bar/x", data=b"base"),
            _member("usr/share", kind=tarfile.DIRTYPE, mode=0o755),
            _member("usr/share/man", kind=tarfile.DIRTYPE, mode=0o775),
            _member("lib", kind=tarfile.SYMTYPE, mode=0o777, link="usr/lib"),
            _member("etc/dpkg/dpkg.cfg.d/docker", data=FILTERS),
            _member("var/lib/dpkg/status", data=STATUS),
        ]
    )
    write_oci_layout(oci, make_config(), [layer])
    return oci


def _deb(root: Path, name: str, control: str, members, extra=()) -> tuple[Path, Path]:
    control_tar = root / f"{name}.control.tar"
    control_tar.write_bytes(
        _layer([_member("./control", data=control.encode()), *extra])
    )
    data_tar = root / f"{name}.data.tar"
    data_tar.write_bytes(_layer(members))
    return control_tar, data_tar


def _members(tar: Path) -> list[tuple[str, str, int]]:
    with tarfile.open(tar) as tf:
        return [(m.name, m.linkname, m.mode) for m in tf.getmembers()]


class DebLayerTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.base = _base(self.root)
        self.out = self.root / "out.tar"
        self.libfoo = _deb(
            self.root,
            "libfoo",
            "Package: libfoo\nVersion: 1:2.0-1\nDepends: libc6 (>= 2.34)\nProvides: foo-abi (= 2)\n",
            [
                _member("./", kind=tarfile.DIRTYPE, mode=0o755),
                _member("./lib/", kind=tarfile.DIRTYPE, mode=0o755),
                _member("./lib/x86_64-linux-gnu/", kind=tarfile.DIRTYPE, mode=0o755),
                _member("./lib/x86_64-linux-gnu/libfoo.so.2", data=b"elf"),
                _member(
                    "./lib/x86_64-linux-gnu/libfoo.so",
                    kind=tarfile.LNKTYPE,
                    link="./lib/x86_64-linux-gnu/libfoo.so.2",
                ),
                _member("./usr/share/doc/", kind=tarfile.DIRTYPE, mode=0o755),
                _member("./usr/share/doc/libfoo/", kind=tarfile.DIRTYPE, mode=0o755),
                _member("./usr/share/doc/libfoo/copyright", data=b"(c)"),
                _member("./usr/share/doc/libfoo/changelog.gz", data=b"log"),
                _member(
                    "./usr/share/doc/libfoo/NEWS.gz",
                    kind=tarfile.SYMTYPE,
                    link="changelog.gz",
                ),
                _member("./usr/share/man/man1/", kind=tarfile.DIRTYPE, mode=0o755),
                _member("./usr/share/man/man1/foo.1.gz", data=b"man"),
            ],
        )
        self.foo = _deb(
            self.root,
            "foo",
            "Package: foo\nVersion: 2.0-1\nDepends: libfoo (= 1:2.0-1), foo-abi (>= 2) | libbar\n",
            [_member("./usr/bin/foo", mode=0o755, data=b"bin")],
        )

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_unpacks_like_dpkg(self) -> None:
        deb_layer.build_layer(self.base, [self.libfoo, self.foo], self.out)
        self.assertEqual(
            _members(self.out),
            [
                # /lib and /usr/share/man stay the base's; files go through /lib -> usr/lib.
                ("usr/lib/x86_64-linux-gnu", "", 0o755),
                ("usr/lib/x86_64-linux-gnu/libfoo.so.2", "", 0o644),
                (
                    "usr/lib/x86_64-linux-gnu/libfoo.so",
                    "usr/lib/x86_64-linux-gnu/libfoo.so.2",
                    0o644,
                ),
                # Excluded docs keep their directories, symlinks and copyright.
                ("usr/share/doc", "", 0o755),
                ("usr/share/doc/libfoo", "", 0o755),
                ("usr/share/doc/libfoo/copyright", "", 0o644),
                ("usr/share/doc/libfoo/NEWS.gz", "changelog.gz", 0o644),
                ("var/lib/dpkg/info/libfoo.list", "", 0o644),
                ("usr/bin/foo", "", 0o755),
                ("var/lib/dpkg/info/foo.list", "", 0o644),
            ],
        )
        with tarfile.open(self.out) as tf:
            listed = tf.extractfile("var/lib/dpkg/info/libfoo.list").read()
        # dpkg lists every payload path, including the filtered ones.
        self.assertEqual(listed.splitlines()[:2], [b"/.", b"/lib"])
        self.assertIn(b"/usr/share/man/man1/foo.1.gz", listed.splitlines())

    def test_writes_dpkg_database(self) -> None:
        conf = _deb(
            self.root,
            "libconf",
            "Package: libconf\nVersion: 1\nArchitecture: amd64\nX-Extra: y\n"
            "Description: conf\n more\nMulti-Arch: same\nDepends: libc6\n"
            "Maintainer: m\n",
            [_member("./etc/conf.cfg", data=b"cfg")],
            extra=[
                # Both line forms; the removal has no payload.
                _member(
                    "./conffiles",
                    data=b"/etc/conf.cfg\n\nremove-on-upgrade /etc/old.conf  \n",
                ),
                _member("./postinst", mode=0o755, data=b"#!/bin/sh\n"),
                # Linked scripts become regular files with the target's mode.
                _member("./prerm", kind=tarfile.LNKTYPE, link="./postinst"),
                _member("./postrm", kind=tarfile.SYMTYPE, link="postinst"),
            ],
        )
        status_out = self.root / "status.tar"
        deb_layer.build_layer(self.base, [self.libfoo, conf], self.out, status_out)
        info = "var/lib/dpkg/info/libconf:amd64."
        self.assertEqual(
            _members(self.out)[-6:],
            [
                ("etc/conf.cfg", "", 0o644),
                (info + "list", "", 0o644),
                (info + "conffiles", "", 0o644),
                (info + "postinst", "", 0o755),
                (info + "prerm", "", 0o755),
                (info + "postrm", "", 0o755),
            ],
        )
        with tarfile.open(self.out) as tf:
            self.assertEqual(tf.extractfile(info + "postrm").read(), b"#!/bin/sh\n")
        with tarfile.open(status_out) as tf:
            status = tf.extractfile("var/lib/dpkg/status").read().decode()
        md5 = "011134986548f3458aa3e7e2a7fceb8d"
        self.assertEqual(
            status.split("\n\n")[0],
            "Package: libconf\nStatus: install ok installed\nMaintainer: m\n"
            "Architecture: amd64\nMulti-Arch: same\nVersion: 1\nDepends: libc6\n"
            f"Conffiles:\n /etc/conf.cfg {md5}\n"
            " /etc/old.conf newconffile remove-on-upgrade\n"
            "Description: conf\n more\nX-Extra: y",
        )
        self.assertEqual(
            deb_layer.parse_conffiles("/a\nremove-on-upgrade /b\n"),
            [("/a", False), ("/b", True)],
        )
        for bad in ("etc/a\n", "obsolete /a\n", "/a"):
            with self.assertRaises(SystemExit):
                deb_layer.parse_conffiles(bad)
        self.assertTrue(status.split("\n\n")[1].startswith("Package: libfoo\n"))

    def _config_rules(self, files: dict[str, bytes]) -> list[tuple[bool, str]]:
        oci = self.root / "config"
        layer = _layer([_member(path, data=data) for path, data in files.items()])
        write_oci_layout(oci, make_config(), [layer])
        _, layers = deb_layer.load_oci_image(oci, "linux/amd64")
        return deb_layer.dpkg_filters(deb_layer.replay_layers(layers))

    def test_reads_dpkg_config_like_dpkg(self) -> None:
        rules = self._config_rules(
            {
                "etc/dpkg/dpkg.cfg": b"path-include /a/last\n",
                "etc/dpkg/dpkg.cfg.d/b": (
                    b"# path-exclude /comment\n\n"
                    b"path-exclude = /b/spaced  \n"
                    b'path-exclude="/b/quoted"\n'
                    b"path-include\t/b/tab\n"
                    b"no-debsig\n"
                    b" path-exclude /indented\n"
                ),
                "etc/dpkg/dpkg.cfg.d/a_1": b"path-exclude=/a/*\n",
                # dpkg skips names with other characters, like conffile backups.
                "etc/dpkg/dpkg.cfg.d/a.dpkg-old": b"path-exclude /old\n",
            }
        )
        # dpkg.cfg.d files in name order, then dpkg.cfg.
        self.assertEqual(
            rules,
            [
                (False, "/a/*"),
                (False, "/b/spaced"),
                (False, "/b/quoted"),
                (True, "/b/tab"),
                (True, "/a/last"),
            ],
        )
        with self.assertRaisesRegex(SystemExit, "unbalanced quotes"):
            self._config_rules({"etc/dpkg/dpkg.cfg": b"path-exclude '/x\n"})

    def test_rejects_packages_the_base_has(self) -> None:
        libc = _deb(
            self.root, "libc6", "Package: libc6\nVersion: 2.36-9+deb12u11\n", []
        )
        with self.assertRaisesRegex(SystemExit, "libc6: already installed in the base"):
            deb_layer.build_layer(self.base, [libc, self.libfoo], self.out)

    def test_rejects_missing_dependencies(self) -> None:
        with self.assertRaisesRegex(SystemExit, r"foo: libfoo \(= 1:2.0-1\)"):
            deb_layer.build_layer(self.base, [self.foo], self.out)
        old = _deb(
            self.root, "old", "Package: old\nVersion: 1\nDepends: libc6 (>= 2.37)\n", []
        )
        with self.assertRaisesRegex(SystemExit, r"old: libc6 \(>= 2.37\)"):
            deb_layer.build_layer(self.base, [old], self.out)
        gone = _deb(self.root, "x", "Package: x\nVersion: 1\nPre-Depends: gone\n", [])
        with self.assertRaisesRegex(SystemExit, "x: gone"):
            deb_layer.build_layer(self.base, [gone], self.out)

    def _check(self, depends: str) -> list[str]:
        return deb_layer.unmet_dependencies(
            [
                f
                for f in deb_layer.parse_paragraphs(STATUS.decode())
                if f["Status"].endswith(" installed")
            ],
            [
                {
                    "Package": "x",
                    "Version": "1",
                    "Architecture": "amd64",
                    "Depends": depends,
                }
            ],
        )

    def test_base_provides_and_architectures(self) -> None:
        # Installed base packages provide virtual packages; removed ones don't.
        self.assertEqual(self._check("awk"), [])
        self.assertEqual(self._check("gone-virtual"), ["x: gone-virtual"])
        # One native architecture, with dpkg's qualifier rules.
        self.assertEqual(self._check("libc6:amd64, python3:any, mawk"), [])
        for depends in ("libc6:arm64", "libc6:any", "awk (>= 1)"):
            self.assertEqual(self._check(depends), [f"x: {depends}"])

    def _unpack(self, *debs: tuple[str, list[tarfile.TarInfo]]) -> None:
        deb_layer.build_layer(
            self.base,
            [
                _deb(self.root, name, f"Package: {name}\nVersion: 1\n", members)
                for name, members in debs
            ],
            self.out,
        )

    def test_resolves_through_earlier_symlinks(self) -> None:
        a = [_member("./usr/lib/foo", kind=tarfile.SYMTYPE, link="bar")]
        b = [_member("./usr/lib/foo/x", data=b"b")]
        with self.assertRaisesRegex(SystemExit, "/usr/lib/bar/x is already provided"):
            self._unpack(("a", a), ("b", b))

    def test_rejects_directory_over_file(self) -> None:
        a = [_member("./opt/example", data=b"a")]
        b = [_member("./opt/example/", kind=tarfile.DIRTYPE, mode=0o755)]
        with self.assertRaisesRegex(SystemExit, "/opt/example is already provided"):
            self._unpack(("a", a), ("b", b))

    def test_entry_kind_matrix(self) -> None:
        kinds = {
            "file": lambda: [_member("./opt/p", data=b"a")],
            "dir": lambda: [_member("./opt/p/", kind=tarfile.DIRTYPE, mode=0o755)],
            "link-to-file": lambda: [
                _member("./opt/p", kind=tarfile.SYMTYPE, link="/usr/lib/bar/x")
            ],
            "link-to-dir": lambda: [
                _member("./opt/p", kind=tarfile.SYMTYPE, link="/usr/lib/bar")
            ],
            "dangling-link": lambda: [
                _member("./opt/p", kind=tarfile.SYMTYPE, link="/nope")
            ],
            "hardlink": lambda: [
                _member("./opt/t", data=b"t"),
                _member("./opt/p", kind=tarfile.LNKTYPE, link="./opt/t"),
            ],
        }
        for first, make_a in kinds.items():
            for second, make_b in kinds.items():
                a, b = make_a(), make_b()
                with self.subTest(first=first, second=second):
                    if second == "dir" and first in ("dir", "link-to-dir"):
                        self._unpack(("a", a), ("b", b))
                        continue
                    if first == "hardlink" and second == "hardlink":
                        b = b[1:]  # Link to the first package's /opt/t.
                    with self.assertRaisesRegex(
                        SystemExit, "/opt/p is already provided"
                    ):
                        self._unpack(("a", a), ("b", b))

    def test_rejects_paths_a_layer_cannot_hold(self) -> None:
        cases = {
            "under a non-directory": [
                _member("./opt/f", data=b"f"),
                _member("./opt/f/x", data=b"x"),
            ],
            "not a file in the layer": [
                _member("./opt/l", kind=tarfile.LNKTYPE, link="./usr/lib/bar/x")
            ],
        }
        for error, members in cases.items():
            with self.subTest(error), self.assertRaisesRegex(SystemExit, error):
                self._unpack(("a", members))
        # A hard link before its target has nothing to link to.
        early = [
            _member("./opt/l", kind=tarfile.LNKTYPE, link="./opt/t"),
            _member("./opt/t", data=b"t"),
        ]
        with self.assertRaisesRegex(SystemExit, "not a file in the layer"):
            self._unpack(("a", early))

    def test_relation_grammar(self) -> None:
        for depends in (
            "libc6:amd64(>=2.34)",
            "libc6(>=2.34)",
            "libc6 ( >= 2.34 )",
            "nope | libc6 (> 2.34)",
            "libc6 (< 2.37), libc6 (<< 2.37)",
            "awk",
        ):
            self.assertEqual(self._check(depends), [], depends)
        # A satisfied alternative does not hide a malformed one.
        for depends in (
            "libc6 [amd64]",
            "libc6 <!nocheck>",
            "libc6 (~ 1)",
            "a ||b",
            "libc6 || missing",
            "libc6 | missing [amd64]",
        ):
            with self.assertRaisesRegex(SystemExit, "cannot parse relation"):
                self._check(depends)

    def test_field_names_and_qualified_provides(self) -> None:
        installed = [
            {
                "package": "mawk",
                "version": "1",
                "architecture": "amd64",
                "PROVIDES": "awk:amd64 (= 1), awk-api",
            }
        ]
        package = {"Package": "x", "Version": "1", "Architecture": "amd64"}
        for field in ("depends", "PRE-DEPENDS"):
            self.assertEqual(
                deb_layer.unmet_dependencies(
                    installed, [dict(package, **{field: "nope"})]
                ),
                ["x: nope"],
            )
        self.assertEqual(
            deb_layer.unmet_dependencies(
                installed, [dict(package, depends="awk (= 1), awk-api")]
            ),
            [],
        )

    def test_compare_versions(self) -> None:
        ordered = ["1.0~rc1", "1.0", "1.0-1", "1.0-1+deb12u1", "1.0a", "1.0.1", "1:0.9"]
        for i, a in enumerate(ordered):
            for j, b in enumerate(ordered):
                got = deb_layer.compare_versions(a, b)
                self.assertEqual((got > 0) - (got < 0), (i > j) - (i < j), (a, b))
        # The epoch ends at the first colon; the upstream part may hold more.
        self.assertEqual(deb_layer.compare_versions("1:2:3-1", "1:2:3-1"), 0)
        self.assertGreater(deb_layer.compare_versions("1:2:3-1", "1:2:2-1"), 0)
        # The revision starts at the last hyphen; a missing one equals "0".
        self.assertLess(deb_layer.compare_versions("1.0-rc-2", "1.0-rc-10"), 0)
        self.assertGreater(deb_layer.compare_versions("1.0-rd-1", "1.0-rc-2"), 0)
        self.assertEqual(deb_layer.compare_versions("1.0", "1.0-0"), 0)
        self.assertGreater(deb_layer.compare_versions("1:0", "9.9-9"), 0)

    def test_cli(self) -> None:
        argv = ["--base-oci-dir", str(self.base), "--out", str(self.out)]
        for control, data in (self.libfoo, self.foo):
            argv += ["--deb", str(control), str(data)]
        subprocess.run([sys.executable, deb_layer.__file__, *argv], check=True)
        self.assertEqual(len(_members(self.out)), 10)


if __name__ == "__main__":
    unittest.main()
