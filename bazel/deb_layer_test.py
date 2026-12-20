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
Version: 2.36-9+deb12u10

Package: gone
Status: deinstall ok config-files
Version: 1.0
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


def _deb(root: Path, name: str, control: str, members) -> tuple[Path, Path]:
    control_tar = root / f"{name}.control.tar"
    control_tar.write_bytes(_layer([_member("./control", data=control.encode())]))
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
                ("usr/bin/foo", "", 0o755),
            ],
        )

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

    def test_cli(self) -> None:
        argv = ["--base-oci-dir", str(self.base), "--out", str(self.out)]
        for control, data in (self.libfoo, self.foo):
            argv += ["--deb", str(control), str(data)]
        subprocess.run([sys.executable, deb_layer.__file__, *argv], check=True)
        self.assertEqual(len(_members(self.out)), 8)


if __name__ == "__main__":
    unittest.main()
