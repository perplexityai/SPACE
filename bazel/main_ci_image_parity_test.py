"""Unit tests for the Main CI image inventory and parity check."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import struct
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

# Not resolved: the runfiles symlink, not the source tree, must win imports.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import main_ci_image_parity as parity
import oci_inventory
from oci_test_images import (
    COMMIT,
    OTHER_COMMIT,
    _layer,
    _member,
    base_layers,
    make_config,
    write_docker_archive,
    write_oci_layout,
)


def executable() -> bytes:
    """Small ELF64 with virtual addresses offset from the file positions."""
    data = bytearray(1000)
    data[:7] = b"\x7fELF\x02\x01\x01"
    struct.pack_into(
        "<HHIQQQIHHHHHH", data, 16, 3, 62, 1, 0, 64, 512, 0, 64, 56, 3, 64, 3, 1
    )
    for index, (kind, start, size) in enumerate(
        [(1, 0, 1000), (3, 240, 7), (2, 256, 80)]
    ):
        header = (kind, 4, start, 4096 + start, 0, size, size, 1)
        struct.pack_into("<IIQQQQQQ", data, 64 + 56 * index, *header)
    data[240:247] = b"/ld.so\0"
    for index, (tag, value) in enumerate(
        [(1, 5), (1, 0), (5, 4096 + 352), (10, 10), (0, 0)]
    ):
        struct.pack_into("<qQ", data, 256 + 16 * index, tag, value)
    data[352:362] = b"a.so\0z.so\0"
    labels = b"\0.shstrtab\0.debug_info\0"
    data[400 : 400 + len(labels)] = labels
    struct.pack_into("<IIQQQQIIQQ", data, 576, 1, 3, 0, 0, 400, len(labels), 0, 0, 1, 0)
    return bytes(data)


class InventoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())

    def inventory(
        self, name="img", commit=COMMIT, layers=None, config=None, archive=False
    ):
        config = config or make_config(
            user="space-api",
            env=["PATH=/usr/bin", f"SPACE_GIT_SHA={commit}"],
            labels={"org.opencontainers.image.revision": commit},
            entrypoint=["/usr/bin/tool"],
        )
        layers = layers if layers is not None else base_layers(commit)
        root = self.tmp / name
        if archive:
            write_docker_archive(root, config, layers)
        else:
            write_oci_layout(root, config, layers)
        return oci_inventory.inventory(root, commit=commit)

    def test_replays_layers_with_metadata(self) -> None:
        files = self.inventory()["files"]

        self.assertNotIn("/etc/gone", files)
        self.assertEqual(
            files["/space"], {"type": "dir", "mode": "0750", "owner": "950:950"}
        )
        self.assertEqual(files["/usr/bin/alias"]["link"], "tool")
        tool = files["/usr/bin/tool"]
        self.assertEqual(tool["mode"], "0755")
        self.assertEqual(
            tool["sha256"], "sha256:" + hashlib.sha256(b"tool v1").hexdigest()
        )
        self.assertEqual(files["/usr/bin/tool-hard"]["sha256"], tool["sha256"])

    def test_elf_inventory_across_formats(self) -> None:
        path = "/arbitrary/payload"
        data = executable()
        layer = _layer([_member(path[1:], data=data), _member("bad", data=data[:50])])
        for archive in (True, False):
            inv = self.inventory(str(archive), layers=[layer], archive=archive)
            self.assertIn("error", inv["files"]["/bad"]["elf"])
            facts = inv["files"][path]["elf"]
            self.assertEqual(facts["needed"], ["a.so", "z.so"])
            self.assertEqual(facts["interpreter"], "/ld.so")
            self.assertEqual((facts["class"], facts["machine"]), (64, 62))
            self.assertFalse(facts["debug"] or facts["symtab"])
        debug = bytearray(data)
        struct.pack_into("<II", debug, 640, 11, 2)
        facts = oci_inventory.elf_facts(debug)
        self.assertEqual(facts["debug"], [".debug_info"])
        self.assertTrue(facts["symtab"])

    def test_invalid_elf_is_not_treated_as_stripped(self) -> None:
        data = executable()
        for bad in (
            b"not ELF",
            data[:230],
            data[:640],
            data[:296] + b"\xff" * 8 + data[304:],
        ):
            with self.assertRaises(ValueError):
                oci_inventory.elf_facts(bad)

    def test_rust_size_rule_is_opt_in_and_per_placement(self) -> None:
        record = {
            "type": "file",
            "size": 1000,
            "sha256": "old",
            "elf": oci_inventory.elf_facts(executable()),
        }
        path = "/space/bin/space-api-svc"
        scope = {"image": "api", "path": "/space/bin/space-*"}
        limit = dict(scope, rule="rust-elf-size", percent=10, reason="fixture")
        raw = {"elf_scopes": [scope], "normalizations": [limit]}
        parity.load_normalizations(raw, "test")
        scopes = parity.elf_rules(raw, {"api"})
        files = {path: record, "/other": record}
        rule = parity.elf_paths(scopes["api"], files)
        self.assertEqual(rule, {path: 10})
        self.assertEqual(parity.elf_paths(scopes["worker"], files), {})
        for override in (dict(limit, path="/other"), dict(limit, path=path)):
            raw["normalizations"] = [limit, override]
            with self.assertRaises(ValueError):
                parity.elf_paths(parity.elf_rules(raw, {"api"})["api"], files)
        with self.assertRaises(ValueError):
            parity.elf_paths(scopes["api"], {})

        def kinds(new, target=path, rules=rule):
            old_image = {"config": {}, "files": {target: record}}
            new_image = {"config": {}, "files": {target: new}}
            return [
                d.kind for d in parity.compare("api", old_image, new_image, elf=rules)
            ]

        changed = dict(record, sha256="new")
        self.assertEqual(kinds(changed, rules={}), ["content"])
        self.assertEqual(kinds(dict(changed, size=1051), rules={path: 5}), ["elf-size"])
        self.assertEqual(kinds(changed, "/other"), ["content"])
        for size in (900, 1100):
            self.assertEqual(kinds(dict(changed, size=size)), [])
        for size in (899, 1101):
            self.assertEqual(kinds(dict(changed, size=size)), ["elf-size"])
        self.assertEqual(kinds(dict(changed, mode="0644")), ["mode"])
        self.assertEqual(kinds(dict(changed, elf=None)), ["elf-metadata", "content"])
        relinked = dict(changed, elf=dict(record["elf"], needed=[]))
        self.assertEqual(kinds(relinked), ["elf-needed"])
        self.assertEqual(kinds(dict(relinked, size=1200)), ["elf-needed", "elf-size"])
        for key, value in (
            ("machine", 183),
            ("interpreter", None),
            ("debug", [".debug_info"]),
            ("symtab", True),
        ):
            facts = {**record["elf"], key: value}
            self.assertEqual(kinds(dict(changed, elf=facts)), ["elf-" + key, "content"])

    def test_packages_come_from_the_winning_dpkg_status(self) -> None:
        def status(version: str) -> bytes:
            return (
                "Package: bash\nStatus: install ok installed\n"
                f"Architecture: amd64\nVersion: {version}\n"
            ).encode()

        layers = [
            *base_layers(),
            _layer([_member("var/lib/dpkg/status", data=status("5.1"))]),
            _layer(
                [
                    _member("var/lib/dpkg/status", data=status("5.2")),
                    _member(
                        "var/lib/dpkg/status.d/tzdata",
                        data=b"Package: tzdata\nVersion: 2024a\nArchitecture: all\n",
                    ),
                    _member(
                        "var/lib/dpkg/status.d/libc6",
                        data=b"Package: libc6\nVersion: 2.36\nArchitecture: amd64\n",
                    ),
                    _member(
                        "var/lib/dpkg/status.d/libc6-i386",
                        data=b"Package: libc6\nVersion: 2.36\nArchitecture: i386\n",
                    ),
                ]
            ),
        ]
        result = self.inventory(layers=layers)
        self.assertEqual(
            result["packages"],
            {
                "bash": {"version": "5.2", "architecture": "amd64"},
                "libc6:amd64": {"version": "2.36", "architecture": "amd64"},
                "libc6:i386": {"version": "2.36", "architecture": "i386"},
                "tzdata": {"version": "2024a", "architecture": "all"},
            },
        )
        self.assertEqual(
            result["files"]["/var/lib/dpkg/status"]["sha256"],
            "sha256:" + hashlib.sha256(status("5.2")).hexdigest(),
        )
        self.assertEqual(self.inventory("plain")["packages"], {})

    def test_commit_is_normalised(self) -> None:
        first = self.inventory("a", COMMIT)
        second = self.inventory("b", OTHER_COMMIT)

        self.assertEqual(first, second)
        self.assertEqual(first["config"]["Env"]["SPACE_GIT_SHA"], "<commit>")
        self.assertEqual(
            first["config"]["Labels"]["org.opencontainers.image.revision"], "<commit>"
        )

    def test_docker_archive_matches_oci_layout(self) -> None:
        self.assertEqual(self.inventory("oci"), self.inventory("archive", archive=True))

    def test_config_fields(self) -> None:
        config = self.inventory()["config"]

        self.assertEqual(config["platform"], "linux/amd64")
        self.assertEqual(config["User"], "space-api")
        self.assertEqual(config["Entrypoint"], ["/usr/bin/tool"])
        self.assertNotIn("Cmd", config)


class DpkgStatusTests(unittest.TestCase):
    def test_parses_installed_packages(self) -> None:
        text = (
            "Package: bash\nStatus: install ok installed\nArchitecture: amd64\n"
            "Version: 5.2.15-2+b8\nDescription: GNU shell\n continued line\n\n"
            "Package: gone\nStatus: deinstall ok config-files\nArchitecture: amd64\n"
            "Version: 1\n\n"
            "Package: libc6\nStatus: install ok installed\nArchitecture: amd64\n"
            "Version: 2.36\n\n"
            "Package: libc6\nStatus: install ok installed\nArchitecture: i386\n"
            "Version: 2.36\n"
        )
        self.assertEqual(
            oci_inventory.parse_dpkg_status(text),
            {
                "bash": {"version": "5.2.15-2+b8", "architecture": "amd64"},
                "libc6:amd64": {"version": "2.36", "architecture": "amd64"},
                "libc6:i386": {"version": "2.36", "architecture": "i386"},
            },
        )

    def test_status_d_entries_without_status_count_as_installed(self) -> None:
        text = "Package: tzdata\nVersion: 2024a\nArchitecture: all\n"
        self.assertEqual(
            oci_inventory.parse_dpkg_status(text),
            {"tzdata": {"version": "2024a", "architecture": "all"}},
        )


class ParityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.legacy_dir = self.tmp / "legacy"
        self.legacy_dir.mkdir()
        self.bazel_layout = self.tmp / "bazel"
        write_oci_layout(
            self.bazel_layout,
            make_config(user="950:950", env=["PATH=/usr/bin"]),
            [base_layers()[0]],
        )
        legacy_layout = self.tmp / "legacy-layout"
        write_oci_layout(
            legacy_layout,
            make_config(user="space-api", env=["PATH=/usr/bin"]),
            base_layers(),
        )
        self.legacy = oci_inventory.inventory(legacy_layout, commit=COMMIT)
        (self.legacy_dir / "api.json").write_text(json.dumps(self.legacy))

    def run_parity(self, differences: str, *extra: str) -> tuple[int, str]:
        path = self.tmp / "differences.yaml"
        path.write_text(textwrap.dedent(differences))
        report = self.tmp / "report.md"
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            code = parity.main(
                [
                    "--image",
                    f"api={self.bazel_layout}",
                    "--differences",
                    str(path),
                    "--legacy-dir",
                    str(self.legacy_dir),
                    "--bazel-commit",
                    COMMIT,
                    "--report",
                    str(report),
                    *extra,
                ]
            )
        return code, report.read_text()

    def test_unlisted_differences_fail(self) -> None:
        code, report = self.run_parity("differences: []\n")

        self.assertEqual(code, 1)
        self.assertIn("api config: 1", report)
        self.assertIn("`/space` dir 0750 950:950 (+1 paths below)", report)

    def test_listed_differences_pass_and_are_reported(self) -> None:
        differences = """\
            differences:
              - image: api
                kind: config
                path: User
                status: open
                reason: Bazel image sets a numeric user.
              - image: "*"
                kind: [missing]
                path: "/space**"
                status: intentional
                reason: Example accepted difference.
              - image: api
                kind: missing
                path: /usr/bin/tool-hard
                status: open
                reason: Hard link not yet built.
              - image: api
                kind: extra
                path: /etc/gone
                status: open
                reason: Whiteout not yet applied.
            """
        code, report = self.run_parity(differences)
        self.assertEqual(code, 0, report)
        self.assertIn("Example accepted difference.", report)

        code, _ = self.run_parity(differences, "--require-no-open")
        self.assertEqual(code, 1)

    def test_other_legacy_commit_reports_but_does_not_gate(self) -> None:
        other = ("--legacy-commit", OTHER_COMMIT)
        code, report = self.run_parity("differences: []\n", *other)
        self.assertEqual(code, 0)
        self.assertIn("**Report only**", report)
        self.assertIn(f"Bazel images from `{COMMIT}`.", report)
        self.assertIn("api config: 1", report)

        code, report = self.run_parity(
            "differences: []\n", *other, "--legacy-commit-named"
        )
        self.assertEqual(code, 1)
        self.assertNotIn("Report only", report)

        code, _ = self.run_parity("differences: []\n", "--legacy-commit", COMMIT)
        self.assertEqual(code, 1)

        # A pull request's merge commit stamps the images; its head is tested.
        code, report = self.run_parity(
            "differences: []\n", *other, "--source-commit", OTHER_COMMIT
        )
        self.assertEqual(code, 1)
        self.assertIn(
            f"Bazel images from `{COMMIT}` (testing `{OTHER_COMMIT}`)", report
        )

    def test_list_features(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = parity.main(
                ["--image", "ui=x", "--image", "api=y", "--list-features"]
            )
        self.assertEqual((code, out.getvalue()), (0, "api\nui\n"))

    def test_package_entries_need_packages_on_both_sides(self) -> None:
        stale_package = """\
            differences:
              - image: api
                kind: config
                path: User
                status: open
                reason: r
              - image: "*"
                kind: [missing, extra]
                path: "**"
                status: open
                reason: r
              - image: api
                kind: package
                path: nothing
                status: open
                reason: Matches nothing.
            """
        code, report = self.run_parity(stale_package)
        self.assertEqual(code, 1)
        self.assertIn("api package nothing", report)

        del self.legacy["packages"]
        (self.legacy_dir / "api.json").write_text(json.dumps(self.legacy))
        code, report = self.run_parity(stale_package)
        self.assertEqual(code, 0, report)
        # Nor is an entry that mixes packages with another kind.
        mixed = stale_package.replace("kind: package", "kind: [package, content]")
        code, report = self.run_parity(mixed)
        self.assertEqual(code, 0, report)

    def test_old_elf_inventory_skips_only_the_elf_check(self) -> None:
        self.bazel_layout = self.tmp / "current"
        path = "/space/bin/space-api-svc"
        write_oci_layout(
            self.bazel_layout,
            make_config(),
            [_layer([_member(path[1:], data=executable())])],
        )
        legacy = oci_inventory.inventory(self.bazel_layout)
        rule = """\
            elf_scopes: [{image: api, path: /space/bin/space-*}]
            differences:
              - image: api
                kind: elf-needed
                path: /space/bin/space-api-svc
                status: open
                reason: Different toolchains.
            """
        inv = self.legacy_dir / "api.json"
        inv.write_text(json.dumps(legacy))
        self.assertEqual(self.run_parity(rule)[0], 1)  # Stale, same libraries.
        code, report = self.run_parity(rule.replace(path, "/space/bin/space-typo-svc"))
        self.assertEqual(code, 1)
        self.assertIn("Stale entries", report)
        del legacy["files"][path]["elf"]
        inv.write_text(json.dumps(legacy))
        code, report = self.run_parity(rule)
        self.assertEqual(code, 0, report)
        self.assertIn("ELF comparison skipped", report)
        legacy["files"][path]["sha256"] = "changed"
        inv.write_text(json.dumps(legacy))
        self.assertEqual(self.run_parity(rule)[0], 1)

    def test_size_rule_requires_an_explicit_percent(self) -> None:
        item = {
            "rule": "rust-elf-size",
            "reason": "fixture",
            "image": "api",
            "path": "/space/bin/space-*",
        }
        self.assertTrue(
            parity.load_normalizations(
                {"normalizations": [dict(item, percent=10)]}, "test"
            )
        )
        for percent in (None, True, -1, 100, "10"):
            with self.assertRaisesRegex(ValueError, "percent"):
                parity.load_normalizations(
                    {"normalizations": [dict(item, percent=percent)]}, "test"
                )

    def test_stale_entries_fail(self) -> None:
        code, report = self.run_parity("""\
            differences:
              - image: api
                kind: [config, missing, extra]
                path: "**"
                status: open
                reason: Everything.
              - image: api
                kind: content
                path: /nothing
                status: open
                reason: Matches nothing.
            """)
        self.assertEqual(code, 1)
        self.assertIn("api content /nothing", report)

    def test_symlink_rules_apply_only_when_listed(self) -> None:
        def image(link: str, mode: str) -> dict:
            files = {
                "/usr/bin/a": {
                    "type": "symlink",
                    "mode": mode,
                    "owner": "0:0",
                    "link": link,
                }
            }
            return {"config": {}, "files": files}

        legacy, bazel = image("b", "0777"), image("/usr/bin/./b", "0555")
        kinds = sorted(d.kind for d in parity.compare("worker", legacy, bazel))
        self.assertEqual(kinds, ["link", "mode"])
        rules = parity.load_normalizations(
            {
                "differences": [],
                "normalizations": [
                    {"rule": "symlink-mode", "reason": "r"},
                    {"rule": "symlink-target", "reason": "r"},
                ],
            },
            "test",
        )
        self.assertEqual(parity.compare("worker", legacy, bazel, rules), [])
        other = image("c", "0777")
        self.assertEqual(
            [d.kind for d in parity.compare("worker", legacy, other, rules)], ["link"]
        )
        # `..` may climb out of a symlinked directory, and a trailing `/` or
        # `/.` needs a directory: such targets compare as written.
        for target in ("alias/../b", "b/", "b/."):
            with self.subTest(target=target):
                written = image(target, "0777")
                self.assertEqual(
                    [d.kind for d in parity.compare("worker", written, legacy, rules)],
                    ["link"],
                )

    def test_unknown_normalizations_are_rejected(self) -> None:
        for item in ({"rule": "nope", "reason": "r"}, {"rule": "symlink-mode"}):
            with self.subTest(item=item), self.assertRaises(ValueError):
                parity.load_normalizations(
                    {"differences": [], "normalizations": [item]}, "test"
                )

    def test_package_differences_are_their_own_kind(self) -> None:
        def image(packages: dict) -> dict:
            return {"config": {}, "files": {}, "packages": packages}

        amd64 = {"architecture": "amd64"}
        legacy = image(
            {"bash": {**amd64, "version": "5.2"}, "curl": {**amd64, "version": "8"}}
        )
        bazel = image(
            {"bash": {**amd64, "version": "5.1"}, "jq": {**amd64, "version": "1"}}
        )
        diffs = {
            d.path: (d.legacy, d.bazel) for d in parity.compare("api", legacy, bazel)
        }
        self.assertEqual(sorted(diffs), ["bash", "curl", "jq"])
        self.assertEqual(diffs["curl"][1], None)
        self.assertEqual(diffs["jq"][0], None)
        self.assertEqual(
            {d.kind for d in parity.compare("api", legacy, bazel)}, {"package"}
        )
        without = {"config": {}, "files": {}}
        self.assertEqual(parity.compare("api", without, bazel), [])

    def test_entries_need_a_one_line_reason(self) -> None:
        with self.assertRaisesRegex(ValueError, "one-line"):
            parity.load_differences(
                {
                    "differences": [
                        {
                            "image": "api",
                            "kind": "mode",
                            "path": "/x",
                            "status": "open",
                            "reason": "",
                        }
                    ]
                },
                {"api"},
                "test",
            )

    def test_unknown_images_and_kinds_are_rejected(self) -> None:
        for item in (
            {"image": "nope", "kind": "mode"},
            {"image": "api", "kind": "nope"},
        ):
            with self.subTest(item=item), self.assertRaises(ValueError):
                parity.load_differences(
                    {
                        "differences": [
                            {**item, "path": "/x", "status": "open", "reason": "r"}
                        ]
                    },
                    {"api"},
                    "test",
                )

    def test_missing_legacy_inventory_fails_unless_allowed(self) -> None:
        (self.legacy_dir / "api.json").unlink()

        self.assertEqual(self.run_parity("differences: []\n")[0], 1)
        self.assertEqual(
            self.run_parity("differences: []\n", "--allow-missing-legacy")[0], 0
        )
        # With no image compared, a `*` entry cannot be judged stale either.
        wildcard = """\
            differences:
              - image: ["*"]
                kind: content
                path: /nothing
                status: open
                reason: Matches nothing.
            """
        self.assertEqual(self.run_parity(wildcard, "--allow-missing-legacy")[0], 0)

    def test_glob(self) -> None:
        self.assertTrue(parity.glob_to_regex("/usr/**").fullmatch("/usr/a/b"))
        self.assertFalse(parity.glob_to_regex("/usr/*").fullmatch("/usr/a/b"))
        self.assertTrue(parity.glob_to_regex("/usr/*").fullmatch("/usr/a"))
        braces = parity.glob_to_regex("/etc/{passwd,group}{,-}")
        for path in ("/etc/passwd", "/etc/passwd-", "/etc/group", "/etc/group-"):
            self.assertTrue(braces.fullmatch(path), path)
        self.assertFalse(braces.fullmatch("/etc/shadow"))
        self.assertTrue(
            parity.glob_to_regex("/space{,/bin/*}").fullmatch("/space/bin/x")
        )
        with self.assertRaises(ValueError):
            parity.glob_to_regex("/a/{b")


if __name__ == "__main__":
    unittest.main()
