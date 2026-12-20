"""Unit tests for oci_account_layer."""

from __future__ import annotations

import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path

import oci_account_layer as accounts
from oci_test_images import _layer, _member, make_config, write_oci_layout

PASSWD = b"root:x:0:0:root:/root:/bin/bash\nnobody:x:65534:65534:nobody:/nonexistent:/usr/sbin/nologin\n"
GROUP = b"root:x:0:\nshadow:x:42:\nusers:x:100:\nnogroup:x:65534:\n"
SHADOW = b"root:*:20000:0:99999:7:::\nnobody:*:20000:0:99999:7:::\n"
GSHADOW = b"root:*::\nshadow:*::\nusers:*::\nnogroup:*::\n"


def _base(root: Path, *extra_layers: bytes) -> Path:
    layer = _layer(
        [
            _member("etc", kind=tarfile.DIRTYPE, mode=0o755),
            _member("etc/passwd", data=b"stale\n"),
            _member("etc/skel", kind=tarfile.DIRTYPE, mode=0o755),
            _member("etc/skel/.bashrc", data=b"# bashrc\n"),
            _member("etc/skel/.profile", data=b"# profile\n"),
            _member("etc/skel/.obsolete", data=b"gone\n"),
        ]
    )
    accounts_layer = _layer(
        [
            _member("./etc/passwd", data=PASSWD),
            _member("./etc/group", data=GROUP),
            _member("./etc/shadow", mode=0o640, gid=42, data=SHADOW),
            _member("./etc/gshadow", mode=0o640, gid=42, data=GSHADOW),
            # A base whiteout; the shared OCI reader must drop .obsolete from the skel.
            _member("etc/skel/.wh..obsolete", data=b""),
        ]
    )
    oci = root / "base"
    write_oci_layout(oci, make_config(), [layer, accounts_layer, *extra_layers])
    return oci


def _members(tar: Path) -> list[tuple[str, str, int, int, bytes | None]]:
    out = []
    with tarfile.open(tar) as tf:
        for m in tf.getmembers():
            data = tf.extractfile(m).read() if m.isfile() else None
            out.append((m.name, f"{m.mode:04o}", m.uid, m.gid, data))
    return out


class OciAccountLayerTest(unittest.TestCase):
    def test_service_account_layer_matches_groupadd_useradd(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "layer.tar"
            accounts.build_layer(
                _base(Path(tmp)),
                out,
                [accounts.Group("space-api", 952)],
                [accounts.User("space-api", 952, "space-api", "/space", "/bin/sh")],
                [accounts.Home("/space", 0o755, 952, 952)],
                shadow=True,
            )
            self.assertEqual(
                _members(out),
                [
                    (
                        "etc/passwd",
                        "0644",
                        0,
                        0,
                        PASSWD + b"space-api:x:952:952::/space:/bin/sh\n",
                    ),
                    ("etc/group", "0644", 0, 0, GROUP + b"space-api:x:952:\n"),
                    # useradd's last-change day is the build day; the layer leaves it empty.
                    ("etc/shadow", "0640", 0, 42, SHADOW + b"space-api:!:::::::\n"),
                    ("etc/gshadow", "0640", 0, 42, GSHADOW + b"space-api:!::\n"),
                    ("space", "0755", 952, 952, None),
                    ("space/.bashrc", "0644", 952, 952, b"# bashrc\n"),
                    ("space/.profile", "0644", 952, 952, b"# profile\n"),
                ],
            )

    def test_cli_and_home_mode(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "layer.tar"
            subprocess.run(
                [
                    sys.executable,
                    accounts.__file__,
                    "--base-oci-dir",
                    str(_base(Path(tmp))),
                    "--out",
                    str(out),
                    "--group",
                    "space-rollout-mng:955",
                    "--user",
                    "space-rollout-mng:955:space-rollout-mng:/space:/bin/sh",
                    "--home",
                    "/space:0700:955:955",
                    "--shadow",
                ],
                check=True,
            )
            members = {m[0]: m for m in _members(out)}
            self.assertEqual(members["space"], ("space", "0700", 955, 955, None))
            self.assertTrue(
                members["etc/passwd"][4].endswith(
                    b"space-rollout-mng:x:955:955::/space:/bin/sh\n"
                )
            )

    def test_without_shadow_or_home_writes_only_passwd_and_group(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "layer.tar"
            accounts.build_layer(
                _base(Path(tmp)),
                out,
                [accounts.Group("users", 100), accounts.Group("space-a", 950)],
                [
                    accounts.User(
                        "nobody", 65534, "nogroup", "/nonexistent", "/usr/sbin/nologin"
                    ),
                    accounts.User(
                        "space-a", 950, "users", "/nonexistent", "/usr/sbin/nologin"
                    ),
                ],
                [],
                shadow=False,
            )
            self.assertEqual(
                _members(out),
                [
                    (
                        "etc/passwd",
                        "0644",
                        0,
                        0,
                        PASSWD + b"space-a:x:950:100::/nonexistent:/usr/sbin/nologin\n",
                    ),
                    ("etc/group", "0644", 0, 0, GROUP + b"space-a:x:950:\n"),
                ],
            )

    def test_conflicting_ids_and_unknown_groups_fail(self) -> None:
        base = {"passwd": PASSWD.decode(), "group": GROUP.decode()}
        with self.assertRaisesRegex(
            ValueError, "Group users already exists with GID 100 != 101"
        ):
            accounts.merge_accounts(
                base, [accounts.Group("users", 101)], [], shadow=False
            )
        with self.assertRaisesRegex(ValueError, "User nobody already exists"):
            accounts.merge_accounts(
                base,
                [],
                [accounts.User("nobody", 1, "users", "/", "/bin/sh")],
                shadow=False,
            )
        with self.assertRaisesRegex(ValueError, "Primary group missing"):
            accounts.merge_accounts(
                base,
                [],
                [accounts.User("a", 1, "missing", "/", "/bin/sh")],
                shadow=False,
            )

    def test_missing_shadow_file_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            oci = Path(tmp) / "base"
            write_oci_layout(
                oci,
                make_config(),
                [
                    _layer(
                        [
                            _member("etc/passwd", data=PASSWD),
                            _member("etc/group", data=GROUP),
                        ]
                    )
                ],
            )
            with self.assertRaisesRegex(RuntimeError, "/etc/gshadow, /etc/shadow"):
                accounts.build_layer(
                    oci, Path(tmp) / "out.tar", [], [], [], shadow=True
                )


if __name__ == "__main__":
    unittest.main()
