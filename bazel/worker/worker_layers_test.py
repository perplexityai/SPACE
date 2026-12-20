"""Unit tests for worker OCI layer helpers."""

from __future__ import annotations

import io
import os
import tarfile
import tempfile
import unittest

import deb_version
import node_identities_layer
import usrmerge_layer


class WorkerLayersTest(unittest.TestCase):
    def test_debian_versions(self) -> None:
        self.assertTrue(deb_version.satisfies("1:1.0", ">>", "9.0"))
        self.assertTrue(deb_version.satisfies("1.0~rc1", "<<", "1.0"))
        self.assertFalse(deb_version.satisfies("1.0~", ">=", "1.0"))
        self.assertTrue(deb_version.satisfies("1.0-10", ">=", "1.0-2"))
        self.assertFalse(deb_version.satisfies("1.0", "<<", "0:1.00-0"))
        self.assertTrue(deb_version.satisfies("1.0", "<=", "0:1.00-0"))
        self.assertTrue(deb_version.satisfies("1.0", "=", "0:1.00-0"))
        self.assertTrue(deb_version.satisfies("1.0", ">=", "0:1.00-0"))
        self.assertFalse(deb_version.satisfies("1.0", ">>", "0:1.00-0"))
        self.assertTrue(deb_version.satisfies("1.0a", "<=", "1.0+ubuntu1"))
        self.assertFalse(
            deb_version.satisfies("2.39-0ubuntu8.9", ">=", "2.39-0ubuntu8.10")
        )

    def test_rewrite_path_usrmerge(self) -> None:
        self.assertEqual(usrmerge_layer.rewrite_path("./bin/ip"), "./usr/bin/ip")
        self.assertEqual(usrmerge_layer.rewrite_path("./sbin/tc"), "./usr/sbin/tc")
        self.assertEqual(
            usrmerge_layer.rewrite_path("./lib/x86_64-linux-gnu/liblzo2.so.2"),
            "./usr/lib/x86_64-linux-gnu/liblzo2.so.2",
        )
        self.assertEqual(
            usrmerge_layer.rewrite_path("./etc/ssl/certs"),
            "./etc/ssl/certs",
        )
        self.assertEqual(usrmerge_layer.rewrite_path("./bin/"), "./usr/bin")

    def test_normalize_tar_preserves_files_and_rewrites_prefixes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src_tar = os.path.join(tmp, "in.tar")
            dst_tar = os.path.join(tmp, "out.tar")
            with tarfile.open(src_tar, "w") as tf:
                d = tarfile.TarInfo("./bin/")
                d.type = tarfile.DIRTYPE
                d.mode = 0o755
                tf.addfile(d)

                f = tarfile.TarInfo("./bin/ip")
                payload = b"elf-bytes"
                f.size = len(payload)
                f.mode = 0o755
                tf.addfile(f, io.BytesIO(payload))

                s = tarfile.TarInfo("./sbin/ip")
                s.type = tarfile.SYMTYPE
                s.linkname = "/bin/ip"
                tf.addfile(s)

                doc = tarfile.TarInfo("./usr/share/doc/iproute2/copyright")
                doc_payload = b"license text"
                doc.size = len(doc_payload)
                tf.addfile(doc, io.BytesIO(doc_payload))

                man = tarfile.TarInfo("./usr/share/man/man8/ip.8.gz")
                man_payload = b"man page"
                man.size = len(man_payload)
                tf.addfile(man, io.BytesIO(man_payload))

                ca = tarfile.TarInfo("./usr/share/ca-certificates/mozilla/root.crt")
                ca_payload = b"cert"
                ca.size = len(ca_payload)
                tf.addfile(ca, io.BytesIO(ca_payload))

            usrmerge_layer.normalize_tar(src_tar, dst_tar)

            with tarfile.open(dst_tar, "r") as tf:
                names = tf.getnames()
                self.assertIn("./usr/bin", names)
                self.assertIn("./usr/bin/ip", names)
                self.assertIn("./usr/sbin/ip", names)
                self.assertIn("./usr/share/ca-certificates/mozilla/root.crt", names)
                self.assertNotIn("./bin", names)
                self.assertNotIn("./bin/ip", names)
                self.assertNotIn("./usr/share/doc/iproute2/copyright", names)
                self.assertNotIn("./usr/share/man/man8/ip.8.gz", names)
                self.assertEqual(tf.extractfile("./usr/bin/ip").read(), b"elf-bytes")
                self.assertEqual(tf.getmember("./usr/sbin/ip").linkname, "/bin/ip")

    def test_worker_installed_permissions_and_usrmerge_markers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            src = os.path.join(tmp, "in.tar")
            dst = os.path.join(tmp, "out.tar")
            with tarfile.open(src, "w") as archive:
                for name in ("etc/sudoers", "usr/bin/ssh-agent", "usr/bin/ssh"):
                    item = tarfile.TarInfo(name)
                    item.mode = 0o644 if name == "etc/sudoers" else 0o755
                    item.gname = "root"
                    archive.addfile(item)
                marker = tarfile.TarInfo("lib.usr-is-merged")
                marker.type = tarfile.DIRTYPE
                marker.mode = 0o755
                archive.addfile(marker)
            args = ["--input", src, "--output", dst]
            with self.assertRaisesRegex(ValueError, "did not match"):
                usrmerge_layer.main([*args, "--chmod", "/missing=0440"])
            usrmerge_layer.main(
                [
                    *args,
                    "--chmod",
                    "/etc/sudoers=0440",
                    "--chmod",
                    "/usr/bin/ssh-agent=2755",
                    "--chgrp",
                    "/usr/bin/ssh-agent=101",
                ]
            )
            with tarfile.open(dst) as archive:
                self.assertEqual(archive.getmember("./etc/sudoers").mode, 0o440)
                agent = archive.getmember("./usr/bin/ssh-agent")
                self.assertEqual(
                    (agent.mode, agent.uid, agent.gid, agent.gname),
                    (0o2755, 0, 101, ""),
                )
                ssh = archive.getmember("./usr/bin/ssh")
                self.assertEqual((ssh.mode, ssh.gid), (0o755, 0))
                for prefix in ("bin", "lib", "sbin"):
                    path = f"./{prefix}.usr-is-merged"
                    self.assertEqual(archive.getnames().count(path), 1)
                    self.assertTrue(archive.getmember(path).isdir())
                    self.assertEqual(archive.getmember(path).mode, 0o755)

    def test_parse_identities(self) -> None:
        sample = """
SPACE_BUILDCLIENTS_GROUP=space-buildclients
SPACE_GROUP_SPECS="
space-buildclients:990
space-sidecarclients:991
"
SPACE_USER_SPECS="
volmgr:space-volmgr:992:$SPACE_BUILDCLIENTS_GROUP
"
"""
        groups, users = node_identities_layer.parse_node_identities(sample)
        self.assertEqual(
            groups,
            [("space-buildclients", 990), ("space-sidecarclients", 991)],
        )
        self.assertEqual(
            users,
            [("space-volmgr", 992, "space-buildclients")],
        )


if __name__ == "__main__":
    unittest.main()
