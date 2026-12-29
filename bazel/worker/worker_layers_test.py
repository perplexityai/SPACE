"""Unit tests for worker OCI layer helpers."""

from __future__ import annotations

import io
import os
import tarfile
import tempfile
import unittest

import node_identities_layer
import usrmerge_layer


class WorkerLayersTest(unittest.TestCase):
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

                for doc_dir in ("./usr/share/doc/", "./usr/share/doc/iproute2/"):
                    d = tarfile.TarInfo(doc_dir)
                    d.type = tarfile.DIRTYPE
                    d.mode = 0o755
                    tf.addfile(d)
                for doc_name, doc_payload in (
                    ("copyright", b"license text"),
                    ("changelog.Debian.gz", b"changelog"),
                    ("README.gz", b"readme"),
                ):
                    doc = tarfile.TarInfo(f"./usr/share/doc/iproute2/{doc_name}")
                    doc.size = len(doc_payload)
                    tf.addfile(doc, io.BytesIO(doc_payload))
                doc_link = tarfile.TarInfo("./usr/share/doc/iproute2-extra")
                doc_link.type = tarfile.SYMTYPE
                doc_link.linkname = "iproute2"
                tf.addfile(doc_link)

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
                self.assertEqual(
                    [name for name in names if name.startswith("./usr/share/doc")],
                    [
                        "./usr/share/doc",
                        "./usr/share/doc/iproute2",
                        "./usr/share/doc/iproute2/copyright",
                        "./usr/share/doc/iproute2-extra",
                    ],
                )
                self.assertTrue(tf.getmember("./usr/share/doc").isdir())
                self.assertTrue(tf.getmember("./usr/share/doc/iproute2").isdir())
                self.assertEqual(
                    tf.extractfile("./usr/share/doc/iproute2/copyright").read(),
                    b"license text",
                )
                doc_link = tf.getmember("./usr/share/doc/iproute2-extra")
                self.assertTrue(doc_link.issym())
                self.assertEqual(doc_link.linkname, "iproute2")
                self.assertNotIn("./usr/share/man/man8/ip.8.gz", names)
                self.assertEqual(tf.extractfile("./usr/bin/ip").read(), b"elf-bytes")
                self.assertEqual(tf.getmember("./usr/sbin/ip").linkname, "/bin/ip")

    def test_parse_identities(self) -> None:
        sample = '''
SPACE_BUILDCLIENTS_GROUP=space-buildclients
SPACE_GROUP_SPECS="
space-buildclients:990
space-sidecarclients:991
"
SPACE_USER_SPECS="
volmgr:space-volmgr:992:$SPACE_BUILDCLIENTS_GROUP
"
'''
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
