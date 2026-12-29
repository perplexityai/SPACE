"""Unit tests for the merged-usr pruning rules."""

from __future__ import annotations

import unittest

from usrmerge_lib import is_pruned_path


class IsPrunedPathTest(unittest.TestCase):
    def test_keeps_license_notices(self) -> None:
        for path in (
            "./usr/share/doc/iproute2/copyright",
            "/usr/share/doc/iproute2/copyright",
            "usr/share/doc/iproute2/copyright",
            "./usr/share/doc/runc/NOTICE",
            "./usr/share/doc/containerd/NOTICE.txt",
            "./usr/share/doc/containerd/notice.gz",
        ):
            with self.subTest(path=path):
                self.assertFalse(is_pruned_path(path))

    def test_keeps_doc_directories_and_doc_directory_symlinks(self) -> None:
        for path in ("./usr/share/doc", "./usr/share/doc/", "./usr/share/doc/iproute2/"):
            with self.subTest(path=path):
                self.assertFalse(is_pruned_path(path, is_dir=True))
        self.assertFalse(is_pruned_path("./usr/share/doc/kmod", is_symlink=True))

    def test_prunes_other_docs(self) -> None:
        for path in (
            "./usr/share/doc/README",
            "./usr/share/doc/copyright",
            "./usr/share/doc/iproute2/README.gz",
            "/usr/share/doc/iproute2/README.gz",
            "usr/share/doc/iproute2/README.gz",
            "./usr/share/doc/iproute2/changelog.Debian.gz",
            "./usr/share/doc/iproute2/copyright.gz",
            "./usr/share/doc/NOTICE",
            "./usr/share/doc/containerd/examples/NOTICE",
            "./usr/share/doc/ca-certificates/examples/debian/copyright",
        ):
            with self.subTest(path=path):
                self.assertTrue(is_pruned_path(path))
        self.assertTrue(is_pruned_path("./usr/share/doc/iproute2/examples", is_dir=True))
        self.assertTrue(
            is_pruned_path("./usr/share/doc/dmsetup/changelog.Debian.gz", is_symlink=True)
        )

    def test_exemption_covers_only_the_doc_root(self) -> None:
        self.assertTrue(is_pruned_path("./usr/share/man/man8/copyright"))
        self.assertTrue(is_pruned_path("./usr/share/man", is_dir=True))
        self.assertTrue(is_pruned_path("./usr/share/locale/de", is_symlink=True))
        self.assertFalse(is_pruned_path("./usr/share/documents/README"))


if __name__ == "__main__":
    unittest.main()
