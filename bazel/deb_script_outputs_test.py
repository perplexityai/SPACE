"""Unit tests for deb_script_outputs.

Only what the action's own base self-check cannot cover: what the config must
cover (packages and activated triggers), the heredoc rules, trigger interest
lines, that outputs never replace a path, and that the self-check fails. Every
action checks ld-cache's format and order, and ca-rehash's links, bundle and
subject hashes, against its base.
"""

from __future__ import annotations

import tarfile
import tempfile
import unittest
from pathlib import Path

import deb_script_outputs
from oci_test_images import _layer, _member, make_config, write_oci_layout

DIR = tarfile.DIRTYPE
POSTINST = b"""write() {
\tcat > /etc/foo.conf <<-EOF
\t[foo]
\tEOF
}
cat >/etc/raw <<'END'
$HOME `x`
END
cat > /etc/expanded <<EOF
$HOME
EOF
  cat <<END > /etc/modules
# modules
END
"""
CONFIG = """packages:
  foo:
    outputs:
      - extract-postinst-heredoc: {path: /etc/foo.conf}
      - extract-postinst-heredoc: {path: /etc/raw, mode: "0600"}
      - extract-postinst-heredoc: {path: /etc/modules}
      - make-dir: {path: /etc/foo.d, mode: "0700"}
      - write-file: {path: /etc/foo.d/empty, content: ""}
      - symlink: {path: /etc/foo.d/link, target: ../foo.conf}
      - trigger-interests: {}
  libbar:
    outputs: [{trigger-interests: {}}]
  unused:
    no_image_effect: not in this image
triggers:
  act: {no_image_effect: x}
  /usr/share/watched: {left_open: x}
"""


class DebScriptOutputsTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.debs = self.root / "debs.tar"
        info = "var/lib/dpkg/info/"
        self.debs.write_bytes(
            _layer(
                [
                    _member(info + "foo.list", data=b"/.\n"),
                    _member(info + "foo.postinst", mode=0o755, data=POSTINST),
                    _member(info + "foo.triggers", data=b"interest-noawait shared\n"),
                    _member(info + "libbar:amd64.list", data=b"/.\n"),
                    _member(
                        info + "libbar:amd64.triggers",
                        data=b"interest new\nactivate-noawait act\n",
                    ),
                    _member(info + "plain.list", data=b"/.\n/usr/share/watched/x\n"),
                    _member("etc/existing", data=b"x"),
                ]
            )
        )

    def tearDown(self):
        self._tmp.cleanup()

    def _build(self, config=CONFIG, *, ca_bundle=None):
        base = self.root / "base"
        status = b"Package: ca-certificates\nStatus: install ok installed\n"
        ca = [
            _member("etc/ca-certificates.conf", data=b"# none enabled\n"),
            _member("etc/ssl/certs", kind=DIR, mode=0o755),
            _member("etc/ssl/certs/ca-certificates.crt", data=ca_bundle or b""),
        ]
        layer = [
            _member("etc", kind=DIR, mode=0o755),
            *(ca if ca_bundle is not None else []),
            _member(
                "var/lib/dpkg/status", data=status if ca_bundle is not None else b""
            ),
            _member("var/lib/dpkg/triggers", kind=DIR, mode=0o755),
            _member("var/lib/dpkg/triggers/shared", data=b"other\n"),
            _member("var/lib/dpkg/triggers/File", data=b"/usr/share/watched w\n"),
        ]
        write_oci_layout(base, make_config(), [_layer(layer)])
        (self.root / "c.yaml").write_text(config)
        out = self.root / "out.tar"
        args = ["--base-oci-dir", str(base), "--layer", str(self.debs)]
        deb_script_outputs.main(
            args + ["--config", str(self.root / "c.yaml"), "--out", str(out)]
        )
        with tarfile.open(out) as tf:
            return {m.name: tf.extractfile(m).read() if m.isfile() else m for m in tf}

    def _fails(self, message: str, config=CONFIG, **kwargs):
        with self.assertRaises(SystemExit) as err:
            self._build(config, **kwargs)
        self.assertIn(message, str(err.exception))

    def test_outputs(self):
        out = self._build()
        self.assertEqual(out["etc/foo.conf"], b"[foo]\n")
        self.assertEqual(out["etc/raw"], b"$HOME `x`\n")
        self.assertEqual(out["etc/modules"], b"# modules\n")
        self.assertEqual(out["etc/foo.d"].mode, 0o700)
        self.assertEqual(out["etc/foo.d/empty"], b"")
        self.assertEqual(out["etc/foo.d/link"].linkname, "../foo.conf")
        # Appended to the base's file; Multi-Arch: same names keep the arch.
        self.assertEqual(out["var/lib/dpkg/triggers/shared"], b"other\nfoo/noawait\n")
        self.assertEqual(out["var/lib/dpkg/triggers/new"], b"libbar:amd64\n")

    def test_every_script_and_interest_is_covered(self):
        self._fails("foo: maintainer scripts not covered", CONFIG.replace("foo:", "x:"))
        self._fails(
            "libbar: interest triggers need", CONFIG.replace("[{trigger-in", "[{x")
        )
        self._fails(
            "plain: has no maintainer scripts",
            CONFIG.replace("  unused:", "  plain: {left_open: x}\n  unused:"),
        )

    def test_every_entry_says_what_it_covers(self):
        self._fails(
            "plain: needs outputs",
            CONFIG.replace("  unused:", "  plain: {outputs: []}\n  unused:"),
        )
        self._fails(
            "plain: needs outputs",
            CONFIG.replace("  unused:", '  plain: {left_open: " "}\n  unused:'),
        )

    def test_modes_must_be_quoted_octal(self):
        self._fails(
            "mode 448 must be a quoted", CONFIG.replace('mode: "0700"', "mode: 0700")
        )

    def test_every_activated_trigger_is_covered(self):
        self._fails("trigger act: activated", CONFIG.replace("  act:", "  x:"))
        self._fails("trigger /usr/share/watched:", CONFIG.replace("/watched:", "/x:"))

    def test_heredoc_without_expansion(self):
        self._fails(
            "needs shell expansion", CONFIG.replace("/etc/raw", "/etc/expanded")
        )
        self._fails("found 0", CONFIG.replace("/etc/raw", "/etc/missing"))

    def test_never_replaces(self):
        self._fails(
            "already exists", CONFIG.replace("/etc/foo.d/empty", "/etc/existing")
        )
        self._fails("parent is not a directory", CONFIG.replace("/etc/foo.d,", "/x/y,"))

    def test_base_self_check(self):
        self._build(ca_bundle=b"")
        self._fails("does not reproduce the base's /etc/ssl/certs", ca_bundle=b"x")


if __name__ == "__main__":
    unittest.main()
