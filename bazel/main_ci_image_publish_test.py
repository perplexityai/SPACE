"""Unit tests for the Main CI image publisher."""

from __future__ import annotations

import contextlib
import io
import json
import os
import stat
import sys
import tempfile
import unittest
from pathlib import Path

# Not resolved: the runfiles symlink, not the source tree, must win imports.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import publish_main_ci_images as publisher
from oci_test_images import (
    COMMIT,
    OTHER_COMMIT,
    base_layers,
    make_config,
    write_oci_layout,
)

FAKE_CRANE = """\
#!@PYTHON@
import json, os, sys
state = os.environ["FAKE_REGISTRY"]
with open(os.path.join(state, "calls"), "a") as fh:
    fh.write(" ".join(sys.argv[1:]) + "\\n")
if sys.argv[1] == "digest":
    path = os.path.join(state, "tags", sys.argv[2].replace("/", "_"))
    if os.path.exists(path):
        print(open(path).read())
        sys.exit(0)
    print("MANIFEST_UNKNOWN: manifest unknown", file=sys.stderr)
    sys.exit(1)
sys.exit(2)
"""

FAKE_PUSH = """\
#!/usr/bin/env bash
readonly CRANE="$(rlocation "{crane}")"
set -euo pipefail
[[ "$1" == "--repository" ]]
"@PYTHON@" - "$2" <<'EOF'
import json, os, sys
state = os.environ["FAKE_REGISTRY"]
if os.environ.get("FAKE_PUSH_FAIL"):
    sys.exit(3)
ref = sys.argv[1] + ":" + open("{tag_file}").read().strip()
digest = json.load(open("{index}"))["manifests"][0]["digest"]
with open(os.path.join(state, "tags", ref.replace("/", "_")), "w") as fh:
    fh.write(os.environ.get("FAKE_PUSHED_DIGEST", digest))
open(os.path.join(state, "calls"), "a").write("push " + sys.argv[1] + "\\n")
EOF
"""


class PublisherTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp())
        self.state = self.tmp / "registry"
        self.state.mkdir()
        (self.state / "tags").mkdir()
        self.tag_file = self.tmp / "tag"
        self.tag_file.write_text(COMMIT + "\n")
        crane = self.tmp / "crane"
        crane.write_text(FAKE_CRANE.replace("@PYTHON@", sys.executable))
        crane.chmod(crane.stat().st_mode | stat.S_IEXEC)
        self.images = {}
        self.digests = {}
        for feature in ("api", "ui"):
            layout = self.tmp / feature
            self.digests[feature] = write_oci_layout(
                layout, make_config(env=[f"FEATURE={feature}"]), base_layers()
            )
            push = self.tmp / f"{feature}_push.sh"
            push.write_text(
                FAKE_PUSH.format(
                    crane=crane, index=layout / "index.json", tag_file=self.tag_file
                ).replace("@PYTHON@", sys.executable)
            )
            push.chmod(push.stat().st_mode | stat.S_IEXEC)
            self.images[feature] = f"{feature}=space/{feature}={layout}={push}"
        self.env = {**os.environ, "FAKE_REGISTRY": str(self.state)}

    def publish(self, *extra: str, env: dict | None = None) -> tuple[int, str]:
        args = ["--tag-file", str(self.tag_file)]
        for image in self.images.values():
            args += ["--image", image]
        err = io.StringIO()
        old = dict(os.environ)
        os.environ.update(env or self.env)
        try:
            with (
                contextlib.redirect_stdout(io.StringIO()),
                contextlib.redirect_stderr(err),
            ):
                code = publisher.main(args + list(extra))
        finally:
            os.environ.clear()
            os.environ.update(old)
        return code, err.getvalue()

    def tags(self) -> dict:
        return {
            path.name.replace("_", "/"): path.read_text()
            for path in (self.state / "tags").iterdir()
        }

    def set_tag(self, ref: str, digest: str) -> None:
        (self.state / "tags" / ref.replace("/", "_")).write_text(digest)

    def calls(self) -> list[str]:
        path = self.state / "calls"
        return path.read_text().splitlines() if path.exists() else []

    def test_dry_run_plans_without_a_registry(self) -> None:
        plan_out = self.tmp / "plan.json"

        code, err = self.publish("--dry-run", "--plan-out", str(plan_out))

        self.assertEqual(code, 0, err)
        self.assertEqual(self.calls(), [])
        self.assertEqual(
            json.loads(plan_out.read_text()),
            [
                {
                    "feature": f,
                    "repository": f"space/{f}",
                    "tag": COMMIT,
                    "digest": self.digests[f],
                    "platform": "linux/amd64",
                }
                for f in ("api", "ui")
            ],
        )

    def test_publish_pushes_the_commit_tag_and_verifies_it(self) -> None:
        code, err = self.publish(
            "--registry", "registry.example", "--expect-sha", COMMIT
        )

        self.assertEqual(code, 0, err)
        self.assertEqual(
            self.tags(),
            {
                f"registry.example/space/{f}:{COMMIT}": self.digests[f]
                for f in ("api", "ui")
            },
        )

    def test_rerun_skips_published_images(self) -> None:
        self.publish("--registry", "registry.example", "--expect-sha", COMMIT)
        (self.state / "calls").unlink()

        code, err = self.publish(
            "--registry", "registry.example", "--expect-sha", COMMIT
        )

        self.assertEqual(code, 0, err)
        self.assertFalse([call for call in self.calls() if call.startswith("push")])

    def test_a_tag_naming_another_digest_fails(self) -> None:
        self.set_tag(f"registry.example/space/api:{COMMIT}", "sha256:" + "f" * 64)

        code, err = self.publish(
            "--registry", "registry.example", "--expect-sha", COMMIT
        )

        self.assertEqual(code, 1)
        self.assertIn("tags are immutable", err)

    def test_a_push_that_lands_another_digest_fails(self) -> None:
        env = {**self.env, "FAKE_PUSHED_DIGEST": "sha256:" + "e" * 64}

        code, err = self.publish(
            "--registry", "registry.example", "--expect-sha", COMMIT, env=env
        )

        self.assertEqual(code, 1)
        self.assertIn("after the push", err)

    def test_a_failed_push_fails(self) -> None:
        env = {**self.env, "FAKE_PUSH_FAIL": "1"}

        code, err = self.publish(
            "--registry", "registry.example", "--expect-sha", COMMIT, env=env
        )

        self.assertEqual(code, 1)
        self.assertIn("push failed", err)

    def test_refuses_unstamped_dirty_or_mismatched_tags(self) -> None:
        for tag, expect in (
            ("unstamped", COMMIT),
            (COMMIT + "-dirty", COMMIT),
            (COMMIT, OTHER_COMMIT),
        ):
            with self.subTest(tag=tag):
                self.tag_file.write_text(tag + "\n")
                code, _ = self.publish(
                    "--registry", "registry.example", "--expect-sha", expect
                )
                self.assertEqual(code, 1)
                self.assertEqual(self.calls(), [])

    def test_publishing_requires_registry_and_expected_commit(self) -> None:
        self.assertEqual(self.publish("--registry", "registry.example")[0], 1)
        self.assertEqual(self.publish("--expect-sha", COMMIT)[0], 1)
        self.assertEqual(self.publish("--allow-unstamped")[0], 1)
        self.assertEqual(self.calls(), [])

    def test_refuses_non_amd64_images(self) -> None:
        layout = self.tmp / "arm"
        write_oci_layout(layout, make_config(arch="arm64"), base_layers())
        self.images = {"api": f"api=space/api={layout}={self.tmp / 'api_push.sh'}"}

        code, err = self.publish("--dry-run")

        self.assertEqual(code, 1)
        self.assertIn("linux/arm64", err)


if __name__ == "__main__":
    unittest.main()
