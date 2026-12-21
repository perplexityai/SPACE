"""Pin the Bazel publish plan to the legacy publisher's repositories and tags.

The legacy publisher (`ci/scripts/run-space-bundle-builds.py`) is the source
of truth. For every feature this drives its own build-command code on a `main`
push, with the registry and BuildKit mocked out, and asserts that the Bazel
publisher (`//bazel:main_ci_image_publish --dry-run`) would push the same
images to the same repositories, under the same single commit tag, for the
same platform. No registry or network is touched.

Arguments are the publisher's own (`--tag-file`, `--image ...`), so the test
plans exactly what `bazel run //bazel:main_ci_image_publish` pushes. Only
`//bazel:main_ci_image_push_plan_test` can supply them and the built images,
so outside Bazel (the repo-wide pytest run) the test skips.
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest import mock

# Not resolved: the runfiles symlink, not the source tree, must win imports.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import publish_main_ci_images as publisher
from verify_oci_image import resolve_runfile

PUBLISH_ARGS = sys.argv[1:]
COMMIT = "0123456789abcdef0123456789abcdef01234567"
ACCOUNT = "333333333333"
LEGACY_SCRIPT = "_main/ci/scripts/run-space-bundle-builds.py"
BUILD_GIT_SHA = "_main/docker/build-git-sha"


def load_legacy() -> ModuleType:
    path = resolve_runfile(LEGACY_SCRIPT)
    spec = importlib.util.spec_from_file_location("legacy_bundle_builds", path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def legacy_main_push_env() -> dict[str, str]:
    """The environment `artifact-ci.yml` gives the legacy publisher on `main`."""
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("BUILDKITE", "SPACE_", "GITHUB_", "GH_", "AWS_"))
    }
    env.update(
        {
            "GITHUB_ACTIONS": "true",
            "GITHUB_EVENT_NAME": "push",
            "GITHUB_SHA": COMMIT,
            "GITHUB_REF": "refs/heads/main",
            "GITHUB_REPOSITORY": "perplexityai/SPACE",
            "SPACE_BUNDLE_PUBLISH": "1",
            "SPACE_BUNDLE_TARGETS": "oss",
            "SPACE_BUNDLE_TARGET_ACCOUNTS": json.dumps({"oss": ACCOUNT}),
        }
    )
    return env


def option_values(command: list[str], option: str) -> list[str]:
    return [command[i + 1] for i, arg in enumerate(command) if arg == option]


class PushPlanTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if "TEST_SRCDIR" not in os.environ:
            raise unittest.SkipTest(
                "requires the Bazel-built images "
                "(run via bazel test //bazel:main_ci_image_push_plan_test)"
            )
        cls.legacy = load_legacy()
        with tempfile.TemporaryDirectory() as tmp:
            plan_out = Path(tmp) / "plan.json"
            with contextlib.redirect_stdout(io.StringIO()):
                code = publisher.main(
                    [
                        *PUBLISH_ARGS,
                        "--dry-run",
                        "--allow-unstamped",
                        "--plan-out",
                        str(plan_out),
                    ]
                )
            if code != 0:
                raise AssertionError("the publisher could not plan the publish")
            cls.plan = {
                item["feature"]: item for item in json.loads(plan_out.read_text())
            }

    def legacy_push(self, feature: str) -> tuple[list[str], list[str], bool, str]:
        """Tags, platforms, push flag and registry of the legacy main-push build."""
        legacy = self.legacy
        with mock.patch.dict(os.environ, legacy_main_push_env(), clear=True):
            builder = legacy.BundleBuilder([feature])
            with (
                mock.patch.object(legacy, "registry_ref_exists", return_value=True),
                mock.patch.object(
                    legacy,
                    "run",
                    side_effect=lambda args, **_: subprocess.CompletedProcess(
                        args, 0, "0\n", ""
                    ),
                ),
                mock.patch.object(
                    builder, "mirrored_base_image_contexts", return_value=[]
                ),
                mock.patch.object(legacy, "run_buildx") as run_buildx,
            ):
                builder.build_space_bundle_image(feature)
            registry = builder.resolve_targets()[0].registry_host
        command = run_buildx.call_args.args[0]
        self.assertEqual(len(builder.resolve_targets()), 1)
        return (
            option_values(command, "--tag"),
            option_values(command, "--platform"),
            run_buildx.call_args.kwargs["push"],
            registry,
        )

    def test_repositories_tags_and_platform_match_the_legacy_publisher(self) -> None:
        # Without features the legacy publisher builds its whole bundle set;
        # a plan missing one of those images would otherwise pass unchecked.
        self.assertEqual(sorted(self.plan), sorted(self.legacy.parse_args([]).features))
        for feature, planned in sorted(self.plan.items()):
            with self.subTest(feature=feature):
                tags, platforms, pushed, registry = self.legacy_push(feature)
                self.assertTrue(pushed)
                self.assertEqual(
                    planned["repository"],
                    self.legacy.BundleBuilder.repository_name_for_feature(feature),
                )
                # The legacy tag is GITHUB_SHA; the Bazel tag is the stamped
                # STABLE_GIT_SHA, the same commit on a clean `main` checkout.
                bazel_ref = publisher.PlannedImage(
                    **{**planned, "tag": COMMIT, "image_dir": "", "push_script": ""}
                ).reference(registry)
                self.assertEqual(tags, [bazel_ref])
                self.assertEqual(platforms, [planned["platform"]])

    def test_every_planned_image_is_single_platform_amd64(self) -> None:
        self.assertTrue(self.plan)
        for feature, planned in self.plan.items():
            with self.subTest(feature=feature):
                self.assertEqual(planned["platform"], "linux/amd64")
                self.assertTrue(planned["digest"].startswith("sha256:"))

    def test_the_tag_is_the_stamped_commit_or_unstamped(self) -> None:
        # //docker:build_git_sha is stamped independently of the tag file.
        stamped = resolve_runfile(BUILD_GIT_SHA).read_text().strip()
        expected = "unstamped" if stamped == "unknown" else stamped
        self.assertTrue(
            expected == "unstamped" or publisher.COMMIT_RE.fullmatch(expected)
        )
        for feature, planned in self.plan.items():
            with self.subTest(feature=feature):
                self.assertEqual(planned["tag"], expected)


if __name__ == "__main__":
    unittest.main(argv=sys.argv[:1])
