"""Verify Bazel-packaged observability charts render without source-tree writes."""

from __future__ import annotations

import hashlib
import os
import pathlib
import subprocess
import tarfile
import tempfile
import unittest

SIGNALS = ("metrics", "traces", "logs", "grafana")

CHARTS = pathlib.Path("infra/space/observability/charts")


class PackagedObservabilityChartsTest(unittest.TestCase):
    def test_repeatable_archive(self) -> None:
        original = (CHARTS / "metrics.tgz").read_bytes()
        repacked = (CHARTS / "metrics_repack.tgz").read_bytes()
        self.assertEqual(hashlib.sha256(original).digest(), hashlib.sha256(repacked).digest())

    def test_packaged_charts_template_cleanly_with_kind_profile(self) -> None:
        with tempfile.TemporaryDirectory(prefix="space-helm-test-") as tmp:
            helm_home = pathlib.Path(tmp) / "helm"
            env = os.environ.copy()
            env["HELM_CACHE_HOME"] = str(helm_home / "cache")
            env["HELM_CONFIG_HOME"] = str(helm_home / "config")
            env["HELM_DATA_HOME"] = str(helm_home / "data")

            for signal in SIGNALS:
                archive = CHARTS / f"{signal}.tgz"
                self.assertTrue(archive.is_file(), f"missing packaged chart {archive}")

                with tarfile.open(archive, "r:gz") as tf:
                    names = tf.getnames()
                self.assertTrue(
                    any(name.endswith("/charts/common/Chart.yaml") for name in names),
                    f"{archive} does not bundle common (entries: {names[:10]})",
                )

                profile = CHARTS / signal / "profiles" / "kind.yaml"
                self.assertTrue(profile.is_file(), f"missing profile {profile}")

                result = subprocess.run(
                    [
                        "helm",
                        "template",
                        f"space-{signal}",
                        str(archive),
                        "--namespace",
                        f"space-{signal}",
                        "-f",
                        str(profile),
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                    env=env,
                )
                self.assertIn("kind:", result.stdout, f"{signal} rendered empty manifests")

                # Source chart directory must not have untracked charts/ created.
                self.assertFalse(
                    (CHARTS / signal / "charts").exists(),
                    f"source directory {CHARTS / signal / 'charts'} should not exist",
                )
