#!/usr/bin/env python3
"""The sandbox-manager chart's abandoned-restore cleanup switch.

The cleanup deletes node-local rows, so it ships off and is turned on by
values alone; the behavior is covered in `cache_cleanup/tests.rs`. These cases
pin that the chart renders it off unless a values file says otherwise,
including through the cluster chart, and that a non-boolean is refused rather
than reaching sandbox-manager, which reads an unrecognized value as off.
"""

from __future__ import annotations

import subprocess
import unittest

from kind_chart_render import REPO_ROOT, SANDBOX_MANAGER_CHART, render

RELEASE = "space"
ENV = "SPACE_SBXMGR_ABANDONED_RESTORE_CLEANUP"
CLUSTER_CHART = REPO_ROOT / "infra/space/cluster/chart"


def switch(manifests: list[dict]) -> list[str]:
    """The variable's value on every sandbox-manager container rendered."""
    return [
        env["value"]
        for manifest in manifests
        if manifest.get("kind") == "DaemonSet"
        for container in manifest["spec"]["template"]["spec"]["containers"]
        if container["name"] == "sandbox-manager"
        for env in container.get("env", [])
        if env["name"] == ENV
    ]


class AbandonedRestoreCleanupChartTests(unittest.TestCase):
    def test_it_renders_off_by_default_and_on_by_values(self) -> None:
        self.assertEqual(switch(render(SANDBOX_MANAGER_CHART, RELEASE)), ["false"])
        self.assertEqual(
            switch(
                render(
                    SANDBOX_MANAGER_CHART,
                    RELEASE,
                    "--set",
                    "abandonedRestoreCleanup.enabled=true",
                )
            ),
            ["true"],
        )

    def test_the_cluster_chart_inherits_it_off(self) -> None:
        manifests = render(
            CLUSTER_CHART,
            RELEASE,
            "-f",
            str(REPO_ROOT / "infra/space/cluster/values.example.yaml"),
        )
        self.assertEqual(switch(manifests), ["false"])

    def test_a_non_boolean_is_refused(self) -> None:
        for shape, args in (
            ("a string", ("--set-string", "abandonedRestoreCleanup.enabled=true")),
            ("a number", ("--set", "abandonedRestoreCleanup.enabled=1")),
        ):
            with self.subTest(shape=shape):
                with self.assertRaises(subprocess.CalledProcessError) as refused:
                    render(SANDBOX_MANAGER_CHART, RELEASE, *args)
                self.assertIn(
                    "abandonedRestoreCleanup.enabled must be a boolean",
                    refused.exception.stderr,
                )


if __name__ == "__main__":
    unittest.main()
