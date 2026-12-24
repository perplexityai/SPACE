#!/usr/bin/env python3
"""The Kind charts render the guarded cluster policy write settings.

The senders' charts render `SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES` from
`emitGuardedClusterPolicyWrites`, and the Managers' charts render
`SPACE_REQUIRE_GUARDED_CLUSTER_POLICY_WRITES` from
`requireGuardedClusterPolicyWrites`, both `false` by default. Each chart
renders only its own setting.
"""

from __future__ import annotations

import unittest

from kind_chart_render import KIND_DIR, render

RELEASE = "space"
EMIT = "SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES"
REQUIRE = "SPACE_REQUIRE_GUARDED_CLUSTER_POLICY_WRITES"

CHARTS = {
    "space-api-local": (EMIT, "emitGuardedClusterPolicyWrites"),
    "space-cluster-controller-local": (EMIT, "emitGuardedClusterPolicyWrites"),
    "space-internal-api-local": (EMIT, "emitGuardedClusterPolicyWrites"),
    "space-sandbox-manager-local": (REQUIRE, "requireGuardedClusterPolicyWrites"),
    "space-template-manager-local": (REQUIRE, "requireGuardedClusterPolicyWrites"),
}
NEITHER = ("space-node-api-local", "space-node-ctl-local")


def rendered_values(chart: str, setting: str, *extra: str) -> list[str]:
    """Every value `setting` renders with across the chart's containers."""
    chart_dir = KIND_DIR / "charts" / chart
    args = list(extra)
    kind_values = chart_dir / "values-kind.yaml"
    if kind_values.exists():
        args = ["-f", str(kind_values), *args]
    values = []
    for document in render(chart_dir, RELEASE, *args):
        if document.get("kind") not in ("Deployment", "DaemonSet", "StatefulSet"):
            continue
        for container in document["spec"]["template"]["spec"]["containers"]:
            for entry in container.get("env") or []:
                if entry["name"] == setting:
                    values.append(entry["value"])
    return values


class GuardedPolicyWritesChartTests(unittest.TestCase):
    def test_each_chart_renders_its_setting_off_by_default(self) -> None:
        for chart, (setting, _) in CHARTS.items():
            with self.subTest(chart=chart):
                values = rendered_values(chart, setting)
                self.assertTrue(values, f"{chart} renders no {setting}")
                self.assertEqual(set(values), {"false"})

    def test_the_value_turns_the_setting_on(self) -> None:
        for chart, (setting, key) in CHARTS.items():
            with self.subTest(chart=chart):
                values = rendered_values(chart, setting, "--set", f"{key}=true")
                self.assertTrue(values, f"{chart} renders no {setting}")
                self.assertEqual(set(values), {"true"})

    def test_a_chart_renders_only_its_own_setting(self) -> None:
        for chart, (setting, _) in CHARTS.items():
            other = REQUIRE if setting == EMIT else EMIT
            with self.subTest(chart=chart):
                self.assertEqual(rendered_values(chart, other), [])
        for chart in NEITHER:
            for setting in (EMIT, REQUIRE):
                with self.subTest(chart=chart, setting=setting):
                    self.assertEqual(rendered_values(chart, setting), [])


if __name__ == "__main__":
    unittest.main()
