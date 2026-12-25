"""Contracts of the forward rules label scenario the bench cannot exercise.

A passing bench shows the label following node-ctl's settings and inputs. It
cannot show that settings an earlier run left are refused before any write,
that the restore is armed before the first write and runs when the body
fails, that a label on the wrong Node, a label that never comes or never
goes, a label owned by another field manager, or a rule-free Pod requiring
the label each fail the run, or that the adapter refuses keys and values the
scenario has no use for.
"""

from __future__ import annotations

import json
import unittest
from typing import Any, cast
from unittest import mock

from space_smoke import forward_rules_label as frl
from space_smoke.adapters import (
    KindConfig,
    KindHarness,
    _check_forward_rules_label_env,
    _node_ctl_poll_interval_seconds,
)
from space_smoke.forward_rules_label import (
    ASSUME_HOOK_ENV,
    CHART_SETTINGS,
    FIELD_MANAGER,
    LABEL,
    PUBLISH_ENV,
    SHIM_PATH_ENV,
    SMOKE_SHIM_LINK,
    ForwardRulesLabelAssertions,
)
from space_smoke.runtime import CommandResult, InvariantViolation, ResourceScope, SmokeConfigurationError

W1, W2, CP = "space-local-worker", "space-local-worker2", "space-local-control-plane"
SID = "01a0b0c9-b8a3-7473-9c12-3821a701bc28"


class _Clock:
    def __init__(self) -> None:
        self.now = 1_000.0

    def monotonic(self) -> float:
        return self.now


class _Fixture:
    def __init__(self, clock: _Clock) -> None:
        self.clock = clock
        self.records: dict[str, object] = {}
        self.waits = 0

    def verify(self, condition: bool, message: str, *, failure_evidence=None, **_evidence: object) -> None:
        if not condition:
            raise InvariantViolation(message)

    def record(self, name: str, value: object) -> None:
        self.records[name] = value

    def wait(self, seconds: float, *, reason: str | None = None) -> None:
        self.waits += 1
        self.clock.now += max(seconds, 0.5)


class _Control:
    def __init__(self, clock: _Clock) -> None:
        self.clock = clock
        self.env: dict[str, str | None] = dict(CHART_SETTINGS)
        self.labels: dict[str, str | None] = {W1: None, W2: None, CP: None}
        self.managers: list[str] = [FIELD_MANAGER]
        self.links: set[str] = set()
        self.calls: list[str] = []
        self.label_at: dict[str, list[tuple[float, str | None]]] = {}
        self.fail_set = False
        self.affinity: list[dict[str, Any]] = [{"pod_name": "p", "required_terms": []}]

    def acquire_node_ctl_mutation(self):
        self.calls.append("acquire")
        return lambda: self.calls.append("release")

    def forward_rules_label_env(self) -> dict[str, str | None]:
        return dict(self.env)

    def set_forward_rules_label_env(self, values) -> None:
        self.calls.append(f"set:{sorted(values.items(), key=lambda item: item[0])}")
        if self.fail_set:
            raise RuntimeError("rollout stuck")
        self.env.update(values)

    def running_forward_rules_label_env(self, node_name: str) -> dict[str, str | None]:
        return dict(self.env)

    def node_ctl_poll_interval_seconds(self) -> int:
        return 60

    def link_smoke_shim(self, node_name: str, *, present: bool) -> None:
        self.calls.append(f"link:{node_name}:{present}")
        (self.links.add if present else self.links.discard)(node_name)

    def label_field_managers(self, node_name: str, key: str) -> list[str]:
        return list(self.managers)

    def kube_node_names(self) -> list[str]:
        return sorted(self.labels)

    def node_label(self, node_name: str, key: str) -> str | None:
        assert key == LABEL
        # A scheduled change applies once the clock reaches it.
        for at, value in self.label_at.get(node_name, []):
            if self.clock.now >= at:
                self.labels[node_name] = value
        if self.labels[node_name] is None and "label-gone" not in self.calls and node_name in self.label_at:
            self.calls.append("label-gone")
        return self.labels[node_name]

    def sandbox_pool_nodes(self) -> list[str]:
        return [W2, W1]

    def sandbox_pod_node_affinity(self, sandbox_id: str) -> list[dict[str, Any]]:
        return self.affinity

    def node_ctl_log(self, node_name: str, *, since_time: str) -> str:
        return ""


class _ClockedCase(unittest.TestCase):
    """Runs each test with the module's monotonic clock on one fake clock."""

    def setUp(self) -> None:
        self.clock = _Clock()
        patcher = mock.patch.object(frl.time, "monotonic", self.clock.monotonic)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _assertions(self, control: _Control | None = None):
        return _assertions(control or _Control(self.clock))


def _assertions(control: _Control):
    clock = control.clock
    fixture = _Fixture(clock)
    scope = ResourceScope()
    label = ForwardRulesLabelAssertions(cast(Any, fixture), cast(Any, control), scope)
    return fixture, label, scope, control


class Settings(_ClockedCase):
    def test_settings_an_earlier_run_left_are_refused_before_any_write(self) -> None:
        for key, value in ((PUBLISH_ENV, "true"), (SHIM_PATH_ENV, SMOKE_SHIM_LINK), (ASSUME_HOOK_ENV, W1)):
            control = _Control(self.clock)
            control.env[key] = value
            _, label, scope, control = self._assertions(control)
            with self.assertRaisesRegex(InvariantViolation, "not the chart's"):
                label.take_settings()
            self.assertFalse(any(call.startswith("set:") for call in control.calls))
            scope.close()
            self.assertFalse(any(call.startswith("set:") for call in control.calls))
            self.assertEqual(control.calls[-1], "release")

    def test_the_restore_is_armed_before_the_first_write_and_runs_on_scope_close(self) -> None:
        _, label, scope, control = self._assertions()
        label.take_settings()
        control.fail_set = True
        with self.assertRaises(RuntimeError):
            label.apply({PUBLISH_ENV: "true"}, workers=(W1, W2))
        control.fail_set = False
        control.env[PUBLISH_ENV] = "true"
        self.assertFalse(scope.close())
        self.assertEqual(control.env, dict(CHART_SETTINGS))
        self.assertEqual(control.calls[-1], "release")

    def test_a_failed_body_restores_the_settings_and_removes_the_links(self) -> None:
        _, label, scope, control = self._assertions()
        with self.assertRaisesRegex(InvariantViolation, "boom"):
            with label.scoped_settings():
                label.take_settings()
                label.link_shim(W1, present=True)
                label.apply({PUBLISH_ENV: "true", SHIM_PATH_ENV: SMOKE_SHIM_LINK, ASSUME_HOOK_ENV: W1}, workers=(W1,))
                raise InvariantViolation("boom")
        self.assertEqual(control.env, dict(CHART_SETTINGS))
        self.assertEqual(control.links, set())
        self.assertEqual(control.calls[-1], "release")
        calls_before = list(control.calls)
        self.assertFalse(scope.close())
        self.assertEqual(control.calls, calls_before)

    def test_a_failed_body_waits_for_a_seen_label_to_go_before_releasing_the_lease(self) -> None:
        fixture, label, _, control = self._assertions()
        with self.assertRaisesRegex(InvariantViolation, "boom"):
            with label.scoped_settings():
                label.take_settings()
                label.apply({PUBLISH_ENV: "true", ASSUME_HOOK_ENV: W1}, workers=(W1,))
                control.labels[W1] = "true"
                label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")
                control.label_at[W1] = [(control.clock.now + 30, None)]
                raise InvariantViolation("boom")
        after = fixture.records[f"label_after_restore_{W1}"]
        self.assertEqual(cast(dict, after)["value"], None)
        self.assertGreaterEqual(cast(dict, after)["seconds"], 30)
        self.assertEqual(control.calls[-1], "release")
        self.assertLess(control.calls.index("label-gone"), control.calls.index("release"))

    def test_a_label_that_stays_after_a_failed_body_is_recorded_not_raised(self) -> None:
        fixture, label, _, control = self._assertions()
        with self.assertRaisesRegex(InvariantViolation, "boom"):
            with label.scoped_settings():
                label.take_settings()
                label.apply({PUBLISH_ENV: "true", ASSUME_HOOK_ENV: W1}, workers=(W1,))
                control.labels[W1] = "true"
                label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")
                raise InvariantViolation("boom")
        after = cast(dict, fixture.records[f"label_after_restore_{W1}"])
        self.assertEqual(after["value"], "true")
        self.assertGreaterEqual(after["seconds"], label.stale_seconds + frl.SLACK_SECONDS)
        self.assertEqual(control.calls[-1], "release")

    def test_a_failed_body_with_nothing_labeled_restores_without_waiting(self) -> None:
        fixture, label, _, control = self._assertions()
        with self.assertRaisesRegex(InvariantViolation, "boom"):
            with label.scoped_settings():
                label.take_settings()
                label.apply({PUBLISH_ENV: "true"}, workers=(W1,))
                raise InvariantViolation("boom")
        self.assertEqual(fixture.waits, 0)
        self.assertFalse(any(name.startswith("label_after_restore") for name in fixture.records))

    def test_a_label_that_stays_after_the_restore_fails_the_passing_path(self) -> None:
        _, label, _, control = self._assertions()
        label.take_settings()
        label.apply({PUBLISH_ENV: "true", ASSUME_HOOK_ENV: W1}, workers=(W1,))
        control.labels[W1] = "true"
        label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")
        with self.assertRaisesRegex(InvariantViolation, "stayed on the worker"):
            label.restore_standing()
        self.assertNotIn("release", control.calls)

    def test_a_failed_restore_is_noted_and_left_armed(self) -> None:
        _, label, scope, control = self._assertions()
        with self.assertRaises(InvariantViolation) as raised:
            with label.scoped_settings():
                label.take_settings()
                label.apply({PUBLISH_ENV: "true"}, workers=(W1,))
                control.fail_set = True
                raise InvariantViolation("boom")
        self.assertIn("also failed", " ".join(getattr(raised.exception, "__notes__", [])))
        self.assertNotIn("release", control.calls)
        control.fail_set = False
        self.assertFalse(scope.close())
        self.assertEqual(control.env, dict(CHART_SETTINGS))
        self.assertEqual(control.calls[-1], "release")

    def test_a_restore_that_keeps_failing_never_releases_the_lease(self) -> None:
        _, label, scope, control = self._assertions()
        with self.assertRaises(InvariantViolation):
            with label.scoped_settings():
                label.take_settings()
                label.link_shim(W1, present=True)
                label.apply({PUBLISH_ENV: "true"}, workers=(W1,))
                control.fail_set = True
                raise InvariantViolation("boom")
        self.assertTrue(scope.close())
        self.assertNotIn("release", control.calls)

    def test_the_backstop_finishes_a_passing_restore_whose_label_stayed_and_releases_last(self) -> None:
        fixture, label, scope, control = self._assertions()
        label.take_settings()
        label.link_shim(W1, present=True)
        label.apply({PUBLISH_ENV: "true", ASSUME_HOOK_ENV: W1}, workers=(W1,))
        control.labels[W1] = "true"
        label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")
        with self.assertRaisesRegex(InvariantViolation, "stayed on the worker"):
            label.restore_standing()
        self.assertEqual(control.links, {W1})
        sets = sum(call.startswith("set:") for call in control.calls)
        started = control.clock.now
        self.assertFalse(scope.close())
        after = cast(dict, fixture.records[f"label_after_restore_{W1}"])
        self.assertEqual(after["value"], "true")
        self.assertLessEqual(control.clock.now - started, frl.BACKSTOP_LABEL_SECONDS + frl.POLL_SECONDS)
        self.assertEqual(sum(call.startswith("set:") for call in control.calls), sets)
        self.assertEqual(control.links, set())
        self.assertEqual(control.calls[-2:], [f"link:{W1}:False", "release"])

    def test_a_label_that_stays_after_a_failed_body_is_noted_on_its_error_and_the_lease_released(self) -> None:
        _, label, scope, control = self._assertions()
        with self.assertRaisesRegex(InvariantViolation, "boom") as raised:
            with label.scoped_settings():
                label.take_settings()
                label.apply({PUBLISH_ENV: "true", ASSUME_HOOK_ENV: W1}, workers=(W1,))
                control.labels[W1] = "true"
                label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")
                raise InvariantViolation("boom")
        self.assertIn(f"stayed on {W1}", " ".join(getattr(raised.exception, "__notes__", [])))
        self.assertEqual(control.calls[-1], "release")
        calls_before = list(control.calls)
        self.assertFalse(scope.close())
        self.assertEqual(control.calls, calls_before)

    def test_a_release_that_fails_once_is_retried_by_the_backstop(self) -> None:
        _, label, scope, control = self._assertions()
        failures = [RuntimeError("lease update failed")]

        def release() -> None:
            if failures:
                raise failures.pop()
            control.calls.append("release")

        control.acquire_node_ctl_mutation = lambda: release  # type: ignore[method-assign]
        label.take_settings()
        label.apply({PUBLISH_ENV: "true"}, workers=(W1,))
        with self.assertRaisesRegex(RuntimeError, "lease update failed"):
            label.restore_standing()
        self.assertNotIn("release", control.calls)
        self.assertFalse(scope.close())
        self.assertEqual(control.calls.count("release"), 1)

    def test_a_label_seen_on_another_node_is_waited_on_by_the_restore(self) -> None:
        for check in ("label_only_on", "no_label_for"):
            with self.subTest(check):
                fixture, label, _, control = self._assertions()
                with self.assertRaises(InvariantViolation):
                    with label.scoped_settings():
                        label.take_settings()
                        label.apply({PUBLISH_ENV: "true", ASSUME_HOOK_ENV: W1}, workers=(W1,))
                        control.labels[W2] = "true"
                        control.label_at[W2] = [(control.clock.now + 30, None)]
                        if check == "label_only_on":
                            label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")
                        else:
                            label.expect_no_label_for(135, since=control.clock.now, why="quiet")
                after = cast(dict, fixture.records[f"label_after_restore_{W2}"])
                self.assertIsNone(after["value"])
                self.assertLess(control.calls.index("label-gone"), control.calls.index("release"))

    def test_a_worker_running_other_settings_fails(self) -> None:
        _, label, _, control = self._assertions()
        label.take_settings()
        control.running_forward_rules_label_env = lambda node: dict(CHART_SETTINGS)  # type: ignore[method-assign]
        with self.assertRaisesRegex(InvariantViolation, "don't run with the scenario's label settings"):
            label.apply({PUBLISH_ENV: "true"}, workers=(W1,))

    def test_a_restore_that_does_not_read_back_fails_and_keeps_the_lease(self) -> None:
        _, label, _, control = self._assertions()
        label.take_settings()
        label.apply({PUBLISH_ENV: "true"}, workers=(W1,))
        control.set_forward_rules_label_env = lambda values: None  # type: ignore[method-assign]
        with self.assertRaisesRegex(InvariantViolation, "did not come back"):
            label.restore_standing()
        self.assertNotIn("release", control.calls)


class Labels(_ClockedCase):
    def test_no_label_through_the_quiet_periods_checks_until_the_end(self) -> None:
        fixture, label, _, control = self._assertions()
        label.expect_no_label_for(135, since=control.clock.now, why="quiet")
        self.assertGreaterEqual(fixture.waits, 135 // frl.POLL_SECONDS)

    def test_a_label_during_the_quiet_periods_fails(self) -> None:
        _, label, _, control = self._assertions()
        control.label_at[W2] = [(control.clock.now + 70, "true")]
        with self.assertRaisesRegex(InvariantViolation, "a Node carries the forward rules label quiet"):
            label.expect_no_label_for(135, since=control.clock.now, why="quiet")

    def test_the_named_worker_labeled_in_time_passes(self) -> None:
        _, label, _, control = self._assertions()
        control.label_at[W1] = [(control.clock.now + 40, "true")]
        label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")

    def test_a_label_that_never_comes_fails(self) -> None:
        _, label, _, control = self._assertions()
        control.label_at[W1] = [(control.clock.now + 200, "true")]
        with self.assertRaisesRegex(InvariantViolation, "did not appear on the named worker within 90 s"):
            label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")

    def test_a_label_on_a_worker_the_hook_does_not_name_fails(self) -> None:
        _, label, _, control = self._assertions()
        control.label_at[W1] = [(control.clock.now + 40, "true")]
        control.labels[W2] = "true"
        with self.assertRaisesRegex(InvariantViolation, "a Node the hook doesn't name"):
            label.expect_label_only_on(W1, since=control.clock.now, within=90, why="hooked")

    def test_a_label_that_stays_fails_and_one_that_goes_passes(self) -> None:
        _, label, _, control = self._assertions()
        control.labels[W1] = "true"
        with self.assertRaisesRegex(InvariantViolation, "stayed on the worker past 90 s"):
            label.expect_label_gone(W1, since=control.clock.now, within=90, why="off")
        control.label_at[W1] = [(control.clock.now + 30, None)]
        label.expect_label_gone(W1, since=control.clock.now, within=90, why="off")

    def test_a_label_owned_by_another_manager_fails(self) -> None:
        _, label, _, control = self._assertions()
        label.expect_written_by_node_ctl(W1)
        for managers in ([], ["kubectl-label"], [FIELD_MANAGER, "kubectl-label"]):
            control.managers = managers
            with self.assertRaisesRegex(InvariantViolation, "not owned by node-ctl's field manager alone"):
                label.expect_written_by_node_ctl(W1)

    def test_a_rule_free_pod_requiring_the_label_fails(self) -> None:
        _, label, _, control = self._assertions()
        label.expect_no_label_requirement(SID)
        control.affinity = [{
            "pod_name": "p",
            "required_terms": [{"matchExpressions": [{"key": LABEL, "operator": "In", "values": ["true"]}]}],
        }]
        with self.assertRaisesRegex(InvariantViolation, "requires the forward rules label"):
            label.expect_no_label_requirement(SID)
        control.affinity = []
        with self.assertRaisesRegex(InvariantViolation, "no Pod"):
            label.expect_no_label_requirement(SID)

    def test_the_bounds_follow_node_ctls_poll_interval(self) -> None:
        _, label, _, _ = self._assertions()
        self.assertEqual(label.stale_seconds, 60 + frl.PASS_SECONDS)

    def test_one_worker_is_refused(self) -> None:
        _, label, _, control = self._assertions()
        control.sandbox_pool_nodes = lambda: [W1]  # type: ignore[method-assign]
        with self.assertRaisesRegex(InvariantViolation, "fewer than two"):
            label.workers()


class Adapter(unittest.TestCase):
    def test_only_the_scenarios_keys_and_values_are_accepted(self) -> None:
        for key, value in (
            (PUBLISH_ENV, "true"),
            (PUBLISH_ENV, "false"),
            (SHIM_PATH_ENV, frl.INSTALLED_SHIM),
            (SHIM_PATH_ENV, SMOKE_SHIM_LINK),
            (ASSUME_HOOK_ENV, W1),
            (ASSUME_HOOK_ENV, None),
        ):
            _check_forward_rules_label_env(key, value)
        for key, value in (
            (PUBLISH_ENV, None),
            (PUBLISH_ENV, "1"),
            (SHIM_PATH_ENV, "/bin/true"),
            (SHIM_PATH_ENV, None),
            (ASSUME_HOOK_ENV, "Worker_1"),
            (ASSUME_HOOK_ENV, ""),
            ("SPACE_NODECTL_FIREWALL_RULES_ENABLED", "true"),
        ):
            with self.assertRaises(ValueError, msg=f"{key}={value!r}"):
                _check_forward_rules_label_env(key, value)

    def test_the_poll_interval_is_read_from_the_args_or_defaults(self) -> None:
        self.assertEqual(_node_ctl_poll_interval_seconds(["run"]), 60)
        self.assertEqual(_node_ctl_poll_interval_seconds(["run", "--poll-interval-secs=5"]), 5)
        for args in (["--poll-interval-secs=0"], ["--poll-interval-secs=x"], ["--poll-interval-secs=5", "--poll-interval-secs=6"]):
            with self.assertRaises(SmokeConfigurationError):
                _node_ctl_poll_interval_seconds(args)

    def test_the_poll_interval_is_read_from_the_charts_command(self) -> None:
        def daemonset(container: dict[str, Any]) -> str:
            return json.dumps({"spec": {"template": {"spec": {"containers": [
                {"name": "other", "args": ["--poll-interval-secs=7"]},
                {"name": "node-ctl", **container},
            ]}}}})

        class _Kubectl:
            def __init__(self, body: str) -> None:
                self.body = body

            def run(self, command, **_options) -> CommandResult:
                return CommandResult(tuple(command), 0, self.body, "")

        for container, expected in (
            # The chart's shape: the flag in `command`, no `args`.
            ({"command": ["/opt/space/bin/space-nodectl-svc", "--health-socket=/s", "--poll-interval-secs=120"]}, 120),
            ({"command": ["/opt/space/bin/space-nodectl-svc"], "args": ["--poll-interval-secs=30"]}, 30),
            ({"command": ["/opt/space/bin/space-nodectl-svc"]}, 60),
        ):
            harness = KindHarness(cast(Any, _Kubectl(daemonset(container))), KindConfig())
            self.assertEqual(harness.node_ctl_poll_interval_seconds(), expected, container)

    def test_label_field_managers_reads_the_label_from_managed_fields(self) -> None:
        node = {"metadata": {"managedFields": [
            {"manager": FIELD_MANAGER, "fieldsV1": {"f:metadata": {"f:labels": {f"f:{LABEL}": {}}}}},
            {"manager": "kubelet", "fieldsV1": {"f:metadata": {"f:labels": {"f:kubernetes.io/os": {}}}}},
            {"manager": "kube-controller-manager", "fieldsV1": {"f:spec": {}}},
        ]}}

        commands: list[tuple[str, ...]] = []

        class _Kubectl:
            def run(self, command, **_options) -> CommandResult:
                commands.append(tuple(command))
                # Like kubectl, the JSON carries managed fields only when asked for them.
                shown = node if "--show-managed-fields=true" in command else {"metadata": {}}
                return CommandResult(tuple(command), 0, json.dumps(shown), "")

        managers = KindHarness(cast(Any, _Kubectl()), KindConfig()).label_field_managers(W1, LABEL)
        self.assertEqual(managers, [FIELD_MANAGER])
        self.assertEqual(len(commands), 1)
        self.assertIn("--show-managed-fields=true", commands[0])


if __name__ == "__main__":
    unittest.main()
