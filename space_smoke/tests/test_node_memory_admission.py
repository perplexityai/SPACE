"""Unit tests for the node memory admission harness's knob restore and Lease release."""

from __future__ import annotations

import time
import unittest
from typing import Any, cast

from space_smoke.node_memory_admission import NodeMemoryAdmissionAssertions
from space_smoke.runtime import InvariantViolation, ResourceScope

COMMAND = ("/node-manager", "--listen", "0.0.0.0:1")


class _Fixture:
    def __init__(self) -> None:
        self.records: dict[str, object] = {}

    def record(self, name: str, value: object) -> None:
        self.records[name] = value

    def verify(self, condition: bool, message: str, **evidence: object) -> None:
        if not condition:
            raise InvariantViolation(message)


class _Control:
    """Knobs that live in memory; a restore can be set to fail or to stall."""

    def __init__(self) -> None:
        self.command: tuple[str, ...] = COMMAND
        self.clamp: str | None = None
        self.fail_fast: str | None = None
        self.clamp_restore_broken = False
        self.reserve_restore_broken = False
        self.fail_fast_restore_broken = False
        self.fail_fast_restore_stall_seconds = 0.0
        self.released: list[str] = []
        self.unschedulable: set[str] = set()

    def _lease(self, name: str) -> Any:
        return lambda: self.released.append(name)

    def acquire_node_manager_mutation(self) -> Any:
        return self._lease("node-manager")

    def acquire_node_ctl_mutation(self) -> Any:
        return self._lease("node-ctl")

    def acquire_public_api_mutation(self) -> Any:
        return self._lease("public API")

    def node_manager_command(self) -> tuple[str, ...]:
        return self.command

    def set_node_manager_memory_admission_reserve(self, command: tuple[str, ...], reserve: int | None, nodes: Any = None) -> None:
        if reserve is None and self.reserve_restore_broken:
            raise RuntimeError("node-manager rollout timed out")
        self.command = command if reserve is None else (*command, f"--memory-admission-reserve-mib={reserve}")

    def network_slots_memory_clamp_env(self) -> str | None:
        return self.clamp

    def set_network_slots_memory_clamp_env(self, value: str | None) -> None:
        if value is None and self.clamp_restore_broken:
            raise RuntimeError("node-ctl rollout timed out")
        self.clamp = value

    def create_fail_fast_env(self) -> str | None:
        return self.fail_fast

    def set_create_fail_fast_env(self, value: str | None) -> None:
        if value is None:
            time.sleep(self.fail_fast_restore_stall_seconds)
            if self.fail_fast_restore_broken:
                raise RuntimeError("API rollout timed out")
        self.fail_fast = value

    def sandbox_worker_nodes(self) -> list[str]:
        return ["worker-a", "worker-b", "worker-c"]

    def kube_node_unschedulable(self, node_name: str) -> bool:
        return node_name in self.unschedulable


def _harness(control: _Control) -> tuple[NodeMemoryAdmissionAssertions, ResourceScope]:
    scope = ResourceScope()
    return NodeMemoryAdmissionAssertions(cast(Any, _Fixture()), cast(Any, control), scope), scope


class LeaseReleaseTests(unittest.TestCase):
    def _run_with_stuck_clamp(self, control: _Control, harness: NodeMemoryAdmissionAssertions) -> None:
        with self.assertRaises(RuntimeError):
            with harness.scoped_knobs():
                harness.set_clamp(True)
                control.clamp_restore_broken = True

    def test_leases_stay_held_when_a_restore_keeps_failing(self) -> None:
        control = _Control()
        harness, scope = _harness(control)
        self._run_with_stuck_clamp(control, harness)

        failures = scope.close()

        self.assertEqual(control.released, [])
        self.assertEqual(control.clamp, "true")
        self.assertTrue(all(failure.critical for failure in failures))
        self.assertEqual(
            sorted(failure.name for failure in failures),
            sorted(
                [
                    "restore the standing node-ctl memory clamp",
                    "release the node-manager mutation lease",
                    "release the node-ctl mutation lease",
                    "release the public API mutation lease",
                ]
            ),
        )

    def test_leases_are_released_once_the_scope_retry_restores(self) -> None:
        control = _Control()
        harness, scope = _harness(control)
        self._run_with_stuck_clamp(control, harness)
        control.clamp_restore_broken = False

        failures = scope.close()

        self.assertEqual(failures, ())
        self.assertIsNone(control.clamp)
        self.assertEqual(sorted(control.released), ["node-ctl", "node-manager", "public API"])

    def test_a_stalled_api_restore_does_not_starve_the_reserve_retry(self) -> None:
        control = _Control()
        harness, scope = _harness(control)
        with self.assertRaises(RuntimeError), harness.scoped_knobs():
            harness.refuse_new_sandboxes()
            harness.set_fail_fast(True)
            control.reserve_restore_broken = True
            control.fail_fast_restore_broken = True
        control.reserve_restore_broken = False
        control.fail_fast_restore_stall_seconds = 5.0

        failures = scope.close(timeout_seconds=0.5)

        self.assertEqual(control.command, COMMAND)
        self.assertEqual(control.released, [])
        self.assertIn("restore the standing API create fail-fast", [failure.name for failure in failures])
        self.assertNotIn(
            "restore the standing node-manager memory admission reserve", [failure.name for failure in failures]
        )


class WorkerSelectionTests(unittest.TestCase):
    def test_an_already_cordoned_worker_is_not_selected(self) -> None:
        control = _Control()
        control.unschedulable.add("worker-b")
        harness, _ = _harness(control)

        self.assertEqual(harness.workers(), ["worker-a", "worker-c"])


if __name__ == "__main__":
    unittest.main()
