"""Contracts of the restore dispatch fence scenario the bench cannot exercise.

A passing bench shows every first resume request succeeded. It cannot show
that a 5xx `connect`, a refused `:wake`, a failed operation or one that
succeeded only after a requeued attempt each count as a refused first
request, that the routes alternate, that the switch's restore is armed before
the first write and the standing literals are verified after it, or that the
verdict names the failures by route.
"""

from __future__ import annotations

import unittest
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast

from space_smoke.capabilities import NativeWakeOutcome, RestoreCallerOutcome
from space_smoke.restore_dispatch_fence import (
    RestoreDispatchFenceAssertions,
    ecw_first_request_failure,
    fence_on,
    native_first_attempt_failure,
    route_for_cycle,
)
from space_smoke.runtime import InvariantViolation, ResourceScope

KEY = "SPACE_RESTORE_DISPATCH_FENCE_ENABLED"
STANDING = {f"api:{KEY}": None, f"controller:{KEY}": None}
TAKEN_OVER = '{"message":"sandbox x\'s restore was taken over before its Wake was sent"}'


def _wake(state: str = "succeeded", events: tuple[str, ...] = (), status: int = 202) -> NativeWakeOutcome:
    return NativeWakeOutcome(status, "op_1", state, None, events, 3.0)


class Pure(unittest.TestCase):
    def test_fence_on_reads_the_services_literals(self) -> None:
        for value in ("1", "true", "YES", " on ", "enabled"):
            self.assertTrue(fence_on(value), value)
        for value in (None, "", "false", "0", "off", "nope"):
            self.assertFalse(fence_on(value), value)

    def test_routes_alternate_from_ecw(self) -> None:
        self.assertEqual([route_for_cycle(i) for i in range(4)], ["ecw_connect", "native_wake"] * 2)

    def test_ecw_first_request(self) -> None:
        self.assertIsNone(ecw_first_request_failure(RestoreCallerOutcome(200, 2.0, 0.0)))
        self.assertIn("HTTP 503", ecw_first_request_failure(RestoreCallerOutcome(503, 2.0, 0.0, TAKEN_OVER)) or "")
        self.assertIn("transport", ecw_first_request_failure(RestoreCallerOutcome(0, 2.0, 0.0, "reset")) or "")

    def test_native_first_attempt(self) -> None:
        clean = ("operation.created", "operation.claimed", "operation.completed")
        self.assertIsNone(native_first_attempt_failure(_wake(events=clean)))
        retried = ("operation.created", "operation.claimed", "operation.requeued", "operation.claimed", "operation.completed")
        self.assertIn("operation.requeued", native_first_attempt_failure(_wake(events=retried)) or "")
        self.assertIn("ended failed", native_first_attempt_failure(_wake(state="failed")) or "")
        self.assertIn("ended unfinished", native_first_attempt_failure(_wake(state="")) or "")
        self.assertIn("HTTP 503", native_first_attempt_failure(_wake(status=503, state="")) or "")


@dataclass
class _Control:
    env: dict[str, str | None] = field(default_factory=lambda: dict(STANDING))
    calls: list[str] = field(default_factory=list)
    wakes: list[NativeWakeOutcome] = field(default_factory=list)

    def acquire_public_api_mutation(self) -> Any:
        self.calls.append("lease")
        return lambda: self.calls.append("release")

    def restore_dispatch_fence_env(self) -> dict[str, str | None]:
        return dict(self.env)

    def set_restore_dispatch_fence(self, *, enabled: bool) -> None:
        self.calls.append(f"set:{enabled}")
        self.env = {key: "true" if enabled else "false" for key in self.env}

    def restore_restore_dispatch_fence_env(self, standing: Mapping[str, str | None]) -> None:
        self.calls.append("restore")
        self.env = dict(standing)

    def wait_public_api_ready(self, *, timeout: float) -> None:
        self.calls.append("ready")

    def native_wake(self, sandbox_id: str, *, timeout: float) -> NativeWakeOutcome:
        self.calls.append(f"wake:{sandbox_id}")
        return self.wakes.pop(0)


class _Sandbox:
    def __init__(self, sandbox_id: str, connects: list[RestoreCallerOutcome]) -> None:
        self.sandbox_id = sandbox_id
        self._connects = connects
        self.state = ""
        self.calls: list[str] = []

    def run(self, command: str, *, timeout: int = 60) -> Any:
        self.calls.append("run")
        if command.startswith("printf"):
            self.state = command.split()[2]
            return SimpleNamespace(exit_code=0, stdout="", stderr="")
        return SimpleNamespace(exit_code=0, stdout=self.state, stderr="")

    def pause(self) -> None:
        self.calls.append("pause")

    def race_connect(self, *, timeout: float, gate: Any = None) -> RestoreCallerOutcome:
        self.calls.append("race_connect")
        return self._connects.pop(0)

    def connect(self, *, timeout: int = 300) -> _Sandbox:
        self.calls.append("connect")
        return self

    def kill(self) -> None:
        self.calls.append("kill")


class _Fixture:
    def __init__(self, connects: list[RestoreCallerOutcome]) -> None:
        self.records: dict[str, object] = {}
        self.sandboxes = self
        self.created: list[_Sandbox] = []
        self._connects = connects

    def create(self, *, metadata: dict[str, str]) -> _Sandbox:
        sandbox = _Sandbox(f"sbx-{len(self.created)}", self._connects)
        self.created.append(sandbox)
        return sandbox

    def verify(self, condition: bool, message: str, **_evidence: object) -> None:
        if not condition:
            raise InvariantViolation(message)

    def record(self, name: str, value: object) -> None:
        self.records[name] = value


def _assertions(fixture: _Fixture, control: _Control, scope: ResourceScope) -> RestoreDispatchFenceAssertions:
    return RestoreDispatchFenceAssertions(cast(Any, fixture), control, scope)


class Cycles(unittest.TestCase):
    def test_restore_is_armed_before_the_write_and_verified_after(self) -> None:
        control = _Control()
        scope = ResourceScope()
        fence = _assertions(_Fixture([]), control, scope)
        fence.enable_fence()
        self.assertEqual(control.calls, ["lease", "set:True", "ready"])
        self.assertTrue(all(fence_on(v) for v in control.env.values()))
        fence.restore()
        self.assertEqual(control.calls[3:], ["restore", "ready", "release"])
        self.assertEqual(control.env, STANDING)

    def test_restore_refuses_a_bench_left_with_other_literals(self) -> None:
        control = _Control()
        fence = _assertions(_Fixture([]), control, ResourceScope())
        fence.enable_fence()
        control.restore_restore_dispatch_fence_env = lambda standing: None  # type: ignore[method-assign]
        with self.assertRaises(InvariantViolation):
            fence.restore()

    def test_failures_are_counted_by_route_and_every_restore_is_proven(self) -> None:
        connects = [RestoreCallerOutcome(503, 1.0, 0.0, TAKEN_OVER), RestoreCallerOutcome(200, 1.0, 0.0)]
        control = _Control(wakes=[_wake(events=("operation.claimed", "operation.completed")),
                                  _wake(events=("operation.requeued", "operation.completed"))])
        fixture = _Fixture(connects)
        fence = _assertions(fixture, control, ResourceScope())
        results = fence.run_cycles(4)
        self.assertEqual([r.route for r in results], ["ecw_connect", "native_wake"] * 2)
        self.assertEqual([r.failure is not None for r in results], [True, False, False, True])
        self.assertEqual(fixture.records["first_request_failures_by_route"], {"ecw_connect": 1, "native_wake": 1})
        for sandbox in fixture.created:
            # The state check runs after the client's own connect, refused first request or not.
            self.assertEqual(sandbox.calls[-3:], ["connect", "run", "kill"])
        with self.assertRaisesRegex(InvariantViolation, r"ecw_connect 1/2 refused, native_wake 1/2 refused"):
            fence.expect_every_first_request_succeeded(results)

    def test_a_clean_run_passes(self) -> None:
        control = _Control(wakes=[_wake()])
        fence = _assertions(_Fixture([RestoreCallerOutcome(200, 1.0, 0.0)]), control, ResourceScope())
        fence.expect_every_first_request_succeeded(fence.run_cycles(2))


if __name__ == "__main__":
    unittest.main()
