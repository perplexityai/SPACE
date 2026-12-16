"""Unit contracts for `space_smoke/environment_placement_gate.py`.

A passing Kind run exercises the happy path where the activation pod carries
the runtime-upgrade checkpoint and the target environment annotation. These
tests pin the negative predicates so a pod missing the checkpoint, missing the
operation ID, targeting the wrong environment, or targeting the wrong state
fails `expect_pod_runtime_upgrade_target`.
"""

from __future__ import annotations

import unittest
from collections.abc import Callable, Mapping
from dataclasses import replace
from typing import Any

from space_smoke.capabilities import ConsoleApiResponse, SandboxPodRender
from space_smoke.environment_placement_gate import (
    CHECKPOINT_ANNOTATION,
    COLD_RESTORE_TARGET,
    ENVIRONMENT_ANNOTATION,
    ENVIRONMENT_REQUIRED_ANNOTATION,
    GATE_ENV,
    RESTORE_PAIR_KEYS,
    RUNTIME_UPGRADE_AT_ACTIVATION_ENV,
    RUNTIME_UPGRADE_CHECKPOINT,
    RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
    RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION,
    RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION,
    EnvironmentPlacementGate,
    activation_upgrade_left_behind,
    gate_left_behind,
)
from space_smoke.execution_environment import ENVIRONMENT_LABEL_VALUE, environment_label_key
from space_smoke.runtime import InvariantViolation, ResourceScope, SmokeConfigurationError

SANDBOX_ID = "019a0000-0000-7000-8000-000000000001"
TARGET_REF = "sha256:" + ("b" * 64)
OTHER_REF = "sha256:" + ("a" * 64)


class _Fixture:
    def __init__(self) -> None:
        self.records: dict[str, Any] = {}

    def verify(self, condition: bool, message: str, **details: Any) -> None:
        if not condition:
            raise InvariantViolation(f"{message}: {details}" if details else message)

    def record(self, key: str, value: Any) -> None:
        self.records[key] = value


class _Control:
    def __init__(self, render: SandboxPodRender | None) -> None:
        self.render = render

    def acquire_public_api_mutation(self, *, duration_seconds: int) -> Callable[[], None]:
        del duration_seconds
        return lambda: None

    def environment_placement_env(self, *, include_activation_upgrade: bool = False) -> dict[str, str | None]:
        del include_activation_upgrade
        return {}

    def set_environment_placement_gate(
        self,
        values: Mapping[str, str | None],
        *,
        api_first: bool,
        record: Mapping[str, str | None] | None = None,
    ) -> None:
        del values, api_first, record

    def clear_environment_placement_gate_record(self) -> None:
        return None

    def wait_public_api_ready(self, *, timeout: float) -> None:
        del timeout

    def sandbox_pod_render(self, sandbox_id: str) -> SandboxPodRender | None:
        assert sandbox_id == SANDBOX_ID
        return self.render

    def restore_portable(self, sandbox_id: str) -> bool:
        del sandbox_id
        return True

    def record_activation_upgrade_policy_source(self, source_ref: str) -> None:
        del source_ref

    def clear_activation_upgrade_policy_source(self) -> None:
        return None

    def console_api(
        self,
        method: str,
        path: str,
        body: Mapping[str, object] | None = None,
        *,
        idempotency_key: str | None = None,
        if_match: int | None = None,
    ) -> ConsoleApiResponse:
        del method, path, body, idempotency_key, if_match
        raise AssertionError("not called")


def _pod(annotations: Mapping[str, str]) -> SandboxPodRender:
    return SandboxPodRender(
        pod_name="space-sbx-test",
        node_selector={},
        phase="Running",
        node_name="space-local-worker",
        pool_role=None,
        annotations=dict(annotations),
    )


class EnvironmentPlacementGateTests(unittest.TestCase):
    def test_restore_pair_refuses_broad_activation_before_mutation(self) -> None:
        class Control(_Control):
            def __init__(self) -> None:
                super().__init__(None)
                self.writes: list[tuple[object, ...]] = []

            def environment_placement_env(self, *, include_activation_upgrade: bool = False) -> dict[str, str | None]:
                assert include_activation_upgrade
                return {
                    **dict.fromkeys(RESTORE_PAIR_KEYS),
                    f"api:{GATE_ENV}": None,
                    f"api:{RUNTIME_UPGRADE_AT_ACTIVATION_ENV}": "false",
                    f"controller:{RUNTIME_UPGRADE_AT_ACTIVATION_ENV}": "true",
                }

            def set_environment_placement_gate(self, *args: object, **kwargs: object) -> None:
                self.writes.append((args, kwargs))

        control = Control()
        gate = EnvironmentPlacementGate(_Fixture(), control, ResourceScope())
        with self.assertRaisesRegex(SmokeConfigurationError, "broad activation off on controller"):
            gate.turn_on(restore_pair=(OTHER_REF, TARGET_REF))
        self.assertEqual(control.writes, [])

    def test_ordinary_restore_rejects_upgrade_and_wrong_environment(self) -> None:
        annotations = {
            CHECKPOINT_ANNOTATION: "suspend-cold-boot",
            COLD_RESTORE_TARGET: TARGET_REF,
            ENVIRONMENT_ANNOTATION: TARGET_REF,
            ENVIRONMENT_REQUIRED_ANNOTATION: "true",
        }
        term = {"key": environment_label_key(TARGET_REF), "operator": "In", "values": [ENVIRONMENT_LABEL_VALUE]}
        render = replace(_pod(annotations), required_node_terms=((term,),))
        control = _Control(render)
        gate = EnvironmentPlacementGate(_Fixture(), control, ResourceScope())
        gate.expect_ordinary_restore(SANDBOX_ID, TARGET_REF)
        for change in (
            {CHECKPOINT_ANNOTATION: "suspend"},
            {COLD_RESTORE_TARGET: OTHER_REF},
            {CHECKPOINT_ANNOTATION: RUNTIME_UPGRADE_CHECKPOINT},
            {RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION: "unexpected"},
            {ENVIRONMENT_ANNOTATION: OTHER_REF},
        ):
            control.render = replace(render, annotations={**annotations, **change})
            with self.subTest(change=change), self.assertRaises(InvariantViolation):
                gate.expect_ordinary_restore(SANDBOX_ID, TARGET_REF)

    def test_standing_env_predicates_distinguish_clean_and_left_behind_values(self) -> None:
        for active_gate in ("on", "shadow", " ON ", ""):
            self.assertTrue(gate_left_behind(active_gate), repr(active_gate))
        for clean_gate in (None, "off", " OFF "):
            self.assertFalse(gate_left_behind(clean_gate), repr(clean_gate))

        for active_upgrade in ("1", "true", "yes", "on", "enabled", " TRUE "):
            self.assertTrue(activation_upgrade_left_behind(active_upgrade), active_upgrade)
        for inactive_upgrade in (None, "", "off", "false", "0", "no", "disabled"):
            self.assertFalse(activation_upgrade_left_behind(inactive_upgrade), repr(inactive_upgrade))

    def test_expect_pod_runtime_upgrade_target_accepts_complete_contract(self) -> None:
        fixture = _Fixture()
        annotations = {
            CHECKPOINT_ANNOTATION: RUNTIME_UPGRADE_CHECKPOINT,
            RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION: "019a0000-0000-7000-8000-000000000099",
            RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION: TARGET_REF,
            RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION: "started",
        }
        gate = EnvironmentPlacementGate(fixture, _Control(_pod(annotations)), ResourceScope())
        gate.expect_pod_runtime_upgrade_target(SANDBOX_ID, TARGET_REF)
        self.assertEqual(
            fixture.records[f"pod_runtime_upgrade_{SANDBOX_ID}"],
            {
                "checkpoint": "runtime-upgrade",
                "operation_id": "019a0000-0000-7000-8000-000000000099",
                "target_environment": TARGET_REF,
                "target_state": "started",
            },
        )

    def test_expect_pod_runtime_upgrade_target_rejects_incomplete_or_mismatched_annotations(self) -> None:
        valid = {
            CHECKPOINT_ANNOTATION: RUNTIME_UPGRADE_CHECKPOINT,
            RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION: "019a0000-0000-7000-8000-000000000099",
            RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION: TARGET_REF,
            RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION: "started",
        }
        bad_cases = [
            {**valid, CHECKPOINT_ANNOTATION: "cold-disk"},
            {k: v for k, v in valid.items() if k != RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION},
            {**valid, RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION: OTHER_REF},
            {**valid, RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION: "stopped"},
        ]
        for annotations in bad_cases:
            with self.subTest(annotations=annotations):
                fixture = _Fixture()
                gate = EnvironmentPlacementGate(fixture, _Control(_pod(annotations)), ResourceScope())
                with self.assertRaises(InvariantViolation):
                    gate.expect_pod_runtime_upgrade_target(SANDBOX_ID, TARGET_REF)

    def test_expect_pod_runtime_upgrade_target_rejects_missing_pod(self) -> None:
        fixture = _Fixture()
        gate = EnvironmentPlacementGate(fixture, _Control(None), ResourceScope())
        with self.assertRaises(InvariantViolation):
            gate.expect_pod_runtime_upgrade_target(SANDBOX_ID, TARGET_REF)


if __name__ == "__main__":
    unittest.main()
