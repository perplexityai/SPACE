"""Contracts for the `local.guest_egress_exceptions_enforce` scenario and adapter helpers."""

from __future__ import annotations

import base64
import json
import unittest
from collections.abc import Callable, Mapping, Sequence
from types import SimpleNamespace
from typing import Any, cast

from space_smoke.adapters import (
    GUEST_EGRESS_ALLOW_ENV,
    GUEST_EGRESS_DENY_ENV,
    KindConfig,
    KindHarness,
    _LeaseOwnership,
)
from space_smoke.capabilities import FirewallRulesReadback
from space_smoke.firewall_rules import ALLOWED_PORT, BLOCKED_PORT, DESTINATION
from space_smoke.guest_egress_exceptions import (
    ALLOW_DESTINATION,
    DENY_CIDR,
    ENFORCED_SETTINGS,
    EXPECTED_ALLOW_COMMENT,
    EXPECTED_DENY_COMMENT,
    GuestEgressExceptionsAssertions,
    RFC1918_COMMENT_PREFIX,
)
from space_smoke.runtime import (
    CommandResult,
    InvariantViolation,
    ResourceScope,
    SmokeConfigurationError,
)
from space_smoke.scenarios.local_guest_egress_exceptions_enforce import (
    guest_egress_exceptions_enforce,
)

PACKAGED_COMMENTS = [
    "platform-egress-pre-tproxy-guardrail-source",
    "platform-egress-pre-tproxy-guardrail-mptcp",
    f"{RFC1918_COMMENT_PREFIX}10",
    f"{RFC1918_COMMENT_PREFIX}172",
    f"{RFC1918_COMMENT_PREFIX}192",
]


def _nft_json(comments: Sequence[str]) -> str:
    return json.dumps(
        {
            "nftables": [
                {"metainfo": {"version": "1.0.9"}},
                {"chain": {"family": "ip", "table": "sandbox", "name": "pre_tproxy_guardrails"}},
                *({"rule": {"comment": comment}} for comment in comments),
            ]
        }
    )


class _StubFixture:
    def __init__(self, scope: ResourceScope) -> None:
        self.scope = scope
        self.recorded: list[tuple[str, Any]] = []
        self.guest_egress_exceptions: Any = None

    def phase(self, _name: str) -> Any:
        class _Phase:
            def __enter__(self) -> None:
                return None

            def __exit__(self, *_exc: object) -> bool:
                return False

        return _Phase()

    def record(self, key: str, value: Any) -> None:
        self.recorded.append((key, value))

    def verify(self, condition: bool, message: str, **details: Any) -> None:
        if not condition:
            raise InvariantViolation(message, details)


class _FakeGuest:
    def __init__(self, sandbox_id: str, control: _FakeControl) -> None:
        self._control = control
        self.sandbox = SimpleNamespace(sandbox_id=sandbox_id, run=self._run)

    def _run(self, command: str, timeout: int = 30) -> SimpleNamespace:
        assert timeout > 0
        if f"{DESTINATION}:{BLOCKED_PORT}" in command:
            if self._control.is_blocked(BLOCKED_PORT):
                return SimpleNamespace(exit_code=0, stdout="0.000000\nrc=28\n", stderr="")
            return SimpleNamespace(exit_code=0, stdout="0.002000\nrc=0\n", stderr="")
        if f"{DESTINATION}:{ALLOWED_PORT}" in command:
            if self._control.is_blocked(ALLOWED_PORT):
                return SimpleNamespace(exit_code=0, stdout="0.000000\nrc=28\n", stderr="")
            return SimpleNamespace(exit_code=0, stdout="0.002000\nrc=0\n", stderr="")
        raise AssertionError(f"unexpected probe command: {command}")

    def wait_for_network_access(
        self, url: str, *, timeout_seconds: int = 30, probe_timeout_seconds: int = 4
    ) -> Any:
        assert timeout_seconds > 0 and probe_timeout_seconds > 0
        port = ALLOWED_PORT if f":{ALLOWED_PORT}/" in url else BLOCKED_PORT
        reachable = not self._control.is_blocked(port)
        sample = SimpleNamespace(reachable=reachable, url=url)
        return SimpleNamespace(samples=[sample], evidence=lambda: [{"url": url, "reachable": reachable}])


class _FakeControl:
    def __init__(self, *, standing: Mapping[str, str | None] | None = None) -> None:
        self.workers = ["kind-worker", "kind-worker2"]
        self.env: dict[str, str | None] = dict(
            standing
            if standing is not None
            else {GUEST_EGRESS_ALLOW_ENV: None, GUEST_EGRESS_DENY_ENV: None}
        )
        self.events: list[tuple[str, Any]] = []
        self.lease_held = False
        self.active_listeners: set[str] = set()
        self.custom_comments: list[str] | None = None
        self.override_blocked: dict[int, bool] = {}

    def is_blocked(self, port: int) -> bool:
        if port in self.override_blocked:
            return self.override_blocked[port]
        denied = self.env.get(GUEST_EGRESS_DENY_ENV) == DENY_CIDR
        allowed = self.env.get(GUEST_EGRESS_ALLOW_ENV) == ALLOW_DESTINATION and port == ALLOWED_PORT
        return denied and not allowed

    def sandbox_worker_nodes(self) -> list[str]:
        return list(self.workers)

    def acquire_node_manager_mutation(self) -> Callable[[], None]:
        assert not self.lease_held
        self.lease_held = True
        self.events.append(("acquire_lease", None))

        def release() -> None:
            assert self.lease_held
            self.lease_held = False
            self.events.append(("release_lease", None))

        return release

    def worker_guest_egress_env(self) -> dict[str, str | None]:
        return dict(self.env)

    def set_worker_guest_egress_env(
        self, values: Mapping[str, str | None], *, rollout_timeout: float = 300
    ) -> None:
        assert self.lease_held, "env write must hold the node-manager mutation Lease"
        assert rollout_timeout > 0
        self.env.update(values)
        self.events.append(("set_env", dict(values)))

    def start_firewall_rules_destinations(
        self, node_name: str, address: str, ports: Sequence[int]
    ) -> None:
        assert address == DESTINATION
        assert tuple(ports) == (BLOCKED_PORT, ALLOWED_PORT)
        self.active_listeners.add(node_name)
        self.events.append(("start_listeners", node_name))

    def stop_firewall_rules_destinations(self, node_name: str) -> None:
        self.active_listeners.discard(node_name)
        self.events.append(("stop_listeners", node_name))

    def sandbox_pod_placement(self, sandbox_id: str) -> Any:
        return SimpleNamespace(sandbox_id=sandbox_id, node_name=self.workers[0])

    def guest_egress_guardrails_readback(
        self, node_name: str, sandbox_id: str
    ) -> FirewallRulesReadback | None:
        assert sandbox_id.startswith("sbx_")
        if self.custom_comments is not None:
            comments = list(self.custom_comments)
        else:
            comments = list(PACKAGED_COMMENTS)
            if self.env.get(GUEST_EGRESS_ALLOW_ENV) == ALLOW_DESTINATION:
                first_rfc1918 = next(
                    i for i, c in enumerate(comments) if c.startswith(RFC1918_COMMENT_PREFIX)
                )
                comments.insert(first_rfc1918, EXPECTED_ALLOW_COMMENT)
            if self.env.get(GUEST_EGRESS_DENY_ENV) == DENY_CIDR:
                comments.append(EXPECTED_DENY_COMMENT)
        return FirewallRulesReadback(
            node_name=node_name,
            netns="sns-0",
            exit_code=0,
            stdout=_nft_json(comments),
            stderr="",
        )


class GuestEgressExceptionsScenarioTests(unittest.TestCase):
    def _build(
        self, control: _FakeControl
    ) -> tuple[_StubFixture, ResourceScope, GuestEgressExceptionsAssertions]:
        scope = ResourceScope()
        fixture = _StubFixture(scope)
        counter = [0]

        def create_sandbox() -> Any:
            counter[0] += 1
            return _FakeGuest(f"sbx_00000000-0000-0000-0000-00000000000{counter[0]}", control)

        assertions = GuestEgressExceptionsAssertions(
            cast(Any, fixture), control, scope, create_sandbox
        )
        fixture.guest_egress_exceptions = assertions
        return fixture, scope, assertions

    def test_scenario_happy_path_enforces_and_restores_cleanly(self) -> None:
        control = _FakeControl()
        fixture, scope, _ = self._build(control)

        guest_egress_exceptions_enforce.verify(cast(Any, fixture))
        scope.close()

        self.assertFalse(control.lease_held)
        self.assertEqual(control.active_listeners, set())
        self.assertEqual(control.env, {GUEST_EGRESS_ALLOW_ENV: None, GUEST_EGRESS_DENY_ENV: None})
        set_calls = [payload for kind, payload in control.events if kind == "set_env"]
        self.assertEqual(
            set_calls,
            [
                dict(ENFORCED_SETTINGS),
                {GUEST_EGRESS_ALLOW_ENV: None, GUEST_EGRESS_DENY_ENV: None},
            ],
        )

    def test_prepare_refuses_dirty_standing_env_without_mutating_daemonset(self) -> None:
        control = _FakeControl(
            standing={GUEST_EGRESS_ALLOW_ENV: ALLOW_DESTINATION, GUEST_EGRESS_DENY_ENV: None}
        )
        _, scope, assertions = self._build(control)

        with self.assertRaises(SmokeConfigurationError):
            assertions.prepare()
        scope.close()

        self.assertFalse(control.lease_held)
        self.assertEqual(control.active_listeners, set())
        self.assertFalse(any(kind == "set_env" for kind, _ in control.events))

    def test_cleanup_restores_env_before_releasing_lease_on_mid_run_failure(self) -> None:
        control = _FakeControl()
        _, scope, assertions = self._build(control)

        assertions.prepare()
        assertions.enable_exceptions()
        control.override_blocked[BLOCKED_PORT] = False
        guest = assertions.create_guest()
        with self.assertRaises(InvariantViolation):
            assertions.expect_blocked(guest, BLOCKED_PORT, stage="enforced")

        scope.close()
        self.assertFalse(control.lease_held)
        self.assertEqual(control.active_listeners, set())
        self.assertEqual(control.env, {GUEST_EGRESS_ALLOW_ENV: None, GUEST_EGRESS_DENY_ENV: None})
        restore_idx = next(
            i
            for i, (kind, payload) in enumerate(control.events)
            if kind == "set_env" and payload == {GUEST_EGRESS_ALLOW_ENV: None, GUEST_EGRESS_DENY_ENV: None}
        )
        release_idx = next(i for i, (kind, _) in enumerate(control.events) if kind == "release_lease")
        self.assertLess(restore_idx, release_idx)

    def test_negative_controls_reject_wrong_rule_order_and_stale_rules(self) -> None:
        control = _FakeControl()
        _, scope, assertions = self._build(control)
        guest = assertions.create_guest()

        # Stale operator rule must fail expect_no_operator_rules.
        control.custom_comments = [*PACKAGED_COMMENTS, EXPECTED_DENY_COMMENT]
        with self.assertRaises(InvariantViolation):
            assertions.expect_no_operator_rules(guest, stage="control")

        # Allow rule placed AFTER RFC1918 drops must fail expect_enforced_operator_rules.
        control.custom_comments = [*PACKAGED_COMMENTS, EXPECTED_ALLOW_COMMENT, EXPECTED_DENY_COMMENT]
        with self.assertRaises(InvariantViolation):
            assertions.expect_enforced_operator_rules(guest, stage="enforced")

        # Deny rule placed BEFORE RFC1918 drops must fail expect_enforced_operator_rules.
        control.custom_comments = [
            PACKAGED_COMMENTS[0],
            PACKAGED_COMMENTS[1],
            EXPECTED_ALLOW_COMMENT,
            EXPECTED_DENY_COMMENT,
            *PACKAGED_COMMENTS[2:],
        ]
        with self.assertRaises(InvariantViolation):
            assertions.expect_enforced_operator_rules(guest, stage="enforced")
        scope.close()


class GuestEgressAdapterTests(unittest.TestCase):
    def _harness(self) -> KindHarness:
        return KindHarness(cast(Any, SimpleNamespace()), KindConfig(cluster="space-local"))

    def test_set_worker_guest_egress_env_updates_both_keys_in_one_rollout(self) -> None:
        harness = self._harness()
        harness._node_manager_lease_ownership = _LeaseOwnership(
            name="space-smoke-node-manager",
            uid="uid-1",
            holder="holder-1",
            subject="node-manager DaemonSet mutation",
        )
        calls: list[tuple[str, ...]] = []
        rolled: list[str] = []

        def fake_kubectl(*args: str, **_kwargs: Any) -> CommandResult:
            calls.append(args)
            return CommandResult(("kubectl", *args), 0, "", "")

        harness.kubectl = cast(Any, fake_kubectl)
        harness._renew_lease = cast(Any, lambda *_a, **_kw: None)
        harness._await_daemonset_rollout = cast(Any, lambda name, **_kw: rolled.append(name))

        harness.set_worker_guest_egress_env(ENFORCED_SETTINGS)
        self.assertEqual(
            calls,
            [
                (
                    "set",
                    "env",
                    "daemonset/space-node-manager",
                    "-c",
                    "node-manager",
                    f"{GUEST_EGRESS_ALLOW_ENV}={ALLOW_DESTINATION}",
                    f"{GUEST_EGRESS_DENY_ENV}={DENY_CIDR}",
                )
            ],
        )
        self.assertEqual(rolled, ["space-node-manager"])

        calls.clear()
        rolled.clear()
        harness.set_worker_guest_egress_env(
            {GUEST_EGRESS_ALLOW_ENV: None, GUEST_EGRESS_DENY_ENV: None}
        )
        self.assertEqual(
            calls,
            [
                (
                    "set",
                    "env",
                    "daemonset/space-node-manager",
                    "-c",
                    "node-manager",
                    f"{GUEST_EGRESS_ALLOW_ENV}-",
                    f"{GUEST_EGRESS_DENY_ENV}-",
                )
            ],
        )
        self.assertEqual(rolled, ["space-node-manager"])

    def test_set_worker_guest_egress_env_rejects_bad_inputs_and_missing_lease(self) -> None:
        harness = self._harness()
        with self.assertRaises(ValueError):
            harness.set_worker_guest_egress_env({"OTHER_ENV": "1"})
        with self.assertRaises(ValueError):
            harness.set_worker_guest_egress_env({})
        with self.assertRaises(ValueError):
            harness.set_worker_guest_egress_env({GUEST_EGRESS_ALLOW_ENV: "bad\nvalue"})
        with self.assertRaises(SmokeConfigurationError):
            harness.set_worker_guest_egress_env(ENFORCED_SETTINGS)

    def test_guest_egress_guardrails_readback_decodes_nft_output(self) -> None:
        harness = self._harness()
        payload = _nft_json(PACKAGED_COMMENTS)
        b64_out = base64.b64encode(payload.encode()).decode()
        harness._node_shell_exec = cast(
            Any,
            lambda _node, _script, **_kw: CommandResult(
                ("kubectl",), 0, f"READBACK sns-4 0 {b64_out} \n", ""
            ),
        )
        readback = harness.guest_egress_guardrails_readback(
            "kind-worker", "sbx_00000000-0000-0000-0000-000000000001"
        )
        self.assertIsNotNone(readback)
        assert readback is not None
        self.assertEqual(readback.netns, "sns-4")
        self.assertEqual(readback.exit_code, 0)
        self.assertEqual(readback.stdout, payload)


if __name__ == "__main__":
    unittest.main()
