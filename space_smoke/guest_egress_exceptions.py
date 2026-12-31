"""Non-empty guest egress exceptions on worker node-manager, judged in a real guest.

Operators configure `SPACE_NODEMGR_GUEST_EGRESS_ALLOW_DESTINATIONS` and
`SPACE_NODEMGR_GUEST_EGRESS_DENY_CIDRS` on node-manager so specific TCP
destinations bypass the pre-TPROXY RFC1918 and deny-CIDR drops while denied
CIDRs drop all guest traffic before TPROXY. No Kind chart sets non-empty
exceptions by default, so this scenario sets both on worker `space-node-manager`
under its mutation Lease, checks the real `nft -j` chain and live guest traffic
to a worker-local test address (`198.18.71.1`), and restores the standing env.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Protocol

from space_smoke.adapters import GUEST_EGRESS_ALLOW_ENV, GUEST_EGRESS_DENY_ENV
from space_smoke.capabilities import FirewallRulesReadback
from space_smoke.firewall_rules import (
    ALLOWED_PORT,
    BLOCKED_PORT,
    BLOCKED_PROBE,
    BLOCKED_SAMPLES,
    CURL_TIMED_OUT,
    DESTINATION,
    PROBE_TIMEOUT_SECONDS,
)
from space_smoke.runtime import Compensation, InconclusiveSmoke, ResourceScope, SmokeConfigurationError

if TYPE_CHECKING:
    from space_smoke.fixtures import Ecw, KindAdmin

DENY_CIDR = "198.18.71.0/24"
ALLOW_DESTINATION = f"{DESTINATION}:{ALLOWED_PORT}"
OPERATOR_COMMENT_PREFIX = "operator-egress-"
RFC1918_COMMENT_PREFIX = "platform-egress-pre-tproxy-guardrail-rfc1918-"
EXPECTED_ALLOW_COMMENT = f"{OPERATOR_COMMENT_PREFIX}allow-{DESTINATION}-tcp-{ALLOWED_PORT}"
EXPECTED_DENY_COMMENT = f"{OPERATOR_COMMENT_PREFIX}deny-198.18.71.0-24"
ENFORCED_SETTINGS: Mapping[str, str] = {
    GUEST_EGRESS_ALLOW_ENV: ALLOW_DESTINATION,
    GUEST_EGRESS_DENY_ENV: DENY_CIDR,
}


class GuestEgressExceptionsControl(Protocol):
    def sandbox_worker_nodes(self) -> list[str]: ...
    def acquire_node_manager_mutation(self) -> Callable[[], None]: ...
    def worker_guest_egress_env(self) -> dict[str, str | None]: ...
    def set_worker_guest_egress_env(self, values: Mapping[str, str | None], *, rollout_timeout: float = 300) -> None: ...
    def start_firewall_rules_destinations(self, node_name: str, address: str, ports: Sequence[int]) -> None: ...
    def stop_firewall_rules_destinations(self, node_name: str) -> None: ...
    def sandbox_pod_placement(self, sandbox_id: str) -> Any: ...
    def guest_egress_guardrails_readback(self, node_name: str, sandbox_id: str) -> FirewallRulesReadback | None: ...


def pre_tproxy_rule_comments(readback: FirewallRulesReadback) -> list[str]:
    """Rule comments from `nft -j list chain ip sandbox pre_tproxy_guardrails`, in chain order."""

    entries = json.loads(readback.stdout).get("nftables") or ()
    return [
        str(entry["rule"]["comment"])
        for entry in entries
        if isinstance(entry, dict) and isinstance(entry.get("rule"), dict) and entry["rule"].get("comment") is not None
    ]


class GuestEgressExceptionsAssertions:
    """Configure non-empty guest egress exceptions on worker node-manager, judge nft and guest traffic, then restore."""

    def __init__(
        self,
        fixture: KindAdmin,
        control: GuestEgressExceptionsControl,
        scope: ResourceScope,
        create_sandbox: Callable[[], Ecw],
    ) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._create_sandbox = create_sandbox
        self._restore: Compensation | None = None
        self._standing: dict[str, str | None] | None = None

    def prepare(self) -> None:
        """Acquire the node-manager Lease, refuse dirty standing env, arm restore, and start worker listeners."""

        workers = self._control.sandbox_worker_nodes()
        if not workers:
            raise SmokeConfigurationError("no sandbox worker nodes found for guest egress exceptions scenario")
        self._fixture.record("guest_egress_workers", workers)

        release = self._control.acquire_node_manager_mutation()
        release_lease = self._scope.defer(
            "release the node-manager mutation lease", release, critical=True
        )
        standing = self._control.worker_guest_egress_env()
        self._fixture.record("guest_egress_env_before", standing)
        dirty = {key: value for key, value in standing.items() if value is not None}
        if dirty:
            raise SmokeConfigurationError(
                "worker node-manager already has guest egress exception env vars set "
                f"({dirty}); no Kind chart sets them, so an earlier run left them behind; unset them and rerun"
            )
        self._standing = dict(standing)
        # Armed before any write: restore owns the Lease and releases it only
        # once the standing env is back.
        self._restore = self._scope.defer(
            "restore worker node-manager guest egress exceptions",
            lambda: self._put_back(standing, release),
            critical=True,
        )
        release_lease.disarm()

        for worker in workers:
            self._scope.defer(
                f"stop guest egress test listeners on {worker}",
                lambda node=worker: self._control.stop_firewall_rules_destinations(node),
                critical=True,
            )
            self._control.start_firewall_rules_destinations(worker, DESTINATION, (BLOCKED_PORT, ALLOWED_PORT))

    def enable_exceptions(self) -> None:
        """Roll worker node-manager with non-empty allowDestinations and denyCidrs."""

        if self._restore is None:
            raise SmokeConfigurationError("prepare() must run before enabling guest egress exceptions")
        self._control.set_worker_guest_egress_env(ENFORCED_SETTINGS)
        self._fixture.record("guest_egress_env_enforced", dict(ENFORCED_SETTINGS))

    def restore_standing(self) -> None:
        """Restore standing node-manager guest egress env and release the mutation Lease."""

        if self._restore is None:
            raise SmokeConfigurationError("prepare() must run before restoring guest egress exceptions")
        self._restore.release()

    def create_guest(self) -> Ecw:
        return self._create_sandbox()

    def expect_reachable(self, guest: Ecw, port: int, *, stage: str) -> None:
        url = f"http://{DESTINATION}:{port}/"
        observed = guest.wait_for_network_access(
            url, timeout_seconds=30, probe_timeout_seconds=PROBE_TIMEOUT_SECONDS
        )
        self._fixture.record(f"reachable_{stage}_{guest.sandbox.sandbox_id}_{port}", observed.evidence())
        self._fixture.verify(
            any(sample.reachable for sample in observed.samples),
            f"the guest must reach {DESTINATION}:{port} ({stage})",
            sandbox_id=guest.sandbox.sandbox_id,
            probes=observed.evidence(),
        )

    def expect_blocked(self, guest: Ecw, port: int, *, stage: str) -> None:
        """Every connect to `DESTINATION:port` times out before TPROXY without completing."""

        command = BLOCKED_PROBE.format(
            timeout=PROBE_TIMEOUT_SECONDS,
            limit=2 * PROBE_TIMEOUT_SECONDS,
            url=f"http://{DESTINATION}:{port}/",
        )
        samples = []
        for _ in range(BLOCKED_SAMPLES):
            result = guest.sandbox.run(command, timeout=4 * PROBE_TIMEOUT_SECONDS)
            lines = result.stdout.strip().splitlines()
            samples.append(
                {
                    "exit_code": result.exit_code,
                    "time_connect": lines[0] if lines else None,
                    "curl_exit_code": next(
                        (line.removeprefix("rc=") for line in lines if line.startswith("rc=")),
                        None,
                    ),
                    "stderr": result.stderr[-300:],
                }
            )
        self._fixture.record(f"blocked_{stage}_{guest.sandbox.sandbox_id}_{port}", samples)
        self._fixture.verify(
            all(
                sample["curl_exit_code"] == str(CURL_TIMED_OUT)
                and sample["time_connect"] in ("0", "0.000000")
                for sample in samples
            ),
            f"the guest's connect to {DESTINATION}:{port} must time out without completing ({stage})",
            sandbox_id=guest.sandbox.sandbox_id,
            samples=samples,
        )

    def expect_no_operator_rules(self, guest: Ecw, *, stage: str) -> None:
        comments = self._read_pre_tproxy_comments(guest, stage=stage)
        operator = [comment for comment in comments if comment.startswith(OPERATOR_COMMENT_PREFIX)]
        self._fixture.verify(
            not operator,
            f"pre_tproxy_guardrails must contain no operator-egress rules ({stage})",
            sandbox_id=guest.sandbox.sandbox_id,
            operator_comments=operator,
            comments=comments,
        )

    def expect_enforced_operator_rules(self, guest: Ecw, *, stage: str) -> None:
        comments = self._read_pre_tproxy_comments(guest, stage=stage)
        operator = [comment for comment in comments if comment.startswith(OPERATOR_COMMENT_PREFIX)]
        self._fixture.verify(
            operator == [EXPECTED_ALLOW_COMMENT, EXPECTED_DENY_COMMENT],
            "pre_tproxy_guardrails must contain the configured operator allow and deny rules in order",
            sandbox_id=guest.sandbox.sandbox_id,
            expected=[EXPECTED_ALLOW_COMMENT, EXPECTED_DENY_COMMENT],
            actual=operator,
            comments=comments,
        )
        rfc1918_indices = [
            index for index, comment in enumerate(comments) if comment.startswith(RFC1918_COMMENT_PREFIX)
        ]
        self._fixture.verify(
            bool(rfc1918_indices),
            "pre_tproxy_guardrails must contain packaged RFC1918 drop rules",
            sandbox_id=guest.sandbox.sandbox_id,
            comments=comments,
        )
        allow_index = comments.index(EXPECTED_ALLOW_COMMENT)
        deny_index = comments.index(EXPECTED_DENY_COMMENT)
        self._fixture.verify(
            allow_index == rfc1918_indices[0] - 1,
            "operator allow rule must appear immediately before the first packaged RFC1918 drop",
            sandbox_id=guest.sandbox.sandbox_id,
            allow_index=allow_index,
            first_rfc1918_index=rfc1918_indices[0],
            comments=comments,
        )
        self._fixture.verify(
            deny_index == len(comments) - 1 and deny_index > rfc1918_indices[-1],
            "operator deny rule must appear after the packaged rules at the end of pre_tproxy_guardrails",
            sandbox_id=guest.sandbox.sandbox_id,
            deny_index=deny_index,
            last_rfc1918_index=rfc1918_indices[-1],
            comments=comments,
        )

    def _read_pre_tproxy_comments(self, guest: Ecw, *, stage: str) -> list[str]:
        placement = self._control.sandbox_pod_placement(guest.sandbox.sandbox_id)
        self._fixture.verify(
            placement is not None,
            f"sandbox {guest.sandbox.sandbox_id} must have a placed worker pod ({stage})",
            sandbox_id=guest.sandbox.sandbox_id,
        )
        assert placement is not None
        readback = self._control.guest_egress_guardrails_readback(placement.node_name, guest.sandbox.sandbox_id)
        self._fixture.verify(
            readback is not None,
            f"sandbox {guest.sandbox.sandbox_id} must have a slot network namespace on {placement.node_name} ({stage})",
            sandbox_id=guest.sandbox.sandbox_id,
            node=placement.node_name,
        )
        assert readback is not None
        evidence = vars(readback)
        self._fixture.record(f"guardrails_readback_{stage}_{readback.node_name}_{readback.netns}", evidence)
        failure = readback.stderr.lower()
        if "operation not permitted" in failure or "permission denied" in failure:
            raise InconclusiveSmoke(f"privilege is denied reading pre_tproxy_guardrails: {readback.stderr.strip()}")
        if readback.exit_code == 127:
            raise InconclusiveSmoke(f"cannot read pre_tproxy_guardrails on {readback.node_name}: nft is missing")
        self._fixture.verify(
            readback.exit_code == 0,
            f"pre_tproxy_guardrails chain must be readable on {readback.node_name} ({stage})",
            readback=evidence,
        )
        return pre_tproxy_rule_comments(readback)

    def _put_back(self, standing: Mapping[str, str | None], release: Callable[[], None]) -> None:
        self._control.set_worker_guest_egress_env(standing)
        self._fixture.record("guest_egress_env_restored", dict(standing))
        release()
