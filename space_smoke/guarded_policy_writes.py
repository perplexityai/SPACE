"""Guarded cluster policy writes, proven live on a Kind restore.

With `SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES` on, the Internal API,
`space-api` and `space-cluster-controller` attach the reference of the policy
a sandbox's gateway is expected to install: each sandbox Pod they build
carries it in the `space.pplx.net/expected-network-policy-ref` annotation,
which the shim sends on `Create` and `Start`, and node-ctl passes it on each
`SetNetworkPolicy`. With `SPACE_REQUIRE_GUARDED_CLUSTER_POLICY_WRITES` on,
Sandbox Manager refuses a cluster write that carries none
(docs/configuration.md). A Pod already built keeps its reference, and
Sandbox Manager's `Start` accepts an earlier generation of the same owner's
policy.

The scenario sets emit on the three Deployments and then require on the
worker Sandbox Manager DaemonSet, under the public API mutation Lease, after
recording the standing literals on that Lease so the next holder's repair
puts them back if this run is killed. The restore puts them back in reverse
order and in a phase of its own; a failed body puts them back as it unwinds,
or in the scope's cleanup when the scenario timed out, and the Lease is
released last. One critical scope compensation runs
whatever part of that is left.

A reference is `cluster:sandbox:<sandbox uuid>:generation:<g>:sha256:<hex>`,
the hex being the SHA-256 of the policy's canonical JSON. The native
`GET /v1/sandboxes/{id}/network-policy` serves exactly those bytes, and its
ETag covers the generation, the override-or-inherited flag and the bytes, so
a reference is computed from that read and the generation the admin sandbox
read reports, bound together by the ETag.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from space_smoke.capabilities import ColdCreatePod, EcwSandbox, GuardedPolicyWritesControl
from space_smoke.runtime import Compensation, ResourceScope, ScenarioTimedOut

if TYPE_CHECKING:
    from space_smoke.fixtures import Ecw, KindEcw

EMIT_ENV = "SPACE_EMIT_GUARDED_CLUSTER_POLICY_WRITES"
REQUIRE_ENV = "SPACE_REQUIRE_GUARDED_CLUSTER_POLICY_WRITES"
EMIT_KEYS = tuple(f"{workload}:{EMIT_ENV}" for workload in ("internal-api", "controller", "api"))
REQUIRE_KEY = f"sandbox-manager:{REQUIRE_ENV}"
# What the Kind charts render for all four.
CHART_SETTINGS: Mapping[str, str | None] = {key: "false" for key in (*EMIT_KEYS, REQUIRE_KEY)}
ON_SETTINGS: Mapping[str, str | None] = {key: "true" for key in (*EMIT_KEYS, REQUIRE_KEY)}
POLL_SECONDS = 1


@dataclass(frozen=True)
class StoredPolicy:
    """The sandbox's stored policy document, its generation and the reference they name."""

    body: bytes
    document: dict[str, Any]
    generation: int
    ref: str


def policy_ref(sandbox_uuid: str, generation: int, body: bytes) -> str:
    return f"cluster:sandbox:{sandbox_uuid}:generation:{generation}:sha256:{hashlib.sha256(body).hexdigest()}"


def document_etag(generation: int, body: bytes, *, inherited: bool) -> str:
    """The ETag the native policy read sends for that generation, flag and body."""

    digest = hashlib.sha256(generation.to_bytes(8, "big", signed=True) + bytes([int(inherited)]) + body)
    return f'"{digest.hexdigest()[:32]}"'


def allowed_ips(document: Mapping[str, Any]) -> list[str]:
    egress = document.get("egress")
    allow = egress.get("allow") if isinstance(egress, dict) else None
    return sorted(str(rule.get("ip")) for rule in allow or () if isinstance(rule, dict) and rule.get("ip"))


class GuardedPolicyWritesAssertions:
    """Turn guarded cluster policy writes on for the scenario and read a sandbox's references."""

    def __init__(self, fixture: KindEcw, control: GuardedPolicyWritesControl, scope: ResourceScope) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._standing: dict[str, str | None] | None = None
        self._restore: Compensation | None = None
        self._settings_changed = False
        self._release_lease: Callable[[], None] | None = None

    # --- the scoped settings ------------------------------------------------------

    @contextmanager
    def scoped_settings(self) -> Iterator[None]:
        """Put the standing settings back as the body unwinds, success or failure alike.

        The scope's compensation stays armed as the backstop, and is what
        puts them back when the scenario's own timeout ended the body. A
        failed body's error is the one that propagates; a restore failure is
        attached to it as a note.
        """

        try:
            yield
        except ScenarioTimedOut:
            raise
        except BaseException as body_error:
            try:
                self.restore_standing()
            except Exception as restore_error:  # noqa: BLE001 - attached to the body's error below
                self._fixture.record("guarded_policy_writes_restore_failure", repr(restore_error)[:1_000])
                body_error.add_note(
                    f"restoring the standing guarded policy write settings also failed: {restore_error!r}; "
                    "the scope's restore compensation stays armed and releases the public API mutation lease last"
                )
            raise
        self.restore_standing()

    def take_settings(self) -> None:
        """Hold the public API Lease, capture the standing settings and arm their restore.

        Refuses settings other than the chart's: an earlier run left them,
        and capturing them as standing would make them permanent.
        """

        self._release_lease = self._control.acquire_public_api_mutation()
        self._restore = self._scope.defer(
            "restore the standing guarded policy write settings, then release the public API mutation lease",
            self._backstop,
            critical=True,
        )
        standing = self._control.guarded_policy_writes_env()
        self._fixture.record("guarded_policy_writes_env_before", standing)
        self._fixture.verify(
            standing == dict(CHART_SETTINGS),
            "the guarded policy write settings are not the chart's; an earlier run likely left them, "
            "so put the chart's back and rerun",
            standing=standing,
            chart=dict(CHART_SETTINGS),
        )
        # Set before any write: a change that half-applies is still put back.
        self._standing = standing
        self._settings_changed = True

    def turn_on(self) -> None:
        """Emit on for the three Deployments, then require on for every worker's Sandbox Manager."""

        if self._standing is None:
            raise RuntimeError("the settings were not taken")
        self._control.set_guarded_policy_writes_env(ON_SETTINGS, restore=False, record=self._standing)
        after = self._control.guarded_policy_writes_env()
        running = {node: self._control.running_guarded_policy_writes_require(node) for node in self.workers()}
        self._fixture.verify(
            after == dict(ON_SETTINGS) and all(value == "true" for value in running.values()),
            "the guarded policy write settings did not take",
            expected=dict(ON_SETTINGS),
            after=after,
            running_sandbox_manager_require=running,
        )

    def restore_standing(self) -> None:
        """Put the captured settings back now and check they took; then release the Lease."""

        self._finish_restore()
        if self._restore is not None:
            self._restore.disarm()
            self._restore = None

    def _backstop(self) -> None:
        self._finish_restore()
        self._restore = None

    def _finish_restore(self) -> None:
        if self._settings_changed:
            assert self._standing is not None
            self._control.set_guarded_policy_writes_env(self._standing, restore=True)
            after = self._control.guarded_policy_writes_env()
            self._fixture.verify(
                after == self._standing,
                "the guarded policy write settings did not come back to their standing values",
                standing=self._standing,
                after=after,
            )
            self._control.clear_guarded_policy_writes_env_record()
            self._settings_changed = False
        if self._release_lease is not None:
            # Cleared only once release() returns, so a failed release is retried by the backstop.
            self._release_lease()
            self._release_lease = None

    def workers(self) -> tuple[str, ...]:
        return tuple(sorted(self._control.sandbox_pool_nodes()))

    # --- the scheduler -------------------------------------------------------------

    @contextmanager
    def scheduler_paused(self) -> Iterator[None]:
        """kube-scheduler paused on the control plane while the body runs; resumed as it ends."""

        if self._release_lease is None:
            raise RuntimeError("pausing kube-scheduler needs the public API mutation lease the settings hold")
        nodes = self._control.control_plane_nodes()
        self._fixture.verify(bool(nodes), "no control-plane node hosting the scheduler")
        resume = self._scope.defer(
            "resume kube-scheduler", lambda: self._control.resume_kube_scheduler(nodes), critical=True
        )
        try:
            self._control.pause_kube_scheduler(nodes)
            yield
        finally:
            resume.release()

    # --- the sandbox ------------------------------------------------------------------

    def fixture_for(self, sandbox: EcwSandbox) -> Ecw:
        """An ECW fixture for another run-owned sandbox, sharing the scenario's sandbox collection."""

        from space_smoke.fixtures import Ecw

        return Ecw(self._fixture._context, sandbox, self._fixture._sandboxes)

    def cold_pod(self, sandbox_id: str) -> ColdCreatePod:
        """The sandbox's one Pod, required to be an on-demand cold create's."""

        pod = self._control.cold_create_pod(sandbox_id)
        self._fixture.verify(
            pod.is_cold,
            "the sandbox lacks unambiguous on-demand cold Pod provenance",
            sandbox_id=sandbox_id,
            pod_name=pod.pod_name,
            pod_uid=pod.pod_uid,
            rejected_provenance_markers=list(pod.rejected_markers),
        )
        return pod

    def set_policy(self, sandbox_id: str, policy: Mapping[str, object]) -> str:
        """Queue the admin update setting the sandbox's policy override; returns its operation id."""

        return self._control.set_sandbox_network_policy(sandbox_id, policy)

    def operation(self, operation_id: str) -> dict[str, Any]:
        return self._control.admin_operation(operation_id)

    # --- the sandbox's references --------------------------------------------------

    def stored_policy(self, sandbox_id: str, sandbox_uuid: str) -> StoredPolicy:
        """The stored override, with the generation its ETag confirms and the reference they name."""

        before = self._control.sandbox_network_policy_generation(sandbox_id)
        body, etag = self._control.sandbox_network_policy_document(sandbox_id)
        after = self._control.sandbox_network_policy_generation(sandbox_id)
        self._fixture.verify(
            before is not None and before == after and etag == document_etag(before, body, inherited=False),
            "the stored policy's ETag does not name an override at the generation the sandbox reports",
            generation_before=before,
            generation_after=after,
            etag=etag,
            body=body.decode("utf-8", "replace")[:2_000],
        )
        assert before is not None
        document = json.loads(body)
        return StoredPolicy(body, document, before, policy_ref(sandbox_uuid, before, body))

    def live_pods(self, sandbox_id: str) -> list[dict[str, Any]]:
        return [pod for pod in self._control.sandbox_pod_policy_refs(sandbox_id) if not pod["deleting"]]

    def wait_for(
        self,
        read: Callable[[], Any],
        done: Callable[[Any], bool],
        *,
        within: float,
        what: str,
        started: float | None = None,
        **details: Any,
    ) -> Any:
        """Read until `done` holds, by `within` s after `started` (default now).

        A read that ends after that deadline fails the wait whatever it
        returned; the failure names `what` and the last read.
        """

        deadline = (time.monotonic() if started is None else started) + within
        while True:
            value = read()
            remaining = deadline - time.monotonic()
            if remaining < 0:
                self._fixture.verify(False, f"{what} within {within:g} s", last=value, **details)
            if done(value):
                return value
            self._fixture.wait(min(POLL_SECONDS, remaining))

    def wait_until_restore_portable(self, sandbox_id: str, *, within: float) -> None:
        """Wait until a restore of `sandbox_id` can load its snapshot on any worker."""

        self.wait_for(
            lambda: self._control.restore_portable(sandbox_id),
            bool,
            within=within,
            what="the suspend snapshot did not become restorable on any worker",
            sandbox_id=sandbox_id,
        )

    def expect_installed(
        self,
        sandbox_id: str,
        ref: str,
        *,
        within: float,
        reads: int,
        why: str,
        started: float | None = None,
        node: str | None = None,
    ) -> None:
        """The gateway is ready with `ref` installed, then on `reads` more reads a second apart.

        Every read ends within `within` s of `started` (default now), and
        comes from the worker `node` when it's given.
        """

        started = time.monotonic() if started is None else started

        def read() -> Mapping[str, str]:
            return self._control.network_policy_state(sandbox_id)

        def installed(state: Mapping[str, str]) -> bool:
            return (
                state.get("state") == "ready"
                and state.get("installed_policy_ref") == ref
                and node in (None, state.get("node"))
            )

        first = self.wait_for(
            read,
            installed,
            within=within,
            started=started,
            what=f"the gateway was not ready with the expected reference installed {why}",
            expected=ref,
            node=node,
        )
        key = "_".join(why.split())
        self._fixture.record(f"installed_seconds_{key}", round(time.monotonic() - started, 1))
        observed = [first]
        for _ in range(reads):
            self._fixture.wait(POLL_SECONDS)
            observed.append(read())
        read_seconds = time.monotonic() - started
        self._fixture.record(f"installed_reads_{key}", observed)
        self._fixture.verify(
            all(installed(state) for state in observed) and read_seconds <= within,
            f"the gateway did not stay ready with the expected reference on repeated reads within {within:g} s {why}",
            expected=ref,
            node=node,
            observed=observed,
            read_seconds=round(read_seconds, 1),
        )

    def expect_route_pod_uid(self, sandbox_id: str, uid: str, *, why: str) -> None:
        """`space-sbxmgr health` on the sandbox's node names the Pod's metadata.uid."""

        named = self._control.sandbox_route_pod_uid(sandbox_id)
        self._fixture.verify(
            named == uid,
            f"space-sbxmgr health does not name the sandbox's Pod UID {why}",
            pod_uid=uid,
            named=named,
        )
