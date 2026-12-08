"""The orphaned-sandbox reconciler's lost outcome, proven live on kind.

The cluster-controller reconciler `orphaned_sandboxes`
(crates/l40_api/cluster/controller/server/src/orphaned_sandboxes.rs) gives up
as lost (`failed`) a started sandbox whose pod is gone or terminated, that no
node reports and that nothing can restart, once every activity clock is older
than `SPACE_API_RECONCILER_LOST_IDLE_SECS`; until then it leaves the row as it
is. It runs dry-run on kind and reads its config once at startup, so the
scenario scopes a live config with a short idle period to itself: the
controller Deployment's reconciler env is captured, overridden, and put back
in a scenario phase, under the controller-mutation Lease the retention and
orphaned-restore-pod GC scenarios share.

The orphan is made the way a real cluster makes one: the sandbox's machine is
lost and replaced under the same name by one with an empty disk. The
scenario stops the worker and deletes its Node (`stop_kind_worker`), waits
for Kubernetes' pod garbage collector to delete the pod bound to it, and
starts the replacement (`start_kind_worker` with a new providerID); the node
that comes back reports nothing for the sandbox. Deleting only the pod would
not do: the node then reports the sandbox stopped, and the stopped
projection closes the row by another path. Starting the replacement before
the pod is collected would not either: the returning kubelet leaves the pod
`Failed` with no terminated containers, an unready pod, which keeps the row
on the quarantine path.

The observables are state: the stored lifecycle and the native `/v1` read,
the sandbox's execution rows, the node's observed-state row, the three
references the node terminate check reads, the sandbox's pods, and the
`sandbox_lost` and `sandbox_failed` events, a documented contract, polled
for and judged by their fields.
"""

from __future__ import annotations

import re
import time
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from space_smoke.capabilities import NodeHolds, OrphanedSandboxLostControl
from space_smoke.drain_v2 import fake_provider_id
from space_smoke.runtime import Compensation, ResourceScope

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

RECONCILER_ENABLED_ENV = "SPACE_ORPHANED_SANDBOX_RECONCILER_ENABLED"
RECONCILER_DRY_RUN_ENV = "SPACE_API_RECONCILER_DRY_RUN"
LOST_IDLE_ENV = "SPACE_API_RECONCILER_LOST_IDLE_SECS"
MAX_LOST_ENV = "SPACE_API_RECONCILER_MAX_LOST_PER_MINUTE"

# The only controller env this scenario may touch, and the closed vocabulary
# its overrides come from.
RECONCILER_ENV_KEYS: tuple[str, ...] = (
    RECONCILER_ENABLED_ENV,
    RECONCILER_DRY_RUN_ENV,
    LOST_IDLE_ENV,
    MAX_LOST_ENV,
)
_BOOLEAN_KEYS = frozenset({RECONCILER_ENABLED_ENV, RECONCILER_DRY_RUN_ENV})
_BOOLEAN_VALUES = frozenset({"true", "false"})
_COUNT_VALUE = re.compile(r"[1-9][0-9]{0,6}")

# The reconciler's fixed tick, and the floor its idle period clamps to.
TICK_SECONDS = 60
# Kubernetes deletes the pods of a deleted Node after a short quarantine.
POD_GC_TIMEOUT_SECONDS = 240
IDLE_FLOOR_SECONDS = 300
LOST_REASON = "orphaned_missing_pod_idle"
LOST_EVENT = "sandbox_lost"
# What ECW connect answers for a `failed` or `quarantined` sandbox
# (`teardown_lifecycle_connect_error` in crates/l40_api/api/src/routes/e2b).
FAILED_CONNECT_MESSAGE = "Failed to place sandbox"
FAILED_EVENT = "sandbox_failed"


def validate_reconciler_keys(keys: Iterable[str]) -> None:
    unknown = sorted(set(keys) - set(RECONCILER_ENV_KEYS))
    if unknown:
        raise ValueError(f"refusing non-reconciler controller env keys: {unknown}")


def validate_reconciler_overrides(overrides: Mapping[str, str]) -> None:
    """Refuse any key off the reconciler list and any value off the smoke vocabulary."""

    validate_reconciler_keys(overrides)
    for key, value in overrides.items():
        valid = (
            value in _BOOLEAN_VALUES
            if key in _BOOLEAN_KEYS
            else _COUNT_VALUE.fullmatch(value) is not None
        )
        if not valid:
            raise ValueError(f"refusing reconciler env value {value!r} for {key}")


def smoke_reconciler_env(*, idle_seconds: int) -> dict[str, str]:
    """Live, not dry-run, with an idle period a smoke budget can wait out."""

    if idle_seconds < IDLE_FLOOR_SECONDS:
        raise ValueError(f"the reconciler raises an idle period below {IDLE_FLOOR_SECONDS} s")
    return {
        RECONCILER_ENABLED_ENV: "true",
        RECONCILER_DRY_RUN_ENV: "false",
        LOST_IDLE_ENV: str(idle_seconds),
    }


def _since_now() -> str:
    # A couple of seconds of slack for the host/node clock and log flush.
    return (datetime.now(UTC) - timedelta(seconds=2)).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class Placement:
    """Where the sandbox ran before its worker was replaced."""

    node_name: str
    node_id: str
    pod_name: str


class OrphanedSandboxLostAssertions:
    """Scope a live reconciler to the scenario, orphan the sandbox, and judge the outcome."""

    def __init__(
        self, fixture: KindEcw, control: OrphanedSandboxLostControl, scope: ResourceScope
    ) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._release_lease: Compensation | None = None
        self._restore_env: Compensation | None = None
        self._standing: dict[str, str | None] | None = None
        self._idle_seconds: int | None = None
        self._since: str | None = None

    @property
    def _sandbox_id(self) -> str:
        return self._fixture.sandbox.sandbox_id

    # --- the scoped live config ------------------------------------------------

    @contextmanager
    def scoped_live_reconciler(self) -> Iterator[None]:
        """Put the standing env back as the body unwinds, success or failure alike.

        As for the orphaned-restore-pod GC: the scope's compensation stays
        armed as the failure backstop, but the cleanup window is too short to
        own a controller rollout, so the restore runs here. A body failure is
        the error that propagates, with a restore failure attached as a note.
        """

        try:
            yield
        except BaseException as body_error:
            try:
                self.restore_standing()
            except Exception as restore_error:  # noqa: BLE001 - attached to the body's error below
                self._fixture.record("reconciler_env_restore_failure", repr(restore_error)[:1_000])
                body_error.add_note(
                    f"restoring the standing orphaned-sandbox reconciler env also failed: {restore_error!r}; "
                    "the scope's restore compensation stays armed"
                )
            raise
        self.restore_standing()

    def go_live(self, *, idle_seconds: int) -> None:
        release = self._control.acquire_controller_mutation()
        self._release_lease = self._scope.defer(
            "release the controller mutation lease", release, critical=True
        )
        standing = self._control.orphaned_sandbox_reconciler_env()
        self._standing = standing
        self._fixture.record("reconciler_env_before", dict(standing))
        # Armed before the override: a set that half-applies is still put back.
        self._restore_env = self._scope.defer(
            "restore the standing orphaned-sandbox reconciler env",
            lambda: self._control.restore_orphaned_sandbox_reconciler_env(standing),
            critical=True,
        )
        self._since = _since_now()
        overrides = smoke_reconciler_env(idle_seconds=idle_seconds)
        self._control.set_orphaned_sandbox_reconciler_env(overrides)
        # The set awaits the controller rollout, so the running pods read
        # these knobs at startup.
        live = self._control.orphaned_sandbox_reconciler_env()
        expected = {**standing, **overrides}
        self._fixture.verify(
            live == expected,
            "the rolled cluster-controller does not carry the scenario's reconciler knobs",
            expected=expected,
            live=live,
        )
        self._fixture.record("reconciler_env_live", dict(live))
        self._idle_seconds = idle_seconds

    def restore_standing(self) -> None:
        """Put the captured env back now and check it took; then release the Lease."""

        if self._restore_env is not None:
            standing = self._standing
            if standing is None:
                raise RuntimeError("a restore compensation without a captured standing env")
            self._control.restore_orphaned_sandbox_reconciler_env(standing)
            after = self._control.orphaned_sandbox_reconciler_env()
            self._fixture.verify(
                after == standing,
                "the controller's reconciler env did not come back to its standing values",
                standing=standing,
                after=after,
            )
            self._restore_env.disarm()
            self._restore_env = None
        if self._release_lease is not None:
            release, self._release_lease = self._release_lease, None
            release.release()

    # --- the orphan -------------------------------------------------------------

    def record_placement(self) -> Placement:
        """The sandbox's node and pod, held by the node through its active node and
        its active execution; a started row needs no target node."""

        residency = self._control.sandbox_residency(self._sandbox_id)
        node_name = self._control.sandbox_node_name(self._sandbox_id)
        pods = [p for p in self._control.sandbox_pods(self._sandbox_id) if not p.deleting]
        self._fixture.verify(
            residency.lifecycle == "started"
            and residency.active_node_id is not None
            and node_name is not None
            and len(pods) == 1,
            "the sandbox is not started on one node with one live pod",
            lifecycle=residency.lifecycle,
            active_node_id=residency.active_node_id,
            node_name=node_name,
            pods=[(p.pod_name, p.phase) for p in pods],
        )
        assert residency.active_node_id is not None and node_name is not None
        placement = Placement(
            node_name=node_name, node_id=residency.active_node_id, pod_name=pods[0].pod_name
        )
        holds = self.holds(placement)
        self._fixture.verify(
            holds.active and holds.execution,
            "the node does not hold the started sandbox through its active node and execution",
            holds=asdict(holds),
        )
        self._fixture.record("holds_before", asdict(holds))
        self._fixture.record(
            "placement",
            {"node": placement.node_name, "node_id": placement.node_id, "pod": placement.pod_name},
        )
        return placement

    def holds(self, placement: Placement) -> NodeHolds:
        return self._control.sandbox_node_holds(
            self._sandbox_id, placement.node_id, placement.node_name
        )

    def replace_worker(self, placement: Placement) -> None:
        """Replace the sandbox's worker by a same-name machine with an empty disk,
        once Kubernetes has deleted the pod the gone machine's Node bound.

        The start is armed only once the stop has returned, so a cleanup never
        starts a worker that still runs; it is disarmed once the replacement
        is back and serving.
        """

        labels = self._control.kind_node_labels(placement.node_name)
        provider_id, instance = fake_provider_id()
        self._fixture.record("replacement_instance", instance)
        self._control.stop_kind_worker(placement.node_name)
        start = self._scope.defer(
            f"start Kind worker {placement.node_name} again as a same-name replacement",
            lambda: self._control.start_kind_worker(
                placement.node_name, dict(labels), timeout=300, provider_id=provider_id
            ),
            critical=True,
        )
        # The stop deleted the Node; Kubernetes' pod garbage collector then
        # deletes the pod bound to it, as it does for a machine that is gone.
        # The replacement starts only after that, so the pod is gone rather
        # than left terminated under the returning Node.
        self._wait_until_pod_gone(timeout=POD_GC_TIMEOUT_SECONDS)
        self._control.start_kind_worker(
            placement.node_name, dict(labels), timeout=300, provider_id=provider_id
        )
        start.disarm()

    def _wait_until_pod_gone(self, *, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while pods := self._control.sandbox_pods(self._sandbox_id):
            self._fixture.verify(
                time.monotonic() < deadline,
                "Kubernetes did not delete the pod bound to the deleted Node",
                pods=[(p.pod_name, p.phase, p.deleting) for p in pods],
            )
            self._fixture.wait(5)

    def wait_until_unreported(self, *, timeout: float) -> None:
        """Wait for the replacement's census to leave no node reporting the sandbox."""

        deadline = time.monotonic() + timeout
        while (observed := self._control.sandbox_observed_by(self._sandbox_id)) is not None:
            self._fixture.verify(
                time.monotonic() < deadline,
                "a node still reports the sandbox after its worker was replaced",
                observed_by=observed,
            )
            self._fixture.wait(5)

    def idle_age_seconds(self) -> float:
        """How long the sandbox has been idle by the reconciler's clocks."""

        return self._control.sandbox_idle_age_seconds(self._sandbox_id)

    def expect_kept(self, *, for_seconds: float) -> None:
        """For `for_seconds`, the row stays `started`, neither failed nor quarantined."""

        deadline = time.monotonic() + for_seconds
        while True:
            lifecycle = self._control.sandbox_lifecycle(self._sandbox_id)
            self._fixture.verify(
                lifecycle == "started",
                "the orphan left `started` before it had been idle for the idle period",
                lifecycle=lifecycle,
                idle_age_seconds=self.idle_age_seconds(),
                idle_seconds=self._idle_seconds,
            )
            if time.monotonic() >= deadline:
                return
            self._fixture.wait(10)

    def wait_until_failed(self, *, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        while (lifecycle := self._control.sandbox_lifecycle(self._sandbox_id)) != "failed":
            self._fixture.verify(
                lifecycle == "started" and time.monotonic() < deadline,
                "the idle orphan was not given up as lost",
                lifecycle=lifecycle,
                idle_age_seconds=self.idle_age_seconds(),
                idle_seconds=self._idle_seconds,
            )
            self._fixture.wait(10)

    def expect_given_up(self, placement: Placement, *, timeout: float) -> None:
        """Failed, reported lost on this path, with nothing left holding its node."""

        sandbox_id = self._sandbox_id
        state = self._control.native_sandbox_state(sandbox_id)
        self._fixture.verify(
            state == "failed", "the native read does not report the sandbox failed", state=state
        )
        since = self._since
        if since is None:
            raise RuntimeError("go_live() must run first")
        deadline = time.monotonic() + timeout
        for event_type in (LOST_EVENT, FAILED_EVENT):
            while not (
                matching := [
                    event
                    for event in self._control.controller_sandbox_events(
                        sandbox_id, event_type, since_time=since
                    )
                    if event.get("reason") == LOST_REASON
                ]
            ):
                self._fixture.verify(
                    time.monotonic() < deadline,
                    f"no {event_type} event with this path's reason",
                    reason=LOST_REASON,
                )
                self._fixture.wait(5)
            event = matching[0]
            self._fixture.verify(
                event.get("from_state") == "started" and event.get("to_state") == "failed",
                f"the {event_type} event does not describe started to failed",
                event={k: event.get(k) for k in ("from_state", "to_state", "reason", "source_node_id")},
            )
        active = [row for row in self._control.sandbox_executions(sandbox_id) if row.active]
        self._fixture.verify(
            not active,
            "the lost sandbox still has an active execution",
            active=[(row.generation, row.state) for row in active],
        )
        holds = self.holds(placement)
        self._fixture.verify(
            not (holds.active or holds.target or holds.execution),
            "the replaced node still holds the lost sandbox",
            holds=asdict(holds),
        )
        pods = self._control.sandbox_pods(sandbox_id)
        while [p for p in pods if not p.deleting]:
            self._fixture.verify(
                time.monotonic() < deadline,
                "a pod of the lost sandbox came back",
                pods=[(p.pod_name, p.phase) for p in pods],
            )
            self._fixture.wait(5)
            pods = self._control.sandbox_pods(sandbox_id)

    def expect_wake_rejected(self) -> None:
        """A reconnect gets the failed sandbox's rejection, not a wake."""

        try:
            self._fixture.sandbox.connect(timeout=60)
        except Exception as error:  # noqa: BLE001 - the rejection is the outcome under test
            self._fixture.verify(
                FAILED_CONNECT_MESSAGE in str(error),
                "a reconnect to the lost sandbox failed, but not with the failed sandbox's rejection",
                connect_error_type=type(error).__name__,
                connect_error=str(error)[:500],
            )
            return
        self._fixture.verify(False, "a reconnect to the lost sandbox was not rejected")
