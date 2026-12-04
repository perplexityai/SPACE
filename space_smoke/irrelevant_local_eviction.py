"""Eviction of local sandboxes the cluster reports absent, proven live on a Kind worker.

node-ctl offers sandbox-manager's `EvictClusterDeletedSandbox` the local ids
ClusterApi reports absent. For a `created` or `started` row both services
need their own copy of `SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED`:
node-ctl offers such a row, with the lifecycle it observed, only while its
copy is on, and sandbox-manager refuses it while its copy is off, with a
trailer naming the switch, which node-ctl retries on its next sync rather
than backing the id off. A `created` row must also be idle for 601 s by the
later of its `updated_at` and `state_changed_at`; a resident one only for
Kind's 10 s quiescence. Neither clock can run from before sandbox-manager
took ownership of its store.

Each DaemonSet's literal is captured under its own mutation Lease,
overridden, and put back in a scenario phase, or as the body unwinds on a
failure. The rows come from sandbox-manager's own `Create` as root, for a
fresh platform-user owner and id; nothing is written to Postgres or to
sandbox-manager's database. The observables are `space-sbxmgr list`, the
sandbox's cache directory and its Firecracker by pid and start time; logs
are failure evidence only.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING

from space_smoke.capabilities import IrrelevantLocalEvictionControl
from space_smoke.node_ctl_facets import sync_node_ctl_facet
from space_smoke.runtime import Compensation, ResourceScope, ScenarioTimedOut, SmokeConfigurationError

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

NODE_CTL = "node-ctl"
SANDBOX_MANAGER = "sandbox-manager"
# The facet whose full-scope run offers absent ids for eviction.
DESIRED_STATE_FACET = "sandbox-desired-state"
# node-ctl's poll (`DEFAULT_NODE_CTL_POLL_INTERVAL`, which Kind renders); a run
# asked for on demand waits behind one already running.
SYNC_SECONDS = 60
# sandbox-manager's `CREATED_EVICTION_MIN_AGE`, plus the row clocks' one-second
# resolution and the reads either side of the `Create`.
CREATED_ELIGIBLE_SECONDS = 601 + 15
# An evicted sandbox is torn down detached from the call, a resident one
# stopping its runtime first.
TEARDOWN_SECONDS = 60
POLL_SECONDS = 5
NUDGE_SECONDS = 30


def _reads_on(value: str | None) -> bool:
    """The services' flag vocabulary (`pplx_space_env_vars::env_flag`, default off)."""

    return (value or "").strip().lower() in {"1", "true", "yes", "on", "enabled"}


@dataclass(frozen=True)
class AbsentSandbox:
    """One local sandbox the cluster has no record of, as it was made."""

    node_name: str
    sandbox_id: str
    state: str
    # Monotonic, once `Create` returned: no earlier than the row's last write.
    created_at: float
    process: tuple[int, int] | None


class IrrelevantLocalEvictionAssertions:
    """Own the two switches and the absent sandboxes on one worker."""

    def __init__(self, fixture: KindEcw, control: IrrelevantLocalEvictionControl, scope: ResourceScope) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._standing: dict[str, str | None] = {}
        self._overridden_workers: dict[str, str] = {}
        self._leases: dict[str, Compensation] = {}
        self._since_time = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    # --- the scoped switches ----------------------------------------------------

    @contextmanager
    def scoped_switches(self) -> Iterator[None]:
        """Put the standing literals back as the body unwinds, success or failure alike.

        The scope's compensations stay armed as the backstop, but its cleanup
        window cannot own two rollouts. The body's error propagates, with a
        failed restore attached as a note.
        """

        try:
            yield
        except BaseException as body_error:
            try:
                self.restore_standing()
            except Exception as restore_error:  # noqa: BLE001 - attached to the body's error below
                self._fixture.record("switch_restore_failure", repr(restore_error)[:1_000])
                body_error.add_note(f"restoring the standing eviction opt-in also failed: {restore_error!r}")
            raise
        self.restore_standing()

    def take_switches(self, worker: str) -> None:
        """Hold both DaemonSets' Leases and capture their literals, both reading off."""

        for component, acquire in (
            (NODE_CTL, self._control.acquire_node_ctl_mutation),
            (SANDBOX_MANAGER, self._control.acquire_sandbox_manager_mutation),
        ):
            release = acquire()
            self._leases[component] = self._scope.defer(
                f"restore the standing {component} eviction opt-in and release its mutation lease",
                partial(self._restore_and_release, component, release),
                critical=True,
            )
        for component in (NODE_CTL, SANDBOX_MANAGER):
            standing = self._control.irrelevant_local_eviction_env(component)
            running = self._control.running_irrelevant_local_eviction_env(worker, component)
            self._standing[component] = standing
            self._fixture.record(f"{component}_opt_in_before", {"daemonset": standing, "running": running})
            # The chart renders it off; on is what an earlier run left behind,
            # and capturing it would make it permanent.
            self._fixture.verify(
                not _reads_on(standing) and not _reads_on(running),
                f"the worker {component} already runs with the eviction opt-in on; put it back off and rerun",
                daemonset=standing,
                running=running,
            )

    def set_switch(self, component: str, *, on: bool, worker: str) -> None:
        """Set one service's copy; returns once its pod on `worker` restarted with it."""

        # Mark before the write, so a partial override still needs restoration.
        self._overridden_workers[component] = worker
        self._scope.redefer(self._leases[NODE_CTL], self._leases[SANDBOX_MANAGER])
        value = "true" if on else "false"
        self._control.set_irrelevant_local_eviction_env(component, value)
        running = self._control.running_irrelevant_local_eviction_env(worker, component)
        self._fixture.verify(
            running == value,
            f"the rolled worker {component} pod does not carry the scenario's opt-in",
            expected=value,
            running=running,
        )

    def restore_standing(self) -> None:
        """Restore and release each component independently, sandbox-manager first."""

        for component in (SANDBOX_MANAGER, NODE_CTL):
            lease = self._leases.get(component)
            if lease is not None:
                lease.release()

    def _restore_and_release(self, component: str, release: Callable[[], None]) -> None:
        worker = self._overridden_workers.get(component)
        if worker is not None:
            standing = self._standing[component]
            self._control.set_irrelevant_local_eviction_env(component, standing)
            after = self._control.irrelevant_local_eviction_env(component)
            running = self._control.running_irrelevant_local_eviction_env(worker, component)
            self._fixture.verify(
                after == standing and running == standing,
                f"the worker {component} did not come back to its standing opt-in",
                standing=standing,
                after=after,
                running=running,
            )
            del self._overridden_workers[component]
        # Leave the Lease to expire if restoration could not be verified.
        release()

    # --- the sandboxes ------------------------------------------------------------

    def worker_of(self, sandbox_id: str) -> str:
        placement = self._control.sandbox_pod_placement(sandbox_id)
        self._fixture.verify(placement is not None, "the scenario's sandbox has no single bound pod")
        assert placement is not None
        return placement.node_name

    def create_absent(self, worker: str, control_id: str, *, start: bool) -> AbsentSandbox:
        """A sandbox of the control's build on its worker that the cluster has no record of.

        Its cleanup is armed before the create, by an id the scenario picks, so
        a reply lost after the row was made still leaves nothing behind.
        """

        sandbox_id = str(uuid.uuid4())
        self._scope.defer(
            f"delete absent sandbox {sandbox_id} on {worker}",
            lambda: self._delete_if_present(worker, sandbox_id),
            critical=True,
        )
        node_name = self._control.create_cluster_absent_sandbox(control_id, sandbox_id, start=start)
        if node_name != worker:
            raise RuntimeError(f"absent sandbox {sandbox_id} was made on {node_name}, not {worker}")
        process = self._control.sandbox_runtime_process(worker, sandbox_id) if start else None
        sandbox = AbsentSandbox(worker, sandbox_id, "started" if start else "created", time.monotonic(), process)
        self._fixture.verify(
            (process is not None) == start,
            "sandbox-manager's started create left no live Firecracker",
            sandbox_id=sandbox_id,
        )
        self._fixture.record(f"absent_{sandbox.state}", {"sandbox_id": sandbox_id, "process": process})
        self.expect_kept((sandbox,), f"sandbox-manager's create did not leave a {sandbox.state} sandbox")
        return sandbox

    def _delete_if_present(self, node_name: str, sandbox_id: str) -> None:
        if self._control.node_sandbox_state(node_name, sandbox_id) is None:
            return
        result = self._control.node_sandbox_delete(node_name, sandbox_id, discard_reason=None)
        if result.returncode != 0 and self._control.node_sandbox_state(node_name, sandbox_id) is not None:
            raise RuntimeError(f"could not delete absent sandbox {sandbox_id} on {node_name}: {result.detail()[:500]}")

    def _observe(self, sandbox: AbsentSandbox) -> dict[str, object]:
        return {
            "state": self._control.node_sandbox_state(sandbox.node_name, sandbox.sandbox_id),
            "cache_dir_present": self._control.sandbox_cache_dir_present(sandbox.node_name, sandbox.sandbox_id),
            "process_alive": sandbox.process is not None
            and self._control.runtime_process_alive(sandbox.node_name, sandbox.process),
        }

    def expect_kept(self, sandboxes: tuple[AbsentSandbox, ...], message: str) -> None:
        """Each row in its state with its directory, and a started one running the same Firecracker."""

        for sandbox in sandboxes:
            seen = self._observe(sandbox)
            kept = {"state": sandbox.state, "cache_dir_present": True, "process_alive": sandbox.process is not None}
            self._fixture.verify(
                seen == kept,
                f"{message}: the {sandbox.state} sandbox",
                sandbox=asdict(sandbox),
                seen=seen,
                failure_evidence=lambda: self._evidence(sandbox.node_name, sandbox.sandbox_id),
            )

    def expect_gone(self, sandboxes: tuple[AbsentSandbox, ...]) -> None:
        """Within two node-ctl syncs and the teardown: no row, directory or old Firecracker.

        A full run is also asked for every `NUDGE_SECONDS`; one node-ctl does
        not take is not a verdict, its poll still runs.
        """

        deadline = time.monotonic() + 2 * SYNC_SECONDS + TEARDOWN_SECONDS
        gone = {"state": None, "cache_dir_present": False, "process_alive": False}
        node_name = sandboxes[0].node_name
        nudged = 0.0
        while True:
            seen = {s.state: self._observe(s) for s in sandboxes}
            if all(observed == gone for observed in seen.values()):
                return
            self._fixture.verify(
                time.monotonic() < deadline,
                "a sandbox the cluster reports absent was not evicted with both copies of the opt-in on",
                sandboxes=[asdict(s) for s in sandboxes],
                seen=seen,
                failure_evidence=lambda: self._evidence(node_name, *(s.sandbox_id for s in sandboxes)),
            )
            if time.monotonic() - nudged >= NUDGE_SECONDS:
                nudged = time.monotonic()
                try:
                    self._control.reconcile_node_ctl_facet(node_name, DESIRED_STATE_FACET)
                except (ScenarioTimedOut, SmokeConfigurationError):
                    raise
                except Exception as error:  # noqa: BLE001 - recorded; node-ctl's poll still runs
                    self._fixture.record("eviction_nudge_failure", f"{type(error).__name__}: {error}"[:500])
            self._fixture.wait(POLL_SECONDS)

    def expect_kept_after_full_sync(self, sandboxes: tuple[AbsentSandbox, ...], message: str) -> None:
        """Prove the run happened, then allow any mistakenly submitted detached teardown to finish."""
        self.full_sync(sandboxes[0].node_name)
        deadline = time.monotonic() + TEARDOWN_SECONDS
        while True:
            self.expect_kept(sandboxes, message)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self._fixture.wait(min(POLL_SECONDS, remaining))

    def expect_control_resident(self, worker: str, control_id: str) -> None:
        state = self._control.node_sandbox_state(worker, control_id)
        self._fixture.verify(
            state == "started",
            "the worker no longer runs the scenario's sandbox, which the cluster still holds",
            state=state,
            failure_evidence=lambda: self._evidence(worker, control_id),
        )

    # --- the off phase ----------------------------------------------------------

    def wait_created_eligible(self, created: AbsentSandbox) -> None:
        """Until the created row is past its minimum age, so only the switch can refuse it."""

        remaining = created.created_at + CREATED_ELIGIBLE_SECONDS - time.monotonic()
        if remaining > 0:
            self._fixture.wait(remaining)
        self._fixture.record("created_age_seconds", round(time.monotonic() - created.created_at, 1))

    def wait_manager_eligible(self) -> None:
        """After the manager rolls, wait out the new startup floor for the created row."""
        self._fixture.wait(CREATED_ELIGIBLE_SECONDS)

    def expect_refused_while_disabled(self, sandbox: AbsentSandbox) -> None:
        """sandbox-manager refuses the eviction node-ctl sends, observed lifecycle and all, naming the switch."""

        answer = self._control.evict_cluster_deleted_while_disabled(
            sandbox.node_name, sandbox.sandbox_id, sandbox.state
        )
        self._fixture.record(f"disabled_refusal_{sandbox.state}", asdict(answer))
        self._fixture.verify(
            answer.code == "FAILED_PRECONDITION" and answer.disabled_marker,
            f"sandbox-manager did not refuse the {sandbox.state} sandbox's eviction as disabled",
            sandbox_id=sandbox.sandbox_id,
            answer=asdict(answer),
            failure_evidence=lambda: self._evidence(sandbox.node_name, sandbox.sandbox_id),
        )

    def full_sync(self, worker: str) -> None:
        """Wait for a successful desired-state run after requesting full-scope reconciliation."""

        sync = sync_node_ctl_facet(
            self._control, worker, DESIRED_STATE_FACET, timeout=SYNC_SECONDS, wait=self._fixture.wait
        )
        self._fixture.verify(
            sync.succeeded,
            f"worker node-ctl did not finish a successful on-demand {DESIRED_STATE_FACET} run within {SYNC_SECONDS} s",
            before=asdict(sync.before),
            latest=asdict(sync.latest),
            failure_evidence=lambda: self._evidence(worker),
        )

    def _evidence(self, node_name: str, *sandbox_ids: str) -> dict[str, object]:
        evidence: dict[str, object] = {
            "node_ctl_log": self._control.node_ctl_log(node_name, since_time=self._since_time)[-20_000:]
        }
        for sandbox_id in sandbox_ids:
            evidence[f"sandbox_manager_log_{sandbox_id}"] = self._control.sandbox_manager_log(
                sandbox_id, node_names=[node_name], since_time=self._since_time
            )[-200:]
        return evidence
