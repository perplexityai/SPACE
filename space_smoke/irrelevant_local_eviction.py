"""Eviction of local sandboxes the cluster reports absent or superseded, proven live on a Kind worker.

node-ctl offers sandbox-manager's `EvictClusterDeletedSandbox` the local ids
ClusterApi reports absent. For a `created` or `started` row both services
need their own copy of `SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED`:
node-ctl offers such a row, with the lifecycle it observed, only while its
copy is on, and sandbox-manager refuses it while its copy is off, with a
trailer naming the switch, which node-ctl retries on its next sync rather
than backing the id off. A `created` row must also be idle for 601 s by the
later of its `updated_at` and `state_changed_at`; a resident one only for
Kind's 10 s quiescence.

Each DaemonSet's literal is captured under its own mutation Lease,
overridden, and put back in a scenario phase, or as the body unwinds on a
failure. The rows come from sandbox-manager's own `Create` as root, for a
fresh platform-user owner and id; for them nothing is written to Postgres
or to sandbox-manager's database. The observables are `space-sbxmgr list`, the
sandbox's cache directory and its Firecracker by pid and start time; logs
are failure evidence only.

A `created` row for a sandbox the cluster still has, started on the other
worker, is the `NOT_PLACED_HERE_NEVER_RAN` case: node-ctl reports it among
its local facts while its copy is on, ClusterApi names it irrelevant unless
the row's placement, lifecycle, restore lease or an active execution still
points here, and sandbox-manager evicts it through `EvictIrrelevantSandbox`
after the same 601 s. The row comes from the same `Create`, for the cluster
sandbox's id; the exclusion is the one Postgres write, the cluster row's
`target_node_id` pointed at this worker, compare-and-set and put back. That
eviction is also judged by its `local_eviction_completed` sandbox event.

A started sandbox the cluster still holds is offered to
`EvictIrrelevantSandbox` as `EXECUTION_SUPERSEDED` only when internal-api
also reports it: node-ctl sends its local facts only while its copy of the
opt-in is on, and internal-api answers them only while
`SPACE_INTERNAL_API_DELETED_PARTITION_ENABLED` reads on (unset is on). That
literal is captured under the public-API mutation Lease and put back the
same way. The runtime comes from the same `Create` and `Start`, at generation
2; the cluster's rows record that generation, retired, on the worker.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from space_smoke.capabilities import IrrelevantLocalEvictionControl, LocalEviction, SandboxPodPlacement
from space_smoke.node_ctl_facets import sync_node_ctl_facet
from space_smoke.runtime import Compensation, ResourceScope, ScenarioTimedOut, SmokeConfigurationError

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

NODE_CTL = "node-ctl"
SANDBOX_MANAGER = "sandbox-manager"
INTERNAL_API = "internal-api"
# sandbox-manager's `EvictReason::ExecutionSuperseded`, the event's `reason`.
EXECUTION_SUPERSEDED = "execution_superseded"
# The facet whose full-scope run offers absent ids for eviction.
DESIRED_STATE_FACET = "sandbox-desired-state"
# node-ctl's poll (`DEFAULT_NODE_CTL_POLL_INTERVAL`, which Kind renders); a run
# asked for on demand waits behind one already running.
SYNC_SECONDS = 60
# sandbox-manager's `CREATED_EVICTION_MIN_AGE`, plus the row clocks' one-second
# resolution and the reads either side of the `Create`.
CREATED_ELIGIBLE_SECONDS = 601 + 15
# Kind's `SPACE_SBX_CLUSTER_DELETED_QUIESCENCE_SECS` (10 s in values-kind.yaml)
# plus a small margin so the first switch-off sync sees the runtime quiescent.
QUIESCENCE_ELIGIBLE_SECONDS = 10 + 5
# An evicted sandbox is torn down detached from the call, a resident one
# stopping its runtime first.
TEARDOWN_SECONDS = 60
POLL_SECONDS = 5
# The route and execution generation `create_cluster_absent_sandbox` starts at.
FIXTURE_GENERATION = 2
# The event is written as the teardown ends; the log read may trail it.
EVENT_SECONDS = 60
NUDGE_SECONDS = 30
# sandbox-manager's `EvictReason::NotPlacedHereNeverRan`, as its eviction event names it.
NOT_PLACED_HERE_REASON = "not_placed_here_never_ran"


def _reads_on(value: str | None) -> bool:
    """The services' flag vocabulary (`pplx_space_env_vars::env_flag`, default off)."""

    return (value or "").strip().lower() in {"1", "true", "yes", "on", "enabled"}


def _gate_reads_on(value: str | None) -> bool:
    """internal-api's (`pplx_space_env_vars::env_destructive_gate`): unset is on, anything else must say so."""

    return value is None or _reads_on(value)


@dataclass(frozen=True)
class LocalSandbox:
    """One local sandbox made through sandbox-manager's own `Create`, as it was made."""

    node_name: str
    sandbox_id: str
    state: str
    # Monotonic, once `Create` returned: no earlier than the row's last write.
    created_at: float
    process: tuple[int, int] | None


AbsentSandbox = LocalSandbox


class IrrelevantLocalEvictionAssertions:
    """Own the two switches and the absent sandboxes on one worker."""

    def __init__(self, fixture: KindEcw, control: IrrelevantLocalEvictionControl, scope: ResourceScope) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._standing: dict[str, str | None] = {}
        self._restores: dict[str, Compensation] = {}
        self._leases: list[Compensation] = []
        self._record_put_back: Compensation | None = None
        self._recorded: tuple[str, str, str] | None = None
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
            self._leases.append(self._scope.defer(f"release the {component} mutation lease", release, critical=True))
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

    def take_partition_switch(self) -> None:
        """Hold the public-API Lease and capture internal-api's partition literal, reading on."""

        release = self._control.acquire_public_api_mutation()
        self._leases.append(self._scope.defer("release the public API mutation lease", release, critical=True))
        standing = self._control.deleted_partition_env()
        running = self._control.running_deleted_partition_envs()
        self._standing[INTERNAL_API] = standing
        self._fixture.record("internal_api_partition_before", {"deployment": standing, "running": running})
        # Unset is the shipped default; off is what an earlier run left behind.
        self._fixture.verify(
            _gate_reads_on(standing) and bool(running) and all(_gate_reads_on(value) for value in running),
            "internal-api already runs with its deleted partition off; put it back on and rerun",
            deployment=standing,
            running=running,
        )

    def _write_switch(self, component: str, value: str | None, *, restore: bool = False) -> None:
        if component == INTERNAL_API:
            self._control.set_deleted_partition_env(value, restore=restore)
        else:
            self._control.set_irrelevant_local_eviction_env(component, value)

    def _read_switch(self, component: str) -> str | None:
        if component == INTERNAL_API:
            return self._control.deleted_partition_env()
        return self._control.irrelevant_local_eviction_env(component)

    def set_partition(self, *, on: bool) -> None:
        """Set internal-api's partition switch; returns once every replica restarted with it."""

        value = "true" if on else "false"
        self._arm_restore(INTERNAL_API)
        self._write_switch(INTERNAL_API, value)
        running = self._control.running_deleted_partition_envs()
        self._fixture.verify(
            bool(running) and all(seen == value for seen in running),
            "the rolled internal-api pods do not carry the scenario's partition switch",
            expected=value,
            running=running,
        )

    def _arm_restore(self, component: str) -> None:
        standing = self._standing[component]
        if component not in self._restores:
            # Armed before the override: a set that half-applies is still put back.
            self._restores[component] = self._scope.defer(
                f"restore the standing {component} switch",
                lambda: self._write_switch(component, standing, restore=True),
                critical=True,
            )

    def set_switch(self, component: str, *, on: bool, worker: str) -> None:
        """Set one service's copy; returns once its pod on `worker` restarted with it."""

        self._arm_restore(component)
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
        """Put each captured literal back, sandbox-manager's first and internal-api's last,
        then release the Leases."""

        for component in (SANDBOX_MANAGER, NODE_CTL, INTERNAL_API):
            self.restore_switch(component)
        while self._leases:
            self._leases.pop().release()

    def restore_switch(self, component: str) -> None:
        """Put one captured literal back, if the scenario changed it; the Leases stay held."""

        restore = self._restores.get(component)
        if restore is None:
            return
        standing = self._standing[component]
        self._write_switch(component, standing, restore=True)
        after = self._read_switch(component)
        self._fixture.verify(
            after == standing,
            f"{component} did not come back to its standing switch",
            standing=standing,
            after=after,
        )
        # Disarmed only once verified.
        restore.disarm()
        del self._restores[component]

    # --- the sandboxes ------------------------------------------------------------

    def other_worker(self, worker: str) -> str:
        return self._control.other_sandbox_worker_node(worker)

    def worker_of(self, sandbox_id: str) -> str:
        placement = self._control.sandbox_pod_placement(sandbox_id)
        self._fixture.verify(placement is not None, "the scenario's sandbox has no single bound pod")
        assert placement is not None
        return placement.node_name

    def create_absent(self, worker: str, control_id: str, *, start: bool) -> LocalSandbox:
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
        return self._made(worker, sandbox_id, started=start)

    def record_retired_on(
        self, worker: str, sandbox_id: str, *, retired: SandboxPodPlacement, current: SandboxPodPlacement
    ) -> int:
        """Record `retired`'s generation, which the cluster retired under `current`'s, on `worker`.

        The fixture's runtime runs at generation 2 on a worker that never held
        the sandbox: the worker that ran a generation refuses to start it again
        once it tore it down. The name it held is put back, by a compensation
        armed before the write. Returns the generation.
        """

        generation = FIXTURE_GENERATION
        rows = self._control.sandbox_executions(sandbox_id)
        own = [row for row in rows if row.generation == generation]
        newer = [row for row in rows if row.generation == int(current.execution_generation)]
        self._fixture.record("executions", [asdict(row) for row in rows])
        self._fixture.verify(
            int(retired.execution_generation) == generation
            and int(current.execution_generation) > generation
            and current.node_name != worker
            and len(own) == 1
            and not own[0].active
            and len(newer) == 1
            and newer[0].active,
            f"the cluster did not retire generation {generation} under a newer active one on the other worker",
            retired=asdict(retired),
            current=asdict(current),
            executions=[asdict(row) for row in rows],
        )

        def put_back() -> None:
            self._control.set_retired_execution_node(sandbox_id, generation, retired.node_name)

        self._record_put_back = self._scope.defer(
            f"put back the node of {sandbox_id}'s generation {generation}", put_back, critical=True
        )
        self._recorded = (sandbox_id, retired.node_name, worker)
        held = self._control.set_retired_execution_node(sandbox_id, generation, worker)
        self._fixture.verify(
            held == retired.node_name,
            f"generation {generation} was not recorded on the worker that ran it, or was not rewritten",
            held=held,
            ran_on=retired.node_name,
        )
        return generation

    def put_back_retired_record(self) -> None:
        """Record the retired generation on the worker that ran it again."""

        if self._record_put_back is None or self._recorded is None:
            return
        sandbox_id, ran_on, recorded_on = self._recorded
        held = self._control.set_retired_execution_node(sandbox_id, FIXTURE_GENERATION, ran_on)
        self._fixture.verify(
            held == recorded_on,
            f"generation {FIXTURE_GENERATION} could not be put back on the worker that ran it",
            held=held,
            ran_on=ran_on,
        )
        self._record_put_back.disarm()
        self._record_put_back = None

    def start_superseded(self, worker: str, sandbox_id: str, *, like_id: str) -> LocalSandbox:
        """A started runtime of `sandbox_id`, of `like_id`'s build, on `worker`, at generation 2.

        The cluster-absent fixture, for an id the cluster holds; its cleanup
        is armed before the create.
        """

        self._fixture.verify(
            self._control.node_sandbox_state(worker, sandbox_id) is None,
            "the worker already holds the scenario's sandbox",
            worker=worker,
        )
        self._scope.defer(
            f"delete superseded runtime {sandbox_id} on {worker}",
            lambda: self._delete_if_present(worker, sandbox_id),
            critical=True,
        )
        node_name = self._control.create_cluster_absent_sandbox(like_id, sandbox_id, start=True)
        if node_name != worker:
            raise RuntimeError(f"superseded runtime {sandbox_id} was made on {node_name}, not {worker}")
        return self._made(worker, sandbox_id, started=True)

    def _made(self, worker: str, sandbox_id: str, *, started: bool) -> LocalSandbox:
        process = self._control.sandbox_runtime_process(worker, sandbox_id) if started else None
        sandbox = LocalSandbox(worker, sandbox_id, "started" if started else "created", time.monotonic(), process)
        self._fixture.verify(
            (process is not None) == started,
            "sandbox-manager's started create left no live Firecracker",
            sandbox_id=sandbox_id,
        )
        self._fixture.record(f"local_{sandbox.state}_{sandbox_id}", {"process": process})
        self.expect_kept((sandbox,), f"sandbox-manager's create did not leave a {sandbox.state} sandbox")
        return sandbox

    def create_unplaced(self, worker: str, control_id: str, placed_id: str) -> AbsentSandbox:
        """A `created` row on `worker` of the control's build for `placed_id`, which the cluster has
        started on another worker; cleanup armed before the create, as `create_absent`'s."""

        self._scope.defer(
            f"delete unplaced local sandbox {placed_id} on {worker}",
            lambda: self._delete_if_present(worker, placed_id),
            critical=True,
        )
        node_name = self._control.create_unplaced_local_sandbox(control_id, placed_id)
        if node_name != worker:
            raise RuntimeError(f"local sandbox {placed_id} was made on {node_name}, not {worker}")
        sandbox = AbsentSandbox(worker, placed_id, "created", time.monotonic(), None)
        self._fixture.record("unplaced_created", {"sandbox_id": placed_id, "worker": worker})
        self.expect_kept((sandbox,), "sandbox-manager's create did not leave a created sandbox")
        return sandbox

    def placement_of(self, sandbox_id: str) -> tuple[str | None, str | None]:
        """The cluster row's `(active_node_id, target_node_id)`; fails without a started row."""

        rows = self._control.sandbox_row_states([sandbox_id])
        self._fixture.verify(
            len(rows) == 1 and rows[0].lifecycle == "started",
            "the placed sandbox's cluster row is not started",
            rows=[asdict(row) for row in rows],
        )
        return rows[0].active_node_id, rows[0].target_node_id

    def expect_placed(self, sandbox_id: str, *, active: str, target: str | None) -> None:
        seen = self.placement_of(sandbox_id)
        self._fixture.verify(
            seen == (active, target),
            "the placed sandbox's cluster row does not name the expected nodes",
            expected={"active_node_id": active, "target_node_id": target},
            seen={"active_node_id": seen[0], "target_node_id": seen[1]},
        )

    @contextmanager
    def target_pointed_at(self, sandbox_id: str, node_id: str) -> Iterator[None]:
        """The started row's `target_node_id` on `node_id` for the body, then the captured value back.

        The put-back is armed before the write and is compare-and-set on
        `node_id`, so it never overwrites a target the system moved since.
        """

        _, standing = self.placement_of(sandbox_id)
        self._fixture.record("placed_target_before", standing)

        def put_back() -> None:
            if not self._control.point_sandbox_target_node(sandbox_id, standing, expected=node_id):
                _, now = self.placement_of(sandbox_id)
                if now != standing:
                    raise RuntimeError(f"sandbox {sandbox_id}'s target_node_id is {now}, not the standing {standing}")

        restore = self._scope.defer(f"put back sandbox {sandbox_id}'s target node", put_back, critical=True)
        self._fixture.verify(
            self._control.point_sandbox_target_node(sandbox_id, node_id, expected=standing),
            "the placed sandbox's target node changed before the exclusion was written",
            standing=standing,
        )
        yield
        put_back()
        restore.disarm()

    def expect_evicted_as_not_placed(self, sandbox: AbsentSandbox) -> LocalEviction:
        """`expect_gone`, then the worker's `local_eviction_completed` for it naming the reason."""

        self.expect_gone(
            (sandbox,),
            "a created sandbox the cluster places on another worker was not evicted with both opt-ins on "
            "and no exclusion",
        )
        deadline = time.monotonic() + TEARDOWN_SECONDS
        while True:
            events = self._control.local_evictions(
                sandbox.sandbox_id, sandbox.node_name, since_time=self._since_time
            )
            matching = [e for e in events if e.reason == NOT_PLACED_HERE_REASON and e.from_state == "created"]
            if matching:
                self._fixture.record("local_eviction_completed", asdict(matching[-1]))
                return matching[-1]
            self._fixture.verify(
                time.monotonic() < deadline,
                f"no local_eviction_completed event with reason {NOT_PLACED_HERE_REASON} from created",
                sandbox=asdict(sandbox),
                events=[asdict(e) for e in events],
                failure_evidence=lambda: self._evidence(sandbox.node_name, sandbox.sandbox_id),
            )
            self._fixture.wait(POLL_SECONDS)

    def _delete_if_present(self, node_name: str, sandbox_id: str) -> None:
        if self._control.node_sandbox_state(node_name, sandbox_id) is None:
            return
        result = self._control.node_sandbox_delete(node_name, sandbox_id, discard_reason=None)
        if result.returncode != 0 and self._control.node_sandbox_state(node_name, sandbox_id) is not None:
            raise RuntimeError(f"could not delete absent sandbox {sandbox_id} on {node_name}: {result.detail()[:500]}")

    def _observe(self, sandbox: LocalSandbox) -> dict[str, object]:
        return {
            "state": self._control.node_sandbox_state(sandbox.node_name, sandbox.sandbox_id),
            "cache_dir_present": self._control.sandbox_cache_dir_present(sandbox.node_name, sandbox.sandbox_id),
            "process_alive": sandbox.process is not None
            and self._control.runtime_process_alive(sandbox.node_name, sandbox.process),
        }

    def expect_kept(self, sandboxes: tuple[LocalSandbox, ...], message: str) -> None:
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

    def expect_gone(
        self,
        sandboxes: tuple[LocalSandbox, ...],
        message: str = "a sandbox the cluster reports absent was not evicted with both copies of the opt-in on",
    ) -> None:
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
                message,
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

    def expect_kept_after_full_sync(self, sandboxes: tuple[LocalSandbox, ...], message: str) -> None:
        """Prove the run happened, then allow any mistakenly submitted detached teardown to finish."""
        self.full_sync(sandboxes[0].node_name)
        deadline = time.monotonic() + TEARDOWN_SECONDS
        while True:
            self.expect_kept(sandboxes, message)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self._fixture.wait(min(POLL_SECONDS, remaining))

    def other_worker(self, worker: str) -> str:
        return self._control.other_sandbox_worker_node(worker)

    def node_id(self, worker: str) -> str:
        return self._control.kube_node_id(worker)

    def expect_evicted_as_superseded(self, sandbox: LocalSandbox, generation: int) -> None:
        """sandbox-manager's `local_eviction_completed` for the runtime names the reason and generation."""

        deadline = time.monotonic() + EVENT_SECONDS
        while True:
            events = self._control.local_evictions(sandbox.sandbox_id, sandbox.node_name, since_time=self._since_time)
            wanted = [
                event
                for event in events
                if event.reason == EXECUTION_SUPERSEDED
                and event.execution_generation == str(generation)
                and event.from_state == sandbox.state
                and event.local_path_present
            ]
            if wanted:
                self._fixture.record("local_eviction_completed", asdict(wanted[0]))
                return
            self._fixture.verify(
                time.monotonic() < deadline,
                "sandbox-manager reported no execution_superseded eviction of the superseded runtime",
                generation=generation,
                events=[asdict(event) for event in events],
                failure_evidence=lambda: self._evidence(sandbox.node_name, sandbox.sandbox_id),
            )
            self._fixture.wait(POLL_SECONDS)

    def expect_control_resident(self, worker: str, control_id: str) -> None:
        state = self._control.node_sandbox_state(worker, control_id)
        self._fixture.verify(
            state == "started",
            f"{worker} no longer runs sandbox {control_id}, which the cluster still holds",
            state=state,
            failure_evidence=lambda: self._evidence(worker, control_id),
        )

    # --- the off phase ----------------------------------------------------------

    def wait_created_eligible(self, created: LocalSandbox) -> None:
        """Until the created row is past its minimum age, so only the switch can refuse it."""

        remaining = created.created_at + CREATED_ELIGIBLE_SECONDS - time.monotonic()
        if remaining > 0:
            self._fixture.wait(remaining)
        self._fixture.record("created_age_seconds", round(time.monotonic() - created.created_at, 1))

    def wait_quiescent(self, sandbox: LocalSandbox) -> None:
        """Until the sandbox row is past Kind's 10 s quiescence window, so only switches can refuse it."""

        remaining = sandbox.created_at + QUIESCENCE_ELIGIBLE_SECONDS - time.monotonic()
        if remaining > 0:
            self._fixture.wait(remaining)
        self._fixture.record("quiescence_age_seconds", round(time.monotonic() - sandbox.created_at, 1))

    def expect_refused_while_disabled(self, sandbox: LocalSandbox) -> None:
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
