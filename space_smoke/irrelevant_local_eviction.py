"""Eviction of local sandboxes the cluster reports absent, proven live on a Kind worker.

node-ctl asks ClusterApi about every sandbox its node holds, and ClusterApi
reports the ids it has no `sandboxes` row for. node-ctl offers those to
sandbox-manager's `EvictClusterDeletedSandbox`, which removes the local row,
its cache directory and any runtime. For a `created`, `started` or other
non-terminal row both services require their own copy of
`SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED`: node-ctl only offers such a
row while its copy is on, and sandbox-manager refuses it while its copy is
off, with a trailer that names the switch. A `created` row must also be idle
for 601 s by `updated_at`; a resident one for the quiescence window by
`state_changed_at`, which Kind sets to 10 s.

The scenario scopes the switch to itself: the literal on the worker node-ctl
and sandbox-manager DaemonSets is captured, overridden, and put back in a
scenario phase, each under its own mutation Lease. node-ctl's copy is on for
the whole run and sandbox-manager's goes from off to on, so the off phase
shows sandbox-manager refusing on its own while node-ctl offers.

The rows the cluster has no record of come from sandbox-manager's own
`Create`, as root on the worker, for a fresh platform-user owner and a fresh
id (`create_cluster_absent_sandbox`); nothing is written to Postgres or to
sandbox-manager's database. The `created` row is never aged: it is made
first and the scenario's other phases run while its 601 s pass.

node-ctl backs an id off for 30 minutes after a refusal with no retry
horizon, which the disabled refusal is, and keeps that schedule in memory.
So node-ctl offers each row once in the off phase, and the positive evidence
that sandbox-manager refuses on its own is its answer to the same call made
directly; the two full runs after it bound how long the rows are seen kept.
Once sandbox-manager's copy is on, the scenario restarts the worker's
node-ctl pod, its switch still on, so the rows are offered again on its first
sync rather than half an hour later.

The observables are what an operator reads on the worker: `space-sbxmgr
list`, the sandbox's cache directory, and its Firecracker by pid and start
time. sandbox-manager's answer to the refused eviction is its own RPC
response. Logs are failure evidence only.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from space_smoke.capabilities import IrrelevantLocalEvictionControl, RuntimeProcess, SandboxPodBuild
from space_smoke.node_ctl_facets import sync_node_ctl_facet
from space_smoke.runtime import Compensation, ResourceScope, ScenarioTimedOut, SmokeConfigurationError

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

NODE_CTL = "node-ctl"
SANDBOX_MANAGER = "sandbox-manager"
# The facet whose full-scope run offers absent ids for eviction.
DESIRED_STATE_FACET = "sandbox-desired-state"
# node-ctl's poll (`DEFAULT_NODE_CTL_POLL_INTERVAL`, which Kind renders). A run
# asked for on demand waits behind one already running.
SYNC_SECONDS = 60
# sandbox-manager's floor for a `created` row (`CREATED_EVICTION_MIN_AGE`),
# measured from the row's `updated_at`.
CREATED_MIN_AGE_SECONDS = 601
# sandbox-manager tears an evicted sandbox down detached from the call; a
# resident one stops its runtime first.
TEARDOWN_SECONDS = 60
POLL_SECONDS = 5
# How often a wait for an eviction asks node-ctl for a run instead of waiting
# for its poll.
NUDGE_SECONDS = 30
RESTART_SECONDS = 180
_TRUTHY = frozenset({"1", "true", "yes", "on", "enabled"})


def _reads_on(value: str | None) -> bool:
    """The services' flag vocabulary (`pplx_space_env_vars::env_flag`, default off)."""

    return value is not None and value.strip().lower() in _TRUTHY


@dataclass(frozen=True)
class AbsentSandbox:
    """One local sandbox the cluster has no record of, and what it looked like when made."""

    node_name: str
    sandbox_id: str
    state: str
    # Monotonic times around the `Create`: its row's `updated_at` is no earlier
    # than `requested_at`, and was last written no later than `created_at`.
    requested_at: float
    created_at: float
    process: RuntimeProcess | None


class IrrelevantLocalEvictionAssertions:
    """Own the two switches and the absent sandboxes on one worker."""

    def __init__(self, fixture: KindEcw, control: IrrelevantLocalEvictionControl, scope: ResourceScope) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._standing: dict[str, str | None] = {}
        self._restores: dict[str, Compensation] = {}
        self._leases: list[Compensation] = []
        self._since_time = _since_now()
        self._sandbox_manager_restarted_at: float | None = None

    # --- the scoped switches ----------------------------------------------------

    @contextmanager
    def scoped_switches(self) -> Iterator[None]:
        """Put the standing literals back as the body unwinds, success or failure alike.

        The scope compensations stay armed as the backstop, but the cleanup
        window is too short to own two DaemonSet rollouts, so the restore runs
        here. A failed body's error is the one that propagates; a restore
        failure is attached to it as a note.
        """

        try:
            yield
        except BaseException as body_error:
            try:
                self.restore_standing()
            except Exception as restore_error:  # noqa: BLE001 - attached to the body's error below
                self._fixture.record("switch_restore_failure", repr(restore_error)[:1_000])
                body_error.add_note(
                    f"restoring the standing eviction opt-in also failed: {restore_error!r}; "
                    "the scope's restore compensations stay armed"
                )
            raise
        self.restore_standing()

    def take_switches(self, worker: str) -> None:
        """Hold both DaemonSets' Leases and capture their literals, both reading off."""

        for component, acquire in (
            (NODE_CTL, self._control.acquire_node_ctl_mutation),
            (SANDBOX_MANAGER, self._control.acquire_sandbox_manager_mutation),
        ):
            release = acquire()
            self._leases.append(
                self._scope.defer(f"release the {component} mutation lease", release, critical=True)
            )
        for component in (NODE_CTL, SANDBOX_MANAGER):
            standing = self._control.irrelevant_local_eviction_env(component)
            running = self._control.running_irrelevant_local_eviction_env(worker, component)
            self._standing[component] = standing
            self._fixture.record(f"{component}_opt_in_before", {"daemonset": standing, "running": running})
            # The chart renders it off, or not at all; on is what an earlier run
            # left behind, and capturing it would make it permanent.
            self._fixture.verify(
                not _reads_on(standing) and not _reads_on(running),
                f"the worker {component} already runs with the eviction opt-in on; an earlier run "
                "likely left it behind, so put it back off and rerun",
                daemonset=standing,
                running=running,
            )

    def set_switch(self, component: str, *, on: bool, workers: tuple[str, ...]) -> float:
        """Set one service's copy and return when its pods restarted with it, as a monotonic time."""

        if component not in self._standing:
            raise RuntimeError(f"{component}'s standing opt-in was not captured")
        if component not in self._restores:
            standing = self._standing[component]
            # Armed before the override: a set that half-applies is still put back.
            self._restores[component] = self._scope.defer(
                f"restore the standing {component} eviction opt-in",
                lambda: self._control.set_irrelevant_local_eviction_env(component, standing),
                critical=True,
            )
        value = "true" if on else "false"
        self._control.set_irrelevant_local_eviction_env(component, value)
        running = {node: self._control.running_irrelevant_local_eviction_env(node, component) for node in workers}
        self._fixture.verify(
            all(literal == value for literal in running.values()),
            f"the rolled worker {component} pods do not carry the scenario's opt-in",
            expected=value,
            running=running,
        )
        return time.monotonic()

    def enable_sandbox_manager(self, *, workers: tuple[str, ...]) -> None:
        self._sandbox_manager_restarted_at = self.set_switch(SANDBOX_MANAGER, on=True, workers=workers)

    def restore_standing(self) -> None:
        """Put each captured literal back and check it took; then release the Leases.

        sandbox-manager's copy goes back first, so no moment has it on with
        node-ctl's standing copy. A compensation is disarmed only once its
        restore is verified, and the Leases stay held until then.
        """

        for component in (SANDBOX_MANAGER, NODE_CTL):
            restore = self._restores.get(component)
            if restore is None:
                continue
            standing = self._standing[component]
            self._control.set_irrelevant_local_eviction_env(component, standing)
            after = self._control.irrelevant_local_eviction_env(component)
            self._fixture.verify(
                after == standing,
                f"the worker {component} DaemonSet did not come back to its standing opt-in",
                standing=standing,
                after=after,
            )
            restore.disarm()
            del self._restores[component]
        while self._leases:
            self._leases.pop().release()

    # --- the sandboxes ------------------------------------------------------------

    def control_build(self, sandbox_id: str) -> SandboxPodBuild:
        """The worker the scenario's own sandbox runs on, and the build it runs."""

        build = self._control.sandbox_pod_build(sandbox_id)
        self._fixture.verify(build is not None, "the scenario's sandbox has no single bound pod")
        assert build is not None
        return build

    def expect_control_resident(self, node_name: str, sandbox_id: str) -> None:
        state = self._control.node_sandbox_state(node_name, sandbox_id)
        self._fixture.verify(
            state == "started",
            "the worker no longer runs the scenario's sandbox, which the cluster still holds",
            node=node_name,
            state=state,
            failure_evidence=lambda: self._evidence(node_name, sandbox_id),
        )

    def create_absent(self, build: SandboxPodBuild, *, start: bool) -> AbsentSandbox:
        """A local sandbox of the control's build that the cluster has no record of.

        Its cleanup is armed before the create, by an id the scenario picks, so
        a reply lost after the row was made still leaves nothing behind.
        """

        node_name = build.node_name
        sandbox_id = str(uuid.uuid4())
        self._scope.defer(
            f"delete absent sandbox {sandbox_id} on {node_name}",
            lambda: self._delete_if_present(node_name, sandbox_id),
            critical=True,
        )
        requested_at = time.monotonic()
        self._control.create_cluster_absent_sandbox(
            node_name, sandbox_id, template=build.template, content_hash=build.content_hash, start=start
        )
        created_at = time.monotonic()
        expected = "started" if start else "created"
        state = self._control.node_sandbox_state(node_name, sandbox_id)
        process = self._control.sandbox_runtime_process(node_name, sandbox_id) if start else None
        self._fixture.verify(
            state == expected
            and self._control.sandbox_cache_dir_present(node_name, sandbox_id)
            and (process is not None) == start,
            f"sandbox-manager's create did not leave a {expected} sandbox with its cache directory"
            + (" and a live Firecracker" if start else ""),
            sandbox_id=sandbox_id,
            state=state,
            process=asdict(process) if process is not None else None,
            failure_evidence=lambda: self._evidence(node_name, sandbox_id),
        )
        absent = AbsentSandbox(node_name, sandbox_id, expected, requested_at, created_at, process)
        self._fixture.record(f"absent_{expected}", {"sandbox_id": sandbox_id, "node": node_name})
        return absent

    def _delete_if_present(self, node_name: str, sandbox_id: str) -> None:
        if self._control.node_sandbox_state(node_name, sandbox_id) is None:
            return
        result = self._control.node_sandbox_delete(node_name, sandbox_id, discard_reason=None)
        if result.returncode != 0 and self._control.node_sandbox_state(node_name, sandbox_id) is not None:
            raise RuntimeError(
                f"could not delete absent sandbox {sandbox_id} on {node_name}: {result.detail()[:500]}"
            )

    def expect_kept(self, sandbox: AbsentSandbox, message: str) -> None:
        """The row is in its state, its directory is there, and a started one runs the same process."""

        state = self._control.node_sandbox_state(sandbox.node_name, sandbox.sandbox_id)
        present = self._control.sandbox_cache_dir_present(sandbox.node_name, sandbox.sandbox_id)
        running = sandbox.process is None or self._control.runtime_process_alive(sandbox.node_name, sandbox.process)
        self._fixture.verify(
            state == sandbox.state and present and running,
            message,
            sandbox_id=sandbox.sandbox_id,
            expected_state=sandbox.state,
            state=state,
            cache_dir_present=present,
            process=asdict(sandbox.process) if sandbox.process is not None else None,
            process_alive=running,
            failure_evidence=lambda: self._evidence(sandbox.node_name, sandbox.sandbox_id),
        )

    # --- the off phase ----------------------------------------------------------

    def expect_refused_while_disabled(self, sandbox: AbsentSandbox) -> None:
        """sandbox-manager refuses the eviction node-ctl would send, naming the switch."""

        answer = self._control.evict_cluster_deleted_while_disabled(sandbox.node_name, sandbox.sandbox_id)
        self._fixture.record(f"disabled_refusal_{sandbox.state}", asdict(answer))
        self._fixture.verify(
            answer.code == "FAILED_PRECONDITION" and answer.disabled_marker,
            f"sandbox-manager did not refuse the {sandbox.state} sandbox's eviction as disabled",
            sandbox_id=sandbox.sandbox_id,
            answer=asdict(answer),
            failure_evidence=lambda: self._evidence(sandbox.node_name, sandbox.sandbox_id),
        )
        self.expect_kept(sandbox, f"the refused eviction removed the {sandbox.state} sandbox")

    def full_sync(self, node_name: str) -> float:
        """Run the worker's sandbox desired-state facet now; return once a run that started
        after this call has finished and succeeded, with a monotonic time no earlier than its end.

        A full-scope run is the one that asks ClusterApi about every local
        sandbox and offers the absent ones. A failed run fails the call: it
        may have stopped before the offers, and a check after it would show
        nothing.
        """

        sync = sync_node_ctl_facet(
            self._control, node_name, DESIRED_STATE_FACET, timeout=SYNC_SECONDS, wait=self._fixture.wait
        )
        self._fixture.verify(
            sync.completed_at is not None and sync.succeeded,
            f"worker node-ctl did not finish a successful on-demand {DESIRED_STATE_FACET} run "
            f"within {SYNC_SECONDS} s",
            node=node_name,
            before=asdict(sync.before),
            latest=asdict(sync.latest),
            failure_evidence=lambda: self._evidence(node_name),
        )
        assert sync.completed_at is not None
        return sync.completed_at

    def expect_kept_over_syncs(self, sandboxes: tuple[AbsentSandbox, ...], *, syncs: int) -> None:
        """Each sandbox unchanged after each of `syncs` full runs.

        node-ctl offered each one once, on its first run after the switch, and
        backs it off after the refusal; these runs bound how long it is seen
        kept while the created row ages.
        """

        for run in range(1, syncs + 1):
            node_name = sandboxes[0].node_name
            self.full_sync(node_name)
            for sandbox in sandboxes:
                self.expect_kept(
                    sandbox,
                    f"node-ctl's full run {run} with only its copy of the opt-in on removed or changed "
                    f"the {sandbox.state} sandbox",
                )
        self._fixture.record("kept_over_syncs", syncs)

    # --- the on phase -----------------------------------------------------------

    def restart_node_ctl(self, node_name: str) -> None:
        """Restart the worker's node-ctl, its switch still on, to drop its in-memory back-off."""

        pod = self._control.restart_node_service(node_name, NODE_CTL, timeout=RESTART_SECONDS)
        running = self._control.running_irrelevant_local_eviction_env(node_name, NODE_CTL)
        self._fixture.verify(
            _reads_on(running),
            "the restarted worker node-ctl does not carry the scenario's opt-in",
            pod=pod,
            running=running,
        )

    def wait_evicted(self, sandbox: AbsentSandbox, *, deadline: float) -> float:
        """Until `deadline` (monotonic): the row, the directory and the exact process are gone.

        node-ctl runs on its poll; a run is also asked for every
        `NUDGE_SECONDS`, and a request node-ctl does not take is not a
        verdict. Returns when the sandbox was seen gone.
        """

        nudged = 0.0
        while True:
            state = self._control.node_sandbox_state(sandbox.node_name, sandbox.sandbox_id)
            present = self._control.sandbox_cache_dir_present(sandbox.node_name, sandbox.sandbox_id)
            alive = sandbox.process is not None and self._control.runtime_process_alive(
                sandbox.node_name, sandbox.process
            )
            if state is None and not present and not alive:
                return time.monotonic()
            self._fixture.verify(
                time.monotonic() < deadline,
                f"the {sandbox.state} sandbox the cluster reports absent was not evicted with both "
                "copies of the opt-in on",
                sandbox_id=sandbox.sandbox_id,
                state=state,
                cache_dir_present=present,
                process=asdict(sandbox.process) if sandbox.process is not None else None,
                process_alive=alive,
                failure_evidence=lambda: self._evidence(sandbox.node_name, sandbox.sandbox_id),
            )
            if time.monotonic() - nudged >= NUDGE_SECONDS:
                nudged = time.monotonic()
                try:
                    self._control.reconcile_node_ctl_facet(sandbox.node_name, DESIRED_STATE_FACET)
                except (ScenarioTimedOut, SmokeConfigurationError):
                    raise
                except Exception as error:  # noqa: BLE001 - recorded; node-ctl's poll still runs
                    self._fixture.record("eviction_nudge_failure", f"{type(error).__name__}: {error}"[:500])
            self._fixture.wait(POLL_SECONDS)

    def resident_deadline(self) -> float:
        """node-ctl's first sync after its restart, one more, and the teardown."""

        return time.monotonic() + 2 * SYNC_SECONDS + TEARDOWN_SECONDS

    def created_deadline(self, created: AbsentSandbox) -> float:
        """The 601 s from the row's last write, two syncs after it, and the teardown.

        The last write is the create's, or sandbox-manager's restart should it
        have touched the row; the later of the two bounds both.
        """

        last_write = max(created.created_at, self._sandbox_manager_restarted_at or 0.0)
        return last_write + CREATED_MIN_AGE_SECONDS + 2 * SYNC_SECONDS + TEARDOWN_SECONDS

    def expect_created_kept_while_young(self, created: AbsentSandbox) -> None:
        """With both copies on, a `created` row younger than 601 s is still there.

        Its `updated_at` is no earlier than the create's request, so before
        601 s from then no eviction can be due. Past that the check proves
        nothing, and is skipped.
        """

        age = time.monotonic() - created.requested_at
        self._fixture.record("created_age_at_resident_eviction_seconds", round(age, 1))
        if age >= CREATED_MIN_AGE_SECONDS:
            self._fixture.record("created_young_check", "skipped: already past the minimum age")
            return
        self.expect_kept(created, "the created sandbox was evicted before its 601 s minimum age")
        self._fixture.record("created_young_check", "kept")

    def _evidence(self, node_name: str, *sandbox_ids: str) -> dict[str, object]:
        evidence: dict[str, object] = {
            "node_ctl_log": self._control.node_ctl_log(node_name, since_time=self._since_time)[-20_000:]
        }
        for sandbox_id in sandbox_ids:
            evidence[f"sandbox_manager_log_{sandbox_id}"] = self._control.sandbox_manager_log(
                sandbox_id, node_names=[node_name], since_time=self._since_time
            )[-200:]
        return evidence


def _since_now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
