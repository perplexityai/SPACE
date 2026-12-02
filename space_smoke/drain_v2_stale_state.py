"""Stale state a v2 drain must survive, seeded on a real Kind worker.

A long-lived worker's records outlive what it holds. The scenarios here put
each shape in front of a v2 drain, drive the drain to its terminate
decision, and judge that decision:

- pins and placed rows the sealed node doesn't list don't hold it, unless a
  pinned sandbox has no copy anywhere, which holds it until the sandbox is
  deleted; and the terminate, the drained phase, the node-record delete and
  the admin holds read don't read more rows as there are more of them;
- a finished sandbox the catalog doesn't hold as ready and live, under the
  node's own artifact id, holds it, and so does a capture newer than the
  control plane's marker;
- a capture the drain's own suspend left while uploads are cut holds it
  until a ready, live row of that capture exists;
- a failed restore's remnant holds it while the node-side cleanup is off,
  and once the node is gone a wake restores the sandbox from the remote copy;

The real shapes are driven through the product: suspends, uploads, wakes, a
node-local delete, a cut object-store path. The rest, and every row at
scale, are written by the one helper, `space_smoke.stale_state_seed`, from a
real row a scenario drove. Each scenario re-checks its seeded shape at the
moment the drain reaches its terminate decision: a shape some loop repaired
first proves nothing, and the run ends inconclusive.

What the drain reads is measured with Postgres's own per-table tuple
counters (`seq_tup_read + idx_tup_fetch`) on `sandboxes`, `snapshots` and
`snapshot_storage_locations`, each around one operation, less what an idle
window of the same length read at the same seeded size: the rest of the
cluster's loops read those tables too.
"""

from __future__ import annotations

import re
import secrets
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from space_smoke.capabilities import DrainV2StaleStateControl
from space_smoke.drain_v2 import (
    STALL_ERROR_PREFIX,
    STATUS_DISPATCHED_FIELD,
    STATUS_FENCE_FIELD,
    TICK_SECONDS,
    DrainV2Assertions,
)
from space_smoke.runtime import Compensation, InconclusiveSmoke, ResourceScope
from space_smoke.stale_state_seed import MEASURED_TABLES, SeedOwner, StaleStateSeed

if TYPE_CHECKING:
    from space_smoke.fixtures import CommandSandboxFixture

# The node-side cleanup of a failed restore's remnant ships behind a
# default-off switch on the worker sandbox-manager, in effect only where
# `SPACE_NODE_MANAGED_BY` is `k8s`. The node-cleanup branch renders it from
# the chart value `abandonedRestoreCleanup.enabled`, which main's chart
# doesn't have, so a run that turns it on scopes the env it renders to the
# DaemonSet (`cleanup_switch`) and checks the running pods have it.
NODE_CLEANUP_SWITCH_ENV = "SPACE_SBXMGR_ABANDONED_RESTORE_CLEANUP"
# Whether the node-side cleanup switch exists in the sandbox-manager this
# bench runs: not on main. An assertion about what the cleanup does is
# recorded not applicable while it is False; the node-cleanup branch sets it.
NODE_CLEANUP_SWITCH_PRESENT = False
# Whether reverting a failed restore retires the sandbox's dependence on the
# node it failed on: read by the API, the cluster-controller and the
# internal API, each on its own; unset is off, and Kind's charts set none.
ABANDONED_RESTORE_RETIREMENT_ENV = "SPACE_ABANDONED_RESTORE_RETIREMENT_ENABLED"
# What a wake after a drain terminated the node a failed restore left a
# remnant on should find, once the node's row is gone: the target the fix
# sets, not any branch's behaviour today. The sandbox is placed on no node
# and its placement clock cleared, so the wake's selectors pick the remote
# copy. This is the one place it is said.
AFTER_FAILED_RESTORE_ROW = {"active_node_id": None, "target_node_id": None, "placement_changed_at": None}
# Kind evicts a worker's copy of a suspended sandbox two minutes after it was
# last used once a ready remote copy exists (`sandboxEviction.minIdleSecs` in
# the sandbox-manager chart), sealed or not. A scenario whose seeded shape is
# the worker's own copy lengthens that floor for itself (`eviction_held`),
# or the drain would finish because the copy went, not by its rule.
EVICTION_MIN_IDLE_ENV = "SPACE_SBX_EVICT_MIN_IDLE_SECS"
EVICTION_HELD_SECONDS = "86400"
SANDBOX_MANAGER_ENV_VALUES: dict[str, re.Pattern[str]] = {
    NODE_CLEANUP_SWITCH_ENV: re.compile(r"true|false"),
    EVICTION_MIN_IDLE_ENV: re.compile(r"[1-9][0-9]{1,5}"),
}
SANDBOX_MANAGER_ENV_KEYS: tuple[str, ...] = tuple(SANDBOX_MANAGER_ENV_VALUES)
# What the control plane's row of a sandbox the terminated worker pinned
# records once the node's row is gone, before anything wakes it. `cleared`
# is main's: the terminate's release takes every durable suspended row off
# the node (no active or target node, the placement clock cleared), its
# lifecycle and marker kept. `kept` would leave the pin and its clock as
# they were. Which one a drain that never reads pins gives is the
# control-plane change's to define; this is the one place it is said.
PIN_AFTER_NODE_GONE = "cleared"
# How long a wake after the terminate may take, from its request to `started`
# on the other worker: a restore from the remote copy (`WAKE_SECONDS`), and
# the dispatcher's retries of a refusal, with margin. A wake refused or still
# running past it fails the run.
WAKE_AFTER_TERMINATE_SECONDS = 300
# How the controller says a terminate didn't go through: the fence's
# require-empty check found rows naming the node (the node stays
# `terminating` and the next tick tries again), or the fresh check found the
# report unfinished (the node goes back to `drained`).
TERMINATE_HELD_PREFIX = "terminate held"
TERMINATE_REFUSED_PREFIX = "terminate refused"
# How long a terminate decision may take: the next tick, the fresh
# `DrainNode` call within its budget, the fence transaction, and its
# dispatch, with margin. A fence transaction that reads every pin row by
# row is what this bounds at scale, so it is not stretched for one.
TERMINATE_DECISION_SECONDS = 180
# A hold is watched for at least this long: several controller ticks.
HOLD_WATCH_SECONDS = 12 * TICK_SECONDS
# A hold must survive at least this many `:terminate` attempts.
HOLD_TERMINATE_ATTEMPTS = 2
# The random data a failed restore's resident gets on its disk, so the
# rootfs pull of its restore lasts long enough for the restore watch to cut
# it, and where: at most this many MiB, leaving 16 MiB of the guest's disk
# free (the seed template's disk has about 100 MiB free).
RESTORE_BALLAST_MIB = 256
RESTORE_BALLAST_DIR = "/var/tmp"
RESTORE_BALLAST = f"{RESTORE_BALLAST_DIR}/space-smoke-restore-ballast"
# How long a restore whose path was cut takes to fail: its transfer jobs
# retry before they give up (about 7.5 minutes measured on Kind), with margin.
RESTORE_FAILURE_SECONDS = 900
# A restore lease, and how long a run waits, with the path cut, for the
# control plane to revert a failed restore: past the transient-lifecycle
# sweeper's restoring-episode deadline (1800 s, unset on Kind) and its age
# (600 s on Kind), with margin.
RESTORE_LEASE_SECONDS = 600
REVERT_WAIT_SECONDS = 2100
# The stall bound a run that watches a hold scopes to the controller
# (`v2_controller(stall_bound=...)`): a held drain evacuates nothing, and
# past Kind's 180 s the stall mark would end the watch inconclusive.
HOLD_STALL_BOUND_SECONDS = 900
# How long an idle window lasts, and how long the drained phase is watched
# per seeded size: six controller ticks.
MEASURE_WINDOW_SECONDS = 6 * TICK_SECONDS
# How many admin holds reads one measurement makes, to lift their reads
# above the cluster's own.
HOLDS_READS_PER_MEASURE = 5
# Reads below this many rows are noise from the cluster's own loops, whatever
# their ratio says.
READS_NOISE_FLOOR = 20_000
# The most the measured reads may grow from the small seeded size to the
# large one, which is a hundred times larger.
READS_GROWTH_LIMIT = 3.0
# A terminate or node-record delete may read no more than this share of the
# rows seeded: a decision that reads each pin reads them all, at least once.
READS_SHARE_OF_SEEDED = 0.05


_UUID_IN_TEXT = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def reason_category(reason: str) -> str:
    """A pending entry's reason, as a category: its wording is display text,
    so only what it is about is read, never how it says it."""

    text = reason.lower()
    for category, words in (
        ("upload", ("upload", "remote", "backup")),
        ("publication", ("publish", "publication", "adopt")),
        ("restore", ("restor",)),
        ("transition", ("suspending", "settle", "transition")),
    ):
        if any(word in text for word in words):
            return category
    return "other" if text else "none"


@dataclass(frozen=True)
class Reads:
    """The tuple counters' growth over one window, and its length."""

    label: str
    by_table: dict[str, int]
    seconds: float

    @property
    def total(self) -> int:
        return sum(self.by_table.values())

    def own(self, idle: Reads) -> int:
        """What this window read beyond the idle window's rate."""

        rate = idle.total / idle.seconds if idle.seconds > 0 else 0.0
        return max(0, round(self.total - rate * self.seconds))

    def evidence(self, idle: Reads | None = None) -> dict[str, Any]:
        out: dict[str, Any] = {
            "by_table": self.by_table, "total": self.total, "seconds": round(self.seconds, 1),
        }
        if idle is not None:
            out["own"] = self.own(idle)
            out["idle_rate_per_second"] = round(idle.total / idle.seconds, 1) if idle.seconds else None
        return out


@dataclass
class TerminateDecision:
    """How a `:terminate` ended its decision: fenced, or held or refused, why."""

    dispatched: bool
    phase: str | None
    last_error: str | None
    seconds: float
    request: tuple[dict[str, str], str, str] | None = field(default=None, repr=False)


class StaleState:
    """A v2 drain of a worker carrying stale state, through `DrainV2Assertions`."""

    def __init__(
        self,
        fixture: CommandSandboxFixture,
        drain: DrainV2Assertions,
        control: DrainV2StaleStateControl,
        seed: StaleStateSeed,
        scope: ResourceScope,
    ) -> None:
        self._fixture = fixture
        self._drain = drain
        self._control = control
        self._seed = seed
        self._scope = scope
        self.tag = "r" + secrets.token_hex(6)
        self._owner: SeedOwner | None = None
        self._checks: dict[str, dict[str, Any]] = {}
        # How many clones of each group this run seeded.
        self.seeded: dict[str, int] = {}
        self._fixture.record("stale_seed_tag", self.tag)

    @property
    def drain(self) -> DrainV2Assertions:
        return self._drain

    @property
    def seed(self) -> StaleStateSeed:
        return self._seed

    @property
    def control(self) -> DrainV2StaleStateControl:
        return self._control

    # --- seeding ----------------------------------------------------------------

    def owner(self) -> SeedOwner:
        """The run's synthetic owner, made once; its removal, and every
        clone's, is armed first."""

        if self._owner is None:
            owner_box: list[SeedOwner] = []

            def remove() -> None:
                self._seed.remove_clones(self.tag)
                if owner_box:
                    self._seed.remove_owner(self.tag, owner_box[0])

            self._scope.defer("remove the stale seed's clones and owner", remove, critical=True)
            owner = self._seed.create_owner(self.tag)
            owner_box.append(owner)
            self._owner = owner
        return self._owner

    def clone_pins(
        self, template_id: str, group: str, count: int, *, marker: bool, durable: bool
    ) -> float:
        seconds = self._seed.clone_suspended(
            self._drain.bare_id(template_id), self._drain.node_id, self.owner(),
            tag=self.tag, group=group, count=count, marker=marker, durable=durable,
        )
        self.seeded[group] = self.seeded.get(group, 0) + count
        self._fixture.record(f"seeded_{group}_{count}", {"count": count, "insert_seconds": round(seconds, 1)})
        return seconds

    def clone_placed(self, template_id: str, group: str, count: int) -> float:
        seconds = self._seed.clone_started(
            self._drain.bare_id(template_id), self._drain.node_id, self._drain.node_name,
            self.owner(), tag=self.tag, group=group, count=count,
        )
        self.seeded[group] = self.seeded.get(group, 0) + count
        self._fixture.record(f"seeded_{group}_{count}", {"count": count, "insert_seconds": round(seconds, 1)})
        return seconds

    def remove_group(self, group: str) -> int:
        """Remove one group of this run's clones; how many went."""

        removed = self._seed.remove_clones(self.tag, group)
        self.seeded.pop(group, None)
        self._fixture.record(f"removed_{group}", removed)
        return removed

    def real_stale_pin(self, sandbox: Any) -> str:
        """Suspend a resident of the drained worker until its snapshot is
        durable, then delete it on the node only: the control plane's row
        still pins the worker, which holds nothing of it. Its bare id."""

        drain = self._drain
        sandbox.suspend()
        drain.expect_durable(sandbox.sandbox_id, timeout=180)
        bare = drain.bare_id(sandbox.sandbox_id)
        self.forget_on_node(bare)
        catalog = self._seed.catalog_state(bare)
        self._fixture.record(f"real_stale_pin_{bare}", catalog)
        self._fixture.verify(
            catalog["pin"] is not None and catalog["pin"]["target"] == drain.node_id,
            "the control plane's row of a sandbox deleted only on the node no longer pins the worker",
            sandbox_id=bare,
            catalog=catalog,
        )
        return bare

    def forget_on_node(self, sandbox_id: str, node_name: str | None = None) -> None:
        """Delete the sandbox on the drained worker only, or on `node_name`
        (`space-sbxmgr delete --blocking`), as a node that lost or evicted it
        leaves the control plane's row, and wait until its row there is
        gone."""

        bare = self._drain.bare_id(sandbox_id)
        node = node_name or self._drain.node_name
        result = self._control.node_sandbox_delete(node, bare, discard_reason=None)
        self._fixture.record(
            f"node_delete_{bare}", {"returncode": result.returncode, "detail": result.detail()[:500]}
        )
        self._fixture.verify(
            result.returncode == 0,
            "the node-local delete of a sandbox failed",
            sandbox_id=bare,
            detail=result.detail()[:500],
        )
        deadline = time.monotonic() + 120
        while (observed := self._control.node_sandbox_state(node, bare)) is not None:
            self._fixture.verify(
                time.monotonic() < deadline,
                "the node's row of the sandbox never went",
                sandbox_id=bare,
                node=node,
                node_state=observed,
            )
            self._fixture.wait(3)

    # --- measuring ----------------------------------------------------------------

    def _delta(self, before: Mapping[str, int], after: Mapping[str, int]) -> dict[str, int]:
        return {table: after.get(table, 0) - before.get(table, 0) for table in MEASURED_TABLES}

    def idle(self, label: str, seconds: float = MEASURE_WINDOW_SECONDS) -> Reads:
        """What the cluster's own loops read in a window of `seconds`."""

        before = self._seed.tuple_counters()
        started = time.monotonic()
        self._fixture.wait(seconds)
        after = self._seed.tuple_counters(settle=False)
        reads = Reads(label, self._delta(before, after), time.monotonic() - started)
        self._fixture.record(f"reads_{label}", reads.evidence())
        return reads

    def begin_reads(self) -> tuple[dict[str, int], float]:
        """Open a measured window: the settled counters, and when it began.
        The settling wait falls outside the window."""

        return self._seed.tuple_counters(), time.monotonic()

    def end_reads(self, label: str, begun: tuple[dict[str, int], float]) -> Reads:
        """Close a window `begin_reads` opened; what it read."""

        before, started = begun
        seconds = time.monotonic() - started
        reads = Reads(label, self._delta(before, self._seed.tuple_counters()), seconds)
        self._fixture.record(f"reads_{label}", reads.evidence())
        return reads

    def holds_reads(self, label: str) -> Reads:
        """`HOLDS_READS_PER_MEASURE` admin holds reads of the drained node."""

        timings: list[Any] = []
        begun = self.begin_reads()
        for _ in range(HOLDS_READS_PER_MEASURE):
            started = time.monotonic()
            try:
                self._control.admin_node_holds(self._drain.node_id)
            except Exception as error:  # noqa: BLE001 - a failed read is this measurement's evidence
                timings.append({"error": repr(error)[:300], "seconds": round(time.monotonic() - started, 2)})
                continue
            timings.append(round(time.monotonic() - started, 2))
        reads = self.end_reads(label, begun)
        self._fixture.record(f"holds_read_seconds_{label}", timings)
        failed = [timing for timing in timings if isinstance(timing, dict)]
        self.check(
            f"{label}_answered", not failed, "the admin holds read failed", failures=failed
        )
        return reads

    def drained_window(self, label: str, seconds: float = MEASURE_WINDOW_SECONDS) -> Reads:
        """The drained node's ticks over `seconds`: the node must still be
        `drained` at both ends."""

        self._fixture.verify(
            self._drain.drain_phase() == "drained",
            "the node was not drained when its drained ticks were measured",
            drain_phase=self._drain.drain_phase(),
        )
        begun = self.begin_reads()
        self._fixture.wait(seconds)
        reads = self.end_reads(label, begun)
        self._fixture.verify(
            self._drain.drain_phase() == "drained",
            "the node left drained while its drained ticks were measured",
            drain_phase=self._drain.drain_phase(),
        )
        return reads

    def expect_flat_check(self, what: str, small: Reads, small_idle: Reads, large: Reads, large_idle: Reads,
                    *, sizes: tuple[int, int]) -> None:
        """`what` reads no more at the large seeded size than the growth
        limit allows over the small one, each less its idle window."""

        own_small, own_large = small.own(small_idle), large.own(large_idle)
        ratio = own_large / max(own_small, READS_NOISE_FLOOR)
        evidence = {
            "small": {"seeded": sizes[0], **small.evidence(small_idle)},
            "large": {"seeded": sizes[1], **large.evidence(large_idle)},
            "ratio": round(ratio, 2),
            "limit": READS_GROWTH_LIMIT,
            "noise_floor": READS_NOISE_FLOOR,
        }
        self.check(
            f"{what}_reads_flat",
            ratio <= READS_GROWTH_LIMIT,
            f"{what} read more rows as more stale rows named the node",
            **evidence,
        )

    def expect_bounded_check(self, what: str, reads: Reads, idle: Reads, *, seeded: int,
                       cap_seconds: float) -> None:
        """`what`, measured once at the large seeded size, read no more than
        a small share of the rows seeded, less its idle window, and ended
        within `cap_seconds`."""

        own = reads.own(idle)
        bound = max(READS_NOISE_FLOOR, round(READS_SHARE_OF_SEEDED * seeded))
        evidence = {"seeded": seeded, "bound": bound, "cap_seconds": cap_seconds, **reads.evidence(idle)}
        self.check(
            f"{what}_reads_bounded",
            own <= bound,
            f"{what} read a number of rows that grows with the stale rows naming the node",
            **evidence,
        )
        self.check(
            f"{what}_within_cap",
            reads.seconds <= cap_seconds,
            f"{what} took longer than its cap with stale rows naming the node",
            **evidence,
        )

    # --- the terminate decision ---------------------------------------------------

    def terminate_decision(
        self, *, timeout: float = TERMINATE_DECISION_SECONDS, request: bool = True
    ) -> TerminateDecision:
        """`:terminate` (unless `request` is off and one is in flight), then
        wait until the controller dispatches the termination, holds it, or
        refuses it."""

        drain = self._drain
        started = time.monotonic()
        before = drain.last_error()
        pending = drain.request_terminate() if request else None
        deadline = started + timeout
        while True:
            status = drain.status()
            phase = drain.drain_phase()
            error = drain.last_error()
            if status.get(STATUS_DISPATCHED_FIELD) is not None:
                return TerminateDecision(True, phase, error, time.monotonic() - started, pending)
            fresh = error is not None and error != before
            if fresh and (
                error.startswith(TERMINATE_HELD_PREFIX) or error.startswith(TERMINATE_REFUSED_PREFIX)
            ):
                return TerminateDecision(False, phase, error, time.monotonic() - started, pending)
            if time.monotonic() >= deadline:
                return TerminateDecision(False, phase, error, time.monotonic() - started, pending)
            self._fixture.wait(2)

    def expect_terminated(self, decision: TerminateDecision, *, failure: str, **evidence: Any) -> None:
        """The decision dispatched the termination; else `failure`, with why."""

        self._fixture.record(
            "terminate_decision",
            {
                "dispatched": decision.dispatched, "phase": decision.phase,
                "last_error": decision.last_error, "seconds": round(decision.seconds, 1),
            },
        )
        self._fixture.verify(
            decision.dispatched,
            failure,
            drain_phase=decision.phase,
            drain_last_error=decision.last_error,
            **evidence,
        )

    def finish(self, decision: TerminateDecision, *, on_step: Callable[[str], None] | None = None) -> None:
        """The rest of a dispatched terminate (`DrainV2Assertions.finish_terminate`)."""

        assert decision.request is not None
        labels, provider_id, replacement = decision.request
        self._drain.finish_terminate(
            labels, provider_id, replacement,
            started=time.monotonic() - decision.seconds, on_step=on_step,
        )

    # --- holds ----------------------------------------------------------------------

    def _named(self, sandbox_id: str, artifact_id: str | None) -> dict[str, Any]:
        """Where the stored report, the node's full one, names the sandbox:
        evacuated with its artifact, among the evacuations not recorded, or
        pending, with the pending entry's wait and whether its reason says
        anything. `drain_last_error` lists only the first few sandboxes, so
        it is never read for the name."""

        bare = self._drain.bare_id(sandbox_id)
        stored = self._drain.stored_report()
        evacuated = [
            entry for entry in stored.get("evacuated") or []
            if isinstance(entry, Mapping) and str(entry.get("sandbox_id")) == bare
        ]
        pending = [
            entry for entry in stored.get("pending") or []
            if isinstance(entry, Mapping) and str(entry.get("sandbox_id")) == bare
        ]
        return {
            "evacuated_with_artifact": any(
                artifact_id is None or str(entry.get("artifact_id")) == artifact_id for entry in evacuated
            ) and bool(evacuated),
            "unrecorded": any(
                isinstance(entry, Mapping) and str(entry.get("sandbox_id")) == bare
                for entry in stored.get("unrecorded") or []
            ),
            "pending": bool(pending),
            "pending_wait": [str(entry.get("wait")) for entry in pending],
            "pending_reason_given": all(str(entry.get("reason") or "").strip() for entry in pending),
        }

    def expect_holds(
        self,
        sandbox_id: str,
        *,
        artifact_id: str | None,
        listed: str,
        shape: Callable[[], str | None],
        others: Sequence[str] = (),
        watch_seconds: float = HOLD_WATCH_SECONDS,
        attempts: int = HOLD_TERMINATE_ATTEMPTS,
        pending_wait: str | None = None,
        observe: Callable[[], Mapping[str, Any]] | None = None,
        allow_stall: bool = False,
    ) -> dict[str, Any]:
        """The drain holds the node for the seeded sandbox: across
        `watch_seconds` and at least `attempts` `:terminate`s, nothing fences
        or dispatches a termination and the node's row stays. Each read must
        show the hold for the stated reason in the stored report, the node's
        full one: it lists the sandbox `listed` (`evacuated`, with
        `artifact_id`, among the evacuations not recorded; or `pending`, its
        reason given, and with `pending_wait` its wait, the category of what
        it waits on). Once a `:terminate` was accepted and the node is back in
        `drained`, `drain_last_error` must be non-empty and start with the
        terminate's refusal; its wording, and which sandboxes it lists, are
        not read. With `allow_stall`, a watch longer than any stall bound a
        run can scope records when the drain was marked stalled, which
        changes nothing else, instead of ending inconclusive. `shape` re-reads the
        seeded state and says how it changed, if it did; a repaired shape, a
        stall, a node-wide blocker or a pending sandbox outside `others` ends
        the run inconclusive. Returns what was seen."""

        drain = self._drain
        bare = drain.bare_id(sandbox_id)
        allowed = {bare, *(drain.bare_id(other) for other in others)}
        until = time.monotonic() + watch_seconds
        answers: list[dict[str, Any]] = []
        reads = 0
        last_attempt = 0.0
        accepted = False
        stalled_at: int | None = None
        samples: list[dict[str, Any]] = []
        while True:
            status = drain.status()
            phase = drain.drain_phase()
            error = drain.last_error() or ""
            self._fixture.verify(
                status.get(STATUS_FENCE_FIELD) is None
                and status.get(STATUS_DISPATCHED_FIELD) is None
                and self._control.node_row_exists(drain.node_id),
                "the drain fenced or terminated a node that still holds the seeded sandbox's state",
                sandbox_id=bare,
                drain_phase=phase,
                drain_last_error=error,
                fence=status.get(STATUS_FENCE_FIELD),
                dispatched_at=status.get(STATUS_DISPATCHED_FIELD),
            )
            changed = shape()
            if changed is not None:
                raise InconclusiveSmoke(f"the seeded shape changed before the decision: {changed}")
            stored = drain.stored_report()
            if error.startswith(STALL_ERROR_PREFIX):
                if not allow_stall:
                    raise InconclusiveSmoke(f"the drain stalled while it was watched holding: {error}")
                stalled_at = stalled_at if stalled_at is not None else round(time.monotonic() - (until - watch_seconds))
            if stored.get("blocked"):
                raise InconclusiveSmoke(
                    f"a node-wide blocker held the drain, not the seeded sandbox: {stored['blocked']}"
                )
            strangers = sorted(
                str(entry.get("sandbox_id")) for entry in stored.get("pending") or []
                if isinstance(entry, Mapping) and str(entry.get("sandbox_id")) not in allowed
            )
            if strangers:
                raise InconclusiveSmoke(f"sandboxes outside the run are pending on the node: {strangers}")
            named = self._named(bare, artifact_id)
            by_report = (
                named["evacuated_with_artifact"] and named["unrecorded"]
                if listed == "evacuated"
                else named["pending"]
                and named["pending_reason_given"]
                and (pending_wait is None or set(named["pending_wait"]) == {pending_wait})
            )
            self._fixture.verify(
                by_report,
                "the drain holds the node, but its report doesn't name the seeded sandbox for it",
                sandbox_id=bare,
                artifact_id=artifact_id,
                listed=listed,
                pending_wait=pending_wait,
                named=named,
                drain_phase=phase,
                drain_last_error=error,
                stored_report=stored,
            )
            if accepted and phase == "drained":
                self._fixture.verify(
                    error.startswith(TERMINATE_REFUSED_PREFIX),
                    "a :terminate the drain refused left no refusal in drain_last_error",
                    sandbox_id=bare,
                    drain_last_error=error,
                    terminate_answers=answers,
                )
            reads += 1
            pending_entry = next(
                (entry for entry in stored.get("pending") or [] if str(entry.get("sandbox_id")) == bare), None
            )
            samples.append({
                "at": round(time.monotonic() - (until - watch_seconds)),
                "drain_phase": phase,
                "wait": pending_entry and pending_entry.get("wait"),
                "reason_category": reason_category(str((pending_entry or {}).get("reason") or "")),
                **(dict(observe()) if observe is not None else {}),
            })
            now = time.monotonic()
            if now - last_attempt >= 2 * TICK_SECONDS and len(answers) < attempts + 2:
                code = drain.terminate_status()
                answers.append({"status": code, "phase": phase, "at": round(now - (until - watch_seconds))})
                accepted = accepted or code in (200, 202)
                last_attempt = now
            if now >= until and len(answers) >= attempts:
                break
            self._fixture.wait(TICK_SECONDS)
        seen = {
            "reads": reads, "terminate_answers": answers, "last_error": drain.last_error(), "samples": samples,
            "stalled_at": stalled_at,
        }
        self._fixture.record(f"held_{bare}", seen)
        return seen

    # --- checks judged together -------------------------------------------------

    def check(self, name: str, passed: bool, failure: str, **evidence: Any) -> bool:
        """Judge one of the scenario's separate assertions without ending the
        run, so each is reported on its own; `expect_checks` ends it."""

        self._checks[name] = {"passed": bool(passed), "failure": None if passed else failure, **evidence}
        self._fixture.record(f"check_{name}", self._checks[name])
        return bool(passed)

    def expect_checks(self) -> None:
        """Every check passed; else the run fails naming each that didn't."""

        failed = {name: check for name, check in self._checks.items() if not check["passed"]}
        self._fixture.record("checks", {name: check["passed"] for name, check in self._checks.items()})
        self._fixture.verify(
            not failed,
            "; ".join(f"{name}: {check['failure']}" for name, check in failed.items()) or "all checks passed",
            failed=failed,
        )

    def held_by_groups(self, error: str | None) -> dict[str, list[str]]:
        """The seeded groups of the sandbox ids a held terminate names, by
        group (`real` for ids that aren't clones)."""

        ids = sorted(set(_UUID_IN_TEXT.findall(error or "")))
        groups = self._seed.groups_of(self.tag, ids)
        by_group: dict[str, list[str]] = {}
        for sandbox_id in ids:
            by_group.setdefault(groups.get(sandbox_id, "real"), []).append(sandbox_id)
        return by_group

    # --- one sandbox's catalog and the fence ------------------------------------

    def defer_catalog_restore(self, sandbox_id: str, saved: Mapping[str, Any]) -> Compensation:
        """Arm the put-back of what `StaleStateSeed.save_catalog` saved,
        unless the sandbox's row is gone by then."""

        bare = self._drain.bare_id(sandbox_id)

        def restore() -> None:
            # A sandbox the run deleted has no rows left to put back.
            if bare in self._drain.placements([bare]):
                self._seed.restore_catalog(bare, saved)

        return self._scope.defer(f"put the catalog rows of {bare} back", restore, critical=True)

    def fenced(self) -> bool:
        """Whether the drain fenced the worker's instance for termination."""

        return self._drain.status().get(STATUS_FENCE_FIELD) is not None

    # --- a failed restore's remnant ----------------------------------------------

    @contextmanager
    def sandbox_manager_env(self, overrides: Mapping[str, str | None]) -> Iterator[None]:
        """Run the body with `overrides` (a `None` unsets) on the worker
        sandbox-manager DaemonSet, under its mutation Lease; its rollout
        restarts sandbox-manager, so a scenario scopes it before seeding
        anything. The standing values go back after."""

        release = self._control.acquire_sandbox_manager_mutation()
        lease = self._scope.defer("release the sandbox-manager mutation lease", release)
        standing = self._control.sandbox_manager_env(list(overrides))
        self._fixture.record("standing_sandbox_manager_env", standing)
        restore = self._scope.defer(
            "put the standing sandbox-manager env back",
            lambda: self._control.set_sandbox_manager_env(standing),
            critical=True,
        )
        try:
            self._control.set_sandbox_manager_env(overrides)
            read = self._control.sandbox_manager_env(list(overrides))
            pods = self._control.sandbox_manager_pod_env(list(overrides))
            self._fixture.record("sandbox_manager_env_in_effect", {"daemonset": read, "pods": pods})
            self._fixture.verify(
                read == dict(overrides)
                and bool(pods)
                and all(values == dict(overrides) for values in pods.values()),
                "the sandbox-manager DaemonSet or its running pods don't have the overrides",
                read=read,
                pods=pods,
                overrides=dict(overrides),
            )
            yield
        finally:
            restore.release()
            lease.release()

    def cleanup_switch(self, value: str) -> AbstractContextManager[None]:
        """The node-side remnant cleanup switch at `value`, for the body."""

        return self.sandbox_manager_env({NODE_CLEANUP_SWITCH_ENV: value})

    def eviction_held(self) -> AbstractContextManager[None]:
        """Kind's eviction of idle backed-up copies held off for the body."""

        return self.sandbox_manager_env({EVICTION_MIN_IDLE_ENV: EVICTION_HELD_SECONDS})

    def cleanup_switch_standing(self) -> str | None:
        """The cleanup switch as the bench runs it."""

        return self._control.sandbox_manager_env([NODE_CLEANUP_SWITCH_ENV]).get(NODE_CLEANUP_SWITCH_ENV)

    def failed_restore_remnant(self, resident: Any, *, timeout: float = RESTORE_FAILURE_SECONDS) -> dict[str, Any]:
        """Leave a failed restore's remnant on the drained worker, driven for
        real. The resident's disk gets `RESTORE_BALLAST_MIB` of random data,
        so the rootfs pull of its restore takes seconds; it is suspended
        until durable and deleted on the drained worker only, so that worker
        holds nothing of it. With the other worker cordoned, a wake restores
        it there from the remote copy, and a watch in the node cuts the
        worker's object-store path the moment the restore's row reaches
        artifact staging: the pull fails after the row is written, and the
        node keeps it `restoring` with the failure. The path stays cut: its
        restore (`uploads`) is the caller's to release. Returns the
        sandbox's bare id, its control-plane row before the wake and once the
        restore failed, the path's restore, and the wake's answer."""

        drain = self._drain
        bare = drain.bare_id(resident.sandbox_id)
        filled = drain.run_on(
            resident,
            f"df -m {RESTORE_BALLAST_DIR}; avail=$(df -m --output=avail {RESTORE_BALLAST_DIR} | tail -1); "
            f"count=$(( avail - 16 < {RESTORE_BALLAST_MIB} ? avail - 16 : {RESTORE_BALLAST_MIB} )); "
            f"test $count -ge 32 && dd if=/dev/urandom of={RESTORE_BALLAST} bs=1M count=$count 2>&1 && sync "
            "&& echo ballast_mib=$count",
            timeout=180,
        )
        self._fixture.record("restore_ballast", {"exit_code": filled.exit_code, "stdout": filled.stdout[-600:]})
        self._fixture.verify(
            filled.exit_code == 0,
            "failed to fill the resident's disk",
            sandbox_id=bare,
            stdout=filled.stdout[-600:],
            stderr=getattr(filled, "stderr", "")[-600:],
        )
        resident.suspend()
        drain.expect_durable(bare, timeout=300)
        self.forget_on_node(bare)
        before = self._seed.control_row(bare)
        self._fixture.record("row_before_failed_restore", before)
        node = drain.node_name
        unblock = self._scope.defer(
            f"unblock object-store on {node}",
            lambda: self._control.unblock_node_traffic(node, "object-store"),
            critical=True,
        )
        self._control.block_node_traffic_when_restoring(node, "object-store", bare, phase="artifact_staging")
        answer = resident.lifecycle_answer("wake")
        self._fixture.record("remnant_wake", {"status": answer.status, "body": answer.body})
        deadline = time.monotonic() + timeout
        while True:
            row = self._seed.node_row(node, bare)
            watch = self._control.restore_watch(node, bare)
            if row is not None and row["state"] == "restoring" and (row["failure_reason"] or "").strip():
                break
            if time.monotonic() >= deadline:
                raise InconclusiveSmoke(
                    f"the restore never failed in artifact staging on {node} (watch {watch}, node row {row}): "
                    "the failure the remnant needs wasn't produced"
                )
            self._fixture.wait(2)
        self._fixture.record("remnant_node_row", {"row": row, "watch": watch})
        # On main a restore that failed this way doesn't revert while the
        # path stays cut: the control plane keeps the row `restoring` on the
        # worker and its wake retries once each restore lease runs out. So
        # the path stays cut, its restore handed to the caller, and the row
        # as it stands now is what the precondition compares with.
        failed = self._seed.control_row(bare)
        self._fixture.record("row_after_failed_restore", failed)
        return {
            "sandbox_id": bare,
            "before": before,
            "failed": failed,
            "uploads": unblock,
            "wake": {"status": answer.status, "body": answer.body},
        }

    def wait_for_revert(self, remnant: dict[str, Any], *, timeout: float = REVERT_WAIT_SECONDS) -> dict[str, Any] | None:
        """With the path still cut, wait for the control plane to revert the
        failed restore: its row `suspended` with no restore lease. Records
        each change of lifecycle and lease, and when it reverted; the row
        then, which the precondition compares with, or None if it never did
        within `timeout`."""

        bare = remnant["sandbox_id"]
        started = time.monotonic()
        changes: list[dict[str, Any]] = []
        last: tuple[Any, ...] | None = None
        while True:
            row = self._seed.control_row(bare)
            key = (row["lifecycle"], row["restore_lease_token"], row["restore_lease_expires_at"])
            if key != last:
                changes.append({"at": round(time.monotonic() - started, 1), **row})
                last = key
            if row["lifecycle"] == "suspended" and not row["restore_lease_token"]:
                self._fixture.record("failed_restore_revert", {"reverted_after": changes[-1]["at"], "changes": changes})
                remnant["failed"] = row
                return row
            if time.monotonic() - started >= timeout:
                self._fixture.record("failed_restore_revert", {"reverted_after": None, "changes": changes})
                return None
            self._fixture.wait(10)

    def remnant_precondition(
        self, remnant: Mapping[str, Any], *, placed: bool = True, reverted: bool = False
    ) -> dict[str, Any]:
        """The failed restore's shape before the action under test: the
        node's row `restoring` with its failure, a ready snapshot with a live
        storage location, and with `placed` (retirement off) the sandbox
        still placed on the worker with its placement clock unchanged since
        the restore failed; with `reverted`, the control plane's row reverted
        to `suspended` with no restore lease.
        Anything else ends the run inconclusive. What it read."""

        drain = self._drain
        bare = remnant["sandbox_id"]
        before = remnant["failed"]
        row = self._seed.node_row(drain.node_name, bare)
        now = self._seed.control_row(bare)
        remote = self.live_copies(bare)
        seen = {"node_row": row, "control_row": now, "row_after_failure": before, "remote_copies": remote}
        self._fixture.record("remnant_precondition", seen)
        problems = []
        if row is None or row["state"] != "restoring" or not (row["failure_reason"] or "").strip():
            problems.append("the node's restoring row with its failure is gone")
        if not remote:
            problems.append("no ready snapshot with a live storage location")
        if placed and drain.node_id not in (now["active_node_id"], now["target_node_id"]):
            problems.append("the sandbox is no longer placed on the worker")
        if placed and now["placement_changed_at"] != before["placement_changed_at"]:
            problems.append("its placement clock moved")
        if reverted and (now["lifecycle"] != "suspended" or now["restore_lease_token"]):
            problems.append("the control plane hasn't reverted the failed restore (suspended, no restore lease)")
        if problems:
            raise InconclusiveSmoke("the failed restore's precondition doesn't hold: " + "; ".join(problems))
        return seen

    def remnant_shape(self, sandbox_id: str) -> Callable[[], str | None]:
        """The remnant's shape check: the node's row still `restoring` with
        its failure."""

        drain = self._drain

        def shape() -> str | None:
            row = self._seed.node_row(drain.node_name, sandbox_id)
            if row is not None and row["state"] == "restoring" and (row["failure_reason"] or "").strip():
                return None
            return f"node row {row}"

        return shape

    @staticmethod
    def depends_on_remnant(row: Mapping[str, str | None], node_id: str) -> bool:
        """Whether the control plane still depends on the node's remnant row.
        A named placeholder: the control plane's own answer, and its wire
        shape, aren't decided yet, so until then it is taken to depend on the
        row throughout, and the row must stay at every read."""

        del row, node_id
        return True

    # --- abandoned-restore retirement -----------------------------------------------

    def retirement(self, enabled: bool) -> AbstractContextManager[None]:
        """Run the body with abandoned-restore retirement `enabled` on its
        three readers together, or, off, with them as Kind runs them (unset
        is off)."""

        return self._reader_setting(
            "retirement", enabled,
            self._control.abandoned_restore_retirement, self._control.set_abandoned_restore_retirement,
        )

    @contextmanager
    def _reader_setting(
        self,
        name: str,
        enabled: bool,
        read: Callable[[], dict[str, dict[str, Any]]],
        write: Callable[[str | None], None],
    ) -> Iterator[None]:
        """A boolean env setting several Deployments read: on, set on them
        together under the public-API mutation Lease beside the controller
        one `v2_controller` holds, the standing literal put back after, even
        when the run fails; off, left as it stands."""

        if not enabled:
            yield
            return
        release = self._control.acquire_public_api_mutation()
        lease = self._scope.defer("release the public API mutation lease", release)
        standing = read()
        self._fixture.record(f"standing_{name}", standing)
        values = {target: reading["deployment"] for target, reading in standing.items()}
        if len(set(values.values())) != 1:
            raise InconclusiveSmoke(f"the {name} setting's readers disagree before the run: {values}")
        restore = self._scope.defer(
            f"put the standing {name} setting back", lambda: write(next(iter(values.values()))), critical=True
        )
        try:
            write("true")
            yield
        finally:
            restore.release()
            lease.release()

    def expect_retirement(self, enabled: bool) -> dict[str, dict[str, Any]]:
        """Each reader's Deployment and running pods agree with `enabled`: on
        is `true` everywhere, off is unset or `false` everywhere. Readers
        that disagree end the run inconclusive."""

        return self._expect_reader_setting("retirement", enabled, self._control.abandoned_restore_retirement())

    def _expect_reader_setting(
        self, name: str, enabled: bool, read: dict[str, dict[str, Any]]
    ) -> dict[str, dict[str, Any]]:
        self._fixture.record(f"{name}_setting", read)
        literals = [reading["deployment"] for reading in read.values()] + [
            value for reading in read.values() for value in reading["pods"].values()
        ]
        agree = all(value == "true" for value in literals) if enabled else all(
            value in (None, "false") for value in literals
        )
        if not agree or not all(reading["pods"] for reading in read.values()):
            raise InconclusiveSmoke(f"the {name} setting's readers don't all run {'on' if enabled else 'off'}: {read}")
        return read

    # --- the node's artifact bookkeeping -------------------------------------------

    def durable_capture_kept(self, resident: Any) -> tuple[str, str]:
        """Suspend a resident of the drained worker until durable; the worker
        keeps its row `suspended`, pinning the capture, and its artifact
        row. Its bare id and the capture's artifact id."""

        drain = self._drain
        bare = drain.bare_id(resident.sandbox_id)
        resident.suspend()
        drain.expect_durable(bare, timeout=180)
        artifact = drain.ready_snapshots(bare)[-1].artifact_id
        pin = self._seed.node_pin(drain.node_name, bare)
        kept = self._seed.node_artifact_row(drain.node_name, artifact)
        self._fixture.record(
            f"capture_{bare}", {"artifact": artifact, "node_pin": pin and pin.__dict__, "kept": kept and kept.values}
        )
        self._fixture.verify(
            pin is not None and pin.state == "suspended" and pin.artifact_id == artifact and kept is not None,
            "the worker does not keep the suspended resident pinning its capture with its artifact row",
            node_pin=pin and pin.__dict__,
        )
        return bare, artifact

    # --- local-only captures --------------------------------------------------------

    def suspend_locally(self, sandbox_id: str, *, timeout: float = 180) -> str:
        """With the drained worker's object store cut, suspend the sandbox
        without waiting for its upload, until the worker holds its new
        capture: its row `suspending` (or `suspended`) pinning an artifact it
        didn't pin before; the control plane's row learns of it only once
        it is durable. That capture's artifact id."""

        drain = self._drain
        bare = drain.bare_id(sandbox_id)
        previous = self._seed.node_pin(drain.node_name, bare)
        operation = self._control.suspend_without_waiting(bare)
        self._fixture.record(f"local_suspend_{bare}", operation)
        deadline = time.monotonic() + timeout
        while True:
            pin = self._seed.node_pin(drain.node_name, bare)
            if (
                pin is not None
                and pin.state in ("suspending", "suspended")
                and pin.artifact_id is not None
                and (previous is None or pin.artifact_id != previous.artifact_id)
            ):
                self._fixture.record(f"local_capture_{bare}", pin.__dict__)
                return pin.artifact_id
            self._fixture.verify(
                time.monotonic() < deadline,
                "the worker never held a new local capture of the sandbox",
                sandbox_id=bare,
                node_pin=pin and pin.__dict__,
            )
            self._fixture.wait(3)

    def live_copies(self, sandbox_id: str) -> dict[str, int]:
        """Each ready full snapshot's artifact and its live (not orphaned)
        storage locations, read from the catalog: the remote copy a wake can
        restore from."""

        return {
            str(snap["artifact"]): int(snap["live_locations"])
            for snap in self._seed.catalog_state(self._drain.bare_id(sandbox_id))["snapshots"]
            if snap["state"] == "ready" and snap["live_locations"] > 0
        }

    def row_before_terminate(self, sandbox_ids: Sequence[str]) -> dict[str, dict[str, str | None]]:
        """Each sandbox's control-plane row as the terminate decision finds it."""

        rows = {self._drain.bare_id(i): self._seed.control_row(self._drain.bare_id(i)) for i in sandbox_ids}
        self._fixture.record("rows_before_terminate", rows)
        return rows

    def expect_rows_after_node_gone(self, before: Mapping[str, Mapping[str, str | None]]) -> None:
        """Once the node's row is gone, and before anything wakes them, each
        sandbox's control-plane row reads as `PIN_AFTER_NODE_GONE` says,
        judged per sandbox (`check`)."""

        node_id = self._drain.node_id
        for sandbox_id, was in before.items():
            now = self._seed.control_row(sandbox_id)
            kept = {"target_node_id": was["target_node_id"], "placement_changed_at": was["placement_changed_at"]}
            wanted = {
                "lifecycle": "suspended",
                "active_node_id": None,
                "marker": was["marker"],
                **({"target_node_id": None, "placement_changed_at": None}
                   if PIN_AFTER_NODE_GONE == "cleared" else kept),
            }
            observed = {key: now[key] for key in wanted}
            self.check(
                f"row_after_node_gone_{sandbox_id}",
                observed == wanted,
                f"the control plane's row doesn't read as PIN_AFTER_NODE_GONE={PIN_AFTER_NODE_GONE!r} "
                "says once the node's row is gone",
                node_id=node_id,
                before=dict(was),
                after=now,
                wanted=wanted,
            )

    def expect_wake_lands_elsewhere(self, sandbox: Any, path: str) -> None:
        """After the terminate, with the worker's same-name replacement
        cordoned, a real wake of the sandbox lands it `started` on the other
        worker, which never held a copy, so it restored from the remote one,
        with the file `write_file` put there. A wake refused or not started
        within `WAKE_AFTER_TERMINATE_SECONDS` fails the run."""

        drain = self._drain
        drain.cordon()
        answer = drain.request_activation(sandbox, "wake", timeout=WAKE_AFTER_TERMINATE_SECONDS)
        bare = drain.bare_id(sandbox.sandbox_id)
        self._fixture.record(f"wake_after_terminate_{bare}", answer)
        operation = answer.get("operation") or {}
        self._fixture.verify(
            operation.get("state") == "succeeded",
            "a wake after the terminate was refused, failed or never finished",
            sandbox_id=bare,
            refusals=answer.get("refusals"),
            progress=answer.get("progress"),
            operation=operation,
        )
        drain.expect_back_elsewhere(sandbox.sandbox_id, "started")
        self._fixture.verify(
            drain.node_state(bare) is None,
            "the terminated worker's replacement holds a row of the woken sandbox",
            sandbox_id=bare,
            replacement_state=drain.node_state(bare),
        )
        drain.expect_file(sandbox, path)


# The scenarios that hold a failed restore's remnant with the node cleanup
# off, and the abandoned-restore retirement setting each runs with: the one
# place the setting is parametrized (`held_failed_restore_remnant`).
HELD_REMNANT_RETIREMENT: dict[str, bool] = {
    "native.v2_drain_holds_a_failed_restore_remnant": False,
    "native.v2_drain_holds_a_failed_restore_remnant_with_retirement": True,
}
HELD_REMNANT_PATH = "/tmp/space-smoke-v2-remnant-held.txt"


def held_failed_restore_remnant(test: CommandSandboxFixture, scenario_id: str) -> None:
    """The body of each `HELD_REMNANT_RETIREMENT` scenario: with the
    remnant cleanup switch off and retirement as the table says, a worker
    under a fake instance keeps a failed restore's row `restoring` (driven,
    `failed_restore_remnant`). A v2 drain holds it, reporting the remnant
    pending, across several ticks and two `:terminate`s; `:undrain` cancels
    it, and a wake reads the sandbox's file back. The control plane must
    have reverted the failed restore (`suspended`, no restore lease) with
    the path still cut before the drain starts, and with retirement off the
    sandbox must still be placed on the worker, its placement clock
    unchanged; else the run is inconclusive."""

    retirement = HELD_REMNANT_RETIREMENT[scenario_id]
    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS), stale.retirement(retirement):
        with test.phase("the cleanup switch is off, its default, and retirement as the scenario says"):
            standing = stale.cleanup_switch_standing()
            test.record("cleanup_switch", {NODE_CLEANUP_SWITCH_ENV: standing})
            test.verify(standing in (None, "false"), "the node-side remnant cleanup switch is on", standing=standing)
            stale.expect_retirement(retirement)

        with test.phase("a failed restore's remnant on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, HELD_REMNANT_PATH)
            test.sandbox.suspend()
            remnant = stale.failed_restore_remnant(resident)
            sandbox_id = remnant["sandbox_id"]

        with test.phase("the drain holds the worker with the remnant pending"):
            if stale.wait_for_revert(remnant) is None:
                raise InconclusiveSmoke(
                    "the control plane never reverted the failed restore with the path cut "
                    "(failed_restore_revert): the shape this run needs wasn't produced"
                )
            stale.remnant_precondition(remnant, placed=not retirement, reverted=True)
            drain.drain()
            drain.wait_for_reported()
            stale.expect_holds(sandbox_id, artifact_id=None, listed="pending", shape=stale.remnant_shape(sandbox_id))

        with test.phase("undrain cancels the drain; the path back, a wake reads the sandbox's file back"):
            drain.undrain_and_expect_cancelled()
            drain.release_other_worker()
            remnant["uploads"].release()
            resident.wake()
            drain.expect_file(resident, HELD_REMNANT_PATH)
            test.sandbox.wake()


