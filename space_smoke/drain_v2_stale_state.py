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
- a pin with no artifact row and no bytes doesn't hold it, nor does an
  uploaded capture whose stamp on the node lags; bytes with no artifact row,
  and an unpinned only copy, hold it until they are gone or durable;
- with the restore-source hard pin on, a sandbox whose exact source names a
  drained and deleted node wakes on another node without stranding;
- while it seals a worker, nothing pins a sandbox to that worker again, and
  no read shows a restore that may read it while the release check would pass.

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
import threading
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
    STATUS_GENERATION_FIELD,
    TICK_SECONDS,
    UPLOAD_RETRY_SECONDS,
    WAIT_MOVING,
    DrainV2Assertions,
)
from space_smoke.runtime import Compensation, InconclusiveSmoke, InvariantViolation, ResourceScope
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
# Whether a portable restore that knows its source node renders a required
# node-affinity shortlist naming it; read wherever sandbox pods are rendered.
RESTORE_SOURCE_HARD_PIN_ENV = "SPACE_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN"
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
# The only sandbox-manager env these scenarios may touch, and the values
# each may take.
# The node's quiescence before it evicts a sandbox the cluster deleted:
# Kind's chart shortens it to 10 s; unset, the product's 600 s.
CLUSTER_DELETED_QUIESCENCE_ENV = "SPACE_SBX_CLUSTER_DELETED_QUIESCENCE_SECS"
SANDBOX_MANAGER_ENV_VALUES: dict[str, re.Pattern[str]] = {
    NODE_CLEANUP_SWITCH_ENV: re.compile(r"true|false"),
    EVICTION_MIN_IDLE_ENV: re.compile(r"[1-9][0-9]{1,5}"),
    CLUSTER_DELETED_QUIESCENCE_ENV: re.compile(r"[1-9][0-9]{0,4}"),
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

    @contextmanager
    def sampled(self, read: Callable[[], Mapping[str, Any]], *, every: float, label: str) -> Iterator[list[dict[str, Any]]]:
        """Read `read()` every `every` seconds on a thread for as long as the
        body runs; the samples, each stamped with its time from the start,
        recorded under `label`. A read that raises is recorded as such."""

        samples: list[dict[str, Any]] = []
        stop = threading.Event()
        started = time.monotonic()

        def run() -> None:
            while not stop.is_set():
                at = round(time.monotonic() - started, 1)
                try:
                    samples.append({"at": at, **dict(read())})
                except Exception as error:  # noqa: BLE001 - a failed read is a sample too
                    samples.append({"at": at, "read_error": repr(error)[:200]})
                stop.wait(every)

        thread = threading.Thread(target=run, name=f"sample-{label}", daemon=True)
        thread.start()
        try:
            yield samples
        finally:
            stop.set()
            thread.join(timeout=30)
            self._fixture.record(label, {"every_seconds": every, "samples": samples})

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

    def defer_unblock(self, node_name: str, path: str) -> Compensation:
        """Arm the put-back of a node-local path a run is about to cut."""

        return self._scope.defer(
            f"unblock {path} on {node_name}",
            lambda: self._control.unblock_node_traffic(node_name, path),
            critical=True,
        )

    def defer_node_manager_release(self, node_name: str) -> Compensation:
        """Arm the continue of a node-manager a run is about to hold."""

        return self._scope.defer(
            f"release node-manager on {node_name}",
            lambda: self._control.release_node_manager(node_name),
            critical=True,
        )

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

    def hard_pin(self, enabled: bool) -> AbstractContextManager[None]:
        """Run the body with the restore-source hard pin `enabled` on every
        process that renders sandbox pods, or as Kind runs it (unset is off)."""

        return self._reader_setting(
            "hard_pin", enabled, self._control.restore_source_hard_pin, self._control.set_restore_source_hard_pin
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

    def expect_hard_pin(self, enabled: bool) -> dict[str, dict[str, Any]]:
        """Every pod renderer's Deployment and running pods agree with
        `enabled`; readers that disagree end the run inconclusive."""

        return self._expect_reader_setting("hard_pin", enabled, self._control.restore_source_hard_pin())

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

    def drop_node_artifact_row(self, sandbox_id: str, artifact_id: str, *, keep_bytes: bool) -> str:
        """Delete the worker's `local_artifacts` row of the capture (and,
        unless `keep_bytes`, its directory), then restart sandbox-manager
        there so nothing it holds in memory outlives the row. The
        directory's path."""

        drain = self._drain
        saved = self._seed.delete_node_artifact_row(drain.node_name, sandbox_id, artifact_id)
        path = saved.local_path
        if keep_bytes:
            # The row goes back only while the bytes are still there for it.
            self._scope.defer(
                f"put the artifact row of {artifact_id} back",
                lambda: self._seed.restore_node_artifact_row(drain.node_name, saved)
                if self._seed.node_path_exists(drain.node_name, path) else None,
            )
        else:
            self._seed.remove_node_artifact_dir(drain.node_name, path)
        self._fixture.record(
            f"dropped_artifact_row_{artifact_id}",
            {"row": saved.values, "bytes_kept": keep_bytes},
        )
        drain.restart_sandbox_manager()
        return path

    def artifact_row_shape(self, sandbox_id: str, artifact_id: str, path: str, *, bytes_kept: bool) -> Callable[[], str | None]:
        """The shape check: the worker's row still pins the capture, with no
        artifact row, and its directory there or not as seeded."""

        drain = self._drain

        def shape() -> str | None:
            pin = self._seed.node_pin(drain.node_name, sandbox_id)
            row = self._seed.node_artifact_row(drain.node_name, artifact_id)
            present = self._seed.node_path_exists(drain.node_name, path)
            if pin is not None and pin.artifact_id == artifact_id and row is None and present == bytes_kept:
                return None
            return f"node pin {pin}, artifact row {row and row.values}, directory present {present}"

        return shape

    def expect_blocked(
        self,
        sandbox_ids: Sequence[str],
        *,
        shape: Callable[[], str | None],
        watch_seconds: float = HOLD_WATCH_SECONDS,
        attempts: int = HOLD_TERMINATE_ATTEMPTS,
    ) -> dict[str, Any]:
        """The drain holds the node on a node-wide blocker: across
        `watch_seconds` and at least `attempts` `:terminate`s, nothing
        fences or dispatches a termination, the node's row stays, and the
        stored report lists a blocker and no pending sandbox. A changed
        shape, a stall or a pending sandbox the run didn't seed (outside
        `sandbox_ids`) ends the run inconclusive; a seeded one pending fails it,
        as a hold for some other reason."""

        drain = self._drain
        seeded = {drain.bare_id(sandbox_id) for sandbox_id in sandbox_ids}
        started = time.monotonic()
        answers: list[dict[str, Any]] = []
        last_attempt = 0.0
        reads = 0
        while True:
            status = drain.status()
            error = drain.last_error() or ""
            stored = drain.stored_report()
            self._fixture.verify(
                status.get(STATUS_FENCE_FIELD) is None
                and status.get(STATUS_DISPATCHED_FIELD) is None
                and self._control.node_row_exists(drain.node_id),
                "the drain fenced or terminated a node that keeps bytes no artifact row accounts for",
                drain_phase=drain.drain_phase(),
                drain_last_error=error,
            )
            changed = shape()
            if changed is not None:
                raise InconclusiveSmoke(f"the seeded shape changed before the decision: {changed}")
            if error.startswith(STALL_ERROR_PREFIX):
                raise InconclusiveSmoke(f"the drain stalled while it was watched holding: {error}")
            pending = {
                str(entry.get("sandbox_id")) for entry in stored.get("pending") or [] if isinstance(entry, Mapping)
            }
            strangers = sorted(pending - seeded)
            if strangers:
                raise InconclusiveSmoke(f"sandboxes outside the run are pending on the node: {strangers}")
            self._fixture.verify(
                bool(stored.get("blocked")) and not pending,
                "the drain holds the node, but not on a node-wide blocker for bytes no artifact row accounts for",
                stored_report=stored,
                drain_phase=drain.drain_phase(),
                drain_last_error=error,
            )
            reads += 1
            now = time.monotonic()
            if now - last_attempt >= 2 * TICK_SECONDS and len(answers) < attempts + 2:
                answers.append({"status": drain.terminate_status(), "phase": drain.drain_phase()})
                last_attempt = now
            if now - started >= watch_seconds and len(answers) >= attempts:
                break
            self._fixture.wait(TICK_SECONDS)
        seen = {"reads": reads, "terminate_answers": answers, "blocked": drain.stored_report().get("blocked")}
        self._fixture.record("held_on_blocker", seen)
        return seen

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

    def unpinned_only_copy(
        self, resident: Any, *, keep_bytes: bool = True, drop_artifact_row: bool = False
    ) -> dict[str, Any]:
        """Make the drained worker's capture of the resident its only copy
        with no pin: a real suspend makes the capture X durable; the stale
        seed then removes the catalog's rows of X (saved, put back after), so
        the control plane holds no copy, and clears only the three pin
        columns of the worker's row; without `keep_bytes`, X's directory goes
        too, its artifact row kept. sandbox-manager there restarts. The
        sandbox's id, X, and its control-plane row and catalog as seeded."""

        drain = self._drain
        bare, artifact = self.durable_capture_kept(resident)
        saved = self._seed.save_catalog(bare)
        self.defer_catalog_restore(bare, saved)
        self._seed.break_catalog(bare, artifact, "no_row")
        cleared = self._seed.clear_node_pin(drain.node_name, bare)
        if drop_artifact_row:
            self._seed.delete_node_artifact_row(drain.node_name, bare, artifact)
        if not keep_bytes:
            kept = self._seed.node_artifact_row(drain.node_name, artifact)
            self._fixture.verify(kept is not None, "the capture's artifact row went with the pin", artifact=artifact)
            assert kept is not None
            self._seed.remove_node_artifact_dir(drain.node_name, kept.local_path)
        drain.restart_sandbox_manager()
        seeded = {
            "sandbox_id": bare,
            "artifact": artifact,
            "cleared_pin": cleared.__dict__,
            "control_row": self._seed.control_row(bare),
            "catalog": self._seed.catalog_state(bare),
            "bytes_kept": keep_bytes,
        }
        self._fixture.record("unpinned_only_copy", seeded)
        return seeded

    def only_copy_sample(self, sandbox_id: str) -> dict[str, Any]:
        """One read of what the drain does with an only copy: the sandbox's
        pending entry (its wait, its reason's category, the reason itself for
        evidence), whether it is reported evacuated, the worker's artifact
        rows (paths relative to the sandbox's cache), pin and upload jobs, and
        the catalog's snapshots of it."""

        drain = self._drain
        bare = drain.bare_id(sandbox_id)
        stored = drain.stored_report()
        pending = next((e for e in stored.get("pending") or [] if str(e.get("sandbox_id")) == bare), None)
        cache = f"{SANDBOX_CACHE_DIR}/{bare}/"
        pin = self._seed.node_pin(drain.node_name, bare)
        return {
            "wait": pending and pending.get("wait"),
            "reason_category": reason_category(str((pending or {}).get("reason") or "")),
            "reason": (pending or {}).get("reason"),
            "evacuated": any(str(e.get("sandbox_id")) == bare for e in stored.get("evacuated") or []),
            "artifacts": [
                {"id": row.artifact_id, "path": row.local_path.removeprefix(cache), "state": row.state,
                 "backup_completed": row.backup_completed}
                for row in self._seed.node_artifacts_of(drain.node_name, bare)
            ],
            "node_pin": pin and pin.__dict__,
            "upload_jobs": self._seed.node_upload_jobs(drain.node_name, bare),
            "catalog": self._seed.catalog_state(bare)["snapshots"],
        }

    def trace_only_copy(
        self, sandbox_id: str, *, until: Callable[[], bool], timeout: float, label: str
    ) -> list[dict[str, Any]]:
        """`only_copy_sample` every tick until `until()` or `timeout`; the
        samples, recorded under `label`."""

        started = time.monotonic()
        samples: list[dict[str, Any]] = []
        while True:
            sample = {"at": round(time.monotonic() - started, 1), **self.only_copy_sample(sandbox_id)}
            samples.append(sample)
            if until() or time.monotonic() - started >= timeout:
                break
            self._fixture.wait(TICK_SECONDS)
        self._fixture.record(label, samples)
        return samples

    def only_copy_shape(self, seeded: Mapping[str, Any]) -> Callable[[], str | None]:
        """A shape check: the worker still holds the sandbox suspended, the
        control plane's row is as seeded and the catalog holds no ready, live
        copy of it, so nothing marked it uploaded or released."""

        drain = self._drain
        bare = seeded["sandbox_id"]

        def shape() -> str | None:
            pin = self._seed.node_pin(drain.node_name, bare)
            row = self._seed.control_row(bare)
            durable = [
                snap for snap in self._seed.catalog_state(bare)["snapshots"]
                if snap["state"] == "ready" and snap["live_locations"]
            ]
            # The drain's own publication may pin a capture on the worker,
            # and its upload attempt may leave a row; nothing may make one
            # ready and live, or move the sandbox's row.
            if pin is not None and pin.state == "suspended" and row == seeded["control_row"] and not durable:
                return None
            return f"node pin {pin}, control row {row}, durable snapshots {durable}"

        return shape

    def expect_terminated_with_capture(self, sandbox_id: str, decision: TerminateDecision) -> str:
        """The terminate was dispatched, and at the decision the catalog held
        the capture the node reported evacuated ready, with a storage location
        not orphaned; it."""

        drain = self._drain
        reported = {
            str(entry.get("artifact_id"))
            for entry in drain.stored_report().get("evacuated") or []
            if str(entry.get("sandbox_id")) == sandbox_id
        }
        ready = self.live_copies(sandbox_id)
        self._fixture.record("capture_at_decision", {"reported": sorted(reported), "ready": ready})
        self.expect_terminated(decision, failure="the terminate never dispatched once the capture was durable")
        self._fixture.verify(
            len(reported) == 1 and ready.get(next(iter(reported)), 0) > 0,
            "the terminate was dispatched without a ready, live row of the capture the node reported",
            reported=sorted(reported),
            ready=ready,
        )
        return next(iter(reported))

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


# The scenarios whose capture is already uploaded while the worker's own
# backup stamp lags, and where each places the sandbox: nowhere, or on the
# other worker (`uploaded_capture_with_a_lagging_stamp`).
LAGGING_STAMP_PLACEMENT: dict[str, str] = {
    "native.v2_drain_finishes_past_an_uploaded_capture_placed_nowhere": "nowhere",
    "native.v2_drain_finishes_past_an_uploaded_capture_placed_elsewhere": "other",
}
LAGGING_STAMP_PATH = "/tmp/space-smoke-v2-lagging-stamp.txt"


def uploaded_capture_with_a_lagging_stamp(test: CommandSandboxFixture, scenario_id: str) -> None:
    """The body of each `LAGGING_STAMP_PLACEMENT` scenario. A resident of a
    worker under a fake instance is suspended until its capture X is ready
    with a live storage location; the worker keeps it pinned. The stale seed
    then clears only the worker's backup-completed stamp on X (the upload is
    proven complete, the worker's own record lags) and places the sandbox's
    row as the table says, off the worker. With the precondition read just
    before the drain, a v2 drain of the worker must recognise X as uploaded,
    stamp it, report the sandbox evacuated and reach `drained`; its
    terminate is dispatched and the node's row deleted, and a real wake
    lands the sandbox on the other worker with its guest file."""

    placement = LAGGING_STAMP_PLACEMENT[scenario_id]
    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

    with drain.v2_controller(aws=True), stale.eviction_held():
        with test.phase("an uploaded capture whose stamp on the worker lags, the sandbox placed off it"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            other = drain.companion().node_id
            resident = drain.create_resident()
            drain.write_file(resident, LAGGING_STAMP_PATH)
            sandbox_id, artifact = stale.durable_capture_kept(resident)
            saved = seed.save_catalog(sandbox_id)
            stale.defer_catalog_restore(sandbox_id, saved)
            cleared = seed.clear_node_backup_stamp(drain.node_name, sandbox_id, artifact)
            seed.place_suspended(sandbox_id, None if placement == "nowhere" else other)
            drain.restart_sandbox_manager()
            test.sandbox.suspend()
            drain.release_other_worker()
            test.record("lagging_stamp", {"artifact": artifact, "stamp_was": cleared.values, "placement": placement})

        with test.phase("the precondition, read just before the drain"):
            row = seed.control_row(sandbox_id)
            kept = seed.node_artifact_row(drain.node_name, artifact)
            ready = stale.live_copies(sandbox_id)
            seen = {"control_row": row, "node_artifact": kept and kept.values, "ready": ready}
            test.record("lagging_stamp_precondition", seen)
            wanted_target = None if placement == "nowhere" else other
            if not (
                ready.get(artifact, 0) > 0
                and kept is not None
                and not kept.backup_completed
                and drain.node_id not in (row["active_node_id"], row["target_node_id"])
                and row["target_node_id"] == wanted_target
            ):
                raise InconclusiveSmoke(f"the lagging stamp's precondition doesn't hold: {seen}")

        with test.phase("the drain recognises the upload, stamps it, reports the sandbox evacuated and finishes"):
            drain.drain()
            report = drain.expect_drained()
            stamped = seed.node_artifact_row(drain.node_name, artifact)
            stale.check(
                "stamp_written",
                stamped is not None and stamped.backup_completed,
                "the drain finished without stamping the uploaded capture backed up on the worker",
                node_artifact=stamped and stamped.values,
            )
            evacuated = [
                entry for entry in drain.stored_report().get("evacuated") or []
                if str(entry.get("sandbox_id")) == sandbox_id
            ]
            stale.check(
                "reported_evacuated",
                any(str(entry.get("artifact_id")) == artifact for entry in evacuated),
                "the drained report doesn't list the sandbox evacuated with its uploaded capture",
                evacuated=evacuated,
                report=report,
            )

        with test.phase("terminate, delete the node's row; a wake lands the sandbox elsewhere with its file"):
            decision = stale.terminate_decision()
            stale.expect_terminated(decision, failure="the terminate never dispatched past the uploaded capture")
            stale.finish(decision)
            stale.expect_wake_lands_elsewhere(resident, LAGGING_STAMP_PATH)
            test.sandbox.wake()

        stale.expect_checks()


# The scenarios that resolve a held only copy by deleting its sandbox: how
# each makes the only copy (`natural`: a real suspend with the object store
# cut, its own upload failing; `unpinned`: `unpinned_only_copy`) and the
# node's cluster-deleted quiescence it runs with (Kind's shortened one, or
# the product's, the env unset for the run).
DELETED_ONLY_COPY: dict[str, dict[str, str]] = {
    "native.v2_drain_natural_only_copy_resolved_by_deleting_the_sandbox": {"copy": "natural", "quiescence": "product"},
    "native.v2_drain_only_copy_resolved_by_deleting_the_sandbox": {"copy": "unpinned", "quiescence": "kind"},
    "native.v2_drain_only_copy_resolved_by_deleting_the_sandbox_unshortened": {"copy": "unpinned", "quiescence": "product"},
}
DELETED_ONLY_COPY_PATH = "/tmp/space-smoke-v2-deleted-only-copy.txt"
# How often a refused delete is asked again, and for how long.
DELETE_RETRY_SECONDS = 10
DELETE_DEADLINE_SECONDS = 900
# How long the node's own cleanup of the deleted sandbox is watched for: the
# product's quiescence (600 s), a sync and the retry slack, with margin.
NODE_CLEANUP_WATCH_SECONDS = 1200
# Where a worker keeps a sandbox's cache, its capture included.
SANDBOX_CACHE_DIR = "/space/cache/firecracker/sandboxes"


def only_copy_resolved_by_delete(test: CommandSandboxFixture, scenario_id: str) -> None:
    """The body of each `DELETED_ONLY_COPY` scenario: a v2 drain holds a
    worker whose only copy of a suspended sandbox it can't upload, and an
    operator's admin force-delete of the sandbox resolves it, with the
    upload fault kept. Recorded against the delete call's time: each
    refusal of the delete, beside the sandbox's snapshot attempts then, and
    when one succeeds; whether the control plane left no row or a `deleted`
    tombstone; when the node's own cleanup removes its row and the
    sandbox's cache while it is still sealed and draining, beside its upload
    jobs and the drain then; that the drain finishes, is terminated and its
    node row deleted; and that a wake answers not found. Whether a
    `creating` attempt was open at a delete, and an upload in flight during
    the cleanup, is recorded: a blocker that never occurred is not
    exercised. Each is judged on its own."""

    variant = DELETED_ONLY_COPY[scenario_id]
    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed
    control = stale.control
    overrides = {CLUSTER_DELETED_QUIESCENCE_ENV: None} if variant["quiescence"] == "product" else {}

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS), stale.sandbox_manager_env(overrides):
        with test.phase("the node's cluster-deleted quiescence as the scenario runs it"):
            test.record("cluster_deleted_quiescence", control.sandbox_manager_pod_env([CLUSTER_DELETED_QUIESCENCE_ENV]))

        with test.phase(f"an only copy ({variant['copy']}) on a worker under a fake instance, its uploads cut"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, DELETED_ONLY_COPY_PATH)
            sandbox_id = drain.bare_id(resident.sandbox_id)
            if variant["copy"] == "natural":
                drain.block("object-store")
                capture = stale.suspend_locally(sandbox_id)
                row = seed.control_row(sandbox_id)
                pin = seed.node_pin(drain.node_name, sandbox_id)
                live = stale.live_copies(sandbox_id)
                natural = {"control_row": row, "node_pin": pin and pin.__dict__, "live_copies": live, "capture": capture}
                test.record("natural_only_copy", natural)
                if not (
                    pin is not None and pin.artifact_id == capture
                    and drain.node_id in (row["active_node_id"], row["target_node_id"])
                    and not live
                ):
                    raise InconclusiveSmoke(f"the natural only copy's precondition doesn't hold: {natural}")

                def shape() -> str | None:
                    now = seed.node_pin(drain.node_name, sandbox_id)
                    if now is not None and now.artifact_id == capture and not stale.live_copies(sandbox_id):
                        return None
                    return f"node pin {now}, live copies {stale.live_copies(sandbox_id)}"

                test.sandbox.suspend()
                drain.release_other_worker()
            else:
                seeded = stale.unpinned_only_copy(resident)
                shape = stale.only_copy_shape(seeded)
                test.sandbox.suspend()
                drain.release_other_worker()
                drain.block("object-store")

        with test.phase("the drain holds the worker, naming the sandbox, retrying its upload"):
            drain.drain()
            drain.wait_for_reported()
            generation = drain.generation
            stale.expect_holds(
                sandbox_id, artifact_id=None, listed="pending", shape=shape,
                watch_seconds=3 * TICK_SECONDS, attempts=0,
            )
            test.record("pending_before_delete", drain.stored_report().get("pending"))

        def attempts_now() -> dict[str, Any]:
            sources = seed.snapshot_sources(sandbox_id) if sandbox_id in drain.placements([sandbox_id]) else []
            states = [src["state"] for src in sources]
            return {"states": states, "creating": states.count("creating")}

        with test.phase("an admin force-delete of the sandbox, the upload fault kept"):
            started = time.monotonic()
            attempts: list[dict[str, Any]] = []
            deleted = False
            while not deleted and time.monotonic() - started < DELETE_DEADLINE_SECONDS:
                snapshot_attempts = attempts_now()
                answer = control.admin_force_delete_answer(sandbox_id)
                attempt: dict[str, Any] = {
                    "at": round(time.monotonic() - started, 1), "status": answer.status, "body": answer.body,
                    "snapshot_attempts": snapshot_attempts,
                }
                operation_id = answer.body.get("operation_id") if answer.status in (200, 202) else None
                while operation_id:
                    operation = dict(control.admin_operation(str(operation_id)))
                    if operation.get("state") in ("succeeded", "failed", "canceled", "expired"):
                        attempt["operation"] = {
                            key: operation.get(key)
                            for key in ("state", "terminal_error_code", "terminal_error", "progress_message")
                        }
                        attempt["ended_at"] = round(time.monotonic() - started, 1)
                        deleted = operation.get("state") == "succeeded"
                        break
                    test.wait(2)
                attempts.append(attempt)
                if not deleted:
                    test.wait(DELETE_RETRY_SECONDS)
            test.record("delete_attempts", attempts)
            refused = [a for a in attempts if (a.get("operation") or {}).get("state") != "succeeded"]
            creating_seen = any(a["snapshot_attempts"]["creating"] for a in attempts)
            test.record(
                "delete_refusals",
                {
                    "count": len(refused),
                    "succeeded_at": attempts[-1].get("ended_at") if deleted else None,
                    "creating_attempt_open_at_a_delete": creating_seen,
                    "blocker": "exercised" if creating_seen else "not exercised",
                },
            )
            stale.check("delete_succeeds", deleted, "the admin force-delete never succeeded", attempts=attempts)

        with test.phase("the control plane's row: no row, or a deleted tombstone"):
            placement = drain.placements([sandbox_id]).get(sandbox_id)
            outcome = "no row" if placement is None else "deleted tombstone" if placement[0] == "deleted" else "live"
            test.record("row_after_delete", {"outcome": outcome, "placement": placement})
            stale.check(
                "row_gone",
                outcome != "live",
                "the control plane's row of the deleted sandbox is still live",
                outcome=outcome,
                placement=placement,
            )

        with test.phase("the node's own cleanup removes its row and the sandbox's cache while sealed"):
            cache_dir = f"{SANDBOX_CACHE_DIR}/{sandbox_id}"
            cleanup: dict[str, Any] = {"row_gone_at": None, "bytes_gone_at": None, "samples": []}
            gone_sample: dict[str, Any] | None = None
            while time.monotonic() - started < DELETE_DEADLINE_SECONDS + NODE_CLEANUP_WATCH_SECONDS:
                row = seed.node_row(drain.node_name, sandbox_id)
                present = seed.node_path_exists(drain.node_name, cache_dir)
                status = drain.status()
                sample = {
                    "at": round(time.monotonic() - started, 1),
                    "node_row": row and row["state"],
                    "bytes": present,
                    "upload_jobs": seed.node_upload_jobs(drain.node_name, sandbox_id),
                    "drain_phase": drain.drain_phase(),
                    "generation": status.get(STATUS_GENERATION_FIELD),
                }
                cleanup["samples"].append(sample)
                if row is None and cleanup["row_gone_at"] is None:
                    cleanup["row_gone_at"] = sample["at"]
                if not present and cleanup["bytes_gone_at"] is None:
                    cleanup["bytes_gone_at"] = sample["at"]
                if row is None and not present:
                    gone_sample = sample
                    break
                test.wait(5)
            in_flight = any(
                job["status"] in ("pending", "running") for sample in cleanup["samples"] for job in sample["upload_jobs"]
            )
            cleanup["upload_in_flight_during_cleanup"] = in_flight
            cleanup["blocker"] = "exercised" if in_flight else "not exercised"
            cleanup["samples"] = cleanup["samples"][:5] + cleanup["samples"][-60:] if len(cleanup["samples"]) > 65 else cleanup["samples"]
            test.record("node_cleanup", cleanup)
            stale.check(
                "node_cleanup_while_sealed",
                gone_sample is not None,
                "the node never removed the deleted sandbox's row and cache",
                cleanup=cleanup,
            )
            stale.check(
                "sealed_and_draining_when_it_went",
                gone_sample is not None and gone_sample["drain_phase"] == "draining" and gone_sample["generation"] == generation,
                "the node's cleanup ran with the drain no longer sealed and draining under its generation",
                gone_sample=gone_sample,
                generation=generation,
            )

        with test.phase("the drain finishes; terminate and the node row's deletion"):
            try:
                drain.expect_drained(timeout=600)
                decision = stale.terminate_decision()
                stale.check("terminate_dispatched", decision.dispatched, "the terminate never dispatched",
                            drain_last_error=decision.last_error)
                if decision.dispatched:
                    stale.finish(decision)
            except InvariantViolation as violation:
                stale.check("drain_finishes", False, str(violation))

        with test.phase("a wake of the deleted sandbox answers not found"):
            answer = resident.lifecycle_answer("wake")
            test.record("wake_after_delete", {"status": answer.status, "body": answer.body})
            stale.check("wake_not_found", answer.status == 404, "a wake of the deleted sandbox didn't answer not found",
                        status=answer.status, body=answer.body)
            test.sandbox.wake()

        stale.expect_checks()


# The scenarios whose unpinned only copy the drain must upload, and whether
# each drops the capture's artifact row too (its directory kept).
UPLOADED_ONLY_COPY: dict[str, bool] = {
    "native.v2_drain_publishes_an_unpinned_only_copy": False,
    "native.v2_drain_publishes_an_unpinned_only_copy_with_no_artifact_row": True,
}
UPLOADED_ONLY_COPY_PATH = "/tmp/space-smoke-v2-unpinned.txt"


def unpinned_only_copy_uploaded(test: CommandSandboxFixture, scenario_id: str) -> None:
    """The body of each `UPLOADED_ONLY_COPY` scenario: a resident suspended
    on a worker under a fake instance, its row there pinning nothing and the
    catalog holding no copy, holds its only copy. A v2 drain reaches
    `drained`, its terminate is dispatched with a ready, live row of the
    capture the node reported, and the node's row is deleted; the
    resident's row then reads as `PIN_AFTER_NODE_GONE` says, and a wake lands
    it on the other worker with its file. Each tick until `drained`, what
    the drain does with the copy is traced (`only_copy_sample`), and the
    worker's log lines for the sandbox kept as evidence."""

    drop_artifact_row = UPLOADED_ONLY_COPY[scenario_id]
    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True):
        with test.phase("an unpinned only copy on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, UPLOADED_ONLY_COPY_PATH)
            since = stale.control.log_since_time()
            seeded = stale.unpinned_only_copy(resident, drop_artifact_row=drop_artifact_row)
            sandbox_id = seeded["sandbox_id"]
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("the drain uploads the copy; the worker terminated only with its ready row"):
            changed = stale.only_copy_shape(seeded)()
            test.verify(changed is None, "the seeded only copy changed before the drain", shape=changed)
            drain.drain()
            stale.trace_only_copy(
                sandbox_id, until=lambda: drain.drain_phase() == "drained", timeout=UPLOAD_RETRY_SECONDS,
                label="only_copy_trace",
            )
            test.record(
                "sandbox_manager_log",
                stale.control.sandbox_manager_log(sandbox_id, node_names=[drain.node_name], since_time=since),
            )
            drain.expect_drained(timeout=60)
            before = stale.row_before_terminate([sandbox_id])
            decision = stale.terminate_decision()
            stale.expect_terminated_with_capture(sandbox_id, decision)
            stale.finish(decision)
            stale.expect_rows_after_node_gone(before)

        with test.phase("the resident, not woken until the node's row is gone, wakes on the other worker with its file"):
            stale.expect_wake_lands_elsewhere(resident, UPLOADED_ONLY_COPY_PATH)
            test.sandbox.wake()

        stale.expect_checks()


# The scenarios whose unpinned only copy can't be uploaded, its object store
# cut, and whether each drops the capture's artifact row too.
REFUSED_ONLY_COPY: dict[str, bool] = {
    "native.v2_drain_holds_an_unpinned_only_copy_it_cannot_upload": False,
    "native.v2_drain_holds_an_unpinned_only_copy_it_cannot_upload_with_no_artifact_row": True,
}
REFUSED_ONLY_COPY_PATH = "/tmp/space-smoke-v2-only-copy-refused.txt"
# Longer than node-ctl's poll, which publishes the node's inventory.
REFUSED_ONLY_COPY_WATCH_SECONDS = 150


def unpinned_only_copy_refused(test: CommandSandboxFixture, scenario_id: str) -> None:
    """The body of each `REFUSED_ONLY_COPY` scenario: with the worker's
    object store cut, a v2 drain of a worker holding an unpinned only copy
    holds it, naming the sandbox pending on work the drain drives with a
    reason given, fencing nothing across the watch and two `:terminate`s;
    the sandbox's row and catalog stay as seeded. For the hold to be the
    upload's: the reason's category is the upload's at every read, an upload
    job of the sandbox ran and failed, and once the path is back the drain
    reaches `drained` on its own, its reason gone. Each judged on its own;
    `:undrain` cancels it."""

    drop_artifact_row = REFUSED_ONLY_COPY[scenario_id]
    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS):
        with test.phase("an unpinned only copy on a worker under a fake instance, its uploads cut"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, REFUSED_ONLY_COPY_PATH)
            since = stale.control.log_since_time()
            seeded = stale.unpinned_only_copy(resident, drop_artifact_row=drop_artifact_row)
            sandbox_id = seeded["sandbox_id"]
            test.sandbox.suspend()
            drain.release_other_worker()
            uploads = drain.block("object-store")

        with test.phase("the drain holds the worker, naming the sandbox, and nothing marks it uploaded"):
            drain.drain()
            drain.wait_for_reported()
            held = stale.expect_holds(
                sandbox_id,
                artifact_id=None,
                listed="pending",
                pending_wait=WAIT_MOVING,
                shape=stale.only_copy_shape(seeded),
                watch_seconds=REFUSED_ONLY_COPY_WATCH_SECONDS,
                observe=lambda: stale.only_copy_sample(sandbox_id),
            )
            samples = held["samples"]
            stale.check(
                "hold_reason_is_the_upload",
                all(sample["reason_category"] == "upload" for sample in samples),
                "the hold's reason is not the upload's at every read",
                categories=sorted({sample["reason_category"] for sample in samples}),
            )
            stale.check(
                "upload_job_failed",
                any(
                    job["attempts"] and (job["status"] == "failed" or job["error_kind"])
                    for sample in samples for job in sample["upload_jobs"]
                ),
                "no upload job of the sandbox ran and failed while the path was cut",
                jobs=samples[-1]["upload_jobs"] if samples else [],
            )

        with test.phase("the path back: the drain finishes on its own, its reason gone"):
            uploads.release()
            after = stale.trace_only_copy(
                sandbox_id, until=lambda: drain.drain_phase() == "drained", timeout=UPLOAD_RETRY_SECONDS,
                label="only_copy_after_release",
            )
            test.record(
                "sandbox_manager_log",
                stale.control.sandbox_manager_log(sandbox_id, node_names=[drain.node_name], since_time=since),
            )
            finished = drain.drain_phase() == "drained"
            stale.check(
                "finishes_once_released",
                finished,
                "with the path back, the drain never finished: the hold wasn't the upload's",
                last=after[-1] if after else None,
            )
            stale.check(
                "reason_changes_once_released",
                finished or bool(after and after[-1]["reason"] != samples[-1].get("reason")),
                "the pending reason didn't change once the path was back",
                before=samples[-1].get("reason") if samples else None,
                after=after[-1].get("reason") if after else None,
            )
            drain.undrain_and_expect_cancelled()
            resident.wake()
            drain.expect_file(resident, REFUSED_ONLY_COPY_PATH)
            test.sandbox.wake()

        stale.expect_checks()
