"""Stale state a v2 drain must survive, seeded on a real Kind worker.

A long-lived worker's records outlive what it holds. The scenarios here put
each shape in front of a v2 drain, drive the drain to its terminate
decision, and judge that decision:

- pins and placed rows the sealed node doesn't list don't hold it, unless a
  pinned sandbox has no copy anywhere, which holds it until the sandbox is
  deleted; and the terminate, the drained phase, the node-record delete and
  the admin holds read don't read more rows as there are more of them;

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
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from space_smoke.capabilities import DrainV2StaleStateControl
from space_smoke.drain_v2 import (
    STATUS_DISPATCHED_FIELD,
    TICK_SECONDS,
    DrainV2Assertions,
)
from space_smoke.runtime import ResourceScope
from space_smoke.stale_state_seed import MEASURED_TABLES, SeedOwner, StaleStateSeed

if TYPE_CHECKING:
    from space_smoke.fixtures import CommandSandboxFixture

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

    # --- a failed restore's remnant ----------------------------------------------

    # --- abandoned-restore retirement -----------------------------------------------

    # --- the node's artifact bookkeeping -------------------------------------------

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


