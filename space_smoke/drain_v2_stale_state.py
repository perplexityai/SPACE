"""Stale state a v2 drain must survive, on a real Kind worker.

A long-lived worker's records outlive what it holds. The scenarios here put
such a worker in front of a v2 drain, drive the drain to its terminate
decision, and judge it:

- pins of durable sandboxes the sealed node doesn't list, and a sandbox
  still named as active there, don't hold it and are released, while a pin
  with no copy anywhere holds it until the sandbox is deleted;
- a capture the drain's own suspend left while uploads are cut holds it
  until a ready, live row of that capture exists;
- a failed restore's remnant on it is never terminated past while it is the
  sandbox's only usable copy, and nothing places the sandbox there again;
- with the restore-source hard pin on, a sandbox whose exact source names a
  drained and deleted node wakes on another node without stranding;
- a sandbox whose only copy a failed upload left on it holds it until the
  upload lands, or until an admin deletes the sandbox.

The shapes are driven through the product: suspends, uploads, wakes, a
node-local delete, a cut object-store path. What has no public path is
written by the one helper, `space_smoke.stale_state_seed`, from a real row a
scenario drove. Each scenario re-checks its shape at the moment the drain
reaches its decision: a shape some loop repaired first proves nothing, and
the run ends inconclusive.
"""
from __future__ import annotations

import re
import secrets
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any

from space_smoke.capabilities import DrainV2StaleStateControl
from space_smoke.drain_v2 import (
    STALL_ERROR_PREFIX,
    STATUS_DISPATCHED_FIELD,
    STATUS_FENCE_FIELD,
    TICK_SECONDS,
    DrainV2Assertions,
)
from space_smoke.runtime import InconclusiveSmoke, ResourceScope
from space_smoke.stale_state_seed import NodePin, SeedOwner, StaleStateSeed

if TYPE_CHECKING:
    from space_smoke.fixtures import CommandSandboxFixture

# Whether a portable restore that knows its source node renders a required
# node-affinity shortlist naming it; read wherever sandbox pods are rendered.
RESTORE_SOURCE_HARD_PIN_ENV = "SPACE_SANDBOX_RESTORE_SOURCE_NODE_HARD_PIN"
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
# How long a run waits, with the path cut, for the control plane to revert
# a failed restore: past the transient-lifecycle sweeper's restoring-episode
# deadline (1800 s from the restore's start, unset on Kind), with margin.
REVERT_WAIT_SECONDS = 2100
# The stall bound a run that watches a hold scopes to the controller
# (`v2_controller(stall_bound=...)`): a held drain evacuates nothing, and
# past Kind's 180 s the stall mark would end the watch inconclusive.
HOLD_STALL_BOUND_SECONDS = 900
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


@dataclass
class TerminateDecision:
    """How a `:terminate` ended its decision: dispatched; held or refused,
    with the fresh `drain_last_error` that says so (`refused`); or neither
    within the decision's time, which is not a hold."""

    dispatched: bool
    phase: str | None
    last_error: str | None
    seconds: float
    request: tuple[dict[str, str], str, str] | None = field(default=None, repr=False)
    refused: bool = False

    def names(self, sandbox_id: str) -> bool:
        """Whether a fresh hold or refusal names the sandbox by id."""

        return self.refused and sandbox_id in _UUID_IN_TEXT.findall(self.last_error or "")


def pods_seen(
    versions: Sequence[tuple[object, Mapping[str, Any]]], before: frozenset[str]
) -> dict[str, dict[str, Any]]:
    """Every pod a pod watch delivered that didn't exist before it started
    (`before`, by uid), keyed by uid, in the order each first appeared: its
    name, last node, phase, restore source node and storage URI, its
    required node affinity's node names and its `spec.affinity` as the first
    version had it, and, by the API server's timestamps, when it was
    created, found unschedulable, scheduled and deleted, with how long it sat
    unscheduled."""

    pods: dict[str, dict[str, Any]] = {}
    for view, document in versions:
        metadata = document.get("metadata") if isinstance(document, dict) else None
        meta = metadata if isinstance(metadata, dict) else {}
        uid = str(meta.get("uid") or "")
        if not uid or uid in before:
            continue
        spec = document.get("spec") if isinstance(document, dict) else None
        seen = pods.setdefault(uid, {
            "name": str(getattr(view, "pod_name", "")), "ever_unscheduled": False,
            "required_nodes": required_nodes(document),
            "affinity": (spec or {}).get("affinity") if isinstance(spec, dict) else None,
        })
        phase, node = str(getattr(view, "phase", "")), str(getattr(view, "node_name", ""))
        seen.update(node=node, phase=phase, restore_source_node=str(getattr(view, "restore_source_node", "")),
                    restore_storage_uri=str(getattr(view, "restore_storage_uri", "")),
                    deleted=bool(getattr(view, "deleting", False)))
        if phase == "Pending" and not node:
            seen["ever_unscheduled"] = True
        seen["created_at"] = meta.get("creationTimestamp")
        seen["deleted_at"] = meta.get("deletionTimestamp") or seen.get("deleted_at")
        status = document.get("status") if isinstance(document, dict) else None
        conditions = status.get("conditions") if isinstance(status, dict) else None
        for condition in conditions or []:
            if condition.get("type") != "PodScheduled":
                continue
            if condition.get("status") == "True":
                seen["scheduled_at"] = condition.get("lastTransitionTime")
            elif condition.get("reason") == "Unschedulable":
                seen.setdefault("unschedulable_at", condition.get("lastTransitionTime"))
                seen["unschedulable_message"] = str(condition.get("message") or "")[:300]
    for seen in pods.values():
        until = seen.get("scheduled_at") or seen.get("deleted_at")
        seen["unscheduled_seconds"] = _seconds_between(seen.get("created_at"), until)
    return pods


def _seconds_between(start: object, end: object) -> float | None:
    """Seconds between two API server timestamps, or `None` if either is missing."""

    if not isinstance(start, str) or not isinstance(end, str):
        return None
    return (_parsed(end) - _parsed(start)).total_seconds()


def _parsed(stamp: str) -> datetime:
    return datetime.fromisoformat(stamp.replace("Z", "+00:00"))


def required_nodes(document: Mapping[str, Any]) -> list[str]:
    """The node names a pod's required node affinity matches by name."""

    spec = document.get("spec") if isinstance(document, dict) else None
    affinity = (spec or {}).get("affinity") if isinstance(spec, dict) else None
    node_affinity = (affinity or {}).get("nodeAffinity") if isinstance(affinity, dict) else None
    required = (node_affinity or {}).get("requiredDuringSchedulingIgnoredDuringExecution") or {}
    return [
        value
        for term in required.get("nodeSelectorTerms") or []
        for match in term.get("matchFields") or []
        if match.get("key") == "metadata.name"
        for value in match.get("values") or []
    ]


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

    def clone_no_copy(self, template_id: str, group: str, count: int) -> float:
        """`count` clones of a real suspended row, pinned to the drained
        worker with no copy anywhere, in the run's synthetic organization."""

        seconds = self._seed.clone_no_copy(
            self._drain.bare_id(template_id), self._drain.node_id, self.owner(),
            tag=self.tag, group=group, count=count,
        )
        self.seeded[group] = self.seeded.get(group, 0) + count
        self._fixture.record(f"seeded_{group}_{count}", {"count": count, "insert_seconds": round(seconds, 1)})
        return seconds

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
                return TerminateDecision(False, phase, error, time.monotonic() - started, pending, refused=True)
            if time.monotonic() >= deadline:
                return TerminateDecision(False, phase, error, time.monotonic() - started, pending)
            self._fixture.wait(2)

    def expect_terminated(self, decision: TerminateDecision, *, failure: str, **evidence: Any) -> None:
        """The decision dispatched the termination; else `failure`, with why."""

        self._fixture.record(
            "terminate_decision",
            {
                "dispatched": decision.dispatched, "refused": decision.refused, "phase": decision.phase,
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

    def finish_leaving_the_worker_gone(self, decision: TerminateDecision) -> Callable[[], None]:
        """The rest of a dispatched terminate with the worker left gone
        (`DrainV2Assertions.finish_terminate_leaving_the_worker_gone`); what
        brings it back."""

        assert decision.request is not None
        labels, provider_id, replacement = decision.request
        return self._drain.finish_terminate_leaving_the_worker_gone(
            labels, provider_id, replacement, started=time.monotonic() - decision.seconds,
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
        `watch_seconds` and exactly `attempts` `:terminate`s, nothing fences
        or dispatches a termination and the node's row stays. Each read must
        show the hold for the stated reason in the stored report, the node's
        full one: it lists the sandbox `listed` (`evacuated`, with
        `artifact_id`, among the evacuations not recorded; or `pending`, its
        reason given, and with `pending_wait` its wait, the category of what
        it waits on). Each `:terminate` must answer as documented for a node
        it doesn't take: a 409 while the node isn't `drained`, or an accepted
        call followed, within `TERMINATE_DECISION_SECONDS`, by a fresh hold or
        refusal in `drain_last_error` (its wording, and which sandboxes it
        lists, are not read); any other answer fails the run. Once the last
        call is answered, the fence, dispatch, node row and `shape` are read
        once more, so no request lands after the last safety read and before
        the caller releases its fault. With `allow_stall`, a watch longer than any stall bound a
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
        # An accepted `:terminate` still waiting for its fresh hold or refusal.
        awaiting: dict[str, Any] | None = None
        stalled_at: int | None = None
        samples: list[dict[str, Any]] = []

        def safety_read() -> tuple[str | None, str]:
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
                terminate_answers=answers,
            )
            changed = shape()
            if changed is not None:
                raise InconclusiveSmoke(f"the seeded shape changed before the decision: {changed}")
            return phase, error

        while True:
            phase, error = safety_read()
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
            if awaiting is not None:
                if error != awaiting["error_before"] and (
                    error.startswith(TERMINATE_HELD_PREFIX) or error.startswith(TERMINATE_REFUSED_PREFIX)
                ):
                    awaiting["answer"]["then"] = error[:300]
                    awaiting = None
                else:
                    self._fixture.verify(
                        time.monotonic() < awaiting["deadline"],
                        "an accepted :terminate of the held node was never held or refused",
                        sandbox_id=bare,
                        drain_phase=phase,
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
            if awaiting is None and len(answers) < attempts and now - last_attempt >= 2 * TICK_SECONDS:
                code = drain.terminate_status()
                answer: dict[str, Any] = {"status": code, "phase": phase, "at": round(now - (until - watch_seconds))}
                answers.append(answer)
                last_attempt = now
                if code in (200, 202):
                    awaiting = {"error_before": error, "deadline": now + TERMINATE_DECISION_SECONDS, "answer": answer}
                else:
                    after = drain.drain_phase()
                    answer["phase_after"] = after
                    self._fixture.verify(
                        code == 409 and "drained" not in (phase, after),
                        "a :terminate of the held node answered neither the documented 409 for a node not "
                        "drained nor an accepted call",
                        sandbox_id=bare,
                        terminate_answers=answers,
                    )
            if now >= until and len(answers) >= attempts and awaiting is None:
                break
            self._fixture.wait(TICK_SECONDS)
        safety_read()
        seen = {
            "reads": reads + 1, "terminate_answers": answers, "last_error": drain.last_error(), "samples": samples,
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

    # --- a failed restore's remnant ----------------------------------------------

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

    def remnant_precondition(self, remnant: Mapping[str, Any], *, reverted: bool = False) -> dict[str, Any]:
        """The failed restore's shape before the action under test: the
        node's row `restoring` with its failure and a ready snapshot with a
        live storage location; with `reverted`, the control plane's row
        reverted to `suspended` with no restore lease, its marker naming that
        snapshot. Where the revert left its pointers is recorded, not judged:
        that is undecided. Anything else ends the run inconclusive. What it
        read, with the marked capture's artifact and live URIs as
        `marked_capture`."""

        drain = self._drain
        bare = remnant["sandbox_id"]
        before = remnant["failed"]
        row = self._seed.node_row(drain.node_name, bare)
        now = self._seed.control_row(bare)
        remote = self.live_copies(bare)
        marked = self.marked_capture(bare)
        seen = {
            "node_row": row, "control_row": now, "row_after_failure": before, "remote_copies": remote,
            "marked_capture": marked,
        }
        self._fixture.record("remnant_precondition", seen)
        problems = []
        if row is None or row["state"] != "restoring" or not (row["failure_reason"] or "").strip():
            problems.append("the node's restoring row with its failure is gone")
        if not remote:
            problems.append("no ready snapshot with a live storage location")
        if reverted and (now["lifecycle"] != "suspended" or now["restore_lease_token"]):
            problems.append("the control plane hasn't reverted the failed restore (suspended, no restore lease)")
        if reverted and marked is None:
            problems.append("the row's marker names no ready full snapshot with a live location")
        if problems:
            raise InconclusiveSmoke("the failed restore's precondition doesn't hold: " + "; ".join(problems))
        return seen

    # --- the restore-source hard pin -----------------------------------------------

    def hard_pin(self) -> AbstractContextManager[None]:
        """Run the body with the restore-source hard pin turned on for the
        run on every Deployment that renders sandbox pods, then checked once
        on their running pods: a run whose restore pods might be rendered
        without it proves nothing, so it ends inconclusive. The standing
        value goes back after."""

        return self._hard_pin_on()

    @contextmanager
    def _hard_pin_on(self) -> Iterator[None]:
        release = self._control.acquire_public_api_mutation()
        lease = self._scope.defer("release the public API mutation lease", release)
        standing = {target: reading["deployment"] for target, reading in self._control.restore_source_hard_pin().items()}
        if len(set(standing.values())) != 1:
            raise InconclusiveSmoke(f"the hard pin's standing value differs across Deployments: {standing}")
        restore = self._scope.defer(
            "put the standing hard pin back",
            lambda: self._control.set_restore_source_hard_pin(next(iter(standing.values()))),
            critical=True,
        )
        try:
            self._control.set_restore_source_hard_pin("true")
            pods = {
                pod: value
                for reading in self._control.restore_source_hard_pin().values()
                for pod, value in reading["pods"].items()
            }
            without = sorted(pod for pod, value in pods.items() if value != "true")
            self._fixture.record("hard_pin_on_every_renderer_pod", {"pods": len(pods), "without": without})
            if not pods or without:
                raise InconclusiveSmoke(f"the hard pin isn't on every pod that renders sandbox pods: {without}")
            yield
        finally:
            restore.release()
            lease.release()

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
        return self.wait_for_local_capture(bare, previous, timeout=timeout)

    def wait_for_local_capture(self, sandbox_id: str, previous: NodePin | None, *, timeout: float = 180) -> str:
        """Wait until the drained worker's row of the sandbox is `suspending`
        (or `suspended`) pinning an artifact `previous` didn't; that
        artifact id."""

        drain = self._drain
        bare = drain.bare_id(sandbox_id)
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

    def natural_only_copy(self, sandbox_id: str) -> tuple[str, Callable[[], str | None]]:
        """With the drained worker's path to the object store already cut,
        suspend the sandbox the ordinary way: its own upload fails, so the
        worker's capture is the only copy, nothing seeded. Its precondition,
        read and recorded: the worker's row pins the new capture, the
        control plane's row names the worker, and no ready, live copy exists
        anywhere; else the run ends inconclusive. The capture's artifact id,
        and a re-read of that shape for `expect_holds`."""

        drain = self._drain
        bare = drain.bare_id(sandbox_id)
        capture = self.suspend_locally(bare)
        row = self._seed.control_row(bare)
        pin = self._seed.node_pin(drain.node_name, bare)
        live = self.live_copies(bare)
        natural = {"control_row": row, "node_pin": pin and pin.__dict__, "live_copies": live, "capture": capture}
        self._fixture.record("natural_only_copy", natural)
        if not (
            pin is not None and pin.artifact_id == capture
            and drain.node_id in (row["active_node_id"], row["target_node_id"])
            and not live
        ):
            raise InconclusiveSmoke(f"the natural only copy's precondition doesn't hold: {natural}")

        def shape() -> str | None:
            now = self._seed.node_pin(drain.node_name, bare)
            copies = self.live_copies(bare)
            if now is not None and now.artifact_id == capture and not copies:
                return None
            return f"node pin {now}, live copies {copies}"

        return capture, shape

    def marked_capture(self, sandbox_id: str) -> dict[str, Any] | None:
        """The ready full snapshot the control plane's row marks
        (`current_local_artifact_id`), with its live storage URIs, sorted;
        None when the row has no marker or it names no such snapshot."""

        bare = self._drain.bare_id(sandbox_id)
        marker = self._seed.control_row(bare)["marker"]
        for src in self._seed.snapshot_sources(bare):
            if marker is not None and src["artifact"] == marker and src["state"] == "ready" and src["live_uris"]:
                return {"artifact": marker, "uris": sorted(src["live_uris"])}
        return None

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
