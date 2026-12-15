"""Crash and restart a firewall rules rollout's services at its risky moments, on Kind.

Built on `space_smoke/firewall_rules.py`. Each fault is shown to land at its
moment by state, not timing: a hold SIGSTOPs the process at the moment (a
half-applied set of slots, a round asked and unanswered, an issuance waiting
on a row), the state is read while it is stopped, and only then is it
killed. The paths that could recover in its place are cut first (node-ctl's
Internal API calls, or node-api's wakes), so only the path under test can.

Deliberate restarts go through `crash` and `replace`, which check that the
restart was exactly the one made and take it as the restart rule's new
baseline; any other restart still invalidates the run.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from datetime import datetime
from functools import partial
from typing import Any, Protocol

from space_smoke.capabilities import AmbiguousFirecrackerProbe, DuplicateFirecrackerPids, HeldProcesses, NodeServiceContainer
from space_smoke.execution_environment import Judge
from space_smoke.firewall_rules import (
    ALLOWED_PORT,
    BLOCKED_PORT,
    NODE_CTL,
    NODE_MANAGER,
    TABLE_ABSENT,
    FirewallRulesAssertions,
    FirewallRulesControl,
    Pushed,
    Worker,
    drop_rule,
    rule_comments,
    rule_ids,
    ruleset,
)
from space_smoke.runtime import (
    Compensation,
    InconclusiveSmoke,
    ResourceScope,
    SmokeConfigurationError,
)

NODES_PATH = "/admin/api/v1/nodes"
# The adapters' `block_node_traffic` paths.
NODE_API = "node-api"
NODE_CTL_INTERNAL_API = "node-ctl-internal-api"
# A marker per revision, on a port nothing listens on.
MARKER_PORT = 18090
POLL_SECONDS = 1.0
# A stopped process must be killed well inside its liveness probe's failures.
LIVENESS_MARGIN_SECONDS = 5
RESTART_TIMEOUT_SECONDS = 180.0
# A pass after a restart, with no delivery.
CONVERGE_TIMEOUT_SECONDS = 60.0
# A round's answer must come before REPORT_MAX_AGE (300 s) lets a new round rescue it.
SAME_ROUND_SECONDS = 240.0
# Past node-ctl's last resend of a Report it sent before a cut: REPORT_RETRY's
# three attempts of REPORT_BUDGET plus CONNECT_MARGIN (12 s), and two backoffs
# of at most 2.4 s.
REPORT_RESENDS_SECONDS = 45.0
# What kill_mid_check spends between finding R and the kill: both cuts and the
# crash's own reads.
KILL_SETUP_SECONDS = 15
# The issuance's lease (60 s) lapses, and the controller retakes it.
REISSUE_TIMEOUT_SECONDS = 240.0
# ATTEMPT_DEADLINE (600 s) plus MAX_ATTEMPTS (3) charged revisits.
WAKE_HELD_TIMEOUT_SECONDS = 720.0
WAKE_HELD = "the node's trigger stayed held, so it was never asked"
MAX_ATTEMPTS = 3
ATTEMPTS = 3


class _Missed(Exception):
    """A stop that didn't land at its moment; the case tries again."""

    def __init__(self, pushed: Pushed, why: str) -> None:
        super().__init__(why)
        self.pushed = pushed


def case_revision(run: str, case: str) -> dict[str, object]:
    """Drops BLOCKED_PORT, plus a run- and case-unique marker rule."""

    return ruleset(drop_rule("block-blocked-port", BLOCKED_PORT), drop_rule(f"{run}-{case}", MARKER_PORT))


def expected(revision: Mapping[str, Any]) -> list[str]:
    return [f"space-firewall-rule:{rule_id}" for rule_id in rule_ids(revision)]


def _stamp(text: object) -> datetime:
    return datetime.fromisoformat(str(text))


class FirewallRulesFaultControl(FirewallRulesControl, Protocol):
    """Kind-only faults behind [`FirewallRulesFaults`]."""

    def stop_node_manager_when(
        self, node_name: str, mode: str, *, netns: Sequence[str] = ..., marker: str = ..., timeout: float = ...
    ) -> Any:
        """An armed watch: `wait()` gives the held processes or None, `cancel()` ends it."""
        ...

    def stop_processes(self, node_name: str, pids: Sequence[int], main: int) -> HeldProcesses: ...

    def kill_held(self, held: HeldProcesses, container_id: str) -> float: ...

    def continue_held(self, held: HeldProcesses) -> None: ...

    def restart_node_service(self, node_name: str, component: str, *, timeout: float) -> str: ...

    def controller_pods(self) -> list[Any]: ...

    def controller_containers(self) -> list[tuple[Any, str, int]]: ...

    def firewall_rules_node_round(self, node_id: str) -> dict[str, Any] | None: ...

    def hold_firewall_rules_assignments(self, node_ids: Sequence[str], *, seconds: int) -> Callable[[], None]: ...

    def firewall_rules_hold_blocked(self) -> list[dict[str, Any]]: ...

    def backends_alive(self, pids: Sequence[int]) -> list[int]: ...

    def drop_firewall_rules_table(self, node_name: str, netns: str) -> None: ...

    def firecracker_pid(self, node_name: str, sandbox_id: str) -> int | None: ...

    def firewall_rules_recorded_generation(self, node_name: str) -> int | None: ...

    def block_node_traffic(self, node_name: str, path: str) -> None: ...

    def unblock_node_traffic(self, node_name: str, path: str) -> None: ...

    def stopped_node_services(self, node_name: str) -> list[str]: ...


class FirewallRulesFaults:
    """Faults at a rollout's risky moments; each case ends checked for no false match, one issue per
    target, checked launches, a visible end and matching traffic."""

    def __init__(
        self,
        fixture: Judge,
        firewall: FirewallRulesAssertions,
        control: FirewallRulesFaultControl,
        scope: ResourceScope,
        *,
        wait: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        wall: Callable[[], float] = time.time,
    ) -> None:
        self._fixture = fixture
        self._firewall = firewall
        self._control = control
        self._scope = scope
        self._wait = wait
        self._clock = clock
        # The Kind nodes' clock: they are containers on this host.
        self._wall = wall
        self._resumes: dict[tuple[str, int], Compensation] = {}

    # --- deliberate restarts ------------------------------------------------

    def _container(self, worker: Worker, component: str, *, pod: str | None = None) -> NodeServiceContainer:
        return self._control.node_service_container(worker.name, component, pod=pod)

    def hold_bound(self, worker: Worker, component: str) -> float:
        """How long `component` may stay stopped before its liveness probe could act."""

        container = self._container(worker, component)
        if not container.liveness_period_seconds or not container.liveness_failure_threshold:
            raise InconclusiveSmoke(f"{component} on {worker.name} runs no liveness probe to bound a hold by")
        return (container.liveness_failure_threshold - 1) * container.liveness_period_seconds - LIVENESS_MARGIN_SECONDS

    @contextmanager
    def held(self, held: HeldProcesses) -> Iterator[HeldProcesses]:
        """Continue `held` on the way out unless `kill` killed it meanwhile."""

        key = (held.node_name, held.main)
        self._resumes[key] = self._scope.defer(
            f"continue {list(held.pids)} on {held.node_name}", lambda: self._control.continue_held(held), critical=True
        )
        try:
            yield held
        finally:
            if resume := self._resumes.pop(key, None):
                resume.release()

    def resume(self, held: HeldProcesses) -> None:
        """Continue `held` now, spending its continue on the way out."""

        if resume := self._resumes.pop((held.node_name, held.main), None):
            resume.release()

    def kill(self, held: HeldProcesses, container_id: str) -> float:
        """SIGKILL `held`; its continue is then disarmed. The node clock after."""

        killed_at = self._control.kill_held(held, container_id)
        if resume := self._resumes.pop((held.node_name, held.main), None):
            resume.disarm()
        return killed_at

    def crash(self, worker: Worker, component: str, held: HeldProcesses) -> None:
        """SIGKILL the stopped `held`, `component`'s main process, and require exactly that restart."""

        before = self._container(worker, component)
        bound = self.hold_bound(worker, component)
        self._firewall.expect_node_managers_unchanged(f"before {component} on {worker.name} was crashed")
        killed_at = self.kill(held, before.container_id)
        self._fixture.record(f"crash_{worker.name}_{component}_{held.main}", {"held": vars(held), "killed_at": killed_at})
        if killed_at - held.stopped_at > bound:
            raise InconclusiveSmoke(
                f"{component} on {worker.name} stayed stopped {killed_at - held.stopped_at:.1f} s, past the "
                f"{bound} s its liveness probe allows, so the restart may not be ours"
            )
        after = self._await_container(worker, component, lambda c: c.container_id != before.container_id and c.ready)
        self._fixture.verify(
            after.pod_uid == before.pod_uid
            and after.restart_count == before.restart_count + 1
            and after.last_container_id == before.container_id
            and after.last_exit_code == 137
            and after.last_reason != "OOMKilled",
            f"{component} on {worker.name} must restart once, in its pod, from our SIGKILL",
            before=vars(before),
            after=vars(after),
        )
        self._rebaseline(worker, component, after)

    def replace(self, worker: Worker, component: str) -> None:
        """Delete `component`'s pod gracefully and require a fresh, Ready replacement."""

        before = self._container(worker, component)
        self._firewall.expect_node_managers_unchanged(f"before {component} on {worker.name} was replaced")
        pod = self._control.restart_node_service(worker.name, component, timeout=RESTART_TIMEOUT_SECONDS)
        after = self._container(worker, component, pod=pod)
        self._fixture.verify(
            after.pod_uid != before.pod_uid and after.restart_count == 0 and after.last_container_id is None and after.ready,
            f"{component} on {worker.name} must be replaced by a fresh Ready pod",
            before=vars(before),
            after=vars(after),
        )
        self._rebaseline(worker, component, after)

    def _rebaseline(self, worker: Worker, component: str, after: NodeServiceContainer) -> None:
        self._firewall.expect_node_managers_unchanged(
            f"while {component} on {worker.name} restarted", excluding=(worker.name, component)
        )
        self._firewall.rebaseline(worker.name, component, after.identity)

    def _await_container(
        self, worker: Worker, component: str, done: Callable[[NodeServiceContainer], bool]
    ) -> NodeServiceContainer:
        deadline = self._clock() + RESTART_TIMEOUT_SECONDS
        while True:
            try:
                container = self._container(worker, component)
                if done(container):
                    return container
            except SmokeConfigurationError:
                container = None
            self._fixture.verify(
                self._clock() < deadline, f"{component} on {worker.name} must come back Ready", container=container and vars(container)
            )
            self._wait(POLL_SECONDS)

    # --- reads ------------------------------------------------------------------

    def baseline(self, previous: Pushed) -> dict[str, int]:
        """Each worker's assignment generation now, read from `previous`'s items; none is 0."""

        items = self._firewall.items(previous.rollout_id)
        workers = sorted(worker.node_id for worker in self._firewall.workers)
        if sorted(str(item.get("node_id")) for item in items) != workers:
            raise InconclusiveSmoke(f"rollout {previous.rollout_id} didn't target exactly the workers {workers}")
        generations = {
            str(item["node_id"]): int((item.get("current_assignment") or {}).get("assignment_generation") or 0)
            for item in items
        }
        self._fixture.record(f"generations_before_{previous.rollout_id}", generations)
        return generations

    def expect_issued_once(self, pushed: Pushed, before: Mapping[str, int], *, adopted: str | None = None) -> None:
        """Each issued target was assigned once (g0+1) and stamped at it; with `adopted`, aborted back after."""

        items = self._firewall.items(pushed.rollout_id)
        wrong = []
        for item in items:
            g0 = before[str(item["node_id"])]
            issued = (item.get("issued") or {}).get("assignment_generation")
            current = item.get("current_assignment") or {}
            now = int(current.get("assignment_generation") or 0)
            if issued is None:
                good = now == g0
            elif adopted is None:
                good = issued == g0 + 1 == now and item.get("assignment_changed_since_issue") is False
            else:
                good = issued == g0 + 1 and now == g0 + 2 and current.get("revision_id") == adopted
            if not good:
                wrong.append(item)
        self._fixture.verify(not wrong, "each target must be issued once, at one assignment write", wrong=wrong, before=dict(before))

    def round(self, worker: Worker) -> dict[str, Any]:
        found = self._control.firewall_rules_node_round(worker.node_id) or {}
        self._fixture.record(f"round_{worker.name}", found)
        return found

    def trigger(self, worker: Worker) -> dict[str, Any] | None:
        """The node's queued reconcile trigger, from the admin node read."""

        response = self._control.console_api("GET", f"{NODES_PATH}/{worker.node_id}")
        body = response.body if isinstance(response.body, dict) else {}
        if response.status != 200 or body.get("read_state_error"):
            raise InconclusiveSmoke(f"the admin API couldn't read {worker.name}'s trigger: {response.status} {body!r:.300}")
        return body.get("reconcile_trigger")

    def slots(self, on: Worker, guests: Sequence[Any]) -> dict[str, list[str]]:
        """Each slot's rule comments on `on`: the guests' (leased) and the idle ones."""

        found: dict[str, list[str]] = {}
        for guest in guests:
            readback = self._firewall.guest_readback(guest, on)
            found[readback.netns] = rule_comments(readback)
        for readback in self._control.firewall_rules_readbacks(on.name, None):
            found[readback.netns] = rule_comments(readback)
        return found

    @staticmethod
    def leased_hold(slots: Mapping[str, list[str]], leased: Sequence[str], revision: Mapping[str, Any]) -> bool:
        """In one sweep's `slots`, every `leased` slot holds `revision`."""

        return all(slots[netns] == expected(revision) for netns in leased)

    def leased(self, on: Worker, guests: Sequence[Any]) -> list[str]:
        return [self._firewall.guest_readback(g, on).netns for g in guests]

    def await_slots(self, on: Worker, guests: Sequence[Any], revision: Mapping[str, Any], *, timeout: float = 120.0) -> None:
        """Every slot on `on`, idle ones included, reads back `revision`: no false match."""

        deadline = self._clock() + timeout
        while self._clock() < deadline:
            if all(comments == expected(revision) for comments in self.slots(on, guests).values()):
                break
            self._wait(POLL_SECONDS)
        for guest in guests:
            self._firewall.expect_rules(guest, on, revision)
        self._firewall.expect_idle_rules(on, revision)

    def expect_traffic(self, guest: Any) -> None:
        """Traffic agrees: the blocked port drops, the allowed one answers."""

        self._firewall.expect_blocked(guest, BLOCKED_PORT)
        self._firewall.expect_reachable(guest, ALLOWED_PORT)

    def expect_launch_checked(self, on: Worker, revision: Mapping[str, Any]) -> Any:
        """A new sandbox on `on` launches only on its slot's proved rules."""

        guest = self._firewall.create_guest(on=on)
        self._firewall.expect_rules(guest, on, revision)
        self.expect_traffic(guest)
        return guest

    def finish_case(self, pushed: Pushed, before: Mapping[str, int], on: Worker, guests: Sequence[Any], *, default: Pushed) -> None:
        """Done on `on`, checked; then abort, and `on` reads `default` back."""

        self._firewall.await_canary_done(pushed)
        self.await_slots(on, guests, pushed.revision)
        self.expect_issued_once(pushed, before)
        guest = self.expect_launch_checked(on, pushed.revision)
        self.expect_traffic(guests[0])
        self.abort_back(pushed, before, on, [*guests, guest], default=default)

    def abort_back(self, pushed: Pushed, before: Mapping[str, int], on: Worker, guests: Sequence[Any], *, default: Pushed) -> None:
        self._firewall.abort(pushed, adopted=default.revision_id)
        self.await_slots(on, guests, default.revision)
        self.expect_issued_once(pushed, before, adopted=default.revision_id)
        self.expect_traffic(guests[0])

    @contextmanager
    def blocked(self, worker: Worker, path: str) -> Iterator[None]:
        unblock = self._scope.defer(
            f"unblock {path} on {worker.name}", lambda: self._control.unblock_node_traffic(worker.name, path), critical=True
        )
        self._control.block_node_traffic(worker.name, path)
        try:
            yield
        finally:
            unblock.release()

    def _retry(self, pushed: Pushed, before: Mapping[str, int], on: Worker, guests: Sequence[Any], default: Pushed, why: str) -> None:
        self._fixture.record(f"missed_{pushed.rollout_id}", why)
        self._firewall.await_canary_done(pushed)
        self.abort_back(pushed, before, on, guests, default=default)

    def expect_clean(self) -> None:
        """No rollout left unfinished; on each worker no trigger held, service stopped or smoke netfilter rule left."""

        unfinished = self._firewall.unfinished()
        self._fixture.verify(not unfinished, "no firewall rollout may be left unfinished", unfinished=unfinished)
        for worker in self._firewall.workers:
            trigger = self.trigger(worker)
            self._fixture.verify(
                not trigger or not (trigger.get("dead_at") or trigger.get("attempts")),
                f"{worker.name}'s trigger must not be left held",
                trigger=trigger,
            )
            left = self._control.smoke_traffic_rules(worker.name)
            self._fixture.verify(not left, f"no smoke netfilter rule may be left on {worker.name}", rules=left)
            stopped = self._control.stopped_node_services(worker.name)
            self._fixture.verify(not stopped, f"no node service may be left stopped on {worker.name}", stopped=stopped)

    def _push_watched(
        self, revision: Mapping[str, Any], default: Pushed, on: Worker, what: str, mode: str, **watch: Any
    ) -> tuple[Pushed, HeldProcesses | None]:
        """Push `revision` against `default` with a stop of `on`'s node-manager already armed."""

        armed = self._control.stop_node_manager_when(on.name, mode, timeout=120, **watch)
        try:
            pushed = self._firewall.push(revision, expected=default.revision_id, reason=f"space_smoke firewall faults {what}")
            self._firewall.require_canary(pushed, on)
        except BaseException as error:
            armed.cancel()
            # A stop it made before the cancel; a failing watch doesn't replace the push's error.
            try:
                if held := armed.wait():
                    self._control.continue_held(held)
            except Exception as watch_error:
                error.add_note(f"the node-manager watch then failed too: {watch_error}")
            raise
        return pushed, armed.wait()

    # --- case 1: node-manager killed mid-pass ---------------------------------------

    def kill_mid_pass(self, run: str, default: Pushed, on: Worker, guests: Sequence[Any]) -> None:
        """Stopped once its pass has done one leased slot but not another, then killed with node-ctl cut off:
        its restart alone re-applies every leased slot from the saved record."""

        self._fixture.verify(len(guests) >= 3, "the case needs three leased slots")
        for attempt in range(ATTEMPTS):
            before = self.baseline(default)
            revision = case_revision(run, f"mid-pass-{attempt}")
            leased = self.leased(on, guests)
            pushed, held = self._push_watched(
                revision, default, on, f"mid-pass {attempt}", "mid-pass", netns=leased
            )
            if held is None:
                self._retry(pushed, before, on, guests, default, "the pass ran before the watcher saw it")
                continue
            with self.held(held):
                every = self.slots(on, guests)
                rules = {netns: every[netns] for netns in leased}
                item = self._firewall.item(pushed, on)
                round_ = self.round(on)
                fresh = [netns for netns, comments in rules.items() if comments == expected(revision)]
                stale = [netns for netns, comments in rules.items() if comments == expected(default.revision)]
                unasked = round_.get("accepted_generation") != item["issued"]["assignment_generation"] and (
                    round_.get("pending_round_issued_at") is None
                    or _stamp(round_["pending_round_issued_at"]) < _stamp(item["issued"]["issued_at"])
                )
                self._fixture.record(f"mid_pass_{attempt}", {"held": vars(held), "rules": rules, "round": round_, "item": item})
                if not (fresh and stale and len(fresh) + len(stale) == len(rules) and unasked):
                    self.resume(held)
                    self._retry(pushed, before, on, guests, default, f"not half-applied and unasked: {rules} {round_}")
                    continue
                pids = {g.sandbox.sandbox_id: self._control.firecracker_pid(on.name, g.sandbox.sandbox_id) for g in guests}
                self._fixture.verify(all(pids.values()), "every guest must run one Firecracker", pids=pids)
                with self.blocked(on, NODE_CTL_INTERNAL_API):
                    self.crash(on, NODE_MANAGER, held)
                    deadline = self._clock() + CONVERGE_TIMEOUT_SECONDS
                    while not self.leased_hold(slots := self.slots(on, guests), leased, revision):
                        self._fixture.verify(
                            self._clock() < deadline,
                            "with no delivery possible, the restarted node-manager must re-apply every leased slot",
                            slots=slots,
                        )
                        self._wait(POLL_SECONDS)
                    self._confirm_same_guests(on.name, pids)
                    self.await_settled_slots(on)
            self.finish_case(pushed, before, on, guests, default=default)
            return
        raise InconclusiveSmoke(f"no stop landed mid-pass in {ATTEMPTS} attempts")

    def _confirm_same_guests(self, node: str, before: Mapping[str, int | None]) -> None:
        try:
            after = {sandbox: self._control.firecracker_pid(node, sandbox) for sandbox in before}
        except (AmbiguousFirecrackerProbe, DuplicateFirecrackerPids) as error:
            raise InconclusiveSmoke(f"cannot rule out a new guest launch: {error}") from error
        if after != before:
            raise InconclusiveSmoke(f"a guest's Firecracker changed meanwhile ({before} -> {after}); its launch could have applied it")

    def await_settled_slots(self, on: Worker) -> None:
        """Every slot on `on` leased, or ready and healthy: a pass will list them all."""

        deadline = self._clock() + RESTART_TIMEOUT_SECONDS
        while True:
            slots = self._control.worker_network_slots(on.name)
            if slots and all(s["state"] == "leased" or (s["state"] == "ready" and s["health"] == "healthy") for s in slots):
                return
            self._fixture.verify(self._clock() < deadline, f"{on.name}'s slots must settle after the restart", slots=slots)
            self._wait(POLL_SECONDS)

    # --- case 3: node-manager restarted after done -----------------------------------

    def restart_after_done(self, run: str, default: Pushed, on: Worker, guests: Sequence[Any]) -> None:
        """Done stays done over a graceful restart, the rules unchanged; a launch after it installs its own slot."""

        before = self.baseline(default)
        revision = case_revision(run, "after-done")
        pushed = self._firewall.push(revision, expected=default.revision_id, reason="space_smoke firewall faults after done")
        self._firewall.require_canary(pushed, on)
        self._firewall.await_canary_done(pushed)
        self.await_slots(on, guests, revision)
        done = self._firewall.item(pushed, on)
        round_ = self.round(on)
        self._fixture.verify(
            round_.get("pending_round") is None
            and self._control.firewall_rules_recorded_generation(on.name) == done["issued"]["assignment_generation"],
            "before the restart: done, no round pending, the record at the issued generation",
            round=round_,
            item=done,
        )
        rules = self.slots(on, guests)
        self.replace(on, NODE_MANAGER)
        self.await_settled_slots(on)
        again = self._firewall.item(pushed, on)
        self._fixture.verify(
            again.get("phase") == "done" and again.get("issued") == done.get("issued")
            and (again.get("evidence") or {}).get("accepted_round") == (done.get("evidence") or {}).get("accepted_round"),
            "the item stays done at the same generation and round over the restart",
            before=done,
            after=again,
        )
        now = self.slots(on, guests)
        self._fixture.verify(
            set(rules) <= set(now) and all(now[netns] == comments for netns, comments in rules.items()),
            "the restart leaves every slot's rules as they were",
            before=rules,
            after=now,
        )
        # Nothing but the launch's own check can restore a dropped table: the
        # leased slot dropped too stays empty unless a pass ran.
        witness = self.leased(on, guests[:1])[0]
        idle = [netns for netns in now if netns not in self.leased(on, guests)]
        for netns in [*idle, witness]:
            self._control.drop_firewall_rules_table(on.name, netns)
        guest = self._firewall.create_guest(on=on)
        self._firewall.expect_rules(guest, on, revision)
        self.expect_traffic(guest)
        launched = self.leased(on, [guest])[0]
        empty = self._firewall.guest_readback(guests[0], on)
        self._fixture.verify(
            (launched in idle or launched not in now)
            and empty.exit_code != 0 and TABLE_ABSENT.search(empty.stderr) is not None,
            "the launch's slot held no rules before it, and no pass ran: the dropped leased slot has no table",
            launched=launched,
            dropped=[*idle, witness],
            witness=vars(empty),
        )
        self.expect_issued_once(pushed, before)
        self.abort_back(pushed, before, on, [*guests, guest], default=default)

    # --- case 2: node-manager killed mid-check ---------------------------------------

    def kill_mid_check(self, run: str, default: Pushed, on: Worker, guests: Sequence[Any]) -> None:
        """Stopped after its pass and killed with round R pending, wakes cut: node-ctl's retry reaches the
        new node-manager, which answers R."""

        for attempt in range(ATTEMPTS):
            before = self.baseline(default)
            revision = case_revision(run, f"mid-check-{attempt}")
            pushed, held = self._push_watched(
                revision, default, on, f"mid-check {attempt}", "settled",
                netns=self.leased(on, guests), marker=expected(revision)[-1],
            )
            if held is None:
                self._retry(pushed, before, on, guests, default, "the pass never settled under the watcher")
                continue
            with self.held(held):
                item = self._firewall.item(pushed, on)
                issued_at = _stamp(item["issued"]["issued_at"])
                generation = item["issued"]["assignment_generation"]
                bound = self.hold_bound(on, NODE_MANAGER)
                asked = None
                while True:
                    round_ = self.round(on)
                    if round_.get("accepted_generation") == generation:
                        break
                    pending = round_.get("pending_round_issued_at")
                    if pending is not None and _stamp(pending) >= issued_at and self.trigger(on) is None:
                        asked = round_
                        break
                    if self._wall() - held.stopped_at > bound - KILL_SETUP_SECONDS:
                        break
                    self._wait(0.5)
                if asked is None:
                    self.resume(held)
                    self._retry(pushed, before, on, guests, default, f"no round asked and woken while stopped: {round_}")
                    continue
                self._fixture.record(f"mid_check_{attempt}", {"held": vars(held), "round": asked, "item": item})
                with self.blocked(on, NODE_API):
                    # The old node-manager may have answered R just before the stop. Its Report fails
                    # under this cut, and outlasting the Report's resends ends that pass unanswered; one
                    # internal-api already received commits within its statement timeouts, well inside
                    # the wait. R still pending then can only be answered by a later pass's Sync to the
                    # new node-manager.
                    with self.blocked(on, NODE_CTL_INTERNAL_API):
                        cut_at = self._clock()
                        self.crash(on, NODE_MANAGER, held)
                        self._wait(max(0.0, cut_at + REPORT_RESENDS_SECONDS - self._clock()))
                        cut = self.round(on)
                    unanswered = cut.get("pending_round") == asked["pending_round"]
                    if unanswered:
                        deadline = self._clock() + SAME_ROUND_SECONDS
                        while True:
                            item = self._firewall.item(pushed, on)
                            if item.get("phase") == "done":
                                break
                            self._fixture.verify(
                                self._clock() < deadline and item.get("phase") != "failed",
                                "with wakes cut, node-ctl's Sync retry must get round R answered",
                                item=item,
                                round=asked,
                            )
                            self._wait(POLL_SECONDS)
                        self._fixture.verify(
                            (item.get("evidence") or {}).get("accepted_round") == asked["pending_round"],
                            "the item is done from round R itself",
                            item=item,
                            round=asked,
                        )
            if not unanswered:
                self._retry(pushed, before, on, guests, default, f"round R was answered before the kill: {cut}")
                continue
            self.finish_case(pushed, before, on, guests, default=default)
            return
        raise InconclusiveSmoke(f"no stop landed mid-check in {ATTEMPTS} attempts")

    # --- case 7: node-manager killed mid-trial ----------------------------------------

    def kill_mid_trial(self, run: str, default: Pushed, on: Worker, guests: Sequence[Any]) -> None:
        """Stopped while it tries the revision in a scratch namespace, before accepting it, then killed
        with wakes cut: node-ctl's Sync retry gets it accepted and applied."""

        for attempt in range(ATTEMPTS):
            before = self.baseline(default)
            recorded = self._control.firewall_rules_recorded_generation(on.name)
            revision = case_revision(run, f"mid-trial-{attempt}")
            pushed, held = self._push_watched(revision, default, on, f"mid-trial {attempt}", "trial")
            if held is None:
                self._retry(pushed, before, on, guests, default, "no trial was seen")
                continue
            with self.held(held):
                slots = self._control.worker_network_slots(on.name)
                still = self._control.firewall_rules_recorded_generation(on.name)
                self._fixture.record(f"mid_trial_{attempt}", {"held": vars(held), "slots": slots, "recorded": still})
                if held.detail.get("links") != ["lo"] or still != recorded or not slots or any(
                    s["state"] in ("creating", "resetting") for s in slots
                ):
                    self.resume(held)
                    self._retry(pushed, before, on, guests, default, "not stopped in the trial before the accept")
                    continue
                with self.blocked(on, NODE_API):
                    self.crash(on, NODE_MANAGER, held)
                    generation = self._firewall.item(pushed, on)["issued"]["assignment_generation"]
                    deadline = self._clock() + CONVERGE_TIMEOUT_SECONDS
                    leased = self.leased(on, guests)
                    while not (
                        self._control.firewall_rules_recorded_generation(on.name) == generation
                        and self.leased_hold(self.slots(on, guests), leased, revision)
                    ):
                        self._fixture.verify(
                            self._clock() < deadline,
                            "with wakes cut, node-ctl's Sync retry must get the revision accepted and applied",
                            recorded=self._control.firewall_rules_recorded_generation(on.name),
                        )
                        self._wait(POLL_SECONDS)
            self.finish_case(pushed, before, on, guests, default=default)
            return
        raise InconclusiveSmoke(f"no stop landed in the trial in {ATTEMPTS} attempts")

    # --- case 4: the controller killed mid-issue ---------------------------------------

    def kill_controllers_mid_issue(self, run: str, default: Pushed) -> tuple[Pushed, Worker, Worker]:
        """Every controller killed while it holds the canary's issuance lease, then the rolling
        target's: the next takes each lapsed lease back, and B completes with every target issued
        once; B, its canary and the other worker."""

        for attempt in range(ATTEMPTS):
            before = self.baseline(default)
            revision = case_revision(run, f"mid-issue-{attempt}")
            reason = f"space_smoke firewall faults mid-issue {attempt}"
            try:
                pushed = self._issue_killed(
                    partial(self._firewall.push, revision, expected=default.revision_id, reason=reason),
                    self._firewall.workers,
                )
            except _Missed as missed:
                self._fixture.record(f"missed_mid_issue_{attempt}", str(missed))
                self._firewall.abort(missed.pushed, adopted=default.revision_id)
                continue
            canary = self._firewall.await_canary_done(pushed)
            other = next(worker for worker in self._firewall.workers if worker != canary)
            try:
                self._issue_killed(partial(self._promoted, pushed), [other])
            except _Missed as missed:
                self._fixture.record(f"missed_mid_issue_{attempt}", str(missed))
                # Every target issued, it completes; the next attempt pushes against it.
                self._firewall.await_completed(pushed)
                default = pushed
                continue
            self._firewall.await_completed(pushed)
            self.expect_issued_once(pushed, before)
            return pushed, canary, other
        raise InconclusiveSmoke(f"no stop landed while a controller held an issuance lease in {ATTEMPTS} attempts")

    def _promoted(self, pushed: Pushed) -> Pushed:
        self._firewall.promote(pushed)
        return pushed

    def _issue_killed(self, start: Callable[[], Pushed], targets: Sequence[Worker]) -> Pushed:
        """`start` (a push or a promotion) has the controller issue to one of `targets` while their
        assignment rows are held; it is stopped while it holds that lease, every controller is
        killed, and the next takes the lapsed lease back and issues once."""

        containers = self._control.controller_containers()
        before_pods = {pod.name: pod for pod in self._control.controller_pods()}
        release = self._control.hold_firewall_rules_assignments([t.node_id for t in targets], seconds=180)
        hold = self._scope.defer("end the firewall assignment hold", release, critical=True)
        try:
            pushed = start()
            deadline = self._clock() + 60
            while True:
                blocked = self._control.firewall_rules_hold_blocked()
                leased = [
                    item for item in self._firewall.items(pushed.rollout_id)
                    if item.get("phase") == "in_flight" and not item.get("issued") and item.get("lease_expires_at")
                    and item.get("node_id") in {t.node_id for t in targets}
                ]
                if blocked and len(leased) == 1:
                    break
                self._fixture.verify(self._clock() < deadline, "the controller must block issuing behind the hold")
                self._wait(POLL_SECONDS)
            by_node: dict[str, list[tuple[Any, str, int]]] = {}
            for entry in containers:
                by_node.setdefault(entry[0].node, []).append(entry)
            with ExitStack() as stack:
                stopped = [
                    (stack.enter_context(self.held(self._control.stop_processes(node, [pid for _, _, pid in entries], entries[0][2]))), entries)
                    for node, entries in by_node.items()
                ]
                lease = leased[0]
                after = next(i for i in self._firewall.items(pushed.rollout_id) if i.get("node_id") == lease["node_id"])
                self._fixture.record(f"mid_issue_{lease['node_id']}", {"blocked": blocked, "lease": lease, "after_stop": after, "containers": [
                    {"pod": pod.name, "container": cid, "pid": pid} for pod, cid, pid in containers]})
                failures = []
                for held, entries in stopped:
                    for _, cid, pid in entries:
                        try:
                            # The node's continue stays armed: a CONT to a dead pid is harmless.
                            self._control.kill_held(HeldProcesses(held.node_name, pid, (pid,), held.stopped_at, {}), cid)
                        except Exception as error:  # noqa: BLE001 - every controller must still be killed
                            failures.append(error)
                if failures:
                    raise failures[0]
            self._await_controllers(before_pods)
            landed = (
                after.get("phase") == "in_flight" and not after.get("issued")
                and after.get("lease_expires_at") == lease["lease_expires_at"] and after.get("attempts") == lease["attempts"]
            )
            backends = [int(entry["pid"]) for entry in blocked]
        finally:
            # The killed controller's backend waits on the hold, and only notices its client is
            # gone once the hold ends; it can't commit without the client.
            hold.release()
        deadline = self._clock() + 60
        while self._control.backends_alive(backends):
            self._fixture.verify(self._clock() < deadline, "the killed controller's backends must go", backends=backends)
            self._wait(POLL_SECONDS)
        deadline = self._clock() + REISSUE_TIMEOUT_SECONDS
        while True:
            item = next(i for i in self._firewall.items(pushed.rollout_id) if i.get("node_id") == lease["node_id"])
            if item.get("issued"):
                break
            self._fixture.verify(self._clock() < deadline, "the next controller must take the lapsed lease back and issue", item=item)
            self._wait(POLL_SECONDS)
        if not landed:
            # Issued, so the retry can abort it back, or let it complete.
            raise _Missed(pushed, f"the controller moved on before it was stopped: {lease} -> {after}")
        self._fixture.verify(
            _stamp(item["issued"]["issued_at"]) >= _stamp(lease["lease_expires_at"]),
            "the target is issued only once the killed controller's lease lapsed",
            lease=lease,
            item=item,
        )
        return pushed

    def _await_controllers(self, before: Mapping[str, Any]) -> None:
        deadline = self._clock() + RESTART_TIMEOUT_SECONDS
        while True:
            pods = {pod.name: pod for pod in self._control.controller_pods()}
            restarted = sorted(pods) == sorted(before) and all(
                pods[name].restart_count == before[name].restart_count + 1 and pods[name].last_exit_code == 137
                and pods[name].ready
                for name in before
            )
            if restarted:
                return
            self._fixture.verify(
                self._clock() < deadline, "every controller must restart once, in its pod, from our SIGKILL",
                before={n: vars(p) for n, p in before.items()}, after={n: vars(p) for n, p in pods.items()},
            )
            self._wait(POLL_SECONDS)

    # --- case 5: lost and held wakeups -----------------------------------------------

    @contextmanager
    def held_trigger(self, worker: Worker) -> Iterator[Callable[[], None]]:
        """node-api cut on `worker`, and its trigger held (failed once) before anything is issued;
        yields a check that the hold hasn't been reset since."""

        with self.blocked(worker, NODE_API):
            response = self._control.console_api("POST", f"{NODES_PATH}:reconcile", {"node_ids": [worker.node_id]})
            body = response.body if isinstance(response.body, dict) else {}
            self._fixture.verify(
                response.status == 200 and body.get("nodes_seen") == 1 and (body.get("nodes") or [{}])[0].get("queued"),
                f"the admin API must queue a trigger for {worker.name} alone",
                status=response.status,
                body=body,
            )
            deadline = self._clock() + 30
            while not ((trigger := self.trigger(worker)) or {}).get("attempts"):
                self._fixture.verify(self._clock() < deadline, f"{worker.name}'s trigger must fail and be held", trigger=trigger)
                self._wait(POLL_SECONDS)
            first = trigger

            def still() -> None:
                now = self.trigger(worker)
                if not now or now.get("requested_at") != first["requested_at"] or int(now["attempts"]) < int(first["attempts"]):
                    raise InconclusiveSmoke(f"{worker.name}'s held trigger was reset or cleared meanwhile: {first} -> {now}")

            yield still

    def lost_wake(self, run: str, default: Pushed, on: Worker, guests: Sequence[Any]) -> None:
        """The issuance's wake never reaches `on`; node-ctl's fetch at its start delivers the revision anyway."""

        before = self.baseline(default)
        recorded = self._control.firewall_rules_recorded_generation(on.name)
        revision = case_revision(run, "lost-wake")
        with self.held_trigger(on) as still:
            pushed = self._firewall.push(revision, expected=default.revision_id, reason="space_smoke firewall faults lost wake")
            self._firewall.require_canary(pushed, on)
            item = self._firewall.item(pushed, on)
            still()
            self._fixture.verify(
                self._control.firewall_rules_recorded_generation(on.name) == recorded and not self._asked(on, item),
                "with its trigger held, the canary must receive nothing and be asked nothing",
                recorded=recorded,
            )
            self.replace(on, NODE_CTL)
            generation = item["issued"]["assignment_generation"]
            deadline = self._clock() + CONVERGE_TIMEOUT_SECONDS
            leased = self.leased(on, guests)
            while not (
                self._control.firewall_rules_recorded_generation(on.name) == generation
                and self.leased_hold(self.slots(on, guests), leased, revision)
            ):
                still()
                self._fixture.verify(self._clock() < deadline, "node-ctl's fetch at its start must deliver the revision")
                self._wait(POLL_SECONDS)
            still()
            self._fixture.verify(not self._asked(on, item), "no round may have been asked while the trigger was held")
        self.finish_case(pushed, before, on, guests, default=default)

    def _asked(self, on: Worker, item: Mapping[str, Any]) -> bool:
        round_ = self.round(on)
        issued_at = _stamp(item["issued"]["issued_at"])
        pending = round_.get("pending_round_issued_at")
        return (pending is not None and _stamp(pending) >= issued_at) or (
            round_.get("accepted_generation") == item["issued"]["assignment_generation"]
        )

    def wake_held_fails(self, run: str, default: Pushed, guests: Mapping[Worker, Any], canary: Worker, other: Worker) -> None:
        """A rolling target whose trigger stays held fails visibly at max_attempts, asked nothing; the rollout
        stays unadopted, and an abort, once wakes flow again, moves both workers back."""

        before = self.baseline(default)
        revision = case_revision(run, "wake-held")
        # Runs after the unblock and the abort: wakes again a trigger that died meanwhile.
        revive = self._scope.defer(
            f"wake {other.name} once its trigger flows", lambda: self._revive(other), critical=True
        )
        pushed = self._firewall.push(revision, expected=default.revision_id, reason="space_smoke firewall faults wake held")
        self._firewall.require_canary(pushed, canary)
        self._firewall.await_canary_done(pushed)
        with self.held_trigger(other) as still:
            self._firewall.promote(pushed)
            deadline = self._clock() + WAKE_HELD_TIMEOUT_SECONDS
            while True:
                still()
                rollout = self._firewall.rollout(pushed.rollout_id)
                item = self._firewall.item(pushed, other)
                self._fixture.verify(
                    rollout.get("phase") == "rolling" and not rollout.get("adopted"),
                    "the rollout keeps rolling, unadopted, while a target's trigger is held",
                    rollout=rollout,
                )
                if item.get("issued"):
                    self._fixture.verify(not self._asked(other, item), "the held target must never be asked", item=item)
                if item.get("phase") == "failed":
                    break
                self._fixture.verify(
                    self._clock() < deadline and item.get("phase") != "done",
                    "the held target must fail at max_attempts, not hang",
                    item=item,
                )
                self._wait(5)
            self._fixture.verify(
                int(item.get("attempts") or 0) == MAX_ATTEMPTS and item.get("last_error") == WAKE_HELD,
                "the held target fails as never asked, at max_attempts",
                item=item,
            )
            self._firewall.abort(pushed, adopted=default.revision_id)
        revive.release()
        self.expect_issued_once(pushed, before, adopted=default.revision_id)
        for worker in (canary, other):
            item = self._firewall.item(pushed, worker)
            deadline = self._clock() + 120
            while self._control.firewall_rules_recorded_generation(worker.name) != item["current_assignment"]["assignment_generation"]:
                self._fixture.verify(self._clock() < deadline, f"{worker.name} must accept the revert", item=item)
                self._wait(POLL_SECONDS)
            self.await_slots(worker, [guests[worker]], default.revision)
            self.expect_traffic(guests[worker])

    def _revive(self, worker: Worker) -> None:
        """Until `worker`'s trigger drains, queue it again whenever it has died."""

        deadline = self._clock() + 180
        while (trigger := self.trigger(worker)) is not None:
            if trigger.get("dead_at"):
                self._control.console_api("POST", f"{NODES_PATH}:reconcile", {"node_ids": [worker.node_id]})
            self._fixture.verify(self._clock() < deadline, f"{worker.name}'s trigger must drain once wakes flow", trigger=trigger)
            self._wait(5)
