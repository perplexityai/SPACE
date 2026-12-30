"""node-ctl's egress forward rules Node label, proven live on Kind workers.

With `SPACE_NODECTL_PUBLISH_EGRESS_FORWARD_RULES_LABEL` on, each worker's
node-ctl keeps `space.pplx.net/egress-forward-rules: "true"` on its Node
while four inputs hold: the shim at `SPACE_NODECTL_SHIM_CAPABILITIES_PATH`
lists `egress_forward_rules_v2` in its `--print-capabilities` answer, and
Sandbox Manager's health service reports guarded lifecycle v2, forward rules
acceptance and forward rules enforcement as serving. It re-checks them every
poll interval and removes the label when one fails or publishing is off
(crates/l40_api/node/ctl/kubernetes/src/egress_forward_rules.rs).

This build's Sandbox Manager doesn't accept forward rules yet, so no worker
qualifies on its own. The test hook
`SPACE_NODECTL_TEST_EGRESS_FORWARD_RULES_ASSUME_SERVED` names one worker
whose node-ctl takes the two forward rules answers as served whenever
Sandbox Manager's health read answers in time. The shim probe and the v2
answer are still read, so a label on that worker means both passed.

The scenario sets the three keys on the worker node-ctl DaemonSet under the
node-ctl mutation Lease, captures their standing literals first and puts
them back in a phase of its own; a failed body puts them back as it unwinds.
The restore puts the settings back, waits for the label to go, removes the
smoke's shim links and only then releases the Lease; one critical scope
compensation runs whatever part of that is left. A worker's input is
failed for real by pointing that worker's node-ctl at a smoke-owned link to
the installed shim and removing the link.

The observables are the Nodes' labels and their managed fields. node-ctl's
log is attached to a failure as evidence and never judged.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from space_smoke.capabilities import ForwardRulesLabelControl
from space_smoke.runtime import Compensation, ResourceScope, ScenarioTimedOut

if TYPE_CHECKING:
    from space_smoke.fixtures import KindEcw

LABEL = "space.pplx.net/egress-forward-rules"
LABEL_VALUE = "true"
# node-ctl's field manager for the label.
FIELD_MANAGER = "space-node-ctl-egress-forward-rules"
PUBLISH_ENV = "SPACE_NODECTL_PUBLISH_EGRESS_FORWARD_RULES_LABEL"
SHIM_PATH_ENV = "SPACE_NODECTL_SHIM_CAPABILITIES_PATH"
ASSUME_HOOK_ENV = "SPACE_NODECTL_TEST_EGRESS_FORWARD_RULES_ASSUME_SERVED"
INSTALLED_SHIM = "/usr/local/lib/space/containerd-shim-space-v2"
SMOKE_SHIM_LINK = "/usr/local/lib/space/space-smoke-forward-rules-shim"
# What the Kind chart renders: publishing off, the installed shim, no hook.
CHART_SETTINGS: Mapping[str, str | None] = {PUBLISH_ENV: "false", SHIM_PATH_ENV: INSTALLED_SHIM, ASSUME_HOOK_ENV: None}
# One label pass at most: the shim probe (2 s) and Sandbox Manager's read
# (5 s) run together, then the write (10 s), an apply or a removal.
PASS_SECONDS = 15
# Headroom for the Node read behind each check.
SLACK_SECONDS = 15
POLL_SECONDS = 5
# How long the scope's backstop waits for a label to go; the cleanup window
# is short, so a label that stays is recorded rather than waited out.
BACKSTOP_LABEL_SECONDS = 20


class ForwardRulesLabelAssertions:
    """Change node-ctl's label settings for the scenario and watch the Nodes' labels."""

    def __init__(self, fixture: KindEcw, control: ForwardRulesLabelControl, scope: ResourceScope) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._standing: dict[str, str | None] | None = None
        # The restore sequence's remaining steps: settings, labels, links, Lease.
        self._restore: Compensation | None = None
        self._settings_changed = False
        self._release_lease: Callable[[], None] | None = None
        self._linked: set[str] = set()
        # Workers seen labeled since the settings were last put back.
        self._labeled: set[str] = set()
        self._poll_seconds: int | None = None
        self._since_time = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")

    @property
    def poll_seconds(self) -> int:
        """node-ctl's poll interval, which is also the label's refresh period."""

        if self._poll_seconds is None:
            self._poll_seconds = self._control.node_ctl_poll_interval_seconds()
            self._fixture.record("node_ctl_poll_seconds", self._poll_seconds)
        return self._poll_seconds

    @property
    def stale_seconds(self) -> int:
        """How long a label may trail its inputs: one refresh period and a pass."""

        return self.poll_seconds + PASS_SECONDS

    # --- the scoped settings ------------------------------------------------------

    @contextmanager
    def scoped_settings(self) -> Iterator[None]:
        """Put the standing settings back as the body unwinds, success or failure alike.

        The scope's compensation stays armed as the backstop, but the cleanup
        window is too short to own a DaemonSet rollout, so the restore runs
        here. A failed body's error is the one that propagates; a restore
        failure, or a label still on a worker once the settings are back, is
        attached to it as a note.
        """

        try:
            yield
        except BaseException as body_error:
            try:
                stayed = self.restore_standing(strict=False)
            except Exception as restore_error:  # noqa: BLE001 - attached to the body's error below
                self._fixture.record("forward_rules_env_restore_failure", repr(restore_error)[:1_000])
                body_error.add_note(
                    f"restoring the standing node-ctl forward rules label settings also failed: {restore_error!r}; "
                    "the scope's restore compensation stays armed and releases the node-ctl mutation lease last"
                )
            else:
                if stayed:
                    body_error.add_note(
                        f"the forward rules label stayed on, or could not be read on, {', '.join(stayed)} after the "
                        "standing settings were restored; the node-ctl mutation lease was released"
                    )
            raise
        self.restore_standing()

    def take_settings(self) -> None:
        """Hold the node-ctl Lease, capture the standing settings and arm their restore.

        Refuses settings other than the chart's: an earlier run left them,
        and capturing them as standing would make them permanent.
        """

        self._release_lease = self._control.acquire_node_ctl_mutation()
        self._restore = self._scope.defer(
            "restore the standing node-ctl forward rules label settings, then release the node-ctl mutation lease",
            self._backstop,
            critical=True,
        )
        standing = self._control.forward_rules_label_env()
        self._fixture.record("forward_rules_env_before", standing)
        self._fixture.verify(
            standing == dict(CHART_SETTINGS),
            "the worker node-ctl DaemonSet's forward rules label settings are not the chart's; "
            "an earlier run likely left them, so put the chart's back and rerun",
            standing=standing,
            chart=dict(CHART_SETTINGS),
        )
        # Set before any write: a change that half-applies is still put back.
        self._standing = standing
        self._settings_changed = True

    def apply(self, values: Mapping[str, str | None], *, workers: tuple[str, ...]) -> float:
        """Change the settings; returns once every worker's node-ctl runs with them, at that monotonic time."""

        if self._standing is None:
            raise RuntimeError("the settings were not taken")
        self._control.set_forward_rules_label_env(values)
        rolled = time.monotonic()
        running = {node: self._control.running_forward_rules_label_env(node) for node in workers}
        wrong = {
            node: env for node, env in running.items() if any(env.get(key) != value for key, value in values.items())
        }
        self._fixture.verify(
            not wrong,
            "the rolled worker node-ctl pods don't run with the scenario's label settings",
            expected=dict(values),
            running=running,
        )
        return rolled

    def restore_standing(self, *, strict: bool = True) -> list[str]:
        """Put the captured settings back now and check they took; then release the Lease.

        In order: the settings go back and read back, each worker seen
        labeled loses the label within a refresh period and a pass, the
        smoke's shim links are removed, and the Lease is released. The scope's
        compensation is disarmed only once all of that is done; a step that
        raises leaves it armed for the steps still left. `strict=False`, on a
        failed body's path, records a label that stays or can't be read
        instead of failing and returns those workers.
        """

        stayed = self._finish_restore(label_seconds=self.stale_seconds + SLACK_SECONDS, strict=strict)
        if self._restore is not None:
            self._restore.disarm()
            self._restore = None
        return stayed

    def _backstop(self) -> None:
        """The scope's compensation: the restore's remaining steps, with a short recorded label wait."""

        self._finish_restore(label_seconds=BACKSTOP_LABEL_SECONDS, strict=False)
        self._restore = None

    def _finish_restore(self, *, label_seconds: float, strict: bool) -> list[str]:
        if self._settings_changed:
            assert self._standing is not None
            self._control.set_forward_rules_label_env(self._standing)
            after = self._control.forward_rules_label_env()
            self._fixture.verify(
                after == self._standing,
                "the worker node-ctl DaemonSet did not come back to its standing forward rules label settings",
                standing=self._standing,
                after=after,
            )
            self._settings_changed = False
        since = time.monotonic()
        stayed: list[str] = []
        for node in sorted(self._labeled):
            if strict:
                self.expect_label_gone(node, since=since, within=label_seconds, why="with the standing settings back")
            elif not self._await_label_gone(node, since=since, within=label_seconds):
                stayed.append(node)
        self._labeled.clear()
        for node in sorted(self._linked):
            self.link_shim(node, present=False)
        if self._release_lease is not None:
            # Cleared only once release() returns, so a failed release is retried by the backstop.
            self._release_lease()
            self._release_lease = None
        return stayed

    # --- a worker's shim input ------------------------------------------------------

    def link_shim(self, node_name: str, *, present: bool) -> None:
        """Add or remove the smoke-owned link to the installed shim on that worker; the restore removes any left."""

        if present:
            if self._restore is None:
                raise RuntimeError("the settings were not taken")
            self._linked.add(node_name)
        self._control.link_smoke_shim(node_name, present=present)
        if not present:
            self._linked.discard(node_name)

    # --- the Nodes' labels ------------------------------------------------------------

    def workers(self) -> tuple[str, ...]:
        """The sandbox workers; the scenario needs a second one to leave unnamed."""

        workers = tuple(sorted(self._control.sandbox_pool_nodes()))
        self._fixture.verify(len(workers) >= 2, "the bench has fewer than two sandbox workers", workers=workers)
        return workers

    def labels(self) -> dict[str, str | None]:
        """The label's value on every Node, None where it's absent.

        Each Node read with the label is added to the ones the restore
        waits on as soon as it is read.
        """

        labels: dict[str, str | None] = {}
        for node in self._control.kube_node_names():
            value = self._control.node_label(node, LABEL)
            labels[node] = value
            if value is not None:
                self._labeled.add(node)
        return labels

    def _wait_toward(self, deadline: float) -> None:
        """Wait one poll, or until `deadline` if that is sooner; no wait once it has passed."""

        remaining = deadline - time.monotonic()
        if remaining > 0:
            self._fixture.wait(min(POLL_SECONDS, remaining))

    def expect_no_label(self, why: str) -> None:
        labels = self.labels()
        self._fixture.verify(
            all(value is None for value in labels.values()),
            f"a Node carries the forward rules label {why}",
            labels=labels,
        )

    def expect_no_label_for(self, seconds: float, *, since: float, why: str) -> None:
        """No Node carries the label at any check until `seconds` after `since`."""

        deadline = since + seconds
        checks = 0
        while True:
            labels = self.labels()
            checks += 1
            labeled = sorted(node for node, value in labels.items() if value is not None)
            self._fixture.verify(
                not labeled,
                f"a Node carries the forward rules label {why}",
                labeled=labeled,
                labels=labels,
                seconds_after_rollout=round(time.monotonic() - since, 1),
                checks=checks,
                failure_evidence=lambda: self._evidence(labeled),
            )
            if time.monotonic() >= deadline:
                self._fixture.record(_record_name("no_label_checks", why), checks)
                return
            self._wait_toward(deadline)

    def expect_label_only_on(self, node_name: str, *, since: float, within: float, why: str) -> None:
        """The label appears on `node_name` within `within` s of `since`, and nowhere else meanwhile.

        A read that ends after that deadline fails the wait whatever it returned.
        """

        deadline = since + within
        while True:
            labels = self.labels()
            others = sorted(node for node, value in labels.items() if node != node_name and value is not None)
            self._fixture.verify(
                not others,
                f"the forward rules label appeared on a Node the hook doesn't name, {why}",
                named=node_name,
                labeled_others=others,
                labels=labels,
                failure_evidence=lambda: self._evidence(others),
            )
            now = time.monotonic()
            if labels.get(node_name) == LABEL_VALUE and now <= deadline:
                self._fixture.record(_record_name("label_seconds", why), round(now - since, 1))
                return
            if now >= deadline:
                self._fixture.verify(
                    False,
                    f"the forward rules label did not appear on the named worker within {within:g} s, {why}",
                    named=node_name,
                    labels=labels,
                    read_after_seconds=round(now - since, 1),
                    failure_evidence=lambda: self._evidence([node_name]),
                )
            self._wait_toward(deadline)

    def expect_labeled_now(self, node_name: str, why: str, *, unlabeled: str | None = None) -> None:
        """One read of every Node shows the label on `node_name` alone, and has the Node `unlabeled` without it."""

        labels = self.labels()
        self._fixture.verify(
            {node: value for node, value in labels.items() if value is not None} == {node_name: LABEL_VALUE}
            and (unlabeled is None or (unlabeled in labels and labels[unlabeled] is None)),
            f"the forward rules label is not on the named worker alone {why}",
            named=node_name,
            unlabeled=unlabeled,
            labels=labels,
            failure_evidence=lambda: self._evidence([node_name]),
        )

    def expect_label_gone(self, node_name: str, *, since: float, within: float, why: str) -> None:
        """The label leaves `node_name` within `within` s of `since`; a read that ends later fails the wait."""

        deadline = since + within
        while True:
            value = self._control.node_label(node_name, LABEL)
            now = time.monotonic()
            if value is None and now <= deadline:
                self._labeled.discard(node_name)
                self._fixture.record(_record_name("unlabel_seconds", why), round(now - since, 1))
                return
            if now >= deadline:
                self._fixture.verify(
                    False,
                    f"the forward rules label did not leave the worker within {within:g} s, {why}",
                    node=node_name,
                    value=value,
                    read_after_seconds=round(now - since, 1),
                    failure_evidence=lambda: self._evidence([node_name]),
                )
            self._wait_toward(deadline)

    def _await_label_gone(self, node_name: str, *, since: float, within: float) -> bool:
        """Wait up to `within` s of `since` for the label to leave `node_name`; record the outcome.

        A failed read is recorded and read again until then; only the
        scenario's own timeout is raised.
        """

        deadline = since + within
        while True:
            value: str | None = None
            failed: str | None = None
            try:
                value = self._control.node_label(node_name, LABEL)
            except ScenarioTimedOut:
                raise
            except Exception as error:  # noqa: BLE001 - recorded below
                failed = repr(error)[:1_000]
            gone = failed is None and value is None
            if gone or time.monotonic() >= deadline:
                self._fixture.record(
                    _record_name("label_after_restore", node_name),
                    {"value": value, "read_failure": failed, "seconds": round(time.monotonic() - since, 1)},
                )
                return gone
            self._wait_toward(deadline)

    def expect_written_by_node_ctl(self, node_name: str) -> None:
        """Only node-ctl's field manager owns the label on that Node."""

        managers = self._control.label_field_managers(node_name, LABEL)
        self._fixture.verify(
            managers == [FIELD_MANAGER],
            "the forward rules label on the worker is not owned by node-ctl's field manager alone",
            node=node_name,
            expected=[FIELD_MANAGER],
            managers=managers,
        )

    # --- a rule-free sandbox's Pod ------------------------------------------------------

    def expect_no_label_requirement(self, sandbox_id: str) -> list[dict[str, Any]]:
        """None of the sandbox's Pods requires the forward rules label of its node."""

        pods = self._control.sandbox_pod_node_affinity(sandbox_id)
        self._fixture.verify(bool(pods), "the sandbox has no Pod to read node affinity from", sandbox_id=sandbox_id)
        requiring = [
            pod["pod_name"]
            for pod in pods
            for term in pod["required_terms"]
            for expression in term.get("matchExpressions") or []
            if expression.get("key") == LABEL
        ]
        self._fixture.verify(
            not requiring,
            "a rule-free sandbox's Pod requires the forward rules label",
            sandbox_id=sandbox_id,
            requiring=requiring,
            pods=pods,
        )
        return pods

    def _evidence(self, nodes: list[str]) -> dict[str, object]:
        return {
            f"node_ctl_log_{node}": self._control.node_ctl_log(node, since_time=self._since_time)[-20_000:]
            for node in nodes
        }


def _record_name(prefix: str, why: str) -> str:
    return f"{prefix}_" + "_".join(why.replace(",", " ").split())
