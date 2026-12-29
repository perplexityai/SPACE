"""Roll a firewall rules revision out through the admin API and judge it on the workers.

An operator pushes a complete ruleset against the default they read
(`POST /admin/api/v1/firewall-rollouts`, with the adopted revision id or
null). The cluster-controller issues it to one canary worker; that worker's
node-ctl fetches it, hands it to node-manager, which installs it in every
slot's network namespace (chain `guest_drop` of table `ip
space_firewall_rules`, one rule per ruleset rule, commented
`space-firewall-rule:<id>`), and reports what a census of its slots found.
Only an accepted, matching report makes the canary's item done. Nothing is
adopted until a promoted rollout has every target done; the default is
`GET /admin/api/v1/firewall-rules`.

No Kind chart turns this path on, so the scenario turns it on for the run
and puts it back. The settings are written under the public API mutation
Lease, recorded on it before the first write, so a run killed before its
restore leaves the record and the Lease's next holder (any Kind scenario's
preflight) puts them back. With node-manager's binding on, a worker that
has accepted no assignment launches unchecked; once it has, each launch is
checked against it.

The guest's pre-TPROXY guardrails drop every private destination, so the
destinations the rules are judged against are a test-owned address outside
them (`DESTINATION`), on a dummy interface of each worker's host network
namespace, where that worker's guests reach it. Probes run in the guest,
because the rules match only traffic from the guest's tap.

Cleanup aborts any rollout a run started and left unfinished.
"""

from __future__ import annotations

import json
import re
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol

from space_smoke.capabilities import FirewallRulesReadback, NodeServiceContainer, TcpTarget
from space_smoke.execution_environment import AdminApi, Judge
from space_smoke.runtime import Compensation, InconclusiveSmoke, ResourceScope, SmokeConfigurationError

if TYPE_CHECKING:
    from space_smoke.fixtures import Ecw

RULES_PATH = "/admin/api/v1/firewall-rules"
ROLLOUTS_PATH = "/admin/api/v1/firewall-rollouts"
NODES_PATH = "/admin/api/v1/nodes"
DESTINATION = "198.18.71.1"
BLOCKED_PORT = 18081
ALLOWED_PORT = 18082
# What the run sets, keyed as the adapter keys them. The controller's
# timings are the shortest that keep a check after every tick: a check two
# ticks after issue, then one every five ticks. The attempt deadline is
# shorter than its 600 s default so the held-wakeup fault case fails in about
# two and a half minutes rather than ten. It counts from issuance, and each
# re-ask past it charges an attempt, so it must outlast a node's pass plus
# `WITHHELD_HOLD_SECONDS` (90 s): that hold refuses an item that has failed,
# and it ended 101 s after promotion in CI. The proof's age stays at its
# default, which must exceed the 300 s report window plus a revisit.
TICK_SECONDS = 2
REVISIT_SECONDS = 10
ATTEMPT_DEADLINE_SECONDS = 120
SETTINGS: Mapping[str, str] = {
    "internal-api:SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED": "true",
    "internal-api:SPACE_CLUSTER_API_AUTH_FIREWALL_RULES_FETCH_SERVICE_ACCOUNTS": "space-node-ctl",
    "internal-api:SPACE_CLUSTER_API_AUTH_FIREWALL_RULES_REPORT_SERVICE_ACCOUNTS": "space-node-ctl",
    "node-manager:SPACE_NODEMGR_FIREWALL_RULES_SYNC_ENABLED": "true",
    # One ready slot kept idle, so an idle slot's namespace can be read back;
    # the Kind chart runs no warm pool, as Kubernetes nodes don't.
    "node-manager:SPACE_NODEMGR_NETWORK_POOL_TARGET": "1",
    "node-manager:SPACE_NODEMGR_NETWORK_POOL_RETAIN_READY": "1",
    "node-ctl:SPACE_NODECTL_FIREWALL_RULES_ENABLED": "true",
    # Off, so only a wake or its retry fetches: a refetch would deliver and
    # answer a round past any path a fault case cuts.
    "node-ctl:SPACE_NODECTL_FIREWALL_RULES_REFETCH_SECS": "0",
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_ENABLED": "true",
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_TICK_SECS": str(TICK_SECONDS),
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_FIRST_CHECK_IN_SECS": str(2 * TICK_SECONDS),
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_REVISIT_IN_SECS": str(REVISIT_SECONDS),
    "controller:SPACE_FIREWALL_RULES_CONTROLLER_ATTEMPT_DEADLINE_SECS": str(ATTEMPT_DEADLINE_SECONDS),
    "api:SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED": "true",
    "admin-api:SPACE_FIREWALL_RULES_ENROLLMENT_ENABLED": "true",
}
# What the Kind charts themselves set among the settings' keys; every other
# key is unset.
CHART_STANDING: Mapping[str, str] = {
    "node-manager:SPACE_NODEMGR_NETWORK_POOL_TARGET": "0",
    "node-manager:SPACE_NODEMGR_NETWORK_POOL_RETAIN_READY": "0",
}
WITHHOLD_REPORT_KEY = "node-ctl:SPACE_NODECTL_TEST_FIREWALL_RULES_WITHHOLD_REPORT"
NODE_CTL_ACCOUNT = "space-node-ctl"
# Issue, first check, the node's fetch, sync, install and census, its
# report, and the check that accepts it: well under a minute at these
# timings, with room for a re-asked round.
ITEM_DONE_TIMEOUT_SECONDS = 300.0
# Several revisits: a canary that would move on, or a default that would
# change, has had its chance.
HOLD_SECONDS = 4 * REVISIT_SECONDS
# A withheld report: many revisits, each asking again and getting no answer.
WITHHELD_HOLD_SECONDS = 9 * REVISIT_SECONDS
# A promoted rollout issues the rest and completes once each is done.
COMPLETION_TIMEOUT_SECONDS = 300.0
# A node's pass over its slots, after a fetch and sync.
RULES_TIMEOUT_SECONDS = 120.0
POLL_SECONDS = 2.0
# A push whose reply was lost or failed may still commit: its handler runs on.
# It still ends while the API runs: each database round trip within
# space_user's 10 s statement_timeout, lock waits included, each pool acquire
# within 5 s. A rollback's 4 auth reads and 10-statement transaction, every
# query prepared first, take at most 285 s from its send.
RECOVER_SECONDS = 330.0
# nft's answer for a namespace with no table ip space_firewall_rules: the
# error, then the command with the table named.
TABLE_ABSENT = re.compile(r"^Error: No such file or directory\b.*\n\s*list table ip space_firewall_rules\s*$", re.MULTILINE)
# A drop is a SYN that never returns; a connect to the listener takes
# milliseconds.
PROBE_TIMEOUT_SECONDS = 4
BLOCKED_SAMPLES = 2
CURL_TIMED_OUT = 28
# The guest's connects end at its net-gateway, which accepts and then dials
# the destination, so a connect that never completes is a SYN dropped at the
# guest's tap, where the rules match; a refusal or reset comes from beyond.
BLOCKED_PROBE = (
    "curl -sS -o /dev/null --connect-timeout {timeout} -m {limit} -w '%{{time_connect}}' {url}; "
    "rc=$?; printf '\\nrc=%s\\n' \"$rc\""
)
KEPT_READS = 40
NODE_MANAGER = "node-manager"
NODE_CTL = "node-ctl"
NODE_REFUSAL = re.compile(r"round \d+: the node refused the install: (.+)", re.DOTALL)


def drop_rule(rule_id: str, port: int) -> dict[str, object]:
    """A rule dropping guest TCP to `DESTINATION:port`."""

    return {
        "id": rule_id,
        "all_of": [
            {"left": {"payload": {"protocol": "ip", "field": "daddr"}}, "op": "==", "right": DESTINATION},
            {"left": {"payload": {"protocol": "tcp", "field": "dport"}}, "op": "==", "right": port},
        ],
    }


def ruleset(*rules: Mapping[str, object]) -> dict[str, object]:
    return {"schema_version": 1, "rules": list(rules)}


# Blocks a port nothing listens on, so every guest still reaches both destinations.
UNUSED_RULE = drop_rule("block-unused-port", 18089)


def rule_ids(revision: Mapping[str, Any]) -> list[str]:
    return [str(rule["id"]) for rule in revision["rules"]]


class FirewallRulesControl(AdminApi, Protocol):
    """Kind-only operations behind [`FirewallRulesAssertions`]."""

    def acquire_public_api_mutation(self, *, duration_seconds: int = ...) -> Callable[[], None]: ...

    def firewall_rules_env(self) -> dict[str, str | None]:
        """The literals of the settings' keys, None where unset; no admin-api keys without one."""
        ...

    def cluster_api_allowed_service_accounts(self) -> str | None: ...

    def set_firewall_rules_env(
        self,
        values: Mapping[str, str | None],
        *,
        restore: bool,
        record: Mapping[str, str | None] | None = None,
    ) -> None:
        """Write them in order (reversed to restore), each workload rolled before the next."""
        ...

    def clear_firewall_rules_env_record(self) -> None: ...

    def node_service_container(self, node_name: str, component: str, *, pod: str | None = ...) -> NodeServiceContainer: ...

    def start_firewall_rules_destinations(self, node_name: str, address: str, ports: Sequence[int]) -> None: ...

    def stop_firewall_rules_destinations(self, node_name: str) -> None: ...

    def probe_from_node_shell(self, node_name: str, targets: Sequence[TcpTarget], *, timeout: float) -> list[Any]: ...

    def firewall_rules_readbacks(self, node_name: str, sandbox_id: str | None) -> list[FirewallRulesReadback]: ...

    def firewall_rules_assignment_recorded(self, node_name: str) -> bool: ...

    def worker_network_slots(self, node_name: str) -> list[dict[str, Any]]: ...

    def smoke_traffic_rules(self, node_name: str) -> list[str]: ...

    def acquire_worker_cordon_mutation(self) -> Callable[[], None]: ...

    def cordon_kube_node(self, node_name: str) -> None: ...

    def uncordon_kube_node(self, node_name: str) -> None: ...

    def kube_node_unschedulable(self, node_name: str) -> bool: ...

    def sandbox_pod_placement(self, sandbox_id: str) -> Any: ...


@dataclass(frozen=True)
class Worker:
    node_id: str
    name: str


@dataclass(frozen=True)
class Pushed:
    """A push's answer, or what a lost one was recovered from."""

    rollout_id: str
    revision_id: str
    review: Mapping[str, Any] | None
    revision: Mapping[str, Any]


class FirewallRulesAssertions:
    """Turn the firewall rules path on, push revisions, and judge them on the workers."""

    def __init__(
        self,
        fixture: Judge,
        control: FirewallRulesControl,
        scope: ResourceScope,
        create_sandbox: Callable[[], Ecw],
        *,
        wait: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._fixture = fixture
        self._control = control
        self._scope = scope
        self._create_sandbox = create_sandbox
        self._wait = wait
        self._clock = clock
        self._restore: Compensation | None = None
        self._aborts: dict[str, Compensation] = {}
        self._workers: list[Worker] = []
        self._services: dict[tuple[str, str], tuple[str, str, int]] = {}
        self._issued: dict[tuple[str, str], int] = {}
        self._reads: list[object] = []
        fixture.record("firewall_reads", self._reads)

    # --- what the bench must serve ----------------------------------------

    def _get(self, path: str) -> Any:
        response = self._control.console_api("GET", path)
        if response.status == 403:
            raise InconclusiveSmoke(f"privilege is denied: the admin API refuses GET {path} to the bench's operator")
        if response.status != 200:
            raise SmokeConfigurationError(f"GET {path} answered {response.status}: {response.body!r:.300}")
        return response.body

    def adopted(self) -> str | None:
        body = self._get(RULES_PATH)
        self._keep({"adopted": body.get("adopted_revision_id")})
        return body.get("adopted_revision_id")

    def require_served(self) -> list[Worker]:
        """The API serves rollouts, none is unfinished, and two workers are live; the workers."""

        if self._control.console_api("GET", RULES_PATH).status == 404:
            raise InconclusiveSmoke("the API serves no /admin/api/v1/firewall-rules: it predates firewall rules")
        unfinished = self.unfinished()
        if unfinished:
            raise InconclusiveSmoke(
                f"an unfinished firewall rollout is already on the bench: {[entry.get('id') for entry in unfinished]}; "
                "abort it"
            )
        workers = [
            node for node in self._get(NODES_PATH)
            if node.get("role") == "worker" and node.get("managed_by") == "k8s"
            and node.get("state") != "deleted" and not node.get("deleted_at")
        ]
        live = [
            Worker(node_id=str(node["id"]), name=str(node["k8s_node_name"]))
            for node in workers
            if node.get("state") == "ready" and (node.get("status") or {}).get("reachable") and node.get("k8s_node_name")
        ]
        self._fixture.record("live_workers", [vars(worker) for worker in live])
        if len(live) < 2:
            raise InconclusiveSmoke(f"the bench has {len(live)} live sandbox workers; a canary needs two")
        # A push targets every worker that isn't deleted; one that can't
        # report would hold a promoted rollout open for good.
        if len(live) != len(workers):
            raise InconclusiveSmoke(
                f"{sorted(str(node.get('k8s_node_name') or node.get('id')) for node in workers if str(node['id']) not in {w.node_id for w in live})} "
                "is a target that isn't live, so no rollout could complete"
            )
        allowed = self._control.cluster_api_allowed_service_accounts() or ""
        if NODE_CTL_ACCOUNT not in {entry.strip() for entry in allowed.split(",")}:
            raise InconclusiveSmoke(
                f"privilege is denied: the Internal API's ClusterApi allowlist doesn't name {NODE_CTL_ACCOUNT}"
            )
        # A killed run's traffic cut has no record to repair it from.
        left = {worker.name: rules for worker in live if (rules := self._control.smoke_traffic_rules(worker.name))}
        if left:
            raise SmokeConfigurationError(f"an earlier run left smoke netfilter rules on {left}; remove them and rerun")
        self._workers = sorted(live, key=lambda worker: worker.node_id)
        return self._workers

    @property
    def workers(self) -> list[Worker]:
        """The live workers `require_served` saved, in node ID order: every push's targets."""

        return list(self._workers)

    def worker(self, node_id: str) -> Worker:
        named = [worker for worker in self._workers if worker.node_id == node_id]
        self._fixture.verify(
            len(named) == 1, f"node {node_id} must be one of the live workers saved at the start",
            workers=[vars(worker) for worker in self._workers],
        )
        return named[0]

    # --- the bench's settings ------------------------------------------------

    def turn_on(self) -> None:
        """Set `SETTINGS` in order, recording what they were; their restore is armed first."""

        release = self._control.acquire_public_api_mutation(duration_seconds=4 * 3600)
        release_lease = self._scope.defer("release the public API mutation lease", release, critical=True)
        standing = self._control.firewall_rules_env()
        self._fixture.record("firewall_rules_env_before", standing)
        wanted = {key: value for key, value in SETTINGS.items() if key in standing}
        # Anything but the chart's value is what a run left behind without a
        # record; taking it as standing would keep it for good.
        left = {key: value for key, value in standing.items() if value != CHART_STANDING.get(key)}
        if left:
            raise SmokeConfigurationError(
                f"the bench already sets {left}; no Kind chart sets them, so an earlier run left them "
                "behind; unset them and rerun"
            )

        def restore() -> None:
            self._control.set_firewall_rules_env(standing, restore=True)
            after = self._control.firewall_rules_env()
            if after != standing:
                raise SmokeConfigurationError(f"the firewall rules settings read {after} after the restore, not {standing}")
            # Only a restore that reads back clears the record and frees the
            # Lease; otherwise both stay for the next holder's repair.
            self._control.clear_firewall_rules_env_record()
            release()

        self._restore = self._scope.defer("restore the firewall rules settings", restore, critical=True)
        release_lease.disarm()
        self._control.set_firewall_rules_env(wanted, restore=False, record=standing)
        after = self._control.firewall_rules_env()
        self._fixture.verify(
            after == {**standing, **wanted}, "every workload must run the firewall rules settings", observed=after
        )

    def withhold_report(self, worker: Worker | None) -> None:
        """Have node-ctl drop every report from `worker`, which still fetches and syncs, or none; put back with the rest."""

        name = worker.name if worker else None
        self._control.set_firewall_rules_env({WITHHOLD_REPORT_KEY: name}, restore=False)
        after = self._control.firewall_rules_env().get(WITHHOLD_REPORT_KEY)
        self._fixture.verify(after == name, "node-ctl must run with the withheld report setting", observed=after)

    def restore_settings(self) -> None:
        """Put the recorded settings back, public API first, as a phase; cleanup retries a failure."""

        if self._restore is not None:
            self._restore.release()
            self._restore = None

    # --- the restart rule ------------------------------------------------------

    def record_node_managers(self, components: Sequence[str] = (NODE_MANAGER,)) -> None:
        """The restart rule's baseline: each worker's `components`, node-manager unless told."""

        self._services = {
            (worker.name, component): self._control.node_service_container(worker.name, component).identity
            for worker in self._workers
            for component in components
        }
        # The key predates node-ctl's entries.
        self._fixture.record("node_managers", {f"{n}/{c}": list(v) for (n, c), v in self._services.items()})

    def expect_node_managers_unchanged(self, when: str, *, excluding: tuple[str, str] | None = None) -> None:
        """A baseline service restarted or replaced since the start invalidates the run, naming it."""

        now: dict[tuple[str, str], object] = {}
        for name, component in self._services:
            if (name, component) == excluding:
                continue
            try:
                now[(name, component)] = self._control.node_service_container(name, component).identity
            except SmokeConfigurationError as error:
                # No single pod: one is being replaced.
                now[(name, component)] = str(error)
        changed = sorted(f"{c} on {n}" for (n, c), identity in now.items() if identity != self._services[(n, c)])
        self._fixture.record(f"node_managers {when}", {f"{n}/{c}": str(v) for (n, c), v in now.items()})
        if changed:
            raise InconclusiveSmoke(f"{', '.join(changed)} restarted or was replaced {when}, which invalidates the run")

    def rebaseline(self, name: str, component: str, identity: tuple[str, str, int]) -> None:
        """Take a restart the caller made and verified as the new baseline."""

        self._services[(name, component)] = identity
        self._fixture.record(f"rebaselined {name}/{component}", list(identity))

    # --- the test-owned destinations --------------------------------------------

    def start_destinations(self) -> None:
        """Listeners on every worker, shown answering from its node-debug shell."""

        for worker in self._workers:
            self._scope.defer(
                f"stop the firewall rules destinations on {worker.name}",
                lambda name=worker.name: self._control.stop_firewall_rules_destinations(name),
                critical=True,
            )
            self._control.start_firewall_rules_destinations(worker.name, DESTINATION, (BLOCKED_PORT, ALLOWED_PORT))
            targets = [
                TcpTarget(name=f"port-{port}", host=DESTINATION, port=port) for port in (BLOCKED_PORT, ALLOWED_PORT)
            ]
            probes = self._control.probe_from_node_shell(worker.name, targets, timeout=PROBE_TIMEOUT_SECONDS)
            self._fixture.record(f"destinations_{worker.name}", [vars(probe) | {"target": vars(probe.target)} for probe in probes])
            self._fixture.verify(
                all(probe.connected for probe in probes), f"both test-owned destinations must answer on {worker.name}"
            )

    # --- pushes and reads -----------------------------------------------------------

    def push(self, revision: Mapping[str, Any], *, expected: str | None, reason: str) -> Pushed:
        """Push `revision` against `expected`; a lost reply is recovered by the run-unique reason, never retried."""

        return self._start(ROLLOUTS_PATH, {"revision": dict(revision)}, revision, expected=expected, reason=reason)

    def rollback(self, revision: Mapping[str, Any], *, expected: str, reason: str) -> Pushed:
        """Roll back without naming a revision; `revision` is the ruleset it should restore."""

        return self._start(f"{ROLLOUTS_PATH}:rollback", {}, revision, expected=expected, reason=reason)

    def _start(
        self, path: str, body: Mapping[str, Any], revision: Mapping[str, Any], *, expected: str | None, reason: str
    ) -> Pushed:
        reason = f"{reason} [{uuid.uuid4()}]"
        try:
            response = self._control.console_api(
                "POST", path, {**body, "expected_adopted_revision_id": expected, "reason": reason}
            )
        except SmokeConfigurationError as error:
            return self._recover(reason, revision, error)
        self._fixture.record(f"push_{reason}", {"status": response.status, "body": response.body})
        if response.status in (502, 503, 504):
            return self._recover(reason, revision, response.body)
        if response.status == 500:
            # A failed audit write answers 500 after the rollout committed: own it, then fail.
            self._find_started(reason, revision, response.body)
        if response.status == 403:
            raise InconclusiveSmoke(f"privilege is denied: the admin API refuses POST {path}")
        self._fixture.verify(
            response.status == 201 and isinstance(response.body, dict),
            "the API must start the firewall rules rollout",
            status=response.status,
            body=response.body,
        )
        return self._started(Pushed(
            rollout_id=str(response.body["rollout_id"]),
            revision_id=str(response.body["revision_id"]),
            review=response.body["review"],
            revision=revision,
        ))

    def _started(self, pushed: Pushed) -> Pushed:
        self._aborts[pushed.rollout_id] = self._scope.defer(
            f"abort firewall rollout {pushed.rollout_id} unless it finished",
            lambda: self._abort_unless_finished(pushed.rollout_id),
            critical=True,
        )
        return pushed

    def unfinished(self) -> list[dict[str, Any]]:
        return self._get(f"{ROLLOUTS_PATH}?unfinished=true").get("rollouts") or []

    def abort(self, pushed: Pushed, *, adopted: str) -> None:
        """Abort at a fresh generation: the slot is freed and each issued worker is assigned `adopted` anew."""

        generation = int(self.rollout(pushed.rollout_id)["generation"])
        response = self._post_abort(pushed.rollout_id, generation)
        self._fixture.verify(
            response.status == 200
            and isinstance(response.body, dict)
            and response.body.get("phase") == "aborted"
            and int(response.body.get("generation") or 0) > generation,
            f"the API must abort the rollout at generation {generation}",
            status=response.status,
            body=response.body,
        )
        self._aborts.pop(pushed.rollout_id).disarm()
        unfinished = self.unfinished()
        self._fixture.verify(not unfinished, "an abort must free the rollout slot", unfinished=unfinished)
        issued = [item for item in self.items(pushed.rollout_id) if item.get("issued")]
        self._fixture.verify(
            bool(issued)
            and all(
                (item.get("current_assignment") or {}).get("revision_id") == adopted
                and int((item.get("current_assignment") or {}).get("assignment_generation") or 0)
                > int(item["issued"].get("assignment_generation") or 0)
                for item in issued
            ),
            f"the abort must assign {adopted} at a new generation to each worker it was issued to",
            items=issued,
        )

    def _post_abort(self, rollout_id: str, generation: int) -> Any:
        response = self._control.console_api(
            "POST", f"{ROLLOUTS_PATH}/{rollout_id}:abort", {"reason": "space_smoke: abort"}, if_match=generation
        )
        self._fixture.record(f"abort_{rollout_id}_{generation}", {"status": response.status, "body": response.body})
        return response

    def _abort_unless_finished(self, rollout_id: str) -> None:
        # A stale generation is a rollout that moved on meanwhile: read it again, once.
        for _ in range(2):
            rollout = self.rollout(rollout_id)
            if rollout.get("finished_at"):
                return
            response = self._post_abort(rollout_id, int(rollout["generation"]))
            finished = isinstance(response.body, dict) and response.body.get("refusal") == "finished"
            if response.status == 200 or (response.status == 409 and finished):
                return
            if response.status != 412:
                break
        raise SmokeConfigurationError(f"could not abort firewall rollout {rollout_id}: {response.status} {response.body!r:.300}")

    def _recover(self, reason: str, revision: Mapping[str, Any], cause: object) -> Pushed:
        found = self._find_started(reason, revision, cause)
        if found is None:
            # The push may never have reached the API; that proves nothing.
            raise InconclusiveSmoke(
                f"a firewall rules push got no answer, and no rollout with its reason appeared in "
                f"{RECOVER_SECONDS:.0f} s: {cause!r:.300}"
            )
        return found

    def _find_started(self, reason: str, revision: Mapping[str, Any], cause: object) -> Pushed | None:
        """The rollout the push with `reason` started, owned once it appears; None if none did in time."""

        deadline = self._clock() + RECOVER_SECONDS
        while not (ours := [entry for entry in self.unfinished() if entry.get("reason") == reason]):
            if self._clock() >= deadline:
                break
            self._wait(POLL_SECONDS)
        self._fixture.record("push_recovery", {"cause": repr(cause)[:300], "found": ours})
        if not ours:
            return None
        self._fixture.verify(len(ours) == 1, "one push must start one rollout", found=ours)
        return self._started(Pushed(
            rollout_id=str(ours[0]["id"]),
            revision_id=str(ours[0]["to_revision_id"]),
            review=None,
            revision=revision,
        ))

    def _keep(self, read: object) -> None:
        self._reads.append({"at": round(self._clock(), 1), **(read if isinstance(read, dict) else {"read": read})})
        del self._reads[:-KEPT_READS]

    def rollout(self, rollout_id: str) -> dict[str, Any]:
        body = self._get(f"{ROLLOUTS_PATH}/{rollout_id}")
        self._keep({"rollout": body})
        return body

    def items(self, rollout_id: str) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        after: str | None = None
        while True:
            page = self._get(f"{ROLLOUTS_PATH}/{rollout_id}/items" + (f"?after={after}" if after else ""))
            items += page.get("items") or []
            after = page.get("next_after")
            if not after:
                break
        self._keep({"items": items})
        # A target is issued once: its stamp, once seen, never changes or goes.
        for item in items:
            key = (rollout_id, str(item.get("node_id")))
            issued = (item.get("issued") or {}).get("assignment_generation")
            if key in self._issued:
                self._fixture.verify(
                    issued == self._issued[key], "an issued target's stamp must never change or go", item=item,
                    first_seen=self._issued[key],
                )
            elif issued is not None:
                self._issued[key] = issued
        return items

    def _guard_census(self, items: Sequence[Mapping[str, Any]]) -> None:
        unowned = [item for item in items if "census unowned" in str(item.get("last_error") or "")]
        if unowned:
            # The known-slots census never sends it; a guard, not a verdict.
            raise InconclusiveSmoke(
                "a worker reported its slot census unowned (its host names no directory only managed "
                f"namespaces occupy), which the known-slots census doesn't send: {unowned}"
            )

    # --- the canary ---------------------------------------------------------------

    def require_canary(self, pushed: Pushed, worker: Worker) -> None:
        """The controller picks `worker` as the canary; picking another is scheduling, not a verdict."""

        deadline = self._clock() + ITEM_DONE_TIMEOUT_SECONDS
        while True:
            issued = [item for item in self.items(pushed.rollout_id) if item.get("issued")]
            if issued:
                break
            self._fixture.verify(self._clock() < deadline, "the controller must issue a canary", rollout_id=pushed.rollout_id)
            self._wait(POLL_SECONDS)
        self._fixture.verify(len(issued) == 1, "only the canary may be issued the revision", issued=issued)
        if issued[0].get("node_id") != worker.node_id:
            raise InconclusiveSmoke(
                f"the controller issued {[item.get('node_id') for item in issued]} as the canary, not {worker.name}, "
                "whose earlier canary the scenario's guests were placed for"
            )

    def await_canary_done(self, pushed: Pushed) -> Worker:
        """Only one worker is issued the revision, and its report makes its item done; that worker."""

        deadline = self._clock() + ITEM_DONE_TIMEOUT_SECONDS
        while True:
            items = self.items(pushed.rollout_id)
            self._guard_census(items)
            issued = [item for item in items if item.get("issued")]
            self._fixture.verify(len(issued) <= 1, "only the canary may be issued the revision", items=items)
            self._fixture.verify(
                not any(item.get("phase") == "failed" for item in items), "no target may fail", items=items
            )
            if issued and issued[0].get("phase") == "done":
                break
            self._fixture.verify(self._clock() < deadline, "the canary's item must become done", items=items)
            self._wait(POLL_SECONDS)
        canary = issued[0]
        evidence = canary.get("evidence") or {}
        assignment = canary.get("current_assignment") or {}
        self._fixture.verify(
            evidence.get("accepted_round") is not None
            and assignment.get("revision_id") == pushed.revision_id
            and assignment.get("assignment_generation") == canary["issued"].get("assignment_generation"),
            "the canary is done from an accepted report of a round on the generation the rollout issued",
            canary=canary,
            revision_id=pushed.revision_id,
        )
        self.expect_node_managers_unchanged("before the canary's item was accepted done")
        return self.worker(str(canary["node_id"]))

    def held_ruleset(self, pushed: Pushed, guest: Ecw, worker: Worker) -> str | None:
        """Why `guest`, just launched on `worker`, launched checked: what `worker` was assigned or saved, or None.

        When it returns None, the guest's slot must not hold `pushed`'s rules
        yet. A record is only ever written, so one absent now was absent at
        the launch.
        """

        item = self.item(pushed, worker)
        recorded = self._control.firewall_rules_assignment_recorded(worker.name)
        self._fixture.record(f"unruled_{worker.name}", {"item": item, "recorded": recorded})
        if item.get("current_assignment") is not None or recorded:
            return (
                f"{worker.name} had already been assigned or accepted a firewall ruleset (assignment "
                f"{item.get('current_assignment')}, saved record {recorded}), so its launch was checked"
            )
        expected = [f"space-firewall-rule:{rule_id}" for rule_id in rule_ids(pushed.revision)]
        readback = self.guest_readback(guest, worker)
        self._fixture.record(f"unruled_{worker.name}_readback", vars(readback))
        self._require_readable(readback, f"the sandbox on {worker.name}")
        readable = readback.exit_code == 0 and parses(readback)
        if not (readable or (readback.exit_code != 0 and TABLE_ABSENT.search(readback.stderr))):
            raise InconclusiveSmoke(
                f"the sandbox on {worker.name}'s rules can't be read back: exit {readback.exit_code}, "
                f"{readback.stderr.strip()!r:.300}"
            )
        self._fixture.verify(
            rule_comments(readback) != expected,
            f"a sandbox launched on {worker.name}, which has accepted nothing, must not enforce the canary's revision",
            readback=vars(readback),
        )
        return None

    def await_refused(self, pushed: Pushed, worker: Worker) -> None:
        """`worker`'s item fails on node-manager's refusal to install the revision, nft's error given."""

        deadline = self._clock() + ITEM_DONE_TIMEOUT_SECONDS
        while True:
            items = self.items(pushed.rollout_id)
            self._guard_census(items)
            issued = [item for item in items if item.get("issued")]
            self._fixture.verify(
                [item.get("node_id") for item in issued] == [worker.node_id] and issued[0].get("phase") != "done",
                "only the canary may be issued the revision, and it must never be done",
                items=items,
            )
            if issued[0].get("phase") == "failed":
                break
            self._fixture.verify(self._clock() < deadline, "the canary's item must fail", items=items)
            self._wait(POLL_SECONDS)
        item = issued[0]
        assignment = item.get("current_assignment") or {}
        refused = NODE_REFUSAL.fullmatch(str(item.get("last_error") or ""))
        self._fixture.verify(
            assignment.get("revision_id") == pushed.revision_id
            and assignment.get("assignment_generation") == item["issued"].get("assignment_generation")
            and refused is not None
            and "gretap" in refused.group(1),
            "the canary's item fails because the node refused the install, with nft's error",
            item=item,
        )

    def item(self, pushed: Pushed, worker: Worker) -> dict[str, Any]:
        items = [item for item in self.items(pushed.rollout_id) if item.get("node_id") == worker.node_id]
        self._fixture.verify(len(items) == 1, f"{worker.name} must be one of the rollout's targets", items=items)
        return items[0]

    def hold_canary(self, pushed: Pushed, *, adopted: str | None) -> None:
        """For several revisits the rollout stays in canary, one worker issued, and the default unchanged."""

        deadline = self._clock() + HOLD_SECONDS
        while True:
            rollout = self.rollout(pushed.rollout_id)
            self._fixture.verify(
                rollout.get("phase") == "canary" and not rollout.get("adopted"),
                "the rollout must stay in canary, unadopted, until it's promoted",
                rollout=rollout,
            )
            self._fixture.verify(
                self.adopted() == adopted, "the default must not change while the rollout is in canary", expected=adopted
            )
            issued = [item for item in self.items(pushed.rollout_id) if item.get("issued")]
            self._fixture.verify(len(issued) == 1, "only the canary may be issued the revision", issued=issued)
            if self._clock() >= deadline:
                return
            self._wait(POLL_SECONDS)

    def promote(self, pushed: Pushed) -> None:
        """Promote at the generation a fresh read returns; the generation must rise."""

        self.expect_node_managers_unchanged("before the promotion")
        before = self.rollout(pushed.rollout_id)
        generation = int(before["generation"])
        response = self._control.console_api(
            "POST",
            f"{ROLLOUTS_PATH}/{pushed.rollout_id}:promote",
            {"reason": "space_smoke: the canary is done"},
            if_match=generation,
        )
        self._fixture.record(f"promote_{pushed.rollout_id}", {"status": response.status, "body": response.body})
        self._fixture.verify(
            response.status == 200 and isinstance(response.body, dict) and response.body.get("phase") == "rolling",
            f"the API must promote the rollout at generation {generation}",
            status=response.status,
            body=response.body,
        )
        after = self.rollout(pushed.rollout_id)
        self._fixture.verify(
            int(response.body["generation"]) > generation and int(after["generation"]) > generation,
            "a promotion must raise the rollout's generation",
            before=generation,
            answered=response.body,
            after=after.get("generation"),
        )

    def await_completed(self, pushed: Pushed) -> None:
        """Every saved target done, the rollout complete and its revision the default."""

        targets = sorted(worker.node_id for worker in self._workers)
        deadline = self._clock() + COMPLETION_TIMEOUT_SECONDS
        while True:
            rollout = self.rollout(pushed.rollout_id)
            items = self.items(pushed.rollout_id)
            self._guard_census(items)
            self._fixture.verify(
                not any(item.get("phase") == "failed" for item in items), "no target may fail", items=items
            )
            if rollout.get("phase") == "completed":
                break
            self._fixture.verify(
                rollout.get("phase") == "rolling", "a promoted rollout rolls until it completes", rollout=rollout
            )
            self._fixture.verify(self._clock() < deadline, "the promoted rollout must complete", rollout=rollout, items=items)
            self._wait(POLL_SECONDS)
        self._aborts.pop(pushed.rollout_id).disarm()
        self.expect_node_managers_unchanged("before the completion was accepted")
        self._fixture.verify(
            sorted(str(item["node_id"]) for item in items) == targets
            and int(rollout.get("targets") or 0) == len(targets)
            and all(item.get("phase") == "done" and (item.get("evidence") or {}).get("accepted_round") is not None
                    for item in items),
            "the rollout completes with every saved target done from an accepted report, and no other",
            targets=targets,
            items=items,
            rollout=rollout,
        )
        adopted = self._get(RULES_PATH)
        self._keep({"adopted": adopted})
        self._fixture.verify(
            rollout.get("adopted") is True
            and adopted.get("adopted_revision_id") == pushed.revision_id
            and rule_ids(adopted.get("revision") or {"rules": []}) == rule_ids(pushed.revision),
            "a completed rollout's revision is the default",
            rollout=rollout,
            adopted=adopted,
        )

    def hold_withheld(self, pushed: Pushed, worker: Worker, *, adopted: str) -> None:
        """For many revisits `worker`'s item isn't done, the promoted rollout doesn't complete and the default stays."""

        deadline = self._clock() + WITHHELD_HOLD_SECONDS
        while True:
            rollout = self.rollout(pushed.rollout_id)
            items = self.items(pushed.rollout_id)
            withheld = [item for item in items if item.get("node_id") == worker.node_id]
            self._fixture.verify(
                rollout.get("phase") == "rolling" and rollout.get("finished_at") is None and not rollout.get("adopted"),
                "a promoted rollout with a target that never reports must keep rolling, unadopted",
                rollout=rollout,
            )
            self._fixture.verify(
                len(withheld) == 1 and withheld[0].get("phase") not in ("done", "failed") and withheld[0].get("issued"),
                f"{worker.name}'s item must be issued and stay unfinished without its report",
                items=items,
            )
            self._fixture.verify(
                self.adopted() == adopted, "the default must not change without a report", expected=adopted
            )
            if self._clock() >= deadline:
                return
            self._wait(POLL_SECONDS)

    # --- guests ---------------------------------------------------------------------

    def create_guest(self, on: Worker) -> Ecw:
        """A sandbox placed on `on`, with every other schedulable worker cordoned while it's created."""

        # Held per create: the Lease isn't renewed, and a run can outlast it.
        lock = self._scope.defer(
            "release the worker cordon mutation", self._control.acquire_worker_cordon_mutation(), critical=True
        )
        uncordons: list[Compensation] = []
        try:
            for name in [worker.name for worker in self._workers if worker != on]:
                # A worker already cordoned can't take the guest, and its cordon isn't ours to lift.
                if self._control.kube_node_unschedulable(name):
                    continue
                uncordons.append(self._scope.defer(
                    f"uncordon {name}", lambda name=name: self._control.uncordon_kube_node(name), critical=True
                ))
                self._control.cordon_kube_node(name)
            guest = self._create_sandbox()
        finally:
            for uncordon in uncordons:
                uncordon.release()
            lock.release()
        placement = self._control.sandbox_pod_placement(guest.sandbox.sandbox_id)
        self._fixture.verify(
            placement is not None and placement.node_name == on.name,
            f"the sandbox must run on {on.name}",
            sandbox_id=guest.sandbox.sandbox_id,
            node=getattr(placement, "node_name", None),
        )
        return guest

    def expect_blocked(self, guest: Ecw, port: int) -> None:
        """Every connect to `DESTINATION:port` times out uncompleted: a drop, not a refusal or a reset."""

        command = BLOCKED_PROBE.format(
            timeout=PROBE_TIMEOUT_SECONDS, limit=2 * PROBE_TIMEOUT_SECONDS, url=f"http://{DESTINATION}:{port}/"
        )
        samples = []
        for _ in range(BLOCKED_SAMPLES):
            result = guest.sandbox.run(command, timeout=4 * PROBE_TIMEOUT_SECONDS)
            lines = result.stdout.strip().splitlines()
            samples.append({
                "exit_code": result.exit_code,
                "time_connect": lines[0] if lines else None,
                "curl_exit_code": next((line.removeprefix("rc=") for line in lines if line.startswith("rc=")), None),
                "stderr": result.stderr[-300:],
            })
        self._fixture.record(f"blocked_{guest.sandbox.sandbox_id}_{port}", samples)
        self._fixture.verify(
            all(
                sample["curl_exit_code"] == str(CURL_TIMED_OUT) and sample["time_connect"] in ("0", "0.000000")
                for sample in samples
            ),
            f"the guest's connect to {DESTINATION}:{port} must time out without completing",
            sandbox_id=guest.sandbox.sandbox_id,
        )

    def expect_reachable(self, guest: Ecw, port: int) -> None:
        url = f"http://{DESTINATION}:{port}/"
        observed = guest.wait_for_network_access(
            url, timeout_seconds=30, probe_timeout_seconds=PROBE_TIMEOUT_SECONDS
        )
        self._fixture.record(f"reachable_{guest.sandbox.sandbox_id}_{port}", observed.evidence())
        self._fixture.verify(
            any(sample.reachable for sample in observed.samples),
            f"the guest must reach {DESTINATION}:{port}",
            sandbox_id=guest.sandbox.sandbox_id,
            probes=observed.evidence(),
        )

    # --- readbacks ------------------------------------------------------------------

    @staticmethod
    def _require_readable(readback: FirewallRulesReadback, what: str) -> None:
        failure = readback.stderr.lower()
        if "operation not permitted" in failure or "permission denied" in failure:
            raise InconclusiveSmoke(f"privilege is denied reading back {what}'s rules: {readback.stderr.strip()}")
        if readback.exit_code == 127:
            raise InconclusiveSmoke(f"no ruleset readback is possible on {readback.node_name}: nft is missing")

    def _judge_readback(self, readback: FirewallRulesReadback, revision: Mapping[str, Any], what: str) -> None:
        evidence = vars(readback)
        self._fixture.record(f"readback_{readback.node_name}_{readback.netns}", evidence)
        self._require_readable(readback, what)
        self._fixture.verify(readback.exit_code == 0, f"{what} must hold table ip space_firewall_rules", readback=evidence)
        entries = [entry for entry in json.loads(readback.stdout).get("nftables") or () if isinstance(entry, dict)]
        chains = [entry["chain"] for entry in entries if "chain" in entry]
        comments = rule_comments(readback)
        # Each rule ends in its revision rule's comparisons, in order, then a drop.
        wanted = [[*({"match": dict(c)} for c in rule["all_of"]), {"drop": None}] for rule in revision["rules"]]
        exprs = [entry["rule"].get("expr") or [] for entry in entries if entry.get("rule", {}).get("chain") == "guest_drop"]
        self._fixture.verify(
            [chain.get("name") for chain in chains] == ["guest_drop"]
            and comments == [f"space-firewall-rule:{rule_id}" for rule_id in rule_ids(revision)]
            and [expr[-len(want):] for expr, want in zip(exprs, wanted)] == wanted,
            f"{what} must enforce chain guest_drop with one rule per revision rule, in order",
            expected=rule_ids(revision),
            chains=chains,
            comments=comments,
            exprs=exprs,
        )

    def guest_readback(self, guest: Ecw, on: Worker) -> FirewallRulesReadback:
        """The readback of the guest's slot namespace, found on the node; none found is inconclusive."""

        sandbox_id = guest.sandbox.sandbox_id
        readbacks = self._control.firewall_rules_readbacks(on.name, sandbox_id)
        if not readbacks:
            raise InconclusiveSmoke(
                f"no ruleset readback is possible: {on.name} names no network namespace for sandbox {sandbox_id}"
            )
        self._fixture.verify(len(readbacks) == 1, f"sandbox {sandbox_id} must run in one namespace", readbacks=[vars(r) for r in readbacks])
        return readbacks[0]

    def expect_rules(self, guest: Ecw, on: Worker, revision: Mapping[str, Any]) -> None:
        """The guest's slot namespace, found on the node, enforces exactly `revision`'s rules."""

        self._judge_readback(self.guest_readback(guest, on), revision, f"sandbox {guest.sandbox.sandbox_id}'s namespace")

    def await_rules(self, guest: Ecw, on: Worker, revision: Mapping[str, Any]) -> None:
        """Wait until the guest's namespace enforces `revision`, then judge it: a pass follows the sync."""

        expected = [f"space-firewall-rule:{rule_id}" for rule_id in rule_ids(revision)]
        deadline = self._clock() + RULES_TIMEOUT_SECONDS
        while self._clock() < deadline:
            readbacks = self._control.firewall_rules_readbacks(on.name, guest.sandbox.sandbox_id)
            if len(readbacks) == 1 and readbacks[0].exit_code == 0 and rule_comments(readbacks[0]) == expected:
                break
            self._wait(POLL_SECONDS)
        self.expect_rules(guest, on, revision)

    def expect_idle_rules(self, on: Worker, revision: Mapping[str, Any]) -> None:
        """Each healthy ready idle slot's namespace on `on` enforces exactly `revision`'s rules; there is one at least.

        A slot goes ready only after installing the accepted ruleset, so one still being created or reset isn't judged.
        """

        slots = self._control.worker_network_slots(on.name)
        ready = {
            f"sns-{slot['slot_id']:06d}"
            for slot in slots
            if slot["state"] == "ready" and slot["health"] == "healthy" and slot["sandbox_id"] is None
        }
        readbacks = [readback for readback in self._control.firewall_rules_readbacks(on.name, None) if readback.netns in ready]
        self._fixture.verify(bool(readbacks), f"{on.name} must keep a ready idle slot", worker=on.name, slots=slots)
        for readback in readbacks:
            self._judge_readback(readback, revision, f"idle slot {readback.netns} on {on.name}")


def parses(readback: FirewallRulesReadback) -> bool:
    try:
        return isinstance(json.loads(readback.stdout), dict)
    except ValueError:
        return False


def rule_comments(readback: FirewallRulesReadback) -> list[str]:
    try:
        entries = json.loads(readback.stdout).get("nftables") or ()
    except ValueError:
        return []
    return [
        str(entry["rule"].get("comment"))
        for entry in entries
        if isinstance(entry, dict) and "rule" in entry and entry["rule"].get("chain") == "guest_drop"
    ]
