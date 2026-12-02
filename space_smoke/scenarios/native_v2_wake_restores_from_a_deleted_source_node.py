"""With the restore-source hard pin on, a wake whose exact source names a deleted node lands elsewhere and doesn't strand."""

import time
from datetime import datetime
from urllib.parse import urlsplit

import space_smoke as smoke
from space_smoke.runtime import InconclusiveSmoke

# A file written before the suspend: read back after the wake, it shows the
# restore read the sandbox's own source, not that it landed.
PATH = "/tmp/space-smoke-v2-deleted-source.txt"
# How long the wake may take, re-drives included, before the run calls it
# stranded: a restore from the remote copy, and several restore pods the
# scheduler can't place on the deleted node, each given up and re-driven.
WAKE_DEADLINE_SECONDS = 600
# How often the wake's operation is read; its pods come from a watch, so a
# pod that lives between two reads is still seen.
POLL_SECONDS = 2
_TERMINAL = ("succeeded", "failed", "canceled", "expired")


# The claim: with the restore-source hard pin on, a wake whose exact ready
# source names a node that no longer exists still lands on another node,
# and doesn't strand. The run turns the hard pin on for itself, checked on
# the pods of every Deployment here that renders sandbox pods. A resident is
# suspended on a worker under a fake instance with its upload complete, so
# its ready full snapshot has a live storage location and names the worker
# as its source node. The worker is then deleted for real: drained,
# terminated, its node row deleted by the drain and its Kubernetes Node
# deleted with its machine, and left gone. At wake time the source must be
# ready with a URI that parses and a live location, still name the deleted
# worker, and that worker's Node must be gone; else the run is inconclusive.
# The wake must succeed within `WAKE_DEADLINE_SECONDS` with the sandbox
# started on a node that isn't the deleted one; its file read back proves
# the restore read that source. Every restore pod is seen through a watch,
# with the node names its required affinity matches and when, by the API
# server's clock, it sat unschedulable; the outcome is recorded as
# `10-first` (one restore pod), `10-redrive` (more, each given up and
# re-driven) or `stranded` (the wake failed or still running at the
# deadline, or a pod left unschedulable). The worker comes back as a
# same-name replacement after. A wake started with a cold node cache, so the
# shortlist names only the deleted node, is not covered here.
def pods_seen(
    versions: list[tuple[object, dict[str, object]]], before: frozenset[str]
) -> dict[str, dict[str, object]]:
    """Every pod the watch delivered that didn't exist before the wake
    (`before`, by uid), in the order it first appeared: its last node, phase
    and restore source, the node names its required node affinity matches,
    and, by the API server's timestamps, when it was created, found
    unschedulable, scheduled and deleted, with how long it sat unscheduled."""

    pods: dict[str, dict[str, object]] = {}
    for view, document in versions:
        metadata = document.get("metadata") if isinstance(document, dict) else None
        if isinstance(metadata, dict) and metadata.get("uid") in before:
            continue
        name = str(getattr(view, "pod_name", ""))
        seen = pods.setdefault(name, {"ever_unscheduled": False, "required_nodes": required_nodes(document)})
        phase, node = str(getattr(view, "phase", "")), str(getattr(view, "node_name", ""))
        seen.update(node=node, phase=phase, restore_source_node=getattr(view, "restore_source_node", ""),
                    restore_storage_uri=bool(getattr(view, "restore_storage_uri", "")),
                    deleted=bool(getattr(view, "deleting", False)))
        if phase == "Pending" and not node:
            seen["ever_unscheduled"] = True
        meta = metadata if isinstance(metadata, dict) else {}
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


def required_nodes(document: dict[str, object]) -> list[str]:
    """The node names a pod's required node affinity matches by name."""

    spec = document.get("spec") if isinstance(document, dict) else None
    affinity = (spec or {}).get("affinity") if isinstance(spec, dict) else None
    node_affinity = (affinity or {}).get("nodeAffinity") if isinstance(affinity, dict) else None
    required = (node_affinity or {}).get("requiredDuringSchedulingIgnoredDuringExecution") or {}
    return [
        value
        for term in required.get("nodeSelectorTerms") or []
        for field in term.get("matchFields") or []
        if field.get("key") == "metadata.name"
        for value in field.get("values") or []
    ]


@smoke.scenario(
    "native.v2_wake_restores_from_a_deleted_source_node",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="terminates a Kind worker and leaves it gone, too invasive for the per-merge set",
)
def v2_wake_restores_from_a_deleted_source_node(test: smoke.CommandSandboxFixture) -> None:
    """A resident suspended durably on a worker under a fake instance; the
    worker is drained, terminated, its node row and Kubernetes Node deleted.
    With the restore-source hard pin on, a wake from the exact source that
    names the deleted worker lands on another node and doesn't strand; its
    restore pods, their required nodes and unschedulable time recorded."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

    with drain.v2_controller(aws=True), stale.hard_pin(True):
        with test.phase("the run's restore-source hard pin is on wherever sandbox pods are rendered"):
            stale.expect_hard_pin(True)

        with test.phase("a resident suspended durably on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            sandbox_id = drain.bare_id(resident.sandbox_id)
            resident.suspend()
            drain.expect_durable(sandbox_id, timeout=300)
            test.sandbox.suspend()
            drain.release_other_worker()
            source_node = drain.node_id

        with test.phase("the worker deleted for real: drained, terminated, its node row and Node gone"):
            drain.drain()
            drain.expect_drained()
            come_back = drain.terminate_leaving_the_worker_gone()

        try:
            with test.phase("at wake time: the exact remote source, and the worker gone"):
                sources = seed.snapshot_sources(sandbox_id)
                ready = [src for src in sources if src["state"] == "ready" and src["live_uris"]]
                parsed = [urlsplit(uri) for src in ready for uri in src["live_uris"]]
                node_gone = not stale.control.kube_node_exists(drain.node_name)
                seen = {
                    "sources": sources, "source_node": source_node, "kube_node_gone": node_gone,
                    "row_at_wake": seed.control_row(sandbox_id),
                }
                test.record("source_at_wake", seen)
                if not (
                    ready
                    and all(uri.scheme and uri.netloc for uri in parsed)
                    and ready[-1]["source_node_id"] == source_node
                    and node_gone
                ):
                    raise InconclusiveSmoke(f"the deleted source's precondition doesn't hold: {seen}")

            with test.phase("the wake lands on another node and doesn't strand"):
                watch = stale.control.watch_sandbox_pods(sandbox_id)
                started = time.monotonic()
                requested_at = time.time()
                reply = resident.lifecycle_answer("wake")
                test.record("wake_reply", {"status": reply.status, "body": reply.body})
                operation_id = reply.body.get("operation_id") if reply.status == 202 else None
                operation: dict[str, object] = {}
                try:
                    while operation_id:
                        operation = dict(resident.operation(str(operation_id)))
                        if operation.get("state") in _TERMINAL or time.monotonic() - started > WAKE_DEADLINE_SECONDS:
                            break
                        test.wait(POLL_SECONDS)
                finally:
                    watch.stop()
                seconds = round(time.monotonic() - started, 1)
                pods = pods_seen(watch.versions(), watch.listed_uids())
                test.record("pod_watch", {"failure": watch.failure(), "pods": pods})
                succeeded = operation.get("state") == "succeeded"
                left_unschedulable = [
                    name for name, pod in pods.items()
                    if pod["phase"] == "Pending" and not pod["node"] and not pod["deleted"]
                ]
                outcome = (
                    "stranded" if not succeeded or left_unschedulable
                    else "10-first" if len(pods) <= 1 else "10-redrive"
                )
                first = next(iter(pods.values()), {})
                test.record(
                    "wake_outcome",
                    {"outcome": outcome, "requested_at": requested_at,
                     "seconds_to_running": seconds if succeeded else None, "restore_pods": len(pods),
                     "redrives": max(len(pods) - 1, 0), "left_unschedulable": left_unschedulable,
                     "required_nodes": {name: pod["required_nodes"] for name, pod in pods.items()},
                     "unscheduled_seconds": {name: pod["unscheduled_seconds"] for name, pod in pods.items()},
                     "operation": operation,
                     "first_pod_requires_the_deleted_node": drain.node_name in (first.get("required_nodes") or [])},
                )
                test.verify(
                    succeeded and not left_unschedulable,
                    "the wake of a sandbox whose source node was deleted was refused, failed or stranded",
                    outcome=outcome,
                    seconds=seconds,
                    reply={"status": reply.status, "body": reply.body},
                    operation=operation,
                    pods=pods,
                )
                drain.expect_back_elsewhere(resident.sandbox_id, "started")
                drain.expect_file(resident, PATH)
        finally:
            with test.phase("the worker comes back as a same-name replacement"):
                come_back()
        test.sandbox.wake()
