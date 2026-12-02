"""With the restore-source hard pin on, a wake whose exact source names a deleted node lands elsewhere and doesn't strand."""

import time
from urllib.parse import urlsplit

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import pods_seen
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
# and doesn't strand. The run turns the hard pin on for itself
# (`StaleState.hard_pin`), or ends inconclusive. A resident is
# suspended on a worker under a fake instance with its upload complete, so
# its ready full snapshot has a live storage location and names the worker
# as its source node. The worker is then deleted for real: drained,
# terminated, its node row deleted by the drain and its Kubernetes Node
# deleted with its machine, and left gone. At wake time the row's marker
# must name a ready snapshot with live, parseable URIs whose source is the
# deleted worker, and that worker's Node must be gone; else the run is
# inconclusive. Every restore pod is seen through a watch and grouped by
# uid; a watch that failed or saw no new pod makes the run inconclusive,
# and so does a first pod whose required node affinity has no non-empty
# `matchFields: metadata.name In [...]` requirement naming the deleted
# worker, since the hard pin's renderer then never ran: the source-node
# annotation and a preferred term, which the renderer without the hard pin
# also writes, don't count. That first pod's restore storage URI must be
# one of the marked capture's. The wake must succeed within
# `WAKE_DEADLINE_SECONDS` with no pod left unschedulable, the sandbox
# started on a node that isn't the deleted one, its running pod's restore
# storage URI one of the marked capture's, and its file read back. The outcome is recorded as `10-first`
# (one restore pod) or `10-redrive` (more, each given up and re-driven,
# counted apart), with the first pod's source-node annotation and affinity.
# The worker comes back as a same-name replacement after. A wake started
# with a cold node cache, so the shortlist names only the deleted node, is
# not covered here.
@smoke.scenario(
    "native.v2_wake_restores_from_a_deleted_source_node",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="terminates a Kind worker and leaves it gone, too invasive for the per-merge set",
)
def v2_wake_restores_from_a_deleted_source_node(test: smoke.CommandSandboxFixture) -> None:
    """A resident suspended durably on a worker under a fake instance; the
    worker is drained, terminated, its node row and Kubernetes Node deleted.
    With the restore-source hard pin on, a wake from the marked capture whose
    source names the deleted worker, its first restore pod required to that
    worker by a `metadata.name In` term and restoring from that capture's
    storage URI, lands on another node from it and doesn't strand; its
    restore pods are recorded by uid, a re-drive apart."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed
    control = stale.control

    with drain.v2_controller(aws=True), stale.hard_pin():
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
            with test.phase("at wake time: the marked remote capture, and the worker gone"):
                sources = seed.snapshot_sources(sandbox_id)
                row = seed.control_row(sandbox_id)
                marked = next(
                    (src for src in sources
                     if row["marker"] is not None and src["artifact"] == row["marker"]
                     and src["state"] == "ready" and src["live_uris"]),
                    None,
                )
                node_gone = not control.kube_node_exists(drain.node_name)
                seen = {
                    "sources": sources, "source_node": source_node, "kube_node_gone": node_gone,
                    "row_at_wake": row, "marked_capture": marked,
                }
                test.record("source_at_wake", seen)
                if not (
                    marked is not None
                    and all(urlsplit(uri).scheme and urlsplit(uri).netloc for uri in marked["live_uris"])
                    and marked["source_node_id"] == source_node
                    and node_gone
                ):
                    raise InconclusiveSmoke(f"the deleted source's precondition doesn't hold: {seen}")

            with test.phase("the wake lands on another node from the marked capture and doesn't strand"):
                watch = control.watch_sandbox_pods(sandbox_id)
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
                failure = watch.failure()
                pods = pods_seen(watch.versions(), watch.listed_uids())
                test.record("pod_watch", {"failure": failure, "pods": pods})
                if failure is not None or not pods:
                    raise InconclusiveSmoke(
                        f"the pod watch failed or saw no new pod uid, so the restore pods are unknown: {failure}"
                    )
                first_uid, first = next(iter(pods.items()))
                names_source = drain.node_name in first["required_nodes"]
                succeeded = operation.get("state") == "succeeded"
                left_unschedulable = [
                    uid for uid, pod in pods.items()
                    if pod["phase"] == "Pending" and not pod["node"] and not pod["deleted"]
                ]
                running = [
                    {"pod": pod.pod_name, "node": pod.node_name, "restore_storage_uri": pod.restore_storage_uri}
                    for pod in control.sandbox_pods(sandbox_id) if pod.phase == "Running" and not pod.deleting
                ]
                outcome = (
                    "stranded" if not succeeded or left_unschedulable
                    else "10-first" if len(pods) == 1 else "10-redrive"
                )
                test.record(
                    "wake_outcome",
                    {"outcome": outcome, "requested_at": requested_at,
                     "seconds_to_running": seconds if succeeded else None, "restore_pods": len(pods),
                     "redrives": len(pods) - 1, "left_unschedulable": left_unschedulable,
                     "first_pod": {"uid": first_uid, "name": first["name"],
                                   "restore_source_node": first["restore_source_node"],
                                   "required_nodes": first["required_nodes"], "affinity": first["affinity"]},
                     "first_pod_names_the_deleted_source": names_source,
                     "unscheduled_seconds": {uid: pod["unscheduled_seconds"] for uid, pod in pods.items()},
                     "running": running, "marked_uris": marked["live_uris"], "operation": operation},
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
                if not names_source:
                    raise InconclusiveSmoke(
                        "the first restore pod has no required `metadata.name In` term naming the deleted "
                        f"worker, so the hard pin's renderer never ran: {first}"
                    )
                test.verify(
                    first["restore_storage_uri"] in marked["live_uris"],
                    "the first restore pod doesn't restore from the marked capture's storage URI",
                    first_pod_uri=first["restore_storage_uri"],
                    marked_uris=marked["live_uris"],
                )
                test.verify(
                    len(running) == 1 and running[0]["restore_storage_uri"] in marked["live_uris"],
                    "the woken sandbox's pod doesn't restore from the marked capture's storage URI",
                    running=running,
                    marked_uris=marked["live_uris"],
                )
                drain.expect_back_elsewhere(resident.sandbox_id, "started")
                drain.expect_file(resident, PATH)
        finally:
            with test.phase("the worker comes back as a same-name replacement"):
                come_back()
        test.sandbox.wake()
