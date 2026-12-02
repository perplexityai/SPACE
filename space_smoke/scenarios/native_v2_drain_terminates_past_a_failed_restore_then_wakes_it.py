"""A v2 drain of the worker a restore failed on holds it on that sandbox's row, and the wake's pod is pinned to the worker."""

import time
from typing import Any

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import TERMINATE_DECISION_SECONDS, pods_seen
from space_smoke.runtime import InconclusiveSmoke

PATH = "/tmp/space-smoke-v2-failed-restore-wake.txt"
# How long the drain is given, once it is sealed and the path is back, to
# reach `drained` before the terminate decision.
DRAINED_WITHIN_SECONDS = 600
# How often the sandbox's row is read while the drain runs.
SAMPLE_SECONDS = 5


# A restore is failed for real on a worker under a fake instance
# (`failed_restore_remnant`): the worker keeps its `restoring` row with the
# failure, the remote copy stays ready and live. With the path still cut,
# the run waits for the control plane to revert the failed restore
# (`suspended`, no restore lease, its marker naming that ready capture).
# The revert keeps the placement clock the failed restore's claim set, so
# a restore-retry selection excludes the capture and a wake renders its
# pod pinned to the source node only; the drain's pin release holds such a
# row. The worker is then drained with the path back, and exactly that is
# asserted:
# - the terminate decision is a fresh hold or refusal that names the
#   sandbox, never a timeout, and nothing is dispatched;
# - at the decision the marked capture is the same artifact with the same
#   live URIs it had at the revert;
# - nothing places the sandbox on the worker again: from the drain until
#   the wake, at least one real read shows it off the worker and every
#   read after it (`SAMPLE_SECONDS` apart, read errors left out) does too;
# - with the worker undrained and cordoned, the wake's first new pod, seen
#   by uid through a watch, carries the worker as its restore source node
#   and no restore storage URI. A watch that failed or saw no new pod ends
#   the run inconclusive.
# Where the wake lands, and whether it succeeds, is recorded, not credited:
# a wake that succeeds after the undrain doesn't make up for a drain that
# held nothing. A drain that dispatches anyway is still finished, the worker
# left absent through the wake as a replaced machine is and brought back as
# a same-name replacement after.
@smoke.scenario(
    "native.v2_drain_terminates_past_a_failed_restore_then_wakes_it",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=95,
    tier="manual",
    manual_reason="cuts a worker's object store mid-restore and terminates it, too invasive for the per-merge set",
)
def v2_drain_terminates_past_a_failed_restore_then_wakes_it(test: smoke.CommandSandboxFixture) -> None:
    """A restore of a resident fails on a worker under a fake instance and
    is reverted, its marked capture ready and live. A v2 drain of the
    worker holds it with a fresh hold or refusal naming the sandbox and
    dispatches nothing, the marked capture unchanged; nothing places the
    sandbox on the worker again; and with the worker undrained and cordoned
    the wake's first pod names the worker as its source with no storage
    URI. Where the wake lands is recorded."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed
    control = stale.control

    with drain.v2_controller(aws=True):
        with test.phase("a restore failed on a worker under a fake instance, then reverted"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            test.sandbox.suspend()
            remnant = stale.failed_restore_remnant(resident)
            sandbox_id = remnant["sandbox_id"]
            if stale.wait_for_revert(remnant) is None:
                raise InconclusiveSmoke(
                    "the control plane never reverted the failed restore with the path cut "
                    "(failed_restore_revert): the shape this run needs wasn't produced"
                )
            marked = stale.remnant_precondition(remnant, reverted=True)["marked_capture"]

        def read() -> dict[str, Any]:
            row = seed.control_row(sandbox_id)
            return {**row, "names_worker": drain.node_id in (row["active_node_id"], row["target_node_id"])}

        outcome: dict[str, Any] = {}
        come_back = None
        with stale.sampled(read, every=SAMPLE_SECONDS, label="row_samples") as samples:
            with test.phase("the drain, the path back: held on the sandbox's row"):
                drain.drain()
                drain.release_other_worker()
                remnant["uploads"].release()
                deadline = time.monotonic() + DRAINED_WITHIN_SECONDS
                while drain.drain_phase() != "drained" and time.monotonic() < deadline:
                    test.wait(SAMPLE_SECONDS)
                decision = stale.terminate_decision(timeout=TERMINATE_DECISION_SECONDS)
                capture_now = stale.marked_capture(sandbox_id)
                test.record("terminate_decision", {
                    "dispatched": decision.dispatched, "refused": decision.refused, "phase": decision.phase,
                    "last_error": decision.last_error, "marked_capture": capture_now, "at_revert": marked,
                })
                stale.check(
                    "held_naming_the_sandbox",
                    not decision.dispatched and decision.names(sandbox_id),
                    "the terminate decision wasn't a fresh hold or refusal naming the sandbox",
                    dispatched=decision.dispatched,
                    refused=decision.refused,
                    drain_last_error=decision.last_error,
                )
                stale.check(
                    "nothing_dispatched",
                    not decision.dispatched,
                    "the worker's termination was dispatched with the failed restore's row on it",
                )
                stale.check(
                    "marked_capture_unchanged_at_decision",
                    capture_now == marked,
                    "at the decision the marked capture isn't the same artifact with the same live URIs",
                    at_revert=marked,
                    at_decision=capture_now,
                )
                if decision.dispatched:
                    come_back = stale.finish_leaving_the_worker_gone(decision)
                    outcome = {"drain": "terminated", "worker": "absent"}
                else:
                    outcome = {"drain": "held", "pending": drain.stored_report().get("pending"),
                               "drain_last_error": decision.last_error}
                    drain.undrain_and_expect_cancelled()
                row = seed.control_row(sandbox_id)
                outcome["row_after"] = {key: row[key] for key in
                                        ("lifecycle", "active_node_id", "target_node_id", "placement",
                                         "placement_changed_at", "marker")}
                test.record("outcome", outcome)
                before_wake = [sample for sample in samples if "read_error" not in sample]

            with test.phase("a wake, the worker absent or cordoned: its pod names the worker only"):
                watch = control.watch_sandbox_pods(sandbox_id)
                try:
                    if come_back is None:
                        drain.cordon()
                    answer = drain.request_activation(resident, "wake", timeout=300)
                finally:
                    watch.stop()
                    if come_back is not None:
                        come_back()
                failure = watch.failure()
                pods = pods_seen(watch.versions(), watch.listed_uids())
                operation = answer.get("operation") or {}
                test.record("wake_after_drain", {
                    "answer": answer, "watch_failure": failure, "pods": pods,
                    "placement": drain.placements([sandbox_id]).get(sandbox_id),
                    "succeeded": operation.get("state") == "succeeded",
                })

        off = next((i for i, sample in enumerate(before_wake) if not sample.get("names_worker")), None)
        replaced = [sample for sample in before_wake[off + 1:] if sample.get("names_worker")] if off is not None else []
        stale.check(
            "never_placed_on_the_worker_again",
            off is not None and len(before_wake) > off + 1 and not replaced,
            "no read showed the sandbox off the worker with a read after it, or a later read showed it "
            "placed on the worker again",
            off_worker_at=off,
            reads=len(before_wake),
            samples=replaced[:10],
        )
        if failure is not None or not pods:
            stale.expect_checks()
            raise InconclusiveSmoke(f"the wake's pod watch failed or saw no new pod uid: {failure}")
        first_uid, first = next(iter(pods.items()))
        stale.check(
            "wake_pod_names_the_worker_only",
            first["restore_source_node"] == drain.node_name and not first["restore_storage_uri"],
            "the wake's first pod doesn't carry the worker as its restore source with no storage URI",
            uid=first_uid,
            restore_source_node=first["restore_source_node"],
            restore_storage_uri=first["restore_storage_uri"],
        )
        test.sandbox.wake()

        stale.expect_checks()
