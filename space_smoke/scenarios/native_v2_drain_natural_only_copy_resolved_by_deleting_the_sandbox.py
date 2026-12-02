"""A v2 drain held on a natural only copy, its own upload failing, is resolved by deleting the sandbox."""

import time
from typing import Any

import space_smoke as smoke
from space_smoke.drain_v2 import STATUS_GENERATION_FIELD, TICK_SECONDS
from space_smoke.drain_v2_stale_state import HOLD_STALL_BOUND_SECONDS
from space_smoke.runtime import InvariantViolation

PATH = "/tmp/space-smoke-v2-deleted-only-copy.txt"
# How often a refused delete is asked again, and for how long.
DELETE_RETRY_SECONDS = 10
DELETE_DEADLINE_SECONDS = 900
# How long one delete operation may take to end: the executor's retries of
# a deferred node-local delete (about 300 s measured on Kind), with margin.
DELETE_OPERATION_SECONDS = 600
# A delete refused while the sandbox's suspend snapshot upload is in
# flight: its `terminal_error_code`, which other conflicts share, and its
# canonical `terminal_error.message`, which the API's own tests pin and
# which only this refusal carries.
UPLOAD_IN_FLIGHT_REFUSAL = "conflict"
UPLOAD_IN_FLIGHT_MESSAGE = (
    "sandbox has a suspend-snapshot upload in flight; retry the DELETE after the snapshot finalizes"
)
# How long the node's own cleanup of the deleted sandbox is watched for: the
# product's cluster-deleted quiescence (600 s), a sync and the retry slack,
# with margin.
NODE_CLEANUP_WATCH_SECONDS = 1200
# Where a worker keeps a sandbox's cache, its capture included.
SANDBOX_CACHE_DIR = "/space/cache/firecracker/sandboxes"
_TERMINAL = ("succeeded", "failed", "canceled", "expired")


# The natural only copy, with no seed: a resident's suspend on a worker under
# a fake instance runs with the worker's object store already cut, so its own
# upload fails, the worker keeps the capture pinned and the control plane's
# row stays on the worker with no remote copy anywhere
# (`StaleState.natural_only_copy`). A v2 drain holds the worker for it; an
# admin force-delete of the sandbox, the fault kept, resolves it. Recorded
# against the delete call's time: each refusal of the delete beside the
# sandbox's snapshot attempts, the control plane's row (none, or a
# tombstone), the node's own cleanup while sealed and draining beside its
# upload jobs, the drain finishing, its terminate, and a wake answering not
# found. A delete refused with `UPLOAD_IN_FLIGHT_REFUSAL` and
# `UPLOAD_IN_FLIGHT_MESSAGE` counts as the in-flight-upload blocker
# exercised only if the same `creating` snapshot row, by id, was open both
# before the call and once it ended; otherwise that refusal is recorded
# inconclusive, and with none the blocker is recorded unexercised. Any other HTTP answer or terminal error ends the deletes and
# fails the run. Whether an upload was in flight during the node's cleanup
# is a diagnostic, recorded and not judged. Each check is judged on its
# own. The node's cluster-deleted quiescence is whatever the bench runs. It
# stops a worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_natural_only_copy_resolved_by_deleting_the_sandbox",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=75,
    tier="manual",
    manual_reason="cuts a worker's object store, deletes a sandbox under its drain and terminates it",
)
def v2_drain_natural_only_copy_resolved_by_deleting_the_sandbox(test: smoke.CommandSandboxFixture) -> None:
    """A suspend with the object store cut leaves a worker under a fake
    instance holding the only copy; a v2 drain holds the worker on it. An
    admin force-delete of the sandbox, the fault kept, succeeds, the control
    plane's row goes, the node removes its row and the cache while still
    sealed and draining, the drain finishes and the worker is terminated,
    and a wake answers not found. Each step is timed against the delete
    call; a refusal counts as the in-flight-upload blocker only while the
    same snapshot attempt is open, and any other answer fails the run."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed
    control = stale.control

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS):
        with test.phase("a natural only copy on a worker under a fake instance, its uploads cut"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            sandbox_id = drain.bare_id(resident.sandbox_id)
            drain.block("object-store")
            _, shape = stale.natural_only_copy(sandbox_id)
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("the drain holds the worker, naming the sandbox"):
            drain.drain()
            drain.wait_for_reported()
            generation = drain.generation
            stale.expect_holds(
                sandbox_id, artifact_id=None, listed="pending", shape=shape,
                watch_seconds=3 * TICK_SECONDS, attempts=0,
            )
            test.record("pending_before_delete", drain.stored_report().get("pending"))

        def creating_now() -> list[str]:
            """The row ids of the sandbox's snapshot attempts still `creating`."""

            if sandbox_id not in drain.placements([sandbox_id]):
                return []
            return sorted(
                str(src["id"]) for src in seed.snapshot_sources(sandbox_id) if src["state"] == "creating"
            )

        with test.phase("an admin force-delete of the sandbox, the upload fault kept"):
            started = time.monotonic()
            attempts: list[dict[str, Any]] = []
            deleted = False
            unexpected: dict[str, Any] | None = None
            while not deleted and unexpected is None and time.monotonic() - started < DELETE_DEADLINE_SECONDS:
                creating_before = creating_now()
                answer = control.admin_force_delete_answer(sandbox_id)
                attempt: dict[str, Any] = {
                    "at": round(time.monotonic() - started, 1), "status": answer.status, "body": answer.body,
                    "creating_before": creating_before,
                }
                attempts.append(attempt)
                operation_id = answer.body.get("operation_id") if answer.status in (200, 202) else None
                if not operation_id:
                    unexpected = attempt
                    attempt["judged"] = "unexpected answer"
                    break
                deadline = time.monotonic() + DELETE_OPERATION_SECONDS
                operation = dict(control.admin_operation(str(operation_id)))
                while operation.get("state") not in _TERMINAL and time.monotonic() < deadline:
                    test.wait(2)
                    operation = dict(control.admin_operation(str(operation_id)))
                attempt["operation"] = {
                    key: operation.get(key)
                    for key in ("state", "terminal_error_code", "terminal_error", "progress_message")
                }
                attempt["ended_at"] = round(time.monotonic() - started, 1)
                state, code = operation.get("state"), operation.get("terminal_error_code")
                if state == "succeeded":
                    deleted = True
                    attempt["judged"] = "deleted"
                elif (
                    state == "failed" and code == UPLOAD_IN_FLIGHT_REFUSAL
                    and (operation.get("terminal_error") or {}).get("message") == UPLOAD_IN_FLIGHT_MESSAGE
                ):
                    attempt["creating_after"] = creating_now()
                    same = sorted(set(creating_before) & set(attempt["creating_after"]))
                    attempt["judged"] = (
                        "refused while the same creating attempt was open" if same
                        else "refused, no creating attempt open across it: inconclusive"
                    )
                    test.wait(DELETE_RETRY_SECONDS)
                else:
                    unexpected = attempt
                    attempt["judged"] = (
                        f"operation still {state} after {DELETE_OPERATION_SECONDS} s"
                        if state not in _TERMINAL else "unexpected terminal error"
                    )
            test.record("delete_attempts", attempts)
            exercised = [a for a in attempts if a.get("judged") == "refused while the same creating attempt was open"]
            test.record(
                "delete_refusals",
                {
                    "refusals": sum(1 for a in attempts if str(a.get("judged", "")).startswith("refused")),
                    "exact_refusals_while_creating": len(exercised),
                    "succeeded_at": attempts[-1].get("ended_at") if deleted else None,
                    "upload_in_flight_blocker": "exercised" if exercised else "unexercised",
                },
            )
            stale.check(
                "delete_answers_as_documented",
                unexpected is None,
                "a force-delete answered an unexpected HTTP status or terminal error, or never ended",
                attempt=unexpected,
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
            watched = time.monotonic()
            while time.monotonic() - watched < NODE_CLEANUP_WATCH_SECONDS:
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
            # A diagnostic: nothing asserts on it.
            cleanup["diagnostic_upload_in_flight_during_cleanup"] = in_flight
            if len(cleanup["samples"]) > 65:
                cleanup["samples"] = cleanup["samples"][:5] + cleanup["samples"][-60:]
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
                "the node's cleanup never ran, or ran with the drain no longer sealed and draining under its generation",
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
