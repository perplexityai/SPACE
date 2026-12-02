"""A v2 drain holds a worker whose failed upload left a sandbox's only copy there, and finishes once the upload can land."""

import time

import space_smoke as smoke
from space_smoke.drain_v2 import UPLOAD_RETRY_SECONDS
from space_smoke.drain_v2_stale_state import HOLD_STALL_BOUND_SECONDS, TERMINATE_DECISION_SECONDS
from space_smoke.runtime import InvariantViolation

PATH = "/tmp/space-smoke-v2-natural-only-copy.txt"


# The natural only copy, with no seed (`StaleState.natural_only_copy`): a
# resident's suspend on a worker under a fake instance runs with the
# worker's object store already cut, so its own upload fails and the
# worker's capture is the only copy. A v2 drain of the worker must hold it:
# across several ticks and two `:terminate`s nothing fences it, and the
# stored report names the sandbox pending with a reason. Once the path is
# back, the drain must finish on its own: `drained`, the terminate
# dispatched only with a ready, live row of the capture the node reported,
# the node's row deleted, the sandbox's row then read as
# `PIN_AFTER_NODE_GONE` says, and a real wake landing it on the other worker
# with its file. It stops a worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_holds_a_natural_only_copy_until_its_upload_lands",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="cuts a worker's object store and terminates it, too invasive for the per-merge set",
)
def v2_drain_holds_a_natural_only_copy_until_its_upload_lands(test: smoke.CommandSandboxFixture) -> None:
    """A suspend with the object store cut leaves a worker under a fake
    instance holding a sandbox's only copy. A v2 drain holds the worker for
    it, fencing nothing across ticks and two `:terminate`s. Once the path is
    back, the drain finishes, the worker is terminated with a ready, live
    row of the capture, and a wake lands the sandbox on the other worker
    with its file."""

    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS):
        with test.phase("a natural only copy on a worker under a fake instance, its uploads cut"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            sandbox_id = drain.bare_id(resident.sandbox_id)
            uploads = drain.block("object-store")
            capture, shape = stale.natural_only_copy(sandbox_id)
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("the drain holds the worker for it, fencing nothing"):
            drain.drain()
            drain.wait_for_reported()
            stale.expect_holds(sandbox_id, artifact_id=None, listed="pending", shape=shape)

        with test.phase("the path back: the drain finishes on its own"):
            uploads.release()
            try:
                drain.expect_drained(timeout=UPLOAD_RETRY_SECONDS)
                finished = True
            except InvariantViolation as violation:
                finished = False
                test.record("not_drained", {"error": str(violation)[:600], "pending": drain.stored_report().get("pending")})
            stale.check("finishes_once_the_upload_can_land", finished,
                        "with the path back, the drain never reached drained")

        if finished:
            with test.phase("the terminate, with a ready, live row of the capture"):
                before = stale.row_before_terminate([sandbox_id])
                decision = stale.terminate_decision(timeout=TERMINATE_DECISION_SECONDS)
                ready = stale.live_copies(sandbox_id)
                test.record("ready_at_decision", {"at": time.time(), "capture": capture, "ready": ready})
                stale.expect_terminated(decision, failure="the terminate never dispatched once the upload landed")
                test.verify(
                    ready.get(capture, 0) > 0,
                    "the terminate was dispatched without a ready, live row of the worker's capture",
                    capture=capture,
                    ready=ready,
                )
                stale.finish(decision)
                stale.expect_rows_after_node_gone(before)

            with test.phase("the sandbox, not woken until the node's row is gone, wakes elsewhere with its file"):
                stale.expect_wake_lands_elsewhere(resident, PATH)
        test.sandbox.wake()

        stale.expect_checks()
