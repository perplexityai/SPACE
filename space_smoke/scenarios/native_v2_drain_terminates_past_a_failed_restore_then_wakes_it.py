"""After a v2 drain terminates the worker a restore failed on, a wake restores the sandbox from the remote copy elsewhere."""

import space_smoke as smoke
from space_smoke.runtime import InconclusiveSmoke
from space_smoke.drain_v2_stale_state import AFTER_FAILED_RESTORE_ROW, TERMINATE_DECISION_SECONDS

PATH = "/tmp/space-smoke-v2-failed-restore-wake.txt"
# The node-side remnant cleanup switch's value that turns it on: the drain
# can only finish once the remnant's row is gone.
SWITCH_ON = "true"


# With abandoned-restore retirement off, its documented default,
# reverting a failed restore leaves the sandbox placed on the worker it
# failed on, its placement clock kept, so a later wake picks no remote source
# and depends on the worker's leftover `restoring` row. A restore is failed
# for real on a worker under a fake instance (`failed_restore_remnant`), the
# precondition read, and the worker drained, with the node-side remnant
# cleanup on, through its terminate and the deletion of its node row. The
# sandbox's control-plane row is then judged against
# `AFTER_FAILED_RESTORE_ROW`, the fix's target, and a real wake must restore
# it from the remote copy on the other worker, with the guest file intact.
@smoke.scenario(
    "native.v2_drain_terminates_past_a_failed_restore_then_wakes_it",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=95,
    tier="manual",
    manual_reason="cuts a worker's object store mid-restore and terminates it, too invasive for the per-merge set",
)
def v2_drain_terminates_past_a_failed_restore_then_wakes_it(test: smoke.CommandSandboxFixture) -> None:
    """A restore of a resident fails on a worker under a fake instance,
    leaving it placed there with the worker's `restoring` row. A v2 drain
    of the worker terminates it and deletes its node row; the sandbox's row
    then reads as `AFTER_FAILED_RESTORE_ROW` says, and a wake lands it on the
    other worker, restored from the remote copy, with its file."""

    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True), stale.cleanup_switch(SWITCH_ON):
        with test.phase("retirement off, as Kind runs it"):
            stale.expect_retirement(False)

        with test.phase("a restore failed on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            test.sandbox.suspend()
            remnant = stale.failed_restore_remnant(resident)
            sandbox_id = remnant["sandbox_id"]
            reverted = stale.wait_for_revert(remnant)
            if reverted is None:
                raise InconclusiveSmoke(
                    "the control plane never reverted the failed restore with the path cut "
                    "(failed_restore_revert): the shape this run needs wasn't produced"
                )
            stale.remnant_precondition(remnant, reverted=True)

        with test.phase("drain the worker through its terminate and the deletion of its node row"):
            drain.drain()
            drain.release_other_worker()
            remnant["uploads"].release()
            drain.expect_drained(timeout=300)
            decision = stale.terminate_decision(timeout=TERMINATE_DECISION_SECONDS)
            stale.expect_terminated(decision, failure="the terminate never dispatched past the failed restore")
            stale.finish(decision)

        with test.phase("the sandbox's row, then a wake from the remote copy elsewhere"):
            row = stale.seed.control_row(sandbox_id)
            test.record("row_after_node_gone", {"row": row, "wanted": AFTER_FAILED_RESTORE_ROW})
            for field, wanted in AFTER_FAILED_RESTORE_ROW.items():
                stale.check(
                    f"row_{field}_after_node_gone",
                    row[field] == wanted,
                    f"the sandbox's {field} is not what a wake from the remote copy needs",
                    observed=row[field],
                    wanted=wanted,
                )
            stale.expect_wake_lands_elsewhere(resident, PATH)
            test.sandbox.wake()

        stale.expect_checks()
