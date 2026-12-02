"""A v2 drain of the worker a restore failed on never terminates it past the sandbox's only usable copy, and a wake lands elsewhere."""

import time
from typing import Any

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import TERMINATE_DECISION_SECONDS
from space_smoke.runtime import InconclusiveSmoke

PATH = "/tmp/space-smoke-v2-failed-restore-wake.txt"
# How long the drain is given, once it is sealed and the path is back, to
# reach `drained` before the run records that it held.
DRAINED_WITHIN_SECONDS = 600
# How often the sandbox's row is read while the drain runs.
SAMPLE_SECONDS = 5


# A restore is failed for real on a worker under a fake instance
# (`failed_restore_remnant`): the worker keeps its `restoring` row with the
# failure, the remote copy stays ready and live. With the path still cut,
# the run waits for the control plane to revert the failed restore
# (`suspended`, no restore lease); where the revert leaves the sandbox's
# pointers is recorded, not judged, since that is undecided. The worker is
# then drained with the path back. Only what is decided is asserted: the
# drain never terminates the worker while the sandbox's only usable copy is
# on it (a terminate is dispatched only with a ready, live remote copy);
# nothing places the sandbox on the worker again once a read showed it off
# (every `SAMPLE_SECONDS` from the drain to the wake); and once the drain
# resolves, an ordinary wake lands the sandbox on the other worker with its
# file. A terminated worker stays absent through that wake, as a replaced
# machine is: its Kind machine stopped and its Kubernetes Node deleted, so
# nothing of it, its leftover rows included, registers its node id again
# (`finish_leaving_the_worker_gone`); it comes back as a same-name
# replacement after. An undrained one is cordoned for the wake. Whether the
# drain terminated or held is recorded as the outcome, with the row's
# active, target, placement and clock after it.
@smoke.scenario(
    "native.v2_drain_terminates_past_a_failed_restore_then_wakes_it",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=95,
    tier="manual",
    manual_reason="cuts a worker's object store mid-restore and terminates it, too invasive for the per-merge set",
)
def v2_drain_terminates_past_a_failed_restore_then_wakes_it(test: smoke.CommandSandboxFixture) -> None:
    """A restore of a resident fails on a worker under a fake instance and
    is reverted. A v2 drain of the worker never terminates it without a
    ready, live remote copy of the sandbox, nothing places the sandbox on
    the worker again, and after the drain, with a terminated worker absent
    or an undrained one cordoned, a wake lands it on the other worker with
    its file. Terminated or held is the recorded outcome."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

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
            stale.remnant_precondition(remnant, reverted=True)

        def read() -> dict[str, Any]:
            row = seed.control_row(sandbox_id)
            return {**row, "names_worker": drain.node_id in (row["active_node_id"], row["target_node_id"])}

        outcome: dict[str, Any] = {}
        come_back = None
        with stale.sampled(read, every=SAMPLE_SECONDS, label="row_samples") as samples:
            with test.phase("the drain, the path back: terminated or held"):
                drain.drain()
                drain.release_other_worker()
                remnant["uploads"].release()
                deadline = time.monotonic() + DRAINED_WITHIN_SECONDS
                while drain.drain_phase() != "drained" and time.monotonic() < deadline:
                    test.wait(SAMPLE_SECONDS)
                decision = stale.terminate_decision(timeout=TERMINATE_DECISION_SECONDS)
                copies = stale.live_copies(sandbox_id)
                test.record("terminate_decision", {
                    "dispatched": decision.dispatched, "phase": decision.phase,
                    "last_error": decision.last_error, "live_copies": copies,
                })
                stale.check(
                    "never_terminated_past_the_only_usable_copy",
                    not decision.dispatched or bool(copies),
                    "the worker was terminated with no ready, live remote copy of the sandbox",
                    live_copies=copies,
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
                                         "placement_changed_at")}
                test.record("outcome", outcome)

            with test.phase("a wake, the worker absent or cordoned, lands elsewhere with its file"):
                try:
                    if come_back is None:
                        drain.cordon()
                    answer = drain.request_activation(resident, "wake", timeout=300)
                    test.record("wake_after_drain", answer)
                    stale.check("wake_succeeds", (answer.get("operation") or {}).get("state") == "succeeded",
                                "the wake after the drain was refused, failed or never finished",
                                operation=answer.get("operation"))
                    drain.expect_back_elsewhere(resident.sandbox_id, "started")
                    drain.expect_file(resident, PATH)
                finally:
                    if come_back is not None:
                        come_back()
        replaced = [
            sample for earlier, sample in zip(samples, samples[1:])
            if sample.get("names_worker") and not earlier.get("names_worker")
        ]
        stale.check("never_placed_on_the_worker_again", not replaced,
                    "a read showed the sandbox placed on the worker again after a read showed it off",
                    samples=replaced[:10])
        test.sandbox.wake()

        stale.expect_checks()
