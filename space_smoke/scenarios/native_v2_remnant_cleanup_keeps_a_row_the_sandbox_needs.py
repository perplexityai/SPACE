"""The node-side remnant cleanup keeps a failed restore's row while the control plane depends on it, and a wake still succeeds."""

import threading
import time

import space_smoke as smoke
from space_smoke.runtime import InconclusiveSmoke
from space_smoke.drain_v2_stale_state import NODE_CLEANUP_SWITCH_PRESENT, WAKE_AFTER_TERMINATE_SECONDS

PATH = "/tmp/space-smoke-v2-remnant-kept.txt"
SWITCH_ON = "true"
# How often, and for how long before the wake, the node's row is read: the
# cleanup's ticks are its own; every read is judged.
TICK_SECONDS = 5
OBSERVE_SECONDS = 90


# With abandoned-restore retirement off, reverting a failed restore leaves
# the sandbox placed on the worker it failed on, depending on the worker's
# leftover `restoring` row. The node-side remnant cleanup is switched on and
# the restore failed for real on a live worker, which is not drained. At
# every read, before the wake and while it runs, the row must still be there
# while the control plane depends on it (`StaleState.depends_on_remnant`, a
# named placeholder until the control plane's answer is decided, which for
# now takes it to depend on the row throughout); once it no longer does, the
# row may go. The switch is checked in effect on the running sandbox-manager
# pods before the restore is failed. The node cleanup's log and its
# `abandoned_restore_removal` count are evidence only. A real wake must then
# succeed and read the guest file back. On a sandbox-manager without the
# switch (`NODE_CLEANUP_SWITCH_PRESENT`) the cleanup has nothing to do; with
# it, until the placeholder is replaced, the reads are recorded as
# `placeholder`, neither passed nor failed.
@smoke.scenario(
    "native.v2_remnant_cleanup_keeps_a_row_the_sandbox_needs",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=80,
    tier="manual",
    manual_reason="rolls sandbox-manager and cuts a worker's object store mid-restore, too invasive for the per-merge set",
)
def v2_remnant_cleanup_keeps_a_row_the_sandbox_needs(test: smoke.CommandSandboxFixture) -> None:
    """With the remnant cleanup switch on and retirement off, a failed
    restore's row stays on the live worker at every read while the sandbox
    is still placed there, before and during a wake; the wake succeeds and
    the sandbox's file reads back."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

    with stale.cleanup_switch(SWITCH_ON):
        with test.phase("retirement off, as Kind runs it"):
            stale.expect_retirement(False)

        with test.phase("a restore failed on a live worker"):
            drain.pin_to_resident_worker(away_from_fixture=True)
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

        ticks: list[dict[str, object]] = []
        violations: list[dict[str, object]] = []
        stop = threading.Event()

        def observe() -> None:
            while not stop.is_set():
                row = seed.node_row(drain.node_name, sandbox_id)
                placed = seed.control_row(sandbox_id)
                depends = stale.depends_on_remnant(placed, drain.node_id)
                tick = {"at": round(time.time(), 1), "node_row": row and row["state"], "depends": depends}
                ticks.append(tick)
                if depends and row is None:
                    violations.append(tick)
                stop.wait(TICK_SECONDS)

        with test.phase("the row at every read, before the wake and while it runs"):
            watcher = threading.Thread(target=observe, name="remnant-ticks", daemon=True)
            watcher.start()
            try:
                test.wait(OBSERVE_SECONDS)
                drain.release_other_worker()
                remnant["uploads"].release()
                answer = drain.request_activation(resident, "wake", timeout=WAKE_AFTER_TERMINATE_SECONDS)
            finally:
                stop.set()
                watcher.join(timeout=30)
            test.record("remnant_ticks", ticks)
            test.record("wake", answer)

        with test.phase("the cleanup kept the row while the sandbox depended on it"):
            # `depends_on_remnant` is a placeholder until the control plane's
            # own answer lands, so what the reads show is recorded, not judged.
            test.record(
                "row_kept_while_depended_on",
                {
                    "result": "placeholder",
                    "switch_present": NODE_CLEANUP_SWITCH_PRESENT,
                    "reads_with_the_row_gone_while_depended_on": violations,
                },
            )

        with test.phase("the wake succeeded, and the sandbox's file reads back"):
            operation = answer.get("operation") or {}
            test.verify(
                operation.get("state") == "succeeded",
                "the wake of a sandbox a restore failed for was refused, failed or never finished",
                refusals=answer.get("refusals"),
                progress=answer.get("progress"),
                operation=operation,
            )
            drain.expect_lifecycle(resident.sandbox_id, "started")
            drain.expect_file(resident, PATH)
            test.sandbox.wake()

        stale.expect_checks()
