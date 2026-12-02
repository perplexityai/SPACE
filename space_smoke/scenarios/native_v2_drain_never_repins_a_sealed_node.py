"""While a v2 drain seals a worker, nothing pins a sandbox to it again, through suspends and a failed restore elsewhere."""

import time

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import (
    HOLD_STALL_BOUND_SECONDS,
    RESTORE_FAILURE_SECONDS,
    TICK_SECONDS,
)

PATH = "/tmp/space-smoke-v2-never-repinned.txt"
# How often the sandbox's row is read, in between and during every step.
SAMPLE_SECONDS = 2
# How long the run waits, with the path cut, for the failed restore on the
# other worker to be reverted before recording that it wasn't.
REVERT_WATCH_SECONDS = 900


# A code read found no control-plane writer that can set a sandbox's pin
# (`target_node_id`) to a draining node unless that node is also its active
# one. This is the runtime check of that claim. A resident suspended on a
# worker W under a v2 drain, which seals W and keeps it draining for the
# whole run, is woken onto the other worker O, then: (1) suspended on O;
# (2) woken on O with its restore failed for real (deleted on O first, so
# the restore is cross-node, then the restore watch cuts O's object-store
# path at artifact staging); (3) left for the revert of that failure. After
# each step, and at every read of the sandbox's row in between (every
# `SAMPLE_SECONDS`), neither its pin nor its active node may name W. A
# further suspend and resume cycle on O is not run. The drain is undrained
# at the end, by cleanup.
@smoke.scenario(
    "native.v2_drain_never_repins_a_sealed_node",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=60,
    tier="manual",
    manual_reason="holds a drain through a failed restore on the other worker, too slow for the per-merge set",
)
def v2_drain_never_repins_a_sealed_node(test: smoke.CommandSandboxFixture) -> None:
    """A resident of a worker sealed by a v2 drain is woken onto the other
    worker, suspended there, woken there with its restore failed, and left
    for the revert. At every read of its row, before, during and after each
    step, neither its pin nor its active node names the sealed worker."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed
    control = stale.control

    with drain.v2_controller(stall_bound=HOLD_STALL_BOUND_SECONDS):
        with test.phase("a resident suspended on W; W sealed by a v2 drain, draining throughout"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            sandbox_id = drain.bare_id(resident.sandbox_id)
            resident.suspend()
            drain.expect_durable(sandbox_id, timeout=300)
            test.sandbox.suspend()
            drain.drain()
            drain.wait_for_reported()
            other = drain.companion()
            sealed = drain.node_id

        def read() -> dict[str, object]:
            row = seed.control_row(sandbox_id)
            return {
                "lifecycle": row["lifecycle"],
                "target_node_id": row["target_node_id"],
                "active_node_id": row["active_node_id"],
                "names_sealed": sealed in (row["target_node_id"], row["active_node_id"]),
                "drain_phase": drain.drain_phase(),
            }

        steps: dict[str, dict[str, object]] = {}

        def after(step: str) -> None:
            steps[step] = read()
            stale.check(
                f"{step}_does_not_name_the_sealed_node",
                not steps[step]["names_sealed"],
                f"after {step}, the sandbox's pin or active node names the sealed worker",
                row=steps[step],
            )

        with stale.sampled(read, every=SAMPLE_SECONDS, label="row_samples") as samples:
            with test.phase("the resident woken onto O"):
                drain.release_other_worker()
                resident.wake()
                drain.expect_back_elsewhere(sandbox_id, "started")
                drain.expect_file(resident, PATH)
                after("woken_on_other")

            with test.phase("1: suspended on O"):
                resident.suspend()
                after("suspended_on_other")

            with test.phase("2: a wake on O whose restore fails"):
                stale.forget_on_node(sandbox_id, other.node_name)
                cut = stale.defer_unblock(other.node_name, "object-store")
                control.block_node_traffic_when_restoring(
                    other.node_name, "object-store", sandbox_id, phase="artifact_staging"
                )
                reply = resident.lifecycle_answer("wake")
                test.record("failing_wake", {"status": reply.status, "body": reply.body})
                started = time.monotonic()
                while True:
                    row = seed.node_row(other.node_name, sandbox_id)
                    if row is not None and row["state"] == "restoring" and (row["failure_reason"] or "").strip():
                        break
                    if time.monotonic() - started > RESTORE_FAILURE_SECONDS:
                        test.record("failing_wake_never_failed", {"node_row": row})
                        break
                    test.wait(TICK_SECONDS)
                test.record("failed_restore_on_other", {"node_row": row, "watch": control.restore_watch(other.node_name, sandbox_id)})
                after("restore_failed_on_other")

            with test.phase("3: the revert of that failure, the path still cut"):
                started = time.monotonic()
                reverted = False
                while time.monotonic() - started < REVERT_WATCH_SECONDS:
                    row = seed.control_row(sandbox_id)
                    if row["lifecycle"] == "suspended" and not row["restore_lease_token"]:
                        reverted = True
                        break
                    test.wait(10)
                test.record("revert", {"reverted": reverted, "after_seconds": round(time.monotonic() - started)})
                after("after_revert_watch")
                cut.release()

        test.record("steps", steps)
        test.record("step_4", "not run: a further suspend and resume cycle on O")
        violations = [sample for sample in samples if sample.get("names_sealed")]
        stale.check(
            "never_names_the_sealed_node",
            not violations,
            "a read of the sandbox's row named the sealed worker as its pin or active node",
            violations=violations[:20],
            reads=len(samples),
        )
        stale.expect_checks()
