"""With the node cleanup switch on, a v2 drain finishes and terminates a worker that kept a failed restore's remnant."""

import space_smoke as smoke

PATH = "/tmp/space-smoke-v2-remnant-cleaned.txt"
# The switch's value that turns the cleanup on.
SWITCH_ON = "true"


# `native.v2_drain_holds_a_failed_restore_remnant` with the node-side
# remnant cleanup switch on, scoped to the worker sandbox-manager DaemonSet
# for this run before anything is seeded (its rollout restarts
# sandbox-manager), and retirement off, as Kind runs it: the drain finishes
# with the remnant's row gone, its terminate is dispatched, and the drain
# deletes the node's row. It stops a worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_cleans_a_failed_restore_remnant",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="rolls sandbox-manager and terminates a Kind worker, too invasive for the per-merge set",
)
def v2_drain_cleans_a_failed_restore_remnant(test: smoke.CommandSandboxFixture) -> None:
    """With the remnant cleanup switch on, a worker under a fake instance
    keeps a failed restore's row `restoring`. A v2 drain reaches `drained`
    with the remnant's row gone, its terminate is dispatched and the node's
    row deleted."""

    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True), stale.cleanup_switch(SWITCH_ON):
        with test.phase("retirement off, as Kind runs it"):
            stale.expect_retirement(False)

        with test.phase("a failed restore's remnant on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            test.sandbox.suspend()
            remnant = stale.failed_restore_remnant(resident)
            stale.remnant_precondition(remnant)

        with test.phase("the drain finishes, the remnant cleaned, and terminates the worker"):
            drain.drain()
            drain.release_other_worker()
            remnant["uploads"].release()
            drain.expect_drained(timeout=300)
            left = stale.seed.node_row(drain.node_name, remnant["sandbox_id"])
            test.record("remnant_after_drain", left)
            test.verify(left is None, "the drain finished with the remnant's row still on the worker", node_row=left)
            decision = stale.terminate_decision()
            stale.expect_terminated(decision, failure="the terminate never dispatched past the remnant")
            stale.finish(decision)
            test.sandbox.wake()
