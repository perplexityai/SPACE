"""A v2 drain of a worker holding an unclaimed warm-pool slot waits for the pool to evict it, then drains, and the worker keeps no record of the slot's sandbox."""

from dataclasses import asdict

import space_smoke as smoke


# The gate, its fail-closed reads and its status text are crate tests
# (`node_drain/v2/tests.rs`, `node_drain/v2/warm_pods/tests.rs`). This is the
# round trip on a real worker: the pin puts a ready, unclaimed pool VM on it,
# the drain cordons it, and the controller holds its `DrainNode` call until
# the warm-pool reconciler has evicted that VM. A call made while the VM is
# still there would hand the node a pool member to suspend, which can leave
# a local record of the slot's sandbox behind once its pod is gone; whether
# it does is a race, but the node reporting that sandbox running to the
# drain (`observed_running`) shows the call was made.
@smoke.scenario(
    "native.v2_drain_waits_out_a_warm_slot",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=30,
    tier="manual",
    manual_reason="runs by name until the drain v2 scenarios have a record of consecutive clean runs on Kind",
)
def v2_drain_waits_out_a_warm_slot(test: smoke.CommandSandboxFixture) -> None:
    """A worker holds a real, ready, unclaimed warm-pool VM. A v2 drain, due
    now, reaches `drained` with no operator action, the node never reports
    that VM's sandbox running to the drain, and the worker's sandbox-manager
    keeps no record of it."""

    drain = test.drain_v2

    with drain.v2_controller():
        with test.phase("pin a worker and put an unclaimed warm-pool VM on it"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()

        shape = smoke.KindWarmPoolConfig(vcpu=2, memory_mib=1024)
        with drain.readiness_warm_slot(shape) as (_, candidate):
            test.record("warm_slot", asdict(candidate))
            drain.release_other_worker()

            with test.phase("drain the worker with engine v2, due now"):
                drain.drain()

            with test.phase("the drain reaches drained with no operator action"):
                drain.expect_drained()
                status = drain.status()
                test.record("drained_status", status)
                test.verify(
                    candidate.sandbox_id not in status.get("observed_running", []),
                    "the drain called the worker while the unclaimed warm slot still ran there",
                    observed_running=status.get("observed_running"),
                    candidate=asdict(candidate),
                )

            with test.phase("the worker keeps no record of the warm slot's sandbox"):
                states = drain.node_states([candidate.sandbox_id])
                test.verify(
                    states == {candidate.sandbox_id: None},
                    "the drained worker kept a local record of the unclaimed warm slot's sandbox",
                    node_states=states,
                    candidate=asdict(candidate),
                )

            with test.phase("undrain: the drain is cancelled on the node"):
                drain.undrain_and_expect_cancelled()
