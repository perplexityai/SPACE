"""A paused VM outlives the control plane's record of its execution."""

import space_smoke as smoke


@smoke.scenario(
    "native.v2_drain_hands_off_a_retired_suspend",
    api_surfaces=("native",),
    backends=("kind",),
    substrates=("kubernetes",),
    timeout_minutes=60,
    cleanup_timeout_seconds=1800,
    tier="manual",
    manual_reason="Rolls worker sandbox-manager and retires a test execution behind its paused VM.",
)
def v2_drain_hands_off_a_retired_suspend(test: smoke.CommandSandboxFixture) -> None:
    """Drain a paused VM behind stale placement, remove its local copy and restore disk and memory elsewhere."""
    drain = test.drain_v2
    path = "/tmp/suspend-handoff"
    with drain.v2_controller(aws=True):
        drain.pin_to_resident_worker(away_from_fixture=True)
        drain.give_fake_instance()
        with drain.paused_capture_retention() as (_, evacuate):
            with test.phase("leave the VM paused behind a historical unranked capture"):
                resident = drain.create_resident()
                subject = resident.sandbox_id
                drain.write_file(resident, path)
                digest = drain.fill_memory(resident, mib=64)
                active = drain.create_resident()
                drain.write_file(active, path)
                active_digest = drain.fill_memory(active, mib=32)
                drain.pause_all([resident, active])
                pods = [drain.resident_pod(vm.sandbox_id) for vm in (resident, active)]
                drain.release_other_worker()
                legacy = drain.retire_paused_resident(subject)
                drain.lag_paused_projection(active.sandbox_id)

            with evacuate():
                with test.phase("complete disposal without operator repair"):
                    drain.expect_new_capture(subject, besides=[legacy])
                    drain.expect_drained()
                    drain.expect_suspended_unplaced(active.sandbox_id)
                    test.verify(drain.node_state(active.sandbox_id) is None, "active copy still present")
                    for pod in pods:
                        drain.expect_retired_pod_gone(pod)
                    state = drain.node_state(subject)
                    test.verify(state is None, "drained worker retained the suspended copy", state=state)
                def recover() -> None:
                    drain.wake_elsewhere(resident)
                    drain.expect_file(resident, path)
                    drain.expect_memory(resident, digest)
                    drain.wake_elsewhere(active)
                    drain.expect_file(active, path)
                    drain.expect_memory(active, active_digest)

                with test.phase("terminate the worker and restore both captures while it is gone"):
                    drain.terminate(after_row_deleted=recover)
