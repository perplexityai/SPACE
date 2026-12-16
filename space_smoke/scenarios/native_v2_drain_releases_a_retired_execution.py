"""Retire a paused execution without inventing a backup for its rejected bytes."""

import space_smoke as smoke


@smoke.scenario(
    "native.v2_drain_releases_a_retired_execution",
    api_surfaces=("native",),
    backends=("kind",),
    substrates=("kubernetes",),
    timeout_minutes=60,
    cleanup_timeout_seconds=1800,
    tier="manual",
    manual_reason="Requires an isolated Kind bench: injects activation rollback and rolls sandbox-manager.",
)
def v2_drain_releases_a_retired_execution(test: smoke.CommandSandboxFixture) -> None:
    """A created sandbox survives cleanup of its only, retired generation."""
    drain = test.drain_v2
    with drain.v2_controller(aws=True):
        drain.pin_to_resident_worker(away_from_fixture=True)
        drain.give_fake_instance()
        with drain.paused_capture_retention(retire=True) as (refusal, recovery):
            with test.phase("pause a live first execution and retain a registered control backup"):
                resident = drain.create_resident()
                subject = resident.sandbox_id
                control = drain.create_resident()
                drain.write_file(control, "/tmp/before-retirement")
                digest = drain.fill_memory(control, mib=32)
                control.suspend()
                drain.expect_suspended_unplaced(control.sandbox_id)
                registered = drain.ready_snapshots(control.sandbox_id)
                test.verify(bool(registered), "no registered control backup")
                drain.pause_all([resident])
                pod = drain.resident_pod(subject)
                drain.release_other_worker()
            with refusal(subject), test.phase("observe an unregistered capture on a living retired VM"):
                drain.expect_retired_runtime(subject, released=False)
                before = drain.pins(resident)
                row, executions = before
                test.verify(
                    row.lifecycle == "created" and row.active_node_id is None and row.target_node_id == drain.node_id
                    and len(executions) == 1 and executions[0].generation == 1
                    and not executions[0].active and executions[0].state == "replaced",
                    "the intended rollback shape was not present",
                )
            with recovery(), test.phase("release the obsolete runtime across a worker restart"):
                drain.expect_retired_runtime(subject, released=True)
                drain.expect_drained(timeout=120)
                drain.expect_retired_pod_gone(pod)
                test.verify(drain.pins(resident) == before, "cleanup changed logical ownership")
                test.verify(drain.ready_snapshots(control.sandbox_id) == registered, "control backup changed")
                drain.wake_elsewhere(control)
                drain.expect_file(control, "/tmp/before-retirement")
                drain.expect_memory(control, digest)

                def after_dispatch() -> None:
                    # Only the completed rollback can cover this still-present
                    # target. The independent node-row guard still sees it.
                    test.verify(drain.pins(resident) == before, "fencing rewrote the Created target")
                    status = drain.status()
                    report = drain.stored_report()
                    test.verify(
                        status.get("terminate_attempt") == 1 and report.get("terminate_attempt") == 1
                        and all(report.get(key) == [] for key in ("pending", "blocked", "evacuated", "unrecorded")),
                        "dispatch needs this attempt's empty report", status=status,
                    )
                    test.record("retired_target_at_dispatch", {
                        "generation": executions[0].generation, "target": row.target_node_id,
                        "attempt": status["terminate_attempt"], "fenced_instance": status["terminate_instance"],
                    })

                def after_row_retained() -> None:
                    test.verify(drain.pins(resident) == before, "termination rewrote the Created target")
                    drain.wake_elsewhere(resident)
                    test.verify(any(e.active and e.generation > 1 for e in drain.pins(resident)[1]),
                                "wake reused the retired generation")

                with test.phase("fence the empty worker with its exact retired target still present"):
                    drain.terminate(after_dispatch=after_dispatch, after_row_retained=after_row_retained)
            with test.phase("run a newer execution and round-trip its own data"):
                drain.expect_single_vm(subject, "started")
                test.verify(any(e.active and e.generation > 1 for e in drain.pins(resident)[1]),
                            "wake did not mint a new execution")
                drain.write_file(resident, "/tmp/next")
                resident.suspend()
                resident.wake()
                drain.expect_file(resident, "/tmp/next")
