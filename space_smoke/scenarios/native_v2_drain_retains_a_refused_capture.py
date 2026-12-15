"""A refused drain capture survives repeated passes and its VM remains wakeable."""

import space_smoke as smoke
from space_smoke.drain_v2 import NODE_SUSPEND_SECONDS, VIEW_REPORTED_FIELD, WAIT_EXTERNAL


@smoke.scenario(
    "native.v2_drain_retains_a_refused_capture",
    api_surfaces=("native",),
    backends=("kind",),
    substrates=("kubernetes",),
    # Keep 30 minutes for the body. A deferred cleanup can still need the
    # cancel and preview, fault removal, rollout, pod settling and env checks.
    timeout_minutes=60,
    cleanup_timeout_seconds=1800,
    tier="manual",
    manual_reason="Requires a serial Kind bench: rolls worker sandbox-manager and injects an execution history fault.",
)
def v2_drain_retains_a_refused_capture(test: smoke.CommandSandboxFixture) -> None:
    """Retain one superseded capture, then drain a fresh authorized suspend and wake elsewhere."""
    drain = test.drain_v2
    with drain.v2_controller():
        drain.pin_to_resident_worker(away_from_fixture=True)
        drain.give_fake_instance()
        with drain.paused_capture_retention() as (refusal_drain, recovery_drain):
            with test.phase("pause a resident with unique guest memory"):
                resident = drain.create_resident()
                subject = resident.sandbox_id
                bare = drain.bare_id(subject)
                digest = drain.fill_memory(resident, mib=64)
                drain.pause_all([resident])
                drain.release_other_worker()

            with refusal_drain(subject):
                with test.phase("two drain passes retain the same refused capture and paused runtime"):
                    last = None
                    captures: list[str] = []
                    for _ in range(2):
                        report = drain.wait_for_report(
                            lambda view: drain.reported(view)
                            and view.get(VIEW_REPORTED_FIELD) != last
                            and drain.pending_waits(view).get(bare) == WAIT_EXTERNAL,
                            "the drain never held the refused capture",
                            timeout=NODE_SUSPEND_SECONDS,
                        )
                        last = report[VIEW_REPORTED_FIELD]
                        drain.expect_node_lifecycles({subject: "paused"})
                        capture = drain.published_suspend(subject)
                        test.verify(
                            capture.registration_superseded,
                            "the published capture lacks a typed refusal for the resident execution",
                            artifact=capture.artifact_id,
                            generation=capture.execution_generation,
                        )
                        captures.append(capture.artifact_id)
                    test.verify(captures[0] == captures[1], "the drain recaptured the VM", captures=captures)
                    test.verify(not drain.ready_snapshots(subject), "the refused capture registered as ready")

            # Removing the synthetic conflict restores the original authority.
            # This is an ordinary fresh suspend, not retirement of the refused bytes.
            with test.phase("verify memory on the original VM and take a new authorized capture"):
                resident.wake()
                drain.expect_memory(resident, digest)
                resident.suspend()
                ready = drain.expect_new_capture(subject, besides=captures)
            with recovery_drain():
                with test.phase("drain the ready capture and verify its memory on the other worker"):
                    drain.expect_listed_evacuated(subject, ready.artifact_id)
                    drain.expect_evacuated(drain.expect_drained(), [subject])
                    drain.wake_elsewhere(resident)
                    drain.expect_memory(resident, digest)
