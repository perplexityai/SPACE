"""A later unregistered idle capture must not strand the original carrier."""

import time

import space_smoke as smoke


@smoke.scenario(
    "local.ecw_reconnect_after_suspend_rollback",
    sandbox=smoke.SandboxConfig(timeout=120),
    test_hooks="sandbox-manager per-sandbox suspend handoff fault",
)
def ecw_reconnect_after_suspend_rollback(test: smoke.KindEcw) -> None:
    """Lose an acknowledgement, resume, then fail before registering a new capture.
    Only resuming the same guest can return the second cycle's memory and disk bytes.
    """
    control = test.suspend_handoff
    sid = test.sandbox.sandbox_id
    pod = control.sandbox_pod_placement(sid)
    test.verify(pod is not None and bool(pod.pod_uid), "missing initial execution pod")
    assert pod is not None
    previous = None
    for stage in ("after", "before"):
        marker = f"{sid}-{stage}"
        with test.phase(f"fail idle suspend {stage} backup registration"):
            written = test.run_command_when_ready(
                f"printf %s {marker} > /tmp/rollback-marker && "
                f"printf %s {marker} > /dev/shm/rollback-marker"
            )
            test.expect_command(written, stdout="")
            with test.fail_idle_handoff(pod, stage):
                test.sandbox.set_timeout(5)
                deadline = time.monotonic() + 150
                while control.sandbox_manager_lifecycle(pod.node_name, sid) != "paused":
                    test.verify(time.monotonic() < deadline, "worker did not roll back to paused")
                    test.wait(1)
                capture = control.suspend_pin(pod.node_name, sid)
                test.verify(capture != previous, "worker reused the prior capture")
                test.verify(control.sandbox_lifecycle(sid) == "started", "carrier was retired")
                test.retention.wait_for_ready_fulls(1)
                backups = test.retention.ready_full_snapshots()
                test.verify(control.snapshot_states(sid) == ["ready"], "expected one ready backup only")
                test.verify(
                    len(backups) == 1 and backups[0].artifact_id == (previous or capture),
                    "the first capture must remain the only catalog backup",
                )
                previous = capture
                test.record(f"{stage}_capture", previous)

        with test.phase(f"resume original VM after {stage}-registration failure"):
            test.reconnect_by_id(timeout=120)
            test.verify(control.sandbox_pod_placement(sid) == pod, "reconnect replaced the carrier")
            observed = test.run_command_when_ready("cat /tmp/rollback-marker /dev/shm/rollback-marker")
            test.expect_command(observed, stdout=marker * 2)
