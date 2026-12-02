"""Whether a restore that may still read a worker's capture can overlap a v2 drain of it with the release check passing."""

import time

import space_smoke as smoke

PATH = "/tmp/space-smoke-v2-interleaving.txt"
# How often the sandbox's restore fields are read, across the whole window.
SAMPLE_SECONDS = 2
# How long each step waits for what it starts to show in the rows.
STEP_SECONDS = 120
# How long the ordinary wake at the end may take.
WAKE_SECONDS = 600


# The release check under test (one transaction, the sandbox's row locked)
# refuses while the row is `restoring`, holds a restore lease or an
# unexpired one, or pins or is active on the worker. A restore reads a
# worker's capture only while the row pins that worker, and a revert doesn't
# move the pin back, so the question is whether the interleaving can be built
# at all, and if so whether any read shows a restore in progress, or able to
# read the worker, while the check would pass. The attempt: (1) a resident
# suspended and pinned to W; (2) a wake admitted, with W's node-manager held
# (SIGSTOP) so the restore stays open, a deterministic hook; (3) a v2 drain of
# W recorded while it is; (4) the other worker released, so placement may
# move toward it; (5) the hold kept; (6) W's capture removed with the
# node-local delete; (7) the restore failed by restarting W's
# sandbox-manager, then node-manager released; (8) an ordinary wake. Every
# `SAMPLE_SECONDS` the row's lifecycle, restore lease, evacuation restore
# target, pin and active node, its active execution's restore dispatch
# fence, W's row of it, and whether the check would refuse are recorded.
# Each step's outcome is recorded whatever it is; the one check is that no
# read shows a restore that may read W while the check would pass. A restore
# reverted before its wake is sent (D3r) is not built: no hook fails a
# restore between the claim and the wake dispatch.
@smoke.scenario(
    "native.v2_restore_interleaving_against_a_sealed_node",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="holds a worker's node-manager mid-restore under a drain, too invasive for the per-merge set",
)
def v2_restore_interleaving_against_a_sealed_node(test: smoke.CommandSandboxFixture) -> None:
    """With a resident's restore held open on its worker, a v2 drain of the
    worker, the other worker released, the capture deleted and the restore
    failed, no read shows a restore that may read the worker while the
    release check would pass; each step's outcome and an ordinary wake are
    recorded."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed
    control = stale.control

    with drain.v2_controller(), stale.eviction_held():
        with test.phase("1: a resident suspended and pinned to W"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            sandbox_id = drain.bare_id(resident.sandbox_id)
            resident.suspend()
            drain.expect_durable(sandbox_id, timeout=300)
            test.sandbox.suspend()
            worker = drain.node_id

        def read() -> dict[str, object]:
            fields = seed.restore_fields(sandbox_id, worker) or {}
            node = seed.node_row(drain.node_name, sandbox_id)
            in_progress = bool(
                fields.get("lifecycle") == "restoring"
                or fields.get("restore_lease_token")
                or (node or {}).get("state") == "restoring"
            )
            return {**fields, "node_row": node and node["state"], "restore_in_progress": in_progress}

        steps: dict[str, object] = {}
        with stale.sampled(read, every=SAMPLE_SECONDS, label="restore_field_samples") as samples:
            with test.phase("2: a wake admitted, the restore held open by W's node-manager"):
                held = stale.defer_node_manager_release(drain.node_name)
                control.hold_node_manager(drain.node_name)
                reply = resident.lifecycle_answer("wake")
                started = time.monotonic()
                while time.monotonic() - started < STEP_SECONDS and not read()["restore_in_progress"]:
                    test.wait(SAMPLE_SECONDS)
                steps["2_wake"] = {"status": reply.status, "body": reply.body, "after": read()}

            with test.phase("3: a v2 drain of W recorded while the restore is in progress"):
                answer = control.drain_node_answer(drain.node_id, {"engine": "v2", "hold_seconds": 0})
                steps["3_drain"] = {"status": answer.status, "body": answer.body, "after": read(),
                                    "drain_phase": drain.drain_phase()}

            with test.phase("4: the other worker released, so placement may move toward it"):
                drain.release_other_worker()
                test.wait(STEP_SECONDS / 4)
                steps["4_released"] = read()

            with test.phase("6: W's capture removed with the node-local delete"):
                result = control.node_sandbox_delete(drain.node_name, sandbox_id, discard_reason=None)
                steps["6_node_delete"] = {"returncode": result.returncode, "detail": result.detail()[:400],
                                          "after": read()}

            with test.phase("7: the restore failed, then node-manager released"):
                steps["7_restart"] = control.restart_node_service(drain.node_name, "sandbox-manager", timeout=300)
                held.release()
                test.wait(STEP_SECONDS / 4)
                steps["7_after"] = read()

            with test.phase("8: an ordinary wake"):
                woke = drain.request_activation(resident, "wake", timeout=WAKE_SECONDS)
                operation = woke.get("operation") or {}
                placed = drain.placements([sandbox_id]).get(sandbox_id)
                pods = [
                    {"pod": pod.pod_name, "node": pod.node_name, "restore_source_node": pod.restore_source_node}
                    for pod in control.sandbox_pods(sandbox_id)
                ]
                try:
                    drain.expect_file(resident, PATH)
                    file_read = "intact"
                except AssertionError as error:
                    file_read = f"failed: {str(error)[:200]}"
                steps["8_wake"] = {"operation": operation, "placement": placed, "pods": pods, "file": file_read}

        test.record("steps", steps)
        test.record("d3r", "not built: no hook fails a restore between the claim and the wake dispatch")
        passing = [sample for sample in samples if sample.get("restore_in_progress") and not sample.get("check_refuses")]
        test.record(
            "interleaving",
            {"reads": len(samples), "every_seconds": SAMPLE_SECONDS,
             "reads_with_a_restore_in_progress": sum(1 for s in samples if s.get("restore_in_progress")),
             "reads_where_the_check_would_pass_during_a_restore": passing[:20]},
        )
        stale.check(
            "check_refuses_while_a_restore_may_read_the_worker",
            not passing,
            "a read showed a restore in progress while the release check would pass",
            samples=passing[:20],
        )
        stale.expect_checks()
