"""A v2 drain finishes a worker whose suspended row pins a capture it holds no artifact row or bytes of."""

import space_smoke as smoke
from space_smoke.runtime import InconclusiveSmoke

PATH = "/tmp/space-smoke-v2-no-artifact-row.txt"


# A worker's suspended row can pin a capture its artifact registry has no
# row of: a cleanup that removed the row and the capture's directory but
# not the pin. The capture is durable elsewhere. Seeded from a real durable
# suspend: the stale seed deletes the worker's `local_artifacts` row of the
# capture and its directory, and sandbox-manager there restarts. Kind's
# eviction of idle backed-up copies is held off for the run, so the worker
# keeps its row. The node
# holds no bytes of it, so the drain must finish and terminate the worker,
# and the sandbox wakes again with its file.
# `native.v2_drain_holds_on_bytes_with_no_artifact_row` keeps the bytes. It
# stops a worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_finishes_past_a_pin_with_no_artifact_row",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=40,
    tier="manual",
    manual_reason="edits a worker's sandbox-manager database and terminates it, too invasive for the per-merge set",
)
def v2_drain_finishes_past_a_pin_with_no_artifact_row(test: smoke.CommandSandboxFixture) -> None:
    """A durable resident's row on a worker under a fake instance still pins
    its capture, with no artifact row and no directory of it. A v2 drain
    reaches `drained`, its terminate is dispatched, and the drain deletes
    the node's row; the resident wakes again with its file."""

    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True), stale.eviction_held():
        with test.phase("a pinned capture with no artifact row and no bytes on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            sandbox_id, artifact = stale.durable_capture_kept(resident)
            path = stale.drop_node_artifact_row(sandbox_id, artifact, keep_bytes=False)
            test.sandbox.suspend()
            drain.release_other_worker()
            shape = stale.artifact_row_shape(sandbox_id, artifact, path, bytes_kept=False)

        with test.phase("the drain finishes; the decision with the shape still in place"):
            drain.drain()
            drain.expect_drained()
            changed = shape()
            if changed is not None:
                raise InconclusiveSmoke(f"the seeded shape changed before the decision: {changed}")
            decision = stale.terminate_decision()
            stale.expect_terminated(decision, failure="the terminate never dispatched past the pin")
            stale.finish(decision)

        with test.phase("the resident wakes again with its file"):
            stale.expect_wake_lands_elsewhere(resident, PATH)
            test.sandbox.wake()

