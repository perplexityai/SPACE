"""A v2 drain holds a worker that keeps a capture's bytes with no artifact row of them."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import HOLD_STALL_BOUND_SECONDS
from space_smoke.runtime import InconclusiveSmoke

PATH = "/tmp/space-smoke-v2-bytes-no-row.txt"


# `native.v2_drain_finishes_past_a_pin_with_no_artifact_row` with the
# capture's directory left on the worker: bytes no artifact row accounts
# for, which may be the only copy of something. The drain must hold the
# worker on the orphan-directory blocker, a node-wide one, across several
# ticks and `:terminate`s. Removing the directory then lets it finish, so
# the blocker was those bytes; the drain is undrained.
@smoke.scenario(
    "native.v2_drain_holds_on_bytes_with_no_artifact_row",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=40,
    tier="manual",
    manual_reason="edits a worker's sandbox-manager database and holds its drain, too invasive for the per-merge set",
)
def v2_drain_holds_on_bytes_with_no_artifact_row(test: smoke.CommandSandboxFixture) -> None:
    """A durable resident's row on a worker under a fake instance pins its
    capture, whose directory is there with no artifact row. A v2 drain
    holds the worker on a node-wide blocker, fencing nothing across the
    watch and two `:terminate`s; once the directory is removed, the drain
    reaches `drained`. `:undrain` cancels it."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS), stale.eviction_held():
        with test.phase("a capture's bytes with no artifact row on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            sandbox_id, artifact = stale.durable_capture_kept(resident)
            path = stale.drop_node_artifact_row(sandbox_id, artifact, keep_bytes=True)
            test.sandbox.suspend()
            drain.release_other_worker()
            shape = stale.artifact_row_shape(sandbox_id, artifact, path, bytes_kept=True)

        with test.phase("the drain holds the worker on a node-wide blocker"):
            drain.drain()
            drain.wait_for_reported()
            stale.expect_blocked([sandbox_id], shape=shape)

        with test.phase("the bytes removed: the drain finishes, so they were what held it"):
            changed = shape()
            if changed is not None:
                raise InconclusiveSmoke(f"the seeded shape changed before the decision: {changed}")
            seed.remove_node_artifact_dir(drain.node_name, path)
            drain.expect_drained(timeout=300)

        with test.phase("undrain cancels the drain; the resident wakes with its file"):
            drain.undrain_and_expect_cancelled()
            resident.wake()
            drain.expect_file(resident, PATH)
            test.sandbox.wake()
