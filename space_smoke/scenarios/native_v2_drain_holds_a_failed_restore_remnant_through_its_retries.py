"""A v2 drain holds a worker whose failed restore keeps retrying against it, through several restore leases."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import (
    HOLD_STALL_BOUND_SECONDS,
    NODE_CLEANUP_SWITCH_ENV,
    RESTORE_LEASE_SECONDS,
)

PATH = "/tmp/space-smoke-v2-remnant-retries.txt"
# Three restore leases and a margin: past the transient-lifecycle sweeper's
# restoring-episode deadline (1800 s), so a revert, if one comes, is seen.
WATCH_SECONDS = 3 * RESTORE_LEASE_SECONDS + 120


# On main, a restore that failed on a worker with its object-store path cut
# isn't reverted while the path stays cut: the control plane keeps the row
# `restoring` on the worker and its wake retries each time a restore lease
# runs out. The restore is failed for real (`failed_restore_remnant`) and
# the path stays cut for the whole run. With the node cleanup switch off, a
# v2 drain of the worker must hold for the sandbox across three restore
# leases and at least two `:terminate`s. At every read the pending entry's
# wait and reason category are recorded beside the control plane's row
# (lifecycle, restore lease, placement), so the run shows what the wake's
# retries do against the sealed worker and whether the sweeper ever reverts
# the row. The drain is undrained after.
@smoke.scenario(
    "native.v2_drain_holds_a_failed_restore_remnant_through_its_retries",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=75,
    tier="manual",
    manual_reason="holds a drain for half an hour behind a failed restore, too slow for the per-merge set",
)
def v2_drain_holds_a_failed_restore_remnant_through_its_retries(test: smoke.CommandSandboxFixture) -> None:
    """A restore of a resident fails on a worker under a fake instance with
    its object-store path cut, and the path stays cut. With the remnant
    cleanup switch off, a v2 drain holds the worker for the sandbox across
    three restore leases and two `:terminate`s, fencing nothing; at every
    read the pending entry and the control plane's row are recorded."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS):
        with test.phase("the cleanup switch is off, retirement off"):
            standing = stale.cleanup_switch_standing()
            test.record("cleanup_switch", {NODE_CLEANUP_SWITCH_ENV: standing})
            test.verify(standing in (None, "false"), "the node-side remnant cleanup switch is on", standing=standing)
            stale.expect_retirement(False)

        with test.phase("a restore failed on a worker under a fake instance, its path left cut"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            test.sandbox.suspend()
            remnant = stale.failed_restore_remnant(resident)
            sandbox_id = remnant["sandbox_id"]
            stale.remnant_precondition(remnant)
            test.record("remnant_state", "restoring, not reverted: the control plane keeps the row restoring")

        def control_plane() -> dict[str, object]:
            row = seed.control_row(sandbox_id)
            node = seed.node_row(drain.node_name, sandbox_id)
            return {
                "lifecycle": row["lifecycle"],
                "lease": bool(row["restore_lease_token"]),
                "lease_expires_at": row["restore_lease_expires_at"],
                "on_worker": drain.node_id in (row["active_node_id"], row["target_node_id"]),
                "node_row": node and node["state"],
            }

        with test.phase("the drain holds the worker through three restore leases"):
            drain.drain()
            drain.wait_for_reported()
            stale.expect_holds(
                sandbox_id,
                artifact_id=None,
                listed="pending",
                shape=stale.remnant_shape(sandbox_id),
                watch_seconds=WATCH_SECONDS,
                observe=control_plane,
                allow_stall=True,
            )

        with test.phase("undrain; the path back; a wake reads the sandbox's file back"):
            drain.undrain_and_expect_cancelled()
            drain.release_other_worker()
            remnant["uploads"].release()
            resident.wake()
            drain.expect_file(resident, PATH)
            test.sandbox.wake()
