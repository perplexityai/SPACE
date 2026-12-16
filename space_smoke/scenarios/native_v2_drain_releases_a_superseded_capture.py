"""A v2 drain records the older capture its worker still lists of a sandbox since captured and suspended elsewhere, terminates the worker without moving the sandbox, and the sandbox's wake restores the newer capture."""

import space_smoke as smoke
from space_smoke.capabilities import SandboxRowState

FILL_MIB = 64


# The evacuation verdict for a listed capture X whose wake would load
# another capture Y, and its holds, are store tests (the sandbox store's
# `drain_terminate/evacuation_verdict/tests.rs`). This is the case arising
# naturally on real workers: a sandbox suspended to a full capture X on one
# worker is woken on the other, takes on different memory and is suspended
# there to a full capture Y, while the first worker still holds its copy of
# X. A v2 drain of the first worker lists X evacuated; the
# controller records it although a wake loads Y, so the drain reaches
# `drained` and `:terminate` deletes the node's row as
# `native.v2_drain_terminates_its_worker` does. Nothing writes the sandbox's
# row, which keeps naming the other worker. A wake then restores Y: its
# memory is Y's random tmpfs content, which only a restore of Y brings back.
# If the first worker no longer lists the sandbox by the time the drain
# finishes, the run is inconclusive. It stops a worker, so it runs only by
# name.
@smoke.scenario(
    "native.v2_drain_releases_a_superseded_capture",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    # A re-registration, two suspends and wakes, the drained edge, the
    # terminate and the replacement on a slow KVM bench.
    timeout_minutes=45,
    tier="manual",
    manual_reason="stops a Kind worker and replaces it, too invasive for the per-merge set",
)
def v2_drain_releases_a_superseded_capture(test: smoke.CommandSandboxFixture) -> None:
    """A sandbox suspended to a full capture X on a worker under a fake AWS
    instance is woken on the other worker with X's memory, filled with
    different memory there and suspended to a full capture Y. A v2 drain of
    the first worker, due now, lists the sandbox evacuated as exactly X; the
    controller records it and the drain reaches `drained`. `:terminate`
    deletes the node's row with no tombstone, and the worker comes back as a
    same-name replacement. Through all of it the sandbox stays suspended,
    its row naming the other worker as before. A wake then restores Y's
    memory, not X's."""

    drain = test.drain_v2

    with drain.v2_controller(aws=True):
        with test.phase("suspend a resident to a full capture X on the worker the fixture is not on"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            x_digest = drain.fill_memory(resident, mib=FILL_MIB)
            resident.suspend()
            x = drain.expect_new_capture(resident.sandbox_id)
            bare = drain.bare_id(resident.sandbox_id)

        with test.phase("wake it on the other worker with X's memory; capture different memory Y there"):
            drain.cordon()
            drain.release_other_worker()
            drain.wake_elsewhere(resident)
            drain.expect_memory(resident, x_digest)
            y_digest = drain.fill_memory(resident, mib=FILL_MIB)
            test.verify(y_digest != x_digest, "the second memory fill repeated the first", digest=y_digest)
            resident.suspend()
            y = drain.expect_new_capture(resident.sandbox_id, besides=[x.artifact_id])
            other_node_id = drain.companion().node_id.lower()
            home = drain.row_states([resident])[bare]
            test.record("home_row", home.__dict__)
            test.verify(
                (home.target_node_id or home.active_node_id or "").lower() == other_node_id
                and drain.node_id.lower()
                not in {(node or "").lower() for node in (home.active_node_id, home.target_node_id)},
                "the sandbox suspended on the other worker does not name it as its home",
                row=home.__dict__,
                other_node_id=other_node_id,
            )
            test.record("first_worker_state", drain.node_state(resident.sandbox_id))

        def placement(row: SandboxRowState) -> tuple[str, str, str | None, str | None]:
            return row.lifecycle, row.placement, row.active_node_id, row.target_node_id

        def expect_home_unmoved(when: str) -> None:
            row = drain.row_states([resident])[bare]
            test.record(f"home_row_{when}", row.__dict__)
            test.verify(
                placement(row) == placement(home),
                "the drain of the first worker moved the sandbox's row",
                before=home.__dict__,
                now=row.__dict__,
            )

        # Enable the worker's disposal path. Refusing to repin X over Y
        # must still leave X eligible for ordinary durable evacuation.
        with drain.paused_capture_retention():
            with test.phase("drain the first worker with engine v2: its report lists X, and it reaches drained"):
                drain.uncordon()
                drain.drain()
                drain.expect_listed_evacuated(resident.sandbox_id, x.artifact_id)
                report = drain.expect_drained()
                drain.expect_evacuated(report, [resident.sandbox_id])
                expect_home_unmoved("drained")

            with test.phase(":terminate: the drain deletes the first worker's row; the sandbox's row is unmoved"):
                drain.terminate()
                expect_home_unmoved("terminated")

        with test.phase("a wake restores Y's memory, not X's"):
            test.record(
                "captures",
                {"x": x.artifact_id, "y": y.artifact_id, "x_memory": x_digest, "y_memory": y_digest},
            )
            resident.wake()
            drain.expect_lifecycle(resident.sandbox_id, "started")
            drain.expect_memory(resident, y_digest)
