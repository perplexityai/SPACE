"""A v2 drain holds a worker whose local capture is newer than the control plane's marker for a sandbox placed elsewhere."""

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import HOLD_STALL_BOUND_SECONDS

PATH = "/tmp/space-smoke-v2-newer-capture.txt"
WATCH_SECONDS = 150
# How long the worker is given, once its object-store path is back, to
# attempt X's upload, which the control plane refuses for a sandbox placed
# elsewhere: the upload worker's first retries (5 s, 30 s) and margin.
UPLOAD_ATTEMPT_SECONDS = 60


# The control plane's marker can lag the node's own capture: a resident is
# suspended on a worker with its upload ready (capture M), woken there, its
# file written, and suspended again with the worker's object store cut
# (capture X, local only: the worker's row stays `suspending` on it). The
# stale seed then sets the control plane's row placed on the other worker
# with its marker back on M, and the path comes back, so the worker's upload
# of X meets a sandbox that moved: the shape a moved
# sandbox's refused upload leaves (saved first, put back after). The worker
# holds X, which nothing else does, and can't prove it stale: the drain
# must hold it, the stored report naming the sandbox pending on its upload,
# across several ticks and `:terminate`s, with no rescue; X is never
# destroyed, and the drain is then undrained.
@smoke.scenario(
    "native.v2_drain_holds_for_a_capture_newer_than_the_marker",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=40,
    tier="manual",
    manual_reason="cuts a worker's object store and holds its drain, too invasive for the per-merge set",
)
def v2_drain_holds_for_a_capture_newer_than_the_marker(test: smoke.CommandSandboxFixture) -> None:
    """A worker under a fake instance holds a resident's local capture X,
    newer than the durable M the control plane's row marks, the row placed
    on the other worker. A v2 drain holds the worker for that sandbox,
    fencing nothing across the watch and two `:terminate`s, and X's
    artifact row and bytes are still on the worker; `:undrain` cancels it."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS):
        with test.phase("a durable capture M, then a newer local-only capture X on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            other = drain.companion().node_id
            resident = drain.create_resident()
            drain.write_file(resident, PATH, "before")
            sandbox_id, marked = stale.durable_capture_kept(resident)
            resident.wake()
            drain.expect_back_at_home(sandbox_id, "started")
            drain.write_file(resident, PATH, "after")
            test.sandbox.suspend()
            uploads = drain.block("object-store")
            newer = stale.suspend_locally(sandbox_id)
            kept = seed.node_artifact_row(drain.node_name, newer)
            test.verify(newer != marked and kept is not None, "the worker holds no newer capture", newer=newer)
            assert kept is not None

        with test.phase("the control plane's row placed on the other worker, its marker back on M; X's upload refused"):
            saved = seed.save_catalog(sandbox_id)
            stale.defer_catalog_restore(sandbox_id, saved)
            seed.set_lagging_marker(sandbox_id, other, marked)
            drain.release_other_worker()
            uploads.release()
            test.wait(UPLOAD_ATTEMPT_SECONDS)
            test.record(
                "after_upload_attempt",
                {"node_row": seed.node_row(drain.node_name, sandbox_id), "catalog": seed.catalog_state(sandbox_id)},
            )

        def shape() -> str | None:
            catalog = seed.catalog_state(sandbox_id)
            pin = seed.node_pin(drain.node_name, sandbox_id)
            row = seed.node_artifact_row(drain.node_name, newer)
            present = seed.node_path_exists(drain.node_name, kept.local_path)
            if (
                catalog["pin"] == {"artifact": marked, "target": other, "active": other}
                and pin is not None and pin.artifact_id == newer
                and row is not None and present
            ):
                return None
            return f"catalog {catalog}, node pin {pin}, artifact row {row and row.values}, bytes {present}"

        with test.phase("the drain holds the worker for the sandbox, and X stays"):
            drain.drain()
            drain.wait_for_reported()
            stale.expect_holds(
                sandbox_id, artifact_id=None, listed="pending", shape=shape, watch_seconds=WATCH_SECONDS
            )
            test.verify(shape() is None, "the newer capture X left the worker", newer=newer)

        with test.phase("undrain cancels the drain"):
            drain.undrain_and_expect_cancelled()
