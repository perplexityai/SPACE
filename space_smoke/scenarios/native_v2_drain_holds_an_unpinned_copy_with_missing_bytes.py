"""A v2 drain holds a worker whose unpinned only copy's bytes are gone behind its artifact record."""

import space_smoke as smoke
from space_smoke.drain_v2 import WAIT_MOVING
from space_smoke.drain_v2_stale_state import HOLD_STALL_BOUND_SECONDS

PATH = "/tmp/space-smoke-v2-only-copy-no-bytes.txt"
WATCH_SECONDS = 150


# `native.v2_drain_publishes_an_unpinned_only_copy` with the capture's bytes
# deleted on the worker after the real suspend, its artifact record kept, so
# the record says a capture exists that the drain can't upload. The drain
# must hold the worker across several ticks and `:terminate`s, never fence
# it, and name the sandbox pending on work the drain drives (`moving`) with
# a reason given; the sandbox's control-plane row and catalog stay as
# seeded. Nothing rescues it; the drain is undrained, and the sandbox is
# left for its cleanup.
@smoke.scenario(
    "native.v2_drain_holds_an_unpinned_copy_with_missing_bytes",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=40,
    tier="manual",
    manual_reason="edits a worker's sandbox-manager database and holds its drain, too invasive for the per-merge set",
)
def v2_drain_holds_an_unpinned_copy_with_missing_bytes(test: smoke.CommandSandboxFixture) -> None:
    """A worker under a fake instance holds an unpinned only copy whose bytes
    are gone behind its artifact record. A v2 drain holds it, its stored
    report naming the sandbox pending with a reason, and fences nothing
    across the watch and two `:terminate`s; the sandbox's row and catalog
    stay as seeded. `:undrain` cancels it."""

    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS):
        with test.phase("an unpinned only copy with its bytes gone, on a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            seeded = stale.unpinned_only_copy(resident, keep_bytes=False)
            sandbox_id = seeded["sandbox_id"]
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("the drain holds the worker, naming the sandbox"):
            drain.drain()
            drain.wait_for_reported()
            stale.expect_holds(
                sandbox_id,
                artifact_id=None,
                listed="pending",
                pending_wait=WAIT_MOVING,
                shape=stale.only_copy_shape(seeded),
                watch_seconds=WATCH_SECONDS,
            )

        with test.phase("undrain cancels the drain"):
            drain.undrain_and_expect_cancelled()
