"""A v2 drain that suspends a running sandbox while uploads are cut terminates only once that capture is ready."""

import time

import space_smoke as smoke
from space_smoke.drain_v2 import UPLOAD_RETRY_SECONDS
from space_smoke.drain_v2_stale_state import HOLD_STALL_BOUND_SECONDS, TERMINATE_DECISION_SECONDS

PATH = "/tmp/space-smoke-v2-own-suspend.txt"
# How long, once the drain is `drained`, the catalog may take to show the
# drain's capture ready and live.
CAPTURE_SECONDS = 120
# Longer than node-ctl's poll (60 s), which publishes the node's inventory
# and its "local backup pending" report, two and a half times over: a
# decision taken on a report older than the drain's own suspend would show
# within it.
WATCH_SECONDS = 150


# `native.v2_drain_waits_out_blocked_uploads` is the drain's own suspend of a
# running resident with the object store cut, its stall, and its finish once
# the path is back, with no terminate. This is the terminate that follows:
# due now, the drain suspends the running resident on a worker under a fake
# instance whose path to the object store is cut, so its capture is the only
# copy. While the path is cut, across a window longer than the node's
# inventory interval, nothing fences the worker, `:terminate`s are refused,
# and the drain holds it for that sandbox: each read finds the node's row
# still pinning the capture the drain's suspend left there, the control
# plane's marker as it was, and no ready row of that capture or any other
# new one. Once the path is back, the drain reaches `drained`; the one new
# ready full snapshot the catalog holds for the resident beside those it
# held before the drain must be that exact capture, and the terminate must
# be dispatched with its row ready and live. The node's report need not still name the resident: the
# node may drop a durable copy before a report lists it evacuated, so what
# its last report lists is recorded, not judged. The resident holds a guest
# file. Not woken until the node's row is gone, its control-plane row is
# then judged against `PIN_AFTER_NODE_GONE`, and a real wake lands it on
# the other worker, restored from the remote copy, with its file. It stops
# a worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_terminates_after_its_own_suspend_uploads",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=45,
    tier="manual",
    manual_reason="cuts a worker's object store and terminates it, too invasive for the per-merge set",
)
def v2_drain_terminates_after_its_own_suspend_uploads(test: smoke.CommandSandboxFixture) -> None:
    """A v2 drain, due now, of a worker under a fake instance with its object
    store cut suspends the running resident there. Across `WATCH_SECONDS`
    and two `:terminate`s nothing fences the worker, and the drain holds it
    for that sandbox, the node pinning the drain's capture with no ready
    row of it. Once the path is back, the drain is `drained`, and its
    terminate is dispatched with a ready, live row of that exact capture in
    the catalog. The resident wakes again with its file."""

    stale = test.drain_v2_stale
    drain = stale.drain

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS):
        with test.phase("a running resident of a worker under a fake instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            sandbox_id = drain.bare_id(resident.sandbox_id)
            test.sandbox.suspend()
            drain.release_other_worker()
            earlier = set(stale.live_copies(sandbox_id))
            previous = stale.seed.node_pin(drain.node_name, sandbox_id)

        with test.phase("uploads cut; the drain, due now, suspends the resident on the node"):
            uploads = drain.block("object-store")
            drain.drain()
            drain.expect_left_started(sandbox_id)
            local = stale.wait_for_local_capture(sandbox_id, previous)
            marker = stale.seed.control_row(sandbox_id)["marker"]
            test.record("drain_local_capture", {"artifact": local, "marker": marker, "earlier": sorted(earlier)})

        def node_keeps_its_only_copy() -> str | None:
            pin = stale.seed.node_pin(drain.node_name, sandbox_id)
            now_marker = stale.seed.control_row(sandbox_id)["marker"]
            fresh = set(stale.live_copies(sandbox_id)) - earlier
            if pin is None or pin.artifact_id != local or now_marker != marker or fresh:
                return (f"node pin {pin and pin.__dict__}, marker {now_marker} (was {marker}), "
                        f"new ready captures {sorted(fresh)}")
            return None

        with test.phase("while the path is cut, nothing fences the worker"):
            stale.expect_holds(
                sandbox_id,
                artifact_id=None,
                listed="pending",
                shape=node_keeps_its_only_copy,
                watch_seconds=WATCH_SECONDS,
            )

        with test.phase("the path back: drained, and the terminate waits for that capture's ready row"):
            uploads.release()
            drain.expect_drained(timeout=UPLOAD_RETRY_SECONDS)
            test.record("evacuated_in_the_last_report", [
                entry for entry in drain.stored_report().get("evacuated") or []
                if str(entry.get("sandbox_id")) == sandbox_id
            ])
            deadline = time.monotonic() + CAPTURE_SECONDS
            while not (fresh := set(stale.live_copies(sandbox_id)) - earlier) and time.monotonic() < deadline:
                test.wait(3)
            test.record("drain_capture", {"before": sorted(earlier), "new": sorted(fresh)})
            test.verify(fresh == {local}, "the catalog's one new ready capture isn't the one the drain left on the node",
                        before=sorted(earlier), new=sorted(fresh), local=local)
            capture = local
            before = stale.row_before_terminate([sandbox_id])
            decision = stale.terminate_decision(timeout=TERMINATE_DECISION_SECONDS)
            ready = stale.live_copies(sandbox_id)
            test.record("ready_at_decision", {"at": time.time(), "ready": ready})
            stale.expect_terminated(decision, failure="the terminate never dispatched once the capture was ready")
            test.verify(
                ready.get(capture, 0) > 0,
                "the terminate was dispatched without a ready, live row of the drain's capture",
                capture=capture,
                ready=ready,
            )
            stale.finish(decision)
            stale.expect_rows_after_node_gone(before)

        with test.phase("the resident, not woken until the node's row is gone, wakes on the other worker with its file"):
            stale.expect_wake_lands_elsewhere(resident, PATH)
            test.sandbox.wake()

        stale.expect_checks()
