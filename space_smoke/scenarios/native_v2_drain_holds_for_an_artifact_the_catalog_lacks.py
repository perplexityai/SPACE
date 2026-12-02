"""A v2 drain holds a worker whose finished sandbox's artifact the catalog doesn't hold ready and live."""

from collections.abc import Callable

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import HOLD_STALL_BOUND_SECONDS
from space_smoke.runtime import InvariantViolation

PATH = "/tmp/space-smoke-v2-catalog-lacks.txt"
# The rounds, each one break of the catalog, in this order. The pinned
# other-artifact round is last: a drain that lets it go fences the worker,
# and no later round could run.
VARIANTS: tuple[str, ...] = (
    "no_row",
    "failed_row",
    "other_artifact",
    "orphaned_location",
    "other_artifact_pinned",
)


# The verdict's rules are crate-tested (`evacuation_verdict/tests.rs`). Here
# one resident of a worker under a fake instance is suspended until its
# capture X is durable; the worker keeps it and its record that X is backed
# up, so a sealed node lists it finished with X; Kind's eviction of idle
# backed-up copies is held off for the run, so it keeps them. One drain runs
# through every round. Each round breaks one thing in the catalog (the
# stale seed's one write, saved first, each break put back in the same
# transaction that applies the next, so the controller never reads the
# catalog whole), and watches the drain hold the node for that sandbox and
# X, across several ticks and `:terminate`s: (a) no row of X; (b) X's row `failed`; (c1) the
# ready row is of another artifact Y, the row still pinning X; (d) X's row
# ready with its storage location orphaned; (c2) the ready row is of Y and
# the row pins Y, so the control plane knows an older capture than the
# node's. Each round is judged on its own. With the catalog put back, the
# drain then terminates the worker, and the sandbox wakes again with its
# file, from the remote copy. It stops a worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_holds_for_an_artifact_the_catalog_lacks",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    # One drain held through five breaks, its terminate, and the replacement.
    timeout_minutes=60,
    tier="manual",
    manual_reason="holds one drain through five breaks and terminates a Kind worker, too invasive for the per-merge set",
)
def v2_drain_holds_for_an_artifact_the_catalog_lacks(test: smoke.CommandSandboxFixture) -> None:
    """A resident's capture X is durable and the worker keeps it backed up.
    For each break of X's catalog rows (`VARIANTS`), in turn, one v2 drain
    of the worker holds it for that sandbox and X: nothing fences or dispatches a
    termination across the watch and two `:terminate`s, and the node's row
    stays. With the catalog put back, the drain terminates the worker and
    the sandbox wakes again with its file."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

    def broken(variant: str, artifact: str, other: str | None, sandbox_id: str) -> Callable[[], str | None]:
        def shape() -> str | None:
            catalog = seed.catalog_state(sandbox_id)
            node_state = drain.node_state(sandbox_id)
            snaps = catalog["snapshots"]
            of_x = [snap for snap in snaps if snap["artifact"] == artifact]
            of_y = [snap for snap in snaps if other is not None and snap["artifact"] == other]
            pin = (catalog["pin"] or {}).get("artifact")
            intact = {
                "no_row": not of_x,
                "failed_row": bool(of_x) and all(snap["state"] == "failed" for snap in of_x),
                "other_artifact": not of_x and any(s["state"] == "ready" and s["live_locations"] for s in of_y)
                and pin == artifact,
                "other_artifact_pinned": not of_x
                and any(s["state"] == "ready" and s["live_locations"] for s in of_y)
                and pin == other,
                "orphaned_location": bool(of_x)
                and all(snap["state"] == "ready" and snap["live_locations"] == 0 for snap in of_x),
            }[variant]
            if intact and node_state == "suspended":
                return None
            return f"{variant}: catalog {catalog}, node state {node_state}"

        return shape

    with drain.v2_controller(aws=True, stall_bound=HOLD_STALL_BOUND_SECONDS), stale.eviction_held():
        with test.phase("a resident of a worker under a fake instance, its capture durable and kept"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            drain.write_file(resident, PATH)
            resident.suspend()
            drain.expect_durable(resident.sandbox_id, timeout=180)
            sandbox_id = drain.bare_id(resident.sandbox_id)
            artifact = drain.ready_snapshots(sandbox_id)[-1].artifact_id
            kept = seed.node_artifact_row(drain.node_name, artifact)
            test.record("capture", {"artifact": artifact, "kept_on_node": kept is not None and kept.values})
            test.verify(
                kept is not None and kept.backup_completed,
                "the worker does not keep the resident's capture recorded as backed up",
                artifact=artifact,
            )
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("drain with engine v2, the catalog broken from before the first report"):
            saved = seed.save_catalog(sandbox_id)
            restore = stale.defer_catalog_restore(sandbox_id, saved)
            previous: dict[str, object] | None = None
            first = True

        for variant in VARIANTS:
            with test.phase(f"{variant}: the drain holds the worker for the sandbox and its artifact"):
                other = seed.break_catalog(sandbox_id, artifact, variant, restore_first=previous)
                previous = saved
                test.record(f"break_{variant}", {"other_artifact": other, "catalog": seed.catalog_state(sandbox_id)})
                try:
                    if first:
                        drain.drain()
                        drain.wait_for_reported()
                        first = False
                    stale.expect_holds(
                        sandbox_id,
                        artifact_id=artifact,
                        listed="evacuated",
                        shape=broken(variant, artifact, other, sandbox_id),
                    )
                    stale.check(f"holds_{variant}", True, "")
                except InvariantViolation as violation:
                    stale.check(f"holds_{variant}", False, str(violation))
                    if stale.fenced():
                        # A fenced worker is past undrain: no later round runs.
                        break

        if stale.fenced():
            with test.phase("the drain fenced the worker: it is terminated, so the bench comes back"):
                drain.finish_fenced_terminate()
        else:
            with test.phase("nothing broken: the drain terminates the worker; the sandbox wakes with its file"):
                restore.release()
                drain.expect_drained()
                decision = stale.terminate_decision()
                stale.expect_terminated(
                    decision, failure="with the catalog whole, the terminate never dispatched"
                )
                stale.finish(decision)
                stale.expect_wake_lands_elsewhere(resident, PATH)
                test.sandbox.wake()

        stale.expect_checks()
