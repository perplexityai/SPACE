"""A v2 drain terminates a worker the control plane places sandboxes on that it doesn't hold, with no pod."""

import time

import space_smoke as smoke
from space_smoke.drain_v2 import LEGACY_LOOPS_ENV
from space_smoke.drain_v2_stale_state import (
    TERMINATE_DECISION_SECONDS,
    TERMINATE_HELD_PREFIX,
    Reads,
)
from space_smoke.runtime import InconclusiveSmoke

# The placed rows seeded at the large size, and at the small one.
PLACED = 20_000
SMALL = PLACED // 100
# How long the real rows are watched, once their pods are gone, for pod
# tracking to retire their executions: several of its passes.
POD_TRACKING_WATCH_SECONDS = 120
DELETE_CAP_SECONDS = 300


# A worker can carry rows that place a started sandbox on it, with an active
# execution naming its Kubernetes name, though it holds no such sandbox and
# no pod of it exists. Two are real: started residents deleted on the node
# only, their pods then force-deleted; the run shows whether pod tracking
# retires their executions before the drain, and if it does, puts an active
# execution back on each (the stale seed's one write for them), so the shape
# is the one the drain meets. The rest are clones of one of them, owned by a
# synthetic organization. The gone-node loops stay off, their documented
# default and Kind's standing config, so no reconciler cleans the rows for the
# drain. The sealed node doesn't list them; the drain must reach terminate,
# and its terminate, drained ticks, node-record delete and admin holds read
# must not read more rows with more of them. Each check is judged on its own.
@smoke.scenario(
    "native.v2_drain_terminates_past_placed_rows_it_lacks",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=60,
    tier="manual",
    manual_reason="seeds 20,000 rows and terminates a Kind worker, too heavy for the per-merge set",
)
def v2_drain_terminates_past_placed_rows_it_lacks(test: smoke.CommandSandboxFixture) -> None:
    """Two started residents of a worker under a fake instance are deleted on
    the node and their pods force-deleted; with their executions still
    active, they and `PLACED` clones of one are placed on the worker, which
    holds none of them. The gone-node loops are off. A v2 drain reaches
    `drained`, `:terminate` dispatches the instance's termination, and the
    drain deletes the node's row; what it read doesn't grow with the placed
    rows."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed

    def real_shape(ids: list[str]) -> dict[str, object]:
        rows = {sandbox_id: seed.placed_row(sandbox_id) for sandbox_id in ids}
        pods = {sandbox_id: [pod.pod_name for pod in stale.control.sandbox_pods(sandbox_id)] for sandbox_id in ids}
        return {"rows": {k: list(v) for k, v in rows.items()}, "pods": pods}

    def real_intact(shape: dict[str, object]) -> bool:
        rows = shape["rows"]
        pods = shape["pods"]
        assert isinstance(rows, dict) and isinstance(pods, dict)
        return all(
            row == ["started", drain.node_id, drain.node_name] and not pods[sandbox_id]
            for sandbox_id, row in rows.items()
        )

    def expect_shape(real: list[str]) -> None:
        shape = seed.started_shape(stale.tag, drain.node_id, drain.node_name)
        reals = real_shape(real)
        test.record("placed_at_decision", {"clones": shape, "real": reals})
        intact = all(
            shape.get(group, {}).get("total") == count and shape[group]["placed"] == count
            for group, count in stale.seeded.items()
        )
        if not real_intact(reals) or not intact:
            raise InconclusiveSmoke(
                f"the placed rows changed before the terminate decision (placed_at_decision): {shape}"
            )

    with drain.v2_controller(aws=True):
        with test.phase("the gone-node loops are off, their default"):
            standing = stale.control.drain_v2_env()
            test.record("gone_node_loops", {key: standing.get(key) for key in LEGACY_LOOPS_ENV})
            test.verify(
                all(standing.get(key) in (None, "false") for key in LEGACY_LOOPS_ENV if "DRY_RUN" not in key),
                "a gone-node loop is on: it may clean the placed rows for the drain",
                standing={key: standing.get(key) for key in LEGACY_LOOPS_ENV},
            )

        with test.phase("two started residents the worker no longer holds, with no pod"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            residents = drain.create_residents(2)
            real = [drain.bare_id(sandbox.sandbox_id) for sandbox in residents]
            for sandbox_id in real:
                stale.forget_on_node(sandbox_id)
            killed = {sandbox_id: stale.control.force_delete_sandbox_pods(sandbox_id) for sandbox_id in real}
            test.record("force_deleted_pods", killed)
            watched_until = time.monotonic() + POD_TRACKING_WATCH_SECONDS
            retired: dict[str, float] = {}
            while time.monotonic() < watched_until:
                for sandbox_id in real:
                    lifecycle, node, k8s_node = seed.placed_row(sandbox_id)
                    if k8s_node is None and sandbox_id not in retired:
                        retired[sandbox_id] = round(POD_TRACKING_WATCH_SECONDS - (watched_until - time.monotonic()))
                test.wait(10)
            reactivated = {sandbox_id: seed.reactivate_execution(sandbox_id) for sandbox_id in retired}
            test.record(
                "pod_tracking",
                {"retired_after_seconds": retired, "execution_put_back": reactivated, "rows": real_shape(real)},
            )
            test.sandbox.suspend()
            drain.release_other_worker()
            shape = real_shape(real)
            test.verify(
                real_intact(shape),
                "the real rows are not started on the worker with an active execution and no pod",
                **shape,
            )

        with test.phase("none seeded: idle, and the holds read"):
            stale.idle("idle_0")
            stale.holds_reads("holds_0")

        with test.phase(f"{SMALL} placed rows: idle and the holds read"):
            stale.clone_placed(real[0], "placed", SMALL)
            idle_small = stale.idle("idle_small")
            holds_small = stale.holds_reads("holds_small")

        with test.phase(f"{PLACED} placed rows: idle and the holds read, then back to {SMALL}"):
            stale.clone_placed(real[0], "placed_more", PLACED - SMALL)
            idle_large = stale.idle("idle_large")
            holds_large = stale.holds_reads("holds_large")
            stale.remove_group("placed_more")

        with test.phase(f"drain with engine v2 until drained; its drained ticks at {SMALL} placed rows"):
            drain.drain()
            drain.expect_drained()
            drained_small = stale.drained_window("drained_small")

        with test.phase(f"{PLACED} placed rows again: the drained ticks"):
            stale.clone_placed(real[0], "placed_more", PLACED - SMALL)
            drained_large = stale.drained_window("drained_large")

        with test.phase(":terminate: the decision, with every placed row still in place"):
            expect_shape(real)
            begun = stale.begin_reads()
            decision = stale.terminate_decision()
            decided = stale.end_reads("terminate_decision", begun)
            held = (
                stale.held_by_groups(decision.last_error)
                if (decision.last_error or "").startswith(TERMINATE_HELD_PREFIX)
                else {}
            )
            test.record("terminate_held_by", held)
            # The controller names at most ten rows of each guard, by id, so
            # the real rows and the clones are judged together.
            named = held.get("real", []) + held.get("placed", []) + held.get("placed_more", [])
            stale.check(
                "placed_rows_do_not_hold_terminate",
                not named,
                "rows placed on the worker that it doesn't hold held the terminate",
                held=named,
            )
            stale.check(
                "terminate_dispatched",
                decision.dispatched,
                "the terminate never dispatched the instance's termination",
                drain_last_error=decision.last_error,
                drain_phase=decision.phase,
                seconds=round(decision.seconds, 1),
                cap_seconds=TERMINATE_DECISION_SECONDS,
            )

        deleted: list[Reads] = []
        if decision.dispatched:
            with test.phase("the worker stops; the drain deletes the node's row"):
                begun_delete: list[tuple[dict[str, int], float]] = []

                def on_step(step: str) -> None:
                    if step == "worker_stopped":
                        begun_delete.append(stale.begin_reads())
                    elif step == "row_deleted" and begun_delete:
                        deleted.append(stale.end_reads("node_record_delete", begun_delete[0]))

                stale.finish(decision, on_step=on_step)
                test.record("real_rows_after_terminate", real_shape(real))

        with test.phase("what each step read, against the placed rows"):
            stale.expect_flat_check(
                "holds_read", holds_small, idle_small, holds_large, idle_large, sizes=(SMALL, PLACED)
            )
            stale.expect_flat_check(
                "drained_ticks", drained_small, idle_small, drained_large, idle_large,
                sizes=(SMALL, PLACED),
            )
            stale.expect_bounded_check(
                "terminate_decision", decided, idle_large, seeded=PLACED,
                cap_seconds=TERMINATE_DECISION_SECONDS,
            )
            if deleted:
                stale.expect_bounded_check(
                    "node_record_delete", deleted[0], idle_large, seeded=PLACED,
                    cap_seconds=DELETE_CAP_SECONDS,
                )
        if decision.dispatched:
            test.sandbox.wake()

        stale.expect_checks()
