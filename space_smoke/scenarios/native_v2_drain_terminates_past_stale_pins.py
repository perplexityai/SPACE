"""A v2 drain terminates a worker past stale pins once those with no copy are deleted, and what it reads doesn't grow with them."""

import time

import space_smoke as smoke
from space_smoke.drain_v2_stale_state import (
    TERMINATE_DECISION_SECONDS,
    TERMINATE_HELD_PREFIX,
    Reads,
)
from space_smoke.runtime import InconclusiveSmoke

PATH = "/tmp/space-smoke-v2-stale-pins.txt"
# The pins seeded at the large size, and at the small one, a hundredth of it.
PINS = 200_000
SMALL = PINS // 100
# The markerless share of each seeded size: pins that carry no marker and no
# placement clock, with a ready, live copy. The rest of the durable pins
# (`bulk`) carry the marker of a capture whose ready snapshot has a live copy.
MARKERLESS_SHARE = 0.10
# The pins with no ready remote copy at all, the worker holding no bytes of
# them either, seeded at each size: few enough to delete through the API.
NO_COPY_CLONES = {"small": 20, "large": 180}
# What the `no_copy` pins must do to the terminate once the terminate rule is
# fixed: it releases a pin only on proof that a wake picks a readable remote
# copy, so pins with none hold it, named, until they are deleted. The one
# place this is said; main's behaviour is recorded, not written here.
NO_COPY_AFTER_FIX = "holds"
# The groups of the pins seeded past the small size: removed and seeded again
# around the drain, so the drained ticks are measured at both sizes while
# every idle window is taken with no drain running.
MORE = "_more"
# A node-record delete, once EC2 says the instance is terminated, may take
# this long: the fenced instance's checks back off up to two minutes.
DELETE_CAP_SECONDS = 300
# How long the force-delete of each `no_copy` sandbox may take.
DELETE_SECONDS = 300
_TERMINAL = ("succeeded", "failed", "canceled", "expired")


def mix(count: int, size: str) -> dict[str, int]:
    markerless = max(1, round(count * MARKERLESS_SHARE))
    no_copy = NO_COPY_CLONES[size]
    return {"bulk": count - markerless - no_copy, "markerless": markerless, "no_copy": no_copy}


# The terminate rule is crate-tested (`node_drain/v2/tests.rs`,
# `drain_terminate/tests.rs`). Here a worker carries what a long-lived one
# does: pins, suspended rows whose `target_node_id` names it, of sandboxes it
# holds nothing of. Two durable ones are real: residents suspended until
# durable and then deleted on the node only. One with no copy anywhere is
# real too: a resident suspended with the worker's object store cut, so its
# upload fails, then only the worker's row of it deleted by the stale seed.
# The rest are clones of the first, written by the stale seed into a
# synthetic organization: `bulk` and `markerless` at full scale, and up to
# 200 `no_copy` ones with no ready remote copy (`NO_COPY_CLONES`).
#
# The durable groups must not hold the terminate; the `no_copy` group must
# do as `NO_COPY_AFTER_FIX` says, named by the sample of ids the held
# terminate lists. Every `no_copy` sandbox is then force-deleted through the
# admin API (never by the seed, which would pass trivially), and the
# terminate must then go through, the drain delete the node's row, and a
# wake of a deleted one answer not found. The terminate, the drained ticks,
# the node-record delete and the admin holds read must not read more rows
# with more pins: each is measured with Postgres's tuple counters, less an
# idle window's, at the small size and the large one, or once at the large
# one against a share of the pins. Every idle window is taken before the
# drain. Each check is judged on its own. The real durable pins hold a guest
# file; not woken until the node's row is gone, each control-plane row is
# then judged against `PIN_AFTER_NODE_GONE`, and a real wake lands each on
# the other worker, restored from the remote copy, with its file.
#
# Two shapes are not seeded: a suspended sandbox whose row still names an
# active execution on the worker, its remote copy proven (releasable, its
# execution retired), and a started row the worker doesn't list, which
# `native.v2_drain_terminates_past_placed_rows_it_lacks` covers. It stops a
# worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_terminates_past_stale_pins",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    # 200,000 rows seeded and removed, two drained windows, 200 deletes, the
    # terminate and the replacement.
    timeout_minutes=120,
    tier="manual",
    manual_reason="seeds 200,000 rows and terminates a Kind worker, too heavy for the per-merge set",
)
def v2_drain_terminates_past_stale_pins(test: smoke.CommandSandboxFixture) -> None:
    """A worker under a fake instance carries two real durable pins, one
    real pin with no copy, and `PINS` clones. A v2 drain reaches `drained`;
    the durable pins hold no `:terminate`, and the `no_copy` ones do as
    `NO_COPY_AFTER_FIX` says. Once every `no_copy` sandbox is force-deleted,
    the terminate is dispatched and the node's row deleted, and a wake of a
    deleted one answers not found. The holds read and the drained ticks read
    no more than `READS_GROWTH_LIMIT` times as many rows at `PINS` as at
    `SMALL`; the terminate decision and the row's delete no more than a
    share of the pins. The real durable pins' rows read as
    `PIN_AFTER_NODE_GONE` says, and a wake lands each on the other worker
    with its file."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed
    control = stale.control

    def seed_pins(count: int, template: str, size: str, suffix: str = "") -> None:
        for group, share in mix(count, size).items():
            stale.clone_pins(
                template, group + suffix, share,
                marker=group != "markerless", durable=group != "no_copy",
            )

    def trim_more() -> None:
        for group in mix(PINS, "large"):
            stale.remove_group(group + MORE)

    def expect_shape() -> None:
        shape = seed.suspended_shape(stale.tag, drain.node_id)
        test.record("pins_at_decision", shape)
        intact = all(
            shape.get(group, {}).get("total") == count
            and shape[group]["pinned"] == count
            and shape[group]["durable"] == (0 if group.startswith("no_copy") else count)
            for group, count in stale.seeded.items()
        )
        row = seed.control_row(no_copy_real)
        if not intact or drain.node_id not in (row["active_node_id"], row["target_node_id"]):
            raise InconclusiveSmoke(
                f"the seeded pins changed before the terminate decision (pins_at_decision): {shape}, {row}"
            )

    def force_delete(sandbox_id: str) -> dict[str, object]:
        answer = control.admin_force_delete_answer(sandbox_id)
        operation_id = answer.body.get("operation_id") if answer.status in (200, 202) else None
        operation: dict[str, object] = {}
        started = time.monotonic()
        while operation_id:
            operation = dict(control.admin_operation(str(operation_id)))
            if operation.get("state") in _TERMINAL or time.monotonic() - started > DELETE_SECONDS:
                break
            test.wait(2)
        return {"status": answer.status, "state": operation.get("state"),
                "terminal_error_code": operation.get("terminal_error_code")}

    with drain.v2_controller(aws=True):
        with test.phase("a worker under a fake instance, with two real durable pins it holds nothing of"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            woken, template, no_copy_resident = drain.create_residents(3)
            drain.write_file(woken, PATH)
            drain.write_file(template, PATH)
            real = [stale.real_stale_pin(woken), stale.real_stale_pin(template)]
            test.record("real_pins", real)

        with test.phase("a real pin with no copy: its upload cut, then only the worker's row deleted"):
            drain.block("object-store")
            no_copy_real = drain.bare_id(no_copy_resident.sandbox_id)
            stale.suspend_locally(no_copy_real)
            removed = seed.delete_node_sandbox_row(drain.node_name, no_copy_real)
            drain.restart_sandbox_manager()
            test.record(
                "no_copy_real_shape",
                {
                    "control_row": seed.control_row(no_copy_real),
                    "removed_node_row": removed,
                    "node_row_now": seed.node_row(drain.node_name, no_copy_real),
                    "live_copies": stale.live_copies(no_copy_real),
                },
            )
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("no pins seeded: what the cluster reads idle, and the holds read"):
            stale.idle("idle_0")
            stale.holds_reads("holds_0")

        with test.phase(f"{SMALL} pins: idle and the holds read"):
            seed_pins(SMALL, template.sandbox_id, "small")
            idle_small = stale.idle("idle_small")
            holds_small = stale.holds_reads("holds_small")

        with test.phase(f"{PINS} pins: idle and the holds read, then back to {SMALL}"):
            seed_pins(PINS - SMALL, template.sandbox_id, "large", MORE)
            idle_large = stale.idle("idle_large")
            holds_large = stale.holds_reads("holds_large")
            trim_more()

        with test.phase(f"drain with engine v2 until drained; its drained ticks at {SMALL} pins"):
            drain.drain()
            drain.expect_drained()
            drained_small = stale.drained_window("drained_small")

        with test.phase(f"{PINS} pins again: the drained ticks"):
            seed_pins(PINS - SMALL, template.sandbox_id, "large", MORE)
            drained_large = stale.drained_window("drained_large")

        with test.phase(":terminate: the decision, with every pin still in place"):
            expect_shape()
            before = stale.row_before_terminate(real)
            begun = stale.begin_reads()
            decision = stale.terminate_decision()
            decided = stale.end_reads("terminate_decision", begun)
            held = (
                stale.held_by_groups(decision.last_error)
                if (decision.last_error or "").startswith(TERMINATE_HELD_PREFIX)
                else {}
            )
            test.record("terminate_held_by", {"groups": held, "seeded": stale.seeded})
            # The controller names at most ten rows of each guard, by id: a
            # group is judged by the ids it names, a sample of the held rows.
            for group in ("bulk", "markerless"):
                named = held.get(group, []) + held.get(group + MORE, [])
                stale.check(f"{group}_pins_do_not_hold_terminate", not named,
                            f"the {group} pins held the terminate", held=named)
            no_copy_named = held.get("no_copy", []) + held.get("no_copy" + MORE, []) + held.get("real", [])
            if NO_COPY_AFTER_FIX == "holds":
                stale.check(
                    "no_copy_pins_hold_terminate_named",
                    not decision.dispatched and bool(no_copy_named),
                    "the no_copy pins didn't hold the terminate, named",
                    dispatched=decision.dispatched,
                    named=no_copy_named,
                    drain_last_error=decision.last_error,
                )

        with test.phase("every no_copy sandbox force-deleted through the admin API"):
            ids = (
                [no_copy_real]
                + seed.group_ids(stale.tag, "no_copy", limit=1000)
                + seed.group_ids(stale.tag, "no_copy" + MORE, limit=1000)
            )
            outcomes = {sandbox_id: force_delete(sandbox_id) for sandbox_id in ids}
            failed = {k: v for k, v in outcomes.items() if v["state"] != "succeeded"}
            test.record("no_copy_deletes", {"count": len(ids), "failed": failed})
            stale.check("no_copy_deleted", not failed, "a no_copy sandbox's force-delete didn't succeed",
                        failed=dict(list(failed.items())[:10]))

        with test.phase("the terminate goes through once they are gone"):
            if not decision.dispatched:
                decision = stale.terminate_decision()
            stale.check(
                "terminate_dispatched",
                decision.dispatched,
                "the terminate never dispatched the instance's termination",
                drain_last_error=decision.last_error,
                drain_phase=decision.phase,
                seconds=round(decision.seconds, 1),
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
                stale.expect_rows_after_node_gone(before)

        with test.phase("what each step read, against the pins"):
            stale.expect_flat_check(
                "holds_read", holds_small, idle_small, holds_large, idle_large, sizes=(SMALL, PINS)
            )
            stale.expect_flat_check(
                "drained_ticks", drained_small, idle_small, drained_large, idle_large,
                sizes=(SMALL, PINS),
            )
            stale.expect_bounded_check(
                "terminate_decision", decided, idle_large, seeded=PINS,
                cap_seconds=TERMINATE_DECISION_SECONDS,
            )
            if deleted:
                stale.expect_bounded_check(
                    "node_record_delete", deleted[0], idle_large, seeded=PINS,
                    cap_seconds=DELETE_CAP_SECONDS,
                )

        with test.phase("a wake of a deleted no_copy sandbox answers not found"):
            answer = no_copy_resident.lifecycle_answer("wake")
            test.record("wake_of_deleted", {"status": answer.status, "body": answer.body})
            stale.check("deleted_wake_not_found", answer.status == 404,
                        "a wake of a deleted no_copy sandbox didn't answer not found", status=answer.status)

        if decision.dispatched:
            with test.phase("the real pins wake on the other worker with their files"):
                stale.expect_wake_lands_elsewhere(woken, PATH)
                stale.expect_wake_lands_elsewhere(template, PATH)
                test.sandbox.wake()

        stale.expect_checks()
