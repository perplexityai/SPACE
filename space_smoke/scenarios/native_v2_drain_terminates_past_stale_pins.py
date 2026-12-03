"""A v2 drain releases the stale pins of durable sandboxes and terminates their worker once those with no copy are deleted."""

import json
import time
from typing import Any

import space_smoke as smoke
from space_smoke.drain_v2 import STATUS_FENCE_FIELD, TICK_SECONDS
from space_smoke.drain_v2_stale_state import TERMINATE_HELD_PREFIX
from space_smoke.runtime import InconclusiveSmoke
from space_smoke.stale_state_seed import STALE_EXECUTION_AGE_SECONDS

PATH = "/tmp/space-smoke-v2-stale-pins.txt"
# The random memory each resident holds before its suspend, its digest read
# back after the wake: the restore read the sandbox's own capture.
MEMORY_MIB = 64
# The real durable pins beside the two woken ones: `bulk`, each with the
# marker of its own ready, live remote capture, and `markerless`, the same
# with its marker and placement clock cleared by the stale seed.
BULK = 3
MARKERLESS = 2
# The clones of one real durable pin, the pins with no copy anywhere. A
# clone never stands for a durable pin: a wake refuses a capture whose
# metadata names another sandbox, so no clone carries a copy a wake restores.
NO_COPY_CLONES = 3
# What the `no_copy` pins must do to the terminate once the terminate rule is
# fixed: it releases a pin only on proof that a wake picks a readable remote
# copy, so pins with none hold it, named, until they are deleted. The one
# place this is said; main's behaviour is recorded, not written here.
NO_COPY_AFTER_FIX = "holds"
# How long, once the drain is `drained`, the durable pins may take to be
# released before the terminate decision: several controller ticks. A build
# that keeps them pinned fails there.
RELEASE_SECONDS = 12 * TICK_SECONDS
# How long the force-delete of each `no_copy` sandbox may take.
DELETE_SECONDS = 300
_TERMINAL = ("succeeded", "failed", "canceled", "expired")


# The terminate rule is crate-tested (`node_drain/v2/tests.rs`,
# `drain_terminate/tests.rs`), and what the drain reads at scale belongs to
# the Postgres store tests. Here a worker under a fake instance carries, at
# small counts, the records a long-lived one does and lists none of them:
#
# - real durable pins: residents suspended until durable, then deleted on
#   the node only, so their rows still pin the worker, each with its own
#   ready, live remote capture: two woken ones, `BULK` more, and
#   `MARKERLESS` more whose marker and placement clock the stale seed then
#   clears (those two fields are seed-tier);
# - one real active record, the largest shape that keeps an active pointer:
#   a resident suspended until durable and deleted on the node only, then,
#   through the stale seed, `active_node_id` set back to the worker beside
#   the pin the suspend left, and an active `sandbox_k8s_executions` row put
#   back naming the worker: a stale active execution last updated past the
#   restore-ownership window, as one left by a dead process, with no
#   activation attempt open (those fields are seed-tier; its age is
#   `STALE_EXECUTION_AGE_SECONDS`, twelve of the 300 s windows); checked before
#   the drain as `suspended`, both pointers on the worker, that execution
#   active, both its clocks as seeded, no pod running, no open operation, the marker naming a ready
#   full snapshot with a live location (the newest ready full remote
#   capture, which the restore selectors read), and, once the node
#   reported, absent from the stored report itself;
# - `NO_COPY_CLONES` clones of a durable pin, in a synthetic organization,
#   with no snapshot: the only pins with no copy anywhere. A real one isn't
#   made: on main, a suspend whose upload is cut, with only the worker's row
#   of it then deleted, is re-adopted by the worker as `quarantined` from
#   the bytes and runtime it kept, so the row is not a pin with no copy.
#
# Each resident holds a guest file and `MEMORY_MIB` of random memory. Once
# the drain is `drained`, and before the terminate decision, every durable
# pin must be released within `RELEASE_SECONDS`: `suspended`, no target or
# active node and no placement clock, its marker (none for the markerless
# ones) and its ready, live capture as they were. A build that keeps them
# pinned fails there. No durable pin and not the active record may hold the
# terminate; the `no_copy` clones must do as `NO_COPY_AFTER_FIX` says, named
# by the sample of ids the held terminate lists. Every `no_copy` sandbox is
# then force-deleted through the admin API (never by the seed), which must
# leave no live row of it. Before the final `:terminate` the active record's
# row, marker, capture and execution are read: no fence yet, its marker and
# capture unchanged, both pointers and the placement clock NULL, lifecycle
# still `suspended`, and the same execution present but inactive. Then the
# terminate must be dispatched; once the worker stopped and before its node
# row is deleted, the active record names the worker in neither pointer and
# its execution is inactive. Once the node's row is gone, every durable pin
# and the active record read as `PIN_AFTER_NODE_GONE` says, and a real wake
# lands the two woken pins, the active record, and a sample bulk and
# markerless pin on the other worker, restored from its own capture (its
# pod's restore storage URI is that capture's) with its file and its memory
# digest. It stops a worker, so it runs only by name.
@smoke.scenario(
    "native.v2_drain_terminates_past_stale_pins",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=75,
    tier="manual",
    manual_reason="seeds stale pins and an active record on a Kind worker and terminates it",
)
def v2_drain_terminates_past_stale_pins(test: smoke.CommandSandboxFixture) -> None:
    """A worker under a fake instance carries real durable pins, markerless
    ones among them, a real active record and a few clones with no copy,
    none of which it lists. A v2 drain reaches `drained` and releases the
    durable pins, their markers and captures intact; they and the active
    record hold no `:terminate`, the `no_copy` clones do until each is
    force-deleted. The terminate is then dispatched, the active record is
    released before the fence, the durable rows read as
    `PIN_AFTER_NODE_GONE` says, and the real wakes, a sample bulk and
    markerless pin among them, restore each from its own capture on the
    other worker with its file and memory."""

    stale = test.drain_v2_stale
    drain = stale.drain
    seed = stale.seed
    control = stale.control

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

    def active_record() -> dict[str, Any]:
        row = seed.control_row(active)
        return {
            "row": row,
            "executions": seed.executions(active),
            "pods": [{"pod": pod.pod_name, "phase": pod.phase, "node": pod.node_name}
                     for pod in control.sandbox_pods(active)],
            "open_operations": seed.open_operations(active),
            "sources": seed.snapshot_sources(active),
            "live_copies": stale.live_copies(active),
            "fence": drain.status().get(STATUS_FENCE_FIELD),
        }

    def seeded_execution(record: dict[str, Any]) -> dict[str, Any] | None:
        return next((e for e in record["executions"] if e["id"] == execution_id), None)

    def expect_active_shape(*, released_ok: bool = False, clocks: bool = False) -> dict[str, Any]:
        """The active record as the seed left it; with `released_ok`, a
        release of it (both pointers and the clock NULL, the execution
        inactive) is the shape too, recorded as such. With `clocks`, the
        put-back execution must also read back as seeded: last updated at
        least `STALE_EXECUTION_AGE_SECONDS` ago, with no activation attempt
        open."""

        record = active_record()
        row, execution = record["row"], seeded_execution(record)
        released = released_ok and (
            row["active_node_id"] is None and row["target_node_id"] is None
            and row["placement_changed_at"] is None and execution is not None and not execution["active"]
        )
        record["released"] = released
        problems = [
            problem for problem, broken in (
                ("not suspended", row["lifecycle"] != "suspended"),
                ("active_node_id isn't the worker", not released and row["active_node_id"] != drain.node_id),
                ("target_node_id isn't the worker", not released and row["target_node_id"] != drain.node_id),
                ("the put-back execution isn't active on the worker",
                 not released and (execution is None or not execution["active"]
                                   or execution["k8s_node_name"] != drain.node_name)),
                ("the put-back execution wasn't last updated past the restore-ownership window",
                 clocks and (execution is None
                             or float(execution["updated_age_seconds"]) < STALE_EXECUTION_AGE_SECONDS)),
                ("the put-back execution has an activation attempt open",
                 clocks and (execution is None or bool(execution["activation_attempt_open"]))),
                ("a pod is running", any(pod["phase"] == "Running" for pod in record["pods"])),
                ("an operation owns the sandbox", bool(record["open_operations"])),
                ("the marker names no ready full snapshot with a live location",
                 not any(src["artifact"] == row["marker"] and src["state"] == "ready" and src["live_uris"]
                         for src in record["sources"])),
            ) if broken
        ]
        test.record("active_record_shape", {"record": record, "problems": problems})
        if problems:
            raise InconclusiveSmoke(f"the active record's shape doesn't hold: {problems}")
        return record

    with drain.v2_controller(aws=True):
        with test.phase("a worker under a fake instance, with real durable pins it holds nothing of"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            residents = drain.create_residents(3 + BULK + MARKERLESS)
            woken, template, active_resident = residents[:3]
            bulk_residents, markerless_residents = residents[3:3 + BULK], residents[3 + BULK:]
            for resident in residents:
                drain.write_file(resident, PATH)
            digests = drain.fill_memories(residents, mib=MEMORY_MIB)
            real = [stale.real_stale_pin(woken), stale.real_stale_pin(template)]
            bulk = [stale.real_stale_pin(resident) for resident in bulk_residents]
            markerless = [stale.real_stale_pin(resident) for resident in markerless_residents]
            test.record("real_pins", {"woken": real, "bulk": bulk, "markerless": markerless})

        with test.phase("the markerless pins: their marker and placement clock cleared"):
            for sandbox_id in markerless:
                test.verify(seed.clear_marker(sandbox_id), "the stale seed didn't clear a pin's marker",
                            sandbox_id=sandbox_id)
            durable = [*real, *bulk, *markerless]

        def expect_durable_shape() -> dict[str, dict[str, Any]]:
            rows = {sandbox_id: seed.control_row(sandbox_id) for sandbox_id in durable}
            copies = {sandbox_id: stale.live_copies(sandbox_id) for sandbox_id in durable}
            problems = {
                sandbox_id: row for sandbox_id, row in rows.items()
                if row["lifecycle"] != "suspended" or row["target_node_id"] != drain.node_id
                or row["active_node_id"] is not None or not copies[sandbox_id]
                or (sandbox_id in markerless) != (row["marker"] is None and row["placement_changed_at"] is None)
                or (sandbox_id not in markerless and copies[sandbox_id].get(str(row["marker"]), 0) < 1)
            }
            test.record("durable_pins_shape", {"rows": rows, "live_copies": copies, "problems": problems})
            if problems:
                raise InconclusiveSmoke(f"a durable pin's shape doesn't hold: {sorted(problems)}")
            return {sandbox_id: {"row": rows[sandbox_id], "live_copies": copies[sandbox_id]} for sandbox_id in durable}

        def expect_durable_released(pinned: dict[str, dict[str, Any]]) -> None:
            """Within `RELEASE_SECONDS`, every durable pin released with its
            marker and capture as `pinned` read them before the drain."""

            def problems_now() -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
                now = {
                    sandbox_id: {"row": seed.control_row(sandbox_id), "live_copies": stale.live_copies(sandbox_id)}
                    for sandbox_id in durable
                }
                wrong = {
                    sandbox_id: seen for sandbox_id, seen in now.items()
                    if seen["row"]["lifecycle"] != "suspended" or seen["row"]["target_node_id"] is not None
                    or seen["row"]["active_node_id"] is not None or seen["row"]["placement_changed_at"] is not None
                    or seen["row"]["marker"] != pinned[sandbox_id]["row"]["marker"]
                    or any(seen["live_copies"].get(artifact, 0) < 1 for artifact in pinned[sandbox_id]["live_copies"])
                }
                return now, wrong

            started = time.monotonic()
            now, wrong = problems_now()
            while wrong and time.monotonic() - started < RELEASE_SECONDS:
                test.wait(TICK_SECONDS)
                now, wrong = problems_now()
            test.record("durable_pins_at_decision", {
                "waited_seconds": round(time.monotonic() - started, 1), "pins": now, "not_released": sorted(wrong),
            })
            stale.check(
                "durable_pins_released_at_decision",
                not wrong,
                "once drained, a durable pin wasn't released (target and placement clock NULL) with its "
                "marker and capture intact before the terminate decision",
                not_released={sandbox_id: now[sandbox_id] for sandbox_id in wrong},
                before={sandbox_id: pinned[sandbox_id] for sandbox_id in wrong},
            )

        pinned = expect_durable_shape()

        with test.phase("a real active record: a durable pin, its active pointer and execution put back"):
            active = stale.real_stale_pin(active_resident)
            test.record("active_record_before_writes", active_record())
            pointed = seed.set_active_node(active, drain.node_id)
            execution_id = seed.reactivate_execution(active)
            test.record("active_record_seeded_fields",
                        {"active_node_id": drain.node_id if pointed else None, "execution_id": execution_id})
            test.verify(pointed and execution_id is not None,
                        "the stale seed didn't put back the active record's pointer and execution",
                        pointed=pointed, execution_id=execution_id)
            expect_active_shape(clocks=True)
            captures = {
                sandbox_id: sorted(uri for src in seed.snapshot_sources(sandbox_id) if src["state"] == "ready"
                                   for uri in src["live_uris"])
                for sandbox_id in [*durable, active]
            }
            test.record("captures", captures)

        with test.phase("clones of a durable pin with no copy"):
            stale.clone_no_copy(template.sandbox_id, "no_copy", NO_COPY_CLONES)
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("drain with engine v2 until drained; the node's report omits every seeded record"):
            drain.drain()
            drain.expect_drained()
            stored = json.dumps(drain.stored_report())
            listed = [sandbox_id for sandbox_id in [*durable, active] if sandbox_id in stored]
            test.record("listed_in_the_stored_report", listed)
            if listed:
                raise InconclusiveSmoke(f"the node's stored report lists seeded records: {listed}")

        with test.phase(":terminate: the decision, the durable pins released and every other record in place"):
            shape = seed.suspended_shape(stale.tag, drain.node_id)
            test.record("clones_at_decision", shape)
            intact = shape.get("no_copy") == {"total": NO_COPY_CLONES, "pinned": NO_COPY_CLONES, "durable": 0}
            if not intact:
                raise InconclusiveSmoke(f"the no_copy clones changed before the decision: {shape}")
            expect_durable_released(pinned)
            at_decision = expect_active_shape(released_ok=True)
            before = stale.row_before_terminate([*durable, active])
            decision = stale.terminate_decision()
            held = (
                stale.held_by_groups(decision.last_error)
                if (decision.last_error or "").startswith(TERMINATE_HELD_PREFIX)
                else {}
            )
            test.record("terminate_held_by", {"groups": held, "seeded": stale.seeded})
            # The controller names at most ten rows of each guard, by id: a
            # group is judged by the ids it names, a sample of the held rows.
            named = set(held.get("real", []))
            for group, ids in (("woken", real), ("bulk", bulk), ("markerless", markerless), ("active_record", [active])):
                stale.check(f"{group}_pins_do_not_hold_terminate", not named & set(ids),
                            f"the {group} pins held the terminate", held=sorted(named & set(ids)))
            no_copy_named = held.get("no_copy", [])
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
            ids = seed.group_ids(stale.tag, "no_copy", limit=100)
            outcomes = {sandbox_id: force_delete(sandbox_id) for sandbox_id in ids}
            failed = {k: v for k, v in outcomes.items() if v["state"] != "succeeded"}
            rows = drain.placements(ids)
            live = {k: v for k, v in rows.items() if v[0] != "deleted"}
            test.record("no_copy_deletes", {"count": len(ids), "failed": failed, "rows_after": rows})
            stale.check("no_copy_deleted", bool(ids) and not failed and not live,
                        "a no_copy sandbox's force-delete didn't succeed or left a live row",
                        failed=failed, live=live)

        with test.phase("before the final fence: the active record"):
            boundary = active_record()
            row, execution = boundary["row"], seeded_execution(boundary)
            test.record("active_record_before_fence", boundary)
            stale.check("no_fence_before_the_final_terminate", boundary["fence"] is None,
                        "the worker was fenced before the final :terminate", fence=boundary["fence"])
            stale.check(
                "marker_and_capture_unchanged_before_fence",
                row["marker"] == at_decision["row"]["marker"]
                and boundary["live_copies"].get(str(row["marker"]), 0) > 0,
                "the active record's marker or its ready, live capture changed before the fence",
                before=at_decision["row"]["marker"], marker=row["marker"], live_copies=boundary["live_copies"],
            )
            stale.check(
                "released_before_fence",
                row["lifecycle"] == "suspended" and row["active_node_id"] is None
                and row["target_node_id"] is None and row["placement_changed_at"] is None,
                "before the fence, the active record isn't suspended with both pointers and its clock NULL",
                row=row,
            )
            stale.check(
                "execution_retired_before_fence",
                execution is not None and not execution["active"],
                "before the fence, the active record's execution is gone or still active",
                execution=execution,
            )

        with test.phase("the terminate goes through once the no_copy sandboxes are gone"):
            if not decision.dispatched:
                # A held terminate keeps the node `terminating` and the next
                # tick tries it again: wait on that one rather than ask anew.
                in_flight = drain.drain_phase() == "terminating"
                retried = stale.terminate_decision(request=not in_flight)
                if in_flight:
                    retried.request = decision.request
                decision = retried
            stale.check(
                "terminate_dispatched",
                decision.dispatched,
                "the terminate never dispatched the instance's termination",
                drain_last_error=decision.last_error,
                drain_phase=decision.phase,
                seconds=round(decision.seconds, 1),
            )

        if decision.dispatched:
            with test.phase("the worker stops; the drain deletes the node's row"):
                stages: dict[str, dict[str, Any]] = {}

                def on_step(step: str) -> None:
                    stages[step] = active_record()

                stale.finish(decision, on_step=on_step)
                test.record("active_record_after_fence", stages)
                stopped = stages.get("worker_stopped") or {}
                row, execution = stopped.get("row") or {}, seeded_execution(stopped) if stopped else None
                stale.check(
                    "active_record_released_before_node_row_deleted",
                    drain.node_id not in (row.get("active_node_id"), row.get("target_node_id"))
                    and execution is not None and not execution["active"],
                    "once the worker stopped, before its node row went, the active record still named it "
                    "or its execution was gone or still active",
                    row=row, execution=execution,
                )
                stale.expect_rows_after_node_gone(before)

        if decision.dispatched:
            with test.phase("the woken pins, the active record and a bulk and markerless sample wake elsewhere"):
                for resident in (woken, template, active_resident, bulk_residents[0], markerless_residents[0]):
                    stale.expect_wake_lands_elsewhere(resident, PATH)
                    bare = drain.bare_id(resident.sandbox_id)
                    running = [
                        pod.restore_storage_uri for pod in control.sandbox_pods(bare)
                        if pod.phase == "Running" and not pod.deleting
                    ]
                    stale.check(
                        f"woke_from_its_capture_{bare}",
                        len(running) == 1 and running[0] in captures[bare],
                        "the woken sandbox's pod doesn't restore from the sandbox's own capture",
                        restore_storage_uris=running, captures=captures[bare],
                    )
                    drain.expect_memory(resident, digests[resident.sandbox_id])
                test.sandbox.wake()

        stale.expect_checks()
