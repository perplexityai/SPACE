"""A v2 drain preview reports what a drain would find on a worker, and changes nothing there."""

import time
from typing import Any, cast

import space_smoke as smoke
from space_smoke.capabilities import StoppableLifecycleSandbox
from space_smoke.drain_v2 import PENDING_RUNNING_FIELD, WAIT_HOLD


# The preview's plan, and that it seals, starts and writes nothing, are crate
# tests (`service/drain_node/tests.rs`); the admin endpoint's answers are
# `routes/admin/nodes/drain_preview/tests.rs`. This is the round trip on a
# real worker with no v2 drain of it recorded; a preview needs no drain. The
# preview models an evacuating drain, as past its deadline, so the running
# sandbox waits on its move rather than a hold. What can't move yet is an
# empty cache directory named for a sandbox nothing knows: sandbox-manager's
# inventory makes a quarantined row of it, which the run waits for, so the
# preview's verdict doesn't race the inventory, and the preview names it
# pending, since a sandbox is never blocked. A v2 drain never moves a
# stopped sandbox, so the preview lists the stopped one pending on work it
# doesn't drive, which is what `:drain` reads to refuse a worker holding
# one (`native.v2_drain_refuses_stopped_sandboxes`); this run never drains.
# Read typed readiness reasons, not pending display text. The run deletes
# the planted row and directory.
@smoke.scenario(
    "native.v2_drain_preview_changes_nothing",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=30,
    tier="manual",
    manual_reason="runs by name until the drain v2 scenarios have a record of consecutive clean runs on Kind",
)
def v2_drain_preview_changes_nothing(test: smoke.CommandSandboxFixture) -> None:
    """With no v2 drain of it recorded, a worker holds a started and a
    stopped sandbox and a sandbox it quarantined from a cache directory no
    sandbox owned. The admin preview, of an evacuating drain, reports the
    quarantined one pending and blocked, the started sandbox
    pending running and waiting on its move, never a hold, and the stopped
    one, which a drain never moves, pending, not running and waiting on
    nothing the drain drives (`external`): a drain could not finish yet.
    Right after it, the worker's sandbox-manager still holds both rows in
    their lifecycles. Afterwards nothing has moved: the started sandbox still
    runs, neither gained a snapshot, the node row has no drain phase, and a
    create and a start still land on the worker. Once the quarantined
    sandbox is removed, the preview no longer names it, and both sandboxes
    are still in their lifecycles, on the worker too, with no new
    snapshot."""

    drain = test.drain_v2

    with test.phase("pin a worker before creating residents or a pool slot"):
        drain.pin_to_resident_worker(away_from_fixture=True)
        drain.give_fake_instance()
        running = drain.create_resident()
        drain.expect_lifecycles({running.sandbox_id: "started"})

    with test.phase("a real unclaimed warm-pool VM is clean and not evicted by the check"):
        with drain.readiness_warm_slot() as (config_id, candidate):
            report = drain.preview()
            test.verify(
                report.get("verdict") == "clean" and report.get("warm_pool_evictions") == 1,
                "an ordinary resident plus a ready unclaimed pool VM did not read clean",
                report=report,
            )
            test.verify(
                drain.warm_slot(config_id) == candidate
                and not drain.unschedulable()
                and drain.drain_phase() is None,
                "the readiness check changed the pool VM or worker",
                candidate=candidate,
            )
            claimed = drain.create_resident()
            drain.expect_slot_claim(claimed, candidate)
            drain.expect_lifecycles({claimed.sandbox_id: "started"})
            report = drain.preview()
            claimed_entry = drain.pending_entries(report).get(drain.bare_id(claimed.sandbox_id))
            test.verify(
                report.get("verdict") == "clean"
                and claimed_entry is not None and claimed_entry.get(PENDING_RUNNING_FIELD) is True,
                "a bound pool claim did not become normal running evacuation work",
                report=report,
            )

    with test.phase("stop a second sandbox on the pinned worker"):
        stopped = cast(StoppableLifecycleSandbox, drain.create_resident())
        stopped.stop()
        drain.expect_lifecycles({running.sandbox_id: "started", stopped.sandbox_id: "stopped"})
        full_before = drain.ready_snapshots(running.sandbox_id)
        disk_before = drain.disk_snapshot_ids(stopped.sandbox_id)

    with test.phase("the worker quarantines a cache directory no sandbox owns"):
        orphan, removal = drain.plant_quarantined_sandbox()

        def quarantined_pending(report: dict[str, Any]) -> bool:
            return orphan in drain.pending_entries(report)

    with test.phase("preview: the quarantined sandbox pending, and what an evacuating drain would find"):
        report: dict[str, Any] = {}
        deadline = time.monotonic() + 60
        while not quarantined_pending(report := drain.preview()):
            test.verify(
                time.monotonic() < deadline,
                "the preview never reported the quarantined sandbox pending",
                report=report,
                quarantined=orphan,
            )
            test.wait(5)
        test.record("preview", report)
        codes = {reason.get("code") for reason in report.get("reasons", [])}
        test.verify(
            report.get("verdict") == "not_clean" and {"stopped", "quarantined"} <= codes,
            "stopped or quarantined sandboxes did not block readiness",
            report=report,
        )
        drain.expect_node_lifecycles({running.sandbox_id: "started", stopped.sandbox_id: "stopped"})
        entries = drain.pending_entries(report)
        started_entry = entries.get(drain.bare_id(running.sandbox_id))
        stopped_entry = entries.get(drain.bare_id(stopped.sandbox_id))
        # An evacuating drain holds nothing: the started sandbox waits on its
        # suspend, or on an artifact producer in flight on it.
        test.verify(
            started_entry is not None
            and started_entry.get("wait") != WAIT_HOLD
            and started_entry.get(PENDING_RUNNING_FIELD) is True,
            "the preview didn't report the started sandbox pending, running and not held",
            pending=entries,
        )
        test.verify(
            drain.stopped_pending(report, stopped.sandbox_id),
            "the preview didn't report the stopped sandbox pending, external and not running",
            stopped=stopped_entry,
            pending=entries,
        )
        test.verify(
            not drain.finished(report),
            "the preview reported a drain able to finish with residents still to move",
            report=report,
        )

    with test.phase("nothing moved: no suspend, no backup, no drain phase"):
        drain.expect_lifecycles({running.sandbox_id: "started", stopped.sandbox_id: "stopped"})
        observed = drain.run_on(running, "true")
        test.verify(observed.exit_code == 0, "the started sandbox stopped running after the preview")
        test.verify(
            drain.ready_snapshots(running.sandbox_id) == full_before
            and drain.disk_snapshot_ids(stopped.sandbox_id) == disk_before,
            "a preview left a snapshot behind",
            full_before=full_before,
            disk_before=disk_before,
        )
        test.verify(drain.drain_phase() is None, "a preview put the worker in a drain phase")

    with test.phase("the worker is not sealed: a create and a start land on it"):
        created = drain.create_resident()
        observed = drain.run_on(created, "true")
        test.verify(observed.exit_code == 0, "a sandbox created after the preview didn't run")
        stopped.start()
        drain.expect_lifecycles({stopped.sandbox_id: "started"})

    with test.phase("remove the quarantined sandbox: the preview no longer reports it"):
        removal.release()
        report = drain.preview()
        test.verify(
            orphan not in drain.pending_entries(report)
            and all(entry.get("sandbox_id") != orphan for entry in report.get("blocked", [])),
            "the preview still names the removed sandbox",
            report=report,
        )
        lifecycles = {running.sandbox_id: "started", stopped.sandbox_id: "started"}
        drain.expect_lifecycles(lifecycles)
        drain.expect_node_lifecycles(lifecycles)
        test.verify(
            drain.ready_snapshots(running.sandbox_id) == full_before
            and drain.disk_snapshot_ids(stopped.sandbox_id) == disk_before,
            "a preview left a snapshot behind",
            full_before=full_before,
            disk_before=disk_before,
        )
