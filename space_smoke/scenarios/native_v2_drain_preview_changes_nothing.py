"""A v2 drain preview reports what a drain would find on a worker, and changes nothing there."""

import json
import time
from dataclasses import asdict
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
# inventory makes a quarantined row of it. Readiness names it in both
# the preview plan and the typed reasons. A v2 drain never moves a
# stopped sandbox, so the preview lists the stopped one pending on work it
# doesn't drive, which is what `:drain` reads to refuse a worker holding
# one (`native.v2_drain_refuses_stopped_sandboxes`); this run never drains.
# Read typed readiness reasons, not pending display text. The run deletes
# the planted row and directory.
@smoke.scenario(
    "native.v2_drain_preview_changes_nothing",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    backends=("kind",),
    timeout_minutes=30,
    tier="manual",
    manual_reason="runs by name until the drain v2 scenarios have a record of consecutive clean runs on Kind",
)
def v2_drain_preview_changes_nothing(test: smoke.CommandSandboxFixture) -> None:
    """Readiness is clean with a running resident and an unclaimed ready warm
    slot. Preview leaves the slot available to claim on the same worker.
    A stopped resident and a quarantined orphan make readiness not clean.
    Preview still leaves the sandboxes in place and does not start a drain."""

    drain = test.drain_v2

    with test.phase("pin a worker before creating residents or a pool slot"):
        drain.pin_to_resident_worker(away_from_fixture=True)
        drain.give_fake_instance()
        running = drain.create_resident()
        drain.expect_lifecycles({running.sandbox_id: "started"})

    shape = smoke.KindWarmPoolConfig(vcpu=2, memory_mib=1024)
    with drain.readiness_warm_slot(shape) as (selection, candidate):
        with test.phase("a real unclaimed warm-pool VM is clean and not evicted by the check"):
            report = drain.preview()
            test.verify(
                report.get("verdict") == "clean" and report.get("warm_pool_evictions") == 1,
                "an ordinary resident plus a ready unclaimed pool VM did not read clean",
                report=report,
            )
            test.verify(
                drain.warm_slot(selection.config_id) == candidate
                and not drain.unschedulable()
                and drain.drain_phase() is None,
                "the readiness check changed the pool VM or worker",
                candidate=asdict(candidate),
            )
        with test.phase("ECW create claims that exact warm VM"):
            # Default Kind does not enable pool claims on the Native create route.
            metadata = {"space.resources": json.dumps(asdict(shape))}
            with test.ecw_pool_claim(selection.template, metadata) as claimed:
                drain.expect_slot_claim(claimed, candidate)
                drain.expect_lifecycles({claimed: "started"})
                report = drain.preview()
                claimed_entry = drain.pending_entries(report).get(drain.bare_id(claimed))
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
