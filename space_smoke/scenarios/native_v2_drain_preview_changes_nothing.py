"""A v2 drain preview reports what a drain would find on a worker, and changes nothing there."""

import json
import time
from dataclasses import asdict
from typing import Any, cast

import space_smoke as smoke
from space_smoke.capabilities import StoppableLifecycleSandbox
from space_smoke.drain_v2 import PENDING_RUNNING_FIELD, WAIT_HOLD

# The restore-ownership TTL (300 s) a just-stopped sandbox's execution row
# counts as a restore in flight for, with room for the stop itself.
STOP_SETTLE_SECONDS = 420


# The preview's plan, and that it seals, starts and writes nothing, are crate
# tests (`service/drain_node/tests.rs`); the admin endpoint's answers are
# `routes/admin/nodes/drain_preview/tests.rs`. This is the round trip on a
# real worker with no v2 drain of it recorded; a preview needs no drain. The
# preview models an evacuating drain, as past its deadline, so the running
# sandbox waits on its move rather than a hold. What can't move yet is an
# empty cache directory named for a sandbox nothing knows: sandbox-manager's
# inventory makes a quarantined row of it. Readiness names it in both
# the preview plan and the typed reasons. A v2 drain never moves a stopped
# sandbox: the node lists it pending on work the drain doesn't drive, and
# readiness names it a `stopped` reason. The stopped resident joins after the
# clean check, which it would spoil, and until its execution row ages out the
# preview answers 409 `lifecycle_settling`, which the run waits out. This run
# never drains; stopped sandbox
# admission is covered by `native.v2_drain_refuses_stopped_sandboxes`.
# Unchanged rows and snapshots don't show the stopped rootfs still boots, so
# the run starts it last, after every snapshot comparison: a start may write.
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
    A stopped resident and a quarantined orphan make readiness not clean,
    each named by a typed reason; the stopped one is listed pending, not
    running and waiting on nothing the drain drives (`external`).
    Preview still leaves the running sandbox in place and does not start a
    drain: both residents stay in their lifecycles, on the control plane and
    on the worker, and neither gains a snapshot. The stopped resident then
    starts on the same worker and runs a command: the preview left its rootfs
    bootable."""

    drain = test.drain_v2

    with test.phase("pin a worker before creating residents or a pool slot"):
        drain.pin_to_resident_worker(away_from_fixture=True)
        drain.give_fake_instance()
        running = drain.create_resident()
        drain.expect_lifecycles({running.sandbox_id: "started"})

    shape = smoke.KindWarmPoolConfig(vcpu=2, memory_mib=1024)
    with drain.readiness_warm_slot(shape) as (selection, candidate):
        full_before = drain.ready_snapshots(running.sandbox_id)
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

    with test.phase("pin a stopped resident beside the started one"):
        stopped = cast(StoppableLifecycleSandbox, drain.create_resident())
        stopped.stop()
        resident_lifecycles = {running.sandbox_id: "started", stopped.sandbox_id: "stopped"}
        drain.expect_lifecycles(resident_lifecycles)
        disk_before = {
            sandbox_id: drain.disk_snapshot_ids(sandbox_id) for sandbox_id in resident_lifecycles
        }

        def disk_unchanged() -> bool:
            return all(
                drain.disk_snapshot_ids(sandbox_id) == ids for sandbox_id, ids in disk_before.items()
            )

    with test.phase("the worker quarantines a cache directory no sandbox owns"):
        orphan, removal = drain.plant_quarantined_sandbox()

        def quarantined_pending(report: dict[str, Any]) -> bool:
            return orphan in drain.pending_entries(report)

    with test.phase("preview: the quarantined sandbox pending, and what an evacuating drain would find"):
        report = drain.settled_preview(timeout=STOP_SETTLE_SECONDS)
        deadline = time.monotonic() + 60
        while not quarantined_pending(report):
            test.verify(
                time.monotonic() < deadline,
                "the preview never reported the quarantined sandbox pending",
                report=report,
                quarantined=orphan,
            )
            test.wait(5)
            report = drain.preview()
        test.record("preview", report)
        codes = {reason.get("code") for reason in report.get("reasons", [])}
        test.verify(
            report.get("verdict") == "not_clean" and "quarantined" in codes,
            "the quarantined sandbox did not block readiness",
            report=report,
        )
        stopped_codes = {
            reason.get("code")
            for reason in report.get("reasons", [])
            if reason.get("sandbox_id") == drain.bare_id(stopped.sandbox_id)
        }
        test.verify(
            "stopped" in stopped_codes,
            "readiness did not name the stopped sandbox a stopped reason",
            reasons=report.get("reasons"),
        )
        drain.expect_node_lifecycles(resident_lifecycles)
        entries = drain.pending_entries(report)
        started_entry = entries.get(drain.bare_id(running.sandbox_id))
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
            stopped=entries.get(drain.bare_id(stopped.sandbox_id)),
            pending=entries,
        )
        test.verify(
            not drain.finished(report),
            "the preview reported a drain able to finish with residents still to move",
            report=report,
        )

    with test.phase("nothing moved: no suspend, no backup, no drain phase"):
        drain.expect_lifecycles(resident_lifecycles)
        drain.expect_node_lifecycles(resident_lifecycles)
        observed = drain.run_on(running, "true")
        test.verify(observed.exit_code == 0, "the started sandbox stopped running after the preview")
        test.verify(
            drain.ready_snapshots(running.sandbox_id) == full_before and disk_unchanged(),
            "a preview left a snapshot behind",
            full_before=full_before,
            disk_before=disk_before,
        )
        test.verify(drain.drain_phase() is None, "a preview put the worker in a drain phase")

    with test.phase("the worker is not sealed: a create lands on it"):
        created = drain.create_resident()
        observed = drain.run_on(created, "true")
        test.verify(observed.exit_code == 0, "a sandbox created after the preview didn't run")

    with test.phase("remove the quarantined sandbox: the preview no longer reports it"):
        removal.release()
        report = drain.preview()
        test.verify(
            report.get("verdict") != "unknown",
            "the preview could not establish readiness after the removal",
            report=report,
        )
        test.verify(
            orphan not in drain.pending_entries(report)
            and all(entry.get("sandbox_id") != orphan for entry in report.get("blocked", [])),
            "the preview still names the removed sandbox",
            report=report,
        )
        lifecycles = {**resident_lifecycles, created.sandbox_id: "started"}
        drain.expect_lifecycles(lifecycles)
        drain.expect_node_lifecycles(lifecycles)
        test.verify(
            drain.ready_snapshots(running.sandbox_id) == full_before and disk_unchanged(),
            "a preview left a snapshot behind",
            full_before=full_before,
            disk_before=disk_before,
        )

    with test.phase("the stopped sandbox still boots on the worker after the preview"):
        stopped.start()
        lifecycles = {**lifecycles, stopped.sandbox_id: "started"}
        drain.expect_lifecycles(lifecycles)
        drain.expect_node_lifecycles(lifecycles)
        observed = drain.run_on(stopped, "true")
        test.verify(observed.exit_code == 0, "the stopped sandbox didn't run after its start")
