"""A v2 drain holds a worker's cache directory that no sandbox row owns until the worker adopts it, and finishes once it is gone."""

import time
from typing import Any

import space_smoke as smoke
from space_smoke.drain_v2 import REPORT_SECONDS, VIEW_REPORTED_FIELD, WAIT_EXTERNAL, timestamp_seconds
from space_smoke.runtime import InconclusiveSmoke, run_concurrently

# The drain's hold: long enough that the held resident keeps the drain open
# while the directory is planted, adopted and removed.
LONG_HOLD_SECONDS = 60 * 60
# How far ahead the shortened deadline lands once the directory is gone.
SHORT_AHEAD_SECONDS = 20
# How long the worker may take to adopt the planted directory: its next
# inventory pass (60 s) with room for a slow bench, as
# `plant_quarantined_sandbox` waits.
ADOPT_SECONDS = 300


# The fold of a cache directory with no row into a `DrainPending` entry that
# waits on `external`, the `DrainBlocked` answer for a cache the node can't
# verify, and the adoption that ends the hold are crate tests
# (`service/drain_node/tests.rs`). This is the seam on a real worker, whose
# cache is a btrfs subvolume under the mount the node verifies: an empty
# directory named for a sandbox nothing knows, planted while the drain is
# already reporting, is named pending, waiting on `external`, in a report
# made while the worker still has no row for it; sandbox-manager's inventory
# then makes a quarantined row of it on its next pass, under the seal; and
# once that row and the directory are removed, the drain no longer names it
# and reaches `drained` past its deadline. Inventory runs every 60 s and the
# drain reports every 5 s tick, so a report usually names the directory
# before the row exists; when inventory wins, the run has nothing to assert
# about the rowless hold and is inconclusive. A pending entry's reason is
# display text, so the run reads only which sandboxes are pending and what
# each waits on.
@smoke.scenario(
    "native.v2_drain_holds_a_rowless_cache_directory",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=30,
    tier="manual",
    manual_reason="runs by name until the drain v2 scenarios have a record of consecutive clean runs on Kind",
)
def v2_drain_holds_a_rowless_cache_directory(test: smoke.CommandSandboxFixture) -> None:
    """A v2 drain, with an hour's hold, of a worker holding a started
    resident reports under the drain. A cache directory named for a sandbox
    nothing knows, made on that worker while the drain reports, is named
    pending, waiting on `external`, in a report the drain made while the
    worker's sandbox-manager held no row for it, and the drain stays
    `draining`. The worker's inventory then makes a quarantined row of it,
    and the drain still names it pending. Once the row and the directory are
    removed, the drain no longer names it; with the deadline brought in, the
    node suspends the resident and the drain reaches `drained`, and a wake
    lands the resident on the other worker with its memory intact."""

    drain = test.drain_v2

    with drain.v2_controller():
        with test.phase("pin a started resident to one worker"):
            sandboxes, lifecycles, digests = drain.pin_residents({"started": 1})
            residents = {drain.bare_id(sandbox_id) for sandbox_id in lifecycles}

        with test.phase("drain with an hour's hold: the node reports under the drain"):
            drain.drain(hold=LONG_HOLD_SECONDS)
            drain.wait_for_reported()
            for sandbox_id in lifecycles:
                drain.expect_held(sandbox_id)

        with test.phase("a cache directory with no row: the drain names it pending, waiting on external"):

            def rowless_entry() -> tuple[str, dict[str, Any], dict[str, Any]] | None:
                """The first stored report naming a sandbox other than the
                residents pending on `external` while the worker holds no
                row for it; None once the worker holds a row for every such
                sandbox a report names first."""

                deadline = time.monotonic() + ADOPT_SECONDS + REPORT_SECONDS
                while time.monotonic() < deadline:
                    report = drain.report()
                    if drain.reported(report):
                        others = {
                            sandbox_id: entry
                            for sandbox_id, entry in drain.pending_entries(report).items()
                            if sandbox_id not in residents
                        }
                        for sandbox_id, entry in others.items():
                            # Read after the report: a row, once made, stays
                            # until the run removes it, so no row now means
                            # none when the node made the report.
                            state = drain.node_state(sandbox_id)
                            if state is None and entry.get("wait") == WAIT_EXTERNAL:
                                return sandbox_id, entry, report
                            if state is not None:
                                return None
                    test.wait(1)
                return None

            # The plant returns once the worker has made a quarantined row of
            # the directory; the watch reads the reports meanwhile.
            planted, rowless = run_concurrently([drain.plant_quarantined_sandbox, rowless_entry])
            if isinstance(planted, BaseException):
                raise planted
            if isinstance(rowless, BaseException):
                raise rowless
            orphan, removal = planted
            # The plant saw the quarantined row by now; a report stored after
            # this was made with the row there.
            adopted_by = time.time()
            test.record("planted_sandbox", orphan)
            if rowless is None:
                raise InconclusiveSmoke(
                    "the worker adopted the planted directory before a report named it without a row"
                )
            named, entry, report = rowless
            test.record("rowless_report", report)
            test.verify(
                named == orphan,
                "the drain named a sandbox without a row that the run didn't plant",
                named=named,
                planted=orphan,
                entry=entry,
            )
            drain.expect_nothing_blocked_per_sandbox(report)
            test.verify(
                not drain.finished(report) and drain.drain_phase() == "draining",
                "the drain finished, or left draining, with a cache directory no row owns",
                report=report,
                drain_phase=drain.drain_phase(),
            )

        with test.phase("the worker adopts the directory under the seal; the drain still names it"):
            test.verify(
                drain.node_state(orphan) == "quarantined",
                "the worker holds no quarantined row for the planted directory",
                state=drain.node_state(orphan),
            )
            report = drain.wait_for_report(
                lambda report: drain.reported(report)
                and (timestamp_seconds(report.get(VIEW_REPORTED_FIELD)) or 0) > adopted_by
                and orphan in drain.pending_entries(report),
                "no report made once the worker held the row still named the adopted sandbox",
                timeout=2 * REPORT_SECONDS,
            )
            test.record("adopted_report", report)
            drain.expect_nothing_blocked_per_sandbox(report)

        with test.phase("the row and the directory removed: the drain no longer names it"):
            removal.release()
            report = drain.wait_for_report(
                lambda report: drain.reported(report)
                and orphan not in drain.pending_entries(report)
                and all(entry.get("sandbox_id") != orphan for entry in report.get("blocked", [])),
                "the drain still names the removed sandbox",
                timeout=2 * REPORT_SECONDS,
            )
            test.record("removed_report", report)
            test.verify(
                set(drain.pending_entries(report)) >= residents,
                "the drain stopped holding its resident before the deadline",
                report=report,
            )

        with test.phase("past the brought-in deadline the drain drains"):
            drain.bring_deadline_to(SHORT_AHEAD_SECONDS)
            drain.wait_past_deadline()
            for sandbox_id in lifecycles:
                drain.expect_suspended_by_the_node(sandbox_id)
            report = drain.expect_drained()
            drain.expect_evacuated(report, lifecycles)
            drain.expect_all_evacuated(lifecycles)
            drain.wake_all_elsewhere(sandboxes, digests)
            test.sandbox.wake()

        with test.phase("undrain: the drain is cancelled on the node"):
            drain.undrain_and_expect_cancelled()
