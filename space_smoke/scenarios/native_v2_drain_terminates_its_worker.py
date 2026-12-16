"""A drained v2 worker is terminated through its instance while a resident suspended there before the drain still names it, the drain lets the node go with no tombstone, and that resident wakes once the node is gone with its memory intact."""

import os

import space_smoke as smoke
from space_smoke.runtime import SmokeConfigurationError

PATH = "/tmp/space-smoke-v2-terminate.txt"
FILL_MIB = 64
# The restore-source hard pin for the run (`on` or `off`); unset leaves the
# bench's standing value. Either way the run records what each API process
# runs.
RESTORE_SOURCE_PIN_VARIANT_ENV = "SPACE_SMOKE_V2_TERMINATE_RESTORE_SOURCE_PIN"


def restore_source_pin_variant() -> bool | None:
    raw = os.environ.get(RESTORE_SOURCE_PIN_VARIANT_ENV, "").strip()
    if not raw:
        return None
    if raw not in ("on", "off"):
        raise SmokeConfigurationError(f"{RESTORE_SOURCE_PIN_VARIANT_ENV} must be on or off, not {raw!r}")
    return raw == "on"


# `native.v2_drain_evacuates_every_resident` is the drain. This is what follows
# it, as production runs it (`space_smoke.drain_v2`): `:terminate` checks the
# node's `done` report with a fresh `DrainNode` call; rows that still name the
# node don't hold it. The controller fences the instance, and its `aws`
# terminator asks Kind's fake EC2 to terminate exactly it and records the
# dispatch. The harness then stops the worker and deletes its Node; once EC2
# says the instance is terminated and a GET finds the Node gone, the drain
# finds the suspended resident's row still naming the node and lets the node
# go instead of deleting its row, with no tombstone. The worker comes back as
# a same-name replacement; what it found is recorded as `after_terminate`. A worker holding a stopped sandbox
# never gets here: a v2 drain neither moves one nor terminates its node
# (`native.v2_drain_refuses_stopped_sandboxes`). It stops a worker, so it runs
# only by name.
#
# The started resident is the drain's own evacuation: the node suspends it,
# and a wake lands it on the other worker before the terminate. The other
# resident is a pin the drain finds already there: it is suspended on the
# worker before the drain starts, so its row still names the worker. A
# drain alone releases no pin: at `drained`, and after the started one's
# wake, its row and its execution rows are as they were before the drain
# (`expect_pinned_as_before`). `:terminate` writes no sandbox row either: at
# the dispatch the row and its executions are still as they were. The let-go
# retires its active executions on the node as `forgotten` and leaves its row
# pinned (`expect_pinned_after_let_go`). Being reported and counted evacuated
# is accounting only, since a row still pinned can be both. Once the node is
# let go and its Node gone, its wake still names that node as the restore's
# source, which the restore-source hard pin turns into a required shortlist:
# the run takes the pin on or off from
# `SPACE_SMOKE_V2_TERMINATE_RESTORE_SOURCE_PIN`, on every process that
# renders a restore pod, the controller's dispatcher included, and reads the
# woken pod's node affinity: on, every required term names a node by
# `metadata.name`; off, none does. Its memory is random tmpfs content, filled
# and digested before its suspend, which only a restore of that suspended VM
# brings back.
@smoke.scenario(
    "native.v2_drain_terminates_its_worker",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    rerun_environment=(RESTORE_SOURCE_PIN_VARIANT_ENV,),
    # A re-registration, two suspends and wakes, the drained edge, the
    # terminate, the replacement and, with the pin set, two API rollouts on a
    # slow KVM bench.
    timeout_minutes=45,
    tier="manual",
    manual_reason="stops a Kind worker and replaces it, too invasive for the per-merge set",
)
def v2_drain_terminates_its_worker(test: smoke.CommandSandboxFixture) -> None:
    """A worker under a fake AWS instance holds a started resident and one
    already suspended there, holding memory, whose row still names the
    worker. A v2 drain suspends the started one and reaches `drained`,
    leaving the suspended one's pin as it was: its row still names the
    worker, and its execution rows are unchanged. A wake lands the started
    one on the other worker. The worker is then `:terminate`d: the
    controller fences the instance on its report alone, writing nothing of
    the suspended one's row, and records the dispatch of its termination
    through the fake EC2; once the worker is stopped and EC2 says the
    instance is terminated, the drain finds that row still naming the node
    and lets the node go with no tombstone, retiring its active executions
    there. The suspended resident's row still names the node; with the Node
    gone, a wake brings it back
    with the memory it held before its suspend, its restore pod's node
    affinity showing the restore-source hard pin the run set. The worker
    comes back under the same name with a new instance. The first resident's
    file is intact."""

    drain = test.drain_v2

    pin = restore_source_pin_variant()
    with drain.v2_controller(aws=True), drain.restore_source_pin(pin):
        with test.phase("pin the worker the fixture is not on, under a fake AWS instance"):
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()

        with test.phase("pin a started resident to it, and one suspended there holding memory"):
            woken = drain.create_resident()
            kept = drain.create_resident()
            drain.write_file(woken, PATH)
            digest = drain.fill_memory(kept, mib=FILL_MIB)
            test.record("kept_memory_digest", digest)
            kept.suspend()
            capture = drain.expect_new_capture(kept.sandbox_id)
            before_drain = drain.pins(kept)
            pinned = before_drain[0]
            test.record("kept_row_before_drain", pinned.__dict__)
            test.record("kept_node_state_before_drain", drain.node_state(kept.sandbox_id))
            test.verify(
                pinned.lifecycle == "suspended"
                and drain.node_id.lower()
                in {(node or "").lower() for node in (pinned.active_node_id, pinned.target_node_id)},
                "the suspended resident's row does not name the worker it was suspended on",
                row=pinned.__dict__,
                capture=capture.artifact_id,
            )
            test.sandbox.suspend()
            drain.release_other_worker()

        with test.phase("drain with engine v2 until drained: the suspended resident's pin is kept"):
            drain.drain()
            report = drain.expect_drained()
            test.record("kept_row_at_drained", drain.expect_pinned_as_before(kept, before_drain).__dict__)
            drain.expect_evacuated(report, [woken.sandbox_id, kept.sandbox_id])
            drain.expect_suspended_unplaced(woken.sandbox_id)

        with test.phase("a wake lands the drained resident elsewhere; the suspended one stays pinned"):
            drain.wake_elsewhere(woken)
            drain.expect_pinned_as_before(kept, before_drain)

        def pinned_at_dispatch() -> None:
            test.record("kept_row_at_dispatch", drain.expect_pinned_as_before(kept, before_drain).__dict__)

        def wake_once_let_go() -> None:
            test.record("kept_row_once_let_go", drain.expect_pinned_after_let_go(kept, before_drain).__dict__)
            drain.wake_elsewhere(kept)
            drain.expect_restore_pod_affinity(kept.sandbox_id, pinned=pin)
            drain.expect_memory(kept, digest)

        with test.phase(
            ":terminate: the fence ignores the suspended resident's pin, the instance goes, the drain "
            "lets the node go; the suspended resident wakes, and a replacement returns"
        ):
            test.record(
                "let_go",
                drain.terminate_letting_go(
                    kept.sandbox_id, after_dispatch=pinned_at_dispatch, after_let_go=wake_once_let_go
                ),
            )

        with test.phase("the first resident's file survived"):
            drain.expect_file(woken, PATH)
            test.sandbox.wake()
