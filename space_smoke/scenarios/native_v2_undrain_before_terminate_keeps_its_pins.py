"""A v2 drain alone releases no pin: a resident suspended on the worker before the drain still names it at `drained` with its execution rows unchanged, and after an undrain with no `:terminate` too; its wake brings its memory back."""

import space_smoke as smoke

FILL_MIB = 64


# `native.v2_undrain_unseals_the_worker` undrains while its drain holds the
# resident running. Here the drain, due now, reaches `drained` first. Its
# resident was suspended on the worker before the drain started, so its row
# still names the worker: a pin the drain finds already there, which only
# `:terminate` releases (`native.v2_drain_terminates_its_worker`). A drain
# alone writes no sandbox row and retires no execution; the same guarantee
# on Postgres, with a repair batch refused for a node listed `draining` or
# `drained`, is a store test
# (`an_undrain_before_terminate_leaves_every_pin_as_it_was`), and the check
# under the node's lock of a batch listed `terminating` that finds the row
# `draining` or `drained` is the "listed terminating, row draining" and
# "listed terminating, row drained" cases of
# `a_repair_batch_releases_only_under_the_listed_unfenced_clean_drain`, both
# in `node_drain/store/v2_sink/tests.rs`. This is a drained node's undrain on
# real workers, with no `:terminate`. The wake may land on either worker,
# the undrained one included, where sandbox-manager restores from the
# suspend files still in its cache when they are there: where it lands, and
# how, is not this run's to judge, only that the memory is the resident's.
@smoke.scenario(
    "native.v2_undrain_before_terminate_keeps_its_pins",
    api_surfaces=("native",),
    substrates=("kubernetes",),
    timeout_minutes=30,
    tier="manual",
    manual_reason="kept manual until it has several consecutive clean runs on Kind, after which it can join the per-merge set",
)
def v2_undrain_before_terminate_keeps_its_pins(test: smoke.CommandSandboxFixture) -> None:
    """A resident holding memory is suspended on a worker, its row still
    naming the worker, its row and execution rows recorded. A v2 `:drain`,
    due now, of the worker reaches `drained` and leaves the resident's pin
    as it was: its row is suspended with the same placement, naming the
    worker, and its execution rows are the same rows in the same states. The
    worker is then `:undrain`ed with no `:terminate`: the controller cancels
    the drain on the node and uncordons it, and a preview of it succeeds.
    The pin and the execution rows are still as before the drain. A wake
    brings the resident back with its memory intact."""

    drain = test.drain_v2

    with drain.v2_controller():
        with test.phase("suspend a resident holding memory on one worker; its row still names it"):
            # A v2 drain needs the node's instance recorded; re-registering
            # under a fake one deletes the pods there, so the fixture's
            # worker is left alone.
            drain.pin_to_resident_worker(away_from_fixture=True)
            drain.give_fake_instance()
            resident = drain.create_resident()
            digest = drain.fill_memory(resident, mib=FILL_MIB)
            test.record("resident_memory_digest", digest)
            resident.suspend()
            capture = drain.expect_new_capture(resident.sandbox_id)
            before_drain = drain.pins(resident)
            row, executions = before_drain
            test.record("row_before_drain", row.__dict__)
            test.record("executions_before_drain", [each.__dict__ for each in executions])
            test.verify(
                row.lifecycle == "suspended"
                and drain.node_id.lower()
                in {(node or "").lower() for node in (row.active_node_id, row.target_node_id)},
                "the suspended resident's row does not name the worker it was suspended on",
                row=row.__dict__,
                capture=capture.artifact_id,
            )
            drain.release_other_worker()

        with test.phase("drain with engine v2, due now, until drained: the pin is kept"):
            drain.drain()
            drain.expect_drained()
            test.record("row_at_drained", drain.expect_pinned_as_before(resident, before_drain).__dict__)

        with test.phase("undrain with no terminate: the drain is cancelled, the worker uncordoned and unsealed"):
            drain.undrain()
            drain.expect_uncordoned_unsealed()

        with test.phase("the pin is as before the drain; a wake brings the resident's memory back"):
            test.record("row_after_undrain", drain.expect_pinned_as_before(resident, before_drain).__dict__)
            resident.wake()
            drain.expect_lifecycle(resident.sandbox_id, "started")
            drain.expect_memory(resident, digest)
