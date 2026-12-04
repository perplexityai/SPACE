"""A created local row for a sandbox placed on the other worker is evicted only with both opt-ins and no exclusion."""

import space_smoke as smoke
from space_smoke.irrelevant_local_eviction import INTERNAL_API, NODE_CTL, SANDBOX_MANAGER

MARKER = "space-smoke-not-placed-here-held"


# sandbox-manager's copy goes on before node-ctl's, so node-ctl first offers
# the row with the exclusion already in force; the waits and the order are in
# `space_smoke.irrelevant_local_eviction`.
@smoke.scenario(
    "local.not_placed_here_sandbox_evicted_only_with_both_opt_ins_and_no_exclusion",
    # Four DaemonSet rollouts and the created row's 601 s.
    sandbox=smoke.SandboxConfig(timeout=2700),
    timeout_minutes=45,
    # Cleanup may roll both DaemonSets back, put the target back and delete the local row.
    cleanup_timeout_seconds=600,
    tier="manual",
    manual_reason=(
        "rolls the worker node-ctl and sandbox-manager DaemonSets and waits out the 601 s "
        "minimum age of a created sandbox, too slow and invasive for the per-merge set; and it "
        "needs a ClusterApi, node-ctl and sandbox-manager that classify and evict "
        "NOT_PLACED_HERE_NEVER_RAN sandboxes"
    ),
)
def not_placed_here_sandbox_evicted_only_with_both_opt_ins_and_no_exclusion(
    test: smoke.KindEcw,
) -> None:
    """On the scenario sandbox's worker, a `created` row with a platform owner
    for a second sandbox the cluster has started on the other worker, once the
    row is past its 601 s minimum age: with both copies of
    `SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED` off, as the chart
    renders them, the row and its cache directory are kept over two full
    node-ctl runs. With both on while the cluster row's `target_node_id`
    names this worker, they are kept over two more, and the target still
    names it. With the target put back, the row and its directory are gone
    within two node-ctl syncs, and the worker's sandbox-manager emits
    `local_eviction_completed` with reason `not_placed_here_never_ran` from
    `created`. The scenario's sandbox stays resident and answers a command
    throughout, and the second sandbox stays started on the other worker and
    answers one.

    The other exclusions (active node, creating or restoring lifecycle,
    restore lease, an active execution here or on no known node, a warm-pool
    reservation), the restoring shape and the claim's identity fences are
    the services' own tests to prove (the sandbox store's
    `node_desired_state` tests, ClusterApi's, node-ctl's `facets/tests.rs`
    and sandbox-manager's eviction tests)."""

    eviction = test.irrelevant_local_eviction
    control_id = test.sandbox.sandbox_id.removeprefix("sbx_")

    with test.phase("run a command and locate the scenario's sandbox"):
        test.expect_command(
            test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n"
        )
        worker = eviction.worker_of(control_id)
        other = eviction.other_worker(worker)
        here, elsewhere = eviction.node_id(worker), eviction.node_id(other)
        test.record("worker", {"name": worker, "node_id": here})
        test.record("other_worker", {"name": other, "node_id": elsewhere})

    with (
        test.cross_node_restore.cordoned(worker),
        test.phase("start a second sandbox on the other worker"),
    ):
        placed = test.sandboxes.create()
        placed_id = placed.sandbox_id.removeprefix("sbx_")
        test.expect_command(placed.run(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        landed = eviction.worker_of(placed_id)
        test.verify(
            landed == other,
            "the second sandbox did not land on the other worker",
            landed=landed,
        )
        active, target = eviction.placement_of(placed_id)
        test.verify(
            active == elsewhere and target != here,
            "the second sandbox's cluster row is not placed on the other worker alone",
            active_node_id=active,
            target_node_id=target,
        )

    def expect_sandboxes() -> None:
        eviction.expect_control_resident(worker, control_id)
        test.expect_command(
            test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n"
        )
        eviction.expect_control_resident(other, placed_id)
        test.expect_command(placed.run(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        eviction.expect_placed(placed_id, active=elsewhere, target=target)

    with eviction.scoped_switches():
        with test.phase("hold the worker opt-ins, standing off, and the partition, standing on"):
            eviction.take_switches(worker)
            eviction.take_partition_switch()

        with test.phase(
            "make a created row on this worker for the sandbox placed on the other"
        ):
            created = eviction.create_unplaced(worker, control_id, placed_id)

        with test.phase("wait until the created row is past its minimum age"):
            eviction.wait_created_eligible(created)

        with test.phase("node-ctl off, sandbox-manager on: kept across a completed sync"):
            eviction.set_switch(SANDBOX_MANAGER, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (created,),
                "node-ctl off with sandbox-manager on changed",
            )
            expect_sandboxes()

        with test.phase("sandbox-manager off, node-ctl on: kept across a completed sync"):
            eviction.set_switch(SANDBOX_MANAGER, on=False, worker=worker)
            eviction.set_switch(NODE_CTL, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (created,),
                "sandbox-manager off with node-ctl on changed",
            )
            expect_sandboxes()

        with test.phase("partition off, both worker opt-ins on: kept across a completed sync"):
            eviction.set_partition(on=False)
            eviction.set_switch(SANDBOX_MANAGER, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (created,),
                "partition off with both worker opt-ins on changed",
            )
            expect_sandboxes()

        with (
            eviction.target_pointed_at(placed_id, here),
            test.phase(
                "all switches on while the target names this worker: kept across a completed sync"
            ),
        ):
            eviction.restore_switch(INTERNAL_API)
            eviction.expect_kept_after_full_sync(
                (created,),
                "all switches on with the target here changed",
            )
            eviction.expect_placed(placed_id, active=elsewhere, target=here)
            eviction.expect_control_resident(worker, control_id)
            test.expect_command(
                test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n"
            )

        with test.phase(
            "target put back: the row and its directory go, with a not-placed-here eviction event"
        ):
            eviction.expect_placed(placed_id, active=elsewhere, target=target)
            eviction.expect_evicted_as_not_placed(created)
            expect_sandboxes()

        with test.phase("restore both DaemonSets' standing opt-in"):
            eviction.restore_standing()
