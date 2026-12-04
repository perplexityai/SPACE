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
    """On the scenario sandbox's worker, two `created` rows with a platform
    owner for two sandboxes the cluster has started on the other worker (an
    untouched victim and an exclusion sandbox), once both rows are past their
    601 s minimum age: with any one of the three switches off (`node-ctl`
    opt-in, `sandbox-manager` opt-in, or the `internal-api` partition switch),
    both rows and their cache directories are kept across a completed sync.
    With all three switches on while the exclusion sandbox's `target_node_id`
    names this worker, the untouched victim's row and directory are gone within
    two node-ctl syncs and `sandbox-manager` emits `local_eviction_completed`
    with reason `not_placed_here_never_ran` from `created`, while the targeted
    exclusion row is kept and its target still names this worker. After the
    exclusion sandbox's target is put back, `node-ctl`'s network-policy sync
    while it was targeted refreshed `sandboxes.updated_at`, restarting the
    601 s waiting period (`CREATED_EVICTION_MIN_AGE` in
    `crates/l40_api/sbx/mgr/server/src/service/eviction.rs:48`, enforced via
    `check_eviction_quiescence` on `row.updated_at` at `:1712-1728`), so the
    final kept window (`SYNC_SECONDS + TEARDOWN_SECONDS` <= 120 s, well inside
    that 601 s refresh horizon) verifies that the write-refreshed record stays
    present instead of waiting another 601 s. The scenario's sandbox stays
    resident and both sandboxes on the other worker stay started and answer
    commands throughout.

    That the `target_node_id` exclusion lifts immediately once `target_node_id`
    points elsewhere and that eviction succeeds once the waiting period passes
    are proven by the services' own tests:
    `not_placed_here_never_ran_enforces_every_placement_and_transition_exclusion`
    (`crates/l30_storage/sandbox/store/src/node_desired_state/tests.rs`),
    `get_node_sandbox_desired_state_classifies_irrelevant_and_suppresses_implausible_batches`
    (`crates/l40_api/internal/api/server/src/tests.rs`), and
    `evict_irrelevant_sandbox_not_placed_here_checks_age_and_evicts_when_enabled`
    (`crates/l40_api/sbx/mgr/server/src/service/tests.rs`). The other
    exclusions (active node, creating or restoring lifecycle, restore lease, an
    active execution here or on no known node, a warm-pool reservation), the
    restoring shape, and the claim's identity fences are likewise covered by
    those store, ClusterApi, `node-ctl` (`facets/tests.rs`), and
    `sandbox-manager` eviction tests."""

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
        test.phase("start two sandboxes on the other worker (victim and exclusion)"),
    ):
        placed = test.sandboxes.create()
        placed_id = placed.sandbox_id.removeprefix("sbx_")
        test.expect_command(placed.run(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        landed = eviction.worker_of(placed_id)
        test.verify(
            landed == other,
            "the victim sandbox did not land on the other worker",
            landed=landed,
        )
        active, target = eviction.placement_of(placed_id)
        test.verify(
            active == elsewhere and target != here,
            "the victim sandbox's cluster row is not placed on the other worker alone",
            active_node_id=active,
            target_node_id=target,
        )

        excluded = test.sandboxes.create()
        excluded_id = excluded.sandbox_id.removeprefix("sbx_")
        test.expect_command(excluded.run(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        excluded_landed = eviction.worker_of(excluded_id)
        test.verify(
            excluded_landed == other,
            "the exclusion sandbox did not land on the other worker",
            landed=excluded_landed,
        )
        excluded_active, excluded_target = eviction.placement_of(excluded_id)
        test.verify(
            excluded_active == elsewhere and excluded_target != here,
            "the exclusion sandbox's cluster row is not placed on the other worker alone",
            active_node_id=excluded_active,
            target_node_id=excluded_target,
        )

    def expect_sandboxes() -> None:
        eviction.expect_control_resident(worker, control_id)
        test.expect_command(
            test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n"
        )
        eviction.expect_control_resident(other, placed_id)
        test.expect_command(placed.run(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        eviction.expect_placed(placed_id, active=elsewhere, target=target)
        eviction.expect_control_resident(other, excluded_id)
        test.expect_command(excluded.run(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        eviction.expect_placed(excluded_id, active=elsewhere, target=excluded_target)

    with eviction.scoped_switches():
        with test.phase("hold the worker opt-ins, standing off, and the partition, standing on"):
            eviction.take_switches(worker)
            eviction.take_partition_switch()

        with test.phase(
            "make two created rows on this worker for the sandboxes placed on the other"
        ):
            created = eviction.create_unplaced(worker, control_id, placed_id)
            excluded_created = eviction.create_unplaced(worker, control_id, excluded_id)

        with test.phase("wait until both created rows are past their minimum age"):
            eviction.wait_created_eligible(excluded_created)

        with test.phase("node-ctl off, sandbox-manager on: kept across a completed sync"):
            eviction.set_switch(SANDBOX_MANAGER, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (created, excluded_created),
                "node-ctl off with sandbox-manager on changed",
            )
            expect_sandboxes()

        with test.phase("sandbox-manager off, node-ctl on: kept across a completed sync"):
            eviction.set_switch(SANDBOX_MANAGER, on=False, worker=worker)
            eviction.set_switch(NODE_CTL, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (created, excluded_created),
                "sandbox-manager off with node-ctl on changed",
            )
            expect_sandboxes()

        with test.phase("partition off, both worker opt-ins on: kept across a completed sync"):
            eviction.set_partition(on=False)
            eviction.set_switch(SANDBOX_MANAGER, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (created, excluded_created),
                "partition off with both worker opt-ins on changed",
            )
            expect_sandboxes()

        with (
            eviction.target_pointed_at(excluded_id, here),
            test.phase(
                "all switches on: untouched victim evicted while target-here exclusion is kept"
            ),
        ):
            eviction.restore_switch(INTERNAL_API)
            eviction.expect_evicted_as_not_placed(created)
            eviction.expect_kept_after_full_sync(
                (excluded_created,),
                "all switches on with the target here changed",
            )
            eviction.expect_placed(excluded_id, active=elsewhere, target=here)
            eviction.expect_control_resident(worker, control_id)
            test.expect_command(
                test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n"
            )

        with test.phase(
            "exclusion target put back: write-refreshed row is refused with a retry horizon and kept"
        ):
            eviction.expect_placed(excluded_id, active=elsewhere, target=excluded_target)
            eviction.expect_kept_after_full_sync(
                (excluded_created,),
                "target put back after write-refreshed waiting period changed",
            )
            expect_sandboxes()

        with test.phase("restore both DaemonSets' standing opt-in"):
            eviction.restore_standing()
