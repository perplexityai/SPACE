"""A running sandbox whose execution the cluster superseded on another worker is evicted only once both switches are on."""

import space_smoke as smoke
from space_smoke.irrelevant_local_eviction import (
    INTERNAL_API,
    NODE_CTL,
    SANDBOX_MANAGER,
)

MARKER = "space-smoke-superseded-held"


# The cluster's generations come from the public API: the scenario's sandbox
# is paused and resumed twice on its worker, so its rows retire generation 2
# under an active generation 3. Its id is then started on the other worker
# by sandbox-manager's own `Create` and `Start` (the cluster-absent scenario's
# fixture, which runs at generation 2), and the retired row is recorded on
# that worker, as a worker that kept running a generation the cluster moved
# on from would have it. The worker that ran a generation can't stand in: once
# it tore the generation down, sandbox-manager refuses to start it again. The
# partition goes off before the worker copies go on and comes back last, so
# nothing can evict while a switch rolls; the waits and the order are in
# `space_smoke.irrelevant_local_eviction`.
@smoke.scenario(
    "local.superseded_running_sandbox_evicted_only_with_both_switches",
    # Six DaemonSet rollouts, two internal-api rollouts and two suspend-restore cycles.
    sandbox=smoke.SandboxConfig(timeout=2700),
    timeout_minutes=45,
    # Cleanup may roll both DaemonSets and internal-api back and delete the runtime.
    cleanup_timeout_seconds=600,
    tier="manual",
    manual_reason=(
        "rolls the worker node-ctl and sandbox-manager DaemonSets and the internal-api Deployment, "
        "too slow and invasive for the per-merge set; and it needs an internal-api, sandbox-manager "
        "and node-ctl that classify and evict superseded executions"
    ),
)
def superseded_running_sandbox_evicted_only_with_both_switches(test: smoke.KindEcw) -> None:
    """The scenario's sandbox is paused and resumed twice on its worker, so
    the cluster retired its generation 2 under an active generation 3; a
    second sandbox runs on the other worker. A Firecracker for the same id is
    started on the other worker at generation 2, and the cluster's retired
    row is recorded there. With `SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED`
    off on that worker's node-ctl and sandbox-manager, as shipped, it is
    kept, row, cache directory
    and Firecracker by pid and start time, over two full node-ctl runs. With
    both on and internal-api's `SPACE_INTERNAL_API_DELETED_PARTITION_ENABLED`
    off, it is kept over two more. With the partition back on, its row,
    directory and exact Firecracker are gone within two node-ctl syncs, and
    sandbox-manager reports a `local_eviction_completed` with reason
    `execution_superseded` for the retired generation. The second sandbox
    stays resident and answers a command throughout, and the scenario's
    sandbox keeps its generation 3 pod and answers one.

    The other row shapes, the caps, the suppression ceilings and the
    generation fence are the services' own tests to prove (internal-api's
    and node-ctl's tests, sandbox-manager's eviction tests)."""

    eviction = test.irrelevant_local_eviction
    restore = test.cross_node_restore
    moved_id = test.sandbox.sandbox_id.removeprefix("sbx_")

    with test.phase("run a command and locate the scenario's sandbox"):
        test.expect_command(test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        home = restore.current_placement().node_name
        worker = eviction.other_worker(home)
        test.record("home_worker", home)
        test.record("worker", worker)

    with restore.cordoned(home), test.phase("run a second sandbox on the other worker"):
        control = test.sandboxes.create()
        control_id = control.sandbox_id.removeprefix("sbx_")
        test.verify(
            eviction.worker_of(control_id) == worker,
            "the second sandbox did not land on the only schedulable worker",
            worker=worker,
        )

    with restore.cordoned(worker):
        with test.phase("pause and resume the scenario's sandbox on its worker"):
            test.pause()
            test.reconnect_by_id()
            retired = restore.current_placement()
        with test.phase("pause and resume it there again"):
            test.pause()
            test.reconnect_by_id()
            current = restore.current_placement()

    with test.phase("record the retired generation 2 on the other worker"):
        generation = eviction.record_retired_on(worker, moved_id, retired=retired, current=current)

    def expect_live() -> None:
        eviction.expect_control_resident(worker, control_id)
        test.expect_command(control.run(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        test.verify(
            restore.current_placement().pod_name == current.pod_name,
            "the scenario's sandbox no longer runs its current execution's pod",
        )
        test.expect_command(test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n")

    with eviction.scoped_switches():
        with test.phase("hold the worker opt-ins, standing off, and the partition, standing on"):
            eviction.take_switches(worker)
            eviction.take_partition_switch()

        with test.phase("start its id on the other worker at the retired generation"):
            superseded = eviction.start_superseded(worker, moved_id, like_id=control_id)

        with test.phase("wait past the quiescence window so only switches can keep it"):
            eviction.wait_quiescent(superseded)

        with test.phase("node-ctl off, sandbox-manager on: kept across a completed sync"):
            eviction.set_switch(SANDBOX_MANAGER, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (superseded,), "node-ctl off with sandbox-manager on changed"
            )
            expect_live()

        with test.phase("sandbox-manager off, node-ctl on: kept across a completed sync"):
            eviction.set_switch(SANDBOX_MANAGER, on=False, worker=worker)
            eviction.set_switch(NODE_CTL, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (superseded,), "sandbox-manager off with node-ctl on changed"
            )
            expect_live()

        with test.phase("partition off, both worker opt-ins on: kept across a completed sync"):
            eviction.set_partition(on=False)
            eviction.set_switch(SANDBOX_MANAGER, on=True, worker=worker)
            eviction.expect_kept_after_full_sync(
                (superseded,), "partition off with both worker opt-ins on changed"
            )
            expect_live()

        with test.phase("partition back on: the row, directory and Firecracker go as superseded"):
            eviction.restore_switch(INTERNAL_API)
            eviction.expect_gone(
                (superseded,), "a superseded running sandbox was not evicted with the partition and both opt-ins on"
            )
            eviction.expect_evicted_as_superseded(superseded, generation)
            expect_live()

        with test.phase("restore the standing switches and the retired row's worker"):
            eviction.restore_standing()
            eviction.put_back_retired_record()
