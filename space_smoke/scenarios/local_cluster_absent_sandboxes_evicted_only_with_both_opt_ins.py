"""Node-ctl sync evicts the additional absent sandbox shapes only when both services opt in."""

import space_smoke as smoke
from space_smoke.irrelevant_local_eviction import NODE_CTL, SANDBOX_MANAGER

MARKER = "space-smoke-cluster-absent-held"


# node-ctl's copy goes off before sandbox-manager's goes on, so node-ctl
# cannot offer the test fixtures during the restart; the waits and order are in
# `space_smoke.irrelevant_local_eviction`.
@smoke.scenario(
    "local.cluster_absent_sandboxes_evicted_only_with_both_opt_ins",
    # Six DaemonSet rollouts, the created row's 601 s, and the teardown observation window.
    sandbox=smoke.SandboxConfig(timeout=2700),
    timeout_minutes=45,
    # Cleanup may roll both DaemonSets back and delete the absent sandboxes.
    cleanup_timeout_seconds=600,
    tier="manual",
    manual_reason=(
        "rolls the worker node-ctl and sandbox-manager DaemonSets and waits out the 601 s "
        "minimum age of a created sandbox and the same startup floor after the manager restart, "
        "too slow and invasive for the per-merge set; and it "
        "needs a sandbox-manager and node-ctl that read SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED"
    ),
)
def cluster_absent_sandboxes_evicted_only_with_both_opt_ins(test: smoke.KindEcw) -> None:
    """On the scenario sandbox's worker, a `created` and a `started` sandbox
    with a platform owner that the cluster has no record of, once the created
    one is past its 601 s minimum age: with node-ctl's copy of
    `SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED` on and sandbox-manager's
    off, sandbox-manager refuses each one's `EvictClusterDeletedSandbox`,
    carrying its observed lifecycle, with `FAILED_PRECONDITION` and the
    trailer naming the switch, and both are kept, row, cache directory and
    the started one's Firecracker by pid and start time, over two full
    node-ctl runs. With node-ctl's copy off, both and the scenario's sandbox
    survive the sandbox-manager restart that turns its copy on, the startup
    quiescence window, and a full node-ctl run followed by a window for detached
    teardown. With both on,
    both rows, their directories and the started one's exact Firecracker are
    gone within two node-ctl syncs. The scenario's sandbox stays resident and
    answers a command throughout.

    The other row shapes, the per-sync caps, the resident suppression ceiling
    and the claim's identity fences are the services' own tests to prove
    (node-ctl's `facets/tests.rs`, sandbox-manager's eviction tests)."""

    eviction = test.irrelevant_local_eviction
    control_id = test.sandbox.sandbox_id.removeprefix("sbx_")

    def expect_control(worker: str) -> None:
        eviction.expect_control_resident(worker, control_id)
        test.expect_command(test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n")

    with test.phase("run a command and locate the scenario's sandbox"):
        test.expect_command(test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        worker = eviction.worker_of(control_id)
        test.record("worker", worker)

    with eviction.scoped_switches():
        with test.phase("hold both DaemonSets' eviction opt-in, standing off"):
            eviction.take_switches(worker)

        with test.phase("make a created and a started sandbox the cluster has no record of"):
            created = eviction.create_absent(worker, control_id, start=False)
            absent = (created, eviction.create_absent(worker, control_id, start=True))

        with test.phase("turn node-ctl's copy on, sandbox-manager's still off"):
            eviction.set_switch(NODE_CTL, on=True, worker=worker)

        with test.phase("wait until the created sandbox is past its minimum age"):
            eviction.wait_created_eligible(created)

        with test.phase("off in sandbox-manager: each is refused as disabled and kept over two full runs"):
            for sandbox in absent:
                eviction.expect_refused_while_disabled(sandbox)
            for run in (1, 2):
                eviction.full_sync(worker)
                eviction.expect_kept(absent, f"node-ctl's full run {run} with only its copy on changed")
            expect_control(worker)

        with test.phase("node-ctl's copy off, sandbox-manager's on: both survive a full sync"):
            eviction.set_switch(NODE_CTL, on=False, worker=worker)
            eviction.set_switch(SANDBOX_MANAGER, on=True, worker=worker)
            eviction.expect_kept(absent, "sandbox-manager's restart changed")
            eviction.wait_manager_eligible()
            eviction.expect_kept_after_full_sync(absent, "a full run with only sandbox-manager's copy on changed")
            expect_control(worker)

        with test.phase("on in both: both rows, directories and the old Firecracker go"):
            eviction.set_switch(NODE_CTL, on=True, worker=worker)
            eviction.expect_gone(absent)
            expect_control(worker)

        with test.phase("restore both DaemonSets' standing opt-in"):
            eviction.restore_standing()
