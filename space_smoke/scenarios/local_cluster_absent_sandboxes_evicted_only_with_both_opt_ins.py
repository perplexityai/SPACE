"""Local sandboxes the cluster reports absent are evicted only once both services opt in."""

import space_smoke as smoke
from space_smoke.irrelevant_local_eviction import NODE_CTL

MARKER = "space-smoke-cluster-absent-held"


# The two absent sandboxes are made through sandbox-manager's own Create on
# the scenario sandbox's worker, from that sandbox's build, so the worker
# needs no pull. The `created` one is made first and is never aged: the
# phases up to the resident eviction run while its 601 s pass. node-ctl's
# copy of the opt-in is on throughout; sandbox-manager's goes from off to on
# with its rollout, and node-ctl is restarted after it only to drop the
# 30-minute back-off the disabled refusals left (see
# `space_smoke.irrelevant_local_eviction`).
@smoke.scenario(
    "local.cluster_absent_sandboxes_evicted_only_with_both_opt_ins",
    # Four DaemonSet rollouts, a node-ctl restart and the created row's 601 s.
    sandbox=smoke.SandboxConfig(timeout=2700),
    timeout_minutes=45,
    # Cleanup may roll both DaemonSets back to their standing opt-in and
    # delete what is left of the absent sandboxes.
    cleanup_timeout_seconds=600,
    tier="manual",
    manual_reason=(
        "rolls the worker node-ctl and sandbox-manager DaemonSets and waits out the 601 s "
        "minimum age of a created sandbox, too slow and invasive for the per-merge set; and it "
        "needs a sandbox-manager and node-ctl that read SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED"
    ),
)
def cluster_absent_sandboxes_evicted_only_with_both_opt_ins(test: smoke.KindEcw) -> None:
    """On a worker holding a `created` sandbox and a `started` one, with a
    platform owner, that the cluster has no record of, next to the scenario's
    own sandbox, which it does: with node-ctl's copy of
    `SPACE_IRRELEVANT_LOCAL_SANDBOX_EVICTION_ENABLED` on and sandbox-manager's
    off, sandbox-manager refuses each one's `EvictClusterDeletedSandbox` with
    `FAILED_PRECONDITION` and the trailer naming the switch, and each is kept,
    row, cache directory and, for the started one, the same Firecracker
    process, over two full node-ctl runs. The started one's
    Firecracker survives the sandbox-manager restart that turns its copy on.
    With both on, the started sandbox's row, directory and exact Firecracker
    process are gone within two node-ctl syncs, while the created one, not yet
    601 s old, is kept; the created one is gone within two syncs of turning
    601 s old. The scenario's sandbox stays resident and answers a command
    throughout.

    The other row shapes the switch admits, the per-sync caps, the resident
    suppression ceiling and the claim's identity fences are the services'
    own tests to prove (node-ctl's `facets/tests.rs`, sandbox-manager's
    eviction tests)."""

    eviction = test.irrelevant_local_eviction
    control_id = test.sandbox.sandbox_id.removeprefix("sbx_")

    with test.phase("run a command and locate the scenario's sandbox and its build"):
        test.expect_command(test.run_command_when_ready(f"echo {MARKER}"), stdout=f"{MARKER}\n")
        build = eviction.control_build(control_id)
        worker = build.node_name
        test.record("worker", worker)

    with eviction.scoped_switches():
        with test.phase("hold both DaemonSets' eviction opt-in, standing off"):
            eviction.take_switches(worker)

        with test.phase("make a created and a started sandbox the cluster has no record of"):
            created = eviction.create_absent(build, start=False)
            started = eviction.create_absent(build, start=True)

        with test.phase("turn node-ctl's copy of the opt-in on"):
            eviction.set_switch(NODE_CTL, on=True, workers=(worker,))

        with test.phase("off in sandbox-manager: each eviction is refused as disabled"):
            eviction.expect_refused_while_disabled(created)
            eviction.expect_refused_while_disabled(started)

        with test.phase("off in sandbox-manager: both are kept over two full node-ctl runs"):
            eviction.expect_kept_over_syncs((created, started), syncs=2)
            eviction.expect_control_resident(worker, control_id)

        with test.phase("turn sandbox-manager's copy on: the started sandbox survives its restart"):
            eviction.enable_sandbox_manager(workers=(worker,))
            eviction.expect_kept(started, "the started sandbox did not survive sandbox-manager's restart")
            eviction.expect_kept(created, "the created sandbox did not survive sandbox-manager's restart")

        with test.phase("restart node-ctl, its copy still on, to drop its back-off"):
            eviction.restart_node_ctl(worker)

        with test.phase("on in both: the started sandbox's row, directory and Firecracker go"):
            eviction.wait_evicted(started, deadline=eviction.resident_deadline())
            eviction.expect_created_kept_while_young(created)

        with test.phase("on in both: the created sandbox goes once 601 s old"):
            eviction.wait_evicted(created, deadline=eviction.created_deadline(created))

        with test.phase("the scenario's sandbox, which the cluster holds, is untouched"):
            eviction.expect_control_resident(worker, control_id)
            test.expect_command(test.run_command(f"echo {MARKER}"), stdout=f"{MARKER}\n")

        # A failed body still restores as it unwinds; this phase accounts for
        # the two rollouts on the passing path.
        with test.phase("restore the standing opt-ins"):
            eviction.restore_standing()
