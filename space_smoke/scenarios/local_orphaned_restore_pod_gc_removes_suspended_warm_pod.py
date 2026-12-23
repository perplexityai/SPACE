"""The orphaned-restore-pod GC removes a suspended sandbox's leftover warm pod, and its data survives."""

import json
import shlex

import space_smoke as smoke

VCPU = 2
MEMORY_MIB = 1024
DISK_PATH = "/home/user/space-smoke-suspended-warm-pod.txt"
# Guest memory: only the suspend's capture can bring it back.
MEMORY_PATH = "/dev/shm/space-smoke-suspended-warm-pod.txt"
MARKER = "space-smoke-suspended-warm-pod-ok"
THRESHOLD_SECONDS = 10
INTERVAL_SECONDS = 2


@smoke.scenario(
    "local.orphaned_restore_pod_gc_removes_suspended_warm_pod",
    # A pool warm-up, three controller rollouts, a suspend, a survival
    # window, one reap and a restore.
    sandbox=smoke.SandboxConfig(
        timeout=1800,
        metadata={"space.resources": json.dumps({"vcpu": VCPU, "memory_mib": MEMORY_MIB})},
        kind_warm_pool=smoke.KindWarmPoolConfig(vcpu=VCPU, memory_mib=MEMORY_MIB),
    ),
    test_hooks="sandbox-manager per-sandbox suspend handoff fault",
)
def orphaned_restore_pod_gc_removes_suspended_warm_pod(test: smoke.KindEcw) -> None:
    """A claimed warm-pool pod left Running with a paused VM after its sandbox
    suspended with a ready backup outlives the live GC while the
    suspended-warm-pod switch is off, and is deleted once it is on; the sandbox
    stays suspended and then wakes on a new pod with its memory and disk."""

    marker = f"{MARKER}-{test.sandbox.sandbox_id}"
    gc = test.orphaned_restore_pod_gc

    with test.phase("write state on a claimed warm pod, then suspend and leave the pod behind"):
        test.expect_warm_pool_claim()
        written = test.run_command_when_ready(
            f"printf %s {shlex.quote(marker)} | tee {DISK_PATH} > {MEMORY_PATH} && sync"
        )
        test.verify(written.exit_code == 0, "failed to write state", command_stderr=written.stderr)
        leftover = gc.suspend_leaving_warm_pod()

    with gc.scoped_live_gc():
        with test.phase("switch off: the live GC leaves the pod alone"):
            gc.go_live(
                threshold_seconds=THRESHOLD_SECONDS,
                interval_seconds=INTERVAL_SECONDS,
                lease_held=True,
            )
            gc.expect_leftover_kept(leftover)

        with test.phase("switch on: the pod is removed and the sandbox stays suspended"):
            gc.enable_suspended_warm_pods()
            gc.expect_leftover_removed(leftover)

        with test.phase("the sandbox wakes on a new pod with its memory and disk"):
            test.reconnect_by_id()
            read = test.run_command_when_ready(f"cat {DISK_PATH} {MEMORY_PATH}")
            test.expect_command(read, stdout=marker * 2)
            gc.expect_one_live_execution(above=leftover.generation)

        with test.phase("restore the standing GC config"):
            gc.restore_standing()
