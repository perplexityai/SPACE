"""A started sandbox no node reports and nothing can restart is given up as lost once idle."""

import space_smoke as smoke
from space_smoke.orphaned_sandbox_lost import TICK_SECONDS

# The idle period is the floor plus enough for the worker replacement and two
# reconciler ticks to fit inside it, so the row is seen kept while it is not
# yet idle: about a minute for the controller rollout, two for the
# replacement with the pod's collection, and two ticks with slack.
IDLE_SECONDS = 480
# The orphan must be seen untouched over at least two of the reconciler's
# ticks before its idle period passes.
KEPT_SECONDS = 2 * TICK_SECONDS + 15


@smoke.scenario(
    "local.idle_orphan_is_given_up_as_lost",
    # A controller rollout each way, a worker replacement, the idle period
    # and a few ticks after it.
    sandbox=smoke.SandboxConfig(timeout=2400),
    # Cleanup may restart the replaced worker (a 300 s wait) and roll the
    # controller back to its standing reconciler env.
    cleanup_timeout_seconds=600,
    tier="manual",
    manual_reason=(
        "replaces a Kind worker and waits out an eight-minute idle period, "
        "too invasive and too slow for the per-merge set"
    ),
)
def idle_orphan_is_given_up_as_lost(test: smoke.KindEcw) -> None:
    """A started sandbox whose machine is lost, its Node deleted and its pod
    collected, and replaced under the same name by one with an empty disk, is
    left with no pod and no node reporting it, and nothing can restart it. With the orphaned-sandbox
    reconciler live, the row stays `started`, neither failed nor quarantined,
    over two reconciler ticks while it has been idle for less than the idle
    period. Once it has, the row is `failed`: the native read says so, the
    controller reports `sandbox_lost` and `sandbox_failed` from started to
    failed with this path's reason, no execution is active, none of the three
    references the node terminate check reads names the node for it, the
    pod stays gone, and a reconnect gets the failed sandbox's
    rejection.

    That a row with a local-artifact marker, a backup pending on its node, a
    snapshot it could restart from, an unready pod or a node still reporting
    it is not given up is the reconciler's and the store's to prove
    (`orphaned_sandboxes/tests/lost.rs` and `orphan/tests.rs`)."""

    orphan = test.orphaned_sandbox_lost

    with test.phase("run a command and record the sandbox's node, pod and holds"):
        test.expect_command(test.run_command_when_ready("echo lost-orphan"), stdout="lost-orphan\n")
        placement = orphan.record_placement()

    with orphan.scoped_live_reconciler():
        with test.phase(f"run the orphaned-sandbox reconciler live with a {IDLE_SECONDS} s idle period"):
            orphan.go_live(idle_seconds=IDLE_SECONDS)

        with test.phase("lose the sandbox's machine and replace it under the same name"):
            orphan.replace_worker(placement)
            orphan.wait_until_unreported(timeout=180)

        with test.phase("not yet idle: the orphan stays started over two reconciler ticks"):
            age = orphan.idle_age_seconds()
            test.verify(
                age + KEPT_SECONDS < IDLE_SECONDS,
                "the orphan was close to idle before it could be watched over two ticks",
                idle_age_seconds=age,
                idle_seconds=IDLE_SECONDS,
            )
            orphan.expect_kept(for_seconds=KEPT_SECONDS)

        with test.phase("idle: the orphan is given up as lost and releases its node"):
            remaining = max(0.0, IDLE_SECONDS - orphan.idle_age_seconds())
            orphan.wait_until_failed(timeout=remaining + 3 * TICK_SECONDS + 30)
            orphan.expect_given_up(placement, timeout=3 * TICK_SECONDS)
            orphan.expect_wake_rejected()

        with test.phase("restore the standing reconciler config"):
            orphan.restore_standing()
