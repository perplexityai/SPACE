"""node-ctl keeps the egress forward rules label on a worker only while its inputs hold."""

import time

import space_smoke as smoke
from space_smoke.forward_rules_label import (
    ASSUME_HOOK_ENV,
    LABEL,
    PASS_SECONDS,
    PUBLISH_ENV,
    SHIM_PATH_ENV,
    SLACK_SECONDS,
    SMOKE_SHIM_LINK,
)

# Refresh periods with publishing on and no hook in which no Node may be
# labeled. Each worker's node-ctl runs a label pass at start and once per
# refresh period, so one period and a pass after the rollout covers them all.
QUIET_PERIODS = 1
MARKER = "space-smoke-forward-rules-label-ok"


# Changes node-ctl's label settings on the worker node-ctl DaemonSet and puts
# the standing ones back (see `space_smoke.forward_rules_label`). Every
# worker's node-ctl reads the shim through a smoke-owned link to the
# installed shim, so one worker's shim input can be failed by removing its
# link. The worker the hook names is the one not running the fixture's
# sandbox, so cordoning it leaves the rule-free sandbox an unlabeled worker.
@smoke.scenario(
    "local.egress_forward_rules_label_follows_node_ctl",
    # Main tier: the hook-enabled Kind shards select it, on PRs too. Runs that
    # select only the routine tier leave it out: the release lane, whose
    # release binaries would skip it for its test hook anyway, and local runs
    # that don't ask for the main tier.
    tier="main",
    test_hooks=(
        "SPACE_NODECTL_TEST_EGRESS_FORWARD_RULES_ASSUME_SERVED, which names the one worker whose "
        "node-ctl takes Sandbox Manager's forward rules answers as served"
    ),
    # Three worker node-ctl rollouts, one quiet refresh period, four label
    # changes of up to a refresh period each, and a second sandbox.
    sandbox=smoke.SandboxConfig(timeout=1500),
)
def egress_forward_rules_label_follows_node_ctl(test: smoke.KindEcw) -> None:
    """With publishing on and no hook, no worker's node-ctl labels its Node
    through a refresh period. With the hook naming one worker, that
    worker's node-ctl labels its Node, under its own field manager, once its
    real shim probe and Sandbox Manager's guarded lifecycle v2 answer pass,
    and no other Node is labeled. Removing that worker's shim takes the label
    off within a refresh period and restoring it brings the label back. A
    rule-free sandbox created while the labeled worker is cordoned runs on
    an unlabeled worker, and its Pod doesn't require the label. Putting the
    standing settings back turns publishing off and removes the label."""

    label = test.forward_rules_label
    restore = test.cross_node_restore

    with test.phase("locate the workers and name the one without the sandbox"):
        workers = label.workers()
        home = restore.current_placement().node_name
        named = next(worker for worker in workers if worker != home)
        test.record("workers", workers)
        test.record("named", named)
        label.expect_no_label("before the scenario changes any setting")

    with label.scoped_settings():
        with test.phase("take worker node-ctl's label settings"):
            label.take_settings()
            for worker in workers:
                label.link_shim(worker, present=True)

        with test.phase(f"publishing on without the hook labels no Node for {QUIET_PERIODS} refresh period"):
            rolled = label.apply({PUBLISH_ENV: "true", SHIM_PATH_ENV: SMOKE_SHIM_LINK}, workers=workers)
            label.expect_no_label_for(
                QUIET_PERIODS * label.poll_seconds + PASS_SECONDS, since=rolled, why="with publishing on and no hook"
            )

        with test.phase("with the hook naming one worker, its node-ctl labels only that Node"):
            rolled = label.apply({ASSUME_HOOK_ENV: named}, workers=workers)
            label.expect_label_only_on(
                named, since=rolled, within=label.stale_seconds + SLACK_SECONDS, why="with the hook naming it"
            )
            label.expect_written_by_node_ctl(named)

        with test.phase("removing the worker's shim takes the label off within a refresh period"):
            removed = time.monotonic()
            label.link_shim(named, present=False)
            label.expect_label_gone(
                named, since=removed, within=label.stale_seconds + SLACK_SECONDS, why="with its shim removed"
            )

        with test.phase("restoring the worker's shim brings the label back"):
            linked = time.monotonic()
            label.link_shim(named, present=True)
            label.expect_label_only_on(
                named, since=linked, within=label.stale_seconds + SLACK_SECONDS, why="with its shim restored"
            )
            label.expect_written_by_node_ctl(named)

        with test.phase("a rule-free sandbox runs on an unlabeled worker and its Pod doesn't require the label"):
            label.expect_no_label_requirement(test.sandbox.sandbox_id)
            with restore.cordoned(named):
                sandbox = test.sandboxes.create()
                landed = restore.current_placement(sandbox).node_name
                landed_label = label.labels().get(landed)
                test.verify(
                    landed != named and landed_label is None,
                    "the rule-free sandbox did not land on an unlabeled worker",
                    landed=landed,
                    named=named,
                    landed_label=landed_label,
                )
                label.expect_no_label_requirement(sandbox.sandbox_id)
                test.expect_command(sandbox.run(f"printf %s {MARKER}"), stdout=MARKER)

        # A failed body still restores as it unwinds; this phase accounts for
        # the node-ctl rollout on the passing path.
        with test.phase("putting the standing settings back turns publishing off and removes the label"):
            label.restore_standing()
            label.expect_no_label(f"after the standing settings are back ({LABEL})")
