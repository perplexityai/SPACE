"""Node-manager crashed or restarted at a firewall rules rollout's risky moments ends in proved rules."""

import uuid

import space_smoke as smoke
from space_smoke.firewall_rules import NODE_CTL, NODE_MANAGER
from space_smoke.firewall_rules_faults import case_revision


TIMEOUT_MINUTES = 90

# Turns the firewall rules path on for the run and puts it back, as
# `local.firewall_rules_rollout_proves_and_adopts` does, and ends
# inconclusive for the same preflight reasons, or when a fault never lands at
# its moment (`space_smoke/firewall_rules_faults.py`).
@smoke.scenario(
    "local.firewall_rules_node_manager_crashes_are_safe",
    tier="manual",
    manual_reason=(
        "Rolls the Internal API, every worker node-manager and node-ctl, the cluster controller and "
        "the public APIs to turn the firewall rules path on, and back, and kills node-manager on a "
        "worker; it can't share the bench with another firewall rules scenario."
    ),
    # Node readbacks aren't access; no guest may idle out within the run.
    sandbox=smoke.SandboxConfig(timeout=TIMEOUT_MINUTES * 60),
    timeout_minutes=TIMEOUT_MINUTES,
    # Cleanup may have to own the settings' six rollouts back.
    cleanup_timeout_seconds=1800,
)
def firewall_rules_node_manager_crashes_are_safe(test: smoke.KindAdmin) -> None:
    """With a run's revision A adopted and three guests on the canary, each
    case pushes its own revision against A, faults node-manager on the
    canary, proves the canary done only from a fresh report with every slot,
    idle ones included, on the revision, each target issued once, a new
    launch checked and traffic matching; then aborts, and the canary reads A
    back. Killed mid-pass (with node-ctl cut off), its restart alone
    re-applies the saved record. Restarted after done, the item stays done,
    the rules unchanged, and a launch installs its own slot. Killed while
    node-ctl's Sync for an open round waits on it (with wakes cut),
    node-ctl's retry gets that round answered. Killed while it tries a
    revision before accepting it (with wakes cut), node-ctl's retry gets it
    accepted."""

    firewall = test.firewall_rules
    faults = test.firewall_rules_faults
    run = uuid.uuid4().hex[:8]

    with test.phase("the bench serves firewall rollouts on two live workers"):
        firewall.require_served()
        standing = firewall.adopted()

    with test.phase("turn the firewall rules path on, the Internal API first"):
        firewall.turn_on()
    firewall.record_node_managers((NODE_MANAGER, NODE_CTL))

    with test.phase("both test-owned destinations answer on every worker"):
        firewall.start_destinations()

    with test.phase("adopt the run's revision A, enforced by three guests on the canary"):
        a = firewall.push(case_revision(run, "a"), expected=standing, reason="space_smoke firewall faults A")
        canary = firewall.await_canary_done(a)
        firewall.promote(a)
        firewall.await_completed(a)
        test.record("canary", vars(canary))
        guests = [firewall.create_guest(on=canary) for _ in range(3)]
        faults.await_slots(canary, guests, a.revision)

    with test.phase("node-manager killed mid-pass re-applies the saved record on restart"):
        faults.kill_mid_pass(run, a, canary, guests)

    with test.phase("node-manager restarted after done keeps done, and checks the next launch"):
        faults.restart_after_done(run, a, canary, guests)

    with test.phase("node-manager killed mid-check answers the same round through node-ctl's retry"):
        faults.kill_mid_check(run, a, canary, guests)

    with test.phase("node-manager killed mid-trial accepts the revision through node-ctl's retry"):
        faults.kill_mid_trial(run, a, canary, guests)

    firewall.expect_node_managers_unchanged("by the end of the run")

    with test.phase("nothing is left unfinished, held or blocked"):
        faults.expect_clean()

    with test.phase("put the firewall rules settings back, the public API first"):
        firewall.restore_settings()
