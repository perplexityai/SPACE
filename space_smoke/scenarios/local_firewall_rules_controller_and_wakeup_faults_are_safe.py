"""Controller crashes mid-issue and lost or held wakeups in a firewall rules rollout end somewhere correct."""

import uuid

import space_smoke as smoke
from space_smoke.firewall_rules import NODE_CTL, NODE_MANAGER
from space_smoke.firewall_rules_faults import case_revision


TIMEOUT_MINUTES = 100

# Turns the firewall rules path on for the run and puts it back, as
# `local.firewall_rules_rollout_proves_and_adopts` does, and ends
# inconclusive for the same preflight reasons, or when a fault never lands at
# its moment (`space_smoke/firewall_rules_faults.py`).
@smoke.scenario(
    "local.firewall_rules_controller_and_wakeup_faults_are_safe",
    tier="manual",
    manual_reason=(
        "Rolls the Internal API, every worker node-manager and node-ctl, the cluster controller and "
        "the public APIs to turn the firewall rules path on, and back, kills every cluster controller "
        "twice, and holds a worker's node-api trigger past the attempt deadline; it can't share the "
        "bench with another firewall rules scenario."
    ),
    # Node readbacks aren't access; no guest may idle out within the run.
    sandbox=smoke.SandboxConfig(timeout=TIMEOUT_MINUTES * 60),
    timeout_minutes=TIMEOUT_MINUTES,
    cleanup_timeout_seconds=1800,
)
def firewall_rules_controller_and_wakeup_faults_are_safe(test: smoke.KindAdmin) -> None:
    """With a run's revision A adopted, B is pushed while the workers'
    assignment rows are held: the controller is stopped while it holds the
    canary's lease, every controller is killed, and the next one takes the
    lapsed lease back and issues once; the same again for the rolling
    target after promotion, and B completes with every target issued once,
    enforced and checked on new launches. Then, with the canary's node-api cut
    and its trigger held before the push, the issuance's wake is lost and
    node-ctl's fetch at its restart delivers the revision; once wakes flow,
    it is done, and aborted. Last, a rolling target whose trigger stays held
    fails as never asked at max_attempts, the rollout unadopted, and an
    abort moves both workers back."""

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

    with test.phase("adopt the run's revision A"):
        a = firewall.push(case_revision(run, "a"), expected=standing, reason="space_smoke firewall faults A")
        firewall.await_canary_done(a)
        firewall.promote(a)
        firewall.await_completed(a)

    with test.phase("every controller killed mid-issue, in canary and rolling: each target issued once"):
        b, canary, other = faults.kill_controllers_mid_issue(run, a)
        test.record("canary", vars(canary))
        guests = {worker: faults.expect_launch_checked(worker, b.revision) for worker in (canary, other)}
        for worker, guest in guests.items():
            faults.await_slots(worker, [guest], b.revision)

    with test.phase("a wake lost to the canary is recovered by node-ctl's fetch at its start"):
        faults.lost_wake(run, b, canary, [guests[canary]])

    with test.phase("a rolling target whose trigger stays held fails at max_attempts"):
        faults.wake_held_fails(run, b, guests, canary, other)

    firewall.expect_node_managers_unchanged("by the end of the run")

    with test.phase("nothing is left unfinished, held or blocked"):
        faults.expect_clean()

    with test.phase("put the firewall rules settings back, the public API first"):
        firewall.restore_settings()
