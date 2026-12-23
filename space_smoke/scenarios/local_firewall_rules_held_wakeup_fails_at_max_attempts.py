"""A held wakeup in a firewall rules rollout fails its target at max_attempts, and an abort moves the workers back."""

import uuid

import space_smoke as smoke
from space_smoke.firewall_rules import NODE_CTL, NODE_MANAGER
from space_smoke.firewall_rules_faults import case_revision


TIMEOUT_MINUTES = 60

# Turns the firewall rules path on for the run and puts it back, as
# `local.firewall_rules_rollout_proves_and_adopts` does, and ends
# inconclusive for the same preflight reasons, or when the controller picks
# another canary than revision A's (`space_smoke/firewall_rules_faults.py`).
# Apart from `local.firewall_rules_controller_and_wakeup_faults_are_safe`
# because the held target fails only past the controller's attempt deadline
# (`ATTEMPT_DEADLINE_SECONDS` in `space_smoke/firewall_rules.py`).
@smoke.scenario(
    "local.firewall_rules_held_wakeup_fails_at_max_attempts",
    tier="manual",
    manual_reason=(
        "Rolls the Internal API, every worker node-manager and node-ctl, the cluster controller and "
        "the public APIs to turn the firewall rules path on, and back, and holds a worker's node-api "
        "trigger past the attempt deadline; it can't share the bench with another firewall rules scenario."
    ),
    # Node readbacks aren't access; no guest may idle out within the run.
    sandbox=smoke.SandboxConfig(timeout=TIMEOUT_MINUTES * 60),
    timeout_minutes=TIMEOUT_MINUTES,
    cleanup_timeout_seconds=1800,
)
def firewall_rules_held_wakeup_fails_at_max_attempts(test: smoke.KindAdmin) -> None:
    """With a run's revision A adopted and a guest launched and checked on
    each worker, the next revision is pushed and its canary done. Then, with
    the other worker's node-api cut and its trigger held before the
    promotion, the rolling target fails as never asked at max_attempts, the
    rollout unadopted, and an abort, once wakes flow, moves both workers
    back to A."""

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

    with test.phase("adopt the run's revision A, enforced by a guest on each worker"):
        a = firewall.push(case_revision(run, "a"), expected=standing, reason="space_smoke firewall faults A")
        canary = firewall.await_canary_done(a)
        firewall.promote(a)
        firewall.await_completed(a)
        test.record("canary", vars(canary))
        other = next(worker for worker in firewall.workers if worker != canary)
        guests = {worker: faults.expect_launch_checked(worker, a.revision) for worker in (canary, other)}
        for worker, guest in guests.items():
            faults.await_slots(worker, [guest], a.revision)

    with test.phase("a rolling target whose trigger stays held fails at max_attempts"):
        faults.wake_held_fails(run, a, guests, canary, other)

    firewall.expect_node_managers_unchanged("by the end of the run")

    with test.phase("nothing is left unfinished, held or blocked"):
        faults.expect_clean()

    with test.phase("put the firewall rules settings back, the public API first"):
        firewall.restore_settings()
