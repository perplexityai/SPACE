"""A firewall rules push reaches one canary, changes only what it blocks there, and is proved by its report."""

import space_smoke as smoke
from space_smoke.firewall_rules import ALLOWED_PORT, BLOCKED_PORT, drop_rule, ruleset
from space_smoke.runtime import InconclusiveSmoke

# B drops the blocked port and, so a readback shows more than one rule, a
# port nothing listens on.
REVISION_B = ruleset(drop_rule("block-blocked-port", BLOCKED_PORT), drop_rule("block-unused-port", 18089))


# Turns the firewall rules path on for the run and puts it back
# (`space_smoke/firewall_rules.py`). Ends inconclusive, naming the reason,
# with fewer than two live workers, an unfinished rollout already on the
# bench, a denied privilege, or no readback.
@smoke.scenario(
    "local.firewall_rules_rollout_proves_and_adopts",
    tier="manual",
    manual_reason=(
        "Rolls the Internal API, every worker node-manager and node-ctl, the cluster controller and "
        "the public APIs to turn the firewall rules path on, and back; there is no abort, so the "
        "rollout it leaves unfinished makes every later run inconclusive until the bench is recreated."
    ),
    # The scenario's budget before cleanup's 30 minutes: six rollouts each
    # way (about 80 s on an idle bench, up to 10 minutes), the canary (20 s
    # at the run's controller timings, up to 5 minutes), a create, the probes
    # and the hold: about 30 minutes in the worst case.
    timeout_minutes=60,
    # Cleanup may have to own the settings' six rollouts back.
    cleanup_timeout_seconds=1800,
)
def firewall_rules_rollout_proves_and_adopts(test: smoke.KindAdmin) -> None:
    """On a bench with no firewall default, a revision pushed against none
    is issued to one canary only, and its node's report makes that item
    done. A sandbox on the canary then times out connecting to the port the
    revision blocks and reaches the other, and its slot's namespace enforces
    chain guest_drop with one rule per revision rule. The rollout stays in
    canary and nothing is adopted."""

    firewall = test.firewall_rules

    with test.phase("the bench serves firewall rollouts on two live workers, with no default"):
        firewall.require_served()
        if firewall.adopted() is not None:
            raise InconclusiveSmoke("the bench already has a firewall rules default; recreate it")

    with test.phase("turn the firewall rules path on, the Internal API first"):
        firewall.turn_on()
    firewall.record_node_managers()

    with test.phase("both test-owned destinations answer on every worker"):
        firewall.start_destinations()

    with test.phase("push B against no default"):
        pushed = firewall.push(REVISION_B, expected=None, reason="space_smoke firewall rules B")
        test.verify(
            pushed.review is None or pushed.review.get("kind") == "first_push",
            "a push against no default is a first push",
            review=pushed.review,
        )

    with test.phase("only the canary is issued B, and its report makes it done"):
        canary = firewall.await_canary_done(pushed)
        test.record("canary", vars(canary))

    with test.phase("a sandbox on the canary drops what B blocks and reaches the rest"):
        guest = firewall.create_guest(on=canary)
        firewall.expect_reachable(guest, ALLOWED_PORT)
        firewall.expect_blocked(guest, BLOCKED_PORT)
        firewall.expect_rules(guest, canary, REVISION_B)

    with test.phase("B stays in canary and nothing is adopted"):
        firewall.hold_canary(pushed, adopted=None)

    firewall.expect_node_managers_unchanged("by the end of the run")

    with test.phase("put the firewall rules settings back, the public API first"):
        firewall.restore_settings()
