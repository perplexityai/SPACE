"""A firewall rules rollout is promoted, completed and adopted only on authenticated reports."""

import space_smoke as smoke
from space_smoke.firewall_rules import ALLOWED_PORT, BLOCKED_PORT, drop_rule, ruleset

# A blocks only a port nothing listens on, so every guest reaches both
# destinations under it. B adds the blocked port, C the allowed one.
UNUSED = drop_rule("block-unused-port", 18089)
REVISION_A = ruleset(UNUSED)
REVISION_B = ruleset(UNUSED, drop_rule("block-blocked-port", BLOCKED_PORT))
REVISION_C = ruleset(UNUSED, drop_rule("block-blocked-port", BLOCKED_PORT), drop_rule("block-allowed-port", ALLOWED_PORT))


# Turns the firewall rules path on for the run and puts it back
# (`space_smoke/firewall_rules.py`). Ends inconclusive, naming the reason,
# with fewer than two live workers, an unfinished rollout already on the
# bench, a denied privilege, or no readback. Tear the bench down after a
# run: no abort exists, and the run leaves C's rollout unfinished.
@smoke.scenario(
    "local.firewall_rules_rollout_proves_and_adopts",
    tier="manual",
    manual_reason=(
        "Rolls the Internal API, every worker node-manager and node-ctl, the cluster controller and "
        "the public APIs to turn the firewall rules path on, and back, and withholds one worker's "
        "reports; there is no abort, so the rollout it leaves unfinished makes every later run "
        "inconclusive until the bench is recreated."
    ),
    test_hooks="SPACE_NODECTL_TEST_FIREWALL_RULES_WITHHOLD_REPORT",
    # Under 10 minutes on an idle bench: thirteen workload rollouts (six
    # each way and the withheld report's, about 80 s per direction), three
    # canaries and two completions at the run's controller timings, four
    # creates, the probes and the holds. The 75 minutes before cleanup's 30
    # absorb a few slow rollouts or waits, not every bound at once.
    timeout_minutes=105,
    # Cleanup may have to own the settings' six rollouts back.
    cleanup_timeout_seconds=1800,
)
def firewall_rules_rollout_proves_and_adopts(test: smoke.KindAdmin) -> None:
    """A revision A pushed against the default is proved on its canary,
    promoted and completed, and adopted. B pushed against A is then done
    on the canary only: its guests drop what B blocks while a guest on the
    other worker, still on A, reaches it, and a new sandbox on the canary
    launches under B while A is the default. Promoted at a fresh generation, B
    completes on every saved target from their reports and becomes the
    default, every guest and the other worker's idle slot enforcing it.
    Last, with the other worker's reports withheld, C pushed against B and
    promoted is installed there, but that worker's item never becomes done,
    the rollout never completes and B stays the default."""

    firewall = test.firewall_rules

    with test.phase("the bench serves firewall rollouts on two live workers"):
        firewall.require_served()
        standing = firewall.adopted()

    with test.phase("turn the firewall rules path on, the Internal API first"):
        firewall.turn_on()
    firewall.record_node_managers()

    with test.phase("both test-owned destinations answer on every worker"):
        firewall.start_destinations()

    with test.phase("bootstrap A against the standing default"):
        a = firewall.push(REVISION_A, expected=standing, reason="space_smoke firewall rules A")
        canary = firewall.await_canary_done(a)
        firewall.promote(a)
        firewall.await_completed(a)
        other = next(worker for worker in firewall.workers if worker != canary)
        test.record("canary", vars(canary))

    with test.phase("baseline: guests on both workers reach both destinations under A"):
        guests = [firewall.create_guest(on=canary), firewall.create_guest(on=canary)]
        bystander = firewall.create_guest(on=other)
        for guest, on in ((guests[0], canary), (guests[1], canary), (bystander, other)):
            firewall.expect_reachable(guest, BLOCKED_PORT)
            firewall.expect_reachable(guest, ALLOWED_PORT)
            firewall.expect_rules(guest, on, REVISION_A)

    with test.phase("push B against A"):
        b = firewall.push(REVISION_B, expected=a.revision_id, reason="space_smoke firewall rules B")
        test.verify(
            b.review is None or (
                b.review.get("kind") == "against" and b.review.get("base_revision_id") == a.revision_id
                and b.review.get("changes") == [{"change": "added", "rule_id": "block-blocked-port"}]
            ),
            "B's review names A as its base and the one rule it adds",
            review=b.review,
        )
        firewall.require_canary(b, canary)
        firewall.await_canary_done(b)

    with test.phase("the canary drops what B blocks while the other worker, still on A, reaches it"):
        # Done is the canary's pass settled and its census matched.
        for guest in guests:
            firewall.expect_rules(guest, canary, REVISION_B)
        firewall.expect_blocked(guests[0], BLOCKED_PORT)
        firewall.expect_reachable(guests[0], ALLOWED_PORT)
        firewall.expect_rules(bystander, other, REVISION_A)
        firewall.expect_reachable(bystander, BLOCKED_PORT)

    with test.phase("a new sandbox on the canary launches under B while A is the default"):
        guests.append(firewall.create_guest(on=canary))
        firewall.expect_rules(guests[2], canary, REVISION_B)
        firewall.expect_blocked(guests[2], BLOCKED_PORT)

    with test.phase("B is done on the canary, stays in canary, and A is still the default"):
        firewall.hold_canary(b, adopted=a.revision_id)

    with test.phase("promote B: every target done, B adopted and enforced everywhere"):
        firewall.promote(b)
        firewall.await_completed(b)
        for guest in guests:
            firewall.expect_rules(guest, canary, REVISION_B)
        firewall.expect_rules(bystander, other, REVISION_B)
        # The other worker's promotion pass listed its idle slot; a slot
        # made after its worker's pass is left to the next delivery.
        firewall.expect_idle_rules(other, REVISION_B)
        for guest in (guests[0], bystander):
            firewall.expect_blocked(guest, BLOCKED_PORT)
            firewall.expect_reachable(guest, ALLOWED_PORT)

    with test.phase("withhold the other worker's reports, then push C against B and promote it"):
        firewall.withhold_report(other)
        c = firewall.push(REVISION_C, expected=b.revision_id, reason="space_smoke firewall rules C")
        firewall.require_canary(c, canary)
        firewall.await_canary_done(c)
        firewall.promote(c)

    with test.phase("the other worker enforces C but, unreported, its item is never done"):
        # No Done signal here: wait for its pass.
        firewall.await_rules(bystander, other, REVISION_C)
        firewall.expect_blocked(bystander, ALLOWED_PORT)
        firewall.hold_withheld(c, other, adopted=b.revision_id)

    firewall.expect_node_managers_unchanged("by the end of the run")

    with test.phase("put the firewall rules settings back, the public API first"):
        firewall.restore_settings()
