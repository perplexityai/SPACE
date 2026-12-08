"""A firewall rules revision the node can't install stops its rollout on the canary."""

import space_smoke as smoke
from space_smoke.firewall_rules import UNUSED_RULE, ruleset

OLD = ruleset(UNUSED_RULE)
# The API takes any protocol and field name; nft has no VLAN field on gretap.
REFUSED = ruleset(
    UNUSED_RULE,
    {
        "id": "gretap-vlan",
        "all_of": [{"left": {"payload": {"protocol": "gretap", "field": "vlan"}}, "op": "==", "right": 1}],
    },
)


TIMEOUT_MINUTES = 90

# Turns the firewall rules path on for the run and puts it back, as
# `local.firewall_rules_rollout_proves_and_adopts` does, and ends
# inconclusive for the same preflight reasons.
@smoke.scenario(
    "local.firewall_rules_refused_install_stops_rollout",
    tier="manual",
    manual_reason=(
        "Rolls the Internal API, every worker node-manager and node-ctl, the cluster controller and "
        "the public APIs to turn the firewall rules path on, and back."
    ),
    # Node readbacks aren't access; no guest may idle out within the run.
    sandbox=smoke.SandboxConfig(timeout=TIMEOUT_MINUTES * 60),
    # About 8 minutes: twelve workload rollouts, two canaries, a
    # completion, two creates and a hold.
    timeout_minutes=TIMEOUT_MINUTES,
    # Cleanup may have to own the settings' six rollouts back.
    cleanup_timeout_seconds=1800,
)
def firewall_rules_refused_install_stops_rollout(test: smoke.KindAdmin) -> None:
    """With an old revision adopted and enforced on the canary, a revision
    nft refuses fails the canary's item as refused by the node, with nft's
    error. The rollout stays in canary with the default unchanged, the
    canary's guest keeps the old rules, and a new sandbox there launches on
    them. An abort frees the rollout slot and assigns the canary the old
    revision anew."""

    firewall = test.firewall_rules

    with test.phase("the bench serves firewall rollouts on two live workers"):
        firewall.require_served()
        standing = firewall.adopted()

    with test.phase("turn the firewall rules path on, the Internal API first"):
        firewall.turn_on()
    firewall.record_node_managers()

    with test.phase("adopt the old revision, and a guest on the canary enforces it"):
        old = firewall.push(OLD, expected=standing, reason="space_smoke firewall rules old")
        canary = firewall.await_canary_done(old)
        firewall.promote(old)
        firewall.await_completed(old)
        test.record("canary", vars(canary))
        guest = firewall.create_guest(on=canary)
        firewall.expect_rules(guest, canary, OLD)

    with test.phase("push a revision nft refuses: the canary's item fails as refused"):
        refused = firewall.push(REFUSED, expected=old.revision_id, reason="space_smoke firewall rules refused")
        firewall.require_canary(refused, canary)
        firewall.await_refused(refused, canary)

    with test.phase("the rollout stops in canary, the default and the canary's rules unchanged"):
        firewall.hold_canary(refused, adopted=old.revision_id)
        firewall.expect_rules(guest, canary, OLD)

    with test.phase("a new sandbox on the canary launches on the old rules"):
        firewall.expect_rules(firewall.create_guest(on=canary), canary, OLD)

    with test.phase("an abort frees the rollout slot"):
        firewall.abort(refused, adopted=old.revision_id)

    firewall.expect_node_managers_unchanged("by the end of the run")

    with test.phase("put the firewall rules settings back, the public API first"):
        firewall.restore_settings()
