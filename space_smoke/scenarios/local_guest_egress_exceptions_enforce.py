"""Non-empty node-manager guest egress allow and deny exceptions hold in nft and live guest traffic."""

import space_smoke as smoke
from space_smoke.firewall_rules import ALLOWED_PORT, BLOCKED_PORT


@smoke.scenario(
    "local.guest_egress_exceptions_enforce",
    sandbox=smoke.SandboxConfig(timeout=600),
    cleanup_timeout_seconds=360,
)
def guest_egress_exceptions_enforce(test: smoke.KindAdmin) -> None:
    """Without guest egress exceptions, a Firecracker guest reaches both worker-local
    test ports (`198.18.71.1:18081` and `198.18.71.1:18082`) and its slot's
    `pre_tproxy_guardrails` chain carries no `operator-egress-*` rules. With
    `SPACE_NODEMGR_GUEST_EGRESS_ALLOW_DESTINATIONS=198.18.71.1:18082` and
    `SPACE_NODEMGR_GUEST_EGRESS_DENY_CIDRS=198.18.71.0/24` rolled onto worker
    node-manager, a new guest's `pre_tproxy_guardrails` chain installs the allow
    rule before the packaged RFC1918 drops and the deny rule after them, TCP to
    `:18081` times out before TPROXY, and TCP to `:18082` still succeeds. Restoring
    the standing env removes the operator rules and reopens `:18081` for new guests."""

    egress = test.guest_egress_exceptions

    with test.phase("start worker test listeners and capture standing node-manager guest egress env"):
        egress.prepare()

    with test.phase("control: without exceptions a guest reaches both ports and has no operator rules"):
        control_guest = egress.create_guest()
        egress.expect_no_operator_rules(control_guest, stage="control")
        egress.expect_reachable(control_guest, BLOCKED_PORT, stage="control")
        egress.expect_reachable(control_guest, ALLOWED_PORT, stage="control")

    with test.phase("with allowDestinations and denyCidrs configured, nft rules and guest traffic enforce both"):
        egress.enable_exceptions()
        enforced_guest = egress.create_guest()
        egress.expect_enforced_operator_rules(enforced_guest, stage="enforced")
        egress.expect_reachable(enforced_guest, ALLOWED_PORT, stage="enforced")
        egress.expect_blocked(enforced_guest, BLOCKED_PORT, stage="enforced")

    with test.phase("restoring standing settings removes operator rules and reopens the denied port"):
        egress.restore_standing()
        restored_guest = egress.create_guest()
        egress.expect_no_operator_rules(restored_guest, stage="restored")
        egress.expect_reachable(restored_guest, BLOCKED_PORT, stage="restored")
