"""Non-empty node-manager guest egress exceptions: pre_tproxy_guardrails rule comments/order and two guest TCP outcomes."""

import space_smoke as smoke
from space_smoke.firewall_rules import ALLOWED_PORT, BLOCKED_PORT


@smoke.scenario(
    "local.guest_egress_exceptions_enforce",
    sandbox=smoke.SandboxConfig(timeout=600),
    cleanup_timeout_seconds=360,
)
def guest_egress_exceptions_enforce(test: smoke.KindAdmin) -> None:
    """Without guest egress exceptions, a Firecracker guest connects over TCP to
    both worker-local test ports (`198.18.71.1:18081` and `198.18.71.1:18082`)
    and its slot's `pre_tproxy_guardrails` chain has no `operator-egress-*`
    rule comments. With
    `SPACE_NODEMGR_GUEST_EGRESS_ALLOW_DESTINATIONS=198.18.71.1:18082` and
    `SPACE_NODEMGR_GUEST_EGRESS_DENY_CIDRS=198.18.71.0/24` rolled onto worker
    node-manager, a new guest's `pre_tproxy_guardrails` rule comments place the
    allow comment immediately before the first packaged RFC1918 comment and the
    deny comment last after the packaged rules, TCP to `:18081` times out
    without connecting, and TCP to `:18082` still succeeds. Restoring the
    standing env removes the `operator-egress-*` comments and `:18081` connects
    again for new guests."""

    egress = test.guest_egress_exceptions

    with test.phase("start worker test listeners and capture standing node-manager guest egress env"):
        egress.prepare()

    with test.phase("control: without exceptions a guest reaches both ports and has no operator rule comments"):
        control_guest = egress.create_guest()
        egress.expect_no_operator_rules(control_guest, stage="control")
        egress.expect_reachable(control_guest, BLOCKED_PORT, stage="control")
        egress.expect_reachable(control_guest, ALLOWED_PORT, stage="control")

    with test.phase(
        "with allowDestinations and denyCidrs configured, check pre_tproxy_guardrails comments, order, and both TCP outcomes"
    ):
        egress.enable_exceptions()
        enforced_guest = egress.create_guest()
        egress.expect_enforced_operator_rules(enforced_guest, stage="enforced")
        egress.expect_reachable(enforced_guest, ALLOWED_PORT, stage="enforced")
        egress.expect_blocked(enforced_guest, BLOCKED_PORT, stage="enforced")

    with test.phase("restoring standing settings removes operator rule comments and reopens the denied port"):
        egress.restore_standing()
        restored_guest = egress.create_guest()
        egress.expect_no_operator_rules(restored_guest, stage="restored")
        egress.expect_reachable(restored_guest, BLOCKED_PORT, stage="restored")
