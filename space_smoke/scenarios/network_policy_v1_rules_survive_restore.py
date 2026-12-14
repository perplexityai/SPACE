"""V1 ECW network-policy enforcement across suspend and restore."""

import space_smoke as smoke

ALLOWED_DOMAIN = "https://example.com/"
# Keep a non-overlapping IP allow reachable so a restore that drops every IP
# rule cannot still pass the overlapped denial via default deny.
ALLOWED_IP = "http://1.1.1.2/"
OVERLAPPED = "http://1.0.0.1/"
# Domain allows implicitly admit the reserved resolvers, so use another IP.
UNLISTED = "http://1.1.1.3/"


@smoke.scenario(
    "network_policy.v1_rules_survive_restore",
    sandbox=smoke.network_policy_sandbox(
        internet=False,
        allow=("1.0.0.1/32", "1.1.1.2/32", "example.com"),
        deny=("1.0.0.0/24",),
    ),
)
def v1_rules_survive_restore(test: smoke.Ecw) -> None:
    """A V1 allow/deny policy enforces deny-before-allow and default deny, and
    retains the same behavior after the sandbox is suspended and restored.
    """

    with test.phase("verify V1 policy after creation"):
        test.network_policy.verify_egress(
            reachable=(ALLOWED_DOMAIN, ALLOWED_IP),
            blocked=(OVERLAPPED, UNLISTED),
        )

    with test.phase("suspend and restore sandbox"):
        test.pause()
        test.reconnect_by_id()

    with test.phase("verify V1 policy after restore"):
        test.network_policy.verify_egress(
            reachable=(ALLOWED_DOMAIN, ALLOWED_IP),
            blocked=(OVERLAPPED, UNLISTED),
        )
