"""The firewall rules switches render only when their chart keys are set."""

from kind_chart_render import KIND_DIR, env_by_name, object_named, render

INTERNAL_API_CHART = KIND_DIR / "charts/space-internal-api-local"
INTERNAL_API_SETTINGS = {
    "clusterApiAuth.firewallRulesFetchServiceAccounts": (
        "SPACE_CLUSTER_API_AUTH_FIREWALL_RULES_FETCH_SERVICE_ACCOUNTS"
    ),
    "clusterApiAuth.firewallRulesReportServiceAccounts": (
        "SPACE_CLUSTER_API_AUTH_FIREWALL_RULES_REPORT_SERVICE_ACCOUNTS"
    ),
    "firewallRules.enrolledNodes": "SPACE_FIREWALL_RULES_ENROLLED_NODES",
}


def internal_api_env(*extra: str) -> dict[str, dict]:
    documents = render(INTERNAL_API_CHART, "space", *extra)
    return env_by_name(object_named(documents, "Deployment", "space-internal-api"))


def test_internal_api_renders_each_firewall_setting_only_when_set():
    assert not set(INTERNAL_API_SETTINGS.values()) & set(internal_api_env())
    sets = [
        argument
        for index, key in enumerate(INTERNAL_API_SETTINGS)
        for argument in ("--set", f"{key}={{a{index},b{index}}}")
    ]
    env = internal_api_env(*sets)
    for index, setting in enumerate(INTERNAL_API_SETTINGS.values()):
        assert env[setting] == {"name": setting, "value": f"a{index},b{index}"}
