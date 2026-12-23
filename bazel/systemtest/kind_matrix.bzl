"""The Kind systemtest matrix, defined once.

`BUILD.bazel` generates one test target per entry, and the Kind workflows run
one GitHub matrix job per target. GitHub expands a matrix before any step runs,
so the workflows keep literal lists; `:kind_matrix_workflows_test` fails when
they drift from these values.
"""

# Kubernetes-substrate smoke shards: `kind_smoke_shard_{1..N}_test`.
KIND_SMOKE_SHARD_COUNT = 14

# Direct-substrate smoke shards: `kind_direct_smoke_shard_{1..N}_test`.
KIND_DIRECT_SHARD_COUNT = 5

# Firewall-rules scenarios: `kind_firewall_rules_<short name>_test`.
# `rollout_proves_and_adopts` needs `--config=kind-test-hooks`
# (`SPACE_NODECTL_TEST_FIREWALL_RULES_WITHHOLD_REPORT`).
KIND_FIREWALL_RULES_SCENARIOS = {
    "controller_and_wakeup_faults_are_safe": "local.firewall_rules_controller_and_wakeup_faults_are_safe",
    "held_wakeup_fails_at_max_attempts": "local.firewall_rules_held_wakeup_fails_at_max_attempts",
    "node_manager_crashes_are_safe": "local.firewall_rules_node_manager_crashes_are_safe",
    "refused_install_stops_rollout": "local.firewall_rules_refused_install_stops_rollout",
    "rollout_proves_and_adopts": "local.firewall_rules_rollout_proves_and_adopts",
}

def kind_matrix_json():
    """Returns the matrix as JSON, the form `:kind_matrix_workflows_test` reads.

    Returns:
      A JSON object string with `smoke_shards`, `direct_shards` and
      `firewall_scenarios`.
    """
    return json.encode_indent({
        "direct_shards": KIND_DIRECT_SHARD_COUNT,
        "firewall_scenarios": sorted(KIND_FIREWALL_RULES_SCENARIOS.keys()),
        "smoke_shards": KIND_SMOKE_SHARD_COUNT,
    })
