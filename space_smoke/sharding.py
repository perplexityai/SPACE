"""Deterministic duration-balanced partitions of an already eligible inventory."""

from collections.abc import Mapping
from typing import Any

from space_smoke.registry import Scenario, ScenarioRegistry

# Rounded Kind wall-clock seconds, including scenario setup and cleanup. These
# are scheduling hints, not timeouts or an allowlist. New/renamed scenarios get
# a conservative default and always participate. Refresh from successful runs'
# RUN/END timestamps; keep API surfaces separate because their costs differ.
#
# Routine Kind cases use medians from successful Bazel Kind Matrix CI runs
# 49187910420, 49190127362, and 49192006346 (2026-12-14, otel, 16-core
# runners), rounded to the nearest second. These are scheduling hints, not
# latency guarantees. Kind benches run with SPACE_DRAIN_V2_ENABLED=true by
# default, so the four `drain_v1=True` scenarios are skipped at runtime (~0s);
# they use a minimal weight of 1s so they stay distributed across distinct
# shards without skewing LPT capacity away from active scenarios. Absent
# diagnostic, browser, and non-routine drain-v2 cases retain their earlier
# documented hints.
_DURATION_SECONDS = {
    "ecw": {
        "ecw.access_idle_reconnect_preserves_workspace": 20,
        "ecw.background_process_control": 3,
        "ecw.cold_create_environment": 5,
        "ecw.command_round_trip": 2,
        "ecw.domain_access_survives_default_deny": 3,
        "ecw.filesystem_mutations": 3,
        "ecw.filesystem_ownership": 3,
        "ecw.filesystem_private_boundary": 4,
        "ecw.filesystem_read_identity": 2,
        "ecw.filesystem_watcher": 2,
        "ecw.fork_idempotency": 6,
        "ecw.fork_isolation": 8,
        "ecw.guest_mptcp_segments_dropped": 6,
        "ecw.guest_vlan_frames_dropped": 7,
        "ecw.immediate_egress": 2,
        "ecw.internet_access_allowed": 3,
        "ecw.internet_access_denied": 6,
        "ecw.large_multipart_upload_round_trip": 3,
        "ecw.large_stdout_integrity": 2,
        "ecw.loopback_route_stays_open": 11,
        "ecw.pause_connect": 7,
        "ecw.pause_connect_race": 17,
        "ecw.pause_timeout_requires_connect": 12,
        "ecw.process_identity": 2,
        "ecw.process_reattach": 2,
        "ecw.public_port_to_all_interfaces": 4,
        "ecw.refresh_keepalive": 41,
        "ecw.sandbox_list_pagination": 4,
        "ecw.timeout_update": 53,
        "ecw.warm_pool_environment": 15,
        "ecw.warm_pool_shaped_claim": 11,
        "ecw.watcher_identity": 2,
        "local.btrfs_send_restore_failures_fail_closed": 87,
        "local.btrfs_send_restore_pulls_parent_template": 45,
        "local.concurrent_restore_converges_to_one_execution": 40,
        # Three local Kind runs each, with Playwright's Chromium on the host,
        # until CI runs them: CI withholds them unless a console path changes.
        # The median of each, summing the phase durations, bootstrap included.
        # The detail scenario's restore and second suspend and the lookup
        # scenario's second sandbox are in them.
        "local.console_destructive_actions_require_confirmation": 23,
        "local.console_links_resolve": 15,
        "local.console_operator_suspends_another_orgs_sandbox": 19,
        "local.console_sandbox_detail_complete_in_every_state": 22,
        "local.console_sandbox_lookup_accepts_every_id_form": 18,
        "local.console_turns_away_non_operators": 15,
        "local.deferred_btrfs_send_capture_restores_cross_node": 13,
        "local.ecw_template_build_from_oci_boots": 36,
        "local.egress_forward_rules_label_follows_node_ctl": 82,
        "local.encrypted_disk_forks": 58,
        "local.encrypted_resuspend_preserves_cow": 39,
        "local.forced_drain_evacuates_sandbox": 1,
        "local.garbage_collectors_reclaim_independent_resources": 135,
        "local.fork_suspended_cross_node": 11,
        "local.gentle_drain_leaves_sandbox_resident": 1,
        "local.interrupted_streamed_restore_retries_with_new_scope": 60,
        "local.interrupted_suspend_keeps_only_copy_until_discard": 76,
        "local.leader_election_brownout_keeps_one_leader": 127,
        "local.no_free_slot_refuses_cold_create": 74,
        "local.node_ctl_fence_refuses_and_reconciles": 10,
        "local.node_group_boundary_schedules": 138,
        "local.node_selector_extras_render_and_enforce": 63,
        "local.orphaned_restore_pod_gc_reaps_only_superseded": 81,
        "local.orphaned_restore_pod_gc_removes_suspended_warm_pod": 106,
        "local.pending_backup_census_reports_blocked_upload": 15,
        "local.private_template_build_isolation": 43,
        "local.rate_limiters_enforce_and_fail_open": 94,
        "local.reconcile_queue_gc_prunes_only_gone_nodes": 7,
        "local.restarted_btrfs_send_is_rejected_and_retried": 32,
        "local.restore_after_policy_change_starts_on_earlier_reference": 126,
        "local.retention_claim_finish_forward": 71,
        "local.retention_restore_source_guard": 37,
        "local.sandbox_manager_restart_leaves_teardown_suspend_to_its_teardown": 52,
        "local.sandbox_network_isolation_holds": 20,
        "local.storage_exchange_scoping": 29,
        "local.suspend_snapshot_rows_are_per_attempt": 15,
        "local.telemetry_reaches_local_backends": 67,
        "local.template_startup_recovery_decision_table": 20,
        "local.unanswered_template_deleted_after_wait": 104,
        "local.unscheduled_pod_backlog_sheds_cold_creates": 42,
        "local.warm_pool_policy_follows_new_release": 54,
        "local.warm_pool_worker_readiness_and_sigterm_handover": 162,
        "network_policy.v1_cidr_allow": 4,
        "network_policy.v1_cidr_deny": 4,
        "network_policy.v1_domain_binding": 3,
        "network_policy.v1_exact_ip_allow": 4,
        "network_policy.v1_exact_ip_deny": 4,
        "network_policy.v1_fastly_shared_edge_bypass": 2,
        "network_policy.v1_rules_survive_restore": 10,
        "network_policy.v1_tcp_dns_transport_respects_ip_allow": 4,
        "network_policy.v1_udp_deny_precedes_allow": 5,
        "network_policy.v1_udp_respects_cidr_allow": 6,
        "network_policy.v1_udp_respects_cidr_deny": 6,
        "network_policy.v1_udp_respects_ip_allow": 5,
        "network_policy.v1_udp_respects_ip_deny": 6,
        "network_policy.v1_wildcard_domain_allow": 5,
    },
    "native": {
        "ecw.background_process_control": 4,
        "ecw.command_round_trip": 2,
        "ecw.pause_connect": 7,
        "ecw.sandbox_list_pagination": 4,
        "native.encrypted_double_restore_retires_prior_pods": 32,
        "native.forced_drain_re_drains_re_placed_stopped_sandbox": 1,
        "native.forced_drain_re_drains_restarted_re_placed_stopped_sandbox": 1,
        "native.generated_sdk_conformance": 21,
        "native.guest_config_live_update": 5,
        "native.network_policy_live_update": 5,
        "native.resident_pause": 2,
        "native.stopped_restart_preserves_rootfs": 27,
        # The drain set, which runs by name and splits across benches with
        # `space_smoke list --prefix native.v2_ --shard I/N`, but for
        # native.v2_drain_evacuates_every_resident, which is routine too: the
        # median of three local Kind runs each (2026-11-25,
        # `smoke-kind-parallel.sh --repeat 3` on four benches of a 32-core
        # host, Kind's drain v2 values), setup and cleanup included. Replace
        # with CI medians once CI runs them.
        "native.v2_drain_evacuates_every_resident": 60,
        "native.v2_drain_holds_running_until_its_deadline": 122,
        "native.v2_drain_keeps_a_live_node_with_a_stale_instance": 289,
        "native.v2_drain_meets_user_calls": 145,
        "native.v2_drain_moves_ten_residents": 110,
        "native.v2_drain_outlived_by_a_dead_worker": 469,
        "native.v2_drain_paces_a_full_worker": 290,
        "native.v2_drain_preview_changes_nothing": 42,
        "native.v2_drain_refused_at_the_cap": 70,
        "native.v2_drain_refuses_stopped_sandboxes": 175,
        "native.v2_drain_replaced_while_shutting_down": 169,
        "native.v2_drain_survives_controller_restarts": 266,
        "native.v2_drain_survives_sandbox_manager_restarts": 199,
        "native.v2_drain_terminates_its_worker": 282,
        "native.v2_drain_waits_for_a_lingering_node": 267,
        "native.v2_drain_waits_for_an_unreachable_node": 205,
        "native.v2_drain_waits_out_blocked_uploads": 95,
        "native.v2_refuses_v1_drains": 6,
        "native.v2_undrain_mid_suspend": 79,
        "native.v2_undrain_unseals_the_worker": 114,
        "native.v2_undrain_with_the_controller_down": 47,
        "native_concurrency.command_idempotency": 3,
        "native_concurrency.create_idempotency": 2,
        "native_concurrency.independent_commands": 3,
        "native_concurrency.lifecycle_contention": 3,
        "native_concurrency.slow_reader": 4,
        "native_contract.command_attach_after_pause": 2,
        "native_contract.command_on_sandbox_not_running": 5,
        "native_contract.access_wakes_idle_suspended_sandboxes": 48,
        "native_contract.command_validation": 2,
        "native_contract.completed_delete_replay": 2,
        "native_contract.file_idempotency_across_origins": 2,
        "native_contract.file_idempotency_conflict": 2,
        "native_contract.file_operations_match_on_the_data_plane": 2,
        "native_contract.file_upload_admission_429": 10,
        "native_contract.file_write_size_boundary_on_the_data_plane": 4,
        "native_contract.permanent_command_error": 2,
        "native_contract.tenant_isolation": 3,
        "native_contract.token_scope": 2,
        "native_recovery.attached_stream_drains_through_data_plane_restart": 17,
        "native_recovery.command_survives_data_plane_restart": 14,
        "native_recovery.inline_work_survives_api_pod_kill_and_leader_failover": 123,
        "native_recovery.slow_operation_does_not_block_later_work": 18,
    },
}


# The API surfaces a sharded `--all` run covers, in the order
# scripts/tests/smoke-kind-typed.sh runs them. A shard runs its ECW scenarios
# and then its native ones, so its time is the sum of both passes: they are
# balanced together, not each on its own.
JOINT_SURFACES = ("ecw", "native")


def joint_inventories(
    registry: ScenarioRegistry,
    *,
    template: str | None,
    tiers: tuple[str, ...],
    include_scenarios: tuple[str, ...],
    backend: str,
    browser_selection: str,
    run_scenarios: tuple[str, ...] = (),
    substrate: str | None = None,
) -> dict[str, tuple[Scenario[Any], ...]]:
    """Each joint surface's eligible inventory, as a sharded `--all` pass filters it.

    The tiers and extra scenarios, or with `run_scenarios` exactly those, in
    that order and as often as listed, whatever their tier but not whatever
    their templates; then the surface, the backend, browser withholding, and
    (when known ahead of sharding) the substrate; mode-dependent skips come
    after the partition. Every pass of a sharded run partitions these, and so
    does anything that checks the run's coverage
    (scripts/tests/lib/kind_parallel_report.py).
    """

    selected = (
        tuple(
            scenario
            for scenario in map(registry.get, run_scenarios)
            if scenario.applies_to(template)
        )
        if run_scenarios
        else registry.select(
            category=None, template=template, tiers=tiers, include_scenarios=include_scenarios,
        )
    )
    return {
        surface: tuple(
            scenario
            for scenario in selected
            if surface in scenario.api_surfaces
            and backend in scenario.backends
            and (browser_selection != "withhold" or scenario.browser is None)
            and (substrate is None or substrate in scenario.substrates)
        )
        for surface in JOINT_SURFACES
    }


def named_withheld(
    registry: ScenarioRegistry,
    run_scenarios: tuple[str, ...],
    *,
    template: str | None,
    backend: str,
    browser_selection: str,
    substrate: str | None = None,
) -> list[tuple[str, str]]:
    """Each occurrence in `run_scenarios` that no joint surface's inventory
    holds (`joint_inventories`), with why: an unknown ID, a template it
    doesn't apply to, another backend, a surface no sharded run covers,
    browser withholding, or an incompatible substrate. A named run that
    withholds any did not run what it named. Mode-dependent skips are a
    bench's, known only once it is up."""

    withheld: list[tuple[str, str]] = []
    for scenario_id in run_scenarios:
        try:
            scenario = registry.get(scenario_id)
        except KeyError:
            withheld.append((scenario_id, "no such scenario"))
            continue
        if not scenario.applies_to(template):
            reason = f"applies to template(s) {', '.join(sorted(scenario.templates or ()))}, not {template}"
        elif backend not in scenario.backends:
            reason = f"runs only on backend(s) {', '.join(sorted(scenario.backends))}"
        elif not set(scenario.api_surfaces) & set(JOINT_SURFACES):
            reason = f"runs only on API surface(s) {', '.join(sorted(scenario.api_surfaces))}"
        elif browser_selection == "withhold" and scenario.browser is not None:
            reason = "needs a browser, which this run withholds"
        elif substrate is not None and substrate not in scenario.substrates:
            reason = f"runs only on substrate(s) {', '.join(sorted(scenario.substrates))}"
        else:
            continue
        withheld.append((scenario_id, reason))
    return withheld


def select_shard(
    scenarios: tuple[Scenario[Any], ...],
    *,
    index: int,
    count: int,
    api_surface: str,
    inventories: Mapping[str, tuple[Scenario[Any], ...]] | None = None,
) -> tuple[Scenario[Any], ...]:
    """Place expensive scenarios first on the lightest shard, then run by ID.

    With `inventories`, the eligible scenarios of every surface in it (the
    current one's being `scenarios`), the partition is of all their (surface,
    scenario) pairs at once, and this returns the current surface's share of
    shard `index`. Every pass of a run computes the same partition, so each
    pair still runs on exactly one shard.
    """

    chosen = shard_positions(
        scenarios, index=index, count=count, api_surface=api_surface, inventories=inventories
    )
    return tuple(sorted((scenarios[position] for position in chosen), key=lambda scenario: scenario.id))


def shard_positions(
    scenarios: tuple[Scenario[Any], ...],
    *,
    index: int,
    count: int,
    api_surface: str,
    inventories: Mapping[str, tuple[Scenario[Any], ...]] | None = None,
) -> tuple[int, ...]:
    """`select_shard`'s share as positions in `scenarios`, in position order.

    A named run lists a scenario once per occurrence, so its share keeps each
    occurrence apart and in the order named. Occurrences of one scenario
    have equal hints, IDs and surfaces; their positions break that tie, which
    changes which occurrence lands where but not how many land on each shard.
    """

    pools = dict(inventories or {})
    pools[api_surface] = scenarios
    items = [
        (surface, position, scenario, _DURATION_SECONDS.get(surface, {}).get(scenario.id, 30))
        for surface in sorted(pools)
        for position, scenario in enumerate(pools[surface])
    ]
    loads = [0] * count
    chosen: list[int] = []
    # Equal hints order by surface and ID, and equal loads choose the lower
    # shard index: neither discovery order nor process-local hash
    # randomization may change the assignment.
    for surface, position, scenario, seconds in sorted(
        items, key=lambda item: (-item[3], item[0], item[2].id, item[1])
    ):
        target = min(range(count), key=loads.__getitem__)
        loads[target] += seconds
        if target == index - 1 and surface == api_surface:
            chosen.append(position)
    return tuple(sorted(chosen))
