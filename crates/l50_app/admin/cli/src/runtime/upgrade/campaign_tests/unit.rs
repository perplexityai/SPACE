use std::time::Duration;

use pplx_space_execution_catalog::catalog::initial_environment_reference;

use super::{
    super::{
        Paged as _, UpgradePolicy, UpgradePopulation, UpgradeState,
        campaign::report::{
            CampaignRunReport, CampaignSummaryEntry, WireCampaign, WireCampaignPage,
            collect_campaign_warnings, held_reason, passed_canary_gate, past_canary_reason,
            render_campaign_report, timeout_reason,
        },
        rollback::report::CampaignPhase,
        state::ClusterIdentity,
        support::*,
    },
    *,
};
use crate::{admin_client::WarmPoolConfigResponse, runtime::campaign::ItemCounts};

fn de<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn source_ranking_baseline_twin_discovery_and_campaign_report_invariants() {
    let [e0, e1, e2, e3, e4] = [E0, E1, E2, E3, E4].map(|raw| raw.parse().unwrap());
    let policy_env = |env, state, is_default| json!({ "environment_ref": env, "state": state, "is_default": is_default });
    let raw = [
        (E0, "deprecated", 1),
        (E2, "allowed", 3),
        (E3, "allowed", 0),
        (E4, "deprecated", 5),
    ];
    let mut environments: Vec<_> = raw
        .map(|(env, state, _)| policy_env(env, state, false))
        .into();
    environments.push(policy_env(E1, "allowed", true));
    let policy: UpgradePolicy = de(json!({
        "generation": 5,
        "default_environment_ref": E1,
        "legacy_unbound_allowed": true,
        "environments": environments,
    }));
    let population_envs = raw.map(|(env, state, count)| pop_env(env, state, false, count));
    let population: UpgradePopulation = de(json!({
        "generation": 5,
        "environments": population_envs,
        "unbound": pop_bucket(2),
        "unrecorded": pop_bucket(0),
        "invalid": pop_bucket(1),
    }));
    let (sources, skipped) = discover_sources(&[], e1, &policy, &population, Some(e0));
    assert_eq!(sources, vec![e0, e2, initial_environment_reference(), e4]);
    assert_eq!(skipped, vec![e3]);
    assert_eq!(
        discover_sources(&[e2, e0, e2], e1, &policy, &population, None),
        (vec![e2, e0], Vec::new())
    );
    let sparse_policy: UpgradePolicy = de(json!({
        "generation": 5,
        "default_environment_ref": E1,
        "legacy_unbound_allowed": false,
        "environments": [policy_env(E1, "allowed", true)],
    }));
    let sparse_sources = discover_sources(&[], e1, &sparse_policy, &population, None).0;
    assert!(sparse_sources.contains(&e2));

    let cluster = ClusterIdentity {
        id: uuid(CLUSTER_ID),
        name: "alpha".into(),
    };
    let no_baseline = UpgradeState::new(&cluster);
    let mut state = UpgradeState::new(&cluster);
    state.campaign.record_sources([e0]);
    let releases: Vec<WireTemplateRelease> = de(json!([
        release_json(R_SRC, H_CODE, &["latest"]),
        release_json(R_TWIN, H_CODE, &[]),
        release_json(R_TAG, H_CODE, &["canary"]),
        release_json(R_POST, H_POST, &["latest"]),
    ]));
    let pools: Vec<WarmPoolConfigResponse> = de(json!([
        manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
        manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)),
        manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2)),
    ]));
    let base_releases: Vec<WireTemplateRelease> = de(json!([
        release_json(R_SRC, H_CODE, &["latest"]),
        release_json(R_POST, H_POST, &["latest"]),
    ]));
    let collected = collect_baseline(
        &population,
        e1,
        &sources,
        &base_releases,
        &[pools[0].clone(), pools[2].clone()],
        true,
    );
    assert!(!collected.exclusively_on_sources);
    assert_eq!(collected.non_target_releases, Some(12));
    let mut unrecorded_population = population.clone();
    unrecorded_population.invalid.template_releases = 0;
    assert!(
        collect_baseline(&unrecorded_population, e1, &sources, &[], &[], true)
            .exclusively_on_sources
    );
    unrecorded_population.unrecorded.template_releases = 1;
    assert!(
        !collect_baseline(&unrecorded_population, e1, &sources, &[], &[], true)
            .exclusively_on_sources
    );
    assert!(state.campaign.record_baseline(collected.clone()));
    assert!(!state.campaign.record_baseline(collected));
    state.campaign.record_baseline(PreCampaignBaseline {
        exclusively_on_sources: false,
        non_target_releases: Some(1),
        release_ids: vec![uuid(R_SRC), uuid(R_POST)],
        pool_ids: vec![uuid(P_SRC), uuid(P_POST)],
        build_keys: vec![
            format!("code-runtime@{}", H_CODE.trim_start_matches("sha256:")),
            format!("code-runtime@{}", H_POST.trim_start_matches("sha256:")),
        ],
    });

    let empty: (Vec<Uuid>, Vec<Uuid>) = (vec![], vec![]);
    assert_eq!(discover_twins(&releases, &pools, &no_baseline, true), empty);
    assert_eq!(discover_twins(&releases, &pools, &state, false), empty);
    let (twins, twin_pools) = discover_twins(&releases, &pools, &state, true);
    assert_eq!(twins, vec![uuid(R_TWIN)]);
    assert_eq!(twin_pools, vec![uuid(P_TWIN)]);
    const H_LATE: &str = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
    const H_SOLO: &str = "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    let late: Vec<WireTemplateRelease> = de(json!([
        rel_at(CAMP_1, H_LATE, &["latest"], "2026-12-08T00:01:00Z"),
        rel_at(CAMP_2, H_LATE, &[], "2026-12-08T00:01:01Z"),
        rel_at(P_AUTO, H_SOLO, &[], "2026-12-08T00:02:00Z"),
    ]));
    assert_eq!(
        discover_twins(&late, &[], &state, true).0,
        vec![uuid(CAMP_2)]
    );

    let deadline = UpgradeDeadline::new(Duration::from_secs(60)).unwrap();
    assert_eq!(deadline.capped(Duration::from_secs(5)).secs(), 5);
    assert_eq!(deadline.capped(Duration::from_secs(120)).secs(), 60);

    let page: WireCampaignPage = de(json!({
        "campaigns": [{
            "id": CAMP_1,
            "kind": "templates",
            "from_environment_ref": E0,
            "to_environment_ref": E1,
            "phase": "canary",
            "generation": 2,
            "max_in_flight_per_cluster": 10,
            "failure_budget": 5,
            "items": { "pending": 1, "in_flight": 0, "done": 1, "failed": 0, "skipped": 0 },
            "held": { "reason": "nodes_dont_read_twins", "detail": "stale worker" },
        }],
        "next_after": CAMP_2,
    }));
    assert_eq!(page.next_after(), Some(uuid(CAMP_2)));
    let mut campaign: WireCampaign = page.campaigns[0].clone();
    assert_eq!(campaign.max_in_flight_per_cluster, 10);
    assert_eq!(campaign.items.total(), 2);
    assert!(CampaignPhase::Completed.is_finished() && !campaign.phase.is_finished());
    assert!(
        held_reason(&campaign)
            .unwrap()
            .contains("nodes_dont_read_twins")
    );
    assert!(!passed_canary_gate(&campaign));
    campaign.phase = CampaignPhase::Paused;
    assert!(passed_canary_gate(&campaign));
    assert!(past_canary_reason(&campaign).contains("passed the canary gate"));
    assert!(timeout_reason(&campaign, 30).contains("timed out after 30s"));
    assert_eq!(
        ItemCounts {
            pending: 1,
            in_flight: 2,
            done: 3,
            failed: 4,
            skipped: 5,
        }
        .total(),
        15
    );

    let mut warnings = Vec::new();
    collect_campaign_warnings(&population, 1, e1, &mut warnings);
    assert_eq!(warnings.len(), 3);
    let report = CampaignRunReport {
        completed: false,
        dry_run: true,
        paused_at_canary: false,
        to_environment_ref: e1,
        sources: vec![e0, e2],
        skipped_empty_sources: vec![e3],
        campaign_ids: vec![campaign.id],
        campaigns: vec![
            CampaignSummaryEntry::Planned {
                from_environment_ref: e2,
            },
            CampaignSummaryEntry::observed(true, campaign),
        ],
        unbound_template_releases: 2,
        invalid_template_releases: 1,
        encryptable_pool_releases: 1,
        warnings,
        failure: None,
    };
    let rendered = render_campaign_report(&report);
    assert!(
        rendered.contains("DRY RUN") && rendered.contains("(dry-run)") && rendered.contains("0/5")
    );
}
