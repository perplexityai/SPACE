use std::time::Duration;

use pplx_space_execution_catalog::catalog::initial_environment_reference;

use super::{
    super::{
        Paged as _, UpgradePolicy, UpgradePopulation, UpgradeState,
        campaign::{
            plan::{
                attached_preview_refusal, paused_reason, scan_campaigns_for_target,
                stored_limits_reason, terminal_successor_block, validate_adopted_campaigns,
            },
            report::{
                CampaignRunReport, CampaignSummaryEntry, WireCampaign, WireCampaignPage,
                collect_campaign_warnings, held_reason, passed_canary_gate, past_canary_reason,
                render_campaign_report, timeout_reason,
            },
        },
        rollback::report::CampaignPhase,
        state::ClusterIdentity,
        support::*,
    },
    *,
};
use crate::{
    admin_client::{CliError, WarmPoolConfigResponse},
    runtime::campaign::ItemCounts,
};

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

type Counts = (u64, u64, u64, u64);

pub(super) fn camp_json(
    id: &str,
    kind: &str,
    (from, to): (&str, &str),
    (phase, generation): (&str, u64),
    counts: Counts,
) -> Value {
    json!({
        "id": id,
        "kind": kind,
        "from_environment_ref": from,
        "to_environment_ref": to,
        "phase": phase,
        "generation": generation,
        "max_in_flight_per_cluster": 10,
        "failure_budget": 5,
        "updated_by_user_id": null,
        "items": {
            "pending": counts.0,
            "in_flight": counts.1,
            "done": counts.2,
            "failed": counts.3,
            "skipped": 0,
        },
    })
}

pub(super) fn tmpl_camp(
    id: &str,
    edge: (&str, &str),
    phase: &str,
    generation: u64,
    counts: Counts,
) -> Value {
    camp_json(id, "templates", edge, (phase, generation), counts)
}

#[test]
fn campaign_planning_adoption_and_preview_refusal_invariants() {
    let [e0, e1, e2] = [E0, E1, E2].map(|raw| raw.parse().unwrap());
    let clean: WireCampaign = de(tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 2, 0)));
    let zero_done: WireCampaign = de(tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 0, 0)));
    let partial: WireCampaign = de(tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 1, 1)));
    let aborted: WireCampaign = de(tmpl_camp(CAMP_1, (E0, E1), "aborted", 1, (0, 0, 1, 0)));
    let mut skipped_raw = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 0, 0));
    skipped_raw["items"]["skipped"] = json!(1);
    let skipped_only: WireCampaign = de(skipped_raw);

    assert_eq!(terminal_successor_block(e0, e1, &clean, false), None);
    assert_eq!(terminal_successor_block(e0, e1, &zero_done, false), None);
    assert!(
        terminal_successor_block(e0, e1, &clean, true)
            .unwrap()
            .contains("passed the canary gate")
    );
    assert_eq!(terminal_successor_block(e0, e1, &zero_done, true), None);
    for blocked in [&partial, &aborted, &skipped_only] {
        assert!(
            terminal_successor_block(e0, e1, blocked, false)
                .unwrap()
                .contains("refusing to start successor")
        );
    }

    let paused: WireCampaign = de(tmpl_camp(CAMP_1, (E0, E1), "paused", 3, (2, 0, 1, 5)));
    assert!(paused_reason(&paused).contains("--if-generation 3"));
    assert!(stored_limits_reason(&paused, 4, 2).contains("--wave-size 4, --failure-budget 2"));
    assert!(
        attached_preview_refusal(&paused, (false, 10, 5))
            .unwrap()
            .contains("stopped in phase=paused")
    );
    let ready_canary: WireCampaign = de(tmpl_camp(P_AUTO, (E0, E1), "canary", 0, (1, 0, 1, 0)));
    assert_eq!(
        attached_preview_refusal(&ready_canary, (false, 10, 5)),
        None
    );
    assert_eq!(attached_preview_refusal(&ready_canary, (true, 4, 2)), None);
    assert!(
        attached_preview_refusal(&ready_canary, (false, 4, 5))
            .unwrap()
            .contains("stored limits")
    );
    assert!(
        attached_preview_refusal(&ready_canary, (false, 10, 2))
            .unwrap()
            .contains("stored limits")
    );
    let inflight_canary: WireCampaign = de(tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 1, 1, 0)));
    assert_eq!(
        attached_preview_refusal(&inflight_canary, (false, 4, 2)),
        None
    );
    let rolling: WireCampaign = de(tmpl_camp(CAMP_1, (E0, E1), "rolling", 1, (1, 1, 1, 0)));
    assert!(
        attached_preview_refusal(&rolling, (true, 10, 5))
            .unwrap()
            .contains("passed the canary gate")
    );
    let mut held_raw = tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 0, 0, 0));
    held_raw["held"] = json!({ "reason": "target_not_default", "detail": "not default" });
    let held_canary: WireCampaign = de(held_raw);
    assert!(
        attached_preview_refusal(&held_canary, (false, 10, 5))
            .unwrap()
            .contains("target_not_default")
    );

    let aborted_inflight: WireCampaign =
        de(tmpl_camp(CAMP_1, (E2, E1), "aborted", 1, (0, 1, 0, 0)));
    assert!(matches!(
        scan_campaigns_for_target(&[aborted_inflight], &[e0], e1, false),
        Err(CliError::Argument(msg)) if msg.contains("in flight")
    ));
    let out_of_scope_unf: WireCampaign =
        de(tmpl_camp(CAMP_2, (E2, E1), "rolling", 1, (1, 0, 0, 0)));
    let (att_oos, term_oos) =
        scan_campaigns_for_target(std::slice::from_ref(&out_of_scope_unf), &[e0], e1, false)
            .unwrap();
    assert!(att_oos.is_empty() && term_oos.is_empty());
    assert!(matches!(
        scan_campaigns_for_target(&[out_of_scope_unf], &[e0], e1, true),
        Err(CliError::Argument(msg)) if msg.contains("still has unfinished")
    ));
    let wrong_target_unf: WireCampaign = de(tmpl_camp(CAMP_2, (E0, E3), "canary", 0, (1, 0, 0, 0)));
    assert!(matches!(
        scan_campaigns_for_target(&[wrong_target_unf], &[e0], e1, true),
        Err(CliError::Argument(msg)) if msg.contains("already has unfinished")
    ));
    let second_unf: WireCampaign = de(tmpl_camp(CAMP_2, (E0, E1), "rolling", 1, (1, 0, 0, 0)));
    let newer_done: WireCampaign = de(tmpl_camp(CAMP_2, (E0, E1), "completed", 1, (0, 0, 0, 0)));
    let (attached, terminal) = scan_campaigns_for_target(
        &[
            aborted.clone(),
            ready_canary.clone(),
            second_unf,
            newer_done.clone(),
        ],
        &[e0],
        e1,
        true,
    )
    .unwrap();
    assert_eq!(attached[&e0].id, ready_canary.id);
    assert_eq!(terminal[&e0].id, newer_done.id);

    let cluster = ClusterIdentity {
        id: uuid(CLUSTER_ID),
        name: "alpha".into(),
    };
    let mut state = UpgradeState::new(&cluster);
    state
        .bind_target(std::path::Path::new("upgrade-state.json"), true, e1)
        .unwrap();
    let (empty_srcs, empty_camps) =
        validate_adopted_campaigns(&[], &[], &[], &state, &cluster, e1).unwrap();
    assert!(empty_srcs.is_empty() && empty_camps.is_empty());
    assert!(matches!(
        validate_adopted_campaigns(&[clean.id], &[], std::slice::from_ref(&clean), &state, &cluster, e1),
        Err(CliError::Argument(msg)) if msg.contains("requires a saved rollback baseline")
    ));
    state.campaign.record_sources([e0, e2]);
    state.campaign.record_baseline(PreCampaignBaseline {
        exclusively_on_sources: true,
        non_target_releases: Some(1),
        release_ids: vec![uuid(R_SRC)],
        pool_ids: Vec::new(),
        build_keys: Vec::new(),
    });
    let wrong_target_done: WireCampaign =
        de(tmpl_camp(R_TAG, (E0, E3), "completed", 1, (0, 0, 0, 0)));
    let out_base_done: WireCampaign = de(tmpl_camp(R_POST, (E3, E1), "completed", 1, (0, 0, 0, 0)));
    let camps = vec![
        clean.clone(),
        newer_done.clone(),
        wrong_target_done.clone(),
        out_base_done.clone(),
    ];
    for (bad_id, expected) in [
        (uuid(P_SRC), "not found"),
        (wrong_target_done.id, "targets"),
        (out_base_done.id, "not in the saved rollback baseline"),
    ] {
        assert!(matches!(
            validate_adopted_campaigns(&[bad_id], &[], &camps, &state, &cluster, e1),
            Err(CliError::Argument(msg)) if msg.contains(expected)
        ));
    }
    let mut with_unf = camps.clone();
    with_unf.push(ready_canary.clone());
    assert!(matches!(
        validate_adopted_campaigns(&[ready_canary.id], &[], &with_unf, &state, &cluster, e1),
        Err(CliError::Argument(msg)) if msg.contains("still in phase=")
    ));
    assert!(matches!(
        validate_adopted_campaigns(&[clean.id], &[], &with_unf, &state, &cluster, e1),
        Err(CliError::Argument(msg)) if msg.contains("also has unfinished")
    ));
    assert!(matches!(
        validate_adopted_campaigns(&[clean.id], &[e0, e2], &camps, &state, &cluster, e1),
        Err(CliError::Argument(msg)) if msg.contains("recovery-only")
    ));
    let (srcs_imp, camps_imp) =
        validate_adopted_campaigns(&[clean.id], &[], &camps, &state, &cluster, e1).unwrap();
    assert_eq!(srcs_imp, vec![e0]);
    assert_eq!(camps_imp.len(), 1);
    assert_eq!(camps_imp[0].id, clean.id);
    let (srcs_exp, camps_exp) =
        validate_adopted_campaigns(&[clean.id], &[e0], &camps, &state, &cluster, e1).unwrap();
    assert_eq!(srcs_exp, vec![e0]);
    assert_eq!(camps_exp[0].id, clean.id);
}

#[tokio::test]
async fn campaign_cli_flags_and_validation_rules() {
    let (max_i64, over_i64) = (i64::MAX as u64, i64::MAX as u64 + 1);
    let campaign_flag = |flag: &str| format!("campaign --to {E1} {flag}");
    let retire_allow = format!("retire-warm-pools --to {E1} --allow-twinless-disable");
    for (cmdline, valid) in [
        (campaign_flag(""), true),
        (campaign_flag("--canary-size 0"), true),
        (campaign_flag("--canary-size 2"), false),
        (campaign_flag("--wave-size 0"), false),
        (campaign_flag(&format!("--wave-size {max_i64}")), true),
        (campaign_flag(&format!("--wave-size {over_i64}")), false),
        (campaign_flag("--failure-budget 0"), false),
        (campaign_flag(&format!("--failure-budget {max_i64}")), true),
        (
            campaign_flag(&format!("--failure-budget {over_i64}")),
            false,
        ),
        (campaign_flag("--max-zero-scan-polls 0"), false),
        (retire_allow, true),
        ("retire-warm-pools".into(), false),
    ] {
        assert_eq!(parses(&cmdline), valid, "cmdline: {cmdline}");
    }
    let client = AdminClient::new("http://127.0.0.1:9", "synthetic-token").unwrap();
    for invalid_cmd in [
        format!("campaign --from {E0} --to {E0}"),
        format!("campaign --to {E1} --canary-size 0 --pause-at-canary"),
        format!("campaign --to {E1} --reason {}", "x".repeat(981)),
        format!("retire-warm-pools --from {E0} --to {E0}"),
    ] {
        let result = client.runtime_command(upgrade_cmd(&invalid_cmd)).await;
        assert!(matches!(result, Err(CliError::Argument(_))));
    }
}

fn upgrade_cmd(cmdline: &str) -> RuntimeCommands {
    upgrade_cmd_with_state(cmdline, None)
}

#[cfg(unix)]
#[tokio::test]
async fn terminal_zero_work_dry_run_pre_start_refresh_and_adopt_campaign() {
    let dir = tempfile::tempdir().unwrap();
    let state_path = dir.path().join("upgrade-state.json");
    let state = Arc::new(Mutex::new(UpgradeMock::new(E1)));
    let (app, st) = (mock_app(Arc::clone(&state)), Arc::clone(&state));
    with_server(app, |client| async move {
        let ctx = TestCtx {
            client,
            state_path,
            state: st,
        };
        let pv = |s: &str| serde_json::from_str::<Value>(s).unwrap();
        let c1_done = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 1, 0));
        let unrel_unf = tmpl_camp(CAMP_2, (E2, E3), "rolling", 1, (1, 0, 0, 0));
        ctx.set_unf(vec![unrel_unf]);
        let dry_ov = ctx
            .err(&format!("campaign --from {E0} --dry-run"))
            .await;
        assert!(matches!(dry_ov, CliError::Argument(m) if m.contains("unrelated template campaign activity")));
        let c1_paused = tmpl_camp(CAMP_1, (E0, E1), "paused", 2, (1, 0, 1, 5));
        ctx.set_unf(vec![c1_paused]);
        ctx.upgrade_err(
            &format!("campaign --from {E0} --dry-run --json"),
            "stopped in phase=paused",
        )
        .await;
        let c1_ready_can = tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 0, 1, 0));
        ctx.set_unf(vec![c1_ready_can]);
        ctx.upgrade_err(
            &format!("campaign --from {E0} --wave-size 4 --dry-run --json"),
            "stored limits",
        )
        .await;
        let can_ok = ctx
            .json(&format!(
                "campaign --from {E0} --pause-at-canary --wave-size 4 --dry-run"
            ))
            .await;
        assert!(can_ok["failure"].is_null() && can_ok["campaign_ids"] == json!([CAMP_1]));

        ctx.edit(|g| {
            let e2_pol = json!({ "environment_ref": E2, "state": "allowed", "is_default": false });
            g.policy["environments"].as_array_mut().unwrap().push(e2_pol);
            g.population["environments"]
                .as_array_mut()
                .unwrap()
                .push(pop_env(E2, "allowed", false, 1));
            g.unfinished_pages = vec![(None, vec![c1_done.clone()], None)];
        });
        let dry_cmd = format!("campaign --from {E2} --dry-run --json");
        let (_, dry_ref) = ctx
            .upgrade_err(&dry_cmd, "without a saved rollback baseline")
            .await;
        assert!(pv(&dry_ref)["campaigns"] == json!([]) && !ctx.state_path.exists());
        let no_base_adopt = ctx.err(&format!("campaign --adopt-campaign {CAMP_1}")).await;
        assert!(matches!(
            no_base_adopt,
            CliError::Argument(m) if m.contains("requires a saved rollback baseline")
        ));

        let z_done = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 0, 0));
        ctx.edit(|g| g.reset_run(CAMP_1, Vec::new(), vec![z_done.clone()]));
        let live_z = ctx.json(&format!("campaign --from {E0}")).await;
        assert!(live_z["completed"] == true && state.lock().unwrap().started_bodies.len() == 1);
        ctx.set_unf(vec![z_done]);
        let rec_z = ctx.json(&format!("campaign --from {E0}")).await;
        assert!(rec_z["completed"] == true && state.lock().unwrap().started_bodies.len() == 1);
        ctx.upgrade_err(
            &format!("campaign --from {E2} --dry-run --json"),
            "saved rollback baseline",
        )
        .await;

        ctx.reset().await.unwrap();
        ctx.edit(|g| {
            g.release_gets = 0;
            g.swap_release_once = Some((3, release_json(R_POST, H_POST, &["latest"])));
            g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
        });
        ctx.upgrade_err(
            &format!("campaign --from {E0} --json"),
            "saved rollback baseline no longer matches",
        )
        .await;
        assert!(state.lock().unwrap().started_bodies.is_empty());
        ctx.edit(|g| {
            g.population["environments"][0]["template_releases"] = json!(1);
            g.releases.retain(|r| r["id"] != R_POST);
        });

        let c1_ab = tmpl_camp(CAMP_1, (E0, E1), "aborted", 1, (0, 0, 0, 0));
        for ab_polls in [
            vec![Vec::new(), Vec::new(), vec![c1_ab.clone()]],
            vec![
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![c1_ab.clone()],
                vec![c1_ab.clone()],
            ],
        ] {
            ctx.reset().await.unwrap();
            ctx.edit(|g| {
                g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
                g.campaign_list_polls = ab_polls;
            });
            ctx.upgrade_err(
                &format!("campaign --from {E0} --json"),
                "refusing to start successor",
            )
            .await;
            assert!(state.lock().unwrap().started_bodies.is_empty());
        }
        let c1_sync_can = tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 0, 1, 0));
        ctx.reset().await.unwrap();
        ctx.edit(|g| {
            g.reset_run(
                CAMP_1,
                Vec::new(),
                vec![c1_sync_can.clone(), c1_done.clone()],
            );
            g.campaign_list_polls = vec![
                Vec::new(),
                Vec::new(),
                Vec::new(),
                vec![c1_sync_can.clone()],
                vec![c1_sync_can],
            ];
        });
        let att_sync = ctx
            .json(&format!("campaign --from {E0} --poll-interval 1s"))
            .await;
        assert_eq!(att_sync["completed"], true);
        assert_eq!(att_sync["campaigns"][0]["attached_existing"], true);
        assert!(state.lock().unwrap().started_bodies.is_empty());

        ctx.reset().await.unwrap();
        let c2_unf = tmpl_camp(CAMP_2, (E2, E1), "rolling", 1, (1, 0, 0, 0));
        ctx.edit(|g| {
            g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
            g.campaign_list_polls = vec![Vec::new(), Vec::new(), vec![c2_unf]];
        });
        let oos_err = ctx.err(&format!("campaign --from {E0}")).await;
        assert!(matches!(oos_err, CliError::Argument(m) if m.contains("still has unfinished")));
        assert!(state.lock().unwrap().started_bodies.is_empty());

        let c1_roll = tmpl_camp(CAMP_1, (E0, E1), "rolling", 1, (0, 1, 0, 0));
        let mut c1_skip = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 0, 0));
        c1_skip["items"]["skipped"] = json!(1);
        for via_409 in [false, true] {
            ctx.reset().await.unwrap();
            ctx.edit(|g| {
                g.reset_run(CAMP_1, Vec::new(), vec![c1_skip.clone()]);
                if via_409 {
                    g.start_conflict_attach = Some(c1_roll.clone());
                } else {
                    g.campaign_list_polls = vec![Vec::new(), Vec::new(), vec![c1_roll.clone()]];
                }
            });
            ctx.upgrade_err(
                &format!("campaign --from {E0} --pause-at-canary --json"),
                "already passed the canary gate",
            )
            .await;
            assert_eq!(
                state.lock().unwrap().started_bodies.len(),
                usize::from(via_409)
            );
        }

        for (st_code, rec_list, exp_needle) in [
            (StatusCode::GATEWAY_TIMEOUT, Vec::new(), "runtime campaign list"),
            (StatusCode::GATEWAY_TIMEOUT, vec![c1_done.clone()], "adopt-campaign"),
            (StatusCode::CREATED, vec![c1_done.clone()], "adopt-campaign"),
        ] {
            ctx.reset().await.unwrap();
            ctx.edit(|g| {
                g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
                g.bad_start_response = Some(st_code);
                g.campaign_list_polls = vec![
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    rec_list,
                ];
            });
            ctx.upgrade_err(&format!("campaign --from {E0} --from {E2} --json"), exp_needle)
                .await;
            assert!(ctx.read_state()["campaign_ids"].is_null());
        }

        let bad_rows = vec![
            c1_done.clone(),
            tmpl_camp(CAMP_2, (E3, E1), "completed", 1, (0, 0, 0, 0)),
            tmpl_camp(R_TAG, (E0, E3), "completed", 1, (0, 0, 0, 0)),
            tmpl_camp(R_POST, (E0, E1), "canary", 0, (1, 0, 0, 0)),
        ];
        ctx.edit(|g| {
            g.unfinished_pages = vec![(None, bad_rows, None)];
            g.releases.push(release_json(R_TWIN, H_CODE, &[]));
            g.pools
                .push(manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)));
        });
        for (bad_id, exp) in [
            (P_CUR, "not found"),
            (R_TAG, "targets"),
            (CAMP_2, "not in the saved rollback baseline"),
            (R_POST, "still in phase="),
        ] {
            let err = ctx.err(&format!("campaign --adopt-campaign {bad_id}")).await;
            assert!(matches!(err, CliError::Argument(m) if m.contains(exp)));
        }
        let newer_zero = tmpl_camp(CAMP_2, (E0, E1), "completed", 1, (0, 0, 0, 0));
        ctx.set_unf(vec![c1_done, newer_zero]);
        ctx.edit(|g| g.started_bodies.clear());
        let mix_err = ctx
            .err(&format!(
                "campaign --from {E0} --from {E2} --adopt-campaign {CAMP_1}"
            ))
            .await;
        assert!(matches!(mix_err, CliError::Argument(m) if m.contains("recovery-only")));
        let dry_ad = ctx
            .json(&format!("campaign --adopt-campaign {CAMP_1} --dry-run"))
            .await;
        assert_eq!(dry_ad["campaign_ids"], json!([CAMP_1]));
        assert_eq!(dry_ad["campaigns"].as_array().unwrap().len(), 1);
        assert_eq!(dry_ad["campaigns"][0]["campaign_id"], CAMP_1);
        ctx.upgrade_err(
            &format!("campaign --from {E0} --json"),
            "concurrent template campaign",
        )
        .await;
        let adopted = ctx.json(&format!("campaign --adopt-campaign {CAMP_1}")).await;
        assert_eq!(adopted["sources"], json!([E0]));
        assert_eq!(adopted["campaign_ids"], json!([CAMP_1]));
        assert_eq!(adopted["campaigns"].as_array().unwrap().len(), 1);
        assert_eq!(adopted["campaigns"][0]["campaign_id"], CAMP_1);
        assert!(adopted["completed"] == true && state.lock().unwrap().started_bodies.is_empty());
        ctx.set_unf(vec![c1_ab]);
        let exp_adopt = ctx
            .json(&format!("campaign --from {E0} --adopt-campaign {CAMP_1}"))
            .await;
        assert!(exp_adopt["completed"] == true && exp_adopt["campaigns"][0]["phase"] == "aborted");
        let st_after = ctx.read_state();
        assert_eq!(st_after["campaign_ids"], json!([CAMP_1]));
        assert_eq!(st_after["campaign"]["twin_release_ids"], json!([R_TWIN]));
        assert_eq!(st_after["created_warm_pool_ids"], json!([P_TWIN]));

        let e2_done = tmpl_camp(CAMP_2, (E2, E1), "completed", 1, (0, 0, 1, 0));
        let c1_ok = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 1, 0));
        ctx.edit(|g| g.reset_run(CAMP_1, vec![e2_done.clone()], vec![c1_ok.clone()]));
        ctx.upgrade_err(
            &format!("campaign --from {E0} --json"),
            "concurrent template campaign",
        )
        .await;
        assert!(state.lock().unwrap().started_bodies.is_empty());
        let ad_e2 = ctx.json(&format!("campaign --adopt-campaign {CAMP_2}")).await;
        assert_eq!(ad_e2["completed"], true);
        let after_ad_e2 = ctx.json(&format!("campaign --from {E0}")).await;
        assert_eq!(after_ad_e2["completed"], true);
        assert_eq!(state.lock().unwrap().started_bodies.len(), 1);

        ctx.edit(|g| {
            for e in g.policy["environments"].as_array_mut().unwrap() {
                if e["environment_ref"] != E1 {
                    e["state"] = json!("blocked");
                }
            }
            g.unfinished_pages = vec![(None, Vec::new(), None)];
            (g.population["invalid"], g.release_gets) = (pop_bucket(1), 0);
        });
        tokio::time::pause();
        let t_unconf = tokio::time::Instant::now();
        ctx.upgrade_err("campaign --timeout 3600s --json", "not be confirmed")
            .await;
        let unconf_elapsed = t_unconf.elapsed();
        tokio::time::resume();
        assert!(unconf_elapsed < Duration::from_millis(250));
        assert_eq!(state.lock().unwrap().release_gets, 3);
        ctx.edit(|g| (g.population["invalid"], g.release_tag_mutations) = (pop_bucket(0), 20));
        let (_, s1) = ctx
            .upgrade_err("campaign --timeout 1s --json", "sync")
            .await;
        assert_eq!(pv(&s1)["completed"], false);
        ctx.edit(|g| {
            (
                g.release_gets,
                g.release_tag_mutations,
                g.fail_release_get_at,
            ) = (0, 0, Some(2))
        });
        let (_, s2) = ctx
            .upgrade_err("campaign --json", "API error (HTTP 500)")
            .await;
        let f2 = pv(&s2)["failure"].as_str().unwrap().to_owned();
        assert!(f2.contains("API error (HTTP 500)") && f2.contains("sync failed"));
    })
    .await;
}
