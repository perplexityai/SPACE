use std::collections::BTreeSet;

use axum::{
    Router,
    http::{HeaderValue, StatusCode, header::ALLOW},
    response::IntoResponse,
    routing::get,
};
use serde_json::{Value, json};

use super::{
    super::{
        PolicyEnvironmentState,
        PolicyEnvironmentState::{Allowed, Blocked, Deprecated},
        SavedEnvironmentPolicy, SavedPolicySnapshot, UpgradePolicy, UpgradeState,
        records::{FencedPoolShape, SavedTemplateTag, SavedWarmPoolConfig, SavedWarmPoolPolicy},
        tests::{BUILDER_B, CLUSTER_B, E2, WORKER_A, env_ref, new_state, uid},
    },
    plan::{
        CampaignScope, CandidatePoolScope, PolicyOperation, WireTemplateRelease,
        classify_template_campaign_scope, plan_campaigns, plan_policy_restore, plan_template_tags,
        validate_reason, validate_state_tags,
    },
    report::{
        CampaignPhase, RollbackOutcome, RollbackReport, WireCampaign, render_rollback_report,
    },
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, CliError, WarmPoolConfigResponse},
    runtime::tests::{E0, E1, with_server},
};

pub(super) const CAMP_E1: &str = "01900000-0000-7000-8000-00000000ca01";
pub(super) const CAMP_E2: &str = "01900000-0000-7000-8000-00000000ca02";
pub(super) const REL_ORIG: &str = "01900000-0000-7000-8000-00000000be01";
pub(super) const REL_TWIN: &str = "01900000-0000-7000-8000-00000000be02";
pub(super) const REL_E1: &str = "01900000-0000-7000-8000-00000000be03";
pub(super) const REL_TWIN_E1: &str = "01900000-0000-7000-8000-00000000be04";
pub(super) const POOL_E0: &str = "01900000-0000-7000-8000-00000000f001";
pub(super) const POOL_E1: &str = "01900000-0000-7000-8000-00000000f002";
pub(super) const POOL_TWIN_E1: &str = "01900000-0000-7000-8000-00000000f004";
pub(super) const POOL_RACE_E1: &str = "01900000-0000-7000-8000-00000000f005";
pub(super) const HASH_ORIG: &str =
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub(super) const HASH_E1: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

pub(super) fn saved_tag(tag: &str, rel_id: &str) -> SavedTemplateTag {
    serde_json::from_value(json!({ "template_name": "seed", "tag": tag, "release_id": rel_id }))
        .unwrap()
}

pub(super) type CampRow = (String, &'static str, String, String, String);

pub(super) fn camp(id: &str, kind: &'static str, from: &str, to: &str, phase: &str) -> CampRow {
    (id.into(), kind, from.into(), to.into(), phase.into())
}

pub(super) fn camp_json(c: &CampRow) -> Value {
    json!({
        "id": c.0, "kind": c.1, "from_environment_ref": c.2, "to_environment_ref": c.3,
        "phase": c.4, "created_at": "2026-12-01T12:05:00Z",
    })
}

pub(super) fn rel(
    id: &str,
    hash: &str,
    tags: &[&str],
) -> (String, &'static str, String, Vec<String>) {
    (
        id.into(),
        "seed",
        hash.into(),
        tags.iter().map(|t| (*t).into()).collect(),
    )
}

pub(super) fn rel_json(r: &(String, &'static str, String, Vec<String>)) -> Value {
    let ts = if matches!(r.0.as_str(), REL_ORIG | REL_TWIN) {
        "2026-12-01T12:00:00Z"
    } else {
        "2026-12-01T12:06:00Z"
    };
    json!({ "id": r.0, "template_name": r.1, "content_hash": r.2, "tags": r.3, "created_at": ts })
}

pub(super) fn snap(
    def: Option<&str>,
    legacy: bool,
    envs: &[(&str, PolicyEnvironmentState, bool)],
) -> SavedPolicySnapshot {
    SavedPolicySnapshot {
        generation: 3,
        default_environment_ref: def.map(env_ref),
        legacy_unbound_allowed: Some(legacy),
        environments: envs
            .iter()
            .map(|&(e, state, memory_retired)| SavedEnvironmentPolicy {
                environment_ref: env_ref(e),
                state,
                memory_retired,
            })
            .collect(),
    }
}

pub(super) fn pool_row(id: &str, rel_id: &str, hash: &str, slots: u32, enabled: bool) -> Value {
    json!({
        "id": id, "template_release_id": rel_id, "template_name": "seed", "content_hash": hash,
        "vcpu": 2, "memory_mib": 2048, "disk_mib": null, "target_ready_slots": slots,
        "refill_per_tick": 2, "max_warming_slots": 4, "namespace": "sandboxes",
        "enabled": enabled, "encryptable": false, "managed_by": "manual",
        "warming_slots": 0, "ready_slots": 0, "claimed_slots": 0,
        "created_at": "2026-10-01T00:00:00Z", "updated_at": "2026-10-01T00:00:00Z",
    })
}

pub(super) fn saved_pool(id: &str, rel_id: &str, hash: &str, slots: u32) -> SavedWarmPoolConfig {
    serde_json::from_value(json!({
        "id": id, "template_release_id": rel_id, "template_name": "seed", "content_hash": hash,
        "vcpu": 2, "memory_mib": 2048, "target_ready_slots": slots, "refill_per_tick": 2,
        "max_warming_slots": 4, "namespace": "sandboxes", "enabled": true, "encryptable": false,
    }))
    .unwrap()
}

pub(super) fn saved_policy(vcpu: u32, memory_mib: u32, min: u32, max: u32) -> SavedWarmPoolPolicy {
    serde_json::from_value(json!({
        "template_name": "seed", "vcpu": vcpu, "memory_mib": memory_mib,
        "min_ready_slots": min, "max_ready_slots": max, "refill_per_tick": min,
        "max_warming_slots": max / 2, "retain_releases": 2, "enabled": true,
    }))
    .unwrap()
}

fn canonical_state_fixture() -> UpgradeState {
    serde_json::from_value(json!({
        "schema_version": 1,
        "cluster_id": "01900000-0000-7000-8000-00000000c1a0",
        "cluster_name": "alpha-cluster",
        "target_environment": E1,
        "campaign_ids": [CAMP_E1],
        "warm_pool_snapshot_captured": true,
        "saved_warm_pools": [{
            "id": POOL_E0, "template_release_id": REL_ORIG, "template_name": "seed",
            "content_hash": HASH_ORIG, "vcpu": 4, "memory_mib": 4096,
            "target_ready_slots": 4, "refill_per_tick": 2, "max_warming_slots": 4,
            "namespace": "sandboxes", "enabled": true, "encryptable": false,
        }],
        "created_warm_pool_ids": [POOL_TWIN_E1],
        "saved_warm_pool_policies": [{
            "template_name": "seed", "vcpu": 2, "memory_mib": 2048,
            "min_ready_slots": 2, "max_ready_slots": 4, "refill_per_tick": 2,
            "max_warming_slots": 2, "retain_releases": 2,
            "disk_io": { "max_operations_per_sec": 5000, "max_bandwidth_mib_per_sec": 250 },
            "enabled": true,
        }],
        "clamped_warm_pool_policies": [{
            "template_name": "seed", "vcpu": 4, "memory_mib": 4096,
            "min_ready_slots": 0, "max_ready_slots": 2, "refill_per_tick": 1,
            "max_warming_slots": 1, "retain_releases": 2,
            "enabled": true,
        }],
        "saved_template_tags": [{ "template_name": "seed", "tag": "latest", "release_id": REL_ORIG }],
        "temporary_template_tags": [{ "template_name": "seed", "tag": "drill-retain-guard-1", "release_id": REL_ORIG }],
        "fenced_pool_shapes": [{
            "template_release_id": REL_ORIG, "template_name": "seed",
            "vcpu": 2, "memory_mib": 2048, "namespace": "sandboxes",
        }],
        "rebuilt_release_ids": [REL_E1],
        "drill_release_ids": [CLUSTER_B],
        "release_environments": { REL_E1: E1, REL_TWIN: E0 },
        "pending_builds": [
            {
                "idempotency_key": WORKER_A, "template_name": "seed", "environment": E1,
                "force": false, "drill": false, "submitted_at": "2026-12-01T12:00:00Z",
            },
            {
                "idempotency_key": BUILDER_B, "template_name": "code-runtime", "environment": E1,
                "force": false, "drill": false, "submitted_at": "2026-12-01T12:01:00Z",
                "terminal_state": "succeeded",
            },
        ],
    }))
    .unwrap()
}

#[test]
fn rollback_validation_policy_and_campaign_planning() {
    let long_reason = "r".repeat(1025);
    for bad in ["", "   ", "a\0b", long_reason.as_str()] {
        assert!(matches!(validate_reason(bad), Err(CliError::Argument(_))));
    }
    validate_reason("revert runtime upgrade").unwrap();

    let tags = |xs: &[(&str, &str)]| xs.iter().map(|&(t, r)| saved_tag(t, r)).collect();
    for (s, t) in [
        (&[][..], &[("latest", REL_E1)][..]),
        (&[("latest", REL_ORIG), ("latest", REL_E1)], &[]),
        (&[("canary", REL_ORIG)], &[("canary", REL_E1)]),
        (&[], &[("canary", REL_ORIG), ("canary", REL_E1)]),
    ] {
        let mut st = new_state();
        st.saved_template_tags = tags(s);
        st.temporary_template_tags = tags(t);
        assert!(matches!(
            validate_state_tags(&st),
            Err(CliError::Argument(_))
        ));
    }

    let e1 = Some(env_ref(E1));
    let live_pol = |env: &str, st: &str| -> UpgradePolicy {
        serde_json::from_value(json!({
            "generation": 4, "default_environment_ref": E1, "legacy_unbound_allowed": false,
            "environments": [{ "environment_ref": env, "state": st, "memory_retired": false }],
        }))
        .unwrap()
    };
    let live = live_pol(E1, "allowed");
    for bad in [
        snap(Some(E0), false, &[(E0, Blocked, false)]),
        snap(Some(E0), false, &[(E0, Deprecated, false)]),
        snap(Some(E0), false, &[(E0, Allowed, true)]),
        snap(
            Some(E0),
            false,
            &[(E0, Allowed, false), (E2, Allowed, true)],
        ),
        snap(None, true, &[(E0, Blocked, false)]),
        snap(None, true, &[(E0, Deprecated, true)]),
        snap(
            Some(E0),
            false,
            &[(E0, Allowed, false), (E0, Allowed, false)],
        ),
    ] {
        assert!(plan_policy_restore(&bad, &live, e1, None, false, &mut vec![]).is_err());
    }
    // Reject `--default` override when saved baseline already records `default_environment_ref`.
    let has_def = snap(Some(E0), false, &[(E0, Allowed, false)]);
    for req in [E0, E2] {
        assert!(matches!(
            plan_policy_restore(&has_def, &live, e1, Some(env_ref(req)), false, &mut vec![]),
            Err(CliError::Argument(_))
        ));
    }

    // Valid policy restore chains deprecate -> unretire -> default -> block target in order.
    let live_blocked_retired: UpgradePolicy = serde_json::from_value(json!({
        "generation": 4,
        "default_environment_ref": E1,
        "legacy_unbound_allowed": false,
        "environments": [
            { "environment_ref": E0, "state": "blocked", "memory_retired": true },
            { "environment_ref": E1, "state": "allowed", "memory_retired": false },
        ]
    }))
    .unwrap();
    let baseline = snap(Some(E0), true, &[(E0, Allowed, false)]);
    let mut no_row_warnings = Vec::new();
    let no_row_plan =
        plan_policy_restore(&baseline, &live, e1, None, true, &mut no_row_warnings).unwrap();
    assert_eq!(no_row_plan.restored_default, Some(env_ref(E0)));
    assert!(no_row_plan.blocking_envs().contains(&env_ref(E1)));
    let mut warnings = Vec::new();
    let plan = plan_policy_restore(
        &baseline,
        &live_blocked_retired,
        e1,
        None,
        true,
        &mut warnings,
    )
    .unwrap();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("legacy_unbound_allowed"));
    assert_eq!(plan.restored_default, Some(env_ref(E0)));
    assert!(plan.blocking_envs().contains(&env_ref(E1)));
    assert_eq!(
        plan.pre_tag_ops,
        vec![
            PolicyOperation::State(env_ref(E0), Deprecated, false),
            PolicyOperation::Memory(env_ref(E0), false, false),
            PolicyOperation::Default(env_ref(E0), true),
        ]
    );
    assert_eq!(
        plan.post_pool_disable_ops,
        vec![PolicyOperation::State(env_ref(E1), Blocked, true)]
    );
    let dry = plan.dry_run_report();
    assert_eq!(dry.outcome, RollbackOutcome::Planned);
    assert_eq!(dry.final_generation, 4 + dry.steps.len() as u64);

    let camps = |rows: &[CampRow]| -> Vec<WireCampaign> {
        serde_json::from_value(json!(rows.iter().map(camp_json).collect::<Vec<_>>())).unwrap()
    };
    let camp_entries = plan_campaigns(camps(&[
        camp(CAMP_E1, "templates", E0, E1, "rolling"),
        camp(CAMP_E2, "sandboxes", E0, E1, "completed"),
        camp(CAMP_E2, "future_kind", E0, E1, "canary"),
    ]));
    assert_eq!(camp_entries[0].outcome, RollbackOutcome::Planned);
    assert_eq!(camp_entries[0].campaign.phase, CampaignPhase::Rolling);
    assert_eq!(camp_entries[1].outcome, RollbackOutcome::Unchanged);
    assert_eq!(camp_entries[2].campaign.kind, "future_kind");

    let e1_only = camps(&[camp(CAMP_E1, "templates", E0, E1, "completed")]);
    let e1_and_e2 = camps(&[
        camp(CAMP_E1, "templates", E0, E1, "completed"),
        camp(CAMP_E2, "templates", E0, E2, "rolling"),
    ]);
    let s_only = classify_template_campaign_scope(e1, &e1_only, Some(&live), None);
    let s_both = classify_template_campaign_scope(e1, &e1_and_e2, Some(&live), None);
    assert!(s_only.allow_unrecorded_twin_digest && !s_both.allow_unrecorded_twin_digest);
    // Missing/unparseable `created_at` on a target template campaign disables unrecorded-twin inference.
    let bad_ts_camp: Vec<WireCampaign> = serde_json::from_value(json!([{
        "id": CAMP_E1, "kind": "templates", "from_environment_ref": E0,
        "to_environment_ref": E1, "phase": "completed", "created_at": "not-a-timestamp",
    }]))
    .unwrap();
    let s_bad_ts = classify_template_campaign_scope(e1, &bad_ts_camp, Some(&live), None);
    assert!(!s_bad_ts.allow_unrecorded_twin_digest);

    let blocked_e0 = live_pol(E0, "blocked");
    let unblock_s = snap(Some(E0), false, &[(E0, Allowed, false)]);
    let unblock =
        plan_policy_restore(&unblock_s, &blocked_e0, e1, None, false, &mut vec![]).unwrap();
    let outgoing_e0 = camps(&[camp(CAMP_E1, "templates", E1, E0, "completed")]);
    let out_sc =
        classify_template_campaign_scope(e1, &outgoing_e0, Some(&blocked_e0), Some(&unblock));
    assert!(!out_sc.allow_candidate_fences);
}

#[test]
fn rollback_candidate_scope_tags_and_state_helpers() {
    let e1 = Some(env_ref(E1));
    let parsed = canonical_state_fixture();
    assert_eq!(parsed.summary_lines().len(), 5);
    assert_eq!(parsed.effective_warm_pool_policies().len(), 2);
    assert!(parsed.has_recorded_releases());
    assert!(parsed.has_warm_pool_work());
    assert!(parsed.has_pool_state());

    let mut warn_msgs = Vec::new();
    parsed.collect_state_warnings(&mut warn_msgs);
    assert_eq!(warn_msgs.len(), 1);
    assert!(warn_msgs[0].contains("1 in-flight template build job"));

    let scope = CandidatePoolScope::from_releases(&parsed, e1, CampaignScope::default(), &[], &[]);
    assert!(scope.standalone_release_ids.contains(&uid(REL_E1)));
    assert!(
        scope.release_ids.contains(&uid(CLUSTER_B))
            && !scope.standalone_release_ids.contains(&uid(CLUSTER_B))
    );

    // Restorable warm pools synthesize a restore entry for a fenced autoscaler shape
    // using the matching enabled policy's min_ready_slots.
    let eff_pols = parsed.effective_warm_pool_policies();
    let mut rest_warnings = Vec::new();
    let restorable =
        parsed.restorable_warm_pools(&scope.release_ids, &eff_pols, &mut rest_warnings);
    assert_eq!(restorable.len(), 2);
    assert_eq!(restorable[0].0.target_ready_slots, 4);
    assert!(restorable[0].1);
    assert_eq!(restorable[1].0.target_ready_slots, 2);
    assert!(!restorable[1].1);
    assert_eq!(rest_warnings.len(), 1);
    assert!(rest_warnings[0].contains("manual ownership"));

    // Fenced autoscaler pool on a candidate release is not restored even if captured earlier.
    let mut cand_auto_st = new_state();
    cand_auto_st
        .saved_autoscaler_warm_pools
        .push(saved_pool(POOL_E1, REL_E1, HASH_E1, 2));
    cand_auto_st.fenced_pool_shapes.push(FencedPoolShape {
        template_name: "seed".parse().unwrap(),
        template_release_id: uid(REL_E1),
        vcpu: 2,
        memory_mib: 2048,
        disk_mib: None,
        namespace: Some("sandboxes".into()),
        encryptable: None,
    });
    let mut cand_warnings = Vec::new();
    let cand_restorable =
        cand_auto_st.restorable_warm_pools(&BTreeSet::from([uid(REL_E1)]), &[], &mut cand_warnings);
    assert!(cand_restorable.is_empty());
    assert!(cand_warnings.is_empty());

    // Scale-from-zero fenced shape emits a warning instead of fabricating a 0-slot restore.
    let mut sfz_st = new_state();
    sfz_st.fenced_pool_shapes.push(FencedPoolShape {
        template_release_id: uid(REL_ORIG),
        template_name: "seed".parse().unwrap(),
        vcpu: 4,
        memory_mib: 4096,
        disk_mib: None,
        namespace: Some("sandboxes".into()),
        encryptable: None,
    });
    let mut sfz_warnings = Vec::new();
    let sfz_res = sfz_st.restorable_warm_pools(&BTreeSet::new(), &eff_pols, &mut sfz_warnings);
    assert!(sfz_res.is_empty());
    assert_eq!(sfz_warnings.len(), 1);

    // Pending build candidate inference + terminal state filtering.
    let mut b = new_state();
    b.target_environment = e1;
    b.pending_builds = vec![parsed.pending_builds[0].clone()];
    assert!(!b.has_recorded_releases());
    b.pending_builds[0].content_hash = Some(format!("sha256:{HASH_E1}").parse().unwrap());
    b.pending_builds[0].prior_release_ids = Some(vec![]);
    assert!(b.has_recorded_releases());
    let build_rels: Vec<WireTemplateRelease> = serde_json::from_value(json!([
        { "id": REL_E1, "template_name": "seed", "content_hash": HASH_E1, "tags": [], "created_at": "2026-12-01T12:06:00Z" }
    ]))
    .unwrap();
    let build_sc =
        CandidatePoolScope::from_releases(&b, e1, CampaignScope::default(), &[], &build_rels);
    assert!(build_sc.standalone_release_ids.contains(&uid(REL_E1)));

    // Release bound to target env or explicitly recorded in `rebuilt_release_ids` that shares an
    // excluded digest (even across bare vs `sha256:` hash spellings) stays in `release_ids`
    // (twin retirement) and out of `standalone_release_ids` (no manual fencing).
    let wire_rels: Vec<WireTemplateRelease> = serde_json::from_value(json!([
        { "id": REL_TWIN_E1, "template_name": "seed", "content_hash": format!("sha256:{HASH_ORIG}"), "tags": [], "created_at": "2026-12-01T12:05:00.123451Z" },
        { "id": REL_TWIN, "template_name": "seed", "content_hash": HASH_ORIG, "tags": ["canary"], "created_at": "2026-12-01T12:00:00.123451Z" },
        { "id": REL_ORIG, "template_name": "seed", "content_hash": HASH_ORIG, "tags": [], "created_at": "2026-12-01T12:00:00.12345Z" },
    ]))
    .unwrap();
    let mut twin_st = new_state();
    twin_st.saved_template_tags = vec![saved_tag("latest", REL_ORIG)];
    twin_st.rebuilt_release_ids = vec![uid(REL_TWIN_E1)];
    let bound =
        CandidatePoolScope::from_releases(&twin_st, e1, CampaignScope::default(), &[], &wire_rels);
    assert!(
        bound.release_ids.contains(&uid(REL_TWIN_E1))
            && !bound.standalone_release_ids.contains(&uid(REL_TWIN_E1))
    );
    // Campaign-inferred twin also matches across bare vs `sha256:` hash spellings.
    let mut camp_twin_st = new_state();
    camp_twin_st.saved_template_tags = vec![saved_tag("latest", REL_ORIG)];
    let camp_scope = CampaignScope {
        allow_unrecorded_twin_digest: true,
        allow_candidate_fences: true,
        earliest_target_campaign_ts: None,
    };
    let inferred =
        CandidatePoolScope::from_releases(&camp_twin_st, e1, camp_scope, &[], &wire_rels);
    assert!(
        inferred.release_ids.contains(&uid(REL_TWIN_E1))
            && !inferred.standalone_release_ids.contains(&uid(REL_TWIN_E1))
    );
    // Original candidate with an unrecorded newer sibling stays eligible for retirement
    // (`release_ids`) but is withheld from manual fencing (`standalone_release_ids`).
    let mut orig_cand_st = new_state();
    orig_cand_st.rebuilt_release_ids = vec![uid(REL_ORIG)];
    let orig_sc = CandidatePoolScope::from_releases(
        &orig_cand_st,
        e1,
        CampaignScope::default(),
        &[],
        &wire_rels,
    );
    assert!(
        orig_sc.release_ids.contains(&uid(REL_ORIG))
            && !orig_sc.standalone_release_ids.contains(&uid(REL_ORIG))
    );

    // Template tag planning: unchanged on digest match, planned when moved, conflict when temporary tag moved.
    let conflict_rels: Vec<WireTemplateRelease> = serde_json::from_value(json!([
        rel_json(&rel(REL_ORIG, HASH_ORIG, &[])),
        rel_json(&rel(REL_E1, HASH_E1, &["latest", "drill-canary"])),
    ]))
    .unwrap();
    let mut tag_warnings = Vec::new();
    let (saved_entries, temp_entries) = plan_template_tags(
        &[saved_tag("latest", REL_ORIG)],
        &[saved_tag("drill-canary", REL_ORIG)],
        &conflict_rels,
        &mut tag_warnings,
    )
    .unwrap();
    assert_eq!(saved_entries[0].outcome, RollbackOutcome::Planned);
    assert_eq!(temp_entries[0].outcome, RollbackOutcome::Conflict);
    assert_eq!(temp_entries[0].saved.release_id, uid(REL_ORIG));
    assert_eq!(tag_warnings.len(), 1);

    // `record_inferred_candidates` deduplicates against existing recorded IDs.
    let mut inf_st = new_state();
    inf_st.created_warm_pool_ids.push(uid(POOL_E1));
    assert!(!inf_st.record_inferred_candidates([uid(POOL_E1)]));
    assert!(inf_st.record_inferred_candidates([uid(POOL_RACE_E1)]));
    assert_eq!(inf_st.rollback_inferred_pool_ids, vec![uid(POOL_RACE_E1)]);

    // `to_rollback_upsert_body` omits `content_hash` and `namespace`.
    let ns_pool = saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4);
    let body = ns_pool.to_rollback_upsert_body();
    assert!(body.get("content_hash").is_none());
    assert!(body.get("namespace").is_none());
    let live_pool: WarmPoolConfigResponse =
        serde_json::from_value(pool_row(POOL_E0, REL_ORIG, HASH_ORIG, 4, true)).unwrap();
    assert!(ns_pool.matches_live(&live_pool, true));
    let pol = saved_policy(2, 2048, 2, 4);
    assert!(pol.matches_live(&pol));

    // Report completeness and text rendering.
    let mut rep = RollbackReport::stub(e1, temp_entries, uid(REL_E1));
    assert!(rep.has_active_work());
    assert!(!rep.refresh_completeness());
    rep.push_warning("sample warning".into());
    rep.push_warning("sample warning".into());
    assert_eq!(rep.warnings.len(), 1);
    let rendered = render_rollback_report(&rep);
    assert!(rendered.contains("Runtime upgrade rollback: INCOMPLETE"));
    assert!(rendered.contains("fence candidate"));
    assert!(rendered.contains("sample warning"));
}

#[tokio::test]
async fn verify_retire_endpoint_handles_allow_404_and_probe() {
    use axum::extract::Path;

    let app_allow = Router::new().route(
        &format!("{ADMIN_API_PREFIX}/warm-pools/{{id}}"),
        get(|Path(id): Path<String>| async move {
            if !id.ends_with(":retire") {
                return StatusCode::INTERNAL_SERVER_ERROR.into_response();
            }
            (
                StatusCode::METHOD_NOT_ALLOWED,
                [(ALLOW, HeaderValue::from_static("POST"))],
            )
                .into_response()
        }),
    );
    with_server(app_allow, |client| async move {
        assert!(client.verify_retire_endpoint(true).await.unwrap());
    })
    .await;

    let app_404 = Router::new().route(
        &format!("{ADMIN_API_PREFIX}/warm-pools/{{id}}"),
        get(|Path(id): Path<String>| async move {
            if !id.ends_with(":retire") {
                return StatusCode::INTERNAL_SERVER_ERROR;
            }
            StatusCode::NOT_FOUND
        }),
    );
    with_server(app_404, |client| async move {
        assert!(matches!(
            client.verify_retire_endpoint(true).await,
            Err(CliError::Api { status: 405, .. })
        ));
    })
    .await;

    let app_no_allow = Router::new().route(
        &format!("{ADMIN_API_PREFIX}/warm-pools/{{id}}"),
        get(|Path(id): Path<String>| async move {
            if !id.ends_with(":retire") {
                return StatusCode::INTERNAL_SERVER_ERROR;
            }
            StatusCode::METHOD_NOT_ALLOWED
        })
        .post(|Path(id): Path<String>| async move {
            if !id.ends_with(":probe") {
                return (StatusCode::INTERNAL_SERVER_ERROR, "unexpected action");
            }
            (StatusCode::NOT_FOUND, "unknown warm-pool action")
        }),
    );
    with_server(app_no_allow, |client| async move {
        assert!(!client.verify_retire_endpoint(true).await.unwrap());
        assert!(client.verify_retire_endpoint(false).await.unwrap());
    })
    .await;

    // Unexpected 2xx from GET /warm-pools/{spec} does not prove POST :retire support.
    let app_200 = Router::new().route(
        &format!("{ADMIN_API_PREFIX}/warm-pools/{{id}}"),
        get(|| async { StatusCode::OK }),
    );
    with_server(app_200, |client| async move {
        assert!(!client.verify_retire_endpoint(true).await.unwrap());
        assert!(!client.verify_retire_endpoint(false).await.unwrap());
    })
    .await;
}
