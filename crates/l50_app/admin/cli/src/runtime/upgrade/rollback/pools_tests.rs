//! Unit and HTTP contract tests for rollback warm-pool planning, conflict state, and sync helpers.

#![cfg(unix)]

use std::{collections::BTreeSet, sync::Arc};

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Request, State},
    http::{Method, StatusCode},
    response::IntoResponse,
};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::{
    super::{UpgradePolicy, UpgradeStateStore, tests::*},
    ops::{reconcile_unchanged_temp_tags, warn_policy_only_untagged_pools},
    plan::*,
    plan_tests::*,
    pools::*,
    report::{
        DisabledWarmPoolEntry,
        RollbackOutcome::{Applied, Blocked, Conflict, Planned, Unchanged},
        RollbackReport, TagRollbackEntry, WarmPoolPolicyRollbackEntry, WarmPoolRollbackEntry,
    },
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, WarmPoolConfigResponse},
    runtime::tests::{E0, E1, with_server},
};

const POOL_TWIN: &str = "01900000-0000-7000-8000-00000000f003";

fn jv<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).unwrap()
}

#[test]
fn rollback_pools_guards_and_policy_only_warning() {
    let pol_e0: UpgradePolicy = jv(
        json!({ "generation": 1, "default_environment_ref": E0, "legacy_unbound_allowed": false, "environments": [{ "environment_ref": E0, "state": "allowed", "memory_retired": false }, { "environment_ref": E1, "state": "blocked", "memory_retired": false }] }),
    );
    let mut rels: Vec<WireTemplateRelease> = jv(json!([
        rel_json(&rel(REL_ORIG, &format!("sha256:{HASH_ORIG}"), &["latest"])),
        rel_json(&rel(REL_TWIN, HASH_ORIG, &[])),
        rel_json(&rel(REL_E1, HASH_E1, &["latest", "tmp-1"]))
    ]));
    rels[2].created_at = "2025-01-01T00:00:00Z".into();
    let live: Vec<WarmPoolConfigResponse> = jv(json!([
        pool_row(POOL_E0, REL_ORIG, HASH_ORIG, 2, true),
        pool_row(POOL_TWIN, REL_TWIN, HASH_ORIG, 2, true)
    ]));
    let mut st = new_state();
    st.release_environments.insert(uid(REL_ORIG), env_ref(E2));
    st.release_environments.insert(uid(REL_TWIN), env_ref(E0));
    let wp = vec![WarmPoolRollbackEntry {
        saved: saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4),
        require_manual: false,
        outcome: Planned,
        upsert: Some(json!({})),
    }];
    let sc = CandidatePoolScope::default();
    let check_with = |s: &_, r: &_, w: &_| {
        let pol = TwinReenablePolicy {
            target_environment: Some(env_ref(E1)),
            live_policy: Some(&pol_e0),
            policy_plan: None,
        };
        verify_no_twin_reenable_hazard(s, pol, &sc, r, w)
    };
    let check = |s: &_| check_with(s, &rels, &wp);
    // Refuses mirroring onto an unsaved non-target twin even without an existing twin pool row.
    assert!(check(&st).is_err());
    // Twin-local restores (untagged, newer under the same hash spelling) do not mirror.
    let mut twin_st = st.clone();
    twin_st
        .release_environments
        .insert(uid(REL_ORIG), env_ref(E0));
    twin_st
        .release_environments
        .insert(uid(REL_TWIN), env_ref(E2));
    let mut newer_rels = rels.clone();
    newer_rels[0].content_hash = HASH_ORIG.into();
    newer_rels[1].created_at = "2026-12-02T00:00:00Z".into();
    let twin_wp = vec![WarmPoolRollbackEntry {
        saved: saved_pool(POOL_TWIN, REL_TWIN, HASH_ORIG, 4),
        require_manual: false,
        outcome: Planned,
        upsert: Some(json!({})),
    }];
    check_with(&twin_st, &newer_rels, &twin_wp).unwrap();
    // An earlier release under a different hash spelling does not prove twin-local identity.
    newer_rels[0].content_hash = format!("sha256:{HASH_ORIG}");
    assert!(check_with(&twin_st, &newer_rels, &twin_wp).is_err());
    // Blocked non-target twin is still refused (policy may be unblocked before PUT).
    st.release_environments.insert(uid(REL_TWIN), env_ref(E1));
    assert!(check(&st).is_err());
    // Unsaved sibling in the same default env (E0) is refused; unique release in E0 with twin in E2 is allowed.
    st.release_environments.insert(uid(REL_TWIN), env_ref(E0));
    st.release_environments.insert(uid(REL_ORIG), env_ref(E0));
    assert!(check(&st).is_err());
    st.release_environments.insert(uid(REL_TWIN), env_ref(E2));
    check(&st).unwrap();
    // Late-committing absent temp tag reconciles to Planned; retained guard tag (previous_release_id Some) stays Unchanged.
    let mut temp_tags = vec![
        TagRollbackEntry {
            saved: saved_tag("tmp-1", REL_E1),
            previous_release_id: None,
            outcome: Unchanged,
        },
        TagRollbackEntry {
            saved: saved_tag("latest", REL_ORIG),
            previous_release_id: Some(uid(REL_ORIG)),
            outcome: Unchanged,
        },
    ];
    let mut tw = Vec::new();
    reconcile_unchanged_temp_tags(&mut temp_tags, &rels, &mut tw);
    assert_eq!(temp_tags[0].outcome, Planned);
    assert_eq!(temp_tags[1].outcome, Unchanged);
    st.saved_warm_pools = vec![saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4)];
    st.saved_warm_pools[0].namespace = Some("other-ns".into());
    let mut w = Vec::new();
    let (_, restored) = plan_warm_pools(&st, &sc, &[], &live, &mut w);
    assert!(w.iter().any(|m| m.contains("namespace")));
    assert_eq!(restored[0].outcome, Blocked);
    assert!(restored[0].upsert.is_none());
    let te = |t, r, prev, outcome| TagRollbackEntry {
        saved: saved_tag(t, r),
        previous_release_id: prev,
        outcome,
    };
    let pe = |v, m, outcome, upsert| {
        let mut saved = saved_policy(v, m, 1, 2);
        saved.retain_releases = 1;
        WarmPoolPolicyRollbackEntry {
            saved,
            defer_until_fenced: true,
            outcome,
            upsert,
        }
    };
    let mut rep = RollbackReport {
        dry_run: false,
        complete: true,
        cluster_id: uid(CLUSTER_A),
        cluster_name: "a".into(),
        state_file: "s".into(),
        target_environment: Some(env_ref(E1)),
        campaigns: vec![],
        policy: None,
        template_tags: vec![te("latest", REL_ORIG, Some(uid(REL_E1)), Applied)],
        temporary_template_tags: vec![
            te("tmp-1", REL_E1, None, Applied),
            te("guard-1", REL_ORIG, None, Planned),
        ],
        retention_tag_touches: vec![],
        disabled_warm_pools: vec![],
        candidate_pool_fences: vec![],
        warm_pools: vec![],
        warm_pool_policies: vec![
            pe(2, 2048, Planned, Some(json!({}))),
            pe(4, 4096, Unchanged, None),
        ],
        warnings: vec![],
    };
    let cands = BTreeSet::from([uid(REL_E1)]);
    let pols = |r: &RollbackReport| {
        (
            r.warm_pool_policies[0].outcome,
            r.warm_pool_policies[1].outcome,
        )
    };
    rep.block_unprotected_retention_policies(&cands, &cands, &rels, &BTreeSet::new());
    assert_eq!(pols(&rep), (Planned, Unchanged));
    rels[2].tags.push("keep-me".into());
    rep.block_unprotected_retention_policies(&cands, &cands, &rels, &BTreeSet::new());
    assert_eq!(pols(&rep), (Blocked, Unchanged));
    let failed = BTreeSet::from([("seed".parse().unwrap(), HASH_ORIG.into())]);
    assert_eq!(
        rep.preserve_guards_after_touch_conflict(&cands, &rels, &failed)
            .len(),
        1
    );
    assert_eq!(rep.temporary_template_tags[1].outcome, Unchanged);
    w.clear();
    let cs = CampaignScope {
        allow_unrecorded_twin_digest: true,
        allow_candidate_fences: true,
        earliest_target_campaign_ts: None,
    };
    warn_policy_only_untagged_pools(&new_state(), cs, &sc, &rels, &live, &mut w);
    assert!(w.len() == 1 && w[0].contains("policy-only capture"));
}

#[test]
fn rollback_candidate_conflict_state_persists_and_clears_when_settled() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.json");
    let mut st = new_state();
    let store = UpgradeStateStore::new(
        Some(path.as_path()),
        super::super::state::ClusterIdentity {
            id: st.cluster_id,
            name: st.cluster_name.clone(),
        },
        false,
    )
    .unwrap();
    st.rebuilt_release_ids = vec![uid(REL_E1)];
    let planned = vec![DisabledWarmPoolEntry {
        id: uid(POOL_E1),
        template_name: Some("seed".parse().unwrap()),
        outcome: Planned,
    }];
    record_inferred_candidates(&store, None, &mut st, Some(env_ref(E1)), &planned).unwrap();
    let reloaded = store.load().unwrap().unwrap();
    assert_eq!(reloaded.rollback_inferred_pool_ids, vec![uid(POOL_E1)]);
    assert!(reloaded.has_pool_state());

    record_conflicted_candidate(&store, None, &mut st, uid(POOL_E1)).unwrap();
    let reloaded = store.load().unwrap().unwrap();
    assert!(reloaded.rollback_inferred_pool_ids.is_empty());
    assert_eq!(reloaded.rollback_conflicted_pool_ids, vec![uid(POOL_E1)]);
    assert_eq!(reloaded.recorded_candidate_pool_ids(), vec![uid(POOL_E1)]);
    assert!(
        reloaded
            .summary_lines()
            .iter()
            .any(|l| l.contains("1 candidate"))
    );

    let live: Vec<WarmPoolConfigResponse> =
        jv(json!([pool_row(POOL_E1, REL_E1, HASH_E1, 2, true)]));
    let mut warnings = Vec::new();
    let (disabled, _) = plan_warm_pools(
        &reloaded,
        &CandidatePoolScope::default(),
        &[],
        &live,
        &mut warnings,
    );
    assert_eq!(disabled[0].outcome, Conflict);
    assert!(warnings.iter().any(|w| w.contains("changed concurrently")));

    let settled = vec![DisabledWarmPoolEntry {
        id: uid(POOL_E1),
        template_name: Some("seed".parse().unwrap()),
        outcome: Unchanged,
    }];
    clear_retired_inferred_candidates(&store, None, &mut st, &settled).unwrap();
    let reloaded = store.load().unwrap().unwrap();
    assert!(reloaded.rollback_conflicted_pool_ids.is_empty());
}

type MockPools = (Arc<Mutex<Vec<Value>>>, Arc<Mutex<usize>>);

#[tokio::test]
async fn sync_and_refresh_saved_warm_pools_detects_drift_and_namespace_mismatch() {
    let pools = Arc::new(Mutex::new(vec![pool_row(
        POOL_E0, REL_ORIG, HASH_ORIG, 2, true,
    )]));
    let put_count = Arc::new(Mutex::new(0usize));
    let pools_hook = pools.clone();
    let puts_hook = put_count.clone();
    with_server(
        Router::new()
            .fallback(
                move |State((p, c)): State<MockPools>, req: Request| async move {
                    let path = req.uri().path().strip_prefix(ADMIN_API_PREFIX).unwrap();
                    if req.method() == Method::GET && path == "/warm-pools" {
                        return Json(json!(*p.lock().await)).into_response();
                    }
                    if req.method() == Method::PUT && path == "/warm-pools" {
                        let _ = to_bytes(req.into_body(), 1 << 20).await.unwrap();
                        let mut n = c.lock().await;
                        *n += 1;
                        let mut row = pool_row(POOL_E0, REL_ORIG, HASH_ORIG, 4, true);
                        if *n == 2 {
                            row["namespace"] = json!("other-ns");
                        }
                        return (StatusCode::OK, Json(row)).into_response();
                    }
                    StatusCode::NOT_FOUND.into_response()
                },
            )
            .with_state((pools_hook, puts_hook)),
        |cli| async move {
            let s = saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4);
            let mut entries = vec![WarmPoolRollbackEntry {
                saved: s.clone(),
                require_manual: false,
                outcome: Planned,
                upsert: Some(s.to_rollback_upsert_body()),
            }];
            let mut warnings = Vec::new();
            let upserted = cli
                .sync_saved_warm_pools(&mut entries, &mut warnings)
                .await
                .unwrap();
            assert_eq!(entries[0].outcome, Applied);
            assert!(upserted.contains(&"seed".parse().unwrap()));

            // Drift live pool and refresh: queues Pass 2 upsert, whose PUT response catches namespace mismatch.
            pools.lock().await[0]["target_ready_slots"] = json!(9);
            let tpls = BTreeSet::from(["seed".parse().unwrap()]);
            cli.refresh_saved_warm_pools(&mut entries, &tpls, &mut warnings)
                .await
                .unwrap();
            assert!(entries[0].upsert.is_some());
            let upserted2 = cli
                .sync_saved_warm_pools(&mut entries, &mut warnings)
                .await
                .unwrap();
            assert_eq!(entries[0].outcome, Blocked);
            assert!(!upserted2.contains(&"seed".parse().unwrap()));
            assert_eq!(*put_count.lock().await, 2);

            // If a fresh read already shows another namespace, refresh blocks BEFORE issuing a PUT.
            entries[0].outcome = Applied;
            warnings.clear();
            pools.lock().await[0]["namespace"] = json!("other-ns");
            cli.refresh_saved_warm_pools(&mut entries, &tpls, &mut warnings)
                .await
                .unwrap();
            assert!(entries[0].upsert.is_none());
            assert_eq!(entries[0].outcome, Blocked);
            assert_eq!(*put_count.lock().await, 2);
            assert!(
                warnings
                    .iter()
                    .any(|w| w.contains("differs from cluster namespace"))
            );
        },
    )
    .await;
}

#[tokio::test]
async fn delete_planned_temp_tags_reports_conflict_when_tag_moved() {
    let releases = Arc::new(Mutex::new(vec![
        json!({"id": REL_ORIG, "template_name": "seed", "runtime": "fc", "content_hash": HASH_ORIG, "tags": [], "created_at": "2026-01-01T00:00:00Z"}),
        json!({"id": REL_E1, "template_name": "seed", "runtime": "fc", "content_hash": HASH_E1, "tags": ["tmp-moved"], "created_at": "2026-01-02T00:00:00Z"}),
    ]));
    let rel_hook = releases.clone();
    with_server(
        Router::new()
            .fallback(
                move |State(rels): State<Arc<Mutex<Vec<Value>>>>, req: Request| async move {
                    let path = req.uri().path().strip_prefix(ADMIN_API_PREFIX).unwrap();
                    if req.method() == Method::DELETE && path.starts_with("/template-releases/") {
                        return StatusCode::NO_CONTENT.into_response();
                    }
                    if req.method() == Method::GET && path == "/template-releases" {
                        return Json(json!(*rels.lock().await)).into_response();
                    }
                    StatusCode::NOT_FOUND.into_response()
                },
            )
            .with_state(rel_hook),
        |cli| async move {
            let mut entries = vec![
                TagRollbackEntry {
                    saved: saved_tag("tmp-moved", REL_ORIG),
                    previous_release_id: Some(uid(REL_ORIG)),
                    outcome: Planned,
                },
                TagRollbackEntry {
                    saved: saved_tag("tmp-gone", REL_ORIG),
                    previous_release_id: Some(uid(REL_ORIG)),
                    outcome: Planned,
                },
            ];
            let mut warnings = Vec::new();
            cli.delete_planned_temp_tags(&mut entries, |_| true, &mut warnings)
                .await
                .unwrap();
            assert_eq!(entries[0].outcome, Conflict);
            assert_eq!(entries[0].previous_release_id, Some(uid(REL_E1)));
            assert!(
                warnings
                    .iter()
                    .any(|w| w.contains("moved from recorded release"))
            );
            assert_eq!(entries[1].outcome, Applied);
        },
    )
    .await;
}
