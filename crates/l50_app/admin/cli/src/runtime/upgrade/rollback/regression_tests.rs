//! Regression tests for `runtime upgrade rollback` edge cases and multi-pass guards.

#![cfg(unix)]

use serde_json::{Value, json};

use super::{
    super::{
        PolicyEnvironmentState::{Allowed, Blocked},
        StateFileError, UpgradeState,
        tests::*,
    },
    plan_tests::*,
    tests::{
        POOL_TWIN, RollbackMock, allowed_mock, base_mock, policy_row, run_mock_json, run_mock_with,
        sf,
    },
};
use crate::{
    admin_client::CliError,
    runtime::tests::{E0, E1},
};

fn auto_pool(id: &str, rel_id: &str, hash: &str) -> Value {
    let mut p = pool_row(id, rel_id, hash, 2, true);
    p["managed_by"] = json!("autoscaler");
    p
}

fn pol_retain(vcpu: u32, mem: u32, retain: u32) -> super::super::records::SavedWarmPoolPolicy {
    let mut p = saved_policy(vcpu, mem, 1, 4);
    p.retain_releases = retain;
    p
}

fn preflight_json(err: CliError) -> Value {
    let CliError::Preflight { output, .. } = err else {
        panic!("expected Preflight, got {err:?}")
    };
    serde_json::from_str(&output).unwrap()
}

fn assert_conflict_no_fence(rep: &Value) {
    assert_eq!(rep["complete"], false);
    assert_eq!(rep["disabled_warm_pools"][0]["outcome"], "conflict");
    assert!(rep.get("candidate_pool_fences").is_none());
}

fn assert_retouch_order(
    muts: &[(String, Value)],
    high_rel: &str,
    high_tag: &str,
    expect_holder: Option<&str>,
) {
    let low_path = format!("PUT /template-releases/{REL_ORIG}/tag");
    let high_path = format!("PUT /template-releases/{high_rel}/tag");
    let guard = muts
        .iter()
        .position(|(m, b)| m == &low_path && b["tag"] == "guard-b")
        .expect("guard-b fallback touch");
    let retouch = muts
        .iter()
        .rposition(|(m, b)| {
            m == &high_path
                && b["tag"] == high_tag
                && expect_holder.is_none_or(|h| b["expected_current_release_id"] == json!(h))
        })
        .expect("higher-ranked incumbent re-touch");
    let pol = muts
        .iter()
        .position(|(m, _)| m == "PUT /warm-pool-policies")
        .expect("policy PUT");
    assert!(guard < retouch && retouch < pol);
}

fn retouch_fixture(
    conflict_tags: Vec<&'static str>,
    e1_tags: &[&str],
    guard_tags: &[(&str, &str)],
) -> (RollbackMock, UpgradeState) {
    let mut mock = allowed_mock("blocked");
    mock.conflict_tags_once = conflict_tags;
    mock.releases = vec![
        rel(REL_ORIG, HASH_ORIG, &["primary-b", "guard-b"]),
        rel(REL_E1, HASH_E1, e1_tags),
        (REL_TWIN.into(), "seed", "cc".repeat(32), vec![]),
    ];
    mock.pools = vec![
        auto_pool(POOL_E0, REL_ORIG, HASH_ORIG),
        auto_pool(POOL_TWIN, REL_E1, HASH_E1),
    ];
    mock.pool_policies = vec![
        policy_row(2, 2048, 1, 4, 2, false),
        policy_row(4, 4096, 1, 4, 2, false),
    ];
    let mut st = new_state();
    st.rebuilt_release_ids = vec![uid(REL_TWIN)];
    st.temporary_template_tags = guard_tags.iter().map(|(t, r)| saved_tag(t, r)).collect();
    st.saved_warm_pool_policies = vec![pol_retain(2, 2048, 1), pol_retain(4, 4096, 2)];
    (mock, st)
}

#[tokio::test]
async fn rollback_blocks_retention_shrink_after_tag_refresh_412() {
    let mut mock = allowed_mock("blocked");
    mock.stale_tag_refresh_412 = true;
    mock.releases = vec![
        rel(REL_ORIG, HASH_ORIG, &[]),
        rel(REL_E1, HASH_E1, &["latest"]),
    ];
    mock.pool_policies = vec![policy_row(2, 2048, 1, 4, 2, false)];
    let mut st = new_state();
    st.rebuilt_release_ids = vec![uid(REL_ORIG)];
    st.saved_warm_pool_policies = vec![pol_retain(2, 2048, 1)];
    let cmd = format!("rollback --target {E1} --reason r --json");
    let (res, final_mock) = run_mock_json(mock, &st, &cmd).await;
    let rep = preflight_json(res.unwrap_err());
    assert_eq!(rep["complete"], false);
    assert_eq!(rep["retention_tag_touches"][0]["outcome"], "conflict");
    assert_eq!(rep["warm_pool_policies"][0]["outcome"], "blocked");
    assert!(
        rep["warnings"]
            .to_string()
            .contains("concurrent tag move (412)")
    );
    assert!(
        !final_mock
            .mutations
            .iter()
            .any(|(m, _)| m == "PUT /warm-pool-policies")
    );
}

#[tokio::test]
async fn rollback_binds_inferred_pool_recovery_to_target() {
    let mut mock = allowed_mock("allowed");
    mock.envs.insert(E2.into(), ("allowed".into(), false));
    mock.fail_first_retire = true;
    mock.releases = vec![rel(REL_E1, HASH_E1, &["latest"])];
    mock.pools = vec![pool_row(POOL_E1, REL_E1, HASH_E1, 2, true)];
    let mut st = new_state();
    (st.target_environment, st.rebuilt_release_ids) = (None, vec![uid(REL_E1)]);
    run_mock_with(mock, &st, |cli, fstr, _| async move {
        let (e1, e2) = (
            format!("rollback --target {E1} --reason r"),
            format!("rollback --target {E2} --reason r"),
        );
        assert!(matches!(
            run_err(&cli, &sf(&e1, &fstr)).await,
            CliError::Api { status: 500, .. }
        ));
        assert!(matches!(
            run_err(&cli, &sf(&e2, &fstr)).await,
            CliError::StateFile(StateFileError::TargetMismatch { .. })
        ));
        let _ = run_ok(&cli, &sf(&e1, &fstr)).await;
    })
    .await;
}

#[tokio::test]
async fn rollback_refuses_pre_write_on_blocked_env_and_initial_incomplete_plans() {
    let mut mock_mem = allowed_mock("allowed");
    mock_mem.envs.insert(E2.into(), ("blocked".into(), true));
    let mut st_mem = new_state();
    st_mem.baseline_policy = Some(snap(
        Some(E0),
        false,
        &[(E0, Allowed, false), (E2, Blocked, false)],
    ));
    let cmd_plain = format!("rollback --target {E1} --reason r");
    let (res, m_mem) = run_mock_json(mock_mem, &st_mem, &cmd_plain).await;
    assert!(
        matches!(res.unwrap_err(), CliError::Argument(ref m) if m.contains("temporarily transition blocked environment"))
    );
    assert!(m_mem.mutations.is_empty());

    let camp_row = camp(CAMP_E1, "templates", E0, E1, "rolling");
    let (mut mock_tag, mut st_tag) = (base_mock(), new_state());
    mock_tag.campaigns = vec![camp_row.clone()];
    mock_tag.releases = vec![
        rel(REL_ORIG, HASH_ORIG, &["temp-moved"]),
        rel(REL_E1, HASH_E1, &[]),
    ];
    st_tag.temporary_template_tags = vec![saved_tag("temp-moved", REL_E1)];
    let (mut mock_pool, mut st_pool) = (allowed_mock("allowed"), new_state());
    mock_pool.campaigns = vec![camp_row.clone()];
    mock_pool.releases = vec![rel(REL_ORIG, HASH_ORIG, &["latest"])];
    mock_pool.pools = vec![pool_row(POOL_E0, REL_ORIG, HASH_ORIG, 2, true)];
    let mut sp = saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4);
    sp.namespace = Some("other-ns".into());
    st_pool.saved_warm_pools = vec![sp];
    let (mut mock_pol, mut st_pol) = (allowed_mock("allowed"), new_state());
    mock_pol.campaigns = vec![camp_row];
    mock_pol.releases = vec![
        rel(REL_ORIG, HASH_ORIG, &[]),
        rel(REL_E1, HASH_E1, &["cand"]),
    ];
    mock_pol.pools = vec![auto_pool(POOL_E0, REL_ORIG, HASH_ORIG)];
    mock_pol.pool_policies = vec![policy_row(2, 2048, 1, 4, 2, false)];
    st_pol.rebuilt_release_ids = vec![uid(REL_E1)];
    st_pol.saved_warm_pool_policies = vec![pol_retain(2, 2048, 1)];
    let cmd = format!("rollback --target {E1} --reason r --json");
    for (mock, st, field, expected) in [
        (mock_tag, st_tag, "temporary_template_tags", "conflict"),
        (mock_pool, st_pool, "warm_pools", "blocked"),
        (mock_pol, st_pol, "warm_pool_policies", "blocked"),
    ] {
        let (res, final_mock) = run_mock_json(mock, &st, &cmd).await;
        let rep = preflight_json(res.unwrap_err());
        assert_eq!(rep["complete"], false);
        assert_eq!(rep[field][0]["outcome"], expected);
        assert!(final_mock.mutations.is_empty());
    }
}

#[tokio::test]
async fn rollback_retouches_higher_ranked_incumbents_after_lower_guard_recovery() {
    const REL_REDIR: &str = "01900000-0000-7000-8000-00000000be99";
    let cmd = format!("rollback --target {E1} --reason r --json");

    let (mock1, st1) = retouch_fixture(
        vec!["primary-b", "latest"],
        &["latest", "guard-e1"],
        &[("guard-e1", REL_E1), ("guard-b", REL_ORIG)],
    );
    let (res1, m1) = run_mock_json(mock1, &st1, &cmd).await;
    assert_eq!(res1.unwrap()["complete"], true);
    assert_retouch_order(&m1.mutations, REL_E1, "guard-e1", None);
    let (mut mock2, st2) =
        retouch_fixture(vec!["primary-b"], &["latest"], &[("guard-b", REL_ORIG)]);
    mock2.redirect_tag_once = Some((REL_E1, REL_REDIR, false));
    let (res2, m2) = run_mock_json(mock2, &st2, &cmd).await;
    assert_eq!(res2.unwrap()["complete"], true);
    assert_retouch_order(&m2.mutations, REL_REDIR, "latest", Some(REL_REDIR));
}

#[tokio::test]
async fn rollback_skips_retire_and_fence_when_planned_pool_changes_during_abort() {
    let mut mock = allowed_mock("allowed");
    mock.campaigns = vec![camp(CAMP_E1, "templates", E0, E1, "rolling")];
    mock.releases = vec![
        rel(REL_ORIG, HASH_ORIG, &["latest"]),
        rel(REL_E1, HASH_E1, &[]),
    ];
    mock.pools = vec![pool_row(POOL_E1, REL_E1, HASH_E1, 2, true)];
    mock.pool_policies = vec![policy_row(2, 2048, 1, 4, 2, false)];
    mock.bump_pool_on_abort = Some((POOL_E1, "2026-01-02T00:00:00Z"));
    let mut st = new_state();
    st.rebuilt_release_ids = vec![uid(REL_E1)];
    run_mock_with(mock, &st, |cli, fstr, shared| async move {
        let read_state =
            || -> Value { serde_json::from_str(&std::fs::read_to_string(&fstr).unwrap()).unwrap() };
        let cmd = format!("rollback --target {E1} --reason r --json");
        assert_conflict_no_fence(&preflight_json(run_err(&cli, &sf(&cmd, &fstr)).await));
        let mut raw = read_state();
        assert_eq!(raw["rollback_conflicted_pool_ids"], json!([POOL_E1]));
        assert!(raw.get("rollback_inferred_pool_ids").is_none());
        // Same-target retry (also covering created_warm_pool_ids) preserves Conflict with no retire/fence.
        raw["created_warm_pool_ids"] = json!([POOL_E1]);
        std::fs::write(&fstr, serde_json::to_vec(&raw).unwrap()).unwrap();
        assert_conflict_no_fence(&preflight_json(run_err(&cli, &sf(&cmd, &fstr)).await));
        // Concurrent re-enable between initial read and retire-block read preserves Conflict and skips fence.
        {
            let mut g = shared.lock().await;
            (
                g.pools[0]["enabled"],
                g.pools[0]["target_ready_slots"],
                g.reenable_pool_on_get,
            ) = (json!(false), json!(0), 1);
        }
        assert_conflict_no_fence(&preflight_json(run_err(&cli, &sf(&cmd, &fstr)).await));
        assert_eq!(
            read_state()["rollback_conflicted_pool_ids"],
            json!([POOL_E1])
        );
        {
            let mut g = shared.lock().await;
            let retire = format!("POST /warm-pools/{POOL_E1}:retire");
            assert!(
                !g.mutations
                    .iter()
                    .any(|(m, _)| m == &retire || m == "PUT /warm-pools")
            );
            (g.pools[0]["enabled"], g.pools[0]["target_ready_slots"]) = (json!(false), json!(0));
        }
        let resolved = run_json(&cli, &sf(&cmd, &fstr)).await;
        assert_eq!(resolved["complete"], true);
        assert_eq!(resolved["disabled_warm_pools"][0]["outcome"], "unchanged");
        assert!(read_state().get("rollback_conflicted_pool_ids").is_none());
    })
    .await;
}

#[tokio::test]
async fn rollback_skips_fence_when_unplanned_candidate_pool_changes_before_final_read() {
    let base_fixture = || {
        let mut mock = allowed_mock("allowed");
        mock.releases = vec![
            rel(REL_ORIG, HASH_ORIG, &["latest"]),
            rel(REL_E1, HASH_E1, &[]),
        ];
        let mut auto_pool = pool_row(POOL_E1, REL_E1, HASH_E1, 0, false);
        auto_pool["managed_by"] = json!("autoscaler");
        mock.pools = vec![auto_pool];
        mock.pool_policies = vec![policy_row(2, 2048, 1, 4, 2, false)];
        let mut st = new_state();
        st.rebuilt_release_ids = vec![uid(REL_E1)];
        (mock, st)
    };
    let cmd = format!("rollback --target {E1} --reason r --json");
    // Unedited fence-only case sends the 0-slot manual fence PUT.
    let (mock_ok, st_ok) = base_fixture();
    let (res_ok, final_ok) = run_mock_json(mock_ok, &st_ok, &cmd).await;
    assert_eq!(res_ok.unwrap()["complete"], true);
    assert!(
        final_ok
            .mutations
            .iter()
            .any(|(m, _)| m == "PUT /warm-pools")
    );
    // Fence-only edit after initial read is caught by the pre-fence refresh; no PUT is sent.
    let (mut mock_edit, st_edit) = base_fixture();
    mock_edit.reenable_pool_on_get = 1;
    let (res_edit, final_edit) = run_mock_json(mock_edit, &st_edit, &cmd).await;
    let body = preflight_json(res_edit.unwrap_err());
    assert_conflict_no_fence(&body);
    assert!(
        body["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap().contains("skipping fence"))
    );
    assert!(
        !final_edit
            .mutations
            .iter()
            .any(|(m, _)| m == "PUT /warm-pools")
    );
    // Pool appearing on an empty fence shape after planning is also caught; no PUT is sent.
    let (mut mock_new, st_new) = base_fixture();
    mock_new.pools.clear();
    mock_new.reenable_pool_on_get = 1;
    mock_new.spawn_pool_on_abort = Some(pool_row(POOL_E1, REL_E1, HASH_E1, 2, true));
    let (res_new, final_new) = run_mock_json(mock_new, &st_new, &cmd).await;
    assert_conflict_no_fence(&preflight_json(res_new.unwrap_err()));
    assert!(
        !final_new
            .mutations
            .iter()
            .any(|(m, _)| m == "PUT /warm-pools")
    );
    // Draining template campaign when restored default is E1 (even if live default is E0) marks Blocked.
    let mut mock_drain = allowed_mock("allowed");
    mock_drain.default_env = Some(E0.into());
    mock_drain.campaigns = vec![camp(CAMP_E1, "templates", E0, E1, "rolling")];
    mock_drain.releases = vec![rel(REL_ORIG, HASH_ORIG, &["latest"])];
    let mut st_drain = new_state();
    st_drain.baseline_policy = Some(snap(
        Some(E1),
        false,
        &[(E0, Allowed, false), (E1, Allowed, false)],
    ));
    let (res_drain, _) = run_mock_json(mock_drain, &st_drain, &cmd).await;
    let drain_body = preflight_json(res_drain.unwrap_err());
    assert_eq!(drain_body["campaigns"][0]["outcome"], "blocked");
    assert!(
        drain_body["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap().contains("draining item(s)"))
    );
}

#[tokio::test]
async fn rollback_second_restore_pass_rechecks_twin_mirror_guard_before_upsert() {
    let (mut mock, mut st) = (allowed_mock("blocked"), new_state());
    mock.envs.insert(E2.into(), ("allowed".into(), false));
    mock.drift_pool_on_put = Some(POOL_E0);
    mock.releases = vec![
        rel(REL_ORIG, HASH_ORIG, &["latest"]),
        rel(REL_TWIN, HASH_ORIG, &[]),
        rel(REL_E1, HASH_E1, &[]),
    ];
    mock.pools = vec![
        pool_row(POOL_E0, REL_ORIG, HASH_ORIG, 2, true),
        pool_row(POOL_E1, REL_E1, HASH_E1, 1, true),
    ];
    st.saved_warm_pools = vec![
        saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 2),
        saved_pool(POOL_E1, REL_E1, HASH_E1, 3),
    ];
    st.release_environments
        .extend([(uid(REL_ORIG), env_ref(E2)), (uid(REL_TWIN), env_ref(E0))]);
    let cmd = format!("rollback --target {E1} --reason r --json");
    let (res, final_mock) = run_mock_json(mock, &st, &cmd).await;
    assert!(
        res.unwrap_err()
            .to_string()
            .contains("mirror onto unsaved non-target twin")
    );
    let put = |r| {
        final_mock
            .mutations
            .iter()
            .any(|(m, b)| m == "PUT /warm-pools" && b["template_release_id"] == json!(r))
    };
    assert!(put(REL_E1) && !put(REL_ORIG));
}
