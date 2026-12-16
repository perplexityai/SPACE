//! Route and classification tests for `PUT /admin/api/v1/runtime-environments/{environment}/memory`.
//! Store state-transition matrix lives in `pplx_space_runtime_environment_policy_store`;
//! snapshot-pin SQL predicates live in `pplx_space_sandbox_store::memory_drop::coverage`.

use pplx_space_sandbox_store::memory_drop::coverage::MemoryDropCoverageGroup;
#[cfg(feature = "kubernetes")]
use {
    crate::controllers::substrate::{
        Substrate,
        environment_placement::EnvironmentPlacementGate as Gate,
        kubernetes::test_fixtures::{mock_kubernetes_client, substrate_with_store_and_client},
    },
    pplx_space_accounts::NodeId,
    pplx_space_db_test_fixtures::try_pg_test_db_with_max_connections as pg_pool_n,
    pplx_space_node_model::NodeRole,
    pplx_space_runtime_environment_catalog_store::{
        CatalogIdentity, CertifiedEnvironment, record_node_certifications,
    },
    pplx_space_sandbox_store::memory_drop::coverage::MemoryDropEndpointPolicy as Ep,
    pplx_space_snapshot_model::LocalArtifactId,
    std::collections::BTreeSet,
};

use super::super::memory::{UncoveredMemoryDropCounts, classify_coverage};
use super::*;
use crate::controllers::substrate::runtime_upgrade::CatalogEnvironment;

fn ret(strand: bool) -> Value {
    json!({"action": "retire", "reason": "retire memory", "strand": strand})
}
fn unret() -> Value {
    json!({"action": "unretire", "reason": "roll back"})
}
fn dep(reason: &str) -> Value {
    json!({"state": "deprecated", "reason": reason})
}

async fn seed_retired(pool: &PgPool, env: EnvironmentReference, actor: UserId) -> TestResult {
    let mut tx = pool.begin().await?;
    let ch = policy_store::PolicyChange {
        actor: Some(actor),
        reason: policy_store::PolicyChangeReason::new("seeded")?,
    };
    policy_store::set_environment_memory_retired(&mut *tx, env, true, &ch).await?;
    Ok(tx.commit().await?)
}

#[test]
fn classify_coverage_separates_attributed_buckets_from_unattributed_and_other_envs() {
    let (e0, e1) = (environment(0), environment(1));
    let cat = |reference| CatalogEnvironment {
        reference,
        runtime: "firecracker".into(),
        runtime_version: "1.15.1".into(),
        kernel_version: "6.1.0".into(),
        state_format_name: "firecracker-snapshot".into(),
        state_format_version: "9.0.0".into(),
        upgrade_edges: Default::default(),
        memory_edges: Default::default(),
    };
    let mk =
        |e: Option<EnvironmentReference>, (k, enc, gone, pin), sandboxes| MemoryDropCoverageGroup {
            recorded: e.is_some(),
            execution_metadata: e.map(|e| metadata(Some(e))),
            runtime: None,
            runtime_version: None,
            state_format_name: None,
            state_format_version: None,
            kubernetes: k,
            encrypted: enc,
            unplaced_on_gone_node: gone,
            needs_droppable_pin: true,
            droppable_pin: pin,
            sandboxes,
        };
    let groups = [
        mk(Some(e0), (true, false, true, true), 5),
        mk(Some(e1), (false, false, true, true), 9),
        mk(Some(e0), (false, false, true, true), 2),
        mk(Some(e0), (true, true, true, true), 3),
        mk(Some(e0), (true, false, false, true), 4),
        mk(Some(e0), (true, false, true, false), 6),
        mk(None, (true, false, true, true), 7),
    ];
    let c = classify_coverage(e0, Some(false), &[cat(e0), cat(e1)], &groups);
    let exp = UncoveredMemoryDropCounts {
        not_kubernetes: 2,
        encrypted: 3,
        node_held: 4,
        unpinned_or_not_ready: 6,
        unattributed: 7,
    };
    assert_eq!(c, exp);
    assert!(c.blocks_retirement(false) && c.blocks_retirement(true));
    let u_only = UncoveredMemoryDropCounts {
        unattributed: 2,
        ..Default::default()
    };
    assert!(u_only.blocks_retirement(false) && !u_only.blocks_retirement(true));
}

#[tokio::test(flavor = "current_thread")]
async fn direct_substrate_refuses_retire_with_501_and_allows_unretire() -> TestResult {
    let Some(db) = postgres_fixture().await? else {
        return Ok(());
    };
    let base = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let mut s = base.clone();
    (s.memory_drop_enabled, s.disk_pinned_restore_supported) = (true, true);
    let Some(h) = harness_with_state(db, s).await? else {
        return Ok(());
    };
    let (e0, e1) = (environment(0), environment(1));
    assert_eq!(h.set_default(e1).await.0, StatusCode::OK);
    assert_eq!(h.set_state(e0, dep("r")).await.0, StatusCode::OK);
    let (status, body) = h.set_memory(e0, ret(false)).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_error_contains(&body, "Kubernetes substrate");
    seed_retired(&h.db.pool, e0, h.user_id).await?;
    let app = crate::routes::admin::shared_host_router(base.clone()).with_state(base);
    let (code, b) = call(&app, &h.token, Method::PUT, &memory_path(e0), Some(unret())).await;
    assert_eq!(
        (code, b["memory_retired"].as_bool()),
        (StatusCode::OK, Some(false))
    );
    Ok(())
}

#[cfg(feature = "kubernetes")]
fn k8s_reconfigure(
    base: &AppState,
    p: &PgPool,
    (on, sup): (bool, bool),
    g: Gate,
    ep: Ep,
) -> AppState {
    let client = mock_kubernetes_client(Default::default());
    let mut k8s = substrate_with_store_and_client(p.clone(), client);
    k8s.k8s.environment_placement = g;
    let mut s = base.clone();
    let sub = Substrate::from_kubernetes(k8s);
    s.sandbox_controller = crate::controllers::sandbox::SandboxController::new(sub);
    s.memory_drop_enabled = on;
    s.disk_pinned_restore_supported = sup;
    s.memory_drop_endpoint_policy = ep;
    s
}

#[cfg(feature = "kubernetes")]
fn k8s_router(base: &AppState, p: &PgPool, flags: (bool, bool), g: Gate, ep: Ep) -> Router {
    let s = k8s_reconfigure(base, p, flags, g, ep);
    crate::routes::admin::shared_host_router(s.clone()).with_state(s)
}

#[cfg(feature = "kubernetes")]
async fn put_m(app: &Router, tok: &str, e: EnvironmentReference, b: Value) -> (StatusCode, Value) {
    call(app, tok, Method::PUT, &memory_path(e), Some(b)).await
}

#[cfg(feature = "kubernetes")]
async fn certify(p: &PgPool, srcs: &[EnvironmentReference], d: EnvironmentReference) -> TestResult {
    let (nid, k8s) = (NodeId::new(), SubstrateKind::Kubernetes);
    seed_node(p, nid, "10.0.0.9", NodeRole::Worker, k8s, "ready").await?;
    let entry = |reference, upgrade_edges| CertifiedEnvironment {
        reference,
        identity: Some(CatalogIdentity {
            runtime: "firecracker".into(),
            runtime_version: "1.15.1".into(),
            kernel_version: "6.1.0".into(),
            state_format_name: "firecracker-snapshot".into(),
            state_format_version: "9.0.0".into(),
        }),
        version_sort_key: None,
        upgrade_edges,
        memory_edges: BTreeSet::new(),
    };
    let mut rows: Vec<_> = srcs
        .iter()
        .map(|&s| entry(s, BTreeSet::from([d])))
        .collect();
    rows.push(entry(d, BTreeSet::new()));
    let mut tx = p.begin().await?;
    record_node_certifications(&mut *tx, nid, &rows).await?;
    Ok(tx.commit().await?)
}

#[cfg(feature = "kubernetes")]
async fn wait_lock_waiter(p: &PgPool) -> TestResult {
    let dl = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let q = sql!(
        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock')"
    );
    while !sqlx::query_scalar::<_, bool>(q).fetch_one(p).await? {
        assert!(tokio::time::Instant::now() < dl, "never contended");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn retire_enforces_gates_certifications_and_in_use_templates() -> TestResult {
    let Some(db) = postgres_fixture().await? else {
        return Ok(());
    };
    let raw = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let base = k8s_reconfigure(&raw, &db.pool, (true, true), Gate::On, Ep::DefaultEndpoints);
    let Some(h) = harness_with_state(db, base.clone()).await? else {
        return Ok(());
    };
    let (p, tok, e0, e1) = (&h.db.pool, h.token.as_str(), environment(0), environment(1));
    const R_USE: &str = "template_releases_in_use";

    for bad in [
        json!({"action": "unretire", "reason": "r", "strand": true}),
        json!({"action": "retire", "reason": ""}),
        json!({"action": "retire", "reason": "r", "extra": 1}),
        json!({"action": "bogus", "reason": "r"}),
    ] {
        assert_eq!(h.set_memory(e0, bad).await.0, StatusCode::BAD_REQUEST);
    }
    assert_eq!(h.set_memory(e0, ret(false)).await.0, StatusCode::CONFLICT);
    assert_eq!(h.set_default(e1).await.0, StatusCode::OK);
    assert_eq!(h.set_state(e0, dep("superseded")).await.0, StatusCode::OK);
    for ((en, sup), code, msg) in [
        ((false, false), StatusCode::SERVICE_UNAVAILABLE, "disabled"),
        ((true, false), StatusCode::CONFLICT, "disk-pinned suspended"),
    ] {
        let app = k8s_router(&base, p, (en, sup), Gate::On, Ep::DefaultEndpoints);
        let (st, b) = put_m(&app, tok, e0, ret(false)).await;
        assert_eq!(st, code);
        assert_error_contains(&b, msg);
    }
    let (status, body) = h.set_memory(e0, ret(true)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_error_contains(&body, "certified upgrade edge");
    let init = pplx_space_execution_catalog::catalog::initial_environment_reference();
    certify(p, &[e0, init], e1).await?;

    let rel_e0 = insert_template_release(p, "tpl-bound", Some(metadata(Some(e0)))).await?;
    tag_release(p, rel_e0, "tpl-bound", "latest").await?;
    assert_eq!(h.set_memory(e0, ret(true)).await.1[R_USE]["bound"], 1);
    insert_twin(p, rel_e0, e1).await?;
    let g_off = k8s_router(&base, p, (true, true), Gate::Off, Ep::DefaultEndpoints);
    assert_eq!(
        put_m(&g_off, tok, e0, ret(false)).await.1[R_USE]["bound"],
        1
    );
    pool_release(p, rel_e0, true).await?;
    assert_eq!(h.set_memory(e0, ret(false)).await.1[R_USE]["bound"], 1);
    pool_release(p, rel_e0, false).await?;
    let rel_u = insert_template_release(p, "tpl-u", None).await?;
    tag_release(p, rel_u, "tpl-u", "v1").await?;
    assert_eq!(h.set_state(init, dep("legacy")).await.0, StatusCode::OK);
    assert_eq!(h.set_memory(init, ret(true)).await.1[R_USE]["bound"], 1);
    let (_, u_body) = h.set_memory(e0, ret(false)).await;
    assert_eq!(u_body[R_USE]["unattributed"], 1);
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn retire_enforces_coverage_if_match_catalog_lock_and_schema() -> TestResult {
    let Some(db) = pg_pool_n(4).await? else {
        return Ok(());
    };
    let raw = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let base = k8s_reconfigure(&raw, &db.pool, (true, true), Gate::On, Ep::DefaultEndpoints);
    let Some(h) = harness_with_state(db, base.clone()).await? else {
        return Ok(());
    };
    let (p, tok, e0, e1, e2) = (
        &h.db.pool,
        h.token.as_str(),
        environment(0),
        environment(1),
        environment(2),
    );
    assert_eq!(h.set_default(e1).await.0, StatusCode::OK);
    assert_eq!(h.set_state(e0, dep("superseded")).await.0, StatusCode::OK);
    certify(p, &[e0], e1).await?;

    let (sbx, aid) = (SandboxId::new(), LocalArtifactId::from_uuid(Uuid::now_v7()));
    let (uid, oid) = (UserId::from_uuid(SEED_USER), OrgId::from_uuid(SEED_ORG));
    crate::test_support::seed_suspended_off_a_gone_node(p, sbx, uid, oid, aid).await?;
    use pplx_space_snapshot_test_fixtures::{DbTime, aged::*};
    let (m0, ago) = (Some(metadata(Some(e0))), DbTime::seconds_ago(60));
    let snap =
        insert_full_snapshot_with_metadata(p, sbx, "ready", Some("suspend"), Some(aid), ago, m0)
            .await?;
    let s3 = format!("s3://bucket/{sbx}/{snap}?region=us-east-1&endpoint=http://minio.local:9000");
    insert_location_without_org(p, snap, &s3).await?;
    let (_, cov_body) = h.set_memory(e0, ret(true)).await;
    assert_eq!(cov_body["uncovered"]["unpinned_or_not_ready"], 1);

    let plain = k8s_router(
        &base,
        p,
        (true, true),
        Gate::On,
        Ep::AllowPlaintextEndpoints,
    );
    let (cur, mp, wrong) = (h.generation().await?, memory_path(e0), "999999");
    let stale = h.put_if_match(&mp, ret(true), wrong).await.0;
    assert_eq!(stale, StatusCode::PRECONDITION_FAILED);

    let mut cat_tx = p.begin().await?;
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock(hashtextextended('runtime_environments edges'::text, 412667309))"
    ))
    .execute(&mut *cat_tx)
    .await?;
    let (t2, exp) = (tok.to_owned(), cur.to_string());
    let blocked = tokio::spawn(async move {
        call_with_if_match(&plain, &t2, Method::PUT, &mp, Some(ret(true)), Some(&exp)).await
    });
    wait_lock_waiter(p).await?;
    assert!(!blocked.is_finished());
    cat_tx.commit().await?;
    let (status, body) = blocked.await?;
    assert_eq!(
        (status, body["memory_retired"].as_bool()),
        (StatusCode::OK, Some(true))
    );

    let (_, listed) = h.get("/admin/api/v1/runtime-environments").await;
    let envs = listed["environments"].as_array().unwrap();
    let j = envs
        .iter()
        .find(|e| e["environment_ref"] == e0.to_string())
        .unwrap();
    assert_eq!(j["memory_retired"].as_bool(), Some(true));
    assert_eq!(
        (
            &j["last_change"]["reason"],
            &j["memory_last_change"]["reason"]
        ),
        (&json!("superseded"), &json!("retire memory"))
    );

    assert_eq!(h.set_default(e2).await.0, StatusCode::CONFLICT);
    let f_e2 = json!({"environment_ref": e2.to_string(), "reason": "force", "strand": true});
    assert_eq!(
        h.put("/admin/api/v1/runtime-environments/default", f_e2)
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(h.set_memory(e0, unret()).await.0, StatusCode::OK);

    policy_store::test_support::reset_to_pre_memory_retirement_schema(p).await?;
    assert_eq!(
        h.set_memory(e0, unret()).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        h.get("/admin/api/v1/runtime-environments").await.0,
        StatusCode::OK
    );
    Ok(())
}

#[cfg(feature = "kubernetes")]
async fn ret_aud(p: &PgPool, e: EnvironmentReference) -> TestResult<(bool, i32)> {
    use pplx_space_admin_audit_store::list_newest;
    Ok((
        policy_store::get_record(p).await?.is_memory_retired(e),
        list_newest(p, 1).await?[0].status_code,
    ))
}

#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn audit_persistence_is_atomic_with_memory_policy_commit_and_disconnect() -> TestResult {
    use pplx_space_admin_audit_store::count as aud_n;
    let Some(db) = pg_pool_n(4).await? else {
        return Ok(());
    };
    let raw = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    let base = k8s_reconfigure(&raw, &db.pool, (true, true), Gate::On, Ep::DefaultEndpoints);
    let mut state = base.clone();
    let tracker = tokio_util::task::TaskTracker::new();
    state.task_tracker = tracker.clone();
    let Some(h) = harness_with_state(db, state).await? else {
        return Ok(());
    };
    let (p, e0, e1) = (&h.db.pool, environment(0), environment(1));
    let sc = base.sandbox_controller.clone();
    let cached = || {
        sc.substrate()
            .as_kubernetes()
            .expect("cached_runtime_policy_for_test requires kubernetes")
            .cached_runtime_policy_for_test()
    };
    assert_eq!(cached().await?.policy.default_environment, None);
    assert_eq!(h.set_default(e1).await.0, StatusCode::OK);
    assert_eq!(cached().await?.policy.default_environment, Some(e1));
    assert_eq!(h.set_state(e0, dep("r")).await.0, StatusCode::OK);
    let dep_state =
        pplx_space_runtime_environment_policy_store::RuntimeEnvironmentState::Deprecated;
    assert_eq!(cached().await?.policy.environments[&e0], dep_state);
    seed_retired(p, e0, h.user_id).await?;
    sc.invalidate_runtime_policy_cache();
    assert!(cached().await?.is_memory_retired(e0));

    let mut blocker = p.begin().await?;
    let lock_sql =
        sql!("SELECT singleton FROM runtime_environment_policy WHERE singleton FOR SHARE");
    sqlx::query(lock_sql).execute(&mut *blocker).await?;
    let before = aud_n(p).await?;
    {
        let mut fut = std::pin::pin!(h.set_memory(e0, unret()));
        tokio::select! {
            biased;
            r = &mut fut => panic!("completed under row share lock: {r:?}"),
            res = wait_lock_waiter(p) => res?,
        }
    }
    blocker.commit().await?;
    tracker.close();
    tracker.wait().await;
    assert!(!cached().await?.is_memory_retired(e0));
    assert_eq!(
        (aud_n(p).await?, ret_aud(p, e0).await?),
        (before + 1, (false, 200))
    );

    seed_retired(p, e0, h.user_id).await?;
    let app = crate::routes::admin::shared_host_router(base.clone()).with_state(base.clone());
    const ERR: StatusCode = StatusCode::INTERNAL_SERVER_ERROR;

    sqlx::query(sql!("CREATE FUNCTION fail_def() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'def'; END; $$ LANGUAGE plpgsql")).execute(p).await?;
    sqlx::query(sql!("CREATE CONSTRAINT TRIGGER def_guard AFTER UPDATE ON runtime_environment_states DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_def()")).execute(p).await?;
    assert_eq!(put_m(&app, &h.token, e0, unret()).await.0, ERR);
    assert_eq!(ret_aud(p, e0).await?, (true, 500));
    sqlx::query(sql!("DROP TRIGGER def_guard ON runtime_environment_states"))
        .execute(p)
        .await?;

    sqlx::query(sql!("CREATE FUNCTION fail_aud() RETURNS trigger AS $$ BEGIN IF NEW.status_code = 200 THEN RAISE EXCEPTION 'aud'; END IF; RETURN NEW; END; $$ LANGUAGE plpgsql")).execute(p).await?;
    sqlx::query(sql!("CREATE TRIGGER rej_200 BEFORE INSERT ON admin_audit_events FOR EACH ROW EXECUTE FUNCTION fail_aud()")).execute(p).await?;
    let (g0, n0) = (h.generation().await?, aud_n(p).await?);
    assert_eq!(put_m(&app, &h.token, e0, unret()).await.0, ERR);
    let n1 = aud_n(p).await?;
    assert_eq!(
        (h.generation().await?, n1, ret_aud(p, e0).await?),
        (g0, n0 + 1, (true, 500))
    );

    let gate = std::sync::Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
    let g2 = gate.clone();
    let pt = tokio_util::task::TaskTracker::new();
    let mut ps = base;
    ps.task_tracker = pt.clone();
    let mw =
        axum::middleware::from_fn_with_state(ps.clone(), crate::routes::admin::require_admin_auth);
    let handler = move || async move {
        g2.0.notify_one();
        g2.1.notified().await;
        panic!("boom");
    };
    let p_app = Router::new()
        .route("/v1/p", axum::routing::put(handler))
        .layer(mw)
        .with_state(ps);
    {
        let mut fut = std::pin::pin!(call(&p_app, &h.token, Method::PUT, "/v1/p", None));
        tokio::select! { biased; r = &mut fut => panic!("{r:?}"), () = gate.0.notified() => {} }
    }
    gate.1.notify_one();
    pt.close();
    pt.wait().await;
    assert_eq!((aud_n(p).await?, ret_aud(p, e0).await?.1), (n1 + 1, 500));
    Ok(())
}
