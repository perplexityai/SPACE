use super::*;
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use std::collections::BTreeMap;

use pplx_space_accounts::{ApiKeyId, NodeId, OrgId, UserId};
use pplx_space_accounts_store::{ApiSurface, CreateApiKey, NewUser, UserRole, api_keys, users};
use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleStage, AutoLifecycleWakeSource,
};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, TestDbResult, pg_test_db};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_node_api_sim::SimWorkerHarness;
use pplx_space_node_model::{NodeManagedBy, NodeRole};
use pplx_space_node_registration_store::direct::registry::{self, RegistryNodeWrite};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_model::{SandboxId, SandboxTransitionTargetState};
use pplx_space_sandbox_store::{
    SandboxCreate,
    action_stamp::{ActionStamp, stamp_action_lifecycle},
    create::finalize_created,
    delete::mark_deleting,
    ingest, insert_unplaced, pod_tracking, quarantine,
};
use pplx_space_state_reconciliation::FACET_NETWORK_POLICY;
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;

const KEY: &str = "timeout-test-client-key";

#[test]
fn deadline_allows_five_seconds_of_skew_and_never_precedes_observation() {
    let observed = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap()
        + time::Duration::milliseconds(123);
    for (timeout, remaining) in [(1, 0), (5, 0), (6, 1), (600, 595), (u32::MAX, u32::MAX - 5)] {
        let deadline = conservative_deadline(observed, timeout).unwrap();
        assert_eq!(
            deadline,
            observed + time::Duration::seconds(i64::from(remaining))
        );
        assert!(deadline >= observed);
    }
}

async fn app(pool: &PgPool) -> TestDbResult<Router> {
    insert_creatorless_key(pool).await?;
    let state = AppState::from_pool(pool.clone()).await?;
    Ok(Router::new()
        .nest("/v1", crate::routes::public::v1_router(state.clone()))
        .with_state(state))
}

/// `id`'s row as the admin debug view reads it.
async fn stored_record(
    pool: &PgPool,
    id: SandboxId,
) -> TestDbResult<pplx_space_sandbox_store::debug_reads::SandboxDebugRecord> {
    Ok(pplx_space_sandbox_store::debug_reads::record(pool, id)
        .await?
        .ok_or("the sandbox is recorded")?)
}

/// `id`'s stored auto-lifecycle policy.
async fn stored_policy(pool: &PgPool, id: SandboxId) -> TestDbResult<AutoLifecyclePolicy> {
    Ok(pplx_space_sandbox_store::auto_lifecycle_policy(pool, id)
        .await?
        .ok_or("the sandbox is recorded")?)
}

async fn send(
    app: &Router,
    method: &str,
    id: SandboxId,
    key: Option<&str>,
    body: Value,
) -> TestDbResult<(StatusCode, Value)> {
    let path = format!(
        "/v1/sandboxes/{}{}",
        pplx_space_public_api::PublicSandboxId::from(id),
        if method == "POST" { ":set_timeout" } else { "" }
    );
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {KEY}"))
        .header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(serde_json::to_vec(&body)?))?)
        .await?;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
    Ok((status, serde_json::from_slice(&bytes)?))
}

/// A Native key for `KEY` with no creator, as a key whose creating user was
/// deleted has: `api_keys.created_by` is `ON DELETE SET NULL`.
async fn insert_creatorless_key(pool: &PgPool) -> TestDbResult<()> {
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let creator = UserId::new();
    users::create_user(
        pool,
        NewUser {
            id: creator,
            email: format!("timeout-test-{creator}@example.com"),
            password_hash: "x".to_string(),
            display_name: "Timeout Test".to_string(),
            org_id,
            role: UserRole::Member,
        },
    )
    .await?;
    api_keys::create_api_key(
        pool,
        CreateApiKey {
            id: ApiKeyId::from_uuid(uuid::Uuid::now_v7()),
            org_id,
            name: "timeout-test",
            key_hash: &crate::auth::hash_token(KEY),
            created_by: creator,
            allowed_surfaces: &[ApiSurface::Native],
        },
    )
    .await?;
    if !users::delete_user(pool, creator).await? {
        return Err("the key's creator is missing".into());
    }
    Ok(())
}

async fn register_node(pool: &PgPool) -> TestDbResult<NodeId> {
    let node = NodeId::new();
    registry::register_node(
        pool,
        node,
        &RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: NodeRole::Worker,
            managed_by: NodeManagedBy::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(node)
}

/// A Kubernetes worker node, as the cluster controller's node sync
/// registers it.
async fn register_kubernetes_node(pool: &PgPool) -> TestDbResult<NodeId> {
    let node = NodeId::new();
    register_k8s_node(
        &mut *pool.acquire().await?,
        K8sNodeRegistration {
            node_id: node,
            name: &format!("node-{node}"),
            uid: &format!("uid-{node}"),
            role: NodeRole::Worker,
            address: Some("127.0.0.1"),
            state: "ready",
            manage_state: false,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    Ok(node)
}

/// `node`'s publication of `id`'s idle deadline, `at` Unix seconds.
async fn publish_idle_deadline(
    pool: &PgPool,
    node: NodeId,
    id: SandboxId,
    at: i64,
) -> TestDbResult<()> {
    let at = OffsetDateTime::from_unix_timestamp(at)?
        .format(&time::format_description::well_known::Rfc3339)?;
    ingest::record_published_idle_deadlines(
        pool,
        node,
        json!([{ "sandbox_id": id, "next_auto_event_at": at }]),
    )
    .await?;
    Ok(())
}

/// A sandbox of `user_id` in `org_id` with `policy`, created and started on
/// `node`, whose node then published an idle deadline 100 seconds ago.
async fn seed_started(
    pool: &PgPool,
    org_id: OrgId,
    user_id: UserId,
    managed_by: &str,
    policy: &AutoLifecyclePolicy,
    node: NodeId,
) -> TestDbResult<SandboxId> {
    let id = SandboxId::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id,
            name: None,
            user_id,
            org_id,
            managed_by,
            template: "seed",
            content_hash: "sha256:seed",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: policy,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    if !finalize_created(pool, id, "started", "on_node", Some(node), true, None).await? {
        return Err(format!("sandbox {id}: the create's finalize was refused").into());
    }
    publish_idle_deadline(
        pool,
        node,
        id,
        OffsetDateTime::now_utc().unix_timestamp() - 100,
    )
    .await?;
    Ok(id)
}

/// A seed-org sandbox with `policy`, started on `node` (a newly registered
/// one when `None`) as [`seed_started`] leaves it, then brought to
/// `lifecycle` by the write production makes for it. A `failed` row is a
/// Kubernetes one, the only substrate whose node publication fails a row.
async fn seed(
    pool: &PgPool,
    lifecycle: &str,
    policy: &AutoLifecyclePolicy,
    node: Option<NodeId>,
) -> TestDbResult<SandboxId> {
    let managed_by = if lifecycle == "failed" {
        "k8s"
    } else {
        "space"
    };
    let node = match node {
        Some(node) => node,
        None if managed_by == "k8s" => register_kubernetes_node(pool).await?,
        None => register_node(pool).await?,
    };
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let user_id = UserId::from_uuid(SEED_USER_ID);
    let id = seed_started(pool, org_id, user_id, managed_by, policy, node).await?;
    let moved = match lifecycle {
        "started" => true,
        "paused" => stamp_action_lifecycle(pool, id, ActionStamp::Pause).await?,
        "stopped" => stamp_action_lifecycle(pool, id, ActionStamp::Stop).await?,
        "suspended" => stamp_action_lifecycle(pool, id, ActionStamp::Suspend).await?,
        "deleting" => {
            mark_deleting(&mut *pool.acquire().await?, id).await?;
            true
        }
        "failed" => {
            ingest::mark_published_failed(
                pool,
                node,
                json!([{ "sandbox_id": id, "published_lifecycle": "failed" }]),
            )
            .await?
                == [(id, "started".to_string())]
        }
        "quarantined" => {
            ingest::mark_published_quarantined(
                pool,
                node,
                json!([{ "sandbox_id": id, "from_lifecycle": "started" }]),
            )
            .await?
                == [id]
        }
        "deleted" => {
            // The census prune reports nothing; read the tombstone back.
            ingest::prune_census_absent_sandboxes(
                &mut *pool.acquire().await?,
                node,
                &[id],
                FACET_NETWORK_POLICY,
            )
            .await?;
            pplx_space_sandbox_store::get(pool, id)
                .await?
                .is_some_and(|stored| stored.lifecycle == "deleted")
        }
        other => return Err(format!("no seed reaches lifecycle {other}").into()),
    };
    if !moved {
        return Err(format!("sandbox {id}: the write to {lifecycle} was refused").into());
    }
    Ok(id)
}

/// A seed-org Kubernetes sandbox with `policy` that reads `started` after
/// its pod's teardown unplaced it: no node, no execution, and the idle
/// deadline its node last published.
async fn seed_unplaced_kubernetes_started(
    pool: &PgPool,
    policy: &AutoLifecyclePolicy,
) -> TestDbResult<SandboxId> {
    let node = register_kubernetes_node(pool).await?;
    let id = seed_started(
        pool,
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
        "k8s",
        policy,
        node,
    )
    .await?;
    if !pod_tracking::unplace_after_pod_teardown(&mut *pool.acquire().await?, id).await? {
        return Err(format!("sandbox {id}: the pod teardown's unplace was refused").into());
    }
    Ok(id)
}

/// A seed-org Kubernetes sandbox with `policy` in `created`: started on its
/// node as [`seed_started`] leaves it, idle deadline included, until the node
/// rolled back its first activation, which unplaces it. Only a Kubernetes
/// activation rollback converges a row to `created`.
async fn seed_rolled_back_created(
    pool: &PgPool,
    policy: &AutoLifecyclePolicy,
) -> TestDbResult<SandboxId> {
    let node = register_kubernetes_node(pool).await?;
    let id = seed_started(
        pool,
        OrgId::from_uuid(SEED_ORG_ID),
        UserId::from_uuid(SEED_USER_ID),
        "k8s",
        policy,
        node,
    )
    .await?;
    if !quarantine::converge_activation_rollback(
        &mut *pool.acquire().await?,
        node,
        id,
        SandboxTransitionTargetState::Created,
        false,
    )
    .await?
    {
        return Err(format!("sandbox {id}: the activation rollback was refused").into());
    }
    Ok(id)
}

#[tokio::test]
async fn timeout_validation_scope_and_policy_matrix() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let app = app(&db.pool).await?;
    let default = crate::e2b::auto_lifecycle_policy(21_600, true, false);
    let id = seed(&db.pool, "suspended", &default, None).await?;
    for timeout in [
        json!(null),
        json!(0),
        json!("0s"),
        json!("1.5s"),
        json!("4294967296s"),
        json!("bad"),
    ] {
        let (status, body) = send(
            &app,
            "POST",
            id,
            Some("invalid"),
            json!({"idle_timeout":timeout}),
        )
        .await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["code"], "invalid_request");
    }
    // The pre-rename field is an alias, so naming both is ambiguous.
    let (status, body) = send(
        &app,
        "POST",
        id,
        Some("renamed"),
        json!({"timeout":"1m","idle_timeout":"1m"}),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["code"], "invalid_request");
    for body in [json!({}), json!({"idle_timeout":"1s"})] {
        let (status, body) = send(&app, "POST", id, None, body).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["code"], "invalid_request");
    }
    let foreign_org = OrgId::from_uuid(uuid::Uuid::from_u128(2));
    let foreign_user = UserId::new();
    users::create_user(
        &db.pool,
        NewUser {
            id: foreign_user,
            email: format!("timeout-foreign-{foreign_user}@example.com"),
            password_hash: "x".to_string(),
            display_name: "Timeout Foreign".to_string(),
            org_id: foreign_org,
            role: UserRole::Member,
        },
    )
    .await?;
    let node = register_node(&db.pool).await?;
    let foreign =
        seed_started(&db.pool, foreign_org, foreign_user, "space", &default, node).await?;
    if !stamp_action_lifecycle(&db.pool, foreign, ActionStamp::Suspend).await? {
        return Err("the foreign sandbox's suspend stamp was refused".into());
    }
    for target in [foreign, SandboxId::new()] {
        let (status, body) = send(
            &app,
            "POST",
            target,
            Some("foreign"),
            json!({"idle_timeout":"1m"}),
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert_eq!(body["code"], "not_found");
    }
    let mut multi = default.clone();
    multi.stages.push(AutoLifecycleStage {
        at: 30_000,
        ..multi.stages[0].clone()
    });
    let mut non_access = default.clone();
    non_access
        .condition_sets
        .values_mut()
        .next()
        .unwrap()
        .activity_source = Some(pplx_space_auto_lifecycle::AutoLifecycleActivitySource::Command);
    // A reset would restart the command-idle clock too, so this stays refused.
    let mut command_stage = default.clone();
    command_stage.condition_sets.insert(
        AutoLifecycleConditionSetId::CommandIdle,
        AutoLifecycleConditionSet::command_idle(),
    );
    command_stage.stages.push(AutoLifecycleStage {
        condition_set: AutoLifecycleConditionSetId::CommandIdle,
        at: 30_000,
        action: AutoLifecycleIdleAction::Delete,
    });
    for (lifecycle, policy, expected) in [
        ("deleting", default.clone(), StatusCode::PRECONDITION_FAILED),
        ("failed", default.clone(), StatusCode::PRECONDITION_FAILED),
        (
            "quarantined",
            default.clone(),
            StatusCode::PRECONDITION_FAILED,
        ),
        ("stopped", default.clone(), StatusCode::PRECONDITION_FAILED),
        ("deleted", default.clone(), StatusCode::PRECONDITION_FAILED),
        (
            "suspended",
            AutoLifecyclePolicy::disabled(),
            StatusCode::PRECONDITION_FAILED,
        ),
        ("suspended", multi, StatusCode::PRECONDITION_FAILED),
        ("suspended", non_access, StatusCode::PRECONDITION_FAILED),
        ("suspended", command_stage, StatusCode::PRECONDITION_FAILED),
    ] {
        let id = seed(&db.pool, lifecycle, &policy, None).await?;
        let (status, body) = send(
            &app,
            "POST",
            id,
            Some("rejected"),
            json!({"idle_timeout":"1m"}),
        )
        .await?;
        assert_eq!(status, expected, "{lifecycle}: {body}");
        assert_eq!(
            body["code"],
            if expected == StatusCode::NOT_FOUND {
                "not_found"
            } else {
                "failed_precondition"
            }
        );
        let stored = stored_policy(&db.pool, id).await?;
        assert_eq!(stored, policy);
    }
    let id = seed(&db.pool, "suspended", &default, None).await?;
    let sandbox = fetch_sandbox(&db.pool, id).await?.unwrap();
    let mut replacement = default.clone();
    replacement.wake.on = vec![AutoLifecycleWakeSource::Command];
    if !pplx_space_sandbox_store::set_auto_lifecycle_policy(&db.pool, id, &replacement).await? {
        return Err("the replacement policy was refused".into());
    }
    let state = AppState::from_pool(db.pool.clone()).await?;
    let error = state
        .sandbox_controller
        .set_access_idle_timeout(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            &sandbox,
            90,
            prost_types::Timestamp {
                seconds: OffsetDateTime::now_utc().unix_timestamp(),
                nanos: 0,
            },
            tokio::time::Instant::now() + NODE_RPC_TIMEOUT,
            Some(&default),
        )
        .await
        .expect_err("a concurrent policy change must not be simplified");
    assert_eq!(error.status(), StatusCode::PRECONDITION_FAILED);
    let stored = stored_policy(&db.pool, id).await?;
    assert_eq!(stored, replacement);
    Ok(())
}

#[tokio::test]
async fn dormant_timeout_persists_without_waking_and_caches_retries() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let app = app(&db.pool).await?;
    for (lifecycle, pause, resume, initial_timeout) in [
        ("paused", true, true, 21_600),
        ("suspended", false, false, 21_600),
        ("created", true, false, 21_600),
        ("started", true, false, 21_600),
        ("suspended", true, true, u64::from(u32::MAX) + 1),
    ] {
        let policy = crate::e2b::access_idle_policy(initial_timeout, pause, resume);
        let id = match lifecycle {
            "started" => seed_unplaced_kubernetes_started(&db.pool, &policy).await?,
            "created" => seed_rolled_back_created(&db.pool, &policy).await?,
            _ => seed(&db.pool, lifecycle, &policy, None).await?,
        };
        let key = id.to_string();
        let (status, first) =
            send(&app, "POST", id, Some(&key), json!({"idle_timeout":"1.5m"})).await?;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(first["idle_timeout"], "90s");
        assert!(first["expires_at"].is_null());
        let (status, public) = send(&app, "GET", id, None, json!(null)).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(public["idle_timeout"], "90s");
        assert_eq!(
            public["idle_action"],
            if pause { "suspend" } else { "delete" }
        );
        let record = stored_record(&db.pool, id).await?;
        let stored_lifecycle = record.lifecycle;
        let stored: AutoLifecyclePolicy = serde_json::from_value(record.auto_lifecycle)?;
        assert_eq!(stored_lifecycle, lifecycle);
        assert_eq!(stored.wake, policy.wake);
        let (_, retry) = send(&app, "POST", id, Some(&key), json!({"idle_timeout":"90s"})).await?;
        assert_eq!(retry, first);
        // Live callers still send the pre-rename field; it is the same request.
        let (_, legacy) = send(&app, "POST", id, Some(&key), json!({"timeout":"90s"})).await?;
        assert_eq!(legacy, first);
        let (status, conflict) =
            send(&app, "POST", id, Some(&key), json!({"idle_timeout":"91s"})).await?;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(conflict["code"], "idempotency_conflict");
    }
    Ok(())
}

#[tokio::test]
async fn timeout_keeps_trailing_delete_stage() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let app = app(&db.pool).await?;
    let policy = crate::e2b::access_idle_policy_with_delete(900, true, true, Some(3_600));
    let id = seed(&db.pool, "suspended", &policy, None).await?;
    let (_, public) = send(&app, "GET", id, None, json!(null)).await?;
    assert_eq!(public["idle_timeout"], "900s");
    assert_eq!(public["idle_action"], "suspend");
    let (status, response) = send(
        &app,
        "POST",
        id,
        Some(&id.to_string()),
        json!({"idle_timeout":"90s"}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{response}");
    let (_, public) = send(&app, "GET", id, None, json!(null)).await?;
    assert_eq!(public["idle_timeout"], "90s");
    assert_eq!(public["idle_action"], "suspend");
    assert_eq!(
        stored_policy(&db.pool, id).await?,
        crate::e2b::access_idle_policy_with_delete(90, true, true, Some(3_600)).normalized()
    );
    Ok(())
}

#[tokio::test]
async fn timeout_keeps_wake_sources_and_condition_settings() -> TestDbResult<()> {
    use AutoLifecycleWakeSource::{Access, Command};
    let db = pg_test_db().await?;
    let app = app(&db.pool).await?;
    let mut wake_on_command = crate::e2b::access_idle_policy(21_600, true, true);
    wake_on_command.wake.on = vec![Access, Command];
    let mut trailing_delete =
        crate::e2b::access_idle_policy_with_delete(900, true, false, Some(3_600));
    trailing_delete.wake.on = vec![Command];
    let mut delete_with_wake = crate::e2b::access_idle_policy(900, false, false);
    delete_with_wake.wake.on = vec![Access];
    for current in [wake_on_command, trailing_delete, delete_with_wake] {
        let id = seed(&db.pool, "suspended", &current, None).await?;
        let (status, response) = send(
            &app,
            "POST",
            id,
            Some(&id.to_string()),
            json!({"idle_timeout":"90s"}),
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{current:?}: {response}");
        let stored = stored_policy(&db.pool, id).await?;
        assert_eq!(stored.wake, current.wake);
        assert_eq!(stored.condition_sets, current.condition_sets);
        let mut expected = current.stages.clone();
        expected[0].at = 90;
        assert_eq!(stored.stages, expected);
    }
    Ok(())
}

#[tokio::test]
async fn running_timeout_restarts_clock_without_using_stale_publication() -> TestDbResult<()> {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let node = NodeId::new();
    let worker = SimWorkerHarness::builder(node.to_string())
        .with_internal_api()
        .start()
        .await?;
    pplx_space_node_registration_store::direct::registry::register_node(
        &db.pool,
        node,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: pplx_space_node_model::NodeManagedBy::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    pplx_space_direct_store::nodes::register(
        &db.pool,
        node,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: worker.endpoint(),
            metadata: &json!({}),
        },
    )
    .await?;
    let app = app(&db.pool).await?;
    for (pause, initial_timeout) in [(false, 300), (true, 90)] {
        let policy = crate::e2b::auto_lifecycle_policy(initial_timeout, pause, pause);
        let id = seed(&db.pool, "started", &policy, Some(node)).await?;
        let route = pplx_space_sandbox_model::SandboxRouteIdentity::try_new(
            id,
            pplx_space_sandbox_model::RouteGeneration::new(7)?,
            node,
            pplx_space_node_model::NodeManagedBy::Space,
            pplx_space_sandbox_model::ExecutionGeneration::new(7)?,
            pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
            None,
        )?;
        pplx_space_direct_store::route_identities::accept_receipt(
            &mut *db.pool.acquire().await?,
            &route,
        )
        .await?
        .then_some(())
        .ok_or("the sandbox's first direct route is accepted")?;
        let key = id.to_string();
        worker.state().ensure_default_running(&key).await?;
        worker
            .state()
            .set_route_identity_provenance(&key, Some(7), Some(7), None)
            .await?;
        let (_, before) = send(&app, "GET", id, None, json!(null)).await?;
        let started = OffsetDateTime::now_utc();
        let (status, response) =
            send(&app, "POST", id, Some(&key), json!({"idle_timeout":"90s"})).await?;
        assert_eq!(status, StatusCode::OK, "{response}");
        assert_ne!(response["expires_at"], before["expires_at"]);
        let expires = OffsetDateTime::parse(
            response["expires_at"].as_str().unwrap(),
            &time::format_description::well_known::Rfc3339,
        )?;
        assert!(expires >= conservative_deadline(started, 90).unwrap());
        let record = worker.state().get(&key).await?;
        use prost::Message;
        let applied = crate::controllers::auto_lifecycle::policy_from_proto(
            &pplx_space_sbx_mgr_client::proto::AutoLifecyclePolicy::decode(
                record.access_idle_policy.as_slice(),
            )?,
        )?;
        assert_eq!(applied.stages[0].at, 90);
        assert_eq!(applied.stages[0].action, policy.stages[0].action);
        assert_eq!(applied.wake, policy.wake);
        let published = OffsetDateTime::now_utc().unix_timestamp() + 90;
        publish_idle_deadline(&db.pool, node, id, published).await?;
        let (_, public) = send(&app, "GET", id, None, json!(null)).await?;
        assert_eq!(public["idle_timeout"], "90s");
        assert_eq!(
            public["idle_action"],
            if pause { "suspend" } else { "delete" }
        );
        assert_ne!(public["expires_at"], before["expires_at"]);
        let public_expires = OffsetDateTime::parse(
            public["expires_at"].as_str().unwrap(),
            &time::format_description::well_known::Rfc3339,
        )?;
        assert_eq!(public_expires.unix_timestamp(), published);
        assert!(expires.unix_timestamp() <= published);
        worker
            .state()
            .apply_access_deadline(&key, Some(published + 1000), None)
            .await?;
        let (status, retry) =
            send(&app, "POST", id, Some(&key), json!({"idle_timeout":"90s"})).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(retry, response);
        assert_eq!(
            worker.state().get(&key).await?.access_extended_until,
            Some(published + 1000)
        );
        assert_eq!(
            applied.wake.on,
            if pause {
                vec![AutoLifecycleWakeSource::Access]
            } else {
                vec![]
            }
        );
    }
    Ok(())
}

/// Each documented error status comes from the layer the contract names: a
/// malformed sandbox id is a 400 rather than a middleware 404, a missing key
/// is a 401, and a node that cannot acknowledge the deadline is a retryable
/// 503.
#[tokio::test]
async fn timeout_answers_documented_errors_from_the_right_layer() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let app = app(&db.pool).await?;
    let raw = |path: &str, authorized: bool| {
        let mut request = Request::builder()
            .method("POST")
            .uri(path)
            .header("content-type", "application/json")
            .header("idempotency-key", "layer");
        if authorized {
            request = request.header("authorization", format!("Bearer {KEY}"));
        }
        request
            .body(Body::from(r#"{"idle_timeout":"1m"}"#))
            .unwrap()
    };
    for path in [
        "/v1/sandboxes/not-a-sandbox:set_timeout",
        "/v1/sandboxes/sbx_00000000-0000-0000-0000-00000000000g:set_timeout",
        "/v1/sandboxes/op_00000000-0000-0000-0000-000000000000:set_timeout",
    ] {
        let response = app.clone().oneshot(raw(path, true)).await?;
        let status = response.status();
        let body: Value =
            serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 1 << 20).await?)?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}: {body}");
        assert_eq!(body["code"], "invalid_request", "{path}");
    }

    let default = crate::e2b::auto_lifecycle_policy(21_600, true, true);
    let id = seed(&db.pool, "suspended", &default, None).await?;
    let path = format!(
        "/v1/sandboxes/{}:set_timeout",
        pplx_space_public_api::PublicSandboxId::from(id)
    );
    let response = app.clone().oneshot(raw(&path, false)).await?;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    // A running sandbox whose node API is unreachable cannot acknowledge the
    // new deadline.
    let node = register_node(&db.pool).await?;
    pplx_space_direct_store::nodes::register(
        &db.pool,
        node,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: None,
            node_api_endpoint: "http://127.0.0.1:1",
            metadata: &json!({}),
        },
    )
    .await?;
    let id = seed(&db.pool, "started", &default, Some(node)).await?;
    let (status, body) = send(
        &app,
        "POST",
        id,
        Some("unreachable"),
        json!({"idle_timeout":"1m"}),
    )
    .await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["retryable"], true, "{body}");
    Ok(())
}
