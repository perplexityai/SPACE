use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use std::collections::BTreeMap;

use pplx_space_accounts::{ApiKeyId, OrgId, UserId};
use pplx_space_accounts_store::{ApiSurface, CreateApiKey, NewUser, UserRole, api_keys, users};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, TestDbResult, pg_test_db};
use pplx_space_execution_spec::DiskIoLimits;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_public_api::{OperationKind, PublicSandboxId, SandboxOperationResponse};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_sandbox_store::{SandboxCreate, insert_unplaced};
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use crate::{
    e2b::E2bLifecycleConfig, fork_operations::decode_fork_payload,
    public_operations::PublicOperationStore, routes::AppState,
};

const KEY: &str = "native-fork-test-client-key";

async fn app(pool: &PgPool) -> TestDbResult<Router> {
    insert_creatorless_key(pool).await?;
    let state = AppState::from_pool(pool.clone()).await?;
    Ok(Router::new()
        .nest("/v1", crate::routes::public::v1_router(state.clone()))
        .with_state(state))
}

async fn insert_creatorless_key(pool: &PgPool) -> TestDbResult<()> {
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let creator = UserId::new();
    users::create_user(
        pool,
        NewUser {
            id: creator,
            email: format!("native-fork-{creator}@example.com"),
            password_hash: "x".to_string(),
            display_name: "Native Fork Test".to_string(),
            org_id,
            role: UserRole::Member,
        },
    )
    .await?;
    api_keys::create_api_key(
        pool,
        CreateApiKey {
            id: ApiKeyId::from_uuid(Uuid::now_v7()),
            org_id,
            name: "native-fork-test",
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

fn suspending_policy() -> AutoLifecyclePolicy {
    E2bLifecycleConfig {
        timeout_secs: 600,
        auto_pause: true,
        auto_resume: true,
        delete_after_secs: None,
    }
    .policy()
}

fn deleting_policy() -> AutoLifecyclePolicy {
    E2bLifecycleConfig {
        timeout_secs: 600,
        auto_pause: false,
        auto_resume: false,
        delete_after_secs: None,
    }
    .policy()
}

async fn seed_sandbox(
    pool: &PgPool,
    auto_lifecycle: AutoLifecyclePolicy,
) -> TestDbResult<SandboxId> {
    let id = SandboxId::new();
    insert_unplaced(
        pool,
        &SandboxCreate {
            id,
            name: None,
            user_id: UserId::from_uuid(SEED_USER_ID),
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            managed_by: "space",
            template: "seed:latest",
            content_hash: "sha256:seed",
            vcpu: Some(1),
            memory_mib: Some(512),
            disk_mib: Some(1024),
            disk_io_limits: DiskIoLimits::default(),
            env: &BTreeMap::new(),
            metadata: &BTreeMap::new(),
            auto_lifecycle: &auto_lifecycle,
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    let node = pplx_space_accounts::NodeId::new();
    pplx_space_node_registration_store::direct::registry::register_node(
        pool,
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
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        id,
        "started",
        "on_node",
        Some(node),
        true,
        None,
    )
    .await?
    {
        return Err("failed to finalize seeded sandbox".into());
    }
    Ok(id)
}

async fn post_fork(
    app: &Router,
    id: SandboxId,
    key: Option<&str>,
    body: Option<Value>,
) -> TestDbResult<(StatusCode, Value)> {
    let path = format!("/v1/sandboxes/{}:fork", PublicSandboxId::from(id));
    let mut request = Request::builder()
        .method("POST")
        .uri(path)
        .header("authorization", format!("Bearer {KEY}"));
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    let body = match body {
        Some(value) => {
            request = request.header("content-type", "application/json");
            Body::from(serde_json::to_vec(&value)?)
        }
        None => Body::empty(),
    };
    let response = app.clone().oneshot(request.body(body)?).await?;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20).await?;
    let json = serde_json::from_slice(&bytes)?;
    Ok((status, json))
}

#[tokio::test]
async fn native_fork_admits_operation_with_replacement_policy_replays_and_detects_conflict()
-> TestDbResult<()> {
    let db = pg_test_db().await?;
    let app = app(&db.pool).await?;
    let source_id = seed_sandbox(&db.pool, suspending_policy()).await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);

    let replacement_policy_json = json!({
        "version": "v1",
        "egress": {
            "default_action": "deny",
            "allow": [
                { "domain": "allowed.example.com" }
            ]
        }
    });
    let replacement_policy: NetworkPolicyV1 =
        serde_json::from_value(replacement_policy_json.clone())?;

    let (status, first_body) = post_fork(
        &app,
        source_id,
        Some("native-fork-key-1"),
        Some(json!({
            "idle_timeout": "10m",
            "delete_after": "1h",
            "network_policy": replacement_policy_json,
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{first_body}");
    let first: SandboxOperationResponse = serde_json::from_value(first_body)?;
    assert_ne!(first.sandbox_id, PublicSandboxId::from(source_id));
    assert!(first.operation.is_none());

    // Stored payload carries Native defaults (no ECW host domain) and the requested policy.
    let raw_payload = pplx_space_public_operation_store::operations::fork_payload(
        &db.pool,
        org_id,
        first.operation_id,
    )
    .await?
    .expect("fork payload stored");
    let decoded = decode_fork_payload(raw_payload)?;
    assert_eq!(decoded.source_sandbox_id(), source_id);
    assert_eq!(
        PublicSandboxId::from(decoded.target_sandbox_id()),
        first.sandbox_id
    );
    assert_eq!(decoded.ecw_host_domain(), None);
    assert_eq!(decoded.requested_timeout_seconds().get(), 600);
    assert_eq!(decoded.requested_delete_after_seconds(), Some(3600));
    assert_eq!(
        decoded.requested_network_policy(),
        Some(&replacement_policy)
    );

    // Exact idempotent replay returns the same operation_id and child sandbox_id.
    let (status, replay_body) = post_fork(
        &app,
        source_id,
        Some("native-fork-key-1"),
        Some(json!({
            "idle_timeout": "10m",
            "delete_after": "1h",
            "network_policy": replacement_policy_json,
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay_body}");
    let replay: SandboxOperationResponse = serde_json::from_value(replay_body)?;
    assert_eq!(replay.operation_id, first.operation_id);
    assert_eq!(replay.sandbox_id, first.sandbox_id);

    // Same key with a different network policy returns 409 idempotency_conflict.
    let (status, conflict_body) = post_fork(
        &app,
        source_id,
        Some("native-fork-key-1"),
        Some(json!({
            "idle_timeout": "10m",
            "delete_after": "1h",
            "network_policy": {
                "version": "v1",
                "egress": { "default_action": "allow" }
            },
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict_body}");
    assert_eq!(conflict_body["code"], "idempotency_conflict");

    // GET /v1/operations/{operation_id} exposes the queued fork_sandbox operation.
    let store = PublicOperationStore::new(db.pool.clone());
    let op = store
        .fetch_operation(org_id, first.operation_id)
        .await?
        .expect("operation visible in native store");
    assert_eq!(op.kind, OperationKind::ForkSandbox);

    Ok(())
}

#[tokio::test]
async fn native_fork_accepts_empty_body_and_validates_inputs() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let app = app(&db.pool).await?;
    let suspending = seed_sandbox(&db.pool, suspending_policy()).await?;
    let deleting = seed_sandbox(&db.pool, deleting_policy()).await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);

    // Empty body uses defaults and inherits network policy.
    let (status, body) = post_fork(&app, suspending, Some("native-fork-empty"), None).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let accepted: SandboxOperationResponse = serde_json::from_value(body)?;
    let raw_payload = pplx_space_public_operation_store::operations::fork_payload(
        &db.pool,
        org_id,
        accepted.operation_id,
    )
    .await?
    .expect("fork payload stored");
    let decoded = decode_fork_payload(raw_payload)?;
    assert_eq!(decoded.requested_timeout_seconds().get(), 300);
    assert_eq!(decoded.requested_delete_after_seconds(), None);
    assert_eq!(decoded.requested_network_policy(), None);

    // Missing Idempotency-Key is rejected with 400.
    let (status, body) = post_fork(&app, suspending, None, None).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // delete_after <= idle_timeout is rejected with 400.
    let (status, body) = post_fork(
        &app,
        suspending,
        Some("native-fork-bad-window"),
        Some(json!({ "idle_timeout": "10m", "delete_after": "5m" })),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // delete_after on a non-suspending source is rejected with 400.
    let (status, body) = post_fork(
        &app,
        deleting,
        Some("native-fork-non-suspending"),
        Some(json!({ "idle_timeout": "5m", "delete_after": "1h" })),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // Egress forward rules are rejected with 400.
    let (status, body) = post_fork(
        &app,
        suspending,
        Some("native-fork-forward-rule"),
        Some(json!({
            "network_policy": crate::test_support::policy_with_egress_forward_rule()
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    // Missing source sandbox returns 404.
    let (status, body) =
        post_fork(&app, SandboxId::new(), Some("native-fork-missing"), None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn native_fork_replay_and_conflict_survive_source_deletion() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let source_id = seed_sandbox(&db.pool, suspending_policy()).await?;
    let app = app(&db.pool).await?;

    let initial_body = json!({ "idle_timeout": "10m" });
    let (status, admitted) = post_fork(
        &app,
        source_id,
        Some("native-fork-survives-delete"),
        Some(initial_body.clone()),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{admitted}");

    // Delete the source sandbox row before the caller retries.
    sqlx::query("DELETE FROM sandboxes WHERE id = $1")
        .bind(source_id.as_uuid())
        .execute(&db.pool)
        .await?;

    // Exact retry with the same Idempotency-Key still returns 202 with the
    // recorded operation and child sandbox ID.
    let (status, replay) = post_fork(
        &app,
        source_id,
        Some("native-fork-survives-delete"),
        Some(initial_body),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay["operation_id"], admitted["operation_id"]);
    assert_eq!(replay["sandbox_id"], admitted["sandbox_id"]);

    // Same Idempotency-Key with a different body still returns 409 conflict.
    let (status, conflict) = post_fork(
        &app,
        source_id,
        Some("native-fork-survives-delete"),
        Some(json!({ "idle_timeout": "15m" })),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
    assert_eq!(conflict["code"], "idempotency_conflict");

    // A brand-new Idempotency-Key against the deleted source still returns 404.
    let (status, not_found) = post_fork(
        &app,
        source_id,
        Some("native-fork-new-key-after-delete"),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{not_found}");

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn native_fork_replay_passthrough_refuses_new_fork_after_key_expires() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let actor_id = UserId::from_uuid(SEED_USER_ID);
    let own_source = seed_sandbox(&db.pool, suspending_policy()).await?;
    let foreign_source = seed_sandbox(&db.pool, suspending_policy()).await?;
    let state = AppState::from_pool(db.pool.clone()).await?;
    insert_creatorless_key(&db.pool).await?;
    let app = Router::new()
        .nest("/v1", crate::routes::public::v1_router(state.clone()))
        .with_state(state.clone());

    let key = "native-fork-expiring-replay-key";
    let (status, admitted) = post_fork(&app, own_source, Some(key), None).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{admitted}");

    // `owner_scope` lets a missing/out-of-scope source pass through without
    // attaching `AuthorizedSandbox` when the key names one of the caller's
    // existing Native forks.
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("idempotency-key", key.parse()?);
    assert!(
        super::fork_replay_in_owner_scope(&state.pool, org_id, None, &headers)
            .await
            .expect("owner_scope replay probe"),
        "existing fork key passes owner_scope replay check"
    );

    // Expire/delete the idempotency record between `owner_scope` and locked
    // admission in `fork_sandbox`.
    sqlx::query("DELETE FROM public_idempotency_records WHERE org_id = $1")
        .bind(org_id.as_uuid())
        .execute(&db.pool)
        .await?;

    // Without `AuthorizedSandbox`, `fork_sandbox` must NOT fall back to an
    // org-only lookup and create a new fork of `foreign_source`.
    let result = super::fork_sandbox(
        &state,
        org_id,
        actor_id,
        None,
        None,
        pplx_space_tenant::Tenant::Unset,
        &PublicSandboxId::from(foreign_source).to_string(),
        &headers,
        &[],
    )
    .await;
    let err = result.expect_err("expired replay pass-through must not create a new fork");
    assert_eq!(err.classification().0, StatusCode::NOT_FOUND);

    let fork_ops: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM public_operations WHERE org_id = $1 AND kind = 'fork_sandbox'",
    )
    .bind(org_id.as_uuid())
    .fetch_one(&db.pool)
    .await?;
    assert_eq!(fork_ops, 1, "no second fork operation may be created");

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn native_fork_carries_tenant_in_fingerprint_and_payload() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let source_id = seed_sandbox(&db.pool, suspending_policy()).await?;
    let app = app(&db.pool).await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let tenant_a = Uuid::now_v7();
    let tenant_b = Uuid::now_v7();

    let send_with_tenant = |key: &str, tenant: Option<Uuid>| {
        let app = app.clone();
        let key = key.to_owned();
        let path = format!("/v1/sandboxes/{}:fork", PublicSandboxId::from(source_id));
        async move {
            let mut request = Request::builder()
                .method("POST")
                .uri(path)
                .header("authorization", format!("Bearer {KEY}"))
                .header("idempotency-key", key);
            if let Some(tenant) = tenant {
                request = request.header("x-tenant-id", tenant.to_string());
            }
            let response = app.oneshot(request.body(Body::empty())?).await?;
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 1 << 20).await?;
            let json: Value = serde_json::from_slice(&bytes)?;
            TestDbResult::Ok((status, json))
        }
    };

    let (status, body) = send_with_tenant("native-fork-tenant", Some(tenant_a)).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let accepted: SandboxOperationResponse = serde_json::from_value(body)?;

    let raw_payload = pplx_space_public_operation_store::operations::fork_payload(
        &db.pool,
        org_id,
        accepted.operation_id,
    )
    .await?
    .expect("fork payload stored");
    let decoded = decode_fork_payload(raw_payload)?;
    assert_eq!(decoded.tenant_id(), Some(tenant_a));

    // Exact replay with the same tenant succeeds.
    let (status, replay) = send_with_tenant("native-fork-tenant", Some(tenant_a)).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay["operation_id"], accepted.operation_id.to_string());

    // Different tenant or omitted tenant with the same key conflicts.
    let (status, conflict_b) = send_with_tenant("native-fork-tenant", Some(tenant_b)).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict_b}");
    assert_eq!(conflict_b["code"], "idempotency_conflict");

    let (status, conflict_none) = send_with_tenant("native-fork-tenant", None).await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict_none}");
    assert_eq!(conflict_none["code"], "idempotency_conflict");

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn native_fork_enforces_sandbox_quota_and_counts_pending_forks() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let source_id = seed_sandbox(&db.pool, suspending_policy()).await?;
    insert_creatorless_key(&db.pool).await?;
    let mut state = AppState::from_pool(db.pool.clone()).await?;
    // Org limit of 2: the seeded source sandbox plus at most 1 forked child.
    state.native_sandbox_limits =
        crate::native_sandbox_limits::NativeSandboxLimits::for_test(Some(2), None);
    let app = Router::new()
        .nest("/v1", crate::routes::public::v1_router(state.clone()))
        .with_state(state);

    let (status, first) = post_fork(&app, source_id, Some("native-fork-quota-1"), None).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{first}");

    // A second distinct fork sees the live source + queued native fork (= 2)
    // and is refused with 429.
    let (status, refused) = post_fork(&app, source_id, Some("native-fork-quota-2"), None).await?;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{refused}");
    assert_eq!(refused["code"], "quota_exceeded");

    // Exact replay of the first fork at the limit still returns 202.
    let (status, replay) = post_fork(&app, source_id, Some("native-fork-quota-1"), None).await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay["operation_id"], first["operation_id"]);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn native_fork_rejects_non_json_content_type_and_tombstoned_source() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    let source_id = seed_sandbox(&db.pool, suspending_policy()).await?;
    let app = app(&db.pool).await?;
    let path = format!("/v1/sandboxes/{}:fork", PublicSandboxId::from(source_id));

    // Non-empty body with text/plain Content-Type returns 415.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(&path)
                .header("authorization", format!("Bearer {KEY}"))
                .header("idempotency-key", "native-fork-text-plain")
                .header("content-type", "text/plain")
                .body(Body::from(r#"{"idle_timeout":"5m"}"#))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // Non-empty body without Content-Type returns 415.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(&path)
                .header("authorization", format!("Bearer {KEY}"))
                .header("idempotency-key", "native-fork-no-ct")
                .body(Body::from(r#"{"idle_timeout":"5m"}"#))?,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    // Tombstoned (`deleted`) source sandbox returns 404.
    sqlx::query("UPDATE sandboxes SET lifecycle = 'deleted' WHERE id = $1")
        .bind(source_id.as_uuid())
        .execute(&db.pool)
        .await?;
    let (status, body) = post_fork(&app, source_id, Some("native-fork-tombstone"), None).await?;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    Ok(())
}

#[tokio::test]
async fn native_fork_rejects_two_label_wildcard_when_flag_is_off() -> TestDbResult<()> {
    if !pplx_space_test_env::enter_test_process(&[(
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
        None,
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let source_id = seed_sandbox(&db.pool, suspending_policy()).await?;
    let app = app(&db.pool).await?;
    let policy =
        serde_json::to_value(crate::test_support::policy_with_two_label_wildcard_domain())?;

    let (status, body) = post_fork(
        &app,
        source_id,
        Some("native-fork-two-label-off"),
        Some(json!({"network_policy": policy})),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        body["message"],
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_NOT_ENABLED
    );
    Ok(())
}

#[tokio::test]
async fn native_fork_accepts_two_label_wildcard_when_flag_is_on() -> TestDbResult<()> {
    if !pplx_space_test_env::enter_test_process(&[(
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
        Some(std::ffi::OsStr::new("true")),
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let source_id = seed_sandbox(&db.pool, suspending_policy()).await?;
    let app = app(&db.pool).await?;
    let policy = crate::test_support::policy_with_two_label_wildcard_domain();

    let (status, body) = post_fork(
        &app,
        source_id,
        Some("native-fork-two-label-on"),
        Some(json!({"network_policy": serde_json::to_value(&policy)?})),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let accepted: SandboxOperationResponse = serde_json::from_value(body)?;
    let raw_payload = pplx_space_public_operation_store::operations::fork_payload(
        &db.pool,
        OrgId::from_uuid(SEED_ORG_ID),
        accepted.operation_id,
    )
    .await?
    .expect("fork payload stored");
    let decoded = decode_fork_payload(raw_payload)?;
    assert_eq!(decoded.requested_network_policy(), Some(&policy));
    Ok(())
}

#[tokio::test]
async fn native_fork_replays_recorded_two_label_wildcard_when_flag_is_off() -> TestDbResult<()> {
    if !pplx_space_test_env::enter_test_process(&[(
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_ENABLED_ENV,
        None,
    )]) {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let source_id = seed_sandbox(&db.pool, suspending_policy()).await?;
    let app = app(&db.pool).await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let actor_user_id = UserId::from_uuid(SEED_USER_ID);
    let policy = crate::test_support::policy_with_two_label_wildcard_domain();
    let key = pplx_space_public_api::IdempotencyKey::parse("native-fork-two-label-replay")?;
    let fork_request = crate::fork_operations::ForkRequest::from_wire(None, None)
        .expect("default fork request")
        .with_network_policy(Some(policy.clone()));
    let empty_profiles = pplx_space_net_egress_profiles::EgressProfileSelection::default();
    let store = PublicOperationStore::new(pplx_space_postgres_pool::Db::from(db.pool.clone()));
    let admission = crate::fork_operations::begin_native_fork_operation_admission(
        &store,
        org_id,
        source_id,
        &fork_request,
        None,
        &key,
        &empty_profiles,
        None,
    )
    .await?;
    let (created, expected_child_id) = crate::fork_operations::admit_locked_native_fork_operation(
        admission,
        crate::fork_operations::AdmitNativeForkOperation {
            org_id,
            actor_user_id: Some(actor_user_id),
            source_sandbox_id: source_id,
            request: fork_request,
            hard_deadline: std::time::Duration::from_secs(60),
            federated_owner: None,
            federated_service_grant: None,
            idempotency_key: &key,
            egress_profile_additions: &empty_profiles,
            tenant_id: None,
        },
    )
    .await?;
    let recorded_op_id = match created {
        crate::public_operations::CreatePublicOperationResult::Created(op_id) => op_id,
        other => panic!("expected recorded fork operation, got {other:?}"),
    };

    let policy_json = serde_json::to_value(&policy)?;
    let (status, replay_body) = post_fork(
        &app,
        source_id,
        Some("native-fork-two-label-replay"),
        Some(json!({"network_policy": policy_json})),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay_body}");
    let replay: SandboxOperationResponse = serde_json::from_value(replay_body)?;
    assert_eq!(replay.operation_id, recorded_op_id);
    assert_eq!(replay.sandbox_id, PublicSandboxId::from(expected_child_id));

    let (status, conflict_body) = post_fork(
        &app,
        source_id,
        Some("native-fork-two-label-replay"),
        Some(json!({"idle_timeout": "10m", "network_policy": policy_json})),
    )
    .await?;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict_body}");

    let (status, refused_body) = post_fork(
        &app,
        source_id,
        Some("native-fork-two-label-new-key"),
        Some(json!({"network_policy": policy_json})),
    )
    .await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused_body}");
    assert_eq!(
        refused_body["message"],
        crate::controllers::TWO_LABEL_WILDCARD_DOMAIN_NOT_ENABLED
    );
    Ok(())
}
