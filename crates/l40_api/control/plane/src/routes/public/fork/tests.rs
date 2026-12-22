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
