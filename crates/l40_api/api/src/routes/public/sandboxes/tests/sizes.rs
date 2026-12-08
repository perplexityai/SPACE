//! A native create naming a size, through the public route: the recorded
//! request carries the size's shape as ordinary declared resources, exactly as
//! if the caller had sent them, and a create without a size is untouched by the
//! catalog.

use pplx_space_feature_flags::{FeatureFlagClient, SPACE_API_SANDBOX_SIZES_FLAG};
use serde_json::json;

use super::*;

const KEY: &str = "sandbox-size-create-test-key";

fn draft_catalog() -> FeatureFlagClient {
    FeatureFlagClient::fixed_json([(
        SPACE_API_SANDBOX_SIZES_FLAG.key(),
        json!({
            "s": { "vcpu": 2, "memory_mib": 8192 },
            "m": { "vcpu": 4, "memory_mib": 16384 },
            "l": { "vcpu": 8, "memory_mib": 32768 },
            "xl": { "vcpu": 16, "memory_mib": 65536 },
        }),
    )])
}

async fn native_app(pool: &PgPool, feature_flags: FeatureFlagClient) -> TestDbResult<axum::Router> {
    let mut state = AppState::from_pool(pool.clone()).await?;
    state.feature_flags = feature_flags;
    Ok(axum::Router::new()
        .nest("/v1", crate::routes::public::v1_router(state.clone()))
        .with_state(state))
}

async fn post_create(
    app: &axum::Router,
    idempotency_key: &str,
    body: serde_json::Value,
) -> TestDbResult<(StatusCode, serde_json::Value)> {
    let request = axum::http::Request::post("/v1/sandboxes")
        .header("authorization", format!("Bearer {KEY}"))
        .header("content-type", "application/json")
        .header(IDEMPOTENCY_KEY_HEADER, idempotency_key)
        .body(axum::body::Body::from(body.to_string()))?;
    let response = tower::ServiceExt::oneshot(app.clone(), request).await?;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024).await?;
    Ok((status, serde_json::from_slice(&body)?))
}

/// The recorded request of an accepted create.
async fn recorded_request(
    pool: &PgPool,
    (status, body): (StatusCode, serde_json::Value),
) -> TestDbResult<serde_json::Value> {
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let operation_id: OperationId = serde_json::from_value(body["operation_id"].clone())?;
    Ok(create_payload(pool, operation_id).await?["request"].clone())
}

async fn recorded_creates(pool: &PgPool) -> TestDbResult<usize> {
    Ok(operations::list_admin(
        pool,
        operations::AdminOperationFilter {
            org_id: None,
            state: None,
            kind: Some(OperationKind::CreateSandbox),
            target_type: None,
            target_ids: None,
            limit: i64::MAX,
        },
    )
    .await?
    .len())
}

#[tokio::test]
async fn a_named_size_is_recorded_as_the_declared_shape_it_stands_for() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    insert_creatorless_api_key(&db.pool, "sandbox-size-create-test", KEY).await?;
    let app = native_app(&db.pool, draft_catalog()).await?;

    let sized = post_create(
        &app,
        "sized",
        json!({ "template": "seed:latest", "size": "m" }),
    )
    .await?;
    let sized_operation = sized.1["operation_id"].clone();
    let sized = recorded_request(&db.pool, sized).await?;
    let raw = recorded_request(
        &db.pool,
        post_create(
            &app,
            "raw",
            json!({ "template": "seed:latest", "resources": { "vcpu": 4, "memory_mib": 16384 } }),
        )
        .await?,
    )
    .await?;

    assert_eq!(
        sized["resources"],
        json!({ "vcpu": 4, "memory_mib": 16384, "disk_mib": null })
    );
    assert!(sized.get("size").is_none(), "{sized}");
    assert_eq!(sized, raw);

    // A retry is matched on the request the caller sent, so it replays.
    let (status, replay) = post_create(
        &app,
        "sized",
        json!({ "template": "seed:latest", "size": "m" }),
    )
    .await?;
    assert_eq!(status, StatusCode::ACCEPTED, "{replay}");
    assert_eq!(replay["operation_id"], sized_operation);

    // It still replays once the catalog no longer offers the size, while a
    // new create naming it is refused.
    let without_m = FeatureFlagClient::fixed_json([(
        SPACE_API_SANDBOX_SIZES_FLAG.key(),
        json!({ "s": { "vcpu": 2, "memory_mib": 8192 } }),
    )]);
    for (label, flags) in [
        ("cleared catalog", FeatureFlagClient::disabled()),
        ("size removed", without_m),
    ] {
        let app = native_app(&db.pool, flags).await?;
        let body = json!({ "template": "seed:latest", "size": "m" });
        let (status, replay) = post_create(&app, "sized", body.clone()).await?;
        assert_eq!(status, StatusCode::ACCEPTED, "{label}: {replay}");
        assert_eq!(replay["operation_id"], sized_operation, "{label}");
        let (status, refused) = post_create(&app, "new", body).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}: {refused}");
    }
    assert_eq!(recorded_creates(&db.pool).await?, 2);
    Ok(())
}

#[tokio::test]
async fn a_create_naming_a_size_it_cannot_resolve_is_refused_up_front() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    insert_creatorless_api_key(&db.pool, "sandbox-size-refusal-test", KEY).await?;
    const NOT_ENABLED: &str = "size: named sandbox sizes are not enabled";
    const COMBINED: &str =
        "size cannot be combined with resources.vcpu, resources.memory_mib or resources.disk_mib";

    for (label, flags, body, message) in [
        (
            "unknown size",
            draft_catalog(),
            json!({ "template": "seed:latest", "size": "xxl" }),
            "size is not a known sandbox size; known sizes: l, m, s, xl",
        ),
        (
            "size and vcpu",
            draft_catalog(),
            json!({ "template": "seed:latest", "size": "m", "resources": { "vcpu": 4 } }),
            COMBINED,
        ),
        (
            "size and disk",
            draft_catalog(),
            json!({ "template": "seed:latest", "size": "m", "resources": { "disk_mib": 20480 } }),
            COMBINED,
        ),
        (
            "no provider",
            FeatureFlagClient::disabled(),
            json!({ "template": "seed:latest", "size": "m" }),
            NOT_ENABLED,
        ),
        (
            "empty catalog",
            FeatureFlagClient::fixed_json([(SPACE_API_SANDBOX_SIZES_FLAG.key(), json!({}))]),
            json!({ "template": "seed:latest", "size": "m" }),
            NOT_ENABLED,
        ),
    ] {
        let app = native_app(&db.pool, flags).await?;
        let (status, body) = post_create(&app, label, body).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}: {body}");
        assert_eq!(body["code"], "invalid_request", "{label}: {body}");
        assert_eq!(body["message"], message, "{label}");
    }
    assert_eq!(recorded_creates(&db.pool).await?, 0);
    Ok(())
}

#[tokio::test]
async fn a_create_without_a_size_is_recorded_alike_with_or_without_a_catalog() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    insert_creatorless_api_key(&db.pool, "sandbox-size-unsized-test", KEY).await?;
    let body = json!({
        "template": "seed:latest",
        "resources": { "vcpu": 2, "memory_mib": 4096, "disk_mib": 20480 },
    });

    let without = recorded_request(
        &db.pool,
        post_create(
            &native_app(&db.pool, FeatureFlagClient::disabled()).await?,
            "without-catalog",
            body.clone(),
        )
        .await?,
    )
    .await?;
    let with = recorded_request(
        &db.pool,
        post_create(
            &native_app(&db.pool, draft_catalog()).await?,
            "with-catalog",
            body,
        )
        .await?,
    )
    .await?;

    assert_eq!(without, with);
    assert!(with.get("size").is_none(), "{with}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_retry_waits_for_a_same_key_create_in_flight_before_refusing_its_size() -> TestDbResult<()>
{
    let db = pg_test_db_with_max_connections(4).await?;
    let org_id = OrgId::from_uuid(SEED_ORG_ID);
    let key = IdempotencyKey::parse("sized-in-flight").expect("test key parses");
    let request: CreateSandboxRequest =
        serde_json::from_value(json!({ "template": "seed:latest", "size": "m" }))?;
    let (_, fingerprint) =
        super::super::prepare_native_create_request(request.clone()).expect("request is valid");
    let idempotency = CreatePublicOperationIdempotency {
        method: HttpOperationMethod::Post,
        path_template: OperationPathTemplate::new(CREATE_SANDBOX_PATH_TEMPLATE),
        key: &key,
        request_fingerprint: &fingerprint,
    };
    let store = PublicOperationStore::new(pplx_space_postgres_pool::Db::from(db.pool.clone()));
    // The first attempt holds the key until it records its create.
    let first = store
        .begin_operation_admission(org_id, ApiProduct::Native, &idempotency)
        .await?;

    let pool_db = pplx_space_postgres_pool::Db::from(db.pool.clone());
    let no_sizes = crate::sandbox_sizes::SandboxSizeCatalog::default();
    let retry = create_native_sandbox_operation(
        &pool_db,
        org_id,
        UserId::new(),
        &key,
        request,
        &no_sizes,
        None,
        None,
        None,
        None,
    );
    let first_commits = async {
        wait_for_advisory_lock_waiter(&db.pool).await?;
        let sandbox_id = PublicSandboxId::new().to_string();
        let created = first
            .create_or_roll_back(CreatePublicOperation {
                org_id,
                actor_user_id: None,
                api_product: ApiProduct::Native,
                kind: OperationKind::CreateSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&sandbox_id),
                payload_json: json!({}),
                idempotency: Some(idempotency),
                traceparent: None,
            })
            .await?;
        match created {
            CreatePublicOperationResult::Created(operation_id) => TestDbResult::Ok(operation_id),
            other => Err(format!("the first attempt records its create: {other:?}").into()),
        }
    };
    let (retry, first) = tokio::join!(retry, first_commits);
    let retry = retry.expect("the retry replays the create recorded meanwhile");
    assert_eq!(retry.operation_id, first?);
    Ok(())
}
