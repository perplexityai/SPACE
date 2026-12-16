use super::*;
use axum::{Router, body::Body, http::Request};
use http_body_util::BodyExt;
use pplx_space_accounts::{OrgId, UserId};
use pplx_space_accounts_store::{NewSession, sessions, users};
use pplx_space_db_test_fixtures::{SEED_USER_ID, TestDbResult, pg_test_db};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

const SECRET_ARN: &str = "arn:aws:secretsmanager:us-west-2:123456789012:secret:example-AbCdEf";
const SESSION: &str = "credential-reference-test-session";

fn registration(key: &str) -> Value {
    json!({"provider": "aws_secrets_manager", "request_id": key, "secret_arn": SECRET_ARN})
}

async fn call(router: &Router, method: &str, uri: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {SESSION}"))
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

#[tokio::test]
async fn registration_keeps_idempotency_org_scope_and_retirement() -> TestDbResult<()> {
    let db = pg_test_db().await?;
    users::set_user_password_hash(
        &db.pool,
        UserId::from_uuid(SEED_USER_ID),
        &crate::auth::hash_password_for_tests(&Uuid::now_v7().to_string()),
    )
    .await?;
    sessions::create_session(
        &db.pool,
        NewSession {
            id: Uuid::now_v7(),
            user_id: UserId::from_uuid(SEED_USER_ID),
            token_hash: &crate::auth::hash_token(SESSION),
            ttl_seconds: 3600,
        },
    )
    .await?;
    let state = AppState::from_pool(db.pool.clone()).await?;
    let router = Router::new()
        .nest("/v1", crate::routes::public::v1_router(state.clone()))
        .with_state(state);

    let path = "/v1/credential-references";
    let (first, replay) = tokio::join!(
        call(&router, "POST", path, registration("register")),
        call(&router, "POST", path, registration("register"))
    );
    assert_eq!(first.0, StatusCode::CREATED, "{first:?}");
    assert_eq!(first, replay);
    let id: Uuid = first.1["credential_reference_id"]
        .as_str()
        .unwrap()
        .parse()?;
    assert_eq!(id.get_version_num(), 7);
    let alias = call(&router, "POST", path, registration("alias")).await;
    assert_eq!(alias.0, StatusCode::CREATED);
    assert_ne!(alias.1, first.1);

    let mut changed = registration("register");
    changed["secret_arn"] = json!(format!("{SECRET_ARN}-changed"));
    assert_eq!(
        call(&router, "POST", path, changed).await.0,
        StatusCode::CONFLICT
    );
    let mut untrusted = registration("untrusted");
    untrusted["provider_instance_id"] = json!("retired-concept");
    assert_eq!(
        call(&router, "POST", path, untrusted).await.0,
        StatusCode::UNPROCESSABLE_ENTITY
    );

    let reference_path = format!("{path}/{id}");
    // The second seeded org registers the same secret for itself.
    let foreign = pplx_space_credential_injection_store::references::create(
        &db.pool,
        OrgId::from_uuid(Uuid::from_u128(2)),
        &pplx_space_credential_injection::validation::ValidatedCredentialReference::aws_secrets_manager(
            SECRET_ARN.to_owned(),
        )?,
    )
    .await?;
    assert_eq!(
        call(&router, "DELETE", &format!("{path}/{foreign}"), Value::Null)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    for _ in 0..2 {
        assert_eq!(
            call(&router, "DELETE", &reference_path, Value::Null)
                .await
                .0,
            StatusCode::NO_CONTENT
        );
    }
    assert_eq!(
        call(&router, "POST", path, registration("register"))
            .await
            .1,
        first.1
    );
    Ok(())
}
