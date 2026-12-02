use axum::http::StatusCode;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_test_env::TestResult;

use super::{AppState, readyz_response};

#[test]
fn readyz_fails_when_draining() {
    let response = readyz_response(true, true);

    assert_eq!(response, (StatusCode::SERVICE_UNAVAILABLE, "draining"));
}

#[test]
fn readyz_fails_until_reflector_is_ready() {
    let response = readyz_response(false, false);

    assert_eq!(
        response,
        (StatusCode::SERVICE_UNAVAILABLE, "pod reflector warming")
    );
}

#[test]
fn readyz_succeeds_when_reflector_is_ready_and_not_draining() {
    let response = readyz_response(true, false);

    assert_eq!(response, (StatusCode::OK, "ok"));
}

#[tokio::test]
async fn app_state_takes_federated_identity_enabled_from_the_api_feature() -> TestResult {
    let db = pg_test_db().await?;

    let state = AppState::from_pool(db.pool.clone()).await?;

    assert_eq!(
        state.federated_identity.enabled,
        cfg!(feature = "federated-identity")
    );
    Ok(())
}
