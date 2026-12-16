use pplx_space_accounts::OrgId;

use super::*;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_public_operation_test_fixtures::aged;
use pplx_space_test_env::TestResult;

#[test]
fn port_fingerprint_includes_action_and_target() {
    let request = OpenPortExposureRequest {
        protocol: Some(PortExposureProtocol::Tcp),
        visibility: Some(PortExposureVisibility::Public),
    };
    let first = port_action_fingerprint("sbx_1", 8080, &PortAction::Open(request.clone()))
        .expect("fingerprint");
    let second =
        port_action_fingerprint("sbx_1", 8081, &PortAction::Open(request)).expect("fingerprint");
    let third = port_action_fingerprint(
        "sbx_1",
        8080,
        &PortAction::Close(ClosePortExposureRequest {
            protocol: Some(PortExposureProtocol::Tcp),
        }),
    )
    .expect("fingerprint");

    assert_ne!(first, second);
    assert_ne!(first, third);
    validate_port(0).unwrap_err();
    validate_port(8080).unwrap();
}

#[tokio::test]
async fn record_port_response_replaces_expired_idempotency_record() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let org_id = OrgId::new();
    pplx_space_accounts_store::organizations::create_organization(
        &db.pool,
        pplx_space_accounts_store::NewOrganization {
            id: org_id,
            name: format!("Org {org_id}"),
            slug: format!("org-{}", org_id.as_uuid().simple()),
            parent_id: None,
            theme_primary: None,
            theme_secondary: None,
            logo_url: None,
        },
    )
    .await?;
    let key = IdempotencyKey::parse("expired-open-port-key")?;
    let path_template = OperationPathTemplate::new(OPEN_PORT_PATH_TEMPLATE);
    let action = PortAction::Open(OpenPortExposureRequest {
        protocol: Some(PortExposureProtocol::Tcp),
        visibility: Some(PortExposureVisibility::Public),
    });
    let fingerprint = port_action_fingerprint("sbx_expired_port", 8080, &action)
        .expect("port fingerprint should serialize");
    let response = PortExposureResponse {
        exposure: PortExposure {
            port: 8080,
            protocol: PortExposureProtocol::Tcp,
            visibility: PortExposureVisibility::Public,
            desired_state: PortExposureDesiredState::Open,
            apply_state: PortExposureApplyState::Pending,
            last_error: None,
            last_bridge_status: None,
            last_applied_bridge_generation: None,
            last_observed_at: None,
            created_at: "2026-08-27T00:00:00Z".to_string(),
            updated_at: "2026-08-27T00:00:00Z".to_string(),
        },
    };
    // Recorded as the route records a port response, then past its
    // retention, which only time passing ends.
    let recorded_first =
        pplx_space_public_operation_store::idempotency::insert_native_post_reply_if_absent(
            &db.pool,
            Uuid::now_v7(),
            org_id,
            path_template.as_str(),
            key.as_str(),
            fingerprint.as_str(),
            serde_json::to_value(&response)?,
        )
        .await?;
    if !recorded_first {
        return Err("the first response was not recorded".into());
    }
    aged::idempotency_record_expired(&db.pool, org_id, key.as_str()).await?;
    let state = AppState::from_pool(db.pool.clone()).await?;

    let recorded = record_idempotent_port_response(
        &state,
        org_id,
        key.clone(),
        path_template,
        fingerprint.clone(),
        &response,
    )
    .await
    .expect("expired idempotency record should be replaceable");

    assert_eq!(recorded, response);
    let replay = find_idempotent_port_response(&state, org_id, &key, path_template, &fingerprint)
        .await
        .expect("replacement idempotency record should be readable")
        .expect("replacement idempotency record should exist");
    assert_eq!(replay, response);
    Ok(())
}

#[tokio::test]
async fn a_sandbox_that_does_not_answer_in_time_is_unavailable_not_a_server_fault() {
    use axum::response::IntoResponse as _;
    use http_body_util::BodyExt;
    use pplx_space_public_api::{PublicErrorCode, PublicErrorEnvelope};
    use pplx_space_public_api_http::metrics::{ResponseKind, ResponseOrigin};

    for status in [StatusCode::REQUEST_TIMEOUT, StatusCode::GATEWAY_TIMEOUT] {
        let error = controller_error(crate::controllers::ControllerError::new(
            status,
            "sandbox runtime operation timed out",
        ));
        assert_eq!(
            error.classification(),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                ResponseOrigin::Node,
                ResponseKind::Timeout
            ),
            "{status}"
        );
        let response = error.into_response();
        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{status}"
        );
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let envelope: PublicErrorEnvelope = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            envelope.code,
            PublicErrorCode::ServiceUnavailable,
            "{status}"
        );
        assert!(envelope.retryable, "{status}");
    }
}
