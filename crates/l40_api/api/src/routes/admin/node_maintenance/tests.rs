use pplx_space_accounts::NodeId;

use super::*;
use pplx_space_accounts_store::UserRole;
use pplx_space_db_test_fixtures::try_pg_test_db;

use pplx_space_test_env::TestResult;

mod substrate_scope;

/// The managing organization's administrator with the lowest id.
async fn managing_org_admin(pool: &sqlx::PgPool) -> TestResult<crate::models::User> {
    let org_id = pplx_space_accounts_store::clusters::cluster_managing_org_id(pool).await?;
    pplx_space_accounts_store::users::list_organization_users(pool, org_id)
        .await?
        .into_iter()
        .filter(|user| user.role == UserRole::OrganizationAdmin)
        .min_by_key(|user| user.id.as_uuid())
        .ok_or_else(|| "the managing organization has no administrator".into())
}

/// The node registry routes are open only where the running substrate keeps
/// its nodes in the admin registry. Deleting a node that does not exist
/// reaches the registry lookup on Direct and is refused before it on
/// Kubernetes.
#[tokio::test(flavor = "current_thread")]
async fn node_registry_delete_follows_the_running_substrate() -> TestResult {
    // `AppState::from_pool` chooses its substrate from the process
    // environment. Keep it Direct whatever the host sets, so construction
    // never reaches a real cluster before the Kubernetes fixture is swapped in.
    if !pplx_space_test_env::enter_test_process(&[(
        "SPACE_K8S_CONTROL_PLANE",
        Some(std::ffi::OsStr::new("false")),
    )]) {
        return Ok(());
    }
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let actor = managing_org_admin(&db.pool).await?;
    let direct = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
    assert_eq!(direct.sandbox_controller.managed_by(), "space");

    #[cfg_attr(
        not(feature = "kubernetes"),
        allow(unused_mut, reason = "only a `kubernetes` build changes the binding")
    )]
    let mut cases = vec![(direct, StatusCode::NOT_FOUND, "Node not found")];
    #[cfg(feature = "kubernetes")]
    {
        let mut kubernetes = crate::routes::test_app_state_from_pool(db.pool.clone()).await?;
        kubernetes.sandbox_controller = crate::controllers::sandbox::SandboxController::new(
            crate::controllers::substrate::Substrate::from_kubernetes(
                crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
                    db.pool.clone(),
                ),
            ),
        );
        cases.push((
            kubernetes,
            StatusCode::NOT_IMPLEMENTED,
            "direct node registry is only available for the direct/self-managed substrate",
        ));
    }

    for (state, expected_status, expected_error) in cases {
        let substrate = state.sandbox_controller.managed_by();
        let response = delete_node(
            State(state.clone()),
            Extension(AuthUser(actor.clone())),
            Path(NodeId::new()),
        )
        .await
        .into_response();
        assert_eq!(response.status(), expected_status, "{substrate} substrate");
        let body: serde_json::Value =
            serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 100_000).await?)?;
        assert_eq!(body["error"], expected_error, "{substrate} substrate");
    }
    Ok(())
}

/// A node-api RPC failure answers 400, 404 or 409 where the code has that
/// meaning, 501 for an RPC the node doesn't implement, 500 for a definite
/// failure on the node or one whose outcome is unknown (`Unavailable`,
/// `DeadlineExceeded`, `Cancelled`, `ResourceExhausted`), so no retry is
/// advertised when the audit write fails, and 503 for a refusal before the
/// node acted (`Aborted`), with the error in the body. Never a 502 or 504: an
/// edge proxy in front of the console may replace those with its own page,
/// and the console then can't show the error.
#[test]
fn node_rpc_error_maps_every_code_and_never_answers_502_or_504() {
    use tonic::Code;

    let cases = [
        (Code::Ok, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::Cancelled, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::Unknown, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::InvalidArgument, StatusCode::BAD_REQUEST),
        (Code::DeadlineExceeded, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::NotFound, StatusCode::NOT_FOUND),
        (Code::AlreadyExists, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::PermissionDenied, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::ResourceExhausted, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::FailedPrecondition, StatusCode::CONFLICT),
        (Code::Aborted, StatusCode::SERVICE_UNAVAILABLE),
        (Code::OutOfRange, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::Unimplemented, StatusCode::NOT_IMPLEMENTED),
        (Code::Internal, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::Unavailable, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::DataLoss, StatusCode::INTERNAL_SERVER_ERROR),
        (Code::Unauthenticated, StatusCode::INTERNAL_SERVER_ERROR),
    ];
    for (code, expected) in cases {
        let (status, Json(body)) =
            node_rpc_error("PullTemplate", tonic::Status::new(code, "synthetic"));
        assert!(
            status != StatusCode::BAD_GATEWAY && status != StatusCode::GATEWAY_TIMEOUT,
            "{code:?} answered {status}"
        );
        assert_eq!(status, expected, "{code:?}");
        let error = body["error"].as_str().unwrap_or_default();
        assert!(
            error.starts_with("PullTemplate failed: ") && error.contains("synthetic"),
            "{code:?}: {body}"
        );
    }
}

/// The API's own internal transport setup failing before it dials the node is
/// a 500: here an `https://` endpoint with no trusted CA configured, which is
/// this process's configuration, not anything the node answered.
#[tokio::test(flavor = "current_thread")]
async fn verify_node_endpoint_answers_500_when_the_api_cannot_set_up_tls() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[
        (
            pplx_space_common_grpc::internal_transport::INSECURE_DEV_ENV,
            None,
        ),
        (pplx_space_common_grpc::internal_transport::CA_ENV, None),
    ]) {
        return Ok(());
    }
    let Err((status, Json(body))) =
        verify_node_endpoint("https://127.0.0.1:1", NodeRole::Worker).await
    else {
        return Err("a TLS endpoint with no CA configured verified".into());
    };
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    Ok(())
}

/// An endpoint whose scheme the internal transport refuses is the caller's
/// error, a 400: `http://` while plaintext internal RPC is off, and a scheme
/// that is neither `http` nor `https`. Decided by the error's variant.
#[tokio::test(flavor = "current_thread")]
async fn verify_node_endpoint_answers_400_for_a_refused_scheme() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        pplx_space_common_grpc::internal_transport::INSECURE_DEV_ENV,
        None,
    )]) {
        return Ok(());
    }
    for endpoint in ["http://127.0.0.1:1", "ftp://127.0.0.1:1"] {
        let Err((status, Json(body))) = verify_node_endpoint(endpoint, NodeRole::Worker).await
        else {
            return Err(format!("{endpoint} verified").into());
        };
        assert_eq!(status, StatusCode::BAD_REQUEST, "{endpoint}: {body}");
    }
    Ok(())
}

/// A node-api endpoint that refuses the connection is a 503, not a 502.
#[tokio::test(flavor = "current_thread")]
async fn verify_node_endpoint_answers_503_when_the_node_is_unreachable() -> TestResult {
    if !pplx_space_test_env::enter_test_process(&[(
        pplx_space_common_grpc::internal_transport::INSECURE_DEV_ENV,
        Some(std::ffi::OsStr::new("true")),
    )]) {
        return Ok(());
    }
    // A loopback port this test holds bound but never listens on, so the
    // connect is refused on any host. Held until the probe returns: dropped
    // earlier, another process could take the port and answer.
    let closed = tokio::net::TcpSocket::new_v4()?;
    closed.bind(std::net::SocketAddr::from(([127, 0, 0, 1], 0)))?;
    let endpoint = format!("http://{}", closed.local_addr()?);
    let Err((status, Json(body))) = verify_node_endpoint(&endpoint, NodeRole::Worker).await else {
        return Err("a closed port verified".into());
    };
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|error| error.starts_with("node-api endpoint is not reachable")),
        "{body}"
    );
    Ok(())
}
