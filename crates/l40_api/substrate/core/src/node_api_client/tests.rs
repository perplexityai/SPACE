use std::error::Error as _;

use axum::http::StatusCode;
use pplx_space_common_grpc::internal_transport::TransportError;

use super::*;

/// The node-api clients' own errors answer with the status, message and
/// transport source the substrate's errors carried before the clients moved
/// to `pplx-space-node-api-client`.
#[test]
fn node_api_client_errors_answer_as_the_substrate_errors_did() {
    let unavailable = ControllerError::from(NodeApiCallError::Unavailable(
        "node-api not reachable: connection refused".to_owned(),
    ));
    assert_eq!(unavailable.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        unavailable.to_string(),
        "node-api not reachable: connection refused"
    );
    assert!(unavailable.source().is_none());

    let transport = ControllerError::from(NodeApiCallError::Transport(TransportError::Scheme));
    assert_eq!(transport.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(transport.to_string(), TransportError::Scheme.to_string());
    // `ControllerError` keeps its transport source behind an `Arc`.
    assert!(matches!(
        transport
            .source()
            .and_then(|source| source.downcast_ref::<std::sync::Arc<TransportError>>())
            .map(|source| &**source),
        Some(TransportError::Scheme)
    ));

    // A space makes the address an invalid URI whatever the default scheme.
    let addr = "http://worker 1:9800";
    let invalid = || {
        node_api_endpoint(addr, Duration::from_secs(3), NODE_RPC_TIMEOUT)
            .expect_err("an address with a space is not a URI")
    };
    let parse_error =
        Endpoint::from_shared(addr.to_owned()).expect_err("an address with a space is not a URI");
    let message = format!("invalid node-api endpoint '{addr}': {parse_error}");
    assert!(matches!(
        SubstrateError::from(invalid()),
        SubstrateError::Failed { message: failed } if failed == message
    ));
    let controller = ControllerError::from(invalid());
    assert_eq!(controller.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(controller.to_string(), message);
    assert!(matches!(
        DurableSnapshotError::from(invalid()),
        DurableSnapshotError::Substrate(SubstrateError::Failed { message: failed })
            if failed == message
    ));
}
