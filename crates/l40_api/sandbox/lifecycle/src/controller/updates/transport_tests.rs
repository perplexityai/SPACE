//! Deadline updates across a worker restart. A restart drops the API's pooled
//! connection: the redial then fails before any bytes are sent, or an
//! in-flight request loses its connection after the worker may have applied
//! it. The first is safe to replay; the second must be observed, never resent.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_sbx_mgr_client::proto::{
    AutoLifecycleStatus, SandboxInfo, SandboxLifecycleState, StateResponse,
};
use pplx_space_test_env::TestResult;
use tokio::net::TcpListener;

use axum::http::StatusCode;
use axum::response::IntoResponse;

use super::*;

const GENERATION: i64 = 7;

fn timestamp(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 0 }
}

fn reset_operation() -> AccessIdleOperation {
    AccessIdleOperation::ResetPolicy(
        pplx_space_sbx_mgr_client::auto_lifecycle::policy::policy_to_proto(
            &AutoLifecyclePolicy::default(),
        ),
    )
}

async fn refused_dial_status() -> TestResult<tonic::Status> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    drop(listener);
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))?.connect_lazy();
    let status = tonic_health::pb::health_client::HealthClient::new(channel)
        .check(tonic_health::pb::HealthCheckRequest::default())
        .await
        .expect_err("nothing listens on a released port");
    Ok(status)
}

#[tokio::test]
async fn deadline_send_failures_split_by_whether_the_worker_saw_the_request() -> TestResult {
    let refused = refused_dial_status().await?;
    assert_eq!(
        classify_access_idle_send_failure(&refused),
        AccessIdleSendFailure::Untransmitted,
        "{refused:?}"
    );
    for (label, status) in [
        // Only a local dial error proves non-transmission; the same words
        // decoded from a peer's trailers prove nothing.
        (
            "echoed refusal",
            tonic::Status::unavailable("connection refused"),
        ),
        ("reset", tonic::Status::unknown("transport error")),
        (
            "keepalive",
            tonic::Status::internal("h2 protocol error: http2 error: keep-alive timed out"),
        ),
        (
            "closed",
            tonic::Status::cancelled("operation was canceled: connection closed"),
        ),
    ] {
        assert_eq!(
            classify_access_idle_send_failure(&status),
            AccessIdleSendFailure::Ambiguous,
            "{label}"
        );
    }
    for status in [
        tonic::Status::failed_precondition("access deadline execution changed"),
        tonic::Status::deadline_exceeded("access deadline update expired"),
        tonic::Status::internal("persist access deadline: disk full"),
    ] {
        assert_eq!(
            classify_access_idle_send_failure(&status),
            AccessIdleSendFailure::Rejected,
            "{status:?}"
        );
    }
    Ok(())
}

#[test]
fn unconfirmed_deadline_update_is_a_paced_retryable_unavailable() {
    let response = unconfirmed_access_idle_update().into_response();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response.headers().get(axum::http::header::RETRY_AFTER),
        Some(&axum::http::HeaderValue::from_static("1"))
    );
}

#[test]
fn only_an_observed_extension_floor_proves_an_ambiguous_update() {
    let sandbox_id = SandboxId::new();
    let until = 2_000;
    let extend = AccessIdleOperation::ExtendUntil(timestamp(until));
    let started = |generation, next_auto_event_at: Option<i64>| StateResponse {
        sandboxes: vec![SandboxInfo {
            sandbox_id: sandbox_id.to_string(),
            lifecycle: Some(SandboxLifecycleState::Started as i32),
            execution_generation: generation,
            auto_lifecycle_status: Some(AutoLifecycleStatus {
                next_auto_event_at: next_auto_event_at.map(timestamp),
                ..Default::default()
            }),
            ..Default::default()
        }],
        missing_ids: Vec::new(),
    };
    let observed = |operation: &AccessIdleOperation, response| {
        access_idle_update_observed(sandbox_id, GENERATION, operation, response)
    };

    assert!(observed(&extend, started(Some(GENERATION), Some(until))).unwrap());
    assert!(observed(&extend, started(Some(GENERATION), Some(until + 60))).unwrap());
    assert!(!observed(&extend, started(Some(GENERATION), Some(until - 1))).unwrap());
    assert!(!observed(&extend, started(Some(GENERATION), None)).unwrap());
    // An unidentified execution's deadline cannot be attributed to ours.
    assert!(!observed(&extend, started(None, Some(until))).unwrap());
    // A restarted idle clock is indistinguishable from other activity.
    assert!(!observed(&reset_operation(), started(Some(GENERATION), Some(until))).unwrap());
    assert!(
        !observed(
            &extend,
            StateResponse {
                sandboxes: Vec::new(),
                missing_ids: vec![sandbox_id.to_string()],
            },
        )
        .unwrap()
    );
    let replaced = observed(&extend, started(Some(GENERATION + 1), Some(until)))
        .expect_err("a replacement execution must not satisfy the fence");
    assert_eq!(replaced.status(), StatusCode::PRECONDITION_FAILED);
}
