use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use sqlx::PgPool;

use std::{
    convert::Infallible,
    future::{Ready, ready},
    net::SocketAddr,
    task::{Context as TaskContext, Poll},
};

use super::*;
use axum::body::Bytes;
use http_body_util::Full;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_node_model::NodeDrainMode;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

use pplx_space_test_env::TestResult;

struct FakeReconnectNodeApi {
    addr: SocketAddr,
    task: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Drop for FakeReconnectNodeApi {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone)]
struct FakeReconnectNodeApiService;

impl tower::Service<axum::http::Request<tonic::body::Body>> for FakeReconnectNodeApiService {
    type Response = axum::http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: axum::http::Request<tonic::body::Body>) -> Self::Future {
        let mut response =
            axum::http::Response::new(tonic::body::Body::new(Full::new(Bytes::new())));
        response
            .headers_mut()
            .insert("grpc-status", "12".parse().unwrap());
        ready(Ok(response))
    }
}

impl tonic::server::NamedService for FakeReconnectNodeApiService {
    const NAME: &'static str = "space.node.api.v1.WorkerApi";
}

async fn start_fake_reconnect_node_api() -> TestResult<FakeReconnectNodeApi> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(FakeReconnectNodeApiService)
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
    });

    Ok(FakeReconnectNodeApi { addr, task })
}

async fn insert_direct_sandbox_on_node(
    pool: &PgPool,
    node_api_addr: SocketAddr,
    drain_phase: Option<&'static str>,
) -> TestResult<Sandbox> {
    let node_id = NodeId::new();
    let sandbox_id = SandboxId::new();

    // A drain phase implies `drain_mode = 'forced'` here: the access-path gate
    // this fixture exists to exercise only fires for a forced drain, because a
    // gentle one has no evacuation pipeline for the caller to race and is
    // supposed to keep serving traffic. A NULL mode resolves to gentle
    // (`NodeDrainMode::from_column_str`), which would leave the gate open.
    let drain_mode = drain_phase.map(|_| NodeDrainMode::Forced);
    pplx_space_node_registration_store::direct::registry::register_node(
        pool,
        node_id,
        &pplx_space_node_registration_store::direct::registry::RegistryNodeWrite {
            address: Some("127.0.0.1"),
            role: pplx_space_node_model::NodeRole::Worker,
            managed_by: pplx_space_node_model::NodeManagedBy::Space,
            state: Some("registered"),
            stamp_heartbeat: false,
        },
    )
    .await?;
    if drain_phase.is_some()
        && !pplx_space_node_registration_store::drain_write::update_drain_columns(
            pool,
            node_id,
            pplx_space_node_registration_store::drain_write::DrainColumnsUpdate {
                phase: drain_phase,
                set_started_at: false,
                clear_started_at: false,
                terminate_decrement_capacity: None,
                drain_mode,
            },
        )
        .await?
    {
        return Err(format!("node {node_id} has no row to drain").into());
    }
    pplx_space_direct_store::nodes::register(
        pool,
        node_id,
        &pplx_space_direct_store::nodes::NodeDirectWrite {
            name: Some("reconnect test node"),
            node_api_endpoint: &node_api_addr.to_string(),
            metadata: &serde_json::json!({}),
        },
    )
    .await?;
    // Adopted from a warm pool on the node, then woken.
    pplx_space_sandbox_store::insert_pooled(
        &mut *pool.acquire().await?,
        &pplx_space_sandbox_store::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: pplx_space_accounts::UserId::from_uuid(
                pplx_space_db_test_fixtures::SEED_USER_ID,
            ),
            org_id: pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            managed_by: "space",
            template: "seed",
            content_hash: "fake-content-hash",
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: pplx_space_execution_spec::DiskIoLimits::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &pplx_space_sandbox_store::SandboxMetadata::new(),
            auto_lifecycle: &pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        Some(node_id),
    )
    .await?;
    if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
        pool,
        sandbox_id,
        pplx_space_sandbox_store::action_stamp::ActionStamp::Resume,
    )
    .await?
    {
        return Err("the paused row takes the resume stamp".into());
    }

    fetch_sandbox(pool, sandbox_id)
        .await?
        .ok_or_else(|| "inserted sandbox was not found".into())
}

#[tokio::test]
async fn process_stream_open_timeout_error_is_request_timeout_without_retry_marker() {
    let elapsed = tokio::time::timeout(Duration::ZERO, std::future::pending::<()>())
        .await
        .expect_err("pending future times out");
    let err = process_stream_open_timeout_error(
        "Process.Start",
        SandboxId::from_uuid(Uuid::nil()),
        Duration::from_secs(8),
        elapsed,
    );

    assert_eq!(err.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(err.retry_after(), None);
}

#[tokio::test]
async fn runtime_operation_timeout_error_is_request_timeout_without_retry_marker() {
    let elapsed = tokio::time::timeout(Duration::ZERO, std::future::pending::<()>())
        .await
        .expect_err("pending future times out");
    let err = runtime_operation_timeout_error(
        "spaced_stat",
        SandboxId::from_uuid(Uuid::nil()),
        Duration::from_secs(10),
        elapsed,
    );

    assert_eq!(err.status(), StatusCode::REQUEST_TIMEOUT);
    assert_eq!(err.retry_after(), None);
    assert!(err.to_string().contains("spaced_stat"));
}

#[test]
fn stream_open_retry_accepts_node_api_drain_status() {
    let status = tonic::Status::unavailable(pplx_space_node_api_client::NODE_API_DRAINING_MESSAGE);

    let retry = should_retry_node_api_stream_open(&status);

    assert!(retry);
}

#[test]
fn stream_open_retry_accepts_shutdown_transport_status() {
    let status = tonic::Status::unknown("transport error");

    let retry = should_retry_node_api_stream_open(&status);

    assert!(retry);
}

#[test]
fn stream_open_retry_accepts_unavailable_transport_close_status() {
    let status = tonic::Status::unavailable("connection reset");

    let retry = should_retry_node_api_stream_open(&status);

    assert!(retry);
}

#[test]
fn stream_open_retry_accepts_internal_transport_close_status() {
    let status = tonic::Status::internal("transport is closing");

    let retry = should_retry_node_api_stream_open(&status);

    assert!(retry);
}

#[test]
fn stream_open_retry_rejects_plain_unavailable_status() {
    let status = tonic::Status::unavailable("backend overloaded");

    let retry = should_retry_node_api_stream_open(&status);

    assert!(!retry);
}

#[test]
fn stream_open_retry_rejects_plain_unknown_status() {
    let status = tonic::Status::unknown("application returned an unknown error");

    let retry = should_retry_node_api_stream_open(&status);

    assert!(!retry);
}

#[test]
fn stream_open_retry_rejects_application_status() {
    let status = tonic::Status::failed_precondition("sandbox not command-ready");

    let retry = should_retry_node_api_stream_open(&status);

    assert!(!retry);
}

#[tokio::test]
async fn reconnect_node_api_is_blocked_by_access_drain_gate() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db().await?;
    let node_api = start_fake_reconnect_node_api().await?;
    let sandbox = insert_direct_sandbox_on_node(&db.pool, node_api.addr, Some("draining")).await?;
    // Direct is only a placeholder here: this test never reaches the substrate.
    let substrate = Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
    );
    let node_api_addr = node_api.addr.to_string();
    let endpoint = crate::controllers::substrate::node_api_endpoint(
        &node_api_addr,
        std::time::Duration::from_secs(3),
        crate::controllers::substrate::NODE_RPC_TIMEOUT,
    )?;
    let client = crate::controllers::substrate::connect_worker(endpoint).await?;
    let mut spaced_client = SpacedSandboxClient {
        client,
        substrate,
        db: Db::from(db.pool.clone()),
        sandbox,
        space_api_route_token: None,
        route_ed25519_authority: None,
        metric_identity: SandboxApiMetricIdentity::ecw("test"),
        activity: Some(ExecutionActivityKind::Access),
        cluster_admission: None,
    };

    let err = spaced_client
        .reconnect_node_api()
        .await
        .expect_err("reconnect must preserve the access-path drain gate");

    assert_eq!(err.status(), StatusCode::CONFLICT);
    assert!(
        err.to_string().contains("draining"),
        "expected drain conflict, got {err}"
    );
    Ok(())
}

#[test]
fn a_kept_connection_is_retired_after_a_timeout_or_transport_close_only() {
    // A timeout is how a peer lost without closing the socket looks, so the
    // next caller dials and finds out; application errors keep the channel.
    for status in [
        tonic::Status::deadline_exceeded("deadline exceeded"),
        tonic::Status::cancelled("Timeout expired"),
        tonic::Status::unavailable(pplx_space_node_api_client::NODE_API_DRAINING_MESSAGE),
        tonic::Status::unavailable("connection reset"),
    ] {
        assert!(should_retire_kept_connection(&status), "{status:?}");
    }
    for status in [
        tonic::Status::not_found("no such file"),
        tonic::Status::unavailable("backend overloaded"),
        tonic::Status::permission_denied("denied"),
    ] {
        assert!(!should_retire_kept_connection(&status), "{status:?}");
    }
}

/// A runtime grant whose request names an activity admits the wake that
/// activity implies, once; a grant that names no activity (`wait_ready`)
/// admits nothing. The sandbox is suspended, so each grant reaches for a
/// runtime it does not have.
#[tokio::test]
async fn a_runtime_grant_to_a_suspended_sandbox_admits_the_wake_its_activity_implies() -> TestResult
{
    use crate::controllers::sandbox::lifecycle::user_admission::{
        UserLifecycleRequest, recorded::admitted,
    };
    let db = pg_test_db().await?;
    let controller = SandboxController::new(Substrate::from_direct(
        crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone()),
    ));
    for (port, (activity, expected)) in (1..).zip([
        (None, vec![]),
        (
            Some(ExecutionActivityKind::Access),
            vec![UserLifecycleRequest::Action(
                super::super::lifecycle::SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
            )],
        ),
        (
            Some(ExecutionActivityKind::Command),
            vec![UserLifecycleRequest::Action(
                super::super::lifecycle::SandboxAction::ImplicitWake(
                    ExecutionActivityKind::Command,
                ),
            )],
        ),
    ]) {
        // Each node needs an endpoint of its own; nothing listens on these.
        let node_api = std::net::SocketAddr::from(([127, 0, 0, 1], port));
        let sandbox = insert_direct_sandbox_on_node(&db.pool, node_api, None).await?;
        if !pplx_space_sandbox_store::action_stamp::stamp_action_lifecycle(
            &db.pool,
            sandbox.id,
            pplx_space_sandbox_store::action_stamp::ActionStamp::Suspend,
        )
        .await?
        {
            return Err("the started row takes the suspend stamp".into());
        }
        let sandbox = fetch_sandbox(&db.pool, sandbox.id)
            .await?
            .ok_or("suspended sandbox")?;

        let granted = controller
            .spaced_runtime_grant(
                &Db::from(db.pool.clone()),
                &sandbox,
                SandboxApiMetricIdentity::native("test"),
                activity,
            )
            .await;

        assert!(
            granted.is_err(),
            "{activity:?}: a suspended sandbox has no runtime"
        );
        assert_eq!(admitted(sandbox.id), expected, "{activity:?}");
    }
    Ok(())
}
/// The control fallback passes every admission refusal through, matched on
/// its marker rather than its status, and still falls back for a plain
/// unreachable-runtime error.
#[test]
fn the_control_fallback_passes_admission_refusals_through() {
    use crate::controllers::substrate::ActivationRejectionKind;
    for kind in [
        ActivationRejectionKind::RateLimited,
        ActivationRejectionKind::EmptyCluster,
        ActivationRejectionKind::NoFreeSlot,
        ActivationRejectionKind::UnscheduledPodBacklog,
        ActivationRejectionKind::LiveCap,
    ] {
        match kind {
            ActivationRejectionKind::RateLimited
            | ActivationRejectionKind::EmptyCluster
            | ActivationRejectionKind::NoFreeSlot
            | ActivationRejectionKind::UnscheduledPodBacklog
            | ActivationRejectionKind::LiveCap => {}
        }
        let refusal = kind.controller_error("refused".to_string(), None);
        assert_eq!(refusal.activation_rejection(), Some(kind));
        assert!(control_fallback_passes_through(&refusal), "{kind:?}");
    }
    let no_free_slot = ActivationRejectionKind::NoFreeSlot.controller_error(
        "refused".to_string(),
        Some(std::time::Duration::from_secs(2)),
    );
    assert_eq!(no_free_slot.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(control_fallback_passes_through(&no_free_slot));

    let unreachable =
        ControllerError::service_unavailable("sandbox runtime is not currently reachable");
    assert!(!control_fallback_passes_through(&unreachable));
    assert!(control_fallback_passes_through(
        &ControllerError::rate_limited("a 429 from elsewhere")
    ));
}
