//! A `WorkerApiInternal` double whose Wake answers follow a script: the
//! runtime is reported not ready until a chosen attempt, after which Wake
//! succeeds, optionally echoing the requested route identity with the
//! worker's node id. Every Wake is recorded, and a test can make every Wake
//! fail with one status instead.

// Test double: a poisoned lock means a test already panicked.
#![allow(
    clippy::unwrap_used,
    reason = "a test double: a poisoned lock means a test already panicked"
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pplx_space_accounts::NodeId;
use pplx_space_node_api_client::proto::worker_api_internal_server::{
    WorkerApiInternal, WorkerApiInternalServer,
};
use pplx_space_node_api_client::proto::worker_api_server::WorkerApiServer;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::{Server, server::TcpIncoming};

use crate::{SimState, SimWorkerApiService};

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

pub fn test_worker_node_id() -> NodeId {
    pplx_space_k8s_node_id::space_k8s_node_id("node-a", "worker")
}

pub struct SequencedWakeWorker {
    pub wake_attempts: Arc<AtomicUsize>,
    pub succeed_after_attempt: Option<usize>,
    pub echo_route_identity: bool,
    /// Every Wake received, in arrival order.
    pub received: Arc<std::sync::Mutex<Vec<pplx_space_sbx_mgr_client::proto::WakeRequest>>>,
    /// When set, every Wake is answered with this status instead.
    pub rejection: Arc<std::sync::Mutex<Option<tonic::Status>>>,
}

#[tonic::async_trait]
impl WorkerApiInternal for SequencedWakeWorker {
    async fn drain_node(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::DrainNodeRequest>,
    ) -> Result<tonic::Response<pplx_space_sbx_mgr_client::proto::DrainNodeResponse>, tonic::Status>
    {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn preview_drain_node(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn abandon_runtime_upgrade(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::AbandonRuntimeUpgradeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn get_runtime_upgrade(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::GetRuntimeUpgradeResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn adopt_pool_sandbox(
        &self,
        _request: tonic::Request<pplx_space_sbx_mgr_client::proto::AdoptPoolSandboxRequest>,
    ) -> Result<
        tonic::Response<pplx_space_sbx_mgr_client::proto::AdoptPoolSandboxResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not used by this test"))
    }

    async fn wake_sandbox(
        &self,
        request: tonic::Request<pplx_space_sbx_mgr_client::proto::WakeRequest>,
    ) -> Result<tonic::Response<pplx_space_sbx_mgr_client::proto::WakeResponse>, tonic::Status>
    {
        let request = request.into_inner();
        self.received.lock().unwrap().push(request.clone());
        let attempt = self.wake_attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(rejection) = self.rejection.lock().unwrap().clone() {
            return Err(rejection);
        }
        if self
            .succeed_after_attempt
            .is_none_or(|succeed_after| attempt < succeed_after)
        {
            return Err(tonic::Status::failed_precondition(
                pplx_space_rpc_contracts::wake_signals::MISSING_RUNTIME_CONTEXT_MARKER,
            ));
        }
        Ok(tonic::Response::new(
            pplx_space_sbx_mgr_client::proto::WakeResponse {
                sandbox_id: request.sandbox_id,
                transition: pplx_space_sbx_mgr_client::proto::WakeTransition::Noop as i32,
                route_identity: self
                    .echo_route_identity
                    .then(|| {
                        request
                            .start_context
                            .and_then(|context| context.route_identity)
                            .map(|mut identity| {
                                identity.current_node_id = Some(test_worker_node_id().to_string());
                                identity
                            })
                    })
                    .flatten(),
                effective_shape: None,
            },
        ))
    }
}

// `SequencedWakeWorker` is a custom `WorkerApiInternal` double, not the
// simulator's `SimWorkerApiInternalService`, so it keeps its own minimal
// spawn/shutdown scaffolding rather than going through `SimWorkerHarness`.
pub struct SequencedWakeWorkerHandle {
    pub port: u16,
    pub received: Arc<std::sync::Mutex<Vec<pplx_space_sbx_mgr_client::proto::WakeRequest>>>,
    pub rejection: Arc<std::sync::Mutex<Option<tonic::Status>>>,
    pub health_reporter: tonic_health::server::HealthReporter,
    shutdown: CancellationToken,
    task: JoinHandle<()>,
    _dir: tempfile::TempDir,
}

impl Drop for SequencedWakeWorkerHandle {
    fn drop(&mut self) {
        self.shutdown.cancel();
        self.task.abort();
    }
}

pub async fn start_sequenced_wake_worker(
    wake_attempts: Arc<AtomicUsize>,
    succeed_after_attempt: Option<usize>,
    echo_route_identity: bool,
) -> Result<SequencedWakeWorkerHandle, BoxError> {
    start_sequenced_wake_worker_with_capability(
        wake_attempts,
        succeed_after_attempt,
        echo_route_identity,
        true,
    )
    .await
}

pub async fn start_sequenced_wake_worker_with_capability(
    wake_attempts: Arc<AtomicUsize>,
    succeed_after_attempt: Option<usize>,
    echo_route_identity: bool,
    advertise_operation_receipts: bool,
) -> Result<SequencedWakeWorkerHandle, BoxError> {
    let dir = tempfile::tempdir()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let shutdown = CancellationToken::new();
    let server_shutdown = shutdown.clone();
    let sim_state = SimState::new(
        dir.path().join("snapshots"),
        dir.path().join("sandboxes"),
        "node-a".to_string(),
    );
    let worker_service = SimWorkerApiService::new(sim_state);
    let received = Arc::default();
    let rejection = Arc::default();
    let service = SequencedWakeWorker {
        wake_attempts,
        succeed_after_attempt,
        echo_route_identity,
        received: Arc::clone(&received),
        rejection: Arc::clone(&rejection),
    };
    let (health_reporter, health_service) = pplx_space_grpc_server::grpc_health_service();
    health_reporter
        .set_service_status(
            pplx_space_sbx_mgr_client::ACTIVATION_POLICY_HEALTH_SERVICE,
            tonic_health::ServingStatus::Serving,
        )
        .await;
    if advertise_operation_receipts {
        health_reporter
            .set_service_status(
                pplx_space_sbx_mgr_client::OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
                tonic_health::ServingStatus::Serving,
            )
            .await;
    }
    let task = tokio::spawn(async move {
        let result = Server::builder()
            .add_service(health_service)
            .add_service(WorkerApiServer::new(worker_service))
            .add_service(WorkerApiInternalServer::new(service))
            .serve_with_incoming_shutdown(
                TcpIncoming::from(listener).with_nodelay(Some(true)),
                server_shutdown.cancelled_owned(),
            )
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "test worker server exited with error");
        }
    });
    Ok(SequencedWakeWorkerHandle {
        port,
        received,
        rejection,
        health_reporter,
        shutdown,
        task,
        _dir: dir,
    })
}
