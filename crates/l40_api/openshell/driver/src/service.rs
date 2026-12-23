//! gRPC `ComputeDriver` service skeleton for SPACE.
//! Only capability negotiation, empty inventory and sandbox watches are supported.

use std::pin::Pin;
use std::sync::Arc;

use futures_util::StreamExt;
use pplx_space_openshell_protocol::openshell::compute::v1::{
    AuthenticateSandboxRequest, AuthenticateSandboxResponse, CreateSandboxRequest,
    CreateSandboxResponse, DeleteSandboxRequest, DeleteSandboxResponse, DeleteWorkspaceRequest,
    DeleteWorkspaceResponse, EnsureWorkspaceRequest, EnsureWorkspaceResponse,
    GetCapabilitiesRequest, GetCapabilitiesResponse, GetSandboxRequest, GetSandboxResponse,
    ListSandboxesRequest, ListSandboxesResponse, StartSandboxRequest, StartSandboxResponse,
    StopSandboxRequest, StopSandboxResponse, SuspendSandboxRequest, SuspendSandboxResponse,
    ValidateSandboxCreateRequest, ValidateSandboxCreateResponse, WatchSandboxesEvent,
    WatchSandboxesRequest, compute_driver_server::ComputeDriver,
};
use tokio::sync::broadcast;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::{Stream, wrappers::BroadcastStream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use crate::capabilities::{build_capabilities_response, validate_gateway_metadata};
use crate::config::DriverConfig;

/// SPACE external compute driver service skeleton.
///
/// Implements the `GetCapabilities` handshake and startup inventory/watch RPCs
/// required for an unmodified upstream OpenShell Gateway to register the
/// driver. Workspace, sandbox lifecycle and policy validation RPCs fail closed with
/// `UNIMPLEMENTED` until subsequent driver milestones land.
#[derive(Debug, Clone)]
pub struct SpaceComputeDriver {
    config: Arc<DriverConfig>,
    events: broadcast::Sender<WatchSandboxesEvent>,
    shutdown_token: CancellationToken,
}

impl SpaceComputeDriver {
    /// Creates a new [`SpaceComputeDriver`] from a validated [`DriverConfig`].
    #[must_use]
    pub fn new(config: DriverConfig, shutdown_token: CancellationToken) -> Self {
        let (events, _) = broadcast::channel(64);
        Self {
            config: Arc::new(config),
            events,
            shutdown_token,
        }
    }

    /// Returns the active driver configuration.
    #[must_use]
    pub fn config(&self) -> &DriverConfig {
        &self.config
    }
}

#[tonic::async_trait]
impl ComputeDriver for SpaceComputeDriver {
    type WatchSandboxesStream =
        Pin<Box<dyn Stream<Item = Result<WatchSandboxesEvent, Status>> + Send + 'static>>;

    async fn get_capabilities(
        &self,
        request: Request<GetCapabilitiesRequest>,
    ) -> Result<Response<GetCapabilitiesResponse>, Status> {
        let response = build_capabilities_response(&self.config);
        let driver_meta = response
            .extension
            .as_ref()
            .ok_or_else(|| Status::internal("driver extension metadata missing"))?;
        let gateway = request.into_inner().gateway;
        validate_gateway_metadata(gateway.as_ref(), driver_meta)
            .map_err(|err| Status::failed_precondition(err.to_string()))?;

        tracing::info!(
            driver = %response.driver_name,
            space_api_endpoint = %self.config.space_api_endpoint.origin_for_log(),
            default_image = %response.default_image,
            driver_reports_runtime_readiness = response.driver_reports_runtime_readiness,
            supports_sandbox_authentication = response.supports_sandbox_authentication,
            "completed OpenShell ComputeDriver capability handshake"
        );
        Ok(Response::new(response))
    }

    async fn authenticate_sandbox(
        &self,
        _request: Request<AuthenticateSandboxRequest>,
    ) -> Result<Response<AuthenticateSandboxResponse>, Status> {
        Err(Status::unimplemented(
            "SPACE driver runs no guest supervisor and does not authenticate sandbox bootstrap credentials",
        ))
    }

    async fn validate_sandbox_create(
        &self,
        _request: Request<ValidateSandboxCreateRequest>,
    ) -> Result<Response<ValidateSandboxCreateResponse>, Status> {
        Err(Status::unimplemented(
            "ValidateSandboxCreate is not yet implemented in the driver skeleton",
        ))
    }

    async fn get_sandbox(
        &self,
        _request: Request<GetSandboxRequest>,
    ) -> Result<Response<GetSandboxResponse>, Status> {
        Err(Status::unimplemented(
            "GetSandbox is not yet implemented in the driver skeleton",
        ))
    }

    async fn list_sandboxes(
        &self,
        _request: Request<ListSandboxesRequest>,
    ) -> Result<Response<ListSandboxesResponse>, Status> {
        // Upstream OpenShell Gateway calls ListSandboxes during startup
        // reconciliation right after GetCapabilities.
        Ok(Response::new(ListSandboxesResponse {
            sandboxes: Vec::new(),
        }))
    }

    async fn create_sandbox(
        &self,
        _request: Request<CreateSandboxRequest>,
    ) -> Result<Response<CreateSandboxResponse>, Status> {
        Err(Status::unimplemented(
            "CreateSandbox is not yet implemented in the driver skeleton",
        ))
    }

    async fn stop_sandbox(
        &self,
        _request: Request<StopSandboxRequest>,
    ) -> Result<Response<StopSandboxResponse>, Status> {
        Err(Status::unimplemented(
            "StopSandbox is not yet implemented in the driver skeleton",
        ))
    }

    async fn start_sandbox(
        &self,
        _request: Request<StartSandboxRequest>,
    ) -> Result<Response<StartSandboxResponse>, Status> {
        Err(Status::unimplemented(
            "StartSandbox is not yet implemented in the driver skeleton",
        ))
    }

    async fn suspend_sandbox(
        &self,
        _request: Request<SuspendSandboxRequest>,
    ) -> Result<Response<SuspendSandboxResponse>, Status> {
        Err(Status::unimplemented(
            "SPACE driver does not advertise openshell.compute.suspend-resume",
        ))
    }

    async fn delete_sandbox(
        &self,
        _request: Request<DeleteSandboxRequest>,
    ) -> Result<Response<DeleteSandboxResponse>, Status> {
        Err(Status::unimplemented(
            "DeleteSandbox is not yet implemented in the driver skeleton",
        ))
    }

    async fn watch_sandboxes(
        &self,
        _request: Request<WatchSandboxesRequest>,
    ) -> Result<Response<Self::WatchSandboxesStream>, Status> {
        // The response owns the subscription, so disconnects release it even
        // when no events arrive. End idle watches before tonic drains the server.
        let stream = BroadcastStream::new(self.events.subscribe())
            .take_until(self.shutdown_token.clone().cancelled_owned())
            .filter_map(|event| async move {
                match event {
                    Ok(event) => Some(Ok(event)),
                    // A lagging watcher resumes at the oldest retained
                    // observation.
                    Err(BroadcastStreamRecvError::Lagged(skipped)) => {
                        tracing::warn!(
                            skipped,
                            "WatchSandboxes subscriber lagged and missed sandbox events"
                        );
                        None
                    }
                }
            });
        Ok(Response::new(Box::pin(stream)))
    }

    // OpenShell Gateway v0.1.13 treats UNIMPLEMENTED as success for both
    // workspace RPCs (openshell-server/src/compute/mod.rs:1882-1922).
    async fn ensure_workspace(
        &self,
        _request: Request<EnsureWorkspaceRequest>,
    ) -> Result<Response<EnsureWorkspaceResponse>, Status> {
        Err(Status::unimplemented(
            "EnsureWorkspace is not yet implemented in the driver skeleton",
        ))
    }

    async fn delete_workspace(
        &self,
        _request: Request<DeleteWorkspaceRequest>,
    ) -> Result<Response<DeleteWorkspaceResponse>, Status> {
        Err(Status::unimplemented(
            "DeleteWorkspace is not yet implemented in the driver skeleton",
        ))
    }
}

#[cfg(test)]
mod tests;
