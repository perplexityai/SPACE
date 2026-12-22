//! gRPC `ComputeDriver` service for SPACE.
//!
//! Serves capability negotiation, sandbox create, get, list, delete and
//! watch. This module owns the wire boundary: it parses requests into the
//! types [`crate::lifecycle`] works on and turns lifecycle errors into gRPC
//! statuses.

use std::pin::Pin;
use std::sync::Arc;

use futures_util::StreamExt;
use pplx_space_net_common::NetworkPolicyV1;
use pplx_space_openshell_protocol::openshell::compute::v1::{
    AuthenticateSandboxRequest, AuthenticateSandboxResponse, CreateSandboxRequest,
    CreateSandboxResponse, DeleteSandboxRequest, DeleteSandboxResponse, DeleteWorkspaceRequest,
    DeleteWorkspaceResponse, DriverSandbox, EnsureWorkspaceRequest, EnsureWorkspaceResponse,
    GetCapabilitiesRequest, GetCapabilitiesResponse, GetSandboxRequest, GetSandboxResponse,
    ListSandboxesRequest, ListSandboxesResponse, StartSandboxRequest, StartSandboxResponse,
    StopSandboxRequest, StopSandboxResponse, SuspendSandboxRequest, SuspendSandboxResponse,
    ValidateSandboxCreateRequest, ValidateSandboxCreateResponse, WatchSandboxesDeletedEvent,
    WatchSandboxesEvent, WatchSandboxesRequest, WatchSandboxesSandboxEvent,
    compute_driver_server::ComputeDriver, watch_sandboxes_event::Payload,
};
use pplx_space_public_api::PublicErrorCode;
use pplx_space_template_model::TemplateReference;
use tokio::sync::broadcast;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::{Stream, wrappers::BroadcastStream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use crate::binding::{Binding, BindingError, OpenShellSandboxId};
use crate::capabilities::{build_capabilities_response, validate_gateway_metadata};
use crate::config::DriverConfig;
use crate::lifecycle::{
    CreateError, DeleteError, DeleteOutcome, InventoryError, LifecycleTiming, SandboxLifecycle,
};
use crate::space_api::{SpaceApi, SpaceApiError};
use crate::status::driver_sandbox;

/// SPACE external compute driver service.
///
/// Serves the `GetCapabilities` handshake and sandbox create, get, list,
/// delete and watch against the SPACE native API. Stop, start, workspace and
/// policy validation RPCs fail closed with `UNIMPLEMENTED`.
#[derive(Debug, Clone)]
pub struct SpaceComputeDriver {
    config: Arc<DriverConfig>,
    lifecycle: Arc<SandboxLifecycle>,
    events: broadcast::Sender<WatchSandboxesEvent>,
    shutdown_token: CancellationToken,
}

impl SpaceComputeDriver {
    /// Creates a new [`SpaceComputeDriver`] from a validated [`DriverConfig`]
    /// that runs sandboxes through `space_api`.
    #[must_use]
    pub fn new(
        config: DriverConfig,
        space_api: Arc<dyn SpaceApi>,
        shutdown_token: CancellationToken,
    ) -> Self {
        let (events, _) = broadcast::channel(64);
        let lifecycle = SandboxLifecycle::new(space_api, LifecycleTiming::default())
            .with_network_policy(config.network_policy.clone());
        Self {
            config: Arc::new(config),
            lifecycle: Arc::new(lifecycle),
            events,
            shutdown_token,
        }
    }

    /// Returns the active driver configuration.
    #[must_use]
    pub fn config(&self) -> &DriverConfig {
        &self.config
    }

    /// Rebuilds the driver's view of its sandboxes from SPACE and returns how
    /// many it found. Reads only; nothing is created or deleted.
    pub async fn reconcile(&self) -> Result<usize, InventoryError> {
        self.lifecycle.list().await.map(|bound| bound.len())
    }

    /// Tells Gateway watchers about a sandbox change. Having no watcher is
    /// normal: the Gateway also reads the full inventory periodically.
    fn publish(&self, payload: Payload) {
        if self
            .events
            .send(WatchSandboxesEvent {
                payload: Some(payload),
            })
            .is_err()
        {
            tracing::debug!("no WatchSandboxes subscriber for a sandbox event");
        }
    }

    /// Parses the sandbox the Gateway asks to create.
    fn parse_create(&self, sandbox: Option<DriverSandbox>) -> Result<Binding, InvalidCreate> {
        let sandbox = sandbox.ok_or(InvalidCreate::MissingSandbox)?;
        let sandbox_id = OpenShellSandboxId::parse(&sandbox.id)?;
        if sandbox.name.trim().is_empty() || sandbox.workspace.trim().is_empty() {
            return Err(InvalidCreate::MissingIdentity);
        }
        let spec = sandbox.spec.unwrap_or_default();
        // With no command the gateway sets tty=true for its default shell.
        // This lifecycle-only driver neither starts nor attaches to a shell.
        if !spec.environment.is_empty()
            || !spec.command.is_empty()
            || spec.await_main_process_attachment
            || spec.isolation_backend.is_some()
            || spec.resource_requirements.is_some_and(|r| r.gpu.is_some())
            // The gateway normalizes omitted policy selectors to "sandbox".
            // No custom workload account can be selected through SPACE.
            || spec.workload_identity.is_some_and(|identity| {
                !matches!(identity.user.as_str(), "" | "sandbox")
                    || !matches!(identity.group.as_str(), "" | "sandbox")
            })
        {
            return Err(InvalidCreate::UnsupportedWorkload);
        }
        let template = spec.template;
        if let Some(t) = &template {
            if t.driver_config
                .as_ref()
                .is_some_and(|c| !c.fields.is_empty())
            {
                return Err(InvalidCreate::DriverConfig);
            }
            if !t.environment.is_empty()
                || !t.labels.is_empty()
                || !t.agent_socket_path.is_empty()
                || t.resources
                    .as_ref()
                    .is_some_and(|r| *r != Default::default())
                || t.platform_config
                    .as_ref()
                    .is_some_and(|c| !c.fields.is_empty())
                || t.user_namespaces.is_some()
            {
                return Err(InvalidCreate::UnsupportedTemplate);
            }
        }
        let image = template
            .as_ref()
            .map(|template| template.image.trim())
            .filter(|image| !image.is_empty())
            .unwrap_or(&self.config.default_image);
        let template = image
            .parse::<TemplateReference>()
            .map_err(|_| InvalidCreate::InvalidImage)?;
        // The shared SPACE credential may see more templates than the gateway
        // operator intends to offer. Only the configured template is admitted.
        if template
            != self
                .config
                .default_image
                .parse::<TemplateReference>()
                .map_err(|_| InvalidCreate::InvalidImage)?
        {
            return Err(InvalidCreate::TemplateNotAllowed);
        }
        Ok(Binding::new(
            sandbox_id,
            &sandbox.name,
            &sandbox.workspace,
            template,
        )?)
    }
}

/// A `CreateSandbox` request the driver cannot act on.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
enum InvalidCreate {
    #[error("sandbox is required")]
    MissingSandbox,
    #[error("sandbox name and workspace are required")]
    MissingIdentity,
    #[error("caller driver configuration is disabled")]
    DriverConfig,
    #[error("SPACE does not support workload overrides")]
    UnsupportedWorkload,
    #[error("SPACE supports only the template image, not additional template settings")]
    UnsupportedTemplate,
    #[error("sandbox template image must be a SPACE template reference such as `seed:latest`")]
    InvalidImage,
    #[error("only the configured SPACE template is available")]
    TemplateNotAllowed,
    #[error(transparent)]
    Binding(#[from] BindingError),
}

/// Renders an error and its causes as one line for a gRPC status message.
fn describe(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

/// The gRPC status for a SPACE API failure outside any lifecycle rule.
fn space_api_status(error: &dyn std::error::Error, cause: &SpaceApiError) -> Status {
    let message = describe(error);
    match cause.code() {
        Some(PublicErrorCode::CapacityUnavailable | PublicErrorCode::QuotaExceeded) => {
            Status::resource_exhausted(message)
        }
        Some(PublicErrorCode::InvalidRequest) => Status::invalid_argument(message),
        _ if cause.is_retryable() => Status::unavailable(message),
        _ => Status::internal(message),
    }
}

// A partial inventory must never reach the Gateway, so every inventory
// failure is one the Gateway retries.
fn inventory_status(error: &InventoryError) -> Status {
    Status::unavailable(describe(error))
}

// The Gateway passes ALREADY_EXISTS, FAILED_PRECONDITION and
// RESOURCE_EXHAUSTED from a create through to its caller, and answers any
// other failure by deleting the sandbox it just recorded.
fn create_status(error: &CreateError) -> Status {
    match error {
        CreateError::Inventory(inventory) => inventory_status(inventory),
        CreateError::Conflict { .. } => Status::already_exists(describe(error)),
        CreateError::BoundSandboxGone { .. } => Status::failed_precondition(describe(error)),
        CreateError::Space(cause) => space_api_status(error, cause),
        CreateError::OperationFailed {
            code: Some(PublicErrorCode::CapacityUnavailable | PublicErrorCode::QuotaExceeded),
            ..
        } => Status::resource_exhausted(describe(error)),
        CreateError::TimedOut { .. } => Status::deadline_exceeded(describe(error)),
        CreateError::OperationFailed { .. } | CreateError::BindingNotRecorded { .. } => {
            Status::internal(describe(error))
        }
    }
}

fn delete_status(error: &DeleteError) -> Status {
    match error {
        DeleteError::Inventory(inventory) => inventory_status(inventory),
        DeleteError::Space(cause) => space_api_status(error, cause),
        DeleteError::TimedOut { .. } => Status::deadline_exceeded(describe(error)),
        DeleteError::OperationFailed { .. } => Status::internal(describe(error)),
    }
}

fn parse_sandbox_id(raw: &str) -> Result<OpenShellSandboxId, Status> {
    OpenShellSandboxId::parse(raw).map_err(|error| Status::invalid_argument(error.to_string()))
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
        request: Request<ValidateSandboxCreateRequest>,
    ) -> Result<Response<ValidateSandboxCreateResponse>, Status> {
        self.parse_create(request.into_inner().sandbox)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        Ok(Response::new(ValidateSandboxCreateResponse {}))
    }

    async fn get_sandbox(
        &self,
        request: Request<GetSandboxRequest>,
    ) -> Result<Response<GetSandboxResponse>, Status> {
        let sandbox_id = parse_sandbox_id(&request.get_ref().sandbox_id)?;
        let bound = self
            .lifecycle
            .get(&sandbox_id)
            .await
            .map_err(|error| inventory_status(&error))?
            .ok_or_else(|| Status::not_found("no SPACE sandbox is bound to this sandbox id"))?;
        Ok(Response::new(GetSandboxResponse {
            sandbox: Some(driver_sandbox(&bound)),
        }))
    }

    async fn list_sandboxes(
        &self,
        _request: Request<ListSandboxesRequest>,
    ) -> Result<Response<ListSandboxesResponse>, Status> {
        let bound = self
            .lifecycle
            .list()
            .await
            .map_err(|error| inventory_status(&error))?;
        Ok(Response::new(ListSandboxesResponse {
            sandboxes: bound.iter().map(driver_sandbox).collect(),
        }))
    }

    async fn create_sandbox(
        &self,
        request: Request<CreateSandboxRequest>,
    ) -> Result<Response<CreateSandboxResponse>, Status> {
        let sandbox = request.into_inner().sandbox;
        let policy_sent = sandbox
            .as_ref()
            .and_then(|sandbox| sandbox.spec.as_ref())
            .is_some_and(|spec| spec.policy.is_some());
        let create = self
            .parse_create(sandbox)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        if policy_sent {
            // DEMO SHORTCUT (not PLA-8991): say so at every create, so the
            // operator's fixed policy is not mistaken for the one asked for.
            tracing::warn!(
                sandbox_id = %create.sandbox_id,
                operator_policy_is_deny_all = self.config.network_policy == NetworkPolicyV1::deny_all(),
                "OpenShell spec.policy received and not applied; the sandbox gets the driver's fixed SPACE network policy"
            );
        }
        let bound = self.lifecycle.create(create).await.map_err(|error| {
            tracing::warn!(error = %describe(&error), "CreateSandbox failed");
            create_status(&error)
        })?;
        self.publish(Payload::Sandbox(WatchSandboxesSandboxEvent {
            sandbox: Some(driver_sandbox(&bound)),
        }));
        Ok(Response::new(CreateSandboxResponse {
            runtime_identity: bound.sandbox.id.to_string(),
        }))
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
        request: Request<DeleteSandboxRequest>,
    ) -> Result<Response<DeleteSandboxResponse>, Status> {
        let sandbox_id = parse_sandbox_id(&request.get_ref().sandbox_id)?;
        let outcome = self.lifecycle.delete(&sandbox_id).await.map_err(|error| {
            tracing::warn!(
                openshell_sandbox_id = %sandbox_id,
                error = %describe(&error),
                "DeleteSandbox failed"
            );
            delete_status(&error)
        })?;
        if outcome != DeleteOutcome::NotBound {
            self.publish(Payload::Deleted(WatchSandboxesDeletedEvent {
                sandbox_id: sandbox_id.as_str().to_owned(),
            }));
        }
        // The Gateway reads `false` as "nothing was there" and drops its
        // record at once.
        Ok(Response::new(DeleteSandboxResponse {
            deleted: outcome == DeleteOutcome::Released,
        }))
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
