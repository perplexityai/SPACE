//! gRPC `ComputeDriver` service for SPACE.
//!
//! Serves capability negotiation, sandbox create, get, list, delete and
//! watch. This module owns the wire boundary: it parses requests into the
//! types [`crate::lifecycle`] works on and turns lifecycle errors into gRPC
//! statuses.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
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
use pplx_space_public_api::{PublicErrorCode, SandboxLifecycleState};
use pplx_space_template_model::TemplateReference;
use tokio::sync::broadcast;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::{Stream, wrappers::BroadcastStream};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use crate::admission::{
    Acknowledged, AdmissionError, ConfigurationSync, SandboxPrincipal, SandboxPrincipalClient,
};
use crate::binding::{Binding, BindingError, BoundSandbox, OpenShellSandboxId};
use crate::capabilities::{build_capabilities_response, validate_gateway_metadata};
use crate::config::DriverConfig;
use crate::lifecycle::{
    CreateError, DeleteError, DeleteOutcome, InventoryError, LifecycleTiming, SandboxLifecycle,
};
use crate::policy::translate;
use crate::space_api::{SpaceApi, SpaceApiError};
use crate::status::{Admission, driver_sandbox};
use pplx_space_net_common::DomainName;
use pplx_space_openshell_protocol::openshell::sandbox::v1::GetSandboxConfigResponse;
use pplx_space_public_api::PublicSandboxId;

/// SPACE external compute driver service.
///
/// Serves the `GetCapabilities` handshake and sandbox create, get, list,
/// delete and watch against the SPACE native API. Stop, start, workspace and
/// policy validation RPCs fail closed with `UNIMPLEMENTED`.
/// With a gateway endpoint, each created sandbox's OpenShell
/// network policy is translated by [`crate::policy`] and kept in force in
/// SPACE.
#[derive(Debug, Clone)]
pub struct SpaceComputeDriver {
    config: Arc<DriverConfig>,
    lifecycle: Arc<SandboxLifecycle>,
    events: broadcast::Sender<WatchSandboxesEvent>,
    shutdown_token: CancellationToken,
    /// The gateway's gRPC listener, for configuration
    /// admission on behalf of created sandboxes. `None` leaves them pending.
    gateway: Option<tonic::transport::Channel>,
    sessions: Arc<Mutex<HashMap<PublicSandboxId, Session>>>,
}

/// How long admission waits for a created SPACE
/// sandbox to run, and how it retries the gateway.
const ADMISSION_RUNNING_DEADLINE: Duration = Duration::from_secs(180);
const ADMISSION_POLL_INTERVAL: Duration = Duration::from_secs(1);
/// How often policy sync reads the gateway's
/// configuration generation.
const POLICY_SYNC_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Debug)]
struct Session {
    sandbox_id: OpenShellSandboxId,
    admission: Admission,
    cancel: CancellationToken,
}

impl SpaceComputeDriver {
    fn sessions(&self) -> MutexGuard<'_, HashMap<PublicSandboxId, Session>> {
        self.sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn snapshot(&self, bound: &BoundSandbox) -> DriverSandbox {
        let sessions = self.sessions();
        let admission = sessions
            .get(&bound.sandbox.id)
            .map_or(&Admission::Pending, |session| &session.admission);
        driver_sandbox(bound, admission)
    }

    /// Creates a new [`SpaceComputeDriver`] from a validated [`DriverConfig`]
    /// that runs sandboxes through `space_api`.
    #[must_use]
    pub fn new(
        config: DriverConfig,
        space_api: Arc<dyn SpaceApi>,
        shutdown_token: CancellationToken,
    ) -> Self {
        let (events, _) = broadcast::channel(64);
        let gateway = config
            .gateway_endpoint
            .as_ref()
            .map(tonic::transport::Endpoint::connect_lazy);
        let mut lifecycle = SandboxLifecycle::new(space_api, LifecycleTiming::default());
        if gateway.is_none() {
            lifecycle = lifecycle.with_network_policy(config.network_policy.clone());
        }
        Self {
            sessions: Arc::default(),
            config: Arc::new(config),
            lifecycle: Arc::new(lifecycle),
            events,
            shutdown_token,
            gateway,
        }
    }

    /// Returns the active driver configuration.
    #[must_use]
    pub fn config(&self) -> &DriverConfig {
        &self.config
    }

    /// Rebuild inventory and resume policy sync for matching sessions.
    pub async fn reconcile(&self) -> Result<usize, InventoryError> {
        let bound = self.lifecycle.list().await?;
        self.restore_sessions(&bound).await;
        Ok(bound.len())
    }

    async fn restore_sessions(&self, bound: &[BoundSandbox]) {
        let Some(store) = &self.config.session_store else {
            return;
        };
        if bound
            .iter()
            .all(|b| self.sessions().contains_key(&b.sandbox.id))
        {
            return;
        }
        let Ok(saved) = store.load().await else {
            tracing::warn!("could not read driver sessions; retrying on next inventory");
            return;
        };
        for sandbox in bound {
            if let Some(token) = saved.token(sandbox) {
                self.spawn_admission(sandbox, &token, true);
            }
        }
    }

    /// Tells Gateway watchers about a sandbox change.
    fn publish(&self, payload: Payload) {
        publish(&self.events, payload);
    }

    /// Once the SPACE sandbox runs, keeps
    /// its SPACE network policy in step with the gateway's configuration and
    /// acknowledges each generation as its supervisor would.
    fn spawn_admission(&self, bound: &BoundSandbox, sandbox_token: &str, restored: bool) {
        let Some(channel) = self.gateway.clone() else {
            return;
        };
        let binding = &bound.binding;
        let Some(principal) = SandboxPrincipal::new(
            binding.sandbox_id.as_str(),
            &binding.name,
            &binding.workspace,
            sandbox_token,
        ) else {
            tracing::warn!(
                openshell_sandbox_id = %binding.sandbox_id,
                "gateway sent no sandbox token; the sandbox stays ConfigurationPending"
            );
            return;
        };
        let sandbox_id = binding.sandbox_id.clone();
        let mut client = SandboxPrincipalClient::new(channel, principal);
        if let Some(store) = &self.config.session_store {
            client.enable_recovery(store.clone(), bound, restored);
        }
        let shutdown = self.shutdown_token.child_token();
        {
            let mut sessions = self.sessions();
            if sessions.contains_key(&bound.sandbox.id) {
                return;
            }
            sessions.insert(
                bound.sandbox.id,
                Session {
                    sandbox_id: sandbox_id.clone(),
                    admission: Admission::Pending,
                    cancel: shutdown.clone(),
                },
            );
        }
        let driver = self.clone();
        let space_id = bound.sandbox.id;
        if restored {
            tracing::info!(openshell_sandbox_id = %sandbox_id, "resuming sandbox policy sync");
        }
        tokio::spawn(async move {
            tokio::select! {
                () = shutdown.cancelled() => {}
                () = admit_and_sync(&driver, &sandbox_id, space_id, client) => {}
            }
        });
    }

    /// Parses the sandbox the Gateway asks to create.
    fn parse_create(&self, sandbox: Option<DriverSandbox>) -> Result<Binding, InvalidCreate> {
        let sandbox = sandbox.ok_or(InvalidCreate::MissingSandbox)?;
        let sandbox_id = OpenShellSandboxId::parse(&sandbox.id)?;
        if sandbox.name.trim().is_empty() || sandbox.workspace.trim().is_empty() {
            return Err(InvalidCreate::MissingIdentity);
        }
        let spec = sandbox.spec.unwrap_or_default();
        translate(spec.policy.as_ref(), &self.config.baseline_allow_domains)?;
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
        let pinned = self
            .config
            .default_image
            .parse::<TemplateReference>()
            .map_err(|_| InvalidCreate::InvalidImage)?;
        let requested = template
            .as_ref()
            .map(|template| template.image.trim())
            .filter(|image| !image.is_empty())
            .map(str::parse::<TemplateReference>)
            .transpose()
            .map_err(|_| InvalidCreate::InvalidImage)?
            .filter(|image| image != &pinned);
        // The operator pins the only image SPACE may run. Opting in tolerates
        // a client's different revision, never a different template name.
        if let Some(image) = &requested
            && (!self.config.admit_default_image_revisions || image.name() != pinned.name())
        {
            return Err(InvalidCreate::TemplateNotAllowed);
        }
        let mut binding = Binding::new(sandbox_id, &sandbox.name, &sandbox.workspace, pinned)?;
        binding.requested_template = requested;
        Ok(binding)
    }
}

/// A `CreateSandbox` request the driver cannot act on.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
enum InvalidCreate {
    #[error("sandbox is required")]
    MissingSandbox,
    #[error(transparent)]
    Policy(#[from] crate::policy::Untranslatable),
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

/// Tells Gateway watchers about a sandbox change. Having no watcher is
/// normal: the Gateway also reads the full inventory periodically.
fn publish(events: &broadcast::Sender<WatchSandboxesEvent>, payload: Payload) {
    if events
        .send(WatchSandboxesEvent {
            payload: Some(payload),
        })
        .is_err()
    {
        tracing::debug!("no WatchSandboxes subscriber for a sandbox event");
    }
}

/// Wait for Running, then publish readiness only after a completed SPACE
/// policy operation and gateway acceptance. Operation completion does not
/// independently verify that a host has installed the policy.
///
/// The gateway demotes a `Ready` snapshot to `Provisioning` while admission
/// is pending, and recording an acceptance never promotes it back; only a
/// later driver snapshot does. The snapshot is therefore republished after
/// each acceptance so clients see `READY` at once, not at the gateway's next
/// inventory pass (up to a minute later).
async fn admit_and_sync(
    driver: &SpaceComputeDriver,
    sandbox_id: &OpenShellSandboxId,
    space_id: PublicSandboxId,
    mut client: SandboxPrincipalClient,
) {
    // Never report Ready for a new session until its initial credential is durable.
    while client.checkpoint().await.is_err() {
        tracing::warn!(openshell_sandbox_id = %sandbox_id, "could not save initial driver session; retrying");
        tokio::time::sleep(POLICY_SYNC_INTERVAL).await;
    }
    let lifecycle = &driver.lifecycle;
    let Some(bound) = wait_running(lifecycle, sandbox_id).await else {
        return;
    };
    if bound.sandbox.id != space_id {
        return;
    }
    let mut sync = ConfigurationSync::new(client);
    loop {
        match sync.changed().await {
            Ok(Some(snapshot)) => {
                match apply(
                    lifecycle,
                    &driver.config.baseline_allow_domains,
                    &mut sync,
                    sandbox_id,
                    space_id,
                    &snapshot,
                )
                .await
                {
                    Applied::Stop => return,
                    Applied::Publish(admission) => {
                        {
                            let mut sessions = driver.sessions();
                            let Some(session) = sessions.get_mut(&space_id) else {
                                return;
                            };
                            session.admission = admission;
                        }
                        if let Ok(Some(current)) = lifecycle.get(sandbox_id).await
                            && current.sandbox.id == space_id
                        {
                            driver.publish(Payload::Sandbox(WatchSandboxesSandboxEvent {
                                sandbox: Some(driver.snapshot(&current)),
                            }));
                        }
                    }
                    Applied::Continue => {}
                }
            }
            Ok(None) => {}
            Err(AdmissionError::Rpc(status))
                if matches!(
                    status.code(),
                    tonic::Code::NotFound
                        | tonic::Code::Unauthenticated
                        | tonic::Code::PermissionDenied
                ) =>
            {
                tracing::warn!(
                    openshell_sandbox_id = %sandbox_id,
                    code = %status.code(),
                    "gateway unavailable for sandbox or token expired; policy sync stops, last policy remains; recreate sandbox"
                );
                return;
            }
            Err(error) => {
                tracing::debug!(openshell_sandbox_id = %sandbox_id, error = %error, "configuration read failed");
            }
        }
        tokio::time::sleep(POLICY_SYNC_INTERVAL).await;
    }
}

/// What [`apply`] did with one configuration generation.
#[derive(Debug)]
enum Applied {
    /// The gateway recorded a configuration decision.
    Publish(Admission),
    /// Not loaded, or left for the next poll.
    Continue,
    /// The SPACE sandbox is gone; sync should stop.
    Stop,
}

/// Submit one generation and acknowledge the operation. Any failure
/// other than a missing SPACE sandbox leaves the generation unacknowledged
/// for the next poll.
async fn apply(
    lifecycle: &SandboxLifecycle,
    baseline: &[DomainName],
    sync: &mut ConfigurationSync,
    sandbox_id: &OpenShellSandboxId,
    space_id: PublicSandboxId,
    snapshot: &GetSandboxConfigResponse,
) -> Applied {
    let acknowledged = match translate(snapshot.policy.as_ref(), baseline) {
        Err(untranslatable) => {
            tracing::warn!(
                openshell_sandbox_id = %sandbox_id,
                policy_version = snapshot.version,
                error = %untranslatable,
                "refusing an OpenShell policy SPACE cannot enforce"
            );
            sync.refuse(snapshot, untranslatable.to_string()).await
        }
        Ok(translation) => {
            for note in &translation.notes {
                tracing::info!(
                    openshell_sandbox_id = %sandbox_id,
                    policy_version = snapshot.version,
                    note = %note,
                    "OpenShell policy translation"
                );
            }
            if let Err(error) = lifecycle
                .set_network_policy(space_id, &translation.policy)
                .await
            {
                tracing::warn!(
                    openshell_sandbox_id = %sandbox_id,
                    space_sandbox_id = %space_id,
                    policy_version = snapshot.version,
                    error = %describe(&error),
                    "SPACE network policy update failed; retrying"
                );
                let gone = matches!(
                    &error,
                    crate::lifecycle::NetworkPolicyError::Space(cause)
                        if cause.code() == Some(&PublicErrorCode::NotFound)
                );
                return if gone {
                    Applied::Stop
                } else {
                    Applied::Continue
                };
            }
            tracing::info!(
                openshell_sandbox_id = %sandbox_id,
                space_sandbox_id = %space_id,
                policy_version = snapshot.version,
                egress = %serde_json::to_string(&translation.policy.egress).unwrap_or_default(),
                "SPACE network policy operation succeeded"
            );
            sync.accept(snapshot).await
        }
    };
    match acknowledged {
        Ok(Acknowledged::Accepted(accepted)) => {
            tracing::info!(
                openshell_sandbox_id = %sandbox_id,
                instance_id = %accepted.instance_id,
                policy_version = accepted.policy_version,
                config_revision = accepted.config_revision,
                "driver accepted the gateway configuration on behalf of the SPACE sandbox"
            );
            return Applied::Publish(Admission::Accepted);
        }
        Ok(Acknowledged::Rejected(rejected)) => {
            return Applied::Publish(Admission::Rejected(rejected.error));
        }
        Ok(Acknowledged::LoadFailed { policy_version }) => tracing::warn!(
            openshell_sandbox_id = %sandbox_id,
            policy_version,
            "policy not loaded; the previous SPACE network policy stays in force"
        ),
        Err(error) => tracing::warn!(
            openshell_sandbox_id = %sandbox_id,
            error = %error,
            "configuration acknowledgement failed; retrying"
        ),
    }
    Applied::Continue
}

async fn wait_running(
    lifecycle: &SandboxLifecycle,
    sandbox_id: &OpenShellSandboxId,
) -> Option<BoundSandbox> {
    use SandboxLifecycleState as State;

    let deadline = tokio::time::Instant::now() + ADMISSION_RUNNING_DEADLINE;
    loop {
        match lifecycle.get(sandbox_id).await {
            Ok(Some(bound)) => match bound.sandbox.state {
                State::Running => return Some(bound),
                State::Creating
                | State::Starting
                | State::Resuming
                | State::Restoring
                | State::Migrating
                | State::Other(_) => {}
                ref state => {
                    tracing::warn!(
                        openshell_sandbox_id = %sandbox_id,
                        state = state.as_str(),
                        "SPACE sandbox will not run; skipping configuration admission"
                    );
                    return None;
                }
            },
            Ok(None) => return None,
            Err(error) => {
                tracing::debug!(openshell_sandbox_id = %sandbox_id, error = %describe(&error), "SPACE read failed");
            }
        }
        if tokio::time::Instant::now() >= deadline {
            tracing::warn!(
                openshell_sandbox_id = %sandbox_id,
                "SPACE sandbox did not run in time; skipping configuration admission"
            );
            return None;
        }
        tokio::time::sleep(ADMISSION_POLL_INTERVAL).await;
    }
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
            sandbox: Some(self.snapshot(&bound)),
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
        self.restore_sessions(&bound).await;
        Ok(Response::new(ListSandboxesResponse {
            sandboxes: bound.iter().map(|sandbox| self.snapshot(sandbox)).collect(),
        }))
    }

    async fn create_sandbox(
        &self,
        request: Request<CreateSandboxRequest>,
    ) -> Result<Response<CreateSandboxResponse>, Status> {
        let sandbox = request.into_inner().sandbox;
        if self.gateway.is_none()
            && sandbox
                .as_ref()
                .and_then(|s| s.spec.as_ref())
                .is_some_and(|spec| spec.policy.is_some())
        {
            tracing::warn!(
                "gateway sync disabled; OpenShell policy not applied; sandbox will not report Ready"
            );
        }
        let sandbox_token = sandbox
            .as_ref()
            .and_then(|sandbox| sandbox.spec.as_ref())
            .map(|spec| spec.sandbox_token.clone())
            .unwrap_or_default();
        let create = self
            .parse_create(sandbox)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let bound = self.lifecycle.create(create).await.map_err(|error| {
            tracing::warn!(error = %describe(&error), "CreateSandbox failed");
            create_status(&error)
        })?;
        self.publish(Payload::Sandbox(WatchSandboxesSandboxEvent {
            sandbox: Some(self.snapshot(&bound)),
        }));
        self.spawn_admission(&bound, &sandbox_token, false);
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
        let mut removed = Vec::new();
        self.sessions().retain(|id, session| {
            if session.sandbox_id == sandbox_id {
                session.cancel.cancel();
                removed.push(*id);
                return false;
            }
            true
        });
        if let Some(store) = &self.config.session_store {
            for id in removed {
                if store.patch(id, None).await.is_err() {
                    tracing::warn!(space_sandbox_id = %id, "could not remove deleted driver session");
                }
            }
        }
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
