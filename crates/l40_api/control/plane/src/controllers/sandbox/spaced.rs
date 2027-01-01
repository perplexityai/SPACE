use super::DEFAULT_BLOCKING_WAIT_TIMEOUT;
use super::guest_access::GuestAccess;
use crate::controllers::substrate::{
    ExecutionActivityKind, RuntimeClient, Substrate, SubstrateAdapter,
};
use crate::controllers::{ControllerError, db_contention_error};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
use crate::models::Sandbox;
use axum::http::StatusCode;
use futures_core::Stream;
use futures_util::FutureExt as _;
use pplx_space_api_route::{
    ed25519::SpaceApiRouteEd25519Authority, ed25519::SpaceApiRouteEd25519Token,
    ed25519::insert_space_api_route_ed25519_token,
};
use pplx_space_guest_process::{GuestUserName, ProcessId};
use pplx_space_node_api_client::NodeApiOperationBudget;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{
    ExecutionGeneration, RouteGeneration, SandboxId, SandboxRouteIdentity,
};
use pplx_space_sandbox_store as sandbox_store;
use pplx_space_sbx_mgr_client::operations as spaced_ops;
use pplx_space_sbx_mgr_client::proto::{
    SpacedConnectProcessRequest, SpacedCreateWatcherRequest, SpacedCreateWatcherResponse,
    SpacedDisableFileChangesRequest, SpacedDisableFileChangesResponse, SpacedDiscoverRequest,
    SpacedEnableFileChangesRequest, SpacedEnableFileChangesResponse, SpacedFileChunk,
    SpacedFileEvent, SpacedFileInfo, SpacedGetModifiedFilesRequest, SpacedGetModifiedFilesResponse,
    SpacedGetWatcherEventsRequest, SpacedGetWatcherEventsResponse, SpacedKillProcessRequest,
    SpacedKillProcessResponse, SpacedListProcessesRequest, SpacedListProcessesResponse,
    SpacedListRequest, SpacedMkdirRequest, SpacedMkdirResponse, SpacedNormalizeWatchRootRequest,
    SpacedNormalizeWatchRootResponse, SpacedProcessEvent, SpacedReadRequest, SpacedRemoveRequest,
    SpacedRemoveResponse, SpacedRemoveWatcherRequest, SpacedRemoveWatcherResponse,
    SpacedRenameRequest, SpacedRenameResponse, SpacedSendSignalRequest, SpacedSendSignalResponse,
    SpacedStartProcessRequest, SpacedStatRequest, SpacedStatResponse, SpacedWaitReadyRequest,
    SpacedWaitReadyResponse, SpacedWalkRequest, SpacedWatchRequest, SpacedWriteBatchRequest,
    SpacedWriteBatchResponse, SpacedWriteRequest, SpacedWriteResponse,
};
#[cfg(test)]
use pplx_space_substrate::fetch_sandbox;
use std::future::Future;
use std::time::Duration;
use tonic::Code;
#[cfg(test)]
use uuid::Uuid;

const RUNTIME_OPERATION_TIMEOUT_EVENT: &str = "sandbox_runtime_operation_timed_out";
const PROCESS_STREAM_OPEN_TIMEOUT_EVENT: &str = "sandbox_runtime_process_stream_open_timed_out";

pub type SpacedFileInfoStream = tonic::Streaming<SpacedFileInfo>;
pub type SpacedFileChunkStream = tonic::Streaming<SpacedFileChunk>;
pub type SpacedWalkEventStream = tonic::Streaming<spaced_ops::WalkEvent>;
pub type SpacedFileEventStream = tonic::Streaming<SpacedFileEvent>;
pub type SpacedProcessEventStream = tonic::Streaming<SpacedProcessEvent>;

pub struct SpacedListOptions {
    pub path: String,
    pub depth: Option<u32>,
    pub user: Option<GuestUserName>,
}

impl GuestAccess<'_> {
    pub(super) async fn spaced_client(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        activity: Option<ExecutionActivityKind>,
    ) -> Result<SpacedSandboxClient, ControllerError> {
        // Boxed as a trait object: every spaced call awaits this, so inlining
        // the grant future nests its whole type into each caller's and can
        // push the compiler's layout and `Send` queries past the default
        // recursion limit.
        let SpacedRuntimeGrant {
            client,
            sandbox,
            space_api_route_token,
        } = self
            .spaced_runtime_grant(db, sandbox, metric_identity, activity)
            .boxed()
            .await?;
        Ok(SpacedSandboxClient {
            client,
            substrate: self.lifecycle.substrate.clone(),
            db: db.clone(),
            sandbox,
            space_api_route_token,
            route_ed25519_authority: self.route_ed25519_authority.clone(),
            metric_identity,
            activity,
            cluster_admission: self.lifecycle.cluster_admission.clone(),
        })
    }

    /// A spaced client for a runtime already reachable: it neither recovers
    /// nor wakes the sandbox, and answers 503 when nothing is reachable.
    ///
    /// The drain gate still sees it as a `spaced` call, so under a v2 drain
    /// that refuses activations (the gate reads no deadline) it is refused
    /// on a sandbox that isn't `started`
    /// although this connect activates nothing. That is on purpose: the
    /// refusal names the caller's action as every other spaced call's does,
    /// where another action's name would mislabel a forced drain's 409, and
    /// the call it serves needs a running sandbox anyway. Its mid-stream
    /// reconnect can recover a lost pod and passes the gate again.
    pub(super) async fn reachable_spaced_client(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        activity: Option<ExecutionActivityKind>,
    ) -> Result<SpacedSandboxClient, ControllerError> {
        super::lifecycle::ensure_access_path_not_blocked_by_drain(
            db,
            sandbox,
            super::lifecycle::SandboxAction::Spaced,
        )
        .await?;
        let client = self
            .lifecycle
            .substrate
            .reachable_runtime_client(sandbox.id)
            .await?
            .ok_or_else(|| {
                ControllerError::service_unavailable("sandbox runtime is not reachable")
            })?;
        let authoritative_sandbox = fetch_authoritative_route_sandbox(db, sandbox).await?;
        Ok(SpacedSandboxClient {
            client,
            substrate: self.lifecycle.substrate.clone(),
            db: db.clone(),
            sandbox: authoritative_sandbox.clone(),
            space_api_route_token: space_api_bridge_route_token(
                self.route_ed25519_authority.as_deref(),
                &authoritative_sandbox,
            )?,
            route_ed25519_authority: self.route_ed25519_authority.clone(),
            metric_identity,
            activity,
            cluster_admission: self.lifecycle.cluster_admission.clone(),
        })
    }

    pub async fn relay_ssh<S>(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        inbound: S,
    ) -> Result<tonic::Streaming<pplx_space_sbx_mgr_client::proto::SshRelayChunk>, ControllerError>
    where
        S: Stream<Item = pplx_space_sbx_mgr_client::proto::SshRelayChunk> + Send + 'static,
    {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        let request = client.runtime_request(inbound)?;
        let response = timeout_runtime_call(
            sandbox.id,
            "relay_ssh",
            NodeApiOperationBudget::StreamOpen,
            client.client.relay_ssh(request),
        )
        .await
        .inspect_err(|err| client.retire_after_call_failure(err))?;
        Ok(response.into_inner())
    }

    pub async fn spaced_wait_ready(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        id: SandboxId,
        timeout: Option<prost_types::Duration>,
    ) -> Result<SpacedWaitReadyResponse, ControllerError> {
        let mut client = self
            .spaced_client(db, sandbox, metric_identity, None)
            .await?;
        client
            .spaced_wait_ready(SpacedWaitReadyRequest {
                sandbox_id: id.to_string(),
                timeout,
            })
            .await
    }

    pub async fn spaced_stat(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        path: String,
        user: Option<GuestUserName>,
        resolve: bool,
    ) -> Result<SpacedStatResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client
            .spaced_stat(pplx_space_native_files::stat_request(
                sandbox.id,
                path,
                user.as_ref(),
                resolve,
            ))
            .await
    }

    /// What a command starts with for `user`, or for the sandbox's default
    /// user.
    pub async fn spaced_discover(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        id: SandboxId,
        user: Option<GuestUserName>,
    ) -> Result<spaced_ops::DiscoverResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client
            .spaced_discover(SpacedDiscoverRequest {
                sandbox_id: id.to_string(),
                operation: Some(spaced_ops::DiscoverRequest {
                    user: user.map(|user| user.as_str().to_string()),
                }),
            })
            .await
    }

    pub async fn spaced_list(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        id: SandboxId,
        options: SpacedListOptions,
    ) -> Result<SpacedFileInfoStream, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client
            .spaced_list(pplx_space_native_files::list_request(
                id,
                options.path,
                options.depth,
                options.user.as_ref(),
            ))
            .await
    }

    pub async fn spaced_walk(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedWalkRequest,
    ) -> Result<SpacedWalkEventStream, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_walk(request).await
    }

    pub async fn spaced_read(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedReadRequest,
    ) -> Result<SpacedFileChunkStream, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_read(request).await
    }

    pub async fn spaced_write(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: impl Stream<Item = SpacedWriteRequest> + Send + 'static,
    ) -> Result<SpacedWriteResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_write(request).await
    }

    pub async fn spaced_write_batch(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedWriteBatchRequest,
    ) -> Result<SpacedWriteBatchResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_write_batch(request).await
    }

    pub async fn spaced_mkdir(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedMkdirRequest,
    ) -> Result<SpacedMkdirResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_mkdir(request).await
    }

    pub async fn spaced_remove(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedRemoveRequest,
    ) -> Result<SpacedRemoveResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_remove(request).await
    }

    pub async fn spaced_rename(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedRenameRequest,
    ) -> Result<SpacedRenameResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_rename(request).await
    }

    pub async fn spaced_watch(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedWatchRequest,
    ) -> Result<SpacedFileEventStream, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_watch(request).await
    }

    pub async fn spaced_create_watcher(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedCreateWatcherRequest,
    ) -> Result<SpacedCreateWatcherResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_create_watcher(request).await
    }

    pub async fn spaced_normalize_watch_root(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedNormalizeWatchRootRequest,
    ) -> Result<SpacedNormalizeWatchRootResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_normalize_watch_root(request).await
    }

    pub async fn spaced_get_watcher_events(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedGetWatcherEventsRequest,
    ) -> Result<SpacedGetWatcherEventsResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_get_watcher_events(request).await
    }

    pub async fn spaced_remove_watcher(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedRemoveWatcherRequest,
    ) -> Result<SpacedRemoveWatcherResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_remove_watcher(request).await
    }

    pub async fn spaced_enable_file_changes(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedEnableFileChangesRequest,
    ) -> Result<SpacedEnableFileChangesResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_enable_file_changes(request).await
    }

    pub async fn spaced_disable_file_changes(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedDisableFileChangesRequest,
    ) -> Result<SpacedDisableFileChangesResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_disable_file_changes(request).await
    }

    pub async fn spaced_get_modified_files(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedGetModifiedFilesRequest,
    ) -> Result<SpacedGetModifiedFilesResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_get_modified_files(request).await
    }

    pub async fn spaced_start_process(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedStartProcessRequest,
        open_timeout: Duration,
    ) -> Result<SpacedProcessEventStream, ControllerError> {
        let mut client = self
            .reachable_spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Command),
            )
            .await?;
        tokio::time::timeout(open_timeout, client.spaced_start_process(request))
            .await
            .map_err(|elapsed| {
                process_stream_open_timeout_error(
                    "Process.Start",
                    sandbox.id,
                    open_timeout,
                    elapsed,
                )
            })?
    }

    pub async fn spaced_connect_process(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedConnectProcessRequest,
        open_timeout: Duration,
    ) -> Result<SpacedProcessEventStream, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        tokio::time::timeout(open_timeout, client.spaced_connect_process(request))
            .await
            .map_err(|elapsed| {
                process_stream_open_timeout_error(
                    "Process.Connect",
                    sandbox.id,
                    open_timeout,
                    elapsed,
                )
            })?
    }

    /// Running processes, and with `include_exited` also the exited ones the
    /// sandbox still retains. With `process_id`, only that one, from a
    /// sandbox whose guest supports the filter; an older guest lists all.
    pub async fn spaced_list_processes(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        id: SandboxId,
        include_exited: bool,
        process_id: Option<&ProcessId>,
    ) -> Result<SpacedListProcessesResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client
            .spaced_list_processes(SpacedListProcessesRequest {
                sandbox_id: id.to_string(),
                operation: Some(spaced_ops::ListProcessesRequest {
                    dispatch_id: None,
                    include_exited,
                    process_id: process_id.map(|process_id| process_id.as_str().to_owned()),
                }),
            })
            .await
    }

    pub async fn spaced_send_signal(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedSendSignalRequest,
    ) -> Result<SpacedSendSignalResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_send_signal(request).await
    }

    pub async fn spaced_kill_process(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        metric_identity: SandboxApiMetricIdentity,
        request: SpacedKillProcessRequest,
    ) -> Result<SpacedKillProcessResponse, ControllerError> {
        let mut client = self
            .spaced_client(
                db,
                sandbox,
                metric_identity,
                Some(ExecutionActivityKind::Access),
            )
            .await?;
        client.spaced_kill_process(request).await
    }
}

pub mod runtime_grant;
use runtime_grant::{SpacedRuntimeGrant, spaced_runtime_grant};

pub(crate) async fn connect_spaced_runtime_client(
    substrate: &Substrate,
    admission: Option<&std::sync::Arc<crate::cluster_admission::ClusterSandboxAdmission>>,
    // Whether to run the dormant-entrypoint charge for the initial implicit
    // wake. The first connect of a request charges it (created/stopped/suspended
    // → a real activation). A mid-stream reconnect passes `false`: its
    // `sandbox` is the stale clone from request start, so a dormant lifecycle
    // there would re-charge a token already spent (or 429 the retry). The
    // lost-pod recreate on reconnect is still charged via `charge` in the
    // substrate recovery branch.
    charge_entrypoint: bool,
    db: &Db,
    sandbox: &Sandbox,
    metric_identity: SandboxApiMetricIdentity,
    activity: Option<ExecutionActivityKind>,
) -> Result<RuntimeClient, ControllerError> {
    if let Some(activity) = activity {
        super::lifecycle::user_admission::admit_user_lifecycle(
            sandbox.id,
            super::lifecycle::user_admission::UserLifecycleRequest::Action(
                super::lifecycle::SandboxAction::ImplicitWake(activity),
            ),
        );
    }
    // Both branches go through code paths that can re-place a sandbox on a
    // draining node: `access_runtime_client` runs `ensure_pod_exists` for
    // dormant + recoverable-live lifecycles, and the plain `runtime_client`
    // on the kubernetes substrate also calls `ensure_pod_exists` whenever
    // the pod IP is gone. Gate before either substrate call regardless of
    // `activity`, so status / wait_ready (`None`) can't race the drain
    // reconciler either.
    super::lifecycle::ensure_access_path_not_blocked_by_drain(
        db,
        sandbox,
        super::lifecycle::SandboxAction::Spaced,
    )
    .await?;

    // The dormant entrypoint charge covers created/stopped/suspended implicit
    // wakes on the initial connect; the non-dormant lost-pod recreate is charged
    // inside the substrate recovery branch via `charge`.
    //
    // Boxed: the live-cap reservation and the substrate's access path nest
    // deep enough that computing the layout of every caller's future (the
    // public process routes, among others) can overflow rustc's query depth.
    let live = crate::client_live_cap::LiveHandoff::new(match activity {
        Some(activity) if charge_entrypoint => {
            Box::pin(super::lifecycle::charge_implicit_access_activation(
                admission, sandbox, activity,
            ))
            .await?
        }
        _ => None,
    });
    let charge = super::lifecycle::implicit_activation_charge(admission, sandbox, &live);

    let client = match activity {
        Some(activity) => {
            Box::pin(substrate.access_runtime_client(
                metric_identity,
                sandbox,
                activity,
                DEFAULT_BLOCKING_WAIT_TIMEOUT,
                charge,
            ))
            .await
        }
        None => Box::pin(substrate.runtime_client(sandbox.id, charge)).await,
    };
    if client.is_ok() {
        live.keep();
    }
    client
}

pub(super) fn space_api_bridge_route_token(
    authority: Option<&SpaceApiRouteEd25519Authority>,
    sandbox: &Sandbox,
) -> Result<Option<SpaceApiRouteEd25519Token>, ControllerError> {
    let authority = authority.ok_or_else(|| {
        ControllerError::internal("SPACE API route signing authority is unavailable")
    })?;
    let identity = complete_space_api_route_identity(sandbox)?;
    authority
        .mint_space_api_bridge(identity)
        .map(Some)
        .map_err(|error| {
            ControllerError::internal(format!("mint SPACE API Ed25519 route token: {error}"))
        })
}

fn complete_space_api_route_identity(
    sandbox: &Sandbox,
) -> Result<SandboxRouteIdentity, ControllerError> {
    let (
        Some(route_generation),
        Some(current_node_id),
        Some(substrate_kind),
        Some(execution_generation),
        Some(activation_attempt_id),
    ) = (
        sandbox.active_execution_generation,
        sandbox.active_node_id,
        sandbox.active_node_managed_by,
        sandbox.active_execution_generation,
        sandbox.active_activation_attempt_id,
    )
    else {
        return Err(ControllerError::internal(format!(
            "sandbox {} has incomplete authoritative route identity",
            sandbox.id
        )));
    };
    let route_generation = u64::try_from(route_generation)
        .ok()
        .and_then(|value| RouteGeneration::new(value).ok())
        .ok_or_else(|| ControllerError::internal("route generation is invalid"))?;
    let execution_generation = ExecutionGeneration::new(execution_generation)
        .map_err(|error| ControllerError::internal(error.to_string()))?;
    SandboxRouteIdentity::try_new(
        sandbox.id,
        route_generation,
        current_node_id,
        substrate_kind,
        execution_generation,
        activation_attempt_id,
        sandbox.active_pod_uid.clone(),
    )
    .map_err(|error| ControllerError::internal(error.to_string()))
}

async fn fetch_authoritative_route_sandbox(
    db: &Db,
    sandbox: &Sandbox,
) -> Result<Sandbox, ControllerError> {
    let route_identity =
        sandbox_store::direct::route_reads::authoritative_route_identity(db, sandbox.id)
            .await
            .map_err(|error| {
                db_contention_error("reload authoritative sandbox route identity", &error)
            })?
            .ok_or_else(|| ControllerError::not_found("sandbox no longer exists"))?;

    let mut authoritative = sandbox.clone();
    authoritative.active_node_id = route_identity.active_node_id;
    authoritative.active_node_managed_by = route_identity.active_node_managed_by;
    authoritative.active_execution_generation = route_identity.active_execution_generation;
    authoritative.active_pod_uid = route_identity.active_pod_uid;
    authoritative.active_activation_attempt_id = route_identity.active_activation_attempt_id;
    Ok(authoritative)
}

fn process_stream_open_timeout_error(
    operation: &'static str,
    sandbox_id: SandboxId,
    open_timeout: Duration,
    _elapsed: tokio::time::error::Elapsed,
) -> ControllerError {
    tracing::warn!(
        event_type = PROCESS_STREAM_OPEN_TIMEOUT_EVENT,
        operation,
        %sandbox_id,
        open_timeout_ms = open_timeout.as_millis(),
        "sandbox runtime process stream open timed out after runtime client acquisition",
    );
    ControllerError::new(
        StatusCode::REQUEST_TIMEOUT,
        "sandbox runtime process stream open timed out before receiving a backend stream",
    )
}

pub(super) struct SpacedSandboxClient {
    client: RuntimeClient,
    substrate: Substrate,
    db: Db,
    sandbox: Sandbox,
    space_api_route_token: Option<SpaceApiRouteEd25519Token>,
    route_ed25519_authority: Option<std::sync::Arc<SpaceApiRouteEd25519Authority>>,
    metric_identity: SandboxApiMetricIdentity,
    activity: Option<ExecutionActivityKind>,
    /// Carried so a mid-stream `reconnect_node_api` can enforce recovery
    /// admission when the reconnect discovers a lost pod and recreates it.
    cluster_admission: Option<std::sync::Arc<crate::cluster_admission::ClusterSandboxAdmission>>,
}

#[derive(Debug)]
enum SpacedRuntimeCallError {
    Status(tonic::Status),
    Timeout(ControllerError),
}

impl From<SpacedRuntimeCallError> for ControllerError {
    fn from(err: SpacedRuntimeCallError) -> Self {
        match err {
            SpacedRuntimeCallError::Status(status) => status.into(),
            SpacedRuntimeCallError::Timeout(err) => err,
        }
    }
}

fn runtime_operation_timeout_error(
    operation: &'static str,
    sandbox_id: SandboxId,
    timeout: Duration,
    _elapsed: tokio::time::error::Elapsed,
) -> ControllerError {
    tracing::warn!(
        event_type = RUNTIME_OPERATION_TIMEOUT_EVENT,
        operation,
        %sandbox_id,
        timeout_ms = timeout.as_millis(),
        "sandbox runtime operation timed out",
    );
    ControllerError::new(
        StatusCode::REQUEST_TIMEOUT,
        format!("sandbox runtime operation timed out: {operation}"),
    )
}

async fn timeout_runtime_call<T, F>(
    sandbox_id: SandboxId,
    operation: &'static str,
    budget: NodeApiOperationBudget,
    future: F,
) -> Result<tonic::Response<T>, SpacedRuntimeCallError>
where
    F: Future<Output = Result<tonic::Response<T>, tonic::Status>>,
{
    let timeout = budget.timeout();
    tokio::time::timeout(timeout, future)
        .await
        .map_err(|elapsed| {
            SpacedRuntimeCallError::Timeout(runtime_operation_timeout_error(
                operation, sandbox_id, timeout, elapsed,
            ))
        })?
        .map_err(SpacedRuntimeCallError::Status)
}

macro_rules! spaced_client_call {
    ($method:ident, $request:ty, $response:ty, $budget:expr) => {
        async fn $method(&mut self, request: $request) -> Result<$response, ControllerError> {
            let runtime_request = self.runtime_request(request.clone())?;
            let response = match timeout_runtime_call(
                self.sandbox.id,
                stringify!($method),
                $budget,
                self.client.$method(runtime_request),
            )
            .await
            {
                Ok(response) => response,
                Err(SpacedRuntimeCallError::Status(status))
                    if pplx_space_node_api_client::is_node_api_draining_status(&status) =>
                {
                    self.reconnect_node_api().await?;
                    let runtime_request = self.runtime_request(request)?;
                    timeout_runtime_call(
                        self.sandbox.id,
                        stringify!($method),
                        $budget,
                        self.client.$method(runtime_request),
                    )
                    .await?
                }
                Err(err) => {
                    self.retire_after_call_failure(&err);
                    return Err(err.into());
                }
            };
            Ok(response.into_inner())
        }
    };
}

macro_rules! spaced_unbounded_stream_open_call {
    ($method:ident, $request:ty, $response:ty) => {
        async fn $method(&mut self, request: $request) -> Result<$response, ControllerError> {
            let runtime_request = self.runtime_request(request.clone())?;
            let response = match self.client.$method(runtime_request).await {
                Ok(response) => response,
                Err(status) if should_retry_node_api_stream_open(&status) => {
                    self.reconnect_node_api().await?;
                    let runtime_request = self.runtime_request(request)?;
                    self.client.$method(runtime_request).await?
                }
                Err(status) => {
                    self.retire_after_transport_failure(&status);
                    return Err(status.into());
                }
            };
            Ok(response.into_inner())
        }
    };
}

macro_rules! spaced_stream_open_call {
    ($method:ident, $request:ty, $response:ty, $budget:expr) => {
        async fn $method(&mut self, request: $request) -> Result<$response, ControllerError> {
            let runtime_request = self.runtime_request(request.clone())?;
            let response = match timeout_runtime_call(
                self.sandbox.id,
                stringify!($method),
                $budget,
                self.client.$method(runtime_request),
            )
            .await
            {
                Ok(response) => response,
                Err(SpacedRuntimeCallError::Status(status))
                    if should_retry_node_api_stream_open(&status) =>
                {
                    self.reconnect_node_api().await?;
                    let runtime_request = self.runtime_request(request)?;
                    timeout_runtime_call(
                        self.sandbox.id,
                        stringify!($method),
                        $budget,
                        self.client.$method(runtime_request),
                    )
                    .await?
                }
                Err(err) => {
                    self.retire_after_call_failure(&err);
                    return Err(err.into());
                }
            };
            Ok(response.into_inner())
        }
    };
}

fn should_retry_node_api_stream_open(status: &tonic::Status) -> bool {
    pplx_space_node_api_client::should_reconnect_stream_open(status)
}

/// A failure after which later calls should reach the pod over a new
/// connection: a drain or a closed transport, or a timeout, which is how a
/// peer lost without closing the socket looks.
fn should_retire_kept_connection(status: &tonic::Status) -> bool {
    should_retry_node_api_stream_open(status)
        || matches!(status.code(), Code::DeadlineExceeded | Code::Cancelled)
}

impl SpacedSandboxClient {
    fn runtime_request<T>(&self, request: T) -> Result<tonic::Request<T>, ControllerError> {
        let mut request = tonic::Request::new(request);
        if let Some(route_token) = self.space_api_route_token.as_ref() {
            insert_space_api_route_ed25519_token(request.metadata_mut(), route_token).map_err(
                |error| {
                    ControllerError::service_unavailable(format!(
                        "attach SPACE API Ed25519 route token: {error}"
                    ))
                },
            )?;
        }
        Ok(request)
    }

    /// Stop sharing this request's cached channel after a failure that shows
    /// later calls need a new connection. The connection usually closed
    /// already, which retires it anyway; a draining node-api keeps it open.
    fn retire_after_transport_failure(&self, status: &tonic::Status) {
        if should_retire_kept_connection(status) {
            self.client.retire_kept_connection();
        }
    }

    /// [`Self::retire_after_transport_failure`], plus a call that ran out its
    /// budget: a peer that vanished without closing the socket shows up as a
    /// timeout, and the next caller's dial is what notices it is gone.
    fn retire_after_call_failure(&self, err: &SpacedRuntimeCallError) {
        match err {
            SpacedRuntimeCallError::Status(status) => self.retire_after_transport_failure(status),
            SpacedRuntimeCallError::Timeout(_) => self.client.retire_kept_connection(),
        }
    }

    async fn reconnect_node_api(&mut self) -> Result<(), ControllerError> {
        // A mid-stream reconnect normally re-attaches to the existing live pod
        // (free — the dormant-entrypoint charge no-ops for a live lifecycle, so
        // the original wake isn't double-counted). But if the reconnect finds
        // the pod gone and recreates it, that is a fresh activation, so enforce
        // recovery admission rather than exempting the whole path.
        //
        // Every reconnect follows a draining node-api or a closed transport,
        // so a cached channel to the same pod must not be handed back: retire
        // it and dial afresh, as a reconnect always has.
        self.client.retire_kept_connection();
        let SpacedRuntimeGrant {
            client,
            sandbox,
            space_api_route_token,
        } = spaced_runtime_grant(
            &self.substrate,
            self.cluster_admission.as_ref(),
            // Mid-stream reconnect: the initial wake was already charged, and
            // `self.sandbox` is the stale request-start clone, so skip the
            // dormant entrypoint charge. Recovery (lost-pod recreate) still
            // charges via the recovery policy derived by the helper.
            false,
            self.route_ed25519_authority.as_deref(),
            &self.db,
            &self.sandbox,
            self.metric_identity,
            self.activity,
        )
        .await?;
        self.client = client;
        self.sandbox = sandbox;
        self.space_api_route_token = space_api_route_token;
        Ok(())
    }

    spaced_client_call!(
        spaced_stat,
        SpacedStatRequest,
        SpacedStatResponse,
        NodeApiOperationBudget::FilesystemMetadata
    );
    spaced_client_call!(
        spaced_discover,
        SpacedDiscoverRequest,
        spaced_ops::DiscoverResponse,
        NodeApiOperationBudget::FilesystemMetadata
    );
    async fn spaced_write_batch(
        &mut self,
        request: SpacedWriteBatchRequest,
    ) -> Result<SpacedWriteBatchResponse, ControllerError> {
        let runtime_request = self.runtime_request(request.clone())?;
        let response = match self.client.spaced_write_batch(runtime_request).await {
            Ok(response) => response,
            Err(status) if pplx_space_node_api_client::is_node_api_draining_status(&status) => {
                self.reconnect_node_api().await?;
                let runtime_request = self.runtime_request(request)?;
                self.client.spaced_write_batch(runtime_request).await?
            }
            Err(status) => {
                self.retire_after_transport_failure(&status);
                return Err(status.into());
            }
        };
        Ok(response.into_inner())
    }
    spaced_client_call!(
        spaced_mkdir,
        SpacedMkdirRequest,
        SpacedMkdirResponse,
        NodeApiOperationBudget::FilesystemMutation
    );
    spaced_client_call!(
        spaced_remove,
        SpacedRemoveRequest,
        SpacedRemoveResponse,
        NodeApiOperationBudget::FilesystemMutation
    );
    spaced_client_call!(
        spaced_rename,
        SpacedRenameRequest,
        SpacedRenameResponse,
        NodeApiOperationBudget::FilesystemMutation
    );
    spaced_client_call!(
        spaced_create_watcher,
        SpacedCreateWatcherRequest,
        SpacedCreateWatcherResponse,
        NodeApiOperationBudget::FilesystemMutation
    );
    spaced_client_call!(
        spaced_normalize_watch_root,
        SpacedNormalizeWatchRootRequest,
        SpacedNormalizeWatchRootResponse,
        NodeApiOperationBudget::FilesystemMetadata
    );
    spaced_client_call!(
        spaced_get_watcher_events,
        SpacedGetWatcherEventsRequest,
        SpacedGetWatcherEventsResponse,
        NodeApiOperationBudget::FilesystemMetadata
    );
    spaced_client_call!(
        spaced_remove_watcher,
        SpacedRemoveWatcherRequest,
        SpacedRemoveWatcherResponse,
        NodeApiOperationBudget::FilesystemMutation
    );
    spaced_client_call!(
        spaced_enable_file_changes,
        SpacedEnableFileChangesRequest,
        SpacedEnableFileChangesResponse,
        NodeApiOperationBudget::FilesystemMutation
    );
    spaced_client_call!(
        spaced_disable_file_changes,
        SpacedDisableFileChangesRequest,
        SpacedDisableFileChangesResponse,
        NodeApiOperationBudget::FilesystemMutation
    );
    spaced_client_call!(
        spaced_get_modified_files,
        SpacedGetModifiedFilesRequest,
        SpacedGetModifiedFilesResponse,
        NodeApiOperationBudget::FilesystemMetadata
    );
    spaced_client_call!(
        spaced_list_processes,
        SpacedListProcessesRequest,
        SpacedListProcessesResponse,
        NodeApiOperationBudget::ProcessMetadata
    );
    spaced_client_call!(
        spaced_send_signal,
        SpacedSendSignalRequest,
        SpacedSendSignalResponse,
        NodeApiOperationBudget::ProcessControl
    );
    spaced_client_call!(
        spaced_kill_process,
        SpacedKillProcessRequest,
        SpacedKillProcessResponse,
        NodeApiOperationBudget::ProcessControl
    );
    spaced_stream_open_call!(
        spaced_list,
        SpacedListRequest,
        SpacedFileInfoStream,
        NodeApiOperationBudget::FilesystemMetadata
    );
    spaced_stream_open_call!(
        spaced_walk,
        SpacedWalkRequest,
        SpacedWalkEventStream,
        NodeApiOperationBudget::FilesystemMetadata
    );
    spaced_stream_open_call!(
        spaced_read,
        SpacedReadRequest,
        SpacedFileChunkStream,
        NodeApiOperationBudget::FilesystemTransferOpen
    );

    async fn spaced_write<S>(&mut self, request: S) -> Result<SpacedWriteResponse, ControllerError>
    where
        S: Stream<Item = SpacedWriteRequest> + Send + 'static,
    {
        let runtime_request = self.runtime_request(request)?;
        match self.client.spaced_write(runtime_request).await {
            Ok(response) => Ok(response.into_inner()),
            Err(status) => {
                self.retire_after_transport_failure(&status);
                Err(status.into())
            }
        }
    }
    spaced_stream_open_call!(
        spaced_watch,
        SpacedWatchRequest,
        SpacedFileEventStream,
        NodeApiOperationBudget::FilesystemTransferOpen
    );
    async fn spaced_wait_ready(
        &mut self,
        request: SpacedWaitReadyRequest,
    ) -> Result<SpacedWaitReadyResponse, ControllerError> {
        let runtime_request = self.runtime_request(request.clone())?;
        let response = match self.client.spaced_wait_ready(runtime_request).await {
            Ok(response) => response,
            Err(status) if pplx_space_node_api_client::is_node_api_draining_status(&status) => {
                self.reconnect_node_api().await?;
                let runtime_request = self.runtime_request(request)?;
                self.client.spaced_wait_ready(runtime_request).await?
            }
            Err(status) => {
                self.retire_after_transport_failure(&status);
                return Err(status.into());
            }
        };
        Ok(response.into_inner())
    }
    spaced_unbounded_stream_open_call!(
        spaced_start_process,
        SpacedStartProcessRequest,
        SpacedProcessEventStream
    );
    spaced_unbounded_stream_open_call!(
        spaced_connect_process,
        SpacedConnectProcessRequest,
        SpacedProcessEventStream
    );
}

#[cfg(test)]
mod tests;
