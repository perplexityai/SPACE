pub mod environment;
use std::path::Path;

use pplx_space_common_grpc::{
    GrpcClientTrace, trace_grpc_client_transport as wrap_grpc_client_channel,
};
use tonic::transport::{Channel, Endpoint};

// The wire contract lives in `pplx-space-sbx-mgr-protocol`; these re-exports
// keep its items at their original paths in this crate.
pub use pplx_space_sbx_mgr_protocol::{
    ACCESS_IDLE_UPDATE_ACK_METADATA, ACTIVATION_POLICY_HEALTH_SERVICE,
    AUTHORITATIVE_ROUTE_IDENTITY_REQUIRED_METADATA, CLEANUP_REFUSAL_REASON_METADATA,
    CREATE_REQUIRED_ENVIRONMENT_HEALTH_SERVICE, DELETE_NOT_ADMITTED_METADATA,
    EGRESS_FORWARD_RULES_HEALTH_SERVICE, EGRESS_FORWARD_RULES_POLICIES_HEALTH_SERVICE,
    INSPECT_RETAINED_RESTORE_UPGRADE_BACKUP_METADATA, OPERATION_ACTIVATION_RECEIPT_HEALTH_SERVICE,
    PROCESS_OUTPUT_CURSOR_HEALTH_SERVICE, RESTART_RETRY_ON_SUCCESSOR_METADATA,
    RESTORE_UPGRADE_RETAINED_BACKUP, RETAINED_FILESYSTEM_ONLY_COPY_REASON,
    RETAINED_RESTORE_UPGRADE_BACKUP_METADATA, STOP_NOT_ADMITTED_METADATA,
    SUSPEND_CAPTURE_UNRESOLVED, SUSPEND_PUBLICATION_PENDING_REASON,
    SUSPEND_PUBLISH_FAILED_NO_ARTIFACT_RUNTIME_GONE,
    TEARDOWN_SUSPEND_BACKUP_PERMANENTLY_FAILED_REASON,
    authoritative_route_identity_required_status, auto_lifecycle, delete_not_admitted_status,
    direct_restore_start_request, encode_optional_sandbox_id, has_retained_restore_upgrade_backup,
    is_authoritative_route_identity_required, is_delete_not_admitted,
    is_memory_policy_refusal_message, is_policy_ref_mismatch, is_restart_retry_on_successor,
    is_restore_upgrade_retained_backup_reason, is_retained_filesystem_only_copy_status,
    is_stop_not_admitted, is_suspend_publication_pending_status, is_template_policy_dependency,
    legacy_suspend_evidence_requires_retention, lifecycle, mark_restart_retry_on_successor,
    mark_retained_restore_upgrade_backup, memory_policy_refusal_status, operations,
    policy_ref_mismatch_status, proto, request_retained_restore_upgrade_backup_inspection,
    requests_retained_restore_upgrade_backup_inspection, restart_retry_on_successor_status,
    retained_filesystem_only_copy_status, stop_not_admitted_status,
    suspend_evidence_requires_retention, suspend_publication_pending_status,
    template_policy_dependency_status,
};

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

/// Unix socket path for the sbx-manager gRPC service.
pub const SOCKET_PATH: &str = pplx_space_host_layout::paths::SANDBOX_MANAGER_SOCKET;

pub type SandboxManagerGrpcClient =
    proto::sandbox_manager_client::SandboxManagerClient<GrpcClientTrace<Channel>>;

const REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
const HTTP2_KEEP_ALIVE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);
const KEEP_ALIVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const LOCAL_ENDPOINT_URI: &str = "http://[::]:50051";

fn configured_endpoint() -> Result<Endpoint, tonic::transport::Error> {
    Ok(Endpoint::try_from(LOCAL_ENDPOINT_URI)?
        .max_frame_size(pplx_space_common_grpc::BULK_HTTP2_MAX_FRAME_SIZE)
        .initial_connection_window_size(pplx_space_common_grpc::MULTIPLEXED_CONNECTION_WINDOW_BYTES)
        .timeout(REQUEST_TIMEOUT)
        .http2_keep_alive_interval(HTTP2_KEEP_ALIVE_INTERVAL)
        .keep_alive_timeout(KEEP_ALIVE_TIMEOUT))
}

fn client_from_channel(channel: Channel) -> SandboxManagerGrpcClient {
    proto::sandbox_manager_client::SandboxManagerClient::new(wrap_grpc_client_channel(channel))
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("invalid gRPC endpoint URI: {0}")]
    InvalidUri(#[from] tonic::codegen::http::uri::InvalidUri),
    #[error("sandbox-manager transport failed: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error("sandbox-manager connect failed: {0}")]
    Connect(#[from] pplx_space_common_grpc::UdsConnectError),
}

pub use pplx_space_common_grpc::GrpcRetryPolicy;

/// Metadata key on a sandbox-manager `FAILED_PRECONDITION` that names why a
/// restore was refused, for a caller that must tell the refusals apart.
pub const RESTORE_REFUSAL_METADATA_KEY: &str = "x-space-restore-refusal";

/// [`RESTORE_REFUSAL_METADATA_KEY`] value: the control plane refused to choose
/// the sandbox's restore source, since its captures can't be ordered. Terminal:
/// every node asks the same question.
pub const RESTORE_REFUSAL_SOURCE_UNORDERED: &str = "source-unordered";

/// The `FAILED_PRECONDITION` a restore answers when the control plane refused
/// to choose its source ([`RESTORE_REFUSAL_SOURCE_UNORDERED`]).
pub fn restore_source_unordered_status(message: impl Into<String>) -> tonic::Status {
    let mut status = tonic::Status::failed_precondition(message);
    status.metadata_mut().insert(
        RESTORE_REFUSAL_METADATA_KEY,
        tonic::metadata::MetadataValue::from_static(RESTORE_REFUSAL_SOURCE_UNORDERED),
    );
    status
}

/// Whether `status` is [`restore_source_unordered_status`]'s refusal.
pub fn status_is_restore_source_unordered(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::FailedPrecondition
        && status
            .metadata()
            .get(RESTORE_REFUSAL_METADATA_KEY)
            .and_then(|value| value.to_str().ok())
            == Some(RESTORE_REFUSAL_SOURCE_UNORDERED)
}

/// The connect budget [`connect`] spends.
///
/// Re-exported so a caller that carries the budget in its own configuration
/// can default to the shared policy without duplicating its value.
pub const DEFAULT_CONNECT_RETRY_POLICY: GrpcRetryPolicy =
    pplx_space_common_grpc::DEFAULT_GRPC_CONNECT_RETRY_POLICY;

/// Connect to the sbx-manager gRPC service over Unix socket.
pub async fn connect() -> Result<SandboxManagerGrpcClient, ConnectError> {
    connect_with_retry_policy(DEFAULT_CONNECT_RETRY_POLICY).await
}

/// Connect to the sbx-manager gRPC service over Unix socket under a caller-
/// chosen connect retry budget.
///
/// [`connect`] spends the shared default budget. This exists for callers
/// that carry the budget in their own configuration, so a test that runs
/// without a sandbox-manager socket can decline the retries.
pub async fn connect_with_retry_policy(
    retry_policy: GrpcRetryPolicy,
) -> Result<SandboxManagerGrpcClient, ConnectError> {
    let channel = pplx_space_common_grpc::connect_uds_channel_with_endpoint_with_retry(
        "sandbox-manager",
        Path::new(SOCKET_PATH),
        configured_endpoint()?,
        retry_policy,
    )
    .await?;
    Ok(client_from_channel(channel))
}

/// Connect to the sbx-manager gRPC service over one pinned Unix-socket
/// connection that never redials after a disconnect.
///
/// Use this for inspect-then-mutate flows (such as operator discard deletes)
/// where a server restart or rollback between RPCs must fail closed rather
/// than delivering the mutation to a replacement process.
pub async fn connect_single_connection() -> Result<SandboxManagerGrpcClient, ConnectError> {
    connect_single_connection_at(Path::new(SOCKET_PATH)).await
}

/// [`connect_single_connection`] targeting a caller-supplied Unix socket path.
pub async fn connect_single_connection_at(
    socket_path: &Path,
) -> Result<SandboxManagerGrpcClient, ConnectError> {
    let channel = pplx_space_common_grpc::connect_uds_single_connection_with_endpoint(
        "sandbox-manager",
        socket_path,
        configured_endpoint()?,
    )
    .await?;
    Ok(client_from_channel(channel))
}

/// Allow node-owned capture to answer before sandbox-manager's waiter expires.
/// Callers supply the node capture budget without adding node-client dependencies
/// to consumers that only talk to sandbox-manager.
pub const fn memory_clone_capture_wait_timeout(
    node_capture_wait: std::time::Duration,
) -> std::time::Duration {
    node_capture_wait
        .checked_add(std::time::Duration::from_secs(30))
        .expect("memory clone capture timeout overflow")
}

/// A capture-sized channel that cannot be reused for ordinary lifecycle RPCs.
pub struct MemoryCloneClient(SandboxManagerGrpcClient);

impl MemoryCloneClient {
    pub async fn clone_from_donor(
        &mut self,
        request: proto::CloneFromDonorRequest,
    ) -> Result<tonic::Response<proto::CloneFromDonorResponse>, tonic::Status> {
        self.0.clone_from_donor(request).await
    }
}

/// Connect with enough time for capture and clone preparation. Use [`connect`]
/// for subsequent start, pause and cleanup calls, with ordinary request budgets.
/// `node_capture_wait` is the serving node's capture waiter budget.
pub async fn connect_for_memory_clone(
    node_capture_wait: std::time::Duration,
) -> Result<MemoryCloneClient, ConnectError> {
    // Include template/environment lookup and disk preparation after capture.
    let request_timeout = memory_clone_capture_wait_timeout(node_capture_wait)
        .checked_add(std::time::Duration::from_secs(210))
        .expect("memory clone request timeout overflow");
    let channel = pplx_space_common_grpc::connect_uds_channel_with_endpoint_with_retry(
        "sandbox-manager",
        Path::new(SOCKET_PATH),
        configured_endpoint()?.timeout(request_timeout),
        DEFAULT_CONNECT_RETRY_POLICY,
    )
    .await?;
    Ok(MemoryCloneClient(client_from_channel(channel)))
}

/// Dial a fresh, uncached connection to the sandbox-manager socket.
///
/// During a sandbox-manager restart handoff, a shared channel's established
/// HTTP/2 connection can stay pinned to the draining predecessor process
/// while the successor already owns the socket path. Callers replaying a
/// request across the handoff must dial fresh so they reach whichever
/// process currently owns the socket. There is deliberately no connect
/// retry here: the caller's handoff loop owns the retry budget, and a dial
/// failure is proof the request was never transmitted.
pub async fn connect_fresh() -> Result<SandboxManagerGrpcClient, ConnectError> {
    let channel = pplx_space_common_grpc::connect_uds_channel_with_endpoint(
        "sandbox-manager",
        Path::new(SOCKET_PATH),
        configured_endpoint()?,
    )
    .await?;
    Ok(client_from_channel(channel))
}

/// Dial a sandbox-manager socket at `socket_path` with the settings
/// [`connect`] uses, for tests that serve a sandbox-manager of their own.
#[cfg(any(test, feature = "test-support"))]
pub async fn connect_channel_at(socket_path: &Path) -> Result<Channel, ConnectError> {
    Ok(pplx_space_common_grpc::connect_uds_channel_with_endpoint(
        "sandbox-manager",
        socket_path,
        configured_endpoint()?,
    )
    .await?)
}

/// Build an sbx-manager client without opening the Unix socket immediately.
///
/// The lazy channel intentionally uses the same request timeout and HTTP/2
/// keepalive settings as [`connect`]. Individual RPCs surface socket failures.
pub fn lazy() -> SandboxManagerGrpcClient {
    static CLIENT: std::sync::OnceLock<SandboxManagerGrpcClient> = std::sync::OnceLock::new();
    CLIENT.get_or_init(lazy_dedicated).clone()
}

/// Build an sbx-manager client on a connection of its own, opened by its
/// first RPC.
///
/// [`lazy`] hands every caller the same process-wide connection. Each call
/// here returns a separate one with the same settings, for a caller that
/// keeps some of its RPCs apart from the rest.
pub fn lazy_dedicated() -> SandboxManagerGrpcClient {
    let channel = pplx_space_common_grpc::connect_uds_channel_lazy(
        Path::new(SOCKET_PATH),
        configured_endpoint().expect("static endpoint URI is valid"),
    );
    client_from_channel(channel)
}

/// Sandboxes requested per `List` page: one inventory-client round trip.
const LIST_PAGE_SIZE: u32 = {
    let size = pplx_space_rpc_contracts::inventory::READ_BATCH_ITEMS;
    assert!(size <= u32::MAX as usize);
    size as u32
};

/// Which sandboxes a paged [`list_sandboxes`] read asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListSelection {
    /// Every sandbox the caller may observe.
    All,
    /// Only warm-pool members (`pool_template` set). A sandbox-manager that
    /// predates the filter ignores it and lists every sandbox, so the caller
    /// must still classify each row it receives.
    PoolMembers,
}

impl ListSelection {
    fn pool_members_only(self) -> bool {
        self == Self::PoolMembers
    }
}

/// Read every sandbox through paged `List`. Each sandbox present for the whole
/// scan appears exactly once; see the RPC contract for concurrent changes. An
/// empty `next_page_token` ends the scan.
pub async fn list_all_sandboxes(
    client: &mut SandboxManagerGrpcClient,
) -> Result<Vec<proto::SandboxListElement>, tonic::Status> {
    list_sandboxes(client, ListSelection::All).await
}

/// Read the sandboxes `selection` asks for through paged `List`, with the
/// paging contract of [`list_all_sandboxes`].
pub async fn list_sandboxes(
    client: &mut SandboxManagerGrpcClient,
    selection: ListSelection,
) -> Result<Vec<proto::SandboxListElement>, tonic::Status> {
    let mut sandboxes = Vec::new();
    let mut page_token = String::new();
    loop {
        let page = client
            .list(proto::ListRequest {
                page_size: LIST_PAGE_SIZE,
                page_token: page_token.clone(),
                pool_members_only: selection.pool_members_only(),
            })
            .await?
            .into_inner();
        sandboxes.extend(page.sandboxes);
        match next_list_page_token(&page_token, page.next_page_token)? {
            Some(next) => page_token = next,
            None => return Ok(sandboxes),
        }
    }
}

fn next_list_page_token(previous: &str, next: String) -> Result<Option<String>, tonic::Status> {
    if next.is_empty() {
        return Ok(None);
    }
    if next == previous {
        return Err(tonic::Status::internal(
            "sandbox-manager List page cursor did not advance",
        ));
    }
    Ok(Some(next))
}

#[cfg(test)]
mod tests;
