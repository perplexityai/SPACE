//! The node-api clients the substrate uses, which `pplx-space-node-api-client`
//! owns, and the dials that find a node through a [`SubstrateAdapter`].

use super::*;

pub use pplx_space_node_api_client::connected::{
    BUILDER_BEARER_TOKEN, BuilderClient, KeptCallReport, RuntimeClient, RuntimeInternalClient,
    SLOW_KEPT_CALL, SlowKeptCall, connect_builder, connect_worker, connect_worker_internal,
    connect_worker_watched, connect_worker_watched_with, node_api_channel,
    node_api_connect_endpoint, node_api_endpoint, require_activation_policy_support,
    retrying_worker_node_api,
};
use pplx_space_node_api_client::connected::{InvalidNodeApiEndpoint, NodeApiCallError};

/// Per-request node-RPC channel timeout (the tonic `Endpoint::timeout` on
/// worker/guest channels). This — NOT the ALB — is the binding internal cut
/// behind the create/restore latency cliff: a slow-but-not-stuck node RPC that
/// rides up to it is severed by tonic as `Code::Cancelled`, which surfaces as
/// an opaque HTTP 408 with no sandbox id and no retry semantics. Every API-side
/// blocking wait must finish, *and* a structured retryable response must flush,
/// below it. (The ECW ALB idle timeout is far higher — see
/// [`ALB_IDLE_TIMEOUT_SECS`] — so the ALB is not the binding constraint.)
///
/// The 150s timeout leaves a 135s blocking budget after reserving 15s for
/// completing the response.
///
/// The value comes from `rpc-contracts`'s `restore_ownership` module, which
/// compile-asserts that the restore execution-ownership window outlives it.
/// The Direct and Kubernetes restore lease claims pass this timeout as their
/// lease TTL, and other crates derive their own timeouts and windows from the
/// module, so a future timeout bump reaches every use of it and fails the
/// build if it would reach the ownership window.
pub const NODE_RPC_TIMEOUT: Duration =
    pplx_space_rpc_contracts::restore_ownership::NODE_RPC_TIMEOUT;

pub const NODE_RPC_TIMEOUT_SECS: u64 = NODE_RPC_TIMEOUT.as_secs();

/// Headroom below [`NODE_RPC_TIMEOUT`] for the API poll loop / wait wrapper to
/// detect exhaustion and return a structured, retryable response (carrying the
/// sandbox id + `Retry-After`) before tonic severs the channel with a bare
/// `Cancelled` 408.
pub const BLOCKING_WAIT_MARGIN_SECS: u64 = 15;

/// API-side blocking-wait budget for create/restore/wake/access, held below
/// [`NODE_RPC_TIMEOUT`] so a slow wait surfaces as a structured retryable
/// `SubstrateError::Timeout` before the per-request channel timeout fires. The
/// single budget every blocking lifecycle wait is sized against.
///
/// `pub` (not `pub(crate)`) so out-of-crate callers that pass a
/// `ready_timeout` — e.g. the cluster-controller's node-drain restore —
/// can report the effective (clamped) per-attempt wait instead of
/// hand-copying this value into comments and logs.
pub const NODE_RPC_BLOCKING_BUDGET: Duration =
    Duration::from_secs(NODE_RPC_TIMEOUT_SECS - BLOCKING_WAIT_MARGIN_SECS);

/// The ECW ALB idle timeout (`idle_timeout.timeout_seconds`), set via the AWS
/// LB controller annotation on the deployment's Ingress. It is the OUTER
/// ceiling, far above the node-RPC
/// timeout — documented here so the hierarchy is explicit and version-checked;
/// keep it in sync with the Helm values. The static assert pins
/// `NODE_RPC_TIMEOUT < ALB idle`, so the binding cut can never silently exceed
/// the gateway.
pub const ALB_IDLE_TIMEOUT_SECS: u64 = 1800;

const _: () = assert!(
    NODE_RPC_TIMEOUT_SECS < ALB_IDLE_TIMEOUT_SECS,
    "node-RPC channel timeout must stay below the ALB idle timeout",
);

impl From<NodeApiCallError> for ControllerError {
    fn from(error: NodeApiCallError) -> Self {
        match error {
            NodeApiCallError::Unavailable(message) => Self::service_unavailable(message),
            NodeApiCallError::Transport(error) => Self::node_api_transport(error),
        }
    }
}

impl From<InvalidNodeApiEndpoint> for SubstrateError {
    fn from(error: InvalidNodeApiEndpoint) -> Self {
        Self::Failed {
            message: error.to_string(),
        }
    }
}

impl From<InvalidNodeApiEndpoint> for ControllerError {
    fn from(error: InvalidNodeApiEndpoint) -> Self {
        SubstrateError::from(error).into()
    }
}

impl From<InvalidNodeApiEndpoint> for DurableSnapshotError {
    fn from(error: InvalidNodeApiEndpoint) -> Self {
        SubstrateError::from(error).into()
    }
}

pub async fn connect_node_api_client_for_target<A>(
    substrate: &A,
    target: &NodeApiTarget<'_>,
    request_timeout: Duration,
) -> Result<(String, RuntimeClient), SubstrateError>
where
    A: SubstrateAdapter + ?Sized,
{
    let endpoint_addr = substrate.resolve_node_api_endpoint(target).await?;
    let endpoint = node_api_endpoint(&endpoint_addr, Duration::from_secs(3), request_timeout)?;
    let client = connect_worker(endpoint)
        .await
        .map_err(|err| SubstrateError::Unavailable {
            message: format!("node-api not reachable at {endpoint_addr}: {err}"),
        })?;
    Ok((endpoint_addr, client))
}

/// The internal (control-plane) node-api client of the node `target` names,
/// for the RPCs only the control plane may call, such as `DrainNode`.
pub async fn connect_internal_node_api_client_for_target<A>(
    substrate: &A,
    target: &NodeApiTarget<'_>,
    request_timeout: Duration,
) -> Result<RuntimeInternalClient, SubstrateError>
where
    A: SubstrateAdapter + ?Sized,
{
    let endpoint_addr = substrate.resolve_node_api_endpoint(target).await?;
    let endpoint = node_api_endpoint(&endpoint_addr, Duration::from_secs(3), request_timeout)?;
    connect_worker_internal(endpoint)
        .await
        .map_err(|err| SubstrateError::Unavailable {
            message: format!("node-api not reachable at {endpoint_addr}: {err}"),
        })
}

pub async fn connect_retrying_node_api_client_for_target<A>(
    substrate: &A,
    target: &NodeApiTarget<'_>,
    request_timeout: Duration,
) -> Result<(String, NodeApiClient), SubstrateError>
where
    A: SubstrateAdapter + ?Sized,
{
    let endpoint_addr = substrate.resolve_node_api_endpoint(target).await?;
    let client = retrying_worker_node_api(&endpoint_addr, request_timeout)?;
    Ok((endpoint_addr, client))
}

#[cfg(test)]
mod tests;
