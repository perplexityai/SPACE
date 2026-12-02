//! The node-api clients the substrate uses, which `pplx-space-node-api-client`
//! owns, and the dials that find a node through a [`SubstrateAdapter`].

use super::*;

pub use pplx_space_node_api_client::connected::{
    ALB_IDLE_TIMEOUT_SECS, BLOCKING_WAIT_MARGIN_SECS, BUILDER_BEARER_TOKEN, BuilderClient,
    NODE_RPC_BLOCKING_BUDGET, NODE_RPC_TIMEOUT, NODE_RPC_TIMEOUT_SECS, RuntimeClient,
    RuntimeInternalClient, connect_builder, connect_worker, connect_worker_internal,
    node_api_channel, node_api_connect_endpoint, node_api_endpoint,
    require_activation_policy_support, retrying_worker_node_api,
};
use pplx_space_node_api_client::connected::{InvalidNodeApiEndpoint, NodeApiCallError};
#[cfg(feature = "kubernetes")]
pub use pplx_space_node_api_client::connected::{
    KeptCallReport, SLOW_KEPT_CALL, SlowKeptCall, connect_worker_watched,
    connect_worker_watched_with,
};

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
