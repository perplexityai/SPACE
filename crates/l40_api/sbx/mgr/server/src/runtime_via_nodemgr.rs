use pplx_space_node_mgr_client::proto::{
    ExecutionFence, GetVmStateExclusiveRequest, GetVmStateRequest, VmState as WireVmState,
};
use pplx_space_sandbox_model::SandboxId;

use pplx_space_node_runtime_core::vm_state::VmState;
use std::time::Duration;

use crate::node_manager_transport::NodeManagerConnector;

const VM_STATE_RPC_TIMEOUT: Duration = Duration::from_millis(500);

#[derive(Debug, thiserror::Error)]
pub(crate) enum RuntimeStateReadError {
    // Peer messages may include untrusted VM responses. Keep diagnostics finite.
    #[error("node-manager runtime state read failed (status {:?})", .0.code())]
    Rpc(#[from] tonic::Status),
    #[error("node-manager returned unsupported VM state {0}")]
    UnsupportedState(i32),
    #[error("node-manager runtime state read timed out after {timeout_ms} ms")]
    Timeout { timeout_ms: u64 },
}

impl RuntimeStateReadError {
    /// Whether the read ran out of time, here or in node-manager, whose own
    /// Firecracker deadline answers `DEADLINE_EXCEEDED` before ours expires.
    pub(crate) fn is_timeout(&self) -> bool {
        match self {
            Self::Timeout { .. } => true,
            Self::Rpc(status) => status.code() == tonic::Code::DeadlineExceeded,
            Self::UnsupportedState(_) => false,
        }
    }
}

async fn get_vm_state_inner(
    sandbox_id: SandboxId,
    node_manager: &NodeManagerConnector,
) -> Result<VmState, RuntimeStateReadError> {
    // Reuse the reconnecting channel; the outer read deadline also covers
    // channel readiness after a node-manager restart.
    let mut client = node_manager.lazy();
    // Every caller handles a failed read itself, as a health observation, a
    // warning or another poll, so a dial that finds node-manager restarting
    // is not also an error of its client trace.
    let mut request = tonic::Request::new(GetVmStateRequest {
        sandbox_id: sandbox_id.to_string(),
    });
    pplx_space_common_grpc::ExpectedConnectFailure.mark(&mut request);
    let response = client.get_vm_state(request).await?.into_inner();
    domain_vm_state(response.state(), response.state)
}

fn domain_vm_state(state: WireVmState, raw: i32) -> Result<VmState, RuntimeStateReadError> {
    match state {
        WireVmState::NotStarted => Ok(VmState::NotStarted),
        WireVmState::Running => Ok(VmState::Running),
        WireVmState::Paused => Ok(VmState::Paused),
        WireVmState::Shutdown => Ok(VmState::Shutdown),
        WireVmState::Unspecified => Err(RuntimeStateReadError::UnsupportedState(raw)),
    }
}

async fn get_vm_state_exclusive_inner(
    sandbox_id: SandboxId,
    execution_fence: ExecutionFence,
    node_manager: &NodeManagerConnector,
) -> Result<VmState, RuntimeStateReadError> {
    let mut client = node_manager.lazy();
    let mut request = tonic::Request::new(GetVmStateExclusiveRequest {
        sandbox_id: sandbox_id.to_string(),
        execution_fence: Some(execution_fence),
    });
    pplx_space_common_grpc::ExpectedConnectFailure.mark(&mut request);
    let response = client.get_vm_state_exclusive(request).await?.into_inner();
    domain_vm_state(response.state(), response.state)
}

async fn bounded_vm_state_read<F>(
    read: F,
    timeout: Duration,
) -> Result<VmState, RuntimeStateReadError>
where
    F: std::future::Future<Output = Result<VmState, RuntimeStateReadError>>,
{
    tokio::time::timeout(timeout, read)
        .await
        .map_err(|_| RuntimeStateReadError::Timeout {
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
        })?
}

pub(crate) async fn get_vm_state(
    sandbox_id: SandboxId,
    node_manager: &NodeManagerConnector,
) -> Result<VmState, RuntimeStateReadError> {
    bounded_vm_state_read(
        get_vm_state_inner(sandbox_id, node_manager),
        VM_STATE_RPC_TIMEOUT,
    )
    .await
}

/// The VM state node-manager reads for `execution_fence` while no other
/// node-manager work on the sandbox is in flight. A busy sandbox, a fence
/// mismatch and a node-manager without the RPC are errors. Node-manager
/// refuses a busy sandbox without waiting and bounds its read as it bounds
/// `GetVmState`, so this shares that read's deadline.
pub(crate) async fn get_vm_state_exclusive(
    sandbox_id: SandboxId,
    execution_fence: ExecutionFence,
    node_manager: &NodeManagerConnector,
) -> Result<VmState, RuntimeStateReadError> {
    bounded_vm_state_read(
        get_vm_state_exclusive_inner(sandbox_id, execution_fence, node_manager),
        VM_STATE_RPC_TIMEOUT,
    )
    .await
}

#[cfg(test)]
mod tests;
