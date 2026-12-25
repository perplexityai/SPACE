//! node-ctl's report that this node can serve an S3-backed volume
//! (`NodeCtlStatus.serves_s3_volumes`). The node serves one only when every
//! process that holds a part of it says so and the node's device check passes,
//! each from its own answer: the processes roll out separately, so node-ctl's
//! version says nothing about them.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pplx_space_node_mgr_client::NodeManagerGrpcClient;
use pplx_space_node_mgr_client::proto::{
    GetVolumeCapabilitiesRequest as NodeQuestion, GetVolumeCapabilitiesResponse as NodeAnswer,
};
use pplx_space_sbx_mgr_client::SandboxManagerGrpcClient;
use pplx_space_sbx_mgr_client::proto::{
    GetVolumeCapabilitiesRequest as SandboxQuestion, GetVolumeCapabilitiesResponse as SandboxAnswer,
};
use tokio::time::Instant;
use tonic::{Response, Status};

const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);

/// Several of node-api's report intervals, so one lost report changes nothing.
const NODE_API_REPORT_LIFETIME: Duration = Duration::from_secs(60);

/// One reading of every input. `None` is not known: not asked, not answered,
/// or an answer that doesn't say.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct VolumeParts {
    pub(crate) sandbox_manager: Option<bool>,
    pub(crate) node_manager: Option<bool>,
    pub(crate) node_api: Option<bool>,
    pub(crate) device_check: Option<bool>,
}

/// Where node-ctl reads [`VolumeParts`] from. A trait so a test can stand in
/// for the node's processes.
#[tonic::async_trait]
pub(crate) trait VolumePartSources: Send + Sync {
    async fn read(&self) -> VolumeParts;
}

/// The calls node-ctl makes to the node's processes, apart from their answers.
#[tonic::async_trait]
pub(crate) trait VolumeCalls: Send + Sync {
    async fn sandbox_manager(&self) -> Result<Response<SandboxAnswer>, Status>;
    async fn node_manager(&self) -> Result<Response<NodeAnswer>, Status>;
}

/// [`VolumeCalls`] over the node-local sockets.
pub(crate) struct LocalVolumeCalls {
    pub(crate) sandbox_manager: SandboxManagerGrpcClient,
    pub(crate) node_manager: NodeManagerGrpcClient,
}

#[tonic::async_trait]
impl VolumeCalls for LocalVolumeCalls {
    async fn sandbox_manager(&self) -> Result<Response<SandboxAnswer>, Status> {
        self.sandbox_manager
            .clone()
            .get_volume_capabilities(SandboxQuestion {})
            .await
    }

    async fn node_manager(&self) -> Result<Response<NodeAnswer>, Status> {
        self.node_manager
            .clone()
            .get_volume_capabilities(NodeQuestion {})
            .await
    }
}

/// node-api's last report. node-api dials node-ctl, so node-ctl holds what it
/// said, and only for [`NODE_API_REPORT_LIFETIME`]: a node-api that stopped, or
/// that was rolled back to a release which doesn't report, becomes not known.
#[derive(Default)]
pub(crate) struct NodeApiReport(Mutex<Option<(Instant, bool)>>);

impl NodeApiReport {
    pub(crate) fn record(&self, serves_s3_volumes: bool) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) =
            Some((Instant::now(), serves_s3_volumes));
    }

    fn current(&self) -> Option<bool> {
        let report = *self.0.lock().unwrap_or_else(PoisonError::into_inner);
        report
            .filter(|(at, _)| at.elapsed() < NODE_API_REPORT_LIFETIME)
            .map(|(_, serves_s3_volumes)| serves_s3_volumes)
    }
}

/// Asks each process anew and adds what node-api last reported.
pub(crate) struct NodeProcessVolumeParts<C> {
    pub(crate) calls: C,
    pub(crate) node_api: Arc<NodeApiReport>,
}

#[tonic::async_trait]
impl<C: VolumeCalls> VolumePartSources for NodeProcessVolumeParts<C> {
    async fn read(&self) -> VolumeParts {
        let (sandbox_manager, node_manager) = tokio::join!(
            answered(self.calls.sandbox_manager()),
            answered(self.calls.node_manager()),
        );
        VolumeParts {
            sandbox_manager: sandbox_manager.map(|answer| answer.serves_s3_volumes),
            node_manager: node_manager.as_ref().map(|answer| answer.serves_s3_volumes),
            node_api: self.node_api.current(),
            device_check: node_manager.and_then(|answer| answer.device_check),
        }
    }
}

/// The answer, or `None` when the call fails (an older process has no such RPC)
/// or takes longer than [`ANSWER_TIMEOUT`].
async fn answered<T>(call: impl Future<Output = Result<Response<T>, Status>>) -> Option<T> {
    tokio::time::timeout(ANSWER_TIMEOUT, call)
        .await
        .ok()?
        .ok()
        .map(Response::into_inner)
}

/// Whether the node serves an S3-backed volume: every input is `Some(true)`.
pub(crate) fn serves_s3_volumes(parts: VolumeParts) -> bool {
    let VolumeParts {
        sandbox_manager,
        node_manager,
        node_api,
        device_check,
    } = parts;
    [sandbox_manager, node_manager, node_api, device_check]
        .into_iter()
        .all(|input| input == Some(true))
}

#[cfg(test)]
mod tests;
