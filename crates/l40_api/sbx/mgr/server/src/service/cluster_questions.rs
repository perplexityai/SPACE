//! Read-only questions the node asks the control plane through ClusterApi,
//! behind one seam so a test can answer them without a server.

use std::time::Duration;

use pplx_space_node_api_client::proto::{
    CheckNodeCleanupDispositionRequest, CheckNodeCleanupDispositionResponse,
};
use tonic::Status;

/// How long one question may take before it counts as unanswered.
const QUESTION_TIMEOUT: Duration = Duration::from_secs(10);

/// The control plane's answers to the node's questions. Every error means
/// unanswered: a caller acts only on an answer it got.
#[async_trait::async_trait]
pub(crate) trait ClusterQuestions: Send + Sync {
    /// `ClusterApi.CheckNodeCleanupDisposition`: whether this node may remove
    /// each leftover it names.
    async fn check_node_cleanup_disposition(
        &self,
        request: CheckNodeCleanupDispositionRequest,
    ) -> Result<CheckNodeCleanupDispositionResponse, Status>;
}

/// The node's own ClusterApi client, connected from its environment
/// ([`pplx_space_node_api_client::cluster::connect_from_env`]) for each
/// question, as the backup paths connect.
pub(crate) struct ClusterApiQuestions;

#[async_trait::async_trait]
impl ClusterQuestions for ClusterApiQuestions {
    async fn check_node_cleanup_disposition(
        &self,
        request: CheckNodeCleanupDispositionRequest,
    ) -> Result<CheckNodeCleanupDispositionResponse, Status> {
        let mut client = pplx_space_node_api_client::cluster::connect_from_env()
            .await
            .map_err(|error| Status::unavailable(format!("can't reach cluster-api: {error}")))?;
        tokio::time::timeout(
            QUESTION_TIMEOUT,
            client.check_node_cleanup_disposition(request),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("CheckNodeCleanupDisposition timed out"))?
        .map(tonic::Response::into_inner)
    }
}
