//! Read-only questions the node asks the control plane through ClusterApi,
//! behind one seam so a test can answer them without a server.

use std::time::Duration;

use pplx_space_node_api_client::cluster::ConnectClusterApiError;
use pplx_space_node_api_client::proto::{
    CheckNodeCleanupDispositionRequest, CheckNodeCleanupDispositionResponse,
    GetArtifactBackupLocationRequest, GetArtifactBackupLocationResponse,
};
use tonic::Status;

/// How long one cleanup question may take before it counts as unanswered.
const CLEANUP_QUESTION_TIMEOUT: Duration = Duration::from_secs(10);

/// Why a question went unanswered.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ClusterQuestionError {
    /// The node couldn't connect to cluster-api.
    #[error(transparent)]
    Connect(#[from] ConnectClusterApiError),
    /// Cluster-api answered with an error, or didn't answer in time.
    #[error(transparent)]
    Rpc(#[from] Status),
}

/// The control plane's answers to the node's questions. A caller acts only
/// on an answer it got.
#[async_trait::async_trait]
pub(crate) trait ClusterQuestions: Send + Sync {
    /// `ClusterApi.CheckNodeCleanupDisposition`: whether this node may remove
    /// each leftover it names.
    async fn check_node_cleanup_disposition(
        &self,
        request: CheckNodeCleanupDispositionRequest,
    ) -> Result<CheckNodeCleanupDispositionResponse, ClusterQuestionError>;

    /// `ClusterApi.GetArtifactBackupLocation`: a ready backup of an exact
    /// local artifact, or, for a readiness query, whether there is one.
    async fn get_artifact_backup_location(
        &self,
        request: GetArtifactBackupLocationRequest,
    ) -> Result<GetArtifactBackupLocationResponse, ClusterQuestionError>;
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
    ) -> Result<CheckNodeCleanupDispositionResponse, ClusterQuestionError> {
        let mut client = pplx_space_node_api_client::cluster::connect_from_env().await?;
        Ok(tokio::time::timeout(
            CLEANUP_QUESTION_TIMEOUT,
            client.check_node_cleanup_disposition(request),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("CheckNodeCleanupDisposition timed out"))??
        .into_inner())
    }

    async fn get_artifact_backup_location(
        &self,
        request: GetArtifactBackupLocationRequest,
    ) -> Result<GetArtifactBackupLocationResponse, ClusterQuestionError> {
        let mut client = pplx_space_node_api_client::cluster::connect_from_env().await?;
        Ok(client
            .get_artifact_backup_location(request)
            .await?
            .into_inner())
    }
}
