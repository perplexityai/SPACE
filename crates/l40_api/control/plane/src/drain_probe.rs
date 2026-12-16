//! Shared v2 drain-preview probe contract and startup settings held in
//! [`crate::routes::AppState`] and implemented by the admin API's drain routes.

use axum::{Json, http::StatusCode};
use pplx_space_rpc_contracts::drain_node_signals::{
    DRAIN_CALL_IN_PROGRESS_MARKER, PREVIEW_EVIDENCE_ERROR_METADATA, PREVIEW_NODE_READ_FAILED,
    PREVIEW_ORPHAN_INVENTORY_INCOMPLETE, PREVIEW_RECHECK_REQUIRED,
};

use crate::controllers::substrate::Substrate;

/// Whether worker cold-boot restore from a `disk`-pinned `suspended` sandbox is
/// supported in this build.
pub const DISK_PINNED_RESTORE_SUPPORTED: bool = false;

/// The flag that lets `:drain` start a v2 drain
/// ([`crate::controllers::DrainV2Switch`]). The API's stop gate doesn't read
/// it: it follows the drain a node records.
pub const DRAIN_V2_ENABLED_ENV: &str = crate::controllers::DrainV2Switch::ENV;

/// The environment variable that bounds how many nodes v2 drains evacuate
/// at once.
pub const DRAIN_V2_MAX_EVACUATING_NODES_ENV: &str = "SPACE_DRAIN_V2_MAX_EVACUATING_NODES";

/// How many nodes v2 drains evacuate at once by default
/// ([`DRAIN_V2_MAX_EVACUATING_NODES_ENV`]).
pub const DEFAULT_DRAIN_V2_MAX_EVACUATING_NODES: usize = 4;

/// The largest cap [`DRAIN_V2_MAX_EVACUATING_NODES_ENV`] may set.
pub const MAX_DRAIN_V2_MAX_EVACUATING_NODES: usize = 1024;

/// How long the `PreviewDrainNode` call waits for the node's answer, once
/// connected.
pub const DRAIN_NODE_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// How long a caller is told to wait when another drain preview is in flight.
pub const DRAIN_PREVIEW_BUSY_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(5);

/// Reason code for an orphaned VM-activation seal on a node without an active v2 drain.
pub const ORPHANED_SEAL_REASON: &str = "orphaned_seal";

/// The cap `raw`, [`DRAIN_V2_MAX_EVACUATING_NODES_ENV`]'s value, sets.
pub fn drain_v2_max_evacuating_nodes(enabled: bool, raw: Option<&str>) -> Result<usize, String> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_DRAIN_V2_MAX_EVACUATING_NODES);
    };
    let cap = raw
        .trim()
        .parse::<usize>()
        .ok()
        .filter(|cap| (1..=MAX_DRAIN_V2_MAX_EVACUATING_NODES).contains(cap))
        .ok_or_else(|| {
            format!(
                "{DRAIN_V2_MAX_EVACUATING_NODES_ENV} must be a number from 1 to \
                 {MAX_DRAIN_V2_MAX_EVACUATING_NODES}, not {raw:?}"
            )
        });
    match cap {
        Err(error) if !enabled => {
            tracing::warn!(
                %error,
                "{DRAIN_V2_ENABLED_ENV} is off, so the invalid evacuation cap is ignored"
            );
            Ok(DEFAULT_DRAIN_V2_MAX_EVACUATING_NODES)
        }
        cap => cap,
    }
}

/// Why a drain preview got no answer from the node.
#[derive(Clone, Debug, thiserror::Error)]
pub enum DrainPreviewError {
    /// A read of the node's rows from the admin API's database ran out of time.
    #[error("{0}")]
    DatabaseTimeout(String),
    /// The node's node-api couldn't be reached, or the call timed out.
    #[error("{0}")]
    Unreachable(String),
    /// The node's node-api or sandbox-manager predates the preview.
    #[error("{0}")]
    Unsupported(String),
    /// Another preview was in progress on the node.
    #[error("{0}")]
    Busy(String),
    /// The node is sealed against VM activations.
    #[error("{0}")]
    Sealed(String),
    /// The node answered without a report.
    #[error("the node answered the drain preview without a report")]
    NoReport,
    /// The node refused or failed the preview otherwise.
    #[error("{0}")]
    Failed(tonic::Status),
}

impl DrainPreviewError {
    /// Classifies a tonic status returned by `PreviewDrainNode`.
    pub fn from_status(status: tonic::Status) -> Self {
        match status.code() {
            tonic::Code::Aborted if status.message().contains(DRAIN_CALL_IN_PROGRESS_MARKER) => {
                Self::Busy(format!(
                    "another drain preview is in progress on the node; retry shortly: {status}"
                ))
            }
            _ if crate::controllers::is_activation_sealed(&status) => {
                Self::Sealed(status.message().to_owned())
            }
            _ if matches!(
                preview_evidence_error(&status),
                Some(
                    PREVIEW_ORPHAN_INVENTORY_INCOMPLETE
                        | PREVIEW_NODE_READ_FAILED
                        | PREVIEW_RECHECK_REQUIRED
                )
            ) =>
            {
                Self::Failed(status)
            }
            tonic::Code::Unimplemented => Self::Unsupported(format!(
                "the node's sandbox-manager or node-api doesn't support drain previews: {status}"
            )),
            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => {
                Self::Unreachable(format!("the node didn't answer: {status}"))
            }
            _ if timed_out(&status) => {
                Self::Unreachable(format!("the node didn't answer in time: {status}"))
            }
            _ => Self::Failed(status),
        }
    }

    /// How long a caller is told to wait before retrying a refusal.
    pub const fn retry_after(&self) -> Option<std::time::Duration> {
        match self {
            Self::Busy(_) => Some(DRAIN_PREVIEW_BUSY_RETRY_AFTER),
            _ => None,
        }
    }

    /// HTTP error response for the admin drain-preview route.
    pub fn response(&self) -> (StatusCode, Json<serde_json::Value>) {
        let (status, reason, error) = match self {
            Self::DatabaseTimeout(message) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "database_timeout",
                message.clone(),
            ),
            Self::Unreachable(message) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "node_unreachable",
                format!("node unreachable: {message}"),
            ),
            Self::Unsupported(message) => (
                StatusCode::NOT_IMPLEMENTED,
                "node_version_unsupported",
                message.clone(),
            ),
            Self::Busy(message) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "node_busy",
                message.clone(),
            ),
            Self::Sealed(message) => (
                StatusCode::CONFLICT,
                ORPHANED_SEAL_REASON,
                format!(
                    "the node is sealed against VM activations, but no v2 drain of it is \
                     recorded: an orphaned seal. With drain v2 enabled and no `refusals` listed, \
                     `:drain {{engine: v2, hold_seconds: N}}` then `:undrain` heals it. \
                     Otherwise, send the node a `DrainNode` cancel under the generation it is \
                     sealed under (docs/troubleshooting.md, 'An orphaned seal'). The node said: \
                     {message}"
                ),
            ),
            Self::NoReport => (
                StatusCode::SERVICE_UNAVAILABLE,
                "node_report_missing",
                format!("{self}: what a drain would find on it is unknown"),
            ),
            Self::Failed(status) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "node_preview_failed",
                format!("drain preview failed: {status}"),
            ),
        };
        (
            status,
            Json(serde_json::json!({
                "error": error,
                "reason": reason,
            })),
        )
    }
}

fn timed_out(status: &tonic::Status) -> bool {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if error.is::<tonic::TimeoutExpired>() {
            return true;
        }
        source = error.source();
    }
    false
}

fn preview_evidence_error(status: &tonic::Status) -> Option<&str> {
    status
        .metadata()
        .get(PREVIEW_EVIDENCE_ERROR_METADATA)
        .and_then(|value| value.to_str().ok())
}

/// A node's answer to [`V2DrainProbe::preview`].
pub type V2DrainPreview<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<
                    pplx_space_sbx_mgr_client::proto::PreviewDrainNodeResponse,
                    DrainPreviewError,
                >,
            > + Send
            + 'a,
    >,
>;

/// The `PreviewDrainNode` call the node page and `:drain`'s up-front
/// stopped-sandbox check ask for.
pub trait V2DrainProbe: Send + Sync {
    /// The node's answer to `PreviewDrainNode`.
    fn preview<'a>(
        &'a self,
        substrate: &'a Substrate,
        target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a>;

    /// The readiness GET needs a complete inventory; drain-start does not.
    fn preview_readiness<'a>(
        &'a self,
        substrate: &'a Substrate,
        target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        self.preview(substrate, target)
    }
}

/// [`V2DrainProbe`] through the node's internal node-api.
pub struct NodeApiV2DrainProbe;

impl V2DrainProbe for NodeApiV2DrainProbe {
    fn preview<'a>(
        &'a self,
        substrate: &'a Substrate,
        target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        Box::pin(probe_preview(substrate, target, false))
    }

    fn preview_readiness<'a>(
        &'a self,
        substrate: &'a Substrate,
        target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        Box::pin(probe_preview(substrate, target, true))
    }
}

async fn probe_preview(
    substrate: &Substrate,
    target: &crate::controllers::substrate::OwnedNodeApiTarget,
    include_orphan_inventory: bool,
) -> Result<pplx_space_sbx_mgr_client::proto::PreviewDrainNodeResponse, DrainPreviewError> {
    let mut client = crate::controllers::substrate::connect_internal_node_api_client_for_target(
        substrate,
        &target.as_target(),
        DRAIN_NODE_PROBE_TIMEOUT,
    )
    .await
    .map_err(|error| DrainPreviewError::Unreachable(error.to_string()))?;
    client
        .preview_drain_node(pplx_space_sbx_mgr_client::proto::PreviewDrainNodeRequest {
            include_orphan_inventory,
        })
        .await
        .map(tonic::Response::into_inner)
        .map_err(DrainPreviewError::from_status)
}
