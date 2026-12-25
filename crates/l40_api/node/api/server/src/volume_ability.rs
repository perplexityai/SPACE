//! node-api's report to node-ctl about serving an S3-backed volume.

use std::time::Duration;

use pplx_space_node_api_client::NodeCtlLazyClient;
use pplx_space_node_api_client::proto::ReportVolumeCapabilityRequest;
use tokio_util::sync::CancellationToken;
use tonic::Request;

/// Whether node-api holds its part of serving an S3-backed volume. Set it only
/// in a build whose worker API accepts a request for such a volume and passes
/// it to sandbox-manager whole, and refuses what it cannot pass.
const SERVES_S3_VOLUMES: bool = false;

/// Well inside the time node-ctl keeps a report.
const REPORT_INTERVAL: Duration = Duration::from_secs(15);

fn report() -> ReportVolumeCapabilityRequest {
    ReportVolumeCapabilityRequest {
        serves_s3_volumes: SERVES_S3_VOLUMES,
    }
}

/// Report to node-ctl until shutdown. A failed report is sent again at the next
/// interval; until one arrives node-ctl takes node-api's part as not known.
pub(crate) async fn report_to_node_ctl(mut client: NodeCtlLazyClient, shutdown: CancellationToken) {
    let reports = async {
        let mut interval = tokio::time::interval(REPORT_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            if let Err(error) = client
                .report_volume_capability(Request::new(report()))
                .await
            {
                tracing::debug!(%error, "failed to report volume capability to node-ctl");
            }
        }
    };
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = reports => {}
    }
}

#[cfg(test)]
mod tests;
