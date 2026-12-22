//! Tells node-manager which sandboxes are in their users' hands and running,
//! so that the node can meter their usage.
//!
//! A sandbox is reported when it becomes `Started`, and every running one again
//! each minute. The repeat recovers a lost report and restarts metering after a
//! node service restarted. Time before a sandbox's first report is not metered.

use std::collections::HashSet;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
use pplx_space_node_mgr_client::proto::ReportSandboxRunningRequest;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::db::{SandboxRow, SharedConnection};
use crate::node_manager_transport::NodeManagerConnector;
use crate::state::SandboxState;

#[cfg(test)]
mod tests;

const RESYNC_INTERVAL: Duration = Duration::from_secs(60);
const REPORT_TIMEOUT: Duration = Duration::from_secs(5);
/// Node-manager probes one VM per report; a stuck one must not hold the rest.
const REPORT_CONCURRENCY: usize = 8;

/// Sandboxes that became `Started` since the worker last looked.
#[derive(Default)]
struct Started {
    ids: Mutex<HashSet<String>>,
    notify: Notify,
}

impl Started {
    fn take(&self) -> HashSet<String> {
        std::mem::take(&mut *self.ids.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

fn started() -> &'static Started {
    static STARTED: OnceLock<Started> = OnceLock::new();
    STARTED.get_or_init(Started::default)
}

/// Call once a transition to `Started` is committed. The worker reads the row
/// again, so a call for one that left the state since does nothing.
pub(crate) fn sandbox_started(sandbox_id: &str) {
    started()
        .ids
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(sandbox_id.to_owned());
    started().notify.notify_one();
}

pub(crate) async fn run(
    db: SharedConnection,
    node_manager: NodeManagerConnector,
    shutdown_token: CancellationToken,
) {
    let mut resync = tokio::time::interval(RESYNC_INTERVAL);
    resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut metered = false;
    loop {
        let resyncing = tokio::select! {
            () = shutdown_token.cancelled() => return,
            _ = resync.tick() => true,
            () = started().notify.notified() => false,
        };
        let ids = started().take();
        let pass = async {
            if resyncing {
                // Asked first, so that a node without metering is never scanned.
                metered = send(&node_manager, ReportSandboxRunningRequest::default())
                    .await
                    .unwrap_or(false);
            }
            if !metered {
                return;
            }
            let db = db.clone();
            let read = tokio::task::spawn_blocking(move || {
                if resyncing {
                    running_sandboxes(&db)
                } else {
                    running_among(&db, &ids)
                }
            });
            match read.await {
                Ok(requests) => metered = report(&node_manager, requests).await,
                Err(error) => tracing::warn!(%error, "usage report read failed"),
            }
        };
        tokio::select! {
            () = shutdown_token.cancelled() => return,
            () = pass => {}
        }
    }
}

fn running_sandboxes(db: &SharedConnection) -> Vec<ReportSandboxRunningRequest> {
    let Ok(db) = crate::node_state_sync::connection_or_signal_failure(db) else {
        return Vec::new();
    };
    match crate::db::scan::all_sandboxes(&db, crate::db::scan::SkipUndecodableRows) {
        Ok(rows) => rows.iter().filter_map(running).collect(),
        Err(error) => {
            tracing::warn!(%error, "failed to list running sandboxes for usage reports");
            Vec::new()
        }
    }
}

fn running_among(db: &SharedConnection, ids: &HashSet<String>) -> Vec<ReportSandboxRunningRequest> {
    ids.iter()
        .filter_map(|id| {
            let db = crate::node_state_sync::connection_or_signal_failure(db).ok()?;
            match crate::db::read::sandbox(&db, id) {
                Ok(row) => row.as_ref().and_then(running),
                Err(error) => {
                    tracing::warn!(sandbox_id = %id, %error, "failed to read sandbox for its usage report");
                    None
                }
            }
        })
        .collect()
}

/// `None` unless the sandbox is running for a user: a pooled VM has none yet.
fn running(row: &SandboxRow) -> Option<ReportSandboxRunningRequest> {
    if row.state.unowned() != Some(SandboxState::Started) || row.pool_template.is_some() {
        return None;
    }
    Some(ReportSandboxRunningRequest {
        sandbox_id: row.id.clone(),
        execution_fence: Some(row.node_execution_fence()?),
    })
}

/// False once node-manager answers that it does not meter usage; the remaining
/// reports are then skipped.
async fn report(
    node_manager: &NodeManagerConnector,
    requests: Vec<ReportSandboxRunningRequest>,
) -> bool {
    let mut replies = futures_util::stream::iter(requests)
        .map(|request| send(node_manager, request))
        .buffer_unordered(REPORT_CONCURRENCY);
    while let Some(metered) = replies.next().await {
        // One sandbox's failure says nothing about the node.
        if metered == Some(false) {
            return false;
        }
    }
    true
}

/// Whether node-manager meters usage, or `None` when it did not say.
async fn send(
    node_manager: &NodeManagerConnector,
    request: ReportSandboxRunningRequest,
) -> Option<bool> {
    let sandbox_id = request.sandbox_id.clone();
    let sent = tokio::time::timeout(REPORT_TIMEOUT, async {
        node_manager
            .connect()
            .await
            .map_err(|error| tonic::Status::unavailable(error.to_string()))?
            .report_sandbox_running(request)
            .await
    })
    .await
    .unwrap_or_else(|_| Err(tonic::Status::deadline_exceeded("usage report timed out")));
    match sent {
        Ok(reply) => Some(reply.into_inner().accounting_enabled),
        // A node-manager from before usage accounting.
        Err(error) if error.code() == tonic::Code::Unimplemented => Some(false),
        Err(error) => {
            // A pause or stop can overtake the row this report came from, and
            // the next resync repeats the report.
            tracing::debug!(sandbox_id, %error, "running sandbox was not reported");
            None
        }
    }
}
