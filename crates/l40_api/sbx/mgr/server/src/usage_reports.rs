//! Tells node-manager which sandboxes are in their users' hands and running,
//! so that the node can meter their usage.
//!
//! A sandbox is reported when it becomes `Started`, and every running one again
//! each minute. The repeat recovers a lost report and restarts metering after a
//! node service restarted. Time before a sandbox's first report is not metered.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
use pplx_space_node_mgr_client::execution_fence::ExecutionFence;
use pplx_space_node_mgr_client::proto::ReportSandboxRunningRequest;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::db::scan::RunningExecution;
use crate::db::{SharedConnection, read, scan};
use crate::node_manager_transport::NodeManagerConnector;
use crate::node_state_sync::connection_or_signal_failure;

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
    fn add(&self, sandbox_id: &str) {
        self.ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(sandbox_id.to_owned());
        self.notify.notify_one();
    }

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
    started().add(sandbox_id);
}

#[cfg(test)]
pub(crate) fn take_started() -> HashSet<String> {
    started().take()
}

pub(crate) async fn run(
    db: SharedConnection,
    node_manager: NodeManagerConnector,
    shutdown_token: CancellationToken,
) {
    Reporter::new(db, node_manager, started())
        .run(shutdown_token)
        .await;
}

struct Reporter<'a> {
    db: SharedConnection,
    node_manager: NodeManagerConnector,
    started: &'a Started,
    /// Node-manager last said that it does not meter, so starts are not sent.
    /// Only the resync writes it, before it reads the store: a start skipped
    /// because of it is in the first read after metering is turned on.
    unmetered: AtomicBool,
}

impl<'a> Reporter<'a> {
    fn new(db: SharedConnection, node_manager: NodeManagerConnector, started: &'a Started) -> Self {
        Self {
            db,
            node_manager,
            started,
            unmetered: AtomicBool::new(false),
        }
    }

    async fn run(&self, shutdown_token: CancellationToken) {
        // Apart, so that a new sandbox never waits for a pass over a busy node.
        tokio::select! {
            () = shutdown_token.cancelled() => {}
            () = self.resync() => {}
            () = self.report_started() => {}
        }
    }

    async fn resync(&self) {
        let mut ticks = tokio::time::interval(RESYNC_INTERVAL);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            // Asked first, so that a node without metering is never scanned.
            if self.probe().await {
                let running = self
                    .read(|db| {
                        let Ok(db) = connection_or_signal_failure(db) else {
                            return Vec::new();
                        };
                        scan::running_executions(&db).unwrap_or_else(|error| {
                            tracing::warn!(%error, "failed to list running sandboxes for usage reports");
                            Vec::new()
                        })
                    })
                    .await;
                if !report(&self.node_manager, running).await {
                    self.unmetered.store(true, Ordering::SeqCst);
                }
            }
        }
    }

    /// Whether node-manager says that it meters. No answer says nothing about
    /// metering, so it leaves `unmetered` as it was.
    async fn probe(&self) -> bool {
        let metered = send(&self.node_manager, ReportSandboxRunningRequest::default()).await;
        if let Some(metered) = metered {
            self.unmetered.store(!metered, Ordering::SeqCst);
        }
        metered == Some(true)
    }

    async fn report_started(&self) {
        loop {
            self.started.notify.notified().await;
            let ids = self.started.take();
            if self.unmetered.load(Ordering::SeqCst) {
                continue;
            }
            let running = self
                .read(move |db| ids.iter().filter_map(|id| read_one(db, id)).collect())
                .await;
            // The resync keeps track of whether the node meters.
            report(&self.node_manager, running).await;
        }
    }

    async fn read(
        &self,
        read: impl FnOnce(&SharedConnection) -> Vec<RunningExecution> + Send + 'static,
    ) -> Vec<RunningExecution> {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || read(&db))
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "usage report read failed");
                Vec::new()
            })
    }
}

/// Holds the connection for this one read, so that a long list of sandboxes
/// does not keep lifecycle work from it.
fn read_one(db: &SharedConnection, sandbox_id: &str) -> Option<RunningExecution> {
    let db = connection_or_signal_failure(db).ok()?;
    read::running_execution(&db, sandbox_id).unwrap_or_else(|error| {
        tracing::warn!(sandbox_id, %error, "failed to read sandbox for its usage report");
        None
    })
}

/// Clears an owner that cannot be replaced: unknown is better than the previous
/// one.
pub(crate) fn save_owner(db: &crate::db::Connection, id: &str, owner: &str) {
    if crate::db::set_usage_owner(db, id, owner).is_err()
        && crate::db::set_usage_owner(db, id, None::<&str>).is_err()
    {
        tracing::warn!("could not persist or clear sandbox usage owner");
    }
}

fn request(running: RunningExecution) -> ReportSandboxRunningRequest {
    ReportSandboxRunningRequest {
        sandbox_id: running.sandbox_id,
        usage_owner_json: running.usage_owner_json,
        execution_fence: Some(ExecutionFence::new(running.execution, None).into()),
    }
}

/// False once node-manager answers that it does not meter usage; the remaining
/// reports are then skipped.
async fn report(node_manager: &NodeManagerConnector, running: Vec<RunningExecution>) -> bool {
    let mut replies = futures_util::stream::iter(running)
        .map(|running| send(node_manager, request(running)))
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
