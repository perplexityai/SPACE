//! Bounded synchronous database and filesystem execution for service callers.
//!
//! Transactions stay inside one closure. An admitted RPC's drain lease follows
//! blocking work even if its waiter disappears. Callers must also move any
//! operation-specific exclusion guards into the closure when cancellation
//! could otherwise release them before the work finishes.
//! Bulk artifact work has a separate budget: a slow copy or directory removal
//! must not occupy the slots used by cleanup admission and completion.

use std::sync::Arc;
use std::time::Duration;

use tonic::Status;

use super::SandboxManagerService;

pub(super) const ARTIFACT_IO_CONCURRENCY: usize = 2;
/// Separate budget for lightweight snapshot-directory metadata probes so bulk
/// artifact copies or removals cannot block retention checks or teardown.
pub(super) const SNAPSHOT_PROBE_IO_CONCURRENCY: usize = 8;
/// End-to-end budget (permit wait + blocking scan) for snapshot metadata
/// probes, strictly below Kubernetes's 2s node-delete admission wait.
pub(super) const SNAPSHOT_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

impl SandboxManagerService {
    #[cfg(test)]
    fn wait_snapshot_probe_stall(&self) {
        if let Some(tok) = self.snapshot_probe_stall.lock().unwrap().clone() {
            tokio::runtime::Handle::current().block_on(tok.cancelled());
        }
    }

    #[cfg(not(test))]
    fn wait_snapshot_probe_stall(&self) {}

    pub(super) async fn blocking_artifact_io<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Self) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        self.run_blocking_io(Arc::clone(&self.artifact_io), operation)
            .await
    }

    pub(super) async fn blocking_snapshot_probe_io<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Self) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        tokio::time::timeout(
            SNAPSHOT_PROBE_TIMEOUT,
            self.run_blocking_io(Arc::clone(&self.snapshot_probe_io), move |service| {
                service.wait_snapshot_probe_stall();
                operation(service)
            }),
        )
        .await
        .map_err(|_| Status::unavailable("snapshot probe timed out; retry"))?
    }

    pub(super) async fn probe_restore_upgrade_backup_bounded(
        &self,
        sandbox_id: &str,
    ) -> Result<Result<bool, String>, Status> {
        let snapshots_dir = self.cache_root().join(sandbox_id).join("snapshots");
        match tokio::time::timeout(
            SNAPSHOT_PROBE_TIMEOUT,
            self.run_blocking_io(Arc::clone(&self.snapshot_probe_io), move |service| {
                service.wait_snapshot_probe_stall();
                Ok(
                    super::eviction::has_unretired_restore_upgrade_backup(&snapshots_dir).map_err(
                        |error| {
                            format!(
                                "inspect {} for restore-upgrade backups failed: {error}",
                                snapshots_dir.display()
                            )
                        },
                    ),
                )
            }),
        )
        .await
        {
            Ok(Ok(probe)) => Ok(probe),
            Ok(Err(status)) => Err(status),
            Err(_) => Ok(Err("snapshot probe timed out; retry".to_owned())),
        }
    }

    /// Non-blocking best-effort probe for legacy suspend-retention `State`
    /// reads: never waits when probe permits are busy, bounds scan execution,
    /// and never fails `State` on an unreadable or slow snapshot directory.
    pub(super) async fn probe_restore_upgrade_backup_best_effort(&self, sandbox_id: &str) -> bool {
        let Ok(permit) = Arc::clone(&self.snapshot_probe_io).try_acquire_owned() else {
            return false;
        };
        let snapshots_dir = self.cache_root().join(sandbox_id).join("snapshots");
        tokio::time::timeout(
            SNAPSHOT_PROBE_TIMEOUT,
            self.run_blocking_io_with_permit(permit, move |service| {
                service.wait_snapshot_probe_stall();
                Ok(
                    super::eviction::has_unretired_restore_upgrade_backup(&snapshots_dir)
                        .unwrap_or(false),
                )
            }),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or(false)
    }

    pub(super) async fn storage<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&crate::db::Connection) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        self.blocking_io(move |service| {
            let db = service.db_conn()?;
            operation(&db)
        })
        .await
    }

    pub(super) async fn blocking_io<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Self) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        self.run_blocking_io(Arc::clone(&self.cleanup_io), operation)
            .await
    }

    async fn run_blocking_io<T: Send + 'static>(
        &self,
        slots: Arc<tokio::sync::Semaphore>,
        operation: impl FnOnce(&Self) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let permit = slots
            .acquire_owned()
            .await
            .map_err(|_| Status::unavailable("blocking storage closed"))?;
        self.run_blocking_io_with_permit(permit, operation).await
    }

    async fn run_blocking_io_with_permit<T: Send + 'static>(
        &self,
        permit: tokio::sync::OwnedSemaphorePermit,
        operation: impl FnOnce(&Self) -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        let writer = super::drain::inherited_state_writer(&self.drain_state);
        let service = self.clone();
        let span = tracing::Span::current();
        tokio::task::spawn_blocking(move || {
            span.in_scope(move || {
                let _writer = writer;
                let _permit = permit;
                operation(&service)
            })
        })
        .await
        .map_err(|error| Status::internal(format!("blocking storage task: {error}")))?
    }
}

#[cfg(test)]
mod tests;
