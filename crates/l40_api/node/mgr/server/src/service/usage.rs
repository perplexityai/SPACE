//! Reports the lifecycle facts the runtime supervisor meters usage from.
//!
//! Accounting never changes an operation's outcome: a report that fails is
//! logged and the operation goes on. Each one is bounded, and off by default.
//!
//! Reports about one VM carry a continuity ID. It changes whenever one may not
//! have arrived, and with every node-manager process, so the supervisor never
//! counts a stretch in which it could have missed a pause.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use pplx_space_node_runtime_core::fc_api::{FcApiClient, FcApiError, FirecrackerVmState};
use pplx_space_node_runtime_core::proto::{RecordUsageTransitionRequest, UsageTransition};
use pplx_space_node_runtime_core::usage_report;
use tokio::sync::Semaphore;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{
    ALLOW_NODE_ADMIN_OR_SBXMGR, CACHE_DIR, FIRECRACKER_VM_STATE_TIMEOUT, JAIL_DIR,
    NodeManagerService,
};
use crate::proto::{ReportSandboxRunningRequest, ReportSandboxRunningResponse};

#[cfg(test)]
mod tests;

/// How long a report waits for another operation on the same VM, and then for
/// the VM's launch metadata while it holds the gate. The sender repeats it, so
/// waiting longer gains nothing.
const GATE_TIMEOUT: Duration = Duration::from_secs(1);

/// A read that hangs outlives the report that started it, so this many reports
/// can leave one behind before later ones fail without starting another.
const METADATA_READS: usize = 8;

#[derive(Clone)]
pub(super) struct UsageReports {
    enabled: bool,
    process: Uuid,
    /// The continuity of each sandbox that had a report fail, until it stops.
    broken: Arc<Mutex<HashMap<String, Uuid>>>,
    metadata_reads: Arc<Semaphore>,
    /// Where sandboxes keep their launch metadata.
    sandbox_cache: Arc<Path>,
}

impl UsageReports {
    pub(super) fn new(enabled: bool) -> Self {
        Self {
            enabled,
            process: Uuid::now_v7(),
            broken: Arc::default(),
            metadata_reads: Arc::new(Semaphore::new(METADATA_READS)),
            sandbox_cache: Path::new(CACHE_DIR).into(),
        }
    }

    fn broken(&self) -> std::sync::MutexGuard<'_, HashMap<String, Uuid>> {
        self.broken.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn continuity(&self, sandbox_id: &str) -> Uuid {
        self.broken()
            .get(sandbox_id)
            .copied()
            .unwrap_or(self.process)
    }

    fn break_continuity(&self, sandbox_id: &str) {
        self.broken().insert(sandbox_id.to_owned(), Uuid::now_v7());
    }

    pub(super) fn stopped(&self, sandbox_id: &str) {
        self.broken().remove(sandbox_id);
    }

    /// Run `read` on a blocking thread, giving up on it after [`GATE_TIMEOUT`].
    async fn read_metadata<T: Send + 'static>(
        &self,
        service: &NodeManagerService,
        read: impl FnOnce() -> Result<T, Status> + Send + 'static,
    ) -> Result<T, Status> {
        tokio::time::timeout(GATE_TIMEOUT, async {
            let permit = Arc::clone(&self.metadata_reads)
                .acquire_owned()
                .await
                .map_err(|error| Status::internal(error.to_string()))?;
            service
                .off_runtime("read sandbox launch metadata", move || {
                    // Held by the read, which goes on after a timeout.
                    let _permit = permit;
                    read()
                })
                .await
        })
        .await
        .map_err(|_| Status::unavailable("reading sandbox launch metadata timed out"))?
    }
}

impl NodeManagerService {
    /// Sandbox-manager says the sandbox is ready for its user. The VM itself is
    /// probed here, under the gate every pause of it takes.
    pub(super) async fn report_sandbox_running(
        &self,
        request: Request<ReportSandboxRunningRequest>,
    ) -> Result<Response<ReportSandboxRunningResponse>, Status> {
        self.authorize_peer(&request, "ReportSandboxRunning", ALLOW_NODE_ADMIN_OR_SBXMGR)?;
        if !self.usage_reports.enabled {
            return Ok(Response::new(ReportSandboxRunningResponse {
                accounting_enabled: false,
            }));
        }
        let req = request.into_inner();
        if req.sandbox_id.is_empty() {
            return Ok(Response::new(ReportSandboxRunningResponse {
                accounting_enabled: true,
            }));
        }
        super::validation::validate_sandbox_id(&req.sandbox_id)?;
        let client = FcApiClient::new(firecracker_socket(&req.sandbox_id));
        let service = self.clone();
        // Owned: a caller that goes away must not release the gate while the
        // supervisor may still apply the report.
        self.device_op_tasks
            .spawn(async move { service.report_running_vm(&client, req).await })
            .await
            .map_err(|error| Status::internal(format!("usage report task failed: {error}")))??;
        Ok(Response::new(ReportSandboxRunningResponse {
            accounting_enabled: true,
        }))
    }

    async fn report_running_vm(
        &self,
        client: &FcApiClient,
        req: ReportSandboxRunningRequest,
    ) -> Result<(), Status> {
        let _gate = tokio::time::timeout(
            GATE_TIMEOUT,
            self.lock_sandbox_vm_cgroup_launch(&req.sandbox_id),
        )
        .await
        .map_err(|_| Status::unavailable("another operation holds the sandbox VM; retry"))?;
        let execution_id = self
            .check_execution(&req.sandbox_id, req.execution_fence.as_ref(), false)?
            .ok_or_else(|| Status::invalid_argument("execution_fence is required"))?
            .current()
            .to_string();
        let sandbox_id = req.sandbox_id.clone();
        let sandbox_cache = Arc::clone(&self.usage_reports.sandbox_cache);
        let recorded = self
            .usage_reports
            .read_metadata(self, move || {
                super::runtime_control::recorded_artifact_in(&sandbox_cache, &sandbox_id)
            })
            .await?;
        if recorded.as_ref().is_some_and(|recorded| {
            recorded.execution.runtime().kind != pplx_space_execution_spec::RuntimeKind::Firecracker
        }) {
            return Err(Status::failed_precondition(
                "usage accounting supports Firecracker sandboxes only",
            ));
        }
        if !vm_is_running(client).await {
            return Err(Status::failed_precondition("sandbox VM is not running"));
        }
        let guest_memory_mib = recorded
            .and_then(|recorded| recorded.guest_memory)
            .and_then(|memory| u32::try_from(memory.as_mib_floor()).ok());
        self.send_usage_transition(RecordUsageTransitionRequest {
            usage_owner_json: req.usage_owner_json,
            guest_memory_mib,
            cgroup_memory_mib: guest_memory_mib
                .map(|guest_mib| self.sandbox_cgroup_config.cgroup_memory_mib_for(guest_mib)),
            ..transition(
                &req.sandbox_id,
                &execution_id,
                UsageTransition::VerifiedRunning,
            )
        })
        .await
    }

    /// Report that a pause or stop is about to be attempted. The time up to
    /// here is counted; the caller goes on whatever happens to the report.
    pub(super) async fn report_halt_requested(&self, sandbox_id: &str, execution_id: &str) {
        if self.usage_reports.enabled {
            let requested = transition(sandbox_id, execution_id, UsageTransition::HaltRequested);
            // A failure is logged and changes the continuity.
            let _ = self.send_usage_transition(requested).await;
        }
    }

    /// Run `pause` and report it. The caller holds the VM's gate.
    pub(super) async fn pause_reported(
        &self,
        client: &FcApiClient,
        sandbox_id: &str,
        execution_id: &str,
        pause: impl Future<Output = Result<(), Status>>,
    ) -> Result<(), Status> {
        if !self.usage_reports.enabled {
            return pause.await;
        }
        self.report_halt_requested(sandbox_id, execution_id).await;
        let paused = pause.await;
        let outcome = match &paused {
            Ok(()) => UsageTransition::Paused,
            Err(error) if firecracker_refused(error) && vm_is_running(client).await => {
                UsageTransition::PauseFailed
            }
            Err(_) => {
                self.usage_reports.break_continuity(sandbox_id);
                return paused;
            }
        };
        let _ = self
            .send_usage_transition(transition(sandbox_id, execution_id, outcome))
            .await;
        paused
    }

    /// Adds at most `MAX_AGE` to the caller's operation. A failure may mean that
    /// the report never applied, so it changes the continuity. A supervisor
    /// without accounting has nothing to lose.
    async fn send_usage_transition(
        &self,
        mut request: RecordUsageTransitionRequest,
    ) -> Result<(), Status> {
        let kind = request.transition();
        let sandbox_id = request.sandbox_id.clone();
        // Stamped before the continuity is read: if a concurrent report fails
        // in between, this one must not vouch for a later time.
        // The supervisor refuses the 0 an unreadable clock leaves.
        request.observed_monotonic_ns = usage_report::monotonic_nanos().unwrap_or_default();
        request.continuity_id = self.usage_reports.continuity(&sandbox_id).to_string();
        let sent = tokio::time::timeout(
            usage_report::MAX_AGE,
            self.runtime_supervisor.record_usage_transition(request),
        )
        .await
        .unwrap_or_else(|_| Err(Status::deadline_exceeded("usage report timed out")));
        match sent {
            Ok(_) => Ok(()),
            Err(error) if error.code() == tonic::Code::Unimplemented => Ok(()),
            Err(error) => {
                self.usage_reports.break_continuity(&sandbox_id);
                tracing::warn!(sandbox_id, transition = kind.as_str_name(), %error, "usage report failed");
                Err(error)
            }
        }
    }
}

pub(super) fn firecracker_socket(sandbox_id: &str) -> String {
    format!("{JAIL_DIR}/firecracker/{sandbox_id}/root/firecracker.sock")
}

fn transition(
    sandbox_id: &str,
    execution_id: &str,
    transition: UsageTransition,
) -> RecordUsageTransitionRequest {
    RecordUsageTransitionRequest {
        sandbox_id: sandbox_id.to_owned(),
        execution_id: execution_id.to_owned(),
        transition: transition.into(),
        ..Default::default()
    }
}

/// Firecracker answered with an error. After a timeout or a lost connection the
/// request may still land, even once the VM was seen running.
fn firecracker_refused(error: &Status) -> bool {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref())
        .is_some_and(|error| matches!(error, FcApiError::Status { .. }))
}

async fn vm_is_running(client: &FcApiClient) -> bool {
    matches!(
        tokio::time::timeout(FIRECRACKER_VM_STATE_TIMEOUT, client.get_vm_state()).await,
        Ok(Ok(FirecrackerVmState::Running))
    )
}
