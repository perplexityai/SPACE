//! Started recovery a session route asks for: the lifecycle owner's side.
//!
//! A suspend that tears the pod down without moving the lifecycle leaves a
//! `started` row with no node, and nothing periodic recovers it. Behind
//! [`SESSION_ROUTE_STARTED_RECOVERY_ENABLED_ENV`], the implicit-wake request
//! a session route sends for such a row runs the wake path for it, as the
//! session's activity, in a detached task. On Kubernetes that path claims or
//! joins started recovery, and if a suspend supersedes it, redrives it with
//! the same activity, so the node judges the suspended sandbox's wake policy.
//! Eligibility lives here, with the owner, not in the route.

use super::AccessBackend;
use crate::controllers::substrate::ExecutionActivityKind;
use crate::metrics::internal_api::{
    StartedRecoveryDecision, StartedRecoveryDeclineReason, StartedRecoveryResult,
    started_recovery_decision, started_recovery_result,
};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use time::OffsetDateTime;
use tokio::sync::Semaphore;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::Instrument as _;

/// Default off. Under the same name, the cluster API's session routes send
/// the requests this owner runs; off here, they take the implicit-wake path
/// as before.
pub(crate) const SESSION_ROUTE_STARTED_RECOVERY_ENABLED_ENV: &str =
    "SPACE_SESSION_ROUTE_STARTED_RECOVERY_ENABLED";

pub(crate) fn session_route_started_recovery_enabled() -> bool {
    pplx_space_env_vars::env_flag_var(SESSION_ROUTE_STARTED_RECOVERY_ENABLED_ENV, false)
}

/// How long a row's placement must have stood still before it is recovered:
/// the pod teardown that unplaced it finishes its own writes first.
pub(super) const SETTLE_AFTER: Duration = Duration::from_mins(1);

/// The recoveries one API process runs at once. Separate from the ingress
/// activation slots, so a burst of stranded rows cannot starve ingress.
const SLOTS: usize = 16;

/// The longest one recovery task holds its slot. The wake path bounds itself
/// to the blocking-wait budget; this only guarantees the slot comes back.
const TASK_TIMEOUT: Duration = Duration::from_mins(3);

/// What the owner makes of a session route's started-recovery request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Eligibility {
    /// Not `started`, or on a node: the request is an ordinary implicit wake.
    NotStranded,
    Declined(StartedRecoveryDeclineReason),
    Eligible,
}

/// Judge a stored row. A `placement_changed_at` of `NULL` is a row whose
/// placement has not moved since before the column existed, so it has stood
/// still long enough.
pub(super) fn judge(
    lifecycle: &str,
    placed: bool,
    substrate_supported: bool,
    placement_changed_at: Option<OffsetDateTime>,
    activation_pending: bool,
    now: OffsetDateTime,
) -> Eligibility {
    if lifecycle != SandboxLifecycle::Started.as_str() || placed {
        return Eligibility::NotStranded;
    }
    if !substrate_supported {
        return Eligibility::Declined(StartedRecoveryDeclineReason::UnsupportedSubstrate);
    }
    if activation_pending {
        return Eligibility::Declined(StartedRecoveryDeclineReason::ActivationPending);
    }
    if placement_changed_at.is_some_and(|changed| now - changed < SETTLE_AFTER) {
        return Eligibility::Declined(StartedRecoveryDeclineReason::Settling);
    }
    Eligibility::Eligible
}

/// The session-route recoveries this process runs: at most one per sandbox,
/// at most [`SLOTS`] in all. API replicas share no state here; the started
/// recovery claim in the database is what makes a second replica join.
pub(super) struct StartedRecoveries {
    running: Arc<Mutex<HashSet<SandboxId>>>,
    slots: Arc<Semaphore>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
}

impl StartedRecoveries {
    pub(super) fn new(tasks: TaskTracker, shutdown: CancellationToken) -> Self {
        Self::with_slots(tasks, shutdown, SLOTS)
    }

    pub(super) fn with_slots(
        tasks: TaskTracker,
        shutdown: CancellationToken,
        slots: usize,
    ) -> Self {
        Self {
            running: Arc::new(Mutex::new(HashSet::new())),
            slots: Arc::new(Semaphore::new(slots)),
            tasks,
            shutdown,
        }
    }

    /// Start `id`'s recovery unless one runs or there is no slot. Never
    /// waits on it: the route keeps polling.
    pub(super) fn start(
        &self,
        backend: Arc<dyn AccessBackend>,
        id: SandboxId,
        activity: ExecutionActivityKind,
    ) -> StartedRecoveryDecision {
        let (decision, reason) = self.admit(backend, id, activity);
        started_recovery_decision(decision, reason);
        decision
    }

    fn admit(
        &self,
        backend: Arc<dyn AccessBackend>,
        id: SandboxId,
        activity: ExecutionActivityKind,
    ) -> (StartedRecoveryDecision, StartedRecoveryDeclineReason) {
        if self.shutdown.is_cancelled() {
            return (
                StartedRecoveryDecision::Declined,
                StartedRecoveryDeclineReason::ShuttingDown,
            );
        }
        let Some(running) = Running::enter(&self.running, id) else {
            return (
                StartedRecoveryDecision::Joined,
                StartedRecoveryDeclineReason::None,
            );
        };
        let Ok(permit) = self.slots.clone().try_acquire_owned() else {
            return (
                StartedRecoveryDecision::Declined,
                StartedRecoveryDeclineReason::Capacity,
            );
        };
        self.tasks.spawn(
            async move {
                let _permit = permit;
                let _running = running;
                let started = tokio::time::Instant::now();
                let result =
                    match tokio::time::timeout(TASK_TIMEOUT, backend.recover_started(id, activity))
                        .await
                    {
                        Ok(Ok(result)) => result,
                        Ok(Err(error)) => {
                            tracing::warn!(sandbox_id = %id, %error, "session route started recovery failed");
                            StartedRecoveryResult::Failed
                        }
                        Err(_) => {
                            tracing::warn!(sandbox_id = %id, "session route started recovery ran out of time");
                            StartedRecoveryResult::Failed
                        }
                    };
                tracing::info!(sandbox_id = %id, %result, "session route started recovery ended");
                started_recovery_result(result, started.elapsed());
            }
            .instrument(tracing::info_span!("session_route_started_recovery", sandbox_id = %id)),
        );
        (
            StartedRecoveryDecision::Accepted,
            StartedRecoveryDeclineReason::None,
        )
    }

    #[cfg(test)]
    pub(super) fn running(&self, id: SandboxId) -> bool {
        self.running.lock().unwrap().contains(&id)
    }
}

/// `id`'s place in the running set, given back on drop however the task
/// ends.
struct Running {
    set: Arc<Mutex<HashSet<SandboxId>>>,
    id: SandboxId,
}

impl Running {
    fn enter(set: &Arc<Mutex<HashSet<SandboxId>>>, id: SandboxId) -> Option<Self> {
        set.lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id)
            .then(|| Self {
                set: set.clone(),
                id,
            })
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}
