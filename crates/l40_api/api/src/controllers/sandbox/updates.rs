#[cfg(test)]
use super::SandboxController;
use super::sandbox_store_db_error;
use crate::controllers::auto_lifecycle::validate_v1_policy;
use crate::controllers::substrate::{
    RuntimeCall, RuntimeClient, RuntimeRpcError, SubstrateAdapter, SubstrateError,
};
use crate::controllers::{ControllerError, db_contention_error, db_lock_wait_error};
use crate::models::Sandbox;
use crate::reconcile_queue::{ReconcileRef, enqueue_sandbox_reconcile_and_trigger_tx};
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_postgres_pool::{Db, Tx};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store as sandbox_store;
use pplx_space_sandbox_teardown::{
    delete_reconcile_state_for_elements, sandbox_reconcile_cleanup_refs,
};
use pplx_space_sbx_mgr_client::proto::RollbackRequest as SbxRollbackRequest;
use pplx_space_sbx_mgr_client::proto::access_idle_update::Operation as AccessIdleOperation;
use pplx_space_sbx_mgr_client::proto::{
    AutoLifecycleTouchResult, TouchAutoLifecycleRequest, TouchAutoLifecycleResponse,
};
use pplx_space_state_reconciliation::ReconcileReason;
#[cfg(test)]
use pplx_space_substrate::fetch_sandbox;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AutoLifecycleTouchOutcome {
    Applied,
    AlreadyCurrent,
    Disabled,
    NotStarted,
    RuntimeUnreachable,
    /// The runtime endpoint existed, but the touch RPC hit a temporary
    /// transport failure. Callers must fail fast rather than turning an
    /// upstream outage into a new wake/restore attempt.
    TransportUnavailable,
}

pub(super) fn touch_auto_lifecycle_response_outcome(
    response: Result<tonic::Response<TouchAutoLifecycleResponse>, tonic::Status>,
) -> Result<AutoLifecycleTouchOutcome, ControllerError> {
    match response {
        Ok(response) => classify_auto_lifecycle_touch_response(response.into_inner()),
        Err(status) if pplx_space_common_grpc::is_temporary_tcp_failure(&status) => {
            Ok(AutoLifecycleTouchOutcome::TransportUnavailable)
        }
        Err(status) => Err(status.into()),
    }
}

fn classify_auto_lifecycle_touch_response(
    response: TouchAutoLifecycleResponse,
) -> Result<AutoLifecycleTouchOutcome, ControllerError> {
    match AutoLifecycleTouchResult::try_from(response.result) {
        Ok(AutoLifecycleTouchResult::Applied) => Ok(AutoLifecycleTouchOutcome::Applied),
        Ok(AutoLifecycleTouchResult::AlreadyCurrent) => {
            Ok(AutoLifecycleTouchOutcome::AlreadyCurrent)
        }
        Ok(AutoLifecycleTouchResult::Disabled) => Ok(AutoLifecycleTouchOutcome::Disabled),
        Ok(AutoLifecycleTouchResult::NotStarted) => Ok(AutoLifecycleTouchOutcome::NotStarted),
        Ok(AutoLifecycleTouchResult::Unspecified) | Err(_) => {
            Err(ControllerError::internal(format!(
                "sandbox manager returned an unknown auto-lifecycle touch result {}",
                response.result
            )))
        }
    }
}

/// Whether a timeout update must reach a runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimePresence {
    /// Created, Paused or Suspended: the timeout is stored only. A paused VM
    /// stays resident, but no runtime receives the deadline.
    Absent,
    /// Started with an execution, or mid-transition: the runtime receives
    /// the deadline.
    Present,
}

impl RuntimePresence {
    /// Presence from a read taken under the sandbox row lock, where an
    /// activation's claim is visible.
    fn locked(execution: &sandbox_store::AutoLifecycleExecution) -> Result<Self, ControllerError> {
        let lifecycle = execution
            .lifecycle
            .parse::<SandboxLifecycle>()
            .map_err(|error| {
                ControllerError::internal(format!("invalid stored sandbox lifecycle: {error}"))
            })?;
        match lifecycle {
            SandboxLifecycle::Created | SandboxLifecycle::Paused | SandboxLifecycle::Suspended => {
                Ok(Self::Absent)
            }
            SandboxLifecycle::Started if execution.proves_no_execution() => Ok(Self::Absent),
            SandboxLifecycle::Started
            | SandboxLifecycle::Creating
            | SandboxLifecycle::Starting
            | SandboxLifecycle::Restoring
            | SandboxLifecycle::Resuming
            | SandboxLifecycle::Pausing
            | SandboxLifecycle::Suspending
            | SandboxLifecycle::Checkpointing => Ok(Self::Present),
            SandboxLifecycle::Stopping
            | SandboxLifecycle::Stopped
            | SandboxLifecycle::Deleting
            | SandboxLifecycle::Quarantined
            | SandboxLifecycle::Failed => Err(ControllerError::not_found("sandbox is terminal")),
        }
    }

    /// Presence from an unlocked read, or `None` when only the locked read
    /// can settle it. A call that writes nothing may act on committed state,
    /// ordered before any writer still holding the row lock. A started row
    /// qualifies only with a known execution generation, which the runtime
    /// call fences on; every other row, including a started row with no
    /// generation, takes the lock.
    fn unlocked(execution: &sandbox_store::AutoLifecycleExecution) -> Option<Self> {
        match execution.lifecycle.parse::<SandboxLifecycle>().ok()? {
            SandboxLifecycle::Created | SandboxLifecycle::Paused | SandboxLifecycle::Suspended => {
                Some(Self::Absent)
            }
            SandboxLifecycle::Started if execution.execution_generation.is_some() => {
                Some(Self::Present)
            }
            _ => None,
        }
    }
}

/// The stored policy a timeout update reads and the one it would store.
struct TimeoutIntent {
    current: AutoLifecyclePolicy,
    next: AutoLifecyclePolicy,
    expected_matches: bool,
}

impl TimeoutIntent {
    fn new(
        execution: &sandbox_store::AutoLifecycleExecution,
        timeout_secs: u32,
        expected_policy: Option<&AutoLifecyclePolicy>,
    ) -> Self {
        let current = execution.policy.clone().normalized();
        let next = crate::e2b::policy_for_timeout_update(&current, timeout_secs).normalized();
        let expected_matches =
            expected_policy.is_none_or(|expected| expected.clone().normalized() == current);
        Self {
            current,
            next,
            expected_matches,
        }
    }
}

pub(super) fn observed_access_idle_generation(
    sandbox_id: SandboxId,
    response: pplx_space_sbx_mgr_client::proto::StateResponse,
) -> Result<ExecutionGeneration, ControllerError> {
    let unavailable = || {
        ControllerError::service_unavailable("sandbox execution is not ready")
            .with_retry_after_header(Duration::from_secs(1))
    };
    let [observed] = response.sandboxes.as_slice() else {
        return Err(unavailable());
    };
    if observed.sandbox_id != sandbox_id.to_string()
        || !response.missing_ids.is_empty()
        || observed.state_degraded
        || !observed.observed_status().is_ok_and(|status| {
            status.is_unowned(pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Started)
        })
    {
        return Err(unavailable());
    }
    ExecutionGeneration::new(observed.execution_generation.ok_or_else(unavailable)?)
        .map_err(|_| unavailable())
}

#[derive(Debug)]
pub(crate) enum AccessIdleTimeoutOutcome {
    StoredOnly,
    Applied,
}

enum DeadlineExecutionReadiness {
    Ready,
    Pending,
}

fn classify_deadline_execution(
    sandbox_id: SandboxId,
    generation: i64,
    response: pplx_space_sbx_mgr_client::proto::StateResponse,
) -> Result<DeadlineExecutionReadiness, ControllerError> {
    use pplx_space_sbx_mgr_client::proto::SandboxLifecycleState;
    let unavailable = || ControllerError::service_unavailable("sandbox execution is not ready");
    let [observed] = response.sandboxes.as_slice() else {
        return if response.sandboxes.is_empty() && response.missing_ids == [sandbox_id.to_string()]
        {
            Ok(DeadlineExecutionReadiness::Pending)
        } else {
            Err(unavailable())
        };
    };
    // Published ownership is already our fence. Older State producers may
    // omit the generation; only unpublished identity requires discovering it.
    if observed.sandbox_id != sandbox_id.to_string()
        || observed.state_degraded
        || !response.missing_ids.is_empty()
        || observed
            .execution_generation
            .is_some_and(|observed| observed != generation)
    {
        return Err(tonic::Status::failed_precondition("access deadline execution changed").into());
    }
    match observed
        .observed_status()
        .ok()
        .and_then(|status| status.unowned())
    {
        Some(SandboxLifecycleState::Started) => Ok(DeadlineExecutionReadiness::Ready),
        Some(
            SandboxLifecycleState::Creating
            | SandboxLifecycleState::Created
            | SandboxLifecycleState::Starting
            | SandboxLifecycleState::Restoring
            | SandboxLifecycleState::Resuming,
        ) => Ok(DeadlineExecutionReadiness::Pending),
        _ => Err(unavailable()),
    }
}

/// Where a failed deadline RPC leaves the worker's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AccessIdleSendFailure {
    /// The dial failed locally, so no request bytes reached the worker.
    Untransmitted,
    /// The transport broke after the worker may have applied the update.
    Ambiguous,
    /// The worker answered; its status is the outcome.
    Rejected,
}

/// Uses the plain touch path's temporary-transport predicate so both access
/// paths agree on which failures are outages rather than worker verdicts.
pub(super) fn classify_access_idle_send_failure(status: &tonic::Status) -> AccessIdleSendFailure {
    if pplx_space_common_grpc::is_client_connect_failure(status) {
        AccessIdleSendFailure::Untransmitted
    } else if pplx_space_common_grpc::is_temporary_tcp_failure(status) {
        AccessIdleSendFailure::Ambiguous
    } else {
        AccessIdleSendFailure::Rejected
    }
}

pub(super) fn unconfirmed_access_idle_update() -> ControllerError {
    ControllerError::service_unavailable("sandbox deadline update was not confirmed")
        .with_retry_after_header(Duration::from_secs(1))
}

/// Whether a State read proves an ambiguous update's effect on the fenced
/// execution. An extension is a monotonic floor, so it is proven once no
/// auto-lifecycle event is due before that floor, whoever moved it there.
/// A reset is never proven: a restarted idle clock looks the same as an
/// earlier reset or later activity.
pub(super) fn access_idle_update_observed(
    sandbox_id: SandboxId,
    generation: i64,
    operation: &AccessIdleOperation,
    response: pplx_space_sbx_mgr_client::proto::StateResponse,
) -> Result<bool, ControllerError> {
    // Unlike activation readiness, proof needs the generation itself:
    // a replacement's deadline says nothing about this execution's update.
    let next_auto_event_at = response
        .sandboxes
        .first()
        .filter(|observed| observed.execution_generation == Some(generation))
        .and_then(|observed| observed.auto_lifecycle_status.as_ref())
        .and_then(|status| status.next_auto_event_at);
    match classify_deadline_execution(sandbox_id, generation, response)? {
        DeadlineExecutionReadiness::Pending => Ok(false),
        DeadlineExecutionReadiness::Ready => Ok(match operation {
            // The worker keeps deadlines at whole-second precision.
            AccessIdleOperation::ExtendUntil(until) => {
                next_auto_event_at.is_some_and(|next| next.seconds >= until.seconds)
            }
            AccessIdleOperation::ResetPolicy(_) => false,
        }),
    }
}

fn access_idle_deadline_request(
    sandbox_id: SandboxId,
    generation: i64,
    observed_at: prost_types::Timestamp,
    deadline: tokio::time::Instant,
    operation: AccessIdleOperation,
) -> Result<tonic::Request<TouchAutoLifecycleRequest>, ControllerError> {
    // Observation consumes the same operation budget as the mutation.
    let budget = deadline.saturating_duration_since(tokio::time::Instant::now());
    if budget.is_zero() {
        return Err(ControllerError::service_unavailable(
            "sandbox deadline update expired",
        ));
    }
    let expires = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(budget.as_secs() as i64);
    let expires_at = prost_types::Timestamp {
        seconds: expires.as_second(),
        nanos: expires.subsec_nanosecond(),
    };
    let mut request = tonic::Request::new(TouchAutoLifecycleRequest {
        sandbox_id: sandbox_id.to_string(),
        source: pplx_space_sbx_mgr_client::proto::AutoLifecycleActivitySource::Access as i32,
        observed_at: Some(observed_at),
        access_idle_update: Some(pplx_space_sbx_mgr_client::proto::AccessIdleUpdate {
            execution_generation: generation,
            expires_at: Some(expires_at),
            operation: Some(operation),
        }),
    });
    request.set_timeout(budget);
    Ok(request)
}

/// Retry admission for this elapsed-time window, even when failures are immediate.
const ROLLBACK_NODE_DELETE_RETRY_WINDOW: Duration = Duration::from_secs(144);

/// Space unconfirmed admission retries from 250 ms up to 5 s apart. The deadline
/// bounds starting retries, not an in-flight destructive teardown: cancelling
/// that call could leak a backing instance, especially on the Direct substrate.
async fn rollback_node_delete<T, F, Fut>(mut delete: F) -> Result<T, SubstrateError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, SubstrateError>>,
{
    let deadline = tokio::time::Instant::now() + ROLLBACK_NODE_DELETE_RETRY_WINDOW;
    let mut backoff = Duration::from_millis(250);
    loop {
        let result = delete().await;
        if !matches!(result, Err(SubstrateError::NodeDeleteNotAdmitted { .. })) {
            return result;
        }
        tokio::time::sleep_until((tokio::time::Instant::now() + backoff).min(deadline)).await;
        if tokio::time::Instant::now() >= deadline {
            return result;
        }
        backoff = (backoff * 2).min(Duration::from_secs(5));
    }
}

impl super::lifecycle_controller::LifecycleController {
    pub async fn set_snapshots_enabled_desired(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        enabled: bool,
    ) -> Result<serde_json::Value, ControllerError> {
        let mut tx = db.begin().await.map_err(|err| {
            db_contention_error("failed to begin sandbox snapshot intent update", &err)
        })?;
        sandbox_store::intent::set_snapshots_enabled_desired(&mut tx, sandbox.id, enabled)
            .await
            .map_err(|err| db_contention_error("failed to update sandbox snapshot intent", &err))?;

        let refs = [ReconcileRef::sandbox_desired_state(sandbox.id)];
        let reconcile_queued = enqueue_sandbox_reconcile_and_trigger_tx(
            &mut tx,
            sandbox.id,
            &refs,
            ReconcileReason::SandboxDesiredStateUpdated,
        )
        .await
        .map_err(|error| {
            db_contention_error("failed to enqueue sandbox snapshot reconciliation", &error)
        })?
        .is_some();
        tx.commit().await.map_err(|error| {
            db_contention_error("failed to commit sandbox snapshot intent", &error)
        })?;
        Ok(serde_json::json!({
            "ok": true,
            "action": if enabled { "enable_snapshots" } else { "disable_snapshots" },
            "sandbox_id": sandbox.id.to_string(),
            "snapshots_enabled_desired": enabled,
            "reconcile_queued": reconcile_queued,
            "reconcile_error": null,
        }))
    }

    pub async fn set_auto_lifecycle_policy(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        mut policy: AutoLifecyclePolicy,
    ) -> Result<(), ControllerError> {
        policy.normalize_in_place();
        validate_v1_policy(&policy).map_err(ControllerError::bad_request)?;

        let mut tx = db.begin().await.map_err(|err| {
            db_contention_error("failed to begin sandbox auto lifecycle update", &err)
        })?;
        Self::persist_auto_lifecycle_policy(&mut tx, sandbox.id, &policy).await?;
        tx.commit().await.map_err(|error| {
            db_contention_error("failed to commit sandbox auto lifecycle", &error)
        })?;

        Ok(())
    }

    async fn persist_auto_lifecycle_policy(
        tx: &mut Tx<'_>,
        sandbox_id: SandboxId,
        policy: &AutoLifecyclePolicy,
    ) -> Result<(), ControllerError> {
        sandbox_store::set_auto_lifecycle_policy(&mut *tx, sandbox_id, policy)
            .await
            .map_err(|error| {
                db_contention_error(
                    "failed to update sandbox auto lifecycle",
                    &sandbox_store_db_error(error),
                )
            })?;

        let refs = [ReconcileRef::sandbox_desired_state(sandbox_id)];
        enqueue_sandbox_reconcile_and_trigger_tx(
            &mut *tx,
            sandbox_id,
            &refs,
            ReconcileReason::SandboxDesiredStateUpdated,
        )
        .await
        .map_err(|error| {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                %error,
                "failed to enqueue sandbox auto lifecycle reconcile"
            );
            db_contention_error("failed to enqueue sandbox auto lifecycle reconcile", &error)
        })?;
        Ok(())
    }

    /// Persist timeout intent. With `space-api-timeout-lock-bypass` on, a call
    /// that leaves the normalized policy unchanged and matches any
    /// `expected_policy` is decided from one unlocked read when that read
    /// settles runtime presence: created, paused or suspended (stored only),
    /// or started with a known execution generation (runtime reset). Such a
    /// call is ordered before any writer still holding the sandbox row lock.
    /// Every other call reads under the row lock, so its absence decision
    /// serializes with execution acquisition. The request budget includes
    /// the transaction and any observation of an already-owned activation;
    /// this never starts one.
    pub(crate) async fn set_access_idle_timeout(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        timeout_secs: u32,
        observed_at: prost_types::Timestamp,
        deadline: tokio::time::Instant,
        expected_policy: Option<&AutoLifecyclePolicy>,
    ) -> Result<AccessIdleTimeoutOutcome, ControllerError> {
        use crate::metrics::sandbox::api::TimeoutUpdateLockDecision as Decision;
        tokio::time::timeout_at(deadline, async {
            let (decision, unlocked) = if self.feature_flags.bool_value(
                pplx_space_feature_flags::SPACE_API_TIMEOUT_LOCK_BYPASS_FLAG,
                &sandbox.id.to_string(),
            ) {
                let execution = sandbox_store::auto_lifecycle_execution(db, sandbox.id)
                    .await
                    .map_err(|error| {
                        db_contention_error(
                            "read timeout ownership",
                            &sandbox_store_db_error(error),
                        )
                    })?
                    .ok_or_else(|| ControllerError::not_found("sandbox no longer exists"))?;
                let intent = TimeoutIntent::new(&execution, timeout_secs, expected_policy);
                if !intent.expected_matches {
                    (Decision::LockedExpectedMismatch, None)
                } else if intent.next != intent.current {
                    (Decision::LockedPolicyChanged, None)
                } else {
                    match RuntimePresence::unlocked(&execution) {
                        Some(RuntimePresence::Absent) => (
                            Decision::SkippedAbsent,
                            Some((execution, intent, RuntimePresence::Absent)),
                        ),
                        Some(RuntimePresence::Present) => (
                            Decision::SkippedPresent,
                            Some((execution, intent, RuntimePresence::Present)),
                        ),
                        None => (Decision::LockedPresenceUnknown, None),
                    }
                }
            } else {
                (Decision::LockedFlagOff, None)
            };
            crate::metrics::sandbox::api::timeout_update_lock_decision(decision);
            let (execution, intent, presence) = if let Some(unlocked) = unlocked {
                unlocked
            } else {
                let mut tx = db
                    .begin()
                    .await
                    .map_err(|error| db_contention_error("begin timeout intent", &error))?;
                // Lock separately from the joined read: after waiting for an
                // activation's row lock, READ COMMITTED must see its new claim.
                let locked = sandbox_store::row_locks::lock_id(&mut tx, sandbox.id)
                    .await
                    .map_err(|error| db_lock_wait_error("lock timeout intent", &error))?;
                if locked.is_none() {
                    return Err(ControllerError::not_found("sandbox no longer exists"));
                }
                let execution = sandbox_store::auto_lifecycle_execution(&mut tx, sandbox.id)
                    .await
                    .map_err(|error| {
                        db_contention_error(
                            "read timeout ownership",
                            &sandbox_store_db_error(error),
                        )
                    })?
                    .ok_or_else(|| ControllerError::not_found("sandbox no longer exists"))?;
                let presence = RuntimePresence::locked(&execution)?;
                let intent = TimeoutIntent::new(&execution, timeout_secs, expected_policy);
                if !intent.expected_matches {
                    return Err(tonic::Status::failed_precondition(
                        "sandbox lifecycle policy changed",
                    )
                    .into());
                }
                if intent.next != intent.current {
                    Self::persist_auto_lifecycle_policy(&mut tx, sandbox.id, &intent.next).await?;
                }
                tx.commit()
                    .await
                    .map_err(|error| db_contention_error("commit timeout intent", &error))?;
                (execution, intent, presence)
            };
            if presence == RuntimePresence::Absent {
                return Ok(AccessIdleTimeoutOutcome::StoredOnly);
            }
            let policy = intent.next;
            // Only an identified execution is eligible for bounded readiness
            // observation. Missing identity alone cannot authorize a new wake.
            let (client, generation) = match execution.execution_generation {
                Some(generation) => (
                    self.observe_deadline_execution(db, sandbox.id, generation, deadline)
                        .await?,
                    generation,
                ),
                None => {
                    self.resolve_access_idle_execution(sandbox.id, None, deadline)
                        .await?
                }
            };
            self.send_access_idle_deadline(
                client,
                sandbox.id,
                generation,
                observed_at,
                deadline,
                AccessIdleOperation::ResetPolicy(
                    crate::controllers::auto_lifecycle::policy_to_proto(&policy),
                ),
            )
            .await?;
            Ok(AccessIdleTimeoutOutcome::Applied)
        })
        .await
        .map_err(|_| ControllerError::service_unavailable("sandbox deadline update expired"))?
    }

    pub(crate) async fn update_access_idle_deadline(
        &self,
        sandbox: &Sandbox,
        observed_at: prost_types::Timestamp,
        deadline: tokio::time::Instant,
        operation: AccessIdleOperation,
    ) -> Result<(), ControllerError> {
        tokio::time::timeout_at(deadline, async {
            let (client, generation) = self
                .resolve_access_idle_execution(
                    sandbox.id,
                    sandbox.active_execution_generation,
                    deadline,
                )
                .await?;
            self.send_access_idle_deadline(
                client,
                sandbox.id,
                generation,
                observed_at,
                deadline,
                operation,
            )
            .await
        })
        .await
        .map_err(|_| ControllerError::service_unavailable("sandbox deadline update expired"))?
    }

    async fn resolve_access_idle_execution(
        &self,
        sandbox_id: SandboxId,
        generation: Option<i64>,
        deadline: tokio::time::Instant,
    ) -> Result<(RuntimeClient, i64), ControllerError> {
        let mut client = self
            .reachable_runtime_client_or_unavailable(sandbox_id)
            .await?;
        let generation = match generation {
            Some(generation) => generation,
            None => {
                // Missing published identity does not prove the runtime is absent.
                // Read its current generation; the mutation's generation fence
                // rejects a replacement between this read and the write.
                let request = tonic::Request::new(pplx_space_sbx_mgr_client::proto::StateRequest {
                    sandbox_ids: vec![sandbox_id.to_string()],
                });
                let response = client
                    .call(
                        &self.substrate,
                        sandbox_id,
                        deadline,
                        request,
                        |mut client, request| async move { client.sandbox_state(request).await },
                    )
                    .await?;
                observed_access_idle_generation(sandbox_id, response.into_inner())?.get()
            }
        };
        Ok((client, generation))
    }

    async fn send_access_idle_deadline(
        &self,
        mut client: RuntimeClient,
        sandbox_id: SandboxId,
        generation: i64,
        observed_at: prost_types::Timestamp,
        deadline: tokio::time::Instant,
        operation: AccessIdleOperation,
    ) -> Result<(), ControllerError> {
        let request = access_idle_deadline_request(
            sandbox_id,
            generation,
            observed_at,
            deadline,
            operation.clone(),
        )?;
        let response =
            client
                .call(
                    &self.substrate,
                    sandbox_id,
                    deadline,
                    request,
                    |mut client, request| async move {
                        client.touch_sandbox_auto_lifecycle(request).await
                    },
                )
                .await;
        let status = match response {
            Ok(response) => return require_access_idle_update_acknowledgement(response),
            Err(RuntimeRpcError::Rpc(status)) => status,
            Err(RuntimeRpcError::Client(error)) => return Err(error),
        };
        match classify_access_idle_send_failure(&status) {
            AccessIdleSendFailure::Rejected => Err(status.into()),
            AccessIdleSendFailure::Untransmitted => Err(unconfirmed_access_idle_update()),
            AccessIdleSendFailure::Ambiguous => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    error = %status,
                    "access deadline update transport failed mid-request; observing its outcome"
                );
                if self
                    .observe_access_idle_update(sandbox_id, generation, &operation, deadline)
                    .await?
                {
                    Ok(())
                } else {
                    Err(unconfirmed_access_idle_update())
                }
            }
        }
    }

    /// The update may already have applied, so this only reads: resending a
    /// ResetPolicy would restart its idle clock. One observation, not a wait:
    /// a worker that is still restarting leaves the outcome unconfirmed.
    async fn observe_access_idle_update(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        operation: &AccessIdleOperation,
        deadline: tokio::time::Instant,
    ) -> Result<bool, ControllerError> {
        let mut client = match self.substrate.probe_runtime_client(sandbox_id).await {
            Ok(Some(client)) => client,
            Ok(None) => return Ok(false),
            Err(error) => {
                tracing::debug!(
                    sandbox_id = %sandbox_id,
                    %error,
                    "could not reach runtime to observe access deadline update"
                );
                return Ok(false);
            }
        };
        let request = tonic::Request::new(pplx_space_sbx_mgr_client::proto::StateRequest {
            sandbox_ids: vec![sandbox_id.to_string()],
        });
        match client
            .call(
                &self.substrate,
                sandbox_id,
                deadline,
                request,
                |mut client, request| async move { client.sandbox_state(request).await },
            )
            .await
        {
            Ok(response) => access_idle_update_observed(
                sandbox_id,
                generation,
                operation,
                response.into_inner(),
            ),
            Err(status) => {
                tracing::debug!(
                    sandbox_id = %sandbox_id,
                    error = %status,
                    "could not observe access deadline update outcome"
                );
                Ok(false)
            }
        }
    }

    /// Observe only: retrying a possibly applied ResetPolicy would start its
    /// clock again. Reuse the resolved channel, and never retarget a replacement.
    async fn observe_deadline_execution(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        generation: i64,
        deadline: tokio::time::Instant,
    ) -> Result<RuntimeClient, ControllerError> {
        use pplx_space_sbx_mgr_client::proto::StateRequest;
        let mut client: Option<RuntimeClient> = None;
        loop {
            let current = sandbox_store::auto_lifecycle_execution(db, sandbox_id)
                .await
                .map_err(|error| {
                    db_contention_error("observe timeout ownership", &sandbox_store_db_error(error))
                })?
                .ok_or_else(|| ControllerError::not_found("sandbox no longer exists"))?;
            if current.execution_generation != Some(generation) {
                return Err(tonic::Status::failed_precondition(
                    "access deadline execution changed",
                )
                .into());
            }
            if client.is_none() {
                client = self.substrate.probe_runtime_client(sandbox_id).await?;
            }
            if let Some(runtime) = client.as_mut() {
                let mut request = tonic::Request::new(StateRequest {
                    sandbox_ids: vec![sandbox_id.to_string()],
                });
                request
                    .set_timeout(deadline.saturating_duration_since(tokio::time::Instant::now()));
                match runtime.sandbox_state(request).await {
                    Ok(response) => match classify_deadline_execution(
                        sandbox_id,
                        generation,
                        response.into_inner(),
                    )? {
                        DeadlineExecutionReadiness::Ready => {
                            return Ok(client.expect("resolved runtime"));
                        }
                        DeadlineExecutionReadiness::Pending => {}
                    },
                    Err(status)
                        if status.code() == tonic::Code::NotFound
                            || pplx_space_common_grpc::is_temporary_tcp_failure(&status) => {}
                    Err(status) => return Err(status.into()),
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub(crate) async fn touch_auto_lifecycle_access_if_started(
        &self,
        sandbox: &Sandbox,
        observed_at: prost_types::Timestamp,
    ) -> Result<AutoLifecycleTouchOutcome, ControllerError> {
        let sandbox_id = sandbox.id;
        let Some(mut client) = self.substrate.reachable_runtime_client(sandbox_id).await? else {
            return Ok(AutoLifecycleTouchOutcome::RuntimeUnreachable);
        };

        let response = client
            .touch_sandbox_auto_lifecycle(TouchAutoLifecycleRequest {
                sandbox_id: sandbox.id.to_string(),
                source: pplx_space_sbx_mgr_client::proto::AutoLifecycleActivitySource::Access
                    as i32,
                observed_at: Some(observed_at),
                access_idle_update: None,
            })
            .await;
        touch_auto_lifecycle_response_outcome(response)
    }

    pub async fn rollback(
        &self,
        db: &Db,
        sandbox: &Sandbox,
        id: SandboxId,
        snapshot_name: String,
        auto_restart: bool,
    ) -> Result<serde_json::Value, ControllerError> {
        // Rollback is destructive and runs through `runtime_client`, which on
        // k8s recovers a missing pod for any recoverable-live lifecycle and
        // re-pins the new pod to `target_node_id`. Gate before the substrate
        // call so a rollback can't sneak past the drain reconciler. A rollback
        // without restart leaves the sandbox stopped, which a v2 drain doesn't
        // move, so it is also refused while the sandbox's node has a v2 drain
        // recorded, as a stop is, from the same read; a restarting rollback's
        // restart is refused by the sealed node itself.
        if auto_restart {
            super::lifecycle::ensure_access_path_not_blocked_by_drain(
                db,
                sandbox,
                super::lifecycle::SandboxAction::Rollback,
            )
            .await?;
        } else {
            super::lifecycle::ensure_stop_admitted_by_drain(
                db,
                sandbox.id,
                super::lifecycle::SandboxAction::Rollback,
            )
            .await?;
        }
        // Rollback is a recovery-capable data-plane op: if the pod is gone it is
        // recreated, so charge the cluster limiter for that recreation.
        let mut client = self
            .substrate
            .runtime_client(
                id,
                crate::controllers::substrate::RecoveryCharge::enforce(
                    self.cluster_admission.as_ref(),
                    crate::controllers::substrate::CapPolicy::Check,
                    crate::controllers::substrate::ActivationAttribution::inherit(
                        sandbox.activating_client_id.as_ref(),
                    ),
                ),
            )
            .await?;
        let _ = sandbox;
        let route_identity = if auto_restart {
            self.substrate.reserve_rollback_route_identity(id).await?
        } else {
            None
        };
        let has_route_identity = route_identity.is_some();
        let result = client
            .rollback_sandbox(SbxRollbackRequest {
                sandbox_id: id.to_string(),
                snapshot_name,
                auto_restart,
                netns_path: None,
                route_identity,
            })
            .await?
            .into_inner();

        if has_route_identity {
            self.substrate
                .persist_rollback_route_identity(id, result.route_identity.clone())
                .await
                .map_err(ControllerError::from)?;
        }

        Ok(serde_json::json!({
            "sandbox_id": result.sandbox_id,
            "rolled_back_to": result.rolled_back_to,
        }))
    }

    #[cfg(all(test, feature = "kubernetes"))]
    pub(super) async fn rollback_created_sandbox(&self, db: &Db, sandbox_id: SandboxId) {
        let _ = self.rollback_fenced(db, sandbox_id, None).await;
    }

    pub(super) async fn rollback_fenced(
        &self,
        db: &Db,
        sandbox_id: SandboxId,
        fence: Option<sandbox_store::create::CreateRollbackFence>,
    ) -> bool {
        use crate::controllers::substrate::release_create_rollback_claim;
        use sandbox_store::create::{self as c, CreateRollbackClaimSlot, CreateRollbackFence};
        use std::sync::Arc;

        enum ConfirmedCleanup {
            Done(bool),
            Retry,
            Deferred,
        }

        type CleanupErr = Box<dyn std::error::Error + Send + Sync>;

        async fn cleanup_confirmed_rollback(
            substrate: &crate::controllers::substrate::Substrate,
            db: &Db,
            sandbox_id: SandboxId,
            fence: Option<CreateRollbackFence>,
            claimed: &CreateRollbackClaimSlot,
        ) -> Result<ConfirmedCleanup, CleanupErr> {
            use crate::controllers::substrate::ConfirmedRollbackPrep as P;
            use c::RestoreRollbackClaimOutcome as R;
            let prep = match fence {
                _ if fence.is_some() && !claimed.blocks_claim_release() => P::ClaimNotMatched,
                Some(f) => {
                    substrate
                        .prepare_confirmed_create_rollback(db, sandbox_id, f, claimed)
                        .await?
                }
                None => P::Prepared,
            };
            let claim = claimed.confirmed().or_else(|| claimed.candidates().next());
            let cleanup_refs = sandbox_reconcile_cleanup_refs(sandbox_id);
            let mut tx = db.begin().await?;
            let mut route_superseded = prep == P::Superseded && claimed.is_teardown_confirmed();
            let deleted = match (fence, prep) {
                (_, P::ClaimNotMatched | P::Superseded) => false,
                (None, P::Prepared) => {
                    c::delete_failed_create(&mut tx, sandbox_id).await?;
                    true
                }
                (Some(f), P::Prepared) => {
                    if pplx_space_sandbox_store::row_locks::lock_lifecycle(&mut tx, sandbox_id)
                        .await?
                        .is_none()
                    {
                        tx.commit().await?;
                        return Ok(ConfirmedCleanup::Done(true));
                    }
                    if substrate
                        .verify_create_rollback_settlement_in(&mut tx, sandbox_id, f)
                        .await?
                    {
                        c::delete_failed_create_if_owned_or_claimed(&mut tx, sandbox_id, f, claim)
                            .await?
                    } else {
                        route_superseded = true;
                        false
                    }
                }
            };
            if deleted {
                pplx_space_sandbox_teardown::observed_states::delete(&mut tx, sandbox_id).await?;
                delete_reconcile_state_for_elements(&mut tx, &cleanup_refs).await?;
                tx.commit().await?;
                return Ok(ConfirmedCleanup::Done(true));
            }
            if (prep != P::Superseded || route_superseded)
                && let (Some(f), Some(claim)) = (fence, claim)
            {
                let allow_restore = !claimed.blocks_claim_release() || route_superseded;
                let no_exec = prep == P::Prepared || allow_restore;
                match c::restore_failed_create_from_deleting(
                    &mut tx,
                    sandbox_id,
                    f,
                    claim,
                    no_exec,
                    allow_restore,
                )
                .await?
                {
                    R::DeferredByRunningDelete => return Ok(ConfirmedCleanup::Deferred),
                    R::StillClaimed => return Ok(ConfirmedCleanup::Retry),
                    R::Restored | R::Superseded => {}
                }
            }
            let row_gone = pplx_space_sandbox_store::get(&mut tx, sandbox_id)
                .await?
                .is_none();
            tx.commit().await?;
            Ok(ConfirmedCleanup::Done(row_gone))
        }

        type LiveCapPair = (
            Arc<crate::cluster_admission::ClusterSandboxAdmission>,
            crate::client_live_cap::LiveTeardown,
        );

        async fn settle_confirmed_rollback(
            substrate: crate::controllers::substrate::Substrate,
            db: Db,
            (sandbox_id, fence): (SandboxId, Option<CreateRollbackFence>),
            claimed: Arc<CreateRollbackClaimSlot>,
            mut live_cap: Option<LiveCapPair>,
            base_delay: std::time::Duration,
            mut done_tx: Option<tokio::sync::oneshot::Sender<Result<bool, CleanupErr>>>,
        ) {
            let recovery_deadline =
                tokio::time::Instant::now() + std::time::Duration::from_secs(900);
            let mut delay = base_delay;
            let mut attempt = 0u32;
            loop {
                let res =
                    cleanup_confirmed_rollback(&substrate, &db, sandbox_id, fence, &claimed).await;
                if let Some((adm, td)) = live_cap.take_if(|_| claimed.is_teardown_confirmed()) {
                    Box::pin(adm.live_cap().forget(td)).await;
                }
                let mut last_err = match res {
                    Ok(ConfirmedCleanup::Done(row_gone)) => {
                        claimed.clear();
                        if let Some(tx) = done_tx.take() {
                            let _ = tx.send(Ok(row_gone));
                        }
                        return;
                    }
                    Ok(ConfirmedCleanup::Retry) => None,
                    Ok(ConfirmedCleanup::Deferred) => {
                        if let Some(tx) = done_tx.take() {
                            let _ = tx.send(Ok(false));
                        }
                        None
                    }
                    Err(err) => Some(err),
                };
                if claimed.is_empty() && !claimed.blocks_claim_release() {
                    if let Some(tx) = done_tx.take() {
                        let _ = tx.send(last_err.take().map_or(Ok(false), Err));
                    }
                    return;
                }
                if last_err
                    .as_ref()
                    .is_some_and(|e| e.to_string().contains("closed pool"))
                {
                    if let Some(tx) = done_tx.take() {
                        let _ = tx.send(last_err.take().map_or(Ok(false), Err));
                    }
                    return;
                }
                attempt = attempt.saturating_add(1);
                if attempt == 8 {
                    tracing::warn!(
                        %sandbox_id,
                        ?last_err,
                        "exhausted fast create-rollback cleanup retries; continuing background recovery"
                    );
                    if let Some(tx) = done_tx.take() {
                        let _ = tx.send(last_err.take().map_or(Ok(false), Err));
                    }
                } else if attempt > 8 && tokio::time::Instant::now() >= recovery_deadline {
                    tracing::warn!(
                        %sandbox_id,
                        ?last_err,
                        "exhausted bounded create-rollback background recovery window"
                    );
                    if let Some(tx) = done_tx.take() {
                        let _ = tx.send(last_err.take().map_or(Ok(false), Err));
                    }
                    return;
                }
                let wait = if attempt >= 7 {
                    claimed
                        .uncertain_dispatch_remaining()
                        .unwrap_or(delay)
                        .max(delay)
                } else {
                    delay
                };
                tokio::time::sleep(wait).await;
                let max_delay = base_delay.saturating_mul(if attempt >= 8 { 100 } else { 40 });
                delay = (delay * 2).min(max_delay);
            }
        }

        struct RollbackClaimGuard {
            substrate: crate::controllers::substrate::Substrate,
            db: Db,
            id: SandboxId,
            fence: Option<CreateRollbackFence>,
            claimed: Arc<CreateRollbackClaimSlot>,
            live_cap: Option<LiveCapPair>,
            settle_base_delay: std::time::Duration,
            in_flight: Option<tokio::task::JoinHandle<Result<bool, SubstrateError>>>,
            settled: bool,
        }

        impl Drop for RollbackClaimGuard {
            fn drop(&mut self) {
                let can_abort = self.claimed.cancel_if_undispatched();
                if self.settled {
                    return;
                }
                let mut in_flight = self.in_flight.take();
                if can_abort {
                    if let Some(h) = &in_flight {
                        h.abort();
                    } else if self.claimed.is_empty() {
                        return;
                    }
                }
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let (s, d, c) = (
                        self.substrate.clone(),
                        self.db.clone(),
                        Arc::clone(&self.claimed),
                    );
                    let (id, fence, live_cap, base_delay) = (
                        self.id,
                        self.fence,
                        self.live_cap.take(),
                        self.settle_base_delay,
                    );
                    handle.spawn(async move {
                        let res = match in_flight.take() {
                            Some(h) => h.await.ok(),
                            None => None,
                        };
                        if matches!(res, Some(Err(SubstrateError::NotFound { .. }))) {
                            c.mark_teardown_confirmed();
                        }
                        if c.blocks_claim_release() || matches!(res, Some(Ok(true))) {
                            settle_confirmed_rollback(
                                s,
                                d,
                                (id, fence),
                                c,
                                live_cap,
                                base_delay,
                                None,
                            )
                            .await;
                            return;
                        }
                        let Some(f) = fence.filter(|_| !c.is_empty()) else {
                            return;
                        };
                        let mut delay = base_delay;
                        let max_delay = base_delay.saturating_mul(40);
                        for _ in 0..8 {
                            if release_create_rollback_claim(&d, id, f, &c).await {
                                return;
                            }
                            tokio::time::sleep(delay).await;
                            delay = (delay * 2).min(max_delay);
                        }
                        tracing::warn!(sandbox_id = %id, "exhausted create-rollback claim release retries");
                    });
                }
            }
        }

        // Keep teardown request-owned until admission succeeds or its retry
        // window ends. Each in-flight call keeps its substrate-specific bounds;
        // durable ownership after exhausted rollback is a separate obligation.
        let teardown = self.live_teardown(sandbox_id).await;
        let substrate = &self.substrate;
        let claimed = Arc::new(CreateRollbackClaimSlot::new());
        let in_flight = {
            let (s, d, c) = (substrate.clone(), db.clone(), Arc::clone(&claimed));
            tokio::spawn(async move {
                rollback_node_delete(|| async {
                    let cancel = || SubstrateError::Failed {
                        message: "create rollback cancelled".into(),
                    };
                    if c.is_cancelled() {
                        return Err(cancel());
                    }
                    let Some(f) = fence else {
                        if !c.try_mark_destructive_dispatched() {
                            return Err(cancel());
                        }
                        let res = s.delete_execution(sandbox_id).await.map(|()| true);
                        if matches!(res, Ok(true) | Err(SubstrateError::NotFound { .. })) {
                            c.mark_teardown_confirmed();
                        } else if !matches!(res, Err(SubstrateError::NodeDeleteNotAdmitted { .. }))
                        {
                            c.clear_unconfirmed_dispatch();
                        }
                        return res;
                    };
                    s.delete_created_exec(&d, sandbox_id, f, &c).await
                })
                .await
            })
        };
        let mut guard = RollbackClaimGuard {
            substrate: substrate.clone(),
            db: db.clone(),
            id: sandbox_id,
            fence,
            claimed: Arc::clone(&claimed),
            live_cap: self.cluster_admission.clone().zip(teardown),
            settle_base_delay: self.rollback_settle_base_delay,
            in_flight: Some(in_flight),
            settled: false,
        };
        let result = guard
            .in_flight
            .as_mut()
            .expect("spawned rollback task")
            .await
            .unwrap_or_else(|e| {
                Err(SubstrateError::Failed {
                    message: format!("create rollback task failed: {e}"),
                })
            });
        guard.in_flight = None;
        if let Err(err) = &result {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                error = %err,
                "failed to delete substrate backing instance during create rollback"
            );
        }
        // Only a confirmed teardown, or an absent sandbox, uncounts it.
        // Otherwise its pending live-cap member stays to lapse.
        let confirmed = matches!(result, Ok(true) | Err(SubstrateError::NotFound { .. }));
        if confirmed {
            claimed.mark_teardown_confirmed();
        } else if !claimed.blocks_claim_release() {
            guard.settled = match fence {
                Some(f) => release_create_rollback_claim(db, sandbox_id, f, &claimed).await,
                None => true,
            };
            let absent = pplx_space_sandbox_store::get(db, sandbox_id)
                .await
                .is_ok_and(|r| r.is_none());
            return matches!(result, Ok(false)) && absent;
        }
        let await_settlement =
            confirmed || (claimed.blocks_claim_release() && claimed.are_pods_deleted());
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let live_cap = guard.live_cap.take();
        tokio::spawn(settle_confirmed_rollback(
            substrate.clone(),
            db.clone(),
            (sandbox_id, fence),
            Arc::clone(&claimed),
            live_cap,
            self.rollback_settle_base_delay,
            await_settlement.then_some(done_tx),
        ));
        guard.settled = true;
        if !await_settlement {
            return false;
        }
        match done_rx.await {
            Ok(Ok(row_gone)) => row_gone,
            Ok(Err(err)) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    error = %err,
                    "failed to clean sandbox reconcile state during create rollback"
                );
                false
            }
            Err(_) => false,
        }
    }
}

#[cfg(test)]
pub(super) mod postgres_tests;
#[cfg(test)]
mod rollback_tests;
#[cfg(test)]
mod transport_tests;

pub(super) fn require_access_idle_update_acknowledgement(
    response: tonic::Response<TouchAutoLifecycleResponse>,
) -> Result<(), ControllerError> {
    if response
        .metadata()
        .get(pplx_space_sbx_mgr_client::ACCESS_IDLE_UPDATE_ACK_METADATA)
        .is_some_and(|value| value == "1")
        && matches!(
            AutoLifecycleTouchResult::try_from(response.get_ref().result),
            Ok(AutoLifecycleTouchResult::Applied | AutoLifecycleTouchResult::AlreadyCurrent)
        )
    {
        Ok(())
    } else {
        Err(ControllerError::service_unavailable(
            "sandbox deadline was not acknowledged",
        ))
    }
}
