//! Bounded ingress waiting over independently owned access activation.
#[cfg(test)]
use super::lifecycle;
use super::{SandboxController, spaced};
#[cfg(test)]
use crate::controllers::substrate::Substrate;
use crate::controllers::substrate::{ExecutionActivityKind, SubstrateAdapter};
use crate::metrics::sandbox::api::SandboxApiMetricIdentity;
#[cfg(test)]
use pplx_space_auto_lifecycle::AutoLifecyclePolicy;
use pplx_space_node_api_client::activation::IngressActivation;
use pplx_space_node_api_client::proto::ImplicitWakeActivity;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_lifecycle::implicit_wake::ImplicitWakeQueue;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_substrate::fetch_sandbox;
use std::{sync::Arc, time::Duration};
use tokio::sync::Semaphore;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tonic::Status;
use tracing::Instrument as _;

struct Activator {
    backend: Arc<dyn AccessBackend>,
    owners: ActivationOwners,
    /// Set when the implicit-wake request of a session route waiting on a
    /// `started` sandbox with no node runs its started recovery
    /// ([`started_recovery::SESSION_ROUTE_STARTED_RECOVERY_ENABLED_ENV`]).
    started_recovery: Option<started_recovery::StartedRecoveries>,
}
struct StoredAccess {
    db: Db,
    controller: SandboxController,
    /// Queues, or joins, the wake a session waits for, for the sandbox row
    /// read here.
    wakes: Arc<dyn ImplicitWakeQueue>,
}

#[derive(Clone, Copy)]
struct Observation {
    lifecycle: SandboxLifecycle,
    access_wake: bool,
    restore_owned: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AccessOutcome {
    Ready,
    RestoreOwned,
}

#[tonic::async_trait]
trait AccessBackend: Send + Sync {
    async fn observe(&self, id: SandboxId) -> Result<Observation, Status>;
    /// Read-only probe: no wake, recovery, or lifecycle reconciliation. On
    /// Direct, the lookup may place a `started` row that has no active node
    /// back on the node still running it. It changes no lifecycle and
    /// reserves no generation.
    async fn reachable(&self, id: SandboxId) -> Result<bool, Status>;
    async fn access(&self, id: SandboxId) -> Result<AccessOutcome, Status>;
    /// Queue, or join, the system wake a session on the sandbox waits for,
    /// when it is at rest and its wake policy lets `activity` wake it.
    async fn queue_implicit_wake(
        &self,
        id: SandboxId,
        activity: ExecutionActivityKind,
    ) -> Result<bool, Status>;
    /// Read-only: whether `id` is a `started` sandbox with no node that a
    /// session route's started recovery may run for now.
    async fn started_recovery_eligibility(
        &self,
        id: SandboxId,
    ) -> Result<started_recovery::Eligibility, Status>;
    /// Run `id`'s started recovery through the wake path, as `activity`,
    /// after judging the row again.
    async fn recover_started(
        &self,
        id: SandboxId,
        activity: ExecutionActivityKind,
    ) -> Result<crate::metrics::internal_api::StartedRecoveryResult, Status>;
}

/// Detached request waiters cannot create unbounded accepted activation tasks.
struct ActivationOwners {
    tasks: TaskTracker,
    slots: Arc<Semaphore>,
    shutdown: CancellationToken,
}
impl ActivationOwners {
    async fn access(
        &self,
        backend: Arc<dyn AccessBackend>,
        id: SandboxId,
    ) -> Result<AccessOutcome, Status> {
        if self.shutdown.is_cancelled() {
            return Err(Status::unavailable("ingress activation is shutting down"));
        }
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Status::resource_exhausted("ingress activation capacity exhausted"))?;
        // Dropping this JoinHandle only detaches the waiter. The task retains
        // the permit and runs the existing substrate owner through publication.
        // The waiter normally awaits it, so it runs under the waiter's span.
        self.tasks
            .spawn(
                async move {
                    let _permit = permit;
                    let result = backend.access(id).await;
                    if let Err(error) = &result {
                        tracing::warn!(sandbox_id = %id, %error, "ingress access activation failed");
                    }
                    result
                }
                .in_current_span(),
            )
            .await
            .map_err(|error| Status::internal(format!("ingress activation task failed: {error}")))?
    }
}

/// Reuse the API's controller, admission, caches and lifecycle task ownership.
pub(crate) fn ingress_activation(
    db: impl Into<Db>,
    controller: SandboxController,
    wakes: Arc<dyn ImplicitWakeQueue>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
) -> Arc<dyn IngressActivation> {
    let started_recovery = started_recovery::session_route_started_recovery_enabled()
        .then(|| started_recovery::StartedRecoveries::new(tasks.clone(), shutdown.clone()));
    if started_recovery.is_some() {
        tracing::info!(
            "session route requests run started recovery for started sandboxes with no node"
        );
    }
    Arc::new(Activator {
        backend: Arc::new(StoredAccess {
            db: db.into(),
            controller,
            wakes,
        }),
        owners: ActivationOwners {
            tasks,
            slots: Arc::new(Semaphore::new(128)),
            shutdown,
        },
        started_recovery,
    })
}

#[tonic::async_trait]
impl AccessBackend for StoredAccess {
    async fn queue_implicit_wake(
        &self,
        id: SandboxId,
        activity: ExecutionActivityKind,
    ) -> Result<bool, Status> {
        let Some(sandbox) = fetch_sandbox(&self.db, id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
        else {
            return Ok(false);
        };
        self.wakes
            .queue_implicit_wake(&sandbox, activity)
            .await
            .map_err(|error| {
                Status::unavailable(format!("could not queue the command wake: {error:?}"))
            })
    }
    async fn started_recovery_eligibility(
        &self,
        id: SandboxId,
    ) -> Result<started_recovery::Eligibility, Status> {
        let Some(sandbox) = fetch_sandbox(&self.db, id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
        else {
            return Ok(started_recovery::Eligibility::NotStranded);
        };
        self.judge_started_recovery(&sandbox).await
    }
    async fn recover_started(
        &self,
        id: SandboxId,
        activity: ExecutionActivityKind,
    ) -> Result<crate::metrics::internal_api::StartedRecoveryResult, Status> {
        use crate::metrics::internal_api::StartedRecoveryResult;
        // The request is no authority once the row has moved: judge it again.
        let Some(sandbox) = fetch_sandbox(&self.db, id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
        else {
            return Ok(StartedRecoveryResult::NoLongerEligible);
        };
        if self.judge_started_recovery(&sandbox).await? != started_recovery::Eligibility::Eligible {
            return Ok(StartedRecoveryResult::NoLongerEligible);
        }
        // The wake path claims or joins the started recovery. Carrying the
        // session's activity, rather than none, is what makes a suspend that
        // supersedes the recovery redrive as this implicit wake, which the
        // node refuses when the suspended sandbox's policy does not let
        // `activity` wake it.
        self.controller
            .action(
                &self.db,
                id,
                Some(&sandbox),
                SandboxApiMetricIdentity::native("session_route"),
                super::lifecycle::SandboxAction::ImplicitWake(activity),
                None,
                // The session acts for the sandbox's recorded client.
                crate::controllers::substrate::ActivationClient::Inherit,
            )
            .await
            .map_err(|error| Status::unavailable(error.to_string()))?;
        let after = fetch_sandbox(&self.db, id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?;
        Ok(
            if after.is_some_and(|after| {
                after.lifecycle == SandboxLifecycle::Started.as_str()
                    && after.active_node_id.is_some()
            }) {
                StartedRecoveryResult::Recovered
            } else {
                StartedRecoveryResult::NotRecovered
            },
        )
    }
    async fn observe(&self, id: SandboxId) -> Result<Observation, Status> {
        let sandbox = fetch_sandbox(&self.db, id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
            .ok_or_else(|| Status::not_found("sandbox not found"))?;
        Ok(Observation {
            lifecycle: sandbox
                .lifecycle
                .parse::<SandboxLifecycle>()
                .map_err(|error| Status::internal(error.to_string()))?,
            access_wake: ExecutionActivityKind::Access
                .allows_implicit_wake(&sandbox.auto_lifecycle),
            restore_owned: pplx_space_sandbox_store::restore_owner_active(&self.db, id)
                .await
                .map_err(|error| Status::internal(error.to_string()))?,
        })
    }
    async fn reachable(&self, id: SandboxId) -> Result<bool, Status> {
        let sandbox = fetch_sandbox(&self.db, id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
            .ok_or_else(|| Status::not_found("sandbox not found"))?;
        // The earlier observation cannot authorize a later activation. Even if
        // lifecycle changes after this read, this probe cannot initiate work.
        if sandbox.lifecycle != SandboxLifecycle::Started.as_str() || sandbox.command_ready_pending
        {
            return Ok(false);
        }
        super::lifecycle::ensure_access_path_not_blocked_by_drain(
            &self.db,
            &sandbox,
            super::lifecycle::SandboxAction::Spaced,
        )
        .await
        .map_err(|error| Status::unavailable(error.to_string()))?;
        self.controller
            .substrate()
            .probe_runtime_client(id)
            .await
            .map(|client| client.is_some())
            .map_err(|error| Status::unavailable(error.to_string()))
    }
    async fn access(&self, id: SandboxId) -> Result<AccessOutcome, Status> {
        // Re-read policy/lifecycle at activation entry; the observation is not
        // authority to wake after an intervening policy or lifecycle change.
        let sandbox = fetch_sandbox(&self.db, id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
            .ok_or_else(|| Status::not_found("sandbox not found"))?;
        let lifecycle = sandbox
            .lifecycle
            .parse::<SandboxLifecycle>()
            .map_err(|error| Status::internal(error.to_string()))?;
        validate_access(
            lifecycle,
            ExecutionActivityKind::Access.allows_implicit_wake(&sandbox.auto_lifecycle),
        )?;
        if lifecycle == SandboxLifecycle::Paused {
            // A resident worker is reachable while paused, but bridge setup
            // requires a running guest. Finish the shared wake path, including
            // lifecycle publication, inside the cancellation-independent owner.
            self.controller
                .action(
                    &self.db,
                    id,
                    Some(&sandbox),
                    SandboxApiMetricIdentity::native("ingress"),
                    super::lifecycle::SandboxAction::ImplicitWake(ExecutionActivityKind::Access),
                    None,
                    // Ingress acts for the sandbox's recorded client.
                    crate::controllers::substrate::ActivationClient::Inherit,
                )
                .await
                .map_err(|error| Status::unavailable(error.to_string()))?;
            // A concurrent suspend can supersede a successful wake submission.
            if self.observe(id).await?.lifecycle != SandboxLifecycle::Started {
                return Err(Status::unavailable("ingress wake has not reached started"));
            }
            return Ok(AccessOutcome::Ready);
        }
        match spaced::connect_spaced_runtime_client(
            self.controller.substrate(),
            self.controller.lifecycle.cluster_admission.as_ref(),
            true,
            &self.db,
            &sandbox,
            SandboxApiMetricIdentity::native("ingress"),
            Some(ExecutionActivityKind::Access),
        )
        .await
        {
            Ok(_) => Ok(AccessOutcome::Ready),
            Err(error)
                if error.retry_after_cause()
                    == Some(crate::controllers::ControllerRetryAfterCause::RestoreInFlight) =>
            {
                Ok(AccessOutcome::RestoreOwned)
            }
            // A policy refusal is terminal for this request, unlike a runtime
            // that is merely unavailable.
            Err(error) if error.status() == axum::http::StatusCode::CONFLICT => {
                Err(Status::failed_precondition(error.to_string()))
            }
            Err(error) => Err(Status::unavailable(error.to_string())),
        }
    }
}

impl StoredAccess {
    async fn judge_started_recovery(
        &self,
        sandbox: &pplx_space_sandbox_store::direct::sandbox_listing::Sandbox,
    ) -> Result<started_recovery::Eligibility, Status> {
        let placed = sandbox.active_node_id.is_some();
        let substrate_supported = self
            .controller
            .substrate_capabilities()
            .recovers_unplaced_started_execution;
        let unplaced_started = sandbox.lifecycle == SandboxLifecycle::Started.as_str() && !placed;
        // Only a stranded row on a substrate that can recover it costs the second read.
        let activation_pending = unplaced_started && substrate_supported && {
            let target_id = pplx_space_public_api::PublicSandboxId::from(sandbox.id).to_string();
            pplx_space_sandbox_store::activation_observation(
                &self.db,
                sandbox.org_id,
                sandbox.id,
                &target_id,
            )
            .await
            .map_err(|error| Status::internal(error.to_string()))?
            .is_none_or(|observed| {
                observed.activation_pending || observed.activation_attempt_active
            })
        };
        Ok(started_recovery::judge(
            &sandbox.lifecycle,
            placed,
            substrate_supported,
            sandbox.placement_changed_at,
            activation_pending,
            time::OffsetDateTime::now_utc(),
        ))
    }
}

fn validate_access(lifecycle: SandboxLifecycle, access_wake: bool) -> Result<(), Status> {
    if !matches!(
        lifecycle,
        SandboxLifecycle::Started
            | SandboxLifecycle::Paused
            | SandboxLifecycle::Suspended
            | SandboxLifecycle::Restoring
    ) {
        return Err(Status::failed_precondition(
            "sandbox lifecycle cannot serve ingress",
        ));
    }
    if lifecycle != SandboxLifecycle::Started && !access_wake {
        return Err(Status::failed_precondition(
            "automatic access wake is disabled",
        ));
    }
    Ok(())
}

fn map_implicit_wake_activity(activity: ImplicitWakeActivity) -> ExecutionActivityKind {
    match activity {
        ImplicitWakeActivity::Command => ExecutionActivityKind::Command,
        // Unspecified, as from a resolver that does not name it, is the
        // stricter rule.
        ImplicitWakeActivity::Access | ImplicitWakeActivity::Unspecified => {
            ExecutionActivityKind::Access
        }
    }
}

#[tonic::async_trait]
impl IngressActivation for Activator {
    async fn queue_implicit_wake(
        &self,
        id: SandboxId,
        activity: ImplicitWakeActivity,
        _timeout: Duration,
    ) -> Result<bool, Status> {
        if self.owners.shutdown.is_cancelled() {
            return Err(Status::unavailable("ingress activation is shutting down"));
        }
        // An ordinary implicit wake never authorizes started recovery, even if
        // the row is `started` without a node by the time the owner reads it.
        self.backend
            .queue_implicit_wake(id, map_implicit_wake_activity(activity))
            .await
    }

    async fn request_started_recovery(
        &self,
        id: SandboxId,
        activity: ImplicitWakeActivity,
        _timeout: Duration,
    ) -> Result<bool, Status> {
        if self.owners.shutdown.is_cancelled() {
            return Err(Status::unavailable("ingress activation is shutting down"));
        }
        let activity = map_implicit_wake_activity(activity);
        if let Some(recoveries) = &self.started_recovery {
            match self.backend.started_recovery_eligibility(id).await {
                Ok(started_recovery::Eligibility::Eligible) => {
                    if recoveries.start(self.backend.clone(), id, activity)
                        != crate::metrics::internal_api::StartedRecoveryDecision::Declined
                    {
                        // The route keeps waiting; it learns the outcome
                        // from its own next resolve.
                        return Ok(true);
                    }
                }
                Ok(started_recovery::Eligibility::Declined(reason)) => {
                    crate::metrics::internal_api::started_recovery_decision(
                        crate::metrics::internal_api::StartedRecoveryDecision::Declined,
                        reason,
                    );
                }
                Ok(started_recovery::Eligibility::NotStranded) => {}
                // The implicit wake answers as it always did.
                Err(error) => {
                    tracing::warn!(sandbox_id = %id, %error, "could not judge a session route's started recovery");
                }
            }
        }
        self.backend.queue_implicit_wake(id, activity).await
    }

    async fn prepare(&self, id: SandboxId, timeout: Duration) -> Result<(), Status> {
        let work = async {
            if self.owners.shutdown.is_cancelled() {
                return Err(Status::unavailable("ingress activation is shutting down"));
            }
            let mut observing = false;
            let mut delay = Duration::from_millis(100);
            loop {
                let state = self.backend.observe(id).await?;
                validate_access(state.lifecycle, state.access_wake)?;
                if observing && state.lifecycle == SandboxLifecycle::Started {
                    return Ok(());
                }
                if state.restore_owned {
                    if !observing {
                        crate::metrics::internal_api::ingress_preparation_path(true);
                    }
                    observing = true;
                } else if observing {
                    return Err(Status::unavailable(
                        "restore owner ended without a usable route",
                    ));
                } else {
                    if state.lifecycle == SandboxLifecycle::Started
                        && self.backend.reachable(id).await?
                    {
                        return Ok(());
                    }
                    crate::metrics::internal_api::ingress_preparation_path(false);
                    match self.owners.access(self.backend.clone(), id).await? {
                        AccessOutcome::Ready => return Ok(()),
                        AccessOutcome::RestoreOwned => {
                            crate::metrics::internal_api::ingress_preparation_path(true);
                            observing = true;
                        }
                    }
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_millis(500));
            }
        };
        tokio::time::timeout(timeout, work)
            .await
            .map_err(|_| Status::deadline_exceeded("ingress activation deadline exceeded"))?
    }
}

mod started_recovery;

#[cfg(test)]
mod tests;
