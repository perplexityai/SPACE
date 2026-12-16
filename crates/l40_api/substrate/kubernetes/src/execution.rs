use super::pod_ops::{ActivationWakeFailure, MaterializeError, UpgradePod, WakeDispatchStatus};
use super::pod_runtime_upgrade::{
    MissingPod, NotStartedPod, PodUpgradeFailure, PodUpgradeWait, settled_pod_is_recorded,
};
use super::support::{activation_wake_action, remaining_ready_window, wake_request_route_identity};
use super::wait_ready::CommandReadyPod;
use super::*;
use crate::metrics::sandbox::api::{RestoreClaimLap, WakeCoalesceOutcome};
use pplx_space_events::{
    SandboxEvent, SandboxEventBoolField, SandboxEventDetails, SandboxEventSource, SandboxEventType,
};
use pplx_space_sandbox_model::{
    SandboxActivationAttemptId, SandboxLifecycle, SandboxTransitionTargetState,
};
use pplx_space_sandbox_pod::EvacuationPlacement;
use pplx_space_substrate::runtime_upgrade::UpgradeActivation;
use pplx_space_substrate::{
    ActivationOptions, CapPolicy, ChargeState, KeyResolution, RecoveryCharge,
};
use pplx_space_work_coalescer::{
    JoinError as CoalesceJoinError, Role as CoalesceRole, WorkOutcome,
};
use std::{
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
};

/// Backoff shared by both follower joins (started recovery and the user
/// restore lease): first poll after the initial delay, doubling to the max.
const RECOVERY_JOIN_INITIAL_DELAY: Duration = Duration::from_millis(100);
const RECOVERY_JOIN_MAX_DELAY: Duration = Duration::from_secs(5);
/// How much longer a coalesced-wake caller waits on the shared run beyond its
/// own readiness budget. The pod-leader's run is internally bounded by the
/// same budget, so at the boundary the caller's watch-wait races the run's
/// own deadline; without this grace the race replaces the run's typed error
/// (e.g. `RestoreInFlight` with a lease-derived retry hint) with a generic
/// budget-elapsed error. The grace only covers publish/scheduling latency —
/// the run itself never runs longer because of it.
const COALESCED_RUN_PUBLISH_GRACE: Duration = Duration::from_millis(500);
/// How long a deferring caller keeps retrying a fenced restore claim inside
/// its slot before handing the wait back.
pub(crate) const RETRY_DEFERRAL_GRACE: Duration = Duration::from_secs(2);

/// The follower-join backoff's two bounds, carried on the substrate so a
/// test can shorten a join's re-check without touching the wake path it is
/// exercising. Every production substrate takes [`Default`], which is
/// [`RECOVERY_JOIN_INITIAL_DELAY`] doubling to [`RECOVERY_JOIN_MAX_DELAY`].
#[derive(Clone, Copy, Debug)]
pub(super) struct RecoveryJoinBackoffPolicy {
    initial: Duration,
    max: Duration,
}

impl Default for RecoveryJoinBackoffPolicy {
    fn default() -> Self {
        Self {
            initial: RECOVERY_JOIN_INITIAL_DELAY,
            max: RECOVERY_JOIN_MAX_DELAY,
        }
    }
}

impl RecoveryJoinBackoffPolicy {
    #[cfg(test)]
    pub(super) fn with_bounds(initial: Duration, max: Duration) -> Self {
        Self { initial, max }
    }
}

/// User-restore follower poll delay, owned by the caller's whole
/// wake/restore attempt: scoping it to a single join would reset it on
/// every `Claimable` rejoin and let a losing herd lap the claim at the
/// initial delay indefinitely.
struct RecoveryJoinBackoff {
    delay: Duration,
    max: Duration,
}

impl RecoveryJoinBackoff {
    fn new(policy: RecoveryJoinBackoffPolicy) -> Self {
        Self {
            delay: policy.initial,
            max: policy.max,
        }
    }

    fn next_delay(&mut self) -> Duration {
        let delay = self.delay;
        self.delay = delay.saturating_mul(2).min(self.max);
        delay
    }
}

/// Outcome of a bounded follower join on the user restore lease.
pub(super) enum UserRestoreJoin {
    /// The lease owner completed the restore with a routable execution.
    Completed(Box<ExecutionBinding>),
    /// The lease lapsed without a routable outcome; the caller may retry its
    /// own claim.
    Claimable,
}

enum StartedRecoveryJoin {
    Completed(Box<ExecutionBinding>),
    SupersededBySuspend(Box<Sandbox>),
}

enum StartedRecoveryClaimOutcome {
    Owned(StartedRecoveryOwnership),
    Joined(Box<ExecutionBinding>),
    SupersededBySuspend {
        sandbox: Box<Sandbox>,
        retired_generation: Option<i64>,
    },
}

pub(super) fn should_join_started_recovery(
    lifecycle: SandboxLifecycle,
    target_state: SandboxLifecycle,
) -> bool {
    lifecycle == SandboxLifecycle::Started && target_state == SandboxLifecycle::Started
}

fn parse_sandbox_lifecycle(lifecycle: &str) -> Result<SandboxLifecycle, SubstrateError> {
    normalize_lifecycle(lifecycle)
        .parse::<SandboxLifecycle>()
        .map_err(|err| SubstrateError::Conflict {
            message: format!("invalid sandbox lifecycle for recovery: {err}"),
        })
}

/// Map a `SandboxLifecycle` target into the proto `WakeTargetState`
/// wire enum that sbx-mgr's `Wake` and `Start` accept. `Started`, `Paused`
/// and `Stopped` are the restore targets; anything else is a caller bug (and
/// the substrate-trait `restore_execution` enforces `Started` at its boundary,
/// so the user-API path is unaffected). `Stopped` is the drain's re-placement
/// of an evacuated stopped sandbox, which
/// [`KubernetesSubstrate::restore_execution_inner`] admits for evacuation
/// restores only.
fn sandbox_lifecycle_to_wake_target_proto(
    lifecycle: SandboxLifecycle,
) -> Result<i32, SubstrateError> {
    use pplx_space_sbx_mgr_client::proto::WakeTargetState;
    match restore_transition_target_state(lifecycle)? {
        SandboxTransitionTargetState::Started => Ok(WakeTargetState::Started as i32),
        SandboxTransitionTargetState::Paused => Ok(WakeTargetState::Paused as i32),
        SandboxTransitionTargetState::Stopped => Ok(WakeTargetState::Stopped as i32),
        other => Err(SubstrateError::Conflict {
            message: format!("restore target {other:?} has no wake target state"),
        }),
    }
}

/// The activation-attempt target a restore to `lifecycle` records, and the one
/// definition of which restore targets exist.
/// [`sandbox_lifecycle_to_wake_target_proto`] maps through it, and
/// [`KubernetesSubstrate::restore_execution_inner`] calls that before claiming.
fn restore_transition_target_state(
    lifecycle: SandboxLifecycle,
) -> Result<SandboxTransitionTargetState, SubstrateError> {
    match lifecycle {
        SandboxLifecycle::Started => Ok(SandboxTransitionTargetState::Started),
        SandboxLifecycle::Paused => Ok(SandboxTransitionTargetState::Paused),
        SandboxLifecycle::Stopped => Ok(SandboxTransitionTargetState::Stopped),
        other => Err(SubstrateError::Conflict {
            message: format!(
                "restore target_state must be Started, Paused or Stopped, got {other}"
            ),
        }),
    }
}

pub(super) fn ensure_wake_recovery_lifecycle(sandbox: &Sandbox) -> Result<(), SubstrateError> {
    let lifecycle = parse_sandbox_lifecycle(&sandbox.lifecycle)?;
    if lifecycle == SandboxLifecycle::Suspending {
        Err(SubstrateError::suspend_in_flight(sandbox.id))
    } else if is_wake_recovery_lifecycle(&sandbox.lifecycle) {
        Ok(())
    } else {
        Err(SubstrateError::Conflict {
            message: format!(
                "sandbox cannot be woken while lifecycle is {}",
                sandbox.lifecycle
            ),
        })
    }
}

/// What [`KubernetesSubstrate::reclaim_lapsed_restore`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LapsedRestoreReclaim {
    /// This request drove the restore's wake under its own claim.
    Reclaimed,
    /// An owner holds the restore again; keep joining it.
    OwnerReturned,
    /// The row isn't this request's to reclaim (a drain owns it, it moved
    /// on, or too little budget is left).
    Declined,
}

/// Below this much of its readiness budget, a request joining a restore
/// whose owner lapsed doesn't reclaim it: the claim would take the lease only
/// to fail its wake at once.
const MIN_RESTORE_RECLAIM_WINDOW: Duration = Duration::from_secs(1);

#[derive(Clone)]
struct RestoreClaimHandling {
    preclaimed: Option<RestoreClaim>,
    cleanup_on_failure: bool,
}

/// Implicit wake always targets Started and retains its policy source through
/// detached activation and recovery; explicit evacuation can target Paused or
/// Stopped.
#[derive(Clone, Copy)]
pub(super) enum WakeTarget {
    Explicit(SandboxLifecycle),
    Implicit(ExecutionActivityKind),
}
impl WakeTarget {
    fn state(self) -> SandboxLifecycle {
        match self {
            Self::Explicit(state) => state,
            Self::Implicit(_) => SandboxLifecycle::Started,
        }
    }
    fn activity(self) -> Option<ExecutionActivityKind> {
        match self {
            Self::Explicit(_) => None,
            Self::Implicit(activity) => Some(activity),
        }
    }
    fn started(activity: Option<ExecutionActivityKind>) -> Self {
        activity.map_or(Self::Explicit(SandboxLifecycle::Started), Self::Implicit)
    }
}

struct PreparedWakeDrive {
    prepared: PreparedWakeSandbox,
    timeout: Duration,
    metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
    intent: RestoreIntent,
    cleanup_on_failure: bool,
    join_deadline: Instant,
    pod_materialization_entered: Arc<AtomicBool>,
    live: pplx_space_substrate::client_live_cap::LiveHandoff,
}

impl RestoreClaimHandling {
    /// The caller charged `claim` itself; the wake drops its intent's charge.
    fn preclaimed_with_cleanup(claim: RestoreClaim) -> Self {
        Self {
            preclaimed: Some(claim),
            cleanup_on_failure: true,
        }
    }

    fn claim_and_cleanup_on_failure() -> Self {
        Self {
            preclaimed: None,
            cleanup_on_failure: true,
        }
    }
}

impl KubernetesSubstrate {
    /// Decide a lease winner's live cap (`CapPolicy::ReserveAtClaim`, RFC
    /// Decision 6). A fresh claim from `suspended` gives the sandbox a new
    /// runtime for certain, so it reserves before its charge and becomes
    /// `Reserved`. (`FreshFromStopped` is evacuation-only, whose charge is
    /// uncapped, so it never reaches this arm with `ReserveAtClaim`.) A
    /// takeover of a lapsed `restoring` lease can reuse the pod an earlier
    /// attempt built, so it becomes `Check` and is decided where a pod would be
    /// created. Any other policy passes through.
    async fn decide_restore_claim_cap(
        &self,
        charge: &RecoveryCharge,
        sandbox_id: SandboxId,
        claim: RestoreClaim,
    ) -> Result<
        (
            RecoveryCharge,
            Option<pplx_space_substrate::client_live_cap::LiveReservation>,
        ),
        SubstrateError,
    > {
        if charge.cap() != CapPolicy::ReserveAtClaim {
            return Ok((charge.clone(), None));
        }
        match claim {
            RestoreClaim::FreshFromSuspended { .. } | RestoreClaim::FreshFromStopped => {
                let record = self.unresolved_record(charge, sandbox_id).await?;
                let live = charge.reserve_live_cap(sandbox_id, record.as_ref()).await?;
                Ok((charge.with_cap(CapPolicy::Reserved), live))
            }
            RestoreClaim::RedroveRestoring { .. } => {
                let checked = charge.with_cap(CapPolicy::Check);
                self.precheck_live_cap_before_takeover_charge(&checked, sandbox_id)
                    .await?;
                Ok((checked, None))
            }
        }
    }

    /// The sandbox's record, for a charge that didn't resolve its client at
    /// entry; every lease-claiming caller resolved it, so this reads nothing
    /// for them.
    async fn unresolved_record(
        &self,
        charge: &RecoveryCharge,
        sandbox_id: SandboxId,
    ) -> Result<Option<pplx_space_accounts::ClientId>, SubstrateError> {
        Ok(match charge.attribution().key() {
            KeyResolution::Unresolved => {
                self.store
                    .require_sandbox(sandbox_id)
                    .await?
                    .activating_client_id
            }
            KeyResolution::Resolved(_) => None,
        })
    }

    /// Before a lease takeover's charge: the takeover's cap is decided where
    /// a pod would be created (`Check`), after its token is spent. When no
    /// reusable pod is visible, a read-only pre-check refuses a client at its
    /// cap first, so each retry of a takeover doesn't spend a token only to
    /// be refused. A refusal here is a refused charge: the caller releases
    /// the claim.
    pub(super) async fn precheck_live_cap_before_takeover_charge(
        &self,
        charge: &RecoveryCharge,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        // With no cap configured, skip the pod-store scan and the record
        // read: they only feed the check.
        if charge.state() != ChargeState::Enforce
            || charge.cap() != CapPolicy::Check
            || !charge.live_cap_configured()
            || self.sandbox_has_reusable_pod(sandbox_id)
        {
            return Ok(());
        }
        let record = self.unresolved_record(charge, sandbox_id).await?;
        charge.precheck_live_cap(sandbox_id, record.as_ref()).await
    }

    /// Before a deferred cold charge that runs ahead of
    /// `ensure_pod_exists`'s decision: when the reflector shows no reusable
    /// pod for the sandbox, a read-only pre-check of the live cap refuses a
    /// client at its cap before it spends a cluster token on every retry. A
    /// reusable pod is reused, so the pre-check is skipped and a running
    /// sandbox is never refused.
    pub(super) async fn precheck_live_cap_before_cold_charge(
        &self,
        charge: &RecoveryCharge,
        sandbox: &Sandbox,
    ) -> Result<(), SubstrateError> {
        if charge.state() != ChargeState::Enforce
            || !matches!(charge.cap(), CapPolicy::Check | CapPolicy::ReserveAtClaim)
            || !charge.live_cap_configured()
            || self.sandbox_has_reusable_pod(sandbox.id)
        {
            return Ok(());
        }
        charge
            .precheck_live_cap(sandbox.id, sandbox.activating_client_id.as_ref())
            .await
    }

    /// Refuse a user restore that would win a fresh claim from `suspended`
    /// only to have its charge rejected, before it writes that claim.
    ///
    /// A shed restore otherwise claims the row (`suspended -> restoring` under
    /// a new lease, clearing any evacuation marker) and then reverts it in a
    /// second transaction, so every retry of a client the cluster limiter is
    /// refusing costs two row-locking write transactions. This reads the
    /// claim's guards and the bucket instead, and writes nothing.
    ///
    /// Refuses only a row the claim would take fresh from `suspended`. Any
    /// other row goes on to the claim unchanged: a live lease is joined, a
    /// lapsed one is taken over, and refusals that come from the claim
    /// (a dropped memory, a drain's re-placement) keep their own errors. The
    /// client's live cap is pre-checked first when the claim would decide
    /// it, so a client at its cap still gets the live-cap refusal it would
    /// have had, ahead of the cluster's. Every read fails open to the claim,
    /// whose charge after it stays the backstop for a refill or a concurrent
    /// claim between the two.
    pub(super) async fn precheck_fresh_restore_admission(
        &self,
        charge: &RecoveryCharge,
        sandbox_id: SandboxId,
    ) -> Result<(), SubstrateError> {
        if !charge.enforces_admission() {
            return Ok(());
        }
        match self
            .store
            .user_restore_claimable_from_suspended(sandbox_id)
            .await
        {
            Ok(true) => {}
            Ok(false) => return Ok(()),
            Err(error) => {
                tracing::debug!(
                    sandbox_id = %sandbox_id,
                    error = %error,
                    "restore admission pre-check could not read claimability; deferring to the claim"
                );
                return Ok(());
            }
        }
        if charge.cap() == CapPolicy::ReserveAtClaim && charge.live_cap_configured() {
            let record = self.unresolved_record(charge, sandbox_id).await?;
            charge
                .precheck_live_cap(sandbox_id, record.as_ref())
                .await?;
        }
        charge.precheck_restore_claim().await
    }

    /// Whether the reflector holds a pod for `sandbox_id`, labeled or not,
    /// that this activation can reuse: not being deleted, and either ready or
    /// still `Pending` (starting) without the scheduler having marked it
    /// Unschedulable. A pod left on a lost node keeps its `Running` phase but
    /// stops reading as ready once the node does, and an unschedulable pinned
    /// restore pod is about to be replaced by a re-drive, so neither skips the
    /// pre-check for the replacement it's about to need.
    fn sandbox_has_reusable_pod(&self, sandbox_id: SandboxId) -> bool {
        let sandbox_id = sandbox_id.to_string();
        self.pod_store
            .find(|pod| {
                (pod.is_ready()
                    || (pod.phase() == Some("Pending") && pod.unschedulable_message().is_none()))
                    && !pod.is_deleting()
                    && !pod.is_terminal()
                    && pod.annotation_or_label(super::sandbox_pod_view::SandboxPodKey::SandboxId)
                        == Some(sandbox_id.as_str())
            })
            .is_some()
    }

    async fn publish_started_recovery_completion(
        &self,
        sandbox_id: SandboxId,
        generation: Option<i64>,
        activation_attempt_id: Option<SandboxActivationAttemptId>,
        completion: StartedRecoveryCompletion,
    ) {
        if let Some(generation) = generation
            && let Err(update_err) = self
                .store
                .complete_started_recovery(
                    sandbox_id,
                    generation,
                    activation_attempt_id,
                    completion,
                )
                .await
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                generation,
                %completion,
                error = %update_err,
                "failed to publish started sandbox recovery completion"
            );
        }
    }

    pub(crate) async fn publish_started_recovery_result<T>(
        &self,
        sandbox_id: SandboxId,
        generation: Option<i64>,
        activation_attempt_id: Option<SandboxActivationAttemptId>,
        result: &Result<T, SubstrateError>,
    ) {
        if let Some(completion) = started_recovery_completion_for_result(result) {
            self.publish_started_recovery_completion(
                sandbox_id,
                generation,
                activation_attempt_id,
                completion,
            )
            .await;
        }
    }

    fn cached_restore_pod(&self, pod_name: &str, generation: u64) -> Option<Arc<SandboxPodView>> {
        let pod = self.lookup_sandbox_pod(pod_name)?;
        let observed_generation = pod
            .annotation(SandboxPodKey::ExecutionGeneration)?
            .parse::<u64>()
            .ok()?;
        // Re-drives can reuse a Pod name while the reflector still holds the
        // previous object. Never link or report placement for that generation.
        (observed_generation == generation).then_some(pod)
    }

    fn record_restore_pod_placement(&self, pod_name: &str, generation: u64) {
        let Some(trace) = pplx_space_substrate::wake_trace::current() else {
            return;
        };
        let Some(pod) = self.cached_restore_pod(pod_name, generation) else {
            return;
        };
        trace.restore_placement(
            pod.annotation(SandboxPodKey::SuspendRestoreSourceNode),
            pod.node_name(),
        );
    }

    /// One routable pod observation, as reported by either follower join,
    /// turned into the binding callers route on.
    pub(super) fn binding_for_routable_pod(
        &self,
        generation: i64,
        pod_name: String,
        pod_ip: &str,
    ) -> Result<ExecutionBinding, SubstrateError> {
        let pod_ip = PodIp::parse(pod_ip)?;
        let execution_generation = execution_generation_to_u64(generation)?;
        self.record_restore_pod_placement(&pod_name, execution_generation);
        // The winning API pod stores the materialization context on the Pod.
        // Read only the reflector here: diagnostics must not add API traffic.
        if let Some(pod) = self.cached_restore_pod(&pod_name, execution_generation)
            && let Some(traceparent) = pod.annotation(SandboxPodKey::Traceparent)
        {
            pplx_space_observability::trace_propagation::link_span_from_traceparent(
                &tracing::Span::current(),
                traceparent,
            );
            tracing::info!(leader_traceparent = %traceparent, "joined materialized restore");
        }
        Ok(ExecutionBinding {
            execution_object_id: pod_name,
            runtime_endpoint: Self::endpoint_for_pod_ip(pod_ip, self.k8s.sandbox_proxy_port)?,
            execution_generation,
        })
    }

    async fn completed_user_restore_binding(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<ExecutionBinding>, SubstrateError> {
        match self.store.observe_user_restore(sandbox_id).await? {
            UserRestoreObservation::Routable {
                generation,
                pod_name,
                pod_ip,
            } => self
                .binding_for_routable_pod(generation, pod_name, &pod_ip)
                .map(Some),
            UserRestoreObservation::MemoryDropped => {
                Err(super::store::memory_dropped_restore_pending())
            }
            UserRestoreObservation::InFlight { .. }
            | UserRestoreObservation::Claimable
            | UserRestoreObservation::StartedUnroutable => Ok(None),
        }
    }

    /// Best-effort rollback of a failed fresh restore claim to `suspended`
    /// (see [`K8sStore::revert_restore_claim_to_suspended`]). When the
    /// rollback retired the claim's execution, its pod is deleted here too.
    /// That delete is best-effort: a pod it misses belongs to no active
    /// execution, so the orphaned-restore-pod GC and the next restore's
    /// lingering-pod sweep both reap it.
    pub(super) async fn revert_failed_restore_claim(
        &self,
        sandbox_id: SandboxId,
        restore_claim: RestoreClaim,
        activation_attempt: Option<(SandboxActivationAttemptId, i64)>,
    ) {
        let outcome = match self
            .store
            .revert_restore_claim_to_suspended(
                sandbox_id,
                restore_claim.restore_lease_token(),
                activation_attempt,
                self.k8s.abandoned_restore_retirement,
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    error = %err,
                    "failed to restore suspended lifecycle after Kubernetes restore failure"
                );
                return;
            }
        };
        crate::metrics::sandbox::restore::claim_reverted(outcome.metric_outcome());
        match outcome {
            RestoreClaimRevert::ExecutionRetired { pod_name } => {
                // A retired generation is never reused, so the name can't
                // belong to a successor.
                if let Err(err) = self.delete_tracked_pods(vec![pod_name]).await {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        error = %err,
                        "failed to delete the pod of an abandoned restore; it has no active \
                         execution, so orphan GC or the next restore removes it"
                    );
                }
            }
            RestoreClaimRevert::ExecutionLeftActive => tracing::warn!(
                sandbox_id = %sandbox_id,
                "reverted a failed restore with an execution still active: either restore \
                 selection isn't proven to choose a durable pre-restore source, or the claim \
                 reused that execution rather than creating it"
            ),
            RestoreClaimRevert::LifecycleOnly | RestoreClaimRevert::NotReverted => {}
        }
    }

    /// Best-effort release of a restore claim whose deferred admission
    /// charge was rejected: a fresh suspended claim rolls back to
    /// `suspended`; a redrive keeps the row `restoring` and only frees the
    /// lease so another caller can claim it.
    async fn release_rejected_restore_claim(
        &self,
        sandbox_id: SandboxId,
        restore_claim: RestoreClaim,
    ) {
        let result = match restore_claim {
            RestoreClaim::FreshFromSuspended { .. } => {
                return self
                    .revert_failed_restore_claim(sandbox_id, restore_claim, None)
                    .await;
            }
            RestoreClaim::RedroveRestoring {
                restore_lease_token: Some(token),
            } => {
                self.store
                    .release_user_restore_lease(sandbox_id, token)
                    .await
            }
            // Unreachable as written: only the evacuation claim produces this
            // variant, and evacuation restores are exempt,
            // so no deferred charge can reject one. If it ever is, leaving
            // the row `restoring` is the release, for the reason
            // `RestoreClaim::FreshFromStopped` gives.
            RestoreClaim::FreshFromStopped
            | RestoreClaim::RedroveRestoring {
                restore_lease_token: None,
            } => Ok(()),
        };
        if let Err(error) = result {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                error = %error,
                "failed to release restore claim after admission rejection"
            );
        }
    }

    #[tracing::instrument(name = "substrate.started_recovery.wait", skip_all, fields(
        sandbox_id = %sandbox_id, generation,
    ), err)]
    async fn wait_for_started_recovery(
        &self,
        sandbox_id: SandboxId,
        generation: i64,
        timeout: Duration,
        lease_remaining: Duration,
    ) -> Result<StartedRecoveryJoin, SubstrateError> {
        let lease_deadline = Instant::now() + lease_remaining;
        let (_, phase_deadline) = self.budgets.ready_wait_bounds(timeout.min(lease_remaining));
        let join = async {
            let mut backoff = RecoveryJoinBackoff::new(self.recovery_join_backoff);
            loop {
                tokio::time::sleep(backoff.next_delay()).await;
                match self
                    .store
                    .observe_started_recovery(sandbox_id, generation)
                    .await?
                {
                    StartedRecoveryObservation::Pending => {}
                    StartedRecoveryObservation::Succeeded {
                        generation,
                        pod_name,
                        pod_ip,
                    } => {
                        return self
                            .binding_for_routable_pod(generation, pod_name, &pod_ip)
                            .map(Box::new)
                            .map(StartedRecoveryJoin::Completed);
                    }
                    StartedRecoveryObservation::Failed => {
                        if let Some(sandbox) =
                            self.suspended_or_restoring_sandbox(sandbox_id).await?
                        {
                            return Ok(StartedRecoveryJoin::SupersededBySuspend(Box::new(sandbox)));
                        }
                        return Err(SubstrateError::Timeout {
                            message: format!(
                                "sandbox recovery attempt failed for sandbox {sandbox_id}; retry"
                            ),
                            phase: None,
                        });
                    }
                }
            }
        };

        match tokio::time::timeout_at(phase_deadline, join).await {
            Ok(result) => result,
            Err(_) => Err(SubstrateError::restore_in_flight_with_lease(
                format!("sandbox restore is already in flight for sandbox {sandbox_id}; retry"),
                remaining_ready_window(lease_deadline),
            )),
        }
    }

    async fn claim_or_join_started_recovery(
        &self,
        sandbox_id: SandboxId,
        timeout: Duration,
    ) -> Result<StartedRecoveryClaimOutcome, SubstrateError> {
        let claim = match self.store.claim_started_recovery(sandbox_id).await {
            Ok(claim) => claim,
            Err(error @ SubstrateError::Conflict { .. }) => {
                return match self.suspended_or_restoring_sandbox(sandbox_id).await? {
                    Some(sandbox) => Ok(StartedRecoveryClaimOutcome::SupersededBySuspend {
                        sandbox: Box::new(sandbox),
                        retired_generation: None,
                    }),
                    None => Err(error),
                };
            }
            Err(error) => return Err(error),
        };
        match claim {
            StartedRecoveryClaim::CreatedExecution { generation } => {
                Ok(StartedRecoveryClaimOutcome::Owned(
                    StartedRecoveryOwnership::CreatedExecution { generation },
                ))
            }
            StartedRecoveryClaim::ExistingExecution { generation } => {
                Ok(StartedRecoveryClaimOutcome::Owned(
                    StartedRecoveryOwnership::ExistingExecution { generation },
                ))
            }
            StartedRecoveryClaim::InFlight {
                generation,
                lease_remaining,
            } => match self
                .wait_for_started_recovery(sandbox_id, generation, timeout, lease_remaining)
                .await?
            {
                StartedRecoveryJoin::Completed(binding) => {
                    Ok(StartedRecoveryClaimOutcome::Joined(binding))
                }
                StartedRecoveryJoin::SupersededBySuspend(sandbox) => {
                    Ok(StartedRecoveryClaimOutcome::SupersededBySuspend {
                        sandbox,
                        retired_generation: Some(generation),
                    })
                }
            },
        }
    }

    async fn suspended_or_restoring_sandbox(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Option<Sandbox>, SubstrateError> {
        let sandbox = self.store.require_sandbox(sandbox_id).await?;
        Ok(matches!(
            parse_sandbox_lifecycle(&sandbox.lifecycle)?,
            SandboxLifecycle::Suspended | SandboxLifecycle::Restoring
        )
        .then_some(sandbox))
    }

    async fn wait_for_started_recovery_superseded_by_suspend(
        &self,
        sandbox_id: SandboxId,
    ) -> Result<Sandbox, SubstrateError> {
        let mut backoff = RecoveryJoinBackoff::new(self.recovery_join_backoff);
        loop {
            tokio::time::sleep(backoff.next_delay()).await;
            if let Some(sandbox) = self.suspended_or_restoring_sandbox(sandbox_id).await? {
                return Ok(sandbox);
            }
        }
    }

    fn redrive_started_recovery_after_suspend<'a>(
        &'a self,
        sandbox: &'a Sandbox,
        retired_generation: Option<i64>,
        join_deadline: Instant,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        charge: RecoveryCharge,
        wake_activity: Option<ExecutionActivityKind>,
    ) -> Pin<Box<dyn Future<Output = Result<ExecutionActivation, SubstrateError>> + Send + 'a>>
    {
        Box::pin(async move {
            let sandbox_id = sandbox.id;
            match retired_generation {
                Some(generation) => tracing::info!(
                    sandbox_id = %sandbox_id,
                    retired_generation = generation,
                    lifecycle = %sandbox.lifecycle,
                    recovery_path = "suspend_finalization_redrive",
                    "started recovery was superseded by suspend finalization; re-driving restore"
                ),
                None => tracing::info!(
                    sandbox_id = %sandbox_id,
                    lifecycle = %sandbox.lifecycle,
                    recovery_path = "suspend_finalization_redrive",
                    "started recovery claim was superseded by suspend finalization; re-driving restore"
                ),
            }
            self.wake_execution_inner(
                sandbox,
                remaining_ready_window(join_deadline),
                metric_identity,
                &RestoreIntent::user(charge, WakeTarget::started(wake_activity)),
                RestoreClaimHandling::claim_and_cleanup_on_failure(),
            )
            .await
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "explicit started-recovery redrive inputs"
    )]
    async fn redrive_started_recovery_with_live(
        &self,
        sandbox: &Sandbox,
        retired_generation: Option<i64>,
        join_deadline: Instant,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        charge: &RecoveryCharge,
        live: &pplx_space_substrate::client_live_cap::LiveHandoff,
        pod_materialization_entered: &AtomicBool,
        wake_activity: Option<ExecutionActivityKind>,
    ) -> Result<ExecutionActivation, SubstrateError> {
        if pod_materialization_entered.load(Ordering::Acquire) {
            live.pin_pod_may_exist();
        }
        let delegated = pplx_space_substrate::client_live_cap::LiveHandoff::new(live.take());
        let result = self
            .redrive_started_recovery_after_suspend(
                sandbox,
                retired_generation,
                join_deadline,
                metric_identity,
                charge.clone().with_live(&delegated),
                wake_activity,
            )
            .await;
        if result.is_ok() {
            delegated.keep();
        }
        result
    }

    /// Redrive the restore of a sandbox whose started recovery a suspend
    /// superseded, for an access request. The binding is handed out only once
    /// the row is `started` (see `join_restore_before_dial`): if the redrive's
    /// owner couldn't commit that, its restore may still be rolled back.
    pub(super) async fn redrive_suspended_recovery_for_access(
        &self,
        sandbox: &Sandbox,
        retired_generation: Option<i64>,
        join_deadline: Instant,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        charge: RecoveryCharge,
    ) -> Result<ExecutionBinding, ControllerError> {
        let result = self
            .redrive_started_recovery_after_suspend(
                sandbox,
                retired_generation,
                join_deadline,
                metric_identity,
                charge.clone(),
                None,
            )
            .await
            .map_err(ControllerError::from);
        if result.is_ok() {
            charge.keep_live();
        }
        result?;
        self.binding_once_started(sandbox.id, join_deadline).await
    }

    /// Bounded follower join on the user restore lease. The process-wide
    /// restore poller batch-observes every pending sandbox; this request owns
    /// only a watch receiver until the owner publishes a routable outcome,
    /// the lease lapses, or the join deadline expires.
    #[tracing::instrument(name = "substrate.restore_waiter.wait", skip_all, fields(
        sandbox_id = %sandbox_id,
        poll_interval_ms = super::restore_waiters::RESTORE_POLL_INTERVAL.as_millis() as u64,
    ), err)]
    async fn wait_for_user_restore(
        &self,
        sandbox_id: SandboxId,
        join_deadline: Instant,
        lease_remaining_hint: Option<Duration>,
        mut sealed_wait: bool,
        backoff: &mut RecoveryJoinBackoff,
    ) -> Result<UserRestoreJoin, SubstrateError> {
        let _wait = pplx_space_substrate::wake_trace::RestoreWait::start();
        let mut last_lease_deadline =
            lease_remaining_hint.map(|remaining| Instant::now() + remaining);
        if tokio::time::timeout_at(join_deadline, tokio::time::sleep(backoff.next_delay()))
            .await
            .is_err()
        {
            return self
                .finish_timed_out_user_restore_wait(sandbox_id, last_lease_deadline, sealed_wait)
                .await;
        }
        let mut receiver = self.restore_waiters.subscribe(sandbox_id)?;
        let join = async {
            loop {
                match super::restore_waiters::wait_for_restore_update(&mut receiver).await? {
                    UserRestoreObservation::Routable {
                        generation,
                        pod_name,
                        pod_ip,
                    } => {
                        return Ok(UserRestoreJoin::Completed(Box::new(
                            self.binding_for_routable_pod(generation, pod_name, &pod_ip)?,
                        )));
                    }
                    UserRestoreObservation::MemoryDropped => {
                        return Err(super::store::memory_dropped_restore_pending());
                    }
                    UserRestoreObservation::InFlight {
                        lease_remaining,
                        memory_drop_sealed,
                    } => {
                        last_lease_deadline = Some(Instant::now() + lease_remaining);
                        sealed_wait = memory_drop_sealed;
                    }
                    UserRestoreObservation::Claimable => {
                        return Ok(UserRestoreJoin::Claimable);
                    }
                    UserRestoreObservation::StartedUnroutable => {
                        return Err(SubstrateError::restore_in_flight(format!(
                            "sandbox restore for {sandbox_id} finished without a routable \
                             execution; retry after restore state is available"
                        )));
                    }
                }
            }
        };
        // Bind before matching: the join future mutably borrows
        // `last_lease_deadline`, and scrutinee temporaries live for the whole
        // match — the borrow must end before the arms read the deadline.
        let joined = tokio::time::timeout_at(join_deadline, join).await;
        match joined {
            Ok(result) => result,
            Err(_) => {
                self.finish_timed_out_user_restore_wait(
                    sandbox_id,
                    last_lease_deadline,
                    sealed_wait,
                )
                .await
            }
        }
    }

    /// Join the re-drive that took this request's restore over before its
    /// Wake was sent. The winner's completion is this request's success; a
    /// winner that is still restoring at `join_deadline` gets the follower's
    /// retryable `RestoreInFlight`, with a retry hint from the winner's
    /// lease. A winner whose lease lapses unfinished is not re-driven from
    /// here: this request already lost one race for the restore, and its
    /// retry claims it afresh.
    async fn join_restore_takeover(
        &self,
        sandbox_id: SandboxId,
        join_deadline: Instant,
    ) -> Result<ExecutionActivation, SubstrateError> {
        tracing::info!(
            %sandbox_id,
            "restore was taken over before its Wake was sent; joining the re-drive"
        );
        // Seed the retry hint from the winner's lease, read within this
        // request's budget, so a join that runs out before its first waiter
        // observation still answers with a lease-derived Retry-After. Later
        // waiter observations replace it.
        let winner_snap = tokio::time::timeout_at(
            join_deadline,
            self.store.fetch_restore_ownership_snapshot_view(sandbox_id),
        )
        .await
        .ok()
        .and_then(Result::ok);
        if winner_snap.as_ref().is_some_and(|s| s.memory_dropped) {
            return Err(super::store::memory_dropped_restore_pending());
        }
        let sealed_wait = winner_snap.as_ref().is_some_and(|s| s.memory_drop_sealed);
        let winner_lease_remaining = winner_snap
            .map(|s| s.ownership_remaining_secs)
            .filter(|remaining_secs| *remaining_secs > 0.0)
            .map(Duration::from_secs_f64);
        let mut backoff = RecoveryJoinBackoff::new(self.recovery_join_backoff);
        match self
            .wait_for_user_restore(
                sandbox_id,
                join_deadline,
                winner_lease_remaining,
                sealed_wait,
                &mut backoff,
            )
            .await?
        {
            UserRestoreJoin::Completed(binding) => Ok(ExecutionActivation::joined(*binding)),
            UserRestoreJoin::Claimable => Err(SubstrateError::restore_in_flight(format!(
                "sandbox {sandbox_id}'s restore was taken over and its re-drive lapsed \
                 unfinished; retry the same sandbox"
            ))),
        }
    }

    /// A request a user is waiting on never dials a sandbox's pod while the
    /// sandbox is `restoring`: the restore can still fail and be rolled back,
    /// and the rollback retires its execution and deletes the pod, discarding
    /// whatever it served. Instead this joins the in-flight restore and, once
    /// the sandbox is `started`, returns a client for the execution the row
    /// routes to. A row the caller saw `restoring` that is already `started`
    /// here is dialed the same way.
    ///
    /// It joins before it claims, waiting on the shared restore poller rather
    /// than polling the row per request. Only a row still `restoring` once its
    /// owner's lease and execution ownership have lapsed, and that no drain
    /// owns, is reclaimed: this request takes the restoring lease itself and
    /// drives the wake under that claim, whose owner commits `started`. A
    /// follower whose owner rolled back to `suspended` gets `RestoreInFlight`
    /// rather than starting a fresh restore that its caller's access-wake
    /// policy and admission never approved. Past `timeout` this fails as
    /// `RestoreInFlight` too, a retryable 503; a row that leaves for a state
    /// that can't be woken gets that state's error.
    pub(super) async fn join_restore_before_dial(
        &self,
        sandbox_id: SandboxId,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        timeout: Duration,
        charge: RecoveryCharge,
    ) -> Result<pplx_space_substrate::RuntimeClient, ControllerError> {
        let (_, join_deadline) = self.budgets.ready_wait_bounds(timeout);
        let sandbox = self
            .store
            .require_sandbox(sandbox_id)
            .await
            .map_err(ControllerError::from)?;
        match parse_sandbox_lifecycle(&sandbox.lifecycle).map_err(ControllerError::from)? {
            SandboxLifecycle::Started => {}
            SandboxLifecycle::Restoring => {
                let mut backoff = RecoveryJoinBackoff::new(self.recovery_join_backoff);
                while let UserRestoreJoin::Claimable = self
                    .wait_for_user_restore(sandbox_id, join_deadline, None, false, &mut backoff)
                    .await
                    .map_err(ControllerError::from)?
                {
                    let reclaim = self
                        .reclaim_lapsed_restore(
                            sandbox_id,
                            join_deadline,
                            metric_identity,
                            charge.clone(),
                        )
                        .await?;
                    if reclaim != LapsedRestoreReclaim::OwnerReturned {
                        break;
                    }
                }
            }
            _ => return Err(self.left_restoring_error(&sandbox).await),
        }
        self.dial_once_started(sandbox_id, join_deadline).await
    }

    /// The error for a request whose sandbox left `restoring` other than for
    /// `started`: the disk-pinned `503` when a memory drop committed on
    /// `suspended`, the error a wake would give a state that can't be woken,
    /// and otherwise (a rollback to `suspended`, say) a retryable
    /// `RestoreInFlight`, so the retry acts on the current state.
    async fn left_restoring_error(&self, sandbox: &Sandbox) -> ControllerError {
        if normalize_lifecycle(&sandbox.lifecycle) == "suspended" {
            match self.store.is_memory_dropped_disk_pin(sandbox.id).await {
                Ok(true) => {
                    return ControllerError::from(super::store::memory_dropped_restore_pending());
                }
                Ok(false) => {}
                Err(error) => return ControllerError::from(error),
            }
        }
        let error = match ensure_wake_recovery_lifecycle(sandbox) {
            Err(error) => error,
            Ok(()) => SubstrateError::restore_in_flight(format!(
                "sandbox {} went {} before its restore reached started; retry the same sandbox",
                sandbox.id, sandbox.lifecycle
            )),
        };
        ControllerError::from(error)
    }

    /// Reclaim a `restoring` row whose owner's lease and execution ownership
    /// lapsed, for [`Self::join_restore_before_dial`]. The lease claim matches
    /// only a row still `restoring`, unowned and unmarked; this request then
    /// drives the wake under that claim, and the wake's owner commits
    /// `started`. A row a drain owns, or that moved on, is declined and left
    /// to the caller's `started` wait.
    async fn reclaim_lapsed_restore(
        &self,
        sandbox_id: SandboxId,
        join_deadline: Instant,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        charge: RecoveryCharge,
    ) -> Result<LapsedRestoreReclaim, ControllerError> {
        if remaining_ready_window(join_deadline) < MIN_RESTORE_RECLAIM_WINDOW {
            return Ok(LapsedRestoreReclaim::Declined);
        }
        let restore_claim = match self
            .store
            .claim_markerless_restoring_restore_lease(sandbox_id)
            .await
        {
            Ok(Some(restore_claim)) => restore_claim,
            Ok(None) | Err(SubstrateError::Conflict { .. }) => {
                return Ok(LapsedRestoreReclaim::Declined);
            }
            Err(SubstrateError::RestoreInFlight { .. }) => {
                return Ok(LapsedRestoreReclaim::OwnerReturned);
            }
            Err(error) => return Err(ControllerError::from(error)),
        };
        // A takeover of a lapsed lease can reuse the pod the earlier attempt
        // built, so its live cap is decided where a pod would be created.
        let charge = match charge.cap() {
            CapPolicy::ReserveAtClaim => charge.with_cap(CapPolicy::Check),
            _ => charge,
        };
        let charged = match self
            .precheck_live_cap_before_takeover_charge(&charge, sandbox_id)
            .await
        {
            Ok(()) => charge.charge_restore_claim().await,
            Err(error) => Err(error),
        };
        if let Err(error) = charged {
            self.release_rejected_restore_claim(sandbox_id, restore_claim)
                .await;
            return Err(ControllerError::from(error));
        }
        let sandbox = self
            .store
            .require_sandbox(sandbox_id)
            .await
            .map_err(ControllerError::from)?;
        // Only a writer that ignores the lease (the tokenless evacuation
        // rollback) can move the row now; and the charge may have used up the
        // budget. Either way, hand the restore back rather than drive it.
        if !is_restoring_lifecycle(&sandbox.lifecycle)
            || remaining_ready_window(join_deadline) < MIN_RESTORE_RECLAIM_WINDOW
        {
            self.release_rejected_restore_claim(sandbox_id, restore_claim)
                .await;
            return Ok(LapsedRestoreReclaim::Declined);
        }
        self.wake_execution_inner(
            &sandbox,
            remaining_ready_window(join_deadline),
            metric_identity,
            &RestoreIntent::user(charge.after_charge(), WakeTarget::started(None)),
            RestoreClaimHandling::preclaimed_with_cleanup(restore_claim),
        )
        .await
        .map_err(ControllerError::from)?;
        Ok(LapsedRestoreReclaim::Reclaimed)
    }

    /// Wake a dormant sandbox for a user request and dial it once it is
    /// `started`. A restore-shaped wake leaves the row `restoring` until its
    /// owner commits `started` (or, for a joined run, its owner did), so the
    /// binding the wake returns isn't dialed directly (see
    /// `join_restore_before_dial`).
    pub(super) async fn wake_and_dial_once_started(
        &self,
        sandbox: &Sandbox,
        timeout: Duration,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        charge: RecoveryCharge,
    ) -> Result<pplx_space_substrate::RuntimeClient, ControllerError> {
        let (_, join_deadline) = self.budgets.ready_wait_bounds(timeout);
        self.wake_execution_with_metric_identity(sandbox, timeout, metric_identity, charge)
            .await
            .map_err(ControllerError::from)?;
        self.dial_once_started(sandbox.id, join_deadline).await
    }

    /// Dial the execution a sandbox routes to once the row is `started`,
    /// polling with the recovery-join backoff until `deadline`. Observes before
    /// each sleep, so a row that is already `started` is dialed at once. A
    /// `restoring` row that reads as unowned is still waited on: a drain's
    /// evacuation restore owns its row through the marker, not the lease, and
    /// only the drain moves it to `started`.
    async fn dial_once_started(
        &self,
        sandbox_id: SandboxId,
        deadline: Instant,
    ) -> Result<pplx_space_substrate::RuntimeClient, ControllerError> {
        let binding = self.binding_once_started(sandbox_id, deadline).await?;
        pplx_space_substrate::node_api_client::connect_worker(binding.runtime_endpoint)
            .await
            .map_err(ControllerError::from)
    }

    /// The binding [`Self::dial_once_started`] dials.
    async fn binding_once_started(
        &self,
        sandbox_id: SandboxId,
        deadline: Instant,
    ) -> Result<ExecutionBinding, ControllerError> {
        let mut backoff = RecoveryJoinBackoff::new(self.recovery_join_backoff);
        loop {
            match self
                .store
                .observe_user_restore(sandbox_id)
                .await
                .map_err(ControllerError::from)?
            {
                UserRestoreObservation::Routable {
                    generation,
                    pod_name,
                    pod_ip,
                } => {
                    return self
                        .binding_for_routable_pod(generation, pod_name, &pod_ip)
                        .map_err(ControllerError::from);
                }
                UserRestoreObservation::MemoryDropped => {
                    return Err(ControllerError::from(
                        super::store::memory_dropped_restore_pending(),
                    ));
                }
                UserRestoreObservation::InFlight {
                    memory_drop_sealed: true,
                    ..
                } => {
                    return Err(ControllerError::from(
                        super::store::memory_drop_in_progress(),
                    ));
                }
                UserRestoreObservation::InFlight {
                    memory_drop_sealed: false,
                    ..
                } => {}
                UserRestoreObservation::Claimable => {
                    let sandbox = self
                        .store
                        .require_sandbox(sandbox_id)
                        .await
                        .map_err(ControllerError::from)?;
                    if normalize_lifecycle(&sandbox.lifecycle) == "started" {
                        // Moved on since the observation: observe again now.
                        continue;
                    }
                    if !is_restoring_lifecycle(&sandbox.lifecycle) {
                        return Err(self.left_restoring_error(&sandbox).await);
                    }
                }
                UserRestoreObservation::StartedUnroutable => {
                    return Err(ControllerError::from(SubstrateError::restore_in_flight(
                        format!(
                            "sandbox {sandbox_id} is started without a routable execution; \
                             retry the same sandbox"
                        ),
                    )));
                }
            }
            if tokio::time::timeout_at(deadline, tokio::time::sleep(backoff.next_delay()))
                .await
                .is_err()
            {
                return Err(ControllerError::from(SubstrateError::restore_in_flight(
                    format!(
                        "sandbox {sandbox_id}'s restore didn't reach started in time; \
                         retry the same sandbox"
                    ),
                )));
            }
        }
    }

    /// Claim or join started recovery. Followers wait without spending
    /// admission; owners charge before Pod creation and publish completion.
    /// The access path takes no caller-selected `suspend_restore_source_node`.
    /// Started recovery may still select a current local artifact internally,
    /// but it uses a direct `nodeName` and therefore cannot enter the
    /// required-affinity cross-node re-drive whose cancellation cleanup needs a
    /// user-restore lease token. Remote fallback carries storage only. The
    /// primary wake/restore path remains responsible for fenced required-pin
    /// re-drives.
    pub(super) async fn ensure_execution_ready_for_access(
        &self,
        sandbox: &Sandbox,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        timeout: Duration,
        charge: RecoveryCharge,
    ) -> Result<ExecutionBinding, ControllerError> {
        let mut unstarted_live = UnstartedLiveHandoffGuard::new(&charge);
        let sandbox_id = sandbox.id;
        let (_, join_deadline) = self.budgets.ready_wait_bounds(timeout);
        let lifecycle =
            parse_sandbox_lifecycle(&sandbox.lifecycle).map_err(ControllerError::from)?;
        if lifecycle == SandboxLifecycle::Suspending {
            return Err(ControllerError::from(SubstrateError::suspend_in_flight(
                sandbox_id,
            )));
        }
        let started_recovery = if should_join_started_recovery(lifecycle, SandboxLifecycle::Started)
        {
            match self
                .claim_or_join_started_recovery(sandbox_id, timeout)
                .await
                .map_err(ControllerError::from)?
            {
                StartedRecoveryClaimOutcome::Owned(ownership) => Some(ownership),
                StartedRecoveryClaimOutcome::Joined(binding) => {
                    unstarted_live.disarm();
                    return Ok(*binding);
                }
                StartedRecoveryClaimOutcome::SupersededBySuspend {
                    sandbox,
                    retired_generation,
                } => {
                    unstarted_live.disarm();
                    return self
                        .redrive_suspended_recovery_for_access(
                            &sandbox,
                            retired_generation,
                            join_deadline,
                            metric_identity,
                            charge,
                        )
                        .await;
                }
            }
        } else {
            None
        };
        let started_recovery_generation =
            started_recovery.map(StartedRecoveryOwnership::generation);

        if (started_recovery_generation.is_some() || !is_dormant_lifecycle(&sandbox.lifecycle))
            && let Err(error) = match self
                .precheck_live_cap_before_cold_charge(&charge, sandbox)
                .await
            {
                Ok(()) => charge.charge_cold_activation().await,
                Err(error) => Err(error),
            }
        {
            self.publish_started_recovery_completion(
                sandbox_id,
                started_recovery_generation,
                None,
                StartedRecoveryCompletion::Failed,
            )
            .await;
            return Err(error.into());
        }

        let (wait_budget, phase_deadline) = self.budgets.ready_wait_bounds(timeout);
        let requested_attempt_id = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
        let activation_assignment = ActivationAttemptAssignment::new(
            requested_attempt_id,
            SandboxTransitionTargetState::Started,
            charge.attribution().key().clone(),
        );
        let pod_materialization_entered = Arc::new(AtomicBool::new(false));
        let wait = async {
            // Boxed: `ensure_pod_exists` is a large future; inlining it here
            // overflows the test thread's stack.
            let (activation_attempt_id, joined_attempt_id) = match Box::pin(
                self.ensure_pod_exists(
                    sandbox,
                    None,
                    // No source-node pin on the access path (see the fn doc): the
                    // started-recovery lease can't fence the re-drive a required
                    // pin would trigger.
                    None,
                    None,
                    PodMaterializationOwnership::new(
                        started_recovery,
                        // Access/join path holds no restore lease.
                        None,
                        Some(activation_assignment.clone()),
                    )
                    .with_charge(&charge)
                    .with_pod_materialization_entered(Arc::clone(&pod_materialization_entered)),
                ),
            )
            .await
            // The access path renders no runtime upgrade.
            .map_err(MaterializeError::into_error)
            {
                Ok(()) => (activation_assignment.assigned_or_requested(), None),
                Err(SubstrateError::ActivationInFlight {
                    same_target: true,
                    owner_attempt_id,
                    ..
                }) => (requested_attempt_id, Some(owner_attempt_id)),
                Err(error) => return Err(error),
            };
            let fence = self
                .reconcile_and_settle_started_activation(
                    sandbox_id,
                    activation_attempt_id,
                    joined_attempt_id,
                    None,
                    None,
                    phase_deadline,
                )
                .await?;
            let fence_ownership = fence.ownership();
            let owned_attempt = fence
                .owned_attempt_id()
                .map(|attempt_id| (attempt_id, fence.execution.generation));
            let execution = fence.execution;
            let wake_action =
                activation_wake_action(&execution, fence_ownership, SandboxLifecycle::Started)?;
            let (wake_outcome, route_identity) = self
                .execute_activation_wake_action(
                    sandbox_id,
                    wake_action,
                    phase_deadline,
                    // The access path holds no restore lease.
                    None,
                    |route_identity, activation_policy| {
                        pplx_space_sbx_mgr_client::proto::WakeRequest {
                            implicit_wake_source: 0,
                            sandbox_id: sandbox.id.to_string(),
                            blocking: true,
                            start_context: Some(
                                pplx_space_sbx_mgr_client::proto::WakeStartContext {
                                    activation_auto_lifecycle: Some(activation_policy),
                                    expected_execution_generation: route_identity
                                        .execution_generation,
                                    operation_activation_attempt_id: execution
                                        .activation_attempt_id
                                        .map(|id| id.to_string()),
                                    vcpu: sandbox_vcpu_option(sandbox),
                                    memory_mib: sandbox_memory_mib_option(sandbox),
                                    netns_path: None,
                                    suspend_restore_storage_uri: None,
                                    suspend_restore_source_node: None,
                                    expected_local_artifact_id: None,
                                    route_identity: Some(wake_request_route_identity(
                                        route_identity,
                                    )),
                                },
                            ),
                            target_state: pplx_space_sbx_mgr_client::proto::WakeTargetState::Started
                                as i32,
                            runtime_upgrade: None,
                        }
                    },
                    || {},
                )
                .await
                .map_err(ActivationWakeFailure::into_error)?;
            let binding = self
                .poll_until_command_ready(
                    sandbox_id,
                    metric_identity,
                    remaining_ready_window(phase_deadline),
                    match route_identity.as_ref() {
                        Some(route_identity) => CommandReadyPod::SelectedRoute {
                            route_identity,
                            pod_ip: wake_outcome.pod_ip,
                        },
                        None => CommandReadyPod::ResolveLegacy,
                    },
                    None,
                )
                .await?;
            Ok((binding, owned_attempt))
        };
        let result = match tokio::time::timeout(wait_budget, wait).await {
            Ok(result) => result,
            Err(_) => Err(SubstrateError::Timeout {
                message: format!(
                    "sandbox access did not reach readiness within {}s; retry the same sandbox",
                    wait_budget.as_secs()
                ),
                phase: None,
            }),
        };

        if pod_materialization_entered.load(Ordering::Acquire) {
            unstarted_live.disarm();
        }

        if result.is_err()
            && let Some(generation) = started_recovery_generation
            && let Some(sandbox) = self.suspended_or_restoring_sandbox(sandbox_id).await?
        {
            if let Some((activation_attempt_id, generation)) = activation_assignment.assigned() {
                self.store
                    .abandon_activation_attempt_superseded_by_suspend_best_effort(
                        sandbox_id,
                        generation,
                        activation_attempt_id,
                    )
                    .await;
            }
            unstarted_live.disarm();
            return self
                .redrive_suspended_recovery_for_access(
                    &sandbox,
                    Some(generation),
                    join_deadline,
                    metric_identity,
                    charge.after_charge(),
                )
                .await;
        }

        self.publish_started_recovery_result(
            sandbox_id,
            started_recovery_generation,
            activation_assignment.assigned_id(),
            &result,
        )
        .await;
        if let Ok((_, Some((activation_attempt_id, generation)))) = &result {
            self.store
                .release_activation_attempt_best_effort(
                    sandbox_id,
                    *generation,
                    *activation_attempt_id,
                )
                .await;
        }
        if result.is_ok() {
            unstarted_live.disarm();
        }
        result
            .map(|(binding, _)| binding)
            .map_err(ControllerError::from)
    }

    /// Variant of [`SubstrateAdapter::restore_execution`] used by the
    /// cluster-controller's drain pipeline. Identical lifecycle bookkeeping
    /// but the pod is built without source-node affinity, and when
    /// `placement` is `Some` a matching cohort toleration *and* required
    /// nodeAffinity term are rendered so the pod can only land on the
    /// active target MNG (the two-MNG blue/green rollout pattern). When
    /// `placement` is `None`, the rebuilt pod simply drops the source-node
    /// pin with no extra cohort placement.
    pub async fn restore_evacuated_execution(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        placement: Option<&EvacuationPlacement>,
        target_state: SandboxLifecycle,
    ) -> Result<(), SubstrateError> {
        self.restore_execution_inner(
            metric_identity,
            sandbox_id,
            options,
            RestoreIntent::drain(placement.cloned(), target_state),
        )
        .await
        .map(|_| ())
    }

    /// Shared lifecycle bookkeeping for both [`SubstrateAdapter::restore_execution`]
    /// (user-API restore, [`RestoreIntent::user`]) and
    /// [`Self::restore_evacuated_execution`] (cluster-controller drain
    /// evacuation, [`RestoreIntent::drain`]); `intent` carries every decision
    /// in which the two differ. Keeping the suspend-on-failure revert
    /// and the begin/wake sequence in one place so the two paths can't
    /// drift the next time the lifecycle bookkeeping changes.
    pub(super) async fn restore_execution_inner(
        &self,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        sandbox_id: SandboxId,
        options: ActivationOptions,
        intent: RestoreIntent,
    ) -> Result<ActivationCompletion, SubstrateError> {
        let mut unstarted_live = UnstartedLiveHandoffGuard::new(&intent.charge);
        let target_state = intent.target.state();
        if !options.blocking {
            return Err(SubstrateError::Conflict {
                message: "kubernetes substrate requires blocking=true for restore".to_string(),
            });
        }
        // Refuse a target the wake can't express before claiming. Past the
        // claim the row is already `restoring`, and a refusal there depends on
        // the failure cleanup to undo it — which a fresh stopped claim
        // deliberately doesn't do.
        sandbox_lifecycle_to_wake_target_proto(target_state)?;
        // Only the drain re-places a sandbox as `stopped`: the stopped arm
        // reads the evacuation's disk artifact and the claim it needs is the
        // evacuation claim. A user restore asking for it is a caller bug.
        if target_state == SandboxLifecycle::Stopped
            && intent.claim != RestoreClaimMode::EvacuationMarker
        {
            return Err(SubstrateError::Conflict {
                message: "a stopped restore target is only valid for an evacuation restore"
                    .to_string(),
            });
        }
        // Evacuation restore (`RestoreClaimMode::EvacuationMarker`) claims the
        // suspended (or released stopped) → restoring transition atomically on the
        // `evacuation_restore_target` marker, so it can't restore a sandbox a
        // concurrent user restore just cleared the marker on. The user
        // restore path (`UserLease`) claims without the marker — it's allowed to
        // restore regardless and is what clears the marker.
        //
        // A user restore that loses the lease CAS joins the owner's attempt
        // instead of erroring: exactly one caller drives node work while the
        // rest wait for its outcome inside the readiness budget, re-claiming
        // only if the lease lapses without a routable result.
        if matches!(intent.claim, RestoreClaimMode::UserLease { .. }) {
            self.precheck_fresh_restore_admission(&intent.charge, sandbox_id)
                .await?;
        }
        let (_, join_deadline) = self.budgets.ready_wait_bounds(options.ready_timeout);
        let mut join_backoff = RecoveryJoinBackoff::new(self.recovery_join_backoff);
        let restore_claim = loop {
            let claim = match intent.claim {
                RestoreClaimMode::EvacuationMarker => {
                    self.store
                        .begin_evacuation_restore_lifecycle(sandbox_id, target_state)
                        .await
                }
                RestoreClaimMode::UserLease { .. } => {
                    self.store.begin_restore_lifecycle(sandbox_id, false).await
                }
            };
            match claim {
                Ok(restore_claim) => break restore_claim,
                Err(err)
                    if intent.claim.joins_in_flight()
                        && joinable_in_flight_claim(&err).is_some() =>
                {
                    let Some((lease_remaining, sealed)) = joinable_in_flight_claim(&err) else {
                        return Err(err);
                    };
                    match self
                        .wait_for_user_restore(
                            sandbox_id,
                            join_deadline,
                            lease_remaining,
                            sealed,
                            &mut join_backoff,
                        )
                        .await?
                    {
                        UserRestoreJoin::Completed(_) => {
                            unstarted_live.disarm();
                            return Ok(ActivationCompletion::Joined);
                        }
                        UserRestoreJoin::Claimable => {
                            crate::metrics::sandbox::api::restore_claim_lap(
                                metric_identity,
                                RestoreClaimLap::ClaimableRejoin,
                            );
                        }
                    }
                }
                Err(err @ SubstrateError::Conflict { .. })
                    if intent.claim.joins_completed_on_conflict() =>
                {
                    if self
                        .completed_user_restore_binding(sandbox_id)
                        .await?
                        .is_some()
                    {
                        unstarted_live.disarm();
                        return Ok(ActivationCompletion::Joined);
                    }
                    return Err(err);
                }
                Err(err) => return Err(err),
            }
        };
        // The live cap runs before the charge, so a client at its cap is
        // refused before it spends a cluster token.
        let (charge, live) = match self
            .decide_restore_claim_cap(&intent.charge, sandbox_id, restore_claim)
            .await
        {
            Ok(decided) => decided,
            Err(err) => {
                self.release_rejected_restore_claim(sandbox_id, restore_claim)
                    .await;
                return Err(err);
            }
        };
        if let Err(err) = charge.charge_restore_claim().await {
            self.release_rejected_restore_claim(sandbox_id, restore_claim)
                .await;
            return Err(err);
        }
        // The drive creates the pod under the cap this claim decided, and
        // with `Reserved` reserves nothing of its own: the charge carries any
        // newly acquired or entry-held reservation into the wake's detached leader.
        let mut intent = intent;
        intent.charge = match live {
            Some(live) => charge.with_live(
                &pplx_space_substrate::client_live_cap::LiveHandoff::new(Some(live)),
            ),
            None => charge,
        };
        unstarted_live.replace_charge(&intent.charge);
        let sandbox = match self.store.require_sandbox(sandbox_id).await {
            Ok(sandbox) => sandbox,
            Err(err) => {
                self.release_rejected_restore_claim(sandbox_id, restore_claim)
                    .await;
                return Err(err);
            }
        };
        unstarted_live.disarm();
        let activation = self
            .wake_execution_inner(
                &sandbox,
                remaining_ready_window(join_deadline),
                metric_identity,
                &intent,
                RestoreClaimHandling::preclaimed_with_cleanup(restore_claim),
            )
            .await?;
        Ok(activation.completion)
    }

    pub(super) async fn wake_execution_with_metric_identity(
        &self,
        sandbox: &Sandbox,
        timeout: Duration,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        charge: RecoveryCharge,
    ) -> Result<ExecutionActivation, SubstrateError> {
        self.wake_execution_with_metric_identity_and_activity(
            sandbox,
            timeout,
            metric_identity,
            charge,
            None,
        )
        .await
    }

    pub(super) async fn wake_execution_with_metric_identity_and_activity(
        &self,
        sandbox: &Sandbox,
        timeout: Duration,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        charge: RecoveryCharge,
        wake_activity: Option<ExecutionActivityKind>,
    ) -> Result<ExecutionActivation, SubstrateError> {
        self.wake_execution_inner(
            sandbox,
            timeout,
            metric_identity,
            &RestoreIntent::user(charge, WakeTarget::started(wake_activity)),
            RestoreClaimHandling::claim_and_cleanup_on_failure(),
        )
        .await
    }

    /// One coalescing gate in front of the wake state machine, for user
    /// wakes only. The restore-lease claim CAS below serializes contenders on
    /// the sandbox row's `FOR UPDATE` lock, and a query blocked on a row lock
    /// holds its checked-out pool connection for the whole wait — so a
    /// per-sandbox request herd saturates the pool at the dedup gate itself.
    /// This wrapper collapses pod-local contenders to one live run per
    /// sandbox: joiners hold a watch receiver instead of a connection, and
    /// cross-pod arbitration stays with the DB lease exactly as before.
    ///
    /// Preclaimed callers and intents that don't coalesce (the drain's)
    /// bypass the gate: the drain owns its own retry loop and must keep
    /// fail-fast claim semantics.
    async fn wake_execution_inner(
        &self,
        sandbox: &Sandbox,
        timeout: Duration,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        intent: &RestoreIntent,
        restore_claim_handling: RestoreClaimHandling,
    ) -> Result<ExecutionActivation, SubstrateError> {
        let mut unstarted_live = UnstartedLiveHandoffGuard::new(&intent.charge);
        // Fail terminal lifecycles fast, before joining a run some other
        // caller started for a still-wakeable row.
        ensure_wake_recovery_lifecycle(sandbox)?;
        let lifecycle = parse_sandbox_lifecycle(&sandbox.lifecycle)?;
        // Gate only the restore-lease path (`suspended`/`restoring` rows),
        // where concurrent restore requests converge. Started-lifecycle recovery
        // has its own join machinery (`claim_started_recovery` +
        // `wait_for_started_recovery`) with different follower error
        // contracts; unify it onto the coalescer separately, deliberately.
        let coalesce = matches!(
            lifecycle,
            SandboxLifecycle::Suspended | SandboxLifecycle::Restoring
        ) && restore_claim_handling.preclaimed.is_none()
            && intent.coalesces
            && intent.target.activity().is_none();
        if !coalesce {
            unstarted_live.disarm();
            return self
                .wake_execution_uncoalesced(
                    sandbox,
                    timeout,
                    metric_identity,
                    intent,
                    restore_claim_handling,
                )
                .await;
        }

        let sandbox_id = sandbox.id;
        let (_, join_deadline) = self.budgets.ready_wait_bounds(timeout);
        let wait_deadline = join_deadline + COALESCED_RUN_PUBLISH_GRACE;
        let mut rerace_backoff = RecoveryJoinBackoff::new(self.recovery_join_backoff);
        let mut wake_sandbox = sandbox.clone();
        loop {
            let outcome = self
                .wake_coalescer
                .join_or_start(sandbox_id, wait_deadline, || {
                    unstarted_live.disarm();
                    let run_live = UnstartedLiveHandoffGuard::new(&intent.charge);
                    let substrate = self.clone();
                    let run_sandbox = wake_sandbox.clone();
                    let handling = restore_claim_handling.clone();
                    let intent = intent.clone();
                    let wake_trace = pplx_space_substrate::wake_trace::current();
                    // The run is detached, so it re-enters the owner's retry
                    // deferral explicitly, as it does the wake trace.
                    let retry_deferral = pplx_space_substrate::retry_deferral::current();
                    pplx_space_substrate::wake_trace::scope(
                        wake_trace,
                        pplx_space_substrate::retry_deferral::scope(retry_deferral, async move {
                            let mut run_live = run_live;
                            run_live.disarm();
                            substrate
                                .wake_execution_uncoalesced(
                                    &run_sandbox,
                                    timeout,
                                    metric_identity,
                                    &intent,
                                    handling,
                                )
                                .await
                        }),
                    )
                })
                .await;
            // The owner already recorded its plan in the detached run. Only
            // followers need cached placement; do not replace a known no-restore
            // plan with unknown locality from a Pod without restore annotations.
            if let Ok(WorkOutcome::Joined(activation)) = &outcome {
                self.record_restore_pod_placement(
                    &activation.binding.execution_object_id,
                    activation.binding.execution_generation,
                );
            }
            match outcome {
                Ok(WorkOutcome::Owned(activation)) => {
                    // The run's own completion is authoritative: the pod
                    // leader may itself have joined a cross-pod restore.
                    crate::metrics::sandbox::api::wake_coalesce_outcome(
                        metric_identity,
                        WakeCoalesceOutcome::Owned,
                    );
                    unstarted_live.disarm();
                    return Ok(activation);
                }
                Ok(WorkOutcome::Joined(activation)) => {
                    crate::metrics::sandbox::api::wake_coalesce_outcome(
                        metric_identity,
                        WakeCoalesceOutcome::Joined,
                    );
                    unstarted_live.disarm();
                    return Ok(ExecutionActivation::joined(activation.binding));
                }
                Ok(WorkOutcome::Failed {
                    role: CoalesceRole::Owner,
                    error,
                }) => {
                    crate::metrics::sandbox::api::wake_coalesce_outcome(
                        metric_identity,
                        WakeCoalesceOutcome::OwnerFailed,
                    );
                    return Err((*error).clone());
                }
                Ok(WorkOutcome::Failed {
                    role: CoalesceRole::Joiner,
                    ..
                })
                | Err(CoalesceJoinError::RunAbandoned) => {
                    // Mirror the pre-gate `Claimable` rejoin semantics: a
                    // joiner never inherits the failed run's error. Re-check
                    // the row and re-enter the gate, where at most one
                    // re-racer becomes the new owner — all paced inside this
                    // caller's readiness budget.
                    let outcome = if matches!(outcome, Err(CoalesceJoinError::RunAbandoned)) {
                        WakeCoalesceOutcome::RunAbandoned
                    } else {
                        WakeCoalesceOutcome::JoinerReraced
                    };
                    crate::metrics::sandbox::api::wake_coalesce_outcome(metric_identity, outcome);
                    if tokio::time::timeout_at(
                        join_deadline,
                        tokio::time::sleep(rerace_backoff.next_delay()),
                    )
                    .await
                    .is_err()
                    {
                        return Err(SubstrateError::restore_in_flight(format!(
                            "sandbox {sandbox_id} readiness budget elapsed while coalesced \
                             wake runs kept failing; retry the same sandbox"
                        )));
                    }
                    let refreshed = self.store.require_sandbox(sandbox_id).await?;
                    ensure_wake_recovery_lifecycle(&refreshed)?;
                    wake_sandbox = refreshed;
                }
                Err(CoalesceJoinError::DeadlineElapsed) => {
                    crate::metrics::sandbox::api::wake_coalesce_outcome(
                        metric_identity,
                        WakeCoalesceOutcome::DeadlineElapsed,
                    );
                    // One snapshot read so the timeout error keeps the
                    // lease-derived retry hint the pre-coalescer follower
                    // path carried: the client's Retry-After should track
                    // the live owner's lease, not a flat constant.
                    let snap = self
                        .store
                        .fetch_restore_ownership_snapshot_view(sandbox_id)
                        .await
                        .ok();
                    if snap.as_ref().is_some_and(|s| s.memory_dropped) {
                        return Err(super::store::memory_dropped_restore_pending());
                    }
                    if snap.as_ref().is_some_and(|s| s.memory_drop_sealed) {
                        return Err(super::store::memory_drop_in_progress());
                    }
                    let lease_remaining = snap
                        .map(|s| s.ownership_remaining_secs)
                        .filter(|remaining_secs| *remaining_secs > 0.0)
                        .map(Duration::from_secs_f64);
                    return Err(SubstrateError::RestoreInFlight {
                        message: format!(
                            "sandbox {sandbox_id} wake did not publish within this caller's \
                             readiness budget; the shared wake run may still converge — retry \
                             the same sandbox"
                        ),
                        lease_remaining,
                    });
                }
            }
        }
    }

    async fn wake_execution_uncoalesced(
        &self,
        sandbox: &Sandbox,
        timeout: Duration,
        metric_identity: crate::metrics::sandbox::api::SandboxApiMetricIdentity,
        intent: &RestoreIntent,
        restore_claim_handling: RestoreClaimHandling,
    ) -> Result<ExecutionActivation, SubstrateError> {
        let mut unstarted_live = UnstartedLiveHandoffGuard::new(&intent.charge);
        let sandbox_id = sandbox.id;
        ensure_wake_recovery_lifecycle(sandbox)?;
        // Only a wake of a `suspended` row claims it fresh; a wake of a
        // running sandbox reads nothing more here.
        if restore_claim_handling.preclaimed.is_none()
            && matches!(intent.claim, RestoreClaimMode::UserLease { .. })
            && is_suspended_lifecycle(&sandbox.lifecycle)
        {
            self.precheck_fresh_restore_admission(&intent.charge, sandbox_id)
                .await?;
        }
        // A user-initiated wake/restore takeover clears the
        // `evacuation_restore_target` marker atomically in
        // `prepare_wake_sandbox`'s `begin_restore_lifecycle` claim (the
        // user/`require_evacuation_marker = false` branch), and the
        // marker-clearing DB trigger is the catch-all for any other takeover
        // path (e.g. Start). No separate clear is needed here.
        //
        // A user wake that loses the restore-lease CAS joins the lease
        // owner's attempt instead of erroring. Completion hands back the
        // owner's routable binding directly — never a fresh pod, which a
        // `started` row at generation ≥ 2 without restore context would
        // otherwise refuse. Evacuation and preclaimed callers keep the
        // fail-fast shape: the drain owns its own retry loop.
        let (_, join_deadline) = self.budgets.ready_wait_bounds(timeout);
        let mut join_backoff = RecoveryJoinBackoff::new(self.recovery_join_backoff);
        let mut refreshed_sandbox = None;
        let mut conflict_started = None;
        let prepared = loop {
            let current_sandbox = refreshed_sandbox.as_ref().unwrap_or(sandbox);
            let lap = match self
                .store
                .prepare_wake_sandbox(
                    current_sandbox,
                    sandbox_id,
                    restore_claim_handling.preclaimed,
                )
                .await
            {
                Ok(prepared) => break prepared,
                Err(err)
                    if restore_claim_handling.preclaimed.is_none()
                        && intent.claim.joins_in_flight()
                        && joinable_in_flight_claim(&err).is_some() =>
                {
                    let Some((lease_remaining, sealed)) = joinable_in_flight_claim(&err) else {
                        return Err(err);
                    };
                    match self
                        .wait_for_user_restore(
                            sandbox_id,
                            join_deadline,
                            lease_remaining,
                            sealed,
                            &mut join_backoff,
                        )
                        .await?
                    {
                        UserRestoreJoin::Completed(binding) => {
                            unstarted_live.disarm();
                            return Ok(ExecutionActivation::joined(*binding));
                        }
                        UserRestoreJoin::Claimable => {
                            // Re-fetch before retrying: `prepare_wake_sandbox`
                            // branches on the row's lifecycle, and the owner
                            // may have moved it (e.g. rolled back to
                            // `suspended`) while this caller waited.
                            let sandbox = self.store.require_sandbox(sandbox_id).await?;
                            ensure_wake_recovery_lifecycle(&sandbox)?;
                            refreshed_sandbox = Some(sandbox);
                            RestoreClaimLap::ClaimableRejoin
                        }
                    }
                }
                Err(err @ SubstrateError::Conflict { .. })
                    if restore_claim_handling.preclaimed.is_none()
                        && intent.claim.joins_completed_on_conflict() =>
                {
                    if let Some(binding) = self.completed_user_restore_binding(sandbox_id).await? {
                        unstarted_live.disarm();
                        return Ok(ExecutionActivation::joined(binding));
                    }
                    let sandbox = self.store.require_sandbox(sandbox_id).await?;
                    if !matches!(
                        parse_sandbox_lifecycle(&sandbox.lifecycle)?,
                        SandboxLifecycle::Suspended | SandboxLifecycle::Restoring
                    ) {
                        return Err(err);
                    }
                    // A fence-rejected suspended row misses its claim as
                    // `Conflict`, not `RestoreInFlight`, so this lap has no
                    // other sleep or deadline check — pace it inside the
                    // readiness budget and stop when the budget elapses.
                    // Under the dispatcher's `pplx_space_substrate::retry_deferral` scope
                    // (never set by HTTP callers), this is the one step that
                    // changes: it keeps the fast first retries for
                    // `RETRY_DEFERRAL_GRACE`, then returns `RestoreInFlight`
                    // and records the deferral instead of holding its slot.
                    let conflicted_for =
                        conflict_started.get_or_insert_with(Instant::now).elapsed();
                    let deferring = pplx_space_substrate::retry_deferral::current().is_some();
                    if deferring
                        && conflicted_for >= self.budgets.retry_deferral_grace
                        && pplx_space_substrate::retry_deferral::defer_retry_wait(
                            "restore_claim_conflict",
                        )
                    {
                        return Err(SubstrateError::restore_in_flight(format!(
                            "sandbox {sandbox_id} restore claim is unavailable; deferring \
                             the retry to the caller"
                        )));
                    }
                    let mut delay = join_backoff.next_delay();
                    if deferring {
                        delay = delay.min(
                            self.budgets
                                .retry_deferral_grace
                                .saturating_sub(conflicted_for),
                        );
                    }
                    if tokio::time::timeout_at(join_deadline, tokio::time::sleep(delay))
                        .await
                        .is_err()
                    {
                        return Err(SubstrateError::restore_in_flight(format!(
                            "sandbox {sandbox_id} readiness budget elapsed while its restore \
                             claim stayed unavailable; retry after restore ownership clears"
                        )));
                    }
                    refreshed_sandbox = Some(sandbox);
                    RestoreClaimLap::ConflictRedrive
                }
                Err(err) => return Err(err),
            };
            crate::metrics::sandbox::api::restore_claim_lap(metric_identity, lap);
        };
        let mut intent = intent.clone();
        let mut live = intent.charge.take_live();
        // The claim-winner decides its live cap, then pays the deferred
        // activation charge; a refusal or rejection releases the claim it just
        // won so another caller can take over.
        if restore_claim_handling.preclaimed.is_none()
            && let Some(won_claim) = prepared.restore_claim
        {
            let charged = match self
                .decide_restore_claim_cap(&intent.charge, sandbox_id, won_claim)
                .await
            {
                Ok((decided, reservation)) => {
                    intent.charge = decided;
                    // A charge reserved at entry decides nothing here, so the
                    // entry reservation stays.
                    if reservation.is_some() {
                        live = reservation;
                    }
                    intent.charge.charge_restore_claim().await
                }
                Err(err) => Err(err),
            };
            if let Err(err) = charged {
                if let Some(mut live) = live {
                    live.no_pod_yet();
                }
                self.release_rejected_restore_claim(sandbox_id, won_claim)
                    .await;
                return Err(err);
            }
        }

        // Once this request wins the durable restore claim, node work must no
        // longer be owned by the HTTP handler's cancellation. Dropping a
        // JoinHandle detaches its task, so a disconnected leader continues
        // materialization while this request (when still connected) receives
        // the exact result. Keeping the large wake future inside the spawned
        // task also means followers parked above retain only their watch
        // receiver rather than storage for the materialization state machine.
        let substrate = self.clone();
        // A preclaimed caller paid for its claim itself, so the drive must not
        // charge this activation again; it still acts for the same client.
        if restore_claim_handling.preclaimed.is_some() {
            intent.charge = intent.charge.after_charge();
        }
        let cleanup_on_failure = restore_claim_handling.cleanup_on_failure;
        // Mark `pod_may_exist` up front in case shutdown aborts the detached task;
        // pre-pod failures restore `no_pod_yet` to release the slot immediately.
        if let Some(live) = live.as_mut() {
            live.pod_may_exist();
        }
        let live = pplx_space_substrate::client_live_cap::LiveHandoff::new(live);
        let live_for_drive = live.clone();
        let pod_materialization_entered = Arc::new(AtomicBool::new(false));
        let pod_materialization_entered_for_drive = Arc::clone(&pod_materialization_entered);
        let shutdown_token = self.shutdown_token.clone();
        let sandbox_id = prepared.sandbox.id;
        let leader_span = tracing::info_span!("substrate.wake.leader", sandbox_id = %sandbox_id);
        let wake_trace = pplx_space_substrate::wake_trace::current();
        let leader = self.task_tracker.spawn(
            pplx_space_substrate::wake_trace::scope(wake_trace, async move {
                // Boxed: `drive_prepared_wake` is the largest future on this
                // path, so only a pointer to it moves with the task.
                let mut drive = Box::pin(substrate.drive_prepared_wake(PreparedWakeDrive {
                    prepared,
                    timeout,
                    metric_identity,
                    intent,
                    cleanup_on_failure,
                    join_deadline,
                    pod_materialization_entered: pod_materialization_entered_for_drive,
                    live: live_for_drive,
                }));
                // The reservation rides with the detached leader, so a
                // disconnected caller doesn't uncount a restore still running.
                let result = tokio::select! {
                    result = &mut drive => result,
                    _ = shutdown_token.cancelled() => {
                        tracing::info!(
                            sandbox_id = %sandbox_id,
                            "shutdown started while a detached restore leader was active; \
                             finishing the restore inside the graceful drain"
                        );
                        let result = drive.await;
                        if let Err(error) = &result {
                            tracing::warn!(
                                sandbox_id = %sandbox_id,
                                error = %error,
                                "detached restore leader failed during graceful shutdown"
                            );
                        }
                        result
                    }
                };
                // Keep the reservation TTL once pod materialization starts; release immediately on pre-pod error.
                if let Some(mut live) = live.take() {
                    if result.is_ok() || pod_materialization_entered.load(Ordering::Acquire) {
                        live.keep();
                    } else {
                        live.no_pod_yet();
                    }
                }
                result
            })
            .instrument(leader_span),
        );
        leader.await.map_err(|error| SubstrateError::Failed {
            message: format!("sandbox wake task stopped unexpectedly: {error}"),
        })?
    }

    async fn drive_prepared_wake(
        &self,
        drive: PreparedWakeDrive,
    ) -> Result<ExecutionActivation, SubstrateError> {
        let PreparedWakeDrive {
            prepared,
            timeout,
            metric_identity,
            intent,
            cleanup_on_failure,
            join_deadline,
            pod_materialization_entered,
            live,
        } = drive;
        let target_state = intent.target.state();
        let wake_activity = intent.target.activity();
        let sandbox_id = prepared.sandbox.id;
        // A takeover consumed part of the caller's readiness window inside the
        // join; the remaining wake work gets only what is left of it, so the
        // ready_timeout contract holds across lease lapse + re-claim.
        let timeout = remaining_ready_window(join_deadline).min(timeout);
        let sandbox = prepared.sandbox;
        let lifecycle = parse_sandbox_lifecycle(&sandbox.lifecycle)?;
        let started_recovery = if should_join_started_recovery(lifecycle, target_state) {
            match self
                .claim_or_join_started_recovery(sandbox_id, timeout)
                .await?
            {
                StartedRecoveryClaimOutcome::Owned(ownership) => Some(ownership),
                StartedRecoveryClaimOutcome::Joined(binding) => {
                    return Ok(ExecutionActivation::joined(*binding));
                }
                StartedRecoveryClaimOutcome::SupersededBySuspend {
                    sandbox,
                    retired_generation,
                } => {
                    return self
                        .redrive_started_recovery_with_live(
                            &sandbox,
                            retired_generation,
                            join_deadline,
                            metric_identity,
                            &intent.charge,
                            &live,
                            &pod_materialization_entered,
                            wake_activity,
                        )
                        .await;
                }
            }
        } else {
            None
        };
        let started_recovery_generation =
            started_recovery.map(StartedRecoveryOwnership::generation);
        // Bound the *entire* wake/restore wait — pod (re)creation,
        // pod-proxy reachability (which uses `create_data_plane_ready_timeout`
        // internally), the wake RPC, and command-ready polling — to the
        // caller's ALB-aware budget. Without this outer cap the proxy-reachable
        // step could burn its own 120s before the command-ready poll even
        // starts, pushing wake/restore/access past the gateway ceiling.
        //
        // Clamp the outer wait below the node-RPC channel timeout so the
        // budget `SubstrateError::Timeout` fires *before* tonic severs the
        // worker channel as `Cancelled`/`DeadlineExceeded`. The
        // evacuation/drain path passes a much longer timeout (the evacuate
        // budget, ~600s), but the channel's `.timeout(NODE_RPC_TIMEOUT)`
        // already caps the effective wake at ~120s regardless — so without
        // this clamp a slow evacuation restore is cut as a channel error,
        // misclassified as a clean failure, and wrongly reverted (orphaning
        // the live restore). Clamping changes no effective wait (the channel
        // was the real bound); it only ensures the timeout is reported as a
        // non-revert `Timeout`. A retry / drain re-drive converges the same
        // way it does for the user path.
        //
        // The inner readiness waits clamp to `phase_deadline` so their
        // phase-tagged timeouts (pod_never_ready / proxy_unreachable /
        // guest_not_ready — what `node_drain.restore_converging{phase}`
        // reports for evacuation restores) fire before the outer budget swallows them
        // into a generic phase-less `Timeout`. The backstop sits one phase
        // margin above the caller's requested wait (capped at
        // `CREATE_READY_BUDGET`), so the caller's effective readiness wait
        // is never shortened by the margin.
        let (wait_budget, phase_deadline) = self.budgets.ready_wait_bounds(timeout);
        let requested_attempt_id = pplx_space_sandbox_model::SandboxActivationAttemptId::new();
        let activation_assignment = ActivationAttemptAssignment::new(
            requested_attempt_id,
            restore_transition_target_state(target_state)?,
            intent.charge.attribution().key().clone(),
        );
        // Error variants alone cannot prove whether runtime work exists. Keep
        // that evidence outside the timed future so outer cancellation,
        // post-ack publication failure, and later readiness failure all reach
        // the lifecycle cleanup decision without being reduced to a plain
        // `SubstrateError`. Node work may run once a Wake is dispatched, and
        // also once a pod carrying the runtime upgrade may exist, since its
        // shim runs the upgrade with no Wake at all.
        let node_work_may_run = AtomicBool::new(false);
        // Set when the only Wake sent was refused before the node staged
        // anything and no earlier node work (such as a runtime-upgrade pod)
        // may be running.
        let wake_refused_before_staging = AtomicBool::new(false);
        let memory_drop_entered = AtomicBool::new(false);
        let memory_drop_owned_by_task = AtomicBool::new(false);
        let pod_step_entered = AtomicBool::new(false);
        // With the dispatch fence on, a user restore proves on its execution
        // that it hasn't sent its Wake and renews that proof while this future
        // lives; the Wake goes out only after ownership is confirmed under the
        // lease token. Evacuation restores hold no token and keep the lease
        // and execution-age guards alone.
        let restore_dispatch = prepared
            .restore_claim
            .and_then(RestoreClaim::restore_lease_token)
            .filter(|_| self.store.restore_dispatch_fence().is_enabled());
        let mut fence_renewal = restore_dispatch.and_then(|restore_lease_token| {
            self.store
                .renew_unsent_user_restore_fence_until_dropped(sandbox_id, restore_lease_token)
        });
        // Set when the owned attempt's runtime upgrade settled off its
        // target: the attempt is given up only after the restore's revert,
        // which retires the execution only while it still carries the attempt.
        let give_up_after_revert = AtomicBool::new(false);
        // Set when the pre-Wake dispatch check found the restore taken over:
        // this attempt sent no Wake and the re-drive that won it owns the
        // restore. The caller then joins that re-drive below rather than
        // failing.
        let restore_taken_over = AtomicBool::new(false);
        let wait = async {
            let restore_plan = if target_state == SandboxLifecycle::Stopped {
                Some(self.stopped_evacuation_restore_plan(&sandbox).await?)
            } else if prepared.restore_started
                || normalize_lifecycle(&sandbox.lifecycle) == "restoring"
            {
                match self.suspend_restore_plan(&sandbox, intent.snapshot).await {
                    Ok(plan) => Some(plan),
                    Err(err) => {
                        if self
                            .store
                            .is_memory_dropped_disk_pin(sandbox.id)
                            .await
                            .unwrap_or(false)
                        {
                            memory_drop_entered.store(true, Ordering::Release);
                        }
                        return Err(err);
                    }
                }
            } else {
                None
            };
            // Decided before the pod exists, so a stranded sandbox is refused
            // before anything is placed. Every restore here lands in the
            // started lifecycle except a drain's evacuation, which keeps the
            // sandbox's lifecycle and its environment (passing
            // `allow_runtime_upgrade = false` while still enforcing
            // retired-memory drop). The pod's shim boots a decided upgrade
            // (`pod_runtime_upgrade.rs`); the Wake carries none.
            //
            // A resume taking over a restore an earlier one left `restoring`
            // may find that one's upgrade pod kept. A decision that now
            // refuses (the policy or catalog changed, say, so the sandbox is
            // stranded) or plans a memory drop doesn't stop it from settling
            // that pod first: it goes on with the upgrade the pod carries,
            // which settles as below.
            let takes_over_restoring = matches!(
                prepared.restore_claim,
                Some(RestoreClaim::RedroveRestoring { .. })
            );
            // A takeover settles its kept pod's upgrade before anything its
            // own decision renders, unless the decision renders that same
            // operation: whether the decision refused, renders no upgrade or
            // renders another, the kept upgrade may have retired the
            // checkpoint the resume read. It only settles that pod; nothing
            // renders it on a new one, and the ordinary stale-pod rules
            // don't replace the pod first.
            let (runtime_upgrade, runtime_upgrade_kept, kept_carrier) = match &restore_plan {
                Some(plan) if target_state != SandboxLifecycle::Stopped => {
                    let decided = self
                        .decide_activation_runtime(
                            sandbox_id,
                            UpgradeActivation::Restore,
                            plan.storage_uri.as_deref(),
                            plan.source_node_name.as_deref(),
                            intent.allows_runtime_upgrade,
                        )
                        .await;
                    // A kept upgrade that can't be read may still run, so
                    // the read's failure isn't a clean one.
                    let kept = if intent.allows_runtime_upgrade && takes_over_restoring {
                        match self.kept_runtime_upgrade(sandbox_id).await {
                            Ok(kept) => kept,
                            Err(error) => {
                                node_work_may_run.store(true, Ordering::Release);
                                return Err(error);
                            }
                        }
                    } else {
                        None
                    };
                    match (decided, kept) {
                        (
                            Ok(super::runtime_upgrade::ActivationRuntimePlan::PodUpgrade(decided)),
                            Some(kept),
                        ) if decided.operation_id == kept.upgrade.operation_id => {
                            (Some(decided), false, Some(kept.carrier))
                        }
                        (_, Some(kept)) => (Some(kept.upgrade), true, Some(kept.carrier)),
                        (Ok(super::runtime_upgrade::ActivationRuntimePlan::NoWakeUpgrade), None) => {
                            (None, false, None)
                        }
                        (
                            Ok(super::runtime_upgrade::ActivationRuntimePlan::PodUpgrade(decided)),
                            None,
                        ) => (Some(decided), false, None),
                        (
                            Ok(super::runtime_upgrade::ActivationRuntimePlan::DropMemoryAndColdBoot(
                                to_default,
                            )),
                            None,
                        ) => {
                            memory_drop_entered.store(true, Ordering::Release);
                            return self
                                .execute_restore_memory_drop(
                                    sandbox_id,
                                    prepared.restore_claim,
                                    &mut fence_renewal,
                                    to_default,
                                    &memory_drop_owned_by_task,
                                    phase_deadline,
                                )
                                .await;
                        }
                        (Err(refusal), None) => return Err(refusal),
                    }
                }
                _ => (None, false, None),
            };
            pod_step_entered.store(true, Ordering::Release);
            // Boxed: `ensure_pod_exists` is a large future; inlining it here
            // overflows the test thread's stack.
            let (activation_attempt_id, joined_attempt_id) = match Box::pin(
                self.ensure_pod_exists(
                    &sandbox,
                    Some(&intent),
                    restore_plan
                        .as_ref()
                        .and_then(|plan| plan.source_node_name.as_deref()),
                    restore_plan
                        .as_ref()
                        .and_then(|plan| plan.storage_uri.as_deref()),
                    PodMaterializationOwnership::new(
                        started_recovery,
                        // Leader's restore-lease token: fences the re-drive
                        // cancellation guard so a lapsed leader can't retire/delete a
                        // claim a fresh follower took over. Tokenless evacuation
                        // restores collapse to `None` (marker-owned, unfenced).
                        prepared
                            .restore_claim
                            .and_then(RestoreClaim::restore_lease_token),
                        Some(activation_assignment.clone()),
                    )
                    .materializing_stopped(
                        restore_plan
                            .as_ref()
                            .and_then(|plan| plan.expected_local_artifact_id),
                    )
                    .with_charge(&intent.charge)
                    .upgrading_runtime(runtime_upgrade.clone())
                    .keeping_runtime_upgrade(runtime_upgrade_kept)
                    .with_pod_materialization_entered(Arc::clone(&pod_materialization_entered)),
                ),
            )
            .await
            {
                Ok(()) => (activation_assignment.assigned_or_requested(), None),
                Err(MaterializeError {
                    error:
                        SubstrateError::ActivationInFlight {
                            same_target: true,
                            owner_attempt_id,
                            ..
                        },
                    ..
                }) => {
                    // A stopped sandbox's runtime upgrade also claims a
                    // `stopped` target, and its pod is a placeholder that
                    // boots the upgrade, not this re-placement. It records
                    // its upgrade in the claim's own transaction, so a claim
                    // with a record is never the drain's to join.
                    if target_state == SandboxLifecycle::Stopped
                        && !self
                            .store
                            .stopped_runtime_upgrade_claim(sandbox_id)
                            .await?
                            .is_some_and(|claim| {
                                claim.activation_attempt_id == owner_attempt_id
                                    && claim.upgrade.is_none()
                            })
                    {
                        return Err(SubstrateError::Unavailable {
                            message: format!(
                                "a runtime upgrade owns stopped sandbox {sandbox_id}'s execution; \
                                 retry its re-placement once the upgrade is done"
                            ),
                        });
                    }
                    (requested_attempt_id, Some(owner_attempt_id))
                }
                Err(MaterializeError { error, upgrade_pod }) => {
                    // A pod carrying the upgrade may have been created, or
                    // kept, before the materialization failed: its shim may be
                    // running it, so this isn't a clean failure.
                    if upgrade_pod == UpgradePod::MayRun {
                        node_work_may_run.store(true, Ordering::Release);
                    }
                    return Err(error);
                }
            };
            // A `restoring` sandbox's pod carrying an upgrade this restore
            // doesn't render is kept (`runtime_upgrade_stale_reason`), since
            // that upgrade may have retired the checkpoint the restore read.
            // Its outcome decides the restore instead: a rollback or refusal
            // the node recorded for the pod (or, for an owned attempt, a call
            // that never began) deletes it, so the retry places a
            // new pod, rather than every resume waiting on a pod that never
            // runs. That holds with the decision off too, for a pod left from
            // while it was on. Only a restore that took over a row an earlier
            // one left `restoring` can find such a pod; a drain's evacuation
            // renders no upgrade and settles none.
            let assigned_pod_name = activation_assignment.assigned_pod_name();
            let mut joined_pod_name = None;
            let (runtime_upgrade, observed_carrier) = match assigned_pod_name.as_deref() {
                Some(pod_name) if intent.allows_runtime_upgrade && takes_over_restoring => {
                    match self
                        .carried_runtime_upgrade(sandbox_id, pod_name, runtime_upgrade.as_ref())
                        .await
                    {
                        Ok(Some(carried)) => (Some(carried.upgrade), Some(carried.carrier)),
                        Ok(None) => (runtime_upgrade, kept_carrier),
                        // The pod at the name may carry an upgrade it runs.
                        Err(error) => {
                            node_work_may_run.store(true, Ordering::Release);
                            return Err(error);
                        }
                    }
                }
                // A joined activation toward `started` settles the upgrade its
                // owner's target pod carries, or refuses an unreplaced predecessor.
                None if intent.allows_runtime_upgrade && joined_attempt_id.is_some() => {
                    let owner_id = joined_attempt_id.expect("checked Some");
                    let uri = restore_plan.as_ref().and_then(|p| p.storage_uri.as_deref());
                    let decided = restore_plan.as_ref().map(|_| runtime_upgrade);
                    match self
                        .joined_started_runtime_upgrade(sandbox_id, owner_id, decided, uri)
                        .await
                    {
                        Ok(Some((pod_name, upgrade))) => {
                            joined_pod_name = Some(pod_name);
                            (upgrade, None)
                        }
                        Ok(None) => (None, None),
                        Err((error, pod)) => {
                            if pod == UpgradePod::MayRun {
                                node_work_may_run.store(true, Ordering::Release);
                            }
                            return Err(error);
                        }
                    }
                }
                _ => (runtime_upgrade, kept_carrier),
            };
            let mut settled_pod_uid = None;
            if let Some(upgrade) = runtime_upgrade.as_ref() {
                // The pod's create runs the upgrade on the node, so until the
                // node says it settled, the restore's cleanup treats it as
                // node work that may still run.
                node_work_may_run.store(true, Ordering::Release);
                // The claim names the pod; a restore that joined another
                // attempt's claim reads the execution it joined. That
                // attempt may not have sent its pod's create yet, so no pod
                // there settles nothing for the joiner: settling would end
                // the restore as clean while the owner's pod is about to
                // boot the upgrade.
                let missing = if joined_attempt_id.is_some() {
                    MissingPod::NotCreatedYet
                } else {
                    MissingPod::Gone
                };
                let pod_name = match assigned_pod_name.or_else(|| joined_pod_name.clone()) {
                    Some(pod_name) => pod_name,
                    None => self
                        .store
                        .active_execution_status(sandbox_id)
                        .await?
                        .map(|execution| execution.pod_name)
                        .ok_or_else(|| SubstrateError::Unavailable {
                            message: format!(
                                "sandbox {sandbox_id}'s execution disappeared during its runtime \
                                 upgrade; retry"
                            ),
                        })?,
                };
                let owned_attempt = activation_assignment
                    .assigned()
                    .filter(|_| joined_attempt_id.is_none());
                // The attempt isn't given up here: a clean failure reverts
                // the restore first (below), and that revert retires the
                // execution only while it still carries the attempt.
                match self
                    .settle_pod_runtime_upgrade(
                        sandbox_id,
                        &pod_name,
                        PodUpgradeWait {
                            missing,
                            not_started: if owned_attempt.is_some() {
                                NotStartedPod::Delete
                            } else {
                                NotStartedPod::Keep
                            },
                            carrier: observed_carrier.filter(|_| joined_attempt_id.is_none()),
                        },
                        upgrade,
                        phase_deadline,
                    )
                    .await
                {
                    Ok(settled) => settled_pod_uid = settled,
                    // Nothing of it runs in this pod: a rollback or a refused
                    // call left the sandbox on its old checkpoint, and a pod
                    // the node refused never started it.
                    Err(PodUpgradeFailure::Settled(refusal)) => {
                        node_work_may_run.store(false, Ordering::Release);
                        give_up_after_revert.store(owned_attempt.is_some(), Ordering::Release);
                        return Err(refusal);
                    }
                    // The node booted the sandbox on the target and retired
                    // the checkpoint this restore read, so it isn't a clean
                    // failure: reverting to `suspended` would point the next
                    // restore at a checkpoint that may exist nowhere. The
                    // restore stays `restoring` on this node, and the node's
                    // publication decides what comes next: once the pod's
                    // runtime has ended, the node stops the sandbox, keeping
                    // its disk, and its `stopped` publication converges the
                    // row there (`converge_published_stopped`); a sandbox
                    // the node runs under another pod's execution is
                    // published as whatever that execution left it.
                    Err(PodUpgradeFailure::LeftOnTarget(error)) => {
                        if let Some((attempt_id, generation)) = owned_attempt {
                            self.store
                                .give_up_activation_attempt_best_effort(
                                    sandbox_id, generation, attempt_id,
                                )
                                .await;
                        }
                        return Err(error);
                    }
                    Err(PodUpgradeFailure::MayStillRun(error)) => return Err(error),
                }
            }
            self.ensure_active_execution_pod_proxy_reachable(
                metric_identity,
                sandbox_id,
                phase_deadline,
            )
            .await?;

            let fence = self
                .store
                .reconcile_activation_fence(
                    sandbox_id,
                    activation_attempt_id,
                    joined_attempt_id,
                    restore_transition_target_state(target_state)?,
                )
                .await?;
            if let Some(pod_name) = joined_pod_name.as_deref()
                && fence.execution.pod_name != pod_name
            {
                return Err(SubstrateError::Unavailable {
                    message: format!(
                        "sandbox {sandbox_id}'s joined execution pod {pod_name} changed before \
                         wake; retry"
                    ),
                });
            }
            // Still node work that may run: the settled upgrade's pod
            // stays, and the recorded one may be booting it.
            settled_pod_is_recorded(
                sandbox_id,
                settled_pod_uid.as_deref(),
                fence.execution.pod_uid.as_ref(),
            )?;
            let fence_ownership = fence.ownership();
            // A stopped materialization is finished once the node confirms it,
            // whichever attempt it ran under. A re-drive after a timed-out wait
            // joins the earlier attempt, still inside its lease, rather than
            // taking one. A join needs the owner's attempt to have the same
            // target. Besides this path, which the guard above limits to the
            // drain, only a stopped sandbox's runtime upgrade assigns a
            // `stopped` one, and the join above refuses its attempt, so the
            // joined attempt is the drain's own. Left set,
            // it keeps the materialization pod from being released and refuses
            // the owner's next `start` until its lease expires.
            let owned_attempt = if target_state == SandboxLifecycle::Stopped {
                fence.driving_attempt_id()
            } else {
                fence.owned_attempt_id()
            }
            .map(|attempt_id| (attempt_id, fence.execution.generation));
            let active_execution = fence.execution;
            if let Some(trace) = pplx_space_substrate::wake_trace::current() {
                if restore_plan.is_none() {
                    trace.no_restore();
                } else if let Ok(generation) = u64::try_from(active_execution.generation) {
                    self.record_restore_pod_placement(&active_execution.pod_name, generation);
                }
            }
            let wake_action =
                activation_wake_action(&active_execution, fence_ownership, target_state)?;
            let restore_storage_uri = restore_plan
                .as_ref()
                .and_then(|plan| plan.storage_uri.as_deref());

            let had_non_wake_node_work = node_work_may_run.load(Ordering::Acquire);
            let emit_wake_requested = || {
                node_work_may_run.store(true, Ordering::Release);
                SandboxEvent::new(
                    sandbox_id,
                    SandboxEventType::WakeRequested,
                    SandboxEventSource::Substrate,
                )
                .emit_with(sandbox_template_event_details(
                    &sandbox,
                    restore_storage_uri,
                    SandboxEventDetails::default()
                        .operation("wake_execution")
                        .target_state(target_state.to_string())
                        .bool_field(SandboxEventBoolField::HasNetnsPath, false)
                        .bool_field(
                            SandboxEventBoolField::RestoreStorageUriPresent,
                            restore_storage_uri.is_some(),
                        ),
                ));
            };

            let wake_target_state = sandbox_lifecycle_to_wake_target_proto(target_state)?;
            let wake_result = self
                .execute_activation_wake_action(
                    sandbox_id,
                    wake_action,
                    phase_deadline,
                    restore_dispatch,
                    |route_identity, activation_policy| {
                        pplx_space_sbx_mgr_client::proto::WakeRequest {
                            implicit_wake_source: wake_activity
                                .map_or(0, ExecutionActivityKind::wake_source),
                            sandbox_id: sandbox.id.to_string(),
                            blocking: true,
                            start_context: Some(
                                pplx_space_sbx_mgr_client::proto::WakeStartContext {
                                    activation_auto_lifecycle: Some(activation_policy),
                                    expected_execution_generation: route_identity
                                        .execution_generation,
                                    operation_activation_attempt_id: active_execution
                                        .activation_attempt_id
                                        .map(|id| id.to_string()),
                                    vcpu: sandbox_vcpu_option(&sandbox),
                                    memory_mib: sandbox_memory_mib_option(&sandbox),
                                    netns_path: None,
                                    suspend_restore_storage_uri: restore_plan
                                        .as_ref()
                                        .and_then(|plan| plan.storage_uri.clone()),
                                    suspend_restore_source_node: restore_plan
                                        .as_ref()
                                        .and_then(|plan| plan.source_node_name.clone()),
                                    route_identity: Some(wake_request_route_identity(
                                        route_identity,
                                    )),
                                    expected_local_artifact_id: restore_plan
                                        .as_ref()
                                        .and_then(|plan| plan.expected_local_artifact_id)
                                        .map(|id| id.to_string()),
                                },
                            ),
                            target_state: wake_target_state,
                            // Kubernetes boots the upgrade in the pod's shim, which already
                            // ran it; this Wake carries none.
                            runtime_upgrade: None,
                        }
                    },
                    emit_wake_requested,
                )
                .await;
            let (wake_outcome, route_identity) = match wake_result {
                Ok(outcome) => outcome,
                Err(failure) => {
                    let dispatched = failure.was_dispatched();
                    if failure.dispatch == WakeDispatchStatus::RefusedBeforeStaging
                        && !had_non_wake_node_work
                    {
                        wake_refused_before_staging.store(true, Ordering::Release);
                    }
                    if failure.restore_was_taken_over() {
                        restore_taken_over.store(true, Ordering::Release);
                    }
                    let error = failure.into_error();
                    if dispatched {
                        SandboxEvent::new(
                            sandbox_id,
                            SandboxEventType::WakeFailed,
                            SandboxEventSource::Substrate,
                        )
                        .emit_with(sandbox_template_event_details(
                            &sandbox,
                            restore_storage_uri,
                            SandboxEventDetails::default()
                                .operation("wake_execution")
                                .target_state(target_state.to_string())
                                .error(error.to_string()),
                        ));
                    }
                    return Err(error);
                }
            };

            let emit_wake_completed = |readiness_fallback: bool| {
                let mut details = SandboxEventDetails::default()
                    .operation("wake_execution")
                    .target_state(target_state.to_string());
                if readiness_fallback {
                    details = details.reason("resident_route_unchanged_readiness_fallback");
                }
                SandboxEvent::new(
                    sandbox_id,
                    SandboxEventType::WakeCompleted,
                    SandboxEventSource::Substrate,
                )
                .emit_with(sandbox_template_event_details(
                    &sandbox,
                    restore_storage_uri,
                    details,
                ));
            };
            if wake_outcome.dispatch.was_dispatched() && wake_outcome.landed {
                emit_wake_completed(false);
            }

            let binding = match target_state {
                SandboxLifecycle::Started => {
                    self.poll_until_command_ready(
                        sandbox_id,
                        metric_identity,
                        timeout.min(remaining_ready_window(phase_deadline)),
                        match route_identity.as_ref() {
                            Some(route_identity) => CommandReadyPod::SelectedRoute {
                                route_identity,
                                pod_ip: wake_outcome.pod_ip,
                            },
                            None => CommandReadyPod::ResolveLegacy,
                        },
                        None,
                    )
                    .await
                }
                SandboxLifecycle::Paused => {
                    // Wake RPC's blocking=true already gates on
                    // snapshot-load completion; build the binding from
                    // the active execution row + already-resolved pod
                    // IP. No command-ready poll: paused guest can't
                    // respond.
                    //
                    if wake_outcome.landed {
                        let route_identity =
                            route_identity
                                .as_ref()
                                .ok_or_else(|| SubstrateError::Unavailable {
                                    message:
                                        "paused Wake completed without a selected route identity"
                                            .to_string(),
                                })?;
                        let pod_ip =
                            wake_outcome
                                .pod_ip
                                .ok_or_else(|| SubstrateError::Unavailable {
                                    message: "paused restore completed but pod IP unresolved"
                                        .to_string(),
                                })?;
                        self.selected_wake_binding(sandbox_id, route_identity, pod_ip)
                            .await
                    } else {
                        self.completed_execution_binding(
                            sandbox_id,
                            &active_execution,
                            route_identity.as_ref(),
                        )
                        .await
                    }
                }
                SandboxLifecycle::Stopped => {
                    // Nothing runs, so there is no readiness to poll and no
                    // route a stopped Wake could echo: the node clears the
                    // route fields when it finalizes the row. What the Wake's
                    // success proves is the node's own check that its row is
                    // `stopped` and pins exactly the requested artifact. The
                    // binding only names the pod the row now lives in.
                    self.completed_execution_binding(sandbox_id, &active_execution, None)
                        .await
                }
                other => Err(SubstrateError::Conflict {
                    message: format!(
                        "restore target_state must be Started, Paused or Stopped, got {other}"
                    ),
                }),
            }?;

            if wake_outcome.dispatch.was_dispatched() && !wake_outcome.landed {
                emit_wake_completed(true);
            }

            Ok((binding, owned_attempt))
        };
        let mut wait_budget_elapsed = false;
        let on_wait_elapsed = |elapsed: &mut bool| {
            *elapsed = true;
            SubstrateError::Timeout {
                message: format!(
                    "sandbox wake did not reach readiness within {}s; the node is still \
                     waking/restoring — retry the same sandbox to converge",
                    wait_budget.as_secs()
                ),
                phase: None,
            }
        };
        let result = if let Some(generation) = started_recovery_generation
            && intent.redrives_started_recovery
        {
            tokio::select! {
                result = tokio::time::timeout(wait_budget, wait) => {
                    result.unwrap_or_else(|_| Err(on_wait_elapsed(&mut wait_budget_elapsed)))
                },
                sandbox = self.wait_for_started_recovery_superseded_by_suspend(sandbox_id) => {
                    let sandbox = sandbox?;
                    if let Some((activation_attempt_id, generation)) = activation_assignment.assigned() {
                        self.store
                            .abandon_activation_attempt_superseded_by_suspend_best_effort(
                                sandbox_id,
                                generation,
                                activation_attempt_id,
                            )
                            .await;
                    }
                    return self
                        .redrive_started_recovery_with_live(
                            &sandbox,
                            Some(generation),
                            join_deadline,
                            metric_identity,
                            &intent.charge,
                            &live,
                            &pod_materialization_entered,
                            wake_activity,
                        )
                        .await;
                }
            }
        } else {
            tokio::time::timeout(wait_budget, wait)
                .await
                .unwrap_or_else(|_| Err(on_wait_elapsed(&mut wait_budget_elapsed)))
        };
        drop(fence_renewal);
        if memory_drop_owned_by_task.load(Ordering::Acquire)
            && let Err(err) = result
        {
            if wait_budget_elapsed {
                return Err(self
                    .in_flight_detached_restore_memory_drop(sandbox_id)
                    .await);
            }
            return Err(err);
        }
        let wake_dispatch = if !node_work_may_run.load(Ordering::Acquire) {
            WakeDispatchStatus::NotDispatched
        } else if wake_refused_before_staging.load(Ordering::Acquire) {
            WakeDispatchStatus::RefusedBeforeStaging
        } else {
            WakeDispatchStatus::MayHaveLanded
        };

        if matches!(result, Err(SubstrateError::SuspendInFlight { .. }))
            && !wake_dispatch.was_dispatched()
            && started_recovery_generation.is_some()
            && intent.redrives_started_recovery
        {
            // The exact old Pod stopped after materialization, while its
            // local suspend backup is still publishing. Keep recovery owned
            // and wait for the existing finalizer, not another Wake to that
            // Pod. The restore below reselects under the original deadline.
            // On budget expiry retain the retryable SuspendInFlight result;
            // an ambiguous dispatch must never enter this wait-only path.
            if let Ok(observation) = tokio::time::timeout_at(
                phase_deadline,
                self.wait_for_started_recovery_superseded_by_suspend(sandbox_id),
            )
            .await
            {
                observation?;
            }
        }

        if result.is_err()
            && let Some(generation) = started_recovery_generation
            && intent.redrives_started_recovery
            && let Some(sandbox) = self.suspended_or_restoring_sandbox(sandbox_id).await?
        {
            if let Some((activation_attempt_id, generation)) = activation_assignment.assigned() {
                self.store
                    .abandon_activation_attempt_superseded_by_suspend_best_effort(
                        sandbox_id,
                        generation,
                        activation_attempt_id,
                    )
                    .await;
            }
            return self
                .redrive_started_recovery_with_live(
                    &sandbox,
                    Some(generation),
                    join_deadline,
                    metric_identity,
                    &intent.charge,
                    &live,
                    &pod_materialization_entered,
                    wake_activity,
                )
                .await;
        }

        self.publish_started_recovery_result(
            sandbox_id,
            started_recovery_generation,
            activation_assignment.assigned_id(),
            &result,
        )
        .await;

        let pre_pod_failure = result.is_err()
            && (memory_drop_entered.load(Ordering::Acquire)
                || !pod_step_entered.load(Ordering::Acquire));
        if cleanup_on_failure && pre_pod_failure {
            self.cleanup_pre_pod_restore_failure(
                sandbox_id,
                prepared.restore_claim,
                activation_assignment.assigned(),
                memory_drop_entered.load(Ordering::Acquire),
                wait_budget_elapsed,
                result.as_ref().err(),
                wake_dispatch,
            )
            .await;
        }
        let cleanup_on_failure = cleanup_on_failure && !pre_pod_failure;

        if cleanup_on_failure
            && restore_failure_should_revert_to_suspended(
                prepared.restore_claim,
                result.as_ref().err(),
                wake_dispatch,
            )
            && let Some(restore_claim) = prepared.restore_claim
        {
            self.revert_failed_restore_claim(
                sandbox_id,
                restore_claim,
                activation_assignment.assigned(),
            )
            .await;
        }
        // After the revert: one that retired the execution leaves nothing to
        // give up, and one that kept it (retirement off, or no proven source)
        // still frees the lease for the retry.
        if give_up_after_revert.load(Ordering::Acquire)
            && let Some((attempt_id, generation)) = activation_assignment.assigned()
        {
            self.store
                .give_up_activation_attempt_best_effort(sandbox_id, generation, attempt_id)
                .await;
        }
        if cleanup_on_failure
            && !restore_failure_should_revert_to_suspended(
                prepared.restore_claim,
                result.as_ref().err(),
                wake_dispatch,
            )
            && wake_failure_should_release_restore_lease(result.as_ref().err(), wake_dispatch)
            && let Some(restore_lease_token) = prepared
                .restore_claim
                .and_then(RestoreClaim::restore_lease_token)
            && let Err(update_err) = self
                .store
                .release_user_restore_lease(sandbox_id, restore_lease_token)
                .await
        {
            tracing::warn!(
                sandbox_id = %sandbox_id,
                error = %update_err,
                "failed to release restore lease after Kubernetes wake failure"
            );
        }

        // A taken-over restore sent no Wake, and the cleanup above leaves the
        // winner's row alone (`RestoreInFlight` neither reverts nor releases).
        // Its caller waits for the winner as any follower would, inside the
        // same readiness budget, rather than answering retryably at once.
        if result.is_err() && restore_taken_over.load(Ordering::Acquire) {
            return self.join_restore_takeover(sandbox_id, join_deadline).await;
        }
        if let Ok((_, Some((activation_attempt_id, generation)))) = &result {
            if target_state == SandboxLifecycle::Stopped {
                // A stopped materialization is finished once the node has
                // confirmed it: nothing was activated, so no completion receipt
                // will ever release the attempt. Nor can
                // `release_activation_attempt_best_effort`: it requires the
                // row's lifecycle to equal the attempt's target, and the drain
                // has yet to move it out of `restoring`. Left in place, the
                // attempt would refuse the owner's next `start` until its lease
                // expires.
                self.store
                    .release_finished_activation_attempt_best_effort(
                        sandbox_id,
                        *generation,
                        *activation_attempt_id,
                    )
                    .await;
            } else {
                self.store
                    .release_activation_attempt_best_effort(
                        sandbox_id,
                        *generation,
                        *activation_attempt_id,
                    )
                    .await;
            }
        }
        // The owner of a user restore commits `restoring -> started` itself,
        // under its own lease, before handing out the binding: a user request
        // never dials a `restoring` pod (see `join_restore_before_dial`), and
        // on the access path no lifecycle-controller completion follows. A
        // lost or failed CAS leaves the row to the controller's completion or
        // the node's published state, which those requests then wait for.
        if result.is_ok()
            && target_state == SandboxLifecycle::Started
            && intent.owner_commits_started
            && let Some(restore_lease_token) = prepared
                .restore_claim
                .and_then(RestoreClaim::restore_lease_token)
        {
            match self
                .store
                .complete_owned_user_restore(sandbox_id, restore_lease_token)
                .await
            {
                // Reported here, in the restore's detached task, so a caller
                // that hung up can't drop it; the node's published state
                // finds the row `started` and reports nothing. The lifecycle
                // controller's actions report their own completion too, as
                // for `WakeCompleted`.
                Ok(true) => SandboxEvent::new(
                    sandbox_id,
                    SandboxEventType::RestoreCompleted,
                    SandboxEventSource::Substrate,
                )
                .emit_with(
                    SandboxEventDetails::default()
                        .reason("restore_owner_completed")
                        .with_from_state("restoring")
                        .with_to_state("started"),
                ),
                Ok(false) => {}
                Err(error) => tracing::warn!(
                    sandbox_id = %sandbox_id,
                    %error,
                    "failed to commit started after an owned restore"
                ),
            }
        }
        result.map(|(binding, _)| ExecutionActivation::owned(binding))
    }
}

pub(super) fn started_recovery_completion_for_result<T>(
    result: &Result<T, SubstrateError>,
) -> Option<StartedRecoveryCompletion> {
    match result {
        Ok(_) => Some(StartedRecoveryCompletion::Succeeded),
        Err(
            SubstrateError::Timeout { .. }
            | SubstrateError::KubeApiUnavailable { .. }
            | SubstrateError::RestoreInFlight { .. }
            | SubstrateError::RestoreSourcePending { .. }
            | SubstrateError::SuspendInFlight { .. }
            | SubstrateError::ActivationInFlight { .. },
        ) => None,
        // `RestoreUploadSettling` is retryable for the client but still
        // completes the attempt as failed, like the 412 it replaces:
        // nothing reaps an abandoned `recovering` execution, and the
        // next wake re-claims a failed one.
        Err(_) => Some(StartedRecoveryCompletion::Failed),
    }
}

/// Whether a failed wake/restore is clean enough to be eligible for reverting
/// the optimistically-set `restoring` row back to `suspended`.
///
/// - Clean failure (`Conflict`, `Unavailable`, `Failed`, …) with
///   `NotDispatched` -> `true`: the restore definitively didn't take, so the
///   durable `suspended` state is accurate and a retry re-drives from scratch.
/// - `MayHaveLanded` -> `false` regardless of error variant: an acknowledged
///   Wake can be followed by route-publication, binding, or readiness failure.
///   Preserve `restoring` so its retry/sweeper owner converges the live runtime.
/// - `Timeout` -> `false`: the wake RPC may already have landed and the
///   pod/VM is live. `suspended` is swept by neither the orphaned-sandbox
///   reconciler nor the transient-lifecycle sweeper, so reverting would orphan
///   the live pod if the client never retries. Leaving the row `restoring`
///   keeps it accurate — the node converges and a client retry reaches it,
///   while a genuinely stuck `restoring` row is bounded by the
///   transient-lifecycle sweeper (non-evacuation) or node-drain's restore
///   re-drive (evacuation), both of which tear the pod down. Mirrors the
///   create path's preserve-don't-roll-back behavior.
/// - `KubeApiUnavailable` -> `false`: transient Kubernetes API brownout or
///   bounded pod `GET` timeout before `Wake` is dispatched (such as the
///   restore-annotation pod `GET` or a redrive over an already-created restore
///   pod). Reverting to `suspended` could orphan an existing restore pod while
///   returning a retryable 503; keeping `restoring` while expiring the owned
///   restore lease lets the next retry immediately re-claim and converge.
/// - `LockContention` -> `false`, for the same reason as `Timeout` and this is
///   the subtle one. The statements that can raise it on this path run *after*
///   `wake_sandbox` returned success — `active_execution_status` and the
///   activation-fence reads — so the pod/VM is already live. Reverting to
///   `suspended` would orphan it, and because the answer is a retryable 503 the
///   client is being invited to start a second restore against the same
///   sandbox. Leaving the row `restoring` keeps it accurate and inside the
///   sweeper's reach, and makes the retry converge instead of duplicate.
///
///   Note this list is an *exclusion* list: a variant absent from it reverts.
///   Before contention was classified it arrived as `Failed` and reverted, so
///   the divergence predates the classification — but the 503 is what turns a
///   silent orphan into an invited retry.
/// - Success (`None`) -> `false`.
pub(super) fn wake_failure_should_revert_to_suspended(
    err: Option<&SubstrateError>,
    dispatch: WakeDispatchStatus,
) -> bool {
    wake_failure_should_release_restore_lease(err, dispatch)
        && !matches!(err, Some(SubstrateError::KubeApiUnavailable { .. }))
}

/// Whether a failed wake/restore that stays `restoring` should expire its owned
/// `restore_lease_token` so the next retry can re-claim immediately.
///
/// Separates lease release from `restoring -> suspended` rollback:
/// `KubeApiUnavailable` before `Wake` is dispatched (`NotDispatched`, such as
/// the restore-annotation pod `GET`) keeps the row `restoring` without
/// stranding subsequent retries behind an exited attempt's lease TTL after
/// Kubernetes recovers. When `Wake` may have been dispatched (`MayHaveLanded`),
/// ownership stays held.
pub(super) fn wake_failure_should_release_restore_lease(
    err: Option<&SubstrateError>,
    dispatch: WakeDispatchStatus,
) -> bool {
    dispatch.operation_release_is_safe()
        && matches!(err, Some(e) if !matches!(
            e,
            SubstrateError::Timeout { .. }
                | SubstrateError::RestoreInFlight { .. }
                | SubstrateError::RestoreSourcePending { .. }
                | SubstrateError::RestoreUploadSettling { .. }
                | SubstrateError::SuspendInFlight { .. }
                | SubstrateError::ActivationInFlight { .. }
                | SubstrateError::LockContention { .. }
        ))
}

fn joinable_in_flight_claim(err: &SubstrateError) -> Option<(Option<Duration>, bool)> {
    match err {
        SubstrateError::RestoreInFlight {
            lease_remaining, ..
        } => Some((*lease_remaining, false)),
        _ if super::store::is_memory_drop_in_progress(err) => Some((None, true)),
        _ => None,
    }
}

/// Root rollback invariant for failed restores: only a fresh
/// `suspended -> restoring` claim may return to `suspended`, and only on a
/// clean failure.
pub(super) fn restore_failure_should_revert_to_suspended(
    claim: Option<RestoreClaim>,
    err: Option<&SubstrateError>,
    dispatch: WakeDispatchStatus,
) -> bool {
    matches!(claim, Some(RestoreClaim::FreshFromSuspended { .. }))
        && wake_failure_should_revert_to_suspended(err, dispatch)
}

/// Releases an entry-held [`LiveHandoff`] immediately (`no_pod_yet`) if the
/// restore or wake attempt exits or cancels before handing `live` to a
/// detached pod-materializing leader or joining a completed restore.
struct UnstartedLiveHandoffGuard {
    charge: RecoveryCharge,
    disarmed: bool,
}

impl UnstartedLiveHandoffGuard {
    fn new(charge: &RecoveryCharge) -> Self {
        Self {
            charge: charge.clone(),
            disarmed: false,
        }
    }

    fn replace_charge(&mut self, charge: &RecoveryCharge) {
        self.charge = charge.clone();
    }

    fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for UnstartedLiveHandoffGuard {
    fn drop(&mut self) {
        if !self.disarmed
            && let Some(mut live) = self.charge.take_live()
        {
            live.no_pod_yet();
        }
    }
}

#[cfg(test)]
mod tests;
