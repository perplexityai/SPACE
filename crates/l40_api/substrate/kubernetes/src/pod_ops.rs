use pplx_space_accounts::ClientId;
use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_substrate::{KeyResolution, RecoveryCharge};

use super::support::*;
use super::*;
use crate::store::{
    ActiveExecutionState, ActiveExecutionStatusRow, FailedRecoveryPodAbsenceOutcome,
    PlacementRetryDisposition, PodNodePlacement, PodTeardownOwner, PodTrackingCleanup,
    SandboxExecutionClaim, StartedRecoveryReplacement, StartedRecoveryRestoreContext,
    StartedRecoveryRestoreSource, stopped_evacuation_pending,
};
use pplx_space_accounts::SandboxOwner;
use pplx_space_events::{
    SandboxEvent, SandboxEventBoolField, SandboxEventDetails, SandboxEventSource, SandboxEventType,
    SandboxRestoreProvenance,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::NodeRole as SpaceNodeRole;
use pplx_space_policy_authority::PolicyAuthority;
use pplx_space_sandbox_model::{
    ExecutionGeneration, SandboxActivationAttemptId, SandboxLifecycle, SandboxTransitionTargetState,
};
use pplx_space_sandbox_pod::{
    EvacuationPlacement, NodeGroupPlacement, PodEnvironment, PodToleration,
};
use pplx_space_substrate_placement::node_group_placement::{
    PlacementSubject, ResolvePath as NodeGroupResolvePath, ResolvedPlacement, RestoreSourceNode,
    check_local_restore_source,
};
use rand::RngExt;

mod create_request;
pub(super) use create_request::pinned_node_lacks_environment;
mod delete;
mod ensure_pod;
pub(super) use ensure_pod::pod_runs_node_work_on_create;
mod read;
mod redrive;
mod restore;
mod started_recovery;
mod wake;
mod worker_clients;
use delete::delete_sandbox_pod_with_throttle_retry;
pub(super) use delete::retry_kube_throttling;
#[cfg(test)]
use delete::{K8S_THROTTLE_RETRY_ATTEMPTS, lingering_sandbox_pod_names};
#[cfg(test)]
use ensure_pod::restore_placement_sample;
#[cfg(test)]
use ensure_pod::runtime_upgrade_stale_reason;
pub(super) use read::{
    LiveExecutionSnapshot, NodeLookupCoalescer, PodGetFailure, PooledClaimPodObservation,
    ReadinessFallback, ReadinessPersistedState, ResolutionGetKind,
};
#[cfg(test)]
pub(crate) use read::{
    pooled_claim_pod_cache_is_authoritative, pooled_claim_pod_reflector_lagging,
};
#[cfg(test)]
use read::{
    succeeded_pod_publication_grace_remaining, terminal_cleanup_phase_after_uncached_check,
};
pub(super) use redrive::RedriveOutcome;
#[cfg(test)]
use redrive::{PreconditionReread, classify_precondition_reread};
pub(super) use restore::ExecutionHydrationOutcome;
pub(super) use restore::pod_matches_execution_generation;
#[cfg(test)]
use restore::restored_pod_routability;
pub(super) use started_recovery::LocalSourceNodeRefusal;
use started_recovery::started_recovery_replacement_event_details;
pub(super) use wake::{ActivationWakeFailure, WakeDispatchStatus};

pub(super) fn is_kube_api_throttling_error(err: &KubeError) -> bool {
    matches!(err, kube::Error::Api(resp) if resp.code == 429)
}

pub(super) fn is_transient_kube_read_error(err: &KubeError) -> bool {
    match err {
        kube::Error::Api(response) => {
            response.code == 408 || response.code == 429 || response.code >= 500
        }
        kube::Error::HyperError(_) | kube::Error::Service(_) => true,
        // Serialization, request construction, configuration, and auth errors
        // are not made healthy by polling the same selected Pod.
        _ => false,
    }
}

pub(super) fn kube_error_for_substrate(operation: &str, err: KubeError) -> SubstrateError {
    // This helper does not retry by itself. Selection loops consume the
    // retryable timeout shape at their slow cadence and existing one-shot
    // callers return it to their retry owner, avoiding a tight retry loop
    // against an already-overloaded apiserver.
    if is_transient_kube_read_error(&err) {
        return SubstrateError::Timeout {
            message: if is_kube_api_throttling_error(&err) {
                format!("{operation}: Kubernetes API throttling: {err}")
            } else {
                format!("{operation}: transient Kubernetes API failure: {err}")
            },
            phase: None,
        };
    }
    SubstrateError::Failed {
        message: format!("{operation}: {err}"),
    }
}

/// Context describing how a sandbox pod should be built. Parsed by the
/// substrate entry point (start vs user-restore vs cluster-controller
/// evacuation) and consumed by [`KubernetesSubstrate::sandbox_pod_request`].
pub(super) enum PodCreateContext<'a> {
    /// First start of a sandbox; no source-node affinity, no extra tolerations.
    OnDemand,
    /// Restart/restore from existing sandbox state.
    Restore(RestoreContext<'a>),
}

pub(super) enum RestoreContext<'a> {
    /// User-initiated restore. Carries restore intent to the pod even when a
    /// durable snapshot lets scheduler choose any eligible node.
    UserRestore {
        suspend_restore_storage_uri: Option<&'a str>,
        suspend_restore_source_node: Option<&'a str>,
        direct_node_name: Option<&'a str>,
        preferred_node_name: Option<&'a str>,
        /// Target environment for an ordinary cold-boot restore
        /// (`RuntimePlan::ColdBootRestore`); `None` for normal restores.
        cold_boot_target_environment: Option<pplx_space_execution_spec::EnvironmentReference>,
        /// The runtime upgrade the pod boots the sandbox through; only a
        /// user restore's pod, a start's or a resume's, carries one. See
        /// [`super::pod_runtime_upgrade`].
        runtime_upgrade: Option<&'a super::pod_runtime_upgrade::PodUpgrade>,
    },
    /// Cluster-controller-initiated evacuation. Drops the source-node pin so
    /// kube-scheduler can place the pod on the new cohort. `extra_tolerations`
    /// and `extra_required_affinity` are derived together upstream from
    /// the cluster-controller's target-cohort placement: both empty/None
    /// for a steady-state evacuation (no rollout), both populated for a
    /// two-MNG blue/green rollout.
    Evacuation {
        suspend_restore_storage_uri: Option<&'a str>,
        extra_tolerations: &'a [PodToleration],
        extra_required_affinity: Option<(&'a str, &'a str)>,
        stopped_materialization: Option<StoppedMaterialization<'a>>,
    },
}

/// Per-build inputs that are resolved or serialized by the caller and handed
/// to [`KubernetesSubstrate::sandbox_pod_request`] together. Grouped because
/// each one has to be materialized before the (synchronous) build — two JSON
/// encodings and a database read — and because passing them individually puts
/// the builder over clippy's argument ceiling.
pub(super) struct SandboxPodRequestInputs<'a> {
    pub(super) sandbox_owner: &'a SandboxOwner,
    pub(super) auto_lifecycle_json: &'a str,
    pub(super) network_policy_json: &'a str,
    /// `None` renders no node-group constraints: the gate is off, or the
    /// cluster has no generic node group.
    pub(super) node_group_placement: Option<&'a NodeGroupPlacement>,
    /// The environment the pod records, and requires while the gate is on
    /// ([`KubernetesSubstrate::resolve_pod_environment`]): `None` for unbound
    /// work, and while the environment placement gate is off.
    pub(super) environment: Option<PodEnvironment>,
    /// Rendered as the `space.pplx.net/client-id` label when `Some`.
    pub(super) client_id: Option<&'a ClientId>,
}

/// The client id a pod built for `sandbox` is labeled with: the activation's
/// resolved id, or the sandbox's record when no activation resolved one (a
/// reconciler's rebuild). See [`KeyResolution::pod_label`].
pub(super) fn pod_client_id(
    activation_attempt: Option<&ActivationAttemptAssignment>,
    sandbox: &Sandbox,
) -> Option<ClientId> {
    activation_attempt
        .map_or(&KeyResolution::Unresolved, |assignment| &assignment.key)
        .pod_label(sandbox.activating_client_id.as_ref())
}

impl<'a> PodCreateContext<'a> {
    /// This context with `upgrade` rendered on a user restore's pod. Any
    /// other pod would boot the environment the upgrade moves off, so it
    /// carries none; the caller's wait for the upgrade then refuses a pod
    /// that doesn't carry its operation.
    pub(super) fn upgrading_runtime(
        mut self,
        upgrade: Option<&'a super::pod_runtime_upgrade::PodUpgrade>,
    ) -> Self {
        if let Self::Restore(RestoreContext::UserRestore {
            runtime_upgrade, ..
        }) = &mut self
        {
            *runtime_upgrade = upgrade;
        }
        self
    }

    pub(super) fn with_cold_boot_target_environment(
        mut self,
        target: Option<pplx_space_execution_spec::EnvironmentReference>,
    ) -> Self {
        if let Self::Restore(RestoreContext::UserRestore {
            cold_boot_target_environment,
            ..
        }) = &mut self
        {
            *cold_boot_target_environment = target;
        }
        self
    }

    /// Which pod-build path this is, for the placement resolver's metrics.
    /// `OnDemand` here is the reconcile-side *materialization* of an on-demand
    /// sandbox, not a user create — the user create resolves in the adapter
    /// with a request in hand, and the two failure surfaces are different
    /// enough (a 409 to a caller vs. a retried reconcile) to keep apart.
    fn node_group_resolve_path(&self) -> NodeGroupResolvePath {
        match self {
            Self::OnDemand => NodeGroupResolvePath::Materialize,
            Self::Restore(RestoreContext::UserRestore { .. }) => NodeGroupResolvePath::Restore,
            Self::Restore(RestoreContext::Evacuation { .. }) => NodeGroupResolvePath::Evacuation,
        }
    }

    /// The node this build will pre-bind via `spec.nodeName`, bypassing
    /// kube-scheduler. Only the local-only restore shape sets one.
    fn direct_node_name(&self) -> Option<&str> {
        match self {
            Self::OnDemand | Self::Restore(RestoreContext::Evacuation { .. }) => None,
            Self::Restore(RestoreContext::UserRestore {
                direct_node_name, ..
            }) => *direct_node_name,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StartedRecoveryOwnership {
    CreatedExecution { generation: i64 },
    ExistingExecution { generation: i64 },
}

impl StartedRecoveryOwnership {
    pub(super) const fn generation(self) -> i64 {
        match self {
            Self::CreatedExecution { generation } | Self::ExistingExecution { generation } => {
                generation
            }
        }
    }

    const fn created_execution(self) -> bool {
        matches!(self, Self::CreatedExecution { .. })
    }
}

/// Carries a proposed activation attempt into materialization and publishes
/// the database-assigned canonical ID back to the caller.
///
/// This is intentionally a shared handle rather than a value snapshot:
/// clones share the same `assigned_id` cell. `record_assigned` may run on a
/// clone inside the materialization path, and the originating caller must
/// observe that exact ID for subsequent error, timeout, and redrive fencing.
#[derive(Clone, Debug)]
pub(super) struct ActivationAttemptAssignment {
    requested_id: SandboxActivationAttemptId,
    target_state: SandboxTransitionTargetState,
    /// The client id this activation's new pods are labeled with.
    key: KeyResolution,
    retrying_generation: Option<i64>,
    assigned: std::sync::Arc<std::sync::Mutex<Option<AssignedExecution>>>,
}

/// Whether a pod carrying a materialization's runtime upgrade may exist, as
/// [`KubernetesSubstrate::ensure_pod_exists`] reports it with its error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UpgradePod {
    /// The materialization renders no upgrade, or it proved that no pod of
    /// its own carries the upgrade: it ended before taking the execution
    /// claim, or its create was refused or confirmed absent.
    Absent,
    /// A pod carrying the upgrade may exist, and its shim may be running it
    /// whatever error the materialization ends with. The caller treats the
    /// error as node work that may still run, not a clean failure.
    MayRun,
}

/// A failed [`KubernetesSubstrate::ensure_pod_exists`]: the error, and
/// whether a pod carrying the materialization's runtime upgrade may run.
#[derive(Debug)]
pub(super) struct MaterializeError {
    pub(super) error: SubstrateError,
    pub(super) upgrade_pod: UpgradePod,
}

impl MaterializeError {
    pub(super) fn into_error(self) -> SubstrateError {
        self.error
    }
}

/// The execution an [`ActivationAttemptAssignment`] was assigned on.
#[derive(Clone, Debug)]
struct AssignedExecution {
    attempt_id: SandboxActivationAttemptId,
    generation: i64,
    pod_name: String,
}

impl ActivationAttemptAssignment {
    pub(super) fn new(
        requested_id: SandboxActivationAttemptId,
        target_state: SandboxTransitionTargetState,
        key: KeyResolution,
    ) -> Self {
        Self {
            requested_id,
            target_state,
            key,
            retrying_generation: None,
            assigned: std::sync::Arc::new(std::sync::Mutex::new(None)),
        }
    }

    pub(super) fn retrying_generation(mut self, generation: Option<i64>) -> Self {
        self.retrying_generation = generation;
        self
    }

    pub(super) const fn expected_generation(&self) -> Option<i64> {
        self.retrying_generation
    }

    fn request(&self) -> (SandboxActivationAttemptId, SandboxTransitionTargetState) {
        (self.assigned_or_requested(), self.target_state)
    }

    fn record_assigned(
        &self,
        assigned_id: SandboxActivationAttemptId,
        generation: i64,
        pod_name: &str,
    ) {
        *self.assigned_execution() = Some(AssignedExecution {
            attempt_id: assigned_id,
            generation,
            pod_name: pod_name.to_string(),
        });
    }

    fn assigned_execution(&self) -> std::sync::MutexGuard<'_, Option<AssignedExecution>> {
        self.assigned
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn assigned_id(&self) -> Option<SandboxActivationAttemptId> {
        self.assigned_execution()
            .as_ref()
            .map(|assigned| assigned.attempt_id)
    }

    pub(super) fn assigned(&self) -> Option<(SandboxActivationAttemptId, i64)> {
        self.assigned_execution()
            .as_ref()
            .map(|assigned| (assigned.attempt_id, assigned.generation))
    }

    /// The pod name of the execution the attempt was last assigned on.
    pub(super) fn assigned_pod_name(&self) -> Option<String> {
        self.assigned_execution()
            .as_ref()
            .map(|assigned| assigned.pod_name.clone())
    }

    pub(super) fn assigned_or_requested(&self) -> SandboxActivationAttemptId {
        self.assigned_id().unwrap_or(self.requested_id)
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct PodMaterializationOwnership {
    /// Started-sandbox recovery claim, when that reconciler rather than a
    /// lifecycle request owns materialization.
    started_recovery: Option<StartedRecoveryOwnership>,
    /// User restore/wake lease. A lapsed leader must not retire a successor's
    /// execution while cleaning up a dropped cross-node re-drive.
    restore_lease_token: Option<Uuid>,
    /// Per-attempt fence because an activation retry may reuse an execution
    /// generation.
    activation_attempt: Option<ActivationAttemptAssignment>,
    /// The pinned disk artifact a drain's stopped re-placement materializes,
    /// read with the storage URI handed alongside it so the two can't name
    /// different artifacts. `None` for every other materialization.
    stopped_materialization_artifact_id: Option<LocalArtifactId>,
    /// The activation's charge, for the live cap's `Check` point: a pod about
    /// to be created is checked when its cap policy says so. `None` checks
    /// nothing.
    charge: Option<RecoveryCharge>,
    /// The runtime upgrade a user restore's pod boots the sandbox through,
    /// when it creates one; see [`super::pod_runtime_upgrade`]. A `stopped`
    /// target's upgrade is recorded on every execution claimed for it, in the
    /// claim's transaction and before any pod, so a retry repeats it
    /// (`adapter/stopped_runtime_upgrade.rs`); that needs an activation
    /// attempt.
    runtime_upgrade: Option<super::pod_runtime_upgrade::PodUpgrade>,
    /// Target environment for an ordinary cold-boot restore
    /// (`RuntimePlan::ColdBootRestore`); `None` for normal restores.
    cold_boot_target_environment: Option<pplx_space_execution_spec::EnvironmentReference>,
    /// `runtime_upgrade` is the one a kept pod carries, not one this
    /// activation decided: a resume taking over a restore whose own decision
    /// refused goes on only to settle that pod. Such an upgrade never makes
    /// its own pod stale, is never re-driven, and is never rendered on a new
    /// pod, since the node takes a new pod as a new attempt and the decision
    /// that would authorize one refused.
    runtime_upgrade_kept: bool,
    /// Marked once `ensure_pod_exists` observes an existing active claim or
    /// pod, reaches pod `POST`, or completes pod materialization.
    pod_materialization_entered: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Marked when `ensure_pod_exists` creates, retains, or adopts a pod whose
    /// shim runs node work on create without waiting for Wake (runtime upgrade
    /// or cold-boot restore), on both success and failure paths.
    node_work_may_run: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl PodMaterializationOwnership {
    pub(super) fn new(
        started_recovery: Option<StartedRecoveryOwnership>,
        restore_lease_token: Option<Uuid>,
        activation_attempt: Option<ActivationAttemptAssignment>,
    ) -> Self {
        Self {
            started_recovery,
            restore_lease_token,
            activation_attempt,
            stopped_materialization_artifact_id: None,
            charge: None,
            runtime_upgrade: None,
            cold_boot_target_environment: None,
            runtime_upgrade_kept: false,
            pod_materialization_entered: None,
            node_work_may_run: None,
        }
    }

    /// Make a pod this creates boot the sandbox through `upgrade`.
    pub(super) fn upgrading_runtime(
        mut self,
        upgrade: Option<super::pod_runtime_upgrade::PodUpgrade>,
    ) -> Self {
        self.runtime_upgrade = upgrade;
        self
    }

    /// Make a user-restore pod this creates cold-boot its checkpoint disk under
    /// `target` without loading VM memory or invoking `UpgradeRuntime`.
    pub(super) fn with_cold_boot_target_environment(
        mut self,
        target: Option<pplx_space_execution_spec::EnvironmentReference>,
    ) -> Self {
        self.cold_boot_target_environment = target;
        self
    }

    /// Mark the runtime upgrade as a kept pod's rather than a decided one;
    /// see the field.
    pub(super) fn keeping_runtime_upgrade(mut self, kept: bool) -> Self {
        self.runtime_upgrade_kept = kept;
        self
    }

    /// Make the pod this materializes a stopped re-placement pod for
    /// `artifact_id`; see [`EvacuationContext::stopped_materialization`].
    pub(super) fn materializing_stopped(mut self, artifact_id: Option<LocalArtifactId>) -> Self {
        self.stopped_materialization_artifact_id = artifact_id;
        self
    }

    /// Check the live cap with `charge` where a pod is about to be created.
    pub(super) fn with_charge(mut self, charge: &RecoveryCharge) -> Self {
        self.charge = Some(charge.clone());
        self
    }

    /// Record when materialization observes an existing claim/pod or reaches pod creation.
    pub(super) fn with_pod_materialization_entered(
        mut self,
        entered: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        self.pod_materialization_entered = Some(entered);
        self
    }

    /// Record when materialization creates, retains, or adopts a pod whose shim
    /// runs node work on create (runtime upgrade or cold-boot restore).
    pub(super) fn with_node_work_may_run(
        mut self,
        flag: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        self.node_work_may_run = Some(flag);
        self
    }
}

#[cfg(test)]
mod tests;

/// Decide how a pod should be built, and — for a restore — how it should be
/// placed.
///
/// The placement shape is a function of the `(source_node_name,
/// suspend_restore_storage_uri)` pair. All three combinations are meaningful:
///
/// * node only -> `direct_node_name`, i.e. `spec.nodeName`. The pod is
///   pre-bound, bypassing kube-scheduler; kubelet admission is terminal and
///   there is no cross-node re-drive.
/// * URI only -> no source pin; kube-scheduler places the pod anywhere
///   eligible and the node pulls the artifact from S3.
/// * both -> the source node stops being a hard binding and the URI becomes
///   the fallback whichever node the pod lands on restores from. What the
///   source node renders as then depends on `restore_source_node_hard_pin`:
///   off (the default) it is the weight-100 preferred term, so the scheduler
///   may place elsewhere; on, it is a required `matchFields` shortlist — and
///   with a shortlist of one (a cold node cache) that degrades to a *bare
///   required pin with no preference*, which can still leave the pod
///   Unschedulable if the source node is gone. The in-request watch re-drives
///   that case cross-node.
///
/// So a caller that can resolve both should pass both: the pair is what
/// selects the third shape, and suppressing either one collapses it to a
/// strictly worse placement. `SandboxPodRequest::Restore`'s field docs in
/// `pplx_space_sandbox_pod` carry the rendering details.
pub(super) fn parse_pod_create_context<'a>(
    sandbox_id: SandboxId,
    generation: i64,
    lifecycle: &str,
    prior_state_exists: bool,
    evacuation: Option<EvacuationContext<'a>>,
    source_node_name: Option<&'a str>,
    suspend_restore_storage_uri: Option<&'a str>,
) -> Result<PodCreateContext<'a>, SubstrateError> {
    let lifecycle_state = normalize_lifecycle(lifecycle);

    if let Some(EvacuationContext {
        extra_tolerations,
        extra_required_affinity,
        stopped_materialization,
    }) = evacuation
    {
        return Ok(PodCreateContext::Restore(RestoreContext::Evacuation {
            suspend_restore_storage_uri,
            extra_tolerations,
            extra_required_affinity,
            stopped_materialization,
        }));
    }

    if source_node_name.is_some()
        || suspend_restore_storage_uri.is_some()
        || matches!(lifecycle_state.as_str(), "suspended" | "restoring")
    {
        if source_node_name.is_none() && suspend_restore_storage_uri.is_none() {
            return Err(SubstrateError::Timeout {
                message:
                    "cannot restore sandbox before source node or remote snapshot is available"
                        .to_string(),
                phase: None,
            });
        }
        return Ok(PodCreateContext::Restore(RestoreContext::UserRestore {
            suspend_restore_storage_uri,
            suspend_restore_source_node: source_node_name,
            direct_node_name: suspend_restore_storage_uri
                .is_none()
                .then_some(source_node_name)
                .flatten(),
            preferred_node_name: suspend_restore_storage_uri
                .is_some()
                .then_some(source_node_name)
                .flatten(),
            cold_boot_target_environment: None,
            runtime_upgrade: None,
        }));
    }

    if generation <= 1 || !prior_state_exists {
        return Ok(PodCreateContext::OnDemand);
    }

    Err(SubstrateError::RestoreContextUnavailable {
        message: format!(
            "refusing fresh Kubernetes pod for sandbox {sandbox_id} generation {generation} \
             without restore context while lifecycle is {lifecycle}; recovery requires \
             intervention or new verified restore state"
        ),
    })
}

/// Borrowed view of an in-flight evacuation, materialized once by
/// [`KubernetesSubstrate::ensure_pod_exists`] so the toleration and the
/// required affinity reference upstream-owned storage (no per-call clones
/// into `SandboxPodRequest::Restore`'s borrowed slots).
#[derive(Clone, Copy)]
pub(super) struct EvacuationContext<'a> {
    pub extra_tolerations: &'a [PodToleration],
    pub extra_required_affinity: Option<(&'a str, &'a str)>,
    /// A stopped re-placement's pinned disk artifact and the workers it must
    /// avoid; `None` for a suspended evacuation's restore.
    pub stopped_materialization: Option<StoppedMaterialization<'a>>,
}

/// Identity of a pod that proves the active execution routable: the values to
/// hydrate onto the execution row.
struct RoutablePodIdentity {
    pod_uid: String,
    pod_ip: String,
    node_name: String,
}

struct StartedRecoveryPodReplacement<'a> {
    reason: String,
    restore_context: Option<StartedRecoveryRestoreContext>,
    explicit_source_node: Option<&'a str>,
    explicit_storage_uri: Option<&'a str>,
    activation_assignment: Option<&'a ActivationAttemptAssignment>,
}
