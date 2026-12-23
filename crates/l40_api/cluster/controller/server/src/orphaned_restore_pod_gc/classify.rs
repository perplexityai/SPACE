//! Pure classification vocabulary: the reflector-object → [`RestorePodSnapshot`]
//! extraction and the disposition that decides, from a restore pod plus its
//! owning sandbox row, whether the pod is an orphan to reap. No kube client and
//! no async — everything here is a pure function, so the matrix is trivially
//! unit-testable.
//!
//! There is no age here. How long a pod has been an orphan is measured by the
//! reconciler's in-memory observation clock (keyed on pod UID), not a pod
//! timestamp — see the reconciler's `first_seen_orphan` doc.

use jiff::Timestamp;
use pplx_space_control_plane::controllers::substrate::kubernetes::{SandboxPodKey, SandboxPodView};
use pplx_space_k8s_ids::PodUid;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_pod::SANDBOX_POOL_ROLE_WARM;
use pplx_space_sandbox_portability::execution_supersession::{
    ExecutionSupersessionRow, execution_generation_superseded,
};
use uuid::Uuid;

/// Flattened, time-library-agnostic view of the parts of a `Pod` the reaper
/// reasons about. Extracted once from the reflector object so the classifier
/// and tests never touch `k8s_openapi` types directly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestorePodSnapshot {
    pub pod_name: String,
    /// Parsed into the shared [`PodUid`] newtype at this boundary. `None` when
    /// the pod object carries no (or an empty) `metadata.uid`; such a pod is
    /// never acted on (no UID to anchor the observation clock or the delete
    /// precondition — real pods always carry one).
    pub pod_uid: Option<PodUid>,
    /// `metadata.resourceVersion` — used as a delete precondition so a
    /// concurrent status update (e.g. the pod binding to a node after the
    /// verify GET) fails the delete with a benign conflict rather than racing.
    pub resource_version: Option<String>,
    /// Parsed into the shared [`SandboxId`] newtype at this boundary.
    pub sandbox_id: Option<SandboxId>,
    /// The pod's execution generation (`space.pplx.net/execution-generation`):
    /// the supersession-fence input, also recorded on the emitted event/log.
    pub generation: Option<i64>,
    /// `spec.nodeName` if the pod has been bound. `None` while still
    /// `Unschedulable` (inert — the pre-bind orphan the reaper closes before it
    /// can start a VM).
    pub node_name: Option<String>,
    /// `metadata.deletionTimestamp` is set — the pod is already terminating.
    pub terminating: bool,
    /// The pod carries a restore annotation (see
    /// [`SandboxPodView::has_restore_annotation`]). Re-checked on the fresh
    /// read so a pod whose annotations changed isn't deleted.
    pub is_restore: bool,
    /// The pod's phase is `Succeeded` or `Failed`: every container has exited,
    /// so no VM runs in it. Re-checked on the fresh read.
    pub terminal: bool,
    /// The pod's phase is `Running`.
    pub running: bool,
    /// The pod carries the warm pool's `pool-role=warm` label, which it keeps
    /// after a sandbox claims it. The warm-pool orphan sweep owns such pods, so
    /// one is scanned here only by [`Self::is_suspended_warm_scanned`].
    pub warm_pool: bool,
    /// The pod's teardown suspends its VM and registers the capture, which
    /// would become the sandbox's newest snapshot.
    pub captures_on_teardown: bool,
    /// Whether a restore waits for this pod to go before it makes its own: that
    /// sweep finds a pod only by its identity annotations, not by its labels,
    /// and only with the sandbox ID written in its canonical form.
    pub swept_before_restore: bool,
    /// `metadata.creationTimestamp`. A running pod is scanned only once it is
    /// older than [`ScanScope::running_pods_created_before`]; a pod without one
    /// never is.
    pub created_at: Option<Timestamp>,
}

/// Which pods besides restore pods a tick classifies, from
/// [`super::ReconcilerConfig::scan_scope`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanScope {
    /// Terminal pods outside the warm pool (`terminal_pods`).
    pub terminal_pods: bool,
    /// Running warm-pool pods at their first generation
    /// (`suspended_warm_pods`).
    pub suspended_warm_pods: bool,
    /// With `running_pods` on, running and pending pods outside the warm pool
    /// created before this instant: `running_pod_min_age` before the tick.
    pub running_pods_created_before: Option<Timestamp>,
}

impl RestorePodSnapshot {
    pub(crate) fn from_pod(pod: &SandboxPodView) -> Self {
        // The shared pod builder stamps the sandbox id into both the annotation
        // and a same-keyed label; read the annotation first and fall back to
        // the label (same convention as the stuck-ContainerCreating GC).
        let sandbox_id = pod
            .annotation_or_label(SandboxPodKey::SandboxId)
            .and_then(|raw| Uuid::parse_str(raw).ok())
            .map(SandboxId::from_uuid);
        // Execution generations start at 1. A zero or negative value is
        // malformed and would compare as strictly older than any active
        // execution, so it leaves the pod ineligible, like a missing one.
        let generation = pod
            .annotation_or_label(SandboxPodKey::ExecutionGeneration)
            .and_then(|raw| raw.parse::<i64>().ok())
            .filter(|generation| *generation > 0);
        let node_name = pod
            .node_name()
            .filter(|name| !name.is_empty())
            .map(str::to_owned);
        Self {
            pod_name: pod.name().to_owned(),
            pod_uid: pod.uid().and_then(|uid| uid.parse().ok()),
            resource_version: pod.resource_version().map(str::to_owned),
            sandbox_id,
            generation,
            node_name,
            terminating: pod.is_deleting(),
            is_restore: pod.has_restore_annotation(),
            terminal: pod.is_terminal(),
            running: pod.phase() == Some("Running"),
            warm_pool: pod.label(SandboxPodKey::PoolRole) == Some(SANDBOX_POOL_ROLE_WARM),
            captures_on_teardown: pod.annotation(SandboxPodKey::TeardownProtocol).is_some(),
            swept_before_restore: sandbox_id.is_some_and(|id| {
                pod.annotation(SandboxPodKey::SandboxId) == Some(id.to_string().as_str())
            }) && pod
                .annotation(SandboxPodKey::ExecutionGeneration)
                .is_some(),
            created_at: pod.creation_timestamp(),
        }
    }

    /// Whether this loop classifies the pod at all: a restore pod always, a
    /// terminal pod outside the warm pool when `terminal_pods` is on, an old
    /// enough running pod as [`Self::is_running_scanned`] says, and a running
    /// warm pod as [`Self::is_suspended_warm_scanned`] says.
    pub(crate) fn is_scanned(&self, scope: ScanScope) -> bool {
        self.is_restore
            || (scope.terminal_pods && self.is_terminal_scanned())
            || self.is_running_scanned(scope)
            || self.is_suspended_warm_scanned(scope)
    }

    /// A running warm-pool pod, claimed or not, which
    /// [`classify_suspended_warm_pod`] may reap when `suspended_warm_pods` is
    /// on. Only a pod at generation 1 whose teardown takes no capture, as
    /// deleting any other could register one as the sandbox's newest snapshot,
    /// and only one a concurrent restore would wait for.
    pub(crate) fn is_suspended_warm_scanned(&self, scope: ScanScope) -> bool {
        scope.suspended_warm_pods
            && self.warm_pool
            && self.running
            && !self.is_restore
            && !self.captures_on_teardown
            && self.swept_before_restore
            && self.generation == Some(1)
    }

    /// A terminal pod outside the warm pool, which [`classify_terminal_pod`]
    /// may reap when `terminal_pods` is on.
    fn is_terminal_scanned(&self) -> bool {
        self.terminal && !self.warm_pool
    }

    /// A running or pending pod that is neither a restore pod nor in the warm
    /// pool, created before the scope's cutoff, which [`classify_running_pod`]
    /// may reap when `running_pods` is on. Restore pods keep their own
    /// classification, and the warm-pool orphan sweep owns warm pods: an
    /// unclaimed one runs under a reserved sandbox ID that has no row yet.
    pub(crate) fn is_running_scanned(&self, scope: ScanScope) -> bool {
        scope.running_pods_created_before.is_some_and(|cutoff| {
            !self.terminal
                && !self.warm_pool
                && !self.is_restore
                && self
                    .created_at
                    .is_some_and(|created_at| created_at < cutoff)
        })
    }
}

/// The owning `sandboxes` row as the classifier needs it: the lifecycle and
/// the execution rows it reasons about. Produced by the store's batched
/// lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SandboxRestoreState {
    pub lifecycle: RowLifecycle,
    /// The sandbox's active execution, wherever its generation sits, and every
    /// execution at or above the lowest generation among its scanned restore
    /// pods: what `BeginArtifactBackup`'s fence reads for any of those pods.
    pub executions: Vec<ExecutionSupersessionRow>,
}

impl SandboxRestoreState {
    /// `generation` of the sandbox's active execution, or `None` when there is
    /// none. Execution generations are per-sandbox monotonic
    /// (`MAX(generation) + 1`), so a pod strictly below it — or with no active
    /// execution at all — is unadoptable. A pod at or above it is left alone:
    /// it is the current execution, is still materializing, or sits at a
    /// generation a re-drive could resume and adopt.
    pub fn active_generation(&self) -> Option<i64> {
        self.executions
            .iter()
            .find(|execution| execution.active)
            .map(|execution| execution.generation)
    }
}

/// The owning row's lifecycle as far as this loop can vouch for it.
///
/// `sandboxes.lifecycle` can hold values `SandboxLifecycle` has no variant for
/// (the `deleted` tombstone, or stray text in the CHECK-less column), and
/// `managed_by` can name a
/// substrate other than Kubernetes. Decoding either straight into the enum — or
/// filtering such rows out of the query — is wrong for a destructive loop: a
/// decode error fails the whole batch every tick (silently disabling the
/// reaper), and a filtered-out row reads as `SandboxMissing` (reaping the pod of
/// a row that still exists). Both surface here as `Unrecognized` and are
/// skipped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowLifecycle {
    Known(SandboxLifecycle),
    Unrecognized,
}

/// Whether a restore pod is an orphan to reap, or why it is left alone. The
/// skip reasons are internal accounting (`TickReport` tallies + the
/// tick-complete log) — the reaper emits per-pod `cluster_reconciler.outcome`
/// only for the actionable orphan set, not for every scanned restore pod.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    /// Reap: the owning row cannot legitimately own this restore pod.
    Orphaned(OrphanReason),
    Skip(SkipClass),
}

/// Why a restore pod is an orphan — carried onto the reaped event/log so a
/// reverted-row orphan and a deleted-row orphan are distinguishable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrphanReason {
    /// The owning row exists in a resident lifecycle with the pod's generation
    /// strictly below the row's active execution, or is `suspended`/`failed`
    /// with no active execution at all, and [`execution_generation_superseded`]
    /// holds for the pod's generation.
    RowReverted,
    /// No owning `sandboxes` row: it was deleted (sandbox delete / create
    /// rollback) after the pod teardown failed. The row-driven orphaned-sandbox
    /// reconciler can't discover a pod with no row, so this reaper — the only
    /// pod-driven cleanup for restore pods — owns it, or the VM leaks forever.
    /// With `terminal_pods` on, the same holds for a terminal pod of any kind,
    /// such as one an idle or timeout delete left after removing the row, and
    /// with `running_pods` on, for a running pod whose delete removed the row
    /// without deleting it.
    SandboxMissing,
    /// A terminal pod whose row is `suspended` with no active execution: the
    /// suspend completed and retired the pod's execution, and the VM has
    /// exited, so the pod holds nothing and no restore can adopt it. An idle
    /// or timeout suspend leaves this shape, as the node suspends without
    /// deleting the pod.
    SuspendedTerminalPod,
    /// A running warm-pool pod whose row is `suspended` with its execution
    /// retired and none newer: the suspend completed but left the pod, and its
    /// VM, behind. Holds only with the backup proven (see
    /// [`Self::needs_backup_proof`]).
    SuspendedWarmPod,
}

impl OrphanReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::RowReverted => "row_reverted",
            Self::SandboxMissing => "sandbox_missing",
            Self::SuspendedTerminalPod => "suspended_terminal_pod",
            Self::SuspendedWarmPod => "suspended_warm_pod",
        }
    }

    /// Whether the verdict stands only once the store proves the sandbox's
    /// backup covers what the pod holds: the delete destroys a VM that no
    /// other rule shows to be superseded.
    pub(crate) fn needs_backup_proof(self) -> bool {
        match self {
            Self::SuspendedWarmPod => true,
            Self::RowReverted | Self::SandboxMissing | Self::SuspendedTerminalPod => false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SkipClass {
    /// The row is `restoring` — a restore is legitimately in flight (possibly a
    /// newer generation re-driving this very pod). Never interfere.
    RowRestoring,
    /// The row is in some other transient lifecycle (a concurrent
    /// create/start/pause/resume/suspend/stop/checkpoint/delete). Defer to that
    /// operation and the transient-lifecycle sweeper rather than race them.
    RowTransient,
    /// The pod's generation is at or above the row's active execution, so it is
    /// not provably superseded — never reap. This covers the live VM
    /// (`started`/`paused`), the failed-cleanup repair probe (`failed`, which
    /// can recover the row to `started` when the node reports a live VM), the
    /// current execution still materializing its UID, and a same-generation pod
    /// a restore re-drive could resume and adopt. Pod names embed the
    /// generation and are unique, so no second same-generation pod can coexist
    /// with the current one.
    ActiveRuntime,
    /// The pod's generation equals the active execution's on a `suspended`
    /// row. A restore revert now retires its claim's execution in the same
    /// transaction, so this shape is left by a revert that predates that or
    /// couldn't prove a durable restore source, or by a suspend write that
    /// raced a wake. Nothing on the row says which, and in the last case the
    /// pod holds the only copy of the sandbox's state, so it's never reaped
    /// here. Tallied apart from [`Self::ActiveRuntime`] so its count sizes
    /// that backlog; the next restore of the sandbox clears it.
    SuspendedSameGeneration,
    /// The owning row exists but isn't Kubernetes-managed, or holds a
    /// lifecycle value this loop doesn't recognize. It has an owner this loop
    /// can't reason about, so leave the pod alone.
    UnrecognizedRow,
    /// The row is `quarantined`: parked for an operator because its state is
    /// ambiguous. Never override that hold by deleting its pod.
    RowQuarantined,
    /// The row has no active execution but sits in a lifecycle that should
    /// carry one (`created`/`started`/`paused`/`stopped`). The pod is
    /// unadoptable, but nothing proves it holds no unique state (a `paused`
    /// VM lives only in its pod), so the inconsistency is left to the
    /// reconciler that owns it. Only a reverted restore's settle states
    /// (`suspended`/`failed`) with no active execution can be reaped, and
    /// then only as [`classify_disposition`] allows.
    NoActiveExecution,
    /// The pod is unadoptable, but [`execution_generation_superseded`] doesn't
    /// hold for its generation: its own execution was retired as something
    /// other than `replaced` (or has no row), with nothing newer that ran.
    /// `BeginArtifactBackup` admits that generation's capture, so the teardown
    /// suspend a reap starts would register the pod's VM as a `ready` snapshot
    /// the next restore selects. A plain suspend whose pod outlived it leaves
    /// this shape, and an activation rollback to `suspended` with
    /// abandoned-restore retirement off, or an older control plane's suspend
    /// finalization over a node-side rollback to `paused`, leaves it with the
    /// VM resident. Tallied apart so its count sizes that backlog. This loop
    /// leaves such a pod to the sandbox's next restore, whose lingering-pod
    /// sweep deletes it (see the module docs for what then becomes of a
    /// resident VM's capture). A `failed` row can't restore until
    /// `failed_restorable_repair` moves it back to `suspended`, which waits
    /// while a node still reports the sandbox, so its pod can stay until the
    /// sandbox is deleted (see the module docs).
    CaptureAdmitted,
    /// A terminal pod that isn't a restore pod, on a row that still exists
    /// and isn't `suspended` with no active execution. A `stopped` row's
    /// execution still names its pod, and its next `start` replaces it; any
    /// other row has an owner that settles the pod.
    TerminalPodOwned,
    /// A running or pending pod that isn't a restore pod, on a row that still
    /// exists. The row owns its pod, whatever its lifecycle; only a pod whose
    /// row is gone is reaped this way.
    RunningPodOwned,
    /// A running warm-pool pod with no sandbox row: unclaimed, running under
    /// a reserved ID. The warm pool owns it.
    WarmPodUnclaimed,
    /// A running warm-pool pod whose row isn't `suspended` with its execution
    /// retired and none newer. The row owns it.
    WarmPodOwned,
    /// A running warm-pool pod left by a completed suspend, whose sandbox isn't
    /// proven to have a complete backup. Its VM may hold the only copy.
    BackupUnproven,
}

impl SkipClass {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::RowRestoring => "row_restoring",
            Self::RowTransient => "row_transient",
            Self::ActiveRuntime => "active_runtime",
            Self::SuspendedSameGeneration => "suspended_same_generation",
            Self::UnrecognizedRow => "unrecognized_row",
            Self::RowQuarantined => "row_quarantined",
            Self::NoActiveExecution => "no_active_execution",
            Self::CaptureAdmitted => "capture_admitted",
            Self::TerminalPodOwned => "terminal_pod_owned",
            Self::RunningPodOwned => "running_pod_owned",
            Self::WarmPodUnclaimed => "warm_pod_unclaimed",
            Self::WarmPodOwned => "warm_pod_owned",
            Self::BackupUnproven => "backup_unproven",
        }
    }
}

/// Decide a restore pod's disposition from its owning row.
///
/// On a row that still exists (a soft-deleted tombstone counts as missing), the
/// reaper only ever deletes a **provably-superseded** pod — one that no current
/// or future restore can adopt, and whose teardown capture
/// `BeginArtifactBackup`'s generation fence refuses when it checks it (an
/// artifact's first registration that carries an execution generation) — which
/// is what makes the delete safe without holding a lock across it (see the
/// reconciler). Because execution generations are per-sandbox monotonic
/// (`MAX(generation) + 1`), a pod is unadoptable when its generation is
/// strictly below the active execution's, or when there is no active execution
/// at all (a future restore will claim a strictly-higher generation): no
/// restore ever reuses a retired generation.
///
/// Unadoptable isn't the same as disposable. A reap starts the pod's teardown
/// suspend, and the fence admits a capture whose own execution was retired as
/// anything but `replaced` with nothing newer active or materialized, because
/// that capture may be the sandbox's latest state. An activation rollback to
/// `suspended` with abandoned-restore retirement off, and an older control
/// plane's suspend finalization over a node-side rollback to `paused`, both
/// retire the execution that way while its VM stays resident. So among
/// unadoptable pods only those [`execution_generation_superseded`] says are
/// superseded — the fence's own predicate over the same rows — are reaped; the
/// rest are [`SkipClass::CaptureAdmitted`]. The no-active-execution case is
/// further limited to a reverted restore's settle states
/// (`suspended`/`failed`), and a `quarantined` row is never touched.
///
/// A pod at or *above* the active generation is **never** reaped, even if the
/// active execution names a different UID. Restore re-drives reuse the same
/// generation, so a same-generation pod can still be adopted by a restore that
/// resumes that generation — deleting it unlocked would race that adoption and
/// could destroy a live or recoverable runtime. Such a pod is the current
/// execution or is still materializing its UID; on a `suspended` row it is
/// [`SkipClass::SuspendedSameGeneration`].
///
/// Across the resident lifecycles: the live VM of a `started`/`paused` row, a
/// `failed` row's recovery candidate the failed-cleanup probe may repair, and a
/// lingering active execution on a `suspended` row all sit at or above the
/// active generation and are skipped; a pod strictly below the active
/// execution, a `suspended`/`failed` row's pod whose execution was retired as
/// `replaced` or has a newer materialized one, and a deleted row's pod are
/// reaped.
///
/// The classifier is deliberately conservative on `restoring` and every other
/// transient lifecycle: it never reaps a pod whose sandbox is mid-operation.
///
/// The match is **exhaustive over every `SandboxLifecycle` variant on purpose**
/// (no `_` arm): this is a destructive loop, so a lifecycle variant added later
/// must break compilation here and force an explicit reap/skip decision.
pub fn classify_disposition(
    state: Option<&SandboxRestoreState>,
    pod_generation: i64,
) -> Disposition {
    use SandboxLifecycle as L;
    let Some(state) = state else {
        // No row at all: the sandbox was deleted while this restore pod
        // lingered. No row-driven reconciler can find it, so reap it (a future
        // restore, if any, gets a fresh sandbox — it can't adopt this pod).
        return Disposition::Orphaned(OrphanReason::SandboxMissing);
    };
    let lifecycle = match state.lifecycle {
        RowLifecycle::Known(lifecycle) => lifecycle,
        RowLifecycle::Unrecognized => return Disposition::Skip(SkipClass::UnrecognizedRow),
    };
    match lifecycle {
        // In-flight restore (possibly a same-generation re-drive of this very
        // pod). Never interfere.
        L::Restoring => Disposition::Skip(SkipClass::RowRestoring),
        // Some other transient operation is in flight — defer to it and the
        // transient-lifecycle sweeper rather than race them.
        L::Creating
        | L::Starting
        | L::Pausing
        | L::Resuming
        | L::Suspending
        | L::Stopping
        | L::Deleting
        | L::Checkpointing => Disposition::Skip(SkipClass::RowTransient),
        // Parked for an operator — never override the hold.
        L::Quarantined => Disposition::Skip(SkipClass::RowQuarantined),
        // Resident / terminal states: reap iff the pod is provably superseded.
        L::Created | L::Started | L::Paused | L::Suspended | L::Stopped | L::Failed => {
            match state.active_generation() {
                // At or above the active generation — the current execution,
                // still materializing, or a same-generation pod a re-drive could
                // resume and adopt. Not provably superseded, so never reap it
                // here.
                Some(active_generation)
                    if lifecycle == L::Suspended && pod_generation == active_generation =>
                {
                    Disposition::Skip(SkipClass::SuspendedSameGeneration)
                }
                Some(active_generation) if pod_generation >= active_generation => {
                    Disposition::Skip(SkipClass::ActiveRuntime)
                }
                // No active execution on a lifecycle that should carry one:
                // nothing proves the pod holds no unique state, so skip.
                None if !matches!(lifecycle, L::Suspended | L::Failed) => {
                    Disposition::Skip(SkipClass::NoActiveExecution)
                }
                // Strictly below the active execution, or a reverted
                // restore's settle state with none. Unadoptable either way;
                // reap only when the shared predicate supersedes the pod's
                // generation, so the fence refuses the capture if it checks it.
                // Below an active execution that always holds, as the active
                // row is newer.
                _ if execution_generation_superseded(&state.executions, pod_generation) => {
                    Disposition::Orphaned(OrphanReason::RowReverted)
                }
                _ => Disposition::Skip(SkipClass::CaptureAdmitted),
            }
        }
    }
}

/// Decide a terminal pod's disposition from its owning row, whatever made the
/// pod.
///
/// A terminal pod's containers have all exited, so no VM runs in it and its
/// delete starts no teardown capture: what [`classify_disposition`] guards for
/// a restore pod doesn't arise. The pod is reaped when nothing owns it:
///
/// - No row (a soft-deleted tombstone counts as none): the sandbox was deleted
///   while the pod stayed, as an idle or timeout delete leaves it. The node
///   deletes the sandbox and the control plane removes the row, but neither
///   deletes the pod.
/// - A `suspended` row with no active execution: the suspend completed and
///   retired the pod's execution, and a restore makes a new pod at a higher
///   generation. The API's own suspend deletes the pod at this point; an idle
///   or timeout suspend on the node doesn't.
///
/// Every other row is left alone: a `stopped` row's active execution still
/// names the pod, and `start` replaces it; a transient row has an operation in
/// flight; a `quarantined` row is held for an operator.
pub fn classify_terminal_pod(state: Option<&SandboxRestoreState>) -> Disposition {
    let Some(state) = state else {
        return Disposition::Orphaned(OrphanReason::SandboxMissing);
    };
    match state.lifecycle {
        RowLifecycle::Known(SandboxLifecycle::Suspended) if state.active_generation().is_none() => {
            Disposition::Orphaned(OrphanReason::SuspendedTerminalPod)
        }
        RowLifecycle::Known(_) => Disposition::Skip(SkipClass::TerminalPodOwned),
        RowLifecycle::Unrecognized => Disposition::Skip(SkipClass::UnrecognizedRow),
    }
}

/// Decide a running pod's disposition from its owning row: reap it only when
/// the row is gone (a soft-deleted tombstone counts as gone).
///
/// A sandbox's row is written before its pod is created and outlives it in
/// every lifecycle, so a running pod with no row is one whose sandbox was
/// deleted without its pod, which no row-driven reconciler can find. Sandbox
/// IDs are never reused (the warm pool's reserved IDs are outside this scope),
/// so no later create can adopt the pod. A row that exists, in any lifecycle,
/// owns its pod.
pub fn classify_running_pod(state: Option<&SandboxRestoreState>) -> Disposition {
    match state {
        None => Disposition::Orphaned(OrphanReason::SandboxMissing),
        Some(_) => Disposition::Skip(SkipClass::RunningPodOwned),
    }
}

/// Decide a running warm-pool pod's disposition from its owning row: a
/// candidate only when the row is `suspended` and the pod's execution is its
/// newest, with none active. The caller must still have the store prove the
/// backup before treating it as an orphan.
///
/// A missing row means the opposite of what it does elsewhere: an unclaimed
/// warm pod runs under a reserved sandbox ID that has no row yet.
pub fn classify_suspended_warm_pod(
    state: Option<&SandboxRestoreState>,
    pod_generation: i64,
) -> Disposition {
    let Some(state) = state else {
        return Disposition::Skip(SkipClass::WarmPodUnclaimed);
    };
    let newest = state.executions.iter().map(|e| e.generation).max();
    match state.lifecycle {
        RowLifecycle::Known(SandboxLifecycle::Suspended)
            if state.active_generation().is_none() && newest == Some(pod_generation) =>
        {
            Disposition::Orphaned(OrphanReason::SuspendedWarmPod)
        }
        RowLifecycle::Known(_) => Disposition::Skip(SkipClass::WarmPodOwned),
        RowLifecycle::Unrecognized => Disposition::Skip(SkipClass::UnrecognizedRow),
    }
}

/// Decide a scanned pod's disposition: a restore pod by
/// [`classify_disposition`], and, when `terminal_pods` is on, a terminal pod
/// outside the warm pool by [`classify_terminal_pod`] as well. A pod either
/// reaps is an orphan; otherwise the restore verdict's skip class stands when
/// there is one. A running pod in scope is never a restore pod, so
/// [`classify_running_pod`] alone decides it, and likewise a running warm pod
/// by [`classify_suspended_warm_pod`].
pub fn classify_pod(
    state: Option<&SandboxRestoreState>,
    pod: &RestorePodSnapshot,
    pod_generation: i64,
    scope: ScanScope,
) -> Disposition {
    if pod.is_running_scanned(scope) {
        return classify_running_pod(state);
    }
    if pod.is_suspended_warm_scanned(scope) {
        return classify_suspended_warm_pod(state, pod_generation);
    }
    let restore = pod
        .is_restore
        .then(|| classify_disposition(state, pod_generation));
    if let Some(orphaned @ Disposition::Orphaned(_)) = restore {
        return orphaned;
    }
    if scope.terminal_pods && pod.is_terminal_scanned() {
        let terminal = classify_terminal_pod(state);
        if matches!(terminal, Disposition::Orphaned(_)) {
            return terminal;
        }
        return restore.unwrap_or(terminal);
    }
    restore.unwrap_or(Disposition::Skip(SkipClass::TerminalPodOwned))
}
