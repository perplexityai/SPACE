//! Periodic reconciler for sandbox rows whose backing kube pod has disappeared.
//!
//! Edge-triggered cleanup (auto-lifecycle timer, ECW DELETE, controller
//! cancellation) leaks rows whenever a link in that chain breaks: a pod
//! force-deleted by an admin, a cleanup RPC dropped under APF saturation,
//! sbx-mgr crashing mid-cleanup. This loop scans non-terminal rows on a
//! cadence, classifies them against the kube reflector cache and durable
//! artifact and policy evidence, then finalizes intended deletion, projects a
//! recoverable row back to `suspended`, gives up as lost (`failed`) a row
//! nothing can restart once it has been quiet for the idle period, or moves
//! genuinely ambiguous state to the inert `quarantined` hold state.
//!
//! The lost outcome covers a pod-name candidate in a live-pod lifecycle that
//! isn't recoverable, has no snapshot in flight, no node reporting it, no
//! local-artifact marker or backup pending on its active node and no
//! snapshot it could restart from
//! (`pplx_space_sandbox_store::orphan::mark_orphan_lost` says exactly what it
//! re-checks). It needs the apiserver's word that the pod is gone or
//! terminated: an uncached read by name in the namespace the execution
//! recorded, which no label narrows. With that it skips the
//! repeated-observation grace. The idle period, `lost_idle`, is a settling
//! time, not a retention period: the row's last command, access and use, its
//! last lifecycle change and its active execution's last update must all be
//! at least that old, so a row with any of them recent is left alone. Such a
//! row that isn't quiet yet is deferred, not quarantined; once it is quiet,
//! a later sweep can give it up, within `max_lost_per_minute`. Without the
//! apiserver's word, as for an unready pod, the row keeps the quarantine
//! path. A
//! `max_lost_per_minute` of `0` turns the outcome off: no pod evidence admits
//! it, so such a row takes the quarantine path under the usual grace.
//!
//! A recovery to `suspended` restores the row's snapshot, which loses what
//! the node holding the sandbox wrote since, and the activity clocks can't
//! rule that out. The candidate listing skips a row whose active node has
//! reported it, for as long as that observed state exists. Live classification
//! acquires the per-sandbox observation advisory lock before its plan read, so
//! any `present: true` publication already holding the shared lock finishes
//! first: if the active node's publication committed, the plan sees it and
//! defers to the node, just as it does for an already-committed report, and
//! `recover_orphan_to_suspended` re-checks the invariant itself.
//!
//! The reconciler's actions (deletes, recoveries to `suspended` and
//! quarantines) are capped at `max_classifications_per_minute` in a 60-second
//! window; anything else, such as a deferral, a terminal skip or an error,
//! uses no budget. Every action a tick takes is stamped with the tick's
//! start, and an action leaves the window only once it's more than 60 seconds
//! old. At the 60-second tick interval, the tick after one that filled the
//! window often finds it still full and acts on nothing, so under a backlog
//! the effective rate is between half the cap and the full cap per minute.
//! When a tick runs longer than the interval, the next one starts as soon as
//! it ends, more than 60 seconds after the last actions, so the window is
//! always clear and the rate is the cap per tick.
//!
//! The lost outcome has its own window, `max_lost_per_minute`, and draws
//! nothing from the shared one; its plans stay out of the quarantine
//! breakers. Its window is back a second before a minute is up, so each tick
//! of the one-minute interval can spend all of it.
//!
//! A tick scans one batch in id order and evaluates the batch's candidates
//! outside the cleanup kinds first, then its cleanup candidates, each group
//! in id order (see `OrphanCandidate::is_cleanup`). A backlog of abandoned
//! creates ahead of a user's sandbox in the same batch therefore can't take
//! the budget before it. Candidates past the cap are skipped and the cursor
//! moves past the batch, so a skipped candidate waits for the next sweep, as
//! one skipped for any other reason does. That includes a tick that starts
//! with the window already full: it still evaluates its batch, for the lost
//! outcome's sake, and skips every row that needs the shared budget.
//!
//! A batch that gave a row up as lost lists the next one, while the lost
//! window has room and the tick is inside `TICK_TIME_BUDGET`, so a lost
//! backlog clears at the lost limit rather than a batch a minute. The tick's
//! first batch is always evaluated to its end, so a lost backlog doesn't hold
//! up the other outcomes' sweep; a lost row it can't admit is passed over.
//! An extra batch ends at such a row and puts the cursor back before it (see
//! `Reconciler::evaluate_batch`). A batch reads its pods a few at a time
//! ahead of evaluating them and runs the lost writes it decided after,
//! `LOST_WRITE_CONCURRENCY` at a time, so their round trips overlap.
//!
//! Evaluating non-cleanup candidates first gives them the budget, so the
//! plans the quarantine-percentage breaker counts lean further toward
//! quarantines than they would in id order. That's the share among the rows
//! that act, which is the ratio the breaker exists to bound.
//!
//! Per the repo-wide rule against background work in API servers (see
//! AGENTS.md), this loop runs in the cluster-singleton controller binary
//! (`space-cluster-controller`, in `crates/l40_api/cluster/controller/server/`), not
//! as a `tokio::spawn` inside the API server. Dry-run defaults to true so
//! the operator opts into writes; the deployment itself is the master
//! enable/disable.

use pplx_space_accounts::NodeId;

use pplx_space_sandbox_store::delete::delete_with_dependents;
use pplx_space_sandbox_teardown::delete_reconcile_state_for_elements;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt as _;

use crate::metrics::sandbox::reconciler::{
    self as reconciler_metrics, ClassificationOutcome, ClassificationReason, PodEvidence,
};
use pplx_space_events::{
    SandboxEvent, SandboxEventDetails, SandboxEventSource, SandboxEventTrigger, SandboxEventType,
};
use pplx_space_k8s_ids::PodUid;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{Db, DbError, Tx};
use pplx_space_sandbox_model::{
    SandboxId, SandboxLifecycle, SandboxQuarantineHistoryAction, SandboxQuarantineNextAction,
    SandboxQuarantineReasonCode, SandboxQuarantineSource,
};
use pplx_space_sandbox_quarantine_store::orphan_quarantine::{self, OrphanQuarantine};
use pplx_space_sandbox_store::orphan::{self, OrphanGuard};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use pplx_space_control_plane::reconcile_queue::ReconcileElementRef;

use pplx_space_cluster_pool::WarmPoolStore;
use pplx_space_control_plane::controllers::substrate::kubernetes::{
    K8sBlockingDeleteError, K8sBlockingDeleteOutcome, KubernetesSubstrate, SandboxPodView,
};

use crate::gone_node_write_off::emit_lost_and_failed;

use crate::env_config;

mod quarantine_recovery;

const DEFAULT_INTERVAL: Duration = Duration::from_mins(1);
const DEFAULT_GRACE_PERIOD: Duration = Duration::from_mins(1);
const DEFAULT_BATCH_SIZE: u32 = 500;
const DEFAULT_MAX_CLASSIFICATIONS_PER_MINUTE: u32 = 60;
const DEFAULT_MAX_ACTIVE_QUARANTINES: u32 = 50;
const DEFAULT_MAX_NEW_QUARANTINES_PER_SWEEP: u32 = 20;
const DEFAULT_MAX_QUARANTINE_PERCENTAGE: u32 = 25;
// Ceilings on the reconciler's safety limits. They exist so a typo can't
// switch a limit off: an over-ceiling value clamps, so each ceiling has to be
// a value at which its limit still bites. Raising a limit for a known cleanup
// stays possible within the ceiling; the percentage ceiling deliberately caps
// a cleanup that is almost all quarantines.

/// 10× the default.
const MAX_ACTIVE_QUARANTINES_CEILING: u32 = 10 * DEFAULT_MAX_ACTIVE_QUARANTINES;
/// 10× the default, and below the rate ceiling: a small table's sweep fits in
/// one tick, where the rate limit would stop it first.
const MAX_NEW_QUARANTINES_PER_SWEEP_CEILING: u32 = 10 * DEFAULT_MAX_NEW_QUARANTINES_PER_SWEEP;
const _: () =
    assert!(MAX_NEW_QUARANTINES_PER_SWEEP_CEILING < MAX_CLASSIFICATIONS_PER_MINUTE_CEILING);
/// 5× the default, and below [`DEFAULT_BATCH_SIZE`]. The limit counts live
/// actions. A tick lists further batches only while it gives rows up as
/// lost, so a limit at or above the batch size could fail to bind within a
/// tick that lists one batch, binding only on the previous tick's actions
/// while they're inside the window, which depends on how late each tick
/// wakes.
const MAX_CLASSIFICATIONS_PER_MINUTE_CEILING: u32 = 5 * DEFAULT_MAX_CLASSIFICATIONS_PER_MINUTE;
const _: () = assert!(MAX_CLASSIFICATIONS_PER_MINUTE_CEILING < DEFAULT_BATCH_SIZE);
/// 3× the default. A sweep's planned quarantines never exceed its planned
/// dispositions, so at 100 the percentage breaker could never trip.
const MAX_QUARANTINE_PERCENTAGE_CEILING: u32 = 3 * DEFAULT_MAX_QUARANTINE_PERCENTAGE;
const _: () = assert!(MAX_QUARANTINE_PERCENTAGE_CEILING < 100);
const QUARANTINE_PERCENTAGE_MIN_PLANS: u32 = 20;

const DEFAULT_MAX_LOST_PER_MINUTE: u32 = 60;
/// Well above the rate a large backlog needs: a million rows clear in under
/// four hours at about 4,200 a minute.
const MAX_LOST_PER_MINUTE_CEILING: u32 = 10_000;
/// The same as [`LOST_IDLE_FLOOR`]. A settling time, not a retention
/// period: a row with a recent activity clock, lifecycle change or
/// execution update is left alone.
const DEFAULT_LOST_IDLE: Duration = Duration::from_mins(5);
/// So a typo can't make every row idle at once; low enough for a test
/// cluster to watch the outcome happen.
const LOST_IDLE_FLOOR: Duration = Duration::from_mins(5);
const LOST_IDLE_CEILING: Duration = Duration::from_hours(366 * 24);
/// How long a tick keeps listing further batches for the lost outcome, well
/// inside the one-minute interval.
const TICK_TIME_BUDGET: Duration = Duration::from_secs(45);
/// The lost budget is back once its give-ups are this close to a minute old,
/// so the next tick of a one-minute interval finds it back however late the
/// earlier tick woke.
const LOST_WINDOW_SLACK: Duration = Duration::from_secs(1);
/// How many lost writes a batch runs at once. Each holds a pool connection
/// for its transaction; the rows are distinct, so they don't wait on each
/// other.
const LOST_WRITE_CONCURRENCY: usize = 4;
/// Bounds each uncached apiserver read of one pod.
const POD_READ_TIMEOUT: Duration = Duration::from_secs(5);
/// How many pods a batch reads at once, and how many candidates it reads
/// ahead of the one it evaluates.
const POD_READ_CONCURRENCY: usize = 4;
const POD_READ_CHUNK: usize = 32;
/// The event reason of a row given up as lost.
const LOST_EVENT_REASON: &str = "orphaned_missing_pod_idle";
/// The event reason of a row marked failed immediately on pod preemption/eviction.
const PREEMPTED_EVENT_REASON: &str = "orphaned_preempted_pod";

const RATE_LIMIT_WINDOW: Duration = Duration::from_mins(1);

fn emit_orphan_reconcile_event(
    sandbox_id: SandboxId,
    event_type: SandboxEventType,
    reason: &'static str,
    details: SandboxEventDetails,
) {
    SandboxEvent::new(
        sandbox_id,
        event_type,
        SandboxEventSource::ClusterController,
    )
    .emit_with(details.reason(reason).trigger(SandboxEventTrigger::System));
}

const ORPHAN_RECONCILER_STOP_LIFECYCLES: &[&str] = &["failed", "quarantined", "deleted"];

/// Lifecycle set the `Forgotten` path operates on. A row's *latest*
/// execution being `state='forgotten'` is the orphan signal, but only when
/// the lifecycle is one of these — states where a live pod is expected.
/// Layering both checks fences against:
/// - dormant lifecycles where deletion is wrong: `stopped` (`stop→start`
///   is a valid recovery), `created` (registered but never started),
///   `suspended` (snapshot on disk).
/// - transient states whose successful completion produces on-disk state:
///   `restoring`, `suspending`, `checkpointing` — would leave ambiguous
///   durable-state ownership if forced to terminal mid-transition.
///
/// `creating` is included: a failed pod creation calls `forget_pod_tracking`
/// while the row is still `lifecycle='creating'`, and a crash before the outer
/// create handler can finalize the failure leaves a non-recoverable shell. The
/// latest-execution-is-forgotten check distinguishes this from a normal create
/// in flight (which has no execution row yet, so the forgotten-execution
/// predicate fails).
///
/// `deleting` is handled by a dedicated finalize path: the lifecycle claim is
/// durable delete intent, and a missing execution means no runtime remains to
/// finish the database teardown.
const ACTIVE_EXECUTION_REQUIRED_LIFECYCLES: &[&str] = &[
    "creating", "starting", "started", "paused", "resuming", "pausing", "stopping",
];

/// Lifecycles where the **kube pod is already supposed to be alive** when
/// the reconciler observes it. The `Normal` orphan path always fires for
/// these — a missing pod is unambiguously an orphan.
const LIVE_POD_REQUIRED_LIFECYCLES: &[&str] =
    &["started", "paused", "resuming", "pausing", "stopping"];

/// Lifecycles where pod creation may legitimately still be in flight.
/// `ensure_active_execution_row` inserts the execution row with `pod_name`
/// set *before* awaiting `pods.create`, so an active execution + missing
/// pod can mean either:
///
/// - a healthy slow create progressing (busy scheduler, image pull, etc.)
///   — must NOT be classified as missing runtime;
/// - a crashed create that left a stuck row no one will clean up — must
///   be classified after the grace period.
///
/// The Normal SELECT/UPDATE for these lifecycles requires the active
/// execution row to be older than `CREATE_AGE_THRESHOLD_SECS`: young rows
/// are presumed in-flight and skipped; old rows are treated as crashed
/// and reconciled. The Forgotten path catches the variant where the
/// failed-create handler got to run `forget_pod_tracking` (different
/// signal, same intent).
const PENDING_POD_LIFECYCLES: &[&str] = &["creating", "starting"];

/// Minimum age of the active execution materialization lease before the
/// Normal path acts on a `creating`/`starting` candidate. 5 minutes is
/// comfortably longer than any healthy `pods.create` round-trip including
/// scheduling and image pull, and short enough that genuinely-stuck rows
/// don't linger.
const CREATE_AGE_THRESHOLD_SECS: i64 = 300;

#[derive(Debug, Clone)]
pub struct ReconcilerConfig {
    pub enabled: bool,
    pub interval: Duration,
    pub grace_period: Duration,
    pub batch_size: u32,
    pub max_classifications_per_minute: u32,
    pub max_active_quarantines: u32,
    pub max_new_quarantines_per_sweep: u32,
    pub max_quarantine_percentage: u32,
    /// How long every activity clock must have been still before a row
    /// nothing can restart is given up as lost.
    pub lost_idle: Duration,
    /// The lost outcome's own per-minute limit, apart from
    /// `max_classifications_per_minute`.
    pub max_lost_per_minute: u32,
    pub dry_run: bool,
}

impl ReconcilerConfig {
    /// Returns config populated from env vars. Live reconciliation is gated
    /// explicitly so deployments can keep the loop observable without giving
    /// it write authority.
    pub fn from_env() -> Self {
        Self::from_environment(&pplx_space_env_vars::ProcessEnvironment)
    }

    pub(crate) fn from_environment(env: &dyn pplx_space_env_vars::Environment) -> Self {
        let config = env_config::EnvConfig(env);
        Self {
            enabled: config.destructive_gate("SPACE_ORPHANED_SANDBOX_RECONCILER_ENABLED"),
            interval: DEFAULT_INTERVAL,
            grace_period: DEFAULT_GRACE_PERIOD,
            batch_size: DEFAULT_BATCH_SIZE,
            // A safety rate limit that non-production clusters deliberately
            // lower, so it stays configurable.
            max_classifications_per_minute: config.bounded_u32(
                "SPACE_API_RECONCILER_MAX_CLASSIFICATIONS_PER_MINUTE",
                DEFAULT_MAX_CLASSIFICATIONS_PER_MINUTE,
                MAX_CLASSIFICATIONS_PER_MINUTE_CEILING,
            ),
            // Safety ceilings: `0` stops new quarantines.
            max_active_quarantines: config.bounded_u32_allow_zero(
                "SPACE_API_RECONCILER_MAX_ACTIVE_QUARANTINES",
                DEFAULT_MAX_ACTIVE_QUARANTINES,
                MAX_ACTIVE_QUARANTINES_CEILING,
            ),
            max_new_quarantines_per_sweep: config.bounded_u32_allow_zero(
                "SPACE_API_RECONCILER_MAX_NEW_QUARANTINES_PER_SWEEP",
                DEFAULT_MAX_NEW_QUARANTINES_PER_SWEEP,
                MAX_NEW_QUARANTINES_PER_SWEEP_CEILING,
            ),
            max_quarantine_percentage: config.bounded_u32_allow_zero(
                "SPACE_API_RECONCILER_MAX_QUARANTINE_PERCENTAGE",
                DEFAULT_MAX_QUARANTINE_PERCENTAGE,
                MAX_QUARANTINE_PERCENTAGE_CEILING,
            ),
            lost_idle: config
                .bounded_duration_secs(
                    "SPACE_API_RECONCILER_LOST_IDLE_SECS",
                    DEFAULT_LOST_IDLE,
                    LOST_IDLE_CEILING,
                )
                .max(LOST_IDLE_FLOOR),
            // `0` turns the lost outcome off.
            max_lost_per_minute: config.bounded_u32_allow_zero(
                "SPACE_API_RECONCILER_MAX_LOST_PER_MINUTE",
                DEFAULT_MAX_LOST_PER_MINUTE,
                MAX_LOST_PER_MINUTE_CEILING,
            ),
            // Dry-run defaults to true so a fresh deployment gets
            // observability before any writes happen.
            dry_run: config.truthy_default("SPACE_API_RECONCILER_DRY_RUN", true),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanCandidate {
    pub sandbox_id: SandboxId,
    pub pod_name: String,
    /// The namespace the active execution recorded for its pod; empty when
    /// there is no active execution. Pod reads look the pod up there.
    pub pod_namespace: String,
    /// Set only for `OrphanKind::Normal`. Used to fence classification
    /// against same-generation pod recreation (see `ClassifyGuard::PodName`).
    pub pod_uid: Option<PodUid>,
    pub kind: OrphanKind,
    /// Lifecycle observed by the candidate scan. Live classification still
    /// re-verifies it under the guarded transaction; this copy is only for
    /// bounded dry-run/live telemetry.
    pub lifecycle: SandboxLifecycle,
}

impl OrphanCandidate {
    /// Whether the planner ends this row rather than repairs it: a legacy
    /// `deleting` row is a delete it completes, and a `creating` row is an
    /// abandoned create it finalizes unless a snapshot can recover it. A tick
    /// evaluates these after the rest of its batch, so a backlog of them
    /// doesn't take the budget ahead of a user's sandbox.
    fn is_cleanup(&self) -> bool {
        // Mirrors the `FinalizeDelete` arms of `plan_orphan_in_tx`; keep in sync.
        self.kind == OrphanKind::LegacyDeleting || self.lifecycle == SandboxLifecycle::Creating
    }
}

/// How the candidate was identified, which determines the action path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrphanKind {
    /// Active execution still tracked and `pod_name` is set. Run the full
    /// presence check and grace clock; on action, guard the UPDATE on the
    /// active execution still having this pod_name (catches a concurrent
    /// wake that swapped in a new execution).
    Normal,
    /// The **most recent** execution for this sandbox is in
    /// `state='forgotten'` — set by `finish_active_execution_in(...,
    /// "forgotten")` inside `forget_pod_tracking` when an API path
    /// observed the missing pod and gave up. "Most recent" matters: a
    /// historical `forgotten` execution followed by a later successful
    /// suspend (`state='suspended'`) means there's recoverable on-disk
    /// state and the row must NOT be quarantined. Apply grace using the
    /// sandbox_id alone (no pod_name) and re-check the same latest-
    /// execution-is-forgotten condition in the UPDATE so a concurrent
    /// recovery (newer active execution) or a concurrent
    /// suspend-completion (newer inactive `state='suspended'`) aborts.
    Forgotten,
    /// Rows left in `lifecycle='deleting'` by the old orphan cleanup path.
    /// The lifecycle claim is durable delete intent, so the reconciler
    /// completes their guarded database teardown.
    LegacyDeleting,
}

impl OrphanKind {
    /// Stable metric/log tag for this orphan kind. The values correspond
    /// 1:1 to the explicit signals the reconciler
    /// classifies (see the `OrphanKind` variant docs above) so dashboards
    /// can split `rows_classified{reason}` by what the loop is
    /// actually doing rather than treating every action as the same.
    fn classification_reason(self) -> ClassificationReason {
        match self {
            OrphanKind::Normal => ClassificationReason::Normal,
            OrphanKind::Forgotten => ClassificationReason::Forgotten,
            OrphanKind::LegacyDeleting => ClassificationReason::LegacyDeleting,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PodPresenceStatus {
    Present,
    TerminalSucceeded,
    TerminalFailed,
    Preempted { terminal_failed: bool },
    Unready,
    Missing,
    Unknown,
}

/// Dependency injection seam for pod presence so tests don't need a real
/// reflector or kube client.
///
/// The orphaned-sandbox reconciler reads pods through [`Self::check_pod_in`]
/// and [`Self::confirm_pod`], whose `Missing` is the apiserver's answer to a
/// read by name in the namespace the execution recorded, which no label
/// selector or configured namespace narrows: the lost outcome writes a row
/// terminal on it.
pub trait PodPresence: Send + Sync {
    async fn check_pod(&self, pod_name: &str) -> PodPresenceStatus;

    /// The pod's presence in `pod_namespace`: the cache's answer when it
    /// covers that namespace and holds a pod of that name, else the
    /// apiserver's, read uncached by name in `pod_namespace`. A blank
    /// namespace, or an implementation that can't read the recorded one,
    /// answers `Unknown`, which defers the row.
    async fn check_pod_in(&self, _pod_namespace: &str, _pod_name: &str) -> PodPresenceStatus {
        PodPresenceStatus::Unknown
    }

    /// The apiserver's answer now, read uncached by name in `pod_namespace`;
    /// `Unknown` where it can't be read, as for [`Self::check_pod_in`].
    async fn confirm_pod(&self, _pod_namespace: &str, _pod_name: &str) -> PodPresenceStatus {
        PodPresenceStatus::Unknown
    }
}

/// Dependency injection seam for the SQL + substrate side so tests don't need
/// a real Postgres or kube cluster.
pub trait OrphanActionSink: Send + Sync {
    /// Lists candidates whose `sandbox_id` is in `(after_sandbox_id,
    /// upper_bound]`. The upper bound is captured once per sweep so
    /// continuous sandbox creation can't keep extending the cursor's right
    /// edge — without it, v7-UUID-time-ordered IDs starve older orphans on
    /// busy clusters.
    async fn list_candidates(
        &self,
        batch_size: u32,
        after_sandbox_id: Option<SandboxId>,
        upper_bound: SandboxId,
    ) -> Result<Vec<OrphanCandidate>, DbError>;
    /// The `guard` selects how to fence classification against concurrent
    /// state changes. See [`ClassifyGuard`] for the variants.
    async fn classify_orphan(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
    ) -> Result<ClassifyOutcome, OrphanClassifyError>;
    /// Evaluates the same guarded evidence as live classification without
    /// changing sandbox lifecycle.
    async fn plan_orphan(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
    ) -> Result<Option<OrphanPlan>, OrphanClassifyError>;
    /// Gives the row up as lost only if the guarded plan still says so:
    /// any other disposition writes nothing and comes back deferred.
    /// `pod_namespace` is where the pod was read: a terminated pod is
    /// deleted after the write only there.
    async fn mark_lost(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
        pod_namespace: &str,
    ) -> Result<ClassifyOutcome, OrphanClassifyError>;
    async fn active_quarantine_count(&self) -> Result<u32, OrphanClassifyError>;
    /// Returns the largest `sandboxes.id` (any lifecycle, any substrate) at
    /// call time, or `None` if the table is empty. Used as the per-sweep
    /// high-water mark.
    async fn current_max_sandbox_id(&self) -> Result<Option<SandboxId>, DbError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClassifyOutcome {
    Deleted {
        from_lifecycle: SandboxLifecycle,
        reason: OrphanDeleteReason,
    },
    RecoveredSuspended {
        from_lifecycle: SandboxLifecycle,
    },
    Quarantined {
        from_lifecycle: SandboxLifecycle,
    },
    Lost {
        from_lifecycle: SandboxLifecycle,
    },
    Deferred {
        from_lifecycle: SandboxLifecycle,
        reason: OrphanDeferReason,
    },
    SkippedTerminal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrphanPlan {
    pub from_lifecycle: SandboxLifecycle,
    pub disposition: OrphanDisposition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrphanDisposition {
    FinalizeDelete(OrphanDeleteReason),
    RecoverSuspended,
    /// Nothing can restart the row, nothing has used it for the idle period
    /// and the apiserver confirmed its pod gone: `failed`, reported lost.
    MarkLost,
    QuarantineAmbiguous,
    Defer(OrphanDeferReason),
}

impl OrphanDisposition {
    fn metric_outcome(self) -> ClassificationOutcome {
        match self {
            Self::FinalizeDelete(_) => ClassificationOutcome::Deleted,
            Self::RecoverSuspended => ClassificationOutcome::Suspended,
            Self::MarkLost => ClassificationOutcome::Lost,
            Self::QuarantineAmbiguous => ClassificationOutcome::Quarantined,
            Self::Defer(_) => ClassificationOutcome::Deferred,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrphanDeleteReason {
    ExplicitDeleting,
    AbandonedCreate,
}

impl OrphanDeleteReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::ExplicitDeleting => "explicit_deleting",
            Self::AbandonedCreate => "abandoned_create",
        }
    }
}

impl std::fmt::Display for OrphanDeleteReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrphanDeferReason {
    InFlightSnapshot,
    PodCleanupUnconfirmed,
    /// The row's active node has reported the sandbox, so its copy may hold
    /// writes newer than any snapshot. The candidate listing already
    /// skips a row its node reports, so the plan sees the report only when
    /// the node's publish lands after the sweep listed the row: a sandbox
    /// whose node hadn't published it yet, such as one restored onto a node
    /// whose publishes there failed. Without this defer that row would revert
    /// past the node's copy. The next listing skips the row while the node
    /// keeps reporting it.
    NodeReportsLocalCopy,
    /// The row would be given up as lost but for its idle period. It stays
    /// as it is, not quarantined, until every activity clock is old enough.
    AwaitingLostIdle,
    /// The guarded plan no longer gives the row up as lost.
    LostPlanChanged,
}

impl OrphanDeferReason {
    const fn as_str(self) -> &'static str {
        match self {
            Self::InFlightSnapshot => "in_flight_snapshot",
            Self::PodCleanupUnconfirmed => "pod_cleanup_unconfirmed",
            Self::NodeReportsLocalCopy => "node_reports_local_copy",
            Self::AwaitingLostIdle => "awaiting_lost_idle",
            Self::LostPlanChanged => "lost_plan_changed",
        }
    }
}

impl std::fmt::Display for OrphanDeferReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Selects how the classification UPDATE re-verifies the world before
/// changing lifecycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClassifyGuard {
    /// Pod with this name+uid was observed missing. UPDATE proceeds only
    /// if the active execution still has the same pod_name AND its
    /// pod_uid is unchanged from what we observed (NULL-safe).
    /// pod_name catches a concurrent wake that bumped the generation;
    /// pod_uid catches same-generation recreation by `ensure_pod_exists`.
    /// That path publishes a short materialization lease before it creates
    /// or loads the pod, so classification defers the otherwise-dangerous
    /// "pod exists, DB UID is stale" interval. `uid: None` means we
    /// observed NULL, so any materialized recreation with a non-null UID
    /// aborts classification.
    ///
    /// `gone` is what the apiserver said about the pod, which decides
    /// whether the row may be given up as lost.
    PodName {
        name: String,
        uid: Option<PodUid>,
        gone: PodGone,
    },
    /// Active execution was cleared by an API path while the lifecycle is
    /// still active-required. UPDATE proceeds only if the row is still
    /// active-required and still has no active execution — catches a
    /// transition-to-dormant or a concurrent recovery between scan and
    /// UPDATE.
    Forgotten,
    /// Legacy row already sitting in `lifecycle='deleting'`. This does not
    /// need artifact recovery: the lifecycle claim is durable delete intent,
    /// and classification completes the existing teardown.
    LegacyDeleting { pod_name: Option<String> },
}

/// What the apiserver said about a pod-name candidate's pod, as far as the
/// lost outcome goes: only a pod confirmed absent there, or one in a terminal
/// phase, admits that terminal write. The reflector cache alone never does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PodGone {
    /// Unready, or no pod to ask about.
    Unconfirmed,
    /// The apiserver holds no pod of the name.
    Absent,
    /// The pod has terminated; the lost path re-reads it from the apiserver
    /// before acting and deletes it after.
    Terminal,
    /// Kubernetes or Kueue marked the pod as preempted/evicted; the lost path
    /// re-reads it from the apiserver before acting, bypasses the idle wait so
    /// Postgres transitions to `failed` immediately, and deletes any lingering
    /// pod after.
    Preempted,
}

impl ClassifyGuard {
    /// The store's form of this guard, with the values its guarded
    /// statements bind.
    fn store_guard(&self, lost_idle_secs: i64) -> OrphanGuard<'_> {
        match self {
            Self::PodName { name, uid, .. } => OrphanGuard::PodName {
                name,
                uid: uid.as_ref(),
                live_pod_required_lifecycles: LIVE_POD_REQUIRED_LIFECYCLES,
                pending_pod_lifecycles: PENDING_POD_LIFECYCLES,
                create_age_threshold_secs: CREATE_AGE_THRESHOLD_SECS,
                lost_idle_secs,
            },
            Self::Forgotten => OrphanGuard::Forgotten {
                active_execution_required_lifecycles: ACTIVE_EXECUTION_REQUIRED_LIFECYCLES,
            },
            Self::LegacyDeleting { .. } => OrphanGuard::LegacyDeleting,
        }
    }

    /// Whether the pod evidence admits giving the row up as lost.
    fn lost_admitted(&self) -> bool {
        matches!(
            self,
            Self::PodName {
                gone: PodGone::Absent | PodGone::Terminal | PodGone::Preempted,
                ..
            }
        )
    }

    /// Whether the pod evidence explicitly reports preemption/eviction.
    fn is_preempted(&self) -> bool {
        matches!(
            self,
            Self::PodName {
                gone: PodGone::Preempted,
                ..
            }
        )
    }

    fn observed_pod_cleanup_name(&self) -> Option<String> {
        match self {
            Self::PodName { name, .. } => Some(name.clone()),
            Self::LegacyDeleting {
                pod_name: Some(name),
            } => Some(name.clone()),
            Self::LegacyDeleting { pod_name: None } => None,
            Self::Forgotten => None,
        }
    }

    fn observed_pod_uid(&self) -> Option<&PodUid> {
        match self {
            Self::PodName { uid, .. } => uid.as_ref(),
            Self::LegacyDeleting { .. } | Self::Forgotten => None,
        }
    }
}

fn non_empty_string(value: String) -> Option<String> {
    if value.is_empty() { None } else { Some(value) }
}

#[derive(Debug, thiserror::Error)]
pub enum OrphanClassifyError {
    #[error("database error: {0}")]
    Database(#[from] DbError),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TickReport {
    pub scanned: u32,
    pub pod_present: u32,
    pub pod_unready: u32,
    pub pod_unknown: u32,
    pub within_grace: u32,
    pub rate_limited: u32,
    pub dry_run_classified: u32,
    pub deleted: u32,
    pub recovered_suspended: u32,
    pub quarantined: u32,
    pub lost: u32,
    pub deferred: u32,
    pub circuit_breaker: u32,
    pub skipped_terminal: u32,
    /// Rows planned lost but not admitted, with the lost budget spent or the
    /// tick's time bound passed (see `Reconciler::evaluate_batch`).
    pub lost_rate_limited: u32,
    /// Batches the tick listed.
    pub batches: u32,
    /// The shared rate-limit window was full at tick start. The tick still
    /// listed and evaluated its batch: rows that needed the shared budget
    /// were skipped as `rate_limited`, and the lost outcome went on.
    pub window_full: bool,
}

/// Stateful per-tick reconciler core. Pure with respect to time and
/// dependencies — tests drive it directly with a fake clock and fake sink.
pub struct Reconciler<P: PodPresence, S: OrphanActionSink> {
    config: ReconcilerConfig,
    presence: P,
    sink: S,
    /// Elapsed time within a tick, for its time budget.
    clock: Box<dyn Fn() -> Instant + Send + Sync>,
    /// Per-sandbox grace clock. Stores the (pod_name, pod_uid) we observed
    /// missing alongside the timestamp so that any change to either —
    /// new execution generation (different pod_name) OR same-generation
    /// recreation by `ensure_pod_exists` (same pod_name, new pod_uid via
    /// `persist_pod_metadata`) — restarts the clock for the new pod
    /// instead of reusing a stale timestamp.
    first_missing_at: HashMap<SandboxId, (String, Option<PodUid>, Instant)>,
    action_history: VecDeque<Instant>,
    /// The lost outcome's own window, stamped like `action_history` with
    /// the start of the tick that made each write. The limit is therefore
    /// per tick, and ticks start a minute apart: writes late in one tick and
    /// early in the next can fall within the same 60 seconds.
    lost_history: VecDeque<Instant>,
    scan_after: Option<SandboxId>,
    /// High-water mark captured at sweep start. `Some(id)` while a sweep is
    /// in progress; `None` between sweeps. Bounds the right edge of the
    /// cursor so continuous creation can't starve older candidates.
    sweep_upper_bound: Option<SandboxId>,
    /// Sandbox IDs observed in `list_candidates` results during the current
    /// sweep. Used to garbage-collect `first_missing_at` entries on sweep
    /// wrap: any key not in this set moved out of the candidate set through
    /// another path or reconciliation result, and its stale grace clock would
    /// otherwise leak forever.
    seen_this_sweep: HashSet<SandboxId>,
    planned_this_sweep: u32,
    planned_quarantines_this_sweep: u32,
    new_quarantines_this_sweep: u32,
    circuit_open: bool,
}

impl<P: PodPresence, S: OrphanActionSink> Reconciler<P, S> {
    pub fn new(config: ReconcilerConfig, presence: P, sink: S) -> Self {
        Self {
            config,
            presence,
            sink,
            clock: Box::new(Instant::now),
            first_missing_at: HashMap::new(),
            action_history: VecDeque::new(),
            lost_history: VecDeque::new(),
            scan_after: None,
            sweep_upper_bound: None,
            seen_this_sweep: HashSet::new(),
            planned_this_sweep: 0,
            planned_quarantines_this_sweep: 0,
            new_quarantines_this_sweep: 0,
            circuit_open: false,
        }
    }

    /// Read elapsed time within a tick from `clock` instead of the process
    /// clock, so a test can drive the tick's time budget.
    #[cfg(test)]
    fn with_clock(mut self, clock: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
        self.clock = Box::new(clock);
        self
    }

    pub async fn tick(&mut self, now: Instant) -> TickReport {
        // Trim the rate-limit windows once per tick.
        while let Some(front) = self.action_history.front() {
            if now.duration_since(*front) > RATE_LIMIT_WINDOW {
                self.action_history.pop_front();
            } else {
                break;
            }
        }
        while let Some(front) = self.lost_history.front() {
            if now.duration_since(*front) >= RATE_LIMIT_WINDOW.saturating_sub(LOST_WINDOW_SLACK) {
                self.lost_history.pop_front();
            } else {
                break;
            }
        }
        // A full shared window doesn't end the tick: the lost outcome has its
        // own budget, and rows that need the shared one are skipped as
        // `rate_limited` in the batch.
        let window_full = self.rate_limited();
        if window_full {
            tracing::debug!(
                dry_run = self.config.dry_run,
                "orphaned-sandbox reconcile tick found the rate-limit window full"
            );
        }

        // Try the cursored list once; if the cursor reached the sweep's
        // high-water mark we wrap and retry this same tick so the next
        // sweep starts immediately. Two iterations is enough — after a wrap
        // an empty result means the table is genuinely empty.
        let candidates = 'fetch: {
            for attempt in 0..2 {
                if self.sweep_upper_bound.is_none() {
                    match self.sink.current_max_sandbox_id().await {
                        Ok(Some(id)) => self.sweep_upper_bound = Some(id),
                        Ok(None) => break 'fetch Vec::new(),
                        Err(err) => {
                            tracing::warn!(
                                error = %err,
                                "reconciler current_max_sandbox_id failed"
                            );
                            return TickReport::default();
                        }
                    }
                    debug_assert!(self.scan_after.is_none());
                }
                let upper_bound = self.sweep_upper_bound.expect("set immediately above");
                match self
                    .sink
                    .list_candidates(self.config.batch_size, self.scan_after, upper_bound)
                    .await
                {
                    Ok(rows) if rows.is_empty() && attempt == 0 => {
                        // Cursor reached the sweep's high-water mark. Reset
                        // and let the next iteration capture a fresh bound
                        // and start over from the smallest id — that picks
                        // up rows created during this sweep.
                        //
                        // Garbage-collect `first_missing_at` for sandboxes
                        // that didn't appear in any of this sweep's pages.
                        // They moved out of the candidate set, so their grace
                        // clocks would otherwise accumulate indefinitely.
                        self.first_missing_at
                            .retain(|sandbox_id, _| self.seen_this_sweep.contains(sandbox_id));
                        self.seen_this_sweep.clear();
                        tracing::info!(
                            dry_run = self.config.dry_run,
                            "orphaned-sandbox reconcile sweep completed"
                        );
                        self.scan_after = None;
                        self.sweep_upper_bound = None;
                        self.planned_this_sweep = 0;
                        self.planned_quarantines_this_sweep = 0;
                        self.new_quarantines_this_sweep = 0;
                        self.circuit_open = false;
                    }
                    Ok(rows) => break 'fetch rows,
                    Err(err) => {
                        tracing::warn!(error = %err, "reconciler list_candidates failed");
                        return TickReport::default();
                    }
                }
            }
            Vec::new()
        };
        if candidates.is_empty() {
            return TickReport::default();
        }

        let mut report = TickReport {
            window_full,
            ..TickReport::default()
        };
        let mut active_quarantines = match self.sink.active_quarantine_count().await {
            Ok(count) => count,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "reconciler could not evaluate active-quarantine circuit breaker; \
                     quarantine will remain disabled for this sweep"
                );
                self.circuit_open = true;
                self.config.max_active_quarantines
            }
        };
        if self.config.dry_run {
            active_quarantines = active_quarantines.saturating_add(self.new_quarantines_this_sweep);
        }
        if active_quarantines >= self.config.max_active_quarantines {
            self.circuit_open = true;
        }

        // A batch that gave up a row as lost, with the lost budget left and
        // the tick inside its time budget, lists the next batch. Without a
        // lost backlog a tick works one batch, as it always has. The first
        // batch is always evaluated to its end; an extra batch that meets a
        // lost row it can't admit has already put the cursor back before
        // that row, and ends the tick.
        let mut candidates = candidates;
        let mut extra = false;
        loop {
            let batch_after = self.scan_after;
            self.scan_after = candidates.last().map(|candidate| candidate.sandbox_id);
            self.seen_this_sweep
                .extend(candidates.iter().map(|c| c.sandbox_id));
            report.batches += 1;

            let batch = self
                .evaluate_batch(
                    candidates,
                    batch_after,
                    extra,
                    now,
                    &mut report,
                    &mut active_quarantines,
                )
                .await;
            extra = true;
            if batch.rewound
                || batch.lost == 0
                || self.lost_rate_limited()
                || (self.clock)().saturating_duration_since(now) >= TICK_TIME_BUDGET
            {
                break;
            }
            let upper_bound = self.sweep_upper_bound.expect("set by the first listing");
            // Past the high-water mark the next tick wraps the sweep, as it
            // would after a one-batch tick.
            match self
                .sink
                .list_candidates(self.config.batch_size, self.scan_after, upper_bound)
                .await
            {
                Ok(rows) if !rows.is_empty() => candidates = rows,
                Ok(_) => break,
                Err(err) => {
                    tracing::warn!(error = %err, "reconciler list_candidates failed");
                    break;
                }
            }
        }

        reconciler_metrics::rows_scanned(report.scanned);
        if report.pod_present > 0 {
            reconciler_metrics::rows_skipped("pod_present", report.pod_present);
        }
        if report.pod_unready > 0 {
            reconciler_metrics::rows_skipped("pod_unready", report.pod_unready);
        }
        if report.within_grace > 0 {
            reconciler_metrics::rows_skipped("within_grace", report.within_grace);
        }

        tracing::info!(
            scanned = report.scanned,
            batches = report.batches,
            pod_present = report.pod_present,
            pod_unready = report.pod_unready,
            pod_unknown = report.pod_unknown,
            within_grace = report.within_grace,
            rate_limited = report.rate_limited,
            lost_rate_limited = report.lost_rate_limited,
            dry_run_classified = report.dry_run_classified,
            deleted = report.deleted,
            recovered_suspended = report.recovered_suspended,
            quarantined = report.quarantined,
            lost = report.lost,
            deferred = report.deferred,
            circuit_breaker = report.circuit_breaker,
            skipped_terminal = report.skipped_terminal,
            dry_run = self.config.dry_run,
            "orphaned-sandbox reconcile tick completed"
        );

        report
    }

    /// Evaluate one listed batch: candidates outside the cleanup kinds first,
    /// then its cleanup candidates, each group in id order. Pods are read
    /// `POD_READ_CHUNK` candidates ahead, `POD_READ_CONCURRENCY` at a time.
    /// An answer that the pod is gone, or that it couldn't be read, is used
    /// as read; an answer that the pod exists in some form is read again
    /// when its row is evaluated.
    ///
    /// A row planned lost that can't be admitted, with the lost budget spent
    /// or the tick's time bound passed, is counted `lost_rate_limited`. In
    /// the tick's first batch it is passed over, so the cursor moves past the
    /// whole batch as it always has and the next sweep takes the row. In an
    /// extra batch, which the tick takes only for the lost outcome, the batch
    /// stops there: the rest of the non-cleanup group is left alone, the
    /// cleanup group is evaluated only below that row's id, and the cursor
    /// goes back to just before it, so the next tick starts at the row.
    /// Everything below the row was evaluated once and nothing above it at
    /// all, so no candidate counts twice in the sweep's breakers.
    async fn evaluate_batch(
        &mut self,
        candidates: Vec<OrphanCandidate>,
        batch_after: Option<SandboxId>,
        extra: bool,
        now: Instant,
        report: &mut TickReport,
        active_quarantines: &mut u32,
    ) -> BatchOutcome {
        let ids: Vec<SandboxId> = candidates.iter().map(|c| c.sandbox_id).collect();
        let (repairs, cleanup): (Vec<_>, Vec<_>) = candidates
            .into_iter()
            .partition(|candidate| !candidate.is_cleanup());
        let mut order = repairs.into_iter().chain(cleanup).peekable();
        let mut outcome = BatchOutcome::default();
        let mut stop_at: Option<SandboxId> = None;
        let mut lost_writes = Vec::new();
        while order.peek().is_some() {
            let chunk: Vec<OrphanCandidate> = order
                .by_ref()
                .take(POD_READ_CHUNK)
                .filter(|candidate| !stop_at.is_some_and(|stop| candidate.sandbox_id >= stop))
                .collect();
            let reads: Vec<(SandboxId, String, String)> = chunk
                .iter()
                .filter(|candidate| candidate.kind == OrphanKind::Normal)
                .map(|candidate| {
                    (
                        candidate.sandbox_id,
                        candidate.pod_namespace.clone(),
                        candidate.pod_name.clone(),
                    )
                })
                .collect();
            let presence = &self.presence;
            let statuses: HashMap<SandboxId, PodPresenceStatus> = futures_util::stream::iter(reads)
                .map(|(sandbox_id, pod_namespace, pod_name)| async move {
                    let status = presence.check_pod_in(&pod_namespace, &pod_name).await;
                    (sandbox_id, status)
                })
                .buffer_unordered(POD_READ_CONCURRENCY)
                .collect()
                .await;
            for candidate in chunk {
                if stop_at.is_some_and(|stop| candidate.sandbox_id >= stop) {
                    continue;
                }
                let sandbox_id = candidate.sandbox_id;
                // A read-ahead answer stands when it says the pod is gone,
                // which the lost write guards on its own, or that it couldn't
                // be read, which defers the row for this sweep: reading that
                // again here would cost up to a read's timeout per row in a
                // batch the tick's time bound can't stop. An answer that the
                // pod exists in some form is read again now, cache first, so
                // the plan and its write act on the pod as it is when the row
                // is evaluated.
                let status = match statuses.get(&sandbox_id).copied() {
                    Some(status @ (PodPresenceStatus::Missing | PodPresenceStatus::Unknown)) => {
                        Some(status)
                    }
                    Some(_) => Some(
                        self.presence
                            .check_pod_in(&candidate.pod_namespace, &candidate.pod_name)
                            .await,
                    ),
                    None => None,
                };
                report.scanned += 1;
                match self
                    .evaluate_candidate(
                        candidate,
                        status,
                        now,
                        report,
                        active_quarantines,
                        &mut lost_writes,
                    )
                    .await
                {
                    Evaluated::Done => {}
                    Evaluated::Lost => outcome.lost += 1,
                    Evaluated::LostNotAdmitted => {
                        report.lost_rate_limited += 1;
                        reconciler_metrics::rows_skipped("lost_rate_limited", 1);
                        if extra {
                            stop_at = Some(sandbox_id);
                        }
                    }
                }
            }
        }

        // The batch's lost writes, a few at a time: each is a guarded
        // transaction on its own row, so the order between them doesn't
        // matter, and together they no longer cost their round trips in turn.
        // Their budget was reserved as they were queued, and only a write
        // that gives its row up spends it.
        if !lost_writes.is_empty() {
            let sink = &self.sink;
            let written: Vec<_> = futures_util::stream::iter(lost_writes)
                .map(|write| async move {
                    let result = sink
                        .mark_lost(
                            write.candidate.sandbox_id,
                            write.guard.clone(),
                            &write.candidate.pod_namespace,
                        )
                        .await;
                    (write, result)
                })
                .buffer_unordered(LOST_WRITE_CONCURRENCY)
                .collect()
                .await;
            let mut ignored_quarantines = 0;
            for (write, result) in written {
                if let Evaluated::Lost = self.record_live_outcome(
                    &write.candidate,
                    write.reason,
                    write.pod_evidence,
                    LiveStep::MarkLost,
                    result,
                    now,
                    report,
                    &mut ignored_quarantines,
                ) {
                    outcome.lost += 1;
                }
            }
        }
        if let Some(stop) = stop_at {
            self.scan_after = ids
                .iter()
                .copied()
                .filter(|id| *id < stop)
                .max()
                .or(batch_after);
            outcome.rewound = true;
        }
        outcome
    }

    /// `presence` is the batch's read of the candidate's pod, for a
    /// pod-name candidate.
    async fn evaluate_candidate(
        &mut self,
        candidate: OrphanCandidate,
        presence: Option<PodPresenceStatus>,
        now: Instant,
        report: &mut TickReport,
        active_quarantines: &mut u32,
        lost_writes: &mut Vec<LostWrite>,
    ) -> Evaluated {
        let (pod_evidence, gone) = match candidate.kind {
            OrphanKind::LegacyDeleting => (PodEvidence::NotApplicable, PodGone::Unconfirmed),
            OrphanKind::Normal => match presence.unwrap_or(PodPresenceStatus::Unknown) {
                PodPresenceStatus::Present => {
                    report.pod_present += 1;
                    self.first_missing_at.remove(&candidate.sandbox_id);
                    return Evaluated::Done;
                }
                PodPresenceStatus::TerminalSucceeded => {
                    report.pod_unready += 1;
                    (PodEvidence::TerminalSucceeded, PodGone::Terminal)
                }
                PodPresenceStatus::TerminalFailed => {
                    report.pod_unready += 1;
                    (PodEvidence::TerminalFailed, PodGone::Terminal)
                }
                PodPresenceStatus::Preempted { .. } => {
                    report.pod_unready += 1;
                    (PodEvidence::Preempted, PodGone::Preempted)
                }
                PodPresenceStatus::Unready => {
                    report.pod_unready += 1;
                    (PodEvidence::Unready, PodGone::Unconfirmed)
                }
                PodPresenceStatus::Missing => (PodEvidence::Missing, PodGone::Absent),
                PodPresenceStatus::Unknown => {
                    report.pod_unknown += 1;
                    reconciler_metrics::rows_skipped("pod_presence_unknown", 1);
                    return Evaluated::Done;
                }
            },
            OrphanKind::Forgotten => (PodEvidence::NotApplicable, PodGone::Unconfirmed),
        };
        // With the lost outcome off, no pod evidence admits it.
        let gone = if self.config.max_lost_per_minute == 0 {
            PodGone::Unconfirmed
        } else {
            gone
        };

        // Every candidate needs the repeated-observation grace before a
        // guarded mutation, except one the plan gives up as lost: that write
        // rests on the apiserver's answer instead, so a candidate whose pod
        // evidence admits it is planned on its first sighting too.
        let grace_elapsed = self.observe_missing(&candidate, now);
        let lost_admitted = gone != PodGone::Unconfirmed;
        if !grace_elapsed && !lost_admitted {
            report.within_grace += 1;
            return Evaluated::Done;
        }
        if !lost_admitted && self.rate_limited() {
            report.rate_limited += 1;
            reconciler_metrics::rows_skipped("rate_limited", 1);
            return Evaluated::Done;
        }

        let reason = candidate.kind.classification_reason();
        let guard = match candidate.kind {
            OrphanKind::Normal => ClassifyGuard::PodName {
                name: candidate.pod_name.clone(),
                uid: candidate.pod_uid.clone(),
                gone,
            },
            OrphanKind::Forgotten => ClassifyGuard::Forgotten,
            OrphanKind::LegacyDeleting => ClassifyGuard::LegacyDeleting {
                pod_name: non_empty_string(candidate.pod_name.clone()),
            },
        };
        let plan = match self
            .sink
            .plan_orphan(candidate.sandbox_id, guard.clone())
            .await
        {
            Ok(Some(plan)) => plan,
            Ok(None) => {
                report.skipped_terminal += 1;
                self.first_missing_at.remove(&candidate.sandbox_id);
                return Evaluated::Done;
            }
            Err(err) => {
                tracing::warn!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %candidate.pod_name,
                    error = %err,
                    "reconciler disposition planning failed; will retry when the sweep reaches it again"
                );
                reconciler_metrics::rows_failed(
                    reconciler_metrics::FailedStep::Plan,
                    if self.config.dry_run {
                        reconciler_metrics::Mode::DryRun
                    } else {
                        reconciler_metrics::Mode::Live
                    },
                );
                return Evaluated::Done;
            }
        };

        if plan.disposition == OrphanDisposition::MarkLost {
            return self
                .give_up_lost(
                    candidate,
                    guard,
                    plan,
                    reason,
                    pod_evidence,
                    now,
                    report,
                    lost_writes,
                )
                .await;
        }
        if !grace_elapsed {
            report.within_grace += 1;
            return Evaluated::Done;
        }
        if self.rate_limited() {
            report.rate_limited += 1;
            reconciler_metrics::rows_skipped("rate_limited", 1);
            return Evaluated::Done;
        }

        if !matches!(plan.disposition, OrphanDisposition::Defer(_)) {
            self.planned_this_sweep = self.planned_this_sweep.saturating_add(1);
        }
        let plans_quarantine = matches!(plan.disposition, OrphanDisposition::QuarantineAmbiguous);
        if plans_quarantine {
            self.planned_quarantines_this_sweep =
                self.planned_quarantines_this_sweep.saturating_add(1);
            let quarantine_percentage_exceeded = self.config.max_quarantine_percentage == 0
                || (self.planned_this_sweep >= QUARANTINE_PERCENTAGE_MIN_PLANS
                    && u64::from(self.planned_quarantines_this_sweep) * 100
                        > u64::from(self.planned_this_sweep)
                            * u64::from(self.config.max_quarantine_percentage));
            if self.new_quarantines_this_sweep >= self.config.max_new_quarantines_per_sweep
                || *active_quarantines >= self.config.max_active_quarantines
                || quarantine_percentage_exceeded
            {
                self.circuit_open = true;
            }
        }
        let quarantine_blocked = plans_quarantine && self.circuit_open;

        if self.config.dry_run {
            tracing::debug!(
                sandbox_id = %candidate.sandbox_id,
                pod_name = %candidate.pod_name,
                reason = %reason,
                from_lifecycle = %plan.from_lifecycle,
                disposition = ?plan.disposition,
                pod_evidence = %pod_evidence,
                "reconciler dry-run planned orphaned sandbox disposition"
            );
            reconciler_metrics::rows_classified(
                reason,
                if quarantine_blocked {
                    ClassificationOutcome::QuarantineBlocked
                } else {
                    plan.disposition.metric_outcome()
                },
                reconciler_metrics::Mode::DryRun,
                plan.from_lifecycle,
                pod_evidence,
            );
            if let OrphanDisposition::Defer(defer_reason) = plan.disposition {
                reconciler_metrics::rows_deferred(
                    defer_reason.as_str(),
                    reconciler_metrics::Mode::DryRun,
                );
            }
            report.dry_run_classified += 1;
            if quarantine_blocked {
                report.circuit_breaker += 1;
                reconciler_metrics::rows_skipped("circuit_breaker", 1);
            } else if plans_quarantine {
                *active_quarantines = active_quarantines.saturating_add(1);
                self.new_quarantines_this_sweep = self.new_quarantines_this_sweep.saturating_add(1);
            }
            if !matches!(plan.disposition, OrphanDisposition::Defer(_)) {
                self.first_missing_at.remove(&candidate.sandbox_id);
            }
            return Evaluated::Done;
        }

        if quarantine_blocked {
            reconciler_metrics::rows_classified(
                reason,
                ClassificationOutcome::QuarantineBlocked,
                reconciler_metrics::Mode::Live,
                plan.from_lifecycle,
                pod_evidence,
            );
            report.circuit_breaker += 1;
            reconciler_metrics::rows_skipped("circuit_breaker", 1);
            return Evaluated::Done;
        }

        let outcome = self.sink.classify_orphan(candidate.sandbox_id, guard).await;
        self.record_live_outcome(
            &candidate,
            reason,
            pod_evidence,
            LiveStep::Classify,
            outcome,
            now,
            report,
            active_quarantines,
        )
    }

    /// The lost disposition's own path: its own budget, no grace, and no
    /// part in the quarantine breakers. A row is admitted only while the
    /// budget, counting the writes already queued, has room and the tick is
    /// inside `TICK_TIME_BUDGET`, so no row is admitted on pod evidence older
    /// than that. A terminal pod the cache reported is re-read from the
    /// apiserver first, in the recorded namespace; a missing pod was already
    /// read there. A live write is queued on `lost_writes`, with its budget
    /// reserved, for the batch to run.
    #[expect(
        clippy::too_many_arguments,
        reason = "the candidate's evaluation state, passed through from evaluate_candidate"
    )]
    async fn give_up_lost(
        &mut self,
        candidate: OrphanCandidate,
        guard: ClassifyGuard,
        plan: OrphanPlan,
        reason: ClassificationReason,
        pod_evidence: PodEvidence,
        now: Instant,
        report: &mut TickReport,
        lost_writes: &mut Vec<LostWrite>,
    ) -> Evaluated {
        let budget_spent = self.lost_history.len().saturating_add(lost_writes.len())
            >= usize::try_from(self.config.max_lost_per_minute).unwrap_or(usize::MAX);
        let out_of_time = (self.clock)().saturating_duration_since(now) >= TICK_TIME_BUDGET;
        if budget_spent || out_of_time {
            return Evaluated::LostNotAdmitted;
        }
        if matches!(
            guard,
            ClassifyGuard::PodName {
                gone: PodGone::Terminal | PodGone::Preempted,
                ..
            }
        ) {
            match self
                .presence
                .confirm_pod(&candidate.pod_namespace, &candidate.pod_name)
                .await
            {
                PodPresenceStatus::Missing
                | PodPresenceStatus::TerminalSucceeded
                | PodPresenceStatus::TerminalFailed
                | PodPresenceStatus::Preempted { .. } => {}
                PodPresenceStatus::Unknown => {
                    report.pod_unknown += 1;
                    reconciler_metrics::rows_skipped("pod_presence_unknown", 1);
                    return Evaluated::Done;
                }
                // The apiserver holds the pod alive, running or not yet
                // ready, so a later sighting of it not present starts a new
                // grace window.
                PodPresenceStatus::Present => {
                    report.pod_present += 1;
                    self.first_missing_at.remove(&candidate.sandbox_id);
                    return Evaluated::Done;
                }
                PodPresenceStatus::Unready => {
                    report.pod_unready += 1;
                    self.first_missing_at.remove(&candidate.sandbox_id);
                    return Evaluated::Done;
                }
            }
        }

        if self.config.dry_run {
            tracing::debug!(
                sandbox_id = %candidate.sandbox_id,
                pod_name = %candidate.pod_name,
                reason = %reason,
                from_lifecycle = %plan.from_lifecycle,
                disposition = ?plan.disposition,
                pod_evidence = %pod_evidence,
                "reconciler dry-run planned orphaned sandbox disposition"
            );
            reconciler_metrics::rows_classified(
                reason,
                ClassificationOutcome::Lost,
                reconciler_metrics::Mode::DryRun,
                plan.from_lifecycle,
                pod_evidence,
            );
            report.dry_run_classified += 1;
            // Dry-run spends the lost budget as live would, so it reports the
            // pace a live run would give up rows at.
            self.lost_history.push_back(now);
            self.first_missing_at.remove(&candidate.sandbox_id);
            return Evaluated::Lost;
        }

        lost_writes.push(LostWrite {
            candidate,
            guard,
            reason,
            pod_evidence,
        });
        Evaluated::Done
    }

    /// Log, count and remember a live classification's outcome.
    #[expect(
        clippy::too_many_arguments,
        reason = "the candidate's evaluation state, passed through from evaluate_candidate"
    )]
    fn record_live_outcome(
        &mut self,
        candidate: &OrphanCandidate,
        reason: ClassificationReason,
        pod_evidence: PodEvidence,
        step: LiveStep,
        outcome: Result<ClassifyOutcome, OrphanClassifyError>,
        now: Instant,
        report: &mut TickReport,
        active_quarantines: &mut u32,
    ) -> Evaluated {
        match outcome {
            Ok(ClassifyOutcome::Deleted {
                from_lifecycle,
                reason: delete_reason,
            }) => {
                tracing::info!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %candidate.pod_name,
                    reason = %reason,
                    delete_reason = %delete_reason,
                    from_lifecycle = %from_lifecycle,
                    "reconciler finalized orphaned sandbox deletion"
                );
                reconciler_metrics::rows_classified(
                    reason,
                    ClassificationOutcome::Deleted,
                    reconciler_metrics::Mode::Live,
                    from_lifecycle,
                    pod_evidence,
                );
                report.deleted += 1;
                self.first_missing_at.remove(&candidate.sandbox_id);
                self.action_history.push_back(now);
            }
            Ok(ClassifyOutcome::RecoveredSuspended { from_lifecycle }) => {
                tracing::info!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %candidate.pod_name,
                    reason = %reason,
                    from_lifecycle = %from_lifecycle,
                    "reconciler recovered orphaned sandbox to suspended"
                );
                reconciler_metrics::rows_classified(
                    reason,
                    ClassificationOutcome::Suspended,
                    reconciler_metrics::Mode::Live,
                    from_lifecycle,
                    pod_evidence,
                );
                report.recovered_suspended += 1;
                self.first_missing_at.remove(&candidate.sandbox_id);
                self.action_history.push_back(now);
            }
            Ok(ClassifyOutcome::Quarantined { from_lifecycle }) => {
                tracing::warn!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %candidate.pod_name,
                    reason = %reason,
                    from_lifecycle = %from_lifecycle,
                    "reconciler quarantined orphaned sandbox with no current durable artifact"
                );
                reconciler_metrics::rows_classified(
                    reason,
                    ClassificationOutcome::Quarantined,
                    reconciler_metrics::Mode::Live,
                    from_lifecycle,
                    pod_evidence,
                );
                report.quarantined += 1;
                *active_quarantines = active_quarantines.saturating_add(1);
                self.new_quarantines_this_sweep = self.new_quarantines_this_sweep.saturating_add(1);
                self.first_missing_at.remove(&candidate.sandbox_id);
                self.action_history.push_back(now);
            }
            Ok(ClassifyOutcome::Lost { from_lifecycle }) => {
                tracing::info!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %candidate.pod_name,
                    reason = %reason,
                    pod_evidence = %pod_evidence,
                    from_lifecycle = %from_lifecycle,
                    "reconciler gave up orphaned sandbox as lost"
                );
                reconciler_metrics::rows_classified(
                    reason,
                    ClassificationOutcome::Lost,
                    reconciler_metrics::Mode::Live,
                    from_lifecycle,
                    pod_evidence,
                );
                report.lost += 1;
                self.first_missing_at.remove(&candidate.sandbox_id);
                self.lost_history.push_back(now);
                return Evaluated::Lost;
            }
            Ok(ClassifyOutcome::Deferred {
                from_lifecycle,
                reason: defer_reason,
            }) => {
                tracing::info!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %candidate.pod_name,
                    reason = %reason,
                    defer_reason = %defer_reason,
                    from_lifecycle = %from_lifecycle,
                    "reconciler deferred orphaned sandbox disposition"
                );
                reconciler_metrics::rows_classified(
                    reason,
                    ClassificationOutcome::Deferred,
                    reconciler_metrics::Mode::Live,
                    from_lifecycle,
                    pod_evidence,
                );
                reconciler_metrics::rows_deferred(
                    defer_reason.as_str(),
                    reconciler_metrics::Mode::Live,
                );
                report.deferred += 1;
            }
            Ok(ClassifyOutcome::SkippedTerminal) => {
                tracing::info!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %candidate.pod_name,
                    "reconciler skipped orphaned sandbox because row is already terminal"
                );
                report.skipped_terminal += 1;
                self.first_missing_at.remove(&candidate.sandbox_id);
            }
            Err(err) => {
                let (operation, failed_step) = match step {
                    LiveStep::Classify => {
                        ("classify_orphan", reconciler_metrics::FailedStep::Classify)
                    }
                    LiveStep::MarkLost => ("mark_lost", reconciler_metrics::FailedStep::MarkLost),
                };
                tracing::warn!(
                    sandbox_id = %candidate.sandbox_id,
                    pod_name = %candidate.pod_name,
                    operation,
                    error = %err,
                    "reconciler live write failed; will retry when the sweep reaches it again"
                );
                reconciler_metrics::rows_failed(failed_step, reconciler_metrics::Mode::Live);
            }
        }
        Evaluated::Done
    }

    /// Whether the rate-limit window holds a full budget of actions.
    fn rate_limited(&self) -> bool {
        self.action_history.len()
            >= usize::try_from(self.config.max_classifications_per_minute).unwrap_or(usize::MAX)
    }

    /// Whether the lost outcome's window holds a full budget of give-ups.
    fn lost_rate_limited(&self) -> bool {
        self.lost_history.len()
            >= usize::try_from(self.config.max_lost_per_minute).unwrap_or(usize::MAX)
    }

    /// Updates `first_missing_at` for `candidate` and returns true iff the
    /// grace period has elapsed (caller may proceed to classify). The clock
    /// resets when *either* `pod_name` or `pod_uid` changes since the
    /// last observation — this catches both new-generation pods (different
    /// pod_name) and same-generation recreations by `ensure_pod_exists`
    /// (same pod_name, different pod_uid). For `OrphanKind::Forgotten`,
    /// pod_name is empty and pod_uid is None.
    fn observe_missing(&mut self, candidate: &OrphanCandidate, now: Instant) -> bool {
        let first_seen = match self.first_missing_at.get(&candidate.sandbox_id) {
            Some((pod, uid, t)) if pod == &candidate.pod_name && uid == &candidate.pod_uid => *t,
            _ => {
                self.first_missing_at.insert(
                    candidate.sandbox_id,
                    (candidate.pod_name.clone(), candidate.pod_uid.clone(), now),
                );
                now
            }
        };
        now.duration_since(first_seen) >= self.config.grace_period
    }
}

/// What one batch did, for the tick's decision to list another.
#[derive(Debug, Default)]
struct BatchOutcome {
    /// Rows given up as lost, or planned so in dry-run.
    lost: u32,
    /// A row planned lost wasn't admitted in an extra batch, and the cursor
    /// went back before it.
    rewound: bool,
}

/// Which live sink call an outcome came from, for its failure's step.
#[derive(Debug, Clone, Copy)]
enum LiveStep {
    Classify,
    MarkLost,
}

/// A lost write a batch queued, with what recording its outcome needs.
struct LostWrite {
    candidate: OrphanCandidate,
    guard: ClassifyGuard,
    reason: ClassificationReason,
    pod_evidence: PodEvidence,
}

/// What evaluating one candidate came to, as far as the batch cares.
enum Evaluated {
    Done,
    /// Given up as lost, or planned so in dry-run.
    Lost,
    /// Planned lost but not admitted, with the lost budget spent or the
    /// tick's time bound passed: nothing was done.
    LostNotAdmitted,
}

/// Real `PodPresence` backed by the Kubernetes substrate's reflector cache.
pub struct ReflectorPresence {
    substrate: Arc<KubernetesSubstrate>,
}

impl ReflectorPresence {
    pub fn new(substrate: Arc<KubernetesSubstrate>) -> Self {
        Self { substrate }
    }
}

impl PodPresence for ReflectorPresence {
    async fn check_pod(&self, pod_name: &str) -> PodPresenceStatus {
        if let Some(pod) = self.substrate.lookup_sandbox_pod(pod_name) {
            return classify_pod_presence(&pod);
        }
        match self.substrate.read_sandbox_pod(pod_name).await {
            Ok(Some(pod)) => classify_pod_presence(&pod),
            Ok(None) => PodPresenceStatus::Missing,
            Err(err) => {
                tracing::warn!(
                    pod_name,
                    error = %err,
                    "reconciler could not confirm pod presence"
                );
                PodPresenceStatus::Unknown
            }
        }
    }

    async fn check_pod_in(&self, pod_namespace: &str, pod_name: &str) -> PodPresenceStatus {
        if no_recorded_namespace(pod_namespace, pod_name) {
            return PodPresenceStatus::Unknown;
        }
        // The cache holds only labelled pods in the configured namespace, so
        // a hit there proves a pod exists and a miss proves nothing. A pod of
        // the name in that namespace says nothing about another one.
        if pod_namespace == self.substrate.k8s.sandbox_namespace
            && let Some(pod) = self.substrate.lookup_sandbox_pod(pod_name)
        {
            return classify_pod_presence(&pod);
        }
        self.confirm_pod(pod_namespace, pod_name).await
    }

    async fn confirm_pod(&self, pod_namespace: &str, pod_name: &str) -> PodPresenceStatus {
        if no_recorded_namespace(pod_namespace, pod_name) {
            return PodPresenceStatus::Unknown;
        }
        match tokio::time::timeout(
            POD_READ_TIMEOUT,
            self.substrate
                .read_sandbox_pod_uncached_in_namespace(pod_namespace, pod_name),
        )
        .await
        {
            Ok(Ok(Some(pod))) => classify_pod_presence(&pod),
            Ok(Ok(None)) => PodPresenceStatus::Missing,
            Ok(Err(err)) => {
                tracing::warn!(
                    pod_namespace,
                    pod_name,
                    error = %err,
                    "reconciler could not confirm pod presence"
                );
                PodPresenceStatus::Unknown
            }
            Err(_) => {
                tracing::warn!(
                    pod_namespace,
                    pod_name,
                    timeout_secs = POD_READ_TIMEOUT.as_secs(),
                    "reconciler pod read timed out"
                );
                PodPresenceStatus::Unknown
            }
        }
    }
}

/// Whether `pod_namespace` is blank: a read in no namespace can't prove the
/// pod absent, nor can the cache answer for it.
fn no_recorded_namespace(pod_namespace: &str, pod_name: &str) -> bool {
    let blank = pod_namespace.trim().is_empty();
    if blank {
        tracing::warn!(
            pod_name,
            "reconciler has no recorded namespace to read the pod in"
        );
    }
    blank
}

pub(crate) fn classify_pod_presence(pod: &SandboxPodView) -> PodPresenceStatus {
    // Check preemption before deletion: Kueue sets `DisruptionTarget=True`
    // (`TerminationByKueue`) and deletes the pod simultaneously, so a
    // preempted pod is commonly observed with `deletionTimestamp` already set.
    if pod.is_preempted() {
        return PodPresenceStatus::Preempted {
            terminal_failed: pod.phase() == Some("Failed") && pod_all_containers_terminated(pod),
        };
    }
    if pod.is_deleting() {
        return PodPresenceStatus::Unready;
    }

    if pod.phase() == Some("Running") && pod.pod_ip().is_some() {
        return PodPresenceStatus::Present;
    }
    match pod.phase() {
        Some("Succeeded") if pod_all_containers_terminated(pod) => {
            PodPresenceStatus::TerminalSucceeded
        }
        Some("Failed") if pod_all_containers_terminated(pod) => PodPresenceStatus::TerminalFailed,
        _ => PodPresenceStatus::Unready,
    }
}

/// Every app, init and ephemeral container has terminated, and there is at
/// least one app container status to say so.
fn pod_all_containers_terminated(pod: &SandboxPodView) -> bool {
    let statuses = pod.container_statuses();
    !statuses.containers.is_empty() && statuses.all().all(|state| state.terminated.is_some())
}

/// Real `OrphanActionSink` that joins the candidate scan against
/// `sandbox_k8s_executions` and classifies missing executions against durable
/// artifact evidence.
pub struct SubstrateActionSink {
    pool: Db,
    pod_cleaner: Option<Arc<dyn ProjectionPodCleaner>>,
    /// The lost outcome's idle period, bound into every pod-name plan.
    lost_idle_secs: i64,
}

impl SubstrateActionSink {
    pub fn new(
        pool: impl Into<Db>,
        substrate: Arc<KubernetesSubstrate>,
        lost_idle: Duration,
    ) -> Self {
        Self {
            pool: pool.into(),
            pod_cleaner: Some(substrate),
            lost_idle_secs: duration_secs(lost_idle),
        }
    }

    #[cfg(test)]
    fn new_without_substrate(pool: impl Into<Db>) -> Self {
        Self {
            pool: pool.into(),
            pod_cleaner: None,
            lost_idle_secs: duration_secs(DEFAULT_LOST_IDLE),
        }
    }

    #[cfg(test)]
    fn new_with_pod_cleaner(
        pool: impl Into<Db>,
        pod_cleaner: Arc<dyn ProjectionPodCleaner>,
    ) -> Self {
        Self {
            pool: pool.into(),
            pod_cleaner: Some(pod_cleaner),
            lost_idle_secs: duration_secs(DEFAULT_LOST_IDLE),
        }
    }

    #[cfg(test)]
    fn with_lost_idle(mut self, lost_idle: Duration) -> Self {
        self.lost_idle_secs = duration_secs(lost_idle);
        self
    }
}

fn duration_secs(duration: Duration) -> i64 {
    i64::try_from(duration.as_secs()).unwrap_or(i64::MAX)
}

#[async_trait::async_trait]
trait ProjectionPodCleaner: Send + Sync {
    /// The namespace [`Self::delete_projection_pod`] deletes in.
    fn namespace(&self) -> &str;

    /// Deletes the pod `name`, only while its UID is `expected_uid` when one
    /// is given.
    async fn delete_projection_pod(
        &self,
        name: &str,
        expected_uid: Option<&PodUid>,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError>;
}

#[async_trait::async_trait]
impl ProjectionPodCleaner for KubernetesSubstrate {
    fn namespace(&self) -> &str {
        &self.k8s.sandbox_namespace
    }

    async fn delete_projection_pod(
        &self,
        name: &str,
        expected_uid: Option<&PodUid>,
    ) -> Result<K8sBlockingDeleteOutcome, K8sBlockingDeleteError> {
        match expected_uid {
            Some(uid) => {
                self.delete_sandbox_pod_for_projection_cleanup_if_uid(name, uid)
                    .await
            }
            None => self.delete_sandbox_pod_for_projection_cleanup(name).await,
        }
    }
}

impl OrphanActionSink for SubstrateActionSink {
    async fn list_candidates(
        &self,
        batch_size: u32,
        after_sandbox_id: Option<SandboxId>,
        upper_bound: SandboxId,
    ) -> Result<Vec<OrphanCandidate>, DbError> {
        let limit = i64::from(batch_size);
        let rows = self
            .list_candidates_after(after_sandbox_id, upper_bound, limit)
            .await?;

        rows.into_iter()
            .map(|row| {
                let orphan::OrphanCandidateRow {
                    sandbox_id,
                    pod_name,
                    pod_namespace,
                    pod_uid,
                    lifecycle,
                } = row;
                let kind = if lifecycle == SandboxLifecycle::Deleting {
                    OrphanKind::LegacyDeleting
                } else if pod_name.is_none() {
                    OrphanKind::Forgotten
                } else {
                    OrphanKind::Normal
                };
                Ok(OrphanCandidate {
                    sandbox_id,
                    pod_name: pod_name.unwrap_or_default(),
                    pod_namespace: pod_namespace.unwrap_or_default(),
                    pod_uid,
                    kind,
                    lifecycle,
                })
            })
            .collect()
    }

    async fn current_max_sandbox_id(&self) -> Result<Option<SandboxId>, DbError> {
        pplx_space_sandbox_store::sandbox_id_bounds::newest_managed_by(
            &self.pool,
            SubstrateKind::Kubernetes,
        )
        .await
        .map_err(|pplx_space_sandbox_store::SandboxStoreError::Database(error)| error)
    }

    async fn classify_orphan(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
    ) -> Result<ClassifyOutcome, OrphanClassifyError> {
        let guard_reason = match &guard {
            ClassifyGuard::PodName { .. } => "orphaned_missing_pod",
            ClassifyGuard::Forgotten => "orphaned_forgotten_execution",
            ClassifyGuard::LegacyDeleting { .. } => "orphaned_legacy_deleting",
        };
        let mut tx = self.pool.begin().await?;
        let Some(plan) =
            plan_orphan_in_tx(&mut tx, sandbox_id, &guard, self.lost_idle_secs).await?
        else {
            tx.rollback().await?;
            return Ok(ClassifyOutcome::SkippedTerminal);
        };

        if let OrphanDisposition::Defer(reason) = plan.disposition {
            tx.rollback().await?;
            return Ok(ClassifyOutcome::Deferred {
                from_lifecycle: plan.from_lifecycle,
                reason,
            });
        }

        if let OrphanDisposition::FinalizeDelete(delete_reason) = plan.disposition {
            let from_lifecycle = plan.from_lifecycle;
            tx.rollback().await?;
            // Abandoned creates fence pod deletion by the recorded UID so a
            // concurrent replacement pod under the same name is never deleted.
            // If that fenced delete returns `PreconditionFailed`, the recorded
            // UID is already absent and the replacement was left untouched; let
            // `finalize_tx` re-verify the DB row (UID + materialization lease)
            // so a live replacement aborts finalization while a stale/superseded
            // abandoned create finishes cleanup instead of deferring forever.
            let allow_superseded_uid = delete_reason == OrphanDeleteReason::AbandonedCreate;
            if !self
                .delete_observed_pod_with_options(
                    sandbox_id,
                    &guard,
                    guard_reason,
                    guard.observed_pod_uid(),
                    allow_superseded_uid,
                )
                .await
            {
                return Ok(ClassifyOutcome::Deferred {
                    from_lifecycle,
                    reason: OrphanDeferReason::PodCleanupUnconfirmed,
                });
            }

            // Pod cleanup cannot run while holding the sandbox row lock.
            // Re-plan after cleanup so a concurrent lifecycle/execution
            // change prevents finalization rather than deleting fresh state.
            let mut finalize_tx = self.pool.begin().await?;
            let Some(final_plan) =
                plan_orphan_in_tx(&mut finalize_tx, sandbox_id, &guard, self.lost_idle_secs)
                    .await?
            else {
                finalize_tx.rollback().await?;
                return Ok(ClassifyOutcome::SkippedTerminal);
            };
            let OrphanDisposition::FinalizeDelete(final_delete_reason) = final_plan.disposition
            else {
                finalize_tx.rollback().await?;
                return Ok(ClassifyOutcome::SkippedTerminal);
            };
            delete_with_dependents(&mut finalize_tx, sandbox_id).await?;
            finalize_tx.commit().await?;
            emit_orphan_reconcile_event(
                sandbox_id,
                SandboxEventType::DeleteCompleted,
                guard_reason,
                details_for_guard(&guard)
                    .with_from_state(final_plan.from_lifecycle.as_str())
                    .with_to_state("deleted")
                    .result(final_delete_reason.as_str()),
            );
            return Ok(ClassifyOutcome::Deleted {
                from_lifecycle: final_plan.from_lifecycle,
                reason: final_delete_reason,
            });
        }

        // Only `mark_lost` gives a row up, through the reconciler's lost
        // path with its budget and pod re-read. A row that crossed into the
        // lost disposition since its advisory plan waits for that path.
        if plan.disposition == OrphanDisposition::MarkLost {
            tx.rollback().await?;
            return Ok(ClassifyOutcome::Deferred {
                from_lifecycle: plan.from_lifecycle,
                reason: OrphanDeferReason::LostPlanChanged,
            });
        }

        if matches!(plan.disposition, OrphanDisposition::RecoverSuspended)
            && let Some(row) = orphan::recover_orphan_to_suspended(
                &mut tx,
                sandbox_id,
                ORPHAN_RECONCILER_STOP_LIFECYCLES,
                &guard.store_guard(self.lost_idle_secs),
            )
            .await?
        {
            // Node assignment retired ⇒ no node owns this sandbox's desired
            // state until a later restore re-places it (which enqueues fresh
            // refs). Drop the old node's queue ref/condition in the same
            // transaction — same rule as the quarantine branch below.
            delete_reconcile_state_for_elements(
                &mut tx,
                &[ReconcileElementRef::sandbox_desired_state(sandbox_id)],
            )
            .await?;
            tx.commit().await?;
            let result = if row.clear_marker() {
                "marker_cleared"
            } else {
                "artifact_current"
            };
            let mut details = details_for_guard(&guard)
                .with_from_state(row.from_lifecycle.as_str())
                .with_to_state("suspended")
                .result(result);
            if let Some(node_id) = row.active_node_id {
                details = details.source_node_id(node_id.to_string());
            }
            emit_orphan_reconcile_event(
                sandbox_id,
                SandboxEventType::LifecycleRevertedToSuspended,
                guard_reason,
                details,
            );
            self.delete_observed_pod(sandbox_id, &guard, guard_reason, None)
                .await;
            return Ok(ClassifyOutcome::RecoveredSuspended {
                from_lifecycle: row.from_lifecycle,
            });
        }

        if matches!(plan.disposition, OrphanDisposition::QuarantineAmbiguous)
            && let Some(row) = orphan::quarantine_orphan(
                &mut tx,
                sandbox_id,
                ORPHAN_RECONCILER_STOP_LIFECYCLES,
                &guard.store_guard(self.lost_idle_secs),
            )
            .await?
        {
            // The quarantine retired the old node assignment, so no node
            // owns this sandbox's desired state any more. Drop the queue
            // ref/condition in the same transaction so the old node stops
            // retrying a poison ref that can never converge.
            delete_reconcile_state_for_elements(
                &mut tx,
                &[ReconcileElementRef::sandbox_desired_state(sandbox_id)],
            )
            .await?;
            let quarantine_id = Uuid::now_v7();
            let history_id = Uuid::now_v7();
            let evidence = quarantine_evidence(&guard, row.active_node_id);
            let (reason_code, reason_message) = quarantine_reason(&guard);
            let quarantine = OrphanQuarantine {
                sandbox_id,
                quarantine_id,
                source: SandboxQuarantineSource::ClusterController,
                reason_code,
                reason_message,
                next_action: SandboxQuarantineNextAction::RequiresOperatorAttention,
                evidence: &evidence,
            };
            orphan_quarantine::upsert_state(
                &mut tx,
                &quarantine,
                row.from_lifecycle,
                row.active_node_id,
            )
            .await?;
            orphan_quarantine::insert_history(
                &mut tx,
                &quarantine,
                history_id,
                SandboxQuarantineHistoryAction::EnteredQuarantine,
            )
            .await?;

            tx.commit().await?;
            let mut details = details_for_guard(&guard)
                .with_from_state(row.from_lifecycle.as_str())
                .with_to_state("quarantined");
            if let Some(node_id) = row.active_node_id {
                details = details.source_node_id(node_id.to_string());
            }
            emit_orphan_reconcile_event(
                sandbox_id,
                SandboxEventType::SandboxQuarantined,
                guard_reason,
                details,
            );
            self.delete_observed_pod(sandbox_id, &guard, guard_reason, None)
                .await;
            return Ok(ClassifyOutcome::Quarantined {
                from_lifecycle: row.from_lifecycle,
            });
        }

        tx.rollback().await?;
        Ok(ClassifyOutcome::SkippedTerminal)
    }

    async fn plan_orphan(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
    ) -> Result<Option<OrphanPlan>, OrphanClassifyError> {
        // One statement on the pool: it locks nothing and nothing acts on it
        // in its transaction, so a transaction around it would add only round
        // trips.
        let Some(row) = orphan::plan::read_plan(
            &self.pool,
            sandbox_id,
            ORPHAN_RECONCILER_STOP_LIFECYCLES,
            &guard.store_guard(self.lost_idle_secs),
        )
        .await?
        else {
            return Ok(None);
        };
        Ok(Some(OrphanPlan {
            from_lifecycle: row.from_lifecycle,
            disposition: decide_disposition(&row, &guard),
        }))
    }

    async fn mark_lost(
        &self,
        sandbox_id: SandboxId,
        guard: ClassifyGuard,
        pod_namespace: &str,
    ) -> Result<ClassifyOutcome, OrphanClassifyError> {
        let mut tx = self.pool.begin().await?;
        let Some(plan) =
            plan_orphan_in_tx(&mut tx, sandbox_id, &guard, self.lost_idle_secs).await?
        else {
            tx.rollback().await?;
            return Ok(ClassifyOutcome::SkippedTerminal);
        };
        match plan.disposition {
            OrphanDisposition::MarkLost => {
                if let ClassifyGuard::PodName {
                    uid,
                    gone: PodGone::Preempted,
                    ..
                } = &guard
                {
                    let from_lifecycle = plan.from_lifecycle;
                    // Confirm preempted pod deletion outside any Postgres
                    // transaction before retiring the execution as `failed`.
                    // A missing cleaner, namespace mismatch, missing pod UID,
                    // or transient delete failure leaves the row untouched so
                    // the next sweep retries rather than stranding a running pod.
                    tx.rollback().await?;
                    let Some(cleaner) = &self.pod_cleaner else {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            pod_namespace,
                            "deferred preempted sandbox without a Kubernetes pod cleaner to confirm pod deletion"
                        );
                        return Ok(ClassifyOutcome::Deferred {
                            from_lifecycle,
                            reason: OrphanDeferReason::PodCleanupUnconfirmed,
                        });
                    };
                    if cleaner.namespace() != pod_namespace {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            pod_namespace,
                            cleaner_namespace = cleaner.namespace(),
                            "deferred preempted sandbox whose pod is outside the namespace the reconciler deletes in"
                        );
                        return Ok(ClassifyOutcome::Deferred {
                            from_lifecycle,
                            reason: OrphanDeferReason::PodCleanupUnconfirmed,
                        });
                    }
                    let Some(uid) = uid else {
                        tracing::warn!(
                            sandbox_id = %sandbox_id,
                            pod_namespace,
                            "deferred preempted sandbox whose execution recorded no pod UID"
                        );
                        return Ok(ClassifyOutcome::Deferred {
                            from_lifecycle,
                            reason: OrphanDeferReason::PodCleanupUnconfirmed,
                        });
                    };
                    if !self
                        .delete_observed_pod(sandbox_id, &guard, PREEMPTED_EVENT_REASON, Some(uid))
                        .await
                    {
                        return Ok(ClassifyOutcome::Deferred {
                            from_lifecycle,
                            reason: OrphanDeferReason::PodCleanupUnconfirmed,
                        });
                    }

                    // Re-plan in a fresh transaction after pod cleanup so a
                    // concurrent lifecycle/execution change is still fenced.
                    let mut finalize_tx = self.pool.begin().await?;
                    let Some(final_plan) = plan_orphan_in_tx(
                        &mut finalize_tx,
                        sandbox_id,
                        &guard,
                        self.lost_idle_secs,
                    )
                    .await?
                    else {
                        finalize_tx.rollback().await?;
                        return Ok(ClassifyOutcome::SkippedTerminal);
                    };
                    return match final_plan.disposition {
                        OrphanDisposition::MarkLost => {
                            self.write_lost(
                                finalize_tx,
                                sandbox_id,
                                final_plan.from_lifecycle,
                                &guard,
                                pod_namespace,
                            )
                            .await
                        }
                        OrphanDisposition::Defer(reason) => {
                            finalize_tx.rollback().await?;
                            Ok(ClassifyOutcome::Deferred {
                                from_lifecycle: final_plan.from_lifecycle,
                                reason,
                            })
                        }
                        _ => {
                            finalize_tx.rollback().await?;
                            Ok(ClassifyOutcome::Deferred {
                                from_lifecycle: final_plan.from_lifecycle,
                                reason: OrphanDeferReason::LostPlanChanged,
                            })
                        }
                    };
                }
                self.write_lost(tx, sandbox_id, plan.from_lifecycle, &guard, pod_namespace)
                    .await
            }
            OrphanDisposition::Defer(reason) => {
                tx.rollback().await?;
                Ok(ClassifyOutcome::Deferred {
                    from_lifecycle: plan.from_lifecycle,
                    reason,
                })
            }
            _ => {
                tx.rollback().await?;
                Ok(ClassifyOutcome::Deferred {
                    from_lifecycle: plan.from_lifecycle,
                    reason: OrphanDeferReason::LostPlanChanged,
                })
            }
        }
    }

    async fn active_quarantine_count(&self) -> Result<u32, OrphanClassifyError> {
        let count = pplx_space_sandbox_store::active_quarantines::count(&self.pool)
            .await
            .map_err(|pplx_space_sandbox_store::SandboxStoreError::Database(error)| error)?;
        Ok(u32::try_from(count).unwrap_or(u32::MAX))
    }
}

impl SubstrateActionSink {
    /// Give the row up as lost in `tx`, whose locked plan decided it, with
    /// the reconcile-queue state and any claimed warm-pool slot it leaves
    /// behind, then report it and delete a terminal pod the reconciler saw.
    async fn write_lost(
        &self,
        mut tx: Tx<'_>,
        sandbox_id: SandboxId,
        planned_from: SandboxLifecycle,
        guard: &ClassifyGuard,
        pod_namespace: &str,
    ) -> Result<ClassifyOutcome, OrphanClassifyError> {
        let store_guard = guard.store_guard(self.lost_idle_secs);
        let maybe_row = if guard.is_preempted() {
            orphan::mark_orphan_preempted(
                &mut tx,
                sandbox_id,
                ORPHAN_RECONCILER_STOP_LIFECYCLES,
                &store_guard,
            )
            .await?
        } else {
            orphan::mark_orphan_lost(
                &mut tx,
                sandbox_id,
                ORPHAN_RECONCILER_STOP_LIFECYCLES,
                &store_guard,
            )
            .await?
        };
        let Some(row) = maybe_row else {
            tx.rollback().await?;
            return Ok(ClassifyOutcome::Deferred {
                from_lifecycle: planned_from,
                reason: OrphanDeferReason::LostPlanChanged,
            });
        };
        // The write retired the node assignment and the active execution, as
        // the other two outcomes do: drop the old node's queue ref and
        // condition, and the pool slot the execution claimed, with it.
        delete_reconcile_state_for_elements(
            &mut tx,
            &[ReconcileElementRef::sandbox_desired_state(sandbox_id)],
        )
        .await?;
        WarmPoolStore::delete_claimed_slots_for_retired_executions(&mut tx, &[sandbox_id]).await?;
        tx.commit().await?;

        let event_reason = if guard.is_preempted() {
            PREEMPTED_EVENT_REASON
        } else {
            LOST_EVENT_REASON
        };
        let mut details = details_for_guard(guard)
            .with_from_state(row.from_lifecycle.as_str())
            .with_to_state("failed")
            .reason(event_reason)
            .trigger(SandboxEventTrigger::System);
        if let Some(node_id) = row.active_node_id {
            details = details.source_node_id(node_id.to_string());
        }
        emit_lost_and_failed(sandbox_id, details, "orphaned_sandboxes");
        // The terminated pod was read in `pod_namespace`, and the cleaner
        // deletes in its own namespace only: it acts when that is where the
        // pod was read, and only on the pod with the execution's recorded UID.
        // Otherwise the pod is left as it is. (Preempted pods are confirmed
        // deleted or deferred before `write_lost` is called.)
        if let ClassifyGuard::PodName {
            uid,
            gone: PodGone::Terminal,
            ..
        } = guard
            && let Some(cleaner) = &self.pod_cleaner
        {
            if cleaner.namespace() != pod_namespace {
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    pod_namespace,
                    "left a lost sandbox's terminated pod outside the namespace the reconciler deletes in"
                );
            } else if let Some(uid) = uid {
                self.delete_observed_pod(sandbox_id, guard, event_reason, Some(uid))
                    .await;
            } else {
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    "left a lost sandbox's terminated pod whose execution recorded no pod UID"
                );
            }
        }
        Ok(ClassifyOutcome::Lost {
            from_lifecycle: row.from_lifecycle,
        })
    }

    /// Returns true only when no cleanup is needed or Kubernetes confirms the
    /// observed pod is absent. Recovery and quarantine use the result only
    /// for telemetry; irreversible database deletion requires confirmation.
    /// With `expected_uid`, only the pod with that UID is deleted.
    async fn delete_observed_pod(
        &self,
        sandbox_id: SandboxId,
        guard: &ClassifyGuard,
        reason: &'static str,
        expected_uid: Option<&PodUid>,
    ) -> bool {
        self.delete_observed_pod_with_options(sandbox_id, guard, reason, expected_uid, false)
            .await
    }

    async fn delete_observed_pod_with_options(
        &self,
        sandbox_id: SandboxId,
        guard: &ClassifyGuard,
        reason: &'static str,
        expected_uid: Option<&PodUid>,
        allow_superseded_uid: bool,
    ) -> bool {
        let Some(pod_cleaner) = &self.pod_cleaner else {
            return true;
        };
        let Some(pod_name) = guard.observed_pod_cleanup_name() else {
            return true;
        };

        match pod_cleaner
            .delete_projection_pod(&pod_name, expected_uid)
            .await
        {
            Ok(K8sBlockingDeleteOutcome::Deleted | K8sBlockingDeleteOutcome::NotFound) => true,
            Ok(K8sBlockingDeleteOutcome::PreconditionFailed) if allow_superseded_uid => {
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    "UID-fenced pod cleanup observed a different pod UID; recorded UID is already absent and replacement pod was left untouched"
                );
                true
            }
            // `PreconditionFailed` comes only from a delete with
            // `expected_uid`: the pod of that name has another UID and was
            // left alone, so the observed pod's cleanup is unconfirmed.
            Ok(
                outcome @ (K8sBlockingDeleteOutcome::TimedOut
                | K8sBlockingDeleteOutcome::ObserveError
                | K8sBlockingDeleteOutcome::PreconditionFailed),
            ) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    result = outcome.as_str(),
                    "reconciler could not confirm stale Kubernetes pod cleanup"
                );
                emit_orphan_reconcile_event(
                    sandbox_id,
                    SandboxEventType::CleanupFailed,
                    reason,
                    details_for_guard(guard)
                        .result(outcome.as_str())
                        .logged_by_caller(),
                );
                false
            }
            Err(err) => {
                tracing::warn!(
                    sandbox_id = %sandbox_id,
                    pod_name = %pod_name,
                    error = %err,
                    "reconciler stale Kubernetes pod cleanup failed"
                );
                emit_orphan_reconcile_event(
                    sandbox_id,
                    SandboxEventType::CleanupFailed,
                    reason,
                    details_for_guard(guard)
                        .error(err.to_string())
                        .logged_by_caller(),
                );
                false
            }
        }
    }
}

fn details_for_guard(guard: &ClassifyGuard) -> SandboxEventDetails {
    match guard {
        ClassifyGuard::PodName { name, uid, .. } => {
            let details = SandboxEventDetails::default().pod_name(name.clone());
            if let Some(uid) = uid {
                details.pod_uid(uid.clone())
            } else {
                details
            }
        }
        ClassifyGuard::Forgotten => SandboxEventDetails::default(),
        ClassifyGuard::LegacyDeleting { pod_name } => {
            let details = SandboxEventDetails::default();
            if let Some(pod_name) = pod_name {
                details.pod_name(pod_name.clone())
            } else {
                details
            }
        }
    }
}

fn quarantine_evidence(guard: &ClassifyGuard, active_node_id: Option<NodeId>) -> serde_json::Value {
    let mut evidence = match guard {
        ClassifyGuard::PodName { name, uid, .. } => serde_json::json!({
            "orphan_kind": "missing_pod",
            "pod_name": name,
            "pod_uid": uid,
            "artifact_current": false,
        }),
        ClassifyGuard::Forgotten => serde_json::json!({
            "orphan_kind": "forgotten_execution",
            "artifact_current": false,
        }),
        ClassifyGuard::LegacyDeleting { pod_name } => serde_json::json!({
            "orphan_kind": "legacy_deleting",
            "pod_name": pod_name,
            "artifact_current": false,
        }),
    };
    if let Some(node_id) = active_node_id
        && let Some(object) = evidence.as_object_mut()
    {
        object.insert(
            "active_node_id".to_string(),
            serde_json::Value::String(node_id.to_string()),
        );
    }
    evidence
}

fn quarantine_reason(guard: &ClassifyGuard) -> (SandboxQuarantineReasonCode, &'static str) {
    match guard {
        ClassifyGuard::PodName { .. } | ClassifyGuard::Forgotten => (
            SandboxQuarantineReasonCode::OrphanedExecutionMissingArtifact,
            "missing execution has no current durable full artifact",
        ),
        ClassifyGuard::LegacyDeleting { .. } => (
            SandboxQuarantineReasonCode::OrphanedExecutionLegacyDeletingState,
            "legacy deleting lifecycle has no automatic hard-delete owner",
        ),
    }
}

/// The guarded plan in `tx`: the observation lock, then the plan read that
/// locks the rows its guard reads until `tx` ends.
async fn plan_orphan_in_tx(
    tx: &mut Tx<'_>,
    sandbox_id: SandboxId,
    guard: &ClassifyGuard,
    lost_idle_secs: i64,
) -> Result<Option<OrphanPlan>, DbError> {
    let store_guard = guard.store_guard(lost_idle_secs);
    orphan::lock_orphan_observation(&mut *tx, sandbox_id).await?;
    let row = orphan::plan::lock_plan(
        &mut *tx,
        sandbox_id,
        ORPHAN_RECONCILER_STOP_LIFECYCLES,
        &store_guard,
    )
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };

    let disposition = decide_disposition(&row, guard);

    Ok(Some(OrphanPlan {
        from_lifecycle: row.from_lifecycle,
        disposition,
    }))
}

/// The disposition a plan row comes to under `guard`, in order: an
/// in-flight snapshot defers everything; a legacy `deleting` row and an
/// abandoned create finalize their delete; a recoverable row recovers unless
/// its node reports it; a row the lost outcome covers is given up once idle
/// and waits until then; anything else is quarantined.
fn decide_disposition(
    row: &orphan::plan::OrphanPlanRow,
    guard: &ClassifyGuard,
) -> OrphanDisposition {
    if row.creating_snapshot {
        OrphanDisposition::Defer(OrphanDeferReason::InFlightSnapshot)
    } else if matches!(guard, ClassifyGuard::LegacyDeleting { .. }) {
        // The `FinalizeDelete` arms are the cleanup `OrphanCandidate::is_cleanup`
        // orders last; a new one belongs there too.
        OrphanDisposition::FinalizeDelete(OrphanDeleteReason::ExplicitDeleting)
    } else if row.from_lifecycle == SandboxLifecycle::Creating && !row.recoverable {
        OrphanDisposition::FinalizeDelete(OrphanDeleteReason::AbandonedCreate)
    } else if row.recoverable && row.node_reports_copy {
        OrphanDisposition::Defer(OrphanDeferReason::NodeReportsLocalCopy)
    } else if row.recoverable {
        OrphanDisposition::RecoverSuspended
    } else if guard.lost_admitted() && row.lost_shape && !row.node_reports_copy {
        // Ahead of quarantine: a row nothing can restart, with no node or
        // local artifact holding it, is given up once it has been idle long
        // enough (or immediately when Kubernetes/Kueue explicitly marked the
        // pod preempted/evicted), and until then it waits rather than taking a
        // quarantine slot.
        if row.lost_idle || guard.is_preempted() {
            OrphanDisposition::MarkLost
        } else {
            OrphanDisposition::Defer(OrphanDeferReason::AwaitingLostIdle)
        }
    } else {
        OrphanDisposition::QuarantineAmbiguous
    }
}

impl SubstrateActionSink {
    async fn list_candidates_after(
        &self,
        after_sandbox_id: Option<SandboxId>,
        upper_bound: SandboxId,
        limit: i64,
    ) -> Result<Vec<orphan::OrphanCandidateRow>, DbError> {
        list_candidates_after(&self.pool, after_sandbox_id, upper_bound, limit).await
    }
}

async fn list_candidates_after(
    db: &Db,
    after_sandbox_id: Option<SandboxId>,
    upper_bound: SandboxId,
    limit: i64,
) -> Result<Vec<orphan::OrphanCandidateRow>, DbError> {
    orphan::list_candidates_after(
        db,
        orphan::CandidateScan {
            stop_lifecycles: ORPHAN_RECONCILER_STOP_LIFECYCLES,
            after: after_sandbox_id,
            upper_bound,
            limit,
            live_pod_required_lifecycles: LIVE_POD_REQUIRED_LIFECYCLES,
            pending_pod_lifecycles: PENDING_POD_LIFECYCLES,
            create_age_threshold_secs: CREATE_AGE_THRESHOLD_SECS,
            active_execution_required_lifecycles: ACTIVE_EXECUTION_REQUIRED_LIFECYCLES,
            managed_by: SubstrateKind::Kubernetes,
        },
    )
    .await
}

/// Run the orphaned-sandbox reconcile loop on the current task until the
/// shutdown token is cancelled. Spawned by the cluster-singleton
/// `space-cluster-controller` binary alongside other reconcilers. Returns
/// when shutdown fires.
pub async fn run(
    pool: impl Into<Db>,
    kube: Arc<KubernetesSubstrate>,
    config: ReconcilerConfig,
    shutdown_token: CancellationToken,
) {
    tracing::info!(
        enabled = config.enabled,
        interval_secs = config.interval.as_secs(),
        grace_period_secs = config.grace_period.as_secs(),
        batch_size = config.batch_size,
        max_classifications_per_minute = config.max_classifications_per_minute,
        max_active_quarantines = config.max_active_quarantines,
        max_new_quarantines_per_sweep = config.max_new_quarantines_per_sweep,
        max_quarantine_percentage = config.max_quarantine_percentage,
        lost_idle_secs = config.lost_idle.as_secs(),
        max_lost_per_minute = config.max_lost_per_minute,
        dry_run = config.dry_run,
        "starting orphaned-sandbox reconciler"
    );
    if !config.enabled {
        tracing::info!("orphaned-sandbox reconciler disabled");
        shutdown_token.cancelled().await;
        tracing::info!("orphaned-sandbox reconciler stopping");
        return;
    }

    let pool: Db = pool.into();
    let mut quarantine_repair = quarantine_recovery::Repair::new(pool.clone(), kube.clone());
    let presence = ReflectorPresence::new(kube.clone());
    let sink = SubstrateActionSink::new(pool, kube, config.lost_idle);
    let mut reconciler = Reconciler::new(config.clone(), presence, sink);

    let mut interval = tokio::time::interval(config.interval);
    // Avoid burst-mode catch-up when a tick runs long: under DB or apiserver
    // pressure (the conditions this loop is designed to recover from) we
    // want backoff, not back-to-back replays.
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick fires immediately; skip it so startup doesn't race
    // the kube reflector's initial sync.
    interval.tick().await;
    loop {
        tokio::select! {
            _ = interval.tick() => {
                let started = Instant::now();
                let _ = reconciler.tick(started).await;
                quarantine_repair.tick(config.dry_run, &shutdown_token).await;
                reconciler_metrics::loop_latency(started);
            }
            () = shutdown_token.cancelled() => {
                tracing::info!("orphaned-sandbox reconciler stopping");
                return;
            }
        }
    }
}

#[cfg(test)]
mod lifecycle_writer_tests;
#[cfg(test)]
mod tests;
