//! Inventory: list budgets, status counts, orphan rows and inventory reconciliation.

use super::*;

/// Current node-local durable sandbox rows with one stored lifecycle, cleanup
/// state and runtime. A cleanup is not folded into the lifecycle:
/// `cleanup_state` is `required`, `failed` or `none`, and `state` is always a
/// lifecycle state. The caller supplies values decoded through the
/// sandbox-manager's bounded enums; do not attach sandbox, pod, node, or
/// execution identifiers.
pub fn lifecycle_status_count(
    value: u64,
    state: &str,
    cleanup_state: &str,
    runtime: Option<pplx_space_execution_spec::RuntimeKind>,
    runtime_version: Option<&pplx_space_execution_spec::RuntimeVersion>,
) {
    gauge(
        "sandbox.worker.lifecycle.status_count",
        value as f64,
        &[
            tag("state", state),
            tag("cleanup_state", cleanup_state),
            tag(
                "runtime",
                runtime.map_or("unknown", |runtime| runtime.as_str()),
            ),
            tag(
                "runtime_version",
                runtime_version.map_or("unknown", |version| version.as_str()),
            ),
        ],
    );
}

fn runtime_tag_values(
    runtime: Option<pplx_space_execution_spec::RuntimeKind>,
    runtime_version: Option<&pplx_space_execution_spec::RuntimeVersion>,
) -> (&str, &str) {
    (
        runtime.map_or("unknown", |runtime| runtime.as_str()),
        runtime_version.map_or("unknown", |version| version.as_str()),
    )
}

/// Paused rows whose time in `paused` falls in `age_bucket`, with the same
/// tags as [`lifecycle_status_count`].
pub fn lifecycle_paused_age_count(
    value: u64,
    age_bucket: &'static str,
    runtime: Option<pplx_space_execution_spec::RuntimeKind>,
    runtime_version: Option<&pplx_space_execution_spec::RuntimeVersion>,
) {
    let (runtime, runtime_version) = runtime_tag_values(runtime, runtime_version);
    gauge(
        "sandbox.worker.lifecycle.paused_age_count",
        value as f64,
        &[
            tag("state", "paused"),
            tag("cleanup_state", "none"),
            tag("runtime", runtime),
            tag("runtime_version", runtime_version),
            tag("age_bucket", age_bucket),
        ],
    );
}

/// Seconds the longest-paused row has been `paused`; 0 once none is.
pub fn lifecycle_paused_oldest_age_seconds(
    value: u64,
    runtime: Option<pplx_space_execution_spec::RuntimeKind>,
    runtime_version: Option<&pplx_space_execution_spec::RuntimeVersion>,
) {
    let (runtime, runtime_version) = runtime_tag_values(runtime, runtime_version);
    gauge(
        "sandbox.worker.lifecycle.paused_oldest_age_seconds",
        value as f64,
        &[
            tag("state", "paused"),
            tag("cleanup_state", "none"),
            tag("runtime", runtime),
            tag("runtime_version", runtime_version),
        ],
    );
}

/// Why a suspend that did not complete left its VM `paused`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SuspendLeftPausedReason {
    /// The published capture's backup handoff ran out of time.
    BackupHandoffTimeout,
    /// Capturing or publishing the snapshot failed, or the capture was refused.
    SnapshotFailed,
    /// The suspend was undone for another reason: a refused or failed backup
    /// handoff, or recovery (startup, periodic or teardown retry) finding an
    /// interrupted suspend with no usable capture.
    RolledBack,
    /// The suspend stopped after pausing, before it started the capture.
    Other,
}

impl SuspendLeftPausedReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BackupHandoffTimeout => "backup_handoff_timeout",
            Self::SnapshotFailed => "snapshot_failed",
            Self::RolledBack => "rolled_back",
            Self::Other => "other",
        }
    }
}

impl fmt::Display for SuspendLeftPausedReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub fn suspend_left_paused(reason: SuspendLeftPausedReason) {
    counter(
        "sandbox.worker.lifecycle.suspend_left_paused",
        1,
        &[tag("reason", reason)],
    );
}

/// Disposition of an inventory-reconcile orphan row materialization — which
/// arm fired when the reconcile found sandbox evidence (disk or runtime)
/// with no sbx-manager metadata row. Shared by the
/// `sandbox.worker.orphan_row_materialized` counter tag and the
/// materialization warn log field so metric trends and per-sandbox log
/// forensics use the same vocabulary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OrphanRowDisposition {
    /// A complete canonical suspend artifact reconstructed the missing row in
    /// the healthy suspended state.
    RecoveredSuspended,
    /// Valid cross-node restore metadata reconstructed a retryable Restoring
    /// row while one or more durable-backed artifacts were still absent.
    RecoveredRestoring,
    /// Cache dir with no live VM — preserved behind a quarantine row because
    /// its sbx-manager metadata row is missing.
    QuarantinedRow,
    /// A live runtime was found; the row was queued for cleanup.
    CleanupQuarantine,
    /// Artifact evidence only; the row exists just to drive artifact deletion.
    DeleteRow,
}

impl OrphanRowDisposition {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RecoveredSuspended => "recovered_suspended",
            Self::RecoveredRestoring => "recovered_restoring",
            Self::QuarantinedRow => "quarantined_row",
            Self::CleanupQuarantine => "cleanup_quarantine",
            Self::DeleteRow => "delete_row",
        }
    }
}

impl fmt::Display for OrphanRowDisposition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum OrphanRowDispositionParseError {
    #[error("unknown orphan-row disposition {0:?}")]
    Unknown(String),
}

impl FromStr for OrphanRowDisposition {
    type Err = OrphanRowDispositionParseError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "recovered_suspended" => Ok(Self::RecoveredSuspended),
            "recovered_restoring" => Ok(Self::RecoveredRestoring),
            "quarantined_row" => Ok(Self::QuarantinedRow),
            "cleanup_quarantine" => Ok(Self::CleanupQuarantine),
            "delete_row" => Ok(Self::DeleteRow),
            other => Err(OrphanRowDispositionParseError::Unknown(other.to_string())),
        }
    }
}

/// The inventory reconcile materialized a DB row for sandbox evidence
/// (disk or runtime) that had no sbx-manager metadata row. See
/// [`OrphanRowDisposition`] for what each disposition means.
pub fn orphan_row_materialized(source: &str, disposition: OrphanRowDisposition) {
    counter(
        "sandbox.worker.orphan_row_materialized",
        1,
        &[
            tag("source", source),
            tag("disposition", disposition.as_str()),
        ],
    );
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InventoryReconcileOperation {
    StaleRowRemoval,
    OrphanMaterialization,
}

impl InventoryReconcileOperation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StaleRowRemoval => "stale_row_removal",
            Self::OrphanMaterialization => "orphan_materialization",
        }
    }
}

impl fmt::Display for InventoryReconcileOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InventoryReconcileOutcome {
    Applied,
    Deferred,
    Noop,
    Failed,
}

impl InventoryReconcileOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Deferred => "deferred",
            Self::Noop => "noop",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for InventoryReconcileOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InventoryReconcileReason {
    Removed,
    Materialized,
    LiveLockBusy,
    RestoreStagingBusy,
    DurableCleanupEpisode,
    RowCleanupIntent,
    LifecycleOwned,
    RestoreTransferScope,
    FilesystemChanged,
    DatabaseRowAppeared,
    WitnessChanged,
    AlreadyMissing,
    DatabaseError,
    MaterializationError,
    MalformedCleanupIntent,
    FilesystemInspectionFailed,
    /// A retained send source has no node-manager answer in this pass.
    RetainedSourcePending,
}

impl InventoryReconcileReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Removed => "removed",
            Self::Materialized => "materialized",
            Self::LiveLockBusy => "live_lock_busy",
            Self::RestoreStagingBusy => "restore_staging_busy",
            Self::DurableCleanupEpisode => "durable_cleanup_episode",
            Self::RowCleanupIntent => "row_cleanup_intent",
            Self::LifecycleOwned => "lifecycle_owned",
            Self::RestoreTransferScope => "restore_transfer_scope",
            Self::FilesystemChanged => "filesystem_changed",
            Self::DatabaseRowAppeared => "database_row_appeared",
            Self::WitnessChanged => "witness_changed",
            Self::AlreadyMissing => "already_missing",
            Self::DatabaseError => "database_error",
            Self::MaterializationError => "materialization_error",
            Self::MalformedCleanupIntent => "malformed_cleanup_intent",
            Self::FilesystemInspectionFailed => "filesystem_inspection_failed",
            Self::RetainedSourcePending => "retained_source_pending",
        }
    }
}

impl fmt::Display for InventoryReconcileReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

pub fn inventory_reconcile(
    operation: InventoryReconcileOperation,
    outcome: InventoryReconcileOutcome,
    reason: InventoryReconcileReason,
) {
    counter(
        "sandbox.worker.inventory_reconcile",
        1,
        &[
            tag("operation", operation),
            tag("outcome", outcome),
            tag("reason", reason),
        ],
    );
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptDiskSweepOutcome {
    Settled,
    Deferred,
    AlertOnly,
    Failed,
}

impl AttemptDiskSweepOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Settled => "settled",
            Self::Deferred => "deferred",
            Self::AlertOnly => "alert_only",
            Self::Failed => "failed",
        }
    }
}

impl fmt::Display for AttemptDiskSweepOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptDiskSweepReason {
    Discarded,
    AlreadyAbsent,
    WriteGateBusy,
    CleanupFenceBusy,
    StagingGuardBusy,
    ScopePresent,
    EpisodePresent,
    Committed,
    UnknownState,
    Encrypted,
    RowState,
    NodeRefused,
    AbsentMismatch,
    DatabaseError,
    FilesystemError,
}

impl AttemptDiskSweepReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Discarded => "discarded",
            Self::AlreadyAbsent => "already_absent",
            Self::WriteGateBusy => "write_gate_busy",
            Self::CleanupFenceBusy => "cleanup_fence_busy",
            Self::StagingGuardBusy => "staging_guard_busy",
            Self::ScopePresent => "scope_present",
            Self::EpisodePresent => "episode_present",
            Self::Committed => "committed",
            Self::UnknownState => "unknown_state",
            Self::Encrypted => "encrypted",
            Self::RowState => "row_state",
            Self::NodeRefused => "node_refused",
            Self::AbsentMismatch => "absent_mismatch",
            Self::DatabaseError => "database_error",
            Self::FilesystemError => "filesystem_error",
        }
    }
}

impl fmt::Display for AttemptDiskSweepReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[allow(dead_code)]
pub fn attempt_disk_sweep(outcome: AttemptDiskSweepOutcome, reason: AttemptDiskSweepReason) {
    counter(
        "sandbox.worker.attempt_disk_sweep",
        1,
        &[tag("outcome", outcome), tag("reason", reason)],
    );
}

#[allow(dead_code)]
pub fn attempt_disk_sweep_queue_overflow() {
    counter("sandbox.worker.attempt_disk_sweep.queue_overflow", 1, &[]);
}

#[allow(dead_code)]
pub fn attempt_disk_sweep_stuck() {
    counter("sandbox.worker.attempt_disk_sweep.stuck", 1, &[]);
}
