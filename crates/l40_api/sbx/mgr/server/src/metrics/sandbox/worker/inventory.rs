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
    /// The removal of a `restoring` row a failed restore from a remote copy
    /// left, which the node holds nothing of.
    AbandonedRestoreRemoval,
    OrphanMaterialization,
}

impl InventoryReconcileOperation {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StaleRowRemoval => "stale_row_removal",
            Self::AbandonedRestoreRemoval => "abandoned_restore_removal",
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
    ImportStaging,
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
    /// The pass has removed as many rows of this kind as one pass may.
    PassBudget,
}

impl InventoryReconcileReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Removed => "removed",
            Self::Materialized => "materialized",
            Self::LiveLockBusy => "live_lock_busy",
            Self::RestoreStagingBusy => "restore_staging_busy",
            Self::ImportStaging => "import_staging",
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
            Self::PassBudget => "pass_budget",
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

/// Pins a v2 drain pass found naming no artifact row, of which the node
/// holds no bytes, so the drain doesn't wait for their upload. Sampled on
/// every pass of a sealed node; a nonzero value names sandboxes whose local
/// copy of their pinned artifact is gone, which the pass's warn log lists.
pub fn drain_unheld_pins(count: usize) {
    gauge("sandbox.worker.drain.unheld_pins", count as f64, &[]);
}

/// What the abandoned-restore removal did with one `restoring` row a failed
/// restore from a remote copy left: removed it on the control plane's
/// `DROP`, or kept it, and why. The tag `sandbox.worker.abandoned_restore.disposition`
/// carries; the log line beside it names the sandbox.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AbandonedRestoreDisposition {
    /// The control plane answered `DROP`, and the row was removed.
    Drop,
    /// The control plane answered `KEEP`.
    Keep,
    /// The question went unanswered: an RPC error, a timeout, `UNIMPLEMENTED`,
    /// or no cluster-api to ask.
    ErrorKeep,
    /// An unspecified, unknown or `ALREADY_UPLOADED` disposition.
    UnknownKeep,
    /// The answer named no decision for the row.
    MissingKeep,
    /// The answer named more than one decision for the row.
    DuplicateKeep,
    /// The row changed between the pass's read and its delete.
    WitnessChanged,
    /// The row's restore source names no canonical snapshot of its own, so
    /// nothing was asked.
    UnverifiedSourceKeep,
    /// After `DROP`, a lock was held, a file appeared or the cache mount
    /// changed, so the row was kept.
    RecheckKeep,
}

impl AbandonedRestoreDisposition {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Drop => "drop",
            Self::Keep => "keep",
            Self::ErrorKeep => "error_keep",
            Self::UnknownKeep => "unknown_keep",
            Self::MissingKeep => "missing_keep",
            Self::DuplicateKeep => "duplicate_keep",
            Self::WitnessChanged => "witness_changed",
            Self::UnverifiedSourceKeep => "unverified_source_keep",
            Self::RecheckKeep => "recheck_keep",
        }
    }
}

impl fmt::Display for AbandonedRestoreDisposition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Count one row the abandoned-restore removal considered, by what it did.
pub fn abandoned_restore_disposition(disposition: AbandonedRestoreDisposition) {
    counter(
        "sandbox.worker.abandoned_restore.disposition",
        1,
        &[tag("disposition", disposition)],
    );
}

/// One of the drain's uploads failed because the control plane answered its
/// destination lookup `NOT_FOUND`. One count per failed attempt, with no
/// cause or sandbox tag; the drain's pending entry names the sandbox.
pub fn drain_upload_refused() {
    counter("sandbox.worker.drain.upload_refused", 1, &[]);
}
