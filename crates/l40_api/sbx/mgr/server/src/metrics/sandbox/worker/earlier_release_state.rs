//! Node state under the sandbox cache root that only earlier releases wrote.

use super::*;

metric_vocabulary! {
    /// A kind of node state that only earlier releases wrote, by its path
    /// under the sandbox cache root.
    EarlierReleaseState {
        /// A `.snapshot-import-<sandbox id>_<UUIDv7>` directory in the cache
        /// root.
        SnapshotImportStaging => "snapshot_import_staging",
        /// A `.transfer.json` file in a `<sandbox id>/snapshots/<name>/`
        /// directory.
        SnapshotTransferBinding => "snapshot_transfer_binding",
        /// A `.<sandbox id>.restore-metadata` directory in the cache root.
        UnscopedRestoreMetadataStaging => "unscoped_restore_metadata_staging",
        /// A `<name>.gc-pending-<artifact id>` directory in a sandbox's
        /// directory, its `snapshots/` or its `template-snapshot-staging/`.
        SuffixedGcStaging => "suffixed_gc_staging",
    }
}

/// How many entries of `kind` the node holds, by the sweep that just ended.
pub fn earlier_release_state_count(kind: EarlierReleaseState, count: u64) {
    gauge(
        "sandbox.worker.earlier_release_state.count",
        count as f64,
        &[tag("kind", kind)],
    );
}

/// Whether the sweep that just ended could not count `kind`: 1 when it
/// could not, and then it emitted no count of `kind`; 0 when it could.
pub fn earlier_release_state_count_failed(kind: EarlierReleaseState, failed: bool) {
    gauge(
        "sandbox.worker.earlier_release_state.count_failed",
        if failed { 1.0 } else { 0.0 },
        &[tag("kind", kind)],
    );
}
