//! Node state under the sandbox cache root that only earlier releases wrote,
//! and entries of the cache and run roots whose name parses as a sandbox id
//! but is not its canonical spelling, or that are not real directories.

use super::*;

metric_vocabulary! {
    /// A kind of node state that only earlier releases wrote, by its path
    /// under the sandbox cache root, or a kind of sandbox-named entry of the
    /// cache or run root.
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
        /// An entry of the cache root whose name parses as a sandbox id but is
        /// not its canonical spelling.
        CacheRootNoncanonicalSandboxName => "cache_root_noncanonical_sandbox_name",
        /// An entry of the cache root whose name parses as a sandbox id and
        /// that is not a real directory, such as a file or a symlink to
        /// anything.
        CacheRootSandboxNameNotDirectory => "cache_root_sandbox_name_not_directory",
        /// An entry of the run root whose name parses as a sandbox id but is
        /// not its canonical spelling.
        RunRootNoncanonicalSandboxName => "run_root_noncanonical_sandbox_name",
        /// An entry of the run root whose name parses as a sandbox id and that
        /// is not a real directory, such as a file or a symlink to anything.
        RunRootSandboxNameNotDirectory => "run_root_sandbox_name_not_directory",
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
