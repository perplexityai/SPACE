//! Service-side executor for the cold-sandbox eviction loop
//! (`crate::sandbox_eviction`). The loop module owns policy (which
//! sandbox, why); this file owns the privileged teardown, reusing the
//! exact machinery the Delete RPC drives so eviction cannot diverge from
//! normal deletion semantics.

use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;

use std::time::Duration;
use tonic::Status;

use super::cleanup_support::{CleanupCompletion, CleanupLockTryResult};
use super::write_gate::DrainCompatible;

use super::cleanup::{CleanupAdmission, SynchronousCleanupRequest};
use super::*;
use crate::node_state_sync::mark_sandbox_dirty;

/// Local quiescence floor for cluster-deleted evictions. A row that
/// transitioned more recently than this is refused (`FailedPrecondition`) so
/// the eviction can never act on state the caller read mid-transition; the
/// next facet sync retries once the row has settled.
/// Kind uses a shorter window to exercise ordinary reconciliation without
/// spending ten minutes idle. Invalid or zero overrides keep the default.
pub(super) fn cluster_deleted_eviction_quiescence(value: Option<&str>) -> Duration {
    Duration::from_secs(
        value
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|seconds| *seconds > 0)
            .unwrap_or(600),
    )
}

/// Which local row shape an eviction claims, and the identity it re-asserts
/// in the CAS.
#[derive(Debug, Clone)]
pub(crate) enum EvictionClaim {
    /// Retained stopped rootfs after authoritative cluster deletion. Requires
    /// the observed row version and the same cleanup/staging locks as recovery.
    Stopped,
    /// `suspended → deleting`, re-asserting the **proven identity**: the
    /// exact pinned artifact the eviction decision proved backed, or `None`
    /// asserting the row is still unpinned.
    SuspendedPinned(Option<LocalArtifactId>),
    /// [`Self::SuspendedPinned`] for a sandbox the cluster deleted: the
    /// sandbox's other local artifacts don't hold it back, since the
    /// cluster's snapshots of a sandbox go with its row.
    DeletedSuspended(Option<LocalArtifactId>),
    /// `suspended → deleting` for a copy a runtime upgrade replaces with the
    /// checkpoint it was decided from: the proven pin, no upgrade owning the
    /// row and no upload in flight, as for [`Self::SuspendedPinned`], and, in
    /// place of a row version, the activation generations the upgrade checked
    /// its activation against, since removing the row removes their fence.
    StaleUpgradeCopy {
        pin: LocalArtifactId,
        generations: crate::db::ActivationGenerations,
    },
    /// `restoring → deleting` for a row a failed cross-node restore retained
    /// "for retry" (`failure_reason` persisted, state left `restoring`).
    /// Only meaningful once the cluster reports the sandbox deleted — a
    /// retry can never come — and only with `expected_updated_at`, so any
    /// writer advancing the row under the caller fails the claim.
    ///
    /// Safety does not rest on the marker meaning "no restore is live": a retry
    /// of a failed cross-node restore reuses the row without clearing
    /// `failure_reason`, so a live retry carries the stale marker for its whole
    /// duration. It rests on the cluster's absent-row report (a `deleting`
    /// cluster row is still present and is never reported), the 600 s
    /// quiescence on `updated_at`, and the `DeleteRow` cleanup taking the
    /// sandbox's staging lock, which serializes with an in-flight pull — worst
    /// case that pull's fenced phase advance fails with a lost transition and
    /// the cleanup cancels its scope. The marker only distinguishes the retained
    /// shape from a first-attempt restore that has not failed.
    FailedRestoring,
    /// `quarantined → deleting` only after the cluster reports the row absent.
    /// Quarantine preserves evidence for an existing sandbox; it must not
    /// prevent completion of a cluster deletion. The row-version CAS and
    /// staging lock prevent racing recovery, and DeleteRow owns full teardown
    /// even when the quarantined sandbox still has a resident runtime.
    Quarantined,
    /// `suspending → deleting` for a row whose teardown suspend staged its
    /// artifact locally and then had the durable backup permanently refused
    /// by the cluster
    /// ([`pplx_space_sbx_mgr_client::TEARDOWN_SUSPEND_BACKUP_PERMANENTLY_FAILED_REASON`]).
    ///
    /// This shape exists because a sandbox deleted while one of its
    /// executions was still starting leaves no reachable runtime for the
    /// cluster's teardown to address, so no execution delete receipt ever
    /// reaches the node. When the activation then finishes, the pod teardown
    /// drives a durable teardown suspend whose backup the cluster refuses
    /// forever — there is no sandbox row left to hang a snapshot on. Nothing
    /// else reclaims the result: the periodic suspend-publication recovery
    /// skips a row whose artifact is already staged, and ordinary delete is
    /// refused while a suspend awaits publication.
    ///
    /// Unlike the other two shapes the runtime may still be resident here
    /// (the capture happens before the suspend releases it), so the
    /// `DeleteRow` cleanup this claim hands to does the full teardown rather
    /// than a bytes-only reclaim.
    ///
    /// That resident runtime is also why this shape measures time and
    /// identity differently from the other two. A `suspended` or `restoring`
    /// row has no resident runtime, so the net-gateway probe never reaches
    /// it, but it is not unwritten: the auto-lifecycle scheduler skips only
    /// `deleting` rows and can still record on these. Every such write moves
    /// `updated_at`, which can only restart the window or fail the claim —
    /// the eviction waits longer, never acts sooner — so both the quiescence
    /// window and the claim CAS can key on it there. A stranded `suspending`
    /// row is different in kind: its VM is still up and its auto-lifecycle
    /// policy keeps failing the same way, so
    /// `update_network_counters` (every 30 s, `MAX()`-guarded, so an idle
    /// sandbox's counters never move) and `update_auto_lifecycle_state`
    /// (every scheduler tick once a stage falls due and keeps failing the
    /// same way) re-stamp `updated_at` indefinitely with values identical to
    /// what is already stored. Keying on `updated_at` there does not make the
    /// eviction safer, it makes it impossible: the window never opens and the
    /// CAS can always lose. Both writes are made conditional in `db` so an
    /// unchanged row stops being touched at all, but correctness may not rest
    /// on having found every toucher.
    ///
    /// The window here is therefore time since the row entered `suspending`,
    /// not time since the backup was refused: stamping the marker does not
    /// move `state_changed_at`, so a refusal discovered after the window has
    /// already elapsed is eligible at once, and no post-failure wait is
    /// intended. The window only keeps the eviction off a suspend that began
    /// moments ago. Safety rests on the rest: the cluster's absent-row report;
    /// the terminal marker, written only once the backup of that exact staged
    /// artifact has failed permanently; a claim CAS that re-asserts the row's
    /// identity (state, the exact marker, the exact staged artifact, and the
    /// `state_changed_at` read) rather than its version, so a row that left
    /// `suspending` or re-staged in the meantime is refused; and the fenced
    /// `DeleteRow` cleanup the claim hands to.
    TeardownSuspendPermanentlyFailed {
        /// The artifact the refused backup staged, as read at decision time.
        /// Re-asserted by the claim: a re-stage means the row moved on.
        staged_artifact: LocalArtifactId,
        /// The row's `state_changed_at` witness, verbatim. Both the
        /// quiescence window and the claim CAS read it.
        state_changed_at: String,
    },
    /// `suspending → deleting` for a teardown suspend whose backup the cluster
    /// refused because it had retired the execution (a reaped orphaned
    /// restore pod's VM, say). The cluster row still exists and stays
    /// restorable from its remote snapshots; what's released is a runtime no
    /// restore can adopt and the capture it staged, which must never publish.
    /// The claim refuses while any other local artifact of the sandbox still
    /// awaits its backup, since the release deletes those bytes too.
    ///
    /// The refusal names `execution_generation`, so it's authority about this
    /// one execution and needs no quiescence window: the claim re-asserts the
    /// staged artifact and a running teardown job at that generation, which a
    /// newer activation can't leave intact. Like
    /// [`Self::TeardownSuspendPermanentlyFailed`], the runtime may still be
    /// resident, and the `DeleteRow` cleanup tears it down.
    TeardownExecutionRetired {
        execution_generation: pplx_space_sandbox_model::ExecutionGeneration,
        staged_artifact: LocalArtifactId,
    },
}

/// Marks a suspended eviction refused because another operation held the
/// sandbox's artifact lock: the refusal keeps `FailedPrecondition`, which the
/// disk-pressure loop skips quietly, and a caller that retries on its next
/// sync tells it from a claim the row's state refused by this.
const ARTIFACT_LOCK_HELD_METADATA: &str = "x-space-eviction-artifact-lock-held";

/// The refusal of a suspended eviction of `sandbox_id` while another
/// operation holds its artifact lock.
fn artifact_lock_held_status(sandbox_id: &str) -> Status {
    marked_refusal(
        format!(
            "another operation holds sandbox {sandbox_id}'s artifacts (a backup being admitted, \
             a transfer, a publication or a cleanup); retry the eviction once it's done"
        ),
        ARTIFACT_LOCK_HELD_METADATA,
    )
}

/// Marks an eviction refused before any claim because another operation held
/// the sandbox's staging lock: it keeps `FailedPrecondition`, which callers
/// that treat pre-claim holds as skips ignore quietly, while cluster-deleted
/// eviction maps it to `Aborted` so node-ctl retries on the next sync.
const STAGING_LOCK_HELD_METADATA: &str = "x-space-eviction-staging-lock-held";

/// The refusal of an eviction of `sandbox_id` while a restore staging pull
/// holds its per-sandbox staging lock.
fn staging_lock_held_status(sandbox_id: &str) -> Status {
    marked_refusal(
        format!("sandbox {sandbox_id} has a restore staging pull in flight; retry eviction"),
        STAGING_LOCK_HELD_METADATA,
    )
}

/// A suspended eviction's `FailedPrecondition` refusal carrying `marker`, so
/// a caller can tell this refusal from the others with that code.
fn marked_refusal(message: String, marker: &'static str) -> Status {
    let mut status = Status::failed_precondition(message);
    status
        .metadata_mut()
        .insert(marker, tonic::metadata::MetadataValue::from_static("true"));
    status
}

/// Marks a suspended eviction refused because the sandbox's snapshot
/// directory holds a user-named snapshot no local artifact records. It keeps
/// `FailedPrecondition`; the disk-pressure loop counts it under its own skip
/// reason, since unlike the other holds it doesn't end on its own.
const UNRECORDED_SNAPSHOT_METADATA: &str = "x-space-eviction-unrecorded-snapshot";

/// Whether `status` is a suspended eviction's refusal for a snapshot no local
/// artifact records.
pub(crate) fn is_unrecorded_snapshot_refusal(status: &Status) -> bool {
    status.code() == tonic::Code::FailedPrecondition
        && status.metadata().contains_key(UNRECORDED_SNAPSHOT_METADATA)
}

/// The refusal of a suspended eviction of `sandbox_id`, whose snapshot
/// directory holds `names` that no local artifact records.
fn unrecorded_snapshot_status(sandbox_id: &str, names: &[String]) -> Status {
    marked_refusal(
        format!(
            "sandbox {sandbox_id} holds snapshots no local artifact records ({}); the eviction \
             would delete them, so back them up or delete them first",
            names.join(", ")
        ),
        UNRECORDED_SNAPSHOT_METADATA,
    )
}

/// Snapshot name prefix for an unretired restore-upgrade backup created before
/// cold-booting E1 on the sandbox's disk. Unlike disposable `d-operation-*`
/// scratch, an unretired restore-upgrade backup is protected from eviction until
/// E1 reaches `Started` and retires it or an operator discards the sandbox.
pub(in crate::service) const RESTORE_UPGRADE_BACKUP_PREFIX: &str = "d-operation-restore-upgrade-";

/// Matches the canonical attempt-disk backup name format used by node-manager
/// (`d-operation-restore-upgrade-<lowercase hyphenated UUID>`), rejecting
/// arbitrary user suffixes, uppercase UUIDs, and `.gc-pending-*` renames.
pub(in crate::service) fn is_restore_upgrade_backup_name(name: &str) -> bool {
    let Some(rest) = name.strip_prefix(RESTORE_UPGRADE_BACKUP_PREFIX) else {
        return false;
    };
    rest.len() == 36
        && !rest.bytes().any(|byte| byte.is_ascii_uppercase())
        && uuid::Uuid::parse_str(rest).is_ok()
}

/// Fast existence check for at least one unretired restore-upgrade backup
/// directory under `snapshots_dir`, stopping at the first match. Does not
/// follow a symlinked `snapshots_dir`.
pub(in crate::service) fn has_unretired_restore_upgrade_backup(
    snapshots_dir: &std::path::Path,
) -> std::io::Result<bool> {
    inspect_eviction_snapshots(snapshots_dir, None).map(|(backup, _)| backup.is_some())
}

/// Single-pass eviction directory check: looks for an unretired
/// restore-upgrade backup and, when `recorded` is supplied, also collects
/// sorted user snapshots no local artifact records (see
/// [`is_unrecorded_user_snapshot`]) in the same `read_dir` walk. Stops
/// immediately on the first backup match when `recorded` is `None`.
///
/// A missing directory, or one replaced by a symlink whose target cleanup
/// doesn't delete, holds nothing to keep. Neither does an entry whose name
/// isn't UTF-8: snapshot RPCs carry names as strings, so none can address it.
/// Node-manager's snapshot listing skips it, and the full-snapshot scan shows
/// it only under a lossily decoded name, which is another path.
pub(in crate::service) fn inspect_eviction_snapshots(
    snapshots_dir: &std::path::Path,
    recorded: Option<&std::collections::HashSet<String>>,
) -> std::io::Result<(Option<String>, Vec<String>)> {
    use super::grpc_spaced_process_snapshots::snapshot_entry_metadata;
    match std::fs::symlink_metadata(snapshots_dir) {
        Ok(metadata) if metadata.file_type().is_symlink() => return Ok((None, Vec::new())),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((None, Vec::new()));
        }
        Err(error) => return Err(error),
    }
    let entries = match std::fs::read_dir(snapshots_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((None, Vec::new()));
        }
        Err(error) => return Err(error),
    };
    let mut unrecorded = Vec::new();
    for entry in entries {
        let entry = entry?;
        let Some(name) = entry.file_name().to_str().map(ToOwned::to_owned) else {
            continue;
        };
        if is_restore_upgrade_backup_name(&name) {
            match snapshot_entry_metadata(&entry.path()) {
                Ok(metadata) if metadata.is_dir() => return Ok((Some(name), Vec::new())),
                Ok(_) => continue,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            }
        }
        if let Some(recorded) = recorded
            && is_unrecorded_user_snapshot(snapshots_dir, &name, recorded)?
        {
            unrecorded.push(name);
        }
    }
    unrecorded.sort();
    Ok((None, unrecorded))
}

/// Whether `name`, an entry of the sandbox's `snapshots_dir`, is a user
/// snapshot that no name in `recorded` (the snapshot names of the sandbox's
/// named local artifacts) records.
///
/// A publication writes a snapshot's directory before its row, so one that
/// fails in between, or a crash, leaves the directory without a row. Listing
/// shows it and backup adopts it, so it's the user's data, and the claim's
/// backup clause can't see it. Every name a user snapshot can have starts with
/// `d-` or `f-`: sandbox-manager names manual and scheduled captures itself,
/// and a snapshot an earlier release imported carries the prefix of its type;
/// backup adoption accepts only those prefixes too. Of those, two kinds
/// aren't the user's to keep:
/// - internal names (operation captures and their encoded artifacts, a
///   runtime upgrade's preserved disk, stopped-disk artifacts and GC
///   staging), which users can neither list nor back up;
/// - a full snapshot without its VM state, which a failed capture leaves and
///   which restores nothing: the listing reports it `incomplete` by the same
///   test. A disk snapshot has no such test, so a half-written one is kept.
///
/// A scheduled capture is kept like any other: retention prunes it only while
/// the sandbox runs, and a suspended sandbox's scheduler is stopped. Only a
/// real directory counts, not a symlink or any other file, as only those are
/// what the snapshot listing shows: an entry nobody can see must not hold the
/// sandbox. Everything else under the directory (suspend and
/// encrypted-capture staging, say) has neither prefix, and only the eviction
/// would ever remove it.
///
/// An entry that's gone, or a VM state file that's missing or empty, is an
/// answer; any other error reading them is returned rather than taken for one,
/// since the eviction deletes whatever this doesn't keep.
pub(in crate::service) fn is_unrecorded_user_snapshot(
    snapshots_dir: &std::path::Path,
    name: &str,
    recorded: &std::collections::HashSet<String>,
) -> std::io::Result<bool> {
    use super::grpc_spaced_process_snapshots::{full_snapshot_complete, snapshot_entry_metadata};
    let is_disk = name.starts_with("d-");
    if !(is_disk || name.starts_with("f-"))
        || super::grpc_spaced_process_snapshots::is_internal_snapshot_name(name)
        || recorded.contains(name)
    {
        return Ok(false);
    }
    let path = snapshots_dir.join(name);
    match snapshot_entry_metadata(&path) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    }
    if is_disk {
        Ok(true)
    } else {
        full_snapshot_complete(&path)
    }
}

/// What on-disk snapshot state holds a node drain back from considering a
/// sandbox finished. Kept distinct so drain reports never misdiagnose an
/// internal unretired restore-upgrade backup as a user snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::service) enum SnapshotDrainHold {
    RetainedRestoreUpgradeBackup,
    UnrecordedUserSnapshots,
}

/// On-disk and rowless restore-staging backup findings for node drain preview
/// and live drain confirmation.
pub(super) struct RestoreStagingBackupScan {
    pub(super) tracked_holds: Vec<String>,
    pub(super) rowless_blockers: Vec<(Option<String>, String)>,
}

/// The refusal of a cluster-deleted eviction of `sandbox_id` while `hold`
/// holds it: the hold ends on its own, so the caller retries on its next sync.
fn held_status(sandbox_id: &str, hold: &str) -> Status {
    Status::aborted(format!(
        "sandbox {sandbox_id} is held by {hold}; retry the cluster-deleted eviction on the next \
         sync"
    ))
}

/// What still holds a suspended row that its eviction claim waits for: a
/// runtime upgrade that still owns it, or an upload of its artifacts that may
/// still read them. `None` when nothing does.
fn suspended_eviction_hold(
    db: &crate::db::Connection,
    sandbox_id: &str,
) -> Result<Option<String>, Status> {
    let read_error = |error: crate::db::Error| Status::internal(format!("db read failed: {error}"));
    if let Some(operation) =
        crate::db::read::unretired_runtime_upgrade(db, sandbox_id).map_err(read_error)?
    {
        return Ok(Some(format!("runtime upgrade {operation}")));
    }
    if crate::db::read::snapshot_upload_in_flight(db, sandbox_id).map_err(read_error)? {
        return Ok(Some("an upload of its artifacts".to_string()));
    }
    Ok(None)
}

impl SandboxManagerService {
    /// Remove a sandbox's entire local presence: claim the row with the
    /// CAS `claim` describes (see [`EvictionClaim`]), then run the standard `DeleteRow` cleanup to
    /// completion (node-mgr removes the cache directory including the
    /// `instance/` subvolume; the SQLite rows cascade), and mark the
    /// sandbox dirty so the inventory facet sync reports it absent. The
    /// cluster-level `sandboxes` row is untouched: for a pinned-suspended
    /// claim the sandbox stays `suspended` and restorable from its remote
    /// snapshot; for a quarantined, failed-restoring or terminal-teardown-suspend
    /// claim the cluster row is already gone. The `DeleteRow` completion also
    /// records the execution delete receipt, which is what lets a stranded
    /// `PrepareTeardownSuspend` poller finally be answered `DELETED`.
    ///
    /// Errors:
    /// - `FailedPrecondition` — the row could not be claimed: another
    ///   operation held the sandbox's artifact lock or per-sandbox staging
    ///   lock (marked with [`ARTIFACT_LOCK_HELD_METADATA`] or
    ///   [`STAGING_LOCK_HELD_METADATA`]; [`Self::evict_cluster_deleted_sandbox`]
    ///   maps these holds to `Aborted` so node-ctl retries on the next sync),
    ///   the row no longer matched the claim at claim time (not `suspended`
    ///   with the proven pin, not `restoring` with a persisted failure or
    ///   `quarantined` at the version read, or not `suspending` with the
    ///   terminal teardown-backup marker, the same staged artifact and the
    ///   same `state_changed_at`), a `suspended` row a runtime upgrade or an
    ///   artifact upload still holds, or, for a stale upgrade copy, whose
    ///   activation generations moved since they were read, a user snapshot no
    ///   local artifact records ([`is_unrecorded_snapshot_refusal`]), or a
    ///   retained filesystem-only copy / unretired restore-upgrade backup;
    ///   nothing was changed. A cleanup the claim handed off can fail with
    ///   this code too, and then the row is `deleting`.
    /// - `Unavailable` before the claim — a cleanup is already active, or the
    ///   snapshot inventory couldn't be read; nothing was changed.
    /// - other statuses — the claim succeeded but cleanup failed; the
    ///   row stays in `deleting` and the cleanup machinery converges on
    ///   retry (the same contract a failed Delete RPC has).
    pub(crate) async fn evict_local_sandbox(
        &self,
        sandbox_id: &str,
        claim: EvictionClaim,
        expected_updated_at: Option<&str>,
    ) -> Result<(), Status> {
        let writer = self.state_writer_lease("EvictLocalSandbox")?;
        // Shutdown can cancel the waiter after cleanup persistence is submitted.
        // Scope admission so blocking storage retains ownership until it finishes.
        super::drain::with_state_writer(
            writer,
            self.evict_local_sandbox_owned(sandbox_id, claim, expected_updated_at),
        )
        .await
    }

    /// Release a teardown suspend's runtime and its staged capture after the
    /// cluster refused the backup because it retired `execution_generation`
    /// (see [`EvictionClaim::TeardownExecutionRetired`]). The `DeleteRow`
    /// cleanup records the execution delete receipt, so the shim's
    /// `PrepareTeardownSuspend` for that generation is answered `DELETED` and
    /// the pod's task is released.
    ///
    /// The release first needs the cluster to show the sandbox is durably
    /// restorable without the capture, by the marker-aware test the node-drain
    /// source release uses; otherwise it is held, since the refused capture
    /// may be the sandbox's only copy. Every other local artifact of the
    /// sandbox must be stamped backed too, since the release deletes it; one
    /// without the stamp is proven by the cluster's exact-artifact readiness
    /// check and stamped, and the release is held while any stays unproven.
    ///
    /// The cleanup runs under its own state-writer scope, as every eviction
    /// does, so a shutdown that cancels the teardown driver can't drop the
    /// lease while the delete is still in flight. It takes a second lease
    /// rather than inheriting the driver's, which isn't installed as a scope,
    /// so a drain that has closed admission refuses the release and the next
    /// drive retries it.
    pub(super) async fn release_retired_teardown_execution(
        &self,
        sandbox_id: &str,
        execution_generation: pplx_space_sandbox_model::ExecutionGeneration,
        staged_artifact: LocalArtifactId,
    ) -> Result<(), Status> {
        // Ask the cluster only for a release the claim could take: one whose
        // row still holds this teardown's capture. The claim re-checks all of
        // it.
        let claimable = self.db_conn().and_then(|db| {
            let running = crate::db::read::sandbox_view(&db, sandbox_id)
                .teardown()
                .running_for(execution_generation)
                .map_err(|error| Status::internal(format!("teardown job lookup: {error}")))?;
            let row = crate::db::read::sandbox(&db, sandbox_id)
                .map_err(|error| Status::internal(format!("sandbox lookup: {error}")))?;
            let pins_capture = row
                .as_ref()
                .is_some_and(|row| row.current_local_artifact_id == Some(staged_artifact));
            let in_state = |state| row.as_ref().is_some_and(|row| row.state == state);
            let holds_capture = pins_capture
                && in_state(SandboxStatus::from(crate::state::SandboxState::Suspending));
            let held_suspended = pins_capture
                && in_state(SandboxStatus::from(crate::state::SandboxState::Suspended));
            let awaiting_backup = if running && holds_capture {
                crate::db::read::sandbox_view(&db, sandbox_id)
                    .artifacts()
                    .others_awaiting_backup(staged_artifact)
                    .map_err(|error| Status::internal(format!("local artifact lookup: {error}")))?
            } else {
                Vec::new()
            };
            Ok((
                running && holds_capture,
                running && held_suspended,
                awaiting_backup,
            ))
        });
        let (claimable, held_suspended, awaiting_backup) = match claimable {
            Ok(checks) => checks,
            Err(status) => {
                tracing::warn!(sandbox_id, %execution_generation, error = %status.message(),
                    "cannot read the retired execution's teardown before its release");
                return Err(status);
            }
        };
        // A row startup recovery marked `suspended` still pins the refused
        // capture, which a later wake could restore from on this node, so its
        // teardown is held, not released, until the cluster admits it.
        if held_suspended {
            tracing::info!(
                sandbox_id,
                %execution_generation,
                %staged_artifact,
                "not releasing a retired execution's teardown: its suspended row holds the capture",
            );
            return Err(Status::failed_precondition(
                "a suspended row's teardown is held until the cluster admits its capture",
            ));
        }
        if !claimable {
            tracing::info!(
                sandbox_id,
                %execution_generation,
                %staged_artifact,
                "not releasing a retired execution's teardown: the row moved on",
            );
            return Err(Status::failed_precondition(
                "the sandbox no longer holds this teardown's capture",
            ));
        }
        // An unstamped artifact may still be backed: one restored from
        // another node's backup is never stamped there. Ask the cluster about
        // each, as eviction does, and hold only for one it can't show backed.
        let proven = crate::sandbox_eviction::prove_local_artifact_backups(
            self,
            sandbox_id,
            &awaiting_backup,
        )
        .await;
        if proven != Ok(true) {
            let reason = proven
                .err()
                .unwrap_or(crate::sandbox_eviction::SkipReason::LocalArtifactAwaitingBackup);
            crate::metrics::sandbox_eviction::skipped(reason.as_str());
            let held_because =
                if reason == crate::sandbox_eviction::SkipReason::LocalArtifactStampFailed {
                    "the cluster proved another local artifact of the sandbox backed, but its \
                 backup stamp couldn't be written, and the release requires it"
                } else {
                    "the cluster can't show another local artifact of the sandbox is backed up, \
                 and releasing would delete it"
                };
            tracing::warn!(
                sandbox_id,
                %execution_generation,
                %staged_artifact,
                reason = reason.as_str(),
                "retired execution's runtime stays resident: {held_because}",
            );
            return Err(Status::failed_precondition(format!(
                "retired execution's release is held: {held_because}"
            )));
        }
        // The release discards the refused capture unpublished. Unless the
        // cluster shows the sandbox is durably restorable without it, that
        // capture may be the sandbox's only copy, so keep the runtime and the
        // capture and leave the teardown failed; the next drive asks again.
        let backed = crate::sandbox_eviction::sandbox_has_backed_copy(sandbox_id).await;
        if backed != Ok(true) {
            let reason = backed
                .err()
                .unwrap_or(crate::sandbox_eviction::SkipReason::NoBackedCopy);
            crate::metrics::sandbox_eviction::skipped(reason.as_str());
            tracing::warn!(
                sandbox_id,
                %execution_generation,
                %staged_artifact,
                reason = reason.as_str(),
                "retired execution's runtime stays resident: the cluster can't show the \
                 sandbox is durably restorable, so its refused capture may be the only copy",
            );
            return Err(Status::failed_precondition(
                "the sandbox isn't durably restorable without this capture; keeping the \
                 retired execution's capture",
            ));
        }
        let reason = crate::sandbox_eviction::EvictReason::ExecutionRetired;
        let result = self
            .evict_local_sandbox(
                sandbox_id,
                EvictionClaim::TeardownExecutionRetired {
                    execution_generation,
                    staged_artifact,
                },
                None,
            )
            .await;
        match &result {
            Ok(()) => tracing::info!(
                sandbox_id,
                %execution_generation,
                %staged_artifact,
                reason = reason.as_str(),
                "released a teardown suspend the cluster refused for a retired execution; \
                 its staged capture was discarded unpublished",
            ),
            Err(status) if status.code() == tonic::Code::FailedPrecondition => {
                // Only a claim held back by another artifact's backup is that
                // case; one that lost because the teardown job moved on is not.
                let awaiting_backup = self.db_conn().ok().and_then(|db| {
                    let still_driving = crate::db::read::sandbox_view(&db, sandbox_id)
                        .teardown()
                        .running_for(execution_generation)
                        .ok()?
                        && crate::db::read::sandbox(&db, sandbox_id)
                            .ok()?
                            .is_some_and(|row| {
                                row.state.is_unowned(crate::state::SandboxState::Suspending)
                                    && row.current_local_artifact_id == Some(staged_artifact)
                            });
                    let pending = !crate::db::read::sandbox_view(&db, sandbox_id)
                        .artifacts()
                        .others_awaiting_backup(staged_artifact)
                        .ok()?
                        .is_empty();
                    Some(still_driving && pending)
                });
                if awaiting_backup == Some(true) {
                    crate::metrics::sandbox_eviction::skipped(
                        crate::sandbox_eviction::SkipReason::LocalArtifactAwaitingBackup.as_str(),
                    );
                    tracing::warn!(
                        sandbox_id,
                        %execution_generation,
                        %staged_artifact,
                        "retired execution's runtime stays resident: another local artifact of \
                         the sandbox awaits its backup, and releasing would delete it",
                    );
                } else {
                    tracing::info!(
                        sandbox_id,
                        %execution_generation,
                        %staged_artifact,
                        refusal = %status.message(),
                        "not releasing a retired execution's teardown",
                    );
                }
            }
            Err(_) => {}
        }
        crate::sandbox_eviction::report_eviction_outcome(
            sandbox_id,
            reason,
            pplx_space_events::SandboxEventDetails::default()
                .with_from_status(crate::state::SandboxState::Suspending)
                .local_artifact_id(staged_artifact.to_string())
                .execution_generation(execution_generation.to_string()),
            &result,
            "retired-execution teardown release failed",
        );
        result
    }

    /// Inspect a sandbox's canonical and restore-scope snapshot directories
    /// (off the DB lock) for an unretired restore-upgrade backup and, when
    /// `check_unrecorded` is `true`, user snapshots missing from the artifact
    /// registry. Always reads the sandbox's `restore_transfer_scope` row so
    /// displaced staging backups are checked alongside canonical `snapshots/`.
    /// When `check_unrecorded` is `false`, this skips the named-artifact DB
    /// query and `stat` on non-backup entries, and stops at the first matching
    /// backup directory.
    ///
    /// The listing's size isn't fixed: retention aims to keep 22 scheduled
    /// captures (the `KEEP_*` counts in `snapshot_scheduler/retention.rs`) and
    /// may keep more, and manual snapshots have no count of their own. The
    /// named-row read refuses a sandbox past 4096 rows (`MAX_ITEMS`) or 16 MiB
    /// of row data (`MAX_RAW_BYTES`) as `Unavailable`.
    fn inspect_snapshot_blockers(
        &self,
        sandbox_id: &str,
        check_unrecorded: bool,
    ) -> Result<(Option<String>, Vec<String>), Status> {
        let (recorded, restore_scope) = {
            let db = self.db_conn()?;
            let view = crate::db::read::sandbox_view(&db, sandbox_id);
            let recorded = if check_unrecorded {
                let names: std::collections::HashSet<String> = view
                    .artifacts()
                    .named()
                    .map_err(|error| {
                        Status::unavailable(format!(
                            "couldn't read sandbox {sandbox_id}'s named snapshots: {error}"
                        ))
                    })?
                    .into_iter()
                    .map(|publication| publication.snapshot_name.to_string())
                    .collect();
                Some(names)
            } else {
                None
            };
            let restore_scope = view.restore_scope().scope().map_err(|error| {
                Status::unavailable(format!(
                    "couldn't read sandbox {sandbox_id}'s restore transfer scope: {error}"
                ))
            })?;
            (recorded, restore_scope)
        };
        let snapshots_dir = self.cache_root().join(sandbox_id).join("snapshots");
        let (mut backup, unrecorded) =
            inspect_eviction_snapshots(&snapshots_dir, recorded.as_ref()).map_err(|error| {
                Status::unavailable(format!(
                    "couldn't list {}: {error}",
                    snapshots_dir.display()
                ))
            })?;
        if backup.is_none()
            && let Some(scope) = restore_scope
        {
            let id = sandbox_id.parse::<SandboxId>().map_err(|error| {
                Status::unavailable(format!(
                    "invalid sandbox id {sandbox_id} for restore transfer scope: {error}"
                ))
            })?;
            let staged_snapshots = self
                .restore_staging_root(id, scope.transfer_scope_id)
                .join("snapshots");
            let (staged_backup, _) =
                inspect_eviction_snapshots(&staged_snapshots, None).map_err(|error| {
                    Status::unavailable(format!(
                        "couldn't list {}: {error}",
                        staged_snapshots.display()
                    ))
                })?;
            if staged_backup.is_some() {
                backup = staged_backup;
            } else {
                let expected = crate::snapshot_restore::remote_restore_metadata_staging_dir(
                    &id.to_string(),
                    scope.transfer_scope_id,
                );
                if scope.staging_dir != expected.to_string_lossy() {
                    return Err(Status::unavailable(format!(
                        "restore staging path for sandbox {sandbox_id} does not match its \
                         transfer scope; preserving evidence"
                    )));
                }
            }
        }
        Ok((backup, unrecorded))
    }

    fn refuse_eviction_snapshot_blockers(
        &self,
        sandbox_id: &str,
        check_unrecorded: bool,
        row_retains_filesystem: bool,
    ) -> Result<(), Status> {
        let (backup, unrecorded) = self.inspect_snapshot_blockers(sandbox_id, check_unrecorded)?;
        if let Some(backup) = backup {
            tracing::warn!(
                sandbox_id,
                backup = %backup,
                row_retains_filesystem,
                "refusing eviction: unretired restore-upgrade backup is retained on disk"
            );
            let message = if row_retains_filesystem {
                format!(
                    "sandbox {sandbox_id} has unretired restore-upgrade backup ({backup}); \
                     only an explicit discard delete erases this retained sandbox"
                )
            } else {
                format!(
                    "sandbox {sandbox_id} has unretired restore-upgrade backup ({backup}) on disk; \
                     eviction is held until the backup is retired or the sandbox is deleted"
                )
            };
            return Err(pplx_space_sbx_mgr_client::retained_filesystem_only_copy_status(message));
        }
        if !unrecorded.is_empty() {
            return Err(unrecorded_snapshot_status(sandbox_id, &unrecorded));
        }
        Ok(())
    }

    /// Snapshot-directory hold checked under the artifact lock by node drain
    /// preview and live drain confirmation, keeping an internal unretired
    /// restore-upgrade backup distinct from unrecorded user snapshots.
    pub(super) fn snapshot_drain_hold(
        &self,
        sandbox_id: &str,
    ) -> Result<Option<SnapshotDrainHold>, Status> {
        let (backup, unrecorded) = self.inspect_snapshot_blockers(sandbox_id, true)?;
        if backup.is_some() {
            Ok(Some(SnapshotDrainHold::RetainedRestoreUpgradeBackup))
        } else if !unrecorded.is_empty() {
            Ok(Some(SnapshotDrainHold::UnrecordedUserSnapshots))
        } else {
            Ok(None)
        }
    }

    /// Scan rowless `sandbox_restore_transfer_scopes` rows and hidden
    /// `.{sandbox_id}.restore-{scope}` directories under `cache_root()` for
    /// unretired restore-upgrade backups (including remnants left by older
    /// binaries without a sandbox or scope row). Fails closed on malformed
    /// rowless scope rows, mismatched staging paths, or directory read errors.
    pub(super) fn scan_restore_staging_backups(
        &self,
        tracked_ids: &std::collections::BTreeSet<String>,
        wanted: impl Fn() -> bool,
    ) -> Result<Option<RestoreStagingBackupScan>, Status> {
        if !wanted() {
            return Ok(None);
        }
        let rowless_scopes = {
            let db = self.db_conn()?;
            crate::db::scan::rowless_restore_scopes(
                &db,
                crate::db::scan::RowlessRestoreScopes::AllStrict,
            )
            .map_err(|error| {
                Status::unavailable(format!(
                    "couldn't read rowless restore transfer scopes: {error}"
                ))
            })?
        };
        let mut checked_paths = std::collections::HashSet::new();
        let mut tracked_holds = Vec::new();
        let mut rowless_blockers = Vec::new();
        for (sandbox_id, scope) in rowless_scopes {
            if !wanted() {
                return Ok(None);
            }
            let id = sandbox_id.parse::<SandboxId>().map_err(|error| {
                Status::unavailable(format!(
                    "invalid sandbox id {sandbox_id} in rowless restore transfer scope: {error}"
                ))
            })?;
            let staged_root = self.restore_staging_root(id, scope.transfer_scope_id);
            checked_paths.insert(staged_root.clone());
            let staged_snapshots = staged_root.join("snapshots");
            let (backup, _) =
                inspect_eviction_snapshots(&staged_snapshots, None).map_err(|error| {
                    Status::unavailable(format!(
                        "couldn't list {}: {error}",
                        staged_snapshots.display()
                    ))
                })?;
            if let Some(backup) = backup {
                if tracked_ids.contains(&sandbox_id) {
                    tracked_holds.push(sandbox_id);
                } else {
                    rowless_blockers.push((
                        Some(id.to_string()),
                        format!(
                            "retained restore-upgrade backup {backup} in restore staging \
                             directory {}",
                            staged_root.display()
                        ),
                    ));
                }
            } else {
                let expected = crate::snapshot_restore::remote_restore_metadata_staging_dir(
                    &id.to_string(),
                    scope.transfer_scope_id,
                );
                if scope.staging_dir != expected.to_string_lossy() {
                    return Err(Status::unavailable(format!(
                        "rowless restore scope for sandbox {sandbox_id} has mismatched staging \
                         path; preserving evidence"
                    )));
                }
            }
        }
        if !wanted() {
            return Ok(None);
        }
        let entries = match std::fs::read_dir(self.cache_root()) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                tracked_holds.sort();
                tracked_holds.dedup();
                rowless_blockers.sort_by(|left, right| left.1.cmp(&right.1));
                return Ok(Some(RestoreStagingBackupScan {
                    tracked_holds,
                    rowless_blockers,
                }));
            }
            Err(error) => {
                return Err(Status::unavailable(format!(
                    "couldn't list {}: {error}",
                    self.cache_root().display()
                )));
            }
        };
        for entry in entries {
            if !wanted() {
                return Ok(None);
            }
            let entry = entry.map_err(|error| {
                Status::unavailable(format!(
                    "couldn't read entry in {}: {error}",
                    self.cache_root().display()
                ))
            })?;
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            let Some((raw_id, raw_scope)) = name
                .strip_prefix('.')
                .and_then(|rest| rest.split_once(".restore-"))
            else {
                continue;
            };
            if raw_id.is_empty() || raw_scope.is_empty() {
                continue;
            }
            let path = entry.path();
            if checked_paths.contains(&path) {
                continue;
            }
            let file_type = match entry.file_type() {
                Ok(file_type) => file_type,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => {
                    return Err(Status::unavailable(format!(
                        "couldn't inspect {}: {error}",
                        path.display()
                    )));
                }
            };
            if !file_type.is_dir() {
                continue;
            }
            let snapshots_dir = path.join("snapshots");
            let (backup, _) =
                inspect_eviction_snapshots(&snapshots_dir, None).map_err(|error| {
                    Status::unavailable(format!(
                        "couldn't list {}: {error}",
                        snapshots_dir.display()
                    ))
                })?;
            if let Some(backup) = backup {
                if tracked_ids.contains(raw_id) {
                    tracked_holds.push(raw_id.to_owned());
                } else {
                    let parsed_id = raw_id
                        .parse::<SandboxId>()
                        .ok()
                        .filter(|id| id.to_string() == raw_id)
                        .map(|id| id.to_string());
                    rowless_blockers.push((
                        parsed_id,
                        format!(
                            "retained restore-upgrade backup {backup} in restore staging \
                             directory {}",
                            path.display()
                        ),
                    ));
                }
            }
        }
        tracked_holds.sort();
        tracked_holds.dedup();
        rowless_blockers.sort_by(|left, right| left.1.cmp(&right.1));
        Ok(Some(RestoreStagingBackupScan {
            tracked_holds,
            rowless_blockers,
        }))
    }

    async fn evict_local_sandbox_owned(
        &self,
        sandbox_id: &str,
        claim: EvictionClaim,
        expected_updated_at: Option<&str>,
    ) -> Result<(), Status> {
        let CleanupLockTryResult::Acquired(fence) = self.try_cleanup_fence(sandbox_id) else {
            return Err(Status::unavailable(
                "sandbox cleanup is active; retry eviction",
            ));
        };
        let row = {
            let db = self.db_conn()?;
            crate::db::read::sandbox(&db, sandbox_id)
                .map_err(|e| Status::internal(format!("db sandbox lookup failed: {e}")))?
                .ok_or_else(|| Status::not_found(format!("sandbox {sandbox_id} not found")))?
        };

        // A suspended row's eviction deletes every local artifact of the
        // sandbox, and a backup being admitted (`enqueue_artifact_backup`
        // holds the artifact lock from reading the row until its upload job
        // is persisted) would lose its source; the claim's upload clause
        // sees only a persisted job. Take the artifact lock first (matching
        // in-place restore's `artifact -> staging` lock order) without waiting:
        // a backup or in-place restore holding it refuses the eviction with
        // `artifact_lock_held_status`, which skips cleanly without inflating
        // eviction failure metrics, and an admission that waits for it finds
        // the row `deleting` and refuses itself. Never waiting is what keeps
        // the lock order free of cycles, and the guard is dropped before the
        // cleanup, whose finalization takes the same lock.
        let artifact_guard = match claim {
            EvictionClaim::SuspendedPinned(_)
            | EvictionClaim::DeletedSuspended(_)
            | EvictionClaim::StaleUpgradeCopy { .. } => Some(
                self.write_gate
                    .try_lock(sandbox_id, DrainCompatible::Eviction)
                    .ok_or_else(|| artifact_lock_held_status(sandbox_id))?,
            ),
            EvictionClaim::Stopped
            | EvictionClaim::FailedRestoring
            | EvictionClaim::Quarantined
            | EvictionClaim::TeardownSuspendPermanentlyFailed { .. }
            | EvictionClaim::TeardownExecutionRetired { .. } => None,
        };
        // Exclude live restore staging across all eviction claims. Taking the
        // lock non-blocking here proves no staging pull is live while we scan
        // both canonical and restore-scope `snapshots/` directories and commit
        // the SQLite claim; `DeleteRow` cleanup takes the same lock blocking
        // afterward. Refusal is a marked `FailedPrecondition`, so disk-pressure
        // and stale-copy eviction report it as a pre-claim hold/skip rather
        // than a post-claim failure, while cluster-deleted eviction maps the
        // marker to `Aborted` for next-sync retry.
        let staging_guard = self
            .auto_lifecycle
            .try_staging_guard(sandbox_id)
            .ok_or_else(|| staging_lock_held_status(sandbox_id))?;
        let check_unrecorded = matches!(
            claim,
            EvictionClaim::SuspendedPinned(_) | EvictionClaim::StaleUpgradeCopy { .. }
        );
        let row_retains_filesystem =
            row.erase_safety() == crate::db::SandboxEraseSafety::RetainedFilesystemOnlyCopy;
        // Walk `snapshots/` on Tokio's blocking pool directly (without waiting
        // behind bulk `artifact_io` artifact copies) while carrying the drain
        // state writer, cleanup fence, staging lock, and artifact lock inside
        // the task so Tokio workers never block on filesystem I/O and
        // cancellation cannot release the guards before the scan finishes. The
        // guards are returned still held through the SQLite claim below.
        let writer = super::drain::inherited_state_writer(&self.drain_state);
        let service = self.clone();
        let span = tracing::Span::current();
        let sandbox_id_owned = sandbox_id.to_owned();
        let (fence, staging_guard, artifact_guard) = tokio::task::spawn_blocking(move || {
            span.in_scope(move || {
                let _writer = writer;
                service.refuse_eviction_snapshot_blockers(
                    &sandbox_id_owned,
                    check_unrecorded,
                    row_retains_filesystem,
                )?;
                Ok::<_, Status>((fence, staging_guard, artifact_guard))
            })
        })
        .await
        .map_err(|error| Status::internal(format!("eviction snapshot scan task: {error}")))??;
        #[cfg(test)]
        if artifact_guard.is_some() {
            crate::auto_lifecycle::AutoLifecycleCoordinator::rendezvous(
                &self.auto_lifecycle.eviction_claim_barrier,
            )
            .await;
        }
        let claimed = {
            let db = self.db_conn()?;
            match &claim {
                EvictionClaim::SuspendedPinned(proven_pin) => {
                    let pin = proven_pin.map(|id| id.to_string());
                    crate::db::claim_suspended_sandbox_for_eviction(
                        &db,
                        sandbox_id,
                        pin.as_deref(),
                        expected_updated_at,
                    )
                }
                EvictionClaim::DeletedSuspended(pin) => {
                    let pin = pin.map(|id| id.to_string());
                    crate::db::claim_deleted_suspended_sandbox_for_eviction(
                        &db,
                        sandbox_id,
                        pin.as_deref(),
                        expected_updated_at,
                    )
                }
                EvictionClaim::StaleUpgradeCopy { pin, generations } => {
                    crate::db::claim_stale_upgrade_copy_for_eviction(
                        &db,
                        sandbox_id,
                        &pin.to_string(),
                        generations,
                    )
                }
                EvictionClaim::Stopped => crate::db::claim_stopped_sandbox_for_eviction(
                    &db,
                    sandbox_id,
                    expected_updated_at.ok_or_else(|| {
                        Status::internal("stopped eviction requires the observed row version")
                    })?,
                ),
                EvictionClaim::FailedRestoring => {
                    let expected_updated_at = expected_updated_at.ok_or_else(|| {
                        Status::internal(
                            "a failed-restoring eviction claim requires the row version it \
                             was decided against",
                        )
                    })?;
                    crate::db::claim_failed_restoring_sandbox_for_eviction(
                        &db,
                        sandbox_id,
                        expected_updated_at,
                    )
                }
                EvictionClaim::Quarantined => {
                    let expected_updated_at = expected_updated_at.ok_or_else(|| {
                        Status::internal("a quarantined eviction claim requires the row version")
                    })?;
                    match crate::db::claim_quarantined_sandbox_for_eviction(
                        &db,
                        sandbox_id,
                        expected_updated_at,
                    ) {
                        Ok(crate::db::QuarantinedEvictionClaim::Claimed) => Ok(true),
                        Ok(crate::db::QuarantinedEvictionClaim::Moved) => Ok(false),
                        // The node-local delete's refusal: a cluster delete
                        // that skipped that delete still can't erase what may
                        // be the only copy. The row stays for an operator's
                        // discard; node-ctl defers and retries the eviction.
                        Ok(crate::db::QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy) => {
                            tracing::warn!(
                                sandbox_id,
                                "refusing cluster-deleted eviction: the retained filesystem may \
                                 be the sandbox's only copy; discard it explicitly to release it"
                            );
                            return Err(
                                pplx_space_sbx_mgr_client::retained_filesystem_only_copy_status(
                                    format!(
                                        "sandbox {sandbox_id}'s retained filesystem may be its \
                                         only copy; only a discard delete erases it"
                                    ),
                                ),
                            );
                        }
                        Err(error) => Err(error),
                    }
                }
                EvictionClaim::TeardownSuspendPermanentlyFailed {
                    staged_artifact,
                    state_changed_at,
                } => crate::db::claim_teardown_suspend_failed_sandbox_for_eviction(
                    &db,
                    sandbox_id,
                    *staged_artifact,
                    state_changed_at,
                ),
                EvictionClaim::TeardownExecutionRetired {
                    execution_generation,
                    staged_artifact,
                } => crate::db::claim_retired_teardown_execution_for_release(
                    &db,
                    sandbox_id,
                    *execution_generation,
                    *staged_artifact,
                ),
            }
            .map_err(|e| Status::internal(format!("eviction claim failed: {e}")))?
        };
        if !claimed {
            return Err(Status::failed_precondition(match &claim {
                EvictionClaim::Stopped => {
                    format!("sandbox {sandbox_id} is no longer stopped at the observed row version")
                }
                EvictionClaim::SuspendedPinned(_) => format!(
                    "sandbox {sandbox_id} is no longer suspended with the proven artifact \
                     pinned, a runtime upgrade or an artifact upload still holds it, or another \
                     of its local artifacts isn't backed up"
                ),
                EvictionClaim::DeletedSuspended(_) => format!(
                    "sandbox {sandbox_id} is no longer suspended with the artifact it pinned, \
                     or a runtime upgrade or an artifact upload still holds it"
                ),
                EvictionClaim::StaleUpgradeCopy { .. } => format!(
                    "sandbox {sandbox_id} is no longer suspended with the proven artifact \
                     pinned at the activation generations checked, a runtime upgrade or an \
                     artifact upload still holds it, or another of its local artifacts isn't \
                     backed up"
                ),
                EvictionClaim::FailedRestoring => format!(
                    "sandbox {sandbox_id} is no longer a failed cross-node restore at the \
                     version the eviction was decided against"
                ),
                EvictionClaim::Quarantined => format!(
                    "sandbox {sandbox_id} is no longer quarantined at the version the eviction was decided against"
                ),
                EvictionClaim::TeardownSuspendPermanentlyFailed { .. } => format!(
                    "sandbox {sandbox_id} is no longer a terminally failed teardown suspend \
                     with the staged artifact the eviction was decided against"
                ),
                EvictionClaim::TeardownExecutionRetired {
                    execution_generation,
                    ..
                } => format!(
                    "sandbox {sandbox_id} is no longer suspending generation \
                     {execution_generation} with the artifact the cluster refused"
                ),
            }));
        }
        // The row is `deleting` now; release the staging and artifact locks
        // before the cleanup re-acquires them.
        drop(staging_guard);
        drop(artifact_guard);

        self.watchdog.remove_sandbox(sandbox_id).await;
        self.snapshot_scheduler.remove_sandbox(sandbox_id).await;

        let (typed_id, uuid8) = Self::cleanup_identity(sandbox_id, Some(&row.uuid8))?;
        let admission = CleanupAdmission::persisted(
            typed_id,
            row.space_api_route_identity.execution_generation,
            None,
            fence,
        );
        self.run_admitted_cleanup_to_completion(
            SynchronousCleanupRequest {
                sandbox_id,
                uuid8: uuid8.as_str(),
                keep_filesystem: false,
                context: "eviction cleanup failed",
                completion: CleanupCompletion::DeleteRow,
                published_artifact: None,
                immediate_kill: Self::cleanup_immediate_kill(CleanupCompletion::DeleteRow),
                guest_flush: crate::db::cleanup_jobs::GuestFlush::Unrequested,
            },
            admission,
        )
        .await?;
        self.auto_lifecycle.remove_sandbox(sandbox_id);
        mark_sandbox_dirty(&self.db, sandbox_id);
        Ok(())
    }

    /// Evict the local presence of a sandbox the cluster authoritatively
    /// reports deleted (no `sandboxes` row at all — rows are hard-deleted
    /// on delete). Unlike the disk-pressure eviction loop this requires no
    /// backup proof: with the cluster row gone the sandbox can never be
    /// restored, so the local bytes are unreclaimable by any other path.
    /// Guards, in order:
    /// - the UDS peer must be in [`ALLOW_SANDBOX_CLUSTER_DELETED_EVICT`]
    ///   (node-ctl, root, or the local operator role — the callers that
    ///   can carry the authoritative cluster signal);
    /// - the local row must still be `stopped`, `quarantined`, `suspended`, or `restoring`
    ///   with a persisted cross-node staging failure — the row a failed cross-node
    ///   restore keeps on the target "for retry", which no other path
    ///   reclaims once the cluster row is gone — or `suspending` with the
    ///   permanently-refused-teardown-backup marker, the row a teardown
    ///   suspend leaves behind when the cluster can no longer accept its
    ///   backup. A `restoring` row without its marker is a first-attempt
    ///   restore and is refused, as is a `suspending` row without its own:
    ///   both are still-live shapes. Neither marker proves nothing is in
    ///   flight on its own — see [`EvictionClaim::FailedRestoring`] and
    ///   [`EvictionClaim::TeardownSuspendPermanentlyFailed`] for what
    ///   actually makes each teardown safe;
    /// - the owner must be a platform user (`user:<uuid>`): "no cluster
    ///   row" is only evidence of deletion for rows the cluster minted.
    ///   Local-provenance sandboxes (operator `space-sbxmgr create`,
    ///   template-manager base-snapshot builds, orphan-adopted rows) never
    ///   had one, and pool slots (`pool_template` set) get theirs only at
    ///   claim — all are refused;
    /// - it must have been quiescent for the configured window so the
    ///   eviction cannot race a transition in flight between the caller's
    ///   read and this call — read on `updated_at` for `stopped`, `suspended`, `restoring`
    ///   and `quarantined`, and on `state_changed_at` (time since entering
    ///   `suspending`, not since the backup was refused) for the terminal
    ///   teardown suspend, whose row is touched by live loops without
    ///   changing (see [`EvictionClaim::TeardownSuspendPermanentlyFailed`]);
    /// - a `suspended` row a runtime upgrade still owns, or whose artifacts an
    ///   upload may still read, is refused as `Aborted`, so the caller retries
    ///   on its next sync: the hold ends on its own, by the upgrade's
    ///   recovery or the upload's last attempt;
    /// - the teardown CAS (`suspended → deleting` with the pinned-artifact
    ///   identity re-asserted and no such hold, `restoring/quarantined → deleting` at the exact row
    ///   version read, or `suspending → deleting` with the marker, staged
    ///   artifact and `state_changed_at` re-asserted) closes the remaining
    ///   window.
    ///
    /// The teardown itself runs on a detached task: a caller that gives up
    /// (timeout, facet-budget cancellation) cannot strand a claimed row in
    /// `deleting` with its bytes half-removed — the task runs to its own
    /// completion and emits the terminal metrics/event either way. A crash
    /// mid-teardown converges through the existing startup recovery of
    /// `deleting` rows.
    pub(crate) async fn evict_cluster_deleted_sandbox(
        &self,
        request: Request<crate::proto::EvictClusterDeletedSandboxRequest>,
    ) -> Result<Response<crate::proto::EvictClusterDeletedSandboxResponse>, Status> {
        self.authorize_peer(
            &request,
            "EvictClusterDeletedSandbox",
            ALLOW_SANDBOX_CLUSTER_DELETED_EVICT,
        )?;
        let sandbox_id = request
            .into_inner()
            .sandbox_id
            .parse::<SandboxId>()
            .map_err(|error| {
                Status::invalid_argument(format!("sandbox_id is not a valid sandbox id: {error}"))
            })?
            .to_string();
        // Both reads come off the same connection back to back, and every
        // claim re-asserts what it decided against, so a row that moves
        // between them fails its CAS rather than being acted on.
        let (row, state_changed_at, held) = {
            let db = self.db_conn()?;
            let row = crate::db::read::sandbox(&db, &sandbox_id)
                .map_err(|e| Status::internal(format!("db sandbox lookup failed: {e}")))?
                .ok_or_else(|| Status::not_found(format!("sandbox {sandbox_id} not found")))?;
            let state_changed_at = crate::db::read::state_changed_at_witness(&db, &sandbox_id)
                .map_err(|e| Status::internal(format!("db sandbox lookup failed: {e}")))?
                .ok_or_else(|| Status::not_found(format!("sandbox {sandbox_id} not found")))?;
            // Only a suspended row's claim waits for a hold.
            let held = if row.state.is_unowned(crate::state::SandboxState::Suspended) {
                suspended_eviction_hold(&db, &sandbox_id)?
            } else {
                None
            };
            (row, state_changed_at, held)
        };
        let claim = match row.state.unowned() {
            Some(crate::state::SandboxState::Stopped) => EvictionClaim::Stopped,
            Some(crate::state::SandboxState::Quarantined) => EvictionClaim::Quarantined,
            // The claim refuses the row while an upgrade or an upload holds it,
            // and such a hold ends on its own, so it's answered as a pull in
            // flight is: retry on the next sync, not after a back-off.
            Some(crate::state::SandboxState::Suspended) if let Some(hold) = held => {
                return Err(held_status(&sandbox_id, &hold));
            }
            Some(crate::state::SandboxState::Suspended) => {
                EvictionClaim::DeletedSuspended(row.current_local_artifact_id)
            }
            Some(crate::state::SandboxState::Restoring)
                if row
                    .failure_reason
                    .as_deref()
                    .is_some_and(|reason| !reason.trim().is_empty()) =>
            {
                EvictionClaim::FailedRestoring
            }
            Some(crate::state::SandboxState::Restoring) => {
                return Err(Status::failed_precondition(format!(
                    "sandbox {sandbox_id} is restoring with no persisted staging failure; \
                     refusing cluster-deleted eviction"
                )));
            }
            Some(crate::state::SandboxState::Suspending)
                if row.failure_reason.as_deref()
                    == Some(
                        pplx_space_sbx_mgr_client::TEARDOWN_SUSPEND_BACKUP_PERMANENTLY_FAILED_REASON,
                    ) =>
            {
                // The marker is written only together with the artifact the
                // refused backup staged, so a marked row without one has had
                // its pin cleared by something else and is no longer this
                // shape.
                let staged_artifact = row.current_local_artifact_id.ok_or_else(|| {
                    Status::failed_precondition(format!(
                        "sandbox {sandbox_id} carries the terminal teardown-backup marker with \
                         no staged artifact pinned; refusing cluster-deleted eviction"
                    ))
                })?;
                EvictionClaim::TeardownSuspendPermanentlyFailed {
                    staged_artifact,
                    state_changed_at: state_changed_at.clone(),
                }
            }
            Some(crate::state::SandboxState::Suspending) => {
                return Err(Status::failed_precondition(format!(
                    "sandbox {sandbox_id} is suspending with no permanently refused teardown \
                     backup; refusing cluster-deleted eviction"
                )));
            }
            _ => {
                let state = row.state;
                return Err(Status::failed_precondition(format!(
                    "sandbox {sandbox_id} is {state}, not suspended, quarantined, a failed cross-node \
                     restore, or a terminally failed teardown suspend; refusing \
                     cluster-deleted eviction"
                )));
            }
        };
        if !row.user.is_platform_user() {
            return Err(Status::failed_precondition(format!(
                "sandbox {sandbox_id} is owned by {owner}, not a platform user; the cluster \
                 never owned this row, so its absence there does not authorize teardown",
                owner = row.user
            )));
        }
        if row.pool_template.is_some() {
            return Err(Status::failed_precondition(format!(
                "sandbox {sandbox_id} is an unclaimed pool slot; pool slots have no cluster \
                 row until claimed and must not be evicted as cluster-deleted"
            )));
        }
        // Which clock the window runs on depends on the shape, because what
        // "quiet" can mean depends on the shape. A `suspended` or `restoring`
        // row has no resident runtime; the auto-lifecycle scheduler can still
        // write it, but every such write only restarts the window, so
        // `updated_at` errs toward waiting. Quarantined rows use the same
        // conservative window; teardown still releases any resident runtime.
        // A stranded `suspending` row is
        // still being written every few seconds by loops that change nothing
        // (see [`EvictionClaim::TeardownSuspendPermanentlyFailed`]), so it is
        // read on `state_changed_at`: time since the row entered `suspending`,
        // which moves only when the suspend actually ends. It is not time
        // since the backup was refused, so a refusal found after the window
        // has elapsed is eligible at once; the marker, the identity claim and
        // the fenced cleanup carry the safety, not an extra wait.
        let (quiescence_column, quiescence_since) = match &claim {
            EvictionClaim::TeardownSuspendPermanentlyFailed { .. } => {
                ("state_changed_at", state_changed_at.as_str())
            }
            EvictionClaim::Stopped
            | EvictionClaim::SuspendedPinned(_)
            | EvictionClaim::DeletedSuspended(_)
            | EvictionClaim::FailedRestoring
            | EvictionClaim::Quarantined => ("updated_at", row.updated_at.as_str()),
            EvictionClaim::TeardownExecutionRetired { .. }
            | EvictionClaim::StaleUpgradeCopy { .. } => {
                return Err(Status::internal(
                    "a cluster-deleted eviction never claims a retired teardown execution or a \
                     runtime upgrade's stale copy",
                ));
            }
        };
        let quiescent_since_secs = crate::db::timestamps::EpochSeconds::parse(quiescence_since)
            .map_err(|_| {
                Status::failed_precondition(format!(
                    "sandbox {sandbox_id} has malformed {quiescence_column} \
                     {quiescence_since:?}; operator repair required"
                ))
            })?;
        let quiescence_secs = self.cluster_deleted_eviction_quiescence.as_secs();
        let idle_secs =
            crate::sandbox_eviction::now_secs().saturating_sub(quiescent_since_secs.unsigned());
        if idle_secs < quiescence_secs {
            // Still `FailedPrecondition` — the row is fine, only too fresh —
            // but the refusal says WHEN it stops being too fresh, so node-ctl
            // can retry at quiescence end instead of applying the flat
            // per-id back-off it keeps for refusals with no such horizon.
            let remaining = Duration::from_secs(quiescence_secs.saturating_sub(idle_secs));
            return Err(pplx_space_common_grpc::with_retry_after(
                Status::failed_precondition(format!(
                    "sandbox {sandbox_id} last moved {idle_secs}s ago by {quiescence_column}; \
                     refusing eviction inside the {quiescence_secs}s quiescence window \
                     (retry_after_ms={})",
                    remaining.as_millis()
                )),
                remaining,
            ));
        }

        // Detached (and tracked) so a dropped RPC future cannot abandon
        // the teardown between the CAS claim and cleanup completion;
        // terminal telemetry, and the pre-delete size estimate whose
        // directory walk can outlive the caller's deadline, live inside
        // the task for the same reason. node-ctl gives this call a 10 s
        // deadline and treats its expiry as an eviction still in progress,
        // so the teardown runs under its own root linked to the request
        // rather than in the request's span, which it would hold open past
        // that deadline. Shutdown aborts cooperatively:
        // a row already claimed into `deleting` converges through the
        // startup recovery of `deleting` rows, the same contract as a
        // crash mid-teardown.
        let cache_dir = crate::sandbox_eviction::sandbox_cache_dir(&sandbox_id);
        let service = self.clone();
        let shutdown = self.shutdown_token.clone();
        let state_before = row.state;
        let checked_updated_at = row.updated_at.clone();
        // A call from an untraced caller, such as a background reconcile,
        // has no request behind it, so its teardown gets no root of its own.
        let span = if pplx_space_observability::trace_propagation::traceparent_for_span(
            &tracing::Span::current(),
        )
        .is_some()
        {
            super::drain::detached_trace_span("EvictClusterDeletedSandbox", &sandbox_id)
        } else {
            tracing::Span::none()
        };
        let suspended_claim = matches!(
            claim,
            EvictionClaim::SuspendedPinned(_) | EvictionClaim::DeletedSuspended(_)
        );
        let teardown = async move {
            let reason = crate::sandbox_eviction::EvictReason::ClusterRowAbsent;
            // Size estimate before the directory disappears; log/event
            // only, so it races shutdown too — service drain waits on
            // this tracked task and must not be held up by a slow
            // directory walk (the detached blocking thread finishes on
            // its own, its result discarded).
            let dir_for_size = cache_dir.clone();
            let size_walk = tokio::task::spawn_blocking(move || {
                crate::snapshot_gc::dir_size_bytes(std::path::Path::new(&dir_for_size))
            });
            let bytes = tokio::select! {
                _ = shutdown.cancelled() => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        "shutdown during cluster-deleted eviction size estimate; nothing \
                         claimed, retry on successor",
                    );
                    return Err(Status::unavailable(
                        "sandbox manager is shutting down; retry on successor",
                    ));
                }
                joined = size_walk => joined.unwrap_or(0),
            };
            let result = tokio::select! {
                _ = shutdown.cancelled() => {
                    tracing::warn!(
                        sandbox_id = %sandbox_id,
                        "shutdown during cluster-deleted eviction; any claimed row converges \
                         via startup recovery of deleting rows",
                    );
                    return Err(Status::unavailable(
                        "sandbox manager is shutting down; retry on successor",
                    ));
                }
                result = service.evict_local_sandbox(
                    &sandbox_id,
                    claim,
                    // The owner/pool/quiescence proof above was checked
                    // against this exact row version; for the `suspended`
                    // `restoring` and `quarantined` shapes any write in the size-walk gap
                    // bumps updated_at and fails the claim. The terminal
                    // teardown-suspend shape ignores this and re-asserts
                    // its own identity instead, because on that row
                    // updated_at moves without the row changing.
                    Some(&checked_updated_at),
                ) => result,
            };
            if result.is_ok() {
                crate::metrics::sandbox_eviction::logical_bytes_freed(reason.as_str(), bytes);
                tracing::info!(
                    sandbox_id = %sandbox_id,
                    reason = reason.as_str(),
                    state_before = %state_before,
                    bytes,
                    idle_secs,
                    "cluster-deleted sandbox: local presence evicted",
                );
            }
            // Report before translating pre-claim `FailedPrecondition` holds
            // (artifact lock, staging lock, or suspended hold) into `Aborted`
            // for node-ctl next-sync retry, so a pre-claim hold is never
            // counted as a post-claim `LocalEvictionFailed`.
            crate::sandbox_eviction::report_eviction_outcome(
                &sandbox_id,
                reason,
                pplx_space_events::SandboxEventDetails::default()
                    .with_from_status(state_before)
                    .local_path(cache_dir),
                &result,
                "cluster-deleted eviction: local delete failed; row left in deleting for \
                 cleanup retry",
            );
            // A hold that appeared after the check above refused the claim
            // the same way; answer it as the check would have. So is another
            // operation holding the sandbox's artifacts or staging lock, which
            // ends on its own too.
            match result {
                Err(status) if status.metadata().contains_key(ARTIFACT_LOCK_HELD_METADATA) => Err(
                    held_status(&sandbox_id, "another operation on its artifacts"),
                ),
                Err(status) if status.metadata().contains_key(STAGING_LOCK_HELD_METADATA) => {
                    Err(Status::aborted(format!(
                        "sandbox {sandbox_id} has a restore staging pull in flight; retry the \
                         cluster-deleted eviction on the next sync"
                    )))
                }
                Err(status)
                    if suspended_claim && status.code() == tonic::Code::FailedPrecondition =>
                {
                    // A read that fails names no hold, and the claim's own
                    // refusal stands.
                    let held = service
                        .db_conn()
                        .and_then(|db| suspended_eviction_hold(&db, &sandbox_id))
                        .ok()
                        .flatten();
                    Err(held.map_or(status, |hold| held_status(&sandbox_id, &hold)))
                }
                result => result,
            }
        };
        let teardown = self.task_tracker.spawn(teardown.instrument(span));
        teardown.await.map_err(|join_error| {
            Status::internal(format!("eviction task failed: {join_error}"))
        })??;

        Ok(Response::new(
            crate::proto::EvictClusterDeletedSandboxResponse {},
        ))
    }

    /// Spawn the cold-sandbox eviction loop. No-op when
    /// `SPACE_SBX_EVICT_ENABLED` is unset. Wired alongside the other
    /// reconcilers in main.rs.
    pub fn start_sandbox_eviction(
        &self,
        shutdown_token: tokio_util::sync::CancellationToken,
        task_tracker: &tokio_util::task::TaskTracker,
    ) {
        let service = self.clone();
        let cfg = crate::sandbox_eviction::EvictionConfig::from_env();
        task_tracker.spawn(async move {
            crate::sandbox_eviction::run_loop(service, cfg, shutdown_token).await;
        });
    }
}
