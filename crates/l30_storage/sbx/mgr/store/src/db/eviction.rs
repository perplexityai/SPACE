//! Eviction claims over settled sandboxes.

use super::runtime_upgrades::UNRETIRED_UPGRADE_PHASES_SQL;
use super::*;

#[cfg(test)]
mod tests;

/// Atomically claim a `suspended` sandbox for cold-sandbox eviction by
/// flipping it to `deleting`. The CAS guards two invariants at once:
///
/// - `state = 'suspended'` — a concurrent resume/restore that already
///   moved the state wins; once the row is in `deleting`, the
///   lifecycle state machine rejects incoming restores and the
///   standard `CleanupCompletion::DeleteRow` machinery treats the
///   cleanup as current.
/// - `current_local_artifact_id` must still equal the identity the
///   eviction decision **proved** (`expected_pin`; `None` asserts the
///   row is still unpinned for the legacy class). This binds the
///   delete to the exact bytes that were proven backed: a fast
///   resume + re-suspend between the decision read and this claim
///   mints a new, unproven pin and the claim fails.
///
/// - `updated_at` must still equal `expected_updated_at` when the
///   caller proved additional predicates (owner, pool, quiescence)
///   against a specific row version: every row mutation bumps
///   `updated_at`, so binding the claim to it extends the CAS to the
///   whole proof, not just state + pin. `None` keeps the historical
///   state + pin contract for the disk-pressure loop, whose proof is
///   the pin itself.
///
/// - no runtime upgrade still owns the row (it fences it, or still owes the
///   retirement of the checkpoint it superseded): the upgrade's preserved
///   disk and its recovery record live in the presence the eviction would
///   delete. The fence doesn't move `state`, the pin or `updated_at`, so
///   only this clause keeps an upgrade that began after the decision read
///   from losing them. A rolled-back upgrade's preserved disk lives under
///   the sandbox's cache directory, which the eviction's cleanup removes.
/// - no upload of the sandbox's artifacts is pending, running or still
///   cancelling: the eviction deletes every local artifact of the sandbox,
///   not only the proven pin, and an upload that hasn't read its source yet
///   would lose it. The `cancelling` probe is its own clause so the
///   pending-or-running one keeps the per-sandbox in-flight index, which
///   covers only those two. The disk-pressure loop's candidate scan skips such rows, and ones
///   an upgrade owns, before paying for a proof; this holds both conditions
///   through the claim, for every caller.
///
/// Returns `false` (and changes nothing) when any condition no longer
/// holds.
pub fn claim_suspended_sandbox_for_eviction(
    conn: &Connection,
    id: &str,
    expected_pin: Option<&str>,
    expected_updated_at: Option<&str>,
) -> Result<bool> {
    claim_suspended(conn, id, expected_pin, expected_updated_at, true)
}

/// [`claim_suspended_sandbox_for_eviction`] for a sandbox the cluster deleted,
/// whose other local artifacts don't hold the claim back: the cluster's
/// snapshot rows go with its sandbox row (`snapshots` references `sandboxes`
/// `ON DELETE CASCADE`), so a named snapshot no longer exists once its
/// sandbox doesn't.
pub fn claim_deleted_suspended_sandbox_for_eviction(
    conn: &Connection,
    id: &str,
    expected_pin: Option<&str>,
    expected_updated_at: Option<&str>,
) -> Result<bool> {
    claim_suspended(conn, id, expected_pin, expected_updated_at, false)
}

fn claim_suspended(
    conn: &Connection,
    id: &str,
    expected_pin: Option<&str>,
    expected_updated_at: Option<&str>,
    others_backed: bool,
) -> Result<bool> {
    let tx = immediate_transaction(conn)?;
    // `IS` matches an unpinned row for a `None` pin.
    let changed = tx.execute(
        &format!(
            "UPDATE sandboxes
         SET state = 'deleting',
             state_changed_at = CASE WHEN state != 'deleting' THEN ?1 ELSE state_changed_at END,
             updated_at = ?1
         WHERE id = ?2 AND state = 'suspended'
           AND current_local_artifact_id IS ?3
           AND (?4 IS NULL OR updated_at = ?4)
           AND NOT EXISTS (
             SELECT 1 FROM sandbox_runtime_upgrades
             WHERE sandbox_id = ?2
               AND phase IN {UNRETIRED_UPGRADE_PHASES_SQL}
           )
           AND NOT EXISTS (
             SELECT 1 FROM jobs
             WHERE kind = 'snapshot_upload' AND subject_id = ?2
               AND status IN ('pending', 'running')
           )
           AND NOT EXISTS (
             SELECT 1 FROM jobs
             WHERE kind = 'snapshot_upload' AND status = 'cancelling'
               AND subject_id = ?2
           )
           AND (?5 = 0 OR NOT EXISTS (
             SELECT 1 FROM local_artifacts a
             WHERE a.sandbox_id = ?2
               AND a.local_artifact_id IS NOT ?3
               AND a.backup_completed_at IS NULL
           ))"
        ),
        params![now()?, id, expected_pin, expected_updated_at, others_backed],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(changed == 1)
}

/// What a `sandboxes` row records of its activations' generations: the
/// current and the retained route and execution generations, which an
/// activation's generation fence reads. A claim re-asserts the whole witness:
/// `updated_at` is kept in whole seconds, so an activation and its
/// compensation within one second can move a generation and leave it
/// unchanged.
#[derive(Clone, Debug, PartialEq)]
pub struct ActivationGenerations([rusqlite::types::Value; 4]);

/// `sandbox_id`'s [`ActivationGenerations`], `None` without a row.
pub(crate) fn activation_generations(
    conn: &Connection,
    sandbox_id: &str,
) -> Result<Option<ActivationGenerations>> {
    conn.query_row(
        "SELECT space_api_route_generation,
                    space_api_route_execution_generation,
                    last_observed_route_generation,
                    last_observed_execution_generation
               FROM sandboxes
              WHERE id = ?1",
        params![sandbox_id],
        |row| {
            Ok(ActivationGenerations([
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
            ]))
        },
    )
    .optional()
}

/// Whether an upload of `sandbox_id`'s artifacts is pending, running or still
/// cancelling, and so may still read its source.
pub(crate) fn snapshot_upload_in_flight(conn: &Connection, sandbox_id: &str) -> Result<bool> {
    conn.query_row(
        "SELECT EXISTS (
             SELECT 1 FROM jobs
             WHERE kind = 'snapshot_upload' AND subject_id = ?1
               AND status IN ('pending', 'running')
         ) OR EXISTS (
             SELECT 1 FROM jobs
             WHERE kind = 'snapshot_upload' AND status = 'cancelling'
               AND subject_id = ?1
         )",
        params![sandbox_id],
        |row| row.get(0),
    )
}

/// Atomically claim a `suspended` copy a runtime upgrade replaces with the
/// checkpoint it was decided from, flipping it to `deleting`. The CAS holds
/// what [`claim_suspended_sandbox_for_eviction`] holds for a pinned row (the
/// state, the proven pin, no upgrade owning the row, no upload in flight),
/// and in place of a row version re-asserts `generations`: the upgrade
/// checked its activation against them, and removing the row removes the
/// fence they keep.
///
/// Returns `false` (and changes nothing) when any condition no longer
/// holds.
pub fn claim_stale_upgrade_copy_for_eviction(
    conn: &Connection,
    id: &str,
    pin: &str,
    generations: &ActivationGenerations,
) -> Result<bool> {
    let tx = immediate_transaction(conn)?;
    let [route, execution, retained_route, retained_execution] = &generations.0;
    let changed = tx.execute(
        &format!(
            "UPDATE sandboxes
         SET state = 'deleting',
             state_changed_at = CASE WHEN state != 'deleting' THEN ?1 ELSE state_changed_at END,
             updated_at = ?1
         WHERE id = ?2 AND state = 'suspended'
           AND current_local_artifact_id = ?3
           AND space_api_route_generation IS ?4
           AND space_api_route_execution_generation IS ?5
           AND last_observed_route_generation IS ?6
           AND last_observed_execution_generation IS ?7
           AND NOT EXISTS (
             SELECT 1 FROM sandbox_runtime_upgrades
             WHERE sandbox_id = ?2
               AND phase IN {UNRETIRED_UPGRADE_PHASES_SQL}
           )
           AND NOT EXISTS (
             SELECT 1 FROM jobs
             WHERE kind = 'snapshot_upload' AND subject_id = ?2
               AND status IN ('pending', 'running')
           )
           AND NOT EXISTS (
             SELECT 1 FROM jobs
             WHERE kind = 'snapshot_upload' AND status = 'cancelling'
               AND subject_id = ?2
           )
           AND NOT EXISTS (
             SELECT 1 FROM local_artifacts a
             WHERE a.sandbox_id = ?2
               AND a.local_artifact_id <> ?3
               AND a.backup_completed_at IS NULL
           )"
        ),
        params![
            now()?,
            id,
            pin,
            route,
            execution,
            retained_route,
            retained_execution
        ],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(changed == 1)
}

/// Atomically claim a `restoring` row that carries a persisted cross-node
/// staging failure for cluster-deleted eviction: `restoring → deleting`.
/// The CAS re-asserts the whole shape the eviction decision was made
/// against:
///
/// - `state = 'restoring'` with a non-blank `failure_reason` — the
///   retained-for-retry row `mark_cross_node_restore_staging_failed`
///   leaves. Blank means the marker is absent, matching the Rust guards on
///   both sides (node-ctl's selection and the service's refusal), which
///   use `str::trim`; SQLite's one-argument `trim` strips spaces only, so
///   the whitespace set is spelled out. A `NULL` marker never matches
///   because `trim(NULL) != ''` is `NULL`, so no separate `IS NOT NULL`
///   test is needed.
/// - `current_local_artifact_id IS NULL` — the retryable interrupted
///   restore shape (`sandbox_is_retryable_interrupted_restore`) never
///   carries a pin; asserting it here makes the accepted shape equal the
///   described one instead of following from an argument about writers.
/// - `updated_at = expected_updated_at` — exactly the version the caller
///   read; a restore phase advance, a retry, or any other writer bumps it
///   and fails the claim.
///
/// The marker alone does not mean no restore is live (a retry reuses the
/// row without clearing it); the version check, the caller's quiescence
/// and staging-lock proofs, and the cluster's absent-row report are what
/// make the claim safe. A first-attempt restore with no persisted failure
/// is never claimable by this statement. Returns `false` (and changes
/// nothing) when any condition no longer holds.
pub fn claim_failed_restoring_sandbox_for_eviction(
    conn: &Connection,
    id: &str,
    expected_updated_at: &str,
) -> Result<bool> {
    // The restore columns are only valid on a `restoring` row (the table's
    // CHECK ties `restore_origin` / `restore_phase` / `restore_storage_uri`
    // to that state); every transition out of `restoring` clears them, and
    // so must this one. `state_changed_at` is set unconditionally: the WHERE
    // clause already forbids a row that is not leaving `restoring`.
    let tx = immediate_transaction(conn)?;
    let changed = tx.execute(
        "UPDATE sandboxes
         SET state = 'deleting',
             restore_origin = NULL,
             restore_phase = NULL,
             restore_storage_uri = NULL,
             state_changed_at = ?1,
             updated_at = ?1
         WHERE id = ?2 AND state = 'restoring'
           AND trim(failure_reason, char(9) || char(10) || char(13) || ' ') != ''
           AND current_local_artifact_id IS NULL
           AND updated_at = ?3",
        params![now()?, id, expected_updated_at],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(changed == 1)
}

/// What [`claim_quarantined_sandbox_for_eviction`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QuarantinedEvictionClaim {
    /// The row is `deleting`; its `DeleteRow` cleanup erases it.
    Claimed,
    /// The row isn't `quarantined` at the version the eviction read.
    Moved,
    /// The shared retention policy holds the row
    /// ([`SandboxEraseSafety::RetainedFilesystemOnlyCopy`]): its retained
    /// filesystem may be the sandbox's only copy, so only an operator's
    /// discard delete erases it. Nothing was written.
    RetainedFilesystemOnlyCopy,
}

/// Claim quarantined local state after an authoritative cluster-deleted report.
/// The caller checks platform ownership, pool exclusion, quiescence and holds
/// the cleanup fence and staging lock. Re-checking the row version and state
/// keeps a recovery that advanced the sandbox from losing its local resources.
/// Artifact pins remain until the normal DeleteRow cleanup removes all children.
///
/// A cluster delete can reach the node without its node-local delete, which
/// is what refuses a row the retention policy holds, so the claim applies the
/// same erase-safety classification itself, in its own transaction, and
/// refuses such a row.
pub fn claim_quarantined_sandbox_for_eviction(
    conn: &Connection,
    id: &str,
    expected_updated_at: &str,
) -> Result<QuarantinedEvictionClaim> {
    let tx = immediate_transaction(conn)?;
    if get_sandbox(&tx, id)?.is_some_and(|row| {
        matches!(
            row.erase_safety(),
            SandboxEraseSafety::RetainedFilesystemOnlyCopy
        )
    }) {
        tx.commit()?;
        return Ok(QuarantinedEvictionClaim::RetainedFilesystemOnlyCopy);
    }
    let changed = tx.execute(
        "UPDATE sandboxes
         SET state = 'deleting', state_changed_at = ?1, updated_at = ?1
         WHERE id = ?2 AND state = 'quarantined' AND updated_at = ?3",
        params![now()?, id, expected_updated_at],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(if changed == 1 {
        QuarantinedEvictionClaim::Claimed
    } else {
        QuarantinedEvictionClaim::Moved
    })
}

/// Reclaim retained stopped bytes only after an authoritative cluster deletion.
/// The caller holds the cleanup fence and checks ownership and quiescence;
/// the exact row-version CAS prevents racing a subsequent activation.
pub fn claim_stopped_sandbox_for_eviction(
    conn: &Connection,
    id: &str,
    expected_updated_at: &str,
) -> Result<bool> {
    let tx = immediate_transaction(conn)?;
    let changed = tx.execute(
        sql!(
            "UPDATE sandboxes SET state = 'deleting', state_changed_at = ?1, updated_at = ?1
              WHERE id = ?2 AND state = 'stopped' AND updated_at = ?3"
        ),
        params![now()?, id, expected_updated_at],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(changed == 1)
}

/// Restart the handoff clock on requested-id Create without changing the
/// lifecycle or the legacy idle clock used by stopped/suspended cleanup.
pub fn record_requested_id_reuse(
    conn: &Connection,
    id: &str,
    expected_state: SandboxState,
) -> Result<bool> {
    Ok(conn.execute(
        sql!(
            "UPDATE sandboxes SET requested_id_reuse_at = ?1
              WHERE id = ?2 AND unowned_state = ?3"
        ),
        params![now()?, id, expected_state.as_str()],
    )? == 1)
}

/// The last handoff of this row to a new request or owner, if any.
pub(crate) fn requested_id_reuse_at(conn: &Connection, id: &str) -> Result<Option<String>> {
    conn.query_row(
        sql!("SELECT requested_id_reuse_at FROM sandboxes WHERE id = ?1"),
        params![id],
        |row| row.get(0),
    )
}

/// The local identity for an opt-in cluster-absent eviction. The caller
/// checks age, owner and pool status while reading the row and its witnesses.
#[derive(Clone, Debug)]
pub struct ClusterAbsentEvictionWitness {
    pub state: SandboxState,
    pub state_changed_at: String,
    pub requested_id_reuse_at: Option<String>,
    pub updated_at: Option<String>,
    pub node_execution_id: Option<SandboxActivationAttemptId>,
    pub execution_generation: Option<ExecutionGeneration>,
    pub pid: Option<u32>,
    pub current_local_artifact_id: Option<LocalArtifactId>,
    pub failure_reason: Option<String>,
    pub owner: SandboxOwner,
}

/// What the transaction found when claiming a local sandbox for eviction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LocalEvictionClaim {
    Claimed,
    Moved,
    RetainedFilesystemOnlyCopy,
    SuspendPublicationPending,
    SnapshotUploadInFlight,
    /// Control-plane row still exists and at least one local artifact row has
    /// `backup_completed_at IS NULL`.
    UnbackedLocalArtifact,
}

/// Whether the eviction proof asserts the control-plane sandbox row is absent
/// or still exists elsewhere.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum EvictionProofScope {
    /// Control-plane row is absent (cluster-deleted).
    ClusterRowAbsent,
    /// Control-plane row still exists (placed elsewhere or superseded); any
    /// local artifact without confirmed backup must be preserved.
    ClusterRowExists,
}

fn has_unbacked_local_artifact(tx: &Connection, id: &str) -> Result<bool> {
    let exists: i64 = tx.query_row(
        sql!(
            "SELECT EXISTS (
                SELECT 1 FROM local_artifacts
                WHERE sandbox_id = ?1
                  AND backup_completed_at IS NULL
            )"
        ),
        params![id],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

/// Shared transactional pre-check for local eviction claims: verifies the row
/// still exists in `expected_state`, passes [`SandboxRow::erase_safety`], has
/// no persisted `snapshot_upload` job in flight, and — when the control-plane
/// row still exists — has no local artifact awaiting backup. Callers hold the
/// artifact lock to exclude new backup admission while this transaction runs.
fn check_local_eviction_preconditions(
    tx: &Connection,
    id: &str,
    expected_state: SandboxState,
    scope: EvictionProofScope,
) -> Result<Option<LocalEvictionClaim>> {
    use LocalEvictionClaim as Outcome;
    Ok(match get_sandbox(tx, id)? {
        None => Some(Outcome::Moved),
        Some(row) => match row.erase_safety() {
            SandboxEraseSafety::RetainedFilesystemOnlyCopy => {
                Some(Outcome::RetainedFilesystemOnlyCopy)
            }
            SandboxEraseSafety::SuspendPublicationPending => {
                Some(Outcome::SuspendPublicationPending)
            }
            SandboxEraseSafety::Safe if !row.state.is_unowned(expected_state) => {
                Some(Outcome::Moved)
            }
            SandboxEraseSafety::Safe if snapshot_upload_in_flight(tx, id)? => {
                Some(Outcome::SnapshotUploadInFlight)
            }
            SandboxEraseSafety::Safe
                if scope == EvictionProofScope::ClusterRowExists
                    && has_unbacked_local_artifact(tx, id)? =>
            {
                Some(Outcome::UnbackedLocalArtifact)
            }
            SandboxEraseSafety::Safe => None,
        },
    })
}

/// Claim precisely the observed local episode. No clock that a live resident
/// loop refreshes is required for a resident or stuck Stopping row.
/// Recheck erase safety, persisted uploads, and unretired upgrades in the
/// same transaction as the claim.
pub fn claim_cluster_absent_sandbox_for_eviction(
    conn: &Connection,
    id: &str,
    witness: &ClusterAbsentEvictionWitness,
) -> Result<LocalEvictionClaim> {
    use LocalEvictionClaim as Outcome;

    if !witness.owner.is_platform_user() {
        return Ok(Outcome::Moved);
    }
    let tx = immediate_transaction(conn)?;
    // Upload admission holds the sandbox's artifact lock
    // (enqueue_artifact_backup_authorized for regular, named, and by-ID
    // backups, enqueue_suspend_snapshot_reupload, drive_teardown_suspend_inner,
    // and complete_suspend_snapshot_publication) or its cleanup fence
    // (ensure_suspend_backup_before_cleanup for MarkSuspended recovery).
    // Eviction holds both before opening this transaction, so no upload
    // can be persisted between the check below and the change to deleting.
    if let Some(refusal) = check_local_eviction_preconditions(
        &tx,
        id,
        witness.state,
        EvictionProofScope::ClusterRowAbsent,
    )? {
        tx.commit()?;
        return Ok(refusal);
    }
    let changed = tx.execute(
        &sql!(format!(
            "UPDATE sandboxes
              SET state = 'deleting', state_changed_at = ?1, updated_at = ?1,
                  restore_origin = NULL, restore_phase = NULL, restore_storage_uri = NULL
              WHERE id = ?2 AND unowned_state = ?3
                AND unowned_state IN ('created','stopping','restoring','started','paused','failed')
                AND state_changed_at = ?4 AND requested_id_reuse_at IS ?5
                AND (?6 IS NULL OR updated_at = ?6)
                AND node_execution_id IS ?7 AND space_api_route_execution_generation IS ?8
                AND pid IS ?9 AND failure_reason IS ?10 AND user = ?11
                AND pool_template IS NULL
                AND NOT EXISTS (
                  SELECT 1 FROM sandbox_runtime_upgrades
                  WHERE sandbox_id = ?2 AND phase IN {UNRETIRED_UPGRADE_PHASES_SQL}
                )
                AND current_local_artifact_id IS ?12
                AND (unowned_state != 'restoring' OR current_local_artifact_id IS NULL)"
        )),
        params![
            now()?,
            id,
            witness.state.as_str(),
            witness.state_changed_at,
            witness.requested_id_reuse_at,
            witness.updated_at,
            witness.node_execution_id.map(|id| id.to_string()),
            witness.execution_generation.map(i64::from),
            witness.pid,
            witness.failure_reason,
            witness.owner.to_string(),
            witness.current_local_artifact_id.map(|id| id.to_string()),
        ],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(if changed == 1 {
        Outcome::Claimed
    } else {
        Outcome::Moved
    })
}

/// Local row identity for an opt-in `NOT_PLACED_HERE_NEVER_RAN` eviction of a
/// `created` or unmarked `restoring` row whose cluster row still exists.
#[derive(Clone, Debug)]
pub struct NotPlacedHereNeverRanWitness {
    pub state: SandboxState,
    pub state_changed_at: String,
    pub requested_id_reuse_at: Option<String>,
    pub updated_at: String,
    pub owner: SandboxOwner,
}

/// Atomically claim a `created` or unmarked `restoring` row proved not placed
/// on this node (`NOT_PLACED_HERE_NEVER_RAN`). Re-asserts exact state,
/// `state_changed_at`, `requested_id_reuse_at`, `updated_at`, platform owner,
/// non-pool, unpinned, and blank/absent `failure_reason` on `restoring`.
pub fn claim_not_placed_here_never_ran_for_eviction(
    conn: &Connection,
    id: &str,
    witness: &NotPlacedHereNeverRanWitness,
) -> Result<LocalEvictionClaim> {
    use LocalEvictionClaim as Outcome;

    if !witness.owner.is_platform_user()
        || !matches!(
            witness.state,
            SandboxState::Created | SandboxState::Restoring
        )
    {
        return Ok(Outcome::Moved);
    }
    let tx = immediate_transaction(conn)?;
    if let Some(refusal) = check_local_eviction_preconditions(
        &tx,
        id,
        witness.state,
        EvictionProofScope::ClusterRowExists,
    )? {
        tx.commit()?;
        return Ok(refusal);
    }
    let changed = tx.execute(
        sql!(
            "UPDATE sandboxes
             SET state = 'deleting',
                 state_changed_at = ?1,
                 updated_at = ?1,
                 restore_origin = NULL,
                 restore_phase = NULL,
                 restore_storage_uri = NULL
             WHERE id = ?2
               AND unowned_state = ?3
               AND unowned_state IN ('created', 'restoring')
               AND state_changed_at = ?4
               AND requested_id_reuse_at IS ?5
               AND updated_at = ?6
               AND user = ?7
               AND pool_template IS NULL
               AND current_local_artifact_id IS NULL
               AND (
                   unowned_state != 'restoring'
                   OR restore_origin IS NULL
                   OR restore_origin != 'local'
               )
               AND (
                   unowned_state != 'restoring'
                   OR failure_reason IS NULL
                   OR trim(failure_reason, char(9) || char(10) || char(13) || ' ') = ''
               )"
        ),
        params![
            now()?,
            id,
            witness.state.as_str(),
            witness.state_changed_at,
            witness.requested_id_reuse_at,
            witness.updated_at,
            witness.owner.to_string(),
        ],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(if changed == 1 {
        Outcome::Claimed
    } else {
        Outcome::Moved
    })
}

/// Local runtime identity for an opt-in `EXECUTION_SUPERSEDED` eviction of a
/// `started` or `paused` row whose execution generation was proved retired and
/// superseded on the control plane.
#[derive(Clone, Debug)]
pub struct SupersededExecutionWitness {
    pub state: SandboxState,
    pub execution_generation: ExecutionGeneration,
    pub state_changed_at: String,
    pub requested_id_reuse_at: Option<String>,
    /// Required because node-manager's delete path fences on the node execution
    /// (`node-mgr execution_fence.rs`); a row without `node_execution_id`
    /// cannot authorize a resident teardown.
    pub node_execution_id: SandboxActivationAttemptId,
    pub pid: Option<u32>,
    pub owner: SandboxOwner,
}

/// Atomically claim a `started` or `paused` runtime at `witness.execution_generation`
/// proved superseded by the control plane. Re-asserts exact runtime identity
/// (never `updated_at`, which live resident loops refresh) and refuses while
/// any runtime upgrade, upload job, or un-backed-up local artifact is present.
pub fn claim_superseded_execution_for_eviction(
    conn: &Connection,
    id: &str,
    witness: &SupersededExecutionWitness,
) -> Result<LocalEvictionClaim> {
    use LocalEvictionClaim as Outcome;

    if !witness.owner.is_platform_user()
        || !matches!(witness.state, SandboxState::Started | SandboxState::Paused)
    {
        return Ok(Outcome::Moved);
    }
    let tx = immediate_transaction(conn)?;
    if let Some(refusal) = check_local_eviction_preconditions(
        &tx,
        id,
        witness.state,
        EvictionProofScope::ClusterRowExists,
    )? {
        tx.commit()?;
        return Ok(refusal);
    }
    let changed = tx.execute(
        &format!(
            "UPDATE sandboxes
             SET state = 'deleting',
                 state_changed_at = ?1,
                 updated_at = ?1
             WHERE id = ?2
               AND unowned_state = ?3
               AND unowned_state IN ('started', 'paused')
               AND space_api_route_execution_generation = ?4
               AND state_changed_at = ?5
               AND requested_id_reuse_at IS ?6
               AND node_execution_id = ?7
               AND pid IS ?8
               AND user = ?9
               AND pool_template IS NULL
               AND NOT EXISTS (
                 SELECT 1 FROM sandbox_runtime_upgrades
                 WHERE sandbox_id = ?2
                   AND phase IN {UNRETIRED_UPGRADE_PHASES_SQL}
               )"
        ),
        params![
            now()?,
            id,
            witness.state.as_str(),
            i64::from(witness.execution_generation),
            witness.state_changed_at,
            witness.requested_id_reuse_at,
            witness.node_execution_id.to_string(),
            witness.pid,
            witness.owner.to_string(),
        ],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(if changed == 1 {
        Outcome::Claimed
    } else {
        Outcome::Moved
    })
}

/// Claim a `suspending` row whose teardown suspend is terminally stuck, for
/// the cluster-deleted eviction.
///
/// The CAS re-asserts the row's **identity**, not its version: still
/// `suspending`, still carrying exactly the terminal marker (a `suspending`
/// row with any other failure reason still has a publication path and is not
/// this shape), still pinning the exact artifact the refused backup staged,
/// and still at the `state_changed_at` the decision was taken against.
/// Nothing can leave that tuple intact while moving the sandbox on: every
/// path out of `suspending` rewrites `state` and `state_changed_at` together,
/// and a re-stage rewrites `current_local_artifact_id`.
///
/// It deliberately does **not** assert `updated_at`. This row's runtime is
/// still resident and its auto-lifecycle policy still fires, so two loops
/// re-stamp `updated_at` on it every few seconds with values identical to
/// what is already there (`update_network_counters` and
/// `update_auto_lifecycle_state`). A version CAS against that is not a
/// safety guard, it is a livelock: the claim can lose forever while the row
/// never actually changes.
///
/// The staged artifact pin is left in place for the `DeleteRow` cleanup to
/// erase with the rest of the row's children; unlike the failed-restoring
/// claim there are no state-tied restore columns to clear, because
/// `begin_teardown_suspend` nulls them on the way into `suspending`.
/// `state_changed_at` is set unconditionally: the predicate already forbids a
/// row that is not leaving `suspending`.
pub fn claim_teardown_suspend_failed_sandbox_for_eviction(
    conn: &Connection,
    id: &str,
    staged_artifact: LocalArtifactId,
    expected_state_changed_at: &str,
) -> Result<bool> {
    let tx = immediate_transaction(conn)?;
    let changed = tx.execute(
        "UPDATE sandboxes
         SET state = 'deleting',
             state_changed_at = ?1,
             updated_at = ?1
         WHERE id = ?2 AND unowned_state = 'suspending'
           AND failure_reason = ?3
           AND current_local_artifact_id = ?4
           AND state_changed_at = ?5",
        params![
            now()?,
            id,
            pplx_space_sbx_mgr_protocol::TEARDOWN_SUSPEND_BACKUP_PERMANENTLY_FAILED_REASON,
            staged_artifact.to_string(),
            expected_state_changed_at
        ],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    }
    tx.commit()?;
    Ok(changed == 1)
}

/// Claim a `suspending` row whose teardown suspend the control plane refused
/// because it had retired the execution, so the runtime and its unpublished
/// capture can be released.
///
/// The CAS re-asserts the identity the refusal was about: still `suspending`,
/// still pinning the exact artifact that execution staged, and its teardown
/// job still running for that generation. A newer activation can't satisfy it:
/// reaching one rewrites the state, the pin and the job together. Unlike the
/// cluster-deleted claim there is no quiescence window: the refusal names the
/// generation, so it's authority about this execution, not an inference from
/// an absent row.
///
/// The release deletes the sandbox's whole local presence with no backup
/// proof, which is right only for the refused capture itself. So the claim
/// also refuses while any other local artifact of the sandbox is still
/// awaiting its backup: that row keeps waiting rather than lose bytes nothing
/// else holds.
///
/// A claim that wins also cancels the refused capture's upload job if it's
/// still live, as it is when the drive met the refusal itself: a pending job
/// would otherwise register the discarded capture later, should the control
/// plane stop refusing it. A job already running isn't stopped (see
/// `cancel_live_upload_job`).
pub fn claim_retired_teardown_execution_for_release(
    conn: &Connection,
    id: &str,
    execution_generation: ExecutionGeneration,
    staged_artifact: LocalArtifactId,
) -> Result<bool> {
    let tx = immediate_transaction(conn)?;
    if !teardown_suspend_operation_running_for(&tx, id, execution_generation)? {
        tx.commit()?;
        return Ok(false);
    }
    let changed = tx.execute(
        "UPDATE sandboxes
         SET state = 'deleting',
             state_changed_at = ?1,
             updated_at = ?1
         WHERE id = ?2 AND unowned_state = 'suspending'
           AND current_local_artifact_id = ?3
           AND NOT EXISTS (
               SELECT 1 FROM local_artifacts a
                WHERE a.sandbox_id = ?2
                  AND a.local_artifact_id <> ?3
                  AND a.backup_completed_at IS NULL
           )",
        params![now()?, id, staged_artifact.to_string()],
    )?;
    if changed == 1 {
        teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
        cancel_live_upload_job(&tx, staged_artifact)?;
    }
    tx.commit()?;
    Ok(changed == 1)
}

/// Cancel `artifact`'s snapshot-upload job if it's still live. A pending job
/// is cancelled outright and never runs. A running one is only marked
/// `cancelling`: its worker records it cancelled once it returns, but an
/// attempt already past its registration isn't interrupted.
fn cancel_live_upload_job(conn: &Connection, artifact: LocalArtifactId) -> Result<()> {
    use pplx_space_common_jobs::{JobStatus, db as jobs};
    let Some(job) = jobs::find_job_by_dedup_key(
        conn.raw(),
        super::snapshot_upload_jobs::SNAPSHOT_UPLOAD_JOB_KIND,
        &super::snapshot_upload_jobs::artifact_backup_dedup_key(artifact),
    )?
    else {
        return Ok(());
    };
    if job.is_terminal() {
        return Ok(());
    }
    jobs::request_job_cancellation(conn.raw(), &job.job_id)?;
    if job.status == JobStatus::Pending.as_str() {
        jobs::mark_job_cancelled(conn.raw(), &job.job_id)?;
    }
    Ok(())
}

db_private_outside_tests! {
    /// The local artifacts of the sandbox other than `staged_artifact`, or
    /// all of them for `None`, with no `backup_completed_at` stamp: the rows
    /// that hold [`claim_retired_teardown_execution_for_release`] and the
    /// suspended claims back until each is stamped.
    fn other_local_artifacts_awaiting_backup(
        conn: &Connection,
        id: &str,
        staged_artifact: Option<LocalArtifactId>,
    ) -> Result<Vec<LocalArtifactRow>> {
        let mut statement = conn.prepare(
            "SELECT local_artifact_id, sandbox_id, artifact_kind, artifact_origin,
                snapshot_name, local_path
           FROM local_artifacts
          WHERE sandbox_id = ?1
            AND local_artifact_id IS NOT ?2
            AND backup_completed_at IS NULL
          ORDER BY local_artifact_id",
        )?;
        Ok(statement
            .query_map(
                params![id, staged_artifact.map(|id| id.to_string())],
                row_to_local_artifact,
            )?
            .collect::<rusqlite::Result<_>>()?)
    }
}

db_private_outside_tests! {
    /// Whether this generation's teardown-suspend job is still running: the other
    /// half of what [`claim_retired_teardown_execution_for_release`] requires.
    fn teardown_suspend_operation_running_for(
        conn: &Connection,
        id: &str,
        execution_generation: ExecutionGeneration,
    ) -> Result<bool> {
        Ok(
            active_teardown_suspend_operation(conn, id)?.is_some_and(|operation| {
                operation.execution_generation == execution_generation
                    && operation.status == TeardownSuspendOperationStatus::Running
            }),
        )
    }
}
