//! Eviction claims over settled sandboxes.

use super::runtime_upgrades::UNRETIRED_UPGRADE_PHASES_SQL;
use super::*;

#[cfg(test)]
mod tests;

/// Caller holds wake, publication, staging and cleanup ownership, has
/// verified the node execution and cache contents, and has a permanent
/// refusal for these exact bytes. No other artifact (even backed) or
/// producer may share the local presence handed to DeleteRow.
pub fn claim_retired_resident(
    conn: &Connection,
    observed: &SandboxRow,
    capture: &LocalArtifactRow,
    upload: Option<&jobs::Job>,
    generations: &ActivationGenerations,
    seal: u64,
) -> Result<Option<JobId>, cleanup_jobs::CleanupJobError> {
    let id = &observed.id;
    let Ok(route) = observed
        .space_api_route_identity
        .clone()
        .try_into_complete()
    else {
        return Ok(None);
    };
    let (Some(node_execution), Some(pod)) = (observed.node_execution_id, route.pod_uid()) else {
        return Ok(None);
    };
    let generation = route.execution_generation();
    let pin = capture.local_artifact_id;
    let tx = immediate_transaction(conn)?;
    if read::activation_seal(&tx)?
        != Some(activation_seal::ActivationSealRecord {
            generation: seal,
            sealed: true,
        })
        || activation_generations(&tx, id)?.as_ref() != Some(generations)
        || route.sandbox_id().to_string() != *id
        || !observed.user.is_platform_user()
        || observed.erase_safety() != SandboxEraseSafety::Safe
        || observed.current_local_artifact_id != Some(pin)
        || capture.sandbox_id != *id
        || snapshot_upload_in_flight(&tx, id)?
        || unretired_runtime_upgrade(&tx, id)?.is_some()
        || cleanup_episode(&tx, id)?.is_some()
        || restore_transfer_scope(&tx, id)?.is_some()
        || auto_lifecycle_delete_receipts::pending_receipt_for_sandbox(&tx, route.sandbox_id())?
            .is_some()
        || latest_teardown_suspend_operation(&tx, id)?
            .is_some_and(|op| op.execution_generation > generation)
    {
        return Ok(None);
    }
    let latest = read::local_artifact_upload(&tx, pin)?;
    let identity = |job: &jobs::Job| (job.job_id, job.payload.clone(), job.status.clone());
    if latest.as_ref().map(identity) != upload.map(identity) {
        return Ok(None);
    }
    let changed = tx.execute(
        "UPDATE sandboxes SET state = 'deleting', cleanup_state = 'required',
                cleanup_completion = 'delete_row', cleanup_keep_filesystem = 0,
                state_changed_at = ?1, updated_at = ?1
          WHERE id = ?2 AND unowned_state = 'paused' AND pool_template IS NULL
            AND cleanup_completion IS NULL AND cleanup_keep_filesystem IS NULL
            AND space_api_route_execution_generation = ?3
            AND space_api_route_activation_attempt_id = ?4 AND space_api_route_pod_uid = ?5
            AND space_api_route_node_id = ?6 AND space_api_route_generation = ?7
            AND (last_observed_execution_generation IS NULL OR last_observed_execution_generation <= ?3)
            AND node_execution_id = ?8 AND previous_node_execution_id IS NULL
            AND updated_at = ?9 AND uuid8 = ?10 AND pid = ?11
            AND current_local_artifact_id = ?12 AND current_local_artifact_kind = 'full'
            AND current_local_artifact_origin = 'suspend' AND volume_encryption = 0
            AND suspend_attempt_artifact_id IS NULL AND suspend_predecessor_artifact_id IS NULL
            AND EXISTS (SELECT 1 FROM local_artifacts WHERE sandbox_id = ?2
                        AND local_artifact_id = ?12 AND local_path = ?13 AND state = 'ready'
                        AND artifact_kind = 'full' AND artifact_origin = 'suspend'
                        AND backup_completed_at IS NULL)
            AND NOT EXISTS (SELECT 1 FROM local_artifacts
                             WHERE sandbox_id = ?2 AND local_artifact_id <> ?12)",
        params![now()?, id, generation.get(), route.activation_attempt_id().to_string(),
                pod.as_str(), route.current_node_id().to_string(), SqliteU64(route.route_generation().get()),
                node_execution.to_string(), observed.updated_at, observed.uuid8.as_str(),
                observed.pid, pin.to_string(), capture.local_path],
    )?;
    if changed != 1 {
        return Ok(None);
    }
    teardown_jobs::fail_active(&tx, id, TeardownSuspendFailure::Deleting)?;
    let job = persist_copy_cleanup(
        &tx,
        route.sandbox_id(),
        observed.uuid8.clone(),
        generation,
        cleanup_jobs::RetiredPod {
            drain_generation: seal,
            uid: pod.clone(),
            route: route.activation_attempt_id(),
        },
    )?;
    tx.commit()?;
    Ok(Some(job))
}

/// The two halves of a split Create: its completion and the specific
/// pod's continuation. Neither the lifecycle nor a high-water mark alone
/// says which launch the worker could still accept.
#[derive(Debug, PartialEq)]
pub struct CreatedInitialization {
    pub generation: ExecutionGeneration,
    pub pod: PodUid,
    pub route: SandboxActivationAttemptId,
    sandbox: SandboxId,
    node: pplx_space_accounts::NodeId,
    seal: u64,
    label: SandboxRuntimeLabel,
    owner: SandboxOwner,
    execution: SandboxActivationAttemptId,
    receipt: String,
}

pub(crate) fn created_initialization(
    conn: &Connection,
    sandbox: SandboxId,
    node: pplx_space_accounts::NodeId,
    seal: u64,
) -> Result<Option<CreatedInitialization>> {
    use crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance;
    let id = &sandbox.to_string();
    let Some(row) = read::sandbox(conn, id)? else {
        return Ok(None);
    };
    let (Some(execution), Some(route)) = (
        row.node_execution_id,
        read::route_identity_adoption(conn, sandbox)?.retained_evidence(),
    ) else {
        return Ok(None);
    };
    if !row.state.is_unowned(SandboxState::Created)
        || !row.user.is_platform_user()
        || row.pool_template.is_some()
        || row.has_runtime_fields()
        || row.spaced_endpoint_proof.is_some()
        || row.erase_safety() != SandboxEraseSafety::Safe
        || row.current_local_artifact_id.is_some()
        || row.restore_operation.is_some()
        || row.cleanup_completion.is_some()
        || row.cleanup_keep_filesystem.is_some()
        || row.failure_reason.is_some()
        || route.provenance != RouteIdentityProvenance::ClusterFenced
        || route.substrate != NodeManagedBy::Kubernetes
        || !read::activation_seal(conn)?.is_some_and(|s| s.sealed && s.generation == seal)
        || cleanup_episode(conn, id)?.is_some()
        || restore_transfer_scope(conn, id)?.is_some()
        || unretired_runtime_upgrade(conn, id)?.is_some()
        || active_teardown_suspend_operation(conn, id)?.is_some()
        || auto_lifecycle_delete_receipts::pending_receipt_for_sandbox(conn, sandbox)?.is_some()
    {
        return Ok(None);
    }
    // Cold Start clears the create receipt and binds an allocation token
    // before launch. Its MarkCreated compensation preserves the filesystem
    // and the continuation, but cannot restore this create receipt.
    let Some((uid, receipt)) = conn.query_row(sql!(
        "SELECT c.pod_uid, s.transition_receipt_id FROM sandboxes s
           JOIN sandbox_open_route_activations c ON c.sandbox_id = s.id
          WHERE s.id = ?1 AND c.node_id = ?2 AND c.execution_generation = ?3
            AND c.route_generation = ?3 AND c.activation_attempt_id = ?4
            AND c.substrate_kind = 'k8s' AND c.identity_provenance = 'cluster_fenced'
            AND s.transition_receipt_kind = 'activation_completed'
            AND s.transition_receipt_target_state = 'created'
            AND s.transition_receipt_execution_generation = ?3
            AND s.transition_receipt_activation_attempt_id = ?4
            AND s.node_execution_retired = 1 AND s.previous_node_execution_id IS NULL
            AND s.space_api_route_generation IS NULL AND s.space_api_route_node_id IS NULL
            AND s.space_api_route_execution_generation IS NULL AND s.space_api_route_pod_uid IS NULL
            AND s.space_api_route_activation_attempt_id IS NULL
            AND s.space_api_route_substrate_kind IS NULL AND s.space_api_route_identity_provenance IS NULL
            AND s.last_observed_route_generation IS NULL
            AND s.suspend_attempt_artifact_id IS NULL AND s.suspend_predecessor_artifact_id IS NULL
            AND NOT EXISTS (SELECT 1 FROM local_artifacts WHERE sandbox_id = ?1)
            AND NOT EXISTS (SELECT 1 FROM sandbox_quarantine_state WHERE sandbox_id = ?1)
            AND NOT EXISTS (SELECT 1 FROM jobs WHERE subject_id = ?1
                            AND status NOT IN ('completed','failed','cancelled'))"
    ), params![id, node.to_string(), route.execution_generation.get(), route.activation_attempt_id.to_string()],
    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))).optional()? else { return Ok(None) };
    Ok(Some(CreatedInitialization {
        sandbox,
        node,
        seal,
        owner: row.user,
        label: row.uuid8,
        execution,
        receipt,
        pod: PodUid::parse(&uid).map_err(Error::to_sql_conversion)?,
        generation: route.execution_generation,
        route: route.activation_attempt_id,
    }))
}

/// The caller retains the sender exclusions through receiver inspection.
/// Close the continuation and transfer only its teardown identity (never
/// routing credentials) to the ordinary durable DeleteRow job atomically.
pub fn claim_created_initialization(
    conn: &Connection,
    approved: &CreatedInitialization,
) -> Result<bool, cleanup_jobs::CleanupJobError> {
    let tx = immediate_transaction(conn)?;
    let id = approved.sandbox.to_string();
    if created_initialization(&tx, approved.sandbox, approved.node, approved.seal)?.as_ref()
        != Some(approved)
        || !route_activation_claims::close_claim(&tx, &id)?
        || tx.execute(
            sql!(
                "UPDATE sandboxes SET state = 'deleting', cleanup_state = 'required',
                cleanup_completion = 'delete_row', cleanup_keep_filesystem = 0,
                space_api_route_execution_generation = ?3, space_api_route_pod_uid = ?4,
                state_changed_at = ?1, updated_at = ?1
              WHERE id = ?2 AND unowned_state = 'created'"
            ),
            params![now()?, id, approved.generation.get(), approved.pod.as_str()],
        )? != 1
    {
        return Ok(false);
    }
    persist_copy_cleanup(
        &tx,
        approved.sandbox,
        approved.label.clone(),
        approved.generation,
        cleanup_jobs::RetiredPod {
            drain_generation: approved.seal,
            uid: approved.pod.clone(),
            route: approved.route,
        },
    )?;
    tx.commit()?;
    Ok(true)
}

/// A settled capture and its exact local incarnation. Kept only across the
/// authorization RPC; a restart must read and ask again. The live route
/// credentials have already been cleared by MarkSuspended.
#[derive(Debug, PartialEq)]
pub struct SuspendDisposal {
    pub sandbox: SandboxId,
    pub artifact: LocalArtifactId,
    pub generation: ExecutionGeneration,
    pub pod: pplx_space_k8s_ids::PodUid,
    pub route: SandboxActivationAttemptId,
    pub path: String,
    node_execution: SandboxActivationAttemptId,
    label: SandboxRuntimeLabel,
    owner: SandboxOwner,
    generations: ActivationGenerations,
    seal: u64,
}

pub(crate) fn suspend_disposal(
    conn: &Connection,
    sandbox: SandboxId,
    seal: u64,
) -> Result<Option<SuspendDisposal>> {
    use crate::auto_lifecycle_delete_receipts::RouteIdentityProvenance;
    let id = &sandbox.to_string();
    let Some(row) = read::sandbox(conn, id)? else {
        return Ok(None);
    };
    let (Some(artifact), Some(node_execution), Some(pod), Some(route), Some(generations)) = (
        row.current_local_artifact_id,
        row.node_execution_id,
        row.space_api_route_identity.pod_uid.clone(),
        read::route_identity_adoption(conn, sandbox)?.retained_evidence(),
        activation_generations(conn, id)?,
    ) else {
        return Ok(None);
    };
    if !row.state.is_unowned(SandboxState::Suspended)
        || row.erase_safety() != SandboxEraseSafety::Safe
        || !row.user.is_platform_user()
        || row.pool_template.is_some()
        || row.volume_encryption
        || row.has_runtime_fields()
        || route.provenance != RouteIdentityProvenance::ClusterFenced
        || route.substrate != NodeManagedBy::Kubernetes
        || row.space_api_route_identity.execution_generation != Some(route.execution_generation)
        || row.current_local_artifact_kind != Some(ArtifactKind::Full)
        || row.current_local_artifact_origin != Some(ArtifactOrigin::Suspend)
        || read::activation_seal(conn)?
            != Some(activation_seal::ActivationSealRecord {
                generation: seal,
                sealed: true,
            })
        || snapshot_upload_in_flight(conn, id)?
        || unretired_runtime_upgrade(conn, id)?.is_some()
        || cleanup_episode(conn, id)?.is_some()
        || restore_transfer_scope(conn, id)?.is_some()
        || auto_lifecycle_delete_receipts::pending_receipt_for_sandbox(conn, sandbox)?.is_some()
        || active_teardown_suspend_operation(conn, id)?.is_some()
    {
        return Ok(None);
    }
    // DeleteRow consumes the entire cache. Do not authorize any other
    // artifact, even a backed one, on the strength of this one proof.
    let path = conn.query_row(sql!(
        "SELECT a.local_path FROM local_artifacts a JOIN sandboxes s ON s.id = a.sandbox_id
          WHERE s.id = ?1 AND a.local_artifact_id = ?2 AND a.state = 'ready'
            AND a.artifact_kind = 'full' AND a.artifact_origin = 'suspend'
            AND a.backup_completed_at IS NOT NULL
            AND s.previous_node_execution_id IS NULL AND s.cleanup_completion IS NULL
            AND s.suspend_attempt_artifact_id IS NULL AND s.suspend_predecessor_artifact_id IS NULL
            AND s.space_api_route_activation_attempt_id IS NULL AND s.space_api_route_node_id IS NULL
            AND s.space_api_route_generation IS NULL AND s.restore_origin IS NULL
            AND NOT EXISTS (SELECT 1 FROM sandbox_open_route_activations WHERE sandbox_id = ?1)
            AND NOT EXISTS (SELECT 1 FROM sandbox_quarantine_state
                             WHERE sandbox_id = ?1 AND claim_token IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM local_artifacts
                             WHERE sandbox_id = ?1 AND local_artifact_id <> ?2)"
    ), params![id, artifact.to_string()], |row| row.get::<_, String>(0)).optional()?;
    Ok(path.map(|path| SuspendDisposal {
        sandbox,
        artifact,
        node_execution,
        label: row.uuid8,
        owner: row.user,
        generations,
        pod,
        generation: route.execution_generation,
        route: route.activation_attempt_id,
        path,
        seal,
    }))
}

/// Re-prove the entire observation in the same immediate transaction as
/// the ordinary DeleteRow job. No unowned deleting row or reusable grant
/// is left by a crash on either side of commit.
pub fn claim_suspend_disposal(
    conn: &Connection,
    approved: &SuspendDisposal,
) -> Result<bool, cleanup_jobs::CleanupJobError> {
    let tx = immediate_transaction(conn)?;
    if suspend_disposal(&tx, approved.sandbox, approved.seal)?.as_ref() != Some(approved) {
        return Ok(false);
    }
    let id = approved.sandbox.to_string();
    if tx.execute(
        sql!(
            "UPDATE sandboxes SET state = 'deleting', cleanup_state = 'required',
                cleanup_completion = 'delete_row', cleanup_keep_filesystem = 0,
                state_changed_at = ?1, updated_at = ?1
          WHERE id = ?2 AND unowned_state = 'suspended'"
        ),
        params![now()?, id],
    )? != 1
    {
        return Ok(false);
    }
    persist_copy_cleanup(
        &tx,
        approved.sandbox,
        approved.label.clone(),
        approved.generation,
        cleanup_jobs::RetiredPod {
            drain_generation: approved.seal,
            uid: approved.pod.clone(),
            route: approved.route,
        },
    )?;
    tx.commit()?;
    Ok(true)
}

fn persist_copy_cleanup(
    tx: &Connection,
    sandbox_id: SandboxId,
    uuid8: SandboxRuntimeLabel,
    generation: ExecutionGeneration,
    pod: cleanup_jobs::RetiredPod,
) -> Result<JobId, cleanup_jobs::CleanupJobError> {
    cleanup_jobs::persist(
        tx,
        cleanup_jobs::CleanupWork {
            retired_pod: Some(pod),
            version: 1,
            sandbox_id,
            uuid8,
            execution_generation: Some(generation),
            cleanup_id: None,
            completion: CleanupCompletion::DeleteRow,
            keep_filesystem: false,
            immediate_kill: true,
            guest_flush: cleanup_jobs::GuestFlush::Forbidden,
            published_artifact: None,
        },
    )
}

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
