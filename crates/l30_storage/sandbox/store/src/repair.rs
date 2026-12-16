//! Writes by the cluster controller's repair loops: the control plane
//! concluding, from its own rows and, depending on the loop, Kubernetes pod
//! lookups and the worker node's absence report, that a sandbox row no longer
//! describes a running sandbox, and leaving it `suspended` and unplaced (the
//! suspended-execution reaper's row is already `suspended`; that verb only
//! unplaces it).
//!
//! Each write is one `UPDATE sandboxes` statement, and all but
//! [`recover_quarantined_publication_to_suspended`] re-check part of the
//! repair's preconditions in their `WHERE`. The caller owns everything
//! around it: the transaction, any `SELECT ... FOR UPDATE` it takes first,
//! and the writes to the other tables the same repair touches (executions,
//! port exposures, observed states, quarantine state).
//!
//! [`failed_restorable_candidates`] is the failed-restorable repair's
//! candidate scan, beside the revert it feeds.

use pplx_space_durations::PositiveDuration;
use pplx_space_node_model::SubstrateKind;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;

use std::sync::LazyLock;

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sandbox_portability::{
    capture_registered_at, failed_repair_revert_eligibility, newest_suspend_snapshot_current,
    snapshot_has_durable_copy, snapshot_is_current_local_artifact,
};
use pplx_space_sql_locator::sql;

/// `make_interval(secs => $n::BIGINT)` needs an i64 bind. Saturate rather
/// than wrap: any value above i64::MAX means "never act" in human terms.
pub(crate) fn duration_secs_i64(duration: PositiveDuration) -> i64 {
    i64::try_from(duration.get().as_secs()).unwrap_or(i64::MAX)
}

/// The row-state guards of [`revert_failed_to_suspended`], which the
/// failed-restorable scan ([`failed_restorable_candidates`]) spells out
/// whole. The snapshot eligibility is composed in
/// separately (`failed_repair_revert_eligibility`); everything here is the
/// "provably inactive and safe to touch" half of the predicate.
/// The authoritative execution guards below are the same in scan and apply.
///
/// Deferring on an observed row is the live-VM guard: a cleanup failure can
/// retire the execution row and drop pod tracking while the pod's VM
/// survives, and the only durable evidence is the node still publishing the
/// sandbox. Flipping such a row to `suspended` would let a later wake restore
/// a second VM beside the live one.
///
/// One shape is carved out: a `failed`, pid-less record on an **unassigned**
/// sandbox. Observed-state write authority is placement-scoped — the publish
/// path accepts a node's report only while `active_node_id` points at it — so
/// such a record is a fossil written in the brief window the failing restore
/// held the assignment; after the release no publisher can update or delete
/// it, and it would defer the repair forever while the node's re-publishes
/// bounce off the fence. The caller of [`revert_failed_to_suspended`] deletes
/// it in the same transaction, after the flip; that statement does not.
/// Anything live-looking (a non-`failed` status, a pid, or a sandbox still
/// assigned to a node whose next publish could race the purge) keeps
/// deferring.
///
/// The lease clause makes the age/lease relationship structural: the apply
/// clears the restore lease, which is only safe once the failed attempt's
/// lease has expired — previously implied by the repair minimum age exceeding
/// the lease TTL.
///
/// `managed_by_param` is bound to [`SubstrateKind::Kubernetes`].
/// [`failed_restorable_candidates`] spells the same guards out in its scan,
/// so a change here must be made there too.
fn failed_repair_row_state_guards(managed_by_param: &str, min_age_param: &str) -> String {
    format!(
        "s.managed_by = {managed_by_param}
         AND s.lifecycle = 'failed'
         AND s.lifecycle_changed_at <= NOW() - make_interval(secs => {min_age_param}::BIGINT)
         AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at < NOW())
         AND NOT EXISTS (
             SELECT 1 FROM sandbox_k8s_executions e
              WHERE e.sandbox_id = s.id AND (e.active OR e.pod_ip IS NOT NULL)
         )
         AND NOT EXISTS (
             SELECT 1 FROM sandbox_observed_states o
              WHERE o.sandbox_id = s.id
                AND (o.status IS DISTINCT FROM 'failed'
                     OR o.pid IS NOT NULL
                     OR s.active_node_id IS NOT NULL)
         )"
    )
}

/// A `failed` Kubernetes sandbox the failed-restorable repair may revert to
/// `suspended`, from [`failed_restorable_candidates`].
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct FailedRestorableCandidate {
    #[sqlx(rename = "id")]
    pub sandbox_id: SandboxId,
    pub current_local_artifact_id: Option<LocalArtifactId>,
    /// Whether the revert would clear the current local artifact marker.
    pub clear_marker: bool,
}

/// One keyset page, ordered by id, of the `failed` Kubernetes sandboxes
/// older than `min_age` that [`revert_failed_to_suspended`] would revert:
/// at most `batch_size` rows strictly after `after_sandbox_id` (`None`
/// starts a sweep). The `WHERE` spells out `failed_repair_row_state_guards`,
/// the guard [`revert_failed_to_suspended`] re-checks when it writes, so a
/// change to either must be made in both.
///
/// A plain read; its age and lease checks compare with `NOW()`, so it reads
/// the clock of the executor's transaction.
pub async fn failed_restorable_candidates(
    executor: impl Executor<'_>,
    batch_size: u32,
    after_sandbox_id: Option<SandboxId>,
    min_age: PositiveDuration,
) -> Result<Vec<FailedRestorableCandidate>, DbError> {
    /// Built once: every input is a literal or a bind placeholder.
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let eligibility = failed_repair_revert_eligibility("s");
        sql!(format!(
            "SELECT s.id, s.current_local_artifact_id, {clear} AS clear_marker
               FROM sandboxes s
              WHERE s.managed_by = $4
                AND s.lifecycle = 'failed'
                AND s.lifecycle_changed_at <= NOW() - make_interval(secs => $1::BIGINT)
                AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at < NOW())
                AND NOT EXISTS (
                    SELECT 1 FROM sandbox_k8s_executions e
                     WHERE e.sandbox_id = s.id AND (e.active OR e.pod_ip IS NOT NULL)
                )
                AND NOT EXISTS (
                    SELECT 1 FROM sandbox_observed_states o
                     WHERE o.sandbox_id = s.id
                       AND (o.status IS DISTINCT FROM 'failed'
                            OR o.pid IS NOT NULL
                            OR s.active_node_id IS NOT NULL)
                )
                AND {eligible}
                AND ($2::uuid IS NULL OR s.id > $2)
              ORDER BY s.id
              LIMIT $3",
            clear = eligibility.clear_marker,
            eligible = eligibility.eligible,
        ))
    });
    Ok(sqlx::query_as(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(duration_secs_i64(min_age))
        .bind(after_sandbox_id)
        .bind(i64::from(batch_size))
        .bind(SubstrateKind::Kubernetes)
        .fetch_all(executor.into_sqlx())
        .await?)
}

/// **Inference.** Revert a `failed` Kubernetes sandbox with a restorable
/// suspend snapshot to `suspended`, clearing a stale current local artifact
/// marker and the expired restore lease. Returns `Some(cleared_marker)` when
/// the row flipped and `None` when a guard refused it.
///
/// One atomic statement: every scan guard
/// (`failed_repair_row_state_guards` and
/// [`failed_repair_revert_eligibility`]) is re-verified in the `WHERE`, so a
/// row that changed since the scan matches zero rows. The `pre` CTE
/// re-derives the marker-clear decision under the same snapshot. Clearing
/// the restore lease is safe because the guards require any lease from the
/// failed restore attempt to have expired; leaving it would only delay the
/// first wake after repair.
///
/// The guards admit a row that still has a `failed`, pid-less
/// `sandbox_observed_states` record (see `failed_repair_row_state_guards`).
/// This statement leaves it in place: the caller deletes it in the same
/// transaction, after the flip, or the API keeps reporting the sandbox as
/// failed.
///
/// The caller must pass its open transaction.
pub async fn revert_failed_to_suspended<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    min_age: PositiveDuration,
) -> Result<Option<bool>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    /// Built once: every input is a literal or a bind placeholder.
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let eligibility = failed_repair_revert_eligibility("s");
        sql!(format!(
            "WITH pre AS (
                 SELECT id, {clear} AS will_clear
                   FROM sandboxes s
                  WHERE s.id = $1
             )
             UPDATE sandboxes s
                SET lifecycle = 'suspended',
                    placement = 'unplaced',
                    active_node_id = NULL,
                    command_ready_pending = FALSE,
                    target_node_id = NULL,
                    placement_changed_at = NULL,
                    current_local_artifact_id = CASE WHEN pre.will_clear THEN NULL ELSE s.current_local_artifact_id END,\n\
                    current_local_artifact_kind = CASE WHEN pre.will_clear THEN NULL ELSE s.current_local_artifact_kind END,\n\
                    current_local_artifact_origin = CASE WHEN pre.will_clear THEN NULL ELSE s.current_local_artifact_origin END,
                    restore_lease_expires_at = NULL,
                    restore_lease_token = NULL
               FROM pre
              WHERE s.id = pre.id
                AND {guards}
                AND {eligible}
            RETURNING pre.will_clear",
            clear = eligibility.clear_marker,
            guards = failed_repair_row_state_guards("$3", "$2"),
            eligible = eligibility.eligible,
        ))
    });
    Ok(sqlx::query_scalar(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(sandbox_id)
        .bind(duration_secs_i64(min_age))
        .bind(SubstrateKind::Kubernetes)
        .fetch_optional(tx.into_sqlx())
        .await?)
}

/// **Inference.** Project a quarantined sandbox whose failed suspend
/// publication was abandoned back to `suspended` and unplaced, with
/// `artifact_id` (the ready suspend snapshot's artifact) as its current
/// local artifact marker.
///
/// No guard of its own: the `WHERE` matches on `id` alone. It relies on the
/// caller having locked the sandbox, quarantine, execution and snapshot rows
/// and re-run the candidate query under those locks in the same transaction.
/// It also assigns `updated_at` itself, although a trigger maintains it.
///
/// The caller must pass its open transaction.
pub async fn recover_quarantined_publication_to_suspended<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    artifact_id: LocalArtifactId,
) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'suspended', placement = 'unplaced',
             active_node_id = NULL, target_node_id = NULL,
             lifecycle_changed_at = NOW(), placement_changed_at = NULL, updated_at = NOW(),
             current_local_artifact_id = $2, current_local_artifact_kind = 'full',
             current_local_artifact_origin = 'suspend', command_ready_pending = FALSE,
             restore_lease_expires_at = NULL, restore_lease_token = NULL
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(artifact_id)
    .execute(tx.into_sqlx())
    .await?;
    Ok(())
}

/// **Inference.** Unplace a `suspended` sandbox whose stale active execution
/// the caller just retired: `target_node_id` is backfilled from
/// `active_node_id` when unset (so the wake-affinity pin is unchanged),
/// `placement_changed_at` is deliberately not bumped, and the recovery
/// artifact, if pinned, is unchanged. Returns whether the row was projected.
///
/// Keep the scan's [`newest_suspend_snapshot_current`] guard. A different
/// current backup cannot vouch for a pin: require a durable full suspend
/// backup of the exact artifact restore and retention match. Its recorded
/// generation must match the retired execution, and the artifact's first
/// registration must be at or after the latest lifecycle change, command
/// or access. Registration can lag capture and a wake can reuse an active
/// generation, so this does not prove which suspend produced the bytes.
///
/// The caller must pass its open transaction holding the sandbox row lock
/// after rechecking `lifecycle = 'suspended'`, and the generation matched by
/// the execution retirement CAS.
pub async fn unplace_suspended_after_execution_retired<C>(
    tx: &mut C,
    sandbox_id: SandboxId,
    retired_generation: i64,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    static QUERY: LazyLock<String> = LazyLock::new(|| {
        let current = newest_suspend_snapshot_current("s");
        let pinned = snapshot_is_current_local_artifact("s", "pin");
        let durable = snapshot_has_durable_copy("pin");
        let captured = capture_registered_at("pin");
        sql!(format!(
            "UPDATE sandboxes s
                SET placement = 'unplaced',
                    target_node_id = COALESCE(target_node_id, active_node_id),
                    active_node_id = NULL
              WHERE s.id = $1
                AND ({current})
                AND (s.current_local_artifact_id IS NULL OR EXISTS (
                    SELECT 1 FROM snapshots pin
                     WHERE pin.sandbox_id = s.id
                       AND pin.generation = $2
                       AND {pinned}
                       AND pin.type = 'full' AND pin.artifact_kind = 'full'
                       AND pin.artifact_origin = 'suspend'
                       AND s.current_local_artifact_origin = 'suspend'
                       AND {durable}
                       AND {captured} >= GREATEST(
                           s.lifecycle_changed_at, s.last_command_at, s.last_access_at)
                ))"
        ))
    });
    let projected = sqlx::query(sqlx::AssertSqlSafe(QUERY.as_str()))
        .bind(sandbox_id)
        .bind(retired_generation)
        .execute(tx.into_sqlx())
        .await?
        .rows_affected()
        > 0;
    Ok(projected)
}
