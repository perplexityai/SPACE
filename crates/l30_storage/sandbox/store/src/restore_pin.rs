//! Pinning a recovery source, by operator choice or exact worker handoff.
//!
//! An unpinned sandbox whose history is unordered
//! ([`pplx_space_sandbox_portability::restore_order_unordered`]) refuses to
//! restore off its node, since capture order can't tell which of its
//! captures is the latest. An operator who knows which capture holds the
//! sandbox's latest state pins it here, and the restore loads exactly that
//! artifact.

use std::sync::LazyLock;

use pplx_space_accounts::NodeId;
use pplx_space_node_model::SubstrateKind;
use pplx_space_postgres_pool::{Db, DbError, Executor};
use pplx_space_sandbox_model::{ExecutionGeneration, SandboxActivationAttemptId, SandboxId};
use pplx_space_sandbox_portability::{
    capture_registered_at, pinnable_pre_claim_suspend_capture, pinnable_suspend_capture,
    pre_claim_restore_order_unordered, restore_order_unordered, restore_pin_predates_claim,
    restoring_row_accepts_operator_pin, suspend_snapshot_is_current_capture,
};
use pplx_space_snapshot_model::LocalArtifactId;
use pplx_space_sql_locator::sql;

/// A sandbox's restore state, as an operator choosing a pin sees it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestorePinState {
    pub lifecycle: String,
    /// The token [`pin_restore_source`] requires unchanged.
    pub lifecycle_changed_at: Option<time::OffsetDateTime>,
    pub pinned_artifact: Option<LocalArtifactId>,
    /// The node a restore would load the local copy from, resolved as the
    /// Kubernetes restore resolves its source node: the live worker on the
    /// host the placement (`target_node_id`, else `active_node_id`) maps to,
    /// else on the host the newest execution named. A retire that keeps the
    /// sandbox recoverable clears the placement but keeps that execution, and
    /// a node holding a local copy restores it in place of any pinned backup.
    /// Falls back to the placement for a worker with no Kubernetes mapping.
    pub restore_node_id: Option<NodeId>,
    /// The unpinned restore refuses: its captures can't be ordered.
    pub unordered: bool,
    /// When `lifecycle` is `restoring`, whether [`pin_restore_source`] accepts a
    /// pre-claim capture ([`restoring_row_accepts_operator_pin`]).
    pub restoring_pinnable: bool,
    /// The captures [`pin_restore_source`] accepts, latest first registration
    /// first.
    pub captures: Vec<PinnableCapture>,
}

/// One capture an operator may pin: a full suspend artifact with a ready
/// backup and a live location, that no capture outranks and no later
/// capture of the same rank follows.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PinnableCapture {
    pub local_artifact_id: LocalArtifactId,
    /// The capture generation its backups record, if any: the one any backup
    /// of the artifact records, as [`pplx_space_sandbox_portability::capture_rank`] reads it.
    pub generation: Option<i64>,
    /// When its first backup registered.
    pub first_registered_at: time::OffsetDateTime,
    /// The node its newest ready backup was uploaded from.
    pub source_node_id: Option<NodeId>,
}

#[derive(sqlx::FromRow)]
struct StateAndCaptureRow {
    lifecycle: String,
    lifecycle_changed_at: Option<time::OffsetDateTime>,
    current_local_artifact_id: Option<LocalArtifactId>,
    restore_node_id: Option<NodeId>,
    unordered: bool,
    restoring_pinnable: bool,
    capture_artifact_id: Option<LocalArtifactId>,
    capture_generation: Option<i64>,
    capture_first_registered_at: Option<time::OffsetDateTime>,
    capture_source_node_id: Option<NodeId>,
}

/// Read `sandbox_id`'s restore state and the captures an operator may pin, in
/// one statement snapshot. `None` for a missing sandbox.
pub async fn restore_pin_state(
    executor: impl Executor<'_>,
    sandbox_id: SandboxId,
) -> Result<Option<RestorePinState>, DbError> {
    static STATE_AND_CAPTURES: LazyLock<String> = LazyLock::new(|| {
        let unordered = restore_order_unordered("s");
        let pre_claim_unordered = pre_claim_restore_order_unordered("s");
        let restoring_pinnable = restoring_row_accepts_operator_pin("s");
        let pin_pre_claim = restore_pin_predates_claim("s");
        let pinnable = pinnable_suspend_capture("s", "sn");
        let pinnable_pre_claim = pinnable_pre_claim_suspend_capture("s", "sn");
        let captured = capture_registered_at("sn");
        sql!(format!(
            "WITH state AS MATERIALIZED (
                 SELECT s.lifecycle,
                        s.lifecycle_changed_at,
                        s.current_local_artifact_id,
                        COALESCE(
                            (SELECT nk.node_id
                               FROM node_k8s nk
                               JOIN nodes n ON n.id = nk.node_id
                              WHERE nk.k8s_node_name = COALESCE(
                                        (SELECT placed.k8s_node_name
                                           FROM node_k8s placed
                                          WHERE placed.node_id = COALESCE(s.target_node_id, s.active_node_id)),
                                        (SELECT ske.k8s_node_name
                                           FROM sandbox_k8s_executions ske
                                          WHERE ske.sandbox_id = s.id
                                            AND ske.k8s_node_name IS NOT NULL
                                          ORDER BY ske.generation DESC
                                          LIMIT 1))
                                AND n.managed_by = $2
                                AND n.role = 'worker'
                                AND COALESCE(n.state, 'registered') != 'deleted'
                              ORDER BY COALESCE(n.state, 'registered') = 'ready' DESC,
                                       nk.updated_at DESC,
                                       n.created_at DESC
                              LIMIT 1),
                            (SELECT n.id
                               FROM nodes n
                              WHERE n.id = COALESCE(s.target_node_id, s.active_node_id)
                                AND n.role = 'worker'
                                AND COALESCE(n.state, 'registered') != 'deleted'
                                AND NOT EXISTS (
                                    SELECT 1 FROM node_k8s mapped WHERE mapped.node_id = n.id))
                        ) AS restore_node_id,
                        CASE WHEN s.lifecycle = 'restoring' THEN {pre_claim_unordered}
                             ELSE {unordered}
                        END AS unordered,
                        {restoring_pinnable} AS restoring_pinnable
                   FROM sandboxes s
                  WHERE s.id = $1
             ),
             captures AS (
                 SELECT DISTINCT ON (sn.local_artifact_id)
                        sn.local_artifact_id,
                        COALESCE(sn.generation, (
                            SELECT MIN(same_artifact.generation)
                              FROM snapshots same_artifact
                             WHERE same_artifact.sandbox_id = s.id
                               AND same_artifact.type = sn.type
                               AND same_artifact.local_artifact_id = sn.local_artifact_id
                               AND same_artifact.artifact_kind IS NOT DISTINCT FROM sn.artifact_kind
                               AND same_artifact.generation IS NOT NULL
                        )) AS generation,
                        {captured} AS first_registered_at,
                        sn.source_node_id
                   FROM sandboxes s
                   JOIN snapshots sn ON sn.sandbox_id = s.id
                  WHERE s.id = $1
                    AND (s.current_local_artifact_id IS NULL
                         OR (s.lifecycle = 'restoring' AND NOT {pin_pre_claim}))
                    AND ((s.lifecycle = 'suspended' AND {pinnable})
                         OR ({restoring_pinnable} AND {pinnable_pre_claim}))
                  ORDER BY sn.local_artifact_id, sn.timestamp DESC, sn.id DESC
             )
             SELECT st.lifecycle,
                    st.lifecycle_changed_at,
                    st.current_local_artifact_id,
                    st.restore_node_id,
                    st.unordered,
                    st.restoring_pinnable,
                    c.local_artifact_id AS capture_artifact_id,
                    c.generation AS capture_generation,
                    c.first_registered_at AS capture_first_registered_at,
                    c.source_node_id AS capture_source_node_id
               FROM state st
               LEFT JOIN captures c ON TRUE
              ORDER BY c.first_registered_at DESC, c.local_artifact_id ASC"
        ))
    });
    let rows =
        sqlx::query_as::<_, StateAndCaptureRow>(sqlx::AssertSqlSafe(STATE_AND_CAPTURES.as_str()))
            .bind(sandbox_id)
            .bind(SubstrateKind::Kubernetes)
            .fetch_all(executor.into_sqlx())
            .await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let lifecycle = first.lifecycle.clone();
    let lifecycle_changed_at = first.lifecycle_changed_at;
    let pinned_artifact = first.current_local_artifact_id;
    let restore_node_id = first.restore_node_id;
    let unordered = first.unordered;
    let restoring_pinnable = first.restoring_pinnable;
    let captures = rows
        .into_iter()
        .filter_map(|row| {
            Some(PinnableCapture {
                local_artifact_id: row.capture_artifact_id?,
                generation: row.capture_generation,
                first_registered_at: row.capture_first_registered_at?,
                source_node_id: row.capture_source_node_id,
            })
        })
        .collect();
    Ok(Some(RestorePinState {
        lifecycle,
        lifecycle_changed_at,
        pinned_artifact,
        restore_node_id,
        unordered,
        restoring_pinnable,
        captures,
    }))
}

/// **Guarded write.** Pin `sandbox_id` to `artifact`, a capture an operator
/// chose, and return whether it did.
///
/// It pins an unpinned row whose `lifecycle_changed_at` is still
/// `expected_lifecycle_changed_at` — the value the operator read with the
/// captures (a sandbox that changed lifecycle since may hold a later state) —
/// and whose restore node still resolves to `expected_restore_node_id` (the
/// node the caller asked for a local copy, if any), either while `suspended`,
/// or while `restoring` with no active owner and a pinnable pre-claim capture
/// ([`restoring_row_accepts_operator_pin`]), and only to a capture
/// [`restore_pin_state`] lists: one the selector could take, so a pin can't
/// restore a capture another one provably follows. Updating
/// `current_local_artifact_*` alone keeps `lifecycle = 'restoring'` and leaves
/// `lifecycle_changed_at` untouched, so any post-claim snapshot remains fenced.
/// On a `restoring` row it replaces a pin a failed restore branch published
/// after the claim ([`restore_pin_predates_claim`]): the retry ignores that
/// pin too. Otherwise it writes nothing.
///
/// Writes an **assertion**: the operator's word that `artifact` holds the
/// sandbox's latest state. Of the captures listed, only they can tell.
///
/// A node that still holds the sandbox suspended restores its own local copy
/// whatever the pin names, so the caller asks that node first, and pins only
/// its copy, or when it holds none.
///
/// Opens a `READ COMMITTED` transaction on `db` and locks the `sandboxes` row
/// `FOR UPDATE` before running the guarded update in a separate statement, so
/// the update re-reads `sandbox_k8s_executions`, `snapshots`, and `node_k8s`
/// after any concurrent mutation holding the sandbox lock commits, whatever the
/// role's `default_transaction_isolation`.
pub async fn pin_restore_source(
    db: &Db,
    sandbox_id: SandboxId,
    artifact: LocalArtifactId,
    expected_lifecycle_changed_at: time::OffsetDateTime,
    expected_restore_node_id: Option<NodeId>,
) -> Result<bool, DbError> {
    let mut tx = db.begin().await?;
    sqlx::query(sql!("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
        .execute((&mut tx).into_sqlx())
        .await?;
    if !crate::row_locks::lock_exists(&mut tx, sandbox_id).await? {
        return Ok(false);
    }
    static PIN: LazyLock<String> = LazyLock::new(|| {
        let pinnable = pinnable_suspend_capture("s", "sn");
        let pinnable_pre_claim = pinnable_pre_claim_suspend_capture("s", "sn");
        let restoring_pinnable = restoring_row_accepts_operator_pin("s");
        let pin_pre_claim = restore_pin_predates_claim("s");
        sql!(format!(
            "UPDATE sandboxes s
                SET current_local_artifact_id = $2,
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE s.id = $1
                AND s.lifecycle_changed_at = $3
                AND COALESCE(
                        (SELECT nk.node_id
                           FROM node_k8s nk
                           JOIN nodes n ON n.id = nk.node_id
                          WHERE nk.k8s_node_name = COALESCE(
                                    (SELECT placed.k8s_node_name
                                       FROM node_k8s placed
                                      WHERE placed.node_id = COALESCE(s.target_node_id, s.active_node_id)),
                                    (SELECT ske.k8s_node_name
                                       FROM sandbox_k8s_executions ske
                                      WHERE ske.sandbox_id = s.id
                                        AND ske.k8s_node_name IS NOT NULL
                                      ORDER BY ske.generation DESC
                                      LIMIT 1))
                            AND n.managed_by = $5
                            AND n.role = 'worker'
                            AND COALESCE(n.state, 'registered') != 'deleted'
                          ORDER BY COALESCE(n.state, 'registered') = 'ready' DESC,
                                   nk.updated_at DESC,
                                   n.created_at DESC
                          LIMIT 1),
                        (SELECT n.id
                           FROM nodes n
                          WHERE n.id = COALESCE(s.target_node_id, s.active_node_id)
                            AND n.role = 'worker'
                            AND COALESCE(n.state, 'registered') != 'deleted'
                            AND NOT EXISTS (
                                SELECT 1 FROM node_k8s mapped WHERE mapped.node_id = n.id))
                    ) IS NOT DISTINCT FROM $4
                AND (s.current_local_artifact_id IS NULL
                     OR (s.lifecycle = 'restoring' AND NOT {pin_pre_claim}))
                AND (
                    (s.lifecycle = 'suspended'
                     AND EXISTS (
                         SELECT 1
                           FROM snapshots sn
                          WHERE sn.local_artifact_id = $2
                            AND {pinnable}
                     ))
                    OR
                    ({restoring_pinnable}
                     AND EXISTS (
                         SELECT 1
                           FROM snapshots sn
                          WHERE sn.local_artifact_id = $2
                            AND {pinnable_pre_claim}
                     ))
                )"
        ))
    });
    let result = sqlx::query(sqlx::AssertSqlSafe(PIN.as_str()))
        .bind(sandbox_id)
        .bind(artifact.as_uuid())
        .bind(expected_lifecycle_changed_at)
        .bind(expected_restore_node_id)
        .bind(SubstrateKind::Kubernetes)
        .execute((&mut tx).into_sqlx())
        .await?;
    tx.commit().await?;
    Ok(result.rows_affected() == 1)
}

/// The authenticated worker still holds this committed local suspend. An
/// upload by itself cannot attest that: it may outlive a rollback or its row.
pub struct SuspendedCopy {
    pub sandbox: SandboxId,
    pub node: NodeId,
    pub generation: ExecutionGeneration,
    pub pod: pplx_space_k8s_ids::PodUid,
    pub route: SandboxActivationAttemptId,
    pub artifact: LocalArtifactId,
}

/// Commit the existing retention-protected full restore marker before the
/// worker can give up this copy. A lagging running projection must retire
/// that same execution in this transaction: an old pod could otherwise
/// start again on an empty worker. As in [`pin_restore_source`], lock
/// before taking the proof's statement snapshot: registrations take key
/// share, and retention rechecks the restore source under the same row lock.
/// A lost reply re-proves the same pin; never replace a different one.
/// Caller holds the draining node in a READ COMMITTED transaction and
/// commits only an affirmative decision.
pub async fn authorize_suspend_disposal(
    tx: &mut pplx_space_postgres_pool::Tx<'_>,
    copy: SuspendedCopy,
) -> Result<bool, DbError> {
    if !crate::row_locks::lock_exists(tx, copy.sandbox).await? {
        return Ok(false);
    }
    static PIN_COPY: LazyLock<String> = LazyLock::new(|| {
        let pinnable = pinnable_suspend_capture("s", "sn");
        // A lagging running projection must pass the normal active-execution
        // capture fence, including the lifecycle clock and tie check.
        let current = suspend_snapshot_is_current_capture("s", "sn");
        sql!(format!(
            "UPDATE sandboxes s
                SET current_local_artifact_id = $2,
                    current_local_artifact_kind = 'full',
                    current_local_artifact_origin = 'suspend'
              WHERE s.id = $1
                AND (s.active_node_id IS NULL OR s.active_node_id = $3)
                AND (s.target_node_id IS NULL OR s.target_node_id = $3)
                AND (s.restore_lease_expires_at IS NULL OR s.restore_lease_expires_at <= NOW())
                AND NOT EXISTS (SELECT FROM kubernetes_pool_slots WHERE reserved_sandbox_id = s.id)
                AND ((s.current_local_artifact_id IS NULL AND s.current_local_artifact_kind IS NULL
                          AND s.current_local_artifact_origin IS NULL)
                     OR (s.current_local_artifact_id = $2 AND s.current_local_artifact_kind = 'full'
                          AND s.current_local_artifact_origin = 'suspend'))
                AND EXISTS (
                    SELECT FROM sandbox_k8s_executions e
                    JOIN node_k8s n ON n.k8s_node_name = e.k8s_node_name
                     WHERE e.sandbox_id = s.id AND e.generation = $4 AND n.node_id = $3
                       AND ((s.lifecycle = 'suspended' AND NOT e.active
                             AND e.state = 'suspended' AND e.pod_ip IS NULL)
                            OR (s.lifecycle IN ('started', 'paused') AND e.active
                                AND e.state = 'running' AND s.active_node_id = $3 AND s.target_node_id = $3))
                       AND e.pod_uid = $5 AND e.route_activation_id = $6
                       AND e.activation_attempt_id IS NULL
                     FOR SHARE OF e, n)
                AND NOT EXISTS (SELECT FROM sandbox_k8s_executions other
                                 WHERE other.sandbox_id = s.id AND other.generation <> $4
                                   AND (other.active OR other.generation > $4))
                AND EXISTS (
                    SELECT FROM snapshots sn
                     WHERE sn.local_artifact_id = $2 AND sn.source_node_id = $3
                       AND sn.generation = $4 AND sn.size_bytes > 0 AND {pinnable}
                       AND (s.lifecycle = 'suspended' OR {current}))
              RETURNING s.lifecycle = 'suspended'"
        ))
    });
    let suspended = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(PIN_COPY.as_str()))
        .bind(copy.sandbox)
        .bind(copy.artifact.as_uuid())
        .bind(copy.node)
        .bind(copy.generation.get())
        .bind(copy.pod.as_str())
        .bind(copy.route)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
    match suspended {
        None => return Ok(false),
        Some(true) => {}
        Some(false) => {
            use crate::ingest::{
                PublishedExecutionIdentity, SuspendedCaptureFinalizationCandidate,
                finalize_suspended_with_captures,
            };
            let candidate = SuspendedCaptureFinalizationCandidate {
                sandbox_id: copy.sandbox,
                clear_marker: false,
                published_artifact: None,
                published_execution_identity: Some(PublishedExecutionIdentity {
                    generation: copy.generation,
                    pod_uid: copy.pod,
                    pod_uid_was_missing: false,
                }),
                captured_artifact: Some(copy.artifact),
            };
            if finalize_suspended_with_captures(tx, &[candidate])
                .await?
                .is_empty()
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests;
