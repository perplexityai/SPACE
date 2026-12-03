//! Garbage collection for finished `public_operations` rows, retaining the
//! bounded per-sandbox receipt frontier that a current or future
//! `sandbox_force_restarts` campaign's external-stop and external-activation
//! fences read.
//!
//! [`delete_due_for_gc_after`] runs as one statement: `candidate_operations`
//! bounds `idx_public_operations_gc_cursor` to at most `limit` due rows after
//! the optional keyset cursor `($13, $14)` (`ORDER BY gc_after ASC,
//! operation_id ASC LIMIT $1 FOR UPDATE OF p SKIP LOCKED`) before evaluating
//! retention, and `next_cursor` returns the window's tail whenever
//! `candidate_operations` filled `limit` so callers advance past retained rows
//! in `O(limit)` work. Per-sandbox supersession and shielding probes seek
//! `idx_public_operations_target_kind_state_settled` per fenced `kind` so
//! non-lifecycle history (such as `checkpoint_sandbox`) is skipped in `O(log N)`.
//! Active worker-placed lifecycles (`SCANNED_LIFECYCLES`) retain an unshielded
//! latest real stop `>= s.lifecycle_changed_at` (plus a shielding latest real
//! activation until an older stop `>= s.lifecycle_changed_at` is swept) even
//! before any campaign exists, while enrolled `active_item`s of an open
//! campaign also retain their newest post-`c.created_at` stop/activation
//! receipts and any unshielded real stop across earlier lifecycle transitions.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_public_api::{OperationKind, PublicSandboxId};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use time::OffsetDateTime;
use uuid::Uuid;

const CAMPAIGN_KIND_SANDBOX_FORCE_RESTARTS: &str = "sandbox_force_restarts";
const SANDBOX_FORCE_RESTARTS_LOCK_KEY: &str = "runtime_upgrade_campaigns/sandbox_force_restarts";
const CAMPAIGN_RESUMABLE_PHASES: [&str; 3] = ["canary", "rolling", "paused"];
const ITEM_RETAINED_PHASES: [&str; 3] = ["pending", "in_flight", "failed"];

const FENCED_KINDS: [&str; 7] = [
    OperationKind::StopSandbox.as_str(),
    OperationKind::KillSandbox.as_str(),
    OperationKind::DeleteSandbox.as_str(),
    OperationKind::RollbackSandbox.as_str(),
    OperationKind::StartSandbox.as_str(),
    OperationKind::WakeSandbox.as_str(),
    OperationKind::RestoreSandbox.as_str(),
];
const STOP_KINDS: [&str; 4] = [
    OperationKind::StopSandbox.as_str(),
    OperationKind::KillSandbox.as_str(),
    OperationKind::DeleteSandbox.as_str(),
    OperationKind::RollbackSandbox.as_str(),
];
const ACTIVATION_KINDS: [&str; 4] = [
    OperationKind::StartSandbox.as_str(),
    OperationKind::WakeSandbox.as_str(),
    OperationKind::RestoreSandbox.as_str(),
    OperationKind::RollbackSandbox.as_str(),
];
const DIRECT_STOP_KINDS: [&str; 3] = [
    OperationKind::StopSandbox.as_str(),
    OperationKind::KillSandbox.as_str(),
    OperationKind::DeleteSandbox.as_str(),
];
const DIRECT_ACTIVATION_KINDS: [&str; 3] = [
    OperationKind::StartSandbox.as_str(),
    OperationKind::WakeSandbox.as_str(),
    OperationKind::RestoreSandbox.as_str(),
];
const ROLLBACK_KIND: &str = OperationKind::RollbackSandbox.as_str();

/// Active worker-placed lifecycles that `scan_source_sandboxes` and
/// `reopen_skipped_for_active_sandboxes` can enroll or reopen.
const SCANNED_LIFECYCLES: [&str; 10] = [
    SandboxLifecycle::Started.as_str(),
    SandboxLifecycle::Paused.as_str(),
    SandboxLifecycle::Creating.as_str(),
    SandboxLifecycle::Starting.as_str(),
    SandboxLifecycle::Stopping.as_str(),
    SandboxLifecycle::Pausing.as_str(),
    SandboxLifecycle::Resuming.as_str(),
    SandboxLifecycle::Suspending.as_str(),
    SandboxLifecycle::Restoring.as_str(),
    SandboxLifecycle::Checkpointing.as_str(),
];

/// Statement text of [`delete_due_for_gc_after`], exposed to plan-cost tests.
///
/// Including `''` (never written by `OperationState`) in the `p.state IN (...)`
/// list preserves full MCV selectivity on `p.state` while keeping the predicate
/// from implying the 1-column partial `idx_public_operations_gc (gc_after)`, so
/// both custom and generic plans seek `idx_public_operations_gc_cursor
/// (gc_after, operation_id)` without falling back to `Incremental Sort` or a
/// table scan. Each per-target probe uses `unnest(...) CROSS JOIN LATERAL (...
/// LIMIT 1)` so `kind = k.kind` stays inside the index range on
/// `idx_public_operations_target_kind_state_settled` under fleet-skewed stats.
pub(crate) const DELETE_DUE_FOR_GC: &str = sql!(
    "WITH retaining_campaigns AS MATERIALIZED (
         SELECT c.id, c.created_at, c.phase
         FROM runtime_upgrade_campaigns c
         WHERE c.kind = $2
           AND (
               c.phase = ANY($3)
               OR (
                   c.phase = 'aborted'
                   AND EXISTS (
                       SELECT 1 FROM runtime_upgrade_items ai
                       WHERE ai.campaign_id = c.id
                         AND ai.phase = 'in_flight'
                         AND ai.lease_expires_at > NOW()
                   )
               )
           )
     ),
     candidate_operations AS MATERIALIZED (
         SELECT
             p.operation_id, p.org_id, p.kind, p.target_type, p.target_id, p.state,
             p.payload_json, p.result_json, p.requested_at, p.completed_at, p.gc_after
         FROM public_operations p
         WHERE p.state IN ('succeeded', 'failed', 'canceled', 'expired', '')
           AND (p.gc_after, p.operation_id) > (
               COALESCE($13::timestamptz, '-infinity'::timestamptz),
               COALESCE($14::uuid, '00000000-0000-0000-0000-000000000000'::uuid)
           )
           AND p.gc_after <= NOW()
         ORDER BY p.gc_after ASC, p.operation_id ASC
         LIMIT $1
         FOR UPDATE OF p SKIP LOCKED
     ),
     next_cursor AS (
         SELECT c.gc_after, c.operation_id
         FROM candidate_operations c
         WHERE (SELECT COUNT(*) FROM candidate_operations) >= $1
         ORDER BY c.gc_after DESC, c.operation_id DESC
         LIMIT 1
     ),
     doomed_operations AS (
         SELECT p.operation_id
         FROM candidate_operations p
         WHERE NOT COALESCE((
             p.state = 'succeeded'
             AND p.target_type IS NOT NULL
             AND p.target_id IS NOT NULL
             AND p.target_type = 'sandbox'
             AND p.kind = ANY($5)
             AND starts_with(p.target_id, $12)
             AND substr(p.target_id, length($12) + 1) LIKE '________-____-____-____-____________'
             AND substr(p.target_id, length($12) + 1) ~ '^[0-9a-f]+-[0-9a-f]+-[0-9a-f]+-[0-9a-f]+-[0-9a-f]+$'
             AND EXISTS (
                 SELECT 1
                 FROM sandboxes s
                 CROSS JOIN LATERAL (
                     SELECT MIN(c.created_at) AS min_campaign_created_at
                     FROM retaining_campaigns c
                     JOIN runtime_upgrade_items i
                       ON i.campaign_id = c.id
                      AND i.subject_kind = 'sandbox'
                      AND i.subject_id = s.id
                     WHERE (c.phase = 'aborted' AND i.phase = 'in_flight' AND i.lease_expires_at > NOW())
                        OR (c.phase = ANY($3) AND i.phase = ANY($4))
                 ) scope
                 WHERE s.id = CASE
                           WHEN starts_with(p.target_id, $12)
                            AND substr(p.target_id, length($12) + 1) LIKE '________-____-____-____-____________'
                            AND substr(p.target_id, length($12) + 1) ~ '^[0-9a-f]+-[0-9a-f]+-[0-9a-f]+-[0-9a-f]+-[0-9a-f]+$'
                           THEN substr(p.target_id, length($12) + 1)::uuid
                       END
                   AND s.org_id = p.org_id
                   AND (scope.min_campaign_created_at IS NOT NULL OR s.lifecycle = ANY($11))
                   AND (
                       (
                           scope.min_campaign_created_at IS NOT NULL
                           AND COALESCE(p.completed_at, p.requested_at) >= scope.min_campaign_created_at
                           AND (
                               (
                                   p.kind = ANY($6)
                                   AND NOT EXISTS (
                                       SELECT 1
                                       FROM unnest($6::text[]) AS k(kind)
                                       CROSS JOIN LATERAL (
                                           SELECT 1 FROM public_operations p2
                                           WHERE p2.org_id = p.org_id
                                             AND p2.target_type = 'sandbox' AND p2.target_id = p.target_id
                                             AND p2.state = 'succeeded' AND p2.kind = k.kind
                                             AND (COALESCE(p2.completed_at, p2.requested_at), p2.operation_id)
                                               > (COALESCE(p.completed_at, p.requested_at), p.operation_id)
                                           LIMIT 1
                                       ) AS newer
                                   )
                               )
                               OR (
                                   p.kind = ANY($7)
                                   AND NOT EXISTS (
                                       SELECT 1
                                       FROM unnest($7::text[]) AS k(kind)
                                       CROSS JOIN LATERAL (
                                           SELECT 1 FROM public_operations p2
                                           WHERE p2.org_id = p.org_id
                                             AND p2.target_type = 'sandbox' AND p2.target_id = p.target_id
                                             AND p2.state = 'succeeded' AND p2.kind = k.kind
                                             AND (COALESCE(p2.completed_at, p2.requested_at), p2.operation_id)
                                               > (COALESCE(p.completed_at, p.requested_at), p.operation_id)
                                           LIMIT 1
                                       ) AS newer
                                   )
                               )
                           )
                       )
                       OR (
                           COALESCE(p.completed_at, p.requested_at) >= CASE
                               WHEN scope.min_campaign_created_at IS NOT NULL THEN '-infinity'::timestamptz
                               ELSE s.lifecycle_changed_at
                           END
                           AND (
                               (
                                   (
                                       (p.kind = ANY($8)
                                        AND NOT COALESCE(p.result_json #> '{controller_response,already_completed}' = 'true'::jsonb, FALSE))
                                       OR (p.kind = $10
                                           AND NOT COALESCE(p.payload_json #> '{rollback,auto_restart}' = 'true'::jsonb, FALSE))
                                   )
                                   AND NOT EXISTS (
                                       SELECT 1
                                       FROM unnest($5::text[]) AS k(kind)
                                       CROSS JOIN LATERAL (
                                           SELECT 1 FROM public_operations p2
                                           WHERE p2.org_id = p.org_id
                                             AND p2.target_type = 'sandbox' AND p2.target_id = p.target_id
                                             AND p2.state = 'succeeded' AND p2.kind = k.kind
                                             AND (COALESCE(p2.completed_at, p2.requested_at), p2.operation_id)
                                               > (COALESCE(p.completed_at, p.requested_at), p.operation_id)
                                             AND (
                                                 p2.kind = $10
                                                 OR NOT COALESCE(p2.result_json #> '{controller_response,already_completed}' = 'true'::jsonb, FALSE)
                                             )
                                           LIMIT 1
                                       ) AS newer
                                   )
                               )
                               OR (
                                   (
                                       (p.kind = ANY($9)
                                        AND NOT COALESCE(p.result_json #> '{controller_response,already_completed}' = 'true'::jsonb, FALSE))
                                       OR (p.kind = $10
                                           AND COALESCE(p.payload_json #> '{rollback,auto_restart}' = 'true'::jsonb, FALSE))
                                   )
                                   AND EXISTS (
                                       SELECT 1
                                       FROM unnest($6::text[]) AS k(kind)
                                       CROSS JOIN LATERAL (
                                           SELECT 1 FROM public_operations p_old
                                           WHERE p_old.org_id = p.org_id
                                             AND p_old.target_type = 'sandbox' AND p_old.target_id = p.target_id
                                             AND p_old.state = 'succeeded' AND p_old.kind = k.kind
                                             AND COALESCE(p_old.completed_at, p_old.requested_at) >= CASE
                                                 WHEN scope.min_campaign_created_at IS NOT NULL THEN '-infinity'::timestamptz
                                                 ELSE s.lifecycle_changed_at
                                             END
                                             AND (COALESCE(p_old.completed_at, p_old.requested_at), p_old.operation_id)
                                               < (COALESCE(p.completed_at, p.requested_at), p.operation_id)
                                             AND (
                                                 (p_old.kind = ANY($8)
                                                  AND NOT COALESCE(p_old.result_json #> '{controller_response,already_completed}' = 'true'::jsonb, FALSE))
                                                 OR (p_old.kind = $10
                                                     AND NOT COALESCE(p_old.payload_json #> '{rollback,auto_restart}' = 'true'::jsonb, FALSE))
                                             )
                                           LIMIT 1
                                       ) AS prior_stop
                                   )
                                   AND NOT EXISTS (
                                       SELECT 1
                                       FROM unnest($7::text[]) AS k(kind)
                                       CROSS JOIN LATERAL (
                                           SELECT 1 FROM public_operations p2
                                           WHERE p2.org_id = p.org_id
                                             AND p2.target_type = 'sandbox' AND p2.target_id = p.target_id
                                             AND p2.state = 'succeeded' AND p2.kind = k.kind
                                             AND (COALESCE(p2.completed_at, p2.requested_at), p2.operation_id)
                                               > (COALESCE(p.completed_at, p.requested_at), p.operation_id)
                                             AND (
                                                 (p2.kind = ANY($9)
                                                  AND NOT COALESCE(p2.result_json #> '{controller_response,already_completed}' = 'true'::jsonb, FALSE))
                                                 OR (p2.kind = $10
                                                     AND COALESCE(p2.payload_json #> '{rollback,auto_restart}' = 'true'::jsonb, FALSE))
                                             )
                                           LIMIT 1
                                       ) AS newer
                                   )
                               )
                           )
                       )
                   )
             )
         ), FALSE)
     ),
     deleted_idempotency AS (
         DELETE FROM public_idempotency_records AS r
         USING doomed_operations AS d
         WHERE r.operation_id = d.operation_id
         RETURNING r.id
     ),
     deleted_operations AS (
         DELETE FROM public_operations AS p
         USING doomed_operations AS d
         WHERE p.operation_id = d.operation_id
         RETURNING p.operation_id
     )
     SELECT
         ARRAY(SELECT operation_id FROM deleted_operations) AS operations,
         ARRAY(SELECT id FROM deleted_idempotency) AS idempotency_records,
         (SELECT gc_after FROM next_cursor) AS next_gc_after,
         (SELECT operation_id FROM next_cursor) AS next_operation_id"
);

/// Take a shared transaction-scoped advisory lock on the
/// `sandbox_force_restarts` campaign key so [`delete_due_for_gc_after`]
/// serializes against an uncommitted campaign insert under `READ COMMITTED`
/// without blocking concurrent GC workers.
///
/// The lock lasts until the caller's transaction ends; pass the open
/// transaction (`&mut *tx`) that runs GC, not a pooled autocommit handle.
pub async fn share_lock_campaign_retention<C>(conn: &mut C) -> Result<(), DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    sqlx::query(sql!(
        "SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))"
    ))
    .bind(SANDBOX_FORCE_RESTARTS_LOCK_KEY)
    .execute(conn.into_sqlx())
    .await?;
    Ok(())
}

/// Resume position for [`delete_due_for_gc_after`]: the last candidate row
/// (`gc_after`, `operation_id`) examined by the preceding full window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GcCursor {
    pub gc_after: OffsetDateTime,
    pub operation_id: Uuid,
}

/// Ids deleted by [`delete_due_for_gc`] or [`delete_due_for_gc_after`], plus
/// the resume cursor when the candidate window filled `limit` (`None` once the
/// scan reached the end of currently due rows).
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DeletedOperations {
    pub operations: Vec<Uuid>,
    pub idempotency_records: Vec<Uuid>,
    pub next_cursor: Option<GcCursor>,
}

#[derive(FromRow)]
struct DeletedOperationsRow {
    operations: Vec<Uuid>,
    idempotency_records: Vec<Uuid>,
    next_gc_after: Option<OffsetDateTime>,
    next_operation_id: Option<Uuid>,
}

impl From<DeletedOperationsRow> for DeletedOperations {
    fn from(row: DeletedOperationsRow) -> Self {
        Self {
            operations: row.operations,
            idempotency_records: row.idempotency_records,
            next_cursor: row.next_gc_after.zip(row.next_operation_id).map(
                |(gc_after, operation_id)| GcCursor {
                    gc_after,
                    operation_id,
                },
            ),
        }
    }
}

/// Delete finished operations from a bounded window of up to `limit` due rows
/// strictly after `after` (plus dependent `public_idempotency_records` rows),
/// earliest `(gc_after, operation_id)` first, skipping rows locked by another
/// transaction or retained for `sandbox_force_restarts` fences.
pub async fn delete_due_for_gc_after(
    executor: impl Executor<'_>,
    after: Option<GcCursor>,
    limit: i64,
) -> Result<DeletedOperations, DbError> {
    if limit <= 0 {
        return Ok(DeletedOperations::default());
    }
    Ok(sqlx::query_as::<_, DeletedOperationsRow>(DELETE_DUE_FOR_GC)
        .bind(limit)
        .bind(CAMPAIGN_KIND_SANDBOX_FORCE_RESTARTS)
        .bind(CAMPAIGN_RESUMABLE_PHASES.as_slice())
        .bind(ITEM_RETAINED_PHASES.as_slice())
        .bind(FENCED_KINDS.as_slice())
        .bind(STOP_KINDS.as_slice())
        .bind(ACTIVATION_KINDS.as_slice())
        .bind(DIRECT_STOP_KINDS.as_slice())
        .bind(DIRECT_ACTIVATION_KINDS.as_slice())
        .bind(ROLLBACK_KIND)
        .bind(SCANNED_LIFECYCLES.as_slice())
        .bind(PublicSandboxId::PREFIX)
        .bind(after.map(|cursor| cursor.gc_after))
        .bind(after.map(|cursor| cursor.operation_id))
        .fetch_one(executor.into_sqlx())
        .await?
        .into())
}

/// Delete from the earliest `limit` finished operations past `gc_after` (plus
/// dependent `public_idempotency_records` rows); see [`delete_due_for_gc_after`].
pub async fn delete_due_for_gc(
    executor: impl Executor<'_>,
    limit: i64,
) -> Result<DeletedOperations, DbError> {
    delete_due_for_gc_after(executor, None, limit).await
}
