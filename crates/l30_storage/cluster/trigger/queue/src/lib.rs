use pplx_space_sql_locator::sql;
use std::collections::{BTreeSet, HashSet};

use pplx_space_accounts::NodeId;
use pplx_space_node_model::{NodeManagedBy, NodeRole as SpaceNodeRole, SubstrateKind};
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_state_reconciliation::{
    RECONCILE_REASON_MAX_CHARS, ReconcileReason,
    normalize_reconcile_reason as normalize_shared_reconcile_reason,
};
use sqlx::FromRow;
use time::OffsetDateTime;

mod depth;
mod lag;
mod metrics;
pub mod queue_gc;
mod reconcile_refs;
pub mod ref_claims;
pub mod signal;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
pub use depth::{
    ReconcileQueueDepth, ReconcileQueueStaleClaims, TriggerQueueDepth, reconcile_queue_depth,
    reconcile_queue_stale_claims, trigger_queue_depth,
};
pub use lag::{ReconcileQueueLag, reconcile_queue_lag};
pub use reconcile_refs::{
    QueuedReconcileRefs, QueuedRefConflict, claimed_ref_attempts, queue_node_reconcile_refs,
};

const TRIGGER_CLAIM_STALE_SECS: i64 = 60;
const TRIGGER_MAX_ATTEMPTS: i32 = 16;
const TRIGGER_FAILURE_BACKOFF_MAX_SECS: i32 = 60;

#[derive(Debug, Clone, FromRow)]
struct ClaimedStateReconciliationTriggerRow {
    node_id: NodeId,
    /// Text, not the enum, so a value a newer build added doesn't fail the
    /// decode, and with it the whole claim batch.
    reasons: Vec<String>,
    diagnostic_reason: String,
}

#[derive(Debug, Clone)]
pub struct ClaimedStateReconciliationTrigger {
    pub node_id: NodeId,
    pub reasons: Vec<ReconcileReason>,
    pub diagnostic_reason: String,
}

#[derive(Debug, Clone)]
pub struct StateReconciliationTriggerClaim {
    pub claim_token: String,
    pub triggers: Vec<ClaimedStateReconciliationTrigger>,
}

#[derive(Debug, Clone, FromRow)]
pub struct TriggerTargetRow {
    pub id: NodeId,
    pub role: SpaceNodeRole,
    pub managed_by: NodeManagedBy,
    pub direct_endpoint: Option<String>,
    pub node_name: Option<String>,
}

pub struct TriggerTargets {
    pub triggerable: Vec<TriggerTargetRow>,
    pub permanently_unavailable: Vec<NodeId>,
}

pub async fn enqueue_triggers(
    executor: impl Executor<'_>,
    node_ids: impl IntoIterator<Item = NodeId>,
    reason: ReconcileReason,
) -> Result<u64, DbError> {
    let node_ids = normalized_node_ids(node_ids);
    if node_ids.is_empty() {
        return Ok(0);
    }
    Ok(
        enqueue_triggers_on(executor, &node_ids, reason, Held::Revive)
            .await?
            .queued,
    )
}

/// The caller must pass its open transaction.
pub async fn enqueue_triggers_tx<C>(
    tx: &mut C,
    node_ids: impl IntoIterator<Item = NodeId>,
    reason: ReconcileReason,
) -> Result<u64, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let node_ids = normalized_node_ids(node_ids);
    if node_ids.is_empty() {
        return Ok(0);
    }
    Ok(enqueue_triggers_on(tx, &node_ids, reason, Held::Revive)
        .await?
        .queued)
}

/// What [`enqueue_unless_held_tx`] did with each node.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Enqueued {
    pub queued: u64,
    /// Nodes whose trigger [`wakeup_held_tx`] would call held, left as they
    /// were.
    pub held: u64,
}

/// [`enqueue_triggers_tx`], leaving a held trigger row (see
/// [`wakeup_held_tx`]) as it is: never revived, its backoff never reset and,
/// claimed, its failure never voided. Its row is locked all the same. For a
/// caller that judged a node unheld, since a row it found missing may be
/// inserted held before this runs. The caller must pass its open
/// transaction.
pub async fn enqueue_unless_held_tx<C>(
    tx: &mut C,
    node_ids: impl IntoIterator<Item = NodeId>,
    reason: ReconcileReason,
) -> Result<Enqueued, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let node_ids = normalized_node_ids(node_ids);
    if node_ids.is_empty() {
        return Ok(Enqueued::default());
    }
    enqueue_triggers_on(tx, &node_ids, reason, Held::Keep).await
}

/// Whether `node_id`'s trigger is held back: dead-lettered, or backing off
/// after a failed attempt, claimed or not. The row stays locked `FOR UPDATE`
/// until `tx` ends, so the answer holds until then, and a wakeup that follows
/// in the same transaction upserts it without a stronger lock; under a shared
/// lock, two transactions upgrading it would deadlock. A node with no trigger
/// row isn't held, and nothing is locked. The caller must pass its open
/// transaction.
pub async fn wakeup_held_tx<C>(tx: &mut C, node_id: NodeId) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let held = sqlx::query_scalar::<_, bool>(sql!(
        "SELECT dead_at IS NOT NULL OR attempts > 0
         FROM node_reconcile_triggers
         WHERE node_id = $1
         FOR UPDATE"
    ))
    .bind(node_id)
    .fetch_optional(tx.into_sqlx())
    .await?;
    Ok(held.unwrap_or(false))
}

/// Whether an enqueue updates a held trigger row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Held {
    Revive,
    Keep,
}

fn normalized_node_ids(node_ids: impl IntoIterator<Item = NodeId>) -> Vec<NodeId> {
    let node_ids = node_ids.into_iter().collect::<BTreeSet<_>>();
    node_ids.into_iter().collect::<Vec<_>>()
}

async fn enqueue_triggers_on(
    executor: impl Executor<'_>,
    node_ids: &[NodeId],
    reason: ReconcileReason,
    held: Held,
) -> Result<Enqueued, DbError> {
    let diagnostic_reason = reason.as_str();
    let (queued, eligible, rejected) = sqlx::query_as::<_, (i64, i64, i64)>(sql!(
        "WITH input AS (
             SELECT DISTINCT node_id
             FROM UNNEST($1::UUID[]) AS input(node_id)
         ),
         eligible AS (
             SELECT input.node_id
             FROM input
             JOIN nodes n ON n.id = input.node_id
             WHERE n.role IN ($5, $6)
         ),
         counts AS (
             SELECT
                 (SELECT COUNT(*)::BIGINT FROM input) AS requested,
                 (SELECT COUNT(*)::BIGINT FROM eligible) AS eligible
         ),
         upserted AS (
             INSERT INTO node_reconcile_triggers (
                 node_id, reason, reasons, requested_at, updated_at
             )
             SELECT eligible.node_id, $2, ARRAY[$3::state_reconciliation_reason], NOW(), NOW()
             FROM eligible
             CROSS JOIN counts
             WHERE counts.requested = counts.eligible
             -- Each row is inserted, or its existing trigger row locked and
             -- updated, in this SELECT's output order. Without ORDER BY that
             -- order is the plan's: a generic plan of this prepared statement
             -- can scan `nodes` where a custom plan walks `input`, and a hash
             -- DISTINCT or the join can reorder the sorted ids bound as $1.
             -- Two enqueues over overlapping nodes could then lock them in
             -- opposite orders and deadlock.
             ORDER BY eligible.node_id
             ON CONFLICT (node_id) DO UPDATE
             SET generation = node_reconcile_triggers.generation + 1,
                 reasons = CASE
                     WHEN $3::state_reconciliation_reason = ANY(node_reconcile_triggers.reasons)
                     THEN node_reconcile_triggers.reasons
                     ELSE ARRAY[$3::state_reconciliation_reason] || node_reconcile_triggers.reasons
                 END,
                 reason = CASE
                     WHEN node_reconcile_triggers.reason = ''
                          OR node_reconcile_triggers.reason = EXCLUDED.reason
                     THEN EXCLUDED.reason
                     ELSE LEFT(EXCLUDED.reason || ',' || node_reconcile_triggers.reason, $4)
                 END,
                 requested_at = CASE
                     WHEN node_reconcile_triggers.claim_token = '' THEN NOW()
                     ELSE node_reconcile_triggers.requested_at
                 END,
                 next_attempt_at = CASE
                     WHEN node_reconcile_triggers.claim_token = '' THEN NOW()
                     ELSE node_reconcile_triggers.next_attempt_at
                 END,
                 attempts = CASE
                     WHEN node_reconcile_triggers.claim_token = '' THEN 0
                     ELSE node_reconcile_triggers.attempts
                 END,
                 last_error = CASE
                     WHEN node_reconcile_triggers.claim_token = '' THEN ''
                     ELSE node_reconcile_triggers.last_error
                 END,
                 dead_at = NULL,
                 dead_reason = '',
                 updated_at = NOW()
             -- A row the update skips is still locked.
             WHERE NOT $7
                OR (node_reconcile_triggers.dead_at IS NULL
                    AND node_reconcile_triggers.attempts = 0)
             RETURNING node_id
         )
         SELECT
             (SELECT COUNT(*)::BIGINT FROM upserted) AS queued,
             (SELECT eligible FROM counts) AS eligible,
             (SELECT requested - eligible FROM counts) AS rejected"
    ))
    .bind(node_ids)
    .bind(diagnostic_reason)
    .bind(reason)
    .bind(RECONCILE_REASON_MAX_CHARS as i32)
    .bind(SpaceNodeRole::Worker)
    .bind(SpaceNodeRole::Builder)
    .bind(held == Held::Keep)
    .fetch_one(executor.into_sqlx())
    .await?;
    if rejected > 0 {
        return Err(DbError::from(sqlx::Error::Protocol(format!(
            "state reconciliation triggers can only target worker or builder nodes; rejected {rejected} node(s)"
        ))));
    }
    Ok(Enqueued {
        queued: queued.cast_unsigned(),
        held: (eligible - queued).cast_unsigned(),
    })
}

pub async fn claim_triggers(
    executor: impl Executor<'_>,
    limit: u32,
) -> Result<StateReconciliationTriggerClaim, DbError> {
    let claim_token = format!("state-reconcile-trigger-{}", uuid::Uuid::now_v7());
    let rows = sqlx::query_as::<_, ClaimedStateReconciliationTriggerRow>(sql!(
        "WITH picked AS (
             SELECT node_id
             FROM node_reconcile_triggers
             WHERE next_attempt_at <= NOW()
               AND dead_at IS NULL
               AND (
                   claim_token = ''
                   OR claimed_at <= NOW() - ($2 * INTERVAL '1 second')
               )
             ORDER BY requested_at ASC, node_id ASC
             LIMIT $1
             FOR UPDATE SKIP LOCKED
         )
         UPDATE node_reconcile_triggers t
         SET claim_token = $3,
             claim_generation = t.generation,
             claimed_at = NOW(),
             updated_at = NOW()
         FROM picked
         WHERE t.node_id = picked.node_id
         RETURNING t.node_id,
                   t.reasons::TEXT[] AS reasons,
                   t.reason AS diagnostic_reason"
    ))
    .bind(i64::from(limit))
    .bind(TRIGGER_CLAIM_STALE_SECS)
    .bind(&claim_token)
    .fetch_all(executor.into_sqlx())
    .await?;
    let triggers = rows
        .into_iter()
        .map(|row| ClaimedStateReconciliationTrigger {
            node_id: row.node_id,
            reasons: coalesced_reasons(row.reasons, &row.diagnostic_reason),
            diagnostic_reason: normalize_trigger_reason(&row.diagnostic_reason),
        })
        .collect();

    Ok(StateReconciliationTriggerClaim {
        claim_token,
        triggers,
    })
}

pub async fn fetch_trigger_targets(
    executor: impl Executor<'_>,
    node_ids: &[NodeId],
    live_node_names: Option<&HashSet<String>>,
) -> Result<TriggerTargets, DbError> {
    let targets = sqlx::query_as::<_, TriggerTargetRow>(sql!(
        "SELECT n.id,
                n.role,
                n.managed_by,
                nd.node_api_endpoint AS direct_endpoint,
                nk.k8s_node_name AS node_name
         FROM nodes n
         LEFT JOIN node_direct nd ON nd.node_id = n.id
         LEFT JOIN node_k8s nk ON nk.node_id = n.id
         WHERE n.id = ANY($1)
           AND n.role IN ($2, $3)
           AND (n.managed_by != $4 OR (nd.node_id IS NOT NULL AND nd.deleted_at IS NULL))"
    ))
    .bind(node_ids)
    .bind(SpaceNodeRole::Worker)
    .bind(SpaceNodeRole::Builder)
    .bind(SubstrateKind::Space)
    .fetch_all(executor.into_sqlx())
    .await?;
    // An empty warm snapshot means membership is unknown, not that every node
    // left: a real SPACE cluster always has nodes, so empty almost certainly
    // means the reflector froze, and trusting it would dead-letter every
    // Kubernetes target in the claim. Fail open like the cold (`None`) case —
    // the same rule the reconcile-queue GC's kube-presence detector applies to
    // this snapshot.
    let Some(live_node_names) = live_node_names.filter(|names| !names.is_empty()) else {
        return Ok(TriggerTargets {
            triggerable: targets,
            permanently_unavailable: Vec::new(),
        });
    };
    // A node of a substrate listed in that inventory but missing from it is
    // gone for good. Other nodes never appear there, so absence says nothing.
    let (permanently_unavailable, triggerable): (Vec<_>, Vec<_>) =
        targets.into_iter().partition(|target| {
            target.managed_by.listed_in_live_node_inventory()
                && !target
                    .node_name
                    .as_ref()
                    .is_some_and(|node_name| live_node_names.contains(node_name))
        });
    Ok(TriggerTargets {
        triggerable,
        permanently_unavailable: permanently_unavailable
            .into_iter()
            .map(|target| target.id)
            .collect(),
    })
}

pub async fn complete_claim(
    db: &Db,
    claim_token: &str,
    succeeded: &[NodeId],
    failed: &[(NodeId, String)],
) -> Result<(), DbError> {
    let mut tx = db.begin().await?;
    let mut release_node_ids = Vec::with_capacity(succeeded.len() + failed.len());
    release_node_ids.extend_from_slice(succeeded);
    release_node_ids.extend(failed.iter().map(|(node_id, _)| *node_id));

    if !succeeded.is_empty() {
        sqlx::query(sql!(
            "DELETE FROM node_reconcile_triggers
             WHERE node_id = ANY($1)
               AND claim_token = $2
               AND generation = claim_generation"
        ))
        .bind(succeeded)
        .bind(claim_token)
        .execute(Executor::into_sqlx(&mut tx))
        .await?;
    }

    let dead_lettered = if failed.is_empty() {
        0_i64
    } else {
        let failed_node_ids = failed
            .iter()
            .map(|(node_id, _)| *node_id)
            .collect::<Vec<_>>();
        let failed_errors = failed
            .iter()
            .map(|(_, error)| error.clone())
            .collect::<Vec<_>>();
        sqlx::query_scalar::<_, i64>(sql!(
            "WITH failed(node_id, error) AS (
                 SELECT * FROM UNNEST($1::UUID[], $2::TEXT[])
             ),
             updated AS (
                 UPDATE node_reconcile_triggers t
                 SET attempts = t.attempts + 1,
                     last_error = failed.error,
                     claim_token = '',
                     claim_generation = 0,
                     claimed_at = NULL,
                     dead_at = CASE
                         WHEN t.attempts + 1 >= $5 THEN NOW()
                         ELSE NULL
                     END,
                     dead_reason = CASE
                         WHEN t.attempts + 1 >= $5 THEN failed.error
                         ELSE ''
                     END,
                     next_attempt_at = CASE
                         WHEN t.attempts + 1 >= $5 THEN t.next_attempt_at
                         ELSE NOW()
                             + (LEAST($4::INTEGER, POWER(2::NUMERIC, LEAST(t.attempts, 6))::INTEGER)
                                * INTERVAL '1 second')
                     END,
                     updated_at = NOW()
                 FROM failed
                 WHERE t.node_id = failed.node_id
                   AND t.claim_token = $3
                   AND t.generation = t.claim_generation
                 RETURNING t.dead_at IS NOT NULL AS dead_lettered
             )
             SELECT COUNT(*) FILTER (WHERE dead_lettered) FROM updated"
        ))
        .bind(&failed_node_ids)
        .bind(&failed_errors)
        .bind(claim_token)
        .bind(TRIGGER_FAILURE_BACKOFF_MAX_SECS)
        .bind(TRIGGER_MAX_ATTEMPTS)
        .fetch_one(Executor::into_sqlx(&mut tx))
        .await?
    };

    release_refreshed_trigger_claims(&mut tx, &release_node_ids, claim_token).await?;
    tx.commit().await?;
    for _ in 0..u64::try_from(dead_lettered).unwrap_or(0) {
        metrics::trigger_dead_letter();
    }
    Ok(())
}

/// Runs on the pool, so each dead-letter it counts has committed.
pub async fn dead_letter_claim(
    db: &Db,
    claim_token: &str,
    failed: &[(NodeId, String)],
) -> Result<(), DbError> {
    if failed.is_empty() {
        return Ok(());
    }

    let failed_node_ids = failed
        .iter()
        .map(|(node_id, _)| *node_id)
        .collect::<Vec<_>>();
    let failed_errors = failed
        .iter()
        .map(|(_, error)| error.clone())
        .collect::<Vec<_>>();
    let dead_lettered = sqlx::query_scalar::<_, i64>(sql!(
        "WITH failed(node_id, error) AS (
             SELECT * FROM UNNEST($1::UUID[], $2::TEXT[])
         ),
         updated AS (
             UPDATE node_reconcile_triggers t
             SET attempts = $4,
                 last_error = failed.error,
                 claim_token = '',
                 claim_generation = 0,
                 claimed_at = NULL,
                 dead_at = NOW(),
                 dead_reason = failed.error,
                 updated_at = NOW()
             FROM failed
             WHERE t.node_id = failed.node_id
               AND t.claim_token = $3
               AND t.generation = t.claim_generation
               AND t.dead_at IS NULL
             RETURNING 1
         )
         SELECT COUNT(*)::BIGINT FROM updated"
    ))
    .bind(&failed_node_ids)
    .bind(&failed_errors)
    .bind(claim_token)
    .bind(TRIGGER_MAX_ATTEMPTS)
    .fetch_one(db.into_sqlx())
    .await?;

    for _ in 0..u64::try_from(dead_lettered).unwrap_or(0) {
        metrics::trigger_dead_letter();
    }
    Ok(())
}

pub async fn sweep_dead_triggers(
    executor: impl Executor<'_>,
    older_than_secs: i64,
    limit: i64,
) -> Result<u64, DbError> {
    let result = sqlx::query(sql!(
        "WITH picked AS (
             SELECT node_id
             FROM node_reconcile_triggers
             WHERE dead_at IS NOT NULL
               AND dead_at < NOW() - ($1 * INTERVAL '1 second')
             ORDER BY dead_at ASC, node_id ASC
             LIMIT $2
         )
         DELETE FROM node_reconcile_triggers t
         USING picked
         WHERE t.node_id = picked.node_id"
    ))
    .bind(older_than_secs)
    .bind(limit)
    .execute(executor.into_sqlx())
    .await?;
    Ok(result.rows_affected())
}

pub async fn release_claim(
    executor: impl Executor<'_>,
    claim_token: &str,
    node_ids: &[NodeId],
) -> Result<(), DbError> {
    release_trigger_claims(executor, node_ids, claim_token).await
}

async fn release_refreshed_trigger_claims(
    tx: &mut Tx<'_>,
    node_ids: &[NodeId],
    claim_token: &str,
) -> Result<(), DbError> {
    release_trigger_claims(&mut *tx, node_ids, claim_token).await
}

async fn release_trigger_claims(
    executor: impl Executor<'_>,
    node_ids: &[NodeId],
    claim_token: &str,
) -> Result<(), DbError> {
    if node_ids.is_empty() || claim_token.is_empty() {
        return Ok(());
    }

    sqlx::query(sql!(
        "UPDATE node_reconcile_triggers
         SET claim_token = '',
             claim_generation = 0,
             claimed_at = NULL,
             next_attempt_at = NOW(),
             updated_at = NOW()
         WHERE node_id = ANY($1)
           AND claim_token = $2"
    ))
    .bind(node_ids)
    .bind(claim_token)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// A trigger still in `node_reconcile_triggers`: requested and not yet drained.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedTrigger {
    pub node_id: NodeId,
    /// Distinct `state_reconciliation_reason` wire values, newest first by
    /// first request. Kept as text so a reason a newer build added to the
    /// array still reads. A row from before the array has only the known
    /// reasons of its text, as a claim reads them.
    pub reasons: Vec<String>,
    pub requested_at: OffsetDateTime,
    pub next_attempt_at: OffsetDateTime,
    pub attempts: i32,
    pub claimed_at: Option<OffsetDateTime>,
    pub dead_at: Option<OffsetDateTime>,
    /// `None` when no attempt has failed since the last request.
    pub last_error: Option<String>,
    /// Why it was dead-lettered; `None` while it is retried.
    pub dead_reason: Option<String>,
}

#[derive(Debug, FromRow)]
struct QueuedTriggerRow {
    node_id: NodeId,
    reasons: Vec<String>,
    diagnostic_reason: String,
    requested_at: OffsetDateTime,
    next_attempt_at: OffsetDateTime,
    attempts: i32,
    claimed_at: Option<OffsetDateTime>,
    dead_at: Option<OffsetDateTime>,
    last_error: String,
    dead_reason: String,
}

/// The queued triggers of `node_ids`, at most one per node. A node with
/// nothing queued has no entry.
pub async fn queued_triggers(
    executor: impl Executor<'_>,
    node_ids: &[NodeId],
) -> Result<Vec<QueuedTrigger>, DbError> {
    let rows = sqlx::query_as::<_, QueuedTriggerRow>(sql!(
        "SELECT node_id,
                reasons::TEXT[] AS reasons,
                reason AS diagnostic_reason,
                requested_at,
                next_attempt_at,
                attempts,
                claimed_at,
                dead_at,
                last_error,
                dead_reason
         FROM node_reconcile_triggers
         WHERE node_id = ANY($1)
         ORDER BY node_id"
    ))
    .bind(node_ids)
    .fetch_all(executor.into_sqlx())
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            let reasons = if row.reasons.is_empty() {
                legacy_reasons(&row.diagnostic_reason)
                    .into_iter()
                    .map(|reason| reason.as_str().to_owned())
                    .collect()
            } else {
                row.reasons
            };
            QueuedTrigger {
                node_id: row.node_id,
                reasons,
                requested_at: row.requested_at,
                next_attempt_at: row.next_attempt_at,
                attempts: row.attempts,
                claimed_at: row.claimed_at,
                dead_at: row.dead_at,
                last_error: (!row.last_error.is_empty()).then_some(row.last_error),
                dead_reason: (!row.dead_reason.is_empty()).then_some(row.dead_reason),
            }
        })
        .collect())
}

fn normalize_trigger_reason(reason: &str) -> String {
    normalize_shared_reconcile_reason(reason)
}

/// Each reason of `raw_reasons` this build knows, once, in order; a value a
/// newer build added is dropped. With none left, the reasons the diagnostic
/// text names, as for a row from before the array, and a trigger with none
/// still fires with that text.
fn coalesced_reasons(raw_reasons: Vec<String>, diagnostic_reason: &str) -> Vec<ReconcileReason> {
    let mut seen = BTreeSet::new();
    let reasons = raw_reasons
        .iter()
        .filter_map(|reason| ReconcileReason::parse(reason))
        .filter(|reason| seen.insert(*reason))
        .collect::<Vec<_>>();
    if reasons.is_empty() {
        return legacy_reasons(diagnostic_reason);
    }
    reasons
}

/// The reasons of a row written before the `reasons` array, which carries only
/// the comma-joined diagnostic text: each known reason once, in order. The
/// text is truncated at the reason length limit, so its last token can be a
/// fragment, and a token this build does not know is dropped with it.
fn legacy_reasons(diagnostic_reason: &str) -> Vec<ReconcileReason> {
    let mut seen = BTreeSet::new();
    diagnostic_reason
        .split(',')
        .filter_map(|reason| ReconcileReason::parse(reason.trim()))
        .filter(|reason| seen.insert(*reason))
        .collect()
}

#[cfg(test)]
mod tests;
