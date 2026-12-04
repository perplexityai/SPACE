//! Reads of `node_reconcile_queue` refs and `node_reconcile_triggers` rows
//! for tests: every column, including the ones no production read returns
//! (either table's `generation`, and a ref's `last_error`).

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use time::OffsetDateTime;

/// A `node_reconcile_queue` ref as stored.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct NodeRef {
    pub facet: String,
    /// `None` for a whole-facet ref.
    pub element: Option<String>,
    pub generation: i64,
    pub attempts: i32,
    /// Empty while no attempt has failed since the last reset.
    pub last_error: String,
    /// Empty while unclaimed.
    pub claim_token: String,
    pub claim_generation: i64,
    pub claimed_at: Option<OffsetDateTime>,
    pub next_attempt_at: OffsetDateTime,
    /// `next_attempt_at <= NOW()` at the read: the claim's due test, at the
    /// database clock.
    pub due: bool,
    pub requested_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub dead_at: Option<OffsetDateTime>,
    /// Empty while live.
    pub dead_reason: String,
    pub traceparent: Option<String>,
}

/// Every ref queued on `node_id`, dead ones included, by facet, then by
/// element with the facet's whole-facet ref last. Takes no lock.
pub async fn node_refs(
    executor: impl Executor<'_>,
    node_id: NodeId,
) -> Result<Vec<NodeRef>, DbError> {
    Ok(sqlx::query_as::<_, NodeRef>(sql!(
        "SELECT facet,
                NULLIF(element, '') AS element,
                generation,
                attempts,
                last_error,
                claim_token,
                claim_generation,
                claimed_at,
                next_attempt_at,
                next_attempt_at <= NOW() AS due,
                requested_at,
                updated_at,
                dead_at,
                dead_reason,
                traceparent
         FROM node_reconcile_queue
         WHERE node_id = $1
         ORDER BY facet, element"
    ))
    .bind(node_id)
    .fetch_all(executor.into_sqlx())
    .await?)
}

/// A `node_reconcile_triggers` row as stored.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct NodeTrigger {
    pub node_id: NodeId,
    /// The `reasons` array's wire values in stored order, without the
    /// legacy fallback [`crate::queued_triggers`] applies to an empty array.
    pub reasons: Vec<String>,
    /// The comma-joined diagnostic text.
    pub reason: String,
    pub generation: i64,
    pub attempts: i32,
    /// Empty while no attempt has failed since the last reset.
    pub last_error: String,
    /// Empty while unclaimed.
    pub claim_token: String,
    pub claim_generation: i64,
    pub claimed_at: Option<OffsetDateTime>,
    pub next_attempt_at: OffsetDateTime,
    pub requested_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
    pub dead_at: Option<OffsetDateTime>,
    /// Empty while live.
    pub dead_reason: String,
}

/// Every node's trigger, dead ones included, by node. Takes no lock.
pub async fn all_node_triggers(executor: impl Executor<'_>) -> Result<Vec<NodeTrigger>, DbError> {
    Ok(sqlx::query_as::<_, NodeTrigger>(sql!(
        "SELECT node_id,
                reasons::TEXT[] AS reasons,
                reason,
                generation,
                attempts,
                last_error,
                claim_token,
                claim_generation,
                claimed_at,
                next_attempt_at,
                requested_at,
                updated_at,
                dead_at,
                dead_reason
         FROM node_reconcile_triggers
         ORDER BY node_id"
    ))
    .fetch_all(executor.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
