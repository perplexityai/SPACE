//! Reads, for tests here and in the crates that publish and sweep them, of
//! one node's `node_facet_observed_status` row for a facet/element pair and
//! of that pair's `node_facet_conditions` rows. No production verb returns
//! these rows by key: production reads the tables inside predicates, guards
//! and sweeps, and the reads that return their columns
//! (`direct::observed_reads` and the admin template list) cover only
//! `network-policy` rows, beside a sandbox's observed state or aggregated
//! per template. Compiled for this crate's tests and behind the
//! `test-support` feature; enable it only from `[dev-dependencies]`.

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use time::OffsetDateTime;

/// What one node last reported applying for a facet/element pair: one
/// `node_facet_observed_status` row.
#[derive(Debug, Clone, PartialEq, FromRow)]
pub struct FacetStatus {
    pub observed_payload: Option<serde_json::Value>,
    pub observed_generation: Option<i64>,
    pub observed_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
}

/// One condition a node reported for a facet/element pair: one
/// `node_facet_conditions` row.
#[derive(Debug, Clone, PartialEq, Eq, FromRow)]
pub struct FacetCondition {
    pub condition_type: String,
    pub condition_status: String,
    pub reason: Option<String>,
    pub message: Option<String>,
    pub last_transition_at: OffsetDateTime,
    pub updated_at: OffsetDateTime,
}

/// `node_id`'s observed-status row for `facet` and `element`; `None` when it
/// has none.
pub async fn facet_status(
    executor: impl Executor<'_>,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> Result<Option<FacetStatus>, DbError> {
    Ok(sqlx::query_as::<_, FacetStatus>(sql!(
        "SELECT observed_payload, observed_generation, observed_at, updated_at
         FROM node_facet_observed_status
         WHERE node_id = $1
           AND facet = $2
           AND element = $3"
    ))
    .bind(node_id)
    .bind(facet)
    .bind(element)
    .fetch_optional(executor.into_sqlx())
    .await?)
}

/// Every condition `node_id` holds for `facet` and `element`, by condition
/// type; empty when it holds none.
pub async fn facet_conditions(
    executor: impl Executor<'_>,
    node_id: NodeId,
    facet: &str,
    element: &str,
) -> Result<Vec<FacetCondition>, DbError> {
    Ok(sqlx::query_as::<_, FacetCondition>(sql!(
        "SELECT condition_type, condition_status, reason, message,
                last_transition_at, updated_at
         FROM node_facet_conditions
         WHERE node_id = $1
           AND facet = $2
           AND element = $3
         ORDER BY condition_type"
    ))
    .bind(node_id)
    .bind(facet)
    .bind(element)
    .fetch_all(executor.into_sqlx())
    .await?)
}

#[cfg(test)]
mod tests;
