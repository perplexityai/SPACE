//! Seeding and reading `node_status_snapshots` rows for tests.

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

/// A node status snapshot to seed, relative to the database clock. The
/// default is reachable, fresh for another minute and observed now, with a
/// complete inventory and environment arrays received now: evidence.
#[derive(Clone, Copy, Debug)]
pub struct SnapshotSeed {
    pub reachable: bool,
    /// `execution_inventory_status`, or `None` for no report.
    pub inventory: Option<&'static str>,
    /// Seconds until `stale_after`; negative is in the past.
    pub stale_in_secs: f64,
    /// Seconds since `observed_at`.
    pub observed_secs_ago: f64,
    /// Seconds since the environment arrays were received, or `None` for no
    /// arrays.
    pub environment_refs_secs_ago: Option<f64>,
}

impl Default for SnapshotSeed {
    fn default() -> Self {
        Self {
            reachable: true,
            inventory: Some("complete"),
            stale_in_secs: 60.0,
            observed_secs_ago: 0.0,
            environment_refs_secs_ago: Some(0.0),
        }
    }
}

/// Insert or replace `node`'s snapshot as `seed` describes.
pub async fn upsert_snapshot(
    executor: impl Executor<'_>,
    node: NodeId,
    seed: SnapshotSeed,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "INSERT INTO node_status_snapshots (
             node_id, observed_at, stale_after, reachable, services, updated_at,
             execution_inventory_status, execution_inventory_received_at,
             usable_environment_refs, known_environment_refs, environment_refs_received_at
         )
         VALUES (
             $1, now() - make_interval(secs => $2), now() + make_interval(secs => $3), $4,
             '[]'::jsonb, now(),
             $5, CASE WHEN $5::text IS NULL THEN NULL ELSE now() END,
             CASE WHEN $6::float8 IS NULL THEN NULL ELSE '{}'::text[] END,
             CASE WHEN $6::float8 IS NULL THEN NULL ELSE '{}'::text[] END,
             now() - make_interval(secs => $6)
         )
         ON CONFLICT (node_id) DO UPDATE SET
             observed_at = EXCLUDED.observed_at,
             stale_after = EXCLUDED.stale_after,
             reachable = EXCLUDED.reachable,
             execution_inventory_status = EXCLUDED.execution_inventory_status,
             execution_inventory_received_at = EXCLUDED.execution_inventory_received_at,
             usable_environment_refs = EXCLUDED.usable_environment_refs,
             known_environment_refs = EXCLUDED.known_environment_refs,
             environment_refs_received_at = EXCLUDED.environment_refs_received_at"
    ))
    .bind(node)
    .bind(seed.observed_secs_ago)
    .bind(seed.stale_in_secs)
    .bind(seed.reachable)
    .bind(seed.inventory)
    .bind(seed.environment_refs_secs_ago)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// The columns of a node's snapshot that production reads only inside
/// predicates ([`crate::environment_evidence`], [`crate::environment_refusal`],
/// the residency census and backup-inventory gates) or other stores'
/// statements, so no production read returns them.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct SnapshotStamps {
    pub sandbox_inventory_pruned_at: Option<OffsetDateTime>,
    pub local_backup_inventory_reported_at: Option<OffsetDateTime>,
    pub usable_environment_refs: Option<Vec<String>>,
    pub known_environment_refs: Option<Vec<String>>,
    pub environment_refs_received_at: Option<OffsetDateTime>,
}

/// `node`'s [`SnapshotStamps`], or `None` when it has no snapshot. Takes no
/// lock.
pub async fn snapshot_stamps(
    executor: impl Executor<'_>,
    node: NodeId,
) -> Result<Option<SnapshotStamps>, DbError> {
    Ok(sqlx::query_as::<_, SnapshotStamps>(sql!(
        "SELECT sandbox_inventory_pruned_at,
                local_backup_inventory_reported_at,
                usable_environment_refs,
                known_environment_refs,
                environment_refs_received_at
         FROM node_status_snapshots
         WHERE node_id = $1"
    ))
    .bind(node)
    .fetch_optional(executor.into_sqlx())
    .await?)
}
