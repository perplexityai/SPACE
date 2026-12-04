//! Seeding rollouts for tests, here and in the crates that drive them, and
//! reading back rows no store verb returns. Compiled for this crate's tests
//! and behind the `test-support` feature; enable it only from
//! `[dev-dependencies]`.

use std::time::Duration;

use jiff::Timestamp;
use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::fetch::{non_negative, timestamp};
use crate::status::item_phase;
use crate::{ItemPhase, RevisionId, RolloutId};

#[cfg(test)]
mod tests;

/// A rollout header in `phase`, with the revision it references. The schema
/// admits one unfinished header per database. It takes the pool, `&Db` (or
/// the driver's pool during the transition).
pub async fn rollout(pool: impl Executor<'_> + Copy, phase: &str) -> Result<RolloutId, DbError> {
    let revision = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_revisions (id, ruleset_format_version, ruleset)
         VALUES ($1, 1, '[]'::jsonb)"
    ))
    .bind(revision)
    .execute(pool.into_sqlx())
    .await?;
    let id = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_rollouts (
             id, to_revision_id, phase, unfinished_slot, reason, finished_at
         )
         VALUES ($1, $2, $3,
                 CASE WHEN $3 IN ('completed', 'aborted') THEN NULL ELSE 1 END,
                 'test rollout',
                 CASE WHEN $3 IN ('completed', 'aborted') THEN now() END)"
    ))
    .bind(id)
    .bind(revision)
    .bind(phase)
    .execute(pool.into_sqlx())
    .await?;
    Ok(RolloutId(id))
}

/// Move `rollout` to `phase`, keeping the slot and finish time consistent.
pub async fn set_phase(
    executor: impl Executor<'_>,
    rollout: RolloutId,
    phase: &str,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollouts
         SET phase = $2,
             unfinished_slot = CASE WHEN $2 IN ('completed', 'aborted') THEN NULL ELSE 1 END,
             finished_at = CASE WHEN $2 IN ('completed', 'aborted') THEN now() END
         WHERE id = $1"
    ))
    .bind(rollout)
    .bind(phase)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Save `nodes` as `rollout`'s pending targets. It takes the pool, as
/// [`rollout`] does.
pub async fn save_targets(
    pool: impl Executor<'_> + Copy,
    rollout: RolloutId,
    nodes: &[NodeId],
) -> Result<(), DbError> {
    for node in nodes {
        sqlx::query(sql!(
            "INSERT INTO firewall_rules_rollout_items (rollout_id, node_id, phase)
             VALUES ($1, $2, 'pending')"
        ))
        .bind(rollout)
        .bind(*node)
        .execute(pool.into_sqlx())
        .await?;
    }
    Ok(())
}

/// Make the checks of `rollout`'s issued items due.
pub async fn make_checks_due(
    executor: impl Executor<'_>,
    rollout: RolloutId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items SET next_check_at = now() - interval '1 second'
         WHERE rollout_id = $1 AND issued_at IS NOT NULL"
    ))
    .bind(rollout)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Lapse `node`'s lease in `rollout` on the database clock, as if its
/// controller died.
pub async fn lapse(
    executor: impl Executor<'_>,
    rollout: RolloutId,
    node: NodeId,
) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items
         SET lease_expires_at = now() - interval '1 second'
         WHERE rollout_id = $1 AND node_id = $2 AND phase = 'in_flight'"
    ))
    .bind(rollout)
    .bind(node)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Move `node`'s assignment one generation past what its item issued, as only
/// a hand-written row does.
pub async fn supersede(executor: impl Executor<'_>, node: NodeId) -> Result<(), DbError> {
    sqlx::query(sql!(
        "UPDATE firewall_rules_node_assignments
         SET assignment_generation = assignment_generation + 1
         WHERE node_id = $1"
    ))
    .bind(node)
    .execute(executor.into_sqlx())
    .await?;
    Ok(())
}

/// Lock `rollout`'s header in an open transaction, so claims queue behind it.
pub async fn hold_header(db: &Db, rollout: RolloutId) -> Result<Tx<'static>, DbError> {
    let mut tx = db.begin().await?;
    sqlx::query(sql!(
        "SELECT 1 FROM firewall_rules_rollouts WHERE id = $1 FOR UPDATE"
    ))
    .bind(rollout)
    .execute((&mut tx).into_sqlx())
    .await?;
    Ok(tx)
}

/// Wait, for at most ten seconds, until `count` sessions on this test
/// database wait for a lock: each racing statement is then known to be
/// blocked rather than not started yet. It takes the pool, as [`rollout`]
/// does.
pub async fn wait_for_lock_waiters(
    pool: impl Executor<'_> + Copy,
    count: i64,
) -> Result<(), DbError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let waiting = sqlx::query_scalar::<_, i64>(sql!(
            "SELECT count(*)
             FROM pg_stat_activity
             WHERE datname = current_database()
               AND wait_event_type = 'Lock'"
        ))
        .fetch_one(pool.into_sqlx())
        .await?;
        if waiting >= count {
            return Ok(());
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{waiting} of {count} sessions started waiting for a lock"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A canary rollout whose issued target is done, issued at generation 1 and
/// still assigned it, beside a target it hasn't issued: what promotion takes.
/// Seeded directly. The schema admits one unfinished header per database.
pub async fn promotable_canary(db: &Db) -> Result<(RolloutId, NodeId), DbError> {
    let rollout = rollout(db, "canary").await?;
    let node = NodeId::new();
    sqlx::query(sql!(
        "WITH item AS (
             INSERT INTO firewall_rules_rollout_items (
                 rollout_id, node_id, phase, issued_assignment_generation, issued_at
             )
             VALUES ($1, $2, 'done', 1, now()), ($1, gen_random_uuid(), 'pending', NULL, NULL))
         INSERT INTO firewall_rules_node_assignments (node_id, assignment_generation, revision_id)
         SELECT $2, 1, to_revision_id FROM firewall_rules_rollouts WHERE id = $1"
    ))
    .bind(rollout)
    .bind(node)
    .execute(db.into_sqlx())
    .await?;
    Ok((rollout, node))
}

/// Every node assignment and every rollout item's work state, each in node
/// order, and the number of observation rows, not their contents.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IssueSnapshot {
    pub assignments: Vec<StoredAssignment>,
    pub items: Vec<StoredItem>,
    pub observations: u64,
}

/// A `firewall_rules_node_assignments` row.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoredAssignment {
    pub node_id: NodeId,
    pub assignment_generation: u64,
    pub revision_id: RevisionId,
}

/// A `firewall_rules_rollout_items` row's work state, lease token included.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StoredItem {
    pub node_id: NodeId,
    pub phase: ItemPhase,
    pub attempts: u64,
    pub lease_token: Option<uuid::Uuid>,
    pub lease_expires_at: Option<Timestamp>,
    pub issued_assignment_generation: Option<u64>,
    pub issued_at: Option<Timestamp>,
    pub next_check_at: Option<Timestamp>,
}

#[derive(sqlx::FromRow)]
struct ItemRow {
    node_id: NodeId,
    phase: String,
    attempts: i64,
    lease_token: Option<uuid::Uuid>,
    lease_expires_at: Option<OffsetDateTime>,
    issued_assignment_generation: Option<i64>,
    issued_at: Option<OffsetDateTime>,
    next_check_at: Option<OffsetDateTime>,
}

impl ItemRow {
    fn decode(self) -> Result<StoredItem, DbError> {
        let time = |value: Option<OffsetDateTime>| value.map(timestamp).transpose();
        Ok(StoredItem {
            node_id: self.node_id,
            phase: item_phase(&self.phase)?,
            attempts: non_negative(self.attempts)?,
            lease_token: self.lease_token,
            lease_expires_at: time(self.lease_expires_at)?,
            issued_assignment_generation: self
                .issued_assignment_generation
                .map(non_negative)
                .transpose()?,
            issued_at: time(self.issued_at)?,
            next_check_at: time(self.next_check_at)?,
        })
    }
}

/// Read the [`IssueSnapshot`]: three statements, so a concurrent writer can
/// land between them. It takes the pool, as [`rollout`] does.
pub async fn issue_snapshot(pool: impl Executor<'_> + Copy) -> Result<IssueSnapshot, DbError> {
    let assignments = sqlx::query_as::<_, (NodeId, i64, RevisionId)>(sql!(
        "SELECT node_id, assignment_generation, revision_id
         FROM firewall_rules_node_assignments ORDER BY node_id"
    ))
    .fetch_all(pool.into_sqlx())
    .await?
    .into_iter()
    .map(|(node_id, generation, revision_id)| {
        Ok(StoredAssignment {
            node_id,
            assignment_generation: non_negative(generation)?,
            revision_id,
        })
    })
    .collect::<Result<_, DbError>>()?;
    let items = sqlx::query_as::<_, ItemRow>(sql!(
        "SELECT node_id, phase, attempts, lease_token, lease_expires_at,
                issued_assignment_generation, issued_at, next_check_at
         FROM firewall_rules_rollout_items ORDER BY node_id, rollout_id"
    ))
    .fetch_all(pool.into_sqlx())
    .await?
    .into_iter()
    .map(ItemRow::decode)
    .collect::<Result<_, _>>()?;
    let observations = sqlx::query_scalar::<_, i64>(sql!(
        "SELECT count(*) FROM firewall_rules_node_observations"
    ))
    .fetch_one(pool.into_sqlx())
    .await?;
    Ok(IssueSnapshot {
        assignments,
        items,
        observations: non_negative(observations)?,
    })
}

/// The row version (`xmin`, the transaction that last wrote it) of a node's
/// assignment and of its observation row. A write by another transaction
/// gives a row a new version, so versions equal before and after show that no
/// other transaction wrote either row in between. A lock taken to read a row
/// doesn't change its version, and a later write by the transaction that last
/// wrote it may keep it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeRowVersions {
    pub assignment: u64,
    pub observation: u64,
}

/// `node`'s [`NodeRowVersions`]; `None` unless it has both rows.
pub async fn node_row_versions(
    executor: impl Executor<'_>,
    node: NodeId,
) -> Result<Option<NodeRowVersions>, DbError> {
    sqlx::query_as::<_, (i64, i64)>(sql!(
        "SELECT a.xmin::text::bigint, o.xmin::text::bigint
         FROM firewall_rules_node_assignments a
         JOIN firewall_rules_node_observations o USING (node_id)
         WHERE node_id = $1"
    ))
    .bind(node)
    .fetch_optional(executor.into_sqlx())
    .await?
    .map(|(assignment, observation)| {
        Ok(NodeRowVersions {
            assignment: non_negative(assignment)?,
            observation: non_negative(observation)?,
        })
    })
    .transpose()
}
