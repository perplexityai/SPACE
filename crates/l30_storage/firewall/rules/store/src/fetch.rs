//! Reading one node's instructions: its assignment, with the revision it
//! names, and the round it's asked to verify. Run it in one `REPEATABLE READ`
//! transaction so they come from one snapshot. It writes nothing and decides
//! no authorization.
//!
//! [`assign_default`] saves a node that has no assignment, or a stale one, on
//! the default, in its own transaction, for a Fetch that found either to read
//! again.

use jiff::Timestamp;
use pplx_space_accounts::NodeId;
use pplx_space_firewall_rules_model::FirewallRuleRevision;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::operator::begin;
use crate::read::{StoredStateError, read_revision};
use crate::start::lock_control_shared;
use crate::{RevisionId, end_db_transaction};

#[cfg(test)]
mod tests;

/// What a node is to enforce and verify. Each part may be absent.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeInstructions {
    pub assignment: Option<Assignment>,
    pub pending_round: Option<PendingRound>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Assignment {
    pub generation: u64,
    pub revision_id: RevisionId,
    pub revision: FirewallRuleRevision,
    /// It names another revision than the adopted default and no unfinished
    /// rollout targets the node, as for one whose registration was deleted
    /// when a completion moved the rest: [`assign_default`] moves it.
    pub stale: bool,
}

/// A round the node hasn't answered yet, as the control plane issued it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PendingRound {
    pub round: u64,
    pub issued_at: Timestamp,
    /// The assignment generation the round asks about, read from the round
    /// rather than the assignment.
    pub assignment_generation: u64,
}

/// Read `node`'s assignment and pending round. It takes a `Tx` or a
/// connection and refuses the pool, so both statements run on one
/// connection; it can't tell whether that connection has a transaction open.
pub async fn fetch_instructions<C>(
    conn: &mut C,
    node: NodeId,
) -> Result<NodeInstructions, StoredStateError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    // Anchored on the node, so a round without an assignment still returns.
    let (generation, revision_id, stale, round, issued_at, round_generation) = sqlx::query_as::<
        _,
        (
            Option<i64>,
            Option<RevisionId>,
            bool,
            Option<i64>,
            Option<OffsetDateTime>,
            Option<i64>,
        ),
    >(sql!(
        "SELECT a.assignment_generation,
                a.revision_id,
                COALESCE(a.revision_id <> c.enrollment_default_revision_id, FALSE)
                    AND NOT EXISTS (
                        SELECT 1
                        FROM firewall_rules_rollouts r
                        JOIN firewall_rules_rollout_items i ON i.rollout_id = r.id
                        WHERE r.unfinished_slot IS NOT NULL
                          AND i.node_id = n.node_id),
                o.pending_round,
                o.pending_round_issued_at,
                o.pending_assignment_generation
         FROM (SELECT $1::uuid AS node_id) n
         LEFT JOIN firewall_rules_node_assignments a ON a.node_id = n.node_id
         LEFT JOIN firewall_rules_node_observations o ON o.node_id = n.node_id
         LEFT JOIN firewall_rules_control c ON c.singleton"
    ))
    .bind(node)
    .fetch_one((&mut *conn).into_sqlx())
    .await
    .map_err(DbError::from)?;
    let assignment = match (generation, revision_id) {
        (Some(generation), Some(id)) => Some(Assignment {
            generation: non_negative(generation).map_err(DbError::from)?,
            revision_id: id,
            revision: read_revision((&mut *conn).into_sqlx(), id).await?,
            stale,
        }),
        _ => None,
    };
    let pending_round = pending_round(round, issued_at, round_generation).map_err(DbError::from)?;
    Ok(NodeInstructions {
        assignment,
        pending_round,
    })
}

/// Save `node` on the default at generation 1, as issuance first writes it,
/// if it has no assignment, or move it there one generation up if its
/// assignment is [stale](Assignment::stale). It never overwrites a target of
/// the unfinished rollout. `true` when a default is set, so `node` now has an
/// assignment, this call's or another writer's; with none nothing is written.
/// Commits before it returns.
///
/// Shares the control lock and reads the default and the targets after it,
/// at `READ COMMITTED`, so a completion either moves the saved node or
/// committed first and its default is the one saved, and a start can't add a
/// target meanwhile. Then it locks the node's assignment row; abort and
/// issuance, which lock assignment rows without the control row, never take
/// it.
pub async fn assign_default(db: &Db, node: NodeId) -> Result<bool, StoredStateError> {
    let mut tx = begin(db).await?;
    let saved = save_default(&mut tx, node).await;
    end_db_transaction(tx, saved).await
}

async fn save_default(tx: &mut Tx<'_>, node: NodeId) -> Result<bool, StoredStateError> {
    let default = lock_control_shared(&mut *tx)
        .await
        .map_err(DbError::from)?
        .ok_or(StoredStateError::MissingControlRow)?;
    let Some(default) = default else {
        return Ok(false);
    };
    sqlx::query(sql!(
        "INSERT INTO firewall_rules_node_assignments (node_id, assignment_generation, revision_id)
         VALUES ($1, 1, $2)
         ON CONFLICT (node_id) DO UPDATE
         SET assignment_generation = firewall_rules_node_assignments.assignment_generation + 1,
             revision_id = EXCLUDED.revision_id
         WHERE firewall_rules_node_assignments.revision_id <> EXCLUDED.revision_id
           AND NOT EXISTS (
               SELECT 1
               FROM firewall_rules_rollouts r
               JOIN firewall_rules_rollout_items i ON i.rollout_id = r.id
               WHERE r.unfinished_slot IS NOT NULL
                 AND i.node_id = EXCLUDED.node_id)"
    ))
    .bind(node)
    .bind(default)
    .execute((&mut *tx).into_sqlx())
    .await
    .map_err(DbError::from)?;
    Ok(true)
}

/// A pending round as stored, decoded alike for Fetch and the round opener.
/// The schema sets all three columns or none, so a partial set is an error.
pub(crate) fn pending_round(
    round: Option<i64>,
    issued_at: Option<OffsetDateTime>,
    assignment_generation: Option<i64>,
) -> Result<Option<PendingRound>, sqlx::Error> {
    match (round, issued_at, assignment_generation) {
        (None, None, None) => Ok(None),
        (Some(round), Some(issued_at), Some(generation)) => Ok(Some(PendingRound {
            round: non_negative(round)?,
            issued_at: timestamp(issued_at)?,
            assignment_generation: non_negative(generation)?,
        })),
        _ => Err(sqlx::Error::Decode(
            "pending round columns are partly set".into(),
        )),
    }
}

/// The schema keeps every counter non-negative; report a violation rather
/// than guess.
pub(crate) fn non_negative(value: i64) -> Result<u64, sqlx::Error> {
    u64::try_from(value).map_err(|error| sqlx::Error::Decode(Box::new(error)))
}

/// A stored time, from SQLx's `time` into jiff.
pub(crate) fn timestamp(value: OffsetDateTime) -> Result<Timestamp, sqlx::Error> {
    Timestamp::from_nanosecond(value.unix_timestamp_nanos())
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))
}
