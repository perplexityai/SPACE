//! An operator's view of rollout progress. Each read is one statement, so
//! its header, counts, adoption and evidence ages come from one snapshot; it
//! takes no lock and writes nothing.
//!
//! Progress is out of the rollout's targets, its items as frozen at the
//! start, whatever nodes are registered now. Done stays done: an item's
//! evidence age and a later assignment are reported beside it, never
//! folded into it. A completed rollout's pending items are the ones it
//! skipped, issued or not: their nodes offline past the cutoff while it was
//! rolling, or removed (deregistered, or fenced for termination by a v2
//! drain) when it completed, each with its [`SkipReason`] and saying so in
//! `last_error`. One completed before skips were recorded has none, and
//! [`RolloutStatus::unrecorded_skips`] counts it. A mark on an item that isn't
//! pending, as an older image may leave, is ignored everywhere.

use std::num::NonZeroU32;
use std::sync::LazyLock;

use jiff::Timestamp;
use pplx_space_accounts::{NodeId, UserId};
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use time::OffsetDateTime;

use crate::fetch::{non_negative, timestamp};
use crate::read::StoredStateError;
use crate::removed::{FENCED_NODE, removed};
use crate::skip::{SkipCounts, SkipReason};
use crate::{
    HeaderPhase, ItemPhase, REPORT_MAX_AGE, RevisionId, RolloutId, header_phase, rollout_phase,
};

#[cfg(test)]
mod tests;

/// A rollout's targets by state. Pending is split by its issuance stamp.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ItemCounts {
    /// Pending, not issued yet.
    pub unissued: u64,
    /// Pending and issued: assigned, and still owing proof.
    pub awaiting_proof: u64,
    pub in_flight: u64,
    pub done: u64,
    pub failed: u64,
    /// The pending ones, unissued or awaiting proof, that carry a skip mark.
    /// While rolling only offline skips exist.
    pub skipped: SkipCounts,
}

impl ItemCounts {
    /// The fixed denominator: every target, in any state.
    pub const fn targets(&self) -> u64 {
        self.unissued + self.awaiting_proof + self.in_flight + self.done + self.failed
    }
}

/// A rollout header with its targets' progress.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RolloutStatus {
    pub id: RolloutId,
    pub to_revision_id: RevisionId,
    pub phase: HeaderPhase,
    pub reason: String,
    /// The header's generation, which a phase change names in `If-Match`.
    pub generation: u64,
    pub created_at: Timestamp,
    pub created_by_user_id: Option<UserId>,
    pub updated_at: Timestamp,
    pub updated_by_user_id: Option<UserId>,
    pub finished_at: Option<Timestamp>,
    pub items: ItemCounts,
    /// Whether `to_revision_id` is the adopted default.
    pub adopted: bool,
    /// When the rollout started or its header last changed (a phase change,
    /// or a user it names deleted), or an item was last issued or reached
    /// done or failed, whichever is latest. Leases, waits and charges aren't
    /// progress. The admin API doesn't serve it.
    pub last_progress_at: Timestamp,
    /// Whole seconds since `last_progress_at` on the database clock, rounded
    /// down; negative only if that clock stepped back.
    pub progress_age_seconds: i64,
}

impl RolloutStatus {
    /// A canary with a done target, waiting for an operator's promotion.
    /// Promotion may still refuse it if that target's assignment has moved.
    pub fn awaiting_promotion(&self) -> bool {
        self.phase == HeaderPhase::Canary && self.items.done > 0
    }

    /// The targets completion skipped: a completed rollout's pending items,
    /// unissued or awaiting proof, none of which proved its revision. Zero
    /// for any other phase, whose pending items are still to prove or were
    /// abandoned by an abort.
    pub fn skipped(&self) -> u64 {
        if self.phase == HeaderPhase::Completed {
            self.items.unissued + self.items.awaiting_proof
        } else {
            0
        }
    }

    /// The targets a completed rollout skipped that carry no reason, because
    /// it completed before skips were recorded by reason; zero for any other
    /// phase.
    pub fn unrecorded_skips(&self) -> u64 {
        self.skipped().saturating_sub(self.items.skipped.total())
    }
}

/// A page of rollouts, newest first.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RolloutPage {
    pub rollouts: Vec<RolloutStatus>,
    /// The `after` of the next page; `None` on the last.
    pub next_after: Option<RolloutId>,
}

/// One target of a rollout. Its lease token isn't returned.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RolloutItem {
    pub node_id: NodeId,
    pub phase: ItemPhase,
    pub attempts: u64,
    pub last_error: Option<String>,
    pub issued: Option<Issued>,
    pub next_check_at: Option<Timestamp>,
    pub lease_expires_at: Option<Timestamp>,
    pub updated_at: Timestamp,
    /// The node's assignment now, if it has one.
    pub current_assignment: Option<CurrentAssignment>,
    /// The round of the node's latest accepted report, whatever assignment
    /// it answered: its age, not proof. A round issued before this item's
    /// issuance can't prove it.
    pub evidence: Option<Evidence>,
    /// Why the rollout skipped this target; only on a pending item.
    pub skip: Option<Skip>,
    /// Its node now, read live.
    pub node: NodeState,
    /// Why an unfinished rollout's pending item isn't leased, where that's
    /// its node. `None` doesn't mean it will be: a pause, slots, the failure
    /// hold, the canary pin, a node with a drain phase passed over as a new
    /// canary and
    /// its check's schedule aren't named.
    pub blocker: Option<Blocker>,
}

/// Why and when a rollout skipped a target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Skip {
    pub reason: SkipReason,
    pub skipped_at: Timestamp,
    /// For [`SkipReason::NodeOffline`], since when its node had been offline.
    pub offline_since: Option<Timestamp>,
}

/// A target's node as the inventory has it now.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeState {
    /// It has a `nodes` row.
    pub registered: bool,
    /// A v2 drain fenced its instance for termination.
    pub fenced: bool,
    /// Online as leasing judges it: reachable, with a status that isn't stale.
    pub online: bool,
    /// When a registered node that isn't online went offline: when its status
    /// went stale, or when it registered if it has none. A skip's cutoff
    /// counts from it.
    pub offline_since: Option<Timestamp>,
}

/// What keeps a pending item from being leased.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Blocker {
    /// Its node isn't online as leasing judges it: unreachable, its status
    /// stale, or no status at all.
    NodeOffline,
    /// Its node is removed: deregistered, or its instance fenced for
    /// termination by a v2 drain, which only the `aws` terminator does. A
    /// drained or terminating node that isn't fenced can return, so it isn't
    /// removed, and its item holds the rollout. A removed one is never
    /// leased, holds no slot, and completion skips it; an issued canary on it
    /// still holds the rollout in canary until the node is no longer removed
    /// and its check proves it, or an operator aborts.
    NodeRemoved,
    /// The rollout skipped it ([`RolloutItem::skip`]): it's never leased
    /// again, even if its node returns.
    Skipped,
}

impl Blocker {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NodeOffline => "node_offline",
            Self::NodeRemoved => "node_removed",
            Self::Skipped => "skipped",
        }
    }
}

impl RolloutItem {
    /// Whether a later assignment has moved the node since this item issued
    /// one; `None` unless both are known.
    pub fn assignment_changed_since_issue(&self) -> Option<bool> {
        Some(self.current_assignment?.assignment_generation != self.issued?.assignment_generation)
    }
}

/// An item's issuance stamp.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Issued {
    pub assignment_generation: u64,
    pub issued_at: Timestamp,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CurrentAssignment {
    pub assignment_generation: u64,
    pub revision_id: RevisionId,
}

/// The round of a node's latest accepted report.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Evidence {
    pub accepted_round: u64,
    /// When the round was first issued, which its age counts from.
    pub round_issued_at: Timestamp,
    /// Whole seconds since `round_issued_at` on the database clock, rounded
    /// down; negative only if that clock stepped back.
    pub age_seconds: i64,
}

impl Evidence {
    /// Whether the round is younger than [`REPORT_MAX_AGE`], the only bound
    /// the store owns. Age only: not proof, and not the controller's own
    /// proof bound, which is wider.
    pub fn within_report_window(&self) -> bool {
        // Whole seconds against a whole-second bound: rounding down is exact.
        i128::from(self.age_seconds) < i128::from(REPORT_MAX_AGE.as_secs())
    }
}

/// A page of a rollout's items in node order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ItemPage {
    pub items: Vec<RolloutItem>,
    /// The `after` of the next page; `None` on the last.
    pub next_after: Option<NodeId>,
}

#[derive(sqlx::FromRow)]
struct StatusRow {
    id: RolloutId,
    to_revision_id: RevisionId,
    phase: String,
    reason: String,
    generation: i64,
    created_at: OffsetDateTime,
    created_by_user_id: Option<UserId>,
    updated_at: OffsetDateTime,
    updated_by_user_id: Option<UserId>,
    finished_at: Option<OffsetDateTime>,
    /// Whether the control row exists, so its absence isn't read as "not
    /// adopted".
    controlled: bool,
    adopted: bool,
    unissued: i64,
    awaiting_proof: i64,
    in_flight: i64,
    done: i64,
    failed: i64,
    skipped_offline: i64,
    skipped_unregistered: i64,
    skipped_fenced: i64,
    /// Every item, so one in a phase the counts don't name is seen.
    targets: i64,
    last_progress_at: OffsetDateTime,
    progress_age_seconds: i64,
}

impl StatusRow {
    fn decode(self) -> Result<RolloutStatus, StoredStateError> {
        if !self.controlled {
            return Err(StoredStateError::MissingControlRow);
        }
        let items = ItemCounts {
            unissued: non_negative(self.unissued).map_err(DbError::from)?,
            awaiting_proof: non_negative(self.awaiting_proof).map_err(DbError::from)?,
            in_flight: non_negative(self.in_flight).map_err(DbError::from)?,
            done: non_negative(self.done).map_err(DbError::from)?,
            failed: non_negative(self.failed).map_err(DbError::from)?,
            skipped: SkipCounts {
                node_offline: non_negative(self.skipped_offline).map_err(DbError::from)?,
                node_unregistered: non_negative(self.skipped_unregistered)
                    .map_err(DbError::from)?,
                node_fenced: non_negative(self.skipped_fenced).map_err(DbError::from)?,
            },
        };
        // The schema leaves the item phase to [`ItemPhase`]: another value
        // is an error, not a target left out.
        if i128::from(items.targets()) != i128::from(self.targets) {
            return Err(DbError::from(sqlx::Error::Decode(
                format!(
                    "firewall rules rollout {} has an item in an unknown phase",
                    self.id
                )
                .into(),
            ))
            .into());
        }
        Ok(RolloutStatus {
            id: self.id,
            to_revision_id: self.to_revision_id,
            phase: header_phase(&self.phase)?,
            reason: self.reason,
            generation: non_negative(self.generation).map_err(DbError::from)?,
            created_at: timestamp(self.created_at).map_err(DbError::from)?,
            created_by_user_id: self.created_by_user_id,
            updated_at: timestamp(self.updated_at).map_err(DbError::from)?,
            updated_by_user_id: self.updated_by_user_id,
            finished_at: self
                .finished_at
                .map(timestamp)
                .transpose()
                .map_err(DbError::from)?,
            items,
            adopted: self.adopted,
            last_progress_at: timestamp(self.last_progress_at).map_err(DbError::from)?,
            progress_age_seconds: self.progress_age_seconds,
        })
    }
}

/// The status read for the one rollout `target`, an SQL predicate over
/// `r` that may use `$1`, selects.
fn one_status_statement(target: &str) -> String {
    format!(
        "SELECT r.id, r.to_revision_id, r.phase, r.reason, r.generation, r.created_at,
                r.created_by_user_id, r.updated_at, r.updated_by_user_id, r.finished_at,
                c.singleton IS NOT NULL AS controlled,
                c.enrollment_default_revision_id IS NOT DISTINCT FROM r.to_revision_id AS adopted,
                n.unissued, n.awaiting_proof, n.in_flight, n.done, n.failed,
                n.skipped_offline, n.skipped_unregistered, n.skipped_fenced, n.targets,
                p.at AS last_progress_at,
                floor(extract(epoch FROM statement_timestamp() - p.at))::bigint
                    AS progress_age_seconds
         FROM firewall_rules_rollouts r
         LEFT JOIN firewall_rules_control c ON c.singleton
         CROSS JOIN LATERAL (
             SELECT count(*) FILTER (WHERE phase = $2 AND issued_at IS NULL) AS unissued,
                    count(*) FILTER (WHERE phase = $2 AND issued_at IS NOT NULL)
                        AS awaiting_proof,
                    count(*) FILTER (WHERE phase = $3) AS in_flight,
                    count(*) FILTER (WHERE phase = $4) AS done,
                    count(*) FILTER (WHERE phase = $5) AS failed,
                    count(*) FILTER (WHERE phase = $2 AND skip_reason = $6) AS skipped_offline,
                    count(*) FILTER (WHERE phase = $2 AND skip_reason = $7)
                        AS skipped_unregistered,
                    count(*) FILTER (WHERE phase = $2 AND skip_reason = $8) AS skipped_fenced,
                    count(*) AS targets,
                    -- Done and failed items are never updated again.
                    greatest(max(issued_at), max(updated_at) FILTER (WHERE phase IN ($4, $5)))
                        AS item_progress_at
             FROM firewall_rules_rollout_items
             WHERE rollout_id = r.id
         ) n
         CROSS JOIN LATERAL (SELECT greatest(r.updated_at, n.item_progress_at) AS at) p
         WHERE {target}"
    )
}

/// Rollout `id` and its targets' progress; `None` when there's no such
/// rollout.
pub async fn read_rollout(
    executor: impl Executor<'_>,
    id: RolloutId,
) -> Result<Option<RolloutStatus>, StoredStateError> {
    static STATEMENT: LazyLock<String> = LazyLock::new(|| sql!(one_status_statement("r.id = $1")));
    read_one(executor, Some(id), STATEMENT.as_str()).await
}

/// The rollout that completed last, by `finished_at`, and its targets'
/// progress; `None` when none has completed.
pub async fn latest_completed_rollout(
    executor: impl Executor<'_>,
) -> Result<Option<RolloutStatus>, StoredStateError> {
    // It leaves `$1` unused; sqlx types every parameter it binds. Finished
    // rollouts are few: one per push or rollback.
    static STATEMENT: LazyLock<String> = LazyLock::new(|| {
        sql!(one_status_statement(
            "r.id = (SELECT id
                     FROM firewall_rules_rollouts
                     WHERE phase = $9
                     ORDER BY finished_at DESC, id DESC
                     LIMIT 1)"
        ))
    });
    read_one(executor, None, STATEMENT.as_str()).await
}

async fn read_one(
    executor: impl Executor<'_>,
    id: Option<RolloutId>,
    statement: &'static str,
) -> Result<Option<RolloutStatus>, StoredStateError> {
    // The control row is joined, not cross joined: its absence is an error,
    // not "no such rollout".
    let row = sqlx::query_as::<_, StatusRow>(statement)
        .bind(id)
        .bind(ItemPhase::Pending.as_str())
        .bind(ItemPhase::InFlight.as_str())
        .bind(ItemPhase::Done.as_str())
        .bind(ItemPhase::Failed.as_str())
        .bind(SkipReason::NodeOffline.as_str())
        .bind(SkipReason::NodeUnregistered.as_str())
        .bind(SkipReason::NodeFenced.as_str())
        .bind(rollout_phase(HeaderPhase::Completed))
        .fetch_optional(executor.into_sqlx())
        .await
        .map_err(DbError::from)?;
    row.map(StatusRow::decode).transpose()
}

/// Up to `limit` rollouts, newest first, past `after` in that order; only
/// canary, rolling and paused ones when `unfinished_only`. Ids are UUIDv7,
/// so id order is creation order to the millisecond and a stable cursor.
pub async fn list_rollouts(
    executor: impl Executor<'_>,
    unfinished_only: bool,
    after: Option<RolloutId>,
    limit: NonZeroU32,
) -> Result<RolloutPage, StoredStateError> {
    // One more than a page, to tell whether another follows.
    let rows = sqlx::query_as::<_, StatusRow>(sql!(
        "SELECT r.id, r.to_revision_id, r.phase, r.reason, r.generation, r.created_at,
                r.created_by_user_id, r.updated_at, r.updated_by_user_id, r.finished_at,
                c.singleton IS NOT NULL AS controlled,
                c.enrollment_default_revision_id IS NOT DISTINCT FROM r.to_revision_id AS adopted,
                n.unissued, n.awaiting_proof, n.in_flight, n.done, n.failed,
                n.skipped_offline, n.skipped_unregistered, n.skipped_fenced, n.targets,
                p.at AS last_progress_at,
                floor(extract(epoch FROM statement_timestamp() - p.at))::bigint
                    AS progress_age_seconds
         FROM (SELECT id, to_revision_id, phase, reason, generation, created_at,
                      created_by_user_id, updated_at, updated_by_user_id, finished_at
               FROM firewall_rules_rollouts
               WHERE (NOT $1 OR finished_at IS NULL)
                 AND ($2::uuid IS NULL OR id < $2)
               ORDER BY id DESC
               LIMIT $3) r
         LEFT JOIN firewall_rules_control c ON c.singleton
         CROSS JOIN LATERAL (
             SELECT count(*) FILTER (WHERE phase = $4 AND issued_at IS NULL) AS unissued,
                    count(*) FILTER (WHERE phase = $4 AND issued_at IS NOT NULL)
                        AS awaiting_proof,
                    count(*) FILTER (WHERE phase = $5) AS in_flight,
                    count(*) FILTER (WHERE phase = $6) AS done,
                    count(*) FILTER (WHERE phase = $7) AS failed,
                    count(*) FILTER (WHERE phase = $4 AND skip_reason = $8) AS skipped_offline,
                    count(*) FILTER (WHERE phase = $4 AND skip_reason = $9)
                        AS skipped_unregistered,
                    count(*) FILTER (WHERE phase = $4 AND skip_reason = $10) AS skipped_fenced,
                    count(*) AS targets,
                    -- Done and failed items are never updated again.
                    greatest(max(issued_at), max(updated_at) FILTER (WHERE phase IN ($6, $7)))
                        AS item_progress_at
             FROM firewall_rules_rollout_items
             WHERE rollout_id = r.id
         ) n
         CROSS JOIN LATERAL (SELECT greatest(r.updated_at, n.item_progress_at) AS at) p
         ORDER BY r.id DESC"
    ))
    .bind(unfinished_only)
    .bind(after)
    .bind(i64::from(limit.get()) + 1)
    .bind(ItemPhase::Pending.as_str())
    .bind(ItemPhase::InFlight.as_str())
    .bind(ItemPhase::Done.as_str())
    .bind(ItemPhase::Failed.as_str())
    .bind(SkipReason::NodeOffline.as_str())
    .bind(SkipReason::NodeUnregistered.as_str())
    .bind(SkipReason::NodeFenced.as_str())
    .fetch_all(executor.into_sqlx())
    .await
    .map_err(DbError::from)?;
    let (rows, next_after) = page(rows, limit, |row| row.id);
    Ok(RolloutPage {
        rollouts: rows
            .into_iter()
            .map(StatusRow::decode)
            .collect::<Result<_, _>>()?,
        next_after,
    })
}

#[derive(sqlx::FromRow)]
struct ItemRow {
    /// `None` on the one row an existing rollout with no matching item
    /// returns.
    node_id: Option<NodeId>,
    phase: Option<String>,
    attempts: Option<i64>,
    last_error: Option<String>,
    issued_assignment_generation: Option<i64>,
    issued_at: Option<OffsetDateTime>,
    next_check_at: Option<OffsetDateTime>,
    lease_expires_at: Option<OffsetDateTime>,
    updated_at: Option<OffsetDateTime>,
    assignment_generation: Option<i64>,
    revision_id: Option<RevisionId>,
    accepted_round: Option<i64>,
    accepted_round_issued_at: Option<OffsetDateTime>,
    age_seconds: Option<i64>,
    skip_reason: Option<String>,
    skipped_at: Option<OffsetDateTime>,
    skip_offline_since: Option<OffsetDateTime>,
    registered: Option<bool>,
    fenced: Option<bool>,
    online: Option<bool>,
    node_offline_since: Option<OffsetDateTime>,
    unfinished: Option<bool>,
    removed: Option<bool>,
    offline: Option<bool>,
}

impl ItemRow {
    fn decode(self, node_id: NodeId) -> Result<RolloutItem, DbError> {
        let invalid = |what: &str| {
            DbError::from(sqlx::Error::Decode(
                format!("firewall rules rollout item of node {node_id} has {what}").into(),
            ))
        };
        let (Some(phase), Some(attempts), Some(updated_at)) =
            (self.phase, self.attempts, self.updated_at)
        else {
            return Err(invalid("no phase, attempts or update time"));
        };
        let phase = item_phase(&phase)?;
        // A mark counts only on a pending item.
        let skip = match (self.skip_reason, self.skipped_at) {
            (Some(reason), Some(skipped_at)) if phase == ItemPhase::Pending => Some(Skip {
                reason: SkipReason::parse(&reason)?,
                skipped_at: timestamp(skipped_at)?,
                offline_since: self.skip_offline_since.map(timestamp).transpose()?,
            }),
            _ => None,
        };
        let issued = match (self.issued_assignment_generation, self.issued_at) {
            (None, None) => None,
            (Some(generation), Some(issued_at)) => Some(Issued {
                assignment_generation: non_negative(generation)?,
                issued_at: timestamp(issued_at)?,
            }),
            _ => return Err(invalid("a partial issuance stamp")),
        };
        let current_assignment = match (self.assignment_generation, self.revision_id) {
            (Some(generation), Some(revision_id)) => Some(CurrentAssignment {
                assignment_generation: non_negative(generation)?,
                revision_id,
            }),
            _ => None,
        };
        let evidence = match (
            self.accepted_round,
            self.accepted_round_issued_at,
            self.age_seconds,
        ) {
            (None, None, None) => None,
            (Some(round), Some(issued_at), Some(age_seconds)) => Some(Evidence {
                accepted_round: non_negative(round)?,
                round_issued_at: timestamp(issued_at)?,
                age_seconds,
            }),
            _ => return Err(invalid("a partial accepted round")),
        };
        Ok(RolloutItem {
            node_id,
            phase,
            attempts: non_negative(attempts)?,
            last_error: self.last_error,
            issued,
            next_check_at: self.next_check_at.map(timestamp).transpose()?,
            lease_expires_at: self.lease_expires_at.map(timestamp).transpose()?,
            updated_at: timestamp(updated_at)?,
            current_assignment,
            evidence,
            node: NodeState {
                registered: self.registered == Some(true),
                fenced: self.fenced == Some(true),
                online: self.online == Some(true),
                offline_since: self.node_offline_since.map(timestamp).transpose()?,
            },
            // `removed` and `offline` are set only on an unfinished rollout's
            // pending item, and so is a skip's blocker.
            blocker: match (self.unfinished, skip, self.removed, self.offline) {
                (Some(true), Some(_), ..) if phase == ItemPhase::Pending => Some(Blocker::Skipped),
                (_, _, Some(true), _) => Some(Blocker::NodeRemoved),
                (_, _, _, Some(true)) => Some(Blocker::NodeOffline),
                _ => None,
            },
            skip,
        })
    }
}

/// Up to `limit` of rollout `id`'s items in node order, past `after`, in
/// `phase` if given; `None` when there's no such rollout. A target whose node
/// is gone is still listed.
pub async fn list_rollout_items(
    executor: impl Executor<'_>,
    id: RolloutId,
    phase: Option<ItemPhase>,
    after: Option<NodeId>,
    limit: NonZeroU32,
) -> Result<Option<ItemPage>, StoredStateError> {
    // Anchored on the header: no row means no rollout, and one row with no
    // node means none of its items is on this page.
    static STATEMENT: LazyLock<String> = LazyLock::new(|| {
        let removed = removed("i.node_id");
        sql!(format!(
            "SELECT page.node_id, page.phase, page.attempts, page.last_error,
                page.issued_assignment_generation, page.issued_at, page.next_check_at,
                page.lease_expires_at, page.updated_at, page.assignment_generation,
                page.revision_id, page.accepted_round, page.accepted_round_issued_at,
                page.age_seconds, page.skip_reason, page.skipped_at, page.skip_offline_since,
                page.registered, page.fenced, page.online, page.node_offline_since,
                page.unfinished, page.removed, page.offline
         FROM firewall_rules_rollouts r
         LEFT JOIN LATERAL (
             SELECT i.node_id, i.phase, i.attempts, i.last_error,
                    i.issued_assignment_generation, i.issued_at, i.next_check_at,
                    i.lease_expires_at, i.updated_at,
                    a.assignment_generation, a.revision_id,
                    o.accepted_round, o.accepted_round_issued_at,
                    floor(extract(epoch FROM statement_timestamp() - o.accepted_round_issued_at))
                        ::bigint AS age_seconds,
                    i.skip_reason, i.skipped_at, i.offline_since AS skip_offline_since,
                    n.id IS NOT NULL AS registered,
                    {FENCED_NODE} AS fenced,
                    coalesce(nss.reachable AND nss.stale_after > statement_timestamp(), false)
                        AS online,
                    CASE
                        WHEN n.id IS NOT NULL
                             AND NOT coalesce(nss.reachable
                                                  AND nss.stale_after > statement_timestamp(),
                                              false)
                            THEN coalesce(nss.stale_after, n.created_at)
                    END AS node_offline_since,
                    r.finished_at IS NULL AS unfinished,
                    -- Leasing's drain and online tests, for an unfinished rollout's
                    -- pending item.
                    r.finished_at IS NULL AND i.phase = $5 AND {removed} AS removed,
                    r.finished_at IS NULL AND i.phase = $5
                        AND NOT coalesce(nss.reachable AND nss.stale_after > statement_timestamp(),
                                         false) AS offline
             FROM firewall_rules_rollout_items i
             LEFT JOIN firewall_rules_node_assignments a ON a.node_id = i.node_id
             LEFT JOIN firewall_rules_node_observations o ON o.node_id = i.node_id
             LEFT JOIN node_status_snapshots nss ON nss.node_id = i.node_id
             LEFT JOIN nodes n ON n.id = i.node_id
             WHERE i.rollout_id = r.id
               AND ($2::text IS NULL OR i.phase = $2)
               AND ($3::uuid IS NULL OR i.node_id > $3)
             ORDER BY i.node_id
             LIMIT $4
         ) page ON true
         WHERE r.id = $1
         ORDER BY page.node_id"
        ))
    });
    let rows = sqlx::query_as::<_, ItemRow>(STATEMENT.as_str())
        .bind(id)
        .bind(phase.map(ItemPhase::as_str))
        .bind(after)
        .bind(i64::from(limit.get()) + 1)
        .bind(ItemPhase::Pending.as_str())
        .fetch_all(executor.into_sqlx())
        .await
        .map_err(DbError::from)?;
    if rows.is_empty() {
        return Ok(None);
    }
    let rows: Vec<(NodeId, ItemRow)> = rows
        .into_iter()
        .filter_map(|row| row.node_id.map(|node_id| (node_id, row)))
        .collect();
    let (rows, next_after) = page(rows, limit, |(node_id, _)| *node_id);
    Ok(Some(ItemPage {
        items: rows
            .into_iter()
            .map(|(node_id, row)| row.decode(node_id))
            .collect::<Result<_, _>>()?,
        next_after,
    }))
}

/// The first `limit` of `rows`, fetched one past a page, and the key of the
/// last one returned when more follow.
fn page<T, K>(mut rows: Vec<T>, limit: NonZeroU32, key: impl Fn(&T) -> K) -> (Vec<T>, Option<K>) {
    let limit = usize::try_from(limit.get()).unwrap_or(usize::MAX);
    if rows.len() <= limit {
        return (rows, None);
    }
    rows.truncate(limit);
    let next_after = rows.last().map(key);
    (rows, next_after)
}

/// The phase an item stores. The schema leaves the value set to
/// [`ItemPhase`], so another value is an error rather than a guess.
pub(crate) fn item_phase(stored: &str) -> Result<ItemPhase, DbError> {
    ItemPhase::ALL
        .into_iter()
        .find(|phase| phase.as_str() == stored)
        .ok_or_else(|| {
            sqlx::Error::Decode(
                format!("unknown firewall rules rollout item phase {stored:?}").into(),
            )
            .into()
        })
}
