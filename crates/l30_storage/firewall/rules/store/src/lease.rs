//! Leasing a rollout's saved targets: permission for one controller to work
//! on one node for a while. A lease is not an assignment. Nothing here writes
//! an assignment, an issuance stamp, an observation or a wakeup;
//! [`issue_first_assignment`](crate::issue_first_assignment) writes the
//! assignment, issuance stamp and wakeup under the lease, and no observation.
//! Only a retried or waiting check reschedules `next_check_at`
//! ([`Requeue::Retry`], [`Requeue::Wait`]), and only [`fail_target`]
//! unschedules it.
//!
//! Claims and renewals run [`pplx_space_rollout_queue::claim`] and
//! [`pplx_space_rollout_queue::renew`] on these tables, in their lock order:
//! the rollout row, then the lease handoff lock, then item rows. A canary's
//! first claim takes back its lapsed unissued claims in the same transaction,
//! right after the rollout row. Requeues, failures and redrives are single
//! fenced updates of item rows, under the shared outcome contract
//! ([`pplx_space_rollout_queue::LEASE_EXPIRED`]).
//!
//! A lease isn't permission to assign: the assignment step must still recheck
//! the live token and the node's eligibility before it issues, holding the
//! item's lock from that check through its stamp; the claim's canary pin
//! relies on that.
//!
//! `active_limit` bounds the live leases, on the database clock, and the
//! targets holding a slot: a target holds one from its first lease until its
//! check passes, issued and not done, reachable or not, unless it's pending on
//! a removed node ([`crate::removed`]): one deregistered, or fenced for
//! termination by a v2 drain, which never returns as the same machine. A first assignment is leased only into a free slot, so no more
//! than `active_limit` targets on nodes that aren't removed are unproven,
//! except that a node that returns, registered again or let go with its row
//! kept,
//! gives its issued target its slot back even past the limit, and first
//! assignments then wait until enough prove; a due check uses its own. Only a
//! claim, under the header lock, takes a slot; rolling issuance shares that
//! lock, so no claim sees a lease lapse that a committing stamp found live.
//!
//! A claim spends an attempt. A lapse keeps it only for a check whose
//! handling started ([`start_handling`]): a target whose handling crashes the
//! controller every time still fails at `max_attempts`, while one a stopped
//! tick claimed but never reached gets its attempt back, as an unissued one
//! does. So repeated lapses of handled checks can redrive an issued canary to
//! failed, unless its node is removed, as [`fail_target`] can fail it. The pin
//! then holds the rollout in canary, and with no failure budget it never
//! pauses on its own.
//!
//! Rolling has no failure budget. The rolling driver's gate is a failure hold:
//! while [`rollout_has_failed`], it leases with [`lease_checks`], so no new
//! node is issued and issued ones are still checked. The hold changes no
//! phase; an operator decides what follows.

use std::collections::HashSet;
use std::sync::LazyLock;
use std::time::Duration;

use jiff::Timestamp;
use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_rollout_queue::{
    Candidates, ClaimStore, FailedItems, HeaderPhase, LEASE_EXPIRED, Pacing, RedriveReport,
    RenewStore,
};
use pplx_space_sql_locator::sql;
use sqlx::{Connection, PgConnection};
use time::OffsetDateTime;

use crate::removed::{NEW_CANARY_NODE, removed};
use crate::{ItemPhase, RolloutId, Scope, end_transaction, leased_item, rollout_phase};

/// Firewall rollouts don't pause on failures, and the shared claim refuses
/// once `failed >= failure_budget`, so the budget is one no count reaches.
/// Slots bound unproven nodes instead; see the module docs.
pub(crate) const NO_FAILURE_BUDGET: u64 = u64::MAX;

/// Key of the advisory lock that hands a node between rollouts. Frozen:
/// mixed versions must contend on the same key.
pub(crate) const HANDOFF_LOCK: &str = "firewall_rules_rollout_items/lease";

/// One saved target leased to the caller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LeasedTarget {
    pub rollout_id: RolloutId,
    pub node_id: NodeId,
    /// The token every later call on this lease is fenced by.
    pub lease_token: uuid::Uuid,
    /// Leases taken on this item so far, this one included.
    pub attempts: u64,
    pub work: Work,
}

/// What the lease is for, read from the item's issuance stamp.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Work {
    /// Nothing issued yet: the caller may issue the first assignment.
    FirstAssignment,
    /// An assignment was issued; check it, don't issue another. The stamp
    /// says what was issued, not that the node received or enforces it.
    Check {
        assignment_generation: u64,
        /// When it was issued, or the rollout last resumed while it was
        /// unproven: when its check started.
        issued_at: Timestamp,
    },
}

/// Lease `rollout_id`'s saved targets for `lease` (clamped by
/// [`clamp_lease`](crate::clamp_lease)) until `active_limit` of them hold
/// live leases, and first assignments only while fewer than `active_limit`
/// hold a slot (see the module docs), from the first `scan_limit` eligible
/// ones, due checks first, each group in node order. Commits before it
/// returns.
///
/// A target is eligible while its node is online (reachable, with a status
/// snapshot that isn't stale), not removed (deregistered or fenced), and, once
/// issued, while its check is due. A draining, drained or unfenced
/// terminating node can still return to service, so it's leased, except as a
/// new canary. In canary, once any target is issued,
/// only issued targets are leased: the first committed assignment chose the
/// canary.
pub async fn lease_targets(
    conn: &mut PgConnection,
    rollout_id: RolloutId,
    active_limit: u64,
    lease: Duration,
    scan_limit: u32,
) -> Result<Vec<LeasedTarget>, DbError> {
    lease_in(
        conn,
        rollout_id,
        active_limit,
        lease,
        scan_limit,
        Scope::Any,
    )
    .await
}

/// [`lease_targets`], leasing only due checks: never a first assignment. The
/// rolling driver leases with it while [`rollout_has_failed`].
pub async fn lease_checks(
    conn: &mut PgConnection,
    rollout_id: RolloutId,
    active_limit: u64,
    lease: Duration,
    scan_limit: u32,
) -> Result<Vec<LeasedTarget>, DbError> {
    lease_in(
        conn,
        rollout_id,
        active_limit,
        lease,
        scan_limit,
        Scope::Checks,
    )
    .await
}

async fn lease_in(
    conn: &mut PgConnection,
    rollout_id: RolloutId,
    active_limit: u64,
    lease: Duration,
    scan_limit: u32,
    scope: Scope,
) -> Result<Vec<LeasedTarget>, DbError> {
    // Its own transaction, never a savepoint: a caller's snapshot or locks
    // would break the shared claim's lock order.
    let mut tx = conn
        .begin_with(sql!("BEGIN ISOLATION LEVEL READ COMMITTED"))
        .await?;
    let mut claiming = Claiming {
        tx: &mut tx,
        rollout_id,
        active_limit,
        held: Vec::new(),
        scope,
    };
    let leased = pplx_space_rollout_queue::claim(&mut claiming, lease, scan_limit).await;
    end_transaction(tx, leased.map_err(DbError::from)).await
}

/// Whether any of `rollout_id`'s items failed. Read apart from the claim,
/// after the driver redrives its lapsed leases: failed is final, so the hold
/// only lags a failure that lands after the read, from another controller's
/// overlapping tick or from one of this claim's own checks, and at most that
/// claim's first assignments get past it.
pub async fn rollout_has_failed(
    executor: impl Executor<'_>,
    rollout_id: RolloutId,
) -> Result<bool, DbError> {
    Ok(sqlx::query_scalar::<_, bool>(sql!(
        "SELECT EXISTS (
             SELECT 1
             FROM firewall_rules_rollout_items
             WHERE rollout_id = $1
               AND phase = $2)"
    ))
    .bind(rollout_id)
    .bind(ItemPhase::Failed.as_str())
    .fetch_one(executor.into_sqlx())
    .await?)
}

/// Lease one first assignment of the database's unfinished rollout for
/// `lease` (clamped as for [`lease_targets`]), from the first `scan_limit`
/// eligible targets, while it's in canary and none of its saved targets is
/// issued. No check is leased. Commits before it returns.
///
/// First, in the same transaction once the header lock finds it in canary,
/// its unissued targets whose leases lapsed go back to pending, as
/// [`redrive_expired`] returns them: their claimants died before issuing. An
/// issued one may be a check's, so it's left alone.
pub async fn lease_first_canary(
    conn: &mut PgConnection,
    lease: Duration,
    scan_limit: u32,
) -> Result<Option<LeasedTarget>, DbError> {
    let Some((rollout_id, HeaderPhase::Canary)) = unfinished_rollout(&mut *conn).await? else {
        return Ok(None);
    };
    let mut tx = conn
        .begin_with(sql!("BEGIN ISOLATION LEVEL READ COMMITTED"))
        .await?;
    let mut claiming = Claiming {
        tx: &mut tx,
        rollout_id,
        active_limit: 1,
        held: Vec::new(),
        scope: Scope::FirstCanary,
    };
    let leased = pplx_space_rollout_queue::claim(&mut claiming, lease, scan_limit).await;
    // A canary leases one target at a time.
    Ok(end_transaction(tx, leased.map_err(DbError::from))
        .await?
        .pop())
}

/// The database's unfinished rollout and its phase, if there is one. Read
/// without a lock, so the phase may change at once; each verb rechecks it
/// under its own.
pub async fn unfinished_rollout(
    executor: impl Executor<'_>,
) -> Result<Option<(RolloutId, HeaderPhase)>, DbError> {
    let Some((id, phase)) = sqlx::query_as::<_, (RolloutId, String)>(sql!(
        "SELECT id, phase
         FROM firewall_rules_rollouts
         WHERE unfinished_slot IS NOT NULL"
    ))
    .fetch_optional(executor.into_sqlx())
    .await?
    else {
        return Ok(None);
    };
    // The schema ties the slot to these phases.
    let unfinished = [
        HeaderPhase::Canary,
        HeaderPhase::Rolling,
        HeaderPhase::Paused,
    ];
    let phase = unfinished
        .into_iter()
        .find(|&unfinished| rollout_phase(unfinished) == phase)
        .ok_or_else(|| {
            sqlx::Error::Decode(format!("firewall rules rollout {id} has phase {phase:?}").into())
        })?;
    Ok(Some((id, phase)))
}

struct Claiming<'c> {
    tx: &'c mut PgConnection,
    rollout_id: RolloutId,
    active_limit: u64,
    /// What `held_elsewhere` read, for `candidates` to skip.
    held: Vec<uuid::Uuid>,
    /// [`Scope::FirstCanary`] leases only a canary's first assignments,
    /// [`Scope::Checks`] only due checks.
    scope: Scope,
}

impl FailedItems for Claiming<'_> {
    type Error = sqlx::Error;

    /// Never compared: there's no failure budget ([`NO_FAILURE_BUDGET`]).
    async fn failed(&mut self) -> Result<u64, sqlx::Error> {
        Ok(0)
    }
}

impl ClaimStore for Claiming<'_> {
    /// Whether the rollout is in canary.
    type Header = bool;
    type Subject = NodeId;
    type Placement = ();
    type Claimed = LeasedTarget;

    async fn lock_leasable(&mut self) -> Result<Option<(bool, Pacing)>, sqlx::Error> {
        let canary = sqlx::query_scalar::<_, bool>(sql!(
            "SELECT phase = $2
             FROM firewall_rules_rollouts
             WHERE id = $1
               AND phase IN ($2, $3)
             FOR UPDATE"
        ))
        .bind(self.rollout_id)
        .bind(rollout_phase(HeaderPhase::Canary))
        .bind(rollout_phase(HeaderPhase::Rolling))
        .fetch_optional(&mut *self.tx)
        .await?;
        // A canary's first claim found its rollout without a lock: this is
        // its only canary check.
        let canary = canary.filter(|&canary| match self.scope {
            Scope::Any | Scope::Checks => true,
            Scope::FirstCanary => canary,
        });
        if canary == Some(true) && self.scope == Scope::FirstCanary {
            redrive(&mut *self.tx, self.rollout_id, u64::MAX, Scope::FirstCanary).await?;
        }
        Ok(canary.map(|canary| {
            (
                canary,
                Pacing {
                    canary,
                    per_header: self.active_limit,
                    failure_budget: NO_FAILURE_BUDGET,
                },
            )
        }))
    }

    /// Counts every `in_flight` row, lapsed included, unlike `candidates`'
    /// live count. That's intended: the canary limit is 1, a first claim
    /// redrives its lapsed unissued rows before this runs, and a lapsed issued
    /// row leaves no first assignment to lease. Counting it only withholds a
    /// claim until its redrive.
    async fn canary_progress(&mut self) -> Result<(bool, u64), sqlx::Error> {
        let (done, in_flight) = sqlx::query_as::<_, (bool, i64)>(sql!(
            "SELECT coalesce(bool_or(phase = $2), false), count(*) FILTER (WHERE phase = $3)
             FROM firewall_rules_rollout_items
             WHERE rollout_id = $1
               AND phase IN ($2, $3)"
        ))
        .bind(self.rollout_id)
        .bind(ItemPhase::Done.as_str())
        .bind(ItemPhase::InFlight.as_str())
        .fetch_one(&mut *self.tx)
        .await?;
        Ok((done, u64::try_from(in_flight).unwrap_or(0)))
    }

    async fn lock_handoff(&mut self, _canary: &bool) -> Result<(), sqlx::Error> {
        sqlx::query(sql!(
            "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"
        ))
        .bind(HANDOFF_LOCK)
        .execute(&mut *self.tx)
        .await?;
        Ok(())
    }

    async fn held_elsewhere(&mut self, _canary: &bool) -> Result<HashSet<NodeId>, sqlx::Error> {
        // Any phase: a finished rollout's lease holds its node until it ends,
        // since its controller may still be on it. Rollouts first, so each
        // one's in-flight items come from the item index: one probe per
        // rollout, growing with history, about 0.1 ms at 21 rollouts.
        self.held = sqlx::query_scalar::<_, uuid::Uuid>(sql!(
            "SELECT i.node_id
             FROM firewall_rules_rollouts r
             JOIN firewall_rules_rollout_items i ON i.rollout_id = r.id AND i.phase = $2
             WHERE r.id <> $1
               AND i.lease_expires_at > clock_timestamp()"
        ))
        .bind(self.rollout_id)
        .bind(ItemPhase::InFlight.as_str())
        .fetch_all(&mut *self.tx)
        .await?;
        Ok(self.held.iter().copied().map(NodeId::from_uuid).collect())
    }

    /// Where eligibility is decided; `claim` mirrors the online, removal and
    /// due filters. Membership is the saved items; the node inventory only says
    /// whether a saved node may be leased now.
    ///
    /// A removed node is never leased, and one with any drain phase isn't
    /// chosen as a new canary: it would pin the rollout to a node on its way
    /// out.
    ///
    /// Online is the node's status snapshot: reachable, and not past the
    /// `stale_after` its writer derives from node-ctl's poll interval. A
    /// deregistered node has no snapshot (it cascades with the `nodes` row).
    /// Provisional: no firewall online signal is agreed yet, so this mirrors
    /// sandbox-residency's `node_heartbeat_fresh`, on the lease's clock.
    async fn candidates(
        &mut self,
        &canary: &bool,
        scan_limit: u32,
    ) -> Result<Candidates<NodeId, ()>, sqlx::Error> {
        // One statement, so the live leases, the slots and the pending items
        // come from one snapshot, and both counts from one clock reading; a
        // lapsed lease stays in flight until redriven, but isn't counted. Due
        // checks are scanned first; `OFFSET 0` keeps the planner from walking
        // every snapshot in node order for them. The canary pin looks at every
        // item before any filter: an issued canary that's offline or not due
        // still holds it. It counts: as an EXISTS, the planner scans every
        // rollout's items. `held` is excluded before the limits, so it can't
        // fill the scan; under the exclusive handoff lock it can only shrink.
        // A bound flag gates off the array a scope doesn't use, checked once
        // before its scan.
        static STATEMENT: LazyLock<String> = LazyLock::new(|| {
            let removed = removed("i.node_id");
            sql!(format!(
                "WITH clock AS (SELECT clock_timestamp() AS reading)
                 SELECT
                     (SELECT count(*)
                      FROM firewall_rules_rollout_items i
                      WHERE i.rollout_id = $1
                        AND i.phase = $2
                        AND i.lease_expires_at > clock.reading),
                     (SELECT count(*)
                      FROM firewall_rules_rollout_items i
                      WHERE i.rollout_id = $1
                        AND ((i.issued_at IS NOT NULL
                              AND i.phase <> $9
                              AND (i.phase <> $3 OR NOT {removed}))
                             OR (i.phase = $2 AND i.lease_expires_at > clock.reading))),
                     ARRAY(SELECT node_id
                           FROM (SELECT i.node_id
                                 FROM firewall_rules_rollout_items i
                                 JOIN node_status_snapshots nss ON nss.node_id = i.node_id
                                 JOIN nodes n ON n.id = i.node_id
                                 WHERE $7
                                   AND i.rollout_id = $1
                                   AND i.phase = $3
                                   AND i.issued_at IS NOT NULL
                                   AND i.next_check_at <= clock_timestamp()
                                   AND nss.reachable
                                   AND nss.stale_after > clock_timestamp()
                                   AND NOT {removed}
                                   AND i.node_id <> ALL ($6)
                                 OFFSET 0) due
                           ORDER BY node_id
                           LIMIT $5),
                     ARRAY(SELECT i.node_id
                           FROM firewall_rules_rollout_items i
                           JOIN node_status_snapshots nss ON nss.node_id = i.node_id
                           JOIN nodes n ON n.id = i.node_id
                           WHERE $8
                             AND i.rollout_id = $1
                             AND i.phase = $3
                             AND i.issued_at IS NULL
                             AND (NOT $4
                                  OR (SELECT count(*)
                                      FROM firewall_rules_rollout_items issued
                                      WHERE issued.rollout_id = $1
                                        AND issued.issued_at IS NOT NULL) = 0)
                             AND nss.reachable
                             AND nss.stale_after > clock_timestamp()
                             AND NOT {removed}
                             AND (NOT $4 OR {NEW_CANARY_NODE})
                             AND i.node_id <> ALL ($6)
                           ORDER BY i.node_id
                           LIMIT $5)
                 FROM clock"
            ))
        });
        let (in_flight, slots, due, first) =
            sqlx::query_as::<_, (i64, i64, Vec<uuid::Uuid>, Vec<uuid::Uuid>)>(STATEMENT.as_str())
                .bind(self.rollout_id)
                .bind(ItemPhase::InFlight.as_str())
                .bind(ItemPhase::Pending.as_str())
                .bind(canary)
                .bind(i64::from(scan_limit))
                .bind(&self.held)
                // In canary a due check means one is issued, so there are no
                // first assignments for it to crowd out.
                .bind(self.scope != Scope::FirstCanary)
                .bind(self.scope != Scope::Checks)
                .bind(ItemPhase::Done.as_str())
                .fetch_one(&mut *self.tx)
                .await?;
        // Checks aren't capped by it: each one's item holds its slot already.
        let free = self
            .active_limit
            .saturating_sub(u64::try_from(slots).unwrap_or(0));
        Ok(Candidates {
            in_flight: u64::try_from(in_flight).unwrap_or(0),
            pending: due
                .into_iter()
                .chain(
                    first
                        .into_iter()
                        .take(usize::try_from(free).unwrap_or(usize::MAX)),
                )
                .take(scan_limit as usize)
                .map(|node| (NodeId::from_uuid(node), ()))
                .collect(),
        })
    }

    async fn claim(
        &mut self,
        &canary: &bool,
        node_id: NodeId,
        _placement: &(),
        lease_token: uuid::Uuid,
        lease: Duration,
    ) -> Result<Option<LeasedTarget>, sqlx::Error> {
        // The online, removal, new-canary and due filters of `candidates`
        // again, since any can change after the scan; a miss spends no
        // attempt. Issuance still refuses a node removed, or a new canary
        // whose node entered a drain phase, after this commits. The canary pin
        // needs no recheck: under the header lock nothing of this rollout is
        // in flight to issue. The item is locked first, as renewal does: an
        // update that waited on its row would recheck on its old snapshot.
        sqlx::query(sql!(
            "SELECT 1
             FROM firewall_rules_rollout_items
             WHERE rollout_id = $1
               AND node_id = $2
               AND phase = $3
             FOR UPDATE"
        ))
        .bind(self.rollout_id)
        .bind(node_id)
        .bind(ItemPhase::Pending.as_str())
        .fetch_optional(&mut *self.tx)
        .await?;
        static STATEMENT: LazyLock<String> = LazyLock::new(|| {
            let removed = removed("$2");
            sql!(format!(
                "UPDATE firewall_rules_rollout_items
             SET phase = $3,
                 lease_token = $4,
                 lease_expires_at = clock_timestamp() + make_interval(secs => $5),
                 attempts = attempts + 1
             WHERE rollout_id = $1
               AND node_id = $2
               AND phase = $6
               AND (issued_at IS NULL
                    OR (next_check_at IS NOT NULL
                        AND next_check_at <= clock_timestamp()))
               AND EXISTS (
                   SELECT 1
                   FROM node_status_snapshots nss
                   JOIN nodes n ON n.id = nss.node_id
                   WHERE nss.node_id = $2
                     AND nss.reachable
                     AND nss.stale_after > clock_timestamp()
                     AND NOT {removed}
                     AND (NOT $7 OR issued_at IS NOT NULL OR {NEW_CANARY_NODE}))
             RETURNING attempts, issued_assignment_generation, issued_at"
            ))
        });
        let claimed =
            sqlx::query_as::<_, (i64, Option<i64>, Option<OffsetDateTime>)>(STATEMENT.as_str())
                .bind(self.rollout_id)
                .bind(node_id)
                .bind(ItemPhase::InFlight.as_str())
                .bind(lease_token)
                .bind(lease.as_secs_f64())
                .bind(ItemPhase::Pending.as_str())
                .bind(canary)
                .fetch_optional(&mut *self.tx)
                .await?;
        let Some((attempts, generation, issued_at)) = claimed else {
            return Ok(None);
        };
        let rollout_id = self.rollout_id;
        Ok(Some(LeasedTarget {
            rollout_id,
            node_id,
            lease_token,
            attempts: u64::try_from(attempts)
                .map_err(|_| invalid_item(rollout_id, node_id, "negative attempts"))?,
            work: stamped_work(rollout_id, node_id, generation, issued_at)?,
        }))
    }
}

/// The schema keeps an item's counts non-negative and its stamp's pair
/// together; a violation, or a time jiff can't hold, is a decode error rather
/// than a guess.
fn invalid_item(rollout_id: RolloutId, node_id: NodeId, what: &str) -> sqlx::Error {
    sqlx::Error::Decode(
        format!("firewall rules rollout item {rollout_id}/{node_id} has {what}").into(),
    )
}

/// An item's time, from SQLx's `time` into jiff; `what` describes it in the error.
pub(crate) fn item_timestamp(
    rollout_id: RolloutId,
    node_id: NodeId,
    what: &str,
    value: OffsetDateTime,
) -> Result<Timestamp, sqlx::Error> {
    Timestamp::from_nanosecond(value.unix_timestamp_nanos())
        .map_err(|_| invalid_item(rollout_id, node_id, what))
}

/// The work an item's issuance stamp leaves.
pub(crate) fn stamped_work(
    rollout_id: RolloutId,
    node_id: NodeId,
    generation: Option<i64>,
    issued_at: Option<OffsetDateTime>,
) -> Result<Work, sqlx::Error> {
    match (generation, issued_at) {
        (None, None) => Ok(Work::FirstAssignment),
        (Some(generation), Some(issued_at)) => Ok(Work::Check {
            assignment_generation: u64::try_from(generation)
                .map_err(|_| invalid_item(rollout_id, node_id, "a negative generation"))?,
            issued_at: item_timestamp(
                rollout_id,
                node_id,
                "an out-of-range issuance time",
                issued_at,
            )?,
        }),
        _ => Err(invalid_item(rollout_id, node_id, "half an issuance stamp")),
    }
}

/// Extend `target`'s lease to `lease` from now (clamped as for
/// [`lease_targets`]). `false` when the lease is no longer the caller's: it
/// lapsed on the database clock, even while this call waited for a lock; it
/// was requeued or redriven; or its rollout finished.
pub async fn renew_lease(
    conn: &mut PgConnection,
    target: &LeasedTarget,
    lease: Duration,
) -> Result<bool, DbError> {
    let mut tx = conn
        .begin_with(sql!("BEGIN ISOLATION LEVEL READ COMMITTED"))
        .await?;
    let mut renewing = Renewing {
        tx: &mut tx,
        target,
    };
    let renewed = pplx_space_rollout_queue::renew(&mut renewing, lease).await;
    end_transaction(tx, renewed.map_err(DbError::from)).await
}

struct Renewing<'c, 't> {
    tx: &'c mut PgConnection,
    target: &'t LeasedTarget,
}

impl RenewStore for Renewing<'_, '_> {
    type Error = sqlx::Error;

    async fn lock_unfinished(&mut self) -> Result<bool, sqlx::Error> {
        let unfinished = sqlx::query_scalar::<_, i32>(sql!(
            "SELECT 1
             FROM firewall_rules_rollouts
             WHERE id = $1
               AND finished_at IS NULL
             FOR SHARE"
        ))
        .bind(self.target.rollout_id)
        .fetch_optional(&mut *self.tx)
        .await?;
        Ok(unfinished.is_some())
    }

    async fn lock_handoff(&mut self) -> Result<(), sqlx::Error> {
        leased_item::share_handoff(self.tx).await
    }

    async fn lock_item(&mut self) -> Result<(), sqlx::Error> {
        leased_item::lock_item(self.tx, self.target.rollout_id, self.target.node_id).await
    }

    async fn extend(&mut self, lease: Duration) -> Result<bool, sqlx::Error> {
        let renewed = sqlx::query(sql!(
            "UPDATE firewall_rules_rollout_items
             SET lease_expires_at = clock_timestamp() + make_interval(secs => $4)
             WHERE rollout_id = $1
               AND node_id = $2
               AND phase = $5
               AND lease_token = $3
               AND lease_expires_at > clock_timestamp()"
        ))
        .bind(self.target.rollout_id)
        .bind(self.target.node_id)
        .bind(self.target.lease_token)
        .bind(lease.as_secs_f64())
        .bind(ItemPhase::InFlight.as_str())
        .execute(&mut *self.tx)
        .await?
        .rows_affected();
        Ok(renewed == 1)
    }
}

/// Record that the caller is starting to handle `target`, so a lapse of this
/// lease is charged ([`redrive_expired`]). The committed stamp is the
/// boundary: it commits before this returns, so it lands before the handling
/// it marks begins, and a lapse after it is charged even if the caller
/// stopped before its handling ran, which no mark made ahead of the handling
/// can avoid. `conn` must not be in a transaction. Fenced by the live lease,
/// judged on the database clock once the item's lock is held: `false` when
/// the token no longer holds the item or its lease has lapsed, and then
/// nothing changes. That alone doesn't make a lapse uncharged: an earlier
/// stamp under the same token, one that committed or whose outcome the
/// caller never learned, still charges it; only an unstamped lapse gets its
/// attempt back. It locks only the item row and writes only its stamp, which
/// bumps the item's `updated_at` through its trigger, and which a later lease
/// of the item leaves stale without clearing it.
pub async fn start_handling(
    conn: &mut PgConnection,
    target: &LeasedTarget,
) -> Result<bool, DbError> {
    let mut tx = conn
        .begin_with(sql!("BEGIN ISOLATION LEVEL READ COMMITTED"))
        .await?;
    let started = stamp(&mut tx, target).await;
    end_transaction(tx, started.map_err(DbError::from)).await
}

async fn stamp(tx: &mut PgConnection, target: &LeasedTarget) -> Result<bool, sqlx::Error> {
    // Locked before the lease is judged, as renewal does: an update that
    // waited on a row another transaction only locked, as a `FOR SHARE`
    // reader does, isn't rechecked, so it would stamp on a clock read before
    // the wait. A redrive that commits first leaves no lease to stamp; one
    // that waits on this row finds the stamp and charges the lease.
    leased_item::lock_item(tx, target.rollout_id, target.node_id).await?;
    let started = sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items
         SET handling_token = lease_token
         WHERE rollout_id = $1
           AND node_id = $2
           AND phase = $4
           AND lease_token = $3
           AND lease_expires_at > clock_timestamp()"
    ))
    .bind(target.rollout_id)
    .bind(target.node_id)
    .bind(target.lease_token)
    .bind(ItemPhase::InFlight.as_str())
    .execute(&mut *tx)
    .await?
    .rows_affected();
    Ok(started == 1)
}

/// How a lease ends without finishing its target. `error` becomes the item's
/// `last_error`, `None` clearing it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Requeue {
    /// Not attempted: the lease's attempt is given back.
    Release { error: Option<String> },
    /// Attempted and to be tried again: the attempt counts. A check is next
    /// due `next_check_in` from now on the database clock. A first assignment
    /// has no schedule, so its `next_check_at` stays as it is and the
    /// controller paces its retries.
    Retry {
        next_check_in: Duration,
        error: Option<String>,
    },
    /// Not attempted yet: a check that waits on its node. The attempt is
    /// given back, the error cleared, and the check next due as for `Retry`.
    Wait { next_check_in: Duration },
}

/// End `target`'s lease and return the item to pending. `false` when the
/// token no longer holds the item, in which case nothing changes. A lapsed
/// lease that hasn't been redriven still requeues: nobody else holds the
/// item. Bookkeeping only; it permits no assignment. Issuance is left as it
/// is.
pub async fn requeue(
    executor: impl Executor<'_>,
    target: &LeasedTarget,
    requeue: &Requeue,
) -> Result<bool, DbError> {
    requeue_item(executor, target, requeue, false).await
}

/// [`requeue`], also refusing a lease lapsed at the update's clock reading
/// when `live_only`.
pub(crate) async fn requeue_item(
    executor: impl Executor<'_>,
    target: &LeasedTarget,
    requeue: &Requeue,
    live_only: bool,
) -> Result<bool, DbError> {
    let (refund, next_check_in, error): (i64, _, _) = match requeue {
        Requeue::Release { error } => (1, None, error.as_deref()),
        Requeue::Retry {
            next_check_in,
            error,
        } => (0, Some(next_check_in.as_secs_f64()), error.as_deref()),
        Requeue::Wait { next_check_in } => (1, Some(next_check_in.as_secs_f64()), None),
    };
    let error = error.and_then(stored_error);
    let requeued = sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items
         SET phase = $4,
             attempts = GREATEST(attempts - $6, 0),
             last_error = $8,
             next_check_at = CASE
                 WHEN $7::float8 IS NULL OR issued_at IS NULL THEN next_check_at
                 ELSE clock_timestamp() + make_interval(secs => $7)
             END,
             lease_token = NULL,
             lease_expires_at = NULL
         WHERE rollout_id = $1
           AND node_id = $2
           AND phase = $5
           AND lease_token = $3
           AND (NOT $9::bool OR lease_expires_at > clock_timestamp())"
    ))
    .bind(target.rollout_id)
    .bind(target.node_id)
    .bind(target.lease_token)
    .bind(ItemPhase::Pending.as_str())
    .bind(ItemPhase::InFlight.as_str())
    .bind(refund)
    .bind(next_check_in)
    .bind(error)
    .bind(live_only)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(requeued == 1)
}

/// `error` as the schema's check allows it: no NULs, which Postgres text can't
/// hold, at most 4096 characters, and never empty.
pub(crate) fn stored_error(error: &str) -> Option<String> {
    let error: String = error.chars().filter(|c| *c != '\0').take(4096).collect();
    (!error.is_empty()).then_some(error)
}

/// End `target`'s live lease by failing its item, unscheduling its check and
/// keeping its attempts and issuance; `error` becomes its `last_error`. Any
/// lease, of any rollout, finished or not, as for [`requeue`]. `false` when
/// the token no longer holds the item or its lease lapsed on the database
/// clock, in which case nothing changes: a lapsed lease is left to
/// [`redrive_expired`]. It locks only the item row.
pub async fn fail_target(
    executor: impl Executor<'_>,
    target: &LeasedTarget,
    error: &str,
) -> Result<bool, DbError> {
    // One statement, as a requeue: a writer that changes the row while this
    // waits for it makes Postgres recheck the fence, and one that only locks
    // it hands the item to nobody, so a clock read before the wait is enough
    // to end the lease.
    let failed = sqlx::query(sql!(
        "UPDATE firewall_rules_rollout_items
         SET phase = $4,
             last_error = $6,
             next_check_at = NULL,
             lease_token = NULL,
             lease_expires_at = NULL
         WHERE rollout_id = $1
           AND node_id = $2
           AND phase = $5
           AND lease_token = $3
           AND lease_expires_at > clock_timestamp()"
    ))
    .bind(target.rollout_id)
    .bind(target.node_id)
    .bind(target.lease_token)
    .bind(ItemPhase::Failed.as_str())
    .bind(ItemPhase::InFlight.as_str())
    .bind(stored_error(error))
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(failed == 1)
}

/// Return `rollout_id`'s items whose leases lapsed on the database clock to
/// pending, or fail issued ones leased `max_attempts` times whose lapsed
/// lease started handling ([`start_handling`]), unless their node is
/// removed: failed, it would hold completion for a node that will never
/// answer, while pending on a removed node it's skipped. One whose node
/// returns is leased again with its attempts spent. A lapsed lease whose
/// handling started keeps its attempt: its claimant may have crashed on it.
/// Any other gets its attempt back, as a release does: an unissued one, or an
/// issued one whose stamp is missing or from an earlier lease, as when a tick
/// stops before it reaches every target it claimed, or a controller that
/// doesn't stamp held it. Their old tokens no longer hold them. Issuance and
/// scheduling are left as they are.
pub async fn redrive_expired(
    executor: impl Executor<'_>,
    rollout_id: RolloutId,
    max_attempts: u64,
) -> Result<RedriveReport, DbError> {
    Ok(redrive(executor.into_sqlx(), rollout_id, max_attempts, Scope::Any).await?)
}

/// [`redrive_expired`]; [`Scope::FirstCanary`] redrives only unissued items.
async fn redrive(
    executor: impl sqlx::PgExecutor<'_>,
    rollout_id: RolloutId,
    max_attempts: u64,
    scope: Scope,
) -> Result<RedriveReport, sqlx::Error> {
    static STATEMENT: LazyLock<String> = LazyLock::new(|| {
        let removed = removed("firewall_rules_rollout_items.node_id");
        sql!(format!(
            "UPDATE firewall_rules_rollout_items
         SET phase = CASE
                 WHEN issued_at IS NOT NULL
                      AND handling_token = lease_token
                      AND attempts >= $2
                      AND NOT {removed}
                     THEN $3
                 ELSE $4
             END,
             attempts = CASE
                 WHEN issued_at IS NOT NULL
                      AND handling_token = lease_token
                     THEN attempts
                 ELSE GREATEST(attempts - 1, 0)
             END,
             last_error = $5,
             lease_token = NULL,
             lease_expires_at = NULL
         WHERE rollout_id = $1
           AND phase = $6
           AND lease_expires_at <= clock_timestamp()
           AND (NOT $7 OR issued_at IS NULL)
         RETURNING phase"
        ))
    });
    let phases = sqlx::query_scalar::<_, String>(STATEMENT.as_str())
        .bind(rollout_id)
        .bind(i64::try_from(max_attempts).unwrap_or(i64::MAX))
        .bind(ItemPhase::Failed.as_str())
        .bind(ItemPhase::Pending.as_str())
        .bind(LEASE_EXPIRED)
        .bind(ItemPhase::InFlight.as_str())
        .bind(scope == Scope::FirstCanary)
        .fetch_all(executor)
        .await?;
    let failed = phases
        .iter()
        .filter(|phase| phase.as_str() == ItemPhase::Failed.as_str())
        .count() as u64;
    Ok(RedriveReport {
        requeued: phases.len() as u64 - failed,
        failed,
    })
}
