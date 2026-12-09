//! Completing a rollout: the one step that adopts a revision. In one
//! transaction it confirms that every saved target is done, or pending on a
//! removed node, makes the rollout's revision the enrollment default, and
//! finishes the rollout, releasing the slot. Nothing else writes the default.
//!
//! A removed node ([`crate::removed`]) is deregistered (its `nodes` row
//! deleted) or fenced for termination by a v2 drain: it never returns as the
//! same machine, and an issued target on it may never answer. Any other node
//! can return to service, so its target holds completion until it proves,
//! unless the caller passes an offline cutoff and the target was never issued
//! and its node has been offline past it ([`crate::offline`]), within that
//! module's budget and outage floor: completion skips that one too.
//!
//! Done is final ([`check_target`](crate::check_target)), so completion trusts
//! it and leaves the targets alone. Any other target holds completion while
//! its node isn't removed, and an in-flight or failed one even once it is; a
//! node that registers again, or whose drain lets it go with its row kept,
//! holds it again. The
//! targets it skipped stay pending, issued or not, with
//! [`SKIPPED_UNREGISTERED`], [`SKIPPED_REMOVED`] or [`SKIPPED_OFFLINE`] as
//! their `last_error`. Removal and being offline are judged at
//! [`targets_done`]'s read, without locking `nodes` or the status snapshots:
//! a registration that clears a fence after it (a new instance under the same
//! ID), or a status published after it, doesn't undo the skip. That node is
//! moved and woken as any skipped one is, and proves nothing, as a worker
//! registered after the start doesn't.
//! Every live worker on the previous default, or with none, it moves to the
//! new one, one generation up, and wakes, as an abort does; none is asked to
//! prove it. A skipped target on a live worker it moves from any other
//! revision, and wakes even if it's already on the new one: a fenced node
//! keeps its row, which a new instance registering under it inherits, and its
//! node-ctl fetches only at start and on a wake, and an issued one's delivery
//! may never have been asked. Any other worker already
//! on the new revision, as when a rollback re-rolls the default, it leaves
//! alone. It leaves the rows of nodes that aren't live workers, which
//! pile up as nodes are replaced, so its cost follows the live fleet: one
//! whose registration was deleted keeps the previous default until a Fetch
//! after it returns finds it stale and
//! [`assign_default`](crate::assign_default) moves it.
//!
//! Locks in start's order: the control row, then the rollout row, then it
//! reads the items, running [`pplx_space_rollout_queue::complete_if_drained`]
//! on these tables. Then every other live worker's assignment row (the upsert
//! locks those it skips too), then the woken ones' `nodes` rows (key share)
//! and their wakeups.

use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_node_registration_store::live_workers;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_rollout_queue::{Drain, FailedItems, HeaderPhase, Leasing, PhaseStore};
use pplx_space_sql_locator::sql;
use sqlx::{Connection, PgConnection};

use crate::lease::NO_FAILURE_BUDGET;
use crate::offline::{CLOCK, CLOCK_CTE, offline_past_cutoff, offline_skip_allowed};
use crate::operator::wake_moved;
use crate::removed::removed;
use crate::start::lock_control;
use crate::{
    AdoptedRevision, ItemPhase, MoveWakeup, RevisionId, RolloutId, StoredStateError, roll_back,
    rollout_phase,
};

/// The `last_error` of a pending target completion skipped because its node
/// wasn't registered.
pub(crate) const SKIPPED_UNREGISTERED: &str =
    "skipped: the node wasn't registered when the rollout completed";

/// The `last_error` of a pending target completion skipped because a v2
/// drain had fenced its node's instance for termination when completion read
/// its targets.
pub(crate) const SKIPPED_REMOVED: &str =
    "skipped: the node's instance was fenced for termination when completion read the targets";

/// The `last_error` of a pending target completion skipped because it was
/// never issued and its node had been offline past the cutoff when completion
/// read the targets.
pub(crate) const SKIPPED_OFFLINE: &str =
    "skipped: the node had been offline past the cutoff when completion read the targets";

/// What [`complete_rollout`] did.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Completion {
    /// This call finished the rollout and adopted `revision` in place of
    /// `previous`, and committed.
    Completed {
        revision: RevisionId,
        previous: AdoptedRevision,
        /// Targets it skipped because their nodes were offline past the
        /// cutoff.
        skipped_offline: u64,
    },
    /// Nothing changed.
    NotComplete,
}

/// Complete `rollout_id` and adopt its revision, if it's rolling and it has
/// a done target and every other one is done or pending on a removed node,
/// or, with `offline_skip_after`, unissued on one offline past it
/// ([`crate::offline`]), waking the workers it moves through `wakeup`. A
/// canary waits for its promotion, and a failed target holds the rollout
/// open: there's no failure budget. Commits before it returns; otherwise
/// nothing is written.
pub async fn complete_rollout(
    conn: &mut PgConnection,
    rollout_id: RolloutId,
    offline_skip_after: Option<Duration>,
    wakeup: &mut impl MoveWakeup,
) -> Result<Completion, StoredStateError> {
    // Its own transaction, never a savepoint: a caller's locks would break the
    // lock order, and its snapshot the read after the header lock.
    let mut tx = conn
        .begin_with(sql!("BEGIN ISOLATION LEVEL READ COMMITTED"))
        .await
        .map_err(DbError::from)?;
    match complete(&mut tx, rollout_id, cutoff_secs(offline_skip_after), wakeup).await {
        Ok(completed @ Completion::Completed { .. }) => {
            tx.commit().await.map_err(DbError::from)?;
            Ok(completed)
        }
        ended => {
            roll_back(tx).await;
            ended
        }
    }
}

/// Whether `rollout_id` may complete by [`complete_rollout`]'s rule. Read
/// without a lock, so a caller can skip the control lock while completion can't
/// happen; only [`complete_rollout`] decides.
pub async fn all_targets_done(
    executor: impl Executor<'_>,
    rollout_id: RolloutId,
    offline_skip_after: Option<Duration>,
) -> Result<bool, DbError> {
    Ok(targets_done(executor, rollout_id, cutoff_secs(offline_skip_after)).await?)
}

/// The cutoff in whole seconds, as the SQL binds it: NULL when off. Capped
/// far below what the database's interval arithmetic overflows on.
fn cutoff_secs(offline_skip_after: Option<Duration>) -> Option<i64> {
    offline_skip_after.map(|after| i64::from(u32::try_from(after.as_secs()).unwrap_or(u32::MAX)))
}

/// SQL predicate over a pending item aliased `i` of rollout `rollout`
/// (`pending` naming that phase): completion skips it. Its node is removed,
/// or it's offline past the cutoff `cutoff_secs` with the guards holding, at
/// the statement's [`CLOCK`].
fn skipped(rollout: &str, pending: &str, cutoff_secs: &str) -> String {
    let removed = removed("i.node_id");
    let offline = offline_past_cutoff("i", cutoff_secs, CLOCK);
    let allowed = offline_skip_allowed(rollout, pending, cutoff_secs, CLOCK);
    format!("({removed} OR ({offline} AND {allowed}))")
}

/// A done target, and every other one pending and [`skipped`].
async fn targets_done(
    executor: impl Executor<'_>,
    rollout_id: RolloutId,
    cutoff_secs: Option<i64>,
) -> Result<bool, sqlx::Error> {
    static STATEMENT: LazyLock<String> = LazyLock::new(|| {
        let skipped = skipped("$1", "$3", "$4");
        sql!(format!(
            "WITH {CLOCK_CTE}
             SELECT EXISTS (
                        SELECT 1
                        FROM firewall_rules_rollout_items
                        WHERE rollout_id = $1
                          AND phase = $2)
                    AND NOT EXISTS (
                        SELECT 1
                        FROM firewall_rules_rollout_items i
                        WHERE i.rollout_id = $1
                          AND i.phase <> $2
                          AND (i.phase <> $3 OR NOT {skipped}))"
        ))
    });
    sqlx::query_scalar::<_, bool>(STATEMENT.as_str())
        .bind(rollout_id)
        .bind(ItemPhase::Done.as_str())
        .bind(ItemPhase::Pending.as_str())
        .bind(cutoff_secs)
        .fetch_one(executor.into_sqlx())
        .await
}

async fn complete(
    tx: &mut PgConnection,
    rollout_id: RolloutId,
    cutoff_secs: Option<i64>,
    wakeup: &mut impl MoveWakeup,
) -> Result<Completion, StoredStateError> {
    let previous = lock_control(&mut *tx)
        .await
        .map_err(DbError::from)?
        .ok_or(StoredStateError::MissingControlRow)?;
    let mut completing = Completing {
        tx: &mut *tx,
        rollout_id,
        cutoff_secs,
        adopted: None,
        skipped_offline: 0,
    };
    let completed = pplx_space_rollout_queue::complete_if_drained(&mut completing)
        .await
        .map_err(DbError::from)?;
    // Set exactly when `write_completed` returns true.
    let Some(revision) = completing.adopted.filter(|_| completed) else {
        return Ok(Completion::NotComplete);
    };
    let skipped_offline = completing.skipped_offline;
    let moved = move_others(&mut *tx, rollout_id, revision, previous).await?;
    wake_moved(&mut *tx, &moved, wakeup).await?;
    Ok(Completion::Completed {
        revision,
        previous: previous.into(),
        skipped_offline,
    })
}

/// Save each live worker that isn't one of `rollout_id`'s done targets on
/// `revision`, one generation up, if it has no assignment or is on a
/// `previous` that isn't `revision`, or, for a skipped target, on any other
/// revision, returning those to wake: the ones it moved and every skipped
/// target. Under the control and rollout locks no other writer changes these
/// rows. Only live workers: those are the ones to wake, and a returning one's
/// Fetch moves the rest.
///
/// The pending targets are the skipped ones. Each is woken even when its row
/// is already on `revision`: an issued one's delivery may never have been
/// asked, since issuance leaves a held trigger as it is and relies on a check
/// to ask once it clears, and no check follows completion. One on another
/// revision, as an aborted first push leaves its issued nodes, is moved, so
/// a new instance registering under its row doesn't start on that one. The
/// skipped set is [`targets_done`]'s, fixed under the header lock, not
/// judged again here: a fenced row let go or registered again since is still
/// one completion skipped, so it's still moved and woken.
async fn move_others(
    tx: &mut PgConnection,
    rollout_id: RolloutId,
    revision: RevisionId,
    previous: Option<RevisionId>,
) -> Result<Vec<NodeId>, DbError> {
    // Every live Kubernetes worker, read under the control lock. Moved workers
    // skip a start's qualification; every live worker qualifies today.
    let workers = live_workers(&mut *tx).await?;
    // With no previous default only skipped targets' rows are updated: an
    // assignment always names a revision. A row it skips isn't returned, so
    // isn't woken unless it's a skipped target's.
    Ok(sqlx::query_scalar::<_, NodeId>(sql!(
        "WITH skipped AS (
             SELECT i.node_id
             FROM firewall_rules_rollout_items i
             WHERE i.rollout_id = $1
               AND i.phase = $5
               AND i.node_id = ANY($4::uuid[])
         ),
         moved AS (
             INSERT INTO firewall_rules_node_assignments
                 (node_id, assignment_generation, revision_id)
             SELECT node, 1, $2
             FROM unnest($4::uuid[]) AS node
             WHERE NOT EXISTS (
                 SELECT 1
                 FROM firewall_rules_rollout_items i
                 WHERE i.rollout_id = $1
                   AND i.node_id = node
                   AND i.phase <> $5)
             ORDER BY node
             ON CONFLICT (node_id) DO UPDATE
             SET assignment_generation =
                     firewall_rules_node_assignments.assignment_generation + 1,
                 revision_id = EXCLUDED.revision_id
             WHERE firewall_rules_node_assignments.revision_id <> EXCLUDED.revision_id
               AND (firewall_rules_node_assignments.revision_id = $3
                    OR firewall_rules_node_assignments.node_id IN (
                        SELECT node_id FROM skipped))
             RETURNING node_id
         )
         SELECT node_id FROM moved
         UNION
         SELECT node_id FROM skipped
         ORDER BY node_id"
    ))
    .bind(rollout_id)
    .bind(revision)
    .bind(previous)
    .bind(&workers)
    .bind(ItemPhase::Pending.as_str())
    .fetch_all(&mut *tx)
    .await?)
}

struct Completing<'c> {
    tx: &'c mut PgConnection,
    rollout_id: RolloutId,
    cutoff_secs: Option<i64>,
    adopted: Option<RevisionId>,
    /// Set with `adopted`.
    skipped_offline: u64,
}

impl FailedItems for Completing<'_> {
    type Error = sqlx::Error;

    /// Unused: completion reads failures from [`PhaseStore::drain`], and
    /// there's no failure budget ([`NO_FAILURE_BUDGET`]).
    async fn failed(&mut self) -> Result<u64, sqlx::Error> {
        Ok(0)
    }
}

impl PhaseStore for Completing<'_> {
    async fn lock_leasing(&mut self) -> Result<Option<Leasing>, sqlx::Error> {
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
        Ok(canary.map(|canary| Leasing {
            canary,
            failure_budget: NO_FAILURE_BUDGET,
        }))
    }

    /// A pending target completion skips ([`skipped`]) isn't open. Defence
    /// in depth: [`Self::write_completed`] rechecks [`targets_done`] before
    /// it writes.
    async fn drain(&mut self) -> Result<Drain, sqlx::Error> {
        static STATEMENT: LazyLock<String> = LazyLock::new(|| {
            let skipped = skipped("$1", "$2", "$6");
            sql!(format!(
                "WITH {CLOCK_CTE}
                 SELECT EXISTS (
                            SELECT 1
                            FROM firewall_rules_rollout_items i
                            WHERE i.rollout_id = $1
                              AND (i.phase = $3 OR (i.phase = $2 AND NOT {skipped}))),
                        (SELECT count(*)
                         FROM firewall_rules_rollout_items
                         WHERE rollout_id = $1
                           AND phase = $4),
                        EXISTS (
                            SELECT 1
                            FROM firewall_rules_rollout_items
                            WHERE rollout_id = $1
                              AND phase = $5)"
            ))
        });
        let (open, failed, any_done) = sqlx::query_as::<_, (bool, i64, bool)>(STATEMENT.as_str())
            .bind(self.rollout_id)
            .bind(ItemPhase::Pending.as_str())
            .bind(ItemPhase::InFlight.as_str())
            .bind(ItemPhase::Failed.as_str())
            .bind(ItemPhase::Done.as_str())
            .bind(self.cutoff_secs)
            .fetch_one(&mut *self.tx)
            .await?;
        Ok(Drain {
            open,
            // count(*) is never negative.
            failed: u64::try_from(failed).unwrap_or(0),
            any_done,
        })
    }

    /// Firewall rollouts don't pause on their own; only an operator pauses.
    async fn write_paused(&mut self) -> Result<(), sqlx::Error> {
        Err(sqlx::Error::Protocol(
            "firewall rules rollouts don't pause on their own".into(),
        ))
    }

    /// The shared rule lets failed items through, and an empty rollout drains,
    /// so the evidence is [`targets_done`]. Under the header lock no target is
    /// claimed, and none is in flight to requeue, so the pending ones are the
    /// ones it skipped.
    async fn write_completed(&mut self) -> Result<bool, sqlx::Error> {
        if !targets_done(&mut *self.tx, self.rollout_id, self.cutoff_secs).await? {
            return Ok(false);
        }
        let revision = sqlx::query_scalar::<_, RevisionId>(sql!(
            "UPDATE firewall_rules_rollouts
             SET phase = $2,
                 unfinished_slot = NULL,
                 finished_at = clock_timestamp(),
                 updated_by_user_id = NULL
             WHERE id = $1
             RETURNING to_revision_id"
        ))
        .bind(self.rollout_id)
        .bind(rollout_phase(HeaderPhase::Completed))
        .fetch_one(&mut *self.tx)
        .await?;
        sqlx::query(sql!(
            "UPDATE firewall_rules_control
             SET enrollment_default_revision_id = $1
             WHERE singleton"
        ))
        .bind(revision)
        .execute(&mut *self.tx)
        .await?;
        // Every pending target is one `targets_done` skipped, even if its node
        // has registered again, returned to service or come back online since,
        // or a fence has landed since, which only the reason can then misstate.
        // `targets_done` doesn't lock `nodes` or the status snapshots, so such
        // a target is still moved and woken as a skipped one is. One whose
        // node is registered and not removed was offline past the cutoff,
        // unless skipping is off or it was issued: only removal skips those,
        // so one whose fence cleared since is still labelled removed, never
        // counted as an offline skip.
        static REASONS: LazyLock<String> = LazyLock::new(|| {
            let removed = removed("i.node_id");
            sql!(format!(
                "UPDATE firewall_rules_rollout_items i
                 SET last_error = CASE
                         WHEN NOT EXISTS (SELECT 1 FROM nodes n WHERE n.id = i.node_id) THEN $3
                         WHEN {removed} OR $6::bigint IS NULL OR i.issued_at IS NOT NULL THEN $4
                         ELSE $5
                     END
                 WHERE i.rollout_id = $1
                   AND i.phase = $2
                 RETURNING i.last_error = $5"
            ))
        });
        let offline = sqlx::query_scalar::<_, bool>(REASONS.as_str())
            .bind(self.rollout_id)
            .bind(ItemPhase::Pending.as_str())
            .bind(SKIPPED_UNREGISTERED)
            .bind(SKIPPED_REMOVED)
            .bind(SKIPPED_OFFLINE)
            .bind(self.cutoff_secs)
            .fetch_all(&mut *self.tx)
            .await?;
        self.skipped_offline = offline.into_iter().filter(|offline| *offline).count() as u64;
        self.adopted = Some(revision);
        Ok(true)
    }
}
