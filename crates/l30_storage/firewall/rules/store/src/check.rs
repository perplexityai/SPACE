//! An issued target's due check, judged and written in one transaction: ask
//! its node a new question with its wakeup, wait on the question outstanding,
//! or turn the accepted answer, or the lack of one past the attempt deadline,
//! into the item's outcome: done, a retry or failed. Each ends the lease in
//! the same commit; nothing else writes.
//!
//! Locks, in order: the opener's ([`open_round`](crate::open_round)): the
//! rollout row (shared), the lease handoff lock (shared), the item row, the
//! node's assignment row (shared) and its observation row; then the wakeup's
//! rows, through [`RecheckWakeup::held`] before the wakeup itself. The item
//! row, held since the opener's locks, is written last, so an abort, pause,
//! reassignment or report that commits first is judged, and a later one waits
//! for the outcome. Blocking on a trigger row holds the lease handoff lock
//! shared, so the next claim, and every lease writer queued behind it, waits
//! too, as for the opener.
//!
//! Each round is charged at most once: a retry keeps the lease's attempt only
//! with a new round in the same commit, and an accepted answer is read only
//! while no round for the issued generation is pending. Revisits on the same
//! answer or the same expired round cost nothing; with the wakeup held there
//! is no new round, so the check waits uncharged.
//!
//! A retry is a fresh observation, not a repair: the worker doesn't reapply a
//! slot whose readback mismatched, so only a new assignment generation repairs
//! one.
//!
//! Done is final for the assignment generation it proved and the manager
//! epoch it was proved under. Done items are never leased again, by design:
//! promotion and completion trust Done and only confirm that the node's
//! assignment still equals the issued generation and revision. Only a manager
//! epoch change (milestone three) reopens a Done item, and that work owns the
//! reopening.

use std::fmt;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use sqlx::{Connection, PgConnection};
use time::OffsetDateTime;

use crate::fetch::{PendingRound, non_negative};
use crate::lease::stored_error;
use crate::report::{CensusV1, ReportV1, SlotV1};
use crate::round::{Locked, Pending, Unasked, ask, lock_question};
use crate::{
    CensusGap, ItemPhase, LeasedTarget, OpenRefusal, REPORT_MAX_AGE, Requeue, UnknownReason,
    Wakeup, requeue, roll_back,
};

/// How a check paces and judges its node. No production values are approved.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CheckPolicy {
    /// How long after asking, waiting or retrying the check is next due.
    pub revisit_in: Duration,
    /// How long after issuance a node that hasn't proved it may be asked
    /// again for free; past it, each round asked again charges an attempt.
    pub attempt_deadline: Duration,
    /// Charged leases after which an unproven item fails: the `max_attempts`
    /// the controller passes to [`redrive_expired`](crate::redrive_expired).
    pub max_attempts: u64,
    /// How recently an answer's round must have been asked for its verdict
    /// to count. Greater than [`REPORT_MAX_AGE`] plus `revisit_in`, as
    /// [`check_target`] requires, or a valid late answer could be stale when
    /// first checked; leave margin for controller lag.
    pub proof_max_age: Duration,
}

/// A [`Wakeup`] a check may hold back.
pub trait RecheckWakeup: Wakeup {
    /// Whether `node`'s trigger row exists with `dead_at` set or `attempts`
    /// above 0, claimed or not: queueing would revive it, reset its backoff,
    /// or, on a claimed row, void its claim's failure. Locks the row
    /// `FOR UPDATE` until `tx` ends, so the wakeup takes no stronger lock. A
    /// missing row locks nothing; one created before the wakeup is coalesced
    /// unjudged. Judged after the attempt deadline, which a re-ask meets again
    /// after any wait here, so a held first question, or a held retry below
    /// `max_attempts`, waits until a dead row is reaped.
    fn held<C>(
        &mut self,
        tx: &mut C,
        node: NodeId,
    ) -> impl Future<Output = Result<bool, DbError>> + Send
    where
        for<'a> &'a mut C: Executor<'a>;
}

/// What [`check_target`] did. `attempts` is the item's count after the write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Check {
    /// This call opened the round and queued the wakeup; the lease ended
    /// waiting.
    Asked(PendingRound),
    /// The lease ended waiting.
    Waiting(Wait),
    /// The node's answer in `round` proved the issued assignment; the item is
    /// done.
    Done { round: u64, attempts: u64 },
    /// The attempt was charged: this call opened `asked`, queued the wakeup
    /// and ended the lease to retry.
    Retried {
        unproven: Unproven,
        asked: PendingRound,
        attempts: u64,
    },
    /// The item failed. No round was asked.
    Failed { unproven: Unproven, attempts: u64 },
    /// The item's check isn't due. Nothing changed.
    NotDue,
    /// Nothing changed.
    Refused(OpenRefusal),
}

/// Why a check waited.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Wait {
    /// The pending round can still be answered.
    Answer(PendingRound),
    /// The node answered this round still settling, or with a verdict asked
    /// before issuance or too old to count, too recently to ask again.
    Settling { round: u64 },
    /// Asking would revive or reset the node's held wakeup.
    WakeHeld,
}

/// Why a check didn't prove its assignment, as the item's `last_error` says.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Unproven {
    /// A slot enforced other rules with no apply pending.
    RulesMismatch { round: u64 },
    /// Past the attempt deadline, `round` was unanswered, still settling, or
    /// too old to count.
    NoProof { round: u64 },
    /// The host names no directory only managed namespaces occupy, so no
    /// census completes until that changes.
    CensusUnowned { round: u64 },
}

impl fmt::Display for Unproven {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RulesMismatch { round } => {
                write!(f, "round {round} found a slot enforcing other rules")
            }
            Self::NoProof { round } => write!(
                f,
                "no current proof by the attempt deadline; last round {round}"
            ),
            Self::CensusUnowned { round } => write!(f, "round {round} found the census unowned"),
        }
    }
}

/// Ask, wait or write the outcome of `target`'s check, as the module docs
/// say. Commits whatever it returns but [`Check::NotDue`] and
/// [`Check::Refused`].
///
/// Authorized as [`open_round`](crate::open_round) authorizes, then only
/// while the check is due on the database clock. A pending round for the
/// issued generation is the current question. Without one, the accepted
/// answer counts if it names the issued generation, revision and the epoch,
/// and its verdict only if its round was asked at or after issuance, less
/// than `proof_max_age` ago:
/// - a match is done;
/// - a mismatch is retried, or failed once the lease is the item's
///   `max_attempts`th; `Unowned` is failed;
/// - any other answer settles until its round is [`REPORT_MAX_AGE`] old, then
///   is asked again, as is an expired round.
///
/// Asking again past `attempt_deadline` from issuance, up to the reading that
/// would time the new round, is charged as a mismatch is; the first question
/// is always asked. A charge with the wakeup held waits instead; the final
/// attempt fails directly, needing no wakeup. Errors if
/// `policy.proof_max_age` is too short.
pub async fn check_target(
    conn: &mut PgConnection,
    target: &LeasedTarget,
    manager_epoch: u64,
    policy: &CheckPolicy,
    wakeup: &mut impl RecheckWakeup,
) -> Result<Check, DbError> {
    let manager_epoch = i64::try_from(manager_epoch).map_err(|_| {
        sqlx::Error::Protocol(format!("manager epoch {manager_epoch} is too large"))
    })?;
    if REPORT_MAX_AGE
        .checked_add(policy.revisit_in)
        .is_none_or(|floor| policy.proof_max_age <= floor)
    {
        return Err(sqlx::Error::Protocol(format!(
            "proof_max_age {:?} doesn't exceed REPORT_MAX_AGE plus revisit_in {:?}",
            policy.proof_max_age, policy.revisit_in
        ))
        .into());
    }
    let mut tx = conn
        .begin_with(sql!("BEGIN ISOLATION LEVEL READ COMMITTED"))
        .await?;
    match check(&mut tx, target, manager_epoch, policy, wakeup).await {
        Ok(ended @ (Check::NotDue | Check::Refused(_))) => {
            roll_back(tx).await;
            Ok(ended)
        }
        Ok(ended) => {
            tx.commit().await?;
            Ok(ended)
        }
        Err(error) => {
            roll_back(tx).await;
            Err(error.into())
        }
    }
}

/// What the accepted answer says, if it is about the issued assignment.
enum Answer {
    Settled(Verdict),
    Settling,
}

enum Verdict {
    /// The census is complete and every slot verified or ineligible, however
    /// few.
    Match,
    /// A slot enforces other rules with no apply pending.
    Mismatch,
    /// The host names no directory only managed namespaces occupy.
    Unowned,
}

async fn check(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    manager_epoch: i64,
    policy: &CheckPolicy,
    wakeup: &mut impl RecheckWakeup,
) -> Result<Check, sqlx::Error> {
    let locked = match lock_question(tx, target, manager_epoch).await? {
        Ok(locked) => locked,
        Err(refusal) => return Ok(Check::Refused(refusal)),
    };
    // On one clock reading, under the locks.
    let (due, attempts, issued_at, round, document, current, fresh, overdue) = sqlx::query_as::<
        _,
        (
            bool,
            i64,
            OffsetDateTime,
            Option<i64>,
            Option<String>,
            bool,
            bool,
            bool,
        ),
    >(sql!(
        "WITH clock AS (SELECT clock_timestamp() AS reading)
             SELECT coalesce(i.next_check_at <= clock.reading, false),
                    i.attempts,
                    i.issued_at,
                    o.accepted_round,
                    o.accepted_report::text,
                    coalesce(clock.reading
                             < o.accepted_round_issued_at + make_interval(secs => $3), false),
                    coalesce(o.accepted_round_issued_at
                                 > clock.reading - make_interval(secs => $5)
                             AND o.accepted_round_issued_at >= i.issued_at, false),
                    clock.reading >= i.issued_at + make_interval(secs => $4)
             FROM clock, firewall_rules_rollout_items i
             JOIN firewall_rules_node_observations o ON o.node_id = i.node_id
             WHERE i.rollout_id = $1
               AND i.node_id = $2"
    ))
    .bind(target.rollout_id)
    .bind(target.node_id)
    .bind(REPORT_MAX_AGE.as_secs_f64())
    .bind(policy.attempt_deadline.as_secs_f64())
    .bind(policy.proof_max_age.as_secs_f64())
    .fetch_one(&mut **tx)
    .await?;
    if !due {
        return Ok(Check::NotDue);
    }
    let judged = Judged {
        target,
        locked: &locked,
        issued_at,
        attempts: non_negative(attempts)?,
    };
    let again = match locked.pending {
        Pending::Live(question) => return wait(tx, target, policy, Wait::Answer(question)).await,
        // Newer than any answer.
        Pending::Expired { round } => Some(round),
        // The schema sets the round and its report together.
        Pending::None => match (round, document) {
            (Some(round), Some(document)) => {
                let round = non_negative(round)?;
                match answer(&document, &locked, manager_epoch)? {
                    Some(Answer::Settled(Verdict::Match)) if fresh => {
                        return finish(tx, &judged, Outcome::Done { round }).await;
                    }
                    Some(Answer::Settled(Verdict::Mismatch)) if fresh => {
                        let unproven = Unproven::RulesMismatch { round };
                        return charge(tx, &judged, policy, unproven, wakeup).await;
                    }
                    Some(Answer::Settled(Verdict::Unowned)) if fresh => {
                        let unproven = Unproven::CensusUnowned { round };
                        return finish(tx, &judged, Outcome::Failed(unproven)).await;
                    }
                    // A verdict too old to count, or asked before issuance,
                    // settles like any other answer, so stale evidence never
                    // charges or fails the item on its own verdict.
                    Some(_) if current => {
                        return wait(tx, target, policy, Wait::Settling { round }).await;
                    }
                    Some(_) => Some(round),
                    None => None,
                }
            }
            _ => None,
        },
    };
    if let Some(round) = again
        && overdue
    {
        return charge(tx, &judged, policy, Unproven::NoProof { round }, wakeup).await;
    }
    if wakeup.held(&mut **tx, target.node_id).await? {
        // `held` may have waited on the trigger row past the deadline. Only
        // the final attempt's charge needs no wakeup; any other waits.
        if let Some(round) = again
            && judged.attempts >= policy.max_attempts
            && past_deadline(tx, target, policy).await?
        {
            let unproven = Unproven::NoProof { round };
            return finish(tx, &judged, Outcome::Failed(unproven)).await;
        }
        // A row with no round would refuse the next caller's epoch.
        if locked.created {
            sqlx::query(sql!(
                "DELETE FROM firewall_rules_node_observations WHERE node_id = $1"
            ))
            .bind(target.node_id)
            .execute(&mut **tx)
            .await?;
        }
        return wait_held(tx, target, policy).await;
    }
    // The wakeup may wait on a trigger row past the deadline; the savepoint
    // keeps it out of the charge.
    let deadline = again.map(|_| policy.attempt_deadline);
    let generation = locked.assignment_generation;
    let mut asking = tx.begin().await?;
    let asked = ask(&mut asking, target, generation, deadline, wakeup).await?;
    let question = match (asked, again) {
        (Ok(question), _) => question,
        (Err(Unasked::Overdue), Some(round)) => {
            asking.rollback().await?;
            return charge(tx, &judged, policy, Unproven::NoProof { round }, wakeup).await;
        }
        // Only a re-ask has a deadline.
        (Err(_), _) => return Ok(Check::Refused(OpenRefusal::Lapsed)),
    };
    asking.commit().await?;
    let waiting = Requeue::Wait {
        next_check_in: policy.revisit_in,
    };
    end_lease(tx, target, &waiting).await?;
    Ok(Check::Asked(question))
}

/// `document`'s answer, if it is about `locked`'s assignment and epoch. A
/// document this version can't read is an error, never no answer.
fn answer(
    document: &str,
    locked: &Locked,
    manager_epoch: i64,
) -> Result<Option<Answer>, sqlx::Error> {
    let report = ReportV1::read(document)?;
    if report.assignment_generation != locked.assignment_generation
        || report.revision_id != locked.revision
        || report.manager_epoch != manager_epoch.cast_unsigned()
    {
        return Ok(None);
    }
    let failed = |slot: &SlotV1| matches!(slot, SlotV1::Failed { .. });
    let verified = |slot: &SlotV1| {
        matches!(
            slot,
            SlotV1::Verified { .. }
                | SlotV1::Unknown {
                    reason: UnknownReason::Ineligible,
                    ..
                }
        )
    };
    Ok(Some(if report.slots.iter().any(failed) {
        Answer::Settled(Verdict::Mismatch)
    } else if report.census_gaps.contains(&CensusGap::Unowned) {
        Answer::Settled(Verdict::Unowned)
    } else if matches!(report.census, CensusV1::Complete) && report.slots.iter().all(verified) {
        Answer::Settled(Verdict::Match)
    } else {
        Answer::Settling
    }))
}

/// What the outcome is judged on, read under the locks.
struct Judged<'a> {
    target: &'a LeasedTarget,
    locked: &'a Locked,
    /// The issuance time the stamp held when judged.
    issued_at: OffsetDateTime,
    attempts: u64,
}

/// Charge `unproven` once, with a new round, or fail the item once its
/// attempts are spent.
async fn charge(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    judged: &Judged<'_>,
    policy: &CheckPolicy,
    unproven: Unproven,
    wakeup: &mut impl RecheckWakeup,
) -> Result<Check, sqlx::Error> {
    let target = judged.target;
    if judged.attempts >= policy.max_attempts {
        return finish(tx, judged, Outcome::Failed(unproven)).await;
    }
    // A charge without a new round could be charged again on the same
    // evidence.
    if wakeup.held(&mut **tx, target.node_id).await? {
        return wait_held(tx, target, policy).await;
    }
    let generation = judged.locked.assignment_generation;
    // Charged, so past any deadline.
    let Ok(asked) = ask(tx, target, generation, None, wakeup).await? else {
        return Ok(Check::Refused(OpenRefusal::Lapsed));
    };
    let retry = Requeue::Retry {
        next_check_in: policy.revisit_in,
        error: Some(unproven.to_string()),
    };
    end_lease(tx, target, &retry).await?;
    Ok(Check::Retried {
        unproven,
        asked,
        attempts: judged.attempts,
    })
}

enum Outcome {
    Done { round: u64 },
    Failed(Unproven),
}

/// End the lease on a terminal outcome, keeping the attempt, as one fenced
/// update.
async fn finish(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    judged: &Judged<'_>,
    outcome: Outcome,
) -> Result<Check, sqlx::Error> {
    let target = judged.target;
    let (phase, error) = match outcome {
        Outcome::Done { .. } => (ItemPhase::Done, None),
        Outcome::Failed(unproven) => (ItemPhase::Failed, stored_error(&unproven.to_string())),
    };
    // The lease was judged before the assignment and observation lock waits,
    // so it's judged again at this clock reading; no test reaches that
    // without real time passing. The stamp can't change under the item lock.
    let attempts = sqlx::query_scalar::<_, i64>(sql!(
        "UPDATE firewall_rules_rollout_items
         SET phase = $4,
             last_error = $5,
             next_check_at = NULL,
             lease_token = NULL,
             lease_expires_at = NULL
         WHERE rollout_id = $1
           AND node_id = $2
           AND lease_token = $3
           AND phase = $6
           AND lease_expires_at > clock_timestamp()
           AND issued_assignment_generation = $7
           AND issued_at = $8
         RETURNING attempts"
    ))
    .bind(target.rollout_id)
    .bind(target.node_id)
    .bind(target.lease_token)
    .bind(phase.as_str())
    .bind(error)
    .bind(ItemPhase::InFlight.as_str())
    // Read from the item's non-negative column, so the cast is lossless.
    .bind(judged.locked.assignment_generation.cast_signed())
    .bind(judged.issued_at)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(attempts) = attempts else {
        return Ok(Check::Refused(OpenRefusal::Lapsed));
    };
    let attempts = non_negative(attempts)?;
    Ok(match outcome {
        Outcome::Done { round } => Check::Done { round, attempts },
        Outcome::Failed(unproven) => Check::Failed { unproven, attempts },
    })
}

/// Whether `target`'s lease is live at a clock reading after any lock wait;
/// the item lock keeps its token as judged.
async fn lease_live(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar::<_, bool>(sql!(
        "SELECT lease_expires_at > clock_timestamp()
         FROM firewall_rules_rollout_items
         WHERE rollout_id = $1
           AND node_id = $2
           AND lease_token = $3"
    ))
    .bind(target.rollout_id)
    .bind(target.node_id)
    .bind(target.lease_token)
    .fetch_optional(&mut **tx)
    .await
    .map(|live| live == Some(true))
}

/// Whether `target` is past its attempt deadline at a new clock reading. The
/// item lock keeps its stamp as judged.
async fn past_deadline(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    policy: &CheckPolicy,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar::<_, bool>(sql!(
        "SELECT clock_timestamp() >= issued_at + make_interval(secs => $3)
         FROM firewall_rules_rollout_items
         WHERE rollout_id = $1
           AND node_id = $2"
    ))
    .bind(target.rollout_id)
    .bind(target.node_id)
    .bind(policy.attempt_deadline.as_secs_f64())
    .fetch_one(&mut **tx)
    .await
}

/// `held` may have waited on the trigger row past the lease, and `requeue`
/// doesn't judge expiry.
async fn wait_held(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    policy: &CheckPolicy,
) -> Result<Check, sqlx::Error> {
    if !lease_live(tx, target).await? {
        return Ok(Check::Refused(OpenRefusal::Lapsed));
    }
    wait(tx, target, policy, Wait::WakeHeld).await
}

async fn wait(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    policy: &CheckPolicy,
    wait: Wait,
) -> Result<Check, sqlx::Error> {
    let waiting = Requeue::Wait {
        next_check_in: policy.revisit_in,
    };
    end_lease(tx, target, &waiting).await?;
    Ok(Check::Waiting(wait))
}

/// Under the item lock held since the opener's locks; the caller rolls back
/// on error, so a round never commits without the requeue it pairs with.
async fn end_lease(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    ending: &Requeue,
) -> Result<(), sqlx::Error> {
    if requeue(&mut **tx, target, ending).await? {
        return Ok(());
    }
    Err(sqlx::Error::Protocol(format!(
        "firewall rules item {}/{} was checked but didn't requeue",
        target.rollout_id, target.node_id
    )))
}
