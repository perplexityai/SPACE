//! A leased due check in one transaction: ask the node, wait, or write the
//! item's outcome (done, a retry or failed).
//!
//! Locks: the opener's ([`open_round`](crate::open_round)), then the wakeup's.
//!
//! An answer that can't settle the check yet, one settling or an early
//! verdict, is asked again once its round, asked `t` after issuance or the
//! last resume, is `t` minus `first_check_in` plus 10 s old, from 10 s to
//! [`SETTLING_RECHECK_MAX`], so re-asks made when due double from 10 s. A
//! round asked past the attempt deadline waits [`REPORT_MAX_AGE`].
//!
//! Each round is charged at most once while its node can be asked. Past the
//! attempt deadline, a check whose node's trigger is held is charged on every
//! lease without asking, so it fails at `max_attempts` even if the hold never
//! clears. A retry re-observes the node; its delivery lets node-manager
//! reapply any slot without a conclusive match.
//!
//! Done is final for its assignment generation and manager epoch: promotion and
//! completion trust it, and only an epoch change reopens it.

use std::fmt;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;
use sqlx::{Connection, PgConnection};
use time::OffsetDateTime;

use crate::fetch::{PendingRound, non_negative};
use crate::issue::wake_one;
use crate::lease::{requeue_item, stored_error};
use crate::report::{CensusV1, ReportV1, SlotV1};
use crate::round::{Locked, Pending, Unasked, lock_question, open_asked};
use crate::{
    CensusGap, Failure, ItemPhase, LeasedTarget, OpenRefusal, REPORT_MAX_AGE, Requeue,
    UnknownReason, Wakeup, roll_back,
};

/// The first and shortest wait before asking a settling answer again.
pub(crate) const SETTLING_RECHECK_FIRST: Duration = Duration::from_secs(10);
/// The longest wait before asking a settling answer again, for a round asked
/// before the attempt deadline.
pub(crate) const SETTLING_RECHECK_MAX: Duration = Duration::from_secs(160);

/// How a check paces and judges its node. No production values are approved.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CheckPolicy {
    /// When an issued target's first check falls due, as issuance schedules
    /// it; settling re-asks double from 10 s after it.
    pub first_check_in: Duration,
    /// How long after asking, waiting or retrying the check is next due; an
    /// ask, or a wait on a settling answer, falls due sooner if its round is to
    /// be asked again sooner.
    pub revisit_in: Duration,
    /// Past this long after issuance, or the rollout's last resume, each
    /// re-ask charges an attempt, and so does each lease that finds the node's
    /// trigger held.
    pub attempt_deadline: Duration,
    /// Charged leases after which an unproven item fails; must match
    /// [`redrive_expired`](crate::redrive_expired)'s.
    pub max_attempts: u64,
    /// How recently an answer's round must have been asked to count; see
    /// [`CheckPolicy::validate`].
    pub proof_max_age: Duration,
}

/// Why [`check_target`] refuses a [`CheckPolicy`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CheckPolicyError {
    #[error(
        "proof_max_age {proof_max_age:?} doesn't exceed REPORT_MAX_AGE plus revisit_in {revisit_in:?}"
    )]
    ProofMaxAgeTooShort {
        proof_max_age: Duration,
        revisit_in: Duration,
    },
}

impl CheckPolicy {
    /// The rule [`check_target`] holds every call to: `proof_max_age` must
    /// exceed [`REPORT_MAX_AGE`] plus `revisit_in`, so a late answer isn't
    /// stale when first checked.
    pub fn validate(&self) -> Result<(), CheckPolicyError> {
        if REPORT_MAX_AGE
            .checked_add(self.revisit_in)
            .is_none_or(|floor| self.proof_max_age <= floor)
        {
            return Err(CheckPolicyError::ProofMaxAgeTooShort {
                proof_max_age: self.proof_max_age,
                revisit_in: self.revisit_in,
            });
        }
        Ok(())
    }
}

/// A [`Wakeup`] a check may hold back.
pub trait RecheckWakeup: Wakeup {
    /// Whether `node`'s trigger row, claimed or not, has `dead_at` set or
    /// `attempts` above 0, which queueing would revive or reset. Locks an
    /// existing row `FOR UPDATE` until `tx` ends, so the wakeup takes no
    /// stronger lock. A missing row locks nothing, so the wakeup must leave a
    /// row created held meanwhile as it is; [`check_target`] calls this again
    /// after waking, and held then means the wakeup queued nothing.
    fn held<C>(
        &mut self,
        tx: &mut C,
        node: NodeId,
    ) -> impl Future<Output = Result<bool, DbError>> + Send
    where
        for<'a> &'a mut C: Executor<'a>;
}

/// What [`check_target`] did. `attempts` is the item's count after the write.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Check {
    /// This call opened the round and queued the wakeup; the lease ended
    /// waiting.
    Asked(PendingRound),
    /// The lease ended waiting.
    Waiting(Wait),
    /// `round`'s answer proved the issued assignment.
    Done { round: u64, attempts: u64 },
    /// Charged the attempt, asked `asked` and ended the lease to retry.
    Retried {
        unproven: Unproven,
        asked: PendingRound,
        attempts: u64,
    },
    /// Past the attempt deadline with the node's trigger held: charged the
    /// attempt without asking and ended the lease to retry.
    Charged { unproven: Unproven, attempts: u64 },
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
    /// The answer is settling, or its verdict is too early or old to count, and
    /// is too recent to ask again.
    Settling { round: u64 },
    /// Asking would revive or reset the node's held wakeup, and the attempt
    /// deadline hasn't passed.
    WakeHeld,
}

/// Why a check didn't prove its assignment, as the item's `last_error` says.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Unproven {
    /// A slot enforced other rules with no apply pending.
    RulesMismatch { round: u64 },
    /// An install of the assignment failed on a slot and none has verified
    /// there since, or, with no slot, the node refused it before accepting
    /// it, with nft's error.
    InstallRefused {
        round: u64,
        slot_id: Option<u32>,
        error: String,
    },
    /// Past the attempt deadline, nothing in `round` counted.
    NoProof { round: u64 },
    /// The host names no directory only managed namespaces occupy, so no
    /// census completes until that changes.
    CensusUnowned { round: u64 },
    /// Past the attempt deadline, the node's trigger was held, and no round
    /// was asked about the assignment.
    WakeHeld,
}

impl fmt::Display for Unproven {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RulesMismatch { round } => {
                write!(f, "round {round} found a slot enforcing other rules")
            }
            Self::InstallRefused {
                round,
                slot_id,
                error,
            } => {
                match slot_id {
                    Some(slot_id) => {
                        write!(f, "round {round}: slot {slot_id} refused the install")?
                    }
                    None => write!(f, "round {round}: the node refused the install")?,
                }
                if error.is_empty() {
                    Ok(())
                } else {
                    write!(f, ": {error}")
                }
            }
            Self::NoProof { round } => write!(
                f,
                "no current proof by the attempt deadline; last round {round}"
            ),
            Self::CensusUnowned { round } => write!(f, "round {round} found the census unowned"),
            Self::WakeHeld => f.write_str("the node's trigger stayed held, so it was never asked"),
        }
    }
}

/// Ask, wait or write the outcome of `target`'s check; commits all but
/// [`Check::NotDue`] and [`Check::Refused`]. Only a verdict from a round asked
/// since issuance, or the rollout's last resume, under `proof_max_age` ago,
/// counts.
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
    policy
        .validate()
        .map_err(|error| sqlx::Error::Protocol(error.to_string()))?;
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
    /// A complete census, every slot verified or ineligible, however few.
    Match,
    /// A slot enforces other rules with no apply pending.
    Mismatch,
    /// An install of the assignment failed on a slot and none has verified
    /// there since, or, with no slot, the node refused it before accepting it.
    Refused { slot_id: Option<u32>, error: String },
    /// The host names no directory only managed namespaces occupy.
    Unowned,
    /// None of these yet.
    Settling,
}

/// The item row, locked by the opener and written last, orders this against a
/// concurrent abort, pause, reassignment or report.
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
    let (due, attempts, issued_at, round, document, answered_at, reading, fresh, overdue) =
        sqlx::query_as::<
            _,
            (
                bool,
                i64,
                OffsetDateTime,
                Option<i64>,
                Option<String>,
                Option<OffsetDateTime>,
                OffsetDateTime,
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
                        o.accepted_round_issued_at,
                        clock.reading,
                        coalesce(o.accepted_round_issued_at
                                     > clock.reading - make_interval(secs => $4)
                                 AND o.accepted_round_issued_at >= i.issued_at, false),
                        clock.reading >= i.issued_at + make_interval(secs => $3)
                 FROM clock, firewall_rules_rollout_items i
                 JOIN firewall_rules_node_observations o ON o.node_id = i.node_id
                 WHERE i.rollout_id = $1
                   AND i.node_id = $2"
        ))
        .bind(target.rollout_id)
        .bind(target.node_id)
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
                    Some(Answer::Match) if fresh => {
                        return finish(tx, &judged, Outcome::Done { round }).await;
                    }
                    Some(Answer::Mismatch) if fresh => {
                        let unproven = Unproven::RulesMismatch { round };
                        return charge(tx, &judged, policy, unproven, wakeup).await;
                    }
                    Some(Answer::Refused { slot_id, error }) if fresh => {
                        let unproven = Unproven::InstallRefused {
                            round,
                            slot_id,
                            error,
                        };
                        return charge(tx, &judged, policy, unproven, wakeup).await;
                    }
                    Some(Answer::Unowned) if fresh => {
                        let unproven = Unproven::CensusUnowned { round };
                        return finish(tx, &judged, Outcome::Failed(unproven)).await;
                    }
                    // Stale or early evidence settles, so its verdict never
                    // charges or fails the item.
                    Some(_) => match answered_at
                        .map(|answered_at| asked_again_at(policy, issued_at, answered_at))
                        .filter(|again| *again > reading)
                    {
                        Some(again) => {
                            let settling = Check::Waiting(Wait::Settling { round });
                            return wait_until(tx, target, policy, again, settling).await;
                        }
                        None => Some(round),
                    },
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
    let unasked = again.map_or(Unproven::WakeHeld, |round| Unproven::NoProof { round });
    if wakeup.held(&mut **tx, target.node_id).await? {
        return held_back(tx, &judged, policy, unasked).await;
    }
    // The savepoint keeps a wakeup that waited past the deadline out of the
    // charge.
    let deadline = again.map(|_| policy.attempt_deadline);
    let generation = locked.assignment_generation;
    let mut asking = tx.begin().await?;
    let asked = ask_unheld(&mut asking, target, generation, deadline, wakeup).await?;
    let question = match (asked, again) {
        (Ok(question), _) => question,
        (Err(Unasked::Held), _) => {
            // Unlocks the trigger row again; held_back writes only the item.
            asking.rollback().await?;
            return held_back(tx, &judged, policy, unasked).await;
        }
        (Err(Unasked::Overdue), Some(round)) => {
            asking.rollback().await?;
            return charge(tx, &judged, policy, Unproven::NoProof { round }, wakeup).await;
        }
        // Only a re-ask has a deadline.
        (Err(_), _) => return Ok(Check::Refused(OpenRefusal::Lapsed)),
    };
    asking.commit().await?;
    // Due by the time a settling answer to it would be asked again; checked
    // unanswered then, it just waits.
    let asked_at = OffsetDateTime::from_unix_timestamp_nanos(question.issued_at.as_nanosecond())
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    let again = asked_again_at(policy, issued_at, asked_at);
    wait_until(tx, target, policy, again, Check::Asked(question)).await
}

/// When a round asked at `asked_at` is to be asked again if its answer can't
/// settle the check, for an item issued or last resumed at `issued_at`: once
/// it is `t` minus `first_check_in` plus 10 s old, from 10 s to
/// [`SETTLING_RECHECK_MAX`], `t` being how long after `issued_at` it was
/// asked, or [`REPORT_MAX_AGE`] old if it was asked past the attempt deadline.
fn asked_again_at(
    policy: &CheckPolicy,
    issued_at: OffsetDateTime,
    asked_at: OffsetDateTime,
) -> OffsetDateTime {
    // Too long to hold is longer than any time between stored times.
    let signed = |wait: Duration| time::Duration::try_from(wait).unwrap_or(time::Duration::MAX);
    let asked_in = asked_at - issued_at;
    let after = if asked_in < signed(policy.attempt_deadline) {
        asked_in
            .saturating_sub(signed(policy.first_check_in))
            .saturating_add(signed(SETTLING_RECHECK_FIRST))
            .clamp(signed(SETTLING_RECHECK_FIRST), signed(SETTLING_RECHECK_MAX))
    } else {
        signed(REPORT_MAX_AGE)
    };
    asked_at.saturating_add(after)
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
    if let Some(error) = report.install_refused {
        return Ok(Some(Answer::Refused {
            slot_id: None,
            error,
        }));
    }
    let failed = |slot: &SlotV1| matches!(slot, SlotV1::Failed { .. });
    // Named over a mismatch: it says why the slot lacks the rules.
    let refused = report.slots.iter().find_map(|slot| match slot {
        SlotV1::Failed {
            slot_id,
            reason: Failure::InstallRefused { error },
            ..
        } => Some(Answer::Refused {
            slot_id: Some(*slot_id),
            error: error.clone(),
        }),
        _ => None,
    });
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
    Ok(Some(if let Some(refused) = refused {
        refused
    } else if report.slots.iter().any(failed) {
        Answer::Mismatch
    } else if report.census_gaps.contains(&CensusGap::Unowned) {
        Answer::Unowned
    } else if matches!(report.census, CensusV1::Complete) && report.slots.iter().all(verified) {
        Answer::Match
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

/// Charge `unproven`, with a new round unless the node's trigger is held, or
/// fail the item once its attempts are spent.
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
    // Held, it waits until the deadline: the next lease would charge the same
    // evidence.
    if wakeup.held(&mut **tx, target.node_id).await? {
        return held_back(tx, judged, policy, unproven).await;
    }
    let generation = judged.locked.assignment_generation;
    // Charged, so past any deadline.
    let asked = match ask_unheld(tx, target, generation, None, wakeup).await? {
        Ok(asked) => asked,
        Err(Unasked::Held) => return held_back(tx, judged, policy, unproven).await,
        Err(Unasked::Lapsed | Unasked::Overdue) => {
            return Ok(Check::Refused(OpenRefusal::Lapsed));
        }
    };
    let retry = Requeue::Retry {
        next_check_in: policy.revisit_in,
        error: Some(unproven.to_string()),
    };
    let retried = Check::Retried {
        unproven,
        asked,
        attempts: judged.attempts,
    };
    end_lease(tx, target, &retry, retried).await
}

/// Queue the wakeup and open the round as [`ask`](crate::round::ask) does,
/// unless the wakeup left the node's trigger held: one created held after
/// [`RecheckWakeup::held`] found no row. A round then would wait on a wakeup
/// nobody queued.
async fn ask_unheld(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    assignment_generation: u64,
    deadline: Option<Duration>,
    wakeup: &mut impl RecheckWakeup,
) -> Result<Result<PendingRound, Unasked>, sqlx::Error> {
    wake_one(tx, wakeup, target.node_id).await?;
    if wakeup.held(&mut **tx, target.node_id).await? {
        return Ok(Err(Unasked::Held));
    }
    open_asked(tx, target, assignment_generation, deadline).await
}

/// Ask nothing while the node's trigger is held: wait until the attempt
/// deadline, then charge `unproven` without asking.
async fn held_back(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    judged: &Judged<'_>,
    policy: &CheckPolicy,
    unproven: Unproven,
) -> Result<Check, sqlx::Error> {
    let target = judged.target;
    // A row with no round would refuse the next caller's epoch.
    if judged.locked.created {
        sqlx::query(sql!(
            "DELETE FROM firewall_rules_node_observations WHERE node_id = $1"
        ))
        .bind(target.node_id)
        .execute(&mut **tx)
        .await?;
    }
    // `held` may have waited past the deadline.
    if past_deadline(tx, target, policy).await? {
        return charge_unasked(tx, judged, policy, unproven).await;
    }
    wait(tx, target, policy, Wait::WakeHeld).await
}

/// Charge `unproven` without asking, as asking would revive or reset the
/// node's held trigger, or fail the item once its attempts are spent.
async fn charge_unasked(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    judged: &Judged<'_>,
    policy: &CheckPolicy,
    unproven: Unproven,
) -> Result<Check, sqlx::Error> {
    if judged.attempts >= policy.max_attempts {
        return finish(tx, judged, Outcome::Failed(unproven)).await;
    }
    // Unlike `finish`, not fenced by the stamp: the item lock keeps it as
    // judged.
    let retry = Requeue::Retry {
        next_check_in: policy.revisit_in,
        error: Some(unproven.to_string()),
    };
    let charged = Check::Charged {
        unproven,
        attempts: judged.attempts,
    };
    end_lease(tx, judged.target, &retry, charged).await
}

enum Outcome {
    Done { round: u64 },
    Failed(Unproven),
}

/// End the lease on a terminal outcome, keeping the attempt.
async fn finish(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    judged: &Judged<'_>,
    outcome: Outcome,
) -> Result<Check, sqlx::Error> {
    let target = judged.target;
    let (phase, error) = match &outcome {
        Outcome::Done { .. } => (ItemPhase::Done, None),
        Outcome::Failed(unproven) => (ItemPhase::Failed, stored_error(&unproven.to_string())),
    };
    // The lease may have lapsed in the lock waits since it was judged. No test
    // reaches that without real time passing.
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

async fn wait(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    policy: &CheckPolicy,
    wait: Wait,
) -> Result<Check, sqlx::Error> {
    let waiting = Requeue::Wait {
        next_check_in: policy.revisit_in,
    };
    end_lease(tx, target, &waiting, Check::Waiting(wait)).await
}

/// End the lease waiting as [`wait`] does, but due by `again` if that is
/// sooner, on the item row's lock.
async fn wait_until(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    policy: &CheckPolicy,
    again: OffsetDateTime,
    waited: Check,
) -> Result<Check, sqlx::Error> {
    let waiting = Requeue::Wait {
        next_check_in: policy.revisit_in,
    };
    let ended = end_lease(tx, target, &waiting, waited).await?;
    if !matches!(ended, Check::Refused(_)) {
        sqlx::query(sql!(
            "UPDATE firewall_rules_rollout_items
             SET next_check_at = $3
             WHERE rollout_id = $1
               AND node_id = $2
               AND next_check_at > $3"
        ))
        .bind(target.rollout_id)
        .bind(target.node_id)
        .bind(again)
        .execute(&mut **tx)
        .await?;
    }
    Ok(ended)
}

/// End the lease as `ending`, returning `ended`; under the item lock only a
/// lapse matches no row. The caller rolls back a refusal, so no round commits
/// without its requeue.
async fn end_lease(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    target: &LeasedTarget,
    ending: &Requeue,
    ended: Check,
) -> Result<Check, sqlx::Error> {
    Ok(if requeue_item(&mut **tx, target, ending, true).await? {
        ended
    } else {
        Check::Refused(OpenRefusal::Lapsed)
    })
}
