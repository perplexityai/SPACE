//! Operator phase changes: pause, resume and abort.
//!
//! Each locks the campaign row, refuses a transition its phase doesn't
//! allow, then compares the generation the caller expects, and writes the
//! phase. The schema's trigger raises the generation in the same statement,
//! and the verb returns the raised value. A refused transition, and a resume
//! refused at the failure budget, are reported before a stale generation, so
//! a caller learns what the campaign is now.
//!
//! A resume refuses while the failed items are at or over the budget
//! ([`ChangePhaseError::AtFailureBudget`]) unless the caller asks to retry
//! them, which returns every failed item to pending with its attempts reset.
//! It goes to `rolling` once any item is done and back to `canary`
//! otherwise.
//!
//! [`abort_campaign`] ends any unfinished campaign for good. Nothing already
//! moved is undone. An item in flight keeps its lease, which its worker
//! can't renew ([`crate::renew_lease`]), and no other campaign leases the
//! subject while the lease is live ([`crate::lease_items`]).
//!
//! Each runs the steps of [`pplx_space_rollout_queue::pause`],
//! [`pplx_space_rollout_queue::resume`] or [`pplx_space_rollout_queue::abort`]
//! on these tables.

use pplx_space_accounts::UserId;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_rollout_queue::{HeaderPhase, Locked, OperatorStore, Refusal};
use pplx_space_sql_locator::sql;

use crate::{CampaignId, CampaignPhase, ItemPhase, UnknownValue, count, end_transaction};

/// Who asks for a phase change, and the generation they read.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PhaseChange {
    pub actor: Option<UserId>,
    /// Apply only at this generation; `None` applies unconditionally.
    pub expected_generation: Option<u64>,
}

/// What a phase change left.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PhaseChanged {
    pub phase: CampaignPhase,
    pub generation: u64,
    /// Failed items a resume returned to pending.
    pub retried: u64,
    /// In-flight items an abort left to drain, counted under the campaign
    /// lock just before the abort is written.
    pub draining: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ChangePhaseError {
    #[error("no such campaign")]
    NotFound,
    #[error("the campaign is {0}, which is final")]
    Finished(CampaignPhase),
    #[error("the campaign is already paused")]
    AlreadyPaused,
    #[error("the campaign is {0}; only a paused campaign, or a canary whose item is done, resumes")]
    NotResumable(CampaignPhase),
    #[error(
        "the campaign has {failed} failed items, at or over its failure budget of \
         {failure_budget}; resume would pause it again. Retry the failed items to resume"
    )]
    AtFailureBudget { failed: u64, failure_budget: u64 },
    #[error("the campaign is at generation {generation}, not {expected}")]
    Stale { generation: u64, expected: u64 },
    #[error(transparent)]
    UnknownValue(#[from] UnknownValue),
    #[error(transparent)]
    Database(#[from] DbError),
}

/// [`Operating`]'s error: a [`ChangePhaseError`] that the shared verbs'
/// refusals convert into. A private wrapper, so [`ChangePhaseError`] itself
/// gains no public conversion from the shared crate's [`Refusal`].
struct OperatorError(ChangePhaseError);

impl From<Refusal> for OperatorError {
    fn from(refusal: Refusal) -> Self {
        Self(match refusal {
            Refusal::NotFound => ChangePhaseError::NotFound,
            Refusal::Finished(phase) => {
                ChangePhaseError::Finished(CampaignPhase::from_queue(phase))
            }
            Refusal::AlreadyPaused => ChangePhaseError::AlreadyPaused,
            Refusal::NotResumable(phase) => {
                ChangePhaseError::NotResumable(CampaignPhase::from_queue(phase))
            }
            Refusal::AtFailureBudget {
                failed,
                failure_budget,
            } => ChangePhaseError::AtFailureBudget {
                failed,
                failure_budget,
            },
            Refusal::Stale {
                generation,
                expected,
            } => ChangePhaseError::Stale {
                generation,
                expected,
            },
        })
    }
}

impl From<DbError> for OperatorError {
    fn from(error: DbError) -> Self {
        Self(error.into())
    }
}

impl From<sqlx::Error> for OperatorError {
    fn from(error: sqlx::Error) -> Self {
        Self(DbError::from(error).into())
    }
}

impl From<UnknownValue> for OperatorError {
    fn from(error: UnknownValue) -> Self {
        Self(error.into())
    }
}

/// Write `phase` to `campaign_id`'s header, setting `finished_at` when it's
/// final, and return the generation the schema's trigger raised. The caller
/// holds the row lock and has checked the transition.
pub(crate) async fn write_phase(
    tx: &mut Tx<'_>,
    campaign_id: CampaignId,
    phase: CampaignPhase,
    actor: Option<UserId>,
) -> Result<u64, DbError> {
    let generation = sqlx::query_scalar::<_, i64>(sql!(
        "UPDATE rollout_campaigns
         SET phase = $2,
             finished_at = CASE WHEN $4 THEN clock_timestamp() END,
             updated_by_user_id = $3
         WHERE id = $1
         RETURNING generation"
    ))
    .bind(campaign_id)
    .bind(phase.as_str())
    .bind(actor)
    .bind(phase.finished())
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(count(generation))
}

/// An operator change's steps.
struct Operating<'c, 't> {
    tx: &'c mut Tx<'t>,
    campaign_id: CampaignId,
    actor: Option<UserId>,
}

impl OperatorStore for Operating<'_, '_> {
    type Error = OperatorError;

    async fn lock(&mut self) -> Result<Option<Locked>, OperatorError> {
        let locked = sqlx::query_as::<_, (String, i64, i64)>(sql!(
            "SELECT phase, generation, failure_budget
             FROM rollout_campaigns
             WHERE id = $1
             FOR UPDATE"
        ))
        .bind(self.campaign_id)
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await?;
        let Some((phase, generation, failure_budget)) = locked else {
            return Ok(None);
        };
        Ok(Some(Locked {
            phase: phase.parse::<CampaignPhase>()?.queue_phase(),
            generation: count(generation),
            failure_budget: count(failure_budget),
        }))
    }

    async fn progress(&mut self) -> Result<(bool, u64), OperatorError> {
        let (any_done, failed) = sqlx::query_as::<_, (bool, i64)>(sql!(
            "SELECT EXISTS (
                        SELECT 1
                        FROM rollout_campaign_items
                        WHERE campaign_id = $1
                          AND phase = $2),
                    (SELECT count(*)
                     FROM rollout_campaign_items
                     WHERE campaign_id = $1
                       AND phase = $3)"
        ))
        .bind(self.campaign_id)
        .bind(ItemPhase::Done.as_str())
        .bind(ItemPhase::Failed.as_str())
        .fetch_one((&mut *self.tx).into_sqlx())
        .await?;
        Ok((any_done, count(failed)))
    }

    async fn retry_failed(&mut self) -> Result<u64, OperatorError> {
        Ok(sqlx::query(sql!(
            "UPDATE rollout_campaign_items
             SET phase = $3,
                 attempts = 0
             WHERE campaign_id = $1
               AND phase = $2"
        ))
        .bind(self.campaign_id)
        .bind(ItemPhase::Failed.as_str())
        .bind(ItemPhase::Pending.as_str())
        .execute((&mut *self.tx).into_sqlx())
        .await?
        .rows_affected())
    }

    async fn in_flight(&mut self) -> Result<u64, OperatorError> {
        let in_flight = sqlx::query_scalar::<_, i64>(sql!(
            "SELECT count(*)
             FROM rollout_campaign_items
             WHERE campaign_id = $1
               AND phase = $2"
        ))
        .bind(self.campaign_id)
        .bind(ItemPhase::InFlight.as_str())
        .fetch_one((&mut *self.tx).into_sqlx())
        .await?;
        Ok(count(in_flight))
    }

    async fn write_phase(&mut self, phase: HeaderPhase) -> Result<u64, OperatorError> {
        let phase = CampaignPhase::from_queue(phase);
        Ok(write_phase(self.tx, self.campaign_id, phase, self.actor).await?)
    }
}

/// Pause a canary or rolling campaign: nothing new is leased, and items in
/// flight finish under their leases. Opens a transaction on `db`.
pub async fn pause_campaign(
    db: &Db,
    campaign_id: CampaignId,
    change: &PhaseChange,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut tx = db.begin().await?;
    let mut operating = Operating {
        tx: &mut tx,
        campaign_id,
        actor: change.actor,
    };
    let paused = pplx_space_rollout_queue::pause(&mut operating, change.expected_generation)
        .await
        .map(|generation| PhaseChanged {
            phase: CampaignPhase::Paused,
            generation,
            retried: 0,
            draining: 0,
        })
        // A closure's parameter is a pattern, so `|OperatorError(error)|`
        // unwraps the private wrapper in place.
        .map_err(|OperatorError(error)| error);
    end_transaction(tx, paused).await
}

/// Resume a paused campaign, or move a canary whose item is done on to
/// rolling. With `retry_failed`, failed items go back to pending first.
/// Opens a transaction on `db`.
pub async fn resume_campaign(
    db: &Db,
    campaign_id: CampaignId,
    change: &PhaseChange,
    retry_failed: bool,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut tx = db.begin().await?;
    let mut operating = Operating {
        tx: &mut tx,
        campaign_id,
        actor: change.actor,
    };
    let resumed =
        pplx_space_rollout_queue::resume(&mut operating, change.expected_generation, retry_failed)
            .await
            .map(|resumed| PhaseChanged {
                phase: CampaignPhase::from_queue(resumed.phase),
                generation: resumed.generation,
                retried: resumed.retried,
                draining: 0,
            })
            .map_err(|OperatorError(error)| error);
    end_transaction(tx, resumed).await
}

/// Abort an unfinished campaign (canary, rolling or paused). Opens a
/// transaction on `db`.
pub async fn abort_campaign(
    db: &Db,
    campaign_id: CampaignId,
    change: &PhaseChange,
) -> Result<PhaseChanged, ChangePhaseError> {
    let mut tx = db.begin().await?;
    let mut operating = Operating {
        tx: &mut tx,
        campaign_id,
        actor: change.actor,
    };
    let aborted = pplx_space_rollout_queue::abort(&mut operating, change.expected_generation)
        .await
        .map(|aborted| PhaseChanged {
            phase: CampaignPhase::Aborted,
            generation: aborted.generation,
            retried: 0,
            draining: aborted.draining,
        })
        .map_err(|OperatorError(error)| error);
    end_transaction(tx, aborted).await
}
