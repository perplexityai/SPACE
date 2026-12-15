//! Campaign phase changes the reconciler makes on its own: pausing at the
//! failure budget and completing a drained campaign. Operator changes are in
//! [`crate::operator`].
//!
//! Each verb locks the campaign row before it reads the items, in a
//! statement of its own: a single `UPDATE` would read them from a snapshot
//! taken before it waited for the lock. Each only moves a campaign from a
//! phase it checked under the lock, so a phase an operator wrote first wins.
//! The schema's trigger raises the generation in the same statement. Both
//! run the steps of [`pplx_space_rollout_queue::pause_if_over_budget`] and
//! [`pplx_space_rollout_queue::complete_if_drained`] on these tables.

use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_rollout_queue::{Drain, FailedItems, Leasing, PhaseStore};
use pplx_space_sql_locator::sql;

use crate::{CampaignId, CampaignPhase, ItemPhase, count, end_transaction};

/// Pause `campaign_id` if it's leasing (canary or rolling) and its failed
/// items have reached its failure budget. `true` when this call paused it.
/// Opens a transaction on `db`.
pub async fn pause_if_over_budget(db: &Db, campaign_id: CampaignId) -> Result<bool, DbError> {
    let mut tx = db.begin().await?;
    let mut reconciling = Reconciling {
        tx: &mut tx,
        campaign_id,
    };
    let paused = pplx_space_rollout_queue::pause_if_over_budget(&mut reconciling).await;
    end_transaction(tx, paused).await
}

/// Complete `campaign_id` if it's leasing, no item is pending or in flight,
/// and its failed items haven't reached its failure budget. A canary with a
/// done item waits for the operator instead. Skipped items don't hold a
/// campaign open. The caller decides when no more subjects will arrive.
/// `true` when this call completed the campaign. Opens a transaction on
/// `db`.
pub async fn complete_if_drained(db: &Db, campaign_id: CampaignId) -> Result<bool, DbError> {
    let mut tx = db.begin().await?;
    let mut reconciling = Reconciling {
        tx: &mut tx,
        campaign_id,
    };
    let completed = pplx_space_rollout_queue::complete_if_drained(&mut reconciling).await;
    end_transaction(tx, completed).await
}

/// How many of `campaign_id`'s items have failed.
pub(crate) async fn count_failed(tx: &mut Tx<'_>, campaign_id: CampaignId) -> Result<u64, DbError> {
    let failed = sqlx::query_scalar::<_, i64>(sql!(
        "SELECT count(*)
         FROM rollout_campaign_items
         WHERE campaign_id = $1
           AND phase = $2"
    ))
    .bind(campaign_id)
    .bind(ItemPhase::Failed.as_str())
    .fetch_one(tx.into_sqlx())
    .await?;
    Ok(count(failed))
}

/// [`pause_if_over_budget`]'s and [`complete_if_drained`]'s steps.
struct Reconciling<'c, 't> {
    tx: &'c mut Tx<'t>,
    campaign_id: CampaignId,
}

impl FailedItems for Reconciling<'_, '_> {
    type Error = DbError;

    async fn failed(&mut self) -> Result<u64, DbError> {
        count_failed(self.tx, self.campaign_id).await
    }
}

impl PhaseStore for Reconciling<'_, '_> {
    async fn lock_leasing(&mut self) -> Result<Option<Leasing>, DbError> {
        let locked = sqlx::query_as::<_, (i64, bool)>(sql!(
            "SELECT failure_budget, phase = $3
             FROM rollout_campaigns
             WHERE id = $1
               AND phase = ANY($2)
             FOR UPDATE"
        ))
        .bind(self.campaign_id)
        .bind(CampaignPhase::leasing())
        .bind(CampaignPhase::Canary.as_str())
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await?;
        Ok(locked.map(|(failure_budget, canary)| Leasing {
            canary,
            failure_budget: count(failure_budget),
        }))
    }

    async fn drain(&mut self) -> Result<Drain, DbError> {
        // Each reads only its phases' range of the (campaign_id, phase,
        // subject_id) index.
        let (open, failed, any_done) = sqlx::query_as::<_, (bool, i64, bool)>(sql!(
            "SELECT EXISTS (
                        SELECT 1
                        FROM rollout_campaign_items
                        WHERE campaign_id = $1
                          AND phase = ANY(ARRAY[$2, $3])),
                    (SELECT count(*)
                     FROM rollout_campaign_items
                     WHERE campaign_id = $1
                       AND phase = $4),
                    EXISTS (
                        SELECT 1
                        FROM rollout_campaign_items
                        WHERE campaign_id = $1
                          AND phase = $5)"
        ))
        .bind(self.campaign_id)
        .bind(ItemPhase::Pending.as_str())
        .bind(ItemPhase::InFlight.as_str())
        .bind(ItemPhase::Failed.as_str())
        .bind(ItemPhase::Done.as_str())
        .fetch_one((&mut *self.tx).into_sqlx())
        .await?;
        Ok(Drain {
            open,
            failed: count(failed),
            any_done,
        })
    }

    async fn write_paused(&mut self) -> Result<(), DbError> {
        crate::operator::write_phase(self.tx, self.campaign_id, CampaignPhase::Paused, None)
            .await
            .map(drop)
    }

    async fn write_completed(&mut self) -> Result<bool, DbError> {
        crate::operator::write_phase(self.tx, self.campaign_id, CampaignPhase::Completed, None)
            .await?;
        Ok(true)
    }
}
