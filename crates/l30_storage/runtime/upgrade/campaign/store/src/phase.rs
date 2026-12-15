//! Campaign phase changes the reconciler makes on its own: pausing at the
//! failure budget and completing a drained campaign. Operator changes are in
//! [`crate::admin`].
//!
//! Each verb locks the campaign row before it writes, in the down
//! migration's order, only moves a campaign from the phase it checked, so a
//! phase an operator wrote first wins. The schema's trigger raises the
//! generation in the same statement. Both run the steps of
//! [`pplx_space_rollout_queue::pause_if_over_budget`] and
//! [`pplx_space_rollout_queue::complete_if_drained`] on these tables.

use std::future::Future;
use std::sync::LazyLock;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_postgres_pool::{Db, DbError, Executor, Tx};
use pplx_space_rollout_queue::{Drain, FailedItems, Leasing, PhaseStore};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sandbox_teardown::observed_states::publish_carries_execution;
use pplx_space_sql_locator::sql;

use crate::items::receipts::{
    RUN_STARTED, STARTED_HOLD_PREFIX, TARGET_START_FAILED_CLEANUP_PREFIX,
    TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX, TARGET_START_SETTLED, TARGET_START_SETTLED_PREFIX,
    TARGET_STARTING, TARGET_STARTING_PREFIX, UNSTARTED_PREFIX,
};
use crate::{CampaignId, CampaignKind, CampaignPhase, ItemPhase, end_transaction};

/// Evidence checked under the campaign row lock before writing `phase = 'completed'`.
pub trait CompletionGate: Send {
    type Error: From<DbError>;
    fn allow_completion<'a, 'tx>(
        &'a mut self,
        tx: &'a mut Tx<'tx>,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;
}

struct NoGate;
impl CompletionGate for NoGate {
    type Error = DbError;
    async fn allow_completion(&mut self, _: &mut Tx<'_>) -> Result<bool, DbError> {
        Ok(true)
    }
}

/// Pause `campaign_id` if it's leasing (canary or rolling) and its failed
/// items have reached its failure budget. `true` when this call paused it.
///
/// Locks the campaign row before counting the failed items, in a statement of
/// its own. A single `UPDATE` would count them from a snapshot taken before it
/// waited for the lock: Postgres rechecks the campaign row it waited on, but
/// not the items, so a resume that returned the failures to pending while it
/// waited would be paused again on the failures it just cleared. Opens a
/// transaction on `db`.
pub async fn pause_if_over_budget(db: &Db, campaign_id: CampaignId) -> Result<bool, DbError> {
    let mut tx = db.begin().await?;
    let mut gate = NoGate;
    let mut reconciling = Reconciling {
        tx: &mut tx,
        campaign_id,
        expected_generation: None,
        gate: &mut gate,
    };
    let paused = pplx_space_rollout_queue::pause_if_over_budget(&mut reconciling).await;
    end_transaction(tx, paused).await
}

/// A pinned node-paced canary subject blocked on an unready worker past its
/// recovery deadline.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BlockedCanary {
    pub subject_id: uuid::Uuid,
    pub node_id: NodeId,
    pub last_error: Option<String>,
    pub reason: &'static str,
}

static BLOCKED_CANARY_PROBE: LazyLock<String> = LazyLock::new(|| {
    let evidence = pplx_space_node_status_store::environment_evidence("nss");
    let evidence2 = pplx_space_node_status_store::environment_evidence("nss2");
    let published = publish_carries_execution("o");
    let published2 = publish_carries_execution("o2");
    const HOLD_REST: usize = STARTED_HOLD_PREFIX.len() + 1;
    let eb = format!(
        "(CASE WHEN starts_with(i.last_error, '{STARTED_HOLD_PREFIX}') THEN substr(i.last_error, {HOLD_REST}) ELSE i.last_error END)"
    );
    let eb2 = format!(
        "(CASE WHEN starts_with(r.last_error, '{STARTED_HOLD_PREFIX}') THEN substr(r.last_error, {HOLD_REST}) ELSE r.last_error END)"
    );
    sql!(format!(
        "SELECT i.subject_id, o.node_id, i.last_error
         FROM runtime_upgrade_items i
         JOIN sandbox_observed_states o ON o.sandbox_id = i.subject_id
         LEFT JOIN node_status_snapshots nss ON nss.node_id = o.node_id
         WHERE i.campaign_id = $1 AND i.phase = $2 AND i.started = TRUE
           AND CASE WHEN i.last_error IS NULL OR starts_with(i.last_error, '{UNSTARTED_PREFIX}') THEN FALSE
                    WHEN i.attempts > 0 OR i.last_error = '{RUN_STARTED}' OR starts_with(i.last_error, '{STARTED_HOLD_PREFIX}')
                      OR i.last_error = $5 OR starts_with(i.last_error, $6) OR i.last_error = $7 OR starts_with(i.last_error, $8)
                      OR starts_with(i.last_error, $11) OR starts_with(i.last_error, $12) THEN TRUE ELSE FALSE END
           AND i.updated_at <= clock_timestamp() - make_interval(secs => $3)
           AND NOT (nss.reachable IS TRUE AND {evidence})
           AND NOT ($4 AND (
               COALESCE({eb} = $5 OR starts_with({eb}, $6) OR starts_with({eb}, $11) OR starts_with({eb}, $12), FALSE)
               OR (COALESCE({eb} = $7 OR starts_with({eb}, $8), FALSE)
                   AND NOT EXISTS (SELECT 1 FROM sandboxes s_ro WHERE s_ro.id = i.subject_id
                       AND NOT (s_ro.lifecycle = ANY($13) OR (s_ro.lifecycle = ANY($10) AND o.sandbox_id IS NOT NULL AND {published} AND o.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $9))))))
           AND NOT EXISTS (
               SELECT 1 FROM runtime_upgrade_items r
               LEFT JOIN sandbox_observed_states o2 ON o2.sandbox_id = r.subject_id
               LEFT JOIN node_status_snapshots nss2 ON nss2.node_id = o2.node_id
               WHERE r.campaign_id = $1 AND r.phase = $2 AND r.started = TRUE
                 AND CASE WHEN r.last_error IS NULL OR starts_with(r.last_error, '{UNSTARTED_PREFIX}') THEN FALSE
                          WHEN r.attempts > 0 OR r.last_error = '{RUN_STARTED}' OR starts_with(r.last_error, '{STARTED_HOLD_PREFIX}')
                            OR r.last_error = $5 OR starts_with(r.last_error, $6) OR r.last_error = $7 OR starts_with(r.last_error, $8)
                            OR starts_with(r.last_error, $11) OR starts_with(r.last_error, $12) THEN TRUE ELSE FALSE END
                 AND (o2.node_id IS NULL OR (nss2.reachable IS TRUE AND {evidence2})
                      OR ($4 AND (
                          COALESCE({eb2} = $5 OR starts_with({eb2}, $6) OR starts_with({eb2}, $11) OR starts_with({eb2}, $12), FALSE)
                          OR (COALESCE({eb2} = $7 OR starts_with({eb2}, $8), FALSE)
                              AND NOT EXISTS (SELECT 1 FROM sandboxes s_ro2 WHERE s_ro2.id = r.subject_id
                                  AND NOT (s_ro2.lifecycle = ANY($13) OR (s_ro2.lifecycle = ANY($10) AND o2.sandbox_id IS NOT NULL AND {published2} AND o2.execution_metadata ->> 'environment' IS NOT DISTINCT FROM $9))))))))
         ORDER BY i.subject_id LIMIT 1"
    ))
});

/// Pause a node-paced `canary` campaign when its pinned pending item's
/// `updated_at` is at least `deadline` old while its worker is currently
/// unready and no other valid started pending subject is ready or detached
/// (with no in-flight or completed canary item).
pub async fn pause_if_canary_blocked(
    db: &Db,
    campaign_id: CampaignId,
    deadline: Duration,
) -> Result<Option<BlockedCanary>, DbError> {
    let mut tx = db.begin().await?;
    let res = async {
        let Some((kind_str, to_env)) = sqlx::query_as::<_, (String, String)>(sql!(
            "SELECT kind, to_environment_ref
             FROM runtime_upgrade_campaigns
             WHERE id = $1 AND phase = $2
             FOR UPDATE"
        ))
        .bind(campaign_id)
        .bind(CampaignPhase::Canary.as_str())
        .fetch_optional((&mut tx).into_sqlx())
        .await?
        else {
            return Ok(None);
        };
        let Ok(kind) = kind_str.parse::<CampaignKind>() else {
            return Ok(None);
        };
        if !kind.paces_per_node() {
            return Ok(None);
        }
        let has_active_or_done: bool = sqlx::query_scalar(sql!(
            "SELECT EXISTS (
                 SELECT 1 FROM runtime_upgrade_items
                 WHERE campaign_id = $1 AND phase = ANY(ARRAY[$2, $3])
                 LIMIT 1
             )"
        ))
        .bind(campaign_id)
        .bind(ItemPhase::InFlight.as_str())
        .bind(ItemPhase::Done.as_str())
        .fetch_one((&mut tx).into_sqlx())
        .await?;
        if has_active_or_done {
            return Ok(None);
        }
        let running = [
            SandboxLifecycle::Started.as_str(),
            SandboxLifecycle::Paused.as_str(),
        ];
        let terminal = [
            SandboxLifecycle::Failed.as_str(),
            SandboxLifecycle::Quarantined.as_str(),
        ];
        let is_force_restarts = kind == CampaignKind::SandboxForceRestarts;
        let Some((subject_id, node_id, last_error)) =
            sqlx::query_as::<_, (uuid::Uuid, NodeId, Option<String>)>(sqlx::AssertSqlSafe(
                BLOCKED_CANARY_PROBE.as_str(),
            ))
            .bind(campaign_id)
            .bind(ItemPhase::Pending.as_str())
            .bind(deadline.as_secs_f64())
            .bind(is_force_restarts)
            .bind(TARGET_START_SETTLED)
            .bind(TARGET_START_SETTLED_PREFIX)
            .bind(TARGET_STARTING)
            .bind(TARGET_STARTING_PREFIX)
            .bind(to_env)
            .bind(&running[..])
            .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
            .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
            .bind(&terminal[..])
            .fetch_optional((&mut tx).into_sqlx())
            .await?
        else {
            return Ok(None);
        };
        let paused = sqlx::query(sql!(
            "UPDATE runtime_upgrade_campaigns
             SET phase = $2, updated_by_user_id = NULL
             WHERE id = $1 AND phase = $3"
        ))
        .bind(campaign_id)
        .bind(CampaignPhase::Paused.as_str())
        .bind(CampaignPhase::Canary.as_str())
        .execute((&mut tx).into_sqlx())
        .await?
        .rows_affected();
        if paused == 0 {
            return Ok(None);
        }
        Ok(Some(BlockedCanary {
            subject_id,
            node_id,
            last_error,
            reason: "pinned canary subject blocked on unreachable worker past recovery deadline",
        }))
    }
    .await;
    end_transaction(tx, res).await
}

/// Complete `campaign_id` if it's rolling, no item is pending or in flight,
/// and its failed items haven't reached its failure budget: a campaign over
/// its budget is the operator's to look at, so it pauses rather than
/// completes. A canary completes the same way while none of its items is
/// done: there's no successful upgrade for an operator to judge, and it
/// would otherwise wait for a resume that its own rule refuses. Like a
/// rolling campaign, it can complete with failed items under its budget,
/// which its item counts show. A canary with a done item waits for the
/// operator.
///
/// Skipped items don't hold a campaign open. A subject skipped for a passing
/// reason is pending again once its driver finds it on the source
/// ([`crate::insert_pending`]), which the caller must make sure happens
/// first: the reconciler completes only after a pass during which nothing
/// was pending, in flight or leased.
///
/// The caller decides when no more subjects will arrive, which for the
/// reconciler is the end of a whole pass of its driver's subjects. `true`
/// when this call completed the campaign.
///
/// Locks the campaign row before reading its items, in a statement of its
/// own: a single `UPDATE` would read the items from a snapshot taken before
/// it waited for the lock, and could complete a campaign under items that
/// [`crate::insert_pending`] committed meanwhile. That holds at `READ
/// COMMITTED`, Postgres's default, where each statement takes a new
/// snapshot; `db.begin()` sets no isolation level of its own. Opens a
/// transaction on `db`.
pub async fn complete_if_drained(db: &Db, campaign_id: CampaignId) -> Result<bool, DbError> {
    complete_if_drained_in(db, campaign_id, None, &mut NoGate).await
}

/// [`complete_if_drained`] gated by `expected_generation` and `gate` under the campaign row lock.
pub async fn complete_if_drained_when<G: CompletionGate>(
    db: &Db,
    campaign_id: CampaignId,
    expected_generation: u64,
    gate: &mut G,
) -> Result<bool, G::Error> {
    complete_if_drained_in(db, campaign_id, Some(expected_generation), gate).await
}

async fn complete_if_drained_in<G: CompletionGate>(
    db: &Db,
    campaign_id: CampaignId,
    expected_generation: Option<u64>,
    gate: &mut G,
) -> Result<bool, G::Error> {
    let mut tx = db.begin().await?;
    let mut reconciling = Reconciling {
        tx: &mut tx,
        campaign_id,
        expected_generation,
        gate,
    };
    let completed = pplx_space_rollout_queue::complete_if_drained(&mut reconciling).await;
    end_transaction(tx, completed).await
}

/// How many of `campaign_id`'s items have failed.
pub(crate) async fn count_failed(tx: &mut Tx<'_>, campaign_id: CampaignId) -> Result<u64, DbError> {
    let failed = sqlx::query_scalar::<_, i64>(sql!(
        "SELECT count(*)
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
           AND phase = $2"
    ))
    .bind(campaign_id)
    .bind(ItemPhase::Failed.as_str())
    .fetch_one(tx.into_sqlx())
    .await?;
    // count(*) is never negative.
    Ok(u64::try_from(failed).unwrap_or(0))
}

/// [`pause_if_over_budget`]'s and [`complete_if_drained`]'s steps.
struct Reconciling<'c, 't, G = NoGate> {
    tx: &'c mut Tx<'t>,
    campaign_id: CampaignId,
    expected_generation: Option<u64>,
    gate: &'c mut G,
}

impl<G: CompletionGate + Send> FailedItems for Reconciling<'_, '_, G> {
    type Error = G::Error;

    async fn failed(&mut self) -> Result<u64, G::Error> {
        Ok(count_failed(&mut *self.tx, self.campaign_id).await?)
    }
}

impl<G: CompletionGate + Send> PhaseStore for Reconciling<'_, '_, G> {
    async fn lock_leasing(&mut self) -> Result<Option<Leasing>, G::Error> {
        let leasing: Vec<&str> = CampaignPhase::ALL
            .iter()
            .filter(|phase| phase.leases())
            .map(|phase| phase.as_str())
            .collect();
        let locked = sqlx::query_as::<_, (i64, bool, i64)>(sql!(
            "SELECT failure_budget, phase = $3, generation
             FROM runtime_upgrade_campaigns
             WHERE id = $1
               AND phase = ANY($2)
             FOR UPDATE"
        ))
        .bind(self.campaign_id)
        .bind(&leasing)
        .bind(CampaignPhase::Canary.as_str())
        .fetch_optional((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        let Some((failure_budget, canary, generation)) = locked else {
            return Ok(None);
        };
        if let Some(expected) = self.expected_generation
            && u64::try_from(generation).ok() != Some(expected)
        {
            return Ok(None);
        }
        Ok(Some(Leasing {
            canary,
            // The schema keeps it at least 1.
            failure_budget: u64::try_from(failure_budget).unwrap_or(0),
        }))
    }

    async fn drain(&mut self) -> Result<Drain, G::Error> {
        let open: Vec<&str> = [ItemPhase::Pending, ItemPhase::InFlight]
            .iter()
            .map(|phase| phase.as_str())
            .collect();
        // Each reads only its phases' range of the (campaign_id, phase)
        // index.
        let (open, failed, any_done) = sqlx::query_as::<_, (bool, i64, bool)>(sql!(
            "SELECT EXISTS (
                        SELECT 1
                        FROM runtime_upgrade_items
                        WHERE campaign_id = $1
                          AND phase = ANY($2)),
                    (SELECT count(*)
                     FROM runtime_upgrade_items
                     WHERE campaign_id = $1
                       AND phase = $3),
                    EXISTS (
                        SELECT 1
                        FROM runtime_upgrade_items
                        WHERE campaign_id = $1
                          AND phase = $4)"
        ))
        .bind(self.campaign_id)
        .bind(&open)
        .bind(ItemPhase::Failed.as_str())
        .bind(ItemPhase::Done.as_str())
        .fetch_one((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        Ok(Drain {
            open,
            // count(*) is never negative.
            failed: u64::try_from(failed).unwrap_or(0),
            any_done,
        })
    }

    async fn write_paused(&mut self) -> Result<(), G::Error> {
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_campaigns
             SET phase = $2,
                 updated_by_user_id = NULL
             WHERE id = $1"
        ))
        .bind(self.campaign_id)
        .bind(CampaignPhase::Paused.as_str())
        .execute((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        Ok(())
    }

    async fn write_completed(&mut self) -> Result<bool, G::Error> {
        if !self.gate.allow_completion(&mut *self.tx).await? {
            return Ok(false);
        }
        sqlx::query(sql!(
            "UPDATE runtime_upgrade_campaigns
             SET phase = $2,
                 finished_at = clock_timestamp(),
                 updated_by_user_id = NULL
             WHERE id = $1"
        ))
        .bind(self.campaign_id)
        .bind(CampaignPhase::Completed.as_str())
        .execute((&mut *self.tx).into_sqlx())
        .await
        .map_err(DbError::from)?;
        Ok(true)
    }
}
