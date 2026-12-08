//! Durable `last_error` markers and leasing fences for partial-move receipts.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

use super::{Handoff, ItemOutcome, LeasedItem, lock_lease_handoff};
use crate::{CampaignId, CampaignKind, CampaignPhase, ItemError, ItemPhase};

pub(crate) const UNSTARTED_PREFIX: &str = "before fresh run started: ";
pub(crate) const STARTED_HOLD_PREFIX: &str = "after partial move: ";
pub(crate) const RUN_STARTED: &str = "run started";

pub(crate) fn strip_internal_prefixes(raw: &str) -> &str {
    let mut clean = raw;
    while let Some(rest) = clean
        .strip_prefix(UNSTARTED_PREFIX)
        .or_else(|| clean.strip_prefix(STARTED_HOLD_PREFIX))
    {
        clean = rest;
    }
    if clean == RUN_STARTED { "" } else { clean }
}

pub(crate) fn sanitized_outcome_str<'a>(raw: &'a str, fallback: &'a str) -> &'a str {
    let clean = strip_internal_prefixes(raw);
    if clean.is_empty() { fallback } else { clean }
}

pub(super) fn unstarted_release_error(outcome: &ItemOutcome) -> Option<ItemError> {
    let ItemOutcome::Release(error) = outcome else {
        return None;
    };
    let clean = sanitized_outcome_str(error.as_deref().unwrap_or("released"), "released");
    Some(ItemError::new(format!("{UNSTARTED_PREFIX}{clean}")))
}

pub(super) fn partial_move_error(outcome: &ItemOutcome) -> Option<ItemError> {
    let (error, fb) = match outcome {
        ItemOutcome::Done | ItemOutcome::Skipped(_) => return None,
        ItemOutcome::Failed(e) => (e, "failed"),
        ItemOutcome::Retry(e) => (e, "retry"),
        ItemOutcome::Release(e) => (e, "released"),
    };
    let clean = sanitized_outcome_str(error.as_deref().unwrap_or(fb), fb);
    Some(ItemError::new(format!("{STARTED_HOLD_PREFIX}{clean}")))
}

async fn lock_leasing_campaign_phase<C>(
    tx: &mut C,
    id: CampaignId,
    kind: Option<CampaignKind>,
) -> Result<Option<(String, CampaignPhase)>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let ks = kind.map(CampaignKind::as_str);
    let q0 = sql!(
        "SELECT kind, phase FROM runtime_upgrade_campaigns WHERE id = $1 AND ($2::text IS NULL OR kind = $2)"
    );
    let obs = sqlx::query_as::<_, (String, String)>(q0).bind(id).bind(ks);
    let Some((_, p)) = obs.fetch_optional((&mut *tx).into_sqlx()).await? else {
        return Ok(None);
    };
    let (rol, can) = (
        CampaignPhase::Rolling.as_str(),
        CampaignPhase::Canary.as_str(),
    );
    if p == rol {
        let qr = sql!(
            "SELECT kind FROM runtime_upgrade_campaigns WHERE id = $1 AND ($2::text IS NULL OR kind = $2) AND phase = $3 FOR SHARE"
        );
        let q = sqlx::query_scalar::<_, String>(qr)
            .bind(id)
            .bind(ks)
            .bind(rol);
        if let Some(k) = q.fetch_optional((&mut *tx).into_sqlx()).await? {
            return Ok(Some((k, CampaignPhase::Rolling)));
        }
    }
    if p == can || p == rol {
        let lp = [can, rol];
        let qc = sql!(
            "SELECT kind, phase FROM runtime_upgrade_campaigns WHERE id = $1 AND ($2::text IS NULL OR kind = $2) AND phase = ANY($3) FOR UPDATE"
        );
        let q = sqlx::query_as(qc).bind(id).bind(ks).bind(&lp[..]);
        let l: Option<(String, String)> = q.fetch_optional((&mut *tx).into_sqlx()).await?;
        return Ok(l.and_then(|(k, ph)| ph.parse::<CampaignPhase>().ok().map(|cp| (k, cp))));
    }
    Ok(None)
}

/// Lock `id` when leasing (`FOR UPDATE` in `canary`, `FOR SHARE` in `rolling`), held until `tx` ends. Pass an open transaction.
pub async fn lock_leasing_campaign<C>(
    tx: &mut C,
    id: CampaignId,
    k: CampaignKind,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    Ok(lock_leasing_campaign_phase(tx, id, Some(k))
        .await?
        .is_some())
}

/// Record inside `tx` that `item`'s live `in_flight` lease committed partial
/// progress, fenced by the campaign phase lock, handoff lock, `canary`
/// exclusivity, and `sandbox_memory_drops` single-drop finality. Pass an open
/// transaction.
pub async fn mark_leased_partial_move<C>(tx: &mut C, item: &LeasedItem) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let Some((lk, lp)) = lock_leasing_campaign_phase(&mut *tx, item.campaign_id, None).await?
    else {
        return Ok(false);
    };
    lock_lease_handoff(&mut *tx, item.subject_kind, Handoff::Renewal).await?;
    let q0 = sql!(
        "SELECT 1 FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_kind = $2 AND subject_id = $3 FOR UPDATE"
    );
    sqlx::query(q0)
        .bind(item.campaign_id)
        .bind(item.subject_kind.as_str())
        .bind(item.subject_id)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
    let active = [ItemPhase::InFlight.as_str(), ItemPhase::Pending.as_str()];
    let q = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET last_error = CASE WHEN last_error = $6 OR starts_with(last_error, $7) THEN last_error
             WHEN last_error IS NULL OR last_error = '' OR starts_with(last_error, $8) THEN $6 ELSE left($7 || last_error, $9) END
         WHERE campaign_id = $1 AND subject_kind = $2 AND subject_id = $3 AND phase = $4 AND lease_token = $5 AND lease_expires_at > clock_timestamp()
           AND (NOT $13 OR last_error IS NULL OR (last_error <> $6 AND NOT starts_with(last_error, $7)))
           AND (NOT $10 OR (NOT EXISTS (SELECT 1 FROM runtime_upgrade_items o WHERE o.campaign_id = $1 AND o.phase = $11 AND o.subject_id <> $3)
               AND NOT EXISTS (SELECT 1 FROM runtime_upgrade_items o WHERE o.campaign_id = $1 AND o.phase = ANY($12) AND o.subject_id <> $3
                                 AND o.last_error IS NOT NULL AND (o.last_error = $6 OR starts_with(o.last_error, $7)))))"
    ));
    let n = q
        .bind(item.campaign_id)
        .bind(item.subject_kind.as_str())
        .bind(item.subject_id)
        .bind(ItemPhase::InFlight.as_str())
        .bind(item.lease_token)
        .bind(RUN_STARTED)
        .bind(STARTED_HOLD_PREFIX)
        .bind(UNSTARTED_PREFIX)
        .bind(ItemError::MAX_CHARS as i32)
        .bind(lp == CampaignPhase::Canary)
        .bind(ItemPhase::Done.as_str())
        .bind(&active[..])
        .bind(lk == CampaignKind::SandboxMemoryDrops.as_str())
        .execute((&mut *tx).into_sqlx())
        .await?
        .rows_affected();
    Ok(n == 1)
}

/// Whether `item`'s active `in_flight` lease carries a committed partial-move receipt.
pub async fn leased_partial_move_recorded(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<Option<bool>, DbError> {
    let q = sql!(
        "SELECT last_error FROM runtime_upgrade_items WHERE campaign_id = $1 AND subject_kind = $2 AND subject_id = $3 AND phase = $4 AND lease_token = $5"
    );
    let row = sqlx::query_as::<_, (Option<String>,)>(q)
        .bind(item.campaign_id)
        .bind(item.subject_kind.as_str())
        .bind(item.subject_id)
        .bind(ItemPhase::InFlight.as_str())
        .bind(item.lease_token)
        .fetch_optional(executor.into_sqlx())
        .await?;
    Ok(row.map(|(e,)| {
        e.as_deref()
            .is_some_and(|s| s == RUN_STARTED || s.starts_with(STARTED_HOLD_PREFIX))
    }))
}
