//! Durable `last_error` markers and leasing fences for partial-move receipts.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

use super::{Handoff, ItemOutcome, LeasedItem, lock_lease_handoff};
use crate::{CampaignId, CampaignKind, CampaignPhase, ItemError, ItemPhase};

pub(crate) const UNSTARTED_PREFIX: &str = "before fresh run started: ";
pub(crate) const STARTED_HOLD_PREFIX: &str = "after partial move: ";
pub(crate) const RUN_STARTED: &str = "run started";
pub(crate) const TARGET_STARTING: &str = "while starting on target";
pub(crate) const TARGET_STARTING_PREFIX: &str = "while starting on target: ";
pub(crate) const TARGET_START_SETTLED: &str = "after target start settled";
pub(crate) const TARGET_START_SETTLED_PREFIX: &str = "after target start settled: ";
pub(crate) const TARGET_START_FAILED_CLEANUP_PREFIX: &str =
    "while cleaning up failed target start: ";
pub(crate) const TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX: &str =
    "while cleaning up failed target start recovery: ";
pub(crate) const TARGET_RECEIPT_EXACT: &[&str] = &[
    TARGET_STARTING,
    TARGET_START_SETTLED,
    "after partial move: while starting on target",
    "after partial move: after target start settled",
];
pub(crate) const TARGET_RECEIPT_PREFIXES: &[&str] = &[
    TARGET_STARTING_PREFIX,
    TARGET_START_SETTLED_PREFIX,
    TARGET_START_FAILED_CLEANUP_PREFIX,
    TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX,
    "after partial move: while starting on target: ",
    "after partial move: after target start settled: ",
    "after partial move: while cleaning up failed target start: ",
    "after partial move: while cleaning up failed target start recovery: ",
];
pub(crate) const NODELESS_RECEIPT_EXACT: &[&str] = &[
    TARGET_START_SETTLED,
    "after partial move: after target start settled",
];
pub(crate) const NODELESS_RECEIPT_PREFIXES: &[&str] = &[
    TARGET_START_SETTLED_PREFIX,
    TARGET_START_FAILED_CLEANUP_PREFIX,
    TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX,
    "after partial move: after target start settled: ",
    "after partial move: while cleaning up failed target start: ",
    "after partial move: while cleaning up failed target start recovery: ",
];
pub(crate) const STARTING_RECEIPT_EXACT: &[&str] = &[
    TARGET_STARTING,
    "after partial move: while starting on target",
];
pub(crate) const STARTING_RECEIPT_PREFIXES: &[&str] = &[
    TARGET_STARTING_PREFIX,
    "after partial move: while starting on target: ",
];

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

async fn lock_partial_move_campaign_phase<C>(
    tx: &mut C,
    id: CampaignId,
) -> Result<Option<(String, CampaignPhase)>, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let (rol, can, pau) = (
        CampaignPhase::Rolling.as_str(),
        CampaignPhase::Canary.as_str(),
        CampaignPhase::Paused.as_str(),
    );
    let p: Option<String> = sqlx::query_scalar(sql!(
        "SELECT phase FROM runtime_upgrade_campaigns WHERE id = $1"
    ))
    .bind(id)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    let Some(p) = p else { return Ok(None) };
    if p == rol
        && let Some(k) = sqlx::query_scalar::<_, String>(sql!(
            "SELECT kind FROM runtime_upgrade_campaigns WHERE id = $1 AND phase = $2 FOR SHARE"
        ))
        .bind(id)
        .bind(rol)
        .fetch_optional((&mut *tx).into_sqlx())
        .await?
    {
        return Ok(Some((k, CampaignPhase::Rolling)));
    }
    if p == can || p == rol || p == pau {
        let lp = [can, rol, pau];
        let l: Option<(String, String)> = sqlx::query_as(sql!(
            "SELECT kind, phase FROM runtime_upgrade_campaigns WHERE id = $1 AND phase = ANY($2) FOR UPDATE"
        ))
        .bind(id)
        .bind(&lp[..])
        .fetch_optional((&mut *tx).into_sqlx())
        .await?;
        return Ok(l.and_then(|(k, ph)| ph.parse::<CampaignPhase>().ok().map(|cp| (k, cp))));
    }
    Ok(None)
}

/// Record inside `tx` that `item`'s live `in_flight` lease committed partial
/// progress, fenced by the campaign phase lock, handoff lock, `canary`
/// exclusivity, and `sandbox_memory_drops` single-drop finality. Pass an open
/// transaction.
pub async fn mark_leased_partial_move<C>(tx: &mut C, item: &LeasedItem) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let Some((lk, lp)) = lock_partial_move_campaign_phase(&mut *tx, item.campaign_id).await? else {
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
    // O(1) PK fast path: once this lease already carries a partial-move receipt,
    // skip the redundant UPDATE and pending-receipt scan (except single-drop finality
    // refusal). Evaluated after FOR UPDATE so lease expiry is fenced across lock waits.
    // In canary, still check that no sibling finished Done or holds an in-flight receipt,
    // without deadlocking against another pending rolling receipt.
    let row: Option<(bool, Option<bool>)> = sqlx::query_as(sql!(
        "SELECT started, (last_error = $4 OR starts_with(last_error, $5))
         FROM runtime_upgrade_items
         WHERE campaign_id = $1 AND subject_kind = $2 AND subject_id = $3
           AND phase = $6 AND lease_token = $7 AND lease_expires_at > clock_timestamp()"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(RUN_STARTED)
    .bind(STARTED_HOLD_PREFIX)
    .bind(ItemPhase::InFlight.as_str())
    .bind(item.lease_token)
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    let Some((started, has_receipt)) = row else {
        return Ok(false);
    };
    if started && has_receipt == Some(true) {
        if lk == CampaignKind::SandboxMemoryDrops.as_str() {
            return Ok(false);
        }
        if lp != CampaignPhase::Canary {
            return Ok(true);
        }
        let ok: bool = sqlx::query_scalar(sql!(
            "SELECT NOT EXISTS (SELECT 1 FROM runtime_upgrade_items o WHERE o.campaign_id = $1 AND o.phase = $3 AND o.subject_id <> $2)
                AND NOT EXISTS (SELECT 1 FROM runtime_upgrade_items o WHERE o.campaign_id = $1 AND o.phase = $4 AND o.subject_id <> $2
                                AND o.last_error IS NOT NULL AND (o.last_error = $5 OR starts_with(o.last_error, $6)
                                    OR o.last_error = ANY($7) OR EXISTS (SELECT 1 FROM unnest($8::text[]) p WHERE starts_with(o.last_error, p))))"
        ))
        .bind(item.campaign_id)
        .bind(item.subject_id)
        .bind(ItemPhase::Done.as_str())
        .bind(ItemPhase::InFlight.as_str())
        .bind(RUN_STARTED)
        .bind(STARTED_HOLD_PREFIX)
        .bind(TARGET_RECEIPT_EXACT)
        .bind(TARGET_RECEIPT_PREFIXES)
        .fetch_one((&mut *tx).into_sqlx())
        .await?;
        return Ok(ok);
    }
    let q = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE WHEN last_error = $6 OR starts_with(last_error, $7) THEN last_error
             WHEN last_error IS NULL OR last_error = '' OR starts_with(last_error, $8) THEN $6 ELSE left($7 || last_error, $9) END
         WHERE campaign_id = $1 AND subject_kind = $2 AND subject_id = $3 AND phase = $4 AND lease_token = $5 AND lease_expires_at > clock_timestamp()
           AND (NOT $13 OR last_error IS NULL OR (last_error <> $6 AND NOT starts_with(last_error, $7)))
           AND (NOT $10 OR (NOT EXISTS (SELECT 1 FROM runtime_upgrade_items o WHERE o.campaign_id = $1 AND o.phase = $11 AND o.subject_id <> $3)
               AND NOT EXISTS (SELECT 1 FROM runtime_upgrade_items o WHERE o.campaign_id = $1 AND o.phase = $12 AND o.subject_id <> $3
                                 AND o.last_error IS NOT NULL AND (o.last_error = $6 OR starts_with(o.last_error, $7)
                                     OR o.last_error = ANY($14) OR EXISTS (SELECT 1 FROM unnest($15::text[]) p WHERE starts_with(o.last_error, p))))
               AND NOT EXISTS (SELECT 1 FROM runtime_upgrade_items o WHERE o.campaign_id = $1 AND o.phase = $4 AND o.subject_id <> $3
                                 AND o.last_error IS NOT NULL AND (o.last_error = $6 OR starts_with(o.last_error, $7)
                                     OR o.last_error = ANY($14) OR EXISTS (SELECT 1 FROM unnest($15::text[]) p WHERE starts_with(o.last_error, p))))))"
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
        .bind(ItemPhase::Pending.as_str())
        .bind(lk == CampaignKind::SandboxMemoryDrops.as_str())
        .bind(TARGET_RECEIPT_EXACT)
        .bind(TARGET_RECEIPT_PREFIXES)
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
        e.as_deref().is_some_and(|s| {
            s == RUN_STARTED
                || s.starts_with(STARTED_HOLD_PREFIX)
                || TARGET_RECEIPT_EXACT.contains(&s)
                || TARGET_RECEIPT_PREFIXES.iter().any(|p| s.starts_with(p))
        })
    }))
}
