//! Durable `last_error` markers and leasing fences for partial-move and
//! `sandbox_force_restarts` receipts.
//!
//! All receipt marker constants and classification live in this module so
//! callers interact through typed store verbs rather than raw `last_error`
//! prefix parsing. Replacing the underlying `last_error` marker storage across
//! `items/candidates.rs`, `sandboxes/pending_target.rs`, `admin.rs`, and
//! `items.rs` with dedicated schema-backed receipt columns is deferred to a
//! standalone migration slice so this slice stays within its scope envelope and
//! avoids conflicting with in-flight candidate-planning queries.

use pplx_space_postgres_pool::{DbError, Executor};
use pplx_space_sql_locator::sql;

use super::{Handoff, ItemOutcome, LeasedItem, lock_lease_handoff};
use crate::{CampaignId, CampaignKind, CampaignPhase, ItemError, ItemPhase, SubjectKind};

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
pub(crate) const TARGET_START_FAILED_PREFIX: &str = "after target start failed: ";
pub(crate) const TARGET_START_FAILED_RECOVERY_PREFIX: &str = "after target start recovery failed: ";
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

pub(super) struct ForceRestartOutcomeErrors {
    pub(super) started: Option<ItemError>,
    pub(super) unstarted: Option<ItemError>,
    pub(super) target_starting: Option<ItemError>,
}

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

fn strip_force_restart_prefixes<'a>(raw: &'a str, fallback: &'a str) -> &'a str {
    let mut clean = raw;
    while let Some(rest) = clean
        .strip_prefix(UNSTARTED_PREFIX)
        .or_else(|| clean.strip_prefix(STARTED_HOLD_PREFIX))
        .or_else(|| clean.strip_prefix(TARGET_STARTING_PREFIX))
        .or_else(|| clean.strip_prefix(TARGET_START_SETTLED_PREFIX))
        .or_else(|| clean.strip_prefix(TARGET_START_FAILED_CLEANUP_PREFIX))
        .or_else(|| clean.strip_prefix(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX))
        .or_else(|| clean.strip_prefix(TARGET_START_FAILED_PREFIX))
        .or_else(|| clean.strip_prefix(TARGET_START_FAILED_RECOVERY_PREFIX))
    {
        clean = rest;
    }
    if clean.is_empty()
        || clean == RUN_STARTED
        || clean == TARGET_START_SETTLED
        || clean == TARGET_STARTING
    {
        fallback
    } else {
        clean
    }
}

pub(crate) fn sanitized_outcome_str<'a>(raw: &'a str, fallback: &'a str) -> &'a str {
    let clean = strip_internal_prefixes(raw);
    if clean.is_empty() { fallback } else { clean }
}

pub(super) fn force_restart_errors(outcome: &ItemOutcome) -> ForceRestartOutcomeErrors {
    match outcome {
        ItemOutcome::Done => ForceRestartOutcomeErrors {
            started: None,
            unstarted: None,
            target_starting: None,
        },
        ItemOutcome::Skipped(error) => ForceRestartOutcomeErrors {
            started: Some(error.clone()),
            unstarted: Some(error.clone()),
            target_starting: None,
        },
        ItemOutcome::Failed(error) => non_terminal_force_restart_errors(error, "failed"),
        ItemOutcome::Retry(error) => non_terminal_force_restart_errors(error, "retry"),
        ItemOutcome::Release(error) => non_terminal_force_restart_errors(error, "released"),
    }
}

fn non_terminal_force_restart_errors(
    error: &ItemError,
    fallback: &str,
) -> ForceRestartOutcomeErrors {
    let clean = strip_force_restart_prefixes(error.as_deref().unwrap_or(fallback), fallback);
    ForceRestartOutcomeErrors {
        started: Some(ItemError::new(clean)),
        unstarted: Some(ItemError::new(format!("{UNSTARTED_PREFIX}{clean}"))),
        target_starting: Some(ItemError::new(format!("{TARGET_STARTING_PREFIX}{clean}"))),
    }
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

async fn read_leased_last_error(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<Option<Option<String>>, DbError> {
    let row = sqlx::query_as::<_, (Option<String>,)>(sql!(
        "SELECT last_error
         FROM runtime_upgrade_items
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = $4
           AND lease_token = $5"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(ItemPhase::InFlight.as_str())
    .bind(item.lease_token)
    .fetch_optional(executor.into_sqlx())
    .await?;
    Ok(row.map(|(last_error,)| last_error))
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
    let row = read_leased_last_error(executor, item).await?;
    Ok(row.map(|e| {
        e.as_deref().is_some_and(|s| {
            s == RUN_STARTED
                || s.starts_with(STARTED_HOLD_PREFIX)
                || TARGET_RECEIPT_EXACT.contains(&s)
                || TARGET_RECEIPT_PREFIXES.iter().any(|p| s.starts_with(p))
        })
    }))
}

/// Acquire a `FOR SHARE` row lock on `campaign_id` when it's a `canary` or
/// `rolling` `sandbox_force_restarts` campaign, held until the caller's
/// transaction ends.
///
/// Start-claim transactions call this first (before locking `sandboxes` or
/// `runtime_upgrade_items`, matching the store's campaign-before-item lock
/// order) so a concurrent [`crate::pause_campaign`] or [`crate::abort_campaign`]
/// either commits before `'stopped' -> 'starting'` is claimed (making this read
/// return `false`) or waits until the start-claim transaction ends. Two callers
/// holding the share lock don't block each other. The caller must pass its open
/// transaction.
pub async fn share_lock_leasing_force_restarts<C>(
    tx: &mut C,
    campaign_id: CampaignId,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let leasing_phases = [
        CampaignPhase::Canary.as_str(),
        CampaignPhase::Rolling.as_str(),
    ];
    let locked: Option<i32> = sqlx::query_scalar(sql!(
        "SELECT 1
         FROM runtime_upgrade_campaigns
         WHERE id = $1
           AND kind = $2
           AND phase = ANY($3)
         FOR SHARE"
    ))
    .bind(campaign_id)
    .bind(CampaignKind::SandboxForceRestarts.as_str())
    .bind(&leasing_phases[..])
    .fetch_optional((&mut *tx).into_sqlx())
    .await?;
    Ok(locked.is_some())
}

/// Mark a started `sandbox_force_restarts` item as having claimed `'stopped' ->
/// 'starting'` toward the target environment while its row is in an active run
/// (`pending`, `in_flight`, or `failed` after [`mark_run_started`] committed).
/// Preserved across [`super::finish_item`] (`Retry`/`Release`/`Failed`),
/// [`super::redrive_expired`], [`super::release_lapsed_in_finished`], and
/// [`crate::resume_campaign`] (`retry_failed`) until cleared by
/// [`clear_leased_starting_on_target`] / [`clear_starting_on_target`] or
/// promoted to [`mark_started_on_target`].
///
/// Prefer [`mark_leased_starting_on_target`] when the caller holds an active
/// [`LeasedItem`]; callers using this unfenced form must pass their open
/// transaction after locking the `runtime_upgrade_items` row `FOR UPDATE` and
/// verifying run ownership.
pub async fn mark_starting_on_target<C>(
    tx: &mut C,
    campaign_id: CampaignId,
    subject_kind: SubjectKind,
    subject_id: uuid::Uuid,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let active_phases = [
        ItemPhase::Pending.as_str(),
        ItemPhase::InFlight.as_str(),
        ItemPhase::Failed.as_str(),
    ];
    let marked = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE
                 WHEN last_error = $6
                   OR starts_with(last_error, $7)
                   OR last_error = $8
                   OR starts_with(last_error, $9)
                 THEN last_error
                 WHEN phase = $10 THEN $8
                 ELSE left($9 || last_error, $11)
             END
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = ANY($4)
           AND last_error IS NOT NULL
           AND NOT starts_with(last_error, $5)
           AND EXISTS (
               SELECT 1
               FROM runtime_upgrade_campaigns
               WHERE id = $1
                 AND kind = $12
           )"
    ))
    .bind(campaign_id)
    .bind(subject_kind.as_str())
    .bind(subject_id)
    .bind(active_phases)
    .bind(UNSTARTED_PREFIX)
    .bind(TARGET_START_SETTLED)
    .bind(TARGET_START_SETTLED_PREFIX)
    .bind(TARGET_STARTING)
    .bind(TARGET_STARTING_PREFIX)
    .bind(ItemPhase::InFlight.as_str())
    .bind(ItemError::MAX_CHARS as i32)
    .bind(CampaignKind::SandboxForceRestarts.as_str())
    .execute((&mut *tx).into_sqlx())
    .await?
    .rows_affected();
    Ok(marked == 1)
}

/// Like [`mark_starting_on_target`], fenced by `item`'s unexpired `in_flight`
/// `lease_token` and a `FOR SHARE` lock on its `canary` or `rolling`
/// `runtime_upgrade_campaigns` row (held until `tx` ends) so a lapsed, paused,
/// or aborted worker can't commit `'stopped' -> 'starting'` alongside a phase
/// change.
///
/// Callers that also lock `sandboxes` or `runtime_upgrade_items` in `tx` must
/// call [`share_lock_leasing_force_restarts`] first so every multi-table
/// transaction locks `runtime_upgrade_campaigns` before item rows. The caller
/// must pass its open transaction.
pub async fn mark_leased_starting_on_target<C>(
    tx: &mut C,
    item: &LeasedItem,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    if !share_lock_leasing_force_restarts(&mut *tx, item.campaign_id).await? {
        return Ok(false);
    }
    let marked = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE
                 WHEN last_error = $7
                   OR starts_with(last_error, $8)
                   OR last_error = $9
                   OR starts_with(last_error, $10)
                 THEN last_error
                 ELSE $9
             END
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = $4
           AND lease_token = $5
           AND lease_expires_at > clock_timestamp()
           AND last_error IS NOT NULL
           AND NOT starts_with(last_error, $6)"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(ItemPhase::InFlight.as_str())
    .bind(item.lease_token)
    .bind(UNSTARTED_PREFIX)
    .bind(TARGET_START_SETTLED)
    .bind(TARGET_START_SETTLED_PREFIX)
    .bind(TARGET_STARTING)
    .bind(TARGET_STARTING_PREFIX)
    .execute((&mut *tx).into_sqlx())
    .await?
    .rows_affected();
    Ok(marked == 1)
}

/// Clear [`mark_starting_on_target`]'s marker when an undispatched `'starting'`
/// claim rolls back to `'stopped'` or its stop ownership is cleared, keeping
/// the run marked started (`continuing_run == true`) without downgrading an
/// already-settled [`mark_started_on_target`] receipt.
///
/// Prefer [`clear_leased_starting_on_target`] when the caller holds an active
/// [`LeasedItem`]; callers using this unfenced form must pass their open
/// transaction after locking the `runtime_upgrade_items` row `FOR UPDATE` and
/// verifying run ownership.
pub async fn clear_starting_on_target<C>(
    tx: &mut C,
    campaign_id: CampaignId,
    subject_kind: SubjectKind,
    subject_id: uuid::Uuid,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let active_phases = [
        ItemPhase::Pending.as_str(),
        ItemPhase::InFlight.as_str(),
        ItemPhase::Failed.as_str(),
    ];
    let cleared = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE
                 WHEN last_error = $5 THEN $7
                 ELSE COALESCE(NULLIF(substr(last_error, char_length($6) + 1), ''), $7)
             END
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = ANY($4)
           AND (last_error = $5 OR starts_with(last_error, $6))
           AND EXISTS (
               SELECT 1
               FROM runtime_upgrade_campaigns
               WHERE id = $1
                 AND kind = $8
           )"
    ))
    .bind(campaign_id)
    .bind(subject_kind.as_str())
    .bind(subject_id)
    .bind(active_phases)
    .bind(TARGET_STARTING)
    .bind(TARGET_STARTING_PREFIX)
    .bind(RUN_STARTED)
    .bind(CampaignKind::SandboxForceRestarts.as_str())
    .execute((&mut *tx).into_sqlx())
    .await?
    .rows_affected();
    Ok(cleared == 1)
}

/// Like [`clear_starting_on_target`], fenced by `item`'s active `in_flight`
/// `lease_token` so a stale worker can't clear a newer lease's starting
/// marker.
pub async fn clear_leased_starting_on_target(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<bool, DbError> {
    let cleared = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE
                 WHEN last_error = $6 THEN $8
                 ELSE COALESCE(NULLIF(substr(last_error, char_length($7) + 1), ''), $8)
             END
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = $4
           AND lease_token = $5
           AND (last_error = $6 OR starts_with(last_error, $7))
           AND EXISTS (
               SELECT 1
               FROM runtime_upgrade_campaigns
               WHERE id = $1
                 AND kind = $9
           )"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(ItemPhase::InFlight.as_str())
    .bind(item.lease_token)
    .bind(TARGET_STARTING)
    .bind(TARGET_STARTING_PREFIX)
    .bind(RUN_STARTED)
    .bind(CampaignKind::SandboxForceRestarts.as_str())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(cleared == 1)
}

/// Whether `item`'s active `in_flight` lease currently carries the
/// [`mark_starting_on_target`] marker, or `None` when `item` is no longer
/// `in_flight` under `item.lease_token`.
pub async fn starting_on_target(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<Option<bool>, DbError> {
    let row = read_leased_last_error(executor, item).await?;
    Ok(row.map(|last_error| {
        last_error.as_deref().is_some_and(|error| {
            STARTING_RECEIPT_EXACT.contains(&error)
                || STARTING_RECEIPT_PREFIXES
                    .iter()
                    .any(|p| error.starts_with(p))
        })
    }))
}

/// Mark a started `sandbox_force_restarts` item as having completed its
/// campaign-owned start onto the target environment, while its row is still in
/// an active run (`pending`, `in_flight`, or `failed` after [`mark_run_started`]
/// committed). [`super::finish_item`] (regardless of outcome) and
/// [`super::redrive_expired`] complete a settled receipt directly to `done`
/// (`last_error = NULL`); [`super::release_lapsed_in_finished`] and
/// [`crate::resume_campaign`] (`retry_failed`) preserve it so a continuing
/// retry certifies [`ItemOutcome::Done`] even if the sandbox was deleted or
/// `moves == false`.
///
/// Prefer [`mark_leased_started_on_target`] when the caller holds an active
/// [`LeasedItem`]; callers using this unfenced form must pass their open
/// transaction after locking the `runtime_upgrade_items` row `FOR UPDATE` and
/// verifying run ownership.
pub async fn mark_started_on_target<C>(
    tx: &mut C,
    campaign_id: CampaignId,
    subject_kind: SubjectKind,
    subject_id: uuid::Uuid,
) -> Result<bool, DbError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let active_phases = [
        ItemPhase::Pending.as_str(),
        ItemPhase::InFlight.as_str(),
        ItemPhase::Failed.as_str(),
    ];
    let marked = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE
                 WHEN last_error = $6 OR starts_with(last_error, $7) THEN last_error
                 WHEN starts_with(last_error, $11)
                 THEN left($7 || COALESCE(NULLIF(substr(last_error, char_length($11) + 1), ''), $12), $9)
                 WHEN starts_with(last_error, $14)
                 THEN left($7 || COALESCE(NULLIF(substr(last_error, char_length($14) + 1), ''), $12), $9)
                 WHEN phase = $8 OR last_error = $10 THEN $6
                 WHEN starts_with(last_error, $15)
                 THEN left($7 || COALESCE(NULLIF(substr(last_error, char_length($15) + 1), ''), $12), $9)
                 ELSE left($7 || last_error, $9)
             END
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = ANY($4)
           AND last_error IS NOT NULL
           AND NOT starts_with(last_error, $5)
           AND EXISTS (
               SELECT 1
               FROM runtime_upgrade_campaigns
               WHERE id = $1
                 AND kind = $13
           )"
    ))
    .bind(campaign_id)
    .bind(subject_kind.as_str())
    .bind(subject_id)
    .bind(active_phases)
    .bind(UNSTARTED_PREFIX)
    .bind(TARGET_START_SETTLED)
    .bind(TARGET_START_SETTLED_PREFIX)
    .bind(ItemPhase::InFlight.as_str())
    .bind(ItemError::MAX_CHARS as i32)
    .bind(TARGET_STARTING)
    .bind(TARGET_STARTING_PREFIX)
    .bind(RUN_STARTED)
    .bind(CampaignKind::SandboxForceRestarts.as_str())
    .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
    .bind(TARGET_START_FAILED_CLEANUP_PREFIX)
    .execute((&mut *tx).into_sqlx())
    .await?
    .rows_affected();
    Ok(marked == 1)
}

/// Like [`mark_started_on_target`], fenced by `item`'s active `in_flight`
/// `lease_token` so a driver lease whose token was superseded or whose run
/// hasn't called [`mark_run_started`] can't stamp target-start settlement onto
/// a later or reopened run.
pub async fn mark_leased_started_on_target(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<bool, DbError> {
    let marked = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE
                 WHEN last_error = $7 OR starts_with(last_error, $8) THEN last_error
                 WHEN starts_with(last_error, $10)
                 THEN left($8 || COALESCE(NULLIF(substr(last_error, char_length($10) + 1), ''), $11), $9)
                 WHEN starts_with(last_error, $13)
                 THEN left($8 || COALESCE(NULLIF(substr(last_error, char_length($13) + 1), ''), $11), $9)
                 ELSE $7
             END
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = $4
           AND lease_token = $5
           AND last_error IS NOT NULL
           AND NOT starts_with(last_error, $6)
           AND EXISTS (
               SELECT 1
               FROM runtime_upgrade_campaigns
               WHERE id = $1
                 AND kind = $12
           )"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(ItemPhase::InFlight.as_str())
    .bind(item.lease_token)
    .bind(UNSTARTED_PREFIX)
    .bind(TARGET_START_SETTLED)
    .bind(TARGET_START_SETTLED_PREFIX)
    .bind(ItemError::MAX_CHARS as i32)
    .bind(TARGET_STARTING_PREFIX)
    .bind(RUN_STARTED)
    .bind(CampaignKind::SandboxForceRestarts.as_str())
    .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(marked == 1)
}

/// Whether `item`'s active `in_flight` lease already settled a campaign-owned
/// start onto the target environment via [`mark_started_on_target`], or `None`
/// when `item` is no longer `in_flight` under `item.lease_token`.
pub async fn started_on_target(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<Option<bool>, DbError> {
    let row = read_leased_last_error(executor, item).await?;
    Ok(row.map(|last_error| {
        last_error.as_deref().is_some_and(|error| {
            let body = error.strip_prefix(STARTED_HOLD_PREFIX).unwrap_or(error);
            body == TARGET_START_SETTLED || body.starts_with(TARGET_START_SETTLED_PREFIX)
        })
    }))
}

/// Mark a fresh or reopened-from-`skipped` run of `item` as started once its
/// pre-run cleanup has finished, so subsequent [`continuing_run`] checks,
/// retries, deadlines, and lease redrives treat the run as in progress.
/// Returns `false` when `item` is no longer `in_flight` under
/// `item.lease_token`.
pub async fn mark_run_started(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<bool, DbError> {
    let marked = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE
                 WHEN last_error IS NULL OR starts_with(last_error, $6) THEN $7
                 ELSE last_error
             END
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = $4
           AND lease_token = $5"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(ItemPhase::InFlight.as_str())
    .bind(item.lease_token)
    .bind(UNSTARTED_PREFIX)
    .bind(RUN_STARTED)
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(marked == 1)
}

async fn mark_leased_target_start_failure_state(
    executor: impl Executor<'_>,
    item: &LeasedItem,
    direct: &ItemError,
    recovered: &ItemError,
) -> Result<bool, DbError> {
    let marked = sqlx::query(sql!(
        "UPDATE runtime_upgrade_items
         SET started = TRUE,
             last_error = CASE
                 WHEN starts_with(last_error, $9)
                   OR starts_with(last_error, $11)
                   OR starts_with(last_error, $13)
                 THEN $12
                 ELSE $10
             END
         WHERE campaign_id = $1
           AND subject_kind = $2
           AND subject_id = $3
           AND phase = $4
           AND lease_token = $5
           AND last_error IS NOT NULL
           AND NOT starts_with(last_error, $6)
           AND last_error <> $7
           AND NOT starts_with(last_error, $8)
           AND EXISTS (
               SELECT 1
               FROM runtime_upgrade_campaigns
               WHERE id = $1
                 AND kind = $14
           )"
    ))
    .bind(item.campaign_id)
    .bind(item.subject_kind.as_str())
    .bind(item.subject_id)
    .bind(ItemPhase::InFlight.as_str())
    .bind(item.lease_token)
    .bind(UNSTARTED_PREFIX)
    .bind(TARGET_START_SETTLED)
    .bind(TARGET_START_SETTLED_PREFIX)
    .bind(TARGET_STARTING_PREFIX)
    .bind(direct.as_deref())
    .bind(TARGET_START_FAILED_RECOVERY_PREFIX)
    .bind(recovered.as_deref())
    .bind(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
    .bind(CampaignKind::SandboxForceRestarts.as_str())
    .execute(executor.into_sqlx())
    .await?
    .rows_affected();
    Ok(marked == 1)
}

/// Record on `item`'s active `in_flight` lease that its campaign-owned target
/// start resolved to a terminal failure (`reason`), while post-failure
/// `StartingOnTarget` stop-ownership cleanup is still pending, unless
/// [`mark_started_on_target`] already settled target completion.
///
/// While this marker is set, [`super::finish_item`] (`Retry`/`Release`/`Failed`)
/// and [`super::redrive_expired`] keep the row `pending` (preserving `reason`
/// and refunding attempts spent only on recovery/cleanup leases) until cleanup
/// finishes and [`mark_leased_target_start_failed`] promotes the row to fail.
pub async fn mark_leased_target_start_failed_cleanup_pending(
    executor: impl Executor<'_>,
    item: &LeasedItem,
    reason: &str,
) -> Result<bool, DbError> {
    let clean = strip_force_restart_prefixes(reason, "failed");
    let direct = ItemError::new(format!("{TARGET_START_FAILED_CLEANUP_PREFIX}{clean}"));
    let recovered = ItemError::new(format!(
        "{TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX}{clean}"
    ));
    mark_leased_target_start_failure_state(executor, item, &direct, &recovered).await
}

/// Read the pending terminal target-start failure reason recorded on `item`'s
/// active `in_flight` lease (`Ok(Some(Some(reason)))`), `Ok(Some(None))` when
/// no pending target-start failure is recorded, or `Ok(None)` when `item` is no
/// longer `in_flight` under `item.lease_token`.
pub async fn pending_target_start_failure(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<Option<Option<String>>, DbError> {
    let row = read_leased_last_error(executor, item).await?;
    Ok(row.map(|last_error| {
        last_error.as_deref().and_then(|error| {
            let body = error.strip_prefix(STARTED_HOLD_PREFIX).unwrap_or(error);
            let is_pending_failure = body.starts_with(TARGET_START_FAILED_CLEANUP_PREFIX)
                || body.starts_with(TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX)
                || body.starts_with(TARGET_START_FAILED_PREFIX)
                || body.starts_with(TARGET_START_FAILED_RECOVERY_PREFIX);
            is_pending_failure.then(|| strip_force_restart_prefixes(body, "failed").to_owned())
        })
    }))
}

/// Record on `item`'s active `in_flight` lease that its campaign-owned target
/// start resolved to a terminal failure (`reason`) and any `StartingOnTarget`
/// stop-ownership cleanup has finished, unless [`mark_started_on_target`]
/// already settled target completion.
///
/// Both [`super::finish_item`] (`Failed`) and [`super::redrive_expired`]
/// transition a row carrying this marker to `failed` (charging
/// `failure_budget` even below `max_attempts`) and strip the internal prefix
/// down to `reason`, refunding the recovery attempt when the row entered the
/// lease under `TARGET_STARTING_PREFIX` or
/// `TARGET_START_FAILED_RECOVERY_CLEANUP_PREFIX`.
pub async fn mark_leased_target_start_failed(
    executor: impl Executor<'_>,
    item: &LeasedItem,
    reason: &str,
) -> Result<bool, DbError> {
    let clean = strip_force_restart_prefixes(reason, "failed");
    let direct = ItemError::new(format!("{TARGET_START_FAILED_PREFIX}{clean}"));
    let recovered = ItemError::new(format!("{TARGET_START_FAILED_RECOVERY_PREFIX}{clean}"));
    mark_leased_target_start_failure_state(executor, item, &direct, &recovered).await
}

/// Whether `item`'s current `in_flight` lease is continuing an interrupted run
/// (`Ok(Some(true))`) rather than starting a newly inserted or
/// reopened-from-`skipped` item (`Ok(Some(false))`), or `Ok(None)` when `item`
/// is no longer `in_flight` under `item.lease_token`.
pub async fn continuing_run(
    executor: impl Executor<'_>,
    item: &LeasedItem,
) -> Result<Option<bool>, DbError> {
    let row = read_leased_last_error(executor, item).await?;
    Ok(row.map(|last_error| {
        last_error
            .as_deref()
            .is_some_and(|error| !error.starts_with(UNSTARTED_PREFIX))
    }))
}
