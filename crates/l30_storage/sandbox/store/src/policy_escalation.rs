//! Cross-policy escalation expiry indexing and revocation sweeps on `sandboxes`.
//!
//! `sandboxes.next_policy_escalation_expires_at` stores the soonest active
//! escalation expiry timestamp across all sandbox-scoped policy domains
//! (starting with `guest_config_override`; extensible to `network_policy` and
//! volume/SSD policy grants without adding per-policy columns or sweepers).

use pplx_space_accounts::NodeId;
use pplx_space_guest_config::{GuestConfigV1, StoredGuestConfigV1};
use pplx_space_node_model::NodeRole as SpaceNodeRole;
use pplx_space_postgres_pool::{Db, Executor};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sql_locator::sql;
use sqlx::FromRow;
use sqlx::types::Json;
use time::OffsetDateTime;

use crate::{SandboxStoreError, StoredSandboxLifecycle};

/// Compute the soonest active escalation expiry across all policy documents on
/// a sandbox row. Future policy domains (e.g. network or volume escalations)
/// extend this single helper so no domain can clobber another domain's earlier
/// expiry timestamp.
pub fn next_policy_escalation_expires_at(
    guest_config_override: Option<&GuestConfigV1>,
) -> Option<OffsetDateTime> {
    guest_config_override.and_then(GuestConfigV1::next_escalation_expires_at)
}

/// Summary of one sandbox whose expired escalation(s) were revoked during a
/// sweep tick.
///
/// `active_node_id` is populated only when the sandbox is in a non-terminal
/// lifecycle (neither `failed` nor `deleted`) and its `active_node_id` still
/// resolves to a live `worker` or `builder` row in `nodes`. Terminal rows and
/// rows pointing at deleted or non-reconcilable nodes still have their expired
/// overrides revoked and expiry timestamps cleared, with `active_node_id: None`
/// so callers do not attempt to enqueue reconcile work for them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevokedPolicyEscalation {
    pub sandbox_id: SandboxId,
    pub active_node_id: Option<NodeId>,
    pub guest_config_revoked: bool,
}

#[derive(FromRow)]
struct DuePolicyEscalationRow {
    sandbox_id: SandboxId,
    active_node_id: Option<NodeId>,
    guest_config_override: Option<Json<StoredGuestConfigV1>>,
}

/// Claim and revoke up to `limit` sandboxes whose
/// `next_policy_escalation_expires_at <= now` inside one transaction.
///
/// Uses `FOR NO KEY UPDATE OF s SKIP LOCKED` so concurrent or overlapping ticks
/// never double-process the same row and do not block `FOR KEY SHARE` foreign
/// key checks on `sandboxes`. Callers that need to enqueue node reconcile refs
/// and triggers atomically with the revocation should call
/// [`sweep_expired_escalations_tx`] inside their own transaction.
pub async fn sweep_expired_escalations(
    db: &Db,
    now: OffsetDateTime,
    limit: i64,
) -> Result<Vec<RevokedPolicyEscalation>, SandboxStoreError> {
    let mut tx = db.begin().await?;
    let revoked = sweep_expired_escalations_tx(&mut tx, now, limit).await?;
    tx.commit().await?;
    Ok(revoked)
}

/// Transactional variant of [`sweep_expired_escalations`] so callers can
/// enqueue per-sandbox reconcile refs and node triggers in the same
/// transaction as the revocation.
///
/// The `LEFT JOIN nodes` intentionally avoids locking `nodes` rows so sweeping
/// does not contend with concurrent node deletion. If a hosting node is deleted
/// between this query and the caller's reconcile-queue insert, the transaction
/// rolls back once and the next sweep tick observes `n.id IS NULL` and clears
/// the sandbox without wedging.
///
/// The caller must pass its open transaction: a `Tx`, or a driver
/// transaction's connection as `&mut *tx`.
pub async fn sweep_expired_escalations_tx<C>(
    tx: &mut C,
    now: OffsetDateTime,
    limit: i64,
) -> Result<Vec<RevokedPolicyEscalation>, SandboxStoreError>
where
    for<'a> &'a mut C: Executor<'a>,
{
    let due_rows = sqlx::query_as::<_, DuePolicyEscalationRow>(sql!(
        "SELECT s.id AS sandbox_id,
                CASE
                    WHEN LOWER(TRIM(s.lifecycle)) IN ($3, $4) THEN NULL
                    ELSE n.id
                END AS active_node_id,
                s.guest_config_override
         FROM sandboxes s
         LEFT JOIN nodes n
           ON n.id = s.active_node_id
          AND n.role IN ($5, $6)
         WHERE s.next_policy_escalation_expires_at IS NOT NULL
           AND s.next_policy_escalation_expires_at <= $1
         ORDER BY s.next_policy_escalation_expires_at ASC
         LIMIT $2
         FOR NO KEY UPDATE OF s SKIP LOCKED"
    ))
    .bind(now)
    .bind(limit)
    .bind(SandboxLifecycle::Failed.as_str())
    .bind(StoredSandboxLifecycle::Deleted.as_str())
    .bind(SpaceNodeRole::Worker)
    .bind(SpaceNodeRole::Builder)
    .fetch_all((&mut *tx).into_sqlx())
    .await?;

    if due_rows.is_empty() {
        return Ok(Vec::new());
    }

    let mut revoked = Vec::with_capacity(due_rows.len());
    for row in due_rows {
        let mut guest_config_override = row.guest_config_override.map(|j| j.0.0);
        let guest_config_revoked = guest_config_override
            .as_mut()
            .is_some_and(|cfg| cfg.revoke_expired_escalations(now));
        let next_expiry = next_policy_escalation_expires_at(guest_config_override.as_ref());

        if guest_config_revoked {
            sqlx::query(sql!(
                "UPDATE sandboxes
                 SET guest_config_override = $2,
                     guest_config_generation = guest_config_generation + 1,
                     guest_config_apply_state = 'pending',
                     guest_config_apply_error = NULL,
                     next_policy_escalation_expires_at = $3,
                     updated_at = NOW()
                 WHERE id = $1"
            ))
            .bind(row.sandbox_id)
            .bind(guest_config_override.as_ref().map(Json))
            .bind(next_expiry)
            .execute((&mut *tx).into_sqlx())
            .await?;

            revoked.push(RevokedPolicyEscalation {
                sandbox_id: row.sandbox_id,
                active_node_id: row.active_node_id,
                guest_config_revoked: true,
            });
        } else {
            // Re-sync a stale index timestamp without bumping generation.
            sqlx::query(sql!(
                "UPDATE sandboxes
                 SET next_policy_escalation_expires_at = $2
                 WHERE id = $1"
            ))
            .bind(row.sandbox_id)
            .bind(next_expiry)
            .execute((&mut *tx).into_sqlx())
            .await?;
        }
    }

    Ok(revoked)
}
