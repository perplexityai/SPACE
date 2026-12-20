//! Leader-elected background sweeper that revokes expired time-bound policy
//! escalations across all policy domains indexed by
//! `sandboxes.next_policy_escalation_expires_at`.
//!
//! Each tick claims a bounded batch of due `sandboxes` rows (`FOR UPDATE SKIP
//! LOCKED`), revokes expired grants (starting with `guest_config`
//! `privilege_elevation`), recomputes `next_policy_escalation_expires_at` from
//! any remaining future expiries across domains, and enqueues node
//! reconciliation refs in the same transaction. Wake hosting nodes after commit.

use std::collections::BTreeSet;
use std::time::Duration;

use pplx_space_cluster_trigger_queue::enqueue_triggers;
use pplx_space_control_plane::reconcile_queue::{ReconcileRef, enqueue_sandbox_reconcile_tx};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_store::{SandboxStoreError, policy_escalation};
use pplx_space_state_reconciliation::ReconcileReason;
use time::OffsetDateTime;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

const DEFAULT_TICK: Duration = Duration::from_secs(5);
const DEFAULT_MAX_RECORDS_PER_TICK: u32 = 100;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcilerConfig {
    pub tick: Duration,
    pub max_records_per_tick: u32,
}

impl Default for ReconcilerConfig {
    fn default() -> Self {
        Self {
            tick: DEFAULT_TICK,
            max_records_per_tick: DEFAULT_MAX_RECORDS_PER_TICK,
        }
    }
}

impl ReconcilerConfig {
    pub fn from_env() -> Self {
        Self::default()
    }
}

pub async fn run_with_pool(
    config: ReconcilerConfig,
    pool: sqlx::PgPool,
    shutdown_token: CancellationToken,
) {
    let db = Db::from(pool);
    let mut interval = tokio::time::interval(config.tick);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            () = shutdown_token.cancelled() => break,
            _ = interval.tick() => {
                if let Err(error) = sweep_once(&db, i64::from(config.max_records_per_tick)).await {
                    tracing::warn!(%error, "policy escalation expiry sweep failed");
                }
            }
        }
    }
}

pub(crate) async fn sweep_once(db: &Db, max_records: i64) -> Result<(), SandboxStoreError> {
    let mut tx = db.begin().await?;
    let revoked = policy_escalation::sweep_expired_escalations(
        &mut tx,
        OffsetDateTime::now_utc(),
        max_records,
    )
    .await?;

    // A trigger only wakes the queue drain. Even sandboxes on the same
    // node each need their own durable desired-state ref.
    let mut node_ids = BTreeSet::new();
    for item in &revoked {
        if let Some(enqueued) = enqueue_sandbox_reconcile_tx(
            &mut tx,
            item.sandbox_id,
            &[ReconcileRef::sandbox_desired_state(item.sandbox_id)],
        )
        .await?
        {
            node_ids.insert(enqueued.node_id);
        }
    }
    tx.commit().await?;

    if revoked.is_empty() {
        return Ok(());
    }
    // A node publication can lock the trigger before updating sandboxes.
    // Never wait for that trigger while holding the sweep's sandbox locks.
    let revoked_count = revoked.len();
    if let Err(error) = enqueue_triggers(
        db,
        node_ids.iter().copied(),
        ReconcileReason::SandboxDesiredStateUpdated,
    )
    .await
    {
        tracing::warn!(
            %error,
            revoked_count,
            node_count = node_ids.len(),
            "failed to wake nodes after committing policy escalation revocations and refs"
        );
        return Ok(());
    }
    tracing::info!(
        revoked_count,
        notified_nodes = node_ids.len(),
        "revoked expired policy escalations"
    );
    Ok(())
}
