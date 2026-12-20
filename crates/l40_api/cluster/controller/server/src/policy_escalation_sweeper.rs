//! Leader-elected background sweeper that revokes expired time-bound policy
//! escalations across all policy domains indexed by
//! `sandboxes.next_policy_escalation_expires_at`.
//!
//! Each tick claims a bounded batch of due `sandboxes` rows (`FOR UPDATE SKIP
//! LOCKED`), revokes expired grants (starting with `guest_config`
//! `privilege_elevation`), recomputes `next_policy_escalation_expires_at` from
//! any remaining future expiries across domains, and enqueues node
//! reconciliation triggers for active hosting nodes.

use std::collections::BTreeSet;
use std::time::Duration;

use pplx_space_cluster_trigger_queue::enqueue_triggers;
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_store::policy_escalation;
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
                sweep_once(&db, i64::from(config.max_records_per_tick)).await;
            }
        }
    }
}

async fn sweep_once(db: &Db, max_records: i64) {
    let now = OffsetDateTime::now_utc();
    let revoked = match policy_escalation::sweep_expired_escalations(db, now, max_records).await {
        Ok(revoked) => revoked,
        Err(error) => {
            tracing::warn!(%error, "policy escalation expiry sweep failed");
            return;
        }
    };

    if revoked.is_empty() {
        return;
    }

    let revoked_count = revoked.len();
    let node_ids: BTreeSet<_> = revoked
        .iter()
        .filter_map(|item| item.active_node_id)
        .collect();

    if !node_ids.is_empty()
        && let Err(error) = enqueue_triggers(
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
            "failed to enqueue node reconcile triggers after policy escalation revocation"
        );
    }

    tracing::info!(
        revoked_count,
        notified_nodes = node_ids.len(),
        "revoked expired policy escalations"
    );
}
