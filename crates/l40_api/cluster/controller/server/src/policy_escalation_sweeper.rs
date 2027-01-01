//! Leader-elected background sweeper that revokes expired time-bound policy
//! escalations across all policy domains indexed by
//! `sandboxes.next_policy_escalation_expires_at`.
//!
//! Each tick claims a bounded batch of due `sandboxes` rows (`FOR NO KEY UPDATE
//! OF s SKIP LOCKED`), revokes expired grants (starting with `guest_config`
//! `privilege_elevation`), recomputes `next_policy_escalation_expires_at` from
//! any remaining future expiries across domains, and enqueues node
//! reconciliation triggers for active hosting worker/builder nodes of
//! non-terminal sandboxes.

use std::collections::BTreeMap;
use std::time::Duration;

use pplx_space_accounts::NodeId;
use pplx_space_cluster_trigger_queue::enqueue_triggers_tx;
use pplx_space_control_plane::reconcile_queue::{
    ReconcileRef, requeue_node_reconcile_refs_for_nodes_tx,
};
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
    let mut tx = match db.begin().await {
        Ok(tx) => tx,
        Err(error) => {
            tracing::warn!(%error, "failed to begin policy escalation expiry sweep transaction");
            return;
        }
    };

    let revoked =
        match policy_escalation::sweep_expired_escalations_tx(&mut tx, now, max_records).await {
            Ok(revoked) => revoked,
            Err(error) => {
                tracing::warn!(%error, "policy escalation expiry sweep failed");
                return;
            }
        };

    let mut refs_by_node: BTreeMap<NodeId, Vec<ReconcileRef>> = BTreeMap::new();
    for item in &revoked {
        if item.guest_config_revoked
            && let Some(node_id) = item.active_node_id
        {
            refs_by_node
                .entry(node_id)
                .or_default()
                .push(ReconcileRef::sandbox_desired_state(item.sandbox_id));
        }
    }

    let mut queued_refs = 0u64;
    for (&node_id, refs) in &refs_by_node {
        match requeue_node_reconcile_refs_for_nodes_tx(&mut tx, [node_id], refs).await {
            Ok(enqueued) => {
                queued_refs = queued_refs
                    .saturating_add(enqueued.iter().map(|entry| entry.queued).sum::<u64>());
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    %node_id,
                    ref_count = refs.len(),
                    "failed to enqueue sandbox desired-state reconcile refs after policy escalation revocation"
                );
                return;
            }
        }
    }

    if !refs_by_node.is_empty()
        && let Err(error) = enqueue_triggers_tx(
            &mut tx,
            refs_by_node.keys().copied(),
            ReconcileReason::SandboxDesiredStateUpdated,
        )
        .await
    {
        tracing::warn!(
            %error,
            revoked_count = revoked.len(),
            node_count = refs_by_node.len(),
            "failed to enqueue node reconcile triggers after policy escalation revocation"
        );
        return;
    }

    if let Err(error) = tx.commit().await {
        tracing::warn!(%error, "failed to commit policy escalation expiry sweep transaction");
        return;
    }

    if !revoked.is_empty() {
        tracing::info!(
            revoked_count = revoked.len(),
            notified_nodes = refs_by_node.len(),
            queued_refs,
            "revoked expired policy escalations"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use pplx_space_cluster_trigger_queue::queued_triggers;
    use pplx_space_cluster_trigger_queue::test_support::node_refs;
    use pplx_space_db_test_fixtures::try_pg_test_db;
    use pplx_space_node_test_fixtures::insert_ready_worker_node;
    use pplx_space_sandbox_model::SandboxLifecycle;
    use pplx_space_sandbox_test_fixtures::{Placement, SandboxSeed, seed_sandbox};
    use pplx_space_sql_locator::sql;
    use pplx_space_test_env::TestResult;
    use time::Duration as TimeDuration;

    #[tokio::test]
    async fn sweep_once_queues_desired_state_ref_and_trigger_atomically() -> TestResult {
        let Some(test_db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let db = Db::from(test_db.pool.clone());
        let node_id = NodeId::new();
        insert_ready_worker_node(&test_db.pool, node_id).await?;

        let placed_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Started.into(),
                placement: Placement::OnNode,
                active_node_id: Some(node_id),
                ..SandboxSeed::default()
            },
        )
        .await?;
        let unplaced_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Stopped.into(),
                placement: Placement::Unplaced,
                active_node_id: None,
                ..SandboxSeed::default()
            },
        )
        .await?;

        let expired_at = OffsetDateTime::now_utc() - TimeDuration::seconds(30);
        let expired_override = serde_json::from_value(serde_json::json!({
            "access": {
                "privilege_elevation": "enabled",
                "privilege_elevation_expires_at": expired_at.format(&time::format_description::well_known::Rfc3339)?,
            }
        }))?;

        for sandbox_id in [placed_id, unplaced_id] {
            let generation = pplx_space_sandbox_store::guest_config::set_override(
                &db,
                sandbox_id,
                Some(&expired_override),
            )
            .await?;
            assert_eq!(generation, Some(1));
        }

        // Inject a trigger-enqueue failure after revocation and ref enqueue to
        // prove all three writes share one transaction and roll back together.
        sqlx::query(sql!(
            "CREATE FUNCTION fail_node_reconcile_trigger_insert()
             RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 RAISE EXCEPTION 'simulated trigger enqueue failure';
             END;
             $$"
        ))
        .execute(&test_db.pool)
        .await?;
        sqlx::query(sql!(
            "CREATE TRIGGER test_fail_trigger_insert
             BEFORE INSERT ON node_reconcile_triggers
             FOR EACH ROW EXECUTE FUNCTION fail_node_reconcile_trigger_insert()"
        ))
        .execute(&test_db.pool)
        .await?;

        sweep_once(&db, 100).await;

        assert!(
            node_refs(&test_db.pool, node_id).await?.is_empty(),
            "reconcile ref insert must roll back when trigger enqueue fails"
        );
        assert!(
            queued_triggers(&test_db.pool, &[node_id]).await?.is_empty(),
            "trigger queue must remain empty after simulated failure"
        );
        for sandbox_id in [placed_id, unplaced_id] {
            let (generation, next_expiry): (i64, Option<OffsetDateTime>) = sqlx::query_as(sql!(
                "SELECT guest_config_generation,
                        next_policy_escalation_expires_at
                 FROM sandboxes
                 WHERE id = $1"
            ))
            .bind(sandbox_id)
            .fetch_one(&test_db.pool)
            .await?;
            assert_eq!(
                generation, 1,
                "sandbox revocation must roll back when trigger enqueue fails"
            );
            assert!(
                next_expiry.is_some(),
                "next_policy_escalation_expires_at must remain due after rollback"
            );
        }

        sqlx::query(sql!(
            "DROP TRIGGER test_fail_trigger_insert ON node_reconcile_triggers"
        ))
        .execute(&test_db.pool)
        .await?;
        sqlx::query(sql!("DROP FUNCTION fail_node_reconcile_trigger_insert()"))
            .execute(&test_db.pool)
            .await?;

        sweep_once(&db, 100).await;

        let refs = node_refs(&test_db.pool, node_id).await?;
        assert_eq!(
            refs.len(),
            1,
            "expected one queued sandbox_desired_state ref for the placed sandbox"
        );
        assert_eq!(
            refs[0].facet,
            ReconcileRef::sandbox_desired_state(placed_id).facet_str()
        );
        assert_eq!(refs[0].element, Some(placed_id.to_string()));

        let triggers = queued_triggers(&test_db.pool, &[node_id]).await?;
        assert_eq!(triggers.len(), 1);
        assert_eq!(triggers[0].node_id, node_id);
        assert_eq!(
            triggers[0].reasons,
            vec![ReconcileReason::SandboxDesiredStateUpdated.as_str()]
        );

        let (generation, apply_state, next_expiry): (i64, String, Option<OffsetDateTime>) =
            sqlx::query_as(sql!(
                "SELECT guest_config_generation,
                        guest_config_apply_state,
                        next_policy_escalation_expires_at
                 FROM sandboxes
                 WHERE id = $1"
            ))
            .bind(placed_id)
            .fetch_one(&test_db.pool)
            .await?;
        assert_eq!(generation, 2);
        assert_eq!(apply_state, "pending");
        assert!(next_expiry.is_none());

        let (unplaced_gen, unplaced_expiry): (i64, Option<OffsetDateTime>) = sqlx::query_as(sql!(
            "SELECT guest_config_generation,
                    next_policy_escalation_expires_at
             FROM sandboxes
             WHERE id = $1"
        ))
        .bind(unplaced_id)
        .fetch_one(&test_db.pool)
        .await?;
        assert_eq!(unplaced_gen, 2);
        assert!(unplaced_expiry.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn sweep_once_skips_unnotifiable_nodes_without_rolling_back_batch() -> TestResult {
        let Some(test_db) = try_pg_test_db().await? else {
            return Ok(());
        };
        let db = Db::from(test_db.pool.clone());
        let node_dead = NodeId::new();
        let node_cluster = NodeId::new();
        let node_live = NodeId::new();
        let node_builder = NodeId::new();
        insert_ready_worker_node(&test_db.pool, node_dead).await?;
        insert_ready_worker_node(&test_db.pool, node_cluster).await?;
        insert_ready_worker_node(&test_db.pool, node_live).await?;
        insert_ready_worker_node(&test_db.pool, node_builder).await?;
        sqlx::query(sql!("UPDATE nodes SET role = 'cluster' WHERE id = $1"))
            .bind(node_cluster)
            .execute(&test_db.pool)
            .await?;
        sqlx::query(sql!("UPDATE nodes SET role = 'builder' WHERE id = $1"))
            .bind(node_builder)
            .execute(&test_db.pool)
            .await?;

        // Head-of-line poison row: failed sandbox whose hosting node is deleted.
        let dangling_failed_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Failed.into(),
                placement: Placement::OnNode,
                active_node_id: Some(node_dead),
                ..SandboxSeed::default()
            },
        )
        .await?;
        // Non-terminal sandbox whose hosting node was deleted must also clear
        // via the LEFT JOIN without triggering an FK rollback.
        let dangling_started_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Started.into(),
                placement: Placement::OnNode,
                active_node_id: Some(node_dead),
                ..SandboxSeed::default()
            },
        )
        .await?;
        // Terminal sandboxes still referencing a live worker node must be
        // revoked in Postgres without enqueueing node reconcile work.
        let failed_on_live_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Failed.into(),
                placement: Placement::OnNode,
                active_node_id: Some(node_live),
                ..SandboxSeed::default()
            },
        )
        .await?;
        let deleted_on_live_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: pplx_space_sandbox_test_fixtures::Lifecycle::Stored(
                    pplx_space_sandbox_store::StoredSandboxLifecycle::Deleted,
                ),
                placement: Placement::OnNode,
                active_node_id: Some(node_live),
                ..SandboxSeed::default()
            },
        )
        .await?;
        // Non-worker/builder node cannot receive reconcile triggers and must
        // not roll back eligible sandboxes in the same batch.
        let non_worker_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Started.into(),
                placement: Placement::OnNode,
                active_node_id: Some(node_cluster),
                ..SandboxSeed::default()
            },
        )
        .await?;
        // Healthy live sandboxes on eligible worker and builder nodes queued
        // behind all unnotifiable rows.
        let live_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Started.into(),
                placement: Placement::OnNode,
                active_node_id: Some(node_live),
                ..SandboxSeed::default()
            },
        )
        .await?;
        let live_builder_id = seed_sandbox(
            &db,
            SandboxSeed {
                lifecycle: SandboxLifecycle::Started.into(),
                placement: Placement::OnNode,
                active_node_id: Some(node_builder),
                ..SandboxSeed::default()
            },
        )
        .await?;

        for (sandbox_id, age_secs) in [
            (dangling_failed_id, 105),
            (dangling_started_id, 90),
            (failed_on_live_id, 75),
            (deleted_on_live_id, 60),
            (non_worker_id, 45),
            (live_id, 30),
            (live_builder_id, 15),
        ] {
            let expired_at = OffsetDateTime::now_utc() - TimeDuration::seconds(age_secs);
            let expired_override = serde_json::from_value(serde_json::json!({
                "access": {
                    "privilege_elevation": "enabled",
                    "privilege_elevation_expires_at": expired_at.format(&time::format_description::well_known::Rfc3339)?,
                }
            }))?;
            let generation = pplx_space_sandbox_store::guest_config::set_override(
                &db,
                sandbox_id,
                Some(&expired_override),
            )
            .await?;
            assert_eq!(generation, Some(1));
        }

        // Delete the drained worker node, leaving dangling `active_node_id`
        // values pointing at a non-existent row in `nodes`.
        sqlx::query(sql!("DELETE FROM nodes WHERE id = $1"))
            .bind(node_dead)
            .execute(&test_db.pool)
            .await?;

        sweep_once(&db, 100).await;

        for sandbox_id in [
            dangling_failed_id,
            dangling_started_id,
            failed_on_live_id,
            deleted_on_live_id,
            non_worker_id,
            live_id,
            live_builder_id,
        ] {
            let (generation, apply_state, next_expiry): (i64, String, Option<OffsetDateTime>) =
                sqlx::query_as(sql!(
                    "SELECT guest_config_generation,
                            guest_config_apply_state,
                            next_policy_escalation_expires_at
                     FROM sandboxes
                     WHERE id = $1"
                ))
                .bind(sandbox_id)
                .fetch_one(&test_db.pool)
                .await?;
            assert_eq!(generation, 2, "sandbox {sandbox_id} escalation must revoke");
            assert_eq!(apply_state, "pending");
            assert!(
                next_expiry.is_none(),
                "sandbox {sandbox_id} expiry index must clear"
            );
        }

        for (node_id, expected_sandbox_id) in
            [(node_live, live_id), (node_builder, live_builder_id)]
        {
            let refs = node_refs(&test_db.pool, node_id).await?;
            assert_eq!(
                refs.len(),
                1,
                "only the live non-terminal sandbox on node {node_id} should enqueue a reconcile ref"
            );
            assert_eq!(
                refs[0].facet,
                ReconcileRef::sandbox_desired_state(expected_sandbox_id).facet_str()
            );
            assert_eq!(refs[0].element, Some(expected_sandbox_id.to_string()));

            let triggers = queued_triggers(&test_db.pool, &[node_id]).await?;
            assert_eq!(triggers.len(), 1);
            assert_eq!(triggers[0].node_id, node_id);
            assert_eq!(
                triggers[0].reasons,
                vec![ReconcileReason::SandboxDesiredStateUpdated.as_str()]
            );
        }

        assert!(node_refs(&test_db.pool, node_cluster).await?.is_empty());
        assert!(
            queued_triggers(&test_db.pool, &[node_cluster])
                .await?
                .is_empty()
        );

        Ok(())
    }
}
