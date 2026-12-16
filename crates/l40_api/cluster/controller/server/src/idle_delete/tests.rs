use std::collections::BTreeMap;
use std::time::Duration;

use pplx_space_auto_lifecycle::{
    AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
    AutoLifecyclePolicy, AutoLifecycleStage, AutoLifecycleWakePolicy,
};
use pplx_space_cluster_id::ClusterId;
use pplx_space_control_plane::public_sandbox_operations::SandboxLifecycleOperationPayload;
use pplx_space_db_test_fixtures::try_pg_test_db;
use pplx_space_node_model::SubstrateKind;
use pplx_space_public_api::OperationKind;
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::{self as sandbox_store, StoredSandboxLifecycle};
use pplx_space_sandbox_test_fixtures::{DbTime, Lifecycle, SandboxSeed, seed_sandbox};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use time::OffsetDateTime;
use uuid::Uuid;

use super::*;

fn policy(stages: &[(u64, AutoLifecycleIdleAction)]) -> AutoLifecyclePolicy {
    AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy::default(),
        condition_sets: BTreeMap::from([(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]),
        stages: stages
            .iter()
            .map(|&(at, action)| AutoLifecycleStage {
                condition_set: AutoLifecycleConditionSetId::AccessIdle,
                at,
                action,
            })
            .collect(),
    }
}

fn reconciler(pool: &PgPool, config: ReconcilerConfig, enabled: bool) -> Reconciler {
    let cluster_id: &'static ClusterId =
        Box::leak(Box::new(ClusterId::parse("test-cluster").unwrap()));
    Reconciler::new(
        config,
        IdleDeleteStore::new(pool.clone()),
        FeatureFlagClient::fixed_bools([(ENABLED_FLAG.key(), enabled)]),
        Some(cluster_id),
    )
}

async fn seed(
    pool: &PgPool,
    managed_by: SubstrateKind,
    lifecycle: SandboxLifecycle,
    auto_lifecycle: &AutoLifecyclePolicy,
    age_secs: u64,
) -> Result<SandboxId, Box<dyn std::error::Error + Send + Sync>> {
    let id = seed_sandbox(
        pool,
        SandboxSeed {
            managed_by,
            lifecycle: Lifecycle::Stored(StoredSandboxLifecycle::Live(lifecycle)),
            lifecycle_changed_at: DbTime::Ago(Duration::from_secs(age_secs)),
            ..SandboxSeed::default()
        },
    )
    .await?;
    sandbox_store::set_auto_lifecycle_policy(pool, id, auto_lifecycle).await?;
    Ok(id)
}

#[tokio::test]
async fn enqueues_one_guarded_delete_only_for_due_suspended_kubernetes_sandboxes() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let due_policy = policy(&[
        (60, AutoLifecycleIdleAction::Suspend),
        (1800, AutoLifecycleIdleAction::Delete),
    ]);
    let due_id = seed(
        pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Suspended,
        &due_policy,
        3600,
    )
    .await?;
    let _not_due = seed(
        pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Suspended,
        &policy(&[
            (60, AutoLifecycleIdleAction::Suspend),
            (7200, AutoLifecycleIdleAction::Delete),
        ]),
        1800,
    )
    .await?;
    let _no_delete = seed(
        pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Suspended,
        &policy(&[(60, AutoLifecycleIdleAction::Suspend)]),
        7200,
    )
    .await?;
    // A delete-on-timeout policy never applies to an explicitly suspended sandbox.
    let _delete_only = seed(
        pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Suspended,
        &policy(&[(60, AutoLifecycleIdleAction::Delete)]),
        7200,
    )
    .await?;
    // Only access-idle stages count.
    let mut command_idle = due_policy.clone();
    command_idle.condition_sets = BTreeMap::from([(
        AutoLifecycleConditionSetId::CommandIdle,
        AutoLifecycleConditionSet::command_idle(),
    )]);
    for stage in &mut command_idle.stages {
        stage.condition_set = AutoLifecycleConditionSetId::CommandIdle;
    }
    let _command_idle = seed(
        pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Suspended,
        &command_idle,
        7200,
    )
    .await?;
    let _started = seed(
        pool,
        SubstrateKind::Kubernetes,
        SandboxLifecycle::Started,
        &due_policy,
        7200,
    )
    .await?;
    let _direct = seed(
        pool,
        SubstrateKind::Space,
        SandboxLifecycle::Suspended,
        &due_policy,
        7200,
    )
    .await?;

    let expected_idle_since: OffsetDateTime = sqlx::query_scalar(sql!(
        "SELECT lifecycle_changed_at FROM sandboxes WHERE id = $1"
    ))
    .bind(due_id)
    .fetch_one(pool)
    .await?;

    let mut off = reconciler(pool, ReconcilerConfig::default(), false);
    assert_eq!(off.tick().await?, TickReport::default());

    let mut dry_run = reconciler(
        pool,
        ReconcilerConfig {
            dry_run: true,
            ..ReconcilerConfig::default()
        },
        true,
    );
    let dry = dry_run.tick().await?;
    assert_eq!((dry.due, dry.enqueued), (1, 0));
    let count: i64 = sqlx::query_scalar(sql!("SELECT COUNT(*) FROM public_operations"))
        .fetch_one(pool)
        .await?;
    assert_eq!(count, 0);

    let mut live = reconciler(pool, ReconcilerConfig::default(), true);
    let first = live.tick().await?;
    assert_eq!((first.due, first.enqueued, first.errors), (1, 1, 0));
    let second = live.tick().await?;
    assert_eq!((second.due, second.enqueued, second.errors), (1, 0, 0));

    let rows: Vec<(String, Option<String>, Option<Uuid>, serde_json::Value)> = sqlx::query_as(
        sql!("SELECT kind, target_id, actor_user_id, payload_json FROM public_operations"),
    )
    .fetch_all(pool)
    .await?;
    assert_eq!(rows.len(), 1);
    let (kind, target_id, actor_user_id, payload_json) = &rows[0];
    assert_eq!(kind, OperationKind::DeleteSandbox.as_str());
    assert_eq!(
        target_id.as_deref(),
        Some(PublicSandboxId::from(due_id).to_string().as_str())
    );
    assert_eq!(*actor_user_id, None);
    let payload: SandboxLifecycleOperationPayload = serde_json::from_value(payload_json.clone())?;
    assert_eq!(payload.action, SandboxLifecycleAction::Delete);
    assert_eq!(
        payload.delete_if_idle.map(|g| g.idle_since),
        Some(expected_idle_since)
    );
    Ok(())
}

#[tokio::test]
async fn pages_due_sandboxes_and_bounds_by_active_delete_backlog() -> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    let due_policy = policy(&[
        (60, AutoLifecycleIdleAction::Suspend),
        (1800, AutoLifecycleIdleAction::Delete),
    ]);
    for age in [5400, 4800, 4200] {
        seed(
            pool,
            SubstrateKind::Kubernetes,
            SandboxLifecycle::Suspended,
            &due_policy,
            age,
        )
        .await?;
    }

    let mut reconciler = reconciler(
        pool,
        ReconcilerConfig {
            max_per_tick: 2,
            ..ReconcilerConfig::default()
        },
        true,
    )
    .with_page_budget(1, 10);

    let t1 = reconciler.tick().await?;
    assert_eq!((t1.scanned, t1.due, t1.enqueued), (2, 2, 2));

    // Backlog already holds 2 queued DeleteSandbox ops, so budget is 0 and no scan runs.
    let t2 = reconciler.tick().await?;
    assert_eq!((t2.scanned, t2.due, t2.enqueued), (0, 0, 0));

    sqlx::query(sql!(
        "UPDATE public_operations SET state = 'succeeded', completed_at = NOW()"
    ))
    .execute(pool)
    .await?;

    let t3 = reconciler.tick().await?;
    assert_eq!((t3.scanned, t3.due, t3.enqueued), (1, 1, 1));

    // With every delete already enqueued, attempts stop at twice max_per_tick.
    sqlx::query(sql!(
        "UPDATE public_operations SET state = 'succeeded', completed_at = NOW()"
    ))
    .execute(pool)
    .await?;
    reconciler.config.max_per_tick = 1;
    let t4 = reconciler.tick().await?;
    assert_eq!((t4.scanned, t4.due, t4.enqueued), (2, 2, 0));
    Ok(())
}

#[tokio::test]
async fn a_fresh_reconciler_resumes_after_the_last_row_and_a_finished_walk_starts_over()
-> TestResult {
    let Some(db) = try_pg_test_db().await? else {
        return Ok(());
    };
    let pool = &db.pool;
    // The older sandbox isn't due yet, so `due` tells the two rows apart.
    for (delete_at, age) in [(7200, 5400), (1800, 4800)] {
        seed(
            pool,
            SubstrateKind::Kubernetes,
            SandboxLifecycle::Suspended,
            &policy(&[
                (60, AutoLifecycleIdleAction::Suspend),
                (delete_at, AutoLifecycleIdleAction::Delete),
            ]),
            age,
        )
        .await?;
    }
    // Each tick runs on a new reconciler, as after a restart or leader change.
    let tick = async || {
        let mut fresh = reconciler(pool, ReconcilerConfig::default(), true).with_page_budget(1, 1);
        fresh
            .tick()
            .await
            .map(|report| (report.scanned, report.due))
    };

    assert_eq!(tick().await?, (1, 0));
    // The next one scans the second row, not the first again.
    assert_eq!(tick().await?, (1, 1));
    // Nothing is left past the last row, so the walk starts over.
    assert_eq!(tick().await?, (0, 0));
    assert_eq!(tick().await?, (1, 0));

    // Dry-run keeps its position in memory and leaves the stored one alone.
    let stored = || idle_delete::load_scan_position(pool, SubstrateKind::Kubernetes);
    let before = stored().await?;
    let dry_run = ReconcilerConfig {
        dry_run: true,
        ..ReconcilerConfig::default()
    };
    reconciler(pool, dry_run, true).tick().await?;
    assert_eq!(stored().await?, before);
    Ok(())
}

#[test]
fn config_flag_retunes_limits_within_ceilings() {
    use serde_json::json;

    let local = ScanLimits {
        page_size: 1_000,
        max_pages_per_tick: 10,
        max_per_tick: 100,
    };
    for (value, expected) in [
        (None, local),
        (Some(json!({})), local),
        (
            Some(json!({"page_size": 2_000, "max_pages_per_tick": 50, "max_per_tick": 500})),
            ScanLimits {
                page_size: 2_000,
                max_pages_per_tick: 50,
                max_per_tick: 500,
            },
        ),
        (
            Some(json!({"page_size": 10})),
            ScanLimits {
                page_size: 10,
                ..local
            },
        ),
        (
            Some(json!({"page_size": 2_000, "max_pages_per_tick": 101})),
            local,
        ),
        (Some(json!({"max_per_tick": 0})), local),
        (Some(json!({"page_size": 10_001})), local),
        (Some(json!({"page_size": "2000"})), local),
        (Some(json!(2_000)), local),
    ] {
        assert_eq!(
            effective_limits(local, value.clone()),
            expected,
            "{value:?}"
        );
    }
}
