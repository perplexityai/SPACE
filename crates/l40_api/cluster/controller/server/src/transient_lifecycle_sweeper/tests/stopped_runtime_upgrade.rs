//! Coverage that no transient-lifecycle sweep pass takes an active or unsettled
//! stay-stopped runtime upgrade execution.

use std::sync::Arc;

use pplx_space_control_plane::controllers::substrate::Substrate;
use pplx_space_db_test_fixtures::pg_test_db;
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;

use super::super::lifecycle_writer_tests::age;
use super::super::{
    Reconciler, ReconcilerConfig, SWEEPABLE_LIFECYCLES, SubstrateSweepSink, SweepSink, TickReport,
};
use super::activation_owner::lifecycle_of;
use super::episode_deadline::execution_active;
use super::sweep_config;
use crate::lifecycle_writer_test_support::{
    UnsettledUpgradePod, assert_left_for_retry, insert_unsettled_stopped_runtime_upgrade,
    kubernetes_substrate, seed_stopped_upgrade_row, unsettled_upgrade_row,
};

fn sweep_sink(pool: &PgPool) -> TestResult<SubstrateSweepSink> {
    let sub = Arc::new(Substrate::from_kubernetes(kubernetes_substrate(pool)?));
    Ok(SubstrateSweepSink::new(pool.clone(), sub))
}

#[tokio::test(flavor = "current_thread")]
async fn no_sweep_pass_takes_a_stopped_runtime_upgrade_execution() -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let sink = sweep_sink(pool)?;

    for lease_secs in [300, -3600] {
        let id = seed_stopped_upgrade_row(pool, lease_secs, true).await?;
        for &lc in SWEEPABLE_LIFECYCLES {
            let rows = sink.list_aged_transient(lc, age()).await?;
            assert!(rows.iter().all(|c| c.sandbox_id != id));
        }
        let unrestorable = sink.list_unrestorable_restoring(age()).await?;
        assert!(unrestorable.iter().all(|(c, _)| *c != id));
        let failed = sink.list_failed_active_executions(1000).await?;
        assert!(failed.iter().all(|c| c.sandbox_id != id));
        let pending = sink.list_command_ready_pending(age()).await?;
        assert!(pending.iter().all(|c| c.sandbox_id != id));
        assert_eq!(
            lifecycle_of(pool, id).await?,
            SandboxLifecycle::Stopped.as_str()
        );
        assert!(execution_active(pool, id).await?, "lease {lease_secs}s");
    }
    Ok(())
}

#[rstest::rstest]
#[case::with_its_pod(UnsettledUpgradePod::Running)]
#[case::before_its_pod(UnsettledUpgradePod::NeverCreated)]
#[tokio::test(flavor = "current_thread")]
async fn an_unsettled_stopped_runtime_upgrade_row_is_left_for_its_retry(
    #[case] pod: UnsettledUpgradePod,
) -> TestResult {
    let db = pg_test_db().await?;
    let pool = &db.pool;
    let id = insert_unsettled_stopped_runtime_upgrade(pool, pod).await?;
    let before = unsettled_upgrade_row(pool, id)
        .await?
        .ok_or("seeded row missing")?;
    let cfg = ReconcilerConfig {
        failed_cleanup_enabled: true,
        command_ready_pending_enabled: true,
        ..sweep_config()
    };
    let rec = Reconciler::new(cfg, sweep_sink(pool)?);
    assert_eq!(Box::pin(rec.tick()).await, TickReport::default());
    let after = unsettled_upgrade_row(pool, id).await?;
    assert_left_for_retry(&before, after.as_ref(), "transient-lifecycle sweep tick");
    Ok(())
}
