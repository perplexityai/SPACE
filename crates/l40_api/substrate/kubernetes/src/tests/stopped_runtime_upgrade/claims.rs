//! Claim fencing: in-flight refusal, retry preserving recorded upgrade across
//! policy changes, drain claims, open evacuation, moved disk pin, and record guards.

use super::*;

fn upgrade_record(
    operation_id: uuid::Uuid,
    retrying_generation: Option<i64>,
) -> Result<super::super::store::StoppedUpgradeRecord, BoxError> {
    Ok(super::super::store::StoppedUpgradeRecord {
        upgrade: super::super::store::RecordedRuntimeUpgrade {
            operation_id,
            target: E1.parse()?,
            authorization_id: format!("runtime-environment-blocked:{E0}"),
        },
        disk_node: WORKER_NODE.to_string(),
        retrying_generation,
    })
}

async fn claim_stopped(
    s: &Subject,
    record: &super::super::store::StoppedUpgradeRecord,
) -> Result<(), SubstrateError> {
    s.substrate
        .store
        .ensure_active_execution_claim_for_lifecycle(
            s.sandbox_id,
            pplx_space_sandbox_model::SandboxLifecycle::Stopped,
            None,
            Some((
                pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
                SandboxTransitionTargetState::Stopped,
            )),
            Some(record),
            None,
        )
        .await
        .map(drop)
}

#[tokio::test(flavor = "current_thread")]
async fn retry_keeps_recorded_upgrade_even_after_policy_changes() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let mut s = subject().await?;
    s.node().report(Report::InProgress);
    let _ = s.upgrade_unsettled().await;
    let recorded = s.recorded_upgrade().await?.expect("recorded");
    assert!(matches!(
        s.upgrade().await,
        Err(SubstrateError::Unavailable { .. })
    ));

    {
        use pplx_space_runtime_environment_policy_store::{
            PolicyChange, PolicyChangeReason, RuntimeEnvironmentState, set_environment_state,
        };
        let mut tx = s.db.pool.begin().await?;
        set_environment_state(
            &mut *tx,
            E0.parse()?,
            RuntimeEnvironmentState::Allowed,
            &PolicyChange {
                actor: None,
                reason: PolicyChangeReason::new("test allow")?,
            },
        )
        .await?;
        tx.commit().await?;
    }
    s.forget_cached_policy();
    s.end_the_lease().await?;
    s.node().report(Report::Upgraded { publish: true });
    assert_eq!(upgraded(&s.upgrade().await?), recorded);
    s.assert_stopped_without_execution("retried").await
}

#[rstest::rstest]
#[case::live(3600, false)]
#[case::expired(-3600, true)]
#[tokio::test(flavor = "current_thread")]
async fn drains_stopped_claim_reclaimed_only_once_expired(
    #[case] lease_secs: i64,
    #[case] succeeds: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let mut s = subject().await?;
    held_execution(&s, "stopped", lease_secs).await?;
    s.cache_the_pod();
    let outcome = s.upgrade().await;
    assert_eq!(outcome.is_ok(), succeeds, "{outcome:?}");
    if succeeds {
        s.assert_stopped_without_execution("reclaimed").await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn open_stopped_evacuation_and_moved_disk_pin_refuse_claim() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = 'stopped' WHERE id = $1"
    ))
    .bind(s.sandbox_id)
    .execute(&s.db.pool)
    .await?;
    assert!(matches!(
        s.upgrade().await,
        Err(SubstrateError::Unavailable { .. })
    ));

    sqlx::query(sql!(
        "UPDATE sandboxes SET evacuation_restore_target = NULL WHERE id = $1"
    ))
    .bind(s.sandbox_id)
    .execute(&s.db.pool)
    .await?;
    held_execution(&s, "stopped", -3600).await?;
    sqlx::query(sql!("DELETE FROM node_k8s WHERE node_id = $1"))
        .bind(s.node_id)
        .execute(&s.db.pool)
        .await?;
    let rec = upgrade_record(uuid::Uuid::now_v7(), None)?;
    assert!(matches!(
        claim_stopped(&s, &rec).await,
        Err(SubstrateError::Unavailable { .. })
    ));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn claim_never_overwrites_other_operation_and_stale_retry_does_not_restore_cleared_record()
-> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    held_execution(&s, "stopped", -3600).await?;
    let earlier = record_upgrade_on_held_execution(&s).await?;
    let before = (s.active_execution().await?, left_by(&s).await?);

    let colliding = upgrade_record(uuid::Uuid::now_v7(), None)?;
    assert!(matches!(
        claim_stopped(&s, &colliding).await,
        Err(SubstrateError::Unavailable { .. })
    ));
    assert_eq!((s.active_execution().await?, left_by(&s).await?), before);
    assert_eq!(s.recorded_upgrade().await?, Some(earlier));

    // Clear the earlier record, then retry with that cleared `earlier` operation ID.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET runtime_upgrade_operation_id = NULL, runtime_upgrade_target_environment_ref = NULL,
                runtime_upgrade_authorization_id = NULL
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(s.sandbox_id)
    .execute(&s.db.pool)
    .await?;
    let stale_retry = upgrade_record(earlier, Some(7))?;
    assert!(matches!(
        claim_stopped(&s, &stale_retry).await,
        Err(SubstrateError::Unavailable { .. })
    ));
    assert_eq!(s.recorded_upgrade().await?, None);
    Ok(())
}
