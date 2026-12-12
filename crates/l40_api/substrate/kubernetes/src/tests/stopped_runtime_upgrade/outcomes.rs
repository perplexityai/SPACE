//! Upgrade outcomes: success, rollback/refusal without backup, placement
//! preservation, and unsettled retries converging once the lease ends.

use super::*;

#[rstest::rstest]
#[case::upgraded(Report::Upgraded { publish: true })]
#[case::already_on_target(Report::AlreadyOnTarget)]
#[tokio::test(flavor = "current_thread")]
async fn upgrade_boots_and_leaves_sandbox_stopped(#[case] report: Report) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    s.node().report(report);
    let decided = s
        .substrate
        .decide_runtime_upgrade(s.sandbox_id, UpgradeActivation::Start, None)
        .await?
        .expect("start decision");
    let start = decided.pod_upgrade(s.sandbox_id, PodRuntimeUpgradeTargetState::Started, 0);
    let stay_stopped = decided.pod_upgrade(s.sandbox_id, PodRuntimeUpgradeTargetState::Stopped, 0);

    let operation = upgraded(&s.upgrade().await?);
    assert_ne!(operation, start.operation_id);
    assert_ne!(operation, stay_stopped.operation_id);
    s.pods()
        .assert_every_create_upgrades(&operation.to_string(), "stopped");
    for (k, v) in [
        (SANDBOX_RUNTIME_UPGRADE_TARGET_ENVIRONMENT_ANNOTATION, E1),
        (SANDBOX_RUNTIME_UPGRADE_MEMORY_LOSS_ANNOTATION, "false"),
        (
            SANDBOX_RUNTIME_UPGRADE_AUTHORIZATION_ID_ANNOTATION,
            stay_stopped.authorization_id.as_str(),
        ),
    ] {
        assert_eq!(s.pods().created_annotation(k).as_deref(), Some(v), "{k}");
    }
    assert!(s.node().wakes.lock().unwrap().is_empty() && s.enqueued_backups() == 1);
    s.assert_stopped_without_execution("upgraded").await
}

#[rstest::rstest]
#[case::rolled_back(Report::RolledBack, "rolled back", false)]
#[case::refused(Report::Refused, "was refused before it began", true)]
#[case::not_started(Report::Absent, "refused before it began", false)]
#[tokio::test(flavor = "current_thread")]
async fn settled_non_target_retires_without_backup_and_preserves_placement(
    #[case] report: Report,
    #[case] reason: &str,
    #[case] lasting: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    if matches!(report, Report::Absent) {
        s.pods().end_container();
    }
    for attempt in 1..=2 {
        s.node().report(report);
        let err = s.upgrade().await.unwrap_err();
        let msg = match (&err, lasting) {
            (SubstrateError::FailedPrecondition { message }, true)
            | (SubstrateError::Unavailable { message }, false) => message,
            _ => panic!("attempt {attempt}: {err:?}"),
        };
        assert!(msg.contains(reason) && s.enqueued_backups() == 0);
        assert_eq!(s.pods().creates.load(Ordering::SeqCst), attempt);
        s.assert_stopped_without_execution("settled failure")
            .await?;
    }
    let uids = s.pods().created_uids();
    assert_ne!(uids[0], uids[1]);
    let resident = pplx_space_sandbox_residency::active_resident_predicate(
        "s",
        "$1",
        pplx_space_sandbox_residency::ResidencyEvidence::LifecycleOnly,
    );
    let counted: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(sql!(format!(
        "SELECT COUNT(*) FROM sandboxes s WHERE s.id = $2 AND {resident}"
    ))))
    .bind(s.node_id)
    .bind(s.sandbox_id)
    .fetch_one(&s.db.pool)
    .await?;
    assert_eq!(counted, 1);
    assert_eq!(
        s.substrate
            .store
            .disk_pin_node_name(s.sandbox_id)
            .await?
            .as_deref(),
        Some(WORKER_NODE)
    );
    Ok(())
}

#[rstest::rstest]
#[case::in_progress(Report::InProgress)]
#[case::unpublished(Report::Upgraded { publish: false })]
#[case::earlier_rollback(Report::EarlierRollback)]
#[case::unnamed_rollback(Report::UnnamedRollback)]
#[tokio::test(flavor = "current_thread")]
async fn unsettled_upgrade_keeps_pod_and_lease_until_retry_converges(
    #[case] report: Report,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    s.node().report(report);
    assert!(matches!(
        s.upgrade_unsettled().await,
        SubstrateError::Timeout { .. }
    ));
    s.assert_kept(true, "unsettled").await?;
    assert_eq!(s.enqueued_backups(), 0);
    assert!(matches!(
        s.upgrade().await,
        Err(SubstrateError::Unavailable { .. })
    ));

    s.end_the_lease().await?;
    let recorded = s.recorded_upgrade().await?.expect("recorded");
    s.node().report(Report::Upgraded { publish: true });
    assert_eq!(upgraded(&s.upgrade().await?), recorded);
    assert_eq!(s.enqueued_backups(), 1);
    s.assert_stopped_without_execution("converged").await
}
