//! Disk backup ordering, owed-backup settlement, deadline enforcement, and stale-pod debt.

use super::*;

#[rstest::rstest]
#[case::unavailable_retries(tonic::Status::unavailable("host mutation busy"), None)]
#[case::transient_keeps(tonic::Status::internal("queue full"), Some(false))]
#[case::lasting_keeps(tonic::Status::failed_precondition("missing files"), Some(true))]
#[tokio::test(flavor = "current_thread")]
async fn backup_enqueue_via_node_retries_or_keeps_execution(
    #[case] first_status: tonic::Status,
    #[case] fails_first: Option<bool>,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject_with(
        ScriptedReply::Sequence(
            vec![ScriptedReply::Status(first_status), backup_enqueued()].into(),
        ),
        None,
    )
    .await?;
    s.pods().addressless.store(true, Ordering::SeqCst);
    if let Some(lasting) = fails_first {
        let err = s.upgrade().await.unwrap_err();
        assert_eq!(
            matches!(err, SubstrateError::FailedPrecondition { .. }),
            lasting,
            "{err:?}"
        );
        assert_eq!(
            matches!(err, SubstrateError::Unavailable { .. }),
            !lasting,
            "{err:?}"
        );
        s.assert_kept(false, "backup failed").await?;
    }
    upgraded(&s.upgrade().await?);
    assert_eq!(s.enqueued_backups(), 2);
    s.assert_stopped_without_execution("backed up").await
}

#[tokio::test(flavor = "current_thread")]
async fn owed_backup_deletes_pod_abandons_operation_and_enforces_deadline() -> Result<(), BoxError>
{
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let mut s = subject().await?;
    held_execution(&s, "stopped", -3600).await?;
    let op = record_upgrade_on_held_execution(&s).await?;
    s.cache_the_pod();

    let err = s
        .substrate
        .enqueue_backup_owed_by_stopped_upgrade(s.sandbox_id)
        .await
        .unwrap_err();
    assert!(
        matches!(&err, SubstrateError::Unavailable { message } if message.contains("gone; retry")),
        "{err:?}"
    );
    assert!(!s.pods().exists() && s.enqueued_backups() == 0);

    s.cache_the_pod();
    assert_eq!(
        s.substrate
            .enqueue_backup_owed_by_stopped_upgrade(s.sandbox_id)
            .await?,
        Some(op)
    );
    assert_eq!(s.node().abandons(), vec![(op.to_string(), true)]);
    assert_eq!(s.enqueued_backups(), 1);
    assert_eq!(s.active_execution().await?, None);

    let stalled: pplx_space_node_api_sim::CallObserver =
        std::sync::Arc::new(|| Box::pin(tokio::time::sleep(Duration::from_secs(10))));
    let s2 = subject_with(backup_enqueued(), Some(stalled)).await?;
    held_execution(&s2, "stopped", -3600).await?;
    let _ = record_upgrade_on_held_execution(&s2).await?;
    *s2.pods().pod.lock().unwrap() = None;
    let started = tokio::time::Instant::now();
    let err = s2
        .substrate
        .enqueue_backup_owed_by_stopped_upgrade(s2.sandbox_id)
        .await
        .unwrap_err();
    assert!(
        matches!(err, SubstrateError::Unavailable { .. })
            && started.elapsed() < Duration::from_secs(5)
    );
    Ok(())
}

#[rstest::rstest]
#[case::node_gone("node_gone", true)]
#[case::sandbox_unknown("sandbox_unknown", true)]
#[case::refused("refused", true)]
#[case::abandon_invalid("abandon_invalid", true)]
#[case::not_yet_stopped("not_yet_stopped", false)]
#[tokio::test(flavor = "current_thread")]
async fn owed_backup_refusals_classify_lasting_vs_retryable(
    #[case] kind: &str,
    #[case] lasting: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let reply = match kind {
        "sandbox_unknown" => ScriptedReply::Status(tonic::Status::not_found("no such sandbox")),
        "refused" => ScriptedReply::Status(tonic::Status::failed_precondition("no backup config")),
        "not_yet_stopped" => ScriptedReply::Status(tonic::Status::aborted("still stopping")),
        _ => backup_enqueued(),
    };
    let mut s = subject_with(reply, None).await?;
    held_execution(&s, "stopped", -3600).await?;
    let _ = record_upgrade_on_held_execution(&s).await?;
    *s.pods().pod.lock().unwrap() = None;
    if kind == "node_gone" {
        s.substrate = s.cluster.substrate_with_nodes(&s.db.pool, vec![]);
    }
    if kind == "abandon_invalid" {
        s.node().refuse_abandons(tonic::Code::InvalidArgument);
    }
    let err = s
        .substrate
        .enqueue_backup_owed_by_stopped_upgrade(s.sandbox_id)
        .await
        .unwrap_err();
    assert_eq!(
        matches!(err, SubstrateError::FailedPrecondition { .. }),
        lasting,
        "{kind}: {err:?}"
    );
    assert_eq!(
        matches!(err, SubstrateError::Unavailable { .. }),
        !lasting,
        "{kind}: {err:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stale_upgrade_pod_after_lost_create_deletes_pod_and_keeps_backup_debt()
-> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let mut s = subject().await?;
    s.pods()
        .creates_fail_after_commit
        .store(true, Ordering::SeqCst);
    s.pods().created_pods_fail.store(true, Ordering::SeqCst);
    s.upgrade().await.unwrap_err();

    let (generation, target, live) = s.active_execution().await?.expect("kept execution");
    assert_eq!((target.as_deref(), live), (Some("stopped"), false));
    assert!(s.recorded_upgrade().await?.is_some());
    assert!(
        !s.pods().exists(),
        "cleanup must delete the terminal upgrade pod"
    );

    s.pods()
        .creates_fail_after_commit
        .store(false, Ordering::SeqCst);
    s.pods().created_pods_fail.store(false, Ordering::SeqCst);
    s.cache_the_pod();
    let enqueued = s.enqueued_backups();
    let _ = start_the_sandbox(&s).await;
    assert_eq!(s.enqueued_backups(), enqueued + 1);
    assert!(s.active_execution().await?.expect("start").0 > generation);
    Ok(())
}
