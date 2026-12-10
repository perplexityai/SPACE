//! Retiring the upgrade's execution: pod delete failures, stale retire after
//! takeover during backup, adopted/finished-elsewhere pods, and error mapping.

use super::*;

#[rstest::rstest]
#[case::upgraded(Report::Upgraded { publish: true }, "delete", false)]
#[case::rolled_back(Report::RolledBack, "rolled back", false)]
#[case::uid_changed(Report::Upgraded { publish: true }, "no longer the one", true)]
#[tokio::test(flavor = "current_thread")]
async fn unretired_execution_answers_retryably_until_retry_retires_it(
    #[case] report: Report,
    #[case] reason: &str,
    #[case] uid_precondition_fails: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    s.node().report(report);
    if uid_precondition_fails {
        s.pods()
            .replace_before_deletes
            .store(true, Ordering::SeqCst);
    } else {
        s.pods().failing_deletes.store(
            if matches!(report, Report::RolledBack) {
                2
            } else {
                1
            },
            Ordering::SeqCst,
        );
    }
    let err = s.upgrade().await.unwrap_err();
    assert!(
        matches!(&err, SubstrateError::Unavailable { message } if message.contains(reason)),
        "{err:?}"
    );
    s.assert_kept(false, "unretired").await?;
    s.pods()
        .replace_before_deletes
        .store(false, Ordering::SeqCst);

    let outcome = s.upgrade().await;
    if matches!(report, Report::RolledBack) {
        assert!(
            matches!(outcome, Err(SubstrateError::Unavailable { .. })) && s.enqueued_backups() == 0
        );
    } else {
        upgraded(&outcome?);
    }
    s.assert_stopped_without_execution("after retry").await
}

#[tokio::test(flavor = "current_thread")]
async fn stale_retire_after_takeover_during_backup_keeps_retrys_pod() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let (takeover, done) = (
        std::sync::Arc::new(tokio::sync::Notify::new()),
        std::sync::Arc::new(tokio::sync::Notify::new()),
    );
    let (t2, d2) = (takeover.clone(), done.clone());
    let observer: pplx_space_node_api_sim::CallObserver = std::sync::Arc::new(move || {
        let (t, d) = (t2.clone(), d2.clone());
        Box::pin(async move {
            t.notify_one();
            d.notified().await;
        })
    });
    let s = subject_with(backup_enqueued(), Some(observer)).await?;
    held_execution(&s, "stopped", -3600).await?;
    let attempt = left_by(&s).await?;
    let (pool, sandbox_id) = (s.db.pool.clone(), s.sandbox_id);
    let driver = tokio::spawn(async move {
        takeover.notified().await;
        sqlx::query(sql!("UPDATE sandbox_k8s_executions SET activation_attempt_id = gen_random_uuid() WHERE sandbox_id = $1 AND active"))
            .bind(sandbox_id).execute(&pool).await.unwrap();
        done.notify_one();
    });
    let err = s
        .substrate
        .retire_upgrade_boot(
            s.sandbox_id,
            7,
            attempt,
            None,
            Some(tokio::time::Instant::now() + Duration::from_secs(5)),
        )
        .await
        .unwrap_err();
    driver.await?;
    assert!(
        matches!(&err, SubstrateError::Unavailable { message } if message.contains("changed before its pod was deleted")),
        "{err:?}"
    );
    assert!(s.pods().exists(), "stale retire deleted the retry's pod");
    Ok(())
}

#[rstest::rstest]
#[case::adopted(true, false, true, true)]
#[case::adopted_before_backup(true, true, true, true)]
#[case::finished_elsewhere(false, false, true, true)]
#[case::finished_before_backup(false, true, true, true)]
#[case::finished_other_op(false, false, false, false)]
#[tokio::test(flavor = "current_thread")]
async fn retire_that_lost_execution_respects_adopter_and_backup(
    #[case] adopted: bool,
    #[case] backup: bool,
    #[case] uid_recorded: bool,
    #[case] pod_carries_op: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    held_execution(&s, "stopped", 3600).await?;
    if !adopted {
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions SET active = FALSE WHERE sandbox_id = $1"
        ))
        .bind(s.sandbox_id)
        .execute(&s.db.pool)
        .await?;
    }
    let op = uuid::Uuid::now_v7();
    let carried = if pod_carries_op {
        op
    } else {
        uuid::Uuid::now_v7()
    };
    s.pods().annotate(&[(
        SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
        &carried.to_string(),
    )]);
    let pod_name = format!("space-sbx-{}-g7", s.sandbox_id.as_uuid().simple());
    let booted = crate::adapter::BootedPod {
        uid: uid_recorded
            .then(|| pplx_space_k8s_ids::PodUid::parse(format!("{pod_name}-uid")))
            .transpose()?,
        name: pod_name,
        operation_id: op,
    };
    let retired = s
        .substrate
        .retire_upgrade_boot(
            s.sandbox_id,
            7,
            pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
            Some(booted),
            backup.then(tokio::time::Instant::now),
        )
        .await;
    assert_eq!(retired.is_err(), backup, "{retired:?}");
    assert_eq!(s.pods().exists(), adopted || !pod_carries_op);
    Ok(())
}

#[test]
fn unretired_settled_failure_is_retryable_unless_unretirable() {
    use crate::adapter::unretired_settled_failure;
    let rolled = || SubstrateError::Unavailable {
        message: "rolled back".to_string(),
    };
    assert!(matches!(
        unretired_settled_failure(rolled(), SubstrateError::Failed { message: "invalid pod".to_string() }),
        SubstrateError::Failed { message } if message.contains("rolled back") && message.contains("invalid pod")
    ));
    assert!(matches!(
        unretired_settled_failure(rolled(), SubstrateError::Unavailable { message: "delete failed".to_string() }),
        SubstrateError::Unavailable { message } if message.contains("rolled back") && message.contains("delete failed")
    ));
}
