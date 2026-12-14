//! Upgrade pod lifecycle: starts never reuse unfinished upgrade placeholders,
//! pods without the upgrade are replaced, and rejected vs ambiguous pod creates.

use super::*;

#[rstest::rstest]
#[case::backup_unconfirmed(None, true)]
#[case::pod_unpersisted(Some(PodRuntimeUpgradeTargetState::Stopped), false)]
#[case::crashed_starts_upgrade(Some(PodRuntimeUpgradeTargetState::Started), true)]
#[tokio::test(flavor = "current_thread")]
async fn start_never_reuses_unfinished_upgrade_placeholder_pod(
    #[case] left_by: Option<PodRuntimeUpgradeTargetState>,
    #[case] persisted: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let reply = if left_by.is_none() {
        ScriptedReply::Sequence(
            vec![
                ScriptedReply::Status(tonic::Status::internal("queue full")),
                backup_enqueued(),
            ]
            .into(),
        )
    } else {
        backup_enqueued()
    };
    let mut s = subject_with(reply, None).await?;
    if let Some(target_state) = left_by {
        let target = target_state.as_str();
        held_execution(&s, target, -3600).await?;
        let op = match target_state {
            PodRuntimeUpgradeTargetState::Stopped => record_upgrade_on_held_execution(&s).await?,
            PodRuntimeUpgradeTargetState::Started => uuid::Uuid::now_v7(),
        };
        s.pods().annotate(&[
            (
                SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
                &op.to_string(),
            ),
            (SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION, target),
        ]);
        if !persisted {
            sqlx::query(sql!("UPDATE sandbox_k8s_executions SET state = 'creating', pod_uid = NULL, pod_ip = NULL, k8s_node_name = NULL WHERE sandbox_id = $1 AND active"))
                .bind(s.sandbox_id).execute(&s.db.pool).await?;
        }
    } else {
        s.upgrade().await.unwrap_err();
        s.assert_kept(false, "failed enqueue").await?;
    }
    let (upgraded_gen, _, _) = s.active_execution().await?.expect("kept execution");
    s.cache_the_pod();

    if !matches!(left_by, Some(PodRuntimeUpgradeTargetState::Started)) {
        let err = start_the_sandbox(&s).await.map(drop).unwrap_err();
        assert!(
            matches!(&err, SubstrateError::Unavailable { message } if message.contains("gone; retry")),
            "{err:?}"
        );
        assert!(!s.pods().exists());
        s.cache_the_pod();
    }

    let _ = start_the_sandbox(&s).await;
    let checkpoints = s
        .pods()
        .created_annotations(pplx_space_sandbox_pod::SANDBOX_CHECKPOINT_ANNOTATION);
    assert_ne!(
        checkpoints.last().cloned().flatten().as_deref(),
        Some(pplx_space_sandbox_pod::RUNTIME_UPGRADE_CHECKPOINT)
    );
    let (gen_after, target, _) = s.active_execution().await?.expect("start execution");
    assert!(gen_after > upgraded_gen && target.as_deref() == Some("started"));
    assert_eq!(
        s.enqueued_backups(),
        match left_by {
            None => 2,
            Some(PodRuntimeUpgradeTargetState::Stopped) => 1,
            Some(PodRuntimeUpgradeTargetState::Started) => 0,
        }
    );
    Ok(())
}

#[rstest::rstest]
#[case::crashed_start(false)]
#[case::unpersisted_upgrade(true)]
#[tokio::test(flavor = "current_thread")]
async fn pod_without_upgrade_is_replaced_and_interrupted_pod_converges_on_retry(
    #[case] unpersisted_upgrade: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let mut s = subject().await?;
    let expected_op = if unpersisted_upgrade {
        held_execution(&s, "stopped", -3600).await?;
        let op = record_upgrade_on_held_execution(&s).await?;
        s.pods().annotate(&[
            (
                SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
                &op.to_string(),
            ),
            (SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION, "stopped"),
        ]);
        sqlx::query(sql!(
            "UPDATE sandbox_k8s_executions
                SET state = 'creating', pod_uid = NULL, pod_ip = NULL, k8s_node_name = NULL
              WHERE sandbox_id = $1 AND active"
        ))
        .bind(s.sandbox_id)
        .execute(&s.db.pool)
        .await?;
        Some(op)
    } else {
        held_execution(&s, "started", -3600).await?;
        None
    };
    s.cache_the_pod();
    let op = upgraded(&s.upgrade().await?);
    if let Some(expected) = expected_op {
        assert_eq!(op, expected);
        assert_eq!(s.pods().creates.load(Ordering::SeqCst), 0);
    } else {
        assert_eq!(s.pods().creates.load(Ordering::SeqCst), 1);
    }
    s.assert_stopped_without_execution("converged").await
}

#[rstest::rstest]
#[case::rejected_first_create(true)]
#[case::ambiguous_create(false)]
#[tokio::test(flavor = "current_thread")]
async fn rejected_first_pod_create_retires_record_while_ambiguous_keeps_claim(
    #[case] rejected: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    if rejected {
        s.pods().creates_refused.store(true, Ordering::SeqCst);
    } else {
        s.pods()
            .creates_fail_uncommitted
            .store(true, Ordering::SeqCst);
    }
    let err = s.upgrade().await.unwrap_err();
    if rejected {
        assert!(matches!(err, SubstrateError::Failed { .. }), "{err:?}");
        s.assert_stopped_without_execution("rejected").await?;
    } else {
        assert!(
            matches!(&err, SubstrateError::Unavailable { message } if message.contains("may still land")),
            "{err:?}"
        );
        let (_, target, live) = s.active_execution().await?.expect("kept execution");
        assert_eq!((target.as_deref(), live), (Some("stopped"), true));
        assert!(s.recorded_upgrade().await?.is_some());
        s.pods()
            .creates_fail_uncommitted
            .store(false, Ordering::SeqCst);
        s.end_the_lease().await?;
        upgraded(&s.upgrade().await?);
    }
    Ok(())
}
