//! Prechecks: lifecycle, encryption, policy, disk pin, node eligibility, and slot reuse.

use super::*;

#[rstest::rstest]
#[case::already_allowed("allowed")]
#[case::stranded("stranded")]
#[case::encrypted("encrypted")]
#[case::evacuating("evacuating")]
#[case::no_node("no_node")]
#[case::pin_unregistered("pin_unregistered")]
#[case::pin_history_only("pin_history_only")]
#[case::pin_replacing("pin_replacing")]
#[case::node_gone("node_gone")]
#[case::node_outside_selector("node_outside_selector")]
#[case::node_not_ready("node_not_ready")]
#[tokio::test(flavor = "current_thread")]
async fn prechecks_refuse_before_placing_anything(#[case] kind: &str) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let mut s = subject().await?;
    let pool = &s.db.pool;
    match kind {
        "allowed" => {
            s.publish_upgraded().await?;
            assert_eq!(s.upgrade().await?, StoppedRuntimeUpgrade::AsRecorded);
            s.assert_nothing_placed_or_sent(kind);
            return s.assert_stopped_without_execution(kind).await;
        }
        "stranded" => {
            sqlx::query(sql!(
                "UPDATE runtime_environments SET upgrade_edges = '{}' WHERE environment_ref = $1"
            ))
            .bind(E0)
            .execute(pool)
            .await?;
        }
        "encrypted" => {
            sqlx::query(sql!(
                "UPDATE sandboxes SET volume_encryption = TRUE WHERE id = $1"
            ))
            .bind(s.sandbox_id)
            .execute(pool)
            .await?;
        }
        "evacuating" => {
            sqlx::query(sql!("UPDATE sandboxes SET evacuation_restore_target = 'stopped', active_node_id = NULL WHERE id = $1"))
                .bind(s.sandbox_id).execute(pool).await?;
        }
        "no_node" => {
            sqlx::query(sql!(
                "UPDATE sandboxes SET active_node_id = NULL, target_node_id = NULL WHERE id = $1"
            ))
            .bind(s.sandbox_id)
            .execute(pool)
            .await?;
            sqlx::query(sql!(
                "UPDATE sandbox_k8s_executions SET k8s_node_name = NULL WHERE sandbox_id = $1"
            ))
            .bind(s.sandbox_id)
            .execute(pool)
            .await?;
            pplx_space_db_test_fixtures::publish_ready_disk_artifact(
                pool,
                s.sandbox_id,
                pplx_space_snapshot_model::LocalArtifactId::new(),
                "s3://space-test/evacuated-disk?region=us-east-1",
            )
            .await?;
        }
        "pin_unregistered" => {
            sqlx::query(sql!("DELETE FROM node_k8s WHERE node_id = $1"))
                .bind(s.node_id)
                .execute(pool)
                .await?;
        }
        "pin_history_only" => {
            sqlx::query(sql!(
                "UPDATE sandboxes SET active_node_id = NULL WHERE id = $1"
            ))
            .bind(s.sandbox_id)
            .execute(pool)
            .await?;
        }
        "pin_replacing" => {
            let target = pplx_space_k8s_node_id::space_k8s_node_id("node-target", "worker");
            pplx_space_db_test_fixtures::insert_ready_worker_node(pool, target).await?;
            sqlx::query(sql!(
                "UPDATE sandboxes SET target_node_id = $2 WHERE id = $1"
            ))
            .bind(s.sandbox_id)
            .bind(target)
            .execute(pool)
            .await?;
        }
        "node_gone" => s.substrate = s.cluster.substrate_with_nodes(pool, vec![]),
        "node_outside_selector" => {
            let mut w = worker_node();
            w.metadata.labels = None;
            s.substrate = s.cluster.substrate_with_nodes(pool, vec![w]);
        }
        "node_not_ready" => {
            let mut w = worker_node();
            if let Some(c) = w.status.as_mut().and_then(|st| st.conditions.as_mut()) {
                c[0].status = "False".to_string();
            }
            s.substrate = s.cluster.substrate_with_nodes(pool, vec![w]);
        }
        other => unreachable!("{other}"),
    }
    let err = s.upgrade().await.unwrap_err();
    let retryable = matches!(kind, "evacuating" | "node_not_ready");
    assert_eq!(
        matches!(err, SubstrateError::Unavailable { .. }),
        retryable,
        "{kind}: {err:?}"
    );
    assert_eq!(
        matches!(err, SubstrateError::FailedPrecondition { .. }),
        !retryable,
        "{kind}: {err:?}"
    );
    s.assert_nothing_placed_or_sent(kind);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn only_a_stopped_sandbox_is_upgraded_without_a_start() -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let s = subject().await?;
    for (lc, repl, retryable) in [
        ("started", false, false),
        ("suspended", false, false),
        ("restoring", false, false),
        ("restoring", true, true),
        ("deleted", false, false),
    ] {
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle = $2,
                    evacuation_restore_target = CASE WHEN $3 THEN 'stopped' END
              WHERE id = $1"
        ))
        .bind(s.sandbox_id)
        .bind(lc)
        .bind(repl)
        .execute(&s.db.pool)
        .await?;
        let err = s.upgrade().await.unwrap_err();
        assert_eq!(
            matches!(err, SubstrateError::Unavailable { .. }),
            retryable,
            "{lc}/{repl}: {err:?}"
        );
        assert_eq!(
            matches!(err, SubstrateError::Conflict { .. }),
            !retryable,
            "{lc}/{repl}: {err:?}"
        );
        s.assert_nothing_placed_or_sent(lc);
    }
    Ok(())
}

#[rstest::rstest]
#[case::carrying_the_operation(true)]
#[case::without_the_operation(false)]
#[tokio::test(flavor = "current_thread")]
async fn retry_reusing_pod_on_full_node_needs_no_new_slot(
    #[case] carried: bool,
) -> Result<(), BoxError> {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let mut s = subject().await?;
    held_execution(&s, "stopped", -3600).await?;
    let op = record_upgrade_on_held_execution(&s).await?;
    if carried {
        s.pods().annotate(&[
            (
                SANDBOX_RUNTIME_UPGRADE_OPERATION_ID_ANNOTATION,
                &op.to_string(),
            ),
            (SANDBOX_RUNTIME_UPGRADE_TARGET_STATE_ANNOTATION, "stopped"),
        ]);
    }
    s.pods().request_network_slots(1);
    s.cache_pod(Some(1));
    let outcome = s.upgrade().await;
    if carried {
        assert_eq!(upgraded(&outcome?), op);
        assert_eq!(s.pods().creates.load(Ordering::SeqCst), 0);
        s.assert_stopped_without_execution("reused").await
    } else {
        assert!(
            matches!(outcome, Err(SubstrateError::Unavailable { ref message }) if message.contains("network slot"))
        );
        s.assert_nothing_placed_or_sent("full");
        Ok(())
    }
}
