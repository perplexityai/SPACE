//! Service-layer tests for runtime-upgrade retention configuration, startup
//! grace, retry `last_seen_at` refreshes, busy-lock pruning guards, and the
//! replay of a finished upgrade after its sandbox's row is evicted.

use std::time::Duration;

use pplx_space_execution_spec::ExecutionMetadata;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::LocalArtifactId;

use super::{
    DEFAULT_RETENTION, RECOMMENDED_MIN_RETENTION, STARTUP_PRUNE_GRACE, parse_retention_env,
};
use crate::db::runtime_upgrade_retention::{
    RuntimeUpgradeRetentionPruner, backdate_retained_runtime_upgrade_for_test,
};
use crate::node_manager_transport::fake::FakeNodeManager;
use crate::proto::{
    RuntimeUpgradeStageFrom, RuntimeUpgradeStatus, SandboxSubstrateKind, WakeRequest,
    WakeRuntimeUpgrade, WakeStartContext, WakeTargetState,
};
use crate::service::SandboxManagerService;
use crate::service::activation_support::internal_request;
use crate::service::runtime_upgrade::node_effects::tests::{certified_target, fixture};
use crate::service::runtime_upgrade::rpc::tests::{
    POD_UID, abandon, authorization, operation, pod_identity, pod_upgrade, report,
    report_for_attempt, retire, upgrade,
};
use crate::state::SandboxState;

fn with_retention(
    service: &SandboxManagerService,
    retention: Option<Duration>,
) -> SandboxManagerService {
    SandboxManagerService {
        runtime_upgrade_retention: retention,
        ..service.clone()
    }
}

fn backdate(
    service: &SandboxManagerService,
    operation_id: crate::db::RuntimeUpgradeOperationId,
    secs: u64,
) {
    backdate_retained_runtime_upgrade_for_test(
        &service.db.lock().unwrap(),
        operation_id,
        secs,
        Some(secs),
    )
    .unwrap();
}

fn refused_suspended_request(
    sandbox_id: &str,
    target: &ExecutionMetadata,
    checkpoint: LocalArtifactId,
    operation_id: crate::db::RuntimeUpgradeOperationId,
) -> crate::proto::UpgradeRuntimeRequest {
    let mut req = pod_upgrade(sandbox_id, target, operation_id, WakeTargetState::Started);
    req.checkpoint_local_artifact_id = Some(checkpoint.to_string());
    req.authorization.as_mut().unwrap().memory_loss = false;
    req
}

#[test]
fn parse_retention_env_defaults_disables_and_fails_closed_on_invalid_values() {
    for unset in [None, Some(""), Some("   ")] {
        assert_eq!(parse_retention_env(unset), Some(DEFAULT_RETENTION));
    }
    for disabled in ["0", " 0 ", "off", "OFF", "false", "FALSE", "no", "disabled"] {
        assert_eq!(
            parse_retention_env(Some(disabled)),
            None,
            "{disabled:?} must disable pruning"
        );
    }
    assert_eq!(
        parse_retention_env(Some("3600")),
        Some(RECOMMENDED_MIN_RETENTION)
    );
    assert_eq!(
        parse_retention_env(Some("60")),
        Some(Duration::from_secs(60))
    );
    for invalid in ["7d", "-1", "forever", "true", "18446744073709551616"] {
        assert_eq!(
            parse_retention_env(Some(invalid)),
            None,
            "{invalid:?} must fail closed"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn delayed_attempt_retries_extend_idle_retention_while_reads_and_busy_locks_preserve_invariants()
 {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let checkpoint = f.adopt_checkpoint();
    let target = certified_target(&f.source);
    let service = with_retention(&f.service, Some(DEFAULT_RETENTION));

    let retried_op = operation();
    let read_only_op = operation();
    for op in [retried_op, read_only_op] {
        let err = upgrade(
            &service,
            refused_suspended_request(&f.sandbox_id, &target, checkpoint, op),
        )
        .await
        .expect_err("missing memory_loss authorization refuses the attempt");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
    }

    crate::db::delete_sandbox(&service.db.lock().unwrap(), &f.sandbox_id).unwrap();

    let now = u64::try_from(crate::db::now_epoch_i64().unwrap()).unwrap();
    let ten_days_ago = now - 10 * 24 * 60 * 60;
    for op in [retried_op, read_only_op] {
        backdate(&service, op, ten_days_ago);
    }

    // `start_runtime_upgrade_recovery` holds pruning off for `STARTUP_PRUNE_GRACE`
    // so post-restart retries can check in before the first sweep.
    let shutdown = tokio_util::sync::CancellationToken::new();
    let tracker = tokio_util::task::TaskTracker::new();
    service.start_runtime_upgrade_recovery(shutdown.clone(), &tracker);
    tracker.close();

    tokio::time::advance(STARTUP_PRUNE_GRACE - Duration::from_secs(30)).await;
    assert_eq!(
        report_for_attempt(&service, &f.sandbox_id, read_only_op, POD_UID).status,
        RuntimeUpgradeStatus::Refused as i32
    );

    // Delayed retry of `retried_op` after sandbox deletion refuses without
    // staging and refreshes `last_seen_at`, while `GetRuntimeUpgrade` on
    // `read_only_op` stays read-only.
    let mut staged_retry =
        refused_suspended_request(&f.sandbox_id, &target, checkpoint, retried_op);
    staged_retry.stage_from = Some(RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{}/{checkpoint}?region=us-east-1",
            f.sandbox_id
        ),
        suspend_restore_source_node: None,
    });
    let retry_err = upgrade(&service, staged_retry)
        .await
        .expect_err("settled attempt refusal replays after sandbox deletion");
    assert_eq!(
        retry_err.code(),
        tonic::Code::FailedPrecondition,
        "{retry_err}"
    );
    assert_eq!(
        report_for_attempt(&service, &f.sandbox_id, read_only_op, POD_UID).status,
        RuntimeUpgradeStatus::Refused as i32
    );

    // Once `STARTUP_PRUNE_GRACE` elapses, the recovery task prunes `read_only_op`
    // while `retried_op` survives on its refreshed `last_seen_at`.
    tokio::time::advance(Duration::from_secs(90)).await;
    tokio::task::yield_now().await;
    shutdown.cancel();
    tracker.wait().await;
    assert_eq!(
        report_for_attempt(&service, &f.sandbox_id, read_only_op, POD_UID).status,
        RuntimeUpgradeStatus::Absent as i32
    );
    assert_eq!(
        report_for_attempt(&service, &f.sandbox_id, retried_op, POD_UID).status,
        RuntimeUpgradeStatus::Refused as i32
    );

    // Same-sandbox mismatch refreshes `last_seen_at`; cross-sandbox mismatch
    // gets `INVALID_ARGUMENT` without pinning another sandbox's record.
    let mut pruner = RuntimeUpgradeRetentionPruner::default();
    backdate(&service, retried_op, ten_days_ago);
    let same_sandbox_mismatch = upgrade(
        &service,
        pod_upgrade(&f.sandbox_id, &target, retried_op, WakeTargetState::Stopped),
    )
    .await
    .expect_err("reusing operation_id with different target_state is refused");
    assert_eq!(
        same_sandbox_mismatch.code(),
        tonic::Code::InvalidArgument,
        "{same_sandbox_mismatch}"
    );
    assert_eq!(
        service
            .prune_retained_runtime_upgrades(&mut pruner)
            .await
            .unwrap()
            .deleted_attempt_outcomes,
        0
    );

    backdate(&service, retried_op, ten_days_ago);
    let other_sandbox = SandboxId::new().to_string();
    let cross_sandbox_mismatch = upgrade(
        &service,
        pod_upgrade(
            &other_sandbox,
            &target,
            retried_op,
            WakeTargetState::Started,
        ),
    )
    .await
    .expect_err("reusing operation_id for another sandbox is refused");
    assert_eq!(
        cross_sandbox_mismatch.code(),
        tonic::Code::InvalidArgument,
        "{cross_sandbox_mismatch}"
    );

    // An in-flight per-sandbox upgrade lock holds pruning off until released.
    let lock = service.auto_lifecycle.runtime_upgrade_lock(&f.sandbox_id);
    let held = lock.lock_owned().await;
    assert_eq!(
        service
            .prune_retained_runtime_upgrades(&mut pruner)
            .await
            .unwrap()
            .deleted_attempt_outcomes,
        0
    );
    drop(held);

    let pruned = service
        .prune_retained_runtime_upgrades(&mut pruner)
        .await
        .unwrap();
    assert_eq!(pruned.deleted_attempt_outcomes, 1);
    assert_eq!(
        report_for_attempt(&service, &f.sandbox_id, retried_op, POD_UID).status,
        RuntimeUpgradeStatus::Absent as i32
    );

    // After pruning, a delayed retry without `stage_from` cannot run again
    // because the sandbox already left the node before pruning was eligible.
    let post_prune_retry = upgrade(
        &service,
        refused_suspended_request(&f.sandbox_id, &target, checkpoint, retried_op),
    )
    .await
    .expect_err("evicted sandbox without stage_from cannot run after prune");
    assert_eq!(
        post_prune_retry.code(),
        tonic::Code::NotFound,
        "{post_prune_retry}"
    );
    f.assert_no_node_calls();
}

#[tokio::test(start_paused = true)]
async fn late_upgrade_and_wake_calls_extend_abandoned_operation_retention_until_idle() {
    let f = fixture(SandboxState::Stopped, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let service = with_retention(&f.service, Some(DEFAULT_RETENTION));
    let disabled_service = with_retention(&f.service, None);
    let mut pruner = RuntimeUpgradeRetentionPruner::default();

    let operation_id = operation();
    upgrade(
        &service,
        pod_upgrade(
            &f.sandbox_id,
            &f.source,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .expect("already-on-target outcome is recorded with no attempt_outcomes row");
    abandon(&service, &f.sandbox_id, operation_id)
        .await
        .expect("operation is abandoned");

    let now = u64::try_from(crate::db::now_epoch_i64().unwrap()).unwrap();
    let ten_days_ago = now - 10 * 24 * 60 * 60;
    backdate(&service, operation_id, ten_days_ago);

    let other_sandbox = SandboxId::new().to_string();
    let mismatch = upgrade(
        &service,
        pod_upgrade(
            &f.sandbox_id,
            &f.source,
            operation_id,
            WakeTargetState::Started,
        ),
    )
    .await
    .expect_err("parameter mismatch on same sandbox is refused");
    assert_eq!(mismatch.code(), tonic::Code::InvalidArgument, "{mismatch}");

    crate::db::delete_sandbox(&service.db.lock().unwrap(), &f.sandbox_id).unwrap();
    assert_eq!(
        service
            .prune_retained_runtime_upgrades(&mut pruner)
            .await
            .unwrap()
            .deleted_abandoned,
        0
    );

    backdate(&service, operation_id, ten_days_ago);
    // The operation's own request: its already-on-target outcome outlives
    // the row and refuses any other as naming another operation.
    let late_upgrade = upgrade(
        &service,
        pod_upgrade(
            &f.sandbox_id,
            &f.source,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .expect_err("abandoned operation refuses late UpgradeRuntime");
    assert_eq!(
        late_upgrade.code(),
        tonic::Code::FailedPrecondition,
        "{late_upgrade}"
    );
    assert_eq!(
        service
            .prune_retained_runtime_upgrades(&mut pruner)
            .await
            .unwrap()
            .deleted_abandoned,
        0
    );

    // Late `Wake` carrying `runtime_upgrade` refuses before staging and
    // refreshes `last_seen_at` as well.
    backdate(&service, operation_id, ten_days_ago);
    let checkpoint = LocalArtifactId::new();
    let mut direct = pod_identity(&f.sandbox_id, POD_UID, 4);
    direct.pod_uid = None;
    direct.substrate_kind = SandboxSubstrateKind::Direct as i32;
    let late_wake = service
        .wake(internal_request(WakeRequest {
            sandbox_id: f.sandbox_id.clone(),
            blocking: true,
            start_context: Some(WakeStartContext {
                route_identity: Some(direct),
                suspend_restore_storage_uri: Some(format!(
                    "s3://space-test/suspend/{}/{checkpoint}?region=us-east-1",
                    f.sandbox_id
                )),
                expected_local_artifact_id: Some(checkpoint.to_string()),
                ..Default::default()
            }),
            runtime_upgrade: Some(WakeRuntimeUpgrade {
                operation_id: operation_id.to_string(),
                target_environment: target.environment().unwrap().to_string(),
                authorization: Some(authorization()),
                checkpoint_local_artifact_id: Some(checkpoint.to_string()),
            }),
            ..Default::default()
        }))
        .await
        .expect_err("abandoned operation refuses late Wake before staging");
    assert_eq!(
        late_wake.code(),
        tonic::Code::FailedPrecondition,
        "{late_wake}"
    );
    assert!(late_wake.message().contains("abandoned"), "{late_wake}");
    assert_eq!(
        service
            .prune_retained_runtime_upgrades(&mut pruner)
            .await
            .unwrap()
            .deleted_abandoned,
        0
    );

    // Cross-sandbox calls do not refresh `last_seen_at`, and disabled retention
    // (`None`) is a no-op.
    backdate(&service, operation_id, ten_days_ago);
    assert_eq!(
        upgrade(
            &service,
            pod_upgrade(
                &other_sandbox,
                &target,
                operation_id,
                WakeTargetState::Stopped
            ),
        )
        .await
        .unwrap_err()
        .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        abandon(&service, &other_sandbox, operation_id)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
    assert_eq!(
        disabled_service
            .prune_retained_runtime_upgrades(&mut pruner)
            .await,
        None
    );

    let pruned = service
        .prune_retained_runtime_upgrades(&mut pruner)
        .await
        .unwrap();
    assert_eq!(pruned.deleted_abandoned, 1);
    assert!(!report(&service, &f.sandbox_id, operation_id).abandoned);

    // After pruning, a late `UpgradeRuntime` without `stage_from` cannot run on
    // the node because the sandbox already left before pruning was eligible.
    let post_prune_call = upgrade(
        &service,
        pod_upgrade(
            &f.sandbox_id,
            &target,
            operation_id,
            WakeTargetState::Stopped,
        ),
    )
    .await
    .expect_err("evicted sandbox without stage_from cannot run after abandonment prune");
    assert_eq!(
        post_prune_call.code(),
        tonic::Code::NotFound,
        "{post_prune_call}"
    );

    // Restart drain refuses the writer lease and skips pruning.
    let draining_op = operation();
    abandon(&service, &f.sandbox_id, draining_op)
        .await
        .expect("operation is abandoned before restart drain");
    backdate(&service, draining_op, ten_days_ago);
    service.begin_draining_for_restart();
    assert_eq!(
        service.prune_retained_runtime_upgrades(&mut pruner).await,
        None
    );
    assert!(report(&service, &f.sandbox_id, draining_op).abandoned);
    f.assert_no_node_calls();
}

/// A delayed retry of an upgrade that already booted the sandbox, as
/// kubelet's `Create` for the upgrade's pod arrives after the node evicted the
/// sandbox's row and staged the sandbox there again, never stages, fences or
/// boots it a second time: the row's deletion keeps the retired upgrade as an
/// `upgraded` outcome, which outlives the row. The outcome is pruned only
/// once the sandbox's row has been gone for the retention window, counted from
/// the eviction.
#[tokio::test]
async fn a_finished_upgrade_replayed_after_its_row_is_evicted_and_restaged_never_boots_again() {
    use crate::db::RuntimeUpgradeTargetState::{Started, Stopped};
    for target_state in [Started, Stopped] {
        let case = format!("{target_state:?}");
        let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
        let service = with_retention(&f.service, Some(DEFAULT_RETENTION));
        let target = certified_target(&f.source);
        let operation_id = operation();
        let checkpoint = f.adopt_checkpoint();
        retire(&f, &target, operation_id, target_state);
        let wire_state = match target_state {
            Started => WakeTargetState::Started,
            Stopped => WakeTargetState::Stopped,
        };
        let delayed_create = || {
            let mut request = pod_upgrade(&f.sandbox_id, &target, operation_id, wire_state);
            request.checkpoint_local_artifact_id = Some(checkpoint.to_string());
            request.stage_from = Some(RuntimeUpgradeStageFrom {
                suspend_restore_storage_uri: format!(
                    "s3://space-test/suspend/{}/{checkpoint}?region=us-east-1",
                    f.sandbox_id
                ),
                suspend_restore_source_node: None,
            });
            request
        };
        let evict = || {
            crate::db::delete_sandbox(&service.db.lock().unwrap(), &f.sandbox_id).unwrap();
        };

        evict();
        assert_eq!(
            report(&service, &f.sandbox_id, operation_id).status,
            RuntimeUpgradeStatus::Upgraded as i32,
            "{case}: the outcome outlives the row"
        );
        // While the sandbox is absent, the retry stages nothing.
        let absent = upgrade(&service, delayed_create()).await.unwrap_err();
        assert_eq!(absent.code(), tonic::Code::NotFound, "{case}: {absent}");
        assert!(
            service.lookup_sandbox(&f.sandbox_id).is_err(),
            "{case}: nothing was staged"
        );
        f.assert_no_node_calls();

        // Another activation stages the sandbox on the node again, suspended
        // on the checkpoint the upgrade was decided from.
        {
            let db = service.db.lock().unwrap();
            crate::db::fixture::insert_test_sandbox(&db, &f.sandbox_id, SandboxState::Suspended);
            crate::db::upsert_sandbox_execution_metadata(&db, &f.sandbox_id, &f.source).unwrap();
        }
        f.adopt_checkpoint_as(checkpoint);
        let before = f.row();

        if target_state == Started {
            // The pod's attempt settled on the sandbox's absence, final for
            // it, so a caller waiting on it settles, and its retry gets that
            // refusal back.
            let own = report_for_attempt(&service, &f.sandbox_id, operation_id, POD_UID);
            assert_eq!(
                own.refused_attempt_id.as_deref(),
                Some(POD_UID),
                "{case}: {own:?}"
            );
            let same = upgrade(&service, delayed_create()).await.unwrap_err();
            assert!(
                same.message().contains("only a new attempt retries it"),
                "{case}: {same}"
            );
        }
        // Any attempt of the operation over the copy from before the upgrade
        // neither boots it nor reports it upgraded.
        let mut another = delayed_create();
        another.attempt_id = Some("another-attempt".to_string());
        let error = upgrade(&service, another).await.unwrap_err();
        assert_eq!(
            error.code(),
            tonic::Code::FailedPrecondition,
            "{case}: {error}"
        );
        assert!(
            error.message().contains("staged since its row was deleted"),
            "{case}: {error}"
        );
        let after = f.row();
        assert_eq!(after.state, before.state, "{case}: nothing booted the copy");
        assert_eq!(after.node_execution_id, before.node_execution_id, "{case}");
        assert_eq!(
            after.execution_metadata, before.execution_metadata,
            "{case}"
        );
        {
            let db = service.db.lock().unwrap();
            assert_eq!(
                crate::db::read::runtime_upgrade(&db, operation_id).unwrap(),
                None,
                "{case}: nothing was fenced"
            );
        }
        f.assert_no_node_calls();

        // A copy staged from after the upgrade is on the target, and a
        // stay-stopped replay reports it upgraded, as it did before the row
        // was deleted.
        if target_state == Stopped {
            f.put_on(&target);
            let response = upgrade(&service, delayed_create()).await.unwrap();
            assert_eq!(
                response.outcome,
                crate::proto::RuntimeUpgradeOutcome::Upgraded as i32,
                "{case}"
            );
            assert_eq!(response.start, None, "{case}");
            f.assert_no_node_calls();
        }

        // Evicted again, the outcome stays until it has been idle for the
        // retention window since the eviction.
        evict();
        let mut pruner = RuntimeUpgradeRetentionPruner::default();
        assert_eq!(
            service
                .prune_retained_runtime_upgrades(&mut pruner)
                .await
                .unwrap()
                .deleted_outcomes,
            0,
            "{case}: the eviction refreshed the outcome"
        );
        let now = u64::try_from(crate::db::now_epoch_i64().unwrap()).unwrap();
        backdate(
            &service,
            operation_id,
            now - DEFAULT_RETENTION.as_secs() - 60,
        );
        assert_eq!(
            service
                .prune_retained_runtime_upgrades(&mut pruner)
                .await
                .unwrap()
                .deleted_outcomes,
            1,
            "{case}"
        );
        assert_eq!(
            report(&service, &f.sandbox_id, operation_id).status,
            RuntimeUpgradeStatus::Absent as i32,
            "{case}"
        );
    }
}

/// An already-on-target operation that claimed its activation is done with
/// the sandbox too: its retry after the eviction stages nothing, and the
/// match, with `stage_from` or without, keeps its outcome, and the claim with
/// it, from aging out while such retries keep arriving.
#[tokio::test]
async fn a_claimed_activations_retry_after_eviction_stages_nothing_and_keeps_its_outcome() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let service = with_retention(&f.service, Some(DEFAULT_RETENTION));
    let target = certified_target(&f.source);
    let operation_id = operation();
    let checkpoint = f.adopt_checkpoint();
    {
        let db = service.db.lock().unwrap();
        let identity = crate::db::RuntimeUpgradeRequestIdentity {
            operation_id,
            sandbox_id: f.sandbox_id.clone(),
            target_environment: target.environment().unwrap(),
            target_state: crate::db::RuntimeUpgradeTargetState::Started,
            authorization_id: authorization().authorization_id,
        };
        assert!(
            crate::db::record_runtime_upgrade_already_on_target(&db, &identity, Some(POD_UID))
                .unwrap()
        );
        assert!(
            crate::db::claim_runtime_upgrade_activation(
                &db,
                operation_id,
                &f.sandbox_id,
                crate::db::RuntimeUpgradeActivationClaim::Attach,
            )
            .unwrap()
        );
        crate::db::delete_sandbox(&db, &f.sandbox_id).unwrap();
    }
    let now = u64::try_from(crate::db::now_epoch_i64().unwrap()).unwrap();
    backdate(
        &service,
        operation_id,
        now - DEFAULT_RETENTION.as_secs() - 60,
    );

    let mut retry = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    );
    retry.checkpoint_local_artifact_id = Some(checkpoint.to_string());
    retry.stage_from = Some(RuntimeUpgradeStageFrom {
        suspend_restore_storage_uri: format!(
            "s3://space-test/suspend/{}/{checkpoint}?region=us-east-1",
            f.sandbox_id
        ),
        suspend_restore_source_node: None,
    });
    let refused = upgrade(&service, retry).await.unwrap_err();

    assert_eq!(refused.code(), tonic::Code::NotFound, "{refused}");
    assert!(
        service.lookup_sandbox(&f.sandbox_id).is_err(),
        "nothing was staged"
    );
    f.assert_no_node_calls();
    // Final for the pod's attempt, so a caller waiting on it settles.
    let own = report_for_attempt(&service, &f.sandbox_id, operation_id, POD_UID);
    assert_eq!(own.refused_attempt_id.as_deref(), Some(POD_UID), "{own:?}");
    let mut pruner = RuntimeUpgradeRetentionPruner::default();
    assert_eq!(
        service
            .prune_retained_runtime_upgrades(&mut pruner)
            .await
            .unwrap()
            .deleted_outcomes,
        0,
        "the retry refreshed the outcome"
    );
    // A retry without `stage_from` refreshes it too.
    backdate(
        &service,
        operation_id,
        now - DEFAULT_RETENTION.as_secs() - 60,
    );
    let mut unstaged = pod_upgrade(
        &f.sandbox_id,
        &target,
        operation_id,
        WakeTargetState::Started,
    );
    unstaged.attempt_id = Some("another-attempt".to_string());
    let refused = upgrade(&service, unstaged).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::NotFound, "{refused}");
    assert_eq!(
        service
            .prune_retained_runtime_upgrades(&mut pruner)
            .await
            .unwrap()
            .deleted_outcomes,
        0,
        "the unstaged retry refreshed the outcome"
    );
    assert_eq!(
        report(&service, &f.sandbox_id, operation_id).status,
        RuntimeUpgradeStatus::AlreadyOnTarget as i32
    );
}

/// A Direct `Wake` that replays an upgrade which already booted the sandbox,
/// after the node evicted the sandbox's row, stages nothing: staging the
/// decided checkpoint again would hand the Wake the copy from before the
/// upgrade to restore. With the row gone, it's answered as any Wake of an
/// absent sandbox it doesn't stage.
#[tokio::test]
async fn a_wake_replay_of_a_finished_upgrade_after_eviction_stages_nothing() {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let service = with_retention(&f.service, Some(DEFAULT_RETENTION));
    let target = certified_target(&f.source);
    let operation_id = operation();
    let checkpoint = f.adopt_checkpoint();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    crate::db::delete_sandbox(&service.db.lock().unwrap(), &f.sandbox_id).unwrap();

    let mut direct = pod_identity(&f.sandbox_id, POD_UID, 4);
    direct.pod_uid = None;
    direct.substrate_kind = SandboxSubstrateKind::Direct as i32;
    let replayed = service
        .wake(internal_request(WakeRequest {
            sandbox_id: f.sandbox_id.clone(),
            blocking: true,
            start_context: Some(WakeStartContext {
                route_identity: Some(direct),
                suspend_restore_storage_uri: Some(format!(
                    "s3://space-test/suspend/{}/{checkpoint}?region=us-east-1",
                    f.sandbox_id
                )),
                expected_local_artifact_id: Some(checkpoint.to_string()),
                ..Default::default()
            }),
            runtime_upgrade: Some(WakeRuntimeUpgrade {
                operation_id: operation_id.to_string(),
                target_environment: target.environment().unwrap().to_string(),
                authorization: Some(authorization()),
                checkpoint_local_artifact_id: Some(checkpoint.to_string()),
            }),
            ..Default::default()
        }))
        .await
        .expect_err("nothing is staged for the replay");

    assert_eq!(replayed.code(), tonic::Code::NotFound, "{replayed}");
    assert!(
        service.lookup_sandbox(&f.sandbox_id).is_err(),
        "nothing was staged"
    );
    f.assert_no_node_calls();
    assert_eq!(
        report(&service, &f.sandbox_id, operation_id).status,
        RuntimeUpgradeStatus::Upgraded as i32
    );
}

/// A Direct `Wake` that replays an upgrade which already booted the sandbox,
/// after the node evicted the sandbox's row and another request staged the
/// checkpoint from before the upgrade again, restores or starts nothing: that
/// copy is the checkpoint the upgrade retired, suspended or stopped since.
#[tokio::test]
async fn a_wake_replay_of_a_finished_upgrade_restores_no_copy_staged_since() {
    for staged_as in [SandboxState::Suspended, SandboxState::Stopped] {
        wake_replay_restores_no_copy_staged_as(staged_as).await;
    }
}

async fn wake_replay_restores_no_copy_staged_as(staged_as: SandboxState) {
    let f = fixture(SandboxState::Suspended, false, FakeNodeManager::default());
    let target = certified_target(&f.source);
    let operation_id = operation();
    let checkpoint = f.adopt_checkpoint();
    retire(
        &f,
        &target,
        operation_id,
        crate::db::RuntimeUpgradeTargetState::Started,
    );
    {
        let db = f.service.db.lock().unwrap();
        crate::db::delete_sandbox(&db, &f.sandbox_id).unwrap();
        crate::db::fixture::insert_test_sandbox(&db, &f.sandbox_id, SandboxState::Suspended);
        crate::db::upsert_sandbox_execution_metadata(&db, &f.sandbox_id, &f.source).unwrap();
    }
    f.adopt_checkpoint_as(checkpoint);
    if staged_as == SandboxState::Stopped {
        let db = f.service.db.lock().unwrap();
        let stopped = crate::db::stop_suspended_for_auto_lifecycle(&db, &f.sandbox_id).unwrap();
        assert!(
            matches!(stopped, crate::db::StateWriteOutcome::Applied { .. }),
            "{stopped:?}"
        );
    }
    let before = f.row();

    let mut direct = pod_identity(&f.sandbox_id, POD_UID, 4);
    direct.pod_uid = None;
    direct.substrate_kind = SandboxSubstrateKind::Direct as i32;
    let replayed = f
        .service
        .wake(internal_request(WakeRequest {
            sandbox_id: f.sandbox_id.clone(),
            blocking: true,
            start_context: Some(WakeStartContext {
                route_identity: Some(direct),
                expected_local_artifact_id: Some(checkpoint.to_string()),
                ..Default::default()
            }),
            runtime_upgrade: Some(WakeRuntimeUpgrade {
                operation_id: operation_id.to_string(),
                target_environment: target.environment().unwrap().to_string(),
                authorization: Some(authorization()),
                checkpoint_local_artifact_id: Some(checkpoint.to_string()),
            }),
            ..Default::default()
        }))
        .await
        .expect_err("the copy staged since isn't restored");

    assert_eq!(
        replayed.code(),
        tonic::Code::FailedPrecondition,
        "{replayed}"
    );
    assert!(
        replayed
            .message()
            .contains("staged since its row was deleted"),
        "{replayed}"
    );
    let after = f.row();
    assert_eq!(after.state, before.state);
    assert_eq!(after.node_execution_id, before.node_execution_id);
    f.assert_no_node_calls();
}
