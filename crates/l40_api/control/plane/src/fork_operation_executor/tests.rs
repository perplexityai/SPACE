use pplx_space_accounts::{NodeId, OrgId, UserId};
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;

use super::*;

#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn unfrozen_source_selects_capture_before_yielding() -> pplx_space_test_env::TestResult {
    // Keep the large test future off the test thread's small stack.
    Box::pin(unfrozen_source_selects_capture()).await
}

#[cfg(feature = "kubernetes")]
async fn unfrozen_source_selects_capture() -> pplx_space_test_env::TestResult {
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
    use pplx_space_node_model::SubstrateKind;
    use pplx_space_public_api::{OperationKind, OperationTargetType};

    use crate::public_operations::{
        ApiProduct, ClaimLimits, ClaimPublicOperations, CreateClaimedPublicOperationResult,
        CreatePublicOperation, PublicOperationStore, ReleaseClaimedPublicOperation, ReleasedClaim,
    };

    let db = pg_test_db().await?;
    let source = SandboxId::new();
    crate::test_support::seed_sandbox(
        &db.pool,
        crate::test_support::SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            content_hash: "sha256:0000000000000000000000000000000000000000000000000000000000000001",
            ..crate::test_support::SandboxSeed::new(
                source,
                UserId::from_uuid(SEED_USER_ID),
                OrgId::from_uuid(SEED_ORG_ID),
                pplx_space_sandbox_model::SandboxLifecycle::Started,
            )
        },
    )
    .await?;
    crate::test_support::kubernetes::seed_running_execution(
        &db.pool,
        crate::test_support::kubernetes::ExecutionSeed {
            sandbox_id: source,
            generation: 7,
            pod_name: &format!("space-sbx-{}-g7", source.as_uuid().simple()),
            pod_uid: None,
            k8s_node_name: None,
            route_activation_id: None,
        },
    )
    .await?;
    let request = crate::fork_operations::ForkRequest::from_wire(Some(60), Some(1))?;
    let payload = ForkSandboxPayloadV1::new(source, request, "e2b.example.test".into());
    let source_id = source.to_string();
    let store = PublicOperationStore::new(db.pool.clone());
    let CreateClaimedPublicOperationResult::Claimed {
        claim_token,
        operation,
    } = store
        .create_claimed_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: Some(UserId::from_uuid(SEED_USER_ID)),
            api_product: ApiProduct::Native,
            kind: OperationKind::ForkSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&source_id),
            payload_json: serde_json::to_value(ForkSandboxPayload::v1(payload))?,
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        panic!("new fork must own its claim");
    };
    let substrate = Substrate::from_kubernetes(
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
            db.pool.clone(),
        ),
    );
    let executor = ForkSandboxOperationExecutor::new(
        db.pool.clone(),
        substrate.clone(),
        SandboxController::new(substrate),
    );

    let result = Box::pin(executor.execute(&claim_token, &operation)).await;

    assert_eq!(result.state, OperationState::Queued);
    // Reclaim through the dispatcher's store API to inspect what the next
    // executor receives, without selecting a capture on the test's behalf.
    assert_eq!(
        store
            .release_claimed_operation(ReleaseClaimedPublicOperation {
                claim_token,
                operation_id: operation.id,
                progress_message: result.progress_message,
                retry_after: Duration::ZERO,
                count_attempt: false,
                undo_first_start: false,
                cancel_if_superseded: false,
                carried_error: None,
            })
            .await?,
        ReleasedClaim::Requeued
    );
    let resumed = store
        .claim_operations(ClaimPublicOperations {
            limits: ClaimLimits::any(1),
            claim_stale_after: Duration::from_secs(30),
            claimable_kinds: &[OperationKind::ForkSandbox],
        })
        .await?
        .operations
        .pop()
        .expect("released fork must be claimable");
    assert_eq!(resumed.id, operation.id);
    let persisted = decode_fork_payload(resumed.payload)?;
    assert_eq!(
        persisted.capture_operation_id(),
        Some(operation.id),
        "one execution must pass source freeze and persist its capture leader before yielding"
    );
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn a_delete_window_the_frozen_source_cannot_take_fails_before_capture()
-> pplx_space_test_env::TestResult {
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
    use pplx_space_node_model::SubstrateKind;
    use pplx_space_public_api::{OperationKind, OperationTargetType};

    use crate::public_operations::{
        ApiProduct, CreateClaimedPublicOperationResult, CreatePublicOperation, PublicOperationStore,
    };

    let db = pg_test_db().await?;
    let source = SandboxId::new();
    // The seeded source no longer suspends on timeout.
    crate::test_support::seed_sandbox(
        &db.pool,
        crate::test_support::SandboxSeed {
            managed_by: SubstrateKind::Kubernetes,
            content_hash: "sha256:0000000000000000000000000000000000000000000000000000000000000001",
            ..crate::test_support::SandboxSeed::new(
                source,
                UserId::from_uuid(SEED_USER_ID),
                OrgId::from_uuid(SEED_ORG_ID),
                pplx_space_sandbox_model::SandboxLifecycle::Started,
            )
        },
    )
    .await?;
    crate::test_support::kubernetes::seed_running_execution(
        &db.pool,
        crate::test_support::kubernetes::ExecutionSeed {
            sandbox_id: source,
            generation: 7,
            pod_name: &format!("space-sbx-{}-g7", source.as_uuid().simple()),
            pod_uid: None,
            k8s_node_name: None,
            route_activation_id: None,
        },
    )
    .await?;
    let request = crate::fork_operations::ForkRequest::from_wire(Some(60), Some(1))?
        .with_delete_after_seconds(Some(3600));
    let payload = ForkSandboxPayloadV1::new(source, request, "e2b.example.test".into());
    let source_id = source.to_string();
    let CreateClaimedPublicOperationResult::Claimed {
        claim_token,
        operation,
    } = PublicOperationStore::new(db.pool.clone())
        .create_claimed_operation(CreatePublicOperation {
            org_id: OrgId::from_uuid(SEED_ORG_ID),
            actor_user_id: Some(UserId::from_uuid(SEED_USER_ID)),
            api_product: ApiProduct::Native,
            kind: OperationKind::ForkSandbox,
            target_type: Some(OperationTargetType::Sandbox),
            target_id: Some(&source_id),
            payload_json: serde_json::to_value(ForkSandboxPayload::v1(payload))?,
            idempotency: None,
            traceparent: None,
        })
        .await?
    else {
        panic!("new fork must own its claim");
    };
    let substrate = Substrate::from_kubernetes(
        crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
            db.pool.clone(),
        ),
    );
    let executor = ForkSandboxOperationExecutor::new(
        db.pool.clone(),
        substrate.clone(),
        SandboxController::new(substrate),
    );

    let result = Box::pin(executor.execute(&claim_token, &operation)).await;

    assert_eq!(result.state, OperationState::Failed);
    assert_eq!(
        result.terminal_error_code,
        Some(PublicErrorCode::FailedPrecondition)
    );
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[tokio::test]
async fn ready_capture_completes_in_one_claim_but_pending_upload_still_yields()
-> pplx_space_test_env::TestResult {
    use pplx_space_artifact_model::ExactStorageUri;
    use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID, pg_test_db};
    use pplx_space_node_model::SubstrateKind;
    use pplx_space_public_api::{OperationKind, OperationTargetType};
    use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotKind};
    use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};

    use crate::fork_operations::ForkSandboxPayload;
    use crate::public_operations::{
        ApiProduct, CreateClaimedPublicOperationResult, CreatePublicOperation, PublicOperationStore,
    };

    for state in [SnapshotState::Ready, SnapshotState::Creating] {
        let db = pg_test_db().await?;
        let source = SandboxId::new();
        let snapshot = SnapshotId::new();
        let local_artifact = LocalArtifactId::new();
        let mut payload = ForkSandboxPayloadV1::new(
            source,
            crate::fork_operations::ForkRequest::from_wire(Some(60), Some(1))?,
            "e2b.example.test".to_string(),
        );
        payload.freeze_source(7, ForkSourceLifecycle::Started, target_config(), None);
        payload.record_local_artifact(local_artifact);
        payload.record_backup_attempt(BackupAttemptId::from_uuid(snapshot.as_uuid()));
        let target = payload.target_sandbox_id();
        for sandbox_id in [source, target] {
            crate::test_support::seed_sandbox(
                &db.pool,
                crate::test_support::SandboxSeed {
                    managed_by: SubstrateKind::Kubernetes,
                    ..crate::test_support::SandboxSeed::new(
                        sandbox_id,
                        UserId::from_uuid(SEED_USER_ID),
                        OrgId::from_uuid(SEED_ORG_ID),
                        pplx_space_sandbox_model::SandboxLifecycle::Started,
                    )
                },
            )
            .await?;
        }
        crate::test_support::insert_snapshot(
            &db.pool,
            &NewSnapshot::new(
                snapshot,
                source,
                SnapshotKind::Disk,
                state,
                OrgId::from_uuid(SEED_ORG_ID),
                ExactStorageUri::parse("s3://snapshots/example-artifact?region=us-east-1")?,
            )
            .with_artifact(SnapshotArtifact::new(
                Some(local_artifact),
                ArtifactKind::Disk,
                ArtifactOrigin::Fork,
                None,
            )?),
        )
        .await?;
        let source_id = source.to_string();
        let store = PublicOperationStore::new(db.pool.clone());
        let CreateClaimedPublicOperationResult::Claimed {
            claim_token,
            mut operation,
        } = store
            .create_claimed_operation(CreatePublicOperation {
                org_id: OrgId::from_uuid(SEED_ORG_ID),
                actor_user_id: Some(UserId::from_uuid(SEED_USER_ID)),
                api_product: ApiProduct::Native,
                kind: OperationKind::ForkSandbox,
                target_type: Some(OperationTargetType::Sandbox),
                target_id: Some(&source_id),
                payload_json: serde_json::to_value(ForkSandboxPayload::v1(payload.clone()))?,
                idempotency: None,
                traceparent: None,
            })
            .await?
        else {
            panic!("new fork must own its claim");
        };
        payload.set_capture_operation_id(operation.id);
        ForkOperationStore::new(db.pool.clone())
            .persist_payload(&claim_token, &operation, &payload)
            .await?;
        operation.payload = serde_json::to_value(ForkSandboxPayload::v1(payload))?;
        let substrate = Substrate::from_kubernetes(
            crate::controllers::substrate::kubernetes::test_fixtures::substrate_with_store(
                db.pool.clone(),
            ),
        );
        let executor = ForkSandboxOperationExecutor::new(
            db.pool.clone(),
            substrate.clone(),
            SandboxController::new(substrate),
        );

        let result = executor.execute(&claim_token, &operation).await;

        match state {
            SnapshotState::Ready => {
                assert_eq!(
                    result.state,
                    OperationState::Succeeded,
                    "ready capture must finish without another dispatcher claim: {result:?}"
                );
                let PublicOperationResult::Fork(fork) =
                    serde_json::from_value(result.result_json.expect("completed fork result"))?
                else {
                    panic!("expected a fork result");
                };
                assert_eq!(fork.results.len(), 1);
                assert!(matches!(
                    serde_json::from_value::<ForkTargetOutcome>(fork.results[0].clone())?,
                    ForkTargetOutcome::Succeeded { sandbox_id, .. } if sandbox_id == target
                ));
            }
            SnapshotState::Creating => {
                assert_eq!(result.state, OperationState::Queued);
                assert_eq!(
                    result.requeue_reason,
                    PublicOperationRequeueReason::WorkflowProgress
                );
                assert!(result.retry_after.is_some_and(|delay| !delay.is_zero()));
            }
            SnapshotState::Failed | SnapshotState::Deleting => unreachable!(),
        }
    }
    Ok(())
}

#[test]
fn executor_invariants_are_not_reported_as_invalid_client_requests() {
    let ForkExecutionError::Terminal { code, .. } =
        ForkExecutionError::terminal("persisted workflow invariant is missing")
    else {
        panic!("expected a terminal error");
    };

    assert_eq!(code, PublicErrorCode::Internal);
}

#[test]
fn invalid_capture_leader_state_is_terminal() {
    let error = ForkExecutionError::from(
        crate::fork_operation_store::ForkOperationStoreError::InvalidLeaderState(
            "not-a-state".to_string(),
        ),
    );

    assert!(matches!(error, ForkExecutionError::Terminal { .. }));
}

fn target_config() -> ForkTargetConfig {
    ForkTargetConfig {
        volume_encryption: false,
        egress_profiles: Default::default(),
        added_egress_profiles: Default::default(),
        uncomposed_policy: false,
        template: "seed:latest".parse().unwrap(),
        source_template_id: Some("seed".to_string()),
        runtime: None,
        env: Default::default(),
        metadata: Default::default(),
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        auto_lifecycle: pplx_space_auto_lifecycle::AutoLifecyclePolicy::disabled(),
        network_policy: None,
    }
}

#[test]
fn create_request_applies_requested_fork_timeout() {
    let mut config = target_config();
    config.auto_lifecycle = crate::e2b::policy_for_timeout_update(&config.auto_lifecycle, 60);
    let request = create_request(
        &config,
        ForkSandboxLifetimeSeconds::try_from(42).unwrap(),
        None,
    )
    .unwrap();
    let policy = request.auto_lifecycle.unwrap();

    assert_eq!(
        policy.stages.first().map(|stage| stage.at),
        Some(42),
        "fork timeout must replace the source sandbox lifetime"
    );
}

#[test]
fn create_request_applies_timeout_to_disabled_source_lifecycle_policy() {
    let request = create_request(
        &target_config(),
        ForkSandboxLifetimeSeconds::try_from(42).unwrap(),
        None,
    )
    .unwrap();
    let policy = request.auto_lifecycle.unwrap();

    assert_eq!(
        policy.stages.first().map(|stage| stage.at),
        Some(42),
        "the explicit fork timeout must govern the child"
    );
}

#[test]
fn create_request_gives_the_target_a_requested_delete_window() {
    use pplx_space_auto_lifecycle::AutoLifecycleIdleAction::{Delete, Suspend};
    let mut config = target_config();
    config.auto_lifecycle = crate::e2b::access_idle_policy_with_delete(60, true, true, Some(600));
    let stages = |delete_after| {
        create_request(
            &config,
            ForkSandboxLifetimeSeconds::try_from(42).unwrap(),
            delete_after,
        )
        .unwrap()
        .auto_lifecycle
        .unwrap()
        .stages
        .iter()
        .map(|stage| (stage.at, stage.action))
        .collect::<Vec<_>>()
    };

    assert_eq!(stages(None), [(42, Suspend), (600, Delete)]);
    assert_eq!(stages(Some(3600)), [(42, Suspend), (3600, Delete)]);
}

#[test]
fn create_request_refuses_a_delete_window_once_the_source_stops_suspending() {
    let mut config = target_config();
    config.auto_lifecycle = crate::e2b::access_idle_policy_with_delete(60, false, false, None);
    let timeout = ForkSandboxLifetimeSeconds::try_from(42).unwrap();

    let unchanged = create_request(&config, timeout, None).unwrap();
    assert_eq!(
        unchanged
            .auto_lifecycle
            .unwrap()
            .stages
            .last()
            .map(|stage| stage.action),
        Some(pplx_space_auto_lifecycle::AutoLifecycleIdleAction::Delete)
    );
    assert!(matches!(
        create_request(&config, timeout, Some(3600)),
        Err(ForkExecutionError::Terminal { message, .. })
            if message == "space.delete_after requires autoPause"
    ));
}

#[test]
fn persisted_sandbox_result_contains_only_minting_inputs() {
    let sandbox_id = SandboxId::new();
    let result = sandbox_result(
        sandbox_id,
        "seed".to_string(),
        Some("e2b.example.test"),
        EcwCredentialEpoch::new(1).unwrap(),
    );
    let persisted = serde_json::to_value(result).unwrap();

    assert_eq!(persisted["sandbox_id"], sandbox_id.to_string());
    assert_eq!(persisted["template_id"], "seed");
    assert_eq!(persisted["ecw_host_domain"], "e2b.example.test");
    assert!(persisted.get("envdAccessToken").is_none());
    assert!(persisted.get("trafficAccessToken").is_none());
}

#[test]
fn terminal_cleanup_uses_the_preallocated_target() {
    let payload = ForkSandboxPayloadV1::new(
        SandboxId::new(),
        crate::fork_operations::ForkRequest::from_wire(Some(60), Some(1)).unwrap(),
        "e2b.example.test".to_string(),
    );
    let target = payload.target_sandbox_id();

    assert_eq!(terminal_cleanup_target_ids(&payload), [target]);
}

#[test]
fn fork_metrics_follow_the_persisted_workflow_phase() {
    let mut payload = ForkSandboxPayloadV1::new(
        SandboxId::new(),
        crate::fork_operations::ForkRequest::from_wire(Some(60), Some(1)).unwrap(),
        "e2b.example.test".to_string(),
    );
    let dimensions = |payload: &ForkSandboxPayloadV1| {
        fork_metric_dimensions(
            &serde_json::to_value(crate::fork_operations::ForkSandboxPayload::v1(
                payload.clone(),
            ))
            .unwrap(),
        )
    };

    assert_eq!(
        dimensions(&payload),
        (
            crate::metrics::sandbox_fork::ForkPhase::SourceFreeze,
            crate::metrics::sandbox_fork::ForkSourceLifecycle::Unfrozen,
        )
    );
    payload.freeze_source(7, ForkSourceLifecycle::Paused, target_config(), None);
    assert_eq!(
        dimensions(&payload),
        (
            crate::metrics::sandbox_fork::ForkPhase::ArtifactMaterialization,
            crate::metrics::sandbox_fork::ForkSourceLifecycle::Paused,
        )
    );
    payload.resolve_fork_snapshot(SnapshotId::new(), uuid::Uuid::now_v7());
    assert_eq!(
        dimensions(&payload),
        (
            crate::metrics::sandbox_fork::ForkPhase::TargetRestore,
            crate::metrics::sandbox_fork::ForkSourceLifecycle::Paused,
        )
    );
}

#[test]
fn fork_retry_metrics_distinguish_transient_failures_from_workflow_progress() {
    assert_eq!(
        classify_fork_attempt(&retry("temporary failure")),
        (
            crate::metrics::sandbox_fork::ForkAttemptOutcome::TransientRetry,
            Some(crate::metrics::sandbox_fork::ForkRetryKind::TransientFailure),
        )
    );
    assert_eq!(
        classify_fork_attempt(&wait("artifact pending")),
        (
            crate::metrics::sandbox_fork::ForkAttemptOutcome::WorkflowWait,
            Some(crate::metrics::sandbox_fork::ForkRetryKind::WorkflowProgress),
        )
    );
}

#[test]
fn fork_response_preserves_untagged_source_template_id() {
    assert_eq!(fork_response_template_id(&target_config()), "seed");
}

#[test]
fn frozen_source_template_uses_the_resolved_content_hash() {
    let content_hash = "sha256:0000000000000000000000000000000000000000000000000000000000000001";

    let template = frozen_source_template_reference("seed", Some(content_hash)).unwrap();

    assert_eq!(template.to_string(), format!("seed@{content_hash}"));
}

#[test]
fn target_config_without_source_template_id_uses_the_normalized_template_reference() {
    let mut value = serde_json::to_value(target_config()).unwrap();
    value.as_object_mut().unwrap().remove("source_template_id");
    let config: ForkTargetConfig = serde_json::from_value(value).unwrap();

    assert_eq!(fork_response_template_id(&config), "seed:latest");
}

#[test]
fn sandbox_error_uses_typed_e2b_shape() {
    assert_eq!(
        sandbox_error(500, "restore failed"),
        ForkTargetOutcome::Failed {
            code: 500,
            message: "restore failed".to_string(),
        }
    );
}

#[test]
fn restore_activation_lease_preserves_the_existing_floor() {
    assert_eq!(
        fork_restore_activation_lease_seconds(Duration::from_secs(240)),
        600
    );
    assert_eq!(
        fork_restore_activation_lease_seconds(Duration::from_secs(900)),
        900
    );
}

#[test]
fn deadline_with_a_failed_target_is_not_reported_as_success() {
    let result = deadline_fork_result(vec![sandbox_error(
        504,
        "sandbox fork hard deadline exceeded",
    )]);

    assert!(matches!(
        result,
        Err(ForkExecutionError::DeadlineExceeded {
            code: PublicErrorCode::FailedPrecondition,
            ..
        })
    ));
}

#[test]
fn failed_targets_are_reported_as_a_failed_fork_outcome() {
    assert_eq!(
        fork_outcome(&[sandbox_error(500, "restore failed")]),
        crate::metrics::sandbox_fork::ForkOutcome::Failed
    );
}

#[test]
fn executor_retry_uses_queued_state() {
    let result = retry("transient failure");

    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::TransientFailure
    );
}

#[test]
fn executor_wait_preserves_retry_budget() {
    let result = wait("waiting for artifact upload");

    assert_eq!(result.state, OperationState::Queued);
    assert_eq!(
        result.requeue_reason,
        PublicOperationRequeueReason::WorkflowProgress
    );
}

#[test]
fn copy_admission_refusal_preserves_the_failure_retry_budget() {
    use pplx_space_common_grpc::{rate_limited_status, refused_before_start};
    use pplx_space_substrate::durable_snapshot_rpc_error;

    let hint = Duration::from_secs(1);
    let busy = refused_before_start(
        rate_limited_status("copy admission is busy", Some(hint)),
        hint,
    );
    let error = copy_artifact_error(durable_snapshot_rpc_error(busy));
    assert!(
        matches!(error, ForkExecutionError::Wait(_)),
        "admission backpressure must wait without consuming failure retries: {error:?}"
    );

    // Worker answers, refusals included, retry within the fork hard deadline.
    for status in [
        rate_limited_status("storage quota exceeded", Some(hint)),
        tonic::Status::unavailable("worker unavailable"),
        tonic::Status::invalid_argument("worker rejected copy request"),
    ] {
        assert!(matches!(
            copy_artifact_error(durable_snapshot_rpc_error(status)),
            ForkExecutionError::Retry(_)
        ));
    }
}

#[test]
fn suspended_source_selects_the_durable_artifact_path() {
    assert_eq!(
        "suspended".parse::<ForkSourceLifecycle>().unwrap(),
        ForkSourceLifecycle::Suspended
    );
}

#[test]
fn snapshot_errors_have_explicit_workflow_dispositions() {
    assert_eq!(
        classify_snapshot_error(tonic::Code::FailedPrecondition),
        SnapshotErrorDisposition::Refreeze
    );
    assert_eq!(
        classify_snapshot_error(tonic::Code::Aborted),
        SnapshotErrorDisposition::Refreeze
    );
    assert_eq!(
        classify_snapshot_error(tonic::Code::InvalidArgument),
        SnapshotErrorDisposition::Terminal(PublicErrorCode::InvalidRequest)
    );
    assert_eq!(
        classify_snapshot_error(tonic::Code::NotFound),
        SnapshotErrorDisposition::Terminal(PublicErrorCode::NotFound)
    );
    assert_eq!(
        classify_snapshot_error(tonic::Code::PermissionDenied),
        SnapshotErrorDisposition::Terminal(PublicErrorCode::Forbidden)
    );
    assert_eq!(
        classify_snapshot_error(tonic::Code::Unavailable),
        SnapshotErrorDisposition::Retry
    );
}

#[test]
fn live_source_requires_a_positive_execution_generation() {
    frozen_execution_generation(None, ForkSourceLifecycle::Started).unwrap_err();
    frozen_execution_generation(Some(0), ForkSourceLifecycle::Paused).unwrap_err();
    assert_eq!(
        frozen_execution_generation(Some(7), ForkSourceLifecycle::Started).unwrap(),
        7
    );
    assert_eq!(
        frozen_execution_generation(None, ForkSourceLifecycle::Suspended).unwrap(),
        0
    );
}

#[test]
fn encrypted_forks_require_enrolled_orgs_and_never_upgrade_plaintext_origins() {
    assert!(validate_source_encryption(true, false).is_err());
    assert!(validate_source_encryption(false, true).is_err());
    validate_source_encryption(false, false).unwrap();
    validate_source_encryption(true, true).unwrap();
}

#[test]
fn retryable_restore_controller_error_requeues_the_operation() {
    let error = ControllerError::service_unavailable("restore admission unavailable");

    assert_eq!(
        classify_restore_controller_error(&error),
        RestoreControllerErrorDisposition::Retry
    );
}

#[test]
fn unrelated_restore_conflicts_are_terminal() {
    let error = ControllerError::conflict("restore lost its evacuation claim");

    assert_eq!(
        classify_restore_controller_error(&error),
        RestoreControllerErrorDisposition::Terminal
    );
}

#[test]
fn concurrent_target_creation_is_reobserved() {
    let error = ControllerError::sandbox_already_exists();

    assert_eq!(
        classify_restore_controller_error(&error),
        RestoreControllerErrorDisposition::Reobserve
    );
}

#[test]
fn suspended_target_replays_as_success_after_restore() {
    assert_eq!(
        classify_existing_target(SandboxLifecycle::Suspended, false),
        ExistingTargetDisposition::Succeeded
    );
    assert_eq!(
        classify_existing_target(SandboxLifecycle::Restoring, false),
        ExistingTargetDisposition::Wait
    );
    assert_eq!(
        classify_existing_target(SandboxLifecycle::Failed, false),
        ExistingTargetDisposition::Failed
    );
}

#[test]
fn command_pending_target_cannot_replay_as_success() {
    assert_eq!(
        classify_existing_target(SandboxLifecycle::Started, true),
        ExistingTargetDisposition::Wait
    );
    assert_eq!(
        classify_existing_target(SandboxLifecycle::Started, false),
        ExistingTargetDisposition::Succeeded
    );
}

#[tokio::test]
async fn external_work_has_an_overall_deadline() {
    let result =
        bounded_external_work(std::future::pending::<()>(), Duration::from_millis(10)).await;

    assert!(
        result.is_err(),
        "hung external work must stop renewing its claim"
    );
}
mod cold_copy_tests {

    use super::*;
    use pplx_space_db_test_fixtures::try_pg_test_db;
    use pplx_space_snapshot_model::SnapshotId;

    #[test]
    fn cleanup_failure_does_not_overturn_a_successful_fork() {
        let result = successful_fork_result_after_retirement(
            false,
            vec![ForkTargetOutcome::Failed {
                code: 500,
                message: "restore failed".to_string(),
            }],
            Err(ForkExecutionError::Retry(
                "database unavailable".to_string(),
            )),
        )
        .expect("completed fork must stay successful");

        assert_eq!(result.state, OperationState::Succeeded);
    }

    #[test]
    fn cold_copy_destination_uses_snapshot_identity_and_preserves_connection_query() {
        let operation_id = pplx_space_public_api::OperationId::new();
        let source_sandbox_id = SandboxId::new();
        let fork_snapshot_id = deterministic_fork_uuid(operation_id.as_uuid(), b"snapshot");
        assert_eq!(
            fork_destination_uri(
                "s3://snapshots/suspend/source?region=us-east-1&endpoint=http://s3:8333&path_style=true",
                source_sandbox_id,
                SnapshotId::from_uuid(fork_snapshot_id),
            ),
            format!(
                "s3://snapshots/suspend/source/fork/{source_sandbox_id}/{fork_snapshot_id}?region=us-east-1&endpoint=http://s3:8333&path_style=true"
            )
        );
    }

    #[test]
    fn cold_copy_database_identities_are_stable_per_operation() {
        let operation_id = uuid::Uuid::now_v7();
        assert_eq!(
            deterministic_fork_uuid(operation_id, b"snapshot"),
            deterministic_fork_uuid(operation_id, b"snapshot")
        );
        assert_ne!(
            deterministic_fork_uuid(operation_id, b"snapshot"),
            deterministic_fork_uuid(operation_id, b"location")
        );
    }

    #[test]
    fn copied_snapshot_is_initially_owned_by_the_existing_source_sandbox() {
        let source = SandboxId::new();
        let payload = ForkSandboxPayloadV1::new(
            source,
            crate::fork_operations::ForkRequest::from_wire(Some(60), Some(1)).unwrap(),
            "e2b.example.test".to_string(),
        );

        assert_eq!(copied_snapshot_owner(&payload), source);
    }

    #[test]
    fn terminal_cold_copy_cleanup_recovers_ids_before_payload_publication() {
        let operation_id = pplx_space_public_api::OperationId::new();
        assert_eq!(
            terminal_copied_artifact_ids(operation_id),
            (
                SnapshotId::from_uuid(deterministic_fork_uuid(operation_id.as_uuid(), b"snapshot")),
                deterministic_fork_uuid(operation_id.as_uuid(), b"location"),
            )
        );
    }

    #[tokio::test]
    async fn direct_fork_copy_fallback_requires_a_fresh_ready_node_status() {
        let Some(db) = try_pg_test_db().await.unwrap() else {
            return;
        };
        let node_id = NodeId::new();
        pplx_space_direct_coordinator::create_node(
            &pplx_space_postgres_pool::Db::from(db.pool.clone()),
            &pplx_space_direct_coordinator::DirectNodeRegistration {
                node_id,
                name: None,
                address: Some("127.0.0.1"),
                node_api_endpoint: "http://127.0.0.1:9802",
                role: pplx_space_node_model::NodeRole::Worker,
                managed_by: pplx_space_node_model::SubstrateKind::Space,
                state: None,
                metadata: &serde_json::json!({}),
                stamp_heartbeat: false,
            },
        )
        .await
        .unwrap();

        let substrate =
            crate::controllers::substrate::direct::DirectSubstrate::new(db.pool.clone());
        substrate
            .select_ready_worker_node_api_target()
            .await
            .unwrap_err();

        // Backdated: only time passing leaves a snapshot stale.
        sqlx::query(pplx_space_sql_locator::sql!(
            "INSERT INTO node_status_snapshots (
                 node_id, observed_at, stale_after, reachable, role,
                 scheduling_status, services, updated_at
             ) VALUES (
                 $1, NOW() - INTERVAL '2 hours', NOW() - INTERVAL '1 hour',
                 TRUE, 'worker', 'ready', '[]'::jsonb, NOW()
             )"
        ))
        .bind(node_id)
        .execute(&db.pool)
        .await
        .unwrap();
        substrate
            .select_ready_worker_node_api_target()
            .await
            .unwrap_err();

        // A fresh snapshot of an unreachable node still reporting `ready`, so
        // only the reachability check refuses it. The failed-create writer
        // records reachability and status as its caller passes them.
        pplx_space_node_status_store::create_failure::record_create_failure(
            &db.pool,
            node_id,
            false,
            "worker is unreachable",
            3600,
            "ready",
        )
        .await
        .unwrap();
        substrate
            .select_ready_worker_node_api_target()
            .await
            .unwrap_err();

        // The same, as a failed create records it: `unavailable` along with
        // unreachable.
        pplx_space_node_status_store::create_failure::record_create_failure(
            &db.pool,
            node_id,
            false,
            "worker is unreachable",
            3600,
            "unavailable",
        )
        .await
        .unwrap();
        substrate
            .select_ready_worker_node_api_target()
            .await
            .unwrap_err();

        pplx_space_node_status_store::create_failure::record_create_failure(
            &db.pool,
            node_id,
            true,
            "worker is draining",
            3600,
            "draining",
        )
        .await
        .unwrap();
        substrate
            .select_ready_worker_node_api_target()
            .await
            .unwrap_err();

        pplx_space_node_status_store::upsert_from_publish(
            &db.pool,
            &pplx_space_node_status_store::NodeStatusPublication {
                node_id,
                reported_window_secs: Some(3600.0),
                scheduling_status: Some("ready"),
                scheduling_reason: None,
                network_slots_ready: None,
                network_pool_min_ready: None,
                network_slots_degraded: None,
                network_slots_quarantined: None,
                network_slots_total: None,
                network_slots_leased: None,
                network_pool_max_slots: None,
                node_ctl: None,
                stamps_sandbox_inventory_pruned_at: false,
                local_backup_inventory_reported_at:
                    pplx_space_node_status_store::LocalBackupReportedAt::Preserve,
                execution_inventory_status: None,
                execution_policy: None,
                default_window_secs: 3600.0,
                environment_refs: pplx_space_node_status_store::EnvironmentRefsWrite::Preserve,
            },
        )
        .await
        .unwrap();

        let target = substrate
            .select_ready_worker_node_api_target()
            .await
            .unwrap();

        assert_eq!(target.managed_by.as_str(), "space");
        assert_eq!(target.role.as_str(), "worker");
        assert_eq!(
            target.direct_endpoint.as_deref(),
            Some("http://127.0.0.1:9802")
        );
    }

    #[tokio::test]
    async fn terminal_cleanup_retires_a_ready_copied_artifact_consistently() {
        let Some(db) = try_pg_test_db().await.unwrap() else {
            return;
        };
        let org_id = OrgId::new();
        let user_id = UserId::new();
        let sandbox_id = SandboxId::new();
        let snapshot_id = SnapshotId::new();
        crate::test_support::create_organization(
            &db.pool,
            org_id,
            &format!("Fork copy retirement {org_id}"),
            &format!("fork-copy-retirement-{}", org_id.as_uuid().simple()),
        )
        .await
        .unwrap();
        crate::test_support::create_member(
            &db.pool,
            user_id,
            org_id,
            &format!("fork-copy-retirement-{user_id}@example.com"),
            "unused",
            "Fork copy retirement",
        )
        .await
        .unwrap();
        crate::test_support::seed_sandbox(
            &db.pool,
            crate::test_support::SandboxSeed::new(
                sandbox_id,
                user_id,
                org_id,
                pplx_space_sandbox_model::SandboxLifecycle::Suspended,
            ),
        )
        .await
        .unwrap();
        let storage_location_id = crate::test_support::insert_snapshot(
            &db.pool,
            &pplx_space_snapshot_store::NewSnapshot::new(
                snapshot_id,
                sandbox_id,
                pplx_space_snapshot_model::SnapshotKind::Disk,
                pplx_space_snapshot_model::SnapshotState::Ready,
                org_id,
                "s3://fork-copy-retirement/artifact?region=us-east-1"
                    .parse()
                    .unwrap(),
            )
            .with_artifact(
                pplx_space_snapshot_store::SnapshotArtifact::new(
                    None,
                    pplx_space_snapshot_model::ArtifactKind::Disk,
                    pplx_space_snapshot_model::ArtifactOrigin::Fork,
                    None,
                )
                .unwrap(),
            ),
        )
        .await
        .unwrap();

        ForkOperationStore::new(db.pool.clone())
            .retire_copied_artifact(snapshot_id, storage_location_id)
            .await
            .unwrap();

        let snapshot_exists = pplx_space_snapshot_store::get(&db.pool, snapshot_id)
            .await
            .unwrap()
            .is_some();
        let location_orphaned =
            pplx_space_snapshot_store::orphan_locations::page(&db.pool, None, 100, None)
                .await
                .unwrap()
                .iter()
                .any(|location| location.id == storage_location_id);
        assert!(!snapshot_exists);
        assert!(location_orphaned);
    }

    #[test]
    fn node_operation_identity_uses_the_unprefixed_uuid() {
        let operation_id = pplx_space_public_api::OperationId::new();
        assert!(operation_id.to_string().starts_with("op_"));
        uuid::Uuid::parse_str(&operation_id.as_uuid().to_string()).unwrap();
    }
}

#[test]
fn kubernetes_copy_target_requires_a_substrate_node_id() {
    assert!(!active_copy_node_target_is_complete(
        NodeAddressing::SubstrateNodeId,
        true,
        true,
        true,
        false,
    ));
    assert!(active_copy_node_target_is_complete(
        NodeAddressing::SubstrateNodeId,
        true,
        true,
        true,
        true,
    ));
}

#[test]
fn direct_copy_target_accepts_a_direct_endpoint() {
    assert!(active_copy_node_target_is_complete(
        NodeAddressing::DirectEndpoint,
        true,
        true,
        true,
        false,
    ));
}

#[test]
fn replacement_network_policy_freezes_full_egress_profile_selection_for_mixed_version_handoff() {
    let profiles = crate::egress_profiles::EgressProfiles::from_config(
        r#"{
            "sensor":{"allow":[{"domain":"sensor.example.test"}]},
            "audit":{"allow":[{"domain":"audit.example.test"}]}
        }"#,
    )
    .unwrap();
    let source_selection = profiles.select(Some("+sensor"), true).unwrap();
    let (full_selection, fork_added) =
        source_selection.extend_with(&profiles.parse_fork_additions(Some("+audit")).unwrap());
    let source_policy: pplx_space_net_common::NetworkPolicyV1 =
        serde_json::from_value(serde_json::json!({
            "version": "v1",
            "egress": { "default_action": "allow" }
        }))
        .unwrap();
    let replacement_policy: pplx_space_net_common::NetworkPolicyV1 =
        serde_json::from_value(serde_json::json!({
            "version": "v1",
            "egress": {
                "default_action": "deny",
                "allow": [{"domain": "fork.example.test"}]
            }
        }))
        .unwrap();

    // Inherited fork keeps only the fork-added profiles to avoid re-composing
    // source profiles onto the source's saved effective policy.
    let (inherited_policy, inherited_added) = resolve_target_network_policy_and_profiles(
        None,
        Some(source_policy.clone()),
        &full_selection,
        fork_added.clone(),
    );
    assert_eq!(inherited_policy, Some(source_policy.clone()));
    assert_eq!(inherited_added, fork_added);

    // Replacement fork records the full effective selection (inherited + added)
    // in `added_egress_profiles` so both head and base controllers compose all
    // required org egress profiles onto the replacement policy.
    let (replaced_policy, replaced_added) = resolve_target_network_policy_and_profiles(
        Some(&replacement_policy),
        Some(source_policy),
        &full_selection,
        fork_added,
    );
    assert_eq!(replaced_policy, Some(replacement_policy));
    assert_eq!(replaced_added, full_selection);
}

#[test]
fn native_single_child_failure_terminates_operation_as_failed_while_ecw_preserves_batch_result() {
    let failed_results = vec![sandbox_error(
        504,
        "fork target restore reached its deadline",
    )];

    let native = successful_fork_result_after_retirement(true, failed_results.clone(), Ok(()))
        .expect("native failure result");
    assert_eq!(native.state, OperationState::Failed);
    assert_eq!(
        native.terminal_error_code,
        Some(PublicErrorCode::ServiceUnavailable)
    );
    assert!(native.result_json.is_none());

    let internal_native = successful_fork_result_after_retirement(
        true,
        vec![sandbox_error(500, "internal database detail")],
        Ok(()),
    )
    .expect("native internal failure result");
    assert_eq!(internal_native.state, OperationState::Failed);
    assert_eq!(
        internal_native.terminal_error_code,
        Some(PublicErrorCode::Internal)
    );
    assert_eq!(internal_native.progress_message, "sandbox fork failed");

    let ecw = successful_fork_result_after_retirement(false, failed_results, Ok(()))
        .expect("ecw batch result");
    assert_eq!(ecw.state, OperationState::Succeeded);
    assert!(ecw.result_json.is_some());
}
