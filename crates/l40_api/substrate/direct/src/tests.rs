use pplx_space_accounts::NodeId;
use pplx_space_sandbox_model::SandboxId;
use pplx_space_snapshot_model::SnapshotId;

use super::*;
use pplx_space_accounts::{Email, OrgId, UserId};
use pplx_space_artifact_model::ExactStorageUri;
use pplx_space_db_test_fixtures::{
    TestDb, pg_test_db_with_max_connections, try_pg_test_db_with_max_connections,
};
use pplx_space_node_api_sim::{SandboxRecord, SimState, SimWorkerHarness};
use pplx_space_node_execution_inventory_store::{
    self as execution_inventory, ArtifactComponent, RuntimeGuest, RuntimeInstallation,
    RuntimeStateFormat,
};
use pplx_space_node_model::{NodeManagedBy, NodePoolName, NodeRole};
use pplx_space_postgres_pool::Db;
use pplx_space_sandbox_model::{ExecutionGeneration, RouteGeneration};
use pplx_space_sandbox_store::test_support::stored_lifecycle_matrix;
use pplx_space_snapshot_model::{ArtifactKind, LocalArtifactId, SnapshotKind, SnapshotState};
use pplx_space_snapshot_store::NewSnapshot;
use pplx_space_sql_locator::sql;
use pplx_space_template_model::{
    TemplateDesiredState, TemplateId, TemplateName, TemplateVisibility,
};
use sqlx::PgPool;

mod activating_client;
mod capture_order_selectors;
mod idle_suspended;
mod live_adoption;
mod restore_lease_completion;
mod substrate_scope;

#[test]
fn direct_create_rejects_fork_disk_restore() {
    let error = ensure_direct_create_supported(true).unwrap_err();
    assert!(matches!(error, SubstrateError::Unsupported { .. }));
}

#[test]
fn direct_create_boot_mode_never_delegates_pool_adoption_to_sbxmgr() {
    assert_eq!(
        direct_create_boot_mode(CreateBootMode::Fallthrough).unwrap(),
        BootMode::BaseSnapshot as i32
    );
    assert_eq!(
        direct_create_boot_mode(CreateBootMode::Cold).unwrap(),
        BootMode::Cold as i32
    );
    assert_eq!(
        direct_create_boot_mode(CreateBootMode::BaseSnapshot).unwrap(),
        BootMode::BaseSnapshot as i32
    );
    direct_create_boot_mode(CreateBootMode::Pool).unwrap_err();
}

#[test]
fn one_shot_create_only_applies_to_ready_cold_or_base_snapshot_requests() {
    for disk_mib in [None, Some(4096)] {
        let resources = SandboxResources {
            vcpu: None,
            memory_mib: None,
            disk_mib,
        };
        assert!(use_one_shot_create(
            true,
            CreateBootMode::BaseSnapshot,
            &resources
        ));
        assert!(use_one_shot_create(true, CreateBootMode::Cold, &resources));
        assert!(!use_one_shot_create(
            true,
            CreateBootMode::Fallthrough,
            &resources
        ));
        assert!(!use_one_shot_create(true, CreateBootMode::Pool, &resources));
        assert!(!use_one_shot_create(
            false,
            CreateBootMode::BaseSnapshot,
            &resources
        ));
    }
}

#[test]
fn pull_on_create_requires_pinned_hash() {
    assert!(pull_on_create_allowed(
        Some("sha256:abc"),
        CreateBootMode::Fallthrough
    ));
    assert!(pull_on_create_allowed(
        Some("sha256:abc"),
        CreateBootMode::Cold
    ));
    assert!(!pull_on_create_allowed(
        Some("sha256:abc"),
        CreateBootMode::Pool
    ));
    assert!(!pull_on_create_allowed(None, CreateBootMode::Fallthrough));
}

#[test]
fn pull_on_create_does_not_handle_explicit_base_snapshot() {
    assert!(!pull_on_create_allowed(
        Some("sha256:abc"),
        CreateBootMode::BaseSnapshot
    ));
}

#[test]
fn pull_on_create_candidates_get_longer_request_timeout() {
    assert_eq!(
        WorkerCandidateSource::CachedTemplate.request_timeout(),
        DIRECT_NODE_RPC_TIMEOUT
    );
    assert_eq!(
        WorkerCandidateSource::PullOnCreate.request_timeout(),
        DIRECT_PULL_ON_CREATE_RPC_TIMEOUT
    );
    assert!(WorkerCandidateSource::PullOnCreate.request_timeout() > DIRECT_NODE_RPC_TIMEOUT);
}

#[test]
fn pool_adoption_retries_stale_and_transient_candidate_errors() {
    for code in [
        Code::ResourceExhausted,
        Code::NotFound,
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::Aborted,
        Code::Internal,
        Code::Unknown,
    ] {
        let status = tonic::Status::new(code, "candidate failed");
        assert!(
            should_try_next_worker_candidate(&status),
            "{code:?} should try the next pool candidate"
        );
    }

    for code in [
        Code::InvalidArgument,
        Code::PermissionDenied,
        Code::Unauthenticated,
        Code::FailedPrecondition,
    ] {
        let status = tonic::Status::new(code, "permanent failure");
        assert!(
            !should_try_next_worker_candidate(&status),
            "{code:?} should fail the pool claim"
        );
    }
}

#[test]
fn direct_create_stages_terminalize_invalid_key_precondition() {
    let evidence = "federated service grant is required";
    let status = invalid_key_reference_status(evidence);
    assert_eq!(cached_worker_failure_from_create_status(&status), None);

    for error in [
        direct_create_status_error(status),
        direct_create_start_status_error(invalid_key_reference_status(evidence)),
    ] {
        let controller_error = ControllerError::from(error);
        assert_eq!(
            controller_error.status(),
            axum::http::StatusCode::PRECONDITION_FAILED
        );
        assert!(controller_error.to_string().contains(evidence));
    }

    assert_eq!(
        cached_worker_failure_from_create_status(&tonic::Status::failed_precondition(
            "worker-local precondition"
        )),
        Some(CachedWorkerFailure::Degraded)
    );
    assert!(matches!(
        direct_create_start_status_error(tonic::Status::internal("worker-local failure")),
        SubstrateError::Failed { .. }
    ));
}

#[test]
fn direct_memory_policy_refusal_preserves_the_client_error() {
    let status = pplx_space_sbx_mgr_client::memory_policy_refusal_status(1024, 512);
    // Exercise the metadata boundary used by the node-api forwarder.
    let mut trailers = tonic::codegen::http::HeaderMap::new();
    status.add_header(&mut trailers).unwrap();
    let decoded = tonic::Status::from_header_map(&trailers).unwrap();
    let error = ControllerError::from(direct_create_start_status_error(decoded));
    assert_eq!(error.status(), axum::http::StatusCode::PRECONDITION_FAILED);
    assert!(
        error
            .to_string()
            .contains("requested memory_mib 1024 exceeds this node's allowed 512 MiB")
    );
    assert!(matches!(
        direct_create_start_status_error(tonic::Status::failed_precondition(
            "worker-local failure"
        )),
        SubstrateError::Failed { .. }
    ));
}

#[test]
fn template_policy_dependency_does_not_change_worker_health() {
    for (code, expected_worker_failure) in [
        (Code::Unavailable, CachedWorkerFailure::Unavailable),
        (Code::DeadlineExceeded, CachedWorkerFailure::Unavailable),
        (Code::Internal, CachedWorkerFailure::Degraded),
        (Code::FailedPrecondition, CachedWorkerFailure::Degraded),
    ] {
        let original = tonic::Status::new(code, "same diagnostic text");
        assert_eq!(
            cached_worker_failure_from_create_status(&original),
            Some(expected_worker_failure)
        );
        let dependency = pplx_space_sbx_mgr_client::template_policy_dependency_status(original);
        assert_eq!(cached_worker_failure_from_create_status(&dependency), None);
        assert_eq!(
            should_try_next_worker_candidate(&dependency),
            code != Code::FailedPrecondition,
            "conflicting hints are terminal; owner readiness errors retain failover"
        );
    }
}

#[test]
fn direct_delete_preserves_suspend_publication_refusal() {
    let sandbox_id = SandboxId::new();
    let pending = pplx_space_sbx_mgr_client::suspend_publication_pending_status(
        "suspend publication pending",
    );
    assert!(matches!(
        direct_delete_error(sandbox_id, pending),
        SubstrateError::SuspendInFlight { .. }
    ));
    assert!(matches!(
        direct_delete_error(
            sandbox_id,
            pplx_space_sbx_mgr_client::retained_filesystem_only_copy_status(
                "retained filesystem is the only copy",
            ),
        ),
        SubstrateError::RetainedFilesystemOnlyCopy { .. }
    ));
    assert!(matches!(
        direct_delete_error(sandbox_id, tonic::Status::aborted("other conflict")),
        SubstrateError::Failed { .. }
    ));
}

#[test]
fn pool_resource_value_rejects_negative_inventory_before_adoption() {
    assert_eq!(
        DirectSubstrate::pool_resource_value(None, "vcpu").unwrap(),
        None
    );
    assert_eq!(
        DirectSubstrate::pool_resource_value(Some(4), "vcpu").unwrap(),
        Some(4)
    );
    DirectSubstrate::pool_resource_value(Some(-1), "vcpu").unwrap_err();
}

#[test]
fn direct_pool_candidate_shape_pairs_inventory_dimensions() {
    let candidate = DirectPoolCandidate {
        id: NodeId::new(),
        node_api_endpoint: "http://127.0.0.1:9800".to_string(),
        content_hash: "sha256:pooled".to_string(),
        vcpu: Some(4),
        memory_mib: Some(8192),
        environment_refusal: None,
    };

    assert_eq!(
        DirectSubstrate::pool_candidate_shape(&candidate).unwrap(),
        Some(PooledExecutionPoolShape::new(4, 8192, Default::default()))
    );
}

#[test]
fn direct_pool_candidate_shape_rejects_half_populated_inventory() {
    for (vcpu, memory_mib) in [(Some(4), None), (None, Some(8192))] {
        let candidate = DirectPoolCandidate {
            id: NodeId::new(),
            node_api_endpoint: "http://127.0.0.1:9800".to_string(),
            content_hash: "sha256:pooled".to_string(),
            vcpu,
            memory_mib,
            environment_refusal: None,
        };

        DirectSubstrate::pool_candidate_shape(&candidate)
            .expect_err("incomplete shape inventory must be rejected");
    }
}

#[test]
fn restore_retries_node_local_candidate_errors() {
    for code in [
        Code::FailedPrecondition,
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::ResourceExhausted,
        Code::Internal,
    ] {
        let status = tonic::Status::new(code, "candidate failed");
        assert!(
            should_try_next_restore_candidate(&status),
            "{code:?} should try the next restore candidate"
        );
    }

    for code in [
        Code::InvalidArgument,
        Code::PermissionDenied,
        Code::Unauthenticated,
        Code::NotFound,
        Code::Aborted,
        Code::Unknown,
    ] {
        let status = tonic::Status::new(code, "permanent failure");
        assert!(
            !should_try_next_restore_candidate(&status),
            "{code:?} should fail the restore"
        );
    }

    let invalid_key = invalid_key_reference_status("provider rejected key");
    assert!(!should_try_next_restore_candidate(&invalid_key));
    assert!(matches!(
        restore_status_error(&invalid_key),
        SubstrateError::FailedPrecondition { .. }
    ));
}

fn invalid_key_reference_status(message: &'static str) -> tonic::Status {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(
        pplx_space_credmgr_client::CREDMGR_ERROR_REASON_METADATA_KEY,
        pplx_space_credmgr_client::CREDMGR_ERROR_REASON_INVALID_KEY_REFERENCE
            .parse()
            .unwrap(),
    );
    tonic::Status::with_metadata(Code::FailedPrecondition, message, metadata)
}

#[test]
fn transient_route_generation_reservation_failure_is_unavailable() {
    let error = direct_route_generation_reservation_error(DbError::from(sqlx::Error::PoolTimedOut));
    assert!(matches!(error, SubstrateError::Unavailable { .. }));
}

#[test]
fn retained_generation_conflict_is_retryable_without_candidate_fallback() {
    let status = tonic::Status::aborted(
        "runtime activation identity generation is not newer than retained generation 7",
    );

    assert!(!should_try_next_restore_candidate(&status));
    assert!(matches!(
        restore_status_error(&status),
        SubstrateError::Unavailable { .. }
    ));
}

#[test]
fn cross_node_restore_request_carries_storage_uri_and_source_node() {
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let candidate = DirectRestoreCandidate {
        node: DirectNode {
            id: NodeId::new(),
            node_api_endpoint: "127.0.0.1:9802".to_string(),
        },
        storage_uri: Some("s3://bucket/snapshots/sandbox/snapshot".to_string()),
        source_node_id: Some(source_node_id),
        kind: DirectRestoreCandidateKind::RemoteSnapshot,
    };
    let request = direct_restore_start_request(
        sandbox_id,
        Some(8),
        true,
        Duration::from_millis(2500),
        &candidate,
        None,
    );

    assert_eq!(request.sandbox_id, sandbox_id.to_string());
    assert_eq!(request.checkpoint.as_deref(), Some("suspend"));
    assert_eq!(
        request.suspend_restore_storage_uri.as_deref(),
        Some("s3://bucket/snapshots/sandbox/snapshot")
    );
    assert_eq!(
        request.suspend_restore_source_node.as_deref(),
        Some(source_node_id.to_string().as_str())
    );
    assert_eq!(request.ready_timeout_secs, Some(3));
    assert_eq!(request.vcpu, Some(8));
}

#[test]
fn source_node_restore_request_preserves_local_fast_path() {
    let sandbox_id = SandboxId::new();
    let candidate = DirectRestoreCandidate {
        node: DirectNode {
            id: NodeId::new(),
            node_api_endpoint: "127.0.0.1:9802".to_string(),
        },
        storage_uri: None,
        source_node_id: Some(NodeId::new()),
        kind: DirectRestoreCandidateKind::SourceNode,
    };
    let request = direct_restore_start_request(
        sandbox_id,
        None,
        false,
        Duration::from_secs(9),
        &candidate,
        None,
    );

    assert_eq!(request.checkpoint.as_deref(), Some("suspend"));
    assert_eq!(request.vcpu, None);
    assert_eq!(request.suspend_restore_storage_uri, None);
    assert_eq!(request.suspend_restore_source_node, None);
}

#[test]
fn direct_restore_request_carries_control_plane_route_provenance() {
    let sandbox_id = SandboxId::new();
    let candidate = DirectRestoreCandidate {
        node: DirectNode {
            id: NodeId::new(),
            node_api_endpoint: "127.0.0.1:9802".to_string(),
        },
        storage_uri: Some("s3://bucket/snapshot".to_string()),
        source_node_id: Some(NodeId::new()),
        kind: DirectRestoreCandidateKind::RemoteSnapshot,
    };
    let route_identity = pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
        route_generation: Some(8),
        current_node_id: Some(candidate.node.id.to_string()),
        substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct as i32,
        execution_generation: Some(8),
        activation_attempt_id: Some(Uuid::now_v7().to_string()),
        ..Default::default()
    };

    let request = direct_restore_start_request(
        sandbox_id,
        Some(8),
        true,
        Duration::from_secs(9),
        &candidate,
        Some(route_identity.clone()),
    );

    assert_eq!(request.route_identity, Some(route_identity));
}

#[test]
fn direct_wake_request_delegates_route_identity_to_sandbox_manager() {
    let sandbox_id = SandboxId::new();

    for vcpu in [None, Some(8)] {
        let request = direct_wake_request(sandbox_id, vcpu, None, None);
        assert_eq!(
            request
                .start_context
                .as_ref()
                .and_then(|context| context.vcpu),
            vcpu
        );
        assert_eq!(
            request
                .start_context
                .and_then(|context| context.route_identity),
            None
        );
    }
}

#[test]
fn direct_route_receipt_checks_optional_sandbox_binding() {
    let sandbox_id = SandboxId::new();
    for (binding, accepted) in [
        (None, true),
        (Some(sandbox_id.to_string()), true),
        (Some(SandboxId::new().to_string()), false),
        (Some("invalid".to_string()), false),
    ] {
        let result = parse_direct_route_identity(
            sandbox_id,
            pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
                sandbox_id: binding,
                route_generation: Some(1),
                current_node_id: Some(NodeId::new().to_string()),
                substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct
                    as i32,
                execution_generation: Some(1),
                activation_attempt_id: Some(Uuid::now_v7().to_string()),
                pod_uid: None,
            },
        );
        if accepted {
            assert_eq!(result.unwrap().sandbox_id(), sandbox_id);
        } else {
            assert!(matches!(
                result,
                Err(DirectRouteIdentityReceiptError::SandboxBinding)
            ));
        }
    }
}

#[test]
fn suspended_direct_wake_carries_control_plane_route_identity() {
    let sandbox_id = SandboxId::new();
    let route_identity = pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
        route_generation: Some(8),
        current_node_id: Some(Uuid::now_v7().to_string()),
        substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct as i32,
        execution_generation: Some(8),
        activation_attempt_id: Some(Uuid::now_v7().to_string()),
        ..Default::default()
    };

    let request = direct_wake_request(sandbox_id, Some(8), Some(route_identity.clone()), None);

    let context = request.start_context.expect("activation context");
    assert_eq!(context.vcpu, Some(8));
    assert_eq!(context.route_identity, Some(route_identity));
}

// Every node lifecycle state: only those a wake restores or starts reserve
// an identity first, matching sandbox-manager's wake transitions.
#[test]
fn only_a_resident_that_restores_or_starts_reserves_an_identity_before_waking() {
    use pplx_space_sbx_mgr_client::proto::{SandboxInfo, SandboxLifecycleState as State};
    let resident = |lifecycle: Option<i32>| SandboxInfo {
        lifecycle,
        ..SandboxInfo::default()
    };
    let mut seen = 0;
    for value in 0..=i32::from(u8::MAX) {
        let Ok(state) = State::try_from(value) else {
            assert!(!resident_is_dormant(&resident(Some(value))), "{value}");
            continue;
        };
        seen += 1;
        let dormant = match state {
            State::Suspended | State::Stopped | State::Created => true,
            State::Unspecified
            | State::Creating
            | State::Starting
            | State::Started
            | State::Stopping
            | State::Deleting
            | State::Pausing
            | State::Paused
            | State::Resuming
            | State::Checkpointing
            | State::Suspending
            | State::Restoring
            | State::Quarantined
            | State::Failed => false,
        };
        assert_eq!(
            resident_is_dormant(&resident(Some(value))),
            dormant,
            "{state:?}"
        );
    }
    assert_eq!(seen, 17, "every lifecycle state is covered");
    assert!(!resident_is_dormant(&resident(None)));
}

#[test]
fn wake_uses_restore_only_when_the_local_sandbox_row_is_missing() {
    assert!(wake_requires_restore(&tonic::Status::not_found(
        "sandbox not found"
    )));
    assert!(!wake_requires_restore(&tonic::Status::failed_precondition(
        "sandbox cannot wake"
    )));
}

#[test]
fn wake_missing_row_restore_fallback_requires_a_restore_eligible_lifecycle() {
    assert!(wake_lifecycle_allows_restore_fallback("suspended"));
    assert!(wake_lifecycle_allows_restore_fallback("restoring"));
    for lifecycle in ["created", "starting", "started", "paused", "failed"] {
        assert!(
            !wake_lifecycle_allows_restore_fallback(lifecycle),
            "{lifecycle} must preserve the original wake error"
        );
    }
}

#[test]
fn wake_retries_with_identity_when_activation_succeeds_without_a_receipt() {
    assert!(wake_response_requires_activation_identity(&WakeResponse {
        sandbox_id: Uuid::now_v7().to_string(),
        transition: WakeTransition::Restore as i32,
        route_identity: None,
    }));
    assert!(wake_response_requires_activation_identity(&WakeResponse {
        sandbox_id: Uuid::now_v7().to_string(),
        transition: WakeTransition::Start as i32,
        route_identity: None,
    }));
    assert!(!wake_response_requires_activation_identity(&WakeResponse {
        sandbox_id: Uuid::now_v7().to_string(),
        transition: WakeTransition::Noop as i32,
        route_identity: None,
    }));
}

#[test]
fn direct_restore_attempt_timeout_splits_aggregate_budget() {
    assert_eq!(
        split_restore_attempt_timeout(Duration::from_secs(21), 3),
        Duration::from_secs(7)
    );
    assert_eq!(
        split_restore_attempt_timeout(Duration::from_millis(5), 10),
        Duration::from_nanos(500_000)
    );
    assert_eq!(
        split_restore_attempt_timeout(Duration::from_secs(4), 0),
        Duration::from_secs(4)
    );
    assert_eq!(timeout_secs_ceil(Duration::from_millis(1)), 1);
    assert_eq!(timeout_secs_ceil(Duration::from_millis(2500)), 3);
}

use pplx_space_test_env::TestResult;

/// A component digest the tests match on: `sha256` of `rootfs`.
const ROOTFS_DIGEST: &str =
    "sha256:3c47ef972d531d524daa15fa33dd885dd23de6221bbd10a29eb42ecfcf2ef422";
/// A component digest the tests match on: `sha256` of `roleless-rootfs`.
const ROLELESS_ROOTFS_DIGEST: &str =
    "sha256:fd8634db3d339fa1c7dbe384e39d904376490def0bf9510978758da4db7adc79";
/// A component digest the tests match on: `sha256` of `old-kernel`.
const OLD_KERNEL_DIGEST: &str =
    "sha256:d7a828fbabe298e810afa69dbd383216b49c3e11f3cc2199a3703dad9e227f1a";
/// A component digest the tests match on: `sha256` of `new-kernel`.
const NEW_KERNEL_DIGEST: &str =
    "sha256:26c66c2c50c6f7bf7550d12acc3edd796c739c10aa4b3e4d43be7bceb34a9a70";
/// A component digest the tests match on: `sha256` of `old-rootfs`.
const OLD_ROOTFS_DIGEST: &str =
    "sha256:684303cf17b4913f5b916c9ef47df40c37ae6e82b5b2eefd710b8d78f667a8f2";
/// A component digest the tests match on: `sha256` of `new-rootfs`.
const NEW_ROOTFS_DIGEST: &str =
    "sha256:409ff5984046cec7383b4a5b43b6f2c684a7d0b5c39cc78eeb8b8d4e70ce1005";
/// A component digest the tests match on: `sha256` of `ignored-when-request-has-no-digest`.
const UNREQUESTED_DIGEST: &str =
    "sha256:884f0739d1b078e6f4f277f614699188865569441b6ddab87e37a40b11fdd435";
/// A component digest the tests match on: `sha256` of `digest-wins`.
const MATCHING_DIGEST: &str =
    "sha256:4666e7751050d87a1164c5b05c43725f16409b0d4407ac5e89341c0e4fb1df3b";

struct PostgresFixture {
    substrate: DirectSubstrate,
    pool: PgPool,
    _db: TestDb,
}

#[tokio::test(flavor = "current_thread")]
async fn deleting_snapshot_blocks_artifact_without_non_orphaned_ready_copy() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let artifact = pplx_space_substrate::PublishedLocalArtifact {
        id: LocalArtifactId::new(),
        kind: ArtifactKind::Full,
    };
    insert_sandbox(&fixture.pool, sandbox_id, None).await?;
    let copy_of_artifact = |state, storage_uri| FullSnapshot {
        state,
        storage_uri,
        state_format_version: None,
        components: Vec::new(),
        environment: None,
        artifact: Some((artifact.id, artifact.kind)),
    };
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        NodeId::new(),
        copy_of_artifact(
            SnapshotState::Deleting,
            "s3://bucket/snapshots/sandbox/claimed?region=us-east-1",
        ),
    )
    .await?;

    let error = pplx_space_substrate::persist_optional_current_local_artifact(
        &Db::from(fixture.pool.clone()),
        sandbox_id,
        Some(artifact),
        ArtifactOrigin::Suspend,
    )
    .await
    .expect_err("a deleting snapshot must not become the current artifact");

    assert!(matches!(error, SubstrateError::Unavailable { .. }));
    let current = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .current_local_artifact_id;
    assert_eq!(current, None);

    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        NodeId::new(),
        copy_of_artifact(
            SnapshotState::Ready,
            "s3://bucket/snapshots/sandbox/ready-copy?region=us-east-1",
        ),
    )
    .await?;
    pplx_space_substrate::persist_optional_current_local_artifact(
        &Db::from(fixture.pool.clone()),
        sandbox_id,
        Some(artifact),
        ArtifactOrigin::Suspend,
    )
    .await?;
    let current = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .current_local_artifact_id;
    assert_eq!(current, Some(artifact.id));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn non_restore_lifecycle_without_a_lease_reports_conflict() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    insert_started_sandbox(
        &fixture.pool,
        sandbox_id,
        NodeId::new(),
        SubstrateKind::Space,
        None,
    )
    .await?;

    let error = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await
        .expect_err("a started sandbox cannot claim the Direct restore lease");

    assert!(matches!(error, SubstrateError::Conflict { .. }));
    Ok(())
}

/// The Direct restore lease moves a row into and out of `restoring` only from
/// the lifecycles its restore owns.
///
/// - `claim`: an unleased row goes to `restoring` only out of `suspended` or
///   a lapsed `restoring` retry. The guard compares `LOWER(TRIM(lifecycle))`,
///   so a padded `suspended` is claimed too.
/// - `release`: a fresh claim returns to `suspended` only while the row is
///   still exactly `restoring`. The arrange step stores each lifecycle with
///   the lease trigger bypassed and checks the token survived, so a refusal
///   is the lifecycle guard's alone.
/// - `release_after_write`: the same release after a concurrent write stored
///   the lifecycle through the trigger, which drops the token outside
///   `restoring`: the ownership the token carries refuses it too.
///
/// `A`: the writer moves the row; `.`: it refuses and leaves the lifecycle.
#[tokio::test(flavor = "current_thread")]
async fn restore_lease_claim_and_release_move_only_restore_lifecycles() -> TestResult {
    const EXPECTED: &[&str] = &[
        //              claim  release  release_after_write
        "created          .      .          .",
        "creating         .      .          .",
        "starting         .      .          .",
        "started          .      .          .",
        "restoring        A      A          A",
        "pausing          .      .          .",
        "paused           .      .          .",
        "resuming         .      .          .",
        "suspending       .      .          .",
        "suspended        A      .          .",
        "stopping         .      .          .",
        "stopped          .      .          .",
        "deleting         .      .          .",
        "checkpointing    .      .          .",
        "quarantined      .      .          .",
        "failed           .      .          .",
        "deleted          .      .          .",
        "bogus            .      .          .",
        "_Suspended_      A      .          .",
    ];
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let substrate = DirectSubstrate::new(pool.clone());

    /// Store `lifecycle` with `sandboxes_clear_restore_lease` disabled for
    /// the one statement, so the row keeps the lease it holds.
    async fn set_lifecycle_keeping_lease(
        pool: &PgPool,
        sandbox_id: SandboxId,
        lifecycle: &str,
    ) -> TestResult {
        let mut tx = pool.begin().await?;
        sqlx::query(sql!(
            "ALTER TABLE sandboxes DISABLE TRIGGER sandboxes_clear_restore_lease"
        ))
        .execute(&mut *tx)
        .await?;
        sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
            .bind(sandbox_id.as_uuid())
            .bind(lifecycle)
            .execute(&mut *tx)
            .await?;
        sqlx::query(sql!(
            "ALTER TABLE sandboxes ENABLE TRIGGER sandboxes_clear_restore_lease"
        ))
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    #[derive(Debug, Clone, Copy)]
    enum Writer {
        Claim,
        Release,
        ReleaseAfterWrite,
    }

    let mut mismatches = Vec::new();
    let writers = [Writer::Claim, Writer::Release, Writer::ReleaseAfterWrite];
    for (stored, cells) in stored_lifecycle_matrix(writers, EXPECTED) {
        for (writer, expect) in cells {
            let applies = expect.applies();
            let sandbox_id = SandboxId::new();
            insert_sandbox(pool, sandbox_id, None).await?;
            let set_lifecycle =
                sqlx::query(sql!("UPDATE sandboxes SET lifecycle = $2 WHERE id = $1"))
                    .bind(sandbox_id.as_uuid())
                    .bind(stored);
            let (applied, moved_to) = match writer {
                Writer::Claim => {
                    set_lifecycle.execute(pool).await?;
                    let claimed = substrate.claim_direct_restore_lease(sandbox_id).await;
                    (claimed.is_ok(), "restoring")
                }
                Writer::Release => {
                    let lease = substrate.claim_direct_restore_lease(sandbox_id).await?;
                    set_lifecycle_keeping_lease(pool, sandbox_id, stored).await?;
                    let token = stored_sandbox(pool, sandbox_id).await?.restore_lease_token;
                    assert_eq!(
                        token,
                        Some(lease.token),
                        "arrange must keep the token for {stored:?}"
                    );
                    let released = substrate
                        .release_direct_restore_lease(sandbox_id, lease)
                        .await;
                    (released.is_ok(), "suspended")
                }
                Writer::ReleaseAfterWrite => {
                    let lease = substrate.claim_direct_restore_lease(sandbox_id).await?;
                    set_lifecycle.execute(pool).await?;
                    let released = substrate
                        .release_direct_restore_lease(sandbox_id, lease)
                        .await;
                    (released.is_ok(), "suspended")
                }
            };
            let lifecycle = stored_sandbox(pool, sandbox_id).await?.lifecycle;
            let expected = if applies { moved_to } else { stored };
            if applied != applies || lifecycle != expected {
                mismatches.push(format!(
                    "{writer:?} from {stored:?}: applied {applied}, row now {lifecycle:?}"
                ));
            }
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_attempt_renewal_extends_the_owned_lease() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, None).await?;
    let lease = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_expires_at = NOW() + INTERVAL '1 second'
          WHERE id = $1"
    ))
    .bind(sandbox_id.as_uuid())
    .execute(&fixture.pool)
    .await?;

    fixture
        .substrate
        .renew_direct_restore_lease(sandbox_id, lease)
        .await?;

    let remaining_seconds =
        pplx_space_sandbox_store::direct::unexpired_restore_lease(&fixture.pool, sandbox_id)
            .await?
            .and_then(|lease| lease.remaining_seconds);
    assert!(
        remaining_seconds.is_some_and(|seconds| seconds > DIRECT_NODE_RPC_TIMEOUT.as_secs_f64())
    );
    Ok(())
}

async fn postgres_fixture() -> TestResult<Option<PostgresFixture>> {
    postgres_fixture_with(pplx_space_substrate::ActivationClientAttribution::Disabled).await
}

async fn postgres_fixture_with(
    attribution: pplx_space_substrate::ActivationClientAttribution,
) -> TestResult<Option<PostgresFixture>> {
    let Some(db) = try_pg_test_db_with_max_connections(4).await? else {
        return Ok(None);
    };
    let pool = db.pool.clone();

    Ok(Some(PostgresFixture {
        substrate: DirectSubstrate::new(pool.clone())
            .with_activation_client_attribution(attribution),
        pool,
        _db: db,
    }))
}

#[tokio::test(flavor = "current_thread")]
async fn direct_create_rejects_node_pool_placement() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let actor = pplx_space_substrate::ActorRef::new(
        UserId::new(),
        OrgId::new(),
        Email::parse("direct-placement@example.com".to_string())?,
    );
    let template = TemplateName::parse("seed")?;
    let template_ref = pplx_space_substrate::TemplateRef {
        template: &template,
        content_hash: Some("hash-seed"),
        boot_mode: CreateBootMode::Cold,
        runtime: "fc",
    };
    let resources = pplx_space_substrate::SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let env = std::collections::BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let network_policy = NetworkPolicyV1::deny_all();
    let node_pool = NodePoolName::parse("isolated-test-pool")?;

    let result = fixture
        .substrate
        .create_execution(CreateExecutionRequest {
            metric_identity:
                pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                    "create",
                ),
            sandbox_id,
            actor: &actor,
            template_ref: &template_ref,
            resources: &resources,
            memory_declared: false,
            env: &env,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override: None,
            network_policy_generation: 1,
            template_network_policy: &network_policy,
            template_network_policy_generation: 1,
            disk_io_limits: Default::default(),
            restore_from: None,
            wait_until_ready: true,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: Some(&node_pool),
            client_id: None,
        })
        .await;
    let error = match result {
        Ok(_) => panic!("direct substrate must reject Kubernetes node-pool placement"),
        Err(error) => error,
    };

    assert!(matches!(error, SubstrateError::Unsupported { .. }));
    // The precheck answers a pin with the refusal the create would give.
    let checked = fixture
        .substrate
        .check_node_pool_placement(&node_pool)
        .unwrap_err();
    assert!(matches!(checked, SubstrateError::Unsupported { .. }));
    assert_eq!(checked.to_string(), error.to_string());
    Ok(())
}

/// The sandbox's `sandboxes` row; an error when it has none.
async fn stored_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_sandbox_store::SandboxRecord> {
    pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no row").into())
}

/// The sandbox's stored Direct route identity, or `None` when it has none.
async fn route_identity(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Option<pplx_space_direct_store::route_identities::RouteIdentityRow>> {
    Ok(pplx_space_direct_store::route_identities::get(pool, sandbox_id).await?)
}

/// The sandbox's stored Direct route identity; an error when it has none.
async fn stored_route_identity(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<pplx_space_direct_store::route_identities::RouteIdentityRow> {
    route_identity(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no route identity").into())
}

/// The sandbox's stored Direct route provenance as `(last_route_generation,
/// last_execution_generation)`; an error when it has none.
async fn stored_route_provenance(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<(i64, i64)> {
    pplx_space_direct_store::test_support::provenance(pool, sandbox_id)
        .await?
        .ok_or_else(|| format!("sandbox {sandbox_id} has no route provenance").into())
}

/// Store a Direct route identity (substrate `space`, no pod UID) on `node_id`
/// for a sandbox that has none, through the guarded write owned restores and
/// pooled claims use. Unlike them it writes no route provenance:
/// `direct_receipt_clear_backfills_missing_provenance_before_delete` needs
/// none.
async fn seed_route_identity(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    route_generation: u64,
    execution_generation: i64,
    activation_attempt_id: Uuid,
) -> TestResult {
    if route_identity(pool, sandbox_id).await?.is_some() {
        return Err(format!("{sandbox_id} already has a route identity").into());
    }
    let identity = pplx_space_sandbox_model::SandboxRouteIdentity::try_new(
        sandbox_id,
        RouteGeneration::new(route_generation)?,
        node_id,
        SubstrateKind::Space,
        ExecutionGeneration::new(execution_generation)?,
        pplx_space_sandbox_model::SandboxActivationAttemptId::from_uuid(activation_attempt_id),
        None,
    )?;
    if !pplx_space_direct_store::route_identities::store_unless_newer(
        &mut *pool.acquire().await?,
        &identity,
    )
    .await?
    {
        return Err(format!("route identity of {sandbox_id} was not stored").into());
    }
    Ok(())
}

/// Record `artifact_id` as the sandbox's current local artifact, published
/// by a suspend.
async fn set_current_local_artifact(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact_id: Uuid,
    kind: ArtifactKind,
) -> TestResult {
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *pool.acquire().await?,
        sandbox_id,
        Some((LocalArtifactId::from_uuid(artifact_id), kind)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    Ok(())
}

/// Replace the sandbox's desired auto-lifecycle policy and reset its published
/// observation (`auto_lifecycle_state_json` to `{}`, `next_auto_event_at` to
/// NULL); an error when it has no row.
async fn set_auto_lifecycle_policy(
    pool: &PgPool,
    sandbox_id: SandboxId,
    policy: &AutoLifecyclePolicy,
) -> TestResult {
    if !pplx_space_sandbox_store::set_auto_lifecycle_policy(pool, sandbox_id, policy).await? {
        return Err(format!("sandbox {sandbox_id} has no row").into());
    }
    Ok(())
}

/// The policy an ECW create with `auto_pause` stores: suspend after
/// `timeout_secs` without access, and wake on access when `wake_on_access`
/// (ECW's `auto_resume`). Built here rather than by ECW's mapping, so these
/// tests do not depend on the ECW module.
fn suspend_on_access_idle(timeout_secs: u64, wake_on_access: bool) -> AutoLifecyclePolicy {
    use pplx_space_auto_lifecycle::{
        AutoLifecycleConditionSet, AutoLifecycleConditionSetId, AutoLifecycleIdleAction,
        AutoLifecycleStage, AutoLifecycleWakePolicy, AutoLifecycleWakeSource,
    };
    AutoLifecyclePolicy {
        wake: AutoLifecycleWakePolicy {
            on: if wake_on_access {
                vec![AutoLifecycleWakeSource::Access]
            } else {
                Vec::new()
            },
        },
        condition_sets: std::collections::BTreeMap::from([(
            AutoLifecycleConditionSetId::AccessIdle,
            AutoLifecycleConditionSet::access_idle(),
        )]),
        stages: vec![AutoLifecycleStage {
            condition_set: AutoLifecycleConditionSetId::AccessIdle,
            at: timeout_secs,
            action: AutoLifecycleIdleAction::Suspend,
        }],
    }
}

/// Insert `sandbox_id` as a create does: an unplaced `creating` row of the
/// baseline user's `seed` build at `hash-seed`, with `vcpu` when given.
async fn insert_creating_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    managed_by: SubstrateKind,
    vcpu: Option<i32>,
) -> TestResult {
    pplx_space_sandbox_store::create::insert_unplaced(
        pool,
        &pplx_space_sandbox_store::create::SandboxCreate {
            id: sandbox_id,
            name: None,
            user_id: UserId::from_uuid(pplx_space_db_test_fixtures::SEED_USER_ID),
            org_id: baseline_org_id(),
            managed_by: managed_by.as_str(),
            template: "seed",
            content_hash: "hash-seed",
            vcpu,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: Default::default(),
            env: &std::collections::BTreeMap::new(),
            metadata: &std::collections::BTreeMap::new(),
            auto_lifecycle: &AutoLifecyclePolicy::default(),
            network_policy_override_json: None,
            egress_profiles: &[],
            activating_client_id: None,
        },
        false,
        None,
        0,
    )
    .await?;
    Ok(())
}

/// [`insert_creating_sandbox`] completed on `node_id`: the create records
/// its placement, then finalizes the row `started` and `on_node`.
async fn insert_started_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    managed_by: SubstrateKind,
    vcpu: Option<i32>,
) -> TestResult {
    insert_creating_sandbox(pool, sandbox_id, managed_by, vcpu).await?;
    pplx_space_sandbox_store::create::record_created_placement(pool, sandbox_id, node_id).await?;
    if !pplx_space_sandbox_store::create::finalize_created(
        pool,
        sandbox_id,
        "started",
        "on_node",
        Some(node_id),
        true,
        None,
    )
    .await?
    {
        return Err(format!("create of {sandbox_id} was not finalized").into());
    }
    Ok(())
}

/// Project a node's report that `sandbox_id` is suspended, as the publish
/// path does: the row becomes `suspended` and unplaced, its target node
/// backfilled from its active node, its artifact marker kept.
async fn finalize_suspended(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let finalized = pplx_space_sandbox_store::ingest::finalize_suspended(
        &mut *pool.acquire().await?,
        &[
            pplx_space_sandbox_store::ingest::SuspendedFinalizationCandidate {
                sandbox_id,
                clear_marker: false,
                published_artifact: None,
                published_execution_identity: None,
            },
        ],
    )
    .await?;
    if finalized.len() != 1 {
        return Err(format!("suspend of {sandbox_id} was not finalized").into());
    }
    Ok(())
}

/// A suspended Direct row of the `seed` build: started on `source_node_id`
/// and suspended there, so it targets that node. With no source, the suspend
/// projection is applied straight to the unplaced `creating` row, which the
/// publish path never selects; the row ends as a drain's release of a durable
/// suspended sandbox leaves one: unplaced, targeting no node.
async fn insert_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    source_node_id: Option<NodeId>,
) -> TestResult {
    insert_suspended_sandbox(pool, sandbox_id, source_node_id, SubstrateKind::Space).await
}

/// [`insert_sandbox`] for a row `managed_by` manages.
async fn insert_suspended_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    source_node_id: Option<NodeId>,
    managed_by: SubstrateKind,
) -> TestResult {
    match source_node_id {
        Some(node_id) => {
            insert_started_sandbox(pool, sandbox_id, node_id, managed_by, None).await?;
        }
        None => insert_creating_sandbox(pool, sandbox_id, managed_by, None).await?,
    }
    finalize_suspended(pool, sandbox_id).await
}

/// [`insert_sandbox`] whose node published the sandbox `suspended` before
/// the suspend was projected, so the node's observed row names it as the
/// source. `node_id` must be registered.
async fn insert_observed_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    insert_observed_suspended_sandbox(pool, sandbox_id, node_id, SubstrateKind::Space).await
}

/// [`insert_observed_sandbox`] for a row `managed_by` manages.
async fn insert_observed_suspended_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    managed_by: SubstrateKind,
) -> TestResult {
    insert_started_sandbox(pool, sandbox_id, node_id, managed_by, None).await?;
    publish_observed_suspended(pool, sandbox_id, node_id).await?;
    finalize_suspended(pool, sandbox_id).await
}

/// A Direct row of the `seed` build started on `node_id`, then stopped there
/// as the node's publication reported.
async fn insert_stopped_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    insert_started_sandbox(pool, sandbox_id, node_id, SubstrateKind::Space, None).await?;
    let stopped = pplx_space_sandbox_store::ingest::converge_published_stopped(
        pool,
        node_id,
        serde_json::json!([{ "sandbox_id": sandbox_id, "published_lifecycle": "stopped" }]),
    )
    .await?;
    if stopped != [sandbox_id] {
        return Err(format!("{sandbox_id} was not stopped").into());
    }
    Ok(())
}

/// Claim a Direct restore lease of `lease_seconds` on the suspended row with
/// `token`, as a restore does; an error when the row refused it.
async fn claim_restore_lease(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lease_seconds: i64,
    token: Uuid,
) -> TestResult {
    if pplx_space_sandbox_store::direct::claim_restore_lease(pool, sandbox_id, lease_seconds, token)
        .await?
        .is_none()
    {
        return Err(format!("restore lease of {sandbox_id} was not claimed").into());
    }
    Ok(())
}

/// Age the restore lease `token` holds past its expiry: the renewal verb's
/// statement with a lease one second in the past. An error when the row no
/// longer holds the token.
async fn expire_restore_lease(pool: &PgPool, sandbox_id: SandboxId, token: Uuid) -> TestResult {
    if !pplx_space_sandbox_store::direct::renew_restore_lease(pool, sandbox_id, token, -1).await? {
        return Err(format!("{sandbox_id} no longer holds restore lease {token}").into());
    }
    Ok(())
}

/// Place the row on `node_id` as the owner of restore lease `token` does once
/// it persisted that node's receipt, under the owner's row lock.
async fn place_owned_restore_receipt(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    token: Uuid,
) -> TestResult {
    let mut tx = pool.begin().await?;
    if !pplx_space_sandbox_store::direct::lock_restore_lease_owner(&mut *tx, sandbox_id, token)
        .await?
        || !pplx_space_sandbox_store::direct::place_owned_restore_receipt(
            &mut *tx, sandbox_id, node_id, token,
        )
        .await?
    {
        return Err(format!("restore receipt of {sandbox_id} was not placed").into());
    }
    tx.commit().await?;
    Ok(())
}

/// Leave the suspended row placed on `node_id`: a restore claims it, places
/// it on the node its receipt names, and releases the lease without
/// completing, which returns the row to `suspended` and keeps the placement.
async fn place_released_restore(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let token = Uuid::now_v7();
    claim_restore_lease(pool, sandbox_id, 60, token).await?;
    place_owned_restore_receipt(pool, sandbox_id, node_id, token).await?;
    if !pplx_space_sandbox_store::direct::release_restore_lease(pool, sandbox_id, token, false)
        .await?
    {
        return Err(format!("restore lease of {sandbox_id} was not released").into());
    }
    Ok(())
}

async fn insert_ready_worker(
    pool: &PgPool,
    node_id: NodeId,
    endpoint: &str,
    state_format_version: &str,
) -> TestResult {
    insert_ready_node(
        pool,
        node_id,
        endpoint,
        "fc",
        "1.15.1",
        "firecracker-snapshot",
        state_format_version,
    )
    .await
}

async fn insert_ready_worker_for_runtime(
    pool: &PgPool,
    node_id: NodeId,
    endpoint: &str,
    runtime: &str,
    version: &str,
    state_format: &str,
    state_format_version: &str,
) -> TestResult {
    insert_ready_node(
        pool,
        node_id,
        endpoint,
        runtime,
        version,
        state_format,
        state_format_version,
    )
    .await
}

async fn insert_ready_node(
    pool: &PgPool,
    node_id: NodeId,
    endpoint: &str,
    runtime: &str,
    version: &str,
    state_format: &str,
    state_format_version: &str,
) -> TestResult {
    register_direct_node(pool, node_id, endpoint, NodeRole::Worker).await?;
    report_ready_node(
        pool,
        node_id,
        runtime,
        version,
        state_format,
        state_format_version,
    )
    .await
}

/// A Kubernetes worker with [`insert_ready_worker`]'s status and Firecracker
/// runtime facts.
async fn insert_ready_kubernetes_worker(
    pool: &PgPool,
    node_id: NodeId,
    state_format_version: &str,
) -> TestResult {
    register_kubernetes_node(pool, node_id, NodeRole::Worker).await?;
    report_ready_node(
        pool,
        node_id,
        "fc",
        "1.15.1",
        "firecracker-snapshot",
        state_format_version,
    )
    .await
}

/// The registered `node_id` publishes a ready, healthy status and reports
/// `runtime` at `version` with `state_format` at `state_format_version`.
async fn report_ready_node(
    pool: &PgPool,
    node_id: NodeId,
    runtime: &str,
    version: &str,
    state_format: &str,
    state_format_version: &str,
) -> TestResult {
    pplx_space_node_status_store::upsert_from_publish(
        pool,
        &pplx_space_node_status_store::NodeStatusPublication {
            node_id,
            reported_window_secs: Some(Duration::from_secs(60 * 60).as_secs_f64()),
            scheduling_status: Some("ready"),
            scheduling_reason: None,
            network_slots_ready: None,
            network_pool_min_ready: None,
            network_slots_degraded: None,
            network_slots_quarantined: None,
            network_slots_total: None,
            network_slots_leased: None,
            network_pool_max_slots: None,
            // A node-ctl status is what makes the snapshot healthy.
            node_ctl: Some(&serde_json::json!({})),
            stamps_sandbox_inventory_pruned_at: false,
            local_backup_inventory_reported_at:
                pplx_space_node_status_store::LocalBackupReportedAt::Preserve,
            execution_inventory_status: None,
            execution_policy: None,
            default_window_secs: Duration::from_secs(60 * 60).as_secs_f64(),
            environment_refs: pplx_space_node_status_store::EnvironmentRefsWrite::Clear,
        },
    )
    .await?;
    insert_runtime_inventory(
        pool,
        node_id,
        runtime,
        version,
        state_format,
        state_format_version,
    )
    .await
}

/// A registered Direct worker that reported its Firecracker runtime but never
/// published a status snapshot.
async fn insert_unreported_worker(
    pool: &PgPool,
    node_id: NodeId,
    endpoint: &str,
    state_format_version: &str,
) -> TestResult {
    register_direct_node(pool, node_id, endpoint, NodeRole::Worker).await?;
    insert_runtime_inventory(
        pool,
        node_id,
        "fc",
        "1.15.1",
        "firecracker-snapshot",
        state_format_version,
    )
    .await
}

/// `node_id`'s execution inventory: `runtime` at `version` with a Linux
/// aarch64 guest and `state_format` at `state_format_version`.
async fn insert_runtime_inventory(
    pool: &PgPool,
    node_id: NodeId,
    runtime: &str,
    version: &str,
    state_format: &str,
    state_format_version: &str,
) -> TestResult {
    let installations = [RuntimeInstallation {
        runtime: runtime.to_owned(),
        runtime_version: version.to_owned(),
        guests: vec![RuntimeGuest {
            guest_os: "linux".to_owned(),
            guest_arch: "aarch64".to_owned(),
        }],
        state_formats: vec![RuntimeStateFormat {
            state_format_name: state_format.to_owned(),
            state_format_version: state_format_version.to_owned(),
            can_create: true,
            can_load: true,
        }],
    }];
    let mut tx = pool.begin().await?;
    execution_inventory::insert_runtime_installations(&mut *tx, node_id, &installations).await?;
    execution_inventory::insert_runtime_guests(&mut *tx, node_id, &installations).await?;
    execution_inventory::upsert_runtime_state_formats(&mut *tx, node_id, &installations).await?;
    tx.commit().await?;
    Ok(())
}

/// Register `node_id` through the Direct coordinator's `create_node`, as the
/// Direct node registry does: its `nodes` and `node_direct` rows, managed by
/// Direct, in state `registered` with no heartbeat.
async fn register_direct_node(
    pool: &PgPool,
    node_id: NodeId,
    endpoint: &str,
    role: NodeRole,
) -> TestResult {
    pplx_space_direct_coordinator::create_node(
        &Db::from(pool.clone()),
        &pplx_space_direct_coordinator::DirectNodeRegistration {
            node_id,
            name: None,
            address: Some("127.0.0.1"),
            node_api_endpoint: endpoint,
            role,
            managed_by: SubstrateKind::Space,
            state: None,
            metadata: &serde_json::json!({}),
            stamp_heartbeat: false,
        },
    )
    .await?;
    Ok(())
}

/// Register `node_id` as the Kubernetes node sync does
/// (`register_k8s_node`): its `nodes` row, managed by Kubernetes and in state
/// `registered`, and its `node_k8s` row. It has no `node_direct` row.
async fn register_kubernetes_node(pool: &PgPool, node_id: NodeId, role: NodeRole) -> TestResult {
    let name = format!("node-{}", node_id.as_uuid().simple());
    let uid = Uuid::now_v7().to_string();
    let mut tx = pool.begin().await?;
    pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &uid,
            role,
            address: Some("127.0.0.1"),
            state: "registered",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

async fn insert_template_inventory(
    pool: &PgPool,
    node_id: NodeId,
    template: &str,
    content_hash: &str,
    state_format_version: &str,
) -> TestResult {
    publish_template_inventory(
        pool,
        node_id,
        template,
        content_hash,
        state_format_version,
        0,
        None,
    )
    .await
}

/// [`insert_template_inventory`] with `pool_current` warm pool members and,
/// when given, the build bound to `environment`; a build the node already
/// has is published again with them.
async fn publish_template_inventory(
    pool: &PgPool,
    node_id: NodeId,
    template: &str,
    content_hash: &str,
    state_format_version: &str,
    pool_current: i32,
    environment: Option<&str>,
) -> TestResult {
    publish_template_builds(
        pool,
        node_id,
        content_hash,
        "fc",
        state_format_version,
        pool_current,
        &[(template, environment)],
    )
    .await
}

/// `node_id` publishes `builds` in one publication, each a template at
/// `content_hash` of `runtime` bound to the environment given with it, as
/// [`publish_template_inventory`] describes one. An error unless the
/// publication accepted every build.
async fn publish_template_builds(
    pool: &PgPool,
    node_id: NodeId,
    content_hash: &str,
    runtime: &str,
    state_format_version: &str,
    pool_current: i32,
    builds: &[(&str, Option<&str>)],
) -> TestResult {
    for (template, _) in builds {
        insert_template_if_absent(pool, template).await?;
    }
    let rows: Vec<_> = builds
        .iter()
        .map(|(template, environment)| {
            serde_json::json!({
                "template_name": template,
                "content_hash": content_hash,
                "runtime": runtime,
                "arch": "aarch64",
                "has_base_snapshot": true,
                "vcpu": 1,
                "memory_mib": 512,
                "guest_os": "linux",
                "state_format_name": "firecracker-snapshot",
                "state_format_version": state_format_version,
                "pool_current": pool_current,
                "execution_metadata": environment
                    .map(|environment| serde_json::json!({ "environment": environment })),
            })
        })
        .collect();
    let accepted = pplx_space_node_template_inventory_store::upsert_published_templates(
        pool,
        node_id,
        &serde_json::Value::Array(rows),
    )
    .await?;
    if accepted.len() != builds.len() {
        return Err(format!("inventory of {builds:?} on {node_id} was not accepted").into());
    }
    Ok(())
}

/// Insert a generic `template` owned by the baseline organization, unless a
/// template of that name exists.
async fn insert_template_if_absent(pool: &PgPool, template: &str) -> TestResult {
    pplx_space_template_store::templates::insert_if_absent(
        pool,
        pplx_space_template_store::templates::NewTemplate {
            id: TemplateId::new(),
            name: template,
            description: None,
            org_id: Some(baseline_org_id()),
            visibility: TemplateVisibility::Generic,
            network_policy: &NetworkPolicyV1::deny_all(),
            desired_state: TemplateDesiredState::Present,
        },
    )
    .await?;
    Ok(())
}

/// Register a release of `template`'s Firecracker build at `hash`, recording
/// `environment` as its binding when given, as template registration does;
/// returns its id. An error when it conflicts with one already registered,
/// or when `template` has no template row.
async fn register_release(
    pool: &PgPool,
    template: &str,
    hash: &str,
    environment: Option<&str>,
) -> TestResult<Uuid> {
    let execution_metadata =
        environment.map(|environment| serde_json::json!({ "environment": environment }));
    let mut tx = pool.begin().await?;
    let release = pplx_space_template_release_store::registration::insert_release(
        &mut *tx,
        template,
        "fc",
        hash,
        None,
        execution_metadata.as_ref(),
    )
    .await?
    .ok_or_else(|| format!("release of {template} at {hash} was not registered"))?;
    tx.commit().await?;
    Ok(release.id)
}

/// The organization the baseline migration seeds.
fn baseline_org_id() -> OrgId {
    OrgId::from_uuid(Uuid::from_u128(1))
}

async fn insert_installed_component(
    pool: &PgPool,
    node_id: NodeId,
    kind: &str,
    role_key: &str,
    digest: Option<&str>,
    version: Option<&str>,
    format: Option<&str>,
) -> TestResult {
    let mut tx = pool.begin().await?;
    execution_inventory::upsert_artifact_components(
        &mut *tx,
        node_id,
        &[ArtifactComponent {
            kind: kind.to_owned(),
            role_key: role_key.to_owned(),
            version_key: version.unwrap_or_default().to_owned(),
            digest_key: digest.unwrap_or_default().to_owned(),
            format_key: format.unwrap_or_default().to_owned(),
            version: version.map(str::to_owned),
            digest: digest.map(str::to_owned),
            format: format.map(str::to_owned),
            default_for_new: true,
            legacy_default: true,
        }],
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Publish, as `node_id`, that it holds `sandbox_id` suspended. Only the
/// columns the picker still reads from the observed row (existence and
/// placement) matter; the compatibility facts live on `snapshots`. An error
/// unless the publication inserted the node's observed row: its route fence
/// refused it (the row has to be on `node_id`, or its route identity has to
/// name it), or the node already had one.
async fn publish_observed_suspended(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
) -> TestResult {
    let accepted =
        pplx_space_sandbox_teardown::direct::observed_publication::write_published_observed_states(
            pool,
            node_id,
            &[
                pplx_space_sandbox_teardown::direct::observed_publication::PublishedObservedState {
                    sandbox_id,
                    status: Some("suspended"),
                    state_changed_at: None,
                    template: Some("seed"),
                    runtime: None,
                    spaced_version: None,
                    runtime_version: None,
                    guest_os: None,
                    guest_arch: None,
                    state_format_name: None,
                    state_format_version: None,
                    execution_metadata: None,
                    pid: None,
                    namespace: None,
                    uptime: None,
                    sandbox_owner: None,
                    sandbox_user: None,
                    image_hash: None,
                    snapshots_enabled: true,
                    pool_template: None,
                    failure_reason: None,
                    observed_created_at: None,
                    network_tx_bytes: None,
                    network_rx_bytes: None,
                    disk_usage_bytes: None,
                    auto_lifecycle_authority: None,
                    execution_generation: None,
                    pod_uid: None,
                },
            ],
        )
        .await?;
    if !accepted
        .iter()
        .any(|row| row.sandbox_id == sandbox_id && row.inserted)
    {
        return Err(format!("{node_id}'s observation of {sandbox_id} was not recorded").into());
    }
    Ok(())
}

async fn insert_direct_route_provenance(
    pool: &PgPool,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult {
    pplx_space_direct_store::route_provenance::retain_generations(
        &mut *pool.acquire().await?,
        sandbox_id,
        RouteGeneration::new(u64::try_from(generation)?)?,
        ExecutionGeneration::new(generation)?,
    )
    .await?;
    Ok(())
}

/// One component of a snapshot's execution metadata, parsed from the shape
/// `ExecutionMetadata` serializes: an empty role and each `None` are omitted
/// keys (never JSON null), and the role is keyed `role`; the candidate query
/// derives the relational-era role_key from it.
fn snapshot_component(
    kind: &str,
    role: &str,
    digest: Option<&str>,
    version: Option<&str>,
    format: Option<&str>,
) -> TestResult<pplx_space_execution_spec::ArtifactComponentMetadata> {
    let mut component = serde_json::Map::new();
    component.insert("kind".to_string(), kind.into());
    if !role.is_empty() {
        component.insert("role".to_string(), role.into());
    }
    if let Some(digest) = digest {
        component.insert("digest".to_string(), digest.into());
    }
    if let Some(version) = version {
        component.insert("version".to_string(), version.into());
    }
    if let Some(format) = format {
        component.insert("format".to_string(), format.into());
    }
    Ok(serde_json::from_value(serde_json::Value::Object(
        component,
    ))?)
}

/// A full suspend snapshot of the `seed` build, as [`insert_full_snapshot`]
/// registers it.
struct FullSnapshot<'a> {
    state: SnapshotState,
    storage_uri: &'a str,
    /// The state-format version of the captured execution: Firecracker
    /// 1.15.1, Linux aarch64, `firecracker-snapshot`. `None` for a capture
    /// that recorded no execution facts.
    state_format_version: Option<&'a str>,
    components: Vec<pplx_space_execution_spec::ArtifactComponentMetadata>,
    /// The environment the execution was bound to.
    environment: Option<&'a str>,
    artifact: Option<(LocalArtifactId, ArtifactKind)>,
}

impl<'a> FullSnapshot<'a> {
    fn new(state: SnapshotState, state_format_version: &'a str, storage_uri: &'a str) -> Self {
        Self {
            state,
            storage_uri,
            state_format_version: Some(state_format_version),
            components: Vec::new(),
            environment: None,
            artifact: None,
        }
    }

    fn ready(state_format_version: &'a str, storage_uri: &'a str) -> Self {
        Self::new(SnapshotState::Ready, state_format_version, storage_uri)
    }

    fn with_component(
        mut self,
        component: TestResult<pplx_space_execution_spec::ArtifactComponentMetadata>,
    ) -> TestResult<Self> {
        self.components.push(component?);
        Ok(self)
    }
}

/// Register `snapshot` of `sandbox_id`, uploaded from `source_node_id` and
/// owned by the baseline organization, as a suspend does: `creating` with its
/// storage location, then finalized `ready` or `failed`. A `deleting` one is
/// finalized `ready` and then claimed by `retention::claim` directly, without
/// the keep-N floor (`claim_safety`) production checks first: for the newest
/// full row that is a state retention does not produce.
async fn insert_full_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    source_node_id: NodeId,
    snapshot: FullSnapshot<'_>,
) -> TestResult<SnapshotId> {
    let snapshot_id = SnapshotId::new();
    let mut registration = NewSnapshot::new(
        snapshot_id,
        sandbox_id,
        SnapshotKind::Full,
        SnapshotState::Creating,
        baseline_org_id(),
        ExactStorageUri::parse(snapshot.storage_uri)?,
    )
    .with_source_node_id(Some(source_node_id))
    .with_template(
        Some(TemplateName::parse("seed")?),
        Some(pplx_space_snapshot_model::SnapshotContentHash::from_stored(
            "hash-seed",
        )),
    );
    if let Some(state_format_version) = snapshot.state_format_version {
        let mut execution = serde_json::json!({
            "runtime": { "kind": "fc", "version": "1.15.1" },
            "guest": { "os": "linux", "architecture": "aarch64" },
            "state_format": {
                "format": "firecracker-snapshot",
                "version": state_format_version,
            },
            "components": serde_json::to_value(&snapshot.components)?,
        });
        if let Some(environment) = snapshot.environment {
            execution["environment"] = environment.into();
        }
        registration = registration.with_execution_metadata(serde_json::from_value(execution)?);
    } else if !snapshot.components.is_empty() || snapshot.environment.is_some() {
        return Err("a snapshot without execution facts holds no components".into());
    }
    if let Some((artifact_id, kind)) = snapshot.artifact {
        registration =
            registration.with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
                Some(artifact_id),
                kind,
                ArtifactOrigin::Suspend,
                None,
            )?);
    }
    let mut tx = pool.begin().await?;
    pplx_space_snapshot_store::insert(&mut *tx, &registration).await?;
    tx.commit().await?;
    let finalized_state = match snapshot.state {
        SnapshotState::Deleting => SnapshotState::Ready,
        state => state,
    };
    if pplx_space_snapshot_store::upload::finalize_attempt(
        pool,
        snapshot_id,
        finalized_state,
        None,
        None,
    )
    .await?
    .is_none()
    {
        return Err(format!("snapshot {snapshot_id} was not finalized").into());
    }
    if snapshot.state == SnapshotState::Deleting {
        let mut tx = pool.begin().await?;
        if !pplx_space_snapshot_store::retention::claim(&mut *tx, snapshot_id).await? {
            return Err(format!("snapshot {snapshot_id} was not claimed").into());
        }
        tx.commit().await?;
    }
    Ok(snapshot_id)
}

fn creating_record(sandbox_id: SandboxId) -> SandboxRecord {
    SandboxRecord::new_creating(
        sandbox_id.to_string(),
        "seed".to_string(),
        "fc".to_string(),
        "root".to_string(),
        Some("hash-seed".to_string()),
        false,
    )
}

async fn start_sim_worker(node_id: NodeId) -> TestResult<(SimWorkerHarness, SimState)> {
    // Callers enter the simulator test environment before constructing clients,
    // whose bearer interceptor requires credentials even for an in-process worker.
    let harness = SimWorkerHarness::builder(node_id.to_string())
        .with_internal_api()
        .start()
        .await?;
    let state = harness.state().clone();
    Ok((harness, state))
}

#[tokio::test(flavor = "current_thread")]
async fn create_base_snapshot_candidates_prefilter_on_state_format_major() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let template = "seed";
    let content_hash = "hash-seed";
    let compatible_node_id = NodeId::new();
    let other_generation_node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, compatible_node_id, "127.0.0.1:1", "10.1.0").await?;
    insert_ready_worker(
        &fixture.pool,
        other_generation_node_id,
        "127.0.0.1:2",
        "9.0.0",
    )
    .await?;
    insert_template_inventory(
        &fixture.pool,
        compatible_node_id,
        template,
        content_hash,
        "10.0.0",
    )
    .await?;
    insert_template_inventory(
        &fixture.pool,
        other_generation_node_id,
        template,
        content_hash,
        "10.0.0",
    )
    .await?;

    let candidates = fixture
        .substrate
        .cached_worker_create_candidates(
            template,
            Some(content_hash),
            "fc",
            CreateBootMode::BaseSnapshot,
        )
        .await?;

    let candidate_nodes = candidates
        .iter()
        .map(|candidate| candidate.id)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(candidate_nodes.len(), 1);
    assert!(candidate_nodes.contains(&compatible_node_id));
    assert!(!candidate_nodes.contains(&other_generation_node_id));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_select_source_node_first_without_storage_uri() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_node_id, "127.0.0.1:1", "9.0.0").await?;
    insert_installed_component(
        &fixture.pool,
        source_node_id,
        "rootfs",
        "system",
        Some(ROOTFS_DIGEST),
        None,
        None,
    )
    .await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    // Upload-failed snapshot: never a remote candidate (not 'ready'), but
    // its execution facts still qualify the source node, which restores
    // from its local artifact.
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::new(
            SnapshotState::Failed,
            "9.0.0",
            "s3://bucket/snapshots/sandbox/failed?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            Some(ROOTFS_DIGEST),
            None,
            None,
        ))?,
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    let first = candidates.first().expect("source candidate selected");
    assert_eq!(first.kind, DirectRestoreCandidateKind::SourceNode);
    assert_eq!(first.node.id, source_node_id);
    assert_eq!(first.storage_uri, None);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn fresh_restore_claim_preserves_suspended_source_semantics() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    for (case, (source_shape, artifact_kind)) in [("markerless", None), ("disk", Some("disk"))]
        .into_iter()
        .enumerate()
    {
        let sandbox_id = SandboxId::new();
        let source_node_id = NodeId::new();
        let alternate_node_id = NodeId::new();
        insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
        let source_endpoint = format!("127.0.0.1:{}", case * 2 + 1);
        let alternate_endpoint = format!("127.0.0.1:{}", case * 2 + 2);
        insert_ready_worker(&fixture.pool, source_node_id, &source_endpoint, "8.0.0").await?;
        insert_ready_worker(
            &fixture.pool,
            alternate_node_id,
            &alternate_endpoint,
            "9.0.0",
        )
        .await?;
        let storage_uri = format!("s3://bucket/snapshots/sandbox/{source_shape}?region=us-east-1");
        let artifact = match artifact_kind {
            Some(kind) => Some((LocalArtifactId::new(), kind.parse::<ArtifactKind>()?)),
            None => None,
        };
        insert_full_snapshot(
            &fixture.pool,
            sandbox_id,
            source_node_id,
            FullSnapshot {
                artifact,
                ..FullSnapshot::ready("9.0.0", &storage_uri)
            },
        )
        .await?;
        if let Some((artifact_id, kind)) = artifact {
            set_current_local_artifact(&fixture.pool, sandbox_id, artifact_id.as_uuid(), kind)
                .await?;
        }

        let lease = fixture
            .substrate
            .claim_direct_restore_lease(sandbox_id)
            .await?;
        assert!(
            !lease.restore_retry,
            "{source_shape} source is a fresh restore"
        );

        let (candidates, _) = fixture
            .substrate
            .direct_restore_candidates_or_unavailable(sandbox_id, lease)
            .await?;

        let candidate = candidates
            .iter()
            .find(|candidate| candidate.node.id == alternate_node_id)
            .unwrap_or_else(|| panic!("{source_shape} source was lost"));
        assert_eq!(candidate.kind, DirectRestoreCandidateKind::RemoteSnapshot);
        assert_eq!(candidate.storage_uri.as_deref(), Some(storage_uri.as_str()));
    }
    Ok(())
}

/// The newer failed upload a retry's selector sees besides the pre-restore
/// source snapshot, which is `ready` on remote storage and holds the source's
/// local artifact.
#[derive(Debug, Clone, Copy)]
enum NewerFailure {
    /// A suspend after the restore claim, whose upload failed in another
    /// state format: not authoritative for the retry.
    AfterClaim,
    /// A newer pre-claim upload of another local artifact that failed.
    OtherArtifactBeforeClaim,
    /// A newer pre-claim upload of the same local artifact that failed.
    RetryOfSameArtifact,
}

/// A sandbox suspended on `source_node_id` with `newer`, whose first restore
/// lease was claimed, expired and claimed again as a retry. Returns the
/// retry's lease and the restore boundary its first claim set.
async fn restoring_with_newer_attempt(
    fixture: &PostgresFixture,
    sandbox_id: SandboxId,
    source_node_id: NodeId,
    newer: NewerFailure,
) -> TestResult<(DirectRestoreLease, time::OffsetDateTime)> {
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    let artifact = (LocalArtifactId::new(), ArtifactKind::Full);
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot {
            artifact: Some(artifact),
            ..FullSnapshot::ready(
                "9.0.0",
                "s3://bucket/snapshots/sandbox/source?region=us-east-1",
            )
            .with_component(snapshot_component(
                "rootfs",
                "system",
                Some(ROOTFS_DIGEST),
                None,
                None,
            ))?
        },
    )
    .await?;
    let newer_uri = "s3://bucket/snapshots/sandbox/newer?region=us-east-1";
    match newer {
        NewerFailure::AfterClaim => {}
        NewerFailure::OtherArtifactBeforeClaim => {
            insert_full_snapshot(
                &fixture.pool,
                sandbox_id,
                source_node_id,
                FullSnapshot {
                    artifact: Some((LocalArtifactId::new(), ArtifactKind::Full)),
                    ..FullSnapshot::new(SnapshotState::Failed, "9.0.0", newer_uri)
                },
            )
            .await?;
        }
        NewerFailure::RetryOfSameArtifact => {
            insert_full_snapshot(
                &fixture.pool,
                sandbox_id,
                source_node_id,
                FullSnapshot {
                    artifact: Some(artifact),
                    ..FullSnapshot::new(SnapshotState::Failed, "9.0.0", newer_uri)
                },
            )
            .await?;
        }
    }

    let first_lease = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    let original_restore_boundary = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .lifecycle_changed_at;
    if let NewerFailure::AfterClaim = newer {
        insert_full_snapshot(
            &fixture.pool,
            sandbox_id,
            source_node_id,
            FullSnapshot::new(SnapshotState::Failed, "10.0.0", newer_uri),
        )
        .await?;
    }
    expire_restore_lease(&fixture.pool, sandbox_id, first_lease.token).await?;
    let retry_lease = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    let retry_restore_boundary = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .lifecycle_changed_at;
    assert_eq!(retry_restore_boundary, original_restore_boundary);
    Ok((retry_lease, original_restore_boundary))
}

#[tokio::test(flavor = "current_thread")]
async fn restoring_direct_selector_ignores_non_authoritative_newer_attempts() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_node_id, "127.0.0.1:1", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    for node_id in [source_node_id, alternate_node_id] {
        insert_installed_component(
            &fixture.pool,
            node_id,
            "rootfs",
            "system",
            Some(ROOTFS_DIGEST),
            None,
            None,
        )
        .await?;
    }

    let sandbox_id = SandboxId::new();
    let (retry_lease, original_restore_boundary) = restoring_with_newer_attempt(
        &fixture,
        sandbox_id,
        source_node_id,
        NewerFailure::AfterClaim,
    )
    .await?;
    let candidates = fixture
        .substrate
        .direct_restore_retry_candidates(sandbox_id)
        .await?;
    let post_claim_source = candidates
        .iter()
        .find(|candidate| candidate.kind == DirectRestoreCandidateKind::RemoteSnapshot)
        .expect("pre-restore source candidate is present");
    assert_eq!(
        post_claim_source.storage_uri.as_deref(),
        Some("s3://bucket/snapshots/sandbox/source?region=us-east-1")
    );
    let source = candidates
        .iter()
        .find(|candidate| {
            candidate.node.id == source_node_id
                && candidate.kind == DirectRestoreCandidateKind::SourceNode
        })
        .expect("source node compatibility uses the pre-restore snapshot");
    assert_eq!(source.storage_uri, None);

    let newer_failure_sandbox_id = SandboxId::new();
    let (newer_failure_lease, _) = restoring_with_newer_attempt(
        &fixture,
        newer_failure_sandbox_id,
        source_node_id,
        NewerFailure::OtherArtifactBeforeClaim,
    )
    .await?;
    let candidates_with_newer_failure = fixture
        .substrate
        .direct_restore_retry_candidates(newer_failure_sandbox_id)
        .await?;
    assert!(
        candidates_with_newer_failure
            .iter()
            .all(|candidate| candidate.kind != DirectRestoreCandidateKind::RemoteSnapshot),
        "a newer failed upload of another artifact must block stale remote fallback"
    );
    assert!(
        candidates_with_newer_failure
            .iter()
            .any(|candidate| candidate.kind == DirectRestoreCandidateKind::SourceNode),
        "the newer upload's local source remains a valid fast path"
    );
    fixture
        .substrate
        .release_direct_restore_lease(newer_failure_sandbox_id, newer_failure_lease)
        .await?;

    let failed_retry_sandbox_id = SandboxId::new();
    let (failed_retry_lease, _) = restoring_with_newer_attempt(
        &fixture,
        failed_retry_sandbox_id,
        source_node_id,
        NewerFailure::RetryOfSameArtifact,
    )
    .await?;
    let candidates_with_failed_retry = fixture
        .substrate
        .direct_restore_retry_candidates(failed_retry_sandbox_id)
        .await?;
    let retry_source = candidates_with_failed_retry
        .iter()
        .find(|candidate| candidate.kind == DirectRestoreCandidateKind::RemoteSnapshot)
        .expect("ready copy remains usable after a failed retry of the same artifact");
    assert_eq!(
        retry_source.storage_uri.as_deref(),
        Some("s3://bucket/snapshots/sandbox/source?region=us-east-1")
    );
    fixture
        .substrate
        .release_direct_restore_lease(failed_retry_sandbox_id, failed_retry_lease)
        .await?;

    fixture
        .substrate
        .release_direct_restore_lease(sandbox_id, retry_lease)
        .await?;
    let released = stored_sandbox(&fixture.pool, sandbox_id).await?;
    assert_eq!(released.lifecycle, "restoring");
    assert_eq!(released.lifecycle_changed_at, original_restore_boundary);
    assert_eq!(released.restore_lease_token, Some(retry_lease.token));
    assert!(
        released
            .restore_lease_expires_at
            .is_some_and(|expiry| expiry > time::OffsetDateTime::now_utc()),
        "a failed retry release preserves its quiet window"
    );

    let error = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await
        .expect_err("the retry quiet window blocks an immediate claim");
    assert!(matches!(
        error,
        SubstrateError::RestoreInFlight {
            lease_remaining: Some(_),
            ..
        }
    ));
    expire_restore_lease(&fixture.pool, sandbox_id, retry_lease.token).await?;
    let next_claim = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    assert!(next_claim.restore_retry);
    fixture
        .substrate
        .release_direct_restore_lease(sandbox_id, next_claim)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restoring_direct_selector_rejects_stale_ready_source() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_node_id, "127.0.0.1:1", "8.0.0").await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/stale?region=us-east-1",
        ),
    )
    .await?;
    // Registered after the ready one and before the claim.
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::new(
            SnapshotState::Failed,
            "9.0.0",
            "s3://bucket/snapshots/sandbox/failed?region=us-east-1",
        ),
    )
    .await?;

    let lease = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;
    fixture
        .substrate
        .release_direct_restore_lease(sandbox_id, lease)
        .await?;

    assert!(
        candidates.is_empty(),
        "a newer pre-claim failed snapshot must not expose an older ready source"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_source_candidate_prefilters_on_state_format_major() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_node_id, "127.0.0.1:1", "10.1.0").await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "10.0.0",
            "s3://bucket/snapshots/sandbox/source?region=us-east-1",
        ),
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].kind, DirectRestoreCandidateKind::SourceNode);
    assert_eq!(candidates[0].node.id, source_node_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_source_candidate_requires_snapshot_execution_facts() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_node_id, "127.0.0.1:1", "9.0.0").await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    // A capture that recorded no runtime, guest or state-format facts.
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot {
            state_format_version: None,
            ..FullSnapshot::ready(
                "9.0.0",
                "s3://bucket/snapshots/sandbox/legacy?region=us-east-1",
            )
        },
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert!(
        candidates.is_empty(),
        "a snapshot without execution facts qualifies no candidate"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_ignore_snapshot_boot_kernel_mismatch() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/kernel-mismatch?region=us-east-1",
        )
        .with_component(snapshot_component(
            "kernel",
            "boot",
            Some(OLD_KERNEL_DIGEST),
            None,
            None,
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        alternate_node_id,
        "kernel",
        "boot",
        Some(NEW_KERNEL_DIGEST),
        None,
        None,
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].node.id, alternate_node_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_reject_non_kernel_component_mismatch() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/rootfs-mismatch?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            Some(OLD_ROOTFS_DIGEST),
            None,
            None,
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        alternate_node_id,
        "rootfs",
        "system",
        Some(NEW_ROOTFS_DIGEST),
        None,
        None,
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert!(candidates.is_empty());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_match_components_by_version_and_format_without_digest() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let matching_node_id = NodeId::new();
    let mismatched_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    insert_ready_worker(&fixture.pool, matching_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_ready_worker(&fixture.pool, mismatched_node_id, "127.0.0.1:3", "9.0.0").await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/version-format?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            None,
            Some("2.1.0"),
            Some("erofs"),
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        matching_node_id,
        "rootfs",
        "system",
        Some(UNREQUESTED_DIGEST),
        Some("2.1.0"),
        Some("erofs"),
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        mismatched_node_id,
        "rootfs",
        "system",
        None,
        Some("2.0.0"),
        Some("erofs"),
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].node.id, matching_node_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_treat_empty_component_list_as_compatible() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    // Its execution metadata lists no components.
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/empty-components?region=us-east-1",
        ),
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].node.id, alternate_node_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_match_roleless_component_against_blank_role_key() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/roleless?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "",
            Some(ROLELESS_ROOTFS_DIGEST),
            None,
            None,
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        alternate_node_id,
        "rootfs",
        "",
        Some(ROLELESS_ROOTFS_DIGEST),
        None,
        None,
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].node.id, alternate_node_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_exclude_node_missing_requested_version() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/version-null-installed?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            None,
            Some("2.1.0"),
            None,
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        alternate_node_id,
        "rootfs",
        "system",
        None,
        None,
        None,
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert!(
        candidates.is_empty(),
        "an installed component with no version cannot satisfy a versioned request"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_digest_match_wins_over_version_mismatch() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/digest-wins?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            Some(MATCHING_DIGEST),
            Some("2.1.0"),
            None,
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        alternate_node_id,
        "rootfs",
        "system",
        Some(MATCHING_DIGEST),
        Some("9.9.9"),
        None,
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    assert_eq!(
        candidates.len(),
        1,
        "a digest match satisfies the component regardless of version"
    );
    assert_eq!(candidates[0].node.id, alternate_node_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_candidates_prefilter_on_state_format_major() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let exact_state_node_id = NodeId::new();
    let newer_state_node_id = NodeId::new();
    let other_generation_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    insert_ready_worker(&fixture.pool, exact_state_node_id, "127.0.0.1:1", "9.1.0").await?;
    insert_ready_worker(&fixture.pool, newer_state_node_id, "127.0.0.1:2", "9.2.0").await?;
    insert_ready_worker(
        &fixture.pool,
        other_generation_node_id,
        "127.0.0.1:3",
        "10.2.0",
    )
    .await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.1.0",
            "s3://bucket/snapshots/sandbox/semver?region=us-east-1",
        ),
    )
    .await?;

    let candidates = fixture
        .substrate
        .direct_restore_candidates(sandbox_id)
        .await?;

    let candidate_nodes = candidates
        .iter()
        .map(|candidate| candidate.node.id)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(candidate_nodes.len(), 2);
    assert!(candidate_nodes.contains(&exact_state_node_id));
    assert!(candidate_nodes.contains(&newer_state_node_id));
    assert!(!candidate_nodes.contains(&other_generation_node_id));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_preflight_reports_unexpired_owner_before_candidate_availability() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let lease_token = Uuid::now_v7();
    insert_sandbox(&fixture.pool, sandbox_id, None).await?;
    // Another restore owns the row under an hour-long lease.
    claim_restore_lease(&fixture.pool, sandbox_id, 60 * 60, lease_token).await?;

    let error = match fixture
        .substrate
        .restore_execution_with_candidates(
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            &RecoveryCharge::exempt_for_tests(),
        )
        .await
    {
        Ok(_) => panic!("an unexpired owner must win over candidate availability"),
        Err(error) => error,
    };

    let SubstrateError::RestoreInFlight {
        lease_remaining: Some(lease_remaining),
        ..
    } = error
    else {
        panic!("expected the owner's lease-derived retry contract, got {error}");
    };
    assert!(lease_remaining > Duration::from_secs(55 * 60));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn restore_without_source_or_ready_storage_uri_does_not_claim_a_lease() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_node_id, "127.0.0.1:1", "8.0.0").await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    // The newest suspend's upload failed, so no ready copy has a storage URI.
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::new(
            SnapshotState::Failed,
            "9.0.0",
            "s3://bucket/snapshots/sandbox/failed?region=us-east-1",
        ),
    )
    .await?;
    let boundary_before = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .lifecycle_changed_at;

    let error = match fixture
        .substrate
        .restore_execution_with_candidates(
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            &RecoveryCharge::exempt_for_tests(),
        )
        .await
    {
        Ok(_) => panic!("restore without source compatibility or remote URI must be retryable"),
        Err(error) => error,
    };

    assert!(matches!(error, SubstrateError::Unavailable { .. }));
    assert!(
        error
            .to_string()
            .contains("no compatible direct restore candidates")
    );
    let after = stored_sandbox(&fixture.pool, sandbox_id).await?;
    assert_eq!(after.lifecycle, "suspended");
    assert_eq!(after.restore_lease_token, None);
    assert_eq!(after.lifecycle_changed_at, boundary_before);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn failed_restore_retry_preserves_the_restore_boundary() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    insert_ready_worker(&fixture.pool, source_node_id, "127.0.0.1:1", "8.0.0").await?;
    insert_ready_worker(&fixture.pool, alternate_node_id, "127.0.0.1:2", "9.0.0").await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/retry?region=us-east-1",
        ),
    )
    .await?;
    set_current_local_artifact(
        &fixture.pool,
        sandbox_id,
        Uuid::now_v7(),
        ArtifactKind::Disk,
    )
    .await?;

    let first_lease = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    let boundary_before = stored_sandbox(&fixture.pool, sandbox_id)
        .await?
        .lifecycle_changed_at;
    expire_restore_lease(&fixture.pool, sandbox_id, first_lease.token).await?;

    let error = match fixture
        .substrate
        .restore_execution_with_candidates(
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            &RecoveryCharge::exempt_for_tests(),
        )
        .await
    {
        Ok(_) => panic!("an incompatible retry source must remain retryable"),
        Err(error) => error,
    };

    assert!(matches!(error, SubstrateError::Unavailable { .. }));
    let after = stored_sandbox(&fixture.pool, sandbox_id).await?;
    assert_eq!(after.lifecycle, "restoring");
    assert_eq!(after.restore_lease_token, Some(first_lease.token));
    assert_eq!(after.lifecycle_changed_at, boundary_before);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_create_receipt_failure_deletes_node_local_sandbox() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let registered_node_id = NodeId::new();
    let (server, state) = start_sim_worker(registered_node_id).await?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(registered_node_id)).await?;
    insert_ready_worker(
        &fixture.pool,
        registered_node_id,
        server.endpoint(),
        "9.0.0",
    )
    .await?;
    sqlx::query("DROP TABLE sandbox_direct_route_identities")
        .execute(&fixture.pool)
        .await?;
    insert_template_inventory(
        &fixture.pool,
        registered_node_id,
        "seed",
        "hash-seed",
        "9.0.0",
    )
    .await?;

    let actor = pplx_space_substrate::ActorRef::new(
        UserId::new(),
        OrgId::new(),
        Email::parse("direct-create@example.com".to_string())?,
    );
    let template = TemplateName::parse("seed")?;
    let template_ref = pplx_space_substrate::TemplateRef {
        template: &template,
        content_hash: Some("hash-seed"),
        boot_mode: CreateBootMode::Cold,
        runtime: "fc",
    };
    let resources = pplx_space_substrate::SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let env = std::collections::BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let network_policy = NetworkPolicyV1::deny_all();

    let result = fixture
        .substrate
        .create_execution(CreateExecutionRequest {
            metric_identity:
                pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                    "create",
                ),
            sandbox_id,
            actor: &actor,
            template_ref: &template_ref,
            resources: &resources,
            memory_declared: false,
            env: &env,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override: None,
            network_policy_generation: 1,
            template_network_policy: &network_policy,
            template_network_policy_generation: 1,
            disk_io_limits: Default::default(),
            restore_from: None,
            wait_until_ready: true,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: None,
            client_id: None,
        })
        .await;

    assert!(
        result.is_err(),
        "route identity persistence failure must fail the create"
    );

    assert!(
        state.get(&sandbox_id.to_string()).await.is_err(),
        "receipt failure must not orphan the created sandbox on the worker"
    );
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_create_identity_preparation_failure_deletes_node_local_sandbox() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let (server, state) = start_sim_worker(node_id).await?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;
    insert_template_inventory(&fixture.pool, node_id, "seed", "hash-seed", "9.0.0").await?;
    sqlx::query("DROP TABLE sandbox_direct_route_provenance")
        .execute(&fixture.pool)
        .await?;

    let actor = pplx_space_substrate::ActorRef::new(
        UserId::new(),
        OrgId::new(),
        Email::parse("direct-create-preparation@example.com".to_string())?,
    );
    let template = TemplateName::parse("seed")?;
    let template_ref = pplx_space_substrate::TemplateRef {
        template: &template,
        content_hash: Some("hash-seed"),
        boot_mode: CreateBootMode::Cold,
        runtime: "fc",
    };
    let resources = pplx_space_substrate::SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let env = std::collections::BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let network_policy = NetworkPolicyV1::deny_all();

    let result = fixture
        .substrate
        .create_execution(CreateExecutionRequest {
            metric_identity:
                pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                    "create",
                ),
            sandbox_id,
            actor: &actor,
            template_ref: &template_ref,
            resources: &resources,
            memory_declared: false,
            env: &env,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override: None,
            network_policy_generation: 1,
            template_network_policy: &network_policy,
            template_network_policy_generation: 1,
            disk_io_limits: Default::default(),
            restore_from: None,
            wait_until_ready: false,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: None,
            client_id: None,
        })
        .await;

    assert!(
        result.is_err(),
        "route identity preparation failure must fail the create"
    );
    assert!(
        state.get(&sandbox_id.to_string()).await.is_err(),
        "route identity preparation failure must not orphan the sandbox on the worker"
    );
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn two_step_direct_create_initializes_identity_for_initial_start() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let (server, _state) = start_sim_worker(node_id).await?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;
    insert_template_inventory(&fixture.pool, node_id, "seed", "hash-seed", "9.0.0").await?;

    let actor = pplx_space_substrate::ActorRef::new(
        UserId::new(),
        OrgId::new(),
        Email::parse("two-step-direct-create@example.com".to_string())?,
    );
    let template = TemplateName::parse("seed")?;
    let template_ref = pplx_space_substrate::TemplateRef {
        template: &template,
        content_hash: Some("hash-seed"),
        boot_mode: CreateBootMode::Cold,
        runtime: "fc",
    };
    let resources = pplx_space_substrate::SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let env = std::collections::BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let network_policy = NetworkPolicyV1::deny_all();

    let outcome = fixture
        .substrate
        .create_execution(CreateExecutionRequest {
            metric_identity:
                pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                    "create",
                ),
            sandbox_id,
            actor: &actor,
            template_ref: &template_ref,
            resources: &resources,
            memory_declared: false,
            env: &env,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override: None,
            network_policy_generation: 1,
            template_network_policy: &network_policy,
            template_network_policy_generation: 1,
            disk_io_limits: Default::default(),
            restore_from: None,
            wait_until_ready: false,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: None,
            client_id: None,
        })
        .await?;

    assert_eq!(outcome.binding.unwrap().execution_generation, 2);
    let persisted_generation = stored_route_identity(&fixture.pool, sandbox_id)
        .await?
        .execution_generation;
    assert_eq!(persisted_generation, 2);
    drop(server);
    Ok(())
}

/// Activation boots with the row's allocation: `activation_vcpu` is what the
/// start and restore requests send as `vcpu`, and the simulator ignores that
/// field, so this reads it directly. A vcpu-only live update writes nothing the
/// adapter reads (the quota applies to the running execution only, and
/// `memory_mib` is the one field `SandboxController::update` persists), so the
/// seed is just the started row. That a live update through the controller
/// leaves the row at its allocation is covered by
/// `live_cpu_update_preserves_allocation_across_cold_restart` in
/// `create_postgres_tests::direct_worker_tests`.
#[tokio::test(flavor = "current_thread")]
async fn activation_cpu_is_the_stored_allocation_after_a_live_cpu_update() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let (server, state) = start_sim_worker(node_id).await?;
    let mut record = creating_record(sandbox_id);
    record.status = "running".to_string();
    state.insert_new(record).await?;
    insert_started_sandbox(
        &fixture.pool,
        sandbox_id,
        node_id,
        SubstrateKind::Space,
        Some(8),
    )
    .await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;

    assert_eq!(
        fixture.substrate.activation_vcpu(sandbox_id).await?,
        Some(8)
    );

    fixture
        .substrate
        .retire_execution(RetireExecutionRequest {
            sandbox_id,
            fence: pplx_space_substrate::RetireFence::Unobserved,
            stop_route: pplx_space_substrate::RetireStopRoute::Execution,
        })
        .await?;
    fixture
        .substrate
        .start_execution(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await?;

    assert_eq!(
        fixture.substrate.activation_vcpu(sandbox_id).await?,
        Some(8)
    );
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_start_persists_complete_route_identity_receipt() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let (server, state) = start_sim_worker(node_id).await?;
    let mut record = creating_record(sandbox_id);
    record.status = "stopped".to_string();
    state
        .insert_new(record)
        .await
        .map_err(|error| format!("seed direct start sandbox: {error}"))?;
    insert_stopped_sandbox(&fixture.pool, sandbox_id, node_id).await?;
    insert_direct_route_provenance(&fixture.pool, sandbox_id, 1).await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;

    let current_policy = suspend_on_access_idle(60, true);
    set_auto_lifecycle_policy(&fixture.pool, sandbox_id, &current_policy).await?;

    fixture
        .substrate
        .start_execution(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await?;

    let identity = stored_route_identity(&fixture.pool, sandbox_id).await?;
    assert_eq!(identity.route_generation, 2);
    assert_eq!(identity.current_node_id, node_id.as_uuid());
    assert_eq!(identity.substrate_kind, "space");
    assert_eq!(identity.execution_generation, 2);
    assert_ne!(identity.activation_attempt_id, Uuid::nil());
    assert_eq!(identity.pod_uid, None);
    let installed = state.get(&sandbox_id.to_string()).await?;
    let installed =
        <pplx_space_sbx_mgr_client::proto::AutoLifecyclePolicy as prost::Message>::decode(
            installed.access_idle_policy.as_slice(),
        )?;
    assert_eq!(AutoLifecyclePolicy::try_from(installed)?, current_policy);

    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stale_direct_route_receipt_cannot_replace_newer_execution_identity() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let current_attempt_id = Uuid::now_v7();
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    place_released_restore(&fixture.pool, sandbox_id, node_id).await?;
    seed_route_identity(&fixture.pool, sandbox_id, node_id, 2, 2, current_attempt_id).await?;
    fixture
        .substrate
        .persist_route_identity_receipt(
            sandbox_id,
            node_id,
            &sandbox_id.to_string(),
            Some(pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
                route_generation: Some(1),
                current_node_id: Some(node_id.to_string()),
                substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct
                    as i32,
                execution_generation: Some(1),
                activation_attempt_id: Some(current_attempt_id.to_string()),
                ..Default::default()
            }),
            DirectRouteIdentityOperation::Start,
            ReceiptRecord::Unchanged,
        )
        .await
        .expect_err("a stale route receipt must not replace a newer execution identity");

    let identity = stored_route_identity(&fixture.pool, sandbox_id).await?;
    let persisted = (
        identity.route_generation,
        identity.execution_generation,
        identity.activation_attempt_id,
    );
    assert_eq!(persisted, (2, 2, current_attempt_id));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn newer_direct_activation_attempt_replaces_equal_generation_identity() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let older_attempt_id = Uuid::parse_str("0198f000-0000-7000-8000-000000000001")?;
    let newer_attempt_id = Uuid::parse_str("0198f000-0000-7000-8000-000000000002")?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    place_released_restore(&fixture.pool, sandbox_id, node_id).await?;
    seed_route_identity(&fixture.pool, sandbox_id, node_id, 1, 1, older_attempt_id).await?;

    fixture
        .substrate
        .persist_route_identity_receipt(
            sandbox_id,
            node_id,
            &sandbox_id.to_string(),
            Some(pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
                route_generation: Some(1),
                current_node_id: Some(node_id.to_string()),
                substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct
                    as i32,
                execution_generation: Some(1),
                activation_attempt_id: Some(newer_attempt_id.to_string()),
                ..Default::default()
            }),
            DirectRouteIdentityOperation::Start,
            ReceiptRecord::Unchanged,
        )
        .await?;

    let persisted_attempt_id = stored_route_identity(&fixture.pool, sandbox_id)
        .await?
        .activation_attempt_id;
    assert_eq!(persisted_attempt_id, newer_attempt_id);

    fixture
        .substrate
        .persist_route_identity_receipt(
            sandbox_id,
            node_id,
            &sandbox_id.to_string(),
            Some(pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
                route_generation: Some(1),
                current_node_id: Some(node_id.to_string()),
                substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct
                    as i32,
                execution_generation: Some(1),
                activation_attempt_id: Some(older_attempt_id.to_string()),
                ..Default::default()
            }),
            DirectRouteIdentityOperation::Start,
            ReceiptRecord::Unchanged,
        )
        .await
        .expect_err("an older equal-generation attempt must remain stale");
    let persisted_attempt_id = stored_route_identity(&fixture.pool, sandbox_id)
        .await?
        .activation_attempt_id;
    assert_eq!(persisted_attempt_id, newer_attempt_id);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_route_provenance_survives_active_receipt_clear() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;

    fixture
        .substrate
        .persist_route_identity_receipt(
            sandbox_id,
            node_id,
            &sandbox_id.to_string(),
            Some(pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
                route_generation: Some(7),
                current_node_id: Some(node_id.to_string()),
                substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct
                    as i32,
                execution_generation: Some(7),
                activation_attempt_id: Some(Uuid::now_v7().to_string()),
                ..Default::default()
            }),
            DirectRouteIdentityOperation::Start,
            ReceiptRecord::Unchanged,
        )
        .await?;
    fixture
        .substrate
        .clear_direct_route_identity(sandbox_id)
        .await?;

    let retained = stored_route_provenance(&fixture.pool, sandbox_id).await?;
    assert_eq!(retained, (7, 7));

    let target_node_id = NodeId::new();
    let reserved = fixture
        .substrate
        .reserve_direct_activation_route_identity(sandbox_id, target_node_id)
        .await?;
    assert_eq!(reserved.route_generation, Some(8));
    assert_eq!(reserved.execution_generation, Some(8));
    assert_eq!(
        reserved.current_node_id.as_deref(),
        Some(target_node_id.to_string().as_str())
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_receipt_clear_backfills_missing_provenance_before_delete() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let activation_attempt_id = Uuid::now_v7();
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    seed_route_identity(
        &fixture.pool,
        sandbox_id,
        node_id,
        7,
        9,
        activation_attempt_id,
    )
    .await?;

    fixture
        .substrate
        .clear_direct_route_identity(sandbox_id)
        .await?;

    assert!(
        route_identity(&fixture.pool, sandbox_id).await?.is_none(),
        "the clear must delete the active receipt"
    );
    let retained = stored_route_provenance(&fixture.pool, sandbox_id).await?;
    assert_eq!(retained, (7, 9));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn wake_noop_without_receipt_preserves_current_direct_identity() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    let activation_attempt_id = Uuid::now_v7();
    seed_route_identity(
        &fixture.pool,
        sandbox_id,
        node_id,
        7,
        7,
        activation_attempt_id,
    )
    .await?;

    let preserved = fixture
        .substrate
        .persist_wake_route_identity(
            sandbox_id,
            node_id,
            &pplx_space_sbx_mgr_client::proto::WakeResponse {
                sandbox_id: sandbox_id.to_string(),
                transition: pplx_space_sbx_mgr_client::proto::WakeTransition::Noop as i32,
                route_identity: None,
            },
            ReceiptRecord::Unchanged,
            false,
        )
        .await?
        .expect("a no-op wake must retain the current identity");

    assert_eq!(preserved.route_generation().get(), 7);
    let persisted = stored_route_identity(&fixture.pool, sandbox_id)
        .await?
        .route_generation;
    assert_eq!(persisted, 7);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_reservation_recovers_authoritative_source_node_provenance() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let (server, state) = start_sim_worker(source_node_id).await?;
    state
        .insert_new(creating_record(sandbox_id).with_route_identity_provenance(7, 9, None))
        .await?;
    insert_ready_worker(&fixture.pool, source_node_id, server.endpoint(), "9.0.0").await?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;

    let target_node_id = NodeId::new();
    let reserved = fixture
        .substrate
        .reserve_direct_activation_route_identity(sandbox_id, target_node_id)
        .await?;

    assert_eq!(reserved.route_generation, Some(10));
    assert_eq!(reserved.execution_generation, Some(10));
    assert_eq!(
        reserved.current_node_id.as_deref(),
        Some(target_node_id.to_string().as_str())
    );
    let retained = stored_route_provenance(&fixture.pool, sandbox_id).await?;
    assert_eq!(retained, (10, 10));
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_reservation_reconciles_a_seeded_floor_with_source_node_provenance() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let (server, state) = start_sim_worker(source_node_id).await?;
    state
        .insert_new(creating_record(sandbox_id).with_route_identity_provenance(7, 9, None))
        .await?;
    insert_ready_worker(&fixture.pool, source_node_id, server.endpoint(), "9.0.0").await?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    if !pplx_space_direct_store::route_provenance::initialize(&fixture.pool, sandbox_id).await? {
        return Err(format!("{sandbox_id} already has route provenance").into());
    }

    let reserved = fixture
        .substrate
        .reserve_direct_activation_route_identity(sandbox_id, NodeId::new())
        .await?;

    assert_eq!(reserved.route_generation, Some(10));
    assert_eq!(reserved.execution_generation, Some(10));
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_reservation_rejects_kubernetes_source_node_provenance() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let (server, state) = start_sim_worker(source_node_id).await?;
    state
        .insert_new(creating_record(sandbox_id).with_route_identity_provenance(
            7,
            7,
            Some(NodeManagedBy::Kubernetes),
        ))
        .await?;
    insert_ready_worker(&fixture.pool, source_node_id, server.endpoint(), "9.0.0").await?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;

    let error = fixture
        .substrate
        .reserve_direct_activation_route_identity(sandbox_id, NodeId::new())
        .await
        .expect_err("Kubernetes-owned provenance must remain fail-closed");

    assert!(
        error
            .to_string()
            .contains("reports Kubernetes route ownership")
    );
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_reservation_lazily_bootstraps_a_legacy_sandbox_without_a_source_node() -> TestResult
{
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(NodeId::new())).await?;

    let reserved = fixture
        .substrate
        .reserve_direct_activation_route_identity(sandbox_id, NodeId::new())
        .await?;

    assert_eq!(reserved.route_generation, Some(2));
    assert_eq!(reserved.execution_generation, Some(2));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_start_rejects_wrong_worker_receipt_and_clears_stale_identity() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let registered_node_id = NodeId::new();
    let reported_node_id = NodeId::new();
    let (server, state) = start_sim_worker(reported_node_id).await?;
    let mut record = creating_record(sandbox_id);
    record.status = "stopped".to_string();
    state
        .insert_new(record)
        .await
        .map_err(|error| format!("seed direct start sandbox: {error}"))?;
    insert_stopped_sandbox(&fixture.pool, sandbox_id, registered_node_id).await?;
    insert_ready_worker(
        &fixture.pool,
        registered_node_id,
        server.endpoint(),
        "9.0.0",
    )
    .await?;
    seed_route_identity(
        &fixture.pool,
        sandbox_id,
        registered_node_id,
        1,
        1,
        Uuid::now_v7(),
    )
    .await?;
    insert_direct_route_provenance(&fixture.pool, sandbox_id, 1).await?;

    fixture
        .substrate
        .start_execution(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native("start"),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
        .expect_err("a receipt for another worker must fail closed");

    let identity_exists = route_identity(&fixture.pool, sandbox_id).await?.is_some();
    assert!(
        !identity_exists,
        "invalid receipt must clear stale authority"
    );
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn pooled_claim_rollback_clears_direct_route_identity() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let (server, state) = start_sim_worker(node_id).await?;
    state
        .insert_new(creating_record(sandbox_id))
        .await
        .map_err(|error| format!("seed pooled direct sandbox: {error}"))?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;
    seed_route_identity(&fixture.pool, sandbox_id, node_id, 1, 1, Uuid::now_v7()).await?;

    fixture
        .substrate
        .rollback_pooled_execution_claim(&PooledExecutionClaim {
            claim_id: Uuid::now_v7(),
            pool_slot_id: None,
            sandbox_id,
            content_hash: "hash-seed".to_string(),
            template_release_id: None,
            pod_name: sandbox_id.to_string(),
            pod_uid: None,
            execution_generation: 1,
            pod_ip: String::new(),
            vcpu: None,
            memory_mib: None,
            disk_mib: None,
            disk_io_limits: Default::default(),
            active_node_id: Some(node_id),
            route_identity: None,
        })
        .await?;

    let identity_exists = route_identity(&fixture.pool, sandbox_id).await?.is_some();
    assert!(!identity_exists, "rollback must clear the strict receipt");
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn pooled_claim_persists_route_receipt_after_api_sandbox_insert() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    let route_identity = parse_direct_route_identity(
        sandbox_id,
        pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
            route_generation: Some(3),
            current_node_id: Some(node_id.to_string()),
            substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct as i32,
            execution_generation: Some(3),
            activation_attempt_id: Some(Uuid::now_v7().to_string()),
            ..Default::default()
        },
    )?;
    let claim = PooledExecutionClaim {
        claim_id: Uuid::now_v7(),
        pool_slot_id: None,
        sandbox_id,
        content_hash: "hash-seed".to_string(),
        template_release_id: None,
        pod_name: sandbox_id.to_string(),
        pod_uid: None,
        execution_generation: 3,
        pod_ip: String::new(),
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
        disk_io_limits: Default::default(),
        active_node_id: Some(node_id),
        route_identity: Some(route_identity.clone()),
    };
    let actor = pplx_space_substrate::ActorRef::new(
        UserId::new(),
        OrgId::new(),
        Email::parse("pooled-receipt@example.com".to_string())?,
    );
    let env = std::collections::BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let policy = NetworkPolicyV1::deny_all();
    let request = PooledExecutionClaimRequest {
        metric_identity:
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native("create"),
        actor: &actor,
        template: "seed",
        content_hash: Some("hash-seed"),
        template_release_id: None,
        runtime: "fc",
        vcpu: None,
        memory_mib: None,
        env: &env,
        auto_lifecycle: &auto_lifecycle,
        network_policy_override: None,
        network_policy_generation: 1,
        template_network_policy: &policy,
        template_network_policy_generation: 1,
        volume_encryption: false,
        client_id: None,
    };
    let mut transaction = fixture.pool.begin().await?;

    fixture
        .substrate
        .persist_pooled_execution_claim(&mut *transaction, &request, &claim)
        .await?;
    transaction.commit().await?;

    let identity = stored_route_identity(&fixture.pool, sandbox_id).await?;
    let persisted = (identity.route_generation, identity.execution_generation);
    assert_eq!(persisted, (3, 3));
    Ok(())
}

#[rstest::rstest]
#[case::source_start_refused(true, true)]
#[case::source_unsupported(false, true)]
#[case::all_unsupported(false, false)]
#[tokio::test(flavor = "current_thread")]
async fn cross_node_restore_handles_candidate_failures(
    #[case] source_support: bool,
    #[case] alternate_support: bool,
) -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) =
        postgres_fixture_with(pplx_space_substrate::ActivationClientAttribution::Enabled).await?
    else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    let mut source_builder =
        SimWorkerHarness::builder(source_node_id.to_string()).with_internal_api();
    if !source_support {
        source_builder = source_builder.without_activation_policy_support();
    }
    let source_server = source_builder.start().await?;
    let source_state = source_server.state().clone();
    let mut source_record = creating_record(sandbox_id);
    source_record.status = "running".to_string();
    source_state
        .insert_new(source_record)
        .await
        .map_err(|err| format!("seed source sim sandbox: {err}"))?;
    let mut alternate_builder =
        SimWorkerHarness::builder(alternate_node_id.to_string()).with_internal_api();
    if !alternate_support {
        alternate_builder = alternate_builder.without_activation_policy_support();
    }
    let alternate_server = alternate_builder.start().await?;
    let alternate_state = alternate_server.state().clone();
    alternate_state
        .insert_new(creating_record(sandbox_id))
        .await
        .map_err(|err| format!("seed alternate sim sandbox: {err}"))?;

    insert_ready_worker(
        &fixture.pool,
        source_node_id,
        source_server.endpoint(),
        "9.0.0",
    )
    .await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    insert_direct_route_provenance(&fixture.pool, sandbox_id, 1).await?;
    let mut transaction = fixture.pool.begin().await?;
    pplx_space_sandbox_store::attribute_runtime::set_activating_client(
        &mut *transaction,
        sandbox_id,
        Some(&pplx_space_accounts::ClientId::parse("previous-client")?),
    )
    .await?;
    transaction.commit().await?;
    insert_ready_worker(
        &fixture.pool,
        alternate_node_id,
        alternate_server.endpoint(),
        "9.0.0",
    )
    .await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/flow?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            Some(ROOTFS_DIGEST),
            None,
            None,
        ))?,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        source_node_id,
        "rootfs",
        "system",
        Some(ROOTFS_DIGEST),
        None,
        None,
    )
    .await?;
    insert_installed_component(
        &fixture.pool,
        alternate_node_id,
        "rootfs",
        "system",
        Some(ROOTFS_DIGEST),
        None,
        None,
    )
    .await?;

    let result = fixture
        .substrate
        .restore_execution(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                "restore",
            ),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            pplx_space_substrate::RecoveryCharge::uncapped(
                pplx_space_substrate::ChargeState::Exempt,
                pplx_space_substrate::ActivationAttribution::client(
                    pplx_space_accounts::ClientId::parse("restore-client")?,
                ),
            ),
        )
        .await;
    let recorded =
        pplx_space_sandbox_store::attribute_runtime::activating_client(&fixture.pool, sandbox_id)
            .await?
            .expect("sandbox row");
    if !alternate_support {
        assert_eq!(
            recorded.as_ref().map(|id| id.as_str()),
            Some("previous-client"),
            "a failed restore leaves the previous record"
        );
        let error = result.expect_err("no candidate supports activation policy");
        assert!(
            error
                .to_string()
                .contains("no direct restore candidates succeeded")
        );
        let ownership = stored_sandbox(&fixture.pool, sandbox_id).await?;
        assert_eq!(
            (ownership.lifecycle, ownership.restore_lease_token),
            ("suspended".to_owned(), None)
        );
        assert_eq!(
            source_state.get(&sandbox_id.to_string()).await?.status,
            "running"
        );
        assert_eq!(
            alternate_state.get(&sandbox_id.to_string()).await?.status,
            "creating"
        );
        return Ok(());
    }
    result?;

    let record = stored_sandbox(&fixture.pool, sandbox_id).await?;
    let (active_node_id, target_node_id, placement, lifecycle) = (
        record.active_node_id,
        record.target_node_id,
        record.placement,
        record.lifecycle,
    );
    assert_eq!(active_node_id, Some(alternate_node_id));
    assert_eq!(target_node_id, Some(alternate_node_id));
    assert_eq!(placement, "on_node");
    assert_eq!(lifecycle, "started");
    // A restore records its client even when nobody charges it.
    assert_eq!(
        recorded.as_ref().map(|id| id.as_str()),
        Some("restore-client")
    );
    let persisted_identity = route_identity(&fixture.pool, sandbox_id).await?;
    let persisted_identity =
        persisted_identity.expect("successful direct restore persists route identity");
    assert_eq!(
        persisted_identity.route_generation,
        if source_support { 3 } else { 2 }
    );
    assert_eq!(
        persisted_identity.current_node_id,
        alternate_node_id.as_uuid()
    );
    assert_eq!(persisted_identity.substrate_kind, "space");
    assert_eq!(
        persisted_identity.execution_generation,
        if source_support { 3 } else { 2 }
    );
    assert_ne!(persisted_identity.activation_attempt_id, Uuid::nil());
    assert_eq!(persisted_identity.pod_uid, None);
    drop(source_server);
    drop(alternate_server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn cross_node_restore_retains_source_after_receipt_persistence_failure() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }

    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let alternate_node_id = NodeId::new();
    let mismatched_receipt_node_id = NodeId::new();
    let (source_server, source_state) = start_sim_worker(source_node_id).await?;
    let mut source_record = creating_record(sandbox_id);
    source_record.status = "running".to_string();
    source_state
        .insert_new(source_record)
        .await
        .map_err(|err| format!("seed source sim sandbox: {err}"))?;
    let (alternate_server, alternate_state) = start_sim_worker(mismatched_receipt_node_id).await?;
    alternate_state
        .insert_new(creating_record(sandbox_id))
        .await
        .map_err(|err| format!("seed alternate sim sandbox: {err}"))?;

    insert_ready_worker(
        &fixture.pool,
        source_node_id,
        source_server.endpoint(),
        "9.0.0",
    )
    .await?;
    insert_observed_sandbox(&fixture.pool, sandbox_id, source_node_id).await?;
    insert_direct_route_provenance(&fixture.pool, sandbox_id, 1).await?;
    insert_ready_worker(
        &fixture.pool,
        alternate_node_id,
        alternate_server.endpoint(),
        "9.0.0",
    )
    .await?;
    insert_full_snapshot(
        &fixture.pool,
        sandbox_id,
        source_node_id,
        FullSnapshot::ready(
            "9.0.0",
            "s3://bucket/snapshots/sandbox/bad-receipt?region=us-east-1",
        )
        .with_component(snapshot_component(
            "rootfs",
            "system",
            Some(ROOTFS_DIGEST),
            None,
            None,
        ))?,
    )
    .await?;
    for node_id in [source_node_id, alternate_node_id] {
        insert_installed_component(
            &fixture.pool,
            node_id,
            "rootfs",
            "system",
            Some(ROOTFS_DIGEST),
            None,
            None,
        )
        .await?;
    }

    let error = fixture
        .substrate
        .restore_execution(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                "restore",
            ),
            sandbox_id,
            ActivationOptions {
                blocking: true,
                ready_timeout: Duration::from_secs(5),
            },
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
        .expect_err("mismatched destination receipt must fail closed");

    assert!(
        error.to_string().contains("route identity targets node"),
        "unexpected restore error: {error}"
    );
    assert!(
        source_state.get(&sandbox_id.to_string()).await.is_ok(),
        "receipt persistence failure must retain the last known-good source"
    );
    assert!(
        alternate_state.get(&sandbox_id.to_string()).await.is_err(),
        "receipt persistence failure must clean the untracked destination"
    );
    let record = stored_sandbox(&fixture.pool, sandbox_id).await?;
    let (active_node_id, target_node_id, placement) = (
        record.active_node_id,
        record.target_node_id,
        record.placement,
    );
    assert_eq!(active_node_id, None);
    assert_eq!(target_node_id, Some(source_node_id));
    assert_eq!(placement, "unplaced");
    drop(source_server);
    drop(alternate_server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn stale_cross_node_restore_receipt_cannot_overwrite_newer_placement() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let stale_attempt_node_id = NodeId::new();
    let newer_attempt_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;

    let stale_lease = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    let stale_identity = pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
        route_generation: Some(2),
        current_node_id: Some(stale_attempt_node_id.to_string()),
        substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct as i32,
        execution_generation: Some(2),
        activation_attempt_id: Some(Uuid::now_v7().to_string()),
        ..Default::default()
    };
    expire_restore_lease(&fixture.pool, sandbox_id, stale_lease.token).await?;
    let newer_lease = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    place_owned_restore_receipt(
        &fixture.pool,
        sandbox_id,
        newer_attempt_node_id,
        newer_lease.token,
    )
    .await?;
    let stale_response = pplx_space_sbx_mgr_client::proto::StartResponse {
        sandbox_id: sandbox_id.to_string(),
        route_identity: Some(stale_identity.clone()),
        ..Default::default()
    };
    let error = fixture
        .substrate
        .persist_owned_restore_route_identity_receipt(
            sandbox_id,
            stale_attempt_node_id,
            &stale_response,
            stale_identity,
            stale_lease,
            ReceiptRecord::Unchanged,
        )
        .await
        .expect_err("an expired restore owner must not publish placement or provenance");
    assert!(matches!(error, SubstrateError::RestoreInFlight { .. }));

    let record = stored_sandbox(&fixture.pool, sandbox_id).await?;
    let (active_node_id, target_node_id) = (record.active_node_id, record.target_node_id);
    assert_eq!(active_node_id, Some(newer_attempt_node_id));
    assert_eq!(target_node_id, Some(newer_attempt_node_id));
    fixture
        .substrate
        .release_direct_restore_lease(sandbox_id, newer_lease)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn owned_restore_persists_the_supplied_identity_when_legacy_manager_omits_receipt()
-> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let source_node_id = NodeId::new();
    let destination_node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(source_node_id)).await?;
    let lease = fixture
        .substrate
        .claim_direct_restore_lease(sandbox_id)
        .await?;
    let supplied_identity = pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
        route_generation: Some(2),
        current_node_id: Some(destination_node_id.to_string()),
        substrate_kind: pplx_space_sbx_mgr_client::proto::SandboxSubstrateKind::Direct as i32,
        execution_generation: Some(2),
        activation_attempt_id: Some(Uuid::now_v7().to_string()),
        ..Default::default()
    };

    let persisted = fixture
        .substrate
        .persist_owned_restore_route_identity_receipt(
            sandbox_id,
            destination_node_id,
            &pplx_space_sbx_mgr_client::proto::StartResponse {
                sandbox_id: sandbox_id.to_string(),
                route_identity: None,
                ..Default::default()
            },
            supplied_identity,
            lease,
            ReceiptRecord::Unchanged,
        )
        .await?
        .expect("the supplied identity must be retained during rolling skew");

    assert_eq!(persisted.current_node_id(), destination_node_id);
    let record = stored_sandbox(&fixture.pool, sandbox_id).await?;
    let (active_node_id, target_node_id) = (record.active_node_id, record.target_node_id);
    assert_eq!(active_node_id, Some(destination_node_id));
    assert_eq!(target_node_id, Some(destination_node_id));
    fixture
        .substrate
        .release_direct_restore_lease(sandbox_id, lease)
        .await?;
    Ok(())
}

/// The compensating-delete outcomes that count as "nothing left behind".
///
/// This predicate now gates a demotion, not just a log line: the two
/// route-identity cleanup arms in this file keep a contention abort retryable
/// when it answers `true` and demote it to a 500 when it answers `false`. A
/// wrong `false` costs a safe retry; a wrong `true` advertises a retry while a
/// sandbox is still live on the worker. So both directions are asserted, and
/// the `FailedPrecondition` pair is asserted on both sides of its substring
/// test rather than only the matching one.
#[test]
fn idempotent_rollback_delete_accepts_only_already_gone_or_going() {
    use tonic::{Code, Status};

    assert!(is_idempotent_pool_rollback_delete(&Status::new(
        Code::NotFound,
        "sandbox not found"
    )));
    assert!(is_idempotent_pool_rollback_delete(&Status::new(
        Code::FailedPrecondition,
        "sandbox is already deleting"
    )));
    // Same code, different reason — a precondition that is not a delete in
    // progress must not be read as one.
    assert!(!is_idempotent_pool_rollback_delete(&Status::new(
        Code::FailedPrecondition,
        "sandbox is suspending"
    )));
    // The codes that mean the node never confirmed anything.
    for code in [Code::Unavailable, Code::DeadlineExceeded, Code::Internal] {
        assert!(
            !is_idempotent_pool_rollback_delete(&Status::new(code, "sandbox is already deleting")),
            "{code:?} must not be accepted even when its message mentions deleting"
        );
    }
}

async fn place_suspended_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: NodeId,
    cluster_policy: &AutoLifecyclePolicy,
) -> TestResult {
    place_released_restore(pool, sandbox_id, node_id).await?;
    set_auto_lifecycle_policy(pool, sandbox_id, cluster_policy).await
}

#[tokio::test(flavor = "current_thread")]
async fn implicit_access_wake_honors_the_workers_effective_policy() -> TestResult {
    use prost::Message;

    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let node_id = NodeId::new();
    let (server, state) = start_sim_worker(node_id).await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;
    let wake_on_access = suspend_on_access_idle(300, true);
    let no_wake = suspend_on_access_idle(300, false);

    // The cluster policy allows an Access wake for every case below. The
    // worker's effective policy, which may carry a local override, decides
    // whether the placed sandbox actually wakes.
    for (label, worker_policy, expect_wake) in [
        ("worker denies", Some(no_wake.clone()), false),
        ("worker allows", Some(wake_on_access.clone()), true),
    ] {
        let sandbox_id = SandboxId::new();
        insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
        place_suspended_sandbox(&fixture.pool, sandbox_id, node_id, &wake_on_access).await?;
        let mut record = creating_record(sandbox_id);
        record.auto_lifecycle_authority = PolicyAuthority::Local;
        state.insert_new(record).await?;
        state.set_status(&sandbox_id.to_string(), "running").await?;
        state
            .apply_access_deadline(
                &sandbox_id.to_string(),
                None,
                worker_policy.map(|policy| {
                    pplx_space_sbx_mgr_client::auto_lifecycle::policy::policy_to_proto(&policy)
                        .encode_to_vec()
                }),
            )
            .await?;
        state.suspend_to_shared_dir(&sandbox_id.to_string()).await?;
        let sandbox = pplx_space_substrate::fetch_sandbox(&fixture.pool, sandbox_id)
            .await?
            .expect("sandbox row");

        let result = fixture
            .substrate
            .access_runtime_client(
                pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                    "ingress",
                ),
                &sandbox,
                ExecutionActivityKind::Access,
                Duration::from_secs(5),
                pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
            )
            .await;

        let status = state.get(&sandbox_id.to_string()).await?.status;
        if expect_wake {
            result.unwrap_or_else(|error| panic!("{label}: {error}"));
            assert_eq!(status, "running", "{label}");
        } else {
            let error = match result {
                Ok(_) => panic!("{label}: a denied implicit wake must not succeed"),
                Err(error) => error,
            };
            assert_eq!(error.status(), axum::http::StatusCode::CONFLICT, "{label}");
            assert_eq!(status, "suspended", "{label}: the worker must not wake");
        }
    }
    drop(server);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn implicit_access_wake_refuses_when_the_cluster_policy_denies_it() -> TestResult {
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    set_auto_lifecycle_policy(
        &fixture.pool,
        sandbox_id,
        &suspend_on_access_idle(300, false),
    )
    .await?;
    let sandbox = pplx_space_substrate::fetch_sandbox(&fixture.pool, sandbox_id)
        .await?
        .expect("sandbox row");

    // Unplaced and cluster-denied: refused before any restore lease or worker.
    let error = match fixture
        .substrate
        .access_runtime_client(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                "ingress",
            ),
            &sandbox,
            ExecutionActivityKind::Access,
            Duration::from_secs(5),
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await
    {
        Ok(_) => panic!("a denied implicit wake must not succeed"),
        Err(error) => error,
    };
    assert_eq!(error.status(), axum::http::StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn pooled_claim_checks_capability_before_adopting_and_retains_its_generation() -> TestResult {
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let actor = pplx_space_substrate::ActorRef::new(
        UserId::new(),
        OrgId::new(),
        Email::parse("pool@example.com".to_owned())?,
    );
    let env = std::collections::BTreeMap::new();
    let policy = suspend_on_access_idle(60, true);
    let network = NetworkPolicyV1::deny_all();
    let request = PooledExecutionClaimRequest {
        metric_identity:
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native("create"),
        actor: &actor,
        template: "seed",
        content_hash: Some("hash-seed"),
        template_release_id: None,
        runtime: "fc",
        vcpu: None,
        memory_mib: None,
        env: &env,
        auto_lifecycle: &policy,
        network_policy_override: None,
        network_policy_generation: 1,
        template_network_policy: &network,
        template_network_policy_generation: 1,
        volume_encryption: false,
        client_id: None,
    };
    for supported in [false, true] {
        let node = NodeId::new();
        let id = SandboxId::new();
        let builder = SimWorkerHarness::builder(node.to_string()).with_internal_api();
        let worker = if supported {
            builder
        } else {
            builder.without_activation_policy_support()
        }
        .start()
        .await?;
        insert_ready_worker(&fixture.pool, node, worker.endpoint(), "9.0.0").await?;
        publish_template_inventory(&fixture.pool, node, "seed", "hash-seed", "9.0.0", 1, None)
            .await?;
        let mut donor = creating_record(id).with_pool_template(Some("seed".to_owned()));
        donor.status = "paused".to_owned();
        donor.content_hash = Some("hash-seed".to_owned());
        let owner = donor.user.clone();
        worker.state().insert_new(donor).await?;
        let result = fixture.substrate.claim_pooled_execution(&request).await?;
        let resident = worker.state().get(&id.to_string()).await?;
        if supported {
            let claim = result.claim.expect("supported donor should be adopted");
            let identity = claim
                .route_identity
                .expect("Direct adoption must return an identity");
            assert_eq!(
                resident.execution_generation,
                Some(identity.execution_generation().get())
            );
            assert_eq!(resident.pool_template, None);
            assert_eq!(resident.status, "paused");
        } else {
            assert!(result.claim.is_none());
            assert_eq!(resident.pool_template.as_deref(), Some("seed"));
            assert_eq!(resident.user, owner);
            assert_eq!(resident.status, "paused");
        }
        // This worker is gone before the next case; keep its inventory out of selection.
        publish_template_inventory(&fixture.pool, node, "seed", "hash-seed", "9.0.0", 0, None)
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn wake_reserves_fresh_identity_when_observed_resident_retires() -> TestResult {
    use prost::Message;

    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let (server, state) = start_sim_worker(node_id).await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    let policy = suspend_on_access_idle(60, true);
    place_suspended_sandbox(&fixture.pool, sandbox_id, node_id, &policy).await?;
    seed_route_identity(
        &fixture.pool,
        sandbox_id,
        node_id,
        1,
        1,
        SandboxActivationAttemptId::new().as_uuid(),
    )
    .await?;
    let mut resident = creating_record(sandbox_id).with_route_identity_provenance(
        1,
        1,
        Some(NodeManagedBy::Space),
    );
    resident.status = "paused".to_owned();
    state.insert_new(resident).await?;
    // Reproduce the old request shape: a stale resident generation presented
    // as fresh activation authority is rejected after the resident retires.
    state.set_status(&sandbox_id.to_string(), "stopped").await?;
    let sandbox = pplx_space_substrate::fetch_sandbox(&fixture.pool, sandbox_id)
        .await?
        .expect("sandbox row");
    let runtime = connect_worker(DirectSubstrate::endpoint(server.endpoint())?).await?;
    let error = runtime
        .internal_client()
        .wake_sandbox(
            fixture
                .substrate
                .wake_request_with_policy(
                    &sandbox,
                    Some(pplx_space_sbx_mgr_client::proto::SpaceApiRouteIdentity {
                        execution_generation: Some(1),
                        ..Default::default()
                    }),
                    Some(1),
                    None,
                )
                .await?,
        )
        .await
        .expect_err("a retired generation cannot authorize activation");
    assert_eq!(error.code(), Code::Aborted);
    state.set_status(&sandbox_id.to_string(), "paused").await?;
    state
        .transition_after_next_state_read(sandbox_id.to_string(), "stopped")
        .await;
    fixture
        .substrate
        .wake_execution(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native("wake"),
            &sandbox,
            Duration::from_secs(5),
            None,
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await?;
    let running = state.get(&sandbox_id.to_string()).await?;
    assert_eq!(running.status, "running");
    assert_eq!(running.execution_generation, Some(2));
    assert_eq!(
        running.access_idle_policy,
        policy_to_proto(&policy).encode_to_vec()
    );
    assert_eq!(
        stored_route_identity(&fixture.pool, sandbox_id)
            .await?
            .execution_generation,
        2
    );
    Ok(())
}

#[rstest::rstest]
#[case::pausing("pausing")]
#[case::checkpointing("checkpointing")]
#[tokio::test(flavor = "current_thread")]
async fn wake_keeps_generation_observed_during_resident_transition(
    #[case] observed: &str,
) -> TestResult {
    use prost::Message;
    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let sandbox_id = SandboxId::new();
    let node_id = NodeId::new();
    let (server, state) = start_sim_worker(node_id).await?;
    insert_ready_worker(&fixture.pool, node_id, server.endpoint(), "9.0.0").await?;
    insert_sandbox(&fixture.pool, sandbox_id, Some(node_id)).await?;
    let policy = suspend_on_access_idle(60, true);
    place_suspended_sandbox(&fixture.pool, sandbox_id, node_id, &policy).await?;
    let mut resident = creating_record(sandbox_id).with_route_identity_provenance(
        7,
        7,
        Some(NodeManagedBy::Space),
    );
    resident.status = observed.to_owned();
    state.insert_new(resident).await?;
    state
        .transition_after_next_state_read(sandbox_id.to_string(), "paused")
        .await;
    let sandbox = pplx_space_substrate::fetch_sandbox(&fixture.pool, sandbox_id)
        .await?
        .expect("sandbox row");
    fixture
        .substrate
        .wake_execution(
            pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native("wake"),
            &sandbox,
            Duration::from_secs(5),
            Some(ExecutionActivityKind::Access),
            pplx_space_substrate::RecoveryCharge::exempt_for_tests(),
        )
        .await?;
    let resumed = state.get(&sandbox_id.to_string()).await?;
    assert_eq!(resumed.status, "running");
    assert_eq!(resumed.execution_generation, Some(7));
    assert_eq!(
        resumed.access_idle_policy,
        policy_to_proto(&policy).encode_to_vec()
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn delete_execution_fenced_refuses_replacement_and_blocks_concurrent_activation() -> TestResult
{
    use pplx_space_node_api_sim::scripted_worker as sw;
    use pplx_space_sandbox_store::{
        create::{self as c, CreateRollbackClaimSlot as Slot, CreateRollbackFence},
        get as get_sbx,
    };
    use pplx_space_sbx_mgr_client::proto::{SandboxInfo, SandboxLifecycleState, StateResponse};
    use pplx_space_substrate::{ActorRef, SandboxResources, TemplateRef};
    use sw::{ScriptedReply as SR, ScriptedWorkerConfig as SWC};

    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let (pool, substrate, node_id) = (&fixture.pool, &fixture.substrate, NodeId::new());
    let (server, state) = start_sim_worker(node_id).await?;
    insert_ready_worker(pool, node_id, server.endpoint(), "9.0.0").await?;
    insert_template_inventory(pool, node_id, "seed", "hash-seed", "9.0.0").await?;

    let actor = ActorRef::new(UserId::new(), OrgId::new(), Email::parse("rb@example.com")?);
    let (template, env) = (
        TemplateName::parse("seed")?,
        std::collections::BTreeMap::new(),
    );
    let (auto_lifecycle, network_policy) =
        (AutoLifecyclePolicy::disabled(), NetworkPolicyV1::deny_all());
    let template_ref = TemplateRef {
        template: &template,
        content_hash: Some("hash-seed"),
        boot_mode: CreateBootMode::Cold,
        runtime: "fc",
    };
    let resources = SandboxResources {
        vcpu: None,
        memory_mib: None,
        disk_mib: None,
    };
    let metric_identity =
        pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native("create");

    let (sbx_a, sbx_b) = (SandboxId::new(), SandboxId::new());
    let mut fences = Vec::with_capacity(2);
    for (sandbox_id, wait_until_ready) in [(sbx_a, false), (sbx_b, true)] {
        insert_creating_sandbox(pool, sandbox_id, SubstrateKind::Space, None).await?;
        let req = CreateExecutionRequest {
            metric_identity,
            sandbox_id,
            actor: &actor,
            template_ref: &template_ref,
            resources: &resources,
            memory_declared: false,
            env: &env,
            auto_lifecycle: &auto_lifecycle,
            network_policy_override: None,
            network_policy_generation: 1,
            template_network_policy: &network_policy,
            template_network_policy_generation: 1,
            disk_io_limits: Default::default(),
            restore_from: None,
            wait_until_ready,
            command_ready_wait: None,
            volume_encryption: false,
            node_pool: None,
            client_id: None,
        };
        let outcome = substrate.create_execution(req).await?;
        let placed = outcome.active_node_id.expect("node");
        let lease = outcome.lease_completion.expect("lease");
        let (p, exp_gen) = (Some(placed), if wait_until_ready { 1 } else { 2 });
        assert_eq!(outcome.binding.expect("b").execution_generation, exp_gen);
        if wait_until_ready {
            sqlx::query("UPDATE sandboxes SET lifecycle = 'failed' WHERE id = $1")
                .bind(sandbox_id.as_uuid())
                .execute(pool)
                .await?;
        }
        c::record_created_placement_if_unplaced_creating(pool, sandbox_id, placed).await?;
        let fin =
            c::finalize_created(pool, sandbox_id, "started", "on_node", p, true, None).await?;
        let row = get_sbx(pool, sandbox_id).await?.expect("row");
        assert!(fin == !wait_until_ready && row.active_node_id.is_none() == wait_until_ready);
        let (execution_generation, activation_attempt_id) =
            (Some(lease.generation), Some(lease.attempt_id));
        fences.push(CreateRollbackFence {
            created_at: row.created_at,
            active_node_id: p,
            restore_lease_token: None,
            execution_generation,
            activation_attempt_id,
            only_failed: wait_until_ready,
        });
    }

    let (fa, fb, db, sub) = (fences[0], fences[1], Db::from(pool.clone()), substrate);
    assert!(fa.execution_generation == Some(2) && fa.activation_attempt_id.is_some());

    sub.reserve_direct_activation_route_identity(sbx_a, node_id)
        .await?;
    let mut tx_a = db.begin().await?;
    let va = sub
        .verify_create_rollback_execution_in(&mut tx_a, sbx_a, fa)
        .await?;
    assert!(va.is_none());
    tx_a.rollback().await?;
    assert_eq!(state.get(&sbx_a.to_string()).await?.status, "running");
    for (g, cleared, exp_gen) in [(1, false, Some(2)), (2, false, Some(2)), (3, true, None)] {
        let slot = Slot::new();
        let res = sub
            .delete_created_execution(sbx_a, None, Some(g), Some(&slot))
            .await?;
        assert!(res == cleared && slot.is_teardown_confirmed());
        state.get(&sbx_a.to_string()).await.unwrap_err();
        let rg = route_identities::get(pool, sbx_a)
            .await?
            .map(|r| r.execution_generation);
        assert_eq!(rg, exp_gen);
    }

    route_identities::delete(pool, sbx_b).await?;
    assert!(route_identities::get(pool, sbx_b).await?.is_none());
    let mut tx_b = db.begin().await?;
    let cb = c::claim_failed_create_for_delete(&mut tx_b, sbx_b, fb, None)
        .await?
        .expect("claim");
    let vb = sub
        .verify_create_rollback_execution_in(&mut tx_b, sbx_b, fb)
        .await?;
    assert!(vb.is_some());
    tx_b.commit().await?;

    let r1 = sub
        .reserve_direct_activation_route_identity(sbx_b, node_id)
        .await;
    let r2 = SubstrateAdapter::delete_execution(sub, sbx_b).await;
    assert!(matches!(r1, Err(SubstrateError::Conflict { .. })));
    assert!(matches!(r2, Err(SubstrateError::Unavailable { .. })));
    let del_b =
        sub.delete_created_execution(sbx_b, fb.active_node_id, fb.execution_generation, None);
    assert!(del_b.await? && route_identities::get(pool, sbx_b).await?.is_none());
    state.get(&sbx_b.to_string()).await.unwrap_err();

    let mut tx = pool.begin().await?;
    assert!(c::delete_failed_create_if_owned_or_claimed(&mut *tx, sbx_b, fb, Some(cb)).await?);
    tx.commit().await?;
    assert!(get_sbx(pool, sbx_b).await?.is_none());

    let sbx_d = SandboxId::new();
    let mk_st = |lc: SandboxLifecycleState| {
        let info = SandboxInfo {
            sandbox_id: sbx_d.to_string(),
            lifecycle: Some(lc as i32),
            ..Default::default()
        };
        StateResponse {
            sandboxes: vec![info],
            missing_ids: vec![],
        }
    };
    let (st_msg, del_msg) = (
        mk_st(SandboxLifecycleState::Started),
        mk_st(SandboxLifecycleState::Deleting),
    );
    let fast_sub = sub
        .clone()
        .with_rollback_delete_timeout(Duration::from_millis(35));
    let slow_sub = sub
        .clone()
        .with_rollback_delete_timeout(Duration::from_secs(5));
    let reg_w = |cfg| async move {
        let (w, nid) = (sw::start_scripted_worker(cfg).await?, NodeId::new());
        insert_ready_worker(pool, nid, &format!("http://127.0.0.1:{}", w.port), "9.0.0").await?;
        TestResult::Ok((w, nid))
    };
    let unavail = |m| SR::Status(tonic::Status::unavailable(m));
    macro_rules! del_d {
        ($s:expr, $n:expr, $sl:expr) => {
            $s.delete_created_execution(sbx_d, Some($n), None, Some($sl))
        };
    }
    let mut probe_nodes = Vec::with_capacity(4);
    for (st_reply, exp_blk, exp_adm, exp_retry) in [
        (SR::message(&StateResponse::default()), true, false, true),
        (unavail("probe"), true, false, true),
        (SR::message(&del_msg), true, true, true),
        (SR::message(&st_msg), false, false, false),
    ] {
        let cfg = SWC::new([
            ("WorkerApi/DeleteSandbox", unavail("disk")),
            ("WorkerApi/SandboxState", st_reply),
        ]);
        let (w, nid) = reg_w(cfg).await?;
        let slot = Slot::new();
        let res = del_d!(fast_sub, nid, &slot).await;
        let got = (
            slot.blocks_claim_release(),
            slot.is_worker_delete_admitted(),
            slot.is_teardown_confirmed(),
        );
        assert_eq!(
            matches!(res, Err(SubstrateError::NodeDeleteNotAdmitted { .. })),
            exp_retry
        );
        assert!(res.is_err() && got == (exp_blk, exp_adm, false));
        probe_nodes.push((w, nid));
    }
    let (nid_unc, nid_st) = (probe_nodes[0].1, probe_nodes[3].1);
    let unauth = SR::Status(tonic::Status::unauthenticated("tok"));
    let (w_unauth, nid_unauth) = reg_w(SWC::new([("WorkerApi/DeleteSandbox", unauth)])).await?;
    let slot_pre = Slot::new();
    del_d!(fast_sub, nid_unauth, &slot_pre).await.unwrap_err();
    assert!(!slot_pre.blocks_claim_release());
    assert_eq!(w_unauth.received("WorkerApi/SandboxState").len(), 0);
    let slot_win = Slot::new();
    del_d!(slow_sub, nid_unc, &slot_win).await.unwrap_err();
    assert!(del_d!(slow_sub, nid_st, &slot_win).await.is_err() && slot_win.blocks_claim_release());
    let slot_exp = Slot::new_paused_for_tests();
    assert!(del_d!(fast_sub, nid_unc, &slot_exp).await.is_err() && slot_exp.blocks_claim_release());
    slot_exp.advance_clock_for_tests(Duration::from_millis(45));
    let ua_err = del_d!(fast_sub, nid_unauth, &slot_exp).await.is_err();
    assert!(ua_err && slot_exp.blocks_claim_release());
    assert!(del_d!(fast_sub, nid_st, &slot_exp).await.is_err() && !slot_exp.blocks_claim_release());
    slot_exp.mark_worker_delete_admitted();
    assert!(del_d!(fast_sub, nid_st, &slot_exp).await.is_err() && slot_exp.blocks_claim_release());
    assert!(slot_exp.is_worker_delete_admitted());
    probe_nodes.push((w_unauth, nid_unauth));

    let miss_msg = StateResponse {
        sandboxes: vec![],
        missing_ids: vec![sbx_d.to_string()],
    };
    let del_ok = pplx_space_sbx_mgr_client::proto::DeleteResponse {
        deleted_ids: vec![sbx_d.to_string()],
    };
    let ord_sub = sub
        .clone()
        .with_rollback_delete_timeout(Duration::from_millis(80));
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum OrderCase {
        AdmitBeforeProbe,
        AdmitAfterProbe,
        NeverAdmittedRetry,
    }
    for case in [
        OrderCase::AdmitBeforeProbe,
        OrderCase::AdmitAfterProbe,
        OrderCase::NeverAdmittedRetry,
    ] {
        use std::sync::{Arc, Mutex as StdMutex};
        use tokio::sync::Notify;
        let w_db = Arc::new(StdMutex::new(SandboxLifecycleState::Started));
        let obs_probe_lc = Arc::new(StdMutex::new(Vec::new()));
        let (del_arrived, st_seen, bg_done) = (
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
        );
        let (arr_d, db_d, st_d, bg_d) = (
            Arc::clone(&del_arrived),
            Arc::clone(&w_db),
            Arc::clone(&st_seen),
            Arc::clone(&bg_done),
        );
        let del_obs: sw::CallObserver = Arc::new(move || {
            let (arr_d, db_d, st_d, bg_d) = (
                Arc::clone(&arr_d),
                Arc::clone(&db_d),
                Arc::clone(&st_d),
                Arc::clone(&bg_d),
            );
            Box::pin(async move {
                arr_d.notify_one();
                match case {
                    OrderCase::AdmitBeforeProbe => {
                        *db_d.lock().unwrap() = SandboxLifecycleState::Deleting;
                        bg_d.notify_one();
                    }
                    OrderCase::AdmitAfterProbe => {
                        tokio::spawn(async move {
                            if tokio::time::timeout(Duration::from_secs(2), st_d.notified())
                                .await
                                .is_ok()
                            {
                                *db_d.lock().unwrap() = SandboxLifecycleState::Deleting;
                            }
                            bg_d.notify_one();
                        });
                    }
                    OrderCase::NeverAdmittedRetry => {
                        bg_d.notify_one();
                    }
                }
            })
        });
        let (db_s, obs_s, st_s) = (
            Arc::clone(&w_db),
            Arc::clone(&obs_probe_lc),
            Arc::clone(&st_seen),
        );
        let st_obs: sw::CallObserver = Arc::new(move || {
            let cur = *db_s.lock().unwrap();
            obs_s.lock().unwrap().push(cur);
            st_s.notify_one();
            Box::pin(async {})
        });
        let seq = match case {
            OrderCase::AdmitBeforeProbe => {
                SR::Sequence(Arc::from([SR::message(&del_msg), SR::message(&miss_msg)]))
            }
            OrderCase::AdmitAfterProbe => SR::Sequence(Arc::from([
                SR::message(&st_msg),
                SR::message(&del_msg),
                SR::message(&miss_msg),
            ])),
            OrderCase::NeverAdmittedRetry => SR::Sequence(Arc::from([
                SR::message(&st_msg),
                SR::message(&st_msg),
                SR::message(&st_msg),
            ])),
        };
        let del_seq = SR::Sequence(Arc::from([SR::Hang, SR::message(&del_ok)]));
        let mut cfg = SWC::new([
            ("WorkerApi/DeleteSandbox", del_seq),
            ("WorkerApi/SandboxState", seq),
        ]);
        cfg.observers.insert("WorkerApi/DeleteSandbox", del_obs);
        cfg.observers.insert("WorkerApi/SandboxState", st_obs);
        let (w_ord, nid_ord) = reg_w(cfg).await?;
        let slot_ord = Slot::new_paused_for_tests();
        let (r_first, arrived) = tokio::join!(del_d!(ord_sub, nid_ord, &slot_ord), async {
            tokio::time::timeout(Duration::from_secs(2), del_arrived.notified()).await
        });
        arrived.expect("worker must receive DeleteSandbox before timeout");
        assert!(matches!(
            r_first,
            Err(SubstrateError::NodeDeleteNotAdmitted { .. })
        ));
        assert!(slot_ord.blocks_claim_release());
        assert_eq!(
            slot_ord.is_worker_delete_admitted(),
            case == OrderCase::AdmitBeforeProbe
        );
        let first_seen = obs_probe_lc.lock().unwrap()[0];
        let exp_seen = if case == OrderCase::AdmitBeforeProbe {
            SandboxLifecycleState::Deleting
        } else {
            SandboxLifecycleState::Started
        };
        assert_eq!(first_seen, exp_seen);
        tokio::time::timeout(Duration::from_secs(2), bg_done.notified())
            .await
            .expect("observer background step must finish");
        match case {
            OrderCase::AdmitBeforeProbe => {
                assert!(
                    del_d!(ord_sub, nid_ord, &slot_ord).await? && slot_ord.is_teardown_confirmed()
                );
                assert_eq!(w_ord.received("WorkerApi/DeleteSandbox").len(), 2);
            }
            OrderCase::AdmitAfterProbe => {
                let r_adm = del_d!(ord_sub, nid_ord, &slot_ord).await;
                assert!(matches!(
                    r_adm,
                    Err(SubstrateError::NodeDeleteNotAdmitted { .. })
                ));
                assert!(slot_ord.is_worker_delete_admitted());
                assert_eq!(w_ord.received("WorkerApi/DeleteSandbox").len(), 1);
                assert!(
                    del_d!(ord_sub, nid_ord, &slot_ord).await? && slot_ord.is_teardown_confirmed()
                );
                assert_eq!(w_ord.received("WorkerApi/DeleteSandbox").len(), 2);
            }
            OrderCase::NeverAdmittedRetry => {
                let r_wait = del_d!(ord_sub, nid_ord, &slot_ord).await;
                assert!(matches!(
                    r_wait,
                    Err(SubstrateError::NodeDeleteNotAdmitted { .. })
                ));
                assert!(slot_ord.blocks_claim_release());
                assert_eq!(w_ord.received("WorkerApi/DeleteSandbox").len(), 1);
                slot_ord.advance_clock_for_tests(Duration::from_millis(90));
                assert!(slot_ord.blocks_claim_release());
                assert!(
                    del_d!(ord_sub, nid_ord, &slot_ord).await? && slot_ord.is_teardown_confirmed()
                );
                assert_eq!(w_ord.received("WorkerApi/DeleteSandbox").len(), 2);
            }
        }
        probe_nodes.push((w_ord, nid_ord));
    }

    {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tokio::sync::Notify;
        let sbx_cache = SandboxId::new();
        insert_creating_sandbox(pool, sbx_cache, SubstrateKind::Space, None).await?;
        let cache_del_arrived = Arc::new(Notify::new());
        let cache_calls = Arc::new(AtomicUsize::new(0));
        let cache_dir_holder = Arc::new(std::sync::Mutex::new(None::<std::path::PathBuf>));
        let (arr_c, cnt_c, dir_c) = (
            Arc::clone(&cache_del_arrived),
            Arc::clone(&cache_calls),
            Arc::clone(&cache_dir_holder),
        );
        let cache_del_obs: sw::CallObserver = Arc::new(move || {
            let (arr_c, cnt_c, dir_c) =
                (Arc::clone(&arr_c), Arc::clone(&cnt_c), Arc::clone(&dir_c));
            Box::pin(async move {
                let n = cnt_c.fetch_add(1, Ordering::SeqCst) + 1;
                arr_c.notify_one();
                let maybe_dir = (n == 3).then(|| dir_c.lock().unwrap().clone()).flatten();
                if let Some(p) = maybe_dir {
                    let _ = tokio::fs::remove_dir_all(p).await;
                }
            })
        });
        let cache_del_ok = pplx_space_sbx_mgr_client::proto::DeleteResponse {
            deleted_ids: vec![sbx_cache.to_string()],
        };
        let cache_del_seq = SR::Sequence(Arc::from([
            SR::Hang,
            SR::Status(tonic::Status::internal("inspect sandbox cache: EIO")),
            SR::message(&cache_del_ok),
        ]));
        let cache_miss = StateResponse {
            sandboxes: vec![],
            missing_ids: vec![sbx_cache.to_string()],
        };
        let mut cache_cfg = SWC::new([
            ("WorkerApi/DeleteSandbox", cache_del_seq),
            ("WorkerApi/SandboxState", SR::message(&cache_miss)),
        ]);
        cache_cfg
            .observers
            .insert("WorkerApi/DeleteSandbox", cache_del_obs);
        let (w_cache, nid_cache) = reg_w(cache_cfg).await?;
        seed_route_identity(pool, sbx_cache, nid_cache, 1, 1, uuid::Uuid::now_v7()).await?;
        let cache_path = w_cache.sim.fs().sandbox_root(&sbx_cache.to_string())?;
        tokio::fs::create_dir_all(&cache_path).await?;
        *cache_dir_holder.lock().unwrap() = Some(cache_path.clone());
        let slot_cache = Slot::new_paused_for_tests();
        let (r_c1, c_arr) = tokio::join!(
            ord_sub.delete_created_execution(sbx_cache, Some(nid_cache), None, Some(&slot_cache)),
            async {
                tokio::time::timeout(Duration::from_secs(2), cache_del_arrived.notified()).await
            }
        );
        c_arr.expect("worker must receive cache-only DeleteSandbox before timeout");
        assert!(matches!(
            r_c1,
            Err(SubstrateError::NodeDeleteNotAdmitted { .. })
        ));
        assert!(slot_cache.blocks_claim_release() && !slot_cache.is_teardown_confirmed());
        assert!(cache_path.is_dir() && route_identities::get(pool, sbx_cache).await?.is_some());
        let r_c2 = ord_sub
            .delete_created_execution(sbx_cache, Some(nid_cache), None, Some(&slot_cache))
            .await;
        assert!(matches!(
            r_c2,
            Err(SubstrateError::NodeDeleteNotAdmitted { .. })
        ));
        assert!(slot_cache.blocks_claim_release() && !slot_cache.is_teardown_confirmed());
        assert!(cache_path.is_dir() && route_identities::get(pool, sbx_cache).await?.is_some());
        assert_eq!(w_cache.received("WorkerApi/DeleteSandbox").len(), 2);
        assert!(
            ord_sub
                .delete_created_execution(sbx_cache, Some(nid_cache), None, Some(&slot_cache))
                .await?
                && slot_cache.is_teardown_confirmed()
        );
        assert!(!cache_path.exists() && route_identities::get(pool, sbx_cache).await?.is_none());
        assert_eq!(w_cache.received("WorkerApi/DeleteSandbox").len(), 3);
        probe_nodes.push((w_cache, nid_cache));
    }

    let sbx_c = SandboxId::new();
    insert_creating_sandbox(pool, sbx_c, SubstrateKind::Space, None).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET lifecycle = 'deleting' WHERE id = $1"
    ))
    .bind(sbx_c.as_uuid())
    .execute(pool)
    .await?;
    let c1 = sub
        .reserve_direct_activation_route_identity(sbx_c, node_id)
        .await;
    let c2 = sub.advance_direct_activation_route_generation(sbx_c).await;
    let prov =
        pplx_space_direct_store::route_provenance::last_execution_generation(pool, sbx_c).await?;
    assert!(matches!(c1, Err(SubstrateError::Conflict { .. })));
    assert!(matches!(c2, Err(SubstrateError::Conflict { .. })) && prov.is_none());
    drop((probe_nodes, server));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn direct_create_start_refusal_records_placement_when_delete_fails() -> TestResult {
    use pplx_space_node_api_sim::scripted_worker::{
        self as sw, ScriptedReply as SR, ScriptedWorkerConfig as SWC,
    };
    use pplx_space_sbx_mgr_client::proto::{BootMode, CreateResponse, DeleteResponse};

    if !pplx_space_node_api_sim::enter_sim_worker_process() {
        return Ok(());
    }
    let Some(fixture) = postgres_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.pool;
    let actor = pplx_space_substrate::ActorRef::new(
        UserId::new(),
        OrgId::new(),
        Email::parse("direct-refusal@example.com".to_string())?,
    );
    let template = TemplateName::parse("seed")?;
    let template_ref = pplx_space_substrate::TemplateRef {
        template: &template,
        content_hash: Some("hash-seed"),
        boot_mode: CreateBootMode::Cold,
        runtime: "fc",
    };
    let resources = pplx_space_substrate::SandboxResources {
        vcpu: None,
        memory_mib: Some(8192),
        disk_mib: None,
    };
    let env = std::collections::BTreeMap::new();
    let auto_lifecycle = AutoLifecyclePolicy::disabled();
    let network_policy = NetworkPolicyV1::deny_all();
    let refusal = pplx_space_sbx_mgr_client::memory_policy_refusal_status(8192, 4096);

    for (delete_reply, expect_placed) in [
        (
            SR::Status(tonic::Status::unavailable("worker unreachable")),
            true,
        ),
        (SR::message(&DeleteResponse::default()), false),
    ] {
        let sandbox_id = SandboxId::new();
        let node_id = NodeId::new();
        let cfg = SWC::new([
            (
                "WorkerApi/CreateSandbox",
                SR::message(&CreateResponse {
                    sandbox_id: sandbox_id.to_string(),
                    boot_mode_used: BootMode::Cold as i32,
                    ..Default::default()
                }),
            ),
            ("WorkerApi/StartSandbox", SR::Status(refusal.clone())),
            ("WorkerApi/DeleteSandbox", delete_reply),
        ]);
        let worker = sw::start_scripted_worker(cfg).await?;
        insert_ready_worker(
            pool,
            node_id,
            &format!("http://127.0.0.1:{}", worker.port),
            "9.0.0",
        )
        .await?;
        insert_template_inventory(pool, node_id, "seed", "hash-seed", "9.0.0").await?;
        insert_creating_sandbox(pool, sandbox_id, SubstrateKind::Space, None).await?;

        let Err(err) = fixture
            .substrate
            .create_execution(CreateExecutionRequest {
                metric_identity:
                    pplx_space_substrate::metrics::sandbox::api::SandboxApiMetricIdentity::native(
                        "create",
                    ),
                sandbox_id,
                actor: &actor,
                template_ref: &template_ref,
                resources: &resources,
                memory_declared: true,
                env: &env,
                auto_lifecycle: &auto_lifecycle,
                network_policy_override: None,
                network_policy_generation: 1,
                template_network_policy: &network_policy,
                template_network_policy_generation: 1,
                disk_io_limits: Default::default(),
                restore_from: None,
                wait_until_ready: true,
                command_ready_wait: None,
                volume_encryption: false,
                node_pool: None,
                client_id: None,
            })
            .await
        else {
            panic!("oversized memory start refusal must fail create_execution");
        };
        assert!(
            matches!(err, SubstrateError::FailedPrecondition { .. }),
            "expected FailedPrecondition, got {err:?}"
        );
        let row = pplx_space_sandbox_store::get(pool, sandbox_id)
            .await?
            .expect("sandbox row");
        assert_eq!(
            row.active_node_id,
            expect_placed.then_some(node_id),
            "failed compensating delete must record active_node_id; confirmed delete must leave it None"
        );
        sqlx::query("DELETE FROM nodes WHERE id = $1")
            .bind(node_id)
            .execute(pool)
            .await?;
        drop(worker);
    }

    Ok(())
}

mod environment_gate;
mod runtime_evidence;
