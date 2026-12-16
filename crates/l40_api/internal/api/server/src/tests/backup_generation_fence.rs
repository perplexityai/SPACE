//! `BeginArtifactBackup`'s execution-generation fence: a teardown suspend of a
//! runtime the control plane has retired must not register a snapshot.

use super::*;
use proto::authorize_local_copy_cleanup_request::Copy as LocalCopy;

use pplx_space_k8s_ids::PodUid;
use pplx_space_node_api_client::cluster::backup_execution_superseded_generation;
use pplx_space_sandbox_model::{
    AbandonedRestoreRetirement, ExecutionGeneration, SandboxActivationAttemptId, SandboxLifecycle,
    SandboxQuarantineReasonCode, SandboxTransitionTargetState,
};
use pplx_space_sandbox_store::k8s_executions::{activation_fence, claim, materialize, retire};
use pplx_space_sandbox_store::{ingest, pod_tracking, quarantine, restore_lease, row_locks, wake};

async fn run_routed_execution(
    pool: &sqlx::PgPool,
    id: SandboxId,
    home: NodeId,
    capture: LocalArtifactId,
) -> TestResult<proto::AuthorizeLocalCopyCleanupRequest> {
    let route = SandboxActivationAttemptId::from_uuid(Uuid::now_v7());
    claim_execution(pool, id, 1).await?;
    activation_fence::claim_attempt_initializing_route(
        &mut *pool.acquire().await?,
        id,
        1,
        route,
        "started",
        300,
    )
    .await?
    .ok_or("no route")?;
    let pod = pod_uid(id, 1);
    assert!(materialize::record_pod_metadata(pool, id, 1, Some(&pod), Some("10.80.0.40")).await?);
    assert!(materialize::record_node_name(pool, id, &home.to_string()).await?);
    assert_eq!(
        activation_fence::complete_attempt(pool, id, 1, route).await?,
        1
    );
    use pplx_space_node_registration_store::{drain_v2, drain_write};
    let mut tx = pool.begin().await?;
    assert!(
        drain_write::update_drain_columns(
            &mut *tx,
            home,
            drain_write::DrainColumnsUpdate {
                phase: Some("draining"),
                set_started_at: true,
                clear_started_at: false,
                terminate_decrement_capacity: None,
                drain_mode: Some(pplx_space_node_model::NodeDrainMode::Gentle),
            }
        )
        .await?
    );
    drain_v2::start_v2_drain(&mut *tx, home, 0).await?;
    let drain_generation = drain_v2::drain_v2_columns(&mut *tx, home)
        .await?
        .and_then(|n| n.status)
        .ok_or("missing drain")?
        .generation;
    tx.commit().await?;
    Ok(proto::AuthorizeLocalCopyCleanupRequest {
        drain_generation,
        sandbox_id: id.to_string(),
        node_id: home.to_string(),
        execution_generation: 1,
        pod_uid: pod,
        route_activation_id: route.to_string(),
        copy: Some(LocalCopy::SuspendedArtifactId(capture.to_string())),
    })
}

fn admission(
    copy: &proto::AuthorizeLocalCopyCleanupRequest,
) -> proto::CheckExecutionAdmissionRequest {
    proto::CheckExecutionAdmissionRequest {
        sandbox_id: copy.sandbox_id.clone(),
        node_id: copy.node_id.clone(),
        execution_generation: copy.execution_generation,
        pod_uid: copy.pod_uid.clone(),
        route_activation_id: copy.route_activation_id.clone(),
        operation_activation_attempt_id: None,
        resident_wake: false,
    }
}

#[tokio::test]
async fn legacy_wake_admits_only_the_live_adoption_before_acknowledgement() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (id, ip, other_ip, other_node) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let home = node_at(pool, ip).await?;
    let pod = pod_uid(id, 1);
    claim_execution(pool, id, 1).await?;
    assert!(materialize::record_pod_metadata(pool, id, 1, Some(&pod), Some("10.80.0.40")).await?);
    assert!(materialize::record_node_name(pool, id, &home.to_string()).await?);
    let admit = |req| {
        fixture
            .service
            .check_execution_admission(request_from_node(req, ip))
    };
    for ttl in [-1, 300] {
        let attempt = SandboxActivationAttemptId::new();
        let mut tx = pool.begin().await?;
        assert!(row_locks::lock_exists(&mut *tx, id).await?);
        activation_fence::lock_attempt_owner(&mut *tx, id, 1)
            .await?
            .ok_or("missing execution")?;
        activation_fence::claim_attempt_adopting_legacy_route(
            &mut *tx, id, 1, attempt, "started", ttl,
        )
        .await?
        .ok_or("legacy claim refused")?;
        tx.commit().await?;
        let request = proto::CheckExecutionAdmissionRequest {
            sandbox_id: id.to_string(),
            node_id: home.to_string(),
            execution_generation: 1,
            pod_uid: pod.clone(),
            route_activation_id: attempt.to_string(),
            operation_activation_attempt_id: Some(attempt.to_string()),
            resident_wake: true,
        };
        assert!(
            !admit(proto::CheckExecutionAdmissionRequest {
                resident_wake: false,
                ..request.clone()
            })
            .await?
            .into_inner()
            .current
        );
        let mut wrong = [
            request.clone(),
            request.clone(),
            request.clone(),
            request.clone(),
        ];
        wrong[0].pod_uid = "different".into();
        wrong[1].operation_activation_attempt_id = None;
        wrong[2].operation_activation_attempt_id =
            Some(SandboxActivationAttemptId::new().to_string());
        wrong[3].route_activation_id = SandboxActivationAttemptId::new().to_string();
        for other in wrong {
            assert!(!admit(other).await?.into_inner().current);
        }
        assert_eq!(admit(request.clone()).await?.into_inner().current, ttl > 0);
        if ttl > 0 {
            fixture
                .service
                .check_execution_admission(request_from_node(request.clone(), other_ip))
                .await
                .expect_err("a caller cannot borrow the resident's worker identity");
            let mut foreign = request.clone();
            foreign.node_id = other_node.to_string();
            assert!(
                !fixture
                    .service
                    .check_execution_admission(request_from_node(foreign, other_ip))
                    .await?
                    .into_inner()
                    .current
            );
            // Only the acknowledgement publishes the route. A successful
            // admission has not spent the null-route CAS.
            assert_eq!(
                activation_fence::publish_acknowledged_legacy_route(pool, id, 1, attempt, &pod,)
                    .await?,
                Some(attempt.as_uuid())
            );
            assert!(admit(request.clone()).await?.into_inner().current);
            assert!(retire::finish_generation_attempt(pool, id, 1, attempt, "replaced").await?);
            assert!(!admit(request).await?.into_inner().current);
        }
    }
    Ok(())
}

#[tokio::test]
async fn initialization_requires_exact_retirement_or_no_placement_owner() -> TestResult {
    use pplx_space_public_api::OperationKind;
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (id, ip, _, other) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let home = node_at(pool, ip).await?;
    let mut copy = run_routed_execution(pool, id, home, LocalArtifactId::new()).await?;
    copy.copy = Some(LocalCopy::CreatedInitialization(true));
    let ask = |req| {
        fixture
            .service
            .authorize_local_copy_cleanup(request_from_node(req, ip))
    };
    assert!(!ask(copy.clone()).await?.into_inner().authorized);
    let mut tx = pool.begin().await?;
    assert!(row_locks::lock_exists(&mut *tx, id).await?);
    assert!(retire::finish_generation(&mut *tx, id, 1, "replaced").await?);
    assert!(
        quarantine::converge_activation_rollback(
            &mut *tx,
            home,
            id,
            SandboxTransitionTargetState::Created,
            false,
        )
        .await?
    );
    tx.commit().await?;
    // Retirement cannot remove a placement still targeting this worker.
    assert!(!ask(copy.clone()).await?.into_inner().authorized);
    let mut tx = pool.begin().await?;
    assert!(row_locks::lock_exists(&mut *tx, id).await?);
    assert!(pod_tracking::unplace_after_pod_teardown(&mut *tx, id).await?);
    tx.commit().await?;
    assert!(ask(copy.clone()).await?.into_inner().authorized);
    assert_eq!(sandbox_row(pool, id).await?.lifecycle, "created");
    let mut wrong = copy.clone();
    wrong.route_activation_id = SandboxActivationAttemptId::new().to_string();
    assert!(!ask(wrong).await?.into_inner().authorized);
    place_sandbox_on_node(pool, id, other).await?;
    claim_execution(pool, id, 2).await?;
    assert!(!ask(copy.clone()).await?.into_inner().authorized);
    let next = SandboxActivationAttemptId::new();
    activation_fence::claim_attempt_initializing_route(
        &mut *pool.acquire().await?,
        id,
        2,
        next,
        "started",
        300,
    )
    .await?
    .ok_or("missing successor")?;
    assert!(
        materialize::record_pod_metadata(pool, id, 2, Some(&pod_uid(id, 2)), Some("10.80.0.41"))
            .await?
    );
    assert!(materialize::record_node_name(pool, id, &other.to_string()).await?);
    assert_eq!(
        activation_fence::complete_attempt(pool, id, 2, next).await?,
        1
    );
    assert!(ask(copy.clone()).await?.into_inner().authorized);
    assert_eq!(sandbox_row(pool, id).await?.active_node_id, Some(other));
    assert!(newest_execution(pool, id).await?.active);

    // Public create admission and pool reservation can both precede
    // insertion of the logical sandbox.
    for state in ["queued", "running", "succeeded", "pool"] {
        let missing = SandboxId::new();
        copy.sandbox_id = missing.to_string();
        assert!(ask(copy.clone()).await?.into_inner().authorized);
        if state == "pool" {
            reserve_test_pool_slot(&fixture, missing).await?;
        } else {
            super::activating_routes::record_operation(
                pool,
                missing,
                OperationKind::CreateSandbox,
                state,
            )
            .await?;
        }
        assert_eq!(
            ask(copy.clone()).await?.into_inner().authorized,
            state == "succeeded",
            "{state}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn only_the_exact_retired_route_releases_its_unregistered_capture_or_download() -> TestResult
{
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let service = &fixture.service;
    let (id, ip, other, _) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let home = node_at(pool, ip).await?;
    let refused = LocalArtifactId::new();
    let mut copy = run_routed_execution(pool, id, home, refused).await?;
    copy.copy = Some(LocalCopy::RefusedArtifactId(refused.to_string()));
    let ask = |req| service.authorize_local_copy_cleanup(request_from_node(req, ip));
    let admit = |req| service.check_execution_admission(request_from_node(req, ip));
    let download = proto::AuthorizeLocalCopyCleanupRequest {
        pod_uid: String::new(),
        copy: Some(LocalCopy::TransferScopeId(
            pplx_space_snapshot_model::TransferScopeId::new().to_string(),
        )),
        ..copy.clone()
    };
    assert!(admit(admission(&copy)).await?.into_inner().current);
    let mut conflicting = admission(&copy);
    conflicting.operation_activation_attempt_id =
        Some(SandboxActivationAttemptId::new().to_string());
    assert!(!admit(conflicting).await?.into_inner().current);
    let pod = PodUid::parse(&copy.pod_uid)?;
    let lookup = |uid| {
        pplx_space_sandbox_store::k8s_executions::retired_copy_pod(
            pool,
            id,
            ExecutionGeneration::new(1).unwrap(),
            home,
            uid,
            copy.route_activation_id.parse().unwrap(),
            "space",
        )
    };
    assert_eq!(lookup(&pod).await?, None);
    assert!(!ask(copy.clone()).await?.into_inner().authorized);
    assert!(!ask(download.clone()).await?.into_inner().authorized);
    let mut mismatches = [copy.clone(), copy.clone(), copy.clone()];
    mismatches[0].pod_uid = "different".into();
    mismatches[1].route_activation_id = SandboxActivationAttemptId::new().to_string();
    mismatches[2].execution_generation += 1;
    for wrong in &mismatches {
        assert!(!admit(admission(wrong)).await?.into_inner().current);
    }
    let registered = LocalArtifactId::new();
    begin_teardown_backup_of(service, ip, id, registered, SnapshotId::new(), 1).await?;
    let attempt = SandboxActivationAttemptId::new();
    let mut tx = pool.begin().await?;
    assert!(row_locks::lock_exists(&mut *tx, id).await?);
    activation_fence::lock_attempt_owner(&mut *tx, id, 1)
        .await?
        .ok_or("missing owner")?;
    activation_fence::claim_attempt_with_published_route(&mut *tx, id, 1, attempt, "started", 300)
        .await?
        .ok_or("missing attempt")?;
    assert!(pplx_space_sandbox_store::k8s_executions::quarantine_rollback::retire_rolled_back_execution(
        &mut *tx, id, 1, "replaced", attempt
    ).await?);
    assert!(
        quarantine::converge_activation_rollback(
            &mut *tx,
            home,
            id,
            SandboxTransitionTargetState::Created,
            false
        )
        .await?
    );
    tx.commit().await?;
    assert!(!admit(admission(&copy)).await?.into_inner().current);
    assert!(lookup(&pod).await?.is_some());
    assert!(lookup(&PodUid::parse("other")?).await?.is_none());
    // Neither replacement nor an absent parent authorizes a request
    // without the explicit copy kind and its corresponding proof.
    let mut unbacked = copy.clone();
    unbacked.copy = None;
    assert_eq!(
        ask(unbacked.clone()).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    unbacked.sandbox_id = SandboxId::new().to_string();
    assert!(!admit(admission(&unbacked)).await?.into_inner().current);
    assert_eq!(
        ask(unbacked).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert!(ask(copy.clone()).await?.into_inner().authorized);
    let mut stale = copy.clone();
    stale.drain_generation += 1;
    assert!(!ask(stale).await?.into_inner().authorized);
    let error = begin_teardown_backup_of(service, ip, id, refused, SnapshotId::new(), 1)
        .await
        .expect_err("the first-registration fence must refuse the capture");
    assert_superseded_refusal(&error, 1);
    for wrong in mismatches {
        let held = ask(wrong).await?.into_inner();
        assert!(!held.authorized && !held.refusal.is_empty());
    }
    assert!(ask(download.clone()).await?.into_inner().authorized);
    let wrong = proto::AuthorizeLocalCopyCleanupRequest {
        route_activation_id: attempt.to_string(),
        ..download
    };
    assert!(!ask(wrong).await?.into_inner().authorized);
    service
        .authorize_local_copy_cleanup(request_from_node(copy.clone(), other))
        .await
        .expect_err("wrong worker");
    let mut backed = copy.clone();
    backed.copy = Some(LocalCopy::RefusedArtifactId(registered.to_string()));
    assert!(!ask(backed).await?.into_inner().authorized);
    claim_execution(pool, id, 2).await?;
    assert!(!ask(copy).await?.into_inner().authorized);
    Ok(())
}

#[tokio::test]
async fn a_pool_reservation_keeps_the_lagging_projection_and_its_copy() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let service = &fixture.service;
    let (id, ip, _, _) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let home = node_at(pool, ip).await?;
    let capture = LocalArtifactId::new();
    let request = run_routed_execution(pool, id, home, capture).await?;
    let attempt = SnapshotId::new();
    begin_teardown_backup_of(service, ip, id, capture, attempt, 1).await?;
    finalize_artifact_backup_reporting_suspend(service, ip, attempt, true).await?;
    reserve_test_pool_slot(&fixture, id).await?;
    assert!(
        !service
            .authorize_local_copy_cleanup(request_from_node(request, ip))
            .await?
            .into_inner()
            .authorized
    );
    assert!(newest_execution(pool, id).await?.active);
    assert_eq!(sandbox_row(pool, id).await?.active_node_id, Some(home));
    Ok(())
}

#[tokio::test]
async fn suspend_disposal_revokes_the_lagging_started_execution_before_reply() -> TestResult {
    use pplx_space_sandbox_store::restore_pin::restore_pin_state;
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let service = &fixture.service;
    let (id, ip, _, _) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let home = node_at(pool, ip).await?;
    let capture = LocalArtifactId::new();
    let request = run_routed_execution(pool, id, home, capture).await?;
    let attempt = SnapshotId::new();
    begin_teardown_backup_of(service, ip, id, capture, attempt, 1).await?;
    // The transfer beats local completion. Only the worker, after it has
    // committed MarkSuspended, can attest the handoff.
    finalize_artifact_backup_reporting_suspend(service, ip, attempt, true).await?;
    assert_eq!(
        restore_pin_state(pool, id).await?.unwrap().pinned_artifact,
        None
    );
    assert!(
        service
            .authorize_local_copy_cleanup(request_from_node(request.clone(), ip))
            .await?
            .into_inner()
            .authorized
    );
    let row = sandbox_row(pool, id).await?;
    assert_eq!(row.lifecycle, "suspended");
    assert_eq!(row.active_node_id, None);
    assert!(!newest_execution(pool, id).await?.active);
    assert!(
        !service
            .check_execution_admission(request_from_node(admission(&request), ip))
            .await?
            .into_inner()
            .current
    );
    assert!(
        service
            .authorize_local_copy_cleanup(request_from_node(request, ip))
            .await?
            .into_inner()
            .authorized
    );
    assert_eq!(
        restore_pin_state(pool, id).await?.unwrap().pinned_artifact,
        Some(capture)
    );
    Ok(())
}

#[tokio::test]
async fn staged_suspend_after_retirement_needs_the_workers_exact_handoff() -> TestResult {
    use pplx_space_sandbox_store::restore_pin::restore_pin_state;
    use pplx_space_sandbox_store::restore_source::{
        RestoreSourceMode, RestoreSourcePlacement, RestoreSourceSelection, select_restore_source,
    };
    use pplx_space_sbx_mgr_client::proto::{ArtifactKind, ArtifactOrigin};
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let service = &fixture.service;
    let (id, ip, other, _) = seed_sandbox_on_source_of_two_nodes(pool).await?;
    let home = node_at(pool, ip).await?;
    let capture = LocalArtifactId::new();
    let request = run_routed_execution(pool, id, home, capture).await?;
    let old = SnapshotId::new();
    let legacy = LocalArtifactId::new();
    begin_artifact_backup_from_node(
        service,
        ip,
        id,
        legacy,
        old,
        ArtifactKind::Full,
        ArtifactOrigin::Suspend,
    )
    .await?;
    finalize_artifact_backup_from_node(service, ip, old).await?;
    let execution = newest_execution(pool, id).await?;
    assert_eq!(
        (execution.active, execution.state.as_str()),
        (false, "suspended")
    );

    let attempt = SnapshotId::new();
    begin_teardown_backup_of(service, ip, id, capture, attempt, 1).await?;
    let ask = |req| service.authorize_local_copy_cleanup(request_from_node(req, ip));
    assert!(!ask(request.clone()).await?.into_inner().authorized);
    let mut no_capture = request.clone();
    no_capture.copy = None;
    assert_eq!(
        ask(no_capture).await.unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    finalize_artifact_backup_from_node(service, ip, attempt).await?;
    finalize_artifact_backup_from_node(service, ip, attempt).await?;
    let select = || {
        select_restore_source(
            pool,
            id,
            RestoreSourceMode::NodeLookup,
            RestoreSourcePlacement::Any,
        )
    };
    assert_eq!(select().await?, RestoreSourceSelection::Unordered);
    assert_eq!(
        service
            .authorize_local_copy_cleanup(request_from_node(request.clone(), other))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    for wrong in [
        proto::AuthorizeLocalCopyCleanupRequest {
            copy: Some(LocalCopy::SuspendedArtifactId(legacy.to_string())),
            ..request.clone()
        },
        proto::AuthorizeLocalCopyCleanupRequest {
            execution_generation: 2,
            ..request.clone()
        },
        proto::AuthorizeLocalCopyCleanupRequest {
            pod_uid: "different".into(),
            ..request.clone()
        },
        proto::AuthorizeLocalCopyCleanupRequest {
            route_activation_id: Uuid::now_v7().to_string(),
            ..request.clone()
        },
    ] {
        assert!(!ask(wrong).await?.into_inner().authorized);
    }
    assert_eq!(
        restore_pin_state(pool, id).await?.unwrap().pinned_artifact,
        None
    );
    // Lose the reply after commit. Neither replay nor the handoff changes placement.
    for _ in 0..2 {
        assert!(ask(request.clone()).await?.into_inner().authorized);
        let row = sandbox_row(pool, id).await?;
        assert_eq!((row.active_node_id, row.target_node_id), (None, Some(home)));
        assert_eq!(row.lifecycle, "suspended");
        assert!(
            matches!(select().await?, RestoreSourceSelection::Selected(source) if source.snapshot_id == attempt)
        );
    }
    assert_eq!(stored_snapshot(pool, old).await?.generation(), None);
    claim_execution(pool, id, 2).await?;
    assert!(!ask(request).await?.into_inner().authorized);
    Ok(())
}

fn teardown_backup_request(
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    backup_attempt_id: SnapshotId,
    execution_generation: i64,
) -> BeginArtifactBackupRequest {
    BeginArtifactBackupRequest {
        sandbox_id: sandbox_id.to_string(),
        local_artifact_id: local_artifact_id.to_string(),
        artifact_kind: pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32,
        backup_attempt_id: backup_attempt_id.to_string(),
        storage_uri: test_storage_uri(sandbox_id, backup_attempt_id),
        artifact_origin: pplx_space_sbx_mgr_client::proto::ArtifactOrigin::Suspend as i32,
        snapshot_name: None,
        execution: Some(test_snapshot_execution()),
        capture_host_cpu: None,
        execution_generation: Some(execution_generation),
        execution_generation_names_capture: true,
        fence_verdict_only: false,
    }
}

async fn begin_teardown_backup(
    service: &ClusterApiService,
    node_ip: std::net::IpAddr,
    sandbox_id: SandboxId,
    backup_attempt_id: SnapshotId,
    execution_generation: i64,
) -> Result<(), tonic::Status> {
    begin_teardown_backup_of(
        service,
        node_ip,
        sandbox_id,
        LocalArtifactId::new(),
        backup_attempt_id,
        execution_generation,
    )
    .await
}

/// [`begin_teardown_backup`] of the given local artifact.
async fn begin_teardown_backup_of(
    service: &ClusterApiService,
    node_ip: std::net::IpAddr,
    sandbox_id: SandboxId,
    local_artifact_id: LocalArtifactId,
    backup_attempt_id: SnapshotId,
    execution_generation: i64,
) -> Result<(), tonic::Status> {
    service
        .begin_artifact_backup(request_from_node(
            teardown_backup_request(
                sandbox_id,
                local_artifact_id,
                backup_attempt_id,
                execution_generation,
            ),
            node_ip,
        ))
        .await
        .map(|_| ())
}

/// The one live node registered at `address`, such as a node
/// `seed_sandbox_on_source_node` registered.
pub(super) async fn node_at(pool: &sqlx::PgPool, address: std::net::IpAddr) -> TestResult<NodeId> {
    match pplx_space_node_registration_store::lookup::live_nodes_at_address(pool, address)
        .await?
        .as_slice()
    {
        [node_id] => Ok(*node_id),
        nodes => Err(format!("expected one node at {address}, found {nodes:?}").into()),
    }
}

/// Claim `generation` as the sandbox's active `creating` execution, as the
/// substrate's execution claim inserts it.
async fn claim_execution(
    executor: impl pplx_space_postgres_pool::Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult {
    claim::insert_creating_claim(
        executor,
        sandbox_id,
        generation,
        &format!("space-sbx-{}-g{generation}", sandbox_id.as_uuid().simple()),
        "space",
    )
    .await?
    .ok_or("the execution claim conflicted")?;
    Ok(())
}

/// The pod UID [`run_execution`] records for `generation`.
fn pod_uid(sandbox_id: SandboxId, generation: i64) -> String {
    format!("pod-{}-g{generation}", sandbox_id.as_uuid().simple())
}

/// Claim `generation` and record its pod's UID and IP, which moves the
/// active execution to `running`, as the pod's materialization does.
async fn run_execution(pool: &sqlx::PgPool, sandbox_id: SandboxId, generation: i64) -> TestResult {
    claim_execution(pool, sandbox_id, generation).await?;
    materialize::record_pod_metadata(
        pool,
        sandbox_id,
        generation,
        Some(&pod_uid(sandbox_id, generation)),
        Some("10.80.0.40"),
    )
    .await?
    .then_some(())
    .ok_or("the claimed execution recorded no pod")?;
    Ok(())
}

/// Claim `generation` and retire it as `state` before it creates a pod.
async fn retired_execution(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    generation: i64,
    state: &str,
) -> TestResult {
    claim_execution(pool, sandbox_id, generation).await?;
    retire::finish_generation(pool, sandbox_id, generation, state)
        .await?
        .then_some(())
        .ok_or("no active execution at that generation")?;
    Ok(())
}

/// The suspended row a rolled-back restore leaves: the VM's source node is
/// still `target_node_id`, so the node check alone admits it.
async fn suspend_on_source_node(
    pool: &sqlx::PgPool,
    sandbox_id: SandboxId,
    source_ip: std::net::IpAddr,
) -> TestResult {
    let node_id = node_at(pool, source_ip).await?;
    quarantine::converge_activation_rollback(
        &mut *pool.acquire().await?,
        node_id,
        sandbox_id,
        SandboxTransitionTargetState::Suspended,
        true,
    )
    .await?
    .then_some(())
    .ok_or("the rollback didn't converge the row")?;
    Ok(())
}

async fn retire_execution(
    executor: impl pplx_space_postgres_pool::Executor<'_>,
    sandbox_id: SandboxId,
    generation: i64,
) -> TestResult {
    retire::finish_generation(executor, sandbox_id, generation, "replaced")
        .await?
        .then_some(())
        .ok_or("no active execution at that generation")?;
    Ok(())
}

fn assert_superseded_refusal(error: &tonic::Status, generation: i64) {
    assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
    assert_eq!(
        backup_execution_superseded_generation(error).map(ExecutionGeneration::get),
        Some(generation),
        "the refusal must name the retired generation: {error:?}"
    );
}

/// A restore claimed generation 2, was rolled back (the claim retired as
/// `replaced`, the row reverted to `suspended`), and its stale pod later bound
/// on the source node. The GC reaps that pod, and the teardown suspend tries to
/// register the orphan VM's state. It must not become a snapshot the next
/// restore of this markerless row would select.
#[tokio::test(flavor = "current_thread")]
async fn row_reverted_reap_cannot_register_a_teardown_snapshot() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    retired_execution(pool, sandbox_id, 1, "suspended").await?;
    retired_execution(pool, sandbox_id, 2, "replaced").await?;
    suspend_on_source_node(pool, sandbox_id, source_ip).await?;

    let backup_attempt_id = SnapshotId::new();
    let error = begin_teardown_backup(
        &fixture.service,
        source_ip,
        sandbox_id,
        backup_attempt_id,
        2,
    )
    .await
    .expect_err("a retired execution's teardown suspend must not register a snapshot");
    assert_superseded_refusal(&error, 2);
    assert_eq!(snapshot_row_count(pool, backup_attempt_id).await?, 0);
    Ok(())
}

/// An older generation's teardown is refused once a newer execution is active,
/// even before that one has a pod and on the node that runs it. The older row
/// is retired as `forgotten`, so only the newer execution can refuse it.
#[tokio::test(flavor = "current_thread")]
async fn teardown_backup_below_the_active_generation_is_refused() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    retired_execution(pool, sandbox_id, 1, "forgotten").await?;
    claim_execution(pool, sandbox_id, 2).await?;

    let stale_attempt = SnapshotId::new();
    let error = begin_teardown_backup(&fixture.service, source_ip, sandbox_id, stale_attempt, 1)
        .await
        .expect_err("a superseded generation must not register a snapshot");
    assert_superseded_refusal(&error, 1);
    assert_eq!(snapshot_row_count(pool, stale_attempt).await?, 0);

    let current_attempt = SnapshotId::new();
    begin_teardown_backup(&fixture.service, source_ip, sandbox_id, current_attempt, 2).await?;
    assert_eq!(snapshot_state(pool, current_attempt).await?, "creating");
    Ok(())
}

/// The fence admits the API's own generation-bound suspend, which keeps its
/// execution active until the snapshot is durable, and a replay of that attempt
/// after the execution retires: the registered row is already the record.
#[tokio::test(flavor = "current_thread")]
async fn teardown_backup_of_the_active_generation_registers_and_replays() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 3).await?;
    pplx_space_sandbox_store::suspend::claim(
        pool,
        sandbox_id,
        ExecutionGeneration::new(3)?,
        &PodUid::parse(pod_uid(sandbox_id, 3))?,
        SandboxLifecycle::Started,
    )
    .await?
    .then_some(())
    .ok_or("the suspend claim didn't flip the row")?;

    let backup_attempt_id = SnapshotId::new();
    let request = teardown_backup_request(sandbox_id, LocalArtifactId::new(), backup_attempt_id, 3);
    fixture
        .service
        .begin_artifact_backup(request_from_node(request.clone(), source_ip))
        .await?;
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "creating");

    retire_execution(pool, sandbox_id, 3).await?;
    fixture
        .service
        .begin_artifact_backup(request_from_node(request, source_ip))
        .await?;
    finalize_artifact_backup_from_node(&fixture.service, source_ip, backup_attempt_id).await?;
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "ready");
    Ok(())
}

/// A retire that commits while Begin waits on the execution row wins: Begin
/// re-reads the retired row and refuses rather than registering against the
/// version it first saw.
#[tokio::test(flavor = "current_thread")]
async fn teardown_backup_racing_a_retire_sees_the_retired_execution() -> TestResult {
    let Some(fixture) = cluster_fixture_with_max_connections(5).await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    claim_execution(pool, sandbox_id, 4).await?;

    let mut retire = pool.begin().await?;
    retire_execution(&mut *retire, sandbox_id, 4).await?;

    let backup_attempt_id = SnapshotId::new();
    let begin = begin_teardown_backup(
        &fixture.service,
        source_ip,
        sandbox_id,
        backup_attempt_id,
        4,
    );
    let commit = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let waiting: i64 = sqlx::query_scalar(sql!(
                "SELECT COUNT(*) FROM pg_stat_activity
                  WHERE wait_event_type = 'Lock'
                    AND query LIKE '%FROM sandbox_k8s_executions%'"
            ))
            .fetch_one(pool)
            .await?;
            if waiting > 0 {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                return Err("Begin never blocked on the execution row".into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        retire.commit().await?;
        TestResult::Ok(())
    };
    let (begin, commit) = tokio::join!(begin, commit);
    commit?;

    let error = begin.expect_err("Begin must observe the committed retire");
    assert_superseded_refusal(&error, 4);
    assert_eq!(snapshot_row_count(pool, backup_attempt_id).await?, 0);
    Ok(())
}

/// A newer execution inserted while Begin is registering can't slip past the
/// fence. The inserter holds the sandbox row `FOR UPDATE`, as every execution
/// insert does, so the snapshot insert's foreign-key check waits on it, and
/// the fence then reads the committed newer execution.
#[tokio::test(flavor = "current_thread")]
async fn teardown_backup_racing_a_newer_execution_sees_it() -> TestResult {
    let Some(fixture) = cluster_fixture_with_max_connections(5).await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    claim_execution(pool, sandbox_id, 4).await?;

    // The substrate's claim of a newer execution: lock the sandbox row, retire
    // the current execution for a reason the own-row check doesn't refuse, and
    // insert its successor.
    let mut claim = pool.begin().await?;
    pplx_space_sandbox_store::row_locks::lock_exists(&mut *claim, sandbox_id)
        .await?
        .then_some(())
        .ok_or("no sandbox row to lock")?;
    retire::finish_generation(&mut *claim, sandbox_id, 4, "suspended")
        .await?
        .then_some(())
        .ok_or("no active execution at generation 4")?;
    claim_execution(&mut *claim, sandbox_id, 5).await?;

    let backup_attempt_id = SnapshotId::new();
    let begin = begin_teardown_backup(
        &fixture.service,
        source_ip,
        sandbox_id,
        backup_attempt_id,
        4,
    );
    let commit = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let waiting: i64 = sqlx::query_scalar(sql!(
                "SELECT COUNT(*) FROM pg_stat_activity
                  WHERE wait_event_type = 'Lock'
                    AND query LIKE '%INSERT INTO snapshots%'"
            ))
            .fetch_one(pool)
            .await?;
            if waiting > 0 {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                return Err("Begin never blocked on the sandbox row".into());
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        claim.commit().await?;
        TestResult::Ok(())
    };
    let (begin, commit) = tokio::join!(begin, commit);
    commit?;

    let error = begin.expect_err("Begin must observe the committed newer execution");
    assert_superseded_refusal(&error, 4);
    assert_eq!(snapshot_row_count(pool, backup_attempt_id).await?, 0);
    Ok(())
}

/// A fresh attempt for bytes the control plane already admitted is a retry of
/// a capture taken while its execution was current, which started recovery
/// may be restoring from: it registers even after that execution is
/// superseded. A capture never admitted is still refused.
#[tokio::test(flavor = "current_thread")]
async fn retry_of_an_admitted_capture_registers_after_its_execution_is_superseded() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 4).await?;

    let captured = LocalArtifactId::new();
    let admitted = SnapshotId::new();
    begin_teardown_backup_of(
        &fixture.service,
        source_ip,
        sandbox_id,
        captured,
        admitted,
        4,
    )
    .await?;
    snapshot_store::upload::finalize_attempt(pool, admitted, SnapshotState::Failed, None, None)
        .await?
        .ok_or("the admitted attempt is not open")?;
    // Started recovery's handoff: the current execution is replaced and its
    // successor claimed.
    retire_execution(pool, sandbox_id, 4).await?;
    claim_execution(pool, sandbox_id, 5).await?;
    (pplx_space_sandbox_store::k8s_executions::started_recovery::hand_off_to_successor(
        pool, sandbox_id, 5, None, None, 60,
    )
    .await?
        == 1)
        .then_some(())
        .ok_or("the successor isn't a creating claim")?;

    let retry = SnapshotId::new();
    begin_teardown_backup_of(&fixture.service, source_ip, sandbox_id, captured, retry, 4).await?;
    assert_eq!(snapshot_state(pool, retry).await?, "creating");

    let never_admitted = SnapshotId::new();
    let error = begin_teardown_backup(&fixture.service, source_ip, sandbox_id, never_admitted, 4)
        .await
        .expect_err("a capture never admitted stays refused");
    assert_superseded_refusal(&error, 4);
    assert_eq!(snapshot_row_count(pool, never_admitted).await?, 0);
    Ok(())
}

/// A registration without a generation, as an sbx-mgr that predates the
/// fence sends, isn't fenced: the same capture that registers without one is
/// refused when it names its superseded generation.
#[tokio::test(flavor = "current_thread")]
async fn registration_without_a_generation_is_not_fenced() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    retired_execution(pool, sandbox_id, 1, "replaced").await?;
    run_execution(pool, sandbox_id, 2).await?;

    let fenced = SnapshotId::new();
    let error = begin_teardown_backup(&fixture.service, source_ip, sandbox_id, fenced, 1)
        .await
        .expect_err("the superseded generation is fenced when named");
    assert_superseded_refusal(&error, 1);

    let backup_attempt_id = SnapshotId::new();
    let mut request =
        teardown_backup_request(sandbox_id, LocalArtifactId::new(), backup_attempt_id, 1);
    request.execution_generation = None;
    fixture
        .service
        .begin_artifact_backup(request_from_node(request, source_ip))
        .await?;
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "creating");
    Ok(())
}

/// A generation that isn't positive names no execution, so the request is
/// malformed rather than fenced.
#[tokio::test(flavor = "current_thread")]
async fn non_positive_generation_is_invalid() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 1).await?;

    for generation in [0, -1] {
        let backup_attempt_id = SnapshotId::new();
        let error = fixture
            .service
            .begin_artifact_backup(request_from_node(
                teardown_backup_request(
                    sandbox_id,
                    LocalArtifactId::new(),
                    backup_attempt_id,
                    generation,
                ),
                source_ip,
            ))
            .await
            .expect_err("a non-positive generation is refused");
        assert_eq!(error.code(), Code::InvalidArgument, "{generation}: {error}");
        assert!(error.message().contains("execution_generation"), "{error}");
        assert_eq!(snapshot_row_count(pool, backup_attempt_id).await?, 0);
    }
    Ok(())
}

/// A stale runtime can sit on a node the sandbox has since left. Its retired
/// generation still gets the superseded refusal, not a permission refusal, so
/// that node releases it; an active generation still needs the source node.
#[tokio::test(flavor = "current_thread")]
async fn retired_teardown_off_the_source_node_is_told_it_was_superseded() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, _, other_ip) = seed_sandbox_on_source_node(pool).await?;
    retired_execution(pool, sandbox_id, 1, "forgotten").await?;
    run_execution(pool, sandbox_id, 2).await?;

    let stale_attempt = SnapshotId::new();
    let error = begin_teardown_backup(&fixture.service, other_ip, sandbox_id, stale_attempt, 1)
        .await
        .expect_err("a retired generation must not register from any node");
    assert_superseded_refusal(&error, 1);
    assert_eq!(snapshot_row_count(pool, stale_attempt).await?, 0);

    let active_attempt = SnapshotId::new();
    let error = begin_teardown_backup(&fixture.service, other_ip, sandbox_id, active_attempt, 2)
        .await
        .expect_err("the active generation registers only from the source node");
    assert_eq!(error.code(), Code::PermissionDenied, "{error}");
    assert_eq!(snapshot_row_count(pool, active_attempt).await?, 0);
    Ok(())
}

/// Only a retirement that proves the runtime superseded refuses the backup. An
/// execution the control plane gave up on for another reason, with nothing
/// newer, still registers its capture: it may be the sandbox's latest state.
#[tokio::test(flavor = "current_thread")]
async fn retired_execution_without_a_successor_still_registers() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    retired_execution(pool, sandbox_id, 5, "forgotten").await?;

    let backup_attempt_id = SnapshotId::new();
    begin_teardown_backup(
        &fixture.service,
        source_ip,
        sandbox_id,
        backup_attempt_id,
        5,
    )
    .await?;
    assert_eq!(snapshot_state(pool, backup_attempt_id).await?, "creating");
    Ok(())
}

/// A newer claim abandoned before it materialized a pod never ran, so it
/// doesn't supersede the execution below it. One that materialized does, even
/// after it retired: by its `pod_uid` alone while the materialization record
/// is unset (a row from before the record), and by the record once its
/// `pod_uid` is cleared, as pod re-materialization and failed-recovery pod
/// absence clear it after the pod may have run.
#[tokio::test(flavor = "current_thread")]
async fn only_a_newer_execution_that_ran_supersedes() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    retired_execution(pool, sandbox_id, 5, "forgotten").await?;
    retired_execution(pool, sandbox_id, 6, "replaced").await?;

    let admitted = SnapshotId::new();
    begin_teardown_backup(&fixture.service, source_ip, sandbox_id, admitted, 5).await?;
    assert_eq!(snapshot_state(pool, admitted).await?, "creating");

    // Each case is its own sandbox on the same node, so one case's execution
    // can't supersede in the other.
    let source_node = node_at(pool, source_ip).await?;
    for (case, recorded_before_the_record) in [
        ("a recorded pod UID with no materialization record", true),
        ("a materialization record whose pod UID was cleared", false),
    ] {
        let sandbox_id = SandboxId::new();
        seed_active_k8s_sandbox(pool, sandbox_id, source_node).await?;
        retired_execution(pool, sandbox_id, 5, "forgotten").await?;
        if recorded_before_the_record {
            // The execution store before `pod_materialized_at` existed
            // recorded a pod UID without stamping it.
            retired_execution(pool, sandbox_id, 6, "replaced").await?;
            pplx_space_sandbox_test_fixtures::other_release::generation_6_pod_uid_recorded_unstamped(
                pool, sandbox_id,
            )
            .await?;
        } else {
            // The pod is recorded, then the claim is reset to `creating`,
            // which clears the UID and keeps the record, and abandoned.
            claim_execution(pool, sandbox_id, 6).await?;
            materialize::record_pod_metadata(
                pool,
                sandbox_id,
                6,
                Some(&pod_uid(sandbox_id, 6)),
                None,
            )
            .await?
            .then_some(())
            .ok_or("the claim recorded no pod")?;
            claim::reset_to_creating(pool, sandbox_id, 6, None)
                .await?
                .then_some(())
                .ok_or("the claim wasn't reset")?;
            retire::abandon_unmaterialized_create_claim(pool, sandbox_id, 6, None)
                .await?
                .then_some(())
                .ok_or("the reset claim wasn't abandoned")?;
        }
        let refused = SnapshotId::new();
        let error = begin_teardown_backup(&fixture.service, source_ip, sandbox_id, refused, 5)
            .await
            .expect_err(case);
        assert_superseded_refusal(&error, 5);
        assert_eq!(snapshot_row_count(pool, refused).await?, 0, "{case}");
    }
    Ok(())
}

/// The last execution of a sandbox, retired as `forgotten` with nothing
/// newer, left the row `suspended` on no node. Its capture can't register,
/// but it isn't superseded either: it may hold writes newer than the ready
/// snapshot the sandbox is durably restorable from. So it gets the plain
/// source-node refusal, which keeps it on the node, and not the verdict that
/// would have the node discard it.
#[tokio::test(flavor = "current_thread")]
async fn last_execution_on_no_node_keeps_its_capture() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 1).await?;
    let earlier = SnapshotId::new();
    begin_teardown_backup(&fixture.service, source_ip, sandbox_id, earlier, 1).await?;
    // The node didn't commit the suspend that captured it, so the execution
    // stays active.
    finalize_artifact_backup_reporting_suspend(&fixture.service, source_ip, earlier, true).await?;
    // The substrate forgets the pod's tracking: it retires the execution as
    // `forgotten`, unplaces the row keeping its placement clock, and, with
    // nothing left running, recovers the `started` row to `suspended`.
    let mut forget = pool.begin().await?;
    row_locks::lock_exists(&mut *forget, sandbox_id)
        .await?
        .then_some(())
        .ok_or("no sandbox row to lock")?;
    retire::finish_active(&mut *forget, sandbox_id, "forgotten")
        .await?
        .then_some(())
        .ok_or("no active execution to forget")?;
    pod_tracking::unplace_after_pod_teardown_preserving_placement_clock(&mut *forget, sandbox_id)
        .await?
        .then_some(())
        .ok_or("the row wasn't unplaced")?;
    pod_tracking::recover_started_after_execution_retired(&mut *forget, sandbox_id)
        .await?
        .then_some(())
        .ok_or("the row wasn't recovered to suspended")?;
    forget.commit().await?;
    assert!(
        pplx_space_sandbox_store::durably_restorable(pool, sandbox_id).await?,
        "the earlier snapshot makes the sandbox restorable without the capture"
    );

    let later = SnapshotId::new();
    let error = begin_teardown_backup(&fixture.service, source_ip, sandbox_id, later, 1)
        .await
        .expect_err("a capture with no source node can't register");
    assert_eq!(error.code(), Code::FailedPrecondition, "{error}");
    assert_eq!(
        backup_execution_superseded_generation(&error),
        None,
        "the last execution's capture isn't declared superseded: {error:?}"
    );
    assert_eq!(snapshot_row_count(pool, later).await?, 0);
    Ok(())
}

/// A verdict-only registration answers as the registration would and persists
/// nothing. Admitted, it leaves no row, so a sandbox durably restorable from
/// its ready snapshot stays so, where the same registration made for real
/// would add a newer full row that holds a release. Refused, it still names
/// the superseded generation.
#[tokio::test(flavor = "current_thread")]
async fn verdict_only_registration_persists_nothing() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 1).await?;
    let ready_attempt = SnapshotId::new();
    begin_teardown_backup(&fixture.service, source_ip, sandbox_id, ready_attempt, 1).await?;
    finalize_artifact_backup_from_node(&fixture.service, source_ip, ready_attempt).await?;
    // The projection pinned the capture with a generation. Unpinned, the release check
    // refuses to look past any newer full row, which is what this probes.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = NULL,
                current_local_artifact_kind = NULL,
                current_local_artifact_origin = NULL
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    assert!(pplx_space_sandbox_store::durably_restorable(pool, sandbox_id).await?);

    let verdict_only = |backup_attempt_id, generation| BeginArtifactBackupRequest {
        fence_verdict_only: true,
        ..teardown_backup_request(
            sandbox_id,
            LocalArtifactId::new(),
            backup_attempt_id,
            generation,
        )
    };
    let admitted = SnapshotId::new();
    let reply = fixture
        .service
        .begin_artifact_backup(request_from_node(verdict_only(admitted, 1), source_ip))
        .await?
        .into_inner();
    assert!(
        reply.fence_verdict_only,
        "the reply says nothing was persisted"
    );
    assert_eq!(snapshot_row_count(pool, admitted).await?, 0);
    assert!(
        pplx_space_sandbox_store::durably_restorable(pool, sandbox_id).await?,
        "an admitted probe leaves no newer row"
    );

    // The ready suspend's projection already retired generation 1; a newer
    // execution supersedes it.
    run_execution(pool, sandbox_id, 2).await?;
    let refused = SnapshotId::new();
    let error = fixture
        .service
        .begin_artifact_backup(request_from_node(verdict_only(refused, 1), source_ip))
        .await
        .expect_err("a verdict-only request is fenced like the registration");
    assert_superseded_refusal(&error, 1);
    assert_eq!(snapshot_row_count(pool, refused).await?, 0);

    // The same admitted registration made for real persists a newer full row,
    // which the release's durability check refuses to look past.
    let registered = SnapshotId::new();
    let reply = fixture
        .service
        .begin_artifact_backup(request_from_node(
            teardown_backup_request(sandbox_id, LocalArtifactId::new(), registered, 2),
            source_ip,
        ))
        .await?
        .into_inner();
    assert!(!reply.fence_verdict_only);
    assert_eq!(snapshot_state(pool, registered).await?, "creating");
    assert!(!pplx_space_sandbox_store::durably_restorable(pool, sandbox_id).await?);
    Ok(())
}

/// The reply says whether the generation fence ran and admitted the
/// registration: only a fresh attempt bound to a generation, with no other
/// attempt's row for its bytes, is fenced. A replay, a retry of bytes another
/// attempt registered and an unbound registration are admitted without it.
#[tokio::test(flavor = "current_thread")]
async fn the_reply_says_whether_the_fence_admitted_the_registration() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 1).await?;
    let begin = |request: BeginArtifactBackupRequest| {
        fixture
            .service
            .begin_artifact_backup(request_from_node(request, source_ip))
    };

    let captured = LocalArtifactId::new();
    let first_id = SnapshotId::new();
    let first = teardown_backup_request(sandbox_id, captured, first_id, 1);
    let verdict_only = BeginArtifactBackupRequest {
        fence_verdict_only: true,
        ..first.clone()
    };
    assert!(
        begin(verdict_only)
            .await?
            .into_inner()
            .generation_fence_admitted,
        "a verdict-only request is fenced like the registration"
    );
    assert!(
        begin(first.clone())
            .await?
            .into_inner()
            .generation_fence_admitted,
        "a capture's first registration is fenced"
    );
    assert!(
        !begin(first).await?.into_inner().generation_fence_admitted,
        "a replay isn't"
    );
    // Even a failed row suppresses the fence. Both probes echo the requested
    // identities, but repeating FAILED can succeed only for the actual row.
    let fail = |id: SnapshotId| {
        fixture.service.finalize_artifact_backup(request_from_node(
            FinalizeArtifactBackupRequest {
                backup_attempt_id: id.to_string(),
                target_state: SuspendSnapshotTerminalState::Failed as i32,
                ..Default::default()
            },
            source_ip,
        ))
    };
    fail(first_id).await?;
    let retry_id = SnapshotId::new();
    for id in [first_id, retry_id] {
        let reply = begin(BeginArtifactBackupRequest {
            fence_verdict_only: true,
            ..teardown_backup_request(sandbox_id, captured, id, 1)
        })
        .await?
        .into_inner();
        assert!(reply.fence_verdict_only && !reply.generation_fence_admitted);
        assert_eq!(reply.local_artifact_id, captured.to_string());
        assert_eq!(reply.backup_attempt_id, id.to_string());
    }
    fail(first_id).await?;
    assert_eq!(
        fail(retry_id).await.unwrap_err().code(),
        tonic::Code::NotFound
    );
    assert_eq!(snapshot_state(pool, first_id).await?, "failed");
    assert_eq!(snapshot_row_count(pool, retry_id).await?, 0);
    let retry = teardown_backup_request(sandbox_id, captured, retry_id, 1);
    assert!(
        !begin(retry).await?.into_inner().generation_fence_admitted,
        "a retry of bytes another attempt registered isn't"
    );
    let mut unbound =
        teardown_backup_request(sandbox_id, LocalArtifactId::new(), SnapshotId::new(), 1);
    unbound.execution_generation = None;
    assert!(
        !begin(unbound).await?.into_inner().generation_fence_admitted,
        "an unbound registration isn't"
    );
    Ok(())
}

/// The node rolled back a restore of generation 3 (its prepare failed) and
/// published the rollback receipt, which the control plane applies under
/// `retirement`. The sandbox has a durable pre-restore snapshot. Returns the
/// sandbox, its source node's address, and the state the rollback retired
/// generation 3's execution as.
async fn apply_rollback_of_a_restore_with_a_durable_source(
    fixture: &ClusterFixture,
    retirement: AbandonedRestoreRetirement,
) -> TestResult<(SandboxId, std::net::IpAddr, String)> {
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    let node_id = node_at(pool, source_ip).await?;
    // Generation 2 runs on the source node, and its suspend registers the
    // pre-restore snapshot, makes it durable, and leaves the row
    // `suspended`, before the wake moves it to `restoring`.
    run_execution(pool, sandbox_id, 2).await?;
    let pre_restore = SnapshotId::new();
    begin_teardown_backup(&fixture.service, source_ip, sandbox_id, pre_restore, 2).await?;
    finalize_artifact_backup_from_node(&fixture.service, source_ip, pre_restore).await?;
    let mut suspend = pool.begin().await?;
    let finalized = ingest::finalize_suspended(
        &mut *suspend,
        &[ingest::SuspendedFinalizationCandidate {
            sandbox_id,
            clear_marker: false,
            published_artifact: None,
            published_execution_identity: None,
        }],
    )
    .await?;
    suspend.commit().await?;
    (finalized.len() == 1)
        .then_some(())
        .ok_or("the suspend didn't finalize the row")?;
    // The wake claims the row, creates generation 3's execution under an
    // activation attempt, and its pod is placed on the source node, which
    // moves the placement clock past the pre-restore snapshot.
    restore_lease::claim_user_restore(pool, sandbox_id, 300, Uuid::now_v7(), 60, None)
        .await?
        .ok_or("the wake didn't claim the row")?;
    claim_execution(pool, sandbox_id, 3).await?;
    let activation_attempt_id = Uuid::now_v7();
    activation_fence::claim_attempt_initializing_route(
        &mut *pool.acquire().await?,
        sandbox_id,
        3,
        SandboxActivationAttemptId::from_uuid(activation_attempt_id),
        "started",
        300,
    )
    .await?
    .ok_or("generation 3 took no activation attempt")?;
    wake::record_pod_node_placement(&mut *pool.acquire().await?, sandbox_id, node_id).await?;
    (pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?
        .active_node_id
        == Some(node_id))
    .then_some(())
    .ok_or("the restore's pod wasn't placed on the source node")?;

    let rollback = PublishedSandboxState {
        transition_receipt: Some(pplx_space_sbx_mgr_client::proto::TransitionReceipt {
            id: Uuid::now_v7().to_string(),
            kind: "activation_rollback".to_string(),
            target_state: "suspended".to_string(),
            execution_generation: 3,
            reason_code: SandboxQuarantineReasonCode::RestorePrepareFailed.to_string(),
            activation_attempt_id: Some(activation_attempt_id.to_string()),
        }),
        ..published_sandbox_state(sandbox_id, "suspended")
    };
    let mut tx = Db::from(pool.clone()).begin().await?;
    let outcome =
        publish_sandbox_states_with_retirement(&mut tx, node_id, &[rollback], retirement).await?;
    tx.commit().await?;
    assert_eq!(outcome.post_commit_events.len(), 1, "the rollback applies");
    let lifecycle = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?
        .lifecycle;
    let state = pplx_space_sandbox_store::debug_reads::executions(pool, sandbox_id)
        .await?
        .into_iter()
        .find(|execution| execution.generation == 3)
        .ok_or("no generation-3 execution")?
        .state;
    assert_eq!(lifecycle, "suspended");
    Ok((sandbox_id, source_ip, state))
}

/// Kubelet's retry of [`apply_rollback_of_a_restore_with_a_durable_source`]'s
/// pod brought a gen-3 runtime up anyway, and when the pod is reaped its
/// teardown suspend registers that runtime's capture. With retirement
/// enabled the rollback retired the execution as `replaced`, so the capture
/// is refused rather than becoming the snapshot the next restore selects, and
/// the next restore still selects the pre-restore snapshot.
#[tokio::test(flavor = "current_thread")]
async fn a_rolled_back_restore_cannot_register_a_teardown_snapshot() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, state) = apply_rollback_of_a_restore_with_a_durable_source(
        &fixture,
        AbandonedRestoreRetirement::Enabled,
    )
    .await?;
    assert_eq!(state, "replaced");
    // The retirement cleared the placement clock the restore's pod moved, so
    // the suspended selector still takes the pre-restore snapshot.
    let restorable = pplx_space_sandbox_store::restore_source::suspend_restore_storage_uri(
        pool,
        sandbox_id,
        pplx_space_sandbox_store::restore_source::SuspendRestoreSnapshot::PlacementFresh,
    )
    .await?
    .is_some();
    assert!(
        restorable,
        "the next wake must restore from the pre-restore snapshot"
    );

    let relaunched_capture = SnapshotId::new();
    let error = begin_teardown_backup(
        &fixture.service,
        source_ip,
        sandbox_id,
        relaunched_capture,
        3,
    )
    .await
    .expect_err("a rolled-back restore's runtime must not register a snapshot");
    assert_superseded_refusal(&error, 3);
    assert_eq!(snapshot_row_count(pool, relaunched_capture).await?, 0);
    Ok(())
}

/// With retirement disabled, a routing replica from before the restoring gate
/// may have served the relaunched runtime, so the rollback retires the
/// execution as `suspended` and the same capture registers.
#[tokio::test(flavor = "current_thread")]
async fn a_rolled_back_restore_keeps_its_capture_with_retirement_disabled() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let (sandbox_id, source_ip, state) = apply_rollback_of_a_restore_with_a_durable_source(
        &fixture,
        AbandonedRestoreRetirement::Disabled,
    )
    .await?;
    assert_eq!(state, "suspended");

    let relaunched_capture = SnapshotId::new();
    begin_teardown_backup(
        &fixture.service,
        source_ip,
        sandbox_id,
        relaunched_capture,
        3,
    )
    .await?;
    assert_eq!(
        snapshot_state(&fixture.db.pool, relaunched_capture).await?,
        "creating"
    );
    Ok(())
}

/// A registration records the generation of the execution that captured it,
/// and the readiness check orders two captures by it, not by when their
/// backups registered: the older capture, backed up again after a newer one,
/// still orders before it.
#[tokio::test(flavor = "current_thread")]
async fn captures_order_by_the_generation_that_took_them() -> TestResult {
    use crate::proto::backup_readiness_query::Artifact;
    use crate::proto::{
        BackupReadinessQuery, LocalArtifactBackupIdentity, LocalArtifactCapturedAfter,
    };
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 4).await?;
    let (older, newer) = (LocalArtifactId::new(), LocalArtifactId::new());
    let ready = |attempt: SnapshotId| async move {
        snapshot_store::upload::finalize_attempt(pool, attempt, SnapshotState::Ready, None, None)
            .await?
            .ok_or("the attempt is not open")?;
        TestResult::Ok(())
    };

    let first = SnapshotId::new();
    begin_teardown_backup_of(&fixture.service, source_ip, sandbox_id, older, first, 4).await?;
    ready(first).await?;
    retire_execution(pool, sandbox_id, 4).await?;
    run_execution(pool, sandbox_id, 5).await?;
    let later = SnapshotId::new();
    begin_teardown_backup_of(&fixture.service, source_ip, sandbox_id, newer, later, 5).await?;
    ready(later).await?;
    // The older capture backed up again, after the newer one registered.
    let again = SnapshotId::new();
    begin_teardown_backup_of(&fixture.service, source_ip, sandbox_id, older, again, 4).await?;
    ready(again).await?;

    for (attempt, generation) in [(first, 4), (later, 5), (again, 4)] {
        let recorded = snapshot_store::get(pool, attempt)
            .await?
            .ok_or("no snapshot row")?
            .generation()
            .map(ExecutionGeneration::get);
        assert_eq!(recorded, Some(generation));
    }
    let full = pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32;
    let identity = |id: LocalArtifactId| LocalArtifactBackupIdentity {
        local_artifact_id: id.to_string(),
        artifact_kind: full,
    };
    let captured_after = |later: LocalArtifactId, earlier: LocalArtifactId| {
        let service = &fixture.service;
        async move {
            service
                .get_artifact_backup_location(request_from_node(
                    GetArtifactBackupLocationRequest {
                        sandbox_id: sandbox_id.to_string(),
                        readiness: Some(BackupReadinessQuery {
                            artifact: Some(Artifact::CapturedAfter(LocalArtifactCapturedAfter {
                                later: Some(identity(later)),
                                earlier: Some(identity(earlier)),
                            })),
                        }),
                        ..Default::default()
                    },
                    source_ip,
                ))
                .await
                .map(|response| response.into_inner().ready)
        }
    };
    assert_eq!(captured_after(newer, older).await?, Some(true));
    assert_eq!(captured_after(older, newer).await?, Some(false));
    assert_eq!(
        captured_after(LocalArtifactId::new(), older).await?,
        Some(false)
    );
    Ok(())
}

/// A registration whose node doesn't vouch that the generation is the
/// capture's own is still admitted under it, but records no capture
/// generation, so it orders nothing: a capture registered unvouched under a
/// later generation doesn't read as captured after one vouched for under an
/// earlier generation.
#[tokio::test(flavor = "current_thread")]
async fn an_unvouched_generation_fences_but_orders_nothing() -> TestResult {
    use crate::proto::backup_readiness_query::Artifact;
    use crate::proto::{
        BackupReadinessQuery, LocalArtifactBackupIdentity, LocalArtifactCapturedAfter,
    };
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 4).await?;
    let (older, newer) = (LocalArtifactId::new(), LocalArtifactId::new());
    let register = |local_artifact_id: LocalArtifactId, generation: i64, names_capture: bool| {
        let service = &fixture.service;
        async move {
            let attempt = SnapshotId::new();
            service
                .begin_artifact_backup(request_from_node(
                    BeginArtifactBackupRequest {
                        execution_generation_names_capture: names_capture,
                        ..teardown_backup_request(
                            sandbox_id,
                            local_artifact_id,
                            attempt,
                            generation,
                        )
                    },
                    source_ip,
                ))
                .await?;
            snapshot_store::upload::finalize_attempt(
                pool,
                attempt,
                SnapshotState::Ready,
                None,
                None,
            )
            .await
            .map_err(|error| tonic::Status::internal(error.to_string()))?
            .ok_or_else(|| tonic::Status::internal("the attempt is not open"))?;
            Ok::<_, tonic::Status>(attempt)
        }
    };
    let vouched = register(older, 4, true).await?;
    retire_execution(pool, sandbox_id, 4).await?;
    run_execution(pool, sandbox_id, 5).await?;
    let unvouched = register(newer, 5, false).await?;

    for (attempt, recorded) in [(vouched, Some(4)), (unvouched, None)] {
        let generation = snapshot_store::get(pool, attempt)
            .await?
            .ok_or("no snapshot row")?
            .generation()
            .map(ExecutionGeneration::get);
        assert_eq!(generation, recorded);
    }
    let full = pplx_space_sbx_mgr_client::proto::ArtifactKind::Full as i32;
    let identity = |id: LocalArtifactId| LocalArtifactBackupIdentity {
        local_artifact_id: id.to_string(),
        artifact_kind: full,
    };
    let ready = fixture
        .service
        .get_artifact_backup_location(request_from_node(
            GetArtifactBackupLocationRequest {
                sandbox_id: sandbox_id.to_string(),
                readiness: Some(BackupReadinessQuery {
                    artifact: Some(Artifact::CapturedAfter(LocalArtifactCapturedAfter {
                        later: Some(identity(newer)),
                        earlier: Some(identity(older)),
                    })),
                }),
                ..Default::default()
            },
            source_ip,
        ))
        .await?
        .into_inner()
        .ready;
    assert_eq!(ready, Some(false));
    Ok(())
}
