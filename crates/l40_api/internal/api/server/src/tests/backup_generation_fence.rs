//! `BeginArtifactBackup`'s execution-generation fence: a teardown suspend of a
//! runtime the control plane has retired must not register a snapshot.

use super::*;

use pplx_space_k8s_ids::PodUid;
use pplx_space_node_api_client::cluster::backup_execution_superseded_generation;
use pplx_space_sandbox_model::{
    AbandonedRestoreRetirement, ExecutionGeneration, SandboxActivationAttemptId, SandboxLifecycle,
    SandboxQuarantineReasonCode, SandboxTransitionTargetState,
};
use pplx_space_sandbox_store::k8s_executions::{activation_fence, claim, materialize, retire};
use pplx_space_sandbox_store::{ingest, pod_tracking, quarantine, restore_lease, row_locks, wake};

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
                  WHERE datname = current_database()
                    AND wait_event_type = 'Lock'
                    AND query LIKE '%FROM sandboxes%'
                    AND query LIKE '%FOR SHARE%'"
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
    let first = teardown_backup_request(sandbox_id, captured, SnapshotId::new(), 1);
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
    let retry = teardown_backup_request(sandbox_id, captured, SnapshotId::new(), 1);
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

/// Memory drop's seal and committed `(disk, stop)` pin refuse new backup
/// attempts (with or without `execution_generation`, including verdict-only
/// probes) without suppressing `superseded_generation` on retired executions,
/// while idempotent replays of an already-registered attempt and attempts after
/// an expired seal still succeed.
#[tokio::test(flavor = "current_thread")]
async fn memory_drop_seal_and_dropped_pin_fence_new_backup_attempts() -> TestResult {
    let Some(fixture) = cluster_fixture().await? else {
        return Ok(());
    };
    let pool = &fixture.db.pool;
    let (sandbox_id, source_ip, _) = seed_sandbox_on_source_node(pool).await?;
    run_execution(pool, sandbox_id, 1).await?;

    // Register an initial checkpoint before sealing so we can verify idempotent
    // replay of an existing `backup_attempt_id` remains admitted.
    let retained_artifact = LocalArtifactId::new();
    let retained_attempt = SnapshotId::new();
    begin_teardown_backup_of(
        &fixture.service,
        source_ip,
        sandbox_id,
        retained_artifact,
        retained_attempt,
        1,
    )
    .await
    .expect("initial registration succeeds");
    sqlx::query(sql!("UPDATE snapshots SET state = 'ready' WHERE id = $1"))
        .bind(retained_attempt)
        .execute(pool)
        .await?;

    // Transition to `suspended` first (moving `lifecycle` fires
    // `sandboxes_clear_restore_lease`), then stamp the memory-drop seal on the
    // already-`suspended` row just as `memory_drop::seal` does.
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'suspended',
                placement = 'unplaced',
                active_node_id = NULL,
                current_local_artifact_id = $2,
                current_local_artifact_kind = 'full',
                current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(retained_artifact)
    .execute(pool)
    .await?;
    let seal_token = uuid::Uuid::now_v7();
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET restore_lease_token = $2,
                restore_lease_expires_at = NOW() + INTERVAL '5 minutes'
          WHERE id = $1
            AND lifecycle = 'suspended'"
    ))
    .bind(sandbox_id)
    .bind(seal_token)
    .execute(pool)
    .await?;

    // 1. Sealed row refuses a new generation-tagged attempt and rolls back the
    //    insert.
    let sealed_attempt = SnapshotId::new();
    let err = begin_teardown_backup(&fixture.service, source_ip, sandbox_id, sealed_attempt, 1)
        .await
        .expect_err("sealed row must refuse new backup registration");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert_eq!(
        backup_execution_superseded_generation(&err),
        None,
        "memory-drop hold refusal isn't an execution-supersession verdict"
    );
    let count: i64 = sqlx::query_scalar(sql!("SELECT COUNT(*) FROM snapshots WHERE id = $1"))
        .bind(sealed_attempt)
        .fetch_one(pool)
        .await?;
    assert_eq!(count, 0, "refused attempt must roll back its snapshot row");

    // 2. Sealed row also refuses an ungenerationed legacy attempt and a
    //    `fence_verdict_only` probe.
    for (execution_generation, fence_verdict_only) in [(None, false), (Some(1), true)] {
        let attempt = SnapshotId::new();
        let mut req = teardown_backup_request(sandbox_id, LocalArtifactId::new(), attempt, 1);
        req.execution_generation = execution_generation;
        req.execution_generation_names_capture = execution_generation.is_some();
        req.fence_verdict_only = fence_verdict_only;
        let err = fixture
            .service
            .begin_artifact_backup(request_from_node(req, source_ip))
            .await
            .expect_err("sealed row must refuse new attempt");
        assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
        let count: i64 = sqlx::query_scalar(sql!("SELECT COUNT(*) FROM snapshots WHERE id = $1"))
            .bind(attempt)
            .fetch_one(pool)
            .await?;
        assert_eq!(count, 0);
    }

    // 3. Idempotent replay of the pre-existing `retained_attempt` still
    //    succeeds while sealed.
    begin_teardown_backup_of(
        &fixture.service,
        source_ip,
        sandbox_id,
        retained_artifact,
        retained_attempt,
        1,
    )
    .await
    .expect("idempotent replay of existing attempt succeeds while sealed");

    // 4. Commit the memory drop (`('suspended', 'unplaced', 'disk', 'stop')`,
    //    seal cleared): new attempts stay refused, while a retired execution
    //    still receives `superseded_generation` so the worker evicts its copy.
    let disk_artifact = LocalArtifactId::new();
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'disk',
                current_local_artifact_origin = 'stop',
                restore_lease_token = NULL,
                restore_lease_expires_at = NULL
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(disk_artifact)
    .execute(pool)
    .await?;

    let dropped_attempt = SnapshotId::new();
    let err = begin_teardown_backup(&fixture.service, source_ip, sandbox_id, dropped_attempt, 1)
        .await
        .expect_err("dropped row must refuse new backup registration");
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert_eq!(backup_execution_superseded_generation(&err), None);

    retire_execution(pool, sandbox_id, 1).await?;
    let superseded_err = begin_teardown_backup(
        &fixture.service,
        source_ip,
        sandbox_id,
        SnapshotId::new(),
        1,
    )
    .await
    .expect_err("retired execution on dropped row must still report supersession");
    assert_superseded_refusal(&superseded_err, 1);

    // 5. Once woken into a fresh execution (`lifecycle = 'started'`), new
    //    backups register normally again.
    run_execution(pool, sandbox_id, 2).await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET lifecycle = 'started',
                placement = 'placed',
                current_local_artifact_id = NULL,
                current_local_artifact_kind = NULL,
                current_local_artifact_origin = NULL
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    begin_teardown_backup(
        &fixture.service,
        source_ip,
        sandbox_id,
        SnapshotId::new(),
        2,
    )
    .await
    .expect("woken sandbox admits new execution's backup");
    Ok(())
}
