//! A kill whose launch may have lost its pod. It settles the launch only once
//! the pod is shown gone, and then creates none and leaves the row saying the
//! sandbox no longer runs.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pplx_space_sandbox_store::k8s_executions::{activation_fence, pod_placement};
use pplx_space_sql_locator::sql;
use tokio::sync::Notify;

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::{
    KubeReply, KubeRequest, kube_status, scripted_kube_client_async,
    substrate_with_store_client_proxy_port_and_pods,
};
use crate::controllers::substrate::{
    ActivationAttribution, CapPolicy, RecoveryCharge, SubstrateAdapter,
};
use crate::test_support::kubernetes::pod_store_apiserver;

/// A `started` sandbox whose execution records a pod, and that pod.
async fn launched(pool: &PgPool, route: RouteIdentity) -> TestResult<(SandboxId, Pod)> {
    let node_id = insert_kubernetes_worker_node(pool).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(pool, sandbox_id, "k8s", "started", Placed::OnNode(node_id)).await?;
    let execution = insert_live_execution(pool, sandbox_id, route).await?;
    Ok((sandbox_id, execution.pod))
}

fn over(pool: &PgPool, client: kube::Client) -> SandboxController {
    kubernetes_controller(substrate_with_store_and_client(pool.clone(), client))
}

async fn kill(
    controller: &SandboxController,
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Result<serde_json::Value, ControllerError>> {
    let sandbox = tracked(pool, sandbox_id).await?;
    let run = run_action(
        controller,
        pool,
        sandbox_id,
        Some(&sandbox),
        SandboxAction::Kill,
        None,
    );
    // Boxed for stack margin: a kill that goes on to rebuild the pod nearly
    // fills a 2 MiB test thread in an unoptimized build.
    bounded("kill", Box::pin(run)).await
}

async fn lifecycle(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<String> {
    Ok(row(pool, sandbox_id).await?.ok_or("the row")?.lifecycle)
}

/// The newest execution's recorded pod and whether it is still active.
async fn execution(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<(Option<String>, bool)> {
    Ok(sqlx::query_as(sql!(
        "SELECT pod_uid, active FROM sandbox_k8s_executions
          WHERE sandbox_id = $1 ORDER BY generation DESC LIMIT 1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

fn deletes(log: &KubeLog) -> Vec<String> {
    log.lock()
        .expect("kube log mutex poisoned")
        .iter()
        .filter(|request| request.method == axum::http::Method::DELETE)
        .map(|request| {
            request
                .body
                .as_ref()
                .and_then(|body| body["preconditions"]["uid"].as_str())
                .unwrap_or("no uid precondition")
                .to_owned()
        })
        .collect()
}

#[rstest::rstest]
#[case::stopped("stopped", "stopped")]
#[case::quarantined("quarantined", "quarantined")]
#[case::failed("failed", "failed")]
#[tokio::test(flavor = "current_thread")]
async fn a_gone_pod_is_killed_again_and_again_without_a_create(
    #[case] seeded: &str,
    #[case] left: &str,
) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(pool, sandbox_id, seeded).await?;
    let (client, log) = pod_store_apiserver(&[])?;
    let controller = over(pool, client);

    let (uid, _) = execution(pool, sandbox_id).await?;
    let first = kill(&controller, pool, sandbox_id).await??;
    assert_eq!(lifecycle(pool, sandbox_id).await?, left);
    assert_eq!(execution(pool, sandbox_id).await?, (uid, false));
    let second = kill(&controller, pool, sandbox_id).await??;

    assert_eq!(first, second);
    assert_eq!(lifecycle(pool, sandbox_id).await?, left);
    // A later data-plane call finds nothing to recover.
    let access = controller
        .substrate()
        .runtime_client(
            sandbox_id,
            RecoveryCharge::exempt(
                controller.lifecycle.cluster_admission.as_ref(),
                CapPolicy::Skip,
                ActivationAttribution::inherit(None),
            ),
        )
        .await;
    access.map(drop).expect_err("there is nothing to recover");
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// A suspend or a restore holds the launch, so the kill is not recorded, and
/// no pod is created for it.
#[rstest::rstest]
#[case::suspended("suspended")]
#[case::restoring("restoring")]
#[tokio::test(flavor = "current_thread")]
async fn a_gone_pod_that_other_work_holds_is_refused(#[case] seeded: &str) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(pool, sandbox_id, seeded).await?;
    let (client, log) = pod_store_apiserver(&[])?;
    let controller = over(pool, client);

    let error = kill(&controller, pool, sandbox_id)
        .await?
        .expect_err("other work holds it");

    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert_eq!(lifecycle(pool, sandbox_id).await?, seeded);
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// Something that takes the launch over between the read that found no pod
/// and the write that would record the kill.
#[derive(Debug, Clone, Copy)]
enum Overtaking {
    /// A create claims the execution and may be posting its pod.
    PodCreate,
    /// An activation takes the execution's attempt and has yet to create.
    Activation,
}

async fn overtake(pool: &PgPool, sandbox_id: SandboxId, by: Overtaking) -> TestResult {
    let mut tx = pool.begin().await?;
    match by {
        Overtaking::PodCreate => {
            assert!(pod_placement::claim_pod_materialization(&mut *tx, sandbox_id, 1, None).await?);
        }
        Overtaking::Activation => {
            activation_fence::claim_attempt_adopting_legacy_route(
                &mut *tx,
                sandbox_id,
                1,
                pplx_space_sandbox_model::SandboxActivationAttemptId::new(),
                "started",
                60,
            )
            .await?
            .ok_or("the activation did not claim the execution")?;
        }
    }
    tx.commit().await?;
    Ok(())
}

#[rstest::rstest]
#[case::pod_create(Overtaking::PodCreate)]
#[case::activation(Overtaking::Activation)]
#[tokio::test(flavor = "current_thread")]
async fn a_create_on_its_way_refuses_the_kill(#[case] by: Overtaking) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Legacy).await?;
    let seen = pool.clone();
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&reads);
    let (client, log) = scripted_kube_client_async(move |request: KubeRequest| {
        let (pool, reads) = (seen.clone(), Arc::clone(&counted));
        async move {
            // The first read by name is the kill's direct one, made after it
            // read the row and before it writes.
            if request.method == axum::http::Method::GET
                && request.path.contains("/pods/")
                && reads.fetch_add(1, Ordering::SeqCst) == 0
            {
                overtake(&pool, sandbox_id, by).await.expect("the race");
            }
            let KubeReply::Json(status, body) = kube_status(StatusCode::NOT_FOUND, "NotFound")
            else {
                unreachable!("a status reply is JSON");
            };
            KubeReply::Json(status, body)
        }
    });
    let controller = over(pool, client);

    let error = kill(&controller, pool, sandbox_id)
        .await?
        .expect_err("the launch moved on");

    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert_eq!(lifecycle(pool, sandbox_id).await?, "started");
    assert_eq!(
        reads.load(Ordering::SeqCst),
        1,
        "the race landed on the direct read"
    );
    assert!(
        execution(pool, sandbox_id).await?.1,
        "the claimed execution stays"
    );
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// A kill held at its pod read while a start of the same sandbox runs whole.
/// The read's answer is stale by then: the kill must leave the new pod and its
/// execution alone, and say it is not done.
#[tokio::test(flavor = "current_thread")]
async fn a_start_that_overtakes_a_kill_keeps_its_sandbox() -> TestResult {
    if !crate::test_support::enter_sim_worker_process() {
        return Ok(());
    }
    let db = pg_test_db_with_max_connections(6).await?;
    let pool = &db.pool;
    let (worker, node_id) = start_kubernetes_sim_worker(pool).await?;
    let sandbox_id = SandboxId::new();
    seed_sandbox(pool, sandbox_id, "k8s", "stopped", Placed::OnNode(node_id)).await?;
    let lost = insert_live_execution(pool, sandbox_id, RouteIdentity::Published).await?;
    let route = lost.route_activation_id;
    insert_kubernetes_resident(worker.state(), sandbox_id, "stopped", route).await?;
    let (starting, start_log) = controller_over_pods(pool, &worker, Vec::new())?;

    let (held, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let reads = Arc::new(AtomicUsize::new(0));
    let gate = (Arc::clone(&held), Arc::clone(&release), Arc::clone(&reads));
    let (client, kill_log) = scripted_kube_client_async(move |request: KubeRequest| {
        let (held, release, reads) = gate.clone();
        async move {
            // The first read by name is the kill's direct one.
            if request.method == axum::http::Method::GET
                && request.path.contains("/pods/")
                && reads.fetch_add(1, Ordering::SeqCst) == 0
            {
                held.notify_one();
                release.notified().await;
            }
            let KubeReply::Json(status, body) = kube_status(StatusCode::NOT_FOUND, "NotFound")
            else {
                unreachable!("a status reply is JSON");
            };
            KubeReply::Json(status, body)
        }
    });
    let killing = over(pool, client);

    let start = async {
        held.notified().await;
        let sandbox = tracked(pool, sandbox_id).await?;
        let action = SandboxAction::Start;
        let run = run_action(&starting, pool, sandbox_id, Some(&sandbox), action, None);
        let started = bounded("start", run).await;
        release.notify_one();
        started??;
        TestResult::Ok(())
    };
    // Boxed for stack margin, as in the other actions driven side by side.
    let (killed, started) =
        tokio::join!(Box::pin(kill(&killing, pool, sandbox_id)), Box::pin(start));
    started?;

    let error = killed?.expect_err("a later call started the sandbox");
    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert!(
        error.to_string().contains("changed while it was checked"),
        "{error}"
    );
    assert_eq!(lifecycle(pool, sandbox_id).await?, "started");
    let new_pod = format!("space-sbx-{}-g1-uid", sandbox_id.as_uuid().simple());
    assert_eq!(execution(pool, sandbox_id).await?, (Some(new_pod), true));
    let resident = worker.state().get(&sandbox_id.to_string()).await?;
    assert_eq!(resident.status, "running");
    assert_eq!(pod_creates(&start_log), 1);
    assert_eq!(pod_creates(&kill_log), 0);
    assert!(deletes(&start_log).is_empty(), "{:?}", deletes(&start_log));
    assert!(deletes(&kill_log).is_empty(), "{:?}", deletes(&kill_log));
    Ok(())
}

/// Points the row at the local disk `artifact` holds, as a suspend does.
async fn mark_disk(pool: &PgPool, sandbox_id: SandboxId, artifact: uuid::Uuid) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandboxes SET current_local_artifact_id = $2,
                current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(artifact)
    .execute(pool)
    .await?;
    Ok(())
}

async fn disk(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Option<uuid::Uuid>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT current_local_artifact_id FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// Every column of the sandbox row and of its executions.
async fn stored(pool: &PgPool, sandbox_id: SandboxId) -> TestResult<Vec<String>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT to_jsonb(s)::text FROM sandboxes s WHERE s.id = $1
         UNION ALL
         SELECT to_jsonb(e)::text FROM sandbox_k8s_executions e WHERE e.sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_all(pool)
    .await?)
}

/// A controller whose pod address answers nothing, over a cache that holds
/// `pods`, and an apiserver that holds none.
fn over_a_cache(pool: &PgPool, pods: Vec<Pod>) -> TestResult<(SandboxController, KubeLog)> {
    let (client, log) = pod_store_apiserver(&[])?;
    let substrate = substrate_with_store_client_proxy_port_and_pods(pool.clone(), client, 1, pods);
    Ok((kubernetes_controller(substrate), log))
}

/// A suspend snapshot of `artifact`, dated `offset_secs` from the row's last
/// lifecycle change.
async fn snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    artifact: uuid::Uuid,
    offset_secs: i64,
) -> TestResult {
    crate::test_support::kubernetes::insert_ready_full_snapshot_relative_to_lifecycle(
        pool,
        sandbox_id,
        "s3://space-test/kill-gone?region=us-east-1",
        offset_secs,
        artifact,
    )
    .await
}

#[derive(Debug, Clone, Copy)]
enum Upload {
    Missing,
    Unfinished,
    Done,
}

/// Where a data-plane call's recovery would refuse or wait, the kill answers
/// in its words and writes nothing, however often it is asked.
#[rstest::rstest]
#[case::nothing_to_restore(
    Upload::Missing,
    false,
    StatusCode::PRECONDITION_FAILED,
    "generation 2 has no verified local or remote restore source"
)]
#[case::nothing_to_restore_pod_cached(
    Upload::Missing,
    true,
    StatusCode::PRECONDITION_FAILED,
    "generation 1 has no verified local or remote restore source"
)]
#[case::upload_unfinished(
    Upload::Unfinished,
    false,
    StatusCode::SERVICE_UNAVAILABLE,
    "restore source is not yet portable"
)]
#[case::suspend_upload_pod_cached(
    Upload::Done,
    true,
    StatusCode::SERVICE_UNAVAILABLE,
    "suspend finalization is in flight"
)]
#[tokio::test(flavor = "current_thread")]
async fn a_kill_that_recovery_would_not_serve_writes_nothing(
    #[case] upload: Upload,
    #[case] cached: bool,
    #[case] status: StatusCode,
    #[case] words: &str,
) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, pod) = launched(pool, RouteIdentity::Published).await?;
    let artifact = uuid::Uuid::now_v7();
    mark_disk(pool, sandbox_id, artifact).await?;
    match upload {
        Upload::Missing => {}
        Upload::Unfinished => {
            crate::controllers::substrate::kubernetes::test_fixtures::insert_suspend_snapshot(
                pool,
                sandbox_id,
                pplx_space_snapshot_model::SnapshotId::new(),
                "s3://space-test/kill-gone?region=us-east-1",
                artifact,
                pplx_space_snapshot_model::SnapshotState::Creating,
                None,
            )
            .await?;
        }
        Upload::Done => snapshot(pool, sandbox_id, artifact, 1).await?,
    }
    let pods = if cached { vec![pod] } else { Vec::new() };
    let (controller, log) = over_a_cache(pool, pods)?;
    let before = stored(pool, sandbox_id).await?;

    for _ in 0..2 {
        let error = kill(&controller, pool, sandbox_id)
            .await?
            .expect_err("recovery would not serve this sandbox");
        assert_eq!(error.status(), status, "{error}");
        assert!(error.to_string().contains(words), "{error}");
        assert_eq!(stored(pool, sandbox_id).await?, before);
    }
    assert_eq!(pod_creates(&log), 0);
    assert!(deletes(&log).is_empty(), "{:?}", deletes(&log));
    Ok(())
}

/// The disk the row points at before the kill.
#[derive(Debug, Clone, Copy)]
enum Pointer {
    /// The one the current snapshot holds.
    Current,
    /// One the snapshot has since replaced.
    Stale,
    Unset,
}

/// The cleanup suspends a sandbox whose suspend snapshot is current. It keeps
/// the disk pointer only where that snapshot holds the disk.
#[rstest::rstest]
#[case::current_disk(Pointer::Current)]
#[case::stale_disk(Pointer::Stale)]
#[case::no_disk(Pointer::Unset)]
#[tokio::test(flavor = "current_thread")]
async fn a_kill_suspends_a_sandbox_with_a_current_snapshot(#[case] pointer: Pointer) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    let artifact = uuid::Uuid::now_v7();
    let (marked, left) = match pointer {
        Pointer::Current => (Some(artifact), Some(artifact)),
        Pointer::Stale => (Some(uuid::Uuid::now_v7()), None),
        Pointer::Unset => (None, None),
    };
    if let Some(marked) = marked {
        mark_disk(pool, sandbox_id, marked).await?;
    }
    snapshot(pool, sandbox_id, artifact, 1).await?;
    let (controller, log) = over_a_cache(pool, Vec::new())?;

    for _ in 0..2 {
        let error = kill(&controller, pool, sandbox_id)
            .await?
            .expect_err("a suspended sandbox is not settled");
        assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
        assert!(
            error.to_string().contains("not assigned to a node-api"),
            "{error}"
        );
        assert_eq!(lifecycle(pool, sandbox_id).await?, "suspended");
        assert_eq!(disk(pool, sandbox_id).await?, left);
    }
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// Recovery could restore this disk, so the kill need not wait for it, and
/// keeps it for the next start.
#[tokio::test(flavor = "current_thread")]
async fn a_kill_keeps_a_disk_that_recovery_could_restore() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    let artifact = uuid::Uuid::now_v7();
    mark_disk(pool, sandbox_id, artifact).await?;
    // Older than the row's last lifecycle change: too old to suspend on.
    snapshot(pool, sandbox_id, artifact, -60).await?;
    let (controller, log) = over_a_cache(pool, Vec::new())?;

    kill(&controller, pool, sandbox_id).await??;

    assert_eq!(lifecycle(pool, sandbox_id).await?, "stopped");
    assert_eq!(disk(pool, sandbox_id).await?, Some(artifact));
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// Leaves the newest execution as a recovery that gave up leaves it.
async fn fail_recovery(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET state = 'recovery_failed' WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    Ok(())
}

/// What a failed recovery left behind.
#[derive(Debug, Clone, Copy)]
enum FailedRecovery {
    NothingToRestore,
    /// A disk, and a snapshot too old to suspend on.
    DiskOnly,
    CurrentSnapshot,
    /// An unplaced row whose snapshot only the failed repair's rule accepts.
    RepairSnapshot,
}

/// Where the data-plane cleanup cannot suspend such a sandbox, it clears the
/// pod's identity and keeps the claim. A kill that did the same could never be
/// repeated.
#[rstest::rstest]
#[case::nothing_to_restore(FailedRecovery::NothingToRestore, "stopped")]
#[case::disk_only(FailedRecovery::DiskOnly, "stopped")]
#[case::current_snapshot(FailedRecovery::CurrentSnapshot, "suspended")]
#[case::repair_snapshot(FailedRecovery::RepairSnapshot, "suspended")]
#[tokio::test(flavor = "current_thread")]
async fn a_kill_ends_a_failed_recovery_whose_pod_is_gone(
    #[case] recovery: FailedRecovery,
    #[case] left: &str,
) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    fail_recovery(pool, sandbox_id).await?;
    let artifact = uuid::Uuid::now_v7();
    match recovery {
        FailedRecovery::NothingToRestore => {}
        FailedRecovery::DiskOnly => {
            mark_disk(pool, sandbox_id, artifact).await?;
            snapshot(pool, sandbox_id, artifact, -60).await?;
        }
        FailedRecovery::CurrentSnapshot => snapshot(pool, sandbox_id, artifact, 1).await?,
        FailedRecovery::RepairSnapshot => {
            sqlx::query(sql!(
                "UPDATE sandboxes SET placement = 'unplaced', active_node_id = NULL,
                        target_node_id = NULL, placement_changed_at = NULL
                  WHERE id = $1"
            ))
            .bind(sandbox_id)
            .execute(pool)
            .await?;
            mark_disk(pool, sandbox_id, artifact).await?;
            snapshot(pool, sandbox_id, artifact, -60).await?;
        }
    }
    let (controller, log) = over_a_cache(pool, Vec::new())?;
    let (uid, _) = execution(pool, sandbox_id).await?;

    let first = kill(&controller, pool, sandbox_id).await?;
    let second = kill(&controller, pool, sandbox_id).await?;

    assert_eq!(lifecycle(pool, sandbox_id).await?, left);
    if left == "stopped" {
        assert_eq!(first?, second?);
        assert_eq!(execution(pool, sandbox_id).await?, (uid, false));
    } else {
        for answer in [first, second] {
            let error = answer.expect_err("a suspended sandbox is not settled");
            assert_eq!(
                error.to_string(),
                "sandbox is not assigned to a node-api",
                "{error}"
            );
        }
    }
    if matches!(recovery, FailedRecovery::DiskOnly) {
        assert_eq!(disk(pool, sandbox_id).await?, Some(artifact));
    }
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// A kill that died after retiring the execution and before the row's stamp.
#[tokio::test(flavor = "current_thread")]
async fn a_repeated_kill_finishes_one_cut_off_after_the_retire() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'forgotten', pod_ip = NULL
          WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    let (controller, log) = over_a_cache(pool, Vec::new())?;

    kill(&controller, pool, sandbox_id).await??;

    assert_eq!(lifecycle(pool, sandbox_id).await?, "stopped");
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// How the apiserver can fail to answer for a pod.
#[derive(Debug, Clone, Copy)]
enum NoAnswer {
    Forbidden,
    Throttled,
    Silent,
}

#[rstest::rstest]
#[case::forbidden(NoAnswer::Forbidden)]
#[case::throttled(NoAnswer::Throttled)]
#[case::timed_out(NoAnswer::Silent)]
#[tokio::test(flavor = "current_thread")]
async fn a_read_that_is_not_answered_is_not_absence(#[case] answer: NoAnswer) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    // With no recorded address only the direct read asks for the pod.
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET pod_ip = NULL WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    let reads = AtomicUsize::new(0);
    let (client, log) = scripted_kube_client_async(move |_: KubeRequest| {
        // Silent for the kill's own read only, so that main's road after it ends.
        let first = reads.fetch_add(1, Ordering::SeqCst) == 0;
        async move {
            match answer {
                NoAnswer::Silent if first => std::future::pending().await,
                NoAnswer::Forbidden | NoAnswer::Silent => {
                    kube_status(StatusCode::FORBIDDEN, "Forbidden")
                }
                NoAnswer::Throttled => {
                    kube_status(StatusCode::TOO_MANY_REQUESTS, "TooManyRequests")
                }
            }
        }
    });
    let before = stored(pool, sandbox_id).await?;

    kill(&over(pool, client), pool, sandbox_id)
        .await?
        .expect_err("absence is not shown");

    assert_eq!(stored(pool, sandbox_id).await?, before);
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// A 404 the apiserver did not make, as a proxy in front of it sends, and two
/// answers that are each short of its "no such pod". The pod may be running,
/// so none of them settles the kill.
#[rstest::rstest]
#[case::not_json(|| KubeReply::Text(StatusCode::NOT_FOUND, "404 page not found"))]
#[case::another_reason(|| kube_status(StatusCode::NOT_FOUND, "RouteNotFound"))]
#[case::not_a_status(|| KubeReply::Json(
    StatusCode::NOT_FOUND,
    serde_json::json!({ "code": 404, "reason": "NotFound" }),
))]
#[case::not_a_404(|| kube_status(StatusCode::INTERNAL_SERVER_ERROR, "NotFound"))]
#[tokio::test(flavor = "current_thread")]
async fn only_the_apiservers_not_found_is_absence(#[case] reply: fn() -> KubeReply) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    let (client, _) = scripted_kube_client_async(move |_: KubeRequest| async move { reply() });

    kill(&over(pool, client), pool, sandbox_id)
        .await?
        .expect_err("absence is not shown");

    assert_ne!(lifecycle(pool, sandbox_id).await?, "stopped");
    Ok(())
}

/// Calls the substrate directly, below the controller's own checks.
async fn substrate_kill(
    controller: &SandboxController,
    sandbox_id: SandboxId,
) -> TestResult<Result<(), ControllerError>> {
    let charge = RecoveryCharge::exempt::<
        pplx_space_sandbox_admission::cluster_admission::ClusterSandboxAdmission,
    >(None, CapPolicy::Skip, ActivationAttribution::inherit(None));
    let answer = bounded(
        "kill_client",
        controller.substrate().kill_client(sandbox_id, charge),
    )
    .await?;
    Ok(answer.map(|client| assert!(client.is_none(), "no worker is asked for a gone pod")))
}

/// The substrate itself records the stop before it reports the pod as gone.
/// A quarantined or failed row keeps its state.
#[rstest::rstest]
#[case::started("started", "stopped")]
#[case::quarantined("quarantined", "quarantined")]
#[case::failed("failed", "failed")]
#[tokio::test(flavor = "current_thread")]
async fn a_gone_launch_is_stamped_by_the_substrate(
    #[case] seeded: &str,
    #[case] left: &str,
) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(pool, sandbox_id, seeded).await?;
    let (client, log) = pod_store_apiserver(&[])?;

    substrate_kill(&over(pool, client), sandbox_id).await??;

    assert_eq!(lifecycle(pool, sandbox_id).await?, left);
    assert!(!execution(pool, sandbox_id).await?.1);
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// A newer launch lands after the kill has read the row and before it locks the row to stop it: the kill
/// is refused and the newer execution stays. The old execution is already retired, so nothing else locks
/// the row. The test holds the sandbox lock and polls pg_stat_activity until the kill is blocked on it or
/// has answered, which places the new launch in that window without a guessed sleep. The poll is bounded.
#[tokio::test(flavor = "current_thread")]
async fn a_launch_that_lands_before_the_stamp_refuses_the_kill() -> TestResult {
    let db = pg_test_db_with_max_connections(6).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced', pod_ip = NULL,
                terminated_at = NOW() WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    let locked: Arc<tokio::sync::Mutex<Option<sqlx::Transaction<'static, sqlx::Postgres>>>> =
        Default::default();
    let (seen, slot) = (pool.clone(), Arc::clone(&locked));
    let reads = Arc::new(AtomicUsize::new(0));
    let (client, log) = scripted_kube_client_async(move |request: KubeRequest| {
        let (pool, slot, reads) = (seen.clone(), Arc::clone(&slot), Arc::clone(&reads));
        async move {
            if request.method == axum::http::Method::GET
                && request.path.contains("/pods/")
                && reads.fetch_add(1, Ordering::SeqCst) == 0
            {
                let mut tx = pool.begin().await.expect("tx");
                // NO KEY: rows that only reference the sandbox may still be written.
                sqlx::query("SELECT id FROM sandboxes WHERE id = $1 FOR NO KEY UPDATE")
                    .bind(sandbox_id)
                    .execute(&mut *tx)
                    .await
                    .expect("lock");
                *slot.lock().await = Some(tx);
            }
            let KubeReply::Json(status, body) = kube_status(StatusCode::NOT_FOUND, "NotFound")
            else {
                unreachable!("a status reply is JSON");
            };
            KubeReply::Json(status, body)
        }
    });
    let controller = over(pool, client);
    let done = std::sync::atomic::AtomicBool::new(false);
    let killing = async {
        let answer = kill(&controller, pool, sandbox_id).await;
        done.store(true, Ordering::SeqCst);
        answer
    };
    let interleave = async {
        // Until the kill waits for the lock, or has answered without ever asking for it.
        bounded("the kill to reach the stamp", async {
            loop {
                let parked: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname = current_database()
                        AND wait_event_type = 'Lock' AND query LIKE '%FOR UPDATE OF s%')",
                )
                .fetch_one(pool).await?;
                if parked || done.load(Ordering::SeqCst) {
                    return Ok::<_, sqlx::Error>(());
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await??;
        if let Some(mut tx) = locked.lock().await.take() {
            sqlx::query(sql!(
                "INSERT INTO sandbox_k8s_executions
                     (sandbox_id, generation, pod_name, pod_namespace, pod_uid, state, active)
                 SELECT sandbox_id, generation + 1, pod_name || '-next', pod_namespace, 'newer-uid', 'running', TRUE
                   FROM sandbox_k8s_executions WHERE sandbox_id = $1"
            ))
            .bind(sandbox_id).execute(&mut *tx).await?;
            tx.commit().await?;
        }
        TestResult::Ok(())
    };
    let (answer, interleaved) = tokio::join!(Box::pin(killing), Box::pin(interleave));
    interleaved?;
    let error = answer?.expect_err("a newer launch arrived");

    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert!(
        error.to_string().contains("changed while it was checked"),
        "{error}"
    );
    assert_eq!(
        execution(pool, sandbox_id).await?,
        (Some("newer-uid".to_owned()), true)
    );
    assert_eq!(lifecycle(pool, sandbox_id).await?, "started");
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// A newer inactive row carries the same pod uid as the active execution: the kill is refused and the
/// active execution stays. The row is seeded by hand; no store statement was found that writes it.
#[tokio::test(flavor = "current_thread")]
async fn a_newer_row_with_the_same_uid_leaves_the_active_execution() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, pod_uid, state, active, terminated_at)
         SELECT sandbox_id, generation + 1, pod_name || '-next', pod_namespace, pod_uid, 'replaced', FALSE, NOW()
           FROM sandbox_k8s_executions WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id).execute(pool).await?;
    let (client, log) = pod_store_apiserver(&[])?;

    let error = kill(&over(pool, client), pool, sandbox_id)
        .await?
        .expect_err("the active execution is not the launch's");

    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
    let active: i64 = sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions WHERE sandbox_id = $1 AND active"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?;
    assert_eq!(active, 1);
    assert_eq!(lifecycle(pool, sandbox_id).await?, "started");
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// The node's drain owns the teardown, so the execution stays active: the kill is refused and the row is
/// not stopped. Called on the substrate, because the controller refuses a kill on a v2 drain before that.
#[tokio::test(flavor = "current_thread")]
async fn a_launch_another_owner_still_holds_is_not_stamped() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    sqlx::query(sql!(
        "UPDATE nodes SET drain_engine = 'v2', drain_phase = 'draining', drain_started_at = NOW(),
                drain_status = '{\"generation\": 1, \"deadline_at\": 0}'::JSONB
          WHERE id = (SELECT active_node_id FROM sandboxes WHERE id = $1)"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    let (client, log) = pod_store_apiserver(&[])?;

    let error = substrate_kill(&over(pool, client), sandbox_id)
        .await?
        .expect_err("the drain owns the teardown");

    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert!(
        error.to_string().contains("changed while it was checked"),
        "{error}"
    );
    assert_eq!(lifecycle(pool, sandbox_id).await?, "started");
    assert!(execution(pool, sandbox_id).await?.1);
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// The newest row changes while the apiserver is asked about the pod: the kill is refused and the row is
/// not stopped. There is no active execution, so only the last check stands between that read and the stop.
/// Both changes are seeded by hand; the uid change stands for another owner rewriting the row.
#[rstest::rstest]
#[case::another_uid("uid", "started")]
#[case::quarantined("quarantined", "quarantined")]
#[tokio::test(flavor = "current_thread")]
async fn a_row_that_moves_during_the_read_refuses_the_kill(
    #[case] moved: &'static str,
    #[case] left: &str,
) -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions SET active = FALSE, state = 'replaced', pod_ip = NULL,
                terminated_at = NOW() WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .execute(pool)
    .await?;
    let seen = pool.clone();
    let (client, log) = scripted_kube_client_async(move |request: KubeRequest| {
        let pool = seen.clone();
        async move {
            if request.method == axum::http::Method::GET && request.path.contains("/pods/") {
                if moved == "uid" {
                    sqlx::query(sql!(
                        "UPDATE sandbox_k8s_executions SET pod_uid = 'other-uid' WHERE sandbox_id = $1"
                    ))
                    .bind(sandbox_id).execute(&pool).await.expect("another uid");
                } else {
                    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(
                        &pool, sandbox_id, moved,
                    )
                    .await
                    .expect("another lifecycle");
                }
            }
            let KubeReply::Json(status, body) = kube_status(StatusCode::NOT_FOUND, "NotFound")
            else {
                unreachable!("a status reply is JSON");
            };
            KubeReply::Json(status, body)
        }
    });

    let error = substrate_kill(&over(pool, client), sandbox_id)
        .await?
        .expect_err("the row moved");

    assert_eq!(error.status(), StatusCode::SERVICE_UNAVAILABLE, "{error}");
    assert!(
        error.to_string().contains("changed while it was checked"),
        "{error}"
    );
    assert_eq!(lifecycle(pool, sandbox_id).await?, left);
    assert_eq!(pod_creates(&log), 0);
    Ok(())
}

/// The substrate records the stop of the launch it checked. A later launch,
/// here one that lands as that record commits, is not stamped over.
#[tokio::test(flavor = "current_thread")]
async fn a_launch_after_a_gone_one_is_not_stamped_stopped() -> TestResult {
    let db = pg_test_db_with_max_connections(4).await?;
    let pool = &db.pool;
    let (sandbox_id, _) = launched(pool, RouteIdentity::Published).await?;
    sqlx::raw_sql(sql!(
        "CREATE FUNCTION launch_again() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN UPDATE sandboxes SET lifecycle = 'starting' WHERE id = NEW.id; RETURN NULL; END $$;
         CREATE CONSTRAINT TRIGGER launch_again AFTER UPDATE ON sandboxes
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         WHEN (OLD.lifecycle = 'started' AND NEW.lifecycle = 'stopped')
         EXECUTE FUNCTION launch_again()"
    ))
    .execute(pool)
    .await?;
    let (client, _) = pod_store_apiserver(&[])?;

    kill(&over(pool, client), pool, sandbox_id).await??;

    assert_eq!(lifecycle(pool, sandbox_id).await?, "starting");
    Ok(())
}
