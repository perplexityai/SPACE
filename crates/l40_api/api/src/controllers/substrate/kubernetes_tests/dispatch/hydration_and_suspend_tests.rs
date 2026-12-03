//! `ensure_routable_execution` and `suspend_execution` through the
//! `Substrate` wrapper.

use std::sync::Arc;

use axum::http::{Method, StatusCode};
use pplx_space_snapshot_model::LocalArtifactId;

use super::*;
use crate::controllers::substrate::kubernetes::test_fixtures::adapter_characterization_tests::{
    ExecutionSeed, TestResult, UNDIALED_POD_IP, insert_execution,
};
use crate::controllers::substrate::kubernetes::test_fixtures::hydration_and_suspend::{
    BLOCKING_DELETE_TIMEOUT, HYDRATE_POD, HydrationPod, mark_suspend_artifact,
    substrate_with_stale_cached_pod,
};
use crate::controllers::substrate::kubernetes::test_fixtures::{
    active_execution_count, pod_path, sandbox_lifecycle, scripted_kube_client_async,
    substrate_with_store_and_client, task_tracker,
};
use crate::controllers::substrate::{ExecutionRoutabilityCheck, Substrate};

/// The routability check the wake-completion redrive and the
/// transient-lifecycle sweeper ask through `Substrate` answers with this
/// substrate's hydration verdict. Each row: the execution's state and pod IP
/// before the check, what the apiserver holds, and the answer (`None` for an
/// error).
#[rstest::rstest]
#[case::matching_pod_hydrates(
    ("creating", None),
    HydrationPod::Matching,
    Some(ExecutionRoutabilityCheck::Hydrated)
)]
#[case::routable_row_needs_no_apiserver(
    ("running", Some(UNDIALED_POD_IP)),
    HydrationPod::Forbidden,
    Some(ExecutionRoutabilityCheck::AlreadyRoutable)
)]
#[case::absent_pod_is_not_routable(
    ("creating", None),
    HydrationPod::Absent,
    Some(ExecutionRoutabilityCheck::NotRoutable)
)]
#[case::apiserver_error_is_an_error(("creating", None), HydrationPod::Forbidden, None)]
#[tokio::test(flavor = "current_thread")]
async fn routability_check_answers_with_the_hydration_verdict(
    #[case] (initial_state, initial_pod_ip): (&str, Option<&str>),
    #[case] apiserver: HydrationPod,
    #[case] expected: Option<ExecutionRoutabilityCheck>,
) -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "restoring").await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            generation: 2,
            pod_uid: None,
            pod_ip: initial_pod_ip,
            state: initial_state,
            ..ExecutionSeed::running(HYDRATE_POD, "unused")
        },
    )
    .await?;
    let (client, _log) = scripted_kube_client(move |_request| match apiserver {
        HydrationPod::Absent => kube_status(StatusCode::NOT_FOUND, "NotFound"),
        HydrationPod::Matching => pod_reply(&sandbox_pod(
            HYDRATE_POD,
            "hydrate-uid",
            sandbox_id,
            2,
            "Running",
            Some("192.0.2.9"),
        )),
        HydrationPod::Forbidden => kube_status(StatusCode::FORBIDDEN, "Forbidden"),
        HydrationPod::PriorGeneration => unreachable!("no case scripts a predecessor's pod"),
    });
    let substrate = Substrate::from_kubernetes(substrate_with_stale_cached_pod(
        &db.pool, client, sandbox_id,
    ));

    let check = substrate
        .ensure_routable_execution(sandbox_id, Duration::from_secs(5))
        .await;

    assert_eq!(check.as_ref().ok().copied(), expected, "{check:?}");
    Ok(())
}

/// On Kubernetes, a suspend requested through `Substrate`, as the sandbox
/// controller does, finishes after its request waiter disconnects:
/// `KubernetesSubstrate`'s inherent `suspend_execution` stops with its caller,
/// and the adapter dispatch must reach the tracked one instead.
#[tokio::test(flavor = "current_thread")]
async fn substrate_suspend_finishes_after_its_waiter_disconnects() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sandbox_id = SandboxId::new();
    let pod_name = "space-sbx-detached-suspend-g1";
    let artifact = LocalArtifactId::new();
    insert_unplaced_k8s_sandbox(&db.pool, sandbox_id, "suspending").await?;
    mark_suspend_artifact(&db.pool, sandbox_id, artifact).await?;
    insert_execution(
        &db.pool,
        sandbox_id,
        ExecutionSeed {
            k8s_node_name: None,
            state: "suspended",
            ..ExecutionSeed::running(pod_name, "detached-suspend-uid")
        },
    )
    .await?;
    // The pod DELETE holds until the waiter is gone.
    let delete_seen = Arc::new(tokio::sync::Notify::new());
    let release_delete = Arc::new(tokio::sync::Semaphore::new(0));
    let (client, _log) = scripted_kube_client_async({
        let delete_seen = Arc::clone(&delete_seen);
        let release_delete = Arc::clone(&release_delete);
        move |request| {
            let delete_seen = Arc::clone(&delete_seen);
            let release_delete = Arc::clone(&release_delete);
            async move {
                if request.path != pod_path(pod_name) {
                    return kube_status(StatusCode::BAD_REQUEST, "BadRequest");
                }
                match request.method {
                    Method::DELETE => {
                        delete_seen.notify_one();
                        let _permit = release_delete.acquire().await;
                        kube_status(StatusCode::OK, "Success")
                    }
                    _ => kube_status(StatusCode::NOT_FOUND, "NotFound"),
                }
            }
        }
    });
    let mut kubernetes = substrate_with_store_and_client(db.pool.clone(), client);
    kubernetes.k8s.k8s_blocking_delete_timeout = BLOCKING_DELETE_TIMEOUT;
    let task_tracker = task_tracker(&kubernetes);
    let substrate = Substrate::from_kubernetes(kubernetes);

    let waiter = tokio::spawn(async move { substrate.suspend_execution(sandbox_id).await });
    tokio::time::timeout(Duration::from_secs(5), delete_seen.notified())
        .await
        .map_err(|_| "the suspend never reached its pod retirement")?;
    waiter.abort();
    assert!(
        waiter
            .await
            .expect_err("the waiter was aborted")
            .is_cancelled()
    );
    release_delete.add_permits(1);
    task_tracker.close();
    tokio::time::timeout(Duration::from_secs(5), task_tracker.wait())
        .await
        .map_err(|_| "the detached suspend never finished")?;

    assert_eq!(sandbox_lifecycle(&db.pool, sandbox_id).await?, "suspended");
    assert_eq!(active_execution_count(&db.pool, sandbox_id).await?, 0);
    Ok(())
}
