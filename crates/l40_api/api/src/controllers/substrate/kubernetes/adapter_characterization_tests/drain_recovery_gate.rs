//! The recovery gate through the adapter's entry paths: a `started`
//! sandbox whose runtime is unreachable, on a node under a v2 drain, isn't
//! recovered elsewhere by any of them. The adapter's runtime client (the
//! mid-call wake an access runs into), its access client, the wake and dial
//! once started, and the started recovery itself each answer the drain's
//! retryable 503 and claim no execution: while the node suspends the
//! sandbox its row still reads `started`, and a cold boot elsewhere would
//! run a second copy of it. The `spaced` fallback's own entry is covered in
//! `controllers::sandbox::lifecycle::drain_guard_postgres_tests`.
//!
//! The gate reads the drain through the row's `active_node_id`, so it also
//! needs the call's own pod resolution to leave the row placed when it finds
//! the pod the node's suspend tore down gone or terminal. The node's drain
//! suspends a `paused` VM too, even while it holds, and the calls that may
//! reach a paused row's runtime (stats, list-snapshots) resolve its pod the
//! same way. Under a v2 drain that resolution leaves a `started` or `paused`
//! row placed, and the ready backup's projection then finalizes it as
//! `suspended`, which the drain's evacuation verdict counts as durable.
//! Without one, that resolution still unplaces the row.

use axum::http::{Method, StatusCode};
use pplx_space_sandbox_model::SandboxLifecycle;
use pplx_space_sandbox_store::drain_terminate::evacuation_verdict::{
    EvacuationVerdict, ReleaseReason, evacuation_verdict,
};
use pplx_space_sandbox_store::ingest::SuspendedFinalizationCandidate;

use super::super::scripted_test_doubles::{
    KubeLog, kube_status, pod_path, pod_reply, requests_matching, scripted_kube_client,
};
use super::super::tests::{
    insert_test_sandbox_row, substrate_with_store, substrate_with_store_and_client,
};
use super::*;

/// A `started` sandbox with no pod, active on a node under a v2 drain in
/// `phase` (`None`: its cancel pending).
async fn started_on_a_v2_node(
    pool: &PgPool,
    phase: Option<&str>,
) -> Result<(SandboxId, Sandbox), BoxError> {
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(pool, sandbox_id, "started").await?;
    let node_id = pplx_space_accounts::NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state, drain_phase, drain_started_at,
                            drain_engine, drain_status)
         VALUES ($1, '10.0.0.82', 'worker', 'k8s', 'ready', $2, NOW(), 'v2',
                 '{\"generation\": 1, \"deadline_at\": 0}'::JSONB)"
    ))
    .bind(node_id)
    .bind(phase)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2, target_node_id = $2 WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .execute(pool)
    .await?;
    let sandbox = crate::controllers::sandbox::fetch_sandbox(pool, sandbox_id)
        .await?
        .ok_or("the inserted sandbox")?;
    Ok((sandbox_id, sandbox))
}

async fn executions(pool: &PgPool, sandbox_id: SandboxId) -> Result<i64, BoxError> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT COUNT(*) FROM sandbox_k8s_executions WHERE sandbox_id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// The recovery gate's refusal: the drain's 503 with `Retry-After`.
fn assert_recovery_refused(error: ControllerError, path: &str) {
    assert_eq!(error.status(), 503, "{path}: {error:?}");
    assert!(
        error.to_string().contains("is not recovered elsewhere"),
        "{path}: {error}"
    );
    let response = axum::response::IntoResponse::into_response(error);
    assert!(
        response
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER),
        "{path}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn no_entry_path_recovers_a_started_sandbox_under_a_v2_drain() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = &db.pool;
    let substrate = substrate_with_store(pool.clone());
    let charge = crate::controllers::substrate::RecoveryCharge::exempt_for_tests;
    for phase in [Some("draining"), None, Some("drained")] {
        let (sandbox_id, sandbox) = started_on_a_v2_node(pool, phase).await?;
        let budget = Duration::from_secs(10);
        let runtime = tokio::time::timeout(
            budget,
            SubstrateAdapter::runtime_client(&substrate, sandbox_id, charge()),
        )
        .await?;
        assert_recovery_refused(runtime.err().ok_or("refused")?, "runtime_client");

        let access = tokio::time::timeout(
            budget,
            SubstrateAdapter::access_runtime_client(
                &substrate,
                SandboxApiMetricIdentity::native("test"),
                &sandbox,
                ExecutionActivityKind::Access,
                budget,
                charge(),
            ),
        )
        .await?;
        assert_recovery_refused(access.err().ok_or("refused")?, "access_runtime_client");

        let dial = tokio::time::timeout(
            budget,
            substrate.wake_and_dial_once_started(
                &sandbox,
                budget,
                SandboxApiMetricIdentity::native("test"),
                charge(),
            ),
        )
        .await?;
        assert_recovery_refused(dial.err().ok_or("refused")?, "wake_and_dial_once_started");

        let recovery = tokio::time::timeout(
            budget,
            SubstrateAdapter::wake_execution(
                &substrate,
                SandboxApiMetricIdentity::native("test"),
                &sandbox,
                budget,
                None,
                charge(),
            ),
        )
        .await?;
        assert_recovery_refused(
            ControllerError::from(recovery.err().ok_or("refused")?),
            "started recovery",
        );
        assert_eq!(executions(pool, sandbox_id).await?, 0, "{phase:?}");
    }
    Ok(())
}

/// What became of the pod of a resident sandbox's `running` execution by
/// the time a call resolves it.
#[derive(Clone, Copy, Debug)]
enum PodFate {
    /// The apiserver has no pod under the execution's name.
    Missing,
    /// The pod is `Failed`, and already gone when the cleanup deletes it.
    Terminal,
}

/// A sandbox in `lifecycle` active on a node whose `drain_engine` and
/// `drain_phase` are `engine` and `phase` (both `None`: no drain), with a
/// `running` execution at generation 1 whose pod met `fate`, and a substrate
/// whose apiserver answers for that pod and refuses every other request,
/// with the apiserver's request log.
async fn resident_with_a_lost_pod(
    pool: &PgPool,
    lifecycle: SandboxLifecycle,
    engine: Option<&str>,
    phase: Option<&str>,
    fate: PodFate,
) -> Result<
    (
        SandboxId,
        pplx_space_accounts::NodeId,
        KubernetesSubstrate,
        KubeLog,
    ),
    BoxError,
> {
    let sandbox_id = SandboxId::new();
    insert_test_sandbox_row(pool, sandbox_id, lifecycle.as_str()).await?;
    let node_id = pplx_space_accounts::NodeId::new();
    sqlx::query(sql!(
        "INSERT INTO nodes (id, address, role, managed_by, state, drain_phase, drain_started_at,
                            drain_engine, drain_status)
         VALUES ($1, '10.0.0.83', 'worker', 'k8s', 'ready', $2,
                 CASE WHEN $2::TEXT IS NULL AND $3::TEXT IS NULL THEN NULL ELSE NOW() END,
                 $3,
                 CASE WHEN $3::TEXT IS NULL THEN NULL
                      ELSE '{\"generation\": 1, \"deadline_at\": 0}'::JSONB END)"
    ))
    .bind(node_id)
    .bind(phase)
    .bind(engine)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "UPDATE sandboxes SET active_node_id = $2, target_node_id = $2 WHERE id = $1"
    ))
    .bind(sandbox_id)
    .bind(node_id)
    .execute(pool)
    .await?;
    let pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
    insert_execution(
        pool,
        sandbox_id,
        ExecutionSeed::running(&pod_name, "uid-lost"),
    )
    .await?;

    let path = pod_path(&pod_name);
    let failed = sandbox_pod(&pod_name, "uid-lost", sandbox_id, 1, "Failed", None);
    let (client, log) = scripted_kube_client(move |request| match (&request.method, fate) {
        (&Method::GET, PodFate::Terminal) if request.path == path => pod_reply(&failed),
        (&Method::GET | &Method::DELETE, _) if request.path == path => {
            kube_status(StatusCode::NOT_FOUND, "NotFound")
        }
        _ => kube_status(StatusCode::BAD_REQUEST, "BadRequest"),
    });
    Ok((
        sandbox_id,
        node_id,
        substrate_with_store_and_client(pool.clone(), client),
        log,
    ))
}

/// `(placement, active_node_id)` of the sandbox's row.
async fn placement(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> Result<(String, Option<pplx_space_accounts::NodeId>), BoxError> {
    Ok(sqlx::query_as(sql!(
        "SELECT placement, active_node_id FROM sandboxes WHERE id = $1"
    ))
    .bind(sandbox_id)
    .fetch_one(pool)
    .await?)
}

/// The node's ready, stored full suspend backup of the sandbox, which it
/// registers once its upload finishes; returns its local artifact.
async fn insert_ready_suspend_backup(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: pplx_space_accounts::NodeId,
) -> Result<(pplx_space_snapshot_model::SnapshotId, Uuid), BoxError> {
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    let local_artifact_id = Uuid::now_v7();
    sqlx::query(sql!(
        "INSERT INTO snapshots (id, sandbox_id, type, state, source_node_id, org_id,
                                local_artifact_id, artifact_kind, artifact_origin)
         VALUES ($1, $2, 'full', 'ready', $3, '00000000-0000-0000-0000-000000000001',
                 $4, 'full', 'suspend')"
    ))
    .bind(snapshot_id)
    .bind(sandbox_id)
    .bind(node_id)
    .bind(local_artifact_id)
    .execute(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         VALUES ($1, 's3://space-test/suspend-backup', '00000000-0000-0000-0000-000000000001')"
    ))
    .bind(snapshot_id)
    .execute(pool)
    .await?;
    Ok((snapshot_id, local_artifact_id))
}

/// The ready-backup projection the internal API's `FinalizeArtifactBackup`
/// runs, in one transaction: lock the sandbox the backup may project, then
/// finalize it as `suspended`. Returns the sandboxes it finalized.
async fn project_ready_backup(
    pool: &PgPool,
    snapshot_id: pplx_space_snapshot_model::SnapshotId,
) -> Result<Vec<SandboxId>, BoxError> {
    let mut tx = pool.begin().await?;
    let candidates =
        pplx_space_sandbox_store::ready_suspend_projection::lock_candidates(&mut *tx, snapshot_id)
            .await?
            .into_iter()
            .map(|candidate| SuspendedFinalizationCandidate {
                sandbox_id: candidate.sandbox_id,
                clear_marker: candidate.clear_marker,
                published_artifact: None,
                published_execution_identity: None,
            })
            .collect::<Vec<_>>();
    let finalized = pplx_space_sandbox_store::ingest::finalize_suspended(&mut *tx, &candidates)
        .await?
        .into_iter()
        .map(|(sandbox_id, _)| sandbox_id)
        .collect();
    tx.commit().await?;
    Ok(finalized)
}

/// While a v2 drain's node suspends a `started` or `paused` sandbox itself,
/// the VM is torn down before the snapshot is durable, so a call can find the
/// pod missing or terminal with the row still `started` or `paused`. Under
/// every v2 phase, its cancel included, and under a drain engine this build
/// doesn't know, the pod resolution leaves the execution active and the row
/// placed on the node: for a `started` row through the runtime and access
/// clients, whose started recovery then answers the drain's 503 and claims
/// no generation 2, and for a `paused` row through the non-recovering client
/// stats and list-snapshots use, which finds no runtime. Once the node's
/// backup is ready, its projection finalizes the row `suspended`, and the
/// drain's evacuation verdict releases it as durable.
#[tokio::test(flavor = "current_thread")]
async fn a_lost_pod_under_a_v2_drain_leaves_a_resident_sandbox_placed_for_its_backup() -> TestResult
{
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = &db.pool;
    let charge = crate::controllers::substrate::RecoveryCharge::exempt_for_tests;
    let budget = Duration::from_secs(10);
    let drains = [
        (Some("v2"), Some("draining")),
        (Some("v2"), Some("drained")),
        (Some("v2"), None),
        (Some("v3"), Some("draining")),
    ];
    for lifecycle in [SandboxLifecycle::Started, SandboxLifecycle::Paused] {
        for (engine, phase) in drains {
            for fate in [PodFate::Missing, PodFate::Terminal] {
                let case = format!("{lifecycle} {engine:?} {phase:?} {fate:?}");
                let (sandbox_id, node_id, substrate, log) =
                    resident_with_a_lost_pod(pool, lifecycle, engine, phase, fate).await?;
                let sandbox = crate::controllers::sandbox::fetch_sandbox(pool, sandbox_id)
                    .await?
                    .ok_or("the inserted sandbox")?;

                if lifecycle == SandboxLifecycle::Started {
                    let runtime = tokio::time::timeout(
                        budget,
                        SubstrateAdapter::runtime_client(&substrate, sandbox_id, charge()),
                    )
                    .await?;
                    assert_recovery_refused(
                        runtime.err().ok_or("refused")?,
                        &format!("runtime_client, {case}"),
                    );
                    let access = tokio::time::timeout(
                        budget,
                        SubstrateAdapter::access_runtime_client(
                            &substrate,
                            SandboxApiMetricIdentity::native("test"),
                            &sandbox,
                            ExecutionActivityKind::Access,
                            budget,
                            charge(),
                        ),
                    )
                    .await?;
                    assert_recovery_refused(
                        access.err().ok_or("refused")?,
                        &format!("access_runtime_client, {case}"),
                    );
                } else {
                    let reachable = tokio::time::timeout(
                        budget,
                        SubstrateAdapter::reachable_runtime_client(&substrate, sandbox_id),
                    )
                    .await??;
                    assert!(reachable.is_none(), "reachable_runtime_client, {case}");
                }
                // Only a terminal pod's cleanup deletes it first.
                assert_eq!(
                    requests_matching(&log, &Method::DELETE).is_empty(),
                    matches!(fate, PodFate::Missing),
                    "{case}"
                );
                assert_eq!(executions(pool, sandbox_id).await?, 1, "{case}");
                assert_eq!(
                    execution_row(pool, sandbox_id, 1).await?.0,
                    "running",
                    "{case}"
                );
                assert_eq!(active_execution_count(pool, sandbox_id).await?, 1, "{case}");
                assert_eq!(
                    sandbox_lifecycle(pool, sandbox_id).await?,
                    lifecycle.as_str(),
                    "{case}"
                );
                assert_eq!(
                    placement(pool, sandbox_id).await?,
                    ("on_node".to_owned(), Some(node_id)),
                    "{case}"
                );

                let (snapshot_id, local_artifact_id) =
                    insert_ready_suspend_backup(pool, sandbox_id, node_id).await?;
                assert_eq!(
                    project_ready_backup(pool, snapshot_id).await?,
                    vec![sandbox_id],
                    "{case}"
                );
                assert_eq!(
                    sandbox_lifecycle(pool, sandbox_id).await?,
                    "suspended",
                    "{case}"
                );
                assert_eq!(
                    execution_row(pool, sandbox_id, 1).await?.0,
                    "suspended",
                    "{case}"
                );
                assert_eq!(
                    evacuation_verdict(pool, node_id, sandbox_id, local_artifact_id).await?,
                    EvacuationVerdict::Released(ReleaseReason::Durable),
                    "{case}"
                );
            }
        }
    }
    Ok(())
}

/// The neutrality twin: with no drain, or a v1 drain, on the node, the same
/// pod resolution retires the execution and unplaces the row, as before
/// drain v2, for a `started` row through the runtime client and for a
/// `paused` row through the non-recovering client.
#[tokio::test(flavor = "current_thread")]
async fn a_lost_pod_without_a_v2_drain_still_unplaces_a_resident_sandbox() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = &db.pool;
    let charge = crate::controllers::substrate::RecoveryCharge::exempt_for_tests;
    let budget = Duration::from_secs(10);
    for lifecycle in [SandboxLifecycle::Started, SandboxLifecycle::Paused] {
        for phase in [None, Some("draining")] {
            for fate in [PodFate::Missing, PodFate::Terminal] {
                let case = format!("{lifecycle} {phase:?} {fate:?}");
                let (sandbox_id, _, substrate, _) =
                    resident_with_a_lost_pod(pool, lifecycle, None, phase, fate).await?;

                if lifecycle == SandboxLifecycle::Started {
                    // Whatever the recovery that follows answers, the
                    // apiserver refuses its pod create.
                    let _ = tokio::time::timeout(
                        budget,
                        SubstrateAdapter::runtime_client(&substrate, sandbox_id, charge()),
                    )
                    .await?;
                } else {
                    let reachable = tokio::time::timeout(
                        budget,
                        SubstrateAdapter::reachable_runtime_client(&substrate, sandbox_id),
                    )
                    .await??;
                    assert!(reachable.is_none(), "{case}");
                }
                assert!(!execution_row(pool, sandbox_id, 1).await?.1, "{case}");
                assert_eq!(
                    placement(pool, sandbox_id).await?,
                    ("unplaced".to_owned(), None),
                    "{case}"
                );
            }
        }
    }
    Ok(())
}
