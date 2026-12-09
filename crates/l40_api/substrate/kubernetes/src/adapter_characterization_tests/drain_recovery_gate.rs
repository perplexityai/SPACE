//! The recovery gate through the adapter's entry paths: a `started`
//! sandbox whose runtime is unreachable, on a node under a v2 drain, isn't
//! recovered elsewhere by any of them. The adapter's runtime client (the
//! mid-call wake an access runs into), its access client, the wake and dial
//! once started, and the started recovery itself each answer the drain's
//! retryable 503 and claim no execution: while the node suspends the
//! sandbox its row still reads `started`, and a cold boot elsewhere would
//! run a second copy of it. The `spaced` fallback's own entry is covered in
//! `pplx-space-api`'s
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
    EvacuationVerdict, ReleaseReason, ReportedEvacuation, evacuation_verdicts,
};
use pplx_space_sandbox_store::ingest::SuspendedCaptureFinalizationCandidate;

use super::super::test_fixtures::{
    KubeLog, kube_status, pod_path, pod_reply, requests_matching, scripted_kube_client,
};
use super::super::test_fixtures::{substrate_with_store, substrate_with_store_and_client};
use super::*;
use pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox;

/// A Kubernetes worker [`node_in_drain`] registered: its node id and the
/// name and UID of its Kubernetes Node.
struct DrainNode {
    id: pplx_space_accounts::NodeId,
    name: String,
    uid: String,
}

/// A registered Kubernetes worker in the drain that `engine` and `phase`
/// name (both `None`: no drain; `engine` `None` with a phase: a v1 drain),
/// each reached through the drain's own writes: the admin `:drain` that
/// starts it, the controller's finished report and `drained` advance, or the
/// `:undrain` that cancels a v2 drain; a drain under an engine this build
/// doesn't know is written raw. Each call registers its own node.
async fn node_in_drain(
    pool: &PgPool,
    engine: Option<&str>,
    phase: Option<&str>,
) -> Result<DrainNode, BoxError> {
    use pplx_space_node_registration_store::drain_v2;
    use pplx_space_node_registration_store::drain_write::{
        DrainColumnsUpdate, update_drain_columns,
    };

    let name = format!("drain-node-{}", Uuid::now_v7().simple());
    let node_id = pplx_space_k8s_node_id::space_k8s_node_id(&name, "worker");
    let uid = format!("{name}-uid");
    let mut tx = pool.begin().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *tx,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name: &name,
            uid: &uid,
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("10.0.0.82"),
            state: "ready",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if !registered {
        return Err("the node registration wrote nothing".into());
    }
    tx.commit().await?;
    let drain = DrainColumnsUpdate {
        phase: Some("draining"),
        set_started_at: true,
        clear_started_at: false,
        terminate_decrement_capacity: None,
        drain_mode: Some(pplx_space_node_model::NodeDrainMode::Gentle),
    };
    match engine {
        None => {
            if let Some(phase) = phase {
                if phase != "draining" {
                    return Err(format!("no v1 drain phase {phase}").into());
                }
                if !update_drain_columns(pool, node_id, drain).await? {
                    return Err("no node to drain".into());
                }
            }
        }
        Some("v2") => {
            let mut tx = pool.begin().await?;
            if !update_drain_columns(&mut *tx, node_id, drain).await? {
                return Err("no node to drain".into());
            }
            drain_v2::start_v2_drain(&mut *tx, node_id, 0).await?;
            tx.commit().await?;
            match phase {
                Some("draining") => {}
                Some("drained") => {
                    let generation = drain_v2::drain_v2_columns(pool, node_id)
                        .await?
                        .and_then(|columns| columns.status)
                        .ok_or("the drain wrote no status")?
                        .generation;
                    let generation = i64::try_from(generation)?;
                    let finished = drain_v2::StoredV2Report::default();
                    if !drain_v2::record_v2_report(pool, node_id, generation, &finished, &[], &[])
                        .await?
                        || !drain_v2::advance_v2_drained(pool, node_id, generation).await?
                    {
                        return Err("the drain did not advance to drained".into());
                    }
                }
                None => {
                    let undrain = DrainColumnsUpdate {
                        phase: None,
                        set_started_at: false,
                        clear_started_at: true,
                        ..drain
                    };
                    if !update_drain_columns(pool, node_id, undrain).await? {
                        return Err("no node to undrain".into());
                    }
                }
                Some(other) => return Err(format!("no drain phase {other}").into()),
            }
        }
        // Rollback residue: a drain under an engine a newer release starts,
        // left on the node after a rollback to this build. Readers map an
        // engine this build doesn't know to `Unknown` (`NodeDrain::from_columns`)
        // and node registration keeps such a drain; no verb of this build
        // writes one.
        Some(engine) => {
            sqlx::query(sql!(
                "UPDATE nodes
                    SET drain_phase = $2, drain_started_at = NOW(), drain_engine = $3,
                        drain_status = '{\"generation\": 1, \"deadline_at\": 0}'::JSONB
                  WHERE id = $1"
            ))
            .bind(node_id)
            .bind(phase)
            .bind(engine)
            .execute(pool)
            .await?;
        }
    }
    Ok(DrainNode {
        id: node_id,
        name,
        uid,
    })
}

/// Place the sandbox on `node_id`, as tracking its pod records the pod's
/// node.
async fn place_on(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: pplx_space_accounts::NodeId,
) -> TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::wake::record_pod_node_placement(&mut *tx, sandbox_id, node_id)
        .await?;
    tx.commit().await?;
    Ok(())
}

/// A `started` sandbox with no pod, active on a node under a v2 drain in
/// `phase` (`None`: its cancel pending).
async fn started_on_a_v2_node(
    pool: &PgPool,
    phase: Option<&str>,
) -> Result<(SandboxId, Sandbox), BoxError> {
    let sandbox_id = SandboxId::new();
    insert_unplaced_k8s_sandbox(pool, sandbox_id, "started").await?;
    let node_id = node_in_drain(pool, Some("v2"), phase).await?.id;
    place_on(pool, sandbox_id, node_id).await?;
    let sandbox = pplx_space_substrate::fetch_sandbox(pool, sandbox_id)
        .await?
        .ok_or("the inserted sandbox")?;
    Ok((sandbox_id, sandbox))
}

async fn executions(pool: &PgPool, sandbox_id: SandboxId) -> Result<i64, BoxError> {
    Ok(i64::try_from(
        debug_reads::executions(pool, sandbox_id).await?.len(),
    )?)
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
    let charge = pplx_space_substrate::RecoveryCharge::exempt_for_tests;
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
    insert_unplaced_k8s_sandbox(pool, sandbox_id, lifecycle.as_str()).await?;
    let node = node_in_drain(pool, engine, phase).await?;
    let pod_name = K8sStore::execution_pod_name(sandbox_id, 1);
    insert_execution(
        pool,
        sandbox_id,
        ExecutionSeed {
            k8s_node_name: None,
            ..ExecutionSeed::running(&pod_name, "uid-lost")
        },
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
    let substrate = substrate_with_store_and_client(pool.clone(), client);
    // The pod was scheduled on the drained worker: its placement records
    // that node on the active execution and the sandbox, as tracking the pod
    // does.
    substrate
        .store
        .persist_pod_node_placement(super::super::store::PodNodePlacement {
            sandbox_id,
            node_name: &node.name,
            node_uid: &node.uid,
            node_id: node.id,
            role: pplx_space_node_model::NodeRole::Worker,
            address: Some("10.0.0.82"),
            instance_id: None,
        })
        .await?;
    Ok((sandbox_id, node.id, substrate, log))
}

/// `(placement, active_node_id)` of the sandbox's row.
async fn placement(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> Result<(String, Option<pplx_space_accounts::NodeId>), BoxError> {
    let row = pplx_space_sandbox_store::get(pool, sandbox_id)
        .await?
        .ok_or("no sandbox row")?;
    Ok((row.placement, row.active_node_id))
}

/// The node's ready, stored full suspend backup of the sandbox, which it
/// registers once its upload finishes; returns its local artifact.
async fn insert_ready_suspend_backup(
    pool: &PgPool,
    sandbox_id: SandboxId,
    node_id: pplx_space_accounts::NodeId,
) -> Result<(pplx_space_snapshot_model::SnapshotId, Uuid), BoxError> {
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    let local_artifact_id = pplx_space_snapshot_model::LocalArtifactId::new();
    let mut tx = pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(
        &mut *tx,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            pplx_space_snapshot_model::SnapshotKind::Full,
            pplx_space_snapshot_model::SnapshotState::Ready,
            OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(
                "s3://space-test/suspend-backup?region=us-east-1",
            )?,
        )
        .with_source_node_id(Some(node_id))
        .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(local_artifact_id),
            pplx_space_snapshot_model::ArtifactKind::Full,
            pplx_space_snapshot_model::ArtifactOrigin::Suspend,
            None,
        )?),
    )
    .await?;
    tx.commit().await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the suspend backup was already registered".into());
    }
    let local_artifact_id = local_artifact_id.as_uuid();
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
            .map(|candidate| SuspendedCaptureFinalizationCandidate {
                sandbox_id: candidate.sandbox_id,
                clear_marker: candidate.clear_marker,
                published_artifact: None,
                published_execution_identity: None,
                captured_artifact: candidate.captured_artifact,
            })
            .collect::<Vec<_>>();
    let finalized =
        pplx_space_sandbox_store::ingest::finalize_suspended_with_captures(&mut *tx, &candidates)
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
    let charge = pplx_space_substrate::RecoveryCharge::exempt_for_tests;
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
                let sandbox = pplx_space_substrate::fetch_sandbox(pool, sandbox_id)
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
                let reported = ReportedEvacuation {
                    sandbox_id,
                    artifact_id: local_artifact_id,
                };
                assert_eq!(
                    evacuation_verdicts(pool, node_id, &[reported]).await?,
                    [EvacuationVerdict::Released(ReleaseReason::Durable)],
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
    let charge = pplx_space_substrate::RecoveryCharge::exempt_for_tests;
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
