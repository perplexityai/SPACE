//! A restore's pod create under a v2 drain of the node it would land on.
//! A restore whose only source is that node, and a create with no restore
//! context on a row whose node is under a v2 drain, answer the drain's
//! retryable refusal and create no pod; nothing else changes.

use super::*;
use crate::test_fixtures::{mock_kubernetes_client, substrate_with_store_and_client};
use pplx_space_substrate::fetch_sandbox;
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use std::sync::Mutex;

const REMOTE_URI: &str = "s3://space-test/suspended-full?region=us-east-1";

/// A `suspended` sandbox whose generation 1 is retired and whose suspend
/// artifact is its current local artifact, so its next pod is generation 2
/// with prior state.
async fn insert_suspended(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    seed::suspended_sandbox(
        pool,
        sandbox_id,
        &format!("space-sbx-{sandbox_id}-g1"),
        "retired-pod-uid",
    )
    .await
}

/// A `paused` sandbox whose only execution, generation 1, lost its pod while
/// the node's full backup of it was still uploading: created, started,
/// paused, its backup registered `creating`, and its execution retired as
/// `forgotten`. That backup is its prior state, so its next pod is
/// generation 2 with prior state and no restore source.
async fn paused_with_a_backup_in_flight(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    use pplx_space_sandbox_store::action_stamp::{ActionStamp, StartSubstrate};

    seed::creating_sandbox(pool, sandbox_id).await?;
    let generation =
        seed::claim_execution(pool, sandbox_id, &format!("space-sbx-{sandbox_id}-g1")).await?;
    seed::record_pod(
        pool,
        sandbox_id,
        generation,
        "backed-up-pod-uid",
        Some("10.0.0.5"),
    )
    .await?;
    seed::stamp(
        pool,
        sandbox_id,
        ActionStamp::Start(StartSubstrate::ClaimsRestoring),
    )
    .await?;
    seed::stamp(pool, sandbox_id, ActionStamp::Pause).await?;
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::new();
    let mut tx = pool.begin().await?;
    let (_, outcome) = pplx_space_snapshot_store::insert(
        &mut *tx,
        &pplx_space_snapshot_store::NewSnapshot::new(
            snapshot_id,
            sandbox_id,
            pplx_space_snapshot_model::SnapshotKind::Full,
            pplx_space_snapshot_model::SnapshotState::Creating,
            pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            pplx_space_artifact_model::ExactStorageUri::parse(&format!(
                "s3://space-test/{sandbox_id}/{snapshot_id}?region=us-east-1"
            ))?,
        )
        .with_artifact(pplx_space_snapshot_store::SnapshotArtifact::new(
            Some(LocalArtifactId::new()),
            pplx_space_snapshot_model::ArtifactKind::Full,
            pplx_space_snapshot_model::ArtifactOrigin::Suspend,
            None,
        )?)
        .with_generation(Some(ExecutionGeneration::new(generation)?)),
    )
    .await?;
    tx.commit().await?;
    if outcome != pplx_space_snapshot_store::InsertOutcome::Created {
        return Err("the backup was already registered".into());
    }
    seed::retire_active(pool, sandbox_id, "forgotten").await
}

/// A worker registered as Kubernetes node `k8s_node_name` in drain `engine`
/// and `phase`, each reached the way the drain's writers reach it, except a
/// drain under an engine this build doesn't know, written raw. Each case
/// names its own node, so cases sharing a database stay independent.
async fn insert_source_node(
    pool: &PgPool,
    k8s_node_name: &str,
    engine: Option<&str>,
    phase: Option<&'static str>,
) -> TestResult<NodeId> {
    use pplx_space_node_model::NodeDrainMode;
    use pplx_space_node_registration_store::drain_v2;
    let node_id = NodeId::new();
    seed::k8s_worker(pool, node_id, k8s_node_name).await?;
    match (engine, phase) {
        (None, None) => {}
        // A v1 `:drain`, forced.
        (None, Some(phase)) => {
            seed::drain_phase(pool, node_id, Some("draining"), Some(NodeDrainMode::Forced)).await?;
            if phase != "draining" {
                seed::drain_phase(pool, node_id, Some(phase), None).await?;
            }
        }
        (Some("v2"), phase) => {
            // The admin route's v2 `:drain`: the phase write, then the
            // drain's status, in one transaction.
            let mut tx = pool.begin().await?;
            let started = pplx_space_node_registration_store::drain_write::update_drain_columns(
                &mut *tx,
                node_id,
                pplx_space_node_registration_store::drain_write::DrainColumnsUpdate {
                    phase: Some("draining"),
                    set_started_at: true,
                    clear_started_at: false,
                    terminate_decrement_capacity: None,
                    drain_mode: None,
                },
            )
            .await?;
            if !started {
                return Err("no node took the drain".into());
            }
            drain_v2::start_v2_drain(&mut *tx, node_id, 0).await?;
            tx.commit().await?;
            let generation = drain_v2::drain_v2_columns(pool, node_id)
                .await?
                .and_then(|columns| columns.status)
                .ok_or("the v2 drain wrote no status")?
                .generation;
            let generation = i64::try_from(generation)?;
            match phase {
                Some("draining") => {}
                // `:undrain`: the phase write leaves the engine and the status,
                // the cancel the controller finishes.
                None => seed::drain_phase(pool, node_id, None, None).await?,
                Some("drained" | "terminating") => {
                    // The node's finished report, then the controller's
                    // `draining -> drained`.
                    let report = drain_v2::StoredV2Report::default();
                    if !drain_v2::record_v2_report(pool, node_id, generation, &report, &[], &[])
                        .await?
                        || !drain_v2::advance_v2_drained(pool, node_id, generation).await?
                    {
                        return Err("the v2 drain did not reach drained".into());
                    }
                    if phase == Some("terminating") {
                        // `:terminate`.
                        seed::drain_phase(pool, node_id, Some("terminating"), None).await?;
                    }
                }
                Some(other) => return Err(format!("no v2 drain phase {other}").into()),
            }
        }
        // Rollback residue: a drain under an engine a newer release starts,
        // left on the node after a rollback to this build. Readers map an
        // engine this build doesn't know to `Unknown` (`NodeDrain::from_columns`)
        // and node registration keeps such a drain; no verb of this build
        // writes one.
        (Some(engine), Some(phase)) => {
            sqlx::query(pplx_space_sql_locator::sql!(
                "UPDATE nodes
                    SET drain_phase = $3, drain_started_at = NOW(), drain_engine = $2,
                        drain_status = '{\"generation\": 1, \"deadline_at\": 0}'::JSONB
                  WHERE id = $1"
            ))
            .bind(node_id)
            .bind(engine)
            .bind(phase)
            .execute(pool)
            .await?;
        }
        (Some(other), None) => return Err(format!("no drain engine {other}").into()),
    }
    Ok(node_id)
}

/// The refusal is the drain's own: 503 with `Retry-After`, the answer a
/// caller retries rather than a terminal failure.
fn assert_retryable_drain_refusal(case: &str, error: SubstrateError) {
    assert!(
        matches!(error, SubstrateError::NodeSealed { .. }),
        "{case}: {error:?}"
    );
    let response = axum::response::IntoResponse::into_response(
        pplx_space_substrate::ControllerError::from(error),
    );
    assert_eq!(
        response.status(),
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        "{case}"
    );
    assert!(
        response
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER),
        "{case}"
    );
}

/// The drain of the restore's source node, and whether a node-only restore
/// from it is refused: every v2 phase, its cancel included, and a drain this
/// build doesn't know; never a v1 drain or none.
const SOURCE_DRAINS: [(&str, Option<&str>, Option<&'static str>, bool); 7] = [
    ("no drain", None, None, false),
    ("v1 forced draining", None, Some("draining"), false),
    ("v2 draining", Some("v2"), Some("draining"), true),
    ("v2 cancel pending", Some("v2"), None, true),
    ("v2 drained", Some("v2"), Some("drained"), true),
    ("v2 terminating", Some("v2"), Some("terminating"), true),
    ("an unknown engine", Some("v3"), Some("draining"), true),
];

/// A suspended sandbox's restore whose only source is its node is not
/// pre-bound to that node while a v2 drain holds it: it answers the
/// retryable refusal and creates no pod. Outside one it is still bound
/// there, and with a remote copy it is created whatever the drain, keeping
/// the node as a preference only.
#[tokio::test(flavor = "current_thread")]
async fn a_node_only_restore_is_not_pinned_to_a_v2_draining_node() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    for (drain, (case, engine, phase, refused)) in SOURCE_DRAINS.into_iter().enumerate() {
        for remote_uri in [None, Some(REMOTE_URI)] {
            let case = format!("{case}, remote copy: {}", remote_uri.is_some());
            let source_node = format!("source-node-{drain}-{}", remote_uri.is_some());
            let sandbox_id = SandboxId::new();
            insert_suspended(&pool, sandbox_id).await?;
            insert_source_node(&pool, &source_node, engine, phase).await?;
            let creates = Arc::new(Mutex::new(Vec::new()));
            let substrate = substrate_with_store_and_client(
                pool.clone(),
                mock_kubernetes_client(Arc::clone(&creates)),
            );
            let sandbox = fetch_sandbox(&pool, sandbox_id)
                .await?
                .expect("the fixture just inserted this sandbox");

            let result = substrate
                .ensure_pod_exists(
                    &sandbox,
                    None,
                    Some(source_node.as_str()),
                    remote_uri,
                    Default::default(),
                )
                .await
                .map_err(|error| error.into_error());

            let creates = creates.lock().unwrap().clone();
            if refused && remote_uri.is_none() {
                assert_retryable_drain_refusal(&case, result.expect_err(&case));
                assert!(creates.is_empty(), "{case}: {creates:#?}");
            } else {
                let [pod] = creates.as_slice() else {
                    panic!(
                        "{case}: expected one pod, created {} (result: {result:?})",
                        creates.len()
                    );
                };
                assert_eq!(
                    pod.pointer("/spec/nodeName")
                        .and_then(serde_json::Value::as_str),
                    remote_uri.is_none().then_some(source_node.as_str()),
                    "{case}: only a node-only restore is pre-bound"
                );
            }
        }
    }
    Ok(())
}

/// A paused sandbox's next generation with prior state but no restore source
/// has no restore context. Under a v2 drain of its node that is the drain's
/// retryable refusal; outside one it stays the terminal
/// `RestoreContextUnavailable`. Neither creates a pod.
#[tokio::test(flavor = "current_thread")]
async fn no_restore_context_is_retryable_only_under_a_v2_drain() -> TestResult {
    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let pool = db.pool.clone();
    for (drain, (case, engine, phase, retryable)) in [
        ("no drain", None, None, false),
        ("v1 forced draining", None, Some("draining"), false),
        ("v2 draining", Some("v2"), Some("draining"), true),
        ("v2 cancel pending", Some("v2"), None, true),
    ]
    .into_iter()
    .enumerate()
    {
        for generation in [2, 3] {
            let case = &format!("{case}, next generation {generation}");
            let sandbox_id = SandboxId::new();
            if generation == 2 {
                paused_with_a_backup_in_flight(&pool, sandbox_id).await?;
            } else {
                seed::paused_after_restore(
                    &pool,
                    sandbox_id,
                    &format!("space-sbx-{sandbox_id}-g1"),
                    &format!("space-sbx-{sandbox_id}-g2"),
                )
                .await?;
            }
            let node_id = insert_source_node(
                &pool,
                &format!("home-node-{drain}-g{generation}"),
                engine,
                phase,
            )
            .await?;
            // The node its last pod was scheduled on, as the pod's placement
            // records it.
            let mut tx = pool.begin().await?;
            pplx_space_sandbox_store::wake::record_pod_node_placement(
                &mut *tx, sandbox_id, node_id,
            )
            .await?;
            tx.commit().await?;
            let creates = Arc::new(Mutex::new(Vec::new()));
            let substrate = substrate_with_store_and_client(
                pool.clone(),
                mock_kubernetes_client(Arc::clone(&creates)),
            );
            let sandbox = fetch_sandbox(&pool, sandbox_id)
                .await?
                .expect("the fixture just inserted this sandbox");

            let error = substrate
                .ensure_pod_exists(&sandbox, None, None, None, Default::default())
                .await
                .map_err(|error| error.into_error())
                .expect_err(case);

            if retryable {
                assert_retryable_drain_refusal(case, error);
            } else {
                assert!(
                    matches!(error, SubstrateError::RestoreContextUnavailable { .. }),
                    "{case}: {error:?}"
                );
            }
            assert!(creates.lock().unwrap().is_empty(), "{case}");
        }
    }
    Ok(())
}
