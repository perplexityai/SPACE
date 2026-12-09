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

    use crate::store::K8sStore as Ks;
    use crate::{test_fixtures as sd, test_substrate::substrate_with_pod_cache_feed as feed_sub};
    use std::sync::{Arc, atomic::AtomicBool, atomic::Ordering::SeqCst};
    use {axum::http::Method, axum::http::StatusCode, k8s_openapi::api::core::v1::Pod};

    let db = pplx_space_db_test_fixtures::pg_test_db().await?;
    let sid = SandboxId::new();
    insert_suspended(&db.pool, sid).await?;
    pplx_space_sandbox_test_fixtures::matrix::stored_lifecycle(&db.pool, sid, "restoring").await?;
    let nf = || sd::kube_status(StatusCode::NOT_FOUND, "NotFound");
    let (client, log) = sd::scripted_kube_client(move |_| nf());
    let pn = Ks::execution_pod_name(sid, 2);
    let pn3 = Ks::execution_pod_name(sid, 3);
    let k_id = SandboxPodKey::SandboxId.as_str();
    let k_gen = SandboxPodKey::ExecutionGeneration.as_str();
    let k_uri = SandboxPodKey::SuspendRestoreStorageUri.as_str();
    let ann = serde_json::json!({ k_id: sid.to_string(), k_gen: "2", k_uri: REMOTE_URI });
    let cached_pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": pn, "namespace": "space", "uid": "stale-uid", "annotations": ann },
        "status": { "phase": "Running", "podIP": "10.0.0.77" }
    }))?;
    let (cp2, pl) = (cached_pod.clone(), db.pool.clone());
    let (sub, _f) = feed_sub(pl.clone(), client, 9090, vec![cached_pod.clone()], true);
    let claim = sub.store.ensure_active_execution_claim(sid).await?;
    let (sbx, r_uri) = (fetch_sandbox(&pl, sid).await?.unwrap(), Some(REMOTE_URI));
    sub.ensure_pod_exists(&sbx, None, None, r_uri, Default::default())
        .await
        .map_err(|e| e.into_error())?;
    let row = sub.store.active_execution_status(sid).await?.unwrap();
    {
        let reqs = log.lock().unwrap();
        let exp = format!("/api/v1/namespaces/space/pods/{pn}");
        assert!(claim.created && row.pod_uid.is_none() && row.pod_ip.is_none() && reqs.len() == 1);
        assert!(reqs[0].method == Method::GET && reqs[0].path == exp);
    }
    let ann3 = serde_json::json!({ k_id: sid.to_string(), k_gen: "3", k_uri: REMOTE_URI });
    let g3_pod: Pod = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": { "name": pn3, "namespace": "space", "uid": "g3-uid", "annotations": ann3 },
        "status": { "phase": "Pending" }
    }))?;
    let g3_c = g3_pod.clone();
    let conflict = Arc::new(AtomicBool::new(true));
    let cf = Arc::clone(&conflict);
    let (c2, log2) = sd::scripted_kube_client(move |req| match req.method {
        Method::GET if req.path.ends_with(&pn3) => sd::pod_reply(&g3_c),
        Method::GET if req.path.contains("/pods/") => sd::pod_reply(&cp2),
        Method::POST => sd::pod_reply(&g3_c),
        Method::DELETE if cf.load(SeqCst) => sd::kube_status(StatusCode::CONFLICT, "Conflict"),
        _ => sd::kube_status(StatusCode::NOT_FOUND, "NotFound"),
    });
    let (sub2, _f2) = feed_sub(pl, c2, 9090, vec![cached_pod, g3_pod], true);
    let (st2, u_st) = (&sub2.store, Some("stale-uid"));
    let ens = || sub2.ensure_pod_exists(&sbx, None, None, r_uri, Default::default());
    let (tx_r, _rx_r) = tokio::sync::oneshot::channel();
    let rp = ((sid, 2), (u_st, row.updated_at), (None, None));
    assert!(st2.revoked_pre(rp, tx_r).await?.is_some());
    ens().await.map_err(|e| e.into_error())?;
    let row2 = st2.active_execution_status(sid).await?.unwrap();
    {
        let lg = log2.lock().unwrap();
        let del = lg.iter().find(|r| r.method == Method::DELETE);
        let del_uid = del.and_then(|r| r.body.as_ref()?.pointer("/preconditions/uid")?.as_str());
        assert_eq!((row2.generation, del_uid), (2, u_st));
    }
    conflict.store(false, SeqCst);
    ens().await.map_err(|e| e.into_error())?;
    let row3 = st2.active_execution_status(sid).await?.unwrap();
    assert!(row3.generation == 3 && row3.pod_uid.as_ref().map(|u| u.as_str()) == Some("g3-uid"));
    log2.lock().unwrap().clear();
    let rev3 = (row3.updated_at, row3.updated_at, std::time::Instant::now());
    let rk3 = (sid, 3, "g3-uid".into());
    st2.revoked_pods.lock().unwrap().insert(rk3, rev3);
    ens().await.map_err(|e| e.into_error())?;
    let lg3 = log2.lock().unwrap();
    assert!(!lg3.iter().any(|r| r.method == Method::DELETE));
    assert!(!st2.is_revoked_pod(sid, 3, Some("g3-uid")));
    Ok(())
}
