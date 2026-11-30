//! A restore's pod create under a v2 drain of the node it would land on.
//! A restore whose only source is that node, and a create with no restore
//! context on a row whose node is under a v2 drain, answer the drain's
//! retryable refusal and create no pod; nothing else changes.

use super::*;
use crate::controllers::sandbox::fetch_sandbox;
use crate::controllers::substrate::kubernetes::tests::{
    mock_kubernetes_client, substrate_with_store_and_client,
};
use pplx_space_db_test_fixtures::{SEED_ORG_ID, SEED_USER_ID};
use pplx_space_test_env::TestResult;
use sqlx::PgPool;
use std::sync::Mutex;

const REMOTE_URI: &str = "s3://space-test/suspended-full?region=us-east-1";

/// A sandbox row in `lifecycle` with a retired generation-1 execution and a
/// current local artifact, so its next pod is generation 2 with prior state.
async fn insert_sandbox(pool: &PgPool, sandbox_id: SandboxId, lifecycle: &str) -> TestResult {
    sqlx::query(
        "INSERT INTO sandboxes (id, user_id, org_id, lifecycle, placement, managed_by,
                                network_policy_override_json, network_policy_generation,
                                current_local_artifact_id, current_local_artifact_kind,
                                current_local_artifact_origin)
         VALUES ($1, $2, $3, $4, 'unplaced', 'k8s', $5, 1, $6, 'full', 'suspend')",
    )
    .bind(sandbox_id)
    .bind(SEED_USER_ID)
    .bind(SEED_ORG_ID)
    .bind(lifecycle)
    .bind(sqlx::types::Json(
        &pplx_space_net_common::NetworkPolicyV1::default(),
    ))
    .bind(uuid::Uuid::now_v7())
    .execute(pool)
    .await?;
    sqlx::query(
        "INSERT INTO sandbox_k8s_executions
             (sandbox_id, generation, pod_name, pod_namespace, pod_uid, state, active)
         VALUES ($1, 1, $2, 'space', 'retired-pod-uid', 'suspended', FALSE)",
    )
    .bind(sandbox_id)
    .bind(format!("space-sbx-{sandbox_id}-g1"))
    .execute(pool)
    .await?;
    Ok(())
}

/// A worker registered as Kubernetes node `k8s_node_name` in drain `engine`
/// and `phase`. Each case names its own node, so cases sharing a database
/// stay independent.
async fn insert_source_node(
    pool: &PgPool,
    k8s_node_name: &str,
    engine: Option<&str>,
    phase: Option<&str>,
) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    sqlx::query(
        "INSERT INTO nodes (id, address, role, managed_by, state, drain_phase, drain_mode,
                            drain_started_at, drain_engine, drain_status)
         VALUES ($1, '10.0.0.81', 'worker', 'k8s', 'ready', $3,
                 CASE WHEN $2::TEXT IS NULL AND $3::TEXT IS NOT NULL THEN 'forced' END,
                 CASE WHEN $3::TEXT IS NOT NULL THEN NOW() END, $2,
                 CASE WHEN $2::TEXT IS NOT NULL
                      THEN '{\"generation\": 1, \"deadline_at\": 0}'::JSONB END)",
    )
    .bind(node_id)
    .bind(engine)
    .bind(phase)
    .execute(pool)
    .await?;
    sqlx::query("INSERT INTO node_k8s (node_id, k8s_node_name) VALUES ($1, $2)")
        .bind(node_id)
        .bind(k8s_node_name)
        .execute(pool)
        .await?;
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
        crate::controllers::ControllerError::from(error),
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
const SOURCE_DRAINS: [(&str, Option<&str>, Option<&str>, bool); 7] = [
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
            insert_sandbox(&pool, sandbox_id, "suspended").await?;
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
                .await;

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
        let sandbox_id = SandboxId::new();
        insert_sandbox(&pool, sandbox_id, "paused").await?;
        let node_id =
            insert_source_node(&pool, &format!("home-node-{drain}"), engine, phase).await?;
        sqlx::query(
            "UPDATE sandboxes SET active_node_id = $2, placement = 'on_node' WHERE id = $1",
        )
        .bind(sandbox_id)
        .bind(node_id)
        .execute(&pool)
        .await?;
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
    Ok(())
}
