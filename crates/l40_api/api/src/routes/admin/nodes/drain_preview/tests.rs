use std::collections::BTreeMap;

use axum::http::{Method, StatusCode};
use pplx_space_accounts::NodeId;
use pplx_space_direct_store::nodes::NodeDirectWrite;
use pplx_space_node_model::{NodeRole, SubstrateKind};
use pplx_space_node_registration_store::direct::registry::{RegistryNodeWrite, register_node};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_rpc_contracts::drain_node_signals::DRAIN_CALL_IN_PROGRESS_MARKER;
use pplx_space_rpc_contracts::wake_signals::ACTIVATIONS_SEALED_MARKER;
use pplx_space_sbx_mgr_client::proto::{
    ArtifactKind, DrainBlocked, DrainEvacuated, DrainFinding, DrainFindingCode,
    DrainOrphanInventoryCoverage, DrainOrphanResourceState, DrainPending, DrainPreviewEvidence,
    DrainReport, DrainWait, PreviewDrainNodeResponse,
};
use pplx_space_sql_locator::sql;

use super::*;
use crate::routes::admin::nodes::{V2DrainPreview, V2DrainProbe};
use crate::routes::admin::test_fixtures::{TestResult, admin_router_harness_with};

fn report() -> PreviewDrainNodeResponse {
    PreviewDrainNodeResponse {
        report: Some(DrainReport {
            evacuated: vec![DrainEvacuated {
                sandbox_id: "sbx-stopped".into(),
                artifact_kind: ArtifactKind::Disk as i32,
                artifact_id: "artifact-1".into(),
            }],
            pending: vec![
                DrainPending {
                    sandbox_id: "sbx-running".into(),
                    wait: DrainWait::Moving as i32,
                    running: true,
                    ..DrainPending::default()
                },
                DrainPending {
                    sandbox_id: "sbx-stuck".into(),
                    wait: DrainWait::External as i32,
                    running: false,
                    reason: "quarantined".into(),
                    since: Some(prost_types::Timestamp {
                        seconds: 1_800_000_000,
                        nanos: 0,
                    }),
                    pool_member: true,
                    ..DrainPending::default()
                },
                DrainPending {
                    sandbox_id: "sbx-new".into(),
                    wait: 9,
                    ..DrainPending::default()
                },
            ],
            blocked: vec![DrainBlocked {
                reason: "orphan inventory scan failed".into(),
            }],
        }),
        ..PreviewDrainNodeResponse::default()
    }
}

fn full_empty() -> PreviewDrainNodeResponse {
    PreviewDrainNodeResponse {
        report: Some(DrainReport::default()),
        full_evidence: Some(DrainPreviewEvidence {
            orphan_inventory_coverage: Some(DrainOrphanInventoryCoverage {
                gateway_run_dirs: DrainOrphanResourceState::Enumerated.into(),
                root_forward_chain: DrainOrphanResourceState::Absent.into(),
            }),
            ..Default::default()
        }),
    }
}

/// The preview keeps every item the node reported, under the keys of the
/// stored v2 report: a wait this build doesn't know is unspecified.
#[test]
fn the_preview_body_keeps_every_item_the_node_reported() {
    let node_id = NodeId::new();
    assert_eq!(
        preview_body(node_id, &report().report.unwrap()),
        serde_json::json!({
            "node_id": node_id,
            "evacuated": [
                {"sandbox_id": "sbx-stopped", "artifact_kind": "disk", "artifact_id": "artifact-1"},
            ],
            "pending": [
                {"sandbox_id": "sbx-running", "wait": "moving", "running": true, "pool_member": false},
                {
                    "sandbox_id": "sbx-stuck",
                    "wait": "external",
                    "running": false,
                    "reason": "quarantined",
                    "since": 1_800_000_000,
                    "pool_member": true,
                },
                {"sandbox_id": "sbx-new", "wait": "unspecified", "running": false, "pool_member": false},
            ],
            "blocked": [{"reason": "orphan inventory scan failed"}],
        })
    );
}

/// What each answer of the node means to a caller: an older node-api or
/// sandbox-manager, a node that didn't answer, one busy with another preview
/// (retryable, with `Retry-After`), a sealed node, or another failure, each
/// with its own status and `reason`. A node that gave no usable evidence is
/// a 503 without `Retry-After`, never a 502. A refused argument is the node's
/// failure: a preview carries none an older node could refuse. Busy and
/// sealed take the node's marker as well as the code: an `Aborted` or
/// `FailedPrecondition` without it is a failure of the node's.
#[test]
fn each_failure_of_the_node_answers_its_own_status_and_reason() {
    use tonic::Code;
    let busy = format!("{DRAIN_CALL_IN_PROGRESS_MARKER}; from the node");
    let sealed = format!("{ACTIVATIONS_SEALED_MARKER} (generation 7); from the node");
    for (code, message, status, reason) in [
        (
            Code::Unimplemented,
            "from the node",
            StatusCode::NOT_IMPLEMENTED,
            "node_version_unsupported",
        ),
        (
            Code::InvalidArgument,
            "from the node",
            StatusCode::SERVICE_UNAVAILABLE,
            "node_preview_failed",
        ),
        (
            Code::Unavailable,
            "from the node",
            StatusCode::SERVICE_UNAVAILABLE,
            "node_unreachable",
        ),
        (
            Code::DeadlineExceeded,
            "from the node",
            StatusCode::SERVICE_UNAVAILABLE,
            "node_unreachable",
        ),
        (
            Code::PermissionDenied,
            "from the node",
            StatusCode::SERVICE_UNAVAILABLE,
            "node_preview_failed",
        ),
        (
            Code::Internal,
            "activation seal unreadable: from the node",
            StatusCode::SERVICE_UNAVAILABLE,
            "node_preview_failed",
        ),
        (
            Code::Aborted,
            busy.as_str(),
            StatusCode::SERVICE_UNAVAILABLE,
            "node_busy",
        ),
        (
            Code::Aborted,
            "from the node",
            StatusCode::SERVICE_UNAVAILABLE,
            "node_preview_failed",
        ),
        (
            Code::FailedPrecondition,
            sealed.as_str(),
            StatusCode::CONFLICT,
            "orphaned_seal",
        ),
        (
            Code::FailedPrecondition,
            "from the node",
            StatusCode::SERVICE_UNAVAILABLE,
            "node_preview_failed",
        ),
        (
            Code::Aborted,
            sealed.as_str(),
            StatusCode::SERVICE_UNAVAILABLE,
            "node_preview_failed",
        ),
        (
            Code::FailedPrecondition,
            busy.as_str(),
            StatusCode::SERVICE_UNAVAILABLE,
            "node_preview_failed",
        ),
    ] {
        let error = DrainPreviewError::from_status(tonic::Status::new(code, message));
        assert_eq!(
            error.retry_after().is_some(),
            reason == "node_busy",
            "{code:?} {message}"
        );
        let (answered, body) = error.response();
        assert_eq!(
            (answered, body.0["reason"].as_str()),
            (status, Some(reason)),
            "{code:?} {message}"
        );
        assert!(
            body.0["error"]
                .as_str()
                .is_some_and(|error| error.contains("from the node")),
            "{code:?}: {}",
            body.0
        );
    }
}

/// Answers a preview for each node, named by its Kubernetes name or the
/// endpoint a Direct node registered, with its script.
struct ScriptedPreviews(BTreeMap<String, Result<PreviewDrainNodeResponse, DrainPreviewError>>);

impl V2DrainProbe for ScriptedPreviews {
    fn preview<'a>(
        &'a self,
        _substrate: &'a crate::controllers::substrate::Substrate,
        target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        let script = target
            .substrate_node_id
            .as_ref()
            .or(target.direct_endpoint.as_ref())
            .and_then(|name| self.0.get(name))
            .cloned()
            .unwrap_or_else(|| Err(DrainPreviewError::Unreachable("no script".into())));
        Box::pin(std::future::ready(script))
    }
}

/// [`ScriptedPreviews`], recording the script key of each node it is asked
/// to preview.
struct LoggedPreviews {
    script: ScriptedPreviews,
    called: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl V2DrainProbe for LoggedPreviews {
    fn preview<'a>(
        &'a self,
        substrate: &'a crate::controllers::substrate::Substrate,
        target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        if let Some(name) = target
            .substrate_node_id
            .as_ref()
            .or(target.direct_endpoint.as_ref())
        {
            self.called.lock().expect("call log").push(name.clone());
        }
        self.script.preview(substrate, target)
    }
}

/// A node row; a Kubernetes one with its EC2 instance recorded, unless
/// `instance` is false.
async fn insert_node(
    pool: &sqlx::PgPool,
    role: &str,
    managed_by: &str,
    // The Kubernetes node name, or a Direct node's node-api endpoint.
    name: &str,
) -> TestResult<NodeId> {
    insert_node_with(pool, role, managed_by, name, true).await
}

async fn insert_node_with(
    pool: &sqlx::PgPool,
    role: &str,
    managed_by: &str,
    name: &str,
    instance: bool,
) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    let role = NodeRole::parse(role)?;
    if SubstrateKind::parse(managed_by)? == SubstrateKind::Kubernetes {
        // An instance ID of the node's own, so no two nodes share one.
        let instance_id = format!("i-{:017x}", node_id.as_uuid().as_u128() & ((1 << 68) - 1));
        super::super::tests::register_k8s(
            pool,
            node_id,
            role,
            name,
            "10.0.0.47",
            instance.then_some(instance_id.as_str()),
        )
        .await?;
    } else {
        register_node(
            pool,
            node_id,
            &RegistryNodeWrite {
                address: Some("10.0.0.47"),
                role,
                managed_by: SubstrateKind::Space,
                state: Some("registered"),
                stamp_heartbeat: false,
            },
        )
        .await?;
        pplx_space_direct_store::nodes::register(
            pool,
            node_id,
            &NodeDirectWrite {
                name: None,
                node_api_endpoint: name,
                metadata: &serde_json::json!({}),
            },
        )
        .await?;
    }
    Ok(node_id)
}

/// Each table a preview could write: the node's own rows.
async fn node_rows(pool: &sqlx::PgPool, node_id: NodeId) -> TestResult<serde_json::Value> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT jsonb_build_object(
                    'node', (SELECT to_jsonb(n) FROM nodes n WHERE n.id = $1),
                    'node_k8s', (SELECT to_jsonb(k) FROM node_k8s k WHERE k.node_id = $1),
                    'node_direct', (SELECT to_jsonb(d) FROM node_direct d WHERE d.node_id = $1))"
    ))
    .bind(node_id)
    .fetch_one(pool)
    .await?)
}

/// An operator previews a node through the admin router: the node's report
/// comes back as the node gave it, nothing is written to the node's rows
/// or the audit log, and only an operator may ask. A Direct node is asked
/// through the endpoint it registered. An unknown node is 404, and a cluster
/// or builder node 400; a node that can't be reached and one too old to
/// preview each answer their own error.
#[tokio::test(flavor = "current_thread")]
async fn an_operator_previews_a_node_and_nothing_is_written() -> TestResult {
    let scripts = BTreeMap::from([
        ("preview-ok".to_owned(), Ok(report())),
        ("127.0.0.1:9801".to_owned(), Ok(report())),
        (
            "preview-unreachable".to_owned(),
            Err(DrainPreviewError::Unreachable("connection refused".into())),
        ),
        (
            "preview-older".to_owned(),
            Err(DrainPreviewError::from_status(
                tonic::Status::unimplemented("unknown method PreviewDrainNode"),
            )),
        ),
    ]);
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(scripts));
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let node = insert_node(pool, "worker", "k8s", "preview-ok").await?;
    let path = format!("/nodes/{node}/drain-v2-preview");
    let before = node_rows(pool, node).await?;

    let (status, body) = harness.as_operator(Method::GET, &path, &[], None).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_eq!(body["verdict"], "unknown");
    let legacy = preview_body(node, &report().report.unwrap());
    for key in ["node_id", "evacuated", "pending", "blocked"] {
        assert_eq!(body[key], legacy[key], "{key}");
    }
    harness
        .assert_refused_to_non_operators(Method::GET, &path, None)
        .await;
    assert_eq!(node_rows(pool, node).await?, before);
    assert_eq!(
        harness.audit_events(&path).await,
        Vec::<serde_json::Value>::new()
    );

    let (status, _) = harness
        .as_operator(
            Method::GET,
            &format!("/nodes/{}/drain-v2-preview", NodeId::new()),
            &[],
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    for (role, managed_by, name, expected, reason) in [
        (
            "cluster",
            "k8s",
            "preview-ok",
            StatusCode::BAD_REQUEST,
            None,
        ),
        (
            "builder",
            "k8s",
            "preview-ok",
            StatusCode::BAD_REQUEST,
            None,
        ),
        (
            "worker",
            "space",
            "127.0.0.1:9801",
            StatusCode::NOT_IMPLEMENTED,
            Some("node_version_unsupported"),
        ),
        (
            "worker",
            "k8s",
            "preview-unreachable",
            StatusCode::SERVICE_UNAVAILABLE,
            Some("node_unreachable"),
        ),
        (
            "worker",
            "k8s",
            "preview-older",
            StatusCode::NOT_IMPLEMENTED,
            Some("node_version_unsupported"),
        ),
    ] {
        let other = insert_node(pool, role, managed_by, name).await?;
        let (status, body) = harness
            .as_operator(
                Method::GET,
                &format!("/nodes/{other}/drain-v2-preview"),
                &[],
                None,
            )
            .await;
        assert_eq!(
            (status, body["reason"].as_str()),
            (expected, reason),
            "{role} {managed_by} {name}: {body}"
        );
    }
    Ok(())
}

/// What `:drain` would refuse a v2 drain of the node for comes after the
/// node's own blockers, each a node-level one, and keeps a drain of the node
/// from finishing: a Kubernetes node without a recorded EC2 instance, and a Direct
/// node, which is also without one. A Kubernetes node with its instance
/// recorded gets the node's answer as it is.
#[tokio::test(flavor = "current_thread")]
async fn the_preview_reports_what_drain_would_refuse_the_node_for() -> TestResult {
    let finished = full_empty();
    // The node pairs each blocker it reports with the finding that types it.
    const NODE_BLOCKER: &str = "untracked runtime process 4242:unknown";
    let mut node_blocked = full_empty();
    node_blocked
        .report
        .as_mut()
        .unwrap()
        .blocked
        .push(DrainBlocked {
            reason: NODE_BLOCKER.into(),
        });
    node_blocked
        .full_evidence
        .as_mut()
        .unwrap()
        .findings
        .push(DrainFinding {
            code: DrainFindingCode::OrphanProcess as i32,
            sandbox_id: None,
            detail: NODE_BLOCKER.into(),
        });
    let unreachable = || Err(DrainPreviewError::Unreachable("connection refused".into()));
    let scripts = BTreeMap::from([
        ("recorded".to_owned(), Ok(finished.clone())),
        ("unrecorded".to_owned(), Ok(node_blocked)),
        ("127.0.0.1:9802".to_owned(), Ok(finished.clone())),
        ("recorded-unreachable".to_owned(), unreachable()),
        ("unrecorded-unreachable".to_owned(), unreachable()),
        ("127.0.0.1:9803".to_owned(), unreachable()),
    ]);
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(scripts));
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    const KUBERNETES_ONLY: &str = "drain engine v2 drains Kubernetes nodes only";
    const NO_INSTANCE: &str = "drain engine v2 needs the node's EC2 instance recorded: the \
                               drain terminates that instance, and asks EC2 about it when the \
                               node stops answering";
    for (managed_by, name, instance, codes, blocked) in [
        (
            "k8s",
            "recorded",
            true,
            &["stale_heartbeat"][..],
            &["stale heartbeat"][..],
        ),
        (
            "k8s",
            "unrecorded",
            false,
            &["orphan_process", "missing_instance", "stale_heartbeat"][..],
            &[NODE_BLOCKER, NO_INSTANCE, "stale heartbeat"][..],
        ),
        (
            "space",
            "127.0.0.1:9802",
            false,
            &[
                "unsupported_substrate",
                "missing_instance",
                "stale_heartbeat",
            ][..],
            &[KUBERNETES_ONLY, NO_INSTANCE, "stale heartbeat"][..],
        ),
    ] {
        let node = insert_node_with(pool, "worker", managed_by, name, instance).await?;
        let (status, body) = harness
            .as_operator(
                Method::GET,
                &format!("/nodes/{node}/drain-v2-preview"),
                &[],
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{name}: {body}");
        assert_eq!(body["verdict"], "not_clean", "{body}");
        for code in codes {
            assert!(
                body["reasons"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["code"] == *code),
                "{body}"
            );
        }
        assert_eq!(
            body["blocked"].as_array().unwrap().len(),
            codes.len(),
            "{body}"
        );
        let reported: Vec<_> = body["reasons"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["code"].as_str().unwrap_or_default())
            .collect();
        assert_eq!(reported, codes, "{name}: {body}");
        let reported: Vec<_> = body["blocked"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["reason"].as_str().unwrap_or_default())
            .collect();
        assert_eq!(reported, blocked, "{name}: {body}");
    }

    // A node that can't answer still gets the admin API's refusals, every
    // one, in the error.
    for (managed_by, name, instance, refusals) in [
        ("k8s", "recorded-unreachable", true, vec![]),
        ("k8s", "unrecorded-unreachable", false, vec![NO_INSTANCE]),
        (
            "space",
            "127.0.0.1:9803",
            false,
            vec![KUBERNETES_ONLY, NO_INSTANCE],
        ),
    ] {
        let node = insert_node_with(pool, "worker", managed_by, name, instance).await?;
        let (status, body) = harness
            .as_operator(
                Method::GET,
                &format!("/nodes/{node}/drain-v2-preview"),
                &[],
                None,
            )
            .await;
        assert_eq!(
            (status, body["reason"].as_str()),
            (StatusCode::SERVICE_UNAVAILABLE, Some("node_unreachable")),
            "{name}: {body}"
        );
        assert_eq!(body["verdict"], "unknown", "{name}: {body}");
        assert_eq!(reasons(&body), [("node_unreachable", "node")], "{name}");
        assert_eq!(body["refusals"], serde_json::json!(refusals), "{name}");
    }
    Ok(())
}

/// Answers every preview with `response` after `delay`.
struct SlowPreview {
    delay: std::time::Duration,
    response: PreviewDrainNodeResponse,
}

impl V2DrainProbe for SlowPreview {
    fn preview<'a>(
        &'a self,
        _substrate: &'a crate::controllers::substrate::Substrate,
        _target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        Box::pin(async move {
            tokio::time::sleep(self.delay).await;
            Ok(self.response.clone())
        })
    }
}

/// A transaction holding every other read of `nodes` until it ends.
async fn lock_nodes(
    db: impl Into<pplx_space_postgres_pool::Db>,
) -> TestResult<pplx_space_postgres_pool::Tx<'static>> {
    let db: pplx_space_postgres_pool::Db = db.into();
    let mut lock = db.begin().await?;
    sqlx::query(sql!("LOCK TABLE nodes IN ACCESS EXCLUSIVE MODE"))
        .execute(pplx_space_postgres_pool::Executor::into_sqlx(&mut lock))
        .await?;
    Ok(lock)
}

/// The status and body of a preview's answer.
async fn answer_of(response: axum::response::Response) -> (StatusCode, serde_json::Value) {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, serde_json::from_slice(&bytes).expect("JSON body"))
}

/// A preview whose read of the node's rows doesn't finish within its
/// deadline answers a database timeout, naming the read, not a node it
/// couldn't reach, and never asks the node.
#[tokio::test(flavor = "current_thread")]
async fn a_database_read_past_the_deadline_is_not_an_unreachable_node() -> TestResult {
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::new()));
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let node = insert_node(pool, "worker", "k8s", "held").await?;
    let lock = lock_nodes(pool.clone()).await?;
    let answered = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        preview_within(&harness.state, node, std::time::Duration::from_millis(300)),
    )
    .await;
    lock.rollback().await?;
    let (status, body) = answer_of(answered.expect("the deadline bounds the database read")).await;
    assert_eq!(
        (status, body["reason"].as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("database_timeout")),
        "{body}"
    );
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|error| error.contains("reading the node from the database")),
        "{body}"
    );
    Ok(())
}

/// Each way a preview's read of the node's rows can fail, by its answer. A
/// read the database's own bounds ended, a connection the pool didn't hand
/// out in time, a statement canceled (`57014`) or a lock wait past
/// `lock_timeout` (`55P03`), is a 503 `database_timeout` naming the read and
/// why. Anything else is answered as a read: a lost serialization or
/// deadlock race is the read-only 503, never the write-race 409, and the
/// rest a 500.
#[tokio::test(flavor = "current_thread")]
async fn each_failed_read_answers_as_a_read_and_a_timed_out_one_names_the_read() -> TestResult {
    use crate::routes::admin::test_fixtures::postgres_fixture;
    use pplx_space_db_test_fixtures::raise_sqlstate;
    let Some(db) = postgres_fixture().await? else {
        return Ok(());
    };
    let timed_out = Some("database_timeout");
    let cases = [
        (
            "57014",
            raise_sqlstate(&db.pool, "57014").await,
            StatusCode::SERVICE_UNAVAILABLE,
            timed_out,
            "canceled",
        ),
        (
            "55P03",
            raise_sqlstate(&db.pool, "55P03").await,
            StatusCode::SERVICE_UNAVAILABLE,
            timed_out,
            "lock timeout",
        ),
        (
            "pool",
            sqlx::Error::PoolTimedOut,
            StatusCode::SERVICE_UNAVAILABLE,
            timed_out,
            "acquire timeout",
        ),
        (
            "40P01",
            raise_sqlstate(&db.pool, "40P01").await,
            StatusCode::SERVICE_UNAVAILABLE,
            None,
            "concurrent change",
        ),
        (
            "40001",
            raise_sqlstate(&db.pool, "40001").await,
            StatusCode::SERVICE_UNAVAILABLE,
            None,
            "concurrent change",
        ),
        (
            "23505",
            raise_sqlstate(&db.pool, "23505").await,
            StatusCode::INTERNAL_SERVER_ERROR,
            None,
            "Internal server error",
        ),
        (
            "io",
            sqlx::Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
            StatusCode::INTERNAL_SERVER_ERROR,
            None,
            "Internal server error",
        ),
    ];
    let far = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    for (case, error, status, reason, says) in cases {
        let answer = read_node_rows::<()>(
            NodeId::new(),
            "the node's drain columns",
            far,
            |step: &str| step.to_owned(),
            std::future::ready(Err(DbError::from(error))),
        )
        .await
        .expect_err("the read failed");
        let (answered, body) = answer_of(answer.into_response()).await;
        assert_eq!(
            (answered, body["reason"].as_str()),
            (status, reason),
            "{case}: {body}"
        );
        let message = body["error"].as_str().unwrap_or_default();
        assert!(message.contains(says), "{case}: {body}");
        assert_eq!(
            message.contains("read of the node's drain columns"),
            reason.is_some(),
            "{case}: {body}"
        );
    }
    // Each `raise_sqlstate` fails a statement on the connection it borrows;
    // close the pool so nextest doesn't report them as leaked.
    db.pool.close().await;
    Ok(())
}

/// A pool to the harness's database whose connections carry `options`, and
/// at most `max` of them, waiting `acquire` for one.
async fn bounded_pool(
    harness: &crate::routes::admin::test_fixtures::AdminRouterHarness,
    options: &[(&str, &str)],
    max: u32,
    acquire: std::time::Duration,
) -> TestResult<sqlx::PgPool> {
    let connect = harness
        .db
        .database_url
        .parse::<sqlx::postgres::PgConnectOptions>()?
        .options(options.iter().copied());
    Ok(sqlx::postgres::PgPoolOptions::new()
        .max_connections(max)
        .acquire_timeout(acquire)
        .connect_with(connect)
        .await?)
}

/// The database's own bounds end a preview's read of the node long before
/// the preview's deadline: the pool's acquire timeout with every connection
/// taken, `statement_timeout`, and `lock_timeout`, the last two on a read
/// held behind a lock on `nodes`. Each answers 503 `database_timeout` naming
/// the read, and the node is never asked.
#[tokio::test(flavor = "current_thread")]
async fn a_read_the_database_bounds_end_answers_a_database_timeout() -> TestResult {
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::from([(
            "bounded".to_owned(),
            Ok(report()),
        )])));
    })
    .await?
    else {
        return Ok(());
    };
    let node = insert_node(&harness.db.pool, "worker", "k8s", "bounded").await?;
    let short = std::time::Duration::from_millis(200);
    for (case, options, why) in [
        ("pool", &[][..], "acquire timeout"),
        (
            "statement_timeout",
            &[("statement_timeout", "200")][..],
            "canceled",
        ),
        (
            "lock_timeout",
            &[("lock_timeout", "200")][..],
            "lock timeout",
        ),
    ] {
        let pool = bounded_pool(&harness, options, 1, short).await?;
        let mut state = harness.state.clone();
        state.pool = pool.clone().into();
        // The pool's one connection taken, or `nodes` locked for the read to
        // wait behind.
        let held = if case == "pool" {
            Some(pool.acquire().await?)
        } else {
            None
        };
        let lock = if case == "pool" {
            None
        } else {
            Some(lock_nodes(harness.db.pool.clone()).await?)
        };
        let answered = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            preview_within(&state, node, std::time::Duration::from_secs(30)),
        )
        .await;
        drop(held);
        if let Some(lock) = lock {
            lock.rollback().await?;
        }
        pool.close().await;
        let (status, body) = answer_of(answered.expect("the database's bound ends the read")).await;
        assert_eq!(
            (status, body["reason"].as_str()),
            (StatusCode::SERVICE_UNAVAILABLE, Some("database_timeout")),
            "{case}: {body}"
        );
        let message = body["error"].as_str().unwrap_or_default();
        assert!(
            message.contains("the preview's read of the node from the database timed out")
                && message.contains(why),
            "{case}: {body}"
        );
    }
    Ok(())
}

/// One deadline bounds the reads and the node call together: a read held
/// for most of it leaves the node too little time, and the preview runs out
/// in the node call, naming it, with the node's refusals. Given the whole
/// deadline after its reads, the node would have answered.
#[tokio::test(flavor = "current_thread")]
async fn the_deadline_bounds_the_reads_and_the_node_call_together() -> TestResult {
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(SlowPreview {
            delay: std::time::Duration::from_millis(800),
            response: PreviewDrainNodeResponse::default(),
        });
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let node = insert_node_with(pool, "worker", "k8s", "slow", false).await?;
    let lock = lock_nodes(pool.clone()).await?;
    let release = tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
        lock.rollback().await
    });
    let (status, body) =
        answer_of(preview_within(&harness.state, node, std::time::Duration::from_secs(1)).await)
            .await;
    release.await.expect("release task")?;
    assert_eq!(
        (status, body["reason"].as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("node_unreachable")),
        "{body}"
    );
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|error| error.contains("the node didn't answer the call")),
        "{body}"
    );
    assert_eq!(
        body["refusals"],
        serde_json::json!([
            "drain engine v2 needs the node's EC2 instance recorded: the drain terminates that \
             instance, and asks EC2 about it when the node stops answering"
        ])
    );
    Ok(())
}

/// A node that answers 700 ms into the preview, refusing it as sealed, after
/// locking `nodes` so the preview's re-read of its drain columns waits: the
/// lock is held until the probe is dropped.
struct SealedWhileNodesLocked {
    pool: pplx_space_postgres_pool::Db,
    lock: tokio::sync::Mutex<Option<pplx_space_postgres_pool::Tx<'static>>>,
}

impl V2DrainProbe for SealedWhileNodesLocked {
    fn preview<'a>(
        &'a self,
        _substrate: &'a crate::controllers::substrate::Substrate,
        _target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        Box::pin(async move {
            tokio::time::sleep(std::time::Duration::from_millis(700)).await;
            let lock = lock_nodes(self.pool.clone()).await.expect("lock nodes");
            *self.lock.lock().await = Some(lock);
            Err(DrainPreviewError::Sealed(
                "node activations are sealed (generation 7)".to_owned(),
            ))
        })
    }
}

/// A node that refuses the preview as sealed sends the preview back to the
/// database, to tell a drain started meanwhile from an orphaned seal. That
/// re-read is bounded by the preview's deadline like its other reads: a
/// database that doesn't answer it in time gets the deadline's 503
/// `database_timeout`, naming the read, within the deadline. The node takes
/// 700 ms of the 1 s deadline, so the shared deadline ends the re-read at
/// about 1 s, where a fresh 1 s timer would end it no sooner than 1.7 s.
/// The answer still carries what the node said and the admin API's
/// refusals, so a failed re-read loses neither.
#[tokio::test(flavor = "current_thread")]
async fn the_deadline_bounds_the_sealed_answers_re_read() -> TestResult {
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(SealedWhileNodesLocked {
            pool: state.pool.clone(),
            lock: tokio::sync::Mutex::new(None),
        });
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let node = insert_node_with(pool, "worker", "k8s", "sealed", false).await?;
    let deadline = std::time::Duration::from_secs(1);
    let started = tokio::time::Instant::now();
    let (status, body) = answer_of(preview_within(&harness.state, node, deadline).await).await;
    let took = started.elapsed();
    assert_eq!(
        (status, body["reason"].as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("database_timeout")),
        "{body}"
    );
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|error| error.contains("the node's readiness identity")),
        "{body}"
    );
    assert_eq!(
        body["node_said"], "node activations are sealed (generation 7)",
        "{body}"
    );
    assert_no_instance_refusal(&body);
    assert!(took < std::time::Duration::from_millis(1500), "{took:?}");
    Ok(())
}

/// A tonic `grpc.health.v1.Health` peer that fails every call one way.
#[derive(Clone, Copy)]
enum FailingPeer {
    /// Never answers, so the client's request timeout ends the call.
    Hold,
    /// Panics, with no catch-panic layer in front of it.
    Panic,
}

impl tonic::server::NamedService for FailingPeer {
    const NAME: &'static str = "grpc.health.v1.Health";
}

impl tower::Service<axum::http::Request<tonic::body::Body>> for FailingPeer {
    type Response = axum::http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: axum::http::Request<tonic::body::Body>) -> Self::Future {
        let peer = *self;
        Box::pin(async move {
            match peer {
                Self::Hold => std::future::pending().await,
                Self::Panic => panic!("the handler panicked"),
            }
        })
    }
}

/// The status a call to `peer` fails with, through a real tonic channel
/// with a short request timeout.
async fn status_from(peer: FailingPeer) -> tonic::Status {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(peer)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_millis(200));
    let channel = pplx_space_common_grpc::connect_tcp_channel_lazy(endpoint, None).unwrap();
    tonic_health::pb::health_client::HealthClient::new(channel)
        .check(tonic_health::pb::HealthCheckRequest::default())
        .await
        .unwrap_err()
}

/// The client's request timeout and a server panic both surface as
/// `Cancelled`: the timeout, carrying `tonic::TimeoutExpired`, is a node
/// that didn't answer; the panic is a failure of the node's.
#[tokio::test]
async fn a_request_timeout_is_unreachable_and_a_server_panic_is_a_failure() {
    for (peer, reason) in [
        (FailingPeer::Hold, "node_unreachable"),
        (FailingPeer::Panic, "node_preview_failed"),
    ] {
        let status = status_from(peer).await;
        assert_eq!(status.code(), tonic::Code::Cancelled, "{status:?}");
        let (_, body) = DrainPreviewError::from_status(status).response();
        assert_eq!(body.0["reason"], reason, "{}", body.0);
    }
}

/// A node-api that predates `PreviewDrainNode` serves no such method, and
/// its gRPC server answers the call `Unimplemented`, as a sandbox-manager
/// that predates it answers the node-api relaying it: the preview reports
/// that node as too old to preview, not as one that failed.
#[tokio::test]
async fn a_node_without_the_preview_rpc_is_too_old_to_preview() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (_, older) = tonic_health::server::health_reporter();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(older)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(std::time::Duration::from_secs(5))
        .timeout(std::time::Duration::from_secs(5));
    let channel = pplx_space_common_grpc::connect_tcp_channel_lazy(endpoint, None).unwrap();
    let status =
        pplx_space_node_api_client::proto::worker_api_internal_client::WorkerApiInternalClient::new(
            channel,
        )
        .preview_drain_node(pplx_space_sbx_mgr_client::proto::PreviewDrainNodeRequest {
            include_orphan_inventory: false,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented, "{status:?}");
    let (answered, body) = DrainPreviewError::from_status(status).response();
    assert_eq!(
        (answered, body.0["reason"].as_str()),
        (
            StatusCode::NOT_IMPLEMENTED,
            Some("node_version_unsupported")
        ),
        "{}",
        body.0
    );
}

/// Preview never asks a worker with a recorded drain and distinguishes v2
/// (including pending cancellation) from a drain with no v2 engine.
#[tokio::test(flavor = "current_thread")]
async fn a_node_with_a_drain_recorded_is_not_previewed() -> TestResult {
    let called = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = std::sync::Arc::clone(&called);
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(LoggedPreviews {
            script: ScriptedPreviews(BTreeMap::from([
                ("drained-v2".to_owned(), Ok(report())),
                ("cancelling-v2".to_owned(), Ok(report())),
                ("draining-v1".to_owned(), Ok(report())),
                ("idle".to_owned(), Ok(report())),
            ])),
            called: log,
        });
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    for (name, phase, engine, reason) in [
        (
            "drained-v2",
            Some("drained"),
            Some("v2"),
            Some(DRAIN_IN_PROGRESS_REASON),
        ),
        (
            "cancelling-v2",
            None,
            Some("v2"),
            Some(DRAIN_IN_PROGRESS_REASON),
        ),
        (
            "draining-v1",
            Some("draining"),
            None,
            Some("non_v2_drain_in_progress"),
        ),
        ("idle", None, None, None),
    ] {
        let node = insert_node(pool, "worker", "k8s", name).await?;
        if name != "idle" {
            if engine == Some("v2") {
                super::super::tests::seed_v2_drain(
                    pool,
                    node,
                    super::super::tests::V2Drain {
                        phase,
                        hold_seconds: 0,
                        report: None,
                        fence: None,
                    },
                )
                .await?;
            } else {
                let written = update_drain_columns(
                    pool,
                    node,
                    DrainColumnsUpdate {
                        phase,
                        set_started_at: phase.is_some(),
                        clear_started_at: false,
                        terminate_decrement_capacity: None,
                        drain_mode: Some(pplx_space_node_model::NodeDrainMode::Gentle),
                    },
                )
                .await?;
                if !written {
                    return Err(format!("node {name}'s drain columns weren't written").into());
                }
            }
        }
        let (status, body) = answer_of(
            preview_within(&harness.state, node, std::time::Duration::from_secs(30)).await,
        )
        .await;
        assert_eq!(body["verdict"], "unknown");
        if reason.is_none() {
            assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{name}: {body}");
        } else {
            assert_eq!(
                (status, body["reason"].as_str()),
                (StatusCode::CONFLICT, reason),
                "{name}: {body}"
            );
        }
    }
    assert_eq!(*called.lock().expect("call log"), ["idle"]);
    Ok(())
}

/// A node that refuses the preview as sealed while no v2 drain of it is
/// recorded has an orphaned seal: 409 `orphaned_seal`, saying how to heal
/// it. A node busy with another preview is retryable: 503 `node_busy` with
/// `Retry-After`.
#[tokio::test(flavor = "current_thread")]
async fn a_sealed_or_busy_node_answers_its_own_refusal() -> TestResult {
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::from([
            (
                "sealed".to_owned(),
                Err(DrainPreviewError::from_status(
                    tonic::Status::failed_precondition(format!(
                        "{ACTIVATIONS_SEALED_MARKER} (generation 7); a drain preview reads \
                         only an unsealed node"
                    )),
                )),
            ),
            (
                "busy".to_owned(),
                Err(DrainPreviewError::from_status(tonic::Status::aborted(
                    format!("{DRAIN_CALL_IN_PROGRESS_MARKER}; this preview changed nothing"),
                ))),
            ),
        ])));
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let sealed = insert_node(pool, "worker", "k8s", "sealed").await?;
    let answered = preview_within(&harness.state, sealed, std::time::Duration::from_secs(30)).await;
    let (status, body) = answer_of(answered).await;
    assert_eq!(
        (status, body["reason"].as_str()),
        (StatusCode::CONFLICT, Some(ORPHANED_SEAL_REASON)),
        "{body}"
    );
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|error| error.contains(":undrain") && error.contains("(generation 7)")),
        "{body}"
    );
    let busy = insert_node(pool, "worker", "k8s", "busy").await?;
    let answered = preview_within(&harness.state, busy, std::time::Duration::from_secs(30)).await;
    let retry_after = answered
        .headers()
        .get(axum::http::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let (status, body) = answer_of(answered).await;
    assert_eq!(
        (status, body["reason"].as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("node_busy")),
        "{body}"
    );
    assert_eq!(retry_after.as_deref(), Some("5"));
    Ok(())
}

/// A node that answers the preview as sealed once its row is gone: it
/// deletes the node it is asked about, by its Kubernetes name, first.
struct SealedOnceDeleted(pplx_space_postgres_pool::Db);

impl V2DrainProbe for SealedOnceDeleted {
    fn preview<'a>(
        &'a self,
        _substrate: &'a crate::controllers::substrate::Substrate,
        target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        Box::pin(async move {
            let name = target
                .substrate_node_id
                .as_deref()
                .expect("a Kubernetes node");
            // As node drain's delete of a gone node's row: the node has no
            // heartbeat and nothing names it.
            let node_id =
                pplx_space_node_registration_store::lookup::worker_for_k8s_node_name(&self.0, name)
                    .await
                    .expect("look the node up")
                    .expect("the node is registered");
            let mut tx = self.0.begin().await.expect("begin");
            let deleted =
                pplx_space_node_registration_store::guarded_delete::delete_unreferenced_stale_node(
                    &mut tx,
                    node_id,
                    SubstrateKind::Kubernetes,
                    Some(name),
                )
                .await
                .expect("delete the node's row");
            tx.commit().await.expect("commit");
            deleted
                .then_some(())
                .expect("the node's row wasn't deleted");
            Err(DrainPreviewError::Sealed(
                "node activations are sealed (generation 7)".to_owned(),
            ))
        })
    }
}

/// A node whose row is gone by the time the preview reads its drain columns
/// again, after the node refused as sealed, answers 404: it is gone, not an
/// orphaned seal.
#[tokio::test(flavor = "current_thread")]
async fn a_node_gone_by_the_sealed_answers_re_read_is_not_found() -> TestResult {
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(SealedOnceDeleted(state.pool.clone()));
    })
    .await?
    else {
        return Ok(());
    };
    let node = insert_node(&harness.db.pool, "worker", "k8s", "deleted").await?;
    let (status, body) =
        answer_of(preview_within(&harness.state, node, std::time::Duration::from_secs(30)).await)
            .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_ne!(
        body["reason"].as_str(),
        Some(ORPHANED_SEAL_REASON),
        "{body}"
    );
    Ok(())
}

/// A full receipt with one row in `lifecycle` and one row whose sandbox id
/// doesn't parse.
fn with_an_invalid_row(
    lifecycle: pplx_space_sbx_mgr_client::proto::SandboxLifecycleState,
) -> PreviewDrainNodeResponse {
    let mut response = full_empty();
    let evidence = response.full_evidence.as_mut().unwrap();
    for (sandbox_id, lifecycle) in [
        (
            pplx_space_sandbox_model::SandboxId::new().to_string(),
            lifecycle,
        ),
        (
            "not-a-sandbox-id".to_owned(),
            pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Started,
        ),
    ] {
        evidence
            .rows
            .push(pplx_space_sbx_mgr_client::proto::DrainPreviewRow {
                sandbox_id,
                lifecycle: lifecycle.into(),
                ..Default::default()
            });
    }
    response
}

/// The `code` and `source` of each of `body`'s readiness reasons, in order.
fn reasons(body: &serde_json::Value) -> Vec<(&str, &str)> {
    body["reasons"]
        .as_array()
        .map(|reasons| {
            reasons
                .iter()
                .map(|r| {
                    (
                        r["code"].as_str().unwrap_or_default(),
                        r["source"].as_str().unwrap_or_default(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

/// `body` lists one refusal, the unrecorded EC2 instance of a Kubernetes
/// node inserted without one.
fn assert_no_instance_refusal(body: &serde_json::Value) {
    let refusals = body["refusals"].as_array();
    assert!(
        refusals.is_some_and(|refusals| refusals.len() == 1
            && refusals[0]
                .as_str()
                .is_some_and(|refusal| refusal.contains("EC2 instance recorded"))),
        "{body}"
    );
}

/// A gRPC frame advertising a payload one byte beyond the client's receive
/// limit. Tonic rejects the header without needing the payload.
async fn oversized_preview() -> DrainPreviewError {
    use pplx_space_node_api_client::proto::worker_api_internal_client::WorkerApiInternalClient;
    let peer = tower::service_fn(|_| async {
        let mut header = vec![0]; // uncompressed
        header.extend((4 * 1024 * 1024 + 1_u32).to_be_bytes());
        Ok::<_, std::convert::Infallible>(
            axum::http::Response::builder()
                .header("content-type", "application/grpc")
                .body(axum::body::Body::from(header))
                .unwrap(),
        )
    });
    let status = WorkerApiInternalClient::new(peer)
        .preview_drain_node(pplx_space_sbx_mgr_client::proto::PreviewDrainNodeRequest {
            include_orphan_inventory: true,
        })
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::OutOfRange);
    DrainPreviewError::from_status(status)
}

/// A node that answers without a report has said nothing about what a drain
/// would find: 503 `node_report_missing`, with the admin API's refusals, and
/// never an empty preview. An empty legacy report without the receipt is
/// not evidence. A receipt the admin API rejects (no orphan inventory
/// coverage or an invalid row) is an answer:
/// 200 `unknown` naming why, with the admin API's refusals, never
/// `not_clean`. A node's `Aborted` or `FailedPrecondition` without its busy
/// or sealed marker is a failed preview: 503 `node_preview_failed`, not a
/// busy node or an orphaned seal.
#[tokio::test(flavor = "current_thread")]
async fn only_a_report_the_node_sent_is_a_preview() -> TestResult {
    let incomplete = |code, reason: &'static str| {
        let mut status = tonic::Status::new(code, "the full read did not complete");
        status.metadata_mut().insert(
            PREVIEW_EVIDENCE_ERROR_METADATA,
            tonic::metadata::MetadataValue::from_static(reason),
        );
        Err(DrainPreviewError::from_status(status))
    };
    let scripts = BTreeMap::from([
        (
            "scan-incomplete".to_owned(),
            incomplete(
                tonic::Code::DeadlineExceeded,
                PREVIEW_ORPHAN_INVENTORY_INCOMPLETE,
            ),
        ),
        (
            "unstable-evidence".to_owned(),
            incomplete(tonic::Code::FailedPrecondition, PREVIEW_RECHECK_REQUIRED),
        ),
        (
            "no-report".to_owned(),
            Ok(PreviewDrainNodeResponse::default()),
        ),
        (
            "empty-report".to_owned(),
            Ok(PreviewDrainNodeResponse {
                report: Some(DrainReport::default()),
                ..Default::default()
            }),
        ),
        (
            "missing-coverage".to_owned(),
            Ok(PreviewDrainNodeResponse {
                report: Some(DrainReport::default()),
                full_evidence: Some(DrainPreviewEvidence::default()),
            }),
        ),
        (
            "unrecognized-coverage".to_owned(),
            Ok(PreviewDrainNodeResponse {
                report: Some(DrainReport::default()),
                full_evidence: Some(DrainPreviewEvidence {
                    orphan_inventory_coverage: Some(DrainOrphanInventoryCoverage {
                        gateway_run_dirs: DrainOrphanResourceState::Enumerated.into(),
                        root_forward_chain: i32::MAX,
                    }),
                    ..Default::default()
                }),
            }),
        ),
        (
            "unspecified-coverage".to_owned(),
            Ok(PreviewDrainNodeResponse {
                report: Some(DrainReport::default()),
                full_evidence: Some(DrainPreviewEvidence {
                    orphan_inventory_coverage: Some(DrainOrphanInventoryCoverage {
                        gateway_run_dirs: DrainOrphanResourceState::Unspecified.into(),
                        root_forward_chain: DrainOrphanResourceState::Absent.into(),
                    }),
                    ..Default::default()
                }),
            }),
        ),
        ("oversized".to_owned(), Err(oversized_preview().await)),
        (
            "invalid-row".to_owned(),
            Ok({
                let mut response = full_empty();
                let evidence = response.full_evidence.as_mut().unwrap();
                evidence
                    .rows
                    .push(pplx_space_sbx_mgr_client::proto::DrainPreviewRow {
                        sandbox_id: "not-a-sandbox-id".into(),
                        ..Default::default()
                    });
                response
            }),
        ),
        (
            "stopped-and-invalid".to_owned(),
            Ok(with_an_invalid_row(
                pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Stopped,
            )),
        ),
        (
            "settling-and-invalid".to_owned(),
            Ok(with_an_invalid_row(
                pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Creating,
            )),
        ),
        (
            "unmarked-abort".to_owned(),
            Err(DrainPreviewError::from_status(tonic::Status::aborted(
                "the transaction was aborted",
            ))),
        ),
        (
            "unmarked-precondition".to_owned(),
            Err(DrainPreviewError::from_status(
                tonic::Status::failed_precondition("the cache disk isn't mounted"),
            )),
        ),
    ]);
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(scripts));
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;

    let harness = &harness;
    let get = move |node: NodeId| async move {
        let path = format!("/nodes/{node}/drain-v2-preview");
        harness.as_operator(Method::GET, &path, &[], None).await
    };

    let missing = insert_node_with(pool, "worker", "k8s", "no-report", false).await?;
    let (status, body) = get(missing).await;
    assert_eq!(
        (status, body["reason"].as_str()),
        (StatusCode::SERVICE_UNAVAILABLE, Some("node_report_missing")),
        "{body}"
    );
    assert_eq!(body.get("pending"), None, "{body}");
    assert_eq!(body["verdict"], "unknown");
    assert_eq!(reasons(&body), [("missing_report", "node")]);
    assert_no_instance_refusal(&body);

    let empty = insert_node(pool, "worker", "k8s", "empty-report").await?;
    let (status, body) = get(empty).await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{body}");
    assert_eq!(body["verdict"], "unknown");
    assert_eq!(body["reasons"][0]["code"], "unsupported_version");
    assert_eq!(body["node_id"], empty.to_string(), "{body}");
    for key in ["evacuated", "pending", "blocked"] {
        assert_eq!(body[key], serde_json::json!([]), "{key}: {body}");
    }

    // Each on a node without its instance recorded: the receipt is never
    // checked against Postgres, but the admin API's refusals still stand.
    const NO_COVERAGE: &str = "the node did not establish gateway run directory and root \
                               network namespace forward-chain coverage";
    for (name, code, blocked) in [
        (
            "missing-coverage",
            "orphan_inventory_incomplete",
            NO_COVERAGE,
        ),
        (
            "unrecognized-coverage",
            "orphan_inventory_incomplete",
            NO_COVERAGE,
        ),
        (
            "unspecified-coverage",
            "orphan_inventory_incomplete",
            NO_COVERAGE,
        ),
        ("invalid-row", "invalid_evidence", "invalid evidence"),
    ] {
        let node = insert_node_with(pool, "worker", "k8s", name, false).await?;
        let (status, body) = get(node).await;
        assert_eq!(
            (status, body["reason"].as_str()),
            (StatusCode::OK, Some(code)),
            "{name}: {body}"
        );
        assert_eq!(body["verdict"], "unknown", "{name}: {body}");
        assert_eq!(reasons(&body), [(code, "node")], "{name}");
        assert!(body["error"].is_string(), "{name}: {body}");
        // The node reported no blocker: the legacy list names the rejection
        // alone.
        assert_eq!(
            body["blocked"],
            serde_json::json!([{ "reason": blocked }]),
            "{name}: {body}"
        );
        assert_no_instance_refusal(&body);
        assert_eq!(body.get("warm_pool_evictions"), None);
        if code == "orphan_inventory_incomplete" {
            assert_eq!(body.get("orphan_inventory_coverage"), None);
        }
    }
    // Rejected evidence decides the answer over a blocker and a settling
    // sandbox the same receipt names: 200 `unknown`, naming the rejection.
    for (name, first) in [
        ("stopped-and-invalid", "stopped"),
        ("settling-and-invalid", "lifecycle_settling"),
    ] {
        let node = insert_node(pool, "worker", "k8s", name).await?;
        let (status, body) = get(node).await;
        assert_eq!(
            (status, body["reason"].as_str()),
            (StatusCode::OK, Some("invalid_evidence")),
            "{name}: {body}"
        );
        assert_eq!(body["verdict"], "unknown", "{name}: {body}");
        assert_eq!(
            reasons(&body),
            [(first, "node"), ("invalid_evidence", "node")],
            "{name}"
        );
    }
    for name in ["oversized", "unmarked-abort", "unmarked-precondition"] {
        let node = insert_node(pool, "worker", "k8s", name).await?;
        let (status, body) = get(node).await;
        assert_eq!(
            (status, body["reason"].as_str()),
            (StatusCode::SERVICE_UNAVAILABLE, Some("node_preview_failed")),
            "{name}: {body}"
        );
        assert_eq!(body["verdict"], "unknown", "{name}: {body}");
        assert_eq!(reasons(&body), [("node_read_failed", "node")], "{name}");
        assert_eq!(body["refusals"], serde_json::json!([]), "{name}: {body}");
    }
    for (name, expected_status, reason, code) in [
        (
            "scan-incomplete",
            StatusCode::SERVICE_UNAVAILABLE,
            "node_preview_failed",
            "orphan_inventory_incomplete",
        ),
        (
            "unstable-evidence",
            StatusCode::CONFLICT,
            "node_preview_failed",
            "recheck_required",
        ),
    ] {
        let node = insert_node(pool, "worker", "k8s", name).await?;
        let (status, body) = get(node).await;
        assert_eq!(
            (status, body["reason"].as_str()),
            (expected_status, Some(reason)),
            "{body}"
        );
        assert_eq!(body["verdict"], "unknown");
        assert_eq!(reasons(&body), [(code, "node")], "{name}");
    }
    Ok(())
}

/// A full receipt that reports one node-wide blocker, typed by its finding.
fn with_a_node_blocker(blocker: &str) -> PreviewDrainNodeResponse {
    let mut response = full_empty();
    response
        .report
        .as_mut()
        .unwrap()
        .blocked
        .push(DrainBlocked {
            reason: blocker.into(),
        });
    response
        .full_evidence
        .as_mut()
        .unwrap()
        .findings
        .push(DrainFinding {
            code: DrainFindingCode::OrphanProcess as i32,
            sandbox_id: None,
            detail: blocker.into(),
        });
    response
}

/// A Kubernetes worker whose row records an empty Node UID, which the
/// control-plane snapshot can't establish readiness from.
async fn insert_node_without_uid(pool: &sqlx::PgPool, name: &str) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    let mut conn = pool.acquire().await?;
    let registered = pplx_space_node_registration_store::register_k8s_node(
        &mut *conn,
        pplx_space_node_registration_store::K8sNodeRegistration {
            node_id,
            name,
            uid: "",
            role: NodeRole::Worker,
            address: Some("10.0.0.47"),
            state: "registered",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if !registered {
        return Err(format!("node {node_id} was not registered").into());
    }
    Ok(node_id)
}

/// Old consoles read only the legacy `blocked` list, so a 200 `unknown`
/// never leaves it empty: its first entry names the reason that decided the
/// answer, as a `not_clean` answer names a blocker, and the node's own
/// entries follow. That holds for a receipt the admin API rejects, an empty
/// one or one with a blocker the rejection outranks, and for a rejection
/// while reading the control-plane snapshot, of its own rows or of what the
/// node reported.
#[tokio::test(flavor = "current_thread")]
async fn every_200_unknown_names_its_reason_first_in_the_legacy_blocked_list() -> TestResult {
    const NODE_BLOCKER: &str = "untracked runtime process 4242:unknown";
    let mut bad_evacuation = with_a_node_blocker(NODE_BLOCKER);
    bad_evacuation
        .report
        .as_mut()
        .unwrap()
        .evacuated
        .push(DrainEvacuated {
            sandbox_id: "not-a-sandbox-id".into(),
            artifact_kind: ArtifactKind::Full as i32,
            artifact_id: uuid::Uuid::now_v7().to_string(),
        });
    let scripts = BTreeMap::from([
        (
            "empty-rejected".to_owned(),
            Ok(PreviewDrainNodeResponse {
                report: Some(DrainReport::default()),
                full_evidence: Some(DrainPreviewEvidence::default()),
            }),
        ),
        (
            "stopped-and-invalid".to_owned(),
            Ok(with_an_invalid_row(
                pplx_space_sbx_mgr_client::proto::SandboxLifecycleState::Stopped,
            )),
        ),
        ("no-uid".to_owned(), Ok(full_empty())),
        (
            "no-uid-and-blocker".to_owned(),
            Ok(with_a_node_blocker(NODE_BLOCKER)),
        ),
        ("bad-evacuation".to_owned(), Ok(bad_evacuation)),
    ]);
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(scripts));
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    const NO_UID: &str = "the node's Kubernetes name or UID is not recorded";
    for (name, uid, deciding, blocked) in [
        (
            "empty-rejected",
            true,
            ("orphan_inventory_incomplete", "node"),
            &[
                "the node did not establish gateway run directory and root network namespace \
               forward-chain coverage",
            ][..],
        ),
        (
            "stopped-and-invalid",
            true,
            ("invalid_evidence", "node"),
            &["invalid evidence"][..],
        ),
        (
            "no-uid",
            false,
            ("invalid_evidence", "postgres"),
            &[NO_UID][..],
        ),
        (
            "no-uid-and-blocker",
            false,
            ("invalid_evidence", "postgres"),
            &[NO_UID, NODE_BLOCKER][..],
        ),
        (
            "bad-evacuation",
            true,
            ("invalid_evidence", "node"),
            &["invalid reported evacuation", NODE_BLOCKER][..],
        ),
    ] {
        let node = if uid {
            insert_node(pool, "worker", "k8s", name).await?
        } else {
            insert_node_without_uid(pool, name).await?
        };
        let (status, body) = harness
            .as_operator(
                Method::GET,
                &format!("/nodes/{node}/drain-v2-preview"),
                &[],
                None,
            )
            .await;
        assert_eq!(
            (status, body["verdict"].as_str(), body["reason"].as_str()),
            (StatusCode::OK, Some("unknown"), Some(deciding.0)),
            "{name}: {body}"
        );
        assert!(reasons(&body).contains(&deciding), "{name}: {body}");
        let reported: Vec<_> = body["blocked"]
            .as_array()
            .map(|entries| {
                entries
                    .iter()
                    .map(|entry| entry["reason"].as_str().unwrap_or_default())
                    .collect()
            })
            .unwrap_or_default();
        assert_eq!(reported, blocked, "{name}: {body}");
    }
    Ok(())
}

async fn heartbeat(pool: &sqlx::PgPool, node_id: NodeId) -> TestResult {
    pplx_space_node_status_store::upsert_from_publish(
        pool,
        &super::super::tests::fresh_publication(node_id),
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn a_full_receipt_and_current_eligible_node_can_be_clean() -> TestResult {
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::from([(
            "complete".to_owned(),
            Ok(full_empty()),
        )])));
    })
    .await?
    else {
        return Ok(());
    };
    let node = insert_node(&harness.db.pool, "worker", "k8s", "complete").await?;
    heartbeat(&harness.db.pool, node).await?;
    let before = node_rows(&harness.db.pool, node).await?;
    let (status, body) =
        answer_of(preview_within(&harness.state, node, std::time::Duration::from_secs(30)).await)
            .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["verdict"], "clean");
    // A clean preview is still a read.
    assert_eq!(node_rows(&harness.db.pool, node).await?, before);
    assert!(
        body["checked_at"]
            .as_str()
            .is_some_and(|s| s.parse::<jiff::Timestamp>().is_ok())
    );
    assert_eq!(body["reasons"], serde_json::json!([]));
    assert_eq!(body["warm_pool_evictions"], 0);
    assert_eq!(
        body["orphan_inventory_coverage"],
        serde_json::json!({"gateway_run_dirs": "enumerated", "root_forward_chain": "absent"})
    );
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn a_reported_evacuation_without_its_durable_artifact_is_not_clean() -> TestResult {
    let id = pplx_space_sandbox_model::SandboxId::new();
    let mut response = full_empty();
    response
        .report
        .as_mut()
        .unwrap()
        .evacuated
        .push(DrainEvacuated {
            sandbox_id: id.to_string(),
            artifact_id: uuid::Uuid::now_v7().to_string(),
            artifact_kind: ArtifactKind::Full as i32,
        });
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::from([(
            "evacuation".to_owned(),
            Ok(response),
        )])));
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let node = insert_node(pool, "worker", "k8s", "evacuation").await?;
    heartbeat(pool, node).await?;
    pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox(pool, id, "suspended").await?;
    let (status, body) =
        answer_of(preview_within(&harness.state, node, std::time::Duration::from_secs(30)).await)
            .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["verdict"], "not_clean");
    assert_eq!(body["reasons"][0]["code"], "evacuation_unrecorded");
    assert_eq!(body["blocked"].as_array().unwrap().len(), 1);
    Ok(())
}

#[cfg(feature = "kubernetes")]
async fn placed_running_resident(
    pool: &sqlx::PgPool,
    node: NodeId,
    name: &str,
    id: pplx_space_sandbox_model::SandboxId,
) -> TestResult {
    use pplx_space_sandbox_store::{k8s_executions::materialize, row_locks, wake};
    use pplx_space_sandbox_test_fixtures::{
        insert_running_k8s_execution, insert_unplaced_k8s_sandbox,
    };

    insert_unplaced_k8s_sandbox(pool, id, "started").await?;
    insert_running_k8s_execution(
        pool,
        id,
        1,
        &format!("pod-{id}"),
        &id.to_string(),
        Some("192.0.2.1"),
        true,
    )
    .await?;
    let mut tx = pool.begin().await?;
    row_locks::lock_id(&mut *tx, id)
        .await?
        .ok_or("missing resident")?;
    assert!(materialize::record_node_name(&mut *tx, id, name).await?);
    wake::record_pod_node_placement(&mut *tx, id, node).await?;
    tx.commit().await?;
    Ok(())
}

#[cfg(feature = "kubernetes")]
fn pending_suspend(
    receipt: &mut PreviewDrainNodeResponse,
    id: pplx_space_sandbox_model::SandboxId,
) {
    use pplx_space_sbx_mgr_client::proto::{
        DrainPendingReason, DrainPreviewRow, SandboxLifecycleState,
    };
    receipt
        .full_evidence
        .as_mut()
        .unwrap()
        .rows
        .push(DrainPreviewRow {
            sandbox_id: id.to_string(),
            lifecycle: SandboxLifecycleState::Suspended.into(),
            ..Default::default()
        });
    receipt.report.as_mut().unwrap().pending.push(DrainPending {
        sandbox_id: id.to_string(),
        wait: DrainWait::Moving.into(),
        reason_code: DrainPendingReason::DrainWork.into(),
        ..Default::default()
    });
}

#[cfg(feature = "kubernetes")]
#[rstest::rstest]
#[case::started("started")]
#[case::paused("paused")]
#[tokio::test(flavor = "current_thread")]
async fn a_local_suspend_upload_settles_until_its_capture_is_durable(
    #[case] lifecycle: &str,
) -> TestResult {
    use pplx_space_internal_api_server::{
        ClusterApiService,
        proto::{
            BeginArtifactBackupRequest, FinalizeArtifactBackupRequest, PublishedSandboxState,
            SuspendSnapshotTerminalState, cluster_api_server::ClusterApi,
        },
        publish_sandbox_states,
    };
    use pplx_space_sandbox_model::SandboxId;
    use pplx_space_sandbox_store::{action_stamp, get, k8s_executions};
    use pplx_space_sbx_mgr_client::proto::ArtifactOrigin;
    use pplx_space_snapshot_model::{LocalArtifactId, SnapshotId, SnapshotState};

    fn from_worker<T>(message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some(([10, 0, 0, 47], 49000).into()),
            });
        request
    }

    let Some(harness) = crate::routes::admin::test_fixtures::admin_router_harness().await? else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let service = ClusterApiService::new(pool.clone());
    let node = insert_node(pool, "worker", "k8s", "resident").await?;
    heartbeat(pool, node).await?;
    let id = SandboxId::new();
    placed_running_resident(pool, node, "resident", id).await?;
    if lifecycle == "paused" {
        assert!(
            action_stamp::stamp_action_lifecycle(pool, id, action_stamp::ActionStamp::Pause)
                .await?
        );
    }
    let preview = async |receipt| {
        let mut state = harness.state.clone();
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::from([(
            "resident".to_owned(),
            Ok(receipt),
        )])));
        answer_of(preview_within(&state, node, DRAIN_PREVIEW_DEADLINE).await).await
    };
    let mut receipt = full_empty();
    pending_suspend(&mut receipt, id);
    let (status, before) = preview(receipt.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reasons(&before), [("placement_mismatch", "postgres")]);

    // A node-local suspend registers its capture without the API claim
    // that would already have moved the sandbox to suspending.
    let artifact = LocalArtifactId::new();
    let attempt = SnapshotId::new();
    let execution = pplx_space_execution_spec::ExecutionMetadata::initial_firecracker(
        pplx_space_cpu_arch::Arch::X86_64,
        vec![],
    );
    service
        .begin_artifact_backup(from_worker(BeginArtifactBackupRequest {
            sandbox_id: id.to_string(),
            backup_attempt_id: attempt.to_string(),
            local_artifact_id: artifact.to_string(),
            artifact_kind: ArtifactKind::Full.into(),
            artifact_origin: ArtifactOrigin::Suspend.into(),
            storage_uri: format!("s3://test-bucket/suspend/{id}/{attempt}?region=us-east-1"),
            execution: Some((&execution).into()),
            execution_generation: Some(1),
            execution_generation_names_capture: true,
            ..Default::default()
        }))
        .await?;
    let mut tx = harness.state.pool.begin().await?;
    publish_sandbox_states(
        &mut tx,
        node,
        &[PublishedSandboxState {
            sandbox_id: id.to_string(),
            present: true,
            status: Some("suspended".into()),
            current_local_artifact_id: Some(artifact.to_string()),
            current_local_artifact_kind: Some(ArtifactKind::Full.into()),
            current_local_artifact_origin: Some(ArtifactOrigin::Suspend.into()),
            execution_generation: Some(1),
            pod_uid: Some(id.to_string()),
            ..Default::default()
        }],
    )
    .await?;
    tx.commit().await?;
    let row = get(pool, id).await?.unwrap();
    assert_eq!(row.lifecycle, lifecycle);
    assert_eq!(
        (row.active_node_id, row.target_node_id),
        (Some(node), Some(node))
    );
    assert_eq!(
        k8s_executions::active_in_state(pool, id, 1, "running").await?,
        Some(true)
    );
    let capture = pplx_space_snapshot_store::get(pool, attempt)
        .await?
        .unwrap();
    assert_eq!(capture.state(), SnapshotState::Creating);
    assert_eq!(capture.generation().unwrap().get(), 1);
    assert_eq!(capture.source_node_id(), Some(node));
    let (_, absent) = preview(full_empty()).await;
    assert_eq!(reasons(&absent), [("phantom_reference", "postgres")]);
    let (status, pending) = preview(receipt.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{pending}");
    assert_eq!(pending["verdict"], "unknown");
    assert_eq!(pending["reason"], "lifecycle_settling");
    assert_eq!(reasons(&pending), [("lifecycle_settling", "postgres")]);
    assert_eq!(pending["reasons"][0]["sandbox_id"], id.to_string());

    service
        .finalize_artifact_backup(from_worker(FinalizeArtifactBackupRequest {
            backup_attempt_id: attempt.to_string(),
            target_state: SuspendSnapshotTerminalState::Ready.into(),
            bytes_uploaded: 42,
            ..Default::default()
        }))
        .await?;
    let row = get(pool, id).await?.unwrap();
    assert_eq!(
        (row.lifecycle.as_str(), row.placement.as_str()),
        ("suspended", "unplaced")
    );
    let report = receipt.report.as_mut().unwrap();
    report.pending.clear();
    report.evacuated.push(DrainEvacuated {
        sandbox_id: id.to_string(),
        artifact_id: artifact.to_string(),
        artifact_kind: ArtifactKind::Full.into(),
    });
    let (status, completed) = preview(receipt).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(completed["verdict"], "clean", "{completed}");
    Ok(())
}

#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn a_pending_upload_must_belong_to_the_resident_execution() -> TestResult {
    use pplx_space_artifact_model::ExactStorageUri;
    use pplx_space_sandbox_model::{ExecutionGeneration, SandboxId, SandboxLifecycle};
    use pplx_space_sandbox_store::{k8s_executions, suspend};
    use pplx_space_snapshot_model::{
        ArtifactKind, ArtifactOrigin, LocalArtifactId, SnapshotId, SnapshotKind, SnapshotState,
    };
    use pplx_space_snapshot_store::{NewSnapshot, SnapshotArtifact};

    let Some(mut harness) = crate::routes::admin::test_fixtures::admin_router_harness().await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let node = insert_node(pool, "worker", "k8s", "resident").await?;
    let other = insert_node(pool, "worker", "k8s", "other").await?;
    heartbeat(pool, node).await?;
    let mut receipt = full_empty();
    let generation = ExecutionGeneration::new(1)?;
    let mut ids = Vec::new();
    for (source, capture, execution) in [
        (other, Some(generation), "resident"),
        (node, None, "resident"),
        (node, Some(ExecutionGeneration::new(2)?), "resident"),
        (node, Some(generation), "other"),
        (node, Some(generation), "resident"),
    ] {
        let id = SandboxId::new();
        placed_running_resident(pool, node, execution, id).await?;
        pending_suspend(&mut receipt, id);
        let attempt = SnapshotId::new();
        let snapshot = NewSnapshot::new(
            attempt,
            id,
            SnapshotKind::Full,
            SnapshotState::Creating,
            pplx_space_accounts::OrgId::from_uuid(pplx_space_db_test_fixtures::SEED_ORG_ID),
            ExactStorageUri::parse(&format!("s3://test-bucket/{id}/{attempt}?region=us-east-1"))?,
        )
        .with_source_node_id(Some(source))
        .with_generation(capture)
        .with_artifact(SnapshotArtifact::new(
            Some(LocalArtifactId::new()),
            ArtifactKind::Full,
            ArtifactOrigin::Suspend,
            None,
        )?);
        crate::test_support::insert_snapshot(pool, &snapshot).await?;
        ids.push(id);
    }
    harness.state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::from([(
        "resident".to_owned(),
        Ok(receipt),
    )])));
    let preview = async || {
        answer_of(preview_within(&harness.state, node, DRAIN_PREVIEW_DEADLINE).await).await
    };
    let current = ids.pop().unwrap();
    let (status, body) = preview().await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["reasons"].as_array().unwrap().len(), ids.len() + 1);
    for reason in body["reasons"].as_array().unwrap() {
        let expected = if reason["sandbox_id"] == current.to_string() {
            "lifecycle_settling"
        } else {
            "placement_mismatch"
        };
        assert_eq!(reason["code"], expected, "{reason}");
    }
    assert!(k8s_executions::retire::finish_active(pool, current, "replaced").await?);
    let (status, body) = preview().await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["verdict"], "not_clean");
    assert_eq!(
        reasons(&body),
        vec![("placement_mismatch", "postgres"); ids.len() + 1]
    );

    // A claimed (`suspending`) row is outside the upload check. It reads as
    // settling through the restore-in-flight check, because its running
    // execution was updated within the restore-ownership window.
    let claimed = ids[0];
    assert!(
        suspend::claim(
            pool,
            claimed,
            generation,
            &pplx_space_k8s_ids::PodUid::parse(claimed.to_string())?,
            SandboxLifecycle::Started
        )
        .await?
    );
    let (status, body) = preview().await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["reason"], "lifecycle_settling");
    Ok(())
}

/// Residents awaiting suspend straddle the last cursor. While both sides
/// still see them started, a complete receipt pairs them with their running
/// executions. Omitting them leaves phantom references.
#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn readiness_checks_the_tail_of_a_large_receipt_and_reference_set() -> TestResult {
    use pplx_space_sandbox_model::SandboxId;
    use pplx_space_sandbox_store::drain_terminate::pin_repair::MAX_REPAIR_BATCH;
    use pplx_space_sbx_mgr_client::proto::{
        DrainPendingReason, DrainPreviewRow, SandboxLifecycleState,
    };

    let Some(harness) = crate::routes::admin::test_fixtures::admin_router_harness().await? else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let node = insert_node(pool, "worker", "k8s", "busy").await?;
    heartbeat(pool, node).await?;
    let boundary = 3 * MAX_REPAIR_BATCH as usize;
    let mut ids: Vec<_> = (0..boundary + 2).map(|_| SandboxId::new()).collect();
    ids.sort_unstable();
    let (durable, pending) = ids.split_at(boundary - 1);
    let stored: Vec<_> = durable
        .iter()
        .map(|&id| (id, uuid::Uuid::now_v7()))
        .collect();
    pplx_space_sandbox_test_fixtures::aged::insert_suspended_pins(pool, node, &stored).await?;
    pplx_space_snapshot_test_fixtures::aged::insert_ready_full_captures_a_minute_ago(
        pool, node, durable,
    )
    .await?;
    for &id in pending {
        placed_running_resident(pool, node, "busy", id).await?;
    }
    // Plan per-sandbox snapshot lookups against the batch, not empty tables.
    sqlx::query(sql!(
        "ANALYZE sandboxes, snapshots, snapshot_storage_locations"
    ))
    .execute(pool)
    .await?;

    let mut full = full_empty();
    full.full_evidence.as_mut().unwrap().rows = durable
        .iter()
        .map(|id| (id, SandboxLifecycleState::Suspended))
        .chain(
            pending
                .iter()
                .map(|id| (id, SandboxLifecycleState::Started)),
        )
        .map(|(id, lifecycle)| DrainPreviewRow {
            sandbox_id: id.to_string(),
            lifecycle: lifecycle.into(),
            ..Default::default()
        })
        .collect();
    let report = full.report.as_mut().unwrap();
    report.evacuated = stored
        .into_iter()
        .map(|(id, artifact)| DrainEvacuated {
            sandbox_id: id.to_string(),
            artifact_id: artifact.to_string(),
            artifact_kind: ArtifactKind::Full.into(),
        })
        .collect();
    report.pending = pending
        .iter()
        .map(|&id| DrainPending {
            sandbox_id: id.to_string(),
            wait: DrainWait::Moving.into(),
            running: true,
            reason_code: DrainPendingReason::DrainWork.into(),
            ..Default::default()
        })
        .collect();

    let preview = async |receipt| {
        let mut state = harness.state.clone();
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::from([(
            "busy".to_owned(),
            Ok(receipt),
        )])));
        let (status, body) =
            answer_of(preview_within(&state, node, DRAIN_PREVIEW_DEADLINE).await).await;
        assert_eq!(status, StatusCode::OK);
        body
    };
    let complete = preview(full).await;
    let empty = preview(full_empty()).await;
    assert_eq!(
        [&complete["verdict"], &empty["verdict"]],
        ["clean", "not_clean"],
        "{:?} / {:?}",
        reasons(&complete),
        reasons(&empty)
    );
    assert_eq!(
        complete["evacuated"].as_array().unwrap().len(),
        durable.len()
    );
    assert_eq!(complete["pending"].as_array().unwrap().len(), pending.len());
    assert_eq!(
        reasons(&empty),
        vec![("phantom_reference", "postgres"); pending.len()]
    );
    for (reason, id) in empty["reasons"].as_array().unwrap().iter().zip(pending) {
        assert_eq!(reason["sandbox_id"], id.to_string());
    }
    Ok(())
}

/// A suspended row named by the node's `target_node_id`, pinned to a ready,
/// stored full capture: one the drain's pin repair proves.
#[cfg(feature = "kubernetes")]
async fn releasable_pin(
    pool: &sqlx::PgPool,
    node: NodeId,
    id: pplx_space_sandbox_model::SandboxId,
    artifact: uuid::Uuid,
) -> TestResult {
    pplx_space_sandbox_test_fixtures::insert_unplaced_k8s_sandbox(pool, id, "suspended").await?;
    sqlx::query(sql!(
        "UPDATE sandboxes
            SET target_node_id = $2, current_local_artifact_id = $3,
                current_local_artifact_kind = 'full', current_local_artifact_origin = 'suspend'
          WHERE id = $1"
    ))
    .bind(id)
    .bind(node)
    .bind(artifact)
    .execute(pool)
    .await?;
    let snapshot: uuid::Uuid = sqlx::query_scalar(sql!(
        "INSERT INTO snapshots
            (id, sandbox_id, type, state, timestamp, local_artifact_id, artifact_kind,
             artifact_origin, org_id)
         SELECT $3, id, 'full', 'ready', NOW() - INTERVAL '1 minute', $2, 'full', 'suspend',
                org_id
           FROM sandboxes WHERE id = $1
         RETURNING id"
    ))
    .bind(id)
    .bind(artifact)
    .bind(uuid::Uuid::now_v7())
    .fetch_one(pool)
    .await?;
    sqlx::query(sql!(
        "INSERT INTO snapshot_storage_locations (snapshot_id, storage_connection_string, org_id)
         SELECT id, 's3://test-bucket/readiness/' || sandbox_id || '?region=us-east-1', org_id
           FROM snapshots WHERE id = $1"
    ))
    .bind(snapshot)
    .execute(pool)
    .await?;
    Ok(())
}

/// A report's evacuations prove a placement only on the exact full capture
/// listed for it. Each of three rows the pin repair would otherwise prove,
/// each with a ready full capture, is listed with evidence the admin API
/// rejects: a valid sandbox id with an artifact id that doesn't parse, one
/// listed with a non-full kind, and one listed twice with different
/// captures. Each is invalid evidence, so the answer is 200 `unknown`, and
/// its placement is not counted released: it is named as a reference that
/// holds the node. A fourth such row listed once, on its own capture, is
/// released and named nowhere.
#[cfg(feature = "kubernetes")]
#[tokio::test(flavor = "current_thread")]
async fn invalid_or_conflicting_evacuation_evidence_never_releases_a_placement() -> TestResult {
    use pplx_space_sandbox_model::SandboxId;
    let [unparseable, not_full, conflicting, proven] = [(); 4].map(|()| SandboxId::new());
    let artifacts = [(); 4].map(|()| uuid::Uuid::now_v7());
    let entry = |id: SandboxId, artifact: String, kind: ArtifactKind| DrainEvacuated {
        sandbox_id: id.to_string(),
        artifact_id: artifact,
        artifact_kind: kind as i32,
    };
    let mut response = full_empty();
    response.report.as_mut().unwrap().evacuated.extend([
        entry(
            unparseable,
            "not-an-artifact".to_owned(),
            ArtifactKind::Full,
        ),
        entry(not_full, artifacts[1].to_string(), ArtifactKind::Disk),
        // The row's own capture listed last, so only the conflict, not a
        // first or last entry winning, keeps the placement.
        entry(
            conflicting,
            uuid::Uuid::now_v7().to_string(),
            ArtifactKind::Full,
        ),
        entry(conflicting, artifacts[2].to_string(), ArtifactKind::Full),
        entry(proven, artifacts[3].to_string(), ArtifactKind::Full),
    ]);
    let Some(harness) = admin_router_harness_with(|state| {
        state.v2_drain_probe = std::sync::Arc::new(ScriptedPreviews(BTreeMap::from([(
            "conflicting".to_owned(),
            Ok(response),
        )])));
    })
    .await?
    else {
        return Ok(());
    };
    let pool = &harness.db.pool;
    let node = insert_node(pool, "worker", "k8s", "conflicting").await?;
    heartbeat(pool, node).await?;
    for (id, artifact) in [unparseable, not_full, conflicting, proven]
        .into_iter()
        .zip(artifacts)
    {
        releasable_pin(pool, node, id, artifact).await?;
    }
    let (status, body) =
        answer_of(preview_within(&harness.state, node, std::time::Duration::from_secs(30)).await)
            .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["verdict"], "unknown", "{body}");
    let named = |id: SandboxId| -> Vec<String> {
        body["reasons"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|reason| {
                reason["sandbox_id"]
                    .as_str()
                    .is_some_and(|named| named.contains(&id.as_uuid().to_string()))
            })
            .map(|reason| reason["code"].as_str().unwrap_or_default().to_owned())
            .collect()
    };
    assert!(
        reasons(&body)
            .iter()
            .filter(|(code, _)| *code == "invalid_evidence")
            .count()
            >= 3,
        "{body}"
    );
    for id in [unparseable, not_full, conflicting] {
        assert!(
            named(id).iter().any(|code| code == "phantom_reference"),
            "{id}: its placement still holds the node: {body}"
        );
    }
    assert_eq!(named(proven), Vec::<String>::new(), "{body}");
    Ok(())
}

struct IdentityChangesDuringPreview(NodeId, pplx_space_postgres_pool::Db);

impl V2DrainProbe for IdentityChangesDuringPreview {
    fn preview<'a>(
        &'a self,
        _substrate: &'a crate::controllers::substrate::Substrate,
        _target: &'a crate::controllers::substrate::OwnedNodeApiTarget,
    ) -> V2DrainPreview<'a> {
        Box::pin(async move {
            // A replacement Node registers under a new UID.
            let mut tx = self.1.begin().await.expect("begin");
            let registered = pplx_space_node_registration_store::register_k8s_node(
                &mut tx,
                pplx_space_node_registration_store::K8sNodeRegistration {
                    node_id: self.0,
                    name: "replaced",
                    uid: "replacement",
                    role: NodeRole::Worker,
                    address: None,
                    state: "registered",
                    manage_state: false,
                    instance_id: None,
                },
                |_| {},
            )
            .await
            .expect("replace the node identity after the first read");
            tx.commit().await.expect("commit");
            assert!(registered, "the replacement Node wasn't registered");
            Ok(full_empty())
        })
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_replaced_identity_cannot_use_a_successful_receipt() -> TestResult {
    let Some(harness) = admin_router_harness_with(|_| {}).await? else {
        return Ok(());
    };
    let node = insert_node(&harness.db.pool, "worker", "k8s", "replaced").await?;
    heartbeat(&harness.db.pool, node).await?;
    let mut state = harness.state.clone();
    state.v2_drain_probe =
        std::sync::Arc::new(IdentityChangesDuringPreview(node, state.pool.clone()));
    let (status, body) =
        answer_of(preview_within(&state, node, std::time::Duration::from_secs(30)).await).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["verdict"], "unknown");
    assert_eq!(body["reasons"][0]["code"], "node_identity_changed");
    Ok(())
}

/// Every readiness code by its verdict class and the status it answers when
/// it decides the check: complete blockers are `not_clean`, everything else
/// `unknown`. Evidence the admin API rejects, the node's receipt or the
/// control-plane snapshot, is a 200,
/// and no code answers 502 or 504, which an edge proxy in front of the
/// console can replace with its own page. Each code alone, once both
/// sources are cross-checked, answers that status and verdict, and an
/// `unknown` one names itself as the `reason`.
#[test]
fn every_readiness_code_has_a_verdict_class_and_no_gateway_status() {
    use drain_readiness::Verdict::{NotClean, Unknown};
    // One arm per code, checked exhaustively: a new code doesn't build
    // until it is classed here.
    macro_rules! classes {
        ($($code:ident => $verdict:ident, $status:ident;)*) => {{
            fn _every_code_is_classed(code: Code) {
                match code {
                    $(Code::$code => {})*
                }
            }
            [$((Code::$code, $verdict, StatusCode::$status)),*]
        }};
    }
    let classes = classes! {
        Stopped => NotClean, OK;
        Quarantined => NotClean, OK;
        CleanupFailed => NotClean, OK;
        ExternalWait => NotClean, OK;
        SuspendRefused => NotClean, OK;
        DiskSpace => NotClean, OK;
        RowlessArtifact => NotClean, OK;
        OrphanProcess => NotClean, OK;
        OrphanCacheDir => NotClean, OK;
        OrphanRunDir => NotClean, OK;
        PhantomReference => NotClean, OK;
        PlacementMismatch => NotClean, OK;
        UnreleasableReference => NotClean, OK;
        EvacuationUnrecorded => NotClean, OK;
        UnsupportedSubstrate => NotClean, OK;
        MissingInstance => NotClean, OK;
        StaleHeartbeat => NotClean, OK;
        InvalidEvidence => Unknown, OK;
        OrphanInventoryIncomplete => Unknown, OK;
        NodeIdentityChanged => Unknown, CONFLICT;
        DrainInProgress => Unknown, CONFLICT;
        NonV2DrainInProgress => Unknown, CONFLICT;
        OrphanedSeal => Unknown, CONFLICT;
        ActivationInFlight => Unknown, CONFLICT;
        ArtifactInFlight => Unknown, CONFLICT;
        RecheckRequired => Unknown, CONFLICT;
        LifecycleSettling => Unknown, CONFLICT;
        PoolClaimInFlight => Unknown, CONFLICT;
        PostgresReadFailed => Unknown, INTERNAL_SERVER_ERROR;
        UnsupportedVersion => Unknown, NOT_IMPLEMENTED;
        MissingReport => Unknown, SERVICE_UNAVAILABLE;
        NodeUnreachable => Unknown, SERVICE_UNAVAILABLE;
        NodeReadFailed => Unknown, SERVICE_UNAVAILABLE;
        NodeBusy => Unknown, SERVICE_UNAVAILABLE;
    };
    for (code, verdict, status) in classes {
        assert_eq!(
            (code.verdict(), code.status()),
            (verdict, status),
            "{code:?}"
        );
        assert!(
            ![StatusCode::BAD_GATEWAY, StatusCode::GATEWAY_TIMEOUT].contains(&code.status()),
            "{code:?}"
        );
        let mut readiness = Readiness::default();
        readiness.push(code, Source::Node, None, None);
        readiness.complete(0);
        assert_eq!(readiness.status(), status, "{code:?}");
        let body = readiness.body(status, serde_json::json!({}));
        assert_eq!(body["verdict"], serde_json::json!(verdict), "{code:?}");
        // A 200 `unknown` names its code in the legacy `blocked` list, as a
        // `not_clean` one names its blockers; any other answer has none.
        let words = serde_json::json!(code)
            .as_str()
            .unwrap_or_default()
            .replace('_', " ");
        assert_eq!(
            body.get("blocked"),
            (status == StatusCode::OK)
                .then(|| serde_json::json!([{ "reason": words }]))
                .as_ref(),
            "{code:?}: {body}"
        );
        let named = if code == Code::DrainInProgress {
            serde_json::json!(DRAIN_IN_PROGRESS_REASON)
        } else {
            serde_json::json!(code)
        };
        assert_eq!(
            body.get("reason"),
            (verdict == Unknown).then_some(&named),
            "{code:?}: {body}"
        );
    }
}
