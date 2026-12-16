//! Fixtures shared by the `lifecycle_writer_tests` modules, which characterize
//! the cluster-controller's writes to Postgres `sandboxes.lifecycle` against
//! the real Postgres fixture. Everything here writes Postgres control-plane
//! tables only, apart from [`kubernetes_substrate`], which also stands in for
//! the Kubernetes apiserver, in process. The stored values a sweep seeds come
//! from `StoredSandboxLifecycle::all_as_str`.

use std::ffi::OsStr;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::response::IntoResponse;
use k8s_openapi::api::core::v1::Pod;
use pplx_space_accounts::NodeId;
use pplx_space_bearer_token::{
    SPACE_NODE_API_INTERNAL_TOKEN_PATH_ENV, SPACE_NODE_API_TOKEN_PATH_ENV,
};
use pplx_space_common_grpc::internal_transport::INSECURE_DEV_ENV;
use pplx_space_control_plane::controllers::substrate::kubernetes::{
    KubernetesSubstrate, TEST_SANDBOX_NAMESPACE,
};
use pplx_space_db_test_fixtures::TestDb;
use pplx_space_node_model::{NodeDrainMode, NodeRole};
use pplx_space_node_registration_store::drain_write::{DrainColumnsUpdate, update_drain_columns};
use pplx_space_node_registration_store::{K8sNodeRegistration, register_k8s_node};
use pplx_space_sandbox_model::{SandboxId, SandboxLifecycle};
use pplx_space_sandbox_store::delete::{mark_deleting, restore_lifecycle_from_deleting};
use pplx_space_sandbox_test_fixtures::aged::{self, HourOldExecution};
use pplx_space_sandbox_test_fixtures::matrix::{self, WriterSweepRow};
use pplx_space_snapshot_model::{ArtifactKind, ArtifactOrigin, LocalArtifactId};
use pplx_space_sql_locator::sql;
use pplx_space_test_env::TestResult;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

/// Lifecycles the `BEFORE UPDATE` trigger lets an evacuation marker survive a
/// lifecycle change into.
pub(crate) fn keeps_marker(lifecycle: &str) -> bool {
    matches!(lifecycle, "suspending" | "suspended" | "restoring")
}

/// A Postgres `sandboxes` row to insert. Inserts fire no `BEFORE UPDATE`
/// trigger, so the marker is stored as given whatever the lifecycle.
#[derive(Debug, Clone)]
pub(crate) struct SandboxSeed {
    pub(crate) lifecycle: String,
    pub(crate) managed_by: &'static str,
    pub(crate) active_node_id: Option<NodeId>,
    pub(crate) target_node_id: Option<NodeId>,
    pub(crate) marker: Option<&'static str>,
    /// Seconds since the last lifecycle change. `placement_changed_at` is an
    /// hour earlier still, the shape a row has once a suspend unplaced it.
    pub(crate) lifecycle_age_secs: i64,
}

impl SandboxSeed {
    /// An hour-old row of `managed_by`, unplaced and unmarked.
    pub(crate) fn new(lifecycle: &str, managed_by: &'static str) -> Self {
        Self {
            lifecycle: lifecycle.to_owned(),
            managed_by,
            active_node_id: None,
            target_node_id: None,
            marker: None,
            lifecycle_age_secs: 3600,
        }
    }

    /// Resident on `node_id`: active and targeted there, placed `on_node`.
    pub(crate) fn on_node(mut self, node_id: NodeId) -> Self {
        self.active_node_id = Some(node_id);
        self.target_node_id = Some(node_id);
        self
    }

    pub(crate) fn marked(mut self, target: &'static str) -> Self {
        self.marker = Some(target);
        self
    }
}

/// Insert `seed` as `sandbox_id`: a cell of the lifecycle-writer sweeps
/// (`matrix::writer_sweep_row`).
pub(crate) async fn insert_sandbox(
    pool: &PgPool,
    sandbox_id: SandboxId,
    seed: &SandboxSeed,
) -> TestResult {
    matrix::writer_sweep_row(
        pool,
        sandbox_id,
        WriterSweepRow {
            lifecycle: &seed.lifecycle,
            managed_by: seed.managed_by.parse()?,
            active_node_id: seed.active_node_id,
            target_node_id: seed.target_node_id,
            marker: seed.marker,
            lifecycle_age: Duration::from_secs(u64::try_from(seed.lifecycle_age_secs)?),
        },
    )
    .await?;
    Ok(())
}

/// The Kubernetes Node name [`insert_node`] registers its nodes under.
pub(crate) const NODE_NAME: &str = "ip-10-0-0-99.synthetic.internal";
/// The Kubernetes Node UID [`insert_node`] registers its nodes under.
pub(crate) const NODE_UID: &str = "uid-synthetic";

/// A `registered` Kubernetes worker at `10.0.0.99`, registered as the
/// Kubernetes node inventory registers a Node (`register_k8s_node`, as
/// [`NODE_NAME`] with UID [`NODE_UID`]). A drain phase or mode is then
/// written as a drain writes it (`update_drain_columns`), which stamps
/// `drain_started_at` when it writes a phase.
///
/// Every node it registers shares that Node name and UID, which production
/// gives only one node.
pub(crate) async fn insert_node(
    pool: &PgPool,
    drain_phase: Option<&'static str>,
    drain_mode: Option<NodeDrainMode>,
) -> TestResult<NodeId> {
    let node_id = NodeId::new();
    let mut tx = pool.begin().await?;
    register_k8s_node(
        &mut *tx,
        K8sNodeRegistration {
            node_id,
            name: NODE_NAME,
            uid: NODE_UID,
            role: NodeRole::Worker,
            address: Some("10.0.0.99"),
            state: "registered",
            manage_state: true,
            instance_id: None,
        },
        |_| {},
    )
    .await?;
    if (drain_phase.is_some() || drain_mode.is_some())
        && !update_drain_columns(
            &mut *tx,
            node_id,
            DrainColumnsUpdate {
                phase: drain_phase,
                set_started_at: drain_phase.is_some(),
                clear_started_at: false,
                terminate_decrement_capacity: None,
                drain_mode,
            },
        )
        .await?
    {
        return Err("the drain columns matched no node".into());
    }
    tx.commit().await?;
    Ok(node_id)
}

/// One `sandbox_k8s_executions` row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExecutionSeed {
    pub(crate) generation: i64,
    pub(crate) state: &'static str,
    pub(crate) active: bool,
}

impl ExecutionSeed {
    pub(crate) const RUNNING: Self = Self {
        generation: 1,
        state: "running",
        active: true,
    };
}

pub(crate) fn pod_name(sandbox_id: SandboxId, generation: i64) -> String {
    format!("space-sbx-{}-g{generation}", sandbox_id.as_uuid().simple())
}

pub(crate) fn pod_uid(sandbox_id: SandboxId, generation: i64) -> String {
    format!("{}-uid-g{generation}", sandbox_id.as_uuid().simple())
}

/// Insert an execution an hour old, with the pod name and UID
/// [`pod_name`] and [`pod_uid`] derive for its generation
/// (`aged::execution_written_an_hour_ago`).
pub(crate) async fn insert_execution(
    pool: &PgPool,
    sandbox_id: SandboxId,
    execution: ExecutionSeed,
) -> TestResult {
    aged::execution_written_an_hour_ago(
        pool,
        sandbox_id,
        HourOldExecution {
            generation: execution.generation,
            pod_name: &pod_name(sandbox_id, execution.generation),
            pod_uid: &pod_uid(sandbox_id, execution.generation),
            state: execution.state,
            active: execution.active,
        },
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnsettledUpgradePod {
    Running,
    NeverCreated,
}

/// Seed an hour-old `stopped` row placed on a registered node with an active
/// generation-2 execution whose stay-stopped upgrade claim expired.
pub(crate) async fn insert_unsettled_stopped_runtime_upgrade(
    pool: &PgPool,
    pod: UnsettledUpgradePod,
) -> TestResult<SandboxId> {
    let sandbox_id = SandboxId::new();
    let node_id = insert_node(pool, None, None).await?;
    let mut seed = SandboxSeed::new("stopped", "k8s");
    seed.active_node_id = Some(node_id);
    insert_sandbox(pool, sandbox_id, &seed).await?;
    insert_execution(
        pool,
        sandbox_id,
        ExecutionSeed {
            generation: 1,
            state: "stopped",
            active: false,
        },
    )
    .await?;
    let running = pod == UnsettledUpgradePod::Running;
    sqlx::query(sql!(
        "INSERT INTO sandbox_k8s_executions
            (sandbox_id, generation, pod_name, pod_namespace, state, active, pod_uid, pod_ip,
             k8s_node_name, pod_materialized_at, activation_attempt_id, route_activation_id,
             activation_attempt_expires_at, activation_attempt_target_state,
             runtime_upgrade_operation_id, runtime_upgrade_target_environment_ref,
             runtime_upgrade_authorization_id, created_at, updated_at)
         SELECT $1, 2, $2, $3, CASE WHEN $7 THEN 'running' ELSE 'creating' END, TRUE,
                CASE WHEN $7 THEN $8 END, CASE WHEN $7 THEN '10.0.0.2'::inet END,
                CASE WHEN $7 THEN $9 END, CASE WHEN $7 THEN attempt.at END,
                attempt.id, attempt.id, attempt.at, 'stopped', $4, $5, $6, attempt.at, attempt.at
           FROM (SELECT space_uuid_v7() AS id, NOW() - INTERVAL '1 hour' AS at) attempt"
    ))
    .bind(sandbox_id)
    .bind(pod_name(sandbox_id, 2))
    .bind(KUBERNETES_NAMESPACE)
    .bind(Uuid::now_v7())
    .bind(format!("sha256:{}", "1".repeat(64)))
    .bind(format!(
        "runtime-environment-default:sha256:{}",
        "0".repeat(64)
    ))
    .bind(running)
    .bind(pod_uid(sandbox_id, 2))
    .bind(WORKER_NODE_NAME)
    .execute(pool)
    .await?;
    Ok(sandbox_id)
}

pub(crate) async fn seed_stopped_upgrade_row(
    pool: &PgPool,
    lease_secs: i64,
    command_ready_pending: bool,
) -> TestResult<SandboxId> {
    let id = SandboxId::new();
    let node_id = insert_node(pool, None, None).await?;
    insert_sandbox(
        pool,
        id,
        &SandboxSeed::new("stopped", "k8s").on_node(node_id),
    )
    .await?;
    insert_execution(pool, id, ExecutionSeed::RUNNING).await?;
    sqlx::query(sql!(
        "UPDATE sandbox_k8s_executions
            SET activation_attempt_id = a.id, route_activation_id = a.id,
                activation_attempt_expires_at = NOW() + make_interval(secs => $2::BIGINT),
                activation_attempt_target_state = 'stopped', updated_at = NOW() - INTERVAL '1 hour',
                runtime_upgrade_operation_id = space_uuid_v7(),
                runtime_upgrade_target_environment_ref = 'sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
                runtime_upgrade_authorization_id = 'runtime-environment-test:e1'
           FROM (SELECT space_uuid_v7() AS id) a
          WHERE sandbox_id = $1 AND active"
    ))
    .bind(id)
    .bind(lease_secs)
    .execute(pool)
    .await?;
    if command_ready_pending {
        sqlx::query(sql!(
            "UPDATE sandboxes SET lifecycle_changed_at = NOW() - INTERVAL '1 hour', command_ready_pending = TRUE WHERE id = $1"
        ))
        .bind(id)
        .execute(pool)
        .await?;
    }
    Ok(id)
}

pub(crate) async fn unsettled_upgrade_row(
    pool: &PgPool,
    sandbox_id: SandboxId,
) -> TestResult<Option<serde_json::Value>> {
    Ok(sqlx::query_scalar(sql!(
        "SELECT jsonb_build_array(
                    s.lifecycle, s.placement, s.active_node_id IS NOT NULL, e.generation,
                    e.activation_attempt_target_state,
                    (e.runtime_upgrade_operation_id IS NOT NULL
                     AND e.runtime_upgrade_target_environment_ref IS NOT NULL
                     AND e.runtime_upgrade_authorization_id IS NOT NULL),
                    s.lifecycle_changed_at::text, s.target_node_id, s.command_ready_pending,
                    EXISTS (SELECT 1 FROM sandbox_quarantine_state q WHERE q.sandbox_id = s.id),
                    (SELECT COUNT(*) FROM sandbox_k8s_executions x WHERE x.sandbox_id = s.id),
                    e.state, e.pod_uid, e.terminated_at IS NOT NULL, e.updated_at::text,
                    e.activation_attempt_id, e.route_activation_id,
                    e.activation_attempt_expires_at::text, e.runtime_upgrade_operation_id,
                    e.runtime_upgrade_target_environment_ref, e.runtime_upgrade_authorization_id
                )
           FROM sandboxes s
           LEFT JOIN sandbox_k8s_executions e ON e.sandbox_id = s.id AND e.active
          WHERE s.id = $1"
    ))
    .bind(sandbox_id)
    .fetch_optional(pool)
    .await?)
}

pub(crate) fn assert_left_for_retry(
    before: &serde_json::Value,
    after: Option<&serde_json::Value>,
    context: &str,
) {
    assert_eq!(after, Some(before), "{context}");
    let arr = before.as_array().expect("snapshot array");
    assert_eq!(
        &arr[..6],
        &serde_json::json!(["stopped", "on_node", true, 2, "stopped", true])
            .as_array()
            .unwrap()[..],
        "{context}"
    );
}

/// Register a full snapshot in `state`, taken `offset_secs` after the row's
/// last lifecycle change (negative: before it); a `ready` snapshot gets a
/// durable storage location.
pub(crate) async fn insert_snapshot(
    pool: &PgPool,
    sandbox_id: SandboxId,
    state: &str,
    offset_secs: i64,
) -> TestResult {
    let snapshot_id = pplx_space_snapshot_model::SnapshotId::from_uuid(Uuid::now_v7());
    pplx_space_snapshot_test_fixtures::aged::insert_full_snapshot_after_lifecycle_change(
        pool,
        snapshot_id,
        sandbox_id,
        state,
        NodeId::new(),
        offset_secs,
    )
    .await?;
    if state == "ready" {
        pplx_space_snapshot_test_fixtures::aged::insert_location_without_org(
            pool,
            snapshot_id,
            &format!("s3://synthetic-bucket/{snapshot_id}?region=us-east-1"),
        )
        .await?;
    }
    Ok(())
}

/// Record a published local suspend artifact on the row.
pub(crate) async fn pin_local_artifact(pool: &PgPool, sandbox_id: SandboxId) -> TestResult {
    let mut tx = pool.begin().await?;
    pplx_space_sandbox_store::artifact_marker::set_current_local_artifact(
        &mut *tx,
        sandbox_id,
        Some((LocalArtifactId::new(), ArtifactKind::Full)),
        ArtifactOrigin::Suspend,
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Store `lifecycle` on the row: a test construct for a lifecycle move, not
/// a production transition. It marks the row `deleting`
/// (`delete::mark_deleting`) and then puts `lifecycle` back
/// (`delete::restore_lifecycle_from_deleting`), the two writes of a failed
/// delete; but that compensation stores whatever it is given, and production
/// only ever gives it the row's own pre-delete lifecycle. The `BEFORE UPDATE`
/// triggers still run on both writes as on any lifecycle move: they re-stamp
/// `lifecycle_changed_at`, and the move to `deleting` clears the restore
/// lease, fork preservation, the evacuation marker and
/// `command_ready_pending`, whatever lifecycle is put back.
pub(crate) async fn relabel(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
) -> TestResult {
    let mut conn = pool.acquire().await?;
    relabel_on(&mut conn, sandbox_id, lifecycle).await
}

/// [`relabel`] on `conn`, such as a writer's open transaction.
pub(crate) async fn relabel_on(
    conn: &mut PgConnection,
    sandbox_id: SandboxId,
    lifecycle: SandboxLifecycle,
) -> TestResult {
    mark_deleting(&mut *conn, sandbox_id).await?;
    if !restore_lifecycle_from_deleting(&mut *conn, sandbox_id, lifecycle).await? {
        return Err("the lifecycle put back matched no row".into());
    }
    Ok(())
}

/// Store `lifecycle`, a stored-lifecycle matrix row's value, on a row and
/// put `lifecycle_changed_at` back
/// (`matrix::stored_lifecycle_keeping_its_stamp`), so a writer whose other
/// guards age the row sees the stored lifecycle as the only change. The
/// trigger stamps the column only when the lifecycle moves, so the second
/// write sticks.
pub(crate) async fn relabel_keeping_lifecycle_age(
    pool: &PgPool,
    sandbox_id: SandboxId,
    lifecycle: &str,
) -> TestResult {
    let mut tx = pool.begin().await?;
    let changed_at = pplx_space_sandbox_store::get(&mut *tx, sandbox_id)
        .await?
        .ok_or("the sandbox row is gone")?
        .lifecycle_changed_at;
    matrix::stored_lifecycle_keeping_its_stamp(&mut *tx, sandbox_id, lifecycle, changed_at).await?;
    tx.commit().await?;
    Ok(())
}

/// A one-connection pool on the test database and that connection's backend
/// pid. A writer handed this pool runs every statement on that backend, so a
/// test can wait for exactly that backend to block.
pub(crate) async fn single_backend_pool(db: &TestDb) -> TestResult<(PgPool, i32)> {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .min_connections(1)
        .connect(&db.database_url)
        .await?;
    let pid = sqlx::query_scalar(sql!("SELECT pg_backend_pid()"))
        .fetch_one(&pool)
        .await?;
    Ok((pool, pid))
}

/// Bound for a whole interleaving step: waiting for the lock, and joining the
/// writer that waited.
pub(crate) const INTERLEAVING_BOUND: Duration = Duration::from_secs(10);

/// Run `step` within [`INTERLEAVING_BOUND`], failing the test instead of
/// hanging it.
pub(crate) async fn bounded<T>(step: impl Future<Output = TestResult<T>>) -> TestResult<T> {
    tokio::time::timeout(INTERLEAVING_BOUND, step)
        .await
        .map_err(|_| format!("interleaving step exceeded {INTERLEAVING_BOUND:?}"))?
}

/// Poll `pg_blocking_pids` every 10 ms until backend `waiter_pid` is blocked
/// by backend `blocker_pid`. Callers bound it with [`bounded`].
pub(crate) async fn wait_until_blocked(
    pool: &PgPool,
    waiter_pid: i32,
    blocker_pid: i32,
) -> TestResult {
    loop {
        let blocked: bool = sqlx::query_scalar(sql!("SELECT $2 = ANY(pg_blocking_pids($1))"))
            .bind(waiter_pid)
            .bind(blocker_pid)
            .fetch_one(pool)
            .await?;
        if blocked {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---------------------------------------------------------------------------
// A Kubernetes substrate, for the writers that call one.
// ---------------------------------------------------------------------------

/// The namespace the substrate's sandbox pods and their executions live in.
pub(crate) const KUBERNETES_NAMESPACE: &str = TEST_SANDBOX_NAMESPACE;

/// A port no host service listens on, for a substrate that must not dial.
pub(crate) const CLOSED_PORT: u16 = 1;

/// Every request the apiserver double answered, as `METHOD path`.
pub(crate) type ApiserverRequests = Arc<Mutex<Vec<String>>>;

/// A `KubernetesSubstrate` over `pool` whose apiserver is an in-process
/// double holding no pods and no nodes; see [`kubernetes_substrate_with_pods`].
///
/// Its callers seed no pod and no execution with a `pod_ip`, so the substrate
/// resolves no address to dial. Should one resolve, [`CLOSED_PORT`] keeps the
/// dial off any host service: it fails rather than sending an RPC, so no
/// bearer token is read.
pub(crate) fn kubernetes_substrate(pool: &PgPool) -> TestResult<KubernetesSubstrate> {
    kubernetes_substrate_with_pods(pool, Vec::new(), CLOSED_PORT)
}

/// A `KubernetesSubstrate` over `pool` whose caches start warm holding `pods`
/// (Pod objects in the [`KUBERNETES_NAMESPACE`]) and no nodes, and which
/// dials a pod's sandbox proxy on `sandbox_proxy_port`; a node's node-api is
/// dialed there too only when its node-api pod advertises no port. Its
/// budgets are the production defaults.
///
/// Its apiserver is a double of its own, answering a read of a held pod by
/// name with that pod. Anything else, including any write, is a 404.
pub(crate) fn kubernetes_substrate_with_pods(
    pool: &PgPool,
    pods: Vec<serde_json::Value>,
    sandbox_proxy_port: u16,
) -> TestResult<KubernetesSubstrate> {
    Ok(kubernetes_substrate_recording_requests(pool, pods, sandbox_proxy_port)?.0)
}

/// [`kubernetes_substrate_with_pods`], with the requests its apiserver double
/// answers.
pub(crate) fn kubernetes_substrate_recording_requests(
    pool: &PgPool,
    pods: Vec<serde_json::Value>,
    sandbox_proxy_port: u16,
) -> TestResult<(KubernetesSubstrate, ApiserverRequests)> {
    let seeded = pods
        .iter()
        .map(|pod| serde_json::from_value::<Pod>(pod.clone()))
        .collect::<Result<_, _>>()?;
    let held = Arc::new(pods);
    let requests = ApiserverRequests::default();
    let recorded = Arc::clone(&requests);
    let apiserver = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let held = Arc::clone(&held);
        recorded
            .lock()
            .expect("apiserver request log poisoned")
            .push(format!("{} {}", request.method(), request.uri().path()));
        async move { apiserver_double(&held, &request) }
    });
    let substrate = KubernetesSubstrate::with_seeded_caches(
        pool.clone(),
        kube::Client::new(apiserver, KUBERNETES_NAMESPACE),
        sandbox_proxy_port,
        seeded,
    );
    Ok((substrate, requests))
}

/// Re-run the calling test in a child process whose environment lets the
/// substrate's node-api client reach a double: plaintext internal RPC, and
/// node-api token paths naming files this parent writes and keeps until the
/// child exits, so the token reader never falls back to the host's token
/// files. That client reads both from the process environment, as in
/// production. Call it first, and return when it returns `false`: the child
/// has then run the test.
pub(crate) fn enter_node_api_client_process() -> TestResult<bool> {
    let tokens = tempfile::tempdir()?;
    let node_api_token = tokens.path().join("node-api.token");
    let node_api_internal_token = tokens.path().join("node-api-internal.token");
    std::fs::write(&node_api_token, "synthetic-internal-token")?;
    std::fs::write(&node_api_internal_token, "synthetic-internal-control-token")?;
    Ok(pplx_space_test_env::enter_test_process(&[
        (INSECURE_DEV_ENV, Some(OsStr::new("true"))),
        (
            SPACE_NODE_API_TOKEN_PATH_ENV,
            Some(node_api_token.as_os_str()),
        ),
        (
            SPACE_NODE_API_INTERNAL_TOKEN_PATH_ENV,
            Some(node_api_internal_token.as_os_str()),
        ),
    ]))
}

fn apiserver_double(
    pods: &[serde_json::Value],
    request: &axum::extract::Request,
) -> axum::response::Response {
    use axum::http::{Method, StatusCode};

    let held = request
        .uri()
        .path()
        .strip_prefix(&format!("/api/v1/namespaces/{KUBERNETES_NAMESPACE}/pods/"))
        .filter(|name| !name.contains('/'))
        .and_then(|name| {
            pods.iter()
                .find(|pod| pod["metadata"]["name"].as_str() == Some(name))
        });
    match (request.method(), held) {
        (&Method::GET, Some(pod)) => axum::Json(pod.clone()).into_response(),
        _ => (
            StatusCode::NOT_FOUND,
            axum::Json(serde_json::json!({
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "reason": "NotFound",
                "code": 404,
            })),
        )
            .into_response(),
    }
}

/// Pods [`kubernetes_substrate_creating_pods`]'s apiserver has been asked to
/// create, as the request bodies it received, in arrival order.
pub(crate) type CreatedPods = Arc<std::sync::Mutex<Vec<serde_json::Value>>>;

/// A `KubernetesSubstrate` like [`kubernetes_substrate_with_pods`] with no pods
/// held, whose apiserver also accepts pod creates: each create is recorded,
/// and the pod is then served by name as `Running` on [`WORKER_NODE_NAME`]
/// with `pod_ip` and no conditions. That node
/// is served too, with `pod_ip` as its InternalIP. A create under a name
/// already served is refused `AlreadyExists`, and only accepted creates are
/// recorded. A pod whose every required node-affinity term carries
/// `metadata.name NotIn` that node is left `Pending` and `Unschedulable`
/// instead, as kube-scheduler leaves a pod no node fits. A delete removes a
/// served pod at once (no `Terminating` phase), refused when its UID
/// precondition names another pod; its resourceVersion precondition isn't
/// checked. Nothing created or deleted here reaches the substrate's pod
/// caches, which start warm and empty and have no reflector, so a cache-only
/// lookup always finds no pod.
pub(crate) fn kubernetes_substrate_creating_pods(
    pool: &PgPool,
    sandbox_proxy_port: u16,
    pod_ip: std::net::Ipv4Addr,
) -> TestResult<(KubernetesSubstrate, CreatedPods)> {
    let created: CreatedPods = Arc::default();
    let served = Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
    let apiserver = {
        let created = Arc::clone(&created);
        axum::Router::new().fallback(move |request: axum::extract::Request| {
            let created = Arc::clone(&created);
            let served = Arc::clone(&served);
            async move {
                use axum::http::{Method, StatusCode};
                let path = request.uri().path().to_owned();
                let pods_path = format!("/api/v1/namespaces/{KUBERNETES_NAMESPACE}/pods");
                if request.method() == Method::POST && path == pods_path {
                    let Ok(body) = axum::body::to_bytes(request.into_body(), usize::MAX).await
                    else {
                        return StatusCode::BAD_REQUEST.into_response();
                    };
                    let Ok(mut pod) = serde_json::from_slice::<serde_json::Value>(&body) else {
                        return StatusCode::BAD_REQUEST.into_response();
                    };
                    let name = pod["metadata"]["name"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    // A real apiserver refuses a second pod under a live
                    // pod's name; the substrate's conflict recovery then reads
                    // the existing one.
                    if served
                        .lock()
                        .expect("served pods")
                        .iter()
                        .any(|held| held["metadata"]["name"] == name.as_str())
                    {
                        return (
                            StatusCode::CONFLICT,
                            axum::Json(serde_json::json!({
                                "kind": "Status",
                                "apiVersion": "v1",
                                "status": "Failure",
                                "reason": "AlreadyExists",
                                "message": format!("pods \"{name}\" already exists"),
                                "code": 409,
                            })),
                        )
                            .into_response();
                    }
                    created.lock().expect("created pods").push(pod.clone());
                    pod["metadata"]["uid"] = serde_json::json!(format!("{name}-uid"));
                    pod["metadata"]["resourceVersion"] = serde_json::json!("1");
                    if excludes_the_worker(&pod) {
                        pod["status"] = serde_json::json!({
                            "phase": "Pending",
                            "conditions": [{
                                "type": "PodScheduled",
                                "status": "False",
                                "reason": "Unschedulable",
                                "message": "0/1 nodes are available: 1 node(s) didn't match \
                                            Pod's node affinity/selector.",
                            }],
                        });
                    } else {
                        pod["spec"]["nodeName"] = serde_json::json!(WORKER_NODE_NAME);
                        pod["status"] = serde_json::json!({
                            "phase": "Running",
                            "podIP": pod_ip.to_string(),
                            "podIPs": [{ "ip": pod_ip.to_string() }],
                        });
                    }
                    served.lock().expect("served pods").push(pod.clone());
                    return (StatusCode::CREATED, axum::Json(pod)).into_response();
                }
                if request.method() == Method::GET
                    && path == format!("/api/v1/nodes/{WORKER_NODE_NAME}")
                {
                    return axum::Json(serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Node",
                        "metadata": { "name": WORKER_NODE_NAME, "uid": "node-a-uid" },
                        "status": {
                            "addresses": [{ "type": "InternalIP", "address": pod_ip.to_string() }],
                        },
                    }))
                    .into_response();
                }
                // A delete removes the pod, so a test sees a delete-and-recreate
                // for what it is; a UID precondition that names another pod is
                // refused, as the apiserver refuses it.
                if request.method() == Method::DELETE
                    && let Some(name) = path.strip_prefix(&format!("{pods_path}/"))
                {
                    let name = name.to_owned();
                    let Ok(body) = axum::body::to_bytes(request.into_body(), usize::MAX).await
                    else {
                        return StatusCode::BAD_REQUEST.into_response();
                    };
                    let precondition_uid = serde_json::from_slice::<serde_json::Value>(&body)
                        .ok()
                        .and_then(|options| {
                            options["preconditions"]["uid"].as_str().map(str::to_owned)
                        });
                    let mut held = served.lock().expect("served pods");
                    let Some(index) = held
                        .iter()
                        .position(|pod| pod["metadata"]["name"] == name.as_str())
                    else {
                        return StatusCode::NOT_FOUND.into_response();
                    };
                    if precondition_uid
                        .is_some_and(|uid| held[index]["metadata"]["uid"] != uid.as_str())
                    {
                        return StatusCode::CONFLICT.into_response();
                    }
                    let deleted = held.remove(index);
                    return (StatusCode::OK, axum::Json(deleted)).into_response();
                }
                let held = served.lock().expect("served pods").clone();
                apiserver_double(&held, &request)
            }
        })
    };
    Ok((
        KubernetesSubstrate::with_seeded_caches(
            pool.clone(),
            kube::Client::new(apiserver, KUBERNETES_NAMESPACE),
            sandbox_proxy_port,
            Vec::new(),
        ),
        created,
    ))
}

/// The Kubernetes node [`kubernetes_substrate_creating_pods`] schedules every
/// created pod onto.
pub(crate) const WORKER_NODE_NAME: &str = "node-a";

/// Whether every required node-affinity term of `pod` excludes
/// [`WORKER_NODE_NAME`] by a `metadata.name NotIn`, so no node fits it. Terms
/// OR, so one term that doesn't exclude the worker lets the pod land there.
fn excludes_the_worker(pod: &serde_json::Value) -> bool {
    let terms = pod["spec"]["affinity"]["nodeAffinity"]
        ["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    !terms.is_empty()
        && terms.iter().all(|term| {
            term["matchFields"].as_array().is_some_and(|fields| {
                fields.iter().any(|field| {
                    field["key"] == "metadata.name"
                        && field["operator"] == "NotIn"
                        && field["values"]
                            .as_array()
                            .is_some_and(|values| values.iter().any(|v| v == WORKER_NODE_NAME))
                })
            })
        })
}
