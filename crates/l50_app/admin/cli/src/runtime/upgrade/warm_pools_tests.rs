use std::time::Duration;
#[cfg(unix)]
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};

#[cfg(unix)]
use axum::{
    Json, Router,
    extract::{Path as AxumPath, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use clap::Parser;
use pplx_space_execution_spec::EnvironmentReference;
use serde_json::{Value, json};
#[cfg(unix)]
use tempfile::TempDir;
#[cfg(unix)]
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

#[cfg(unix)]
use super::state::UpgradeStateStore;
use super::{state::ClusterIdentity, support::PreCampaignBaseline};
#[cfg(unix)]
use crate::{
    admin_client::AdminClient,
    cli::{Commands, RuntimeCommands},
};
use crate::{
    admin_client::CliError,
    cli::Cli,
    runtime::tests::{E0, E1},
};

pub(super) const CLUSTER_ID: &str = "11111111-1111-1111-1111-111111111111";
pub(super) const R_SRC: &str = "22222222-2222-2222-2222-222222222222";
pub(super) const R_TWIN: &str = "33333333-3333-3333-3333-333333333333";
pub(super) const R_TAG: &str = "34343434-3434-3434-3434-343434343434";
pub(super) const R_POST: &str = "44444444-4444-4444-4444-444444444444";
pub(super) const R_CUR: &str = "55555555-5555-5555-5555-555555555555";
pub(super) const P_SRC: &str = "66666666-6666-6666-6666-666666666666";
pub(super) const P_TWIN: &str = "77777777-7777-7777-7777-777777777777";
pub(super) const P_POST: &str = "88888888-8888-8888-8888-888888888888";
pub(super) const P_AUTO: &str = "99999999-9999-9999-9999-999999999999";
pub(super) const P_CUR: &str = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
pub(super) const H_CODE: &str =
    "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
pub(super) const H_POST: &str =
    "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
pub(super) const H_NEW: &str =
    "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

#[cfg(unix)]
fn upgrade_cmd_with_state(cmdline: &str, state_file: Option<&Path>) -> RuntimeCommands {
    let mut argv = vec![
        "space-admin-cli".to_string(),
        "runtime".into(),
        "upgrade".into(),
    ];
    argv.extend(cmdline.split_whitespace().map(ToOwned::to_owned));
    if let Some(p) = state_file {
        argv.push("--state-file".into());
        argv.push(p.to_string_lossy().into_owned());
    }
    match Cli::try_parse_from(argv).expect("cli parse").command {
        Commands::Runtime { command } => command,
        _ => panic!("expected runtime command"),
    }
}

pub(super) fn parses(cmdline: &str) -> bool {
    let mut argv = vec!["space-admin-cli", "runtime", "upgrade"];
    argv.extend(cmdline.split_whitespace());
    Cli::try_parse_from(argv).is_ok()
}

pub(super) fn uuid(s: &str) -> Uuid {
    Uuid::parse_str(s).unwrap()
}

pub(super) fn release_json(id: &str, hash: &str, tags: &[&str]) -> Value {
    json!({ "id": id, "template_name": "code", "content_hash": hash, "tags": tags })
}

#[cfg(unix)]
fn pop_bucket(n: u64) -> Value {
    json!({
        "sandboxes": 0, "sandboxes_by_lifecycle": {},
        "template_releases": n, "template_releases_in_use": n,
    })
}

#[cfg(unix)]
fn pop_env(env: &str, state: &str, is_default: bool, n: u64) -> Value {
    json!({
        "environment_ref": env, "state": state, "is_default": is_default,
        "sandboxes": 0, "sandboxes_by_lifecycle": {}, "sandboxes_not_runnable": 0,
        "template_releases": n, "template_releases_in_use": n,
    })
}

pub(super) fn pool_json(
    id: &str,
    rel_id: &str,
    hash: &str,
    on: bool,
    own: &str,
    s: (u32, u32, u32),
) -> Value {
    json!({
        "id": id, "template_release_id": rel_id, "template_name": "code", "content_hash": hash,
        "vcpu": 2, "memory_mib": 2048, "disk_mib": 10240, "target_ready_slots": s.0,
        "refill_per_tick": 2, "max_warming_slots": 4, "namespace": "default", "enabled": on,
        "encryptable": false, "managed_by": own, "warming_slots": s.1, "ready_slots": s.2,
        "claimed_slots": 0,
        "created_at": "2026-12-07T00:00:00Z", "updated_at": "2026-12-07T00:00:00Z",
    })
}

pub(super) fn manual_pool(
    id: &str,
    rel_id: &str,
    hash: &str,
    enabled: bool,
    s: (u32, u32, u32),
) -> Value {
    pool_json(id, rel_id, hash, enabled, "manual", s)
}

pub(super) fn auto_pool(id: &str, rel_id: &str, enabled: bool) -> Value {
    pool_json(id, rel_id, H_CODE, enabled, "autoscaler", (2, 0, 2))
}

#[cfg(unix)]
#[derive(Default)]
struct WarmPoolMock {
    policy: Value,
    population: Value,
    releases: Vec<Value>,
    pools: Vec<Value>,
    pool_polls: Vec<Vec<Value>>,
    retired_calls: Vec<String>,
    delete_calls: Vec<String>,
    put_pools: Vec<Value>,
    retire_status: Option<StatusCode>,
    retire_commit_then_error: bool,
    retire_pause: Option<(Arc<Notify>, Arc<Notify>)>,
}

#[cfg(unix)]
impl WarmPoolMock {
    fn new() -> Self {
        Self {
            policy: json!({
                "generation": 3, "default_environment_ref": E1, "legacy_unbound_allowed": false,
                "environments": [
                    { "environment_ref": E0, "state": "deprecated", "is_default": false },
                    { "environment_ref": E1, "state": "allowed", "is_default": true },
                ],
            }),
            population: json!({
                "generation": 3,
                "environments": [pop_env(E0, "deprecated", false, 1), pop_env(E1, "allowed", true, 1)],
                "unbound": pop_bucket(0), "unrecorded": pop_bucket(0), "invalid": pop_bucket(0),
            }),
            releases: vec![
                release_json(R_SRC, H_CODE, &["latest"]),
                release_json(R_TWIN, H_CODE, &[]),
                release_json(R_POST, H_POST, &[]),
            ],
            pools: vec![
                manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
                manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)),
                manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2)),
            ],
            ..Self::default()
        }
    }
}

#[cfg(unix)]
type SharedMock = Arc<Mutex<WarmPoolMock>>;

#[cfg(unix)]
async fn retire_pool_handler(
    State(s): State<SharedMock>,
    AxumPath(id_action): AxumPath<String>,
) -> impl IntoResponse {
    let Some(id) = id_action.strip_suffix(":retire") else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "missing" }))).into_response();
    };
    let pause = s.lock().await.retire_pause.take();
    if let Some((entered, release)) = pause {
        entered.notify_one();
        release.notified().await;
    }
    let mut g = s.lock().await;
    if let Some(code) = g.retire_status {
        if g.retire_commit_then_error {
            g.retired_calls.push(id.to_string());
            if let Some(p) = g.pools.iter_mut().find(|p| p["id"] == id) {
                p["enabled"] = json!(false);
                p["target_ready_slots"] = json!(0);
                p["ready_slots"] = json!(0);
            }
        }
        return (code, Json(json!({ "error": "not allowed" }))).into_response();
    }
    g.retired_calls.push(id.to_string());
    if let Some(p) = g.pools.iter_mut().find(|p| p["id"] == id) {
        p["enabled"] = json!(false);
        p["target_ready_slots"] = json!(0);
        return (StatusCode::OK, Json(p.clone())).into_response();
    }
    (StatusCode::NOT_FOUND, Json(json!({ "error": "missing" }))).into_response()
}

#[cfg(unix)]
fn mock_app(state: SharedMock) -> Router {
    let cluster = json!({ "id": CLUSTER_ID, "name": "prod-1" });
    Router::new()
        .route("/admin/api/v1/cluster", get(move || async move { Json(cluster.clone()) }))
        .route(
            "/admin/api/v1/runtime-environments",
            get(|State(s): State<SharedMock>| async move { Json(s.lock().await.policy.clone()) }),
        )
        .route(
            "/admin/api/v1/runtime-environments/population",
            get(|State(s): State<SharedMock>| async move {
                Json(s.lock().await.population.clone())
            }),
        )
        .route(
            "/admin/api/v1/template-releases",
            get(|State(s): State<SharedMock>| async move { Json(s.lock().await.releases.clone()) }),
        )
        .route(
            "/admin/api/v1/warm-pool-policies",
            get(|| async { Json(json!([])) }).put(|| async { StatusCode::OK }),
        )
        .route(
            "/admin/api/v1/warm-pools",
            get(|State(s): State<SharedMock>| async move {
                let mut g = s.lock().await;
                let out = if g.pool_polls.is_empty() {
                    g.pools.clone()
                } else {
                    g.pool_polls.remove(0)
                };
                Json(out)
            })
            .put(
                |State(s): State<SharedMock>, Json(body): Json<Value>| async move {
                    s.lock().await.put_pools.push(body);
                    StatusCode::OK
                },
            ),
        )
        .route(
            "/admin/api/v1/warm-pools/{id_action}",
            post(retire_pool_handler).delete(
                |State(s): State<SharedMock>, AxumPath(spec): AxumPath<String>| async move {
                    s.lock().await.delete_calls.push(spec);
                    StatusCode::INTERNAL_SERVER_ERROR
                },
            ),
        )
        .with_state(state)
}

#[cfg(unix)]
struct TestCtx {
    base_url: String,
    client: AdminClient,
    state_path: PathBuf,
}

#[cfg(unix)]
impl TestCtx {
    async fn run(&self, args: &str) -> Result<String, CliError> {
        let cmd = upgrade_cmd_with_state(&format!("{args} --to {E1}"), Some(&self.state_path));
        self.client.runtime_command(cmd).await
    }

    async fn json(&self, args: &str) -> Value {
        let out = self.run(&format!("{args} --json")).await.expect("ok");
        serde_json::from_str(&out).expect("json")
    }

    async fn err(&self, args: &str) -> CliError {
        self.run(args).await.expect_err("expected error")
    }

    async fn upgrade_err(&self, args: &str, needle: &str) -> (String, String) {
        match self.err(args).await {
            CliError::Upgrade { output, summary } => {
                assert!(
                    summary.contains(needle) || output.contains(needle),
                    "summary={summary}\noutput={output}"
                );
                (summary, output)
            }
            other => panic!("expected CliError::Upgrade containing `{needle}`, got {other:?}"),
        }
    }

    fn store(&self) -> UpgradeStateStore {
        let id = ClusterIdentity {
            id: uuid(CLUSTER_ID),
            name: "prod-1".into(),
        };
        UpgradeStateStore::new(Some(&self.state_path), id, false).unwrap()
    }

    async fn guards(&self, args: &str) {
        let cmd = upgrade_cmd_with_state(&format!("guards {args}"), Some(&self.state_path));
        self.client.runtime_command(cmd).await.unwrap();
    }

    fn read_state(&self) -> Value {
        serde_json::from_str(&std::fs::read_to_string(&self.state_path).expect("state file"))
            .expect("state json")
    }

    fn saved0(&self) -> Value {
        self.read_state()["saved_warm_pools"][0].clone()
    }

    fn spawn(&self, cmd: &str) -> tokio::task::JoinHandle<Result<String, CliError>> {
        let client = AdminClient::new(&self.base_url, "test-token").unwrap();
        let (path, full) = (self.state_path.clone(), format!("{cmd} --to {E1}"));
        tokio::spawn(async move {
            client
                .runtime_command(upgrade_cmd_with_state(&full, Some(&path)))
                .await
        })
    }
}

#[cfg(unix)]
async fn wait_entered(
    entered: &Notify,
    task: &mut tokio::task::JoinHandle<Result<String, CliError>>,
) {
    tokio::select! {
        () = entered.notified() => {}
        done = &mut *task => panic!("retire exited before reaching handler: {done:?}"),
        () = tokio::time::sleep(Duration::from_secs(5)) => {
            task.abort();
            let _ = task.await;
            panic!("timed out waiting for retire handler");
        }
    }
}

#[cfg(unix)]
async fn run_holding_state_lock(
    ctx: &TestCtx,
    cmd: &str,
    entered: &Arc<Notify>,
    release: &Arc<Notify>,
) -> Value {
    let mut task = ctx.spawn(&format!("{cmd} --json"));
    wait_entered(entered, &mut task).await;
    assert!(ctx.store().lock_for_capture().is_err());
    release.notify_one();
    serde_json::from_str(&task.await.unwrap().expect("retire succeeded")).expect("json")
}

#[cfg(unix)]
async fn put_for(mock: &SharedMock, rel: &str) -> Value {
    mock.lock()
        .await
        .put_pools
        .iter()
        .find(|p| p["template_release_id"] == rel)
        .cloned()
        .unwrap()
}

#[cfg(unix)]
async fn spawn_seeded_mock() -> (SharedMock, TempDir, TestCtx, tokio::task::JoinHandle<()>) {
    let mock = Arc::new(Mutex::new(WarmPoolMock::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock_srv = Arc::clone(&mock);
    let server = tokio::spawn(async move {
        axum::serve(listener, mock_app(mock_srv)).await.unwrap();
    });
    let dir = TempDir::new().unwrap();
    let state_path = dir.path().join("upgrade-state.json");
    let base_url = format!("http://{addr}");
    let client = AdminClient::new(&base_url, "test-token").unwrap();
    let ctx = TestCtx {
        base_url,
        client,
        state_path,
    };
    let (e0, e1): (EnvironmentReference, EnvironmentReference) =
        (E0.parse().unwrap(), E1.parse().unwrap());
    ctx.store()
        .update_for_target(e1, None, |st| {
            st.campaign.source_environments = vec![e0];
            st.campaign.baseline = Some(PreCampaignBaseline {
                exclusively_on_sources: true,
                non_target_releases: Some(1),
                release_ids: vec![uuid(R_SRC)],
                pool_ids: vec![uuid(P_SRC)],
                build_keys: vec![format!("code@{}", H_CODE.trim_start_matches("sha256:"))],
            });
            st.campaign.twin_release_ids = vec![uuid(R_TWIN)];
            st.created_warm_pool_ids = vec![uuid(P_TWIN)];
            true
        })
        .unwrap();
    (mock, dir, ctx, server)
}

#[cfg(unix)]
#[tokio::test]
async fn retire_warm_pools_http_lifecycle_and_safety_gates() {
    let (mock, _dir, ctx, _server) = spawn_seeded_mock().await;

    // Unready and zero-capacity twins are refused; `--allow-twinless-disable --dry-run` succeeds.
    let src_manual = manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4));
    let unready_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 2, 2));
    let ready_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4));
    let post_manual = manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2));
    let zero_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (0, 0, 0));

    for bad_twin in [zero_twin, unready_twin] {
        mock.lock().await.pools = vec![src_manual.clone(), bad_twin, post_manual.clone()];
        ctx.upgrade_err("retire-warm-pools --json", "1 gate failure")
            .await;
        let td = ctx
            .json("retire-warm-pools --allow-twinless-disable --dry-run")
            .await;
        assert_eq!(td["retired_pool_ids"], json!([P_SRC]));
        assert_eq!(td["preserved_twin_pool_ids"], json!([]));
    }

    // HTTP 405 from `:retire` surfaces as `CliError::Unsupported` and clears pending retirement.
    {
        let mut g = mock.lock().await;
        g.pools = vec![src_manual.clone(), ready_twin.clone(), post_manual.clone()];
        g.retire_status = Some(StatusCode::METHOD_NOT_ALLOWED);
    }
    let unsup = ctx.err("retire-warm-pools").await;
    assert!(matches!(unsup, CliError::Unsupported(_)));
    assert!(mock.lock().await.delete_calls.is_empty());
    assert!(ctx.read_state().get("saved_warm_pools").is_none());

    // Concurrent ABA toggle (`updated_at` bump with `enabled` still true) keeps untagged post-cutover unverified.
    let base_pools = vec![src_manual.clone(), ready_twin.clone(), post_manual.clone()];
    {
        let mut g = mock.lock().await;
        g.retire_status = None;
        let mut toggled = post_manual.clone();
        toggled["updated_at"] = json!("2026-12-07T00:00:01Z");
        g.pool_polls = vec![
            base_pools.clone(),
            vec![src_manual.clone(), ready_twin.clone(), toggled],
        ];
    }
    ctx.upgrade_err("retire-warm-pools --json", "2 gate failure")
        .await;

    // Second pool read checks replacement readiness even when config fields match.
    let claimed = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 1, 3));
    mock.lock().await.pool_polls = vec![
        base_pools.clone(),
        vec![src_manual.clone(), claimed, post_manual.clone()],
    ];
    ctx.upgrade_err("retire-warm-pools --json", "ready=3/4")
        .await;
    assert!(mock.lock().await.retired_calls.is_empty());

    // `--dry-run` previews retirement without mutating cluster or disk.
    let src_resized = manual_pool(P_SRC, R_SRC, H_CODE, true, (6, 0, 6));
    mock.lock().await.pools = vec![src_resized.clone(), ready_twin.clone(), post_manual.clone()];
    let dry_ret = ctx.json("retire-warm-pools --dry-run").await;
    assert_eq!(dry_ret["retired_pool_ids"], json!([P_SRC]));
    assert_eq!(dry_ret["preserved_twin_pool_ids"], json!([P_TWIN]));
    assert!(mock.lock().await.retired_calls.is_empty());

    // Live `:retire` holds the `0600` state lock, polls through autoscaler lag to drained, and marks retired.
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let draining = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 1, 0));
    let drained = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0));
    let stale_a = auto_pool(P_AUTO, R_SRC, true);
    let moved_a = auto_pool(P_AUTO, R_TWIN, true);
    let poll = |m: &Value, a: &Value| {
        vec![
            m.clone(),
            ready_twin.clone(),
            post_manual.clone(),
            a.clone(),
        ]
    };
    {
        let mut g = mock.lock().await;
        g.retire_pause = Some((Arc::clone(&entered), Arc::clone(&release)));
        g.pool_polls = vec![
            poll(&src_resized, &stale_a),
            poll(&src_resized, &stale_a),
            poll(&draining, &moved_a),
            poll(&drained, &stale_a),
            poll(&drained, &moved_a),
            poll(&drained, &moved_a),
        ];
    }
    let ret_cmd = "retire-warm-pools --poll-interval 0.05s";
    let retired = run_holding_state_lock(&ctx, ret_cmd, &entered, &release).await;
    assert!(mock.lock().await.pool_polls.is_empty());
    assert_eq!(retired["completed"], true);
    assert_eq!(retired["drain_verified"], true);
    assert_eq!(mock.lock().await.retired_calls, vec![P_SRC]);
    let meta = std::fs::metadata(&ctx.state_path).unwrap();
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    let s1 = &ctx.read_state()["saved_warm_pools"][0];
    assert_eq!(s1["target_ready_slots"], 6);
    assert_eq!(s1["retired"], true);

    // Re-run with re-enabled source pool fails closed.
    mock.lock().await.pools = base_pools;
    ctx.upgrade_err("retire-warm-pools --json", "retain the rollback state file")
        .await;

    // Retry after source retirement checks preserved twins with and without `--allow-twinless-disable`.
    let disabled_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, false, (0, 0, 0));
    mock.lock().await.population["environments"][0]["template_releases_in_use"] = json!(0);
    mock.lock().await.pools = vec![drained, disabled_twin, post_manual];
    for flag in ["", " --allow-twinless-disable"] {
        let t_cmd = format!("retire-warm-pools{flag} --poll-interval 0.02s --timeout 0.5s");
        let (_, out) = ctx.upgrade_err(&t_cmd, "warm-pool drain gate").await;
        assert!(out.contains("lost readiness"), "{out}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn failed_retire_resize_guards_snapshot_restores_live_sizing() {
    let (mock, _dir, ctx, _server) = spawn_seeded_mock().await;

    // Definitive 405 and 404 refusals fail closed and clear pending_retirement (never mark retired).
    mock.lock().await.retire_status = Some(StatusCode::METHOD_NOT_ALLOWED);
    let e405 = ctx.err("retire-warm-pools").await;
    assert!(matches!(e405, CliError::Unsupported(_)));
    assert!(ctx.read_state().get("saved_warm_pools").is_none());
    mock.lock().await.retire_status = Some(StatusCode::NOT_FOUND);
    let e404 = ctx.err("retire-warm-pools").await;
    assert!(matches!(e404, CliError::Api { status: 404, .. }));
    assert!(ctx.read_state().get("saved_warm_pools").is_none());

    // Ambiguous failure leaves a pending entry at pre-resize sizing (4 slots); resizing (4 -> 7)
    // before a refused HTTP 405 retry must restore that earlier 4-slot pending record, and a
    // subsequent `guards snapshot` + `guards restore-pools` must restore 7 slots.
    mock.lock().await.retire_status = Some(StatusCode::INTERNAL_SERVER_ERROR);
    let _ = ctx.err("retire-warm-pools").await;
    mock.lock().await.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, true, (7, 0, 7));
    mock.lock().await.retire_status = Some(StatusCode::METHOD_NOT_ALLOWED);
    let e405_2 = ctx.err("retire-warm-pools").await;
    assert!(matches!(e405_2, CliError::Unsupported(_)));
    let pending = ctx.saved0();
    assert!(pending["target_ready_slots"] == 4 && pending["pending_retirement"] == true);

    ctx.guards("snapshot").await;
    let snapped = ctx.saved0();
    assert!(snapped["enabled"] == true && snapped["target_ready_slots"] == 7);
    assert!(snapped.get("retired").is_none() && snapped.get("pending_retirement").is_none());
    assert_eq!(snapped["replacement_twin_pool_id"], P_TWIN);

    ctx.guards("restore-pools").await;
    let src_put = put_for(&mock, R_SRC).await;
    assert!(src_put["enabled"] == true && src_put["target_ready_slots"] == 7);

    // Definitive 409 refusal for a post-snapshot pool removes the journal row written by this run
    // so a later resize (4 -> 7) is preserved by `guards restore-pools` without a fresh snapshot.
    ctx.guards("snapshot").await;
    let prev_pools = {
        let mut g = mock.lock().await;
        let prev = g.pools.clone();
        let mut extra = manual_pool(P_CUR, R_SRC, H_CODE, true, (4, 0, 4));
        extra["memory_mib"] = json!(4096);
        let mut extra_twin = manual_pool(P_POST, R_TWIN, H_CODE, true, (4, 0, 4));
        extra_twin["memory_mib"] = json!(4096);
        g.pools = vec![extra, extra_twin];
        g.retire_status = Some(StatusCode::CONFLICT);
        prev
    };
    let e409 = ctx.err("retire-warm-pools").await;
    assert!(matches!(e409, CliError::Api { status: 409, .. }));
    let saved = ctx.read_state()["saved_warm_pools"].clone();
    assert!(saved.as_array().unwrap().iter().all(|r| r["id"] != P_CUR));
    {
        let mut g = mock.lock().await;
        g.pools[0]["target_ready_slots"] = json!(7);
        g.put_pools.clear();
    }
    ctx.guards("restore-pools").await;
    let puts = mock.lock().await.put_pools.clone();
    assert!(puts.iter().all(|p| p["memory_mib"] != 4096));
    mock.lock().await.pools = prev_pools;

    // Manual disabled PUT with nonzero target (7 slots) after an ambiguous failure is also not
    // proof of `:retire` (which zeros target), even if retirement is retried before snapshot + restore.
    let (mock2, _dir2, ctx2, _server2) = spawn_seeded_mock().await;
    mock2.lock().await.retire_status = Some(StatusCode::INTERNAL_SERVER_ERROR);
    let _ = ctx2.err("retire-warm-pools").await;
    mock2.lock().await.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, false, (7, 0, 0));
    mock2.lock().await.population["environments"][0]["template_releases_in_use"] = json!(0);
    mock2.lock().await.retire_status = None;
    let _ = ctx2.json("retire-warm-pools --skip-drain-gate").await;
    ctx2.guards("snapshot").await;
    let s2 = ctx2.saved0();
    assert!(s2["enabled"] == false && s2["target_ready_slots"] == 7);
    assert!(s2.get("retired").is_none() && s2.get("pending_retirement").is_none());
    assert_eq!(s2["replacement_twin_pool_id"], P_TWIN);
    ctx2.guards("restore-pools").await;
    let p2 = put_for(&mock2, R_SRC).await;
    assert!(p2["enabled"] == false && p2["target_ready_slots"] == 7);

    // Disabled guard snapshot + later enable + committed `:retire` with lost response + disabled
    // twin on retry must still reconcile `retired = true` and fail the drain gate on the twin.
    let (mock3, _dir3, ctx3, _server3) = spawn_seeded_mock().await;
    mock3.lock().await.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0));
    ctx3.guards("snapshot").await;
    assert_eq!(ctx3.read_state()["saved_warm_pools"][0]["enabled"], false);
    mock3.lock().await.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4));
    {
        let mut g = mock3.lock().await;
        g.retire_status = Some(StatusCode::INTERNAL_SERVER_ERROR);
        g.retire_commit_then_error = true;
    }
    let _ = ctx3.err("retire-warm-pools").await;
    {
        let mut g = mock3.lock().await;
        assert_eq!(g.retired_calls, vec![P_SRC]);
        assert_eq!(g.pools[0]["enabled"], false);
        g.retire_status = None;
        g.retire_commit_then_error = false;
        g.population["environments"][0]["template_releases_in_use"] = json!(0);
        g.pools[1] = manual_pool(P_TWIN, R_TWIN, H_CODE, false, (0, 0, 0));
    }
    // Unadopted `retirement_attempted` row (disabled with nonzero target) still checks its twin.
    mock3.lock().await.pools[0]["target_ready_slots"] = json!(4);
    let (_, out3_unadopted) = ctx3
        .upgrade_err(
            "retire-warm-pools --poll-interval 0.02s --timeout 0.2s",
            "warm-pool drain gate",
        )
        .await;
    assert!(
        out3_unadopted.contains("lost readiness"),
        "{out3_unadopted}"
    );
    assert!(ctx3.saved0().get("retired").is_none());
    mock3.lock().await.pools[0]["target_ready_slots"] = json!(0);
    let (_, out3) = ctx3
        .upgrade_err(
            "retire-warm-pools --poll-interval 0.02s --timeout 0.5s",
            "warm-pool drain gate",
        )
        .await;
    assert!(out3.contains("lost readiness"), "{out3}");
    assert_eq!(ctx3.saved0()["retired"], true);
    ctx3.guards("restore-pools").await;
    let restored3 = ctx3.saved0();
    assert_eq!(restored3["enabled"], false);
    assert!(restored3.get("retired").is_none() && restored3.get("pending_retirement").is_none());
    assert_eq!(put_for(&mock3, R_SRC).await["enabled"], false);
    {
        let mut g = mock3.lock().await;
        g.population["environments"][0]["template_releases_in_use"] = json!(1);
        g.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4));
        g.pools[1] = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4));
    }
    let replanned3 = ctx3.json("retire-warm-pools --dry-run").await;
    assert_eq!(replanned3["retired_pool_ids"], json!([P_SRC]));

    // Live `--skip-drain-gate` omits stale pre-retirement `open_retired_slots` from report output,
    // does not add an unowned preserved twin into `created_warm_pool_ids`, and `guards restore-pools`
    // clears `retired` so a subsequent retry can re-plan retirement.
    ctx.store()
        .update_for_target(E1.parse().unwrap(), None, |st| {
            st.created_warm_pool_ids.clear();
            true
        })
        .unwrap();
    mock.lock().await.retire_status = None;
    let skipped = ctx.json("retire-warm-pools --skip-drain-gate").await;
    assert!(skipped.get("open_retired_slots").is_none() && skipped["drain_verified"] == false);
    assert_eq!(skipped["preserved_twin_pool_ids"], json!([P_TWIN]));
    assert_eq!(ctx.saved0()["retired"], true);
    assert!(ctx.read_state().get("created_warm_pool_ids").is_none());
    ctx.guards("restore-pools").await;
    assert!(ctx.saved0().get("retired").is_none());
    mock.lock().await.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, true, (7, 0, 7));
    let replanned = ctx.json("retire-warm-pools --dry-run").await;
    assert_eq!(replanned["retired_pool_ids"], json!([P_SRC]));
}

#[cfg(unix)]
#[tokio::test]
async fn retire_warm_pools_accepts_post_snapshot_disk_override_and_preserves_rollback() {
    let (mock, _dir, ctx, _server) = spawn_seeded_mock().await;
    ctx.guards("snapshot").await;
    assert_eq!(ctx.read_state()["saved_warm_pools"][0]["disk_mib"], 10240);

    // Operator updates both source and twin disk overrides after the guard snapshot.
    {
        let mut g = mock.lock().await;
        g.pools.truncate(2);
        (g.pools[0]["disk_mib"], g.pools[1]["disk_mib"]) = (json!(20480), json!(20480));
        let live = g.pools.clone();
        let mut drained = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0));
        drained["disk_mib"] = json!(20480);
        let final_poll = vec![drained, g.pools[1].clone()];
        g.pool_polls = vec![live.clone(), live, final_poll.clone(), final_poll];
    }
    let first = ctx.json("retire-warm-pools --poll-interval 0.02s").await;
    assert!(first["completed"] == true && first["drain_verified"] == true);
    let saved = ctx.saved0();
    assert!(saved["disk_mib"] == 10240 && saved["retired_shape"]["disk_mib"] == 20480);

    // Retry after retirement also checks the persisted 20 GiB retirement shape.
    {
        let mut g = mock.lock().await;
        g.population["environments"][0]["template_releases_in_use"] = json!(0);
        g.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0));
        g.pools[0]["disk_mib"] = json!(20480);
    }
    let retry = ctx.json("retire-warm-pools --poll-interval 0.02s").await;
    assert!(retry["completed"] == true && retry["drain_verified"] == true);

    // Rollback still restores the original 10 GiB guard snapshot.
    ctx.guards("restore-pools").await;
    assert_eq!(put_for(&mock, R_SRC).await["disk_mib"], 10240);
}

#[cfg(unix)]
#[tokio::test]
async fn retire_warm_pools_journals_per_pool_guards_plain_snapshot_and_rechecks_twin_after_policy()
{
    // 1. Plain guards snapshot row disabled independently by an operator (no CLI retirement
    //    attempt / pending_retirement) is NOT adopted as retired, so re-enabling it plans normally.
    let (mock, _dir, ctx, _server) = spawn_seeded_mock().await;
    ctx.guards("snapshot").await;
    {
        let mut g = mock.lock().await;
        g.pools.truncate(2);
        g.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0));
        g.population["environments"][0]["template_releases_in_use"] = json!(0);
    }
    let noop = ctx.json("retire-warm-pools --skip-drain-gate").await;
    assert_eq!(noop["completed"], true);
    assert!(ctx.saved0().get("retired").is_none());
    {
        let mut g = mock.lock().await;
        g.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4));
        g.population["environments"][0]["template_releases_in_use"] = json!(1);
    }
    let planned = ctx.json("retire-warm-pools --dry-run").await;
    assert_eq!(planned["retired_pool_ids"], json!([P_SRC]));

    // 2. If the preserved twin drops below target between drain convergence and the final
    //    post-policy readiness read, the command fails and leaves drain_verified = false.
    {
        let mut g = mock.lock().await;
        let live = g.pools.clone();
        let drained = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0));
        let claimed_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 3));
        g.pool_polls = vec![
            live.clone(),
            live,
            vec![drained.clone(), g.pools[1].clone()],
            vec![drained, claimed_twin],
        ];
    }
    let (_, post_policy_out) = ctx
        .upgrade_err(
            "retire-warm-pools --poll-interval 0.02s --json",
            "lost readiness",
        )
        .await;
    let post_policy_json: Value = serde_json::from_str(&post_policy_out).unwrap();
    assert_eq!(post_policy_json["drain_verified"], false);

    // 3. Per-pool journaling: when Pool A's POST succeeds but saving confirmation fails, Pool A
    //    retains pending_retirement = true while unreached Pool B is never journaled.
    let (mock2, dir2, ctx2, _server2) = spawn_seeded_mock().await;
    let p_src2 = "66666666-6666-6666-6666-666666666667";
    let mut src2 = manual_pool(p_src2, R_SRC, H_CODE, true, (4, 0, 4));
    src2["memory_mib"] = json!(4096);
    let mut twin2 = manual_pool(P_CUR, R_TWIN, H_CODE, true, (4, 0, 4));
    twin2["memory_mib"] = json!(4096);
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    {
        let mut g = mock2.lock().await;
        g.pools = vec![
            manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
            src2,
            manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)),
            twin2,
        ];
        g.retire_pause = Some((Arc::clone(&entered), Arc::clone(&release)));
    }
    let mut task = ctx2.spawn("retire-warm-pools --skip-drain-gate");
    wait_entered(&entered, &mut task).await;
    let backup = dir2.path().with_extension("bak");
    std::fs::rename(dir2.path(), &backup).unwrap();
    std::fs::File::create(dir2.path()).unwrap();
    release.notify_one();
    let res = task.await.unwrap();
    std::fs::remove_file(dir2.path()).unwrap();
    std::fs::rename(&backup, dir2.path()).unwrap();
    assert!(
        matches!(res, Err(CliError::Upgrade { ref summary, .. }) if summary.contains("failed to persist confirmation")),
        "{res:?}"
    );
    let saved = ctx2.read_state()["saved_warm_pools"].clone();
    assert_eq!(saved.as_array().unwrap().len(), 1);
    assert_eq!(saved[0]["id"], P_SRC);
    assert_eq!(saved[0]["pending_retirement"], true);

    // 4. Interrupted twinless retirement on an existing guards snapshot row sets
    //    retirement_attempted while preserving snapshot sizing, so retry reconciles it as retired.
    let (mock3, _dir3, ctx3, _server3) = spawn_seeded_mock().await;
    ctx3.guards("snapshot").await;
    {
        let mut g = mock3.lock().await;
        g.pools.truncate(1);
        g.retire_status = Some(StatusCode::INTERNAL_SERVER_ERROR);
    }
    let _ = ctx3.err("retire-warm-pools --allow-twinless-disable").await;
    assert_eq!(ctx3.saved0()["retirement_attempted"], true);
    {
        let mut g = mock3.lock().await;
        g.retire_status = None;
        g.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0));
        g.population["environments"][0]["template_releases_in_use"] = json!(0);
        g.population["unbound"]["template_releases_in_use"] = json!(1);
    }
    ctx3.upgrade_err(
        "retire-warm-pools --allow-twinless-disable",
        "unconfirmed retirement attempt",
    )
    .await;
    mock3.lock().await.population["unbound"]["template_releases_in_use"] = json!(0);
    let _ = ctx3
        .json("retire-warm-pools --allow-twinless-disable --skip-drain-gate")
        .await;
    let reconciled = ctx3.saved0();
    assert_eq!(reconciled["retired"], true);
    assert_eq!(reconciled["target_ready_slots"], 4);
    assert!(reconciled.get("retirement_attempted").is_none());
}
