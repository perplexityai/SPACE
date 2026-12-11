#[cfg(unix)]
use std::{
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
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
use super::{
    UpgradeState,
    state::ClusterIdentity,
    support::{
        CampaignRollbackState, PreCampaignBaseline, SavedWarmPoolConfig, WireTemplateRelease,
        mark_warm_pools_retired, pool_shape_key, record_saved_warm_pools, to_saved_config,
    },
    warm_pools::{
        DrainGateSpec, PoolOrigin, PreservedTwinMap, classify_pool_origins,
        count_open_retired_slots, evaluate_drain_gate,
    },
};
use crate::{
    admin_client::WarmPoolConfigResponse,
    cli::Cli,
    runtime::tests::{E0, E1},
};
#[cfg(unix)]
use crate::{
    admin_client::{AdminClient, CliError},
    cli::{Commands, RuntimeCommands},
};

const CLUSTER_ID: &str = "11111111-1111-1111-1111-111111111111";
const R_SRC: &str = "22222222-2222-2222-2222-222222222222";
const R_TWIN: &str = "33333333-3333-3333-3333-333333333333";
const R_TAG: &str = "34343434-3434-3434-3434-343434343434";
const R_POST: &str = "44444444-4444-4444-4444-444444444444";
const R_CUR: &str = "55555555-5555-5555-5555-555555555555";
const P_SRC: &str = "66666666-6666-6666-6666-666666666666";
const P_TWIN: &str = "77777777-7777-7777-7777-777777777777";
const P_POST: &str = "88888888-8888-8888-8888-888888888888";
const P_AUTO: &str = "99999999-9999-9999-9999-999999999999";
const P_CUR: &str = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
const H_CODE: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const H_POST: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const H_NEW: &str = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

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

fn parses(cmdline: &str) -> bool {
    let mut argv = vec!["space-admin-cli", "runtime", "upgrade"];
    argv.extend(cmdline.split_whitespace());
    Cli::try_parse_from(argv).is_ok()
}

fn uuid(s: &str) -> Uuid {
    Uuid::parse_str(s).unwrap()
}

fn release_json(id: &str, hash: &str, tags: &[&str]) -> Value {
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

fn pool_json(id: &str, rel_id: &str, hash: &str, on: bool, own: &str, s: (u32, u32, u32)) -> Value {
    json!({
        "id": id, "template_release_id": rel_id, "template_name": "code", "content_hash": hash,
        "vcpu": 2, "memory_mib": 2048, "disk_mib": 10240, "target_ready_slots": s.0,
        "refill_per_tick": 2, "max_warming_slots": 4, "namespace": "default", "enabled": on,
        "encryptable": false, "managed_by": own, "warming_slots": s.1, "ready_slots": s.2,
        "claimed_slots": 0,
        "created_at": "2026-12-07T00:00:00Z", "updated_at": "2026-12-07T00:00:00Z",
    })
}

fn manual_pool(id: &str, rel_id: &str, hash: &str, enabled: bool, s: (u32, u32, u32)) -> Value {
    pool_json(id, rel_id, hash, enabled, "manual", s)
}

fn auto_pool(id: &str, rel_id: &str, enabled: bool) -> Value {
    pool_json(id, rel_id, H_CODE, enabled, "autoscaler", (2, 0, 2))
}

#[tokio::test]
async fn retire_warm_pools_cli_pool_origin_drain_gate_and_snapshot_invariants() {
    assert!(parses(&format!("retire-warm-pools --to {E1}")));
    assert!(parses(&format!(
        "retire-warm-pools --to {E1} --from {E0} --allow-twinless-disable --skip-drain-gate --dry-run --json"
    )));
    assert!(!parses("retire-warm-pools"));

    let (e0, e1): (EnvironmentReference, EnvironmentReference) =
        (E0.parse().unwrap(), E1.parse().unwrap());
    let cluster = ClusterIdentity {
        id: uuid(CLUSTER_ID),
        name: "prod-1".into(),
    };
    let mut state = UpgradeState::new(&cluster);
    state.target_environment = Some(e1);
    state.campaign = CampaignRollbackState {
        source_environments: vec![e0],
        baseline: Some(PreCampaignBaseline {
            exclusively_on_sources: false,
            non_target_releases: Some(1),
            release_ids: vec![uuid(R_SRC), uuid(R_POST)],
            pool_ids: vec![uuid(P_SRC), uuid(P_POST)],
            build_keys: vec![
                format!("code@{}", H_CODE.trim_start_matches("sha256:")),
                format!("code@{}", H_POST.trim_start_matches("sha256:")),
            ],
        }),
        twin_release_ids: vec![uuid(R_TWIN)],
    };
    state.created_warm_pool_ids = vec![uuid(P_TWIN)];

    let releases: Vec<WireTemplateRelease> = serde_json::from_value(json!([
        release_json(R_SRC, H_CODE, &["latest"]),
        release_json(R_TWIN, H_CODE, &[]),
        release_json(R_TAG, H_CODE, &["canary"]),
        release_json(R_POST, H_POST, &["latest"]),
    ]))
    .unwrap();
    let pools: Vec<WarmPoolConfigResponse> = serde_json::from_value(json!([
        manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
        manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)),
        manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2)),
    ]))
    .unwrap();

    let no_base = UpgradeState::new(&cluster);
    let classify = |ps: &[WarmPoolConfigResponse],
                    st: &UpgradeState,
                    counts: (u64, u64, u64),
                    flags: (bool, bool)| {
        classify_pool_origins(ps, &releases, st, &[e0], counts, flags)
    };
    let is_unv = |o: PoolOrigin| matches!(o, PoolOrigin::Unverified(_));

    let origins = classify(&pools, &state, (1, 0, 1), (true, true));
    assert_eq!(origins[&uuid(P_SRC)], PoolOrigin::PreUpgradeSource);
    assert_eq!(origins[&uuid(P_TWIN)], PoolOrigin::TargetTwin);
    assert_eq!(origins[&uuid(P_POST)], PoolOrigin::PostCutoverBuild);

    let u_post = classify(&pools, &state, (1, 0, 1), (true, false))[&uuid(P_POST)];
    let u_other = classify(&pools, &state, (1, 1, 1), (true, true))[&uuid(P_SRC)];
    let unconf = classify(&pools, &state, (2, 0, 2), (true, true));
    assert!(is_unv(u_post) && is_unv(u_other));
    assert!(is_unv(unconf[&uuid(P_TWIN)]) && is_unv(unconf[&uuid(P_SRC)]));

    let pb: Vec<WarmPoolConfigResponse> = serde_json::from_value(json!([
        manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
        manual_pool(P_CUR, R_CUR, H_NEW, true, (2, 0, 2)),
    ]))
    .unwrap();
    let pb_ok = classify(&pb, &state, (1, 0, 1), (true, true))[&uuid(P_CUR)];
    assert_eq!(pb_ok, PoolOrigin::PostCutoverBuild);
    let pb_bad = classify(&pb, &state, (2, 0, 1), (true, true))[&uuid(P_CUR)];
    assert!(is_unv(pb_bad));

    // Drain gate fails closed on unclassified autoscaler pools, re-enabled retired manual pools,
    // and mutated twin shape/capacity.
    let gate_for = |ps, orig, st, tw, ret| {
        DrainGateSpec::new((ps, &releases, orig), st, &[e0], (tw, ret), (0, 1), true)
    };
    let has_issue = |ps: &[WarmPoolConfigResponse], g: &DrainGateSpec, needle: &str| {
        evaluate_drain_gate(ps, g, 0)
            .iter()
            .any(|m| m.contains(needle))
    };
    let auto_only: Vec<WarmPoolConfigResponse> =
        serde_json::from_value(json!([auto_pool(P_AUTO, R_SRC, true)])).unwrap();
    let auto_orig = classify(&auto_only, &no_base, (1, 0, 1), (true, true));
    let auto_gate = gate_for(
        &auto_only,
        &auto_orig,
        &no_base,
        PreservedTwinMap::new(),
        vec![],
    );
    assert!(has_issue(&auto_only, &auto_gate, "cannot be verified"));

    let s0 = (Some(uuid(R_TWIN)), pool_shape_key(&pools[0]));
    let preserved = PreservedTwinMap::from([(uuid(P_TWIN), vec![s0.clone()])]);
    let m_gate = gate_for(&pools, &origins, &state, preserved, vec![uuid(P_SRC)]);
    assert!(has_issue(&pools, &m_gate, "retired source manual"));

    let mut reshaped = pools.clone();
    reshaped[0].enabled = false;
    reshaped[1].disk_mib = Some(20480);
    reshaped[2].enabled = false;
    let ext_gate = gate_for(&pools, &origins, &state, PreservedTwinMap::new(), vec![]);
    assert_eq!(count_open_retired_slots(&reshaped, &m_gate), 4);
    assert_eq!(count_open_retired_slots(&reshaped, &ext_gate), 4);
    reshaped[0].ready_slots = 0;
    assert_eq!(count_open_retired_slots(&reshaped, &m_gate), 0);
    assert!(has_issue(&reshaped, &m_gate, "shape changed during drain"));

    let s1 = (Some(uuid(R_TWIN)), pool_shape_key(&reshaped[1]));
    let shared_tw = PreservedTwinMap::from([(uuid(P_TWIN), vec![s0, s1])]);
    let sh_gate = gate_for(&pools, &origins, &state, shared_tw, vec![uuid(P_SRC)]);
    assert!(has_issue(&reshaped, &sh_gate, "shape changed during drain"));
    reshaped[1].disk_mib = pools[0].disk_mib;
    reshaped[1].target_ready_slots = 0;
    assert!(has_issue(&reshaped, &m_gate, "lost readiness"));

    // Guard-snapshot entries keep their sizing immutable; pending retirement entries refresh on
    // retry until retirement is confirmed; unobserved releases fail closed.
    let mut unobs_row: WarmPoolConfigResponse =
        serde_json::from_value(manual_pool(P_TWIN, R_CUR, H_CODE, true, (4, 0, 4))).unwrap();
    unobs_row.template_release_id = Uuid::from_u128(0xdeadbeef);
    let unobs_state = UpgradeState {
        campaign: CampaignRollbackState {
            source_environments: vec![e0],
            baseline: state.campaign.baseline.clone(),
            twin_release_ids: vec![],
        },
        ..UpgradeState::new(&cluster)
    };
    let unobs_orig = classify(&[unobs_row], &unobs_state, (1, 0, 1), (true, true));
    assert_ne!(unobs_orig[&uuid(P_TWIN)], PoolOrigin::TargetTwin);

    let raw_row = |id: &str, slots: u32, enabled: bool| -> WarmPoolConfigResponse {
        serde_json::from_value(manual_pool(id, R_SRC, H_CODE, enabled, (slots, 0, slots))).unwrap()
    };
    assert!(
        !to_saved_config(&raw_row(P_SRC, 2, false), None)
            .unwrap()
            .enabled
    );

    let mut saved_list = vec![SavedWarmPoolConfig::try_from(raw_row(P_SRC, 4, true)).unwrap()];
    assert!(record_saved_warm_pools(
        &mut saved_list,
        [to_saved_config(&raw_row(P_SRC, 6, true), Some(uuid(P_TWIN))).unwrap()],
    ));
    assert_eq!(saved_list[0].target_ready_slots, 4);
    assert!(!saved_list[0].pending_retirement);
    assert_eq!(saved_list[0].replacement_twin_pool_id, Some(uuid(P_TWIN)));

    assert!(record_saved_warm_pools(
        &mut saved_list,
        [to_saved_config(&raw_row(P_POST, 3, true), None).unwrap()],
    ));
    assert!(saved_list[1].pending_retirement);
    assert!(record_saved_warm_pools(
        &mut saved_list,
        [to_saved_config(&raw_row(P_POST, 8, true), Some(uuid(P_TWIN))).unwrap()],
    ));
    assert_eq!(saved_list[1].target_ready_slots, 8);
    assert!(mark_warm_pools_retired(&mut saved_list, &[uuid(P_POST)]));
    assert!(saved_list[1].retired && !saved_list[1].pending_retirement);
    assert!(!record_saved_warm_pools(
        &mut saved_list,
        [to_saved_config(&raw_row(P_POST, 1, true), Some(uuid(P_TWIN))).unwrap()],
    ));
    assert_eq!(saved_list[1].target_ready_slots, 8);

    // Unverified disabled manual pool with open slots counts toward open_retired_slots.
    let unv_disabled: Vec<WarmPoolConfigResponse> =
        serde_json::from_value(json!([manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 3))]))
            .unwrap();
    let unv_orig = classify(&unv_disabled, &no_base, (1, 0, 1), (true, true));
    let unv_gate = gate_for(
        &unv_disabled,
        &unv_orig,
        &no_base,
        PreservedTwinMap::new(),
        vec![],
    );
    assert_eq!(count_open_retired_slots(&unv_disabled, &unv_gate), 3);

    // Empty namespace normalizes identically across live `pool_shape_key` and `saved_pool_shape_key`.
    let mut empty_ns: WarmPoolConfigResponse =
        serde_json::from_value(manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4))).unwrap();
    empty_ns.namespace.clear();
    let saved_empty = to_saved_config(&empty_ns, None).unwrap();
    assert_eq!(saved_empty.namespace, None);
    assert_eq!(
        pool_shape_key(&empty_ns),
        super::support::saved_pool_shape_key(&saved_empty)
    );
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

    fn read_state(&self) -> Value {
        let raw = std::fs::read_to_string(&self.state_path).expect("state file");
        serde_json::from_str(&raw).expect("state json")
    }
}

#[cfg(unix)]
async fn run_holding_state_lock(
    ctx: &TestCtx,
    cmd: &str,
    entered: &Arc<Notify>,
    release: &Arc<Notify>,
) -> Value {
    let client = AdminClient::new(&ctx.base_url, "test-token").unwrap();
    let path = ctx.state_path.clone();
    let full = format!("{cmd} --json --to {E1}");
    let mut task = tokio::spawn(async move {
        let parsed = upgrade_cmd_with_state(&full, Some(&path));
        client.runtime_command(parsed).await
    });
    tokio::select! {
        () = entered.notified() => {}
        done = &mut task => panic!("retire command exited before reaching retire handler: {done:?}"),
        () = tokio::time::sleep(Duration::from_secs(5)) => {
            task.abort();
            panic!("timed out waiting for retire handler to enter");
        }
    }
    let store = UpgradeStateStore::new(
        Some(&ctx.state_path),
        ClusterIdentity {
            id: uuid(CLUSTER_ID),
            name: "prod-1".into(),
        },
        false,
    )
    .unwrap();
    let busy = store.lock_for_capture();
    assert!(
        busy.is_err(),
        "expected state file lock to be held across retire write"
    );
    release.notify_one();
    let out = task.await.unwrap().expect("retire succeeded");
    serde_json::from_str(&out).expect("json")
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
    UpgradeStateStore::new(
        Some(&ctx.state_path),
        ClusterIdentity {
            id: uuid(CLUSTER_ID),
            name: "prod-1".into(),
        },
        false,
    )
    .unwrap()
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

    // Definitive 405 refusal clears pending_retirement.
    mock.lock().await.retire_status = Some(StatusCode::METHOD_NOT_ALLOWED);
    assert!(matches!(
        ctx.err("retire-warm-pools").await,
        CliError::Unsupported(_)
    ));
    assert!(ctx.read_state().get("saved_warm_pools").is_none());

    // Ambiguous failure leaves a pending entry at pre-resize sizing (4 slots); an enabled resize
    // (4 -> 7) followed by `guards snapshot` + `guards restore-pools` must restore 7 slots.
    mock.lock().await.retire_status = Some(StatusCode::INTERNAL_SERVER_ERROR);
    let _ = ctx.err("retire-warm-pools").await;
    let pending = &ctx.read_state()["saved_warm_pools"][0];
    assert_eq!(pending["target_ready_slots"], 4);
    assert_eq!(pending["pending_retirement"], true);

    mock.lock().await.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, true, (7, 0, 7));
    let sp = ctx.state_path.to_str().unwrap();
    let snap = upgrade_cmd_with_state(&format!("guards snapshot --state-file {sp}"), None);
    ctx.client.runtime_command(snap).await.unwrap();
    let snapped = &ctx.read_state()["saved_warm_pools"][0];
    assert_eq!(snapped["enabled"], true);
    assert_eq!(snapped["target_ready_slots"], 7);
    assert!(snapped.get("retired").is_none());
    assert!(snapped.get("pending_retirement").is_none());
    assert_eq!(snapped["replacement_twin_pool_id"], P_TWIN);

    let restore = upgrade_cmd_with_state(&format!("guards restore-pools --state-file {sp}"), None);
    ctx.client.runtime_command(restore).await.unwrap();
    let restored = mock.lock().await.put_pools.clone();
    let src_put = restored
        .iter()
        .find(|p| p["template_release_id"] == R_SRC)
        .unwrap();
    assert_eq!(src_put["enabled"], true);
    assert_eq!(src_put["target_ready_slots"], 7);

    // Manual disabled PUT with nonzero target (7 slots) after an ambiguous failure is also not
    // proof of `:retire` (which zeros target), so snapshot + restore preserve disabled/7.
    let (mock2, _dir2, ctx2, _server2) = spawn_seeded_mock().await;
    mock2.lock().await.retire_status = Some(StatusCode::INTERNAL_SERVER_ERROR);
    let _ = ctx2.err("retire-warm-pools").await;
    mock2.lock().await.pools[0] = manual_pool(P_SRC, R_SRC, H_CODE, false, (7, 0, 0));
    let sp2 = ctx2.state_path.to_str().unwrap();
    let snap2 = upgrade_cmd_with_state(&format!("guards snapshot --state-file {sp2}"), None);
    ctx2.client.runtime_command(snap2).await.unwrap();
    let snapped2 = &ctx2.read_state()["saved_warm_pools"][0];
    assert_eq!(snapped2["enabled"], false);
    assert_eq!(snapped2["target_ready_slots"], 7);
    assert!(snapped2.get("retired").is_none());
    assert!(snapped2.get("pending_retirement").is_none());
    assert_eq!(snapped2["replacement_twin_pool_id"], P_TWIN);
    let restore2 =
        upgrade_cmd_with_state(&format!("guards restore-pools --state-file {sp2}"), None);
    ctx2.client.runtime_command(restore2).await.unwrap();
    let src_put2 = mock2
        .lock()
        .await
        .put_pools
        .iter()
        .find(|p| p["template_release_id"] == R_SRC)
        .cloned()
        .unwrap();
    assert_eq!(src_put2["enabled"], false);
    assert_eq!(src_put2["target_ready_slots"], 7);

    // Live `--skip-drain-gate` omits stale pre-retirement `open_retired_slots` from report output.
    mock.lock().await.retire_status = None;
    let skipped = ctx.json("retire-warm-pools --skip-drain-gate").await;
    assert!(skipped.get("open_retired_slots").is_none());
    assert_eq!(skipped["drain_verified"], false);
}
