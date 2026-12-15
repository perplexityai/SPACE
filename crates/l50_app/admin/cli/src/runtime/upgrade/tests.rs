#[cfg(unix)]
use std::ffi::OsStr;
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{Query, State},
    routing::get,
};
use clap::{CommandFactory, Parser};
use pplx_space_sandbox_model::SandboxLifecycle;
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::{
    state::{StateFileError, resolve_state_file_path_with},
    watch_population::is_dormant_non_vm_lifecycle,
    *,
};
use crate::{
    cli::{Cli, Commands, RuntimeCommands},
    runtime::tests::{E0, E1, with_server},
};

pub(super) const E2: &str =
    "sha256:2222222222222222222222222222222222222222222222222222222222222222";
pub(super) const CLUSTER_A: &str = "01900000-0000-7000-8000-00000000c1a0";
pub(super) const CLUSTER_B: &str = "01900000-0000-7000-8000-00000000c1b0";
pub(super) const WORKER_A: &str = "01900000-0000-7000-8000-00000000001a";
pub(super) const BUILDER_B: &str = "01900000-0000-7000-8000-00000000001b";
const CTRL_C: &str = "01900000-0000-7000-8000-00000000001c";

pub(super) fn upgrade(args: &[&str]) -> RuntimeCommands {
    let cli = Cli::try_parse_from(["space-admin-cli", "runtime", "upgrade"].iter().chain(args))
        .expect("argv should parse");
    let Commands::Runtime { command } = cli.command else {
        panic!("expected a runtime command");
    };
    command
}

pub(super) fn upgrade_parses(args: &[&str]) -> bool {
    Cli::try_parse_from(["space-admin-cli", "runtime", "upgrade"].iter().chain(args)).is_ok()
}

pub(super) async fn run_args(client: &AdminClient, args: &[&str]) -> Result<String, CliError> {
    client.runtime_command(upgrade(args)).await
}

pub(super) async fn run_gate_args(client: &AdminClient, args: &[&str]) -> (Value, String) {
    match run_args(client, args).await.unwrap_err() {
        CliError::Preflight { output, summary } => {
            (serde_json::from_str(&output).unwrap(), summary)
        }
        other => panic!("expected Preflight gate error, got {other:?}"),
    }
}

pub(super) async fn run_raw(client: &AdminClient, raw: &str) -> Result<String, CliError> {
    let parts: Vec<&str> = raw.split_whitespace().collect();
    run_args(client, &parts).await
}

pub(super) async fn run_gate_raw(client: &AdminClient, raw: &str) -> (Value, String) {
    let parts: Vec<&str> = raw.split_whitespace().collect();
    run_gate_args(client, &parts).await
}

pub(super) fn env_ref(raw: &str) -> EnvironmentReference {
    raw.parse().expect("valid environment reference")
}

pub(super) fn uid(raw: &str) -> Uuid {
    Uuid::parse_str(raw).unwrap()
}

pub(super) fn cluster_a() -> ClusterIdentity {
    ClusterIdentity {
        id: uid(CLUSTER_A),
        name: "alpha-cluster".into(),
    }
}

pub(super) fn new_state() -> UpgradeState {
    UpgradeState::new(&cluster_a())
}

pub(super) async fn run_ok(client: &AdminClient, args: &[&str]) -> String {
    client.runtime_command(upgrade(args)).await.unwrap()
}

pub(super) async fn run_json(client: &AdminClient, args: &[&str]) -> Value {
    serde_json::from_str(&run_ok(client, args).await).unwrap()
}

pub(super) async fn run_err(client: &AdminClient, args: &[&str]) -> CliError {
    client.runtime_command(upgrade(args)).await.unwrap_err()
}

#[tokio::test]
async fn upgrade_cli_argument_and_path_validation() {
    for (args, expected) in [
        (&["state"][..], true),
        (&["state", "--capture", "--target", E1], true),
        (&["state", "--reset", "--dry-run"], true),
        (&["state", "--capture", "--reset"], false),
        (&["state", "--target", E1], false),
        (
            &[
                "preflight",
                "--from",
                E0,
                "--to",
                E1,
                "--report-only",
                "--json",
            ],
            true,
        ),
        (&["preflight", "--from", "not-a-digest", "--to", E1], false),
        (&["preflight", "--from", E0], false),
    ] {
        assert_eq!(upgrade_parses(args), expected, "args: {args:?}");
    }

    #[cfg(unix)]
    {
        let id = Uuid::parse_str(CLUSTER_A).unwrap();
        let resolve = |ovr: Option<&str>, xdg: Option<&str>, home: Option<&str>| {
            resolve_state_file_path_with(
                ovr.map(Path::new),
                id,
                xdg.map(OsStr::new),
                home.map(OsStr::new),
            )
        };
        assert_eq!(
            resolve(Some("/var/tmp/s.json"), Some("/xdg"), Some("/h")).unwrap(),
            Path::new("/var/tmp/s.json")
        );
        assert_eq!(
            resolve(None, Some("/xdg/s"), Some("/h")).unwrap(),
            Path::new(&format!(
                "/xdg/s/space-admin-cli/runtime-upgrade/{CLUSTER_A}.json"
            ))
        );
        // Relative XDG_STATE_HOME is ignored per the XDG Base Directory Spec.
        assert_eq!(
            resolve(None, Some("rel/xdg"), Some("/h")).unwrap(),
            Path::new(&format!(
                "/h/.local/state/space-admin-cli/runtime-upgrade/{CLUSTER_A}.json"
            ))
        );
        assert!(matches!(
            resolve(None, None, None),
            Err(StateFileError::NoStateDirectory)
        ));
        for bad in ["/slash/", "trail/", "trail/."].into_iter().chain([
            "/x/s.json.lock",
            "s.lock",
            "s.LOCK",
            ".LOCK",
        ]) {
            assert!(
                matches!(
                    resolve(Some(bad), None, None),
                    Err(StateFileError::InvalidPath { .. })
                ),
                "bad path: {bad}"
            );
        }
    }
    #[cfg(not(unix))]
    {
        let id = Uuid::parse_str(CLUSTER_A).unwrap();
        assert!(matches!(
            resolve_state_file_path_with(None, id, None, None),
            Err(StateFileError::NoStateDirectory)
        ));
        let cid = ClusterIdentity {
            id,
            name: "a".into(),
        };
        let store = UpgradeStateStore::new(Some(Path::new("state.json")), cid, false).unwrap();
        assert!(matches!(
            store.load(),
            Err(StateFileError::UnsupportedPlatform)
        ));
    }

    let client = AdminClient::new("http://127.0.0.1:9", "synthetic-token").unwrap();
    assert!(matches!(
        run_err(&client, &["preflight", "--from", E0, "--to", E0]).await,
        CliError::Argument(_)
    ));
    assert!(matches!(
        run_err(&client, &["state", "--dry-run"]).await,
        CliError::Argument(_)
    ));
}

#[cfg(unix)]
struct StateMock {
    cluster: (&'static str, &'static str),
    generation: u64,
    flip_on_policy_read: bool,
}

#[cfg(unix)]
fn state_test_app(state: Arc<Mutex<StateMock>>) -> Router {
    Router::new()
        .route(
            "/admin/api/v1/cluster",
            get(|State(s): State<Arc<Mutex<StateMock>>>| async move {
                let (id, name) = s.lock().await.cluster;
                Json(json!({ "id": id, "name": name }))
            }),
        )
        .route(
            "/admin/api/v1/runtime-environments",
            get(|State(s): State<Arc<Mutex<StateMock>>>| async move {
                let mut g = s.lock().await;
                if std::mem::replace(&mut g.flip_on_policy_read, false) {
                    g.cluster = (CLUSTER_B, "beta-cluster");
                }
                let current = g.generation;
                drop(g);
                Json(json!({
                    "generation": current, "default_environment_ref": E0, "legacy_unbound_allowed": false,
                    "environments": [{"environment_ref": E0, "state": "allowed", "is_default": true}],
                }))
            }),
        )
        .with_state(state)
}

#[cfg(unix)]
#[tokio::test]
async fn state_capture_writes_0600_preserves_baseline_and_enforces_target_lock() {
    let dir = tempfile::tempdir().unwrap();
    let state_path = dir.path().join("nested/upgrade-state.json");
    let mock = Arc::new(Mutex::new(StateMock {
        cluster: (CLUSTER_A, "alpha-cluster"),
        generation: 4,
        flip_on_policy_read: false,
    }));
    let app = state_test_app(Arc::clone(&mock));

    with_server(app, |client| async move {
        use std::os::unix::fs::PermissionsExt as _;
        let f = state_path.to_str().unwrap();
        let cap_dry = [
            "state",
            "--capture",
            "--target",
            E1,
            "--state-file",
            f,
            "--dry-run",
            "--json",
        ];
        let cap_t1 = [
            "state",
            "--capture",
            "--target",
            E1,
            "--state-file",
            f,
            "--json",
        ];
        let preview_json = run_json(&client, &cap_dry).await;
        assert_eq!(preview_json["dry_run"], true);
        assert_eq!(preview_json["exists"], false);
        assert!(!state_path.exists());

        let captured_json = run_json(&client, &cap_t1).await;
        assert_eq!(captured_json["captured_baseline"], true);
        assert_eq!(captured_json["bound_target"], true);
        assert_eq!(captured_json["state"]["baseline_policy"]["generation"], 4);
        assert_eq!(captured_json["state"]["target_environment"], E1);
        let mode = std::fs::metadata(&state_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        // Re-running capture after policy advances keeps the original generation 4 snapshot.
        mock.lock().await.generation = 9;
        let rerun = run_json(&client, &cap_t1).await;
        assert_eq!(rerun["captured_baseline"], false);
        assert_eq!(rerun["bound_target"], false);
        assert_eq!(rerun["state"]["baseline_policy"]["generation"], 4);

        let mismatch = run_err(
            &client,
            &["state", "--capture", "--target", E2, "--state-file", f],
        )
        .await;
        assert!(matches!(
            mismatch,
            CliError::StateFile(StateFileError::TargetMismatch {
                custom_path: true,
                ..
            })
        ));
        assert!(
            mismatch.to_string().contains(&format!("--state-file {f}")),
            "{mismatch}"
        );

        let reset_out = run_ok(&client, &["state", "--reset", "--state-file", f]).await;
        assert!(
            reset_out.contains("Removed rollback state file"),
            "{reset_out}"
        );
        assert!(!state_path.exists());
    })
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn state_refuses_cross_cluster_insecure_symlink_and_unknown_fields() {
    let dir = tempfile::tempdir().unwrap();
    let state_path = dir.path().join("shared.json");
    let mock = Arc::new(Mutex::new(StateMock {
        cluster: (CLUSTER_A, "alpha-cluster"),
        generation: 1,
        flip_on_policy_read: false,
    }));
    let app = state_test_app(Arc::clone(&mock));

    with_server(app, |client| async move {
        let f = state_path.to_str().unwrap();
        let trailing = format!("{f}/");
        assert!(matches!(
            run_err(&client, &["state", "--capture", "--state-file", &trailing]).await,
            CliError::StateFile(StateFileError::InvalidPath { .. })
        ));
        assert!(!state_path.exists());

        mock.lock().await.flip_on_policy_read = true;
        assert!(matches!(
            run_err(&client, &["state", "--capture", "--state-file", f]).await,
            CliError::StateFile(StateFileError::ClusterMismatch { .. })
        ));
        assert!(!state_path.exists());
        mock.lock().await.cluster = (CLUSTER_A, "alpha-cluster");

        run_ok(&client, &["state", "--capture", "--state-file", f]).await;

        mock.lock().await.cluster = (CLUSTER_B, "beta-cluster");
        for args in [
            &["state", "--state-file", f][..],
            &["state", "--capture", "--dry-run", "--state-file", f],
            &["state", "--capture", "--state-file", f],
            &["state", "--reset", "--state-file", f],
        ] {
            let err = run_err(&client, args).await;
            assert!(
                matches!(
                    err,
                    CliError::StateFile(StateFileError::ClusterMismatch { .. })
                ),
                "args {args:?}: {err:?}"
            );
        }
        assert!(state_path.exists(), "cluster A state file must survive");

        mock.lock().await.cluster = (CLUSTER_A, "alpha-cluster");
        use std::os::unix::fs::PermissionsExt as _;

        std::fs::set_permissions(&state_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            run_err(&client, &["state", "--state-file", f]).await,
            CliError::StateFile(StateFileError::InsecurePermissions { mode: 0o644, .. })
        ));
        std::fs::set_permissions(&state_path, std::fs::Permissions::from_mode(0o600)).unwrap();

        let link_path = dir.path().join("symlink.json");
        std::os::unix::fs::symlink(&state_path, &link_path).unwrap();
        assert!(matches!(
            run_err(
                &client,
                &["state", "--state-file", link_path.to_str().unwrap()]
            )
            .await,
            CliError::StateFile(StateFileError::NotRegularFile {
                kind: "symlink",
                ..
            })
        ));

        let real_dir = dir.path().join("real-dir");
        std::fs::create_dir(&real_dir).unwrap();
        let sym_dir = dir.path().join("sym-dir");
        std::os::unix::fs::symlink(&real_dir, &sym_dir).unwrap();
        let via_sym = sym_dir.join("s.json");
        assert!(matches!(
            run_err(
                &client,
                &[
                    "state",
                    "--capture",
                    "--state-file",
                    via_sym.to_str().unwrap()
                ]
            )
            .await,
            CliError::StateFile(StateFileError::NotRegularFile {
                kind: "symlinked directory",
                ..
            })
        ));

        let open_dir = dir.path().join("world-writable");
        std::fs::create_dir(&open_dir).unwrap();
        std::fs::set_permissions(&open_dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        let open_state = open_dir.join("s.json");
        assert!(matches!(
            run_err(
                &client,
                &[
                    "state",
                    "--capture",
                    "--state-file",
                    open_state.to_str().unwrap()
                ]
            )
            .await,
            CliError::StateFile(StateFileError::InsecureParent { .. })
        ));
        let open_dry = open_dir.join("missing/s.json");
        assert!(matches!(
            run_err(
                &client,
                &[
                    "state",
                    "--capture",
                    "--dry-run",
                    "--state-file",
                    open_dry.to_str().unwrap()
                ]
            )
            .await,
            CliError::StateFile(StateFileError::InsecureParent { .. })
        ));

        let hard_link = dir.path().join("hardlink.json");
        std::fs::hard_link(&state_path, &hard_link).unwrap();
        assert!(matches!(
            run_err(
                &client,
                &["state", "--state-file", hard_link.to_str().unwrap()]
            )
            .await,
            CliError::StateFile(StateFileError::NotRegularFile {
                kind: "hardlinked file",
                ..
            })
        ));
        std::fs::remove_file(&hard_link).unwrap();

        let dry_path = dir.path().join("dry-only.json");
        let df = dry_path.to_str().unwrap();
        run_ok(
            &client,
            &["state", "--capture", "--dry-run", "--state-file", df],
        )
        .await;
        let empty_reset =
            run_json(&client, &["state", "--reset", "--state-file", df, "--json"]).await;
        assert_eq!(empty_reset["removed"], false);
        assert!(!dir.path().join("dry-only.json.lock").exists());

        let locked_path = dir.path().join("contended.json");
        let lf = locked_path.to_str().unwrap();
        let cid = ClusterIdentity {
            id: Uuid::parse_str(CLUSTER_A).unwrap(),
            name: "a".into(),
        };
        let store = UpgradeStateStore::new(Some(&locked_path), cid.clone(), false).unwrap();
        let held = store.lock_for_capture().unwrap().unwrap();
        for sub in ["--capture", "--reset"] {
            assert!(matches!(
                run_err(&client, &["state", sub, "--state-file", lf]).await,
                CliError::StateFile(StateFileError::Locked { .. })
            ));
        }
        drop(held);

        let swap_dir = dir.path().join("swap-dir");
        let swap_path = swap_dir.join("s.json");
        let swap_f = swap_path.to_str().unwrap();
        let swap_store = UpgradeStateStore::new(Some(&swap_path), cid.clone(), false).unwrap();
        let swap_lock = swap_store.lock_for_capture().unwrap();
        std::fs::rename(&swap_dir, dir.path().join("swap-dir-moved")).unwrap();
        run_ok(
            &client,
            &["state", "--capture", "--target", E1, "--state-file", swap_f],
        )
        .await;
        assert!(matches!(
            swap_store.save(&UpgradeState::new(&cid), swap_lock.as_ref()),
            Err(StateFileError::InsecureParent { .. })
        ));
        let surviving = run_json(&client, &["state", "--state-file", swap_f, "--json"]).await;
        assert_eq!(surviving["state"]["target_environment"], E1);

        let mut raw: Value =
            serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap();
        raw["future_rollback_entries"] = json!([1, 2, 3]);
        std::fs::write(&state_path, serde_json::to_vec_pretty(&raw).unwrap()).unwrap();
        let err = run_err(&client, &["state", "--capture", "--state-file", f]).await;
        assert!(matches!(
            err,
            CliError::StateFile(StateFileError::Malformed { .. })
        ));
    })
    .await;
}

#[tokio::test]
async fn preflight_follows_node_pages_and_supports_json_and_report_only() {
    #[derive(Default)]
    struct MockState {
        invalid_sandboxes: u64,
        unavailable_inventory: bool,
        cluster_id: &'static str,
        flip_cluster_on_pop: bool,
    }
    let state = Arc::new(Mutex::new(MockState {
        cluster_id: CLUSTER_A,
        ..Default::default()
    }));
    let observed_at = "2026-10-26T12:00:50Z";
    let stale_after = "2026-10-26T12:03:10Z";
    let policy_received_at = "2026-10-26T12:00:50Z";
    let enforced = || json!({ "allowed_environment_references": [E0, E1], "default_environment_reference": E0 });
    let runtime_node = move |id: &str, name: &str, role: &str| {
        json!({
            "node_id": id, "name": name, "role": role, "substrate_node_id": null,
            "status_fresh": true, "policy_received_at": policy_received_at, "enforced": enforced(),
            "applied_generation": 5, "applied_current": true, "conformance": "conforms",
        })
    };
    let empty_bucket =
        || json!({"sandboxes": 0, "sandboxes_by_lifecycle": {}, "template_releases": 0});

    let app = Router::new()
        .route(
            "/admin/api/v1/cluster",
            get(|State(s): State<Arc<Mutex<MockState>>>| async move {
                Json(json!({ "id": s.lock().await.cluster_id, "name": "alpha-cluster" }))
            }),
        )
        .route(
            "/admin/api/v1/runtime-environments",
            get(|| async {
                Json(json!({
                    "generation": 5, "default_environment_ref": E0, "legacy_unbound_allowed": false,
                    "environments": [
                        {"environment_ref": E0, "state": "allowed", "is_default": true},
                        {"environment_ref": E1, "state": "allowed", "is_default": false},
                    ],
                }))
            }),
        )
        .route(
            "/admin/api/v1/nodes",
            get(move |State(s): State<Arc<Mutex<MockState>>>, Query(params): Query<BTreeMap<String, String>>| async move {
                assert_eq!(params.get("include_occupancy").map(String::as_str), Some("false"));
                let refreshed = "2026-10-26T12:00:55Z";
                let complete = json!({"status": "complete", "policy": enforced(), "policy_received_at": refreshed});
                let worker_inv = if s.lock().await.unavailable_inventory {
                    json!({"status": "unavailable", "policy": null, "policy_received_at": null})
                } else {
                    complete.clone()
                };
                (
                    [(header::DATE, "Mon, 26 Oct 2026 12:01:00 GMT")],
                    Json(json!([
                        {"id": WORKER_A, "role": "worker", "status": {"observed_at": observed_at, "stale_after": stale_after, "reachable": true, "execution_inventory": worker_inv}},
                        {"id": BUILDER_B, "role": "builder", "status": {"observed_at": observed_at, "stale_after": stale_after, "reachable": true, "execution_inventory": complete}},
                        {"id": CTRL_C, "role": "cluster", "status": null},
                    ])),
                )
            }),
        )
        .route(
            "/admin/api/v1/runtime-environments/nodes",
            get(move |Query(params): Query<BTreeMap<String, String>>| async move {
                match params.get("after").map(String::as_str) {
                    None => Json(json!({
                        "generation": 5,
                        "nodes": [
                            runtime_node(WORKER_A, "worker-a", "worker"),
                            {"node_id": CTRL_C, "name": "ctrl-c", "role": "cluster",
                             "substrate_node_id": null, "status_fresh": null,
                             "enforced": null, "conformance": "unknown"},
                        ],
                        "next_after": WORKER_A,
                    })),
                    Some(cursor) if cursor == WORKER_A => Json(json!({
                        "generation": 5,
                        "nodes": [runtime_node(BUILDER_B, "builder-b", "builder")],
                        "next_after": null,
                    })),
                    other => panic!("unexpected cursor: {other:?}"),
                }
            }),
        )
        .route(
            "/admin/api/v1/runtime-environments/population",
            get(move |State(s): State<Arc<Mutex<MockState>>>| async move {
                let mut g = s.lock().await;
                if std::mem::replace(&mut g.flip_cluster_on_pop, false) {
                    g.cluster_id = CLUSTER_B;
                }
                let invalid = g.invalid_sandboxes;
                drop(g);
                Json(json!({
                    "generation": 5,
                    "environments": [{
                        "environment_ref": E0, "state": "allowed", "is_default": true,
                        "sandboxes": 7, "sandboxes_by_lifecycle": {"started": 5, "failed": 2},
                        "sandboxes_not_runnable": 2, "template_releases": 3, "template_releases_in_use": 2,
                    }],
                    "unbound": {"sandboxes": 1, "sandboxes_by_lifecycle": {"suspended": 1}, "template_releases": 0},
                    "unrecorded": empty_bucket(),
                    "invalid": {"sandboxes": invalid, "sandboxes_by_lifecycle": {}, "template_releases": 0},
                }))
            }),
        )
        .with_state(Arc::clone(&state));

    with_server(app, |client| async move {
        let pf_json = ["preflight", "--from", E0, "--to", E1, "--json"];
        let pf_ro = [
            "preflight",
            "--from",
            E0,
            "--to",
            E1,
            "--report-only",
            "--json",
        ];

        let parsed = run_json(&client, &pf_json).await;
        assert_eq!(parsed["ready"], true);
        assert_eq!(parsed["nodes"]["worker_nodes"], 1);
        assert_eq!(parsed["nodes"]["builder_nodes"], 1);
        assert_eq!(parsed["nodes"]["cluster_nodes"], 1);
        assert_eq!(parsed["nodes"]["healthy_conforming_runtime_nodes"], 2);
        assert_eq!(parsed["population"]["from"]["runnable_sandboxes"], 5);

        state.lock().await.unavailable_inventory = true;
        let superseded = run_json(&client, &pf_ro).await;
        assert_eq!(superseded["ready"], false);
        assert!(
            superseded["gate_failures"][0]
                .as_str()
                .unwrap()
                .contains("policy evidence changed")
        );
        state.lock().await.unavailable_inventory = false;

        let rendered = run_ok(&client, &["preflight", "--from", E0, "--to", E1]).await;
        assert!(
            rendered.contains("Runtime upgrade preflight: READY"),
            "{rendered}"
        );

        state.lock().await.invalid_sandboxes = 2;
        let err = run_err(&client, &pf_json).await;
        let CliError::Preflight { output, summary } = err else {
            panic!("expected Preflight error, got {err:?}");
        };
        assert_eq!(summary, "preflight failed: 1 gate failure");
        let err_json: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(err_json["ready"], false);
        assert_eq!(err_json["gate_failures"].as_array().unwrap().len(), 1);

        let report_only = run_json(&client, &pf_ro).await;
        assert_eq!(report_only["ready"], false);

        state.lock().await.flip_cluster_on_pop = true;
        let flip_err = run_err(&client, &pf_ro).await;
        assert!(
            matches!(flip_err, CliError::Decode(ref m) if m.contains("cluster identity changed"))
        );
    })
    .await;
}

#[test]
fn preflight_gate_matrix() {
    use PolicyEnvironmentState::{Allowed, Blocked, Deprecated};

    let (from, to) = (env_ref(E0), env_ref(E1));
    let base_policy = || UpgradePolicy {
        generation: 3,
        default_environment_ref: Some(from),
        legacy_unbound_allowed: Some(false),
        environments: vec![
            UpgradePolicyEnvironment {
                environment_ref: from,
                state: Allowed,
                memory_retired: false,
            },
            UpgradePolicyEnvironment {
                environment_ref: to,
                state: Allowed,
                memory_retired: false,
            },
        ],
    };
    let worker_id = Uuid::parse_str(WORKER_A).unwrap();
    let now: Timestamp = "2026-10-26T00:02:00Z".parse().unwrap();
    assert_eq!(
        advance_eval_now(now, Duration::from_millis(2_100)),
        "2026-10-26T00:02:02.1Z".parse::<Timestamp>().unwrap()
    );
    let base_snapshot = || {
        let mut snap = NodeInventorySnapshot::default();
        snap.runtime_nodes.insert(worker_id, NodeRole::Worker);
        snap.timings.insert(
            worker_id,
            NodeStatusTiming {
                observed_at: now.checked_sub(SignedDuration::from_secs(10)).unwrap(),
                stale_after: now.checked_add(SignedDuration::from_secs(140)).unwrap(),
                reachable: true,
                execution_inventory: None,
            },
        );
        snap
    };
    let base_worker = || UpgradeNodeStatus {
        node_id: worker_id,
        name: Some("worker-a".to_string()),
        role: NodeRole::Worker,
        substrate_node_id: None,
        status_fresh: Some(true),
        policy_received_at: Some("2026-10-26T00:01:50Z".to_string()),
        enforced: Some(UpgradeEnforcedPolicy {
            allowed_environment_references: vec![from, to],
            ..Default::default()
        }),
        applied_generation: Some(3),
        applied_current: Some(true),
        conformance: NodeConformance::Conforms,
        default_differs: false,
        executes_outside_policy: Vec::new(),
        allows_revoked_legacy_unbound: false,
    };
    let base_pop = || UpgradePopulation {
        generation: 3,
        environments: Vec::new(),
        unbound: Counts::default(),
        unrecorded: Counts::default(),
        invalid: Counts::default(),
    };

    fn allow(n: &mut UpgradeNodeStatus, refs: &[&str]) {
        n.enforced.as_mut().unwrap().allowed_environment_references =
            refs.iter().map(|r| env_ref(r)).collect();
    }

    type MutFn = fn(
        &mut UpgradePolicy,
        &mut UpgradeNodeStatus,
        &mut NodeInventorySnapshot,
        &mut UpgradePopulation,
    );
    let check = |name: &str, ready: bool, to_chk: bool, substr: &str, mutate: MutFn| {
        let (mut policy, mut worker, mut snap, mut pop) =
            (base_policy(), base_worker(), base_snapshot(), base_pop());
        mutate(&mut policy, &mut worker, &mut snap, &mut pop);
        let page = UpgradeNodePage {
            generation: policy.generation,
            nodes: vec![worker],
            next_after: None,
        };
        let report = evaluate_preflight(from, to, &policy, &[page], &snap, now, &pop);
        assert_eq!(
            report.ready, ready,
            "case '{name}': {:?}",
            report.gate_failures
        );
        assert_eq!(report.nodes.to_allowlist_checked, to_chk, "case '{name}'");
        if !substr.is_empty() {
            assert!(
                report.gate_failures.iter().any(|m| m.contains(substr)),
                "case '{name}' expected {substr:?} in {:?}",
                report.gate_failures
            );
        }
    };
    let f = |to_chk: bool, substr: &str, m: MutFn| check(substr, false, to_chk, substr, m);

    check("clean", true, true, "", |_, _, _, _| {});
    check("narrowed target", true, false, "", |p, n, _, _| {
        p.environments.remove(1);
        allow(n, &[E0]);
    });
    f(true, "cluster default is", |p, _, _, _| {
        p.default_environment_ref = Some(env_ref(E2))
    });
    f(true, "source environment", |p, _, _, _| {
        p.default_environment_ref = Some(env_ref(E1));
        p.environments[0].state = Blocked;
    });
    f(true, "unset in cluster policy", |p, n, _, _| {
        p.default_environment_ref = Some(env_ref(E1));
        p.environments.remove(0);
        allow(n, &[E1]);
    });
    f(false, "applied generation 2 is stale", |_, n, _, _| {
        n.applied_generation = Some(2);
        n.applied_current = Some(false);
    });
    f(false, "cluster policy not applied yet", |p, n, _, _| {
        p.generation = 0;
        p.default_environment_ref = None;
        p.environments.clear();
        n.applied_generation = None;
        n.applied_current = None;
    });
    f(true, "deprecated", |p, _, _, _| {
        p.environments[1].state = Deprecated
    });
    f(false, "blocked", |p, _, _, _| {
        p.environments[1].state = Blocked
    });
    f(true, "memory retired", |p, _, _, _| {
        p.environments[1].memory_retired = true
    });
    f(true, "generation changed", |_, _, _, pop| {
        pop.generation = 4
    });
    f(true, "no worker nodes", |_, n, snap, _| {
        n.role = NodeRole::Builder;
        snap.runtime_nodes.insert(n.node_id, NodeRole::Builder);
    });
    f(false, "node unreachable", |_, n, snap, _| {
        snap.timings
            .entry(n.node_id)
            .and_modify(|t| t.reachable = false);
    });
    f(true, "node inventory changed", |_, _, snap, _| {
        snap.runtime_nodes
            .insert(Uuid::parse_str(BUILDER_B).unwrap(), NodeRole::Builder);
    });
    f(true, "node inventory changed", |_, n, snap, _| {
        snap.runtime_nodes.insert(n.node_id, NodeRole::Builder);
    });
    f(false, "stale or unreported", |_, n, _, _| {
        n.status_fresh = Some(false)
    });
    f(false, "never reported", |_, n, _, _| {
        n.policy_received_at = None
    });
    f(false, "stale policy", |_, n, _, _| {
        n.policy_received_at = Some("2026-10-25T23:55:00Z".into());
    });
    f(false, "non-conforming", |_, n, _, _| {
        n.conformance = NodeConformance::Diverges;
        n.default_differs = true;
    });
    f(true, "excludes target", |_, n, _, _| allow(n, &[E0]));
    f(true, "excludes target", |p, n, _, _| {
        p.default_environment_ref = None;
        p.environments.clear();
        allow(n, &[E0]);
    });
    f(true, "unknown-environment", |_, _, _, pop| {
        pop.invalid.template_releases = 1
    });
}

#[test]
fn block_and_watch_cli_parsing_and_duration_bounds() {
    Cli::command().debug_assert();
    for &lc in SandboxLifecycle::all() {
        let dormant = matches!(
            lc,
            SandboxLifecycle::Created | SandboxLifecycle::Suspended | SandboxLifecycle::Stopped
        );
        assert_eq!(is_dormant_non_vm_lifecycle(lc.as_str()), dormant);
    }
    assert!(
        is_dormant_non_vm_lifecycle("deleted") && !is_dormant_non_vm_lifecycle("migrating_future")
    );
    for (raw, exp) in [
        ("0s", Some(Duration::ZERO)),
        ("25ms", Some(Duration::from_millis(25))),
        ("15", Some(Duration::from_secs(15))),
        ("2m", Some(Duration::from_secs(120))),
        ("1h", Some(Duration::from_secs(3600))),
        ("", None),
        ("-5s", None),
        ("abc", None),
    ] {
        assert_eq!(parse_duration(raw).ok(), exp, "raw={raw:?}");
    }
    assert!(
        parse_positive_duration("0s").is_err()
            && parse_positive_duration("10ms").unwrap() == Duration::from_millis(10)
    );
    evacuate::plan::parse_hold_duration("500ms").unwrap_err();
    evacuate::plan::parse_hold_duration("8761h").unwrap_err();
    assert_eq!(
        evacuate::plan::parse_hold_duration("0s").unwrap(),
        Duration::ZERO
    );
    for (raw, ok) in [
        (format!("block --environment {E0} --reason 0-day"), true),
        (
            format!(
                "block --environment {E0} --target {E1} --strand --cordon-lagging --require-legacy-unbound-refused --wait-timeout 0s --poll-interval 10ms --reason 0-day"
            ),
            true,
        ),
        ("block --reason missing-env".into(), false),
        (
            format!("block --environment {E0} --poll-interval 0s --reason x"),
            false,
        ),
        ("evacuate --all-workers --dry-run".into(), true),
        (format!("evacuate --all-workers --node {WORKER_A}"), false),
        ("evacuate --all-workers --lagging-nodes".into(), false),
        ("evacuate --all-workers --gentle --hold 0s".into(), false),
        ("evacuate --all-workers --hold 500ms".into(), false),
        (
            format!(
                "watch-population --environment {E0} --until zero-runnable --include-unattributed --timeout 0s"
            ),
            true,
        ),
    ] {
        assert_eq!(
            upgrade_parses(&raw.split_whitespace().collect::<Vec<_>>()),
            ok,
            "raw={raw:?}"
        );
    }
}
