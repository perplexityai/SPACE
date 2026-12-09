use std::{ffi::OsStr, path::Path, time::Duration};

use axum::{
    Json, Router,
    http::{Method, StatusCode, Uri},
    response::IntoResponse,
    routing::any,
};
use pplx_space_execution_spec::EnvironmentReference;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    DrillCtx, DrillState, PendingDrillSeedBuild, RuntimeUpgradeDrillArgs, cluster_drill_path_with,
    is_drill_marker, parse_op_ids,
    seed::{normalize_digest, settle_pending_seed_build},
    support::{idem_is_fresh, resolve_events_url, validate_data_plane_origin},
};
use crate::{
    admin_client::AdminClient,
    runtime::upgrade::state::{ClusterIdentity, StateFileError, UpgradeState, UpgradeStateStore},
};

fn test_cluster(id: Uuid) -> ClusterIdentity {
    ClusterIdentity {
        id,
        name: "drill-test".into(),
    }
}

fn test_args(env: EnvironmentReference) -> RuntimeUpgradeDrillArgs {
    RuntimeUpgradeDrillArgs {
        environment: env,
        drill_template: None,
        data_plane_url: None,
        expected_kernel_prefix: None,
        require_cross_node: false,
        build_timeout: Duration::from_secs(10),
        operation_timeout: Duration::from_secs(5),
        poll_interval: Duration::from_millis(10),
        state_file: None,
        dry_run: false,
        cleanup_only: true,
        uncordon_nodes: false,
        clear_pending: false,
        json: false,
    }
}

#[test]
fn drill_state_summary_marker_fallback_and_lock_coordination() {
    let cid = Uuid::now_v7();
    let dir = tempfile::tempdir().expect("tempdir");
    let sf_drill = dir.path().join("drill.json");
    let sf_other = dir.path().join("other.json");

    // Custom --state-file falls back to a sibling `<cluster_id>.drill` marker
    // when XDG_STATE_HOME and HOME are both unset, while default mode still errors.
    assert_eq!(
        cluster_drill_path_with(cid, &sf_drill, true, None, None).unwrap(),
        dir.path().join(format!("{cid}.drill"))
    );
    assert!(matches!(
        cluster_drill_path_with(cid, &sf_drill, false, None, None),
        Err(StateFileError::NoStateDirectory)
    ));
    let fallback_marker = dir.path().join(format!("{cid}.drill"));
    assert!(is_drill_marker((
        &fallback_marker,
        fallback_marker.file_name().unwrap(),
        None,
        None,
    )));
    assert!(!is_drill_marker((
        Path::new("/tmp/custom.drill"),
        OsStr::new("custom.drill"),
        None,
        None,
    )));

    // Active drill state blocks another store for the same cluster until cleared.
    let mut drill_store =
        UpgradeStateStore::new(Some(&sf_drill), test_cluster(cid), false).unwrap();
    drill_store.hold_drill_locks().unwrap();
    let mut st = UpgradeState::new(&test_cluster(cid));
    assert!(st.drill.is_empty());
    assert!(st.drill.summary_line().is_none());
    st.drill.sandbox_ids.push("sbx-1".into());
    assert_eq!(
        st.drill.summary_line().as_deref(),
        Some("1 probe sandbox(es)")
    );
    assert!(matches!(
        st.ensure_no_active_drill(&sf_drill),
        Err(StateFileError::ActiveCleanupPending { .. })
    ));
    drill_store.save(&st, None).unwrap();
    drop(drill_store);

    let mut other_store =
        UpgradeStateStore::new(Some(&sf_other), test_cluster(cid), false).unwrap();
    assert!(matches!(
        other_store.hold_lock_no_drill(),
        Err(StateFileError::ActiveCleanupPending { .. })
    ));

    // Clearing drill state removes the cluster marker and unblocks non-drill commands.
    let mut drill_store =
        UpgradeStateStore::new(Some(&sf_drill), test_cluster(cid), false).unwrap();
    drill_store.hold_drill_locks().unwrap();
    st.drill = DrillState::default();
    drill_store.save(&st, None).unwrap();
    drop(drill_store);

    other_store.hold_lock_no_drill().unwrap();
}

#[test]
fn support_url_digest_op_id_and_idempotency_helpers() {
    assert_eq!(normalize_digest("sha256:AbCd"), "abcd");
    assert_eq!(normalize_digest("DEADbeef"), "deadbeef");

    validate_data_plane_origin("https://dp.example.test").unwrap();
    validate_data_plane_origin("http://127.0.0.1:8080").unwrap();
    validate_data_plane_origin("http://dp.example.test").unwrap_err();
    validate_data_plane_origin("https://user:pass@dp.example.test").unwrap_err();
    validate_data_plane_origin("https://dp.example.test/path?q=1").unwrap_err();

    let resolved = resolve_events_url(
        "/v1/sandboxes/sbx-1/events?cursor=0",
        Some("http://127.0.0.1:9000"),
        "http://127.0.0.1:8080",
    )
    .unwrap();
    assert_eq!(
        resolved.as_str(),
        "http://127.0.0.1:9000/v1/sandboxes/sbx-1/events?cursor=0"
    );
    resolve_events_url(
        "http://remote.example.test/events",
        None,
        "https://cp.example.test",
    )
    .unwrap_err();

    assert_eq!(
        parse_op_ids(r#"{"sandbox_id":"sbx-1","operation_id":"op-1"}"#, "create").unwrap(),
        ("sbx-1".into(), "op-1".into())
    );
    parse_op_ids(r#"{"sandbox_id":""}"#, "create").unwrap_err();

    let fresh = Uuid::now_v7().to_string();
    assert!(idem_is_fresh(&fresh));
    assert!(!idem_is_fresh("not-a-uuid"));
}

#[tokio::test]
async fn settle_pending_seed_build_recovers_job_id_from_non_retryable_409() {
    let cid = Uuid::now_v7();
    let job_id = Uuid::now_v7();
    let rel_id = Uuid::now_v7();
    let hash = "1111111111111111111111111111111111111111111111111111111111111111";

    let app = Router::new().fallback(any(move |method: Method, uri: Uri| async move {
        let path = uri.path();
        if method == Method::POST && path.ends_with("/system-templates/code-runtime/builds") {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "message": "idempotency key was already used with a different request",
                    "retryable": false
                })),
            )
                .into_response();
        }
        if method == Method::POST && path.ends_with("/system-templates/seed/builds") {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "message": "outcome unknown",
                    "retryable": false,
                    "details": [{ "key": "job_id", "value": job_id.to_string() }]
                })),
            )
                .into_response();
        }
        if method == Method::GET && path.ends_with(&format!("/templates/seed/builds/{job_id}")) {
            return (
                StatusCode::OK,
                Json(json!({
                    "job_id": job_id.to_string(),
                    "template_name": "seed",
                    "state": "succeeded",
                    "content_hash": format!("sha256:{hash}")
                })),
            )
                .into_response();
        }
        if method == Method::GET && path.ends_with("/template-releases") {
            return (
                StatusCode::OK,
                Json(Value::Array(vec![json!({
                    "id": rel_id.to_string(),
                    "template_name": "seed",
                    "content_hash": format!("sha256:{hash}"),
                    "runtime": "fc",
                    "tags": []
                })])),
            )
                .into_response();
        }
        (
            StatusCode::NOT_FOUND,
            Json(json!({ "message": "not found" })),
        )
            .into_response()
    }));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let client = AdminClient::new(&format!("http://{addr}"), "test-token").unwrap();
    let dir = tempfile::tempdir().unwrap();
    let sf = dir.path().join("drill.json");
    let mut store = UpgradeStateStore::new(Some(&sf), test_cluster(cid), false).unwrap();
    store.hold_drill_locks().unwrap();
    let env: EnvironmentReference =
        "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            .parse()
            .unwrap();
    let mut state = UpgradeState::new(&test_cluster(cid));
    state.drill.pending_seed_build = Some(PendingDrillSeedBuild::new(
        Uuid::now_v7().to_string(),
        env,
        Some(Vec::new()),
    ));
    store.save(&state, None).unwrap();

    let args = test_args(env);
    let mut ctx = DrillCtx {
        client: &client,
        store: &store,
        state: &mut state,
        args: &args,
        allow_clear: false,
        cleared_pending: false,
        live_cordoned: None,
    };
    settle_pending_seed_build(&mut ctx).await.unwrap();

    assert!(ctx.state.drill.pending_seed_build.is_none());
    assert_eq!(ctx.state.drill.ephemeral_release_ids, vec![rel_id]);
    server.abort();
}
