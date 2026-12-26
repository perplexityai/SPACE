use super::{CliError, lagging::LaggingNodeFenceStatus};
use crate::runtime::tests::{E0, E1, with_server};
use crate::runtime::upgrade::tests::{
    BUILDER_B, CLUSTER_A, E2, WORKER_A, run_args, run_gate_args, run_gate_raw, run_raw,
};
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{
    Json, Router,
    routing::{get, post, put},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::sync::Mutex;
const WORKER_C: &str = "01900000-0000-7000-8000-00000000001c";
const WORKER_D: &str = "01900000-0000-7000-8000-00000000001d";
const DIRECT_W: &str = "01900000-0000-7000-8000-00000000002d";
const CAMPAIGN_1: &str = "01900000-0000-7000-8000-00000000ca01";
const OBS_AT: &str = "2026-10-26T12:00:50Z";
const STALE_AT: &str = "2026-10-26T12:03:10Z";
const HTTP_NOW: &str = "Mon, 26 Oct 2026 12:01:00 GMT";
type SharedMock = Arc<Mutex<BlockMock>>;
fn err_resp(status: StatusCode, msg: &str) -> Response {
    (status, Json(json!({ "error": msg }))).into_response()
}
fn has_fail(r: &Value, needle: &str) -> bool {
    r["gate_failures"]
        .as_array()
        .unwrap()
        .iter()
        .any(|f| f.as_str().unwrap().contains(needle))
}
#[derive(Clone, Default)]
struct MockNode {
    id: &'static str,
    role: &'static str,
    managed_by: &'static str,
    cordoned: Option<bool>,
    drain_phase: Option<&'static str>,
    drain_mode: Option<&'static str>,
    drain_engine: Option<&'static str>,
    drain_info: Option<Value>,
    applied_gen: u64,
    current: bool,
    allowed: Vec<&'static str>,
}
impl MockNode {
    fn worker(id: &'static str, current: bool, applied_gen: u64) -> Self {
        let allowed = if current { vec![E1] } else { vec![E0, E1] };
        Self {
            id,
            role: "worker",
            managed_by: "k8s",
            cordoned: Some(false),
            applied_gen,
            current,
            allowed,
            ..Default::default()
        }
    }
    fn enforced(&self) -> Value {
        json!({"allowed_environment_references": self.allowed, "default_environment_reference": E1, "legacy_unbound_allowed": false, "applied_generation": self.applied_gen})
    }
    fn inv(&self) -> Value {
        json!({"id": self.id, "role": self.role, "managed_by": self.managed_by, "cordoned": self.cordoned, "drain_phase": self.drain_phase, "drain_mode": self.drain_mode, "drain_engine": self.drain_engine, "drain": self.drain_info, "status": {"observed_at": OBS_AT, "stale_after": STALE_AT, "reachable": true, "execution_inventory": {"status": "complete", "policy": self.enforced(), "policy_received_at": OBS_AT}}})
    }
    fn status(&self) -> Value {
        let c = if self.current { "conforms" } else { "diverges" };
        json!({"node_id": self.id, "name": self.id, "role": self.role, "substrate_node_id": null, "status_fresh": true, "policy_received_at": OBS_AT, "enforced": self.enforced(), "applied_generation": self.applied_gen, "applied_current": self.current, "conformance": c})
    }
}
#[derive(Default)]
struct BlockMock {
    e0_state: &'static str,
    generation: u64,
    e0_sbx: usize,
    nodes: Vec<MockNode>,
    reconcile_calls: usize,
    catch_up_a: bool,
    fail_nodes_once: bool,
    stall_scan2: bool,
    scan_calls: usize,
    reallow: bool,
    fail_412: bool,
    switch_cluster_on_412: bool,
    cluster_id: &'static str,
    fail_409_strand: bool,
    fail_500: Option<&'static str>,
    default_env: Option<&'static str>,
    puts: usize,
    cordons: Vec<String>,
    cluster_calls: usize,
    dir_at_state_on_confirm: Option<std::path::PathBuf>,
    put_if_matches: Vec<Option<String>>,
    inspect_journal_on_retry_cluster: Option<std::path::PathBuf>,
    seen_retry_journal: Option<String>,
    promote_e0_to_allowed_on_412: bool,
    campaigns_page2_404: bool,
}
fn block_router(state: SharedMock) -> Router {
    Router::new()
        .route("/admin/api/v1/cluster", get(|State(m): State<SharedMock>| async move {
            let mut g = m.lock().await;
            g.cluster_calls += 1;
            if g.cluster_calls == 2
                && let Some(path) = g.dir_at_state_on_confirm.take()
            {
                let _ = std::fs::create_dir(&path);
            }
            let cid = g.cluster_id;
            if !cid.is_empty()
                && cid != CLUSTER_A
                && let Some(path) = g.inspect_journal_on_retry_cluster.take()
            {
                g.seen_retry_journal = std::fs::read_to_string(&path).ok();
            }
            Json(json!({"id": if cid.is_empty() { CLUSTER_A } else { cid }, "name": "alpha"}))
        }))
        .route("/admin/api/v1/runtime-environments", get(|State(m): State<SharedMock>| async move {
            let g = m.lock().await;
            let def = g.default_env.unwrap_or(E1);
            Json(json!({"generation": g.generation, "default_environment_ref": def, "legacy_unbound_allowed": false, "environments": [{"environment_ref": E0, "state": g.e0_state, "is_default": false}, {"environment_ref": def, "state": "allowed", "is_default": true}]}))
        }))
        .route("/admin/api/v1/runtime-environments/{env}/state", put(|State(m): State<SharedMock>, Path(env): Path<String>, headers: axum::http::HeaderMap| async move {
            let mut g = m.lock().await; g.puts += 1;
            g.put_if_matches.push(headers.get("if-match").and_then(|v| v.to_str().ok()).map(str::to_string));
            if std::mem::take(&mut g.fail_412) {
                g.generation += 1;
                if std::mem::take(&mut g.promote_e0_to_allowed_on_412) { g.e0_state = "allowed"; }
                if std::mem::take(&mut g.switch_cluster_on_412) { g.cluster_id = "01900000-0000-7000-8000-00000000c1b0"; g.e0_state = "allowed"; }
                return err_resp(StatusCode::PRECONDITION_FAILED, "stale");
            }
            if std::mem::take(&mut g.fail_409_strand) { return (StatusCode::CONFLICT, Json(json!({"error": format!("unfinished template campaign {CAMPAIGN_1}; pass strand: true"), "at_risk": {}}))).into_response(); }
            if g.fail_500 == Some(env.as_str()) { return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "ack lost"); }
            (g.e0_state, g.generation) = ("blocked", g.generation + 1);
            let ng = g.generation;
            if g.reallow { g.e0_state = "allowed"; g.generation += 1; } else { for n in &mut g.nodes { if n.applied_gen + 1 == ng { n.current = false; } } }
            Json(json!({"generation": ng, "environment_ref": env, "state": "blocked"})).into_response()
        }))
        .route("/admin/api/v1/runtime-environments/population", get(|State(m): State<SharedMock>| async move {
            let sb = m.lock().await.e0_sbx;
            let (lc, nr, rel) = if sb == 0 { (json!({}), 0, 0) } else { (json!({"started": sb - 1, "failed": 1}), 1, 1) };
            let z = json!({"sandboxes": 0, "sandboxes_by_lifecycle": {}, "template_releases": 0});
            Json(json!({"generation": 4, "unbound": z, "unrecorded": z, "invalid": z, "environments": [{"environment_ref": E0, "state": "deprecated", "is_default": false, "sandboxes": sb, "sandboxes_by_lifecycle": lc, "sandboxes_not_runnable": nr, "template_releases": rel, "template_releases_in_use": rel}]}))
        }))
        .route("/admin/api/v1/runtime-upgrade-campaigns", get(|State(m): State<SharedMock>, Query(q): Query<BTreeMap<String, String>>| async move {
            assert_eq!(q.get("unfinished").map(String::as_str), Some("true"));
            let g = m.lock().await;
            if g.campaigns_page2_404 {
                if q.contains_key("after") {
                    return err_resp(StatusCode::NOT_FOUND, "cursor gone");
                }
                return Json(json!({"campaigns": [{"id": CAMPAIGN_1, "kind": "templates", "from_environment_ref": E0}], "next_after": CAMPAIGN_1})).into_response();
            }
            let c = if g.e0_sbx > 0 { json!([{"id": CAMPAIGN_1, "kind": "templates", "from_environment_ref": E0}]) } else { json!([]) };
            Json(json!({"campaigns": c, "next_after": null})).into_response()
        }))
        .route("/admin/api/v1/nodes", get(|State(m): State<SharedMock>| async move {
            let rows: Vec<Value> = m.lock().await.nodes.iter().map(MockNode::inv).collect();
            ([(header::DATE, HTTP_NOW)], Json(rows)).into_response()
        }))
        .route("/admin/api/v1/runtime-environments/nodes", get(|State(m): State<SharedMock>| async move {
            let stall = {
                let mut g = m.lock().await;
                g.scan_calls += 1;
                if std::mem::take(&mut g.fail_nodes_once) { return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "scan failed"); }
                g.stall_scan2 && g.scan_calls >= 2
            };
            if stall { std::future::pending::<()>().await; }
            let g = m.lock().await;
            let nodes: Vec<Value> = g.nodes.iter().map(MockNode::status).collect();
            Json(json!({"generation": g.generation, "nodes": nodes, "next_after": null})).into_response()
        }))
        .route("/admin/api/v1/nodes:reconcile", post(|State(m): State<SharedMock>, Json(b): Json<Value>| async move {
            assert_eq!(b["facets"], json!(["runtime-provisioning"]));
            let mut g = m.lock().await;
            g.reconcile_calls += 1;
            let gn = g.generation;
            if g.catch_up_a && let Some(w) = g.nodes.iter_mut().find(|n| n.id == WORKER_A) { (w.applied_gen, w.current, w.allowed) = (gn, true, vec![E1]); }
            Json(json!({"nodes_seen": 1, "nodes_queued": 1, "nodes_failed": 0, "nodes": []}))
        }))
        .route("/admin/api/v1/nodes:refresh-status", post(|| async { Json(json!({"refreshed": true, "nodes_seen": 1, "nodes_updated": 1, "nodes_failed": 0})) }))
        .route("/admin/api/v1/nodes/{spec}", post(|State(m): State<SharedMock>, Path(spec): Path<String>| async move {
            let (id, action) = spec.split_once(':').expect("colon action");
            assert_eq!(action, "cordon");
            let mut g = m.lock().await;
            g.cordons.push(id.to_string());
            if let Some(n) = g.nodes.iter_mut().find(|n| n.id == id) { n.cordoned = Some(true); }
            Json(json!({"id": id, "role": "worker", "managed_by": "k8s", "created_at": OBS_AT, "cordoned": true})).into_response()
        }))
        .with_state(state)
}
#[tokio::test]
async fn watch_population_polling_and_timeouts() {
    let polls = Arc::new(AtomicUsize::new(0));
    let (slow_c, pop_in) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (sc, p, pe) = (Arc::clone(&slow_c), Arc::clone(&polls), Arc::clone(&pop_in));
    let app = Router::new()
        .route("/admin/api/v1/cluster", get(move || { let d = sc.load(Ordering::SeqCst); async move { if d { tokio::time::sleep(Duration::from_secs(2)).await; } Json(json!({"id": CLUSTER_A, "name": "alpha"})) } }))
        .route("/admin/api/v1/runtime-environments/population", get(move || {
            let (n, ent) = (p.fetch_add(1, Ordering::SeqCst), Arc::clone(&pe));
            async move {
                if n >= 99 { ent.store(true, Ordering::SeqCst); tokio::time::sleep(Duration::from_secs(2)).await; }
                let (lc, tot, nr) = match n {
                    0 => (json!({"started": 1, "suspended": 3, "failed": 1}), 7, 0),
                    1 => (json!({"deleting": 1, "suspended": 4, "failed": 1}), 6, 1),
                    2 => (json!({"suspended": 5, "failed": 1}), 6, 0),
                    3 => (json!({"suspended": 5, "failed": 1}), 6, 1),
                    _ => (json!({"failed": 1}), 1, 1),
                };
                let (ulc, ut) = if n < 5 { (json!({"started": 1}), 1) } else { (json!({}), 0) };
                let z = json!({"sandboxes": 0, "sandboxes_by_lifecycle": {}, "template_releases": 0});
                let mut envs = vec![json!({"environment_ref": E0, "state": "blocked", "is_default": false, "sandboxes": tot, "sandboxes_by_lifecycle": lc, "sandboxes_not_runnable": nr, "template_releases": 2, "template_releases_in_use": usize::from(n < 4)})];
                if n == 10 {
                    envs.push(json!({"environment_ref": E2, "state": null, "is_default": false, "sandboxes": 1, "sandboxes_by_lifecycle": {"started": 1}, "sandboxes_not_runnable": 0, "template_releases": 0, "template_releases_in_use": 0}));
                }
                Json(json!({"generation": 9, "unrecorded": z, "invalid": z, "environments": envs, "unbound": {"sandboxes": ut, "sandboxes_by_lifecycle": ulc, "sandboxes_not_runnable": 0, "template_releases": 0, "template_releases_in_use": 0}}))
            }
        }));
    with_server(app, |c| async move {
        tokio::time::pause();
        let wp = |x: &str| format!("watch-population --environment {E0} {x}");
        let dry: Value = serde_json::from_str(&run_raw(&c, &wp("--dry-run --json")).await.unwrap()).unwrap();
        assert!(dry["dry_run"] == true && dry["converged"] == false && dry["environments"][0]["active_sandboxes"] == 4);
        let conv: Value = serde_json::from_str(&run_raw(&c, &wp("--poll-interval 1s --timeout 5s --json")).await.unwrap()).unwrap();
        assert!(conv["converged"] == true && conv["polls"] == 3 && conv["environments"][0]["dormant_by_lifecycle"]["failed"] == 1);
        // Final verification poll runs when remaining <= poll_interval (timeout == poll_interval).
        polls.store(2, Ordering::SeqCst);
        let fin: Value = serde_json::from_str(&run_raw(&c, &wp("--poll-interval 1s --timeout 1s --json")).await.unwrap()).unwrap();
        assert!(fin["converged"] == true && fin["polls"] == 2);
        assert!(run_raw(&c, &wp("--until zero-runnable --include-unattributed --poll-interval 1s --timeout 5s")).await.unwrap().contains("CONVERGED"));
        for extra in ["--timeout 1s", "--dry-run --json"] {
            assert!(matches!(run_raw(&c, &format!("watch-population --environment {E1} {extra}")).await.unwrap_err(), CliError::Argument(ref m) if m.contains(E1)));
        }
        // Admitted environment with no policy row converges when its last binding disappears,
        // and waking with <1 poll_interval left (201ms timeout / 200ms interval) still runs the final scan.
        polls.store(10, Ordering::SeqCst);
        let gone: Value = serde_json::from_str(&run_raw(&c, &format!("watch-population --environment {E2} --until zero-runnable --poll-interval 200ms --timeout 201ms --json")).await.unwrap()).unwrap();
        assert!(gone["converged"] == true && gone["polls"] == 2 && gone["environments"][0]["sandboxes"] == 0);
        let d_short = tokio::time::Instant::now() + Duration::from_millis(500);
        assert!(super::lagging::sleep_until_next_poll(d_short, Duration::from_millis(300)).await && tokio::time::Instant::now() >= d_short);
        let d_long = tokio::time::Instant::now() + Duration::from_millis(450);
        assert!(!super::lagging::sleep_until_next_poll(d_long, Duration::from_millis(200)).await);
        polls.store(0, Ordering::SeqCst);
        let (ej, sum) = run_gate_raw(&c, &wp("--timeout 0s --json")).await;
        assert!(sum.contains("timed out") && ej["converged"] == false);
        polls.store(99, Ordering::SeqCst);
        assert!(matches!(run_raw(&c, &wp("--timeout 1s")).await.unwrap_err(), CliError::Transport(ref m) if m.contains("before initial population snapshot completed")) && pop_in.load(Ordering::SeqCst));
        slow_c.store(true, Ordering::SeqCst);
        assert!(matches!(run_raw(&c, &wp("--timeout 1s")).await.unwrap_err(), CliError::Transport(ref m) if m.contains("before initial cluster lookup completed")));
    }).await;
}
#[cfg(unix)]
#[tokio::test]
async fn block_strand_capture_reconcile_cordon_and_failure_guards() {
    let mut wa = MockNode::worker(WORKER_A, true, 4);
    wa.allowed = vec![E0, E1];
    let mock = Arc::new(Mutex::new(BlockMock {
        e0_state: "deprecated",
        generation: 4,
        e0_sbx: 3,
        nodes: vec![wa],
        catch_up_a: true,
        ..Default::default()
    }));
    let dir = tempfile::Builder::new()
        .prefix("space dir ")
        .tempdir()
        .unwrap();
    let sf = dir.path().join("state.json").to_string_lossy().into_owned();
    let dir_path = dir.path().to_path_buf();
    with_server(block_router(Arc::clone(&mock)), |c| async move {
        let blk_argv = |sf_path: &str, extra: &str| {
            let mut argv: Vec<String> = vec!["block".into(), "--environment".into(), E0.into(), "--state-file".into(), sf_path.into()];
            argv.extend(extra.split_whitespace().map(str::to_string));
            argv
        };
        let run_blk = |sf_path: &str, extra: &str| {
            let argv = blk_argv(sf_path, extra);
            let client = &c;
            async move {
                let refs: Vec<&str> = argv.iter().map(String::as_str).collect();
                run_args(client, &refs).await
            }
        };
        let gate_blk = |sf_path: &str, extra: &str| {
            let argv = blk_argv(sf_path, extra);
            let client = &c;
            async move {
                let refs: Vec<&str> = argv.iter().map(String::as_str).collect();
                run_gate_args(client, &refs).await
            }
        };
        let base = format!("--target {E1} --strand --wait-timeout 0s --reason cve --json");
        for bad in ["a".repeat(1025), "é".repeat(1025)] {
            assert!(matches!(run_blk(&sf, &format!("--target {E1} --reason {bad} --dry-run")).await.unwrap_err(), CliError::Argument(ref m) if m.contains("1024")) && !std::path::Path::new(&sf).exists());
        }
        let ok_1024 = "é".repeat(1024);
        let (dry, _) = gate_blk(&sf, &format!("--target {E1} --reason {ok_1024} --dry-run --json")).await;
        assert!(dry["contained"] == false && dry["environments"][0]["outcome"] == "requires_strand" && mock.lock().await.puts == 0 && !std::path::Path::new(&sf).exists());
        // store.save failure surfaces explicit operator inspection guidance before any remote PUT.
        {
            let fail_dir = dir_path.join("fail state");
            std::fs::create_dir(&fail_dir).unwrap();
            let fail_sf = fail_dir.join("state.json");
            let fail_sf_str = fail_sf.to_string_lossy().into_owned();
            { let mut g = mock.lock().await; g.cluster_calls = 0; g.dir_at_state_on_confirm = Some(fail_sf.clone()); }
            let save_err = run_blk(&fail_sf_str, &base).await.unwrap_err();
            let _ = std::fs::remove_dir(&fail_sf);
            assert!(matches!(save_err, CliError::Transport(ref m) if m.contains("inspect the saved state file before retrying or restoring")) && mock.lock().await.puts == 0);
        }
        { let mut g = mock.lock().await; (g.fail_500, g.nodes[0].applied_gen, g.nodes[0].current) = (Some(E0), 3, false); }
        let s500 = gate_blk(&sf, &format!("--cordon-lagging {base}")).await.0;
        assert!(has_fail(&s500, "write outcome unconfirmed") && !s500["nodes"]["lagging_nodes"].as_array().unwrap().is_empty() && mock.lock().await.cordons.is_empty());
        { let mut g = mock.lock().await; (g.fail_500, g.nodes[0].applied_gen, g.nodes[0].current, g.fail_412, g.switch_cluster_on_412) = (None, 4, true, true, true); }
        assert!(matches!(run_blk(&sf, &base).await.unwrap_err(), CliError::Decode(ref m) if m.contains("cluster identity changed")));
        { let mut g = mock.lock().await; (g.cluster_id, g.e0_state, g.generation, g.fail_412, g.switch_cluster_on_412, g.inspect_journal_on_retry_cluster, g.seen_retry_journal) = (CLUSTER_A, "deprecated", 4, true, true, Some(std::path::PathBuf::from(&sf)), None); }
        std::fs::remove_file(&sf).unwrap();
        assert!(matches!(run_blk(&sf, &base).await.unwrap_err(), CliError::Decode(ref m) if m.contains("cluster identity changed")));
        let pre_cleanup: Value = serde_json::from_str(mock.lock().await.seen_retry_journal.as_deref().expect("journal readable on retry")).unwrap();
        assert_eq!(pre_cleanup["baseline_policy"]["generation"], 4);
        assert_eq!(pre_cleanup["baseline_policy"]["environments"].as_array().unwrap().iter().find(|e| e["environment_ref"] == E0).unwrap()["state"], "deprecated");
        assert!(!std::path::Path::new(&sf).exists());
        { let mut g = mock.lock().await; (g.cluster_id, g.e0_state, g.generation, g.fail_412, g.promote_e0_to_allowed_on_412) = (CLUSTER_A, "deprecated", 6, true, true); g.put_if_matches.clear(); }
        assert!(run_blk(&sf, &format!("--target {E1} --strand --wait-timeout 500ms --poll-interval 10ms --reason cve")).await.unwrap().contains("CONTAINED") && mock.lock().await.reconcile_calls >= 1);
        assert_eq!(mock.lock().await.put_if_matches, vec![Some("6".into()), Some("7".into())]);
        let refreshed: Value = serde_json::from_str(&std::fs::read_to_string(&sf).unwrap()).unwrap();
        assert_eq!(refreshed["baseline_policy"]["generation"], 7);
        assert_eq!(refreshed["baseline_policy"]["environments"].as_array().unwrap().iter().find(|e| e["environment_ref"] == E0).unwrap()["state"], "allowed");
        { let mut g = mock.lock().await; g.campaigns_page2_404 = true; }
        assert!(matches!(run_blk(&sf, &format!("--dry-run {base}")).await.unwrap_err(), CliError::Api { status: 404, .. }));
        mock.lock().await.campaigns_page2_404 = false;
        { let mut g = mock.lock().await; g.e0_state = "deprecated"; g.fail_nodes_once = true; }
        let se = gate_blk(&sf, &base).await.0;
        assert!(se["live_policy_available"] == false && se["policy_generation"].is_null() && se["default_environment_ref"].is_null());
        {
            let mut g = mock.lock().await;
            g.catch_up_a = false;
            (g.nodes[0].applied_gen, g.nodes[0].current, g.nodes[0].allowed, g.nodes[0].drain_phase, g.nodes[0].drain_engine) = (4, false, vec![E0, E1], Some("draining"), Some("v2"));
            let (mut b, mut cc, mut d) = (MockNode::worker(BUILDER_B, false, 4), MockNode::worker(WORKER_C, false, 4), MockNode::worker(DIRECT_W, false, 4));
            (b.role, cc.drain_engine, cc.drain_mode, d.managed_by) = ("builder", Some("v99"), Some("future"), "space");
            g.nodes.extend([b, cc, d, MockNode::worker(WORKER_D, false, 4)]);
        }
        let find = |v: &Value, id: &str| v["nodes"]["lagging_nodes"].as_array().unwrap().iter().find(|n| n["node_id"] == id).unwrap().clone();
        let fence_check = gate_blk(&sf, "--wait-timeout 0s --reason r --json").await.0;
        assert!(find(&fence_check, WORKER_D)["fence_status"] == LaggingNodeFenceStatus::UnfencedDrainSupported.as_str() && find(&fence_check, WORKER_D)["fence_gap"].as_str().unwrap().contains("drain-node"));
        assert!(find(&fence_check, WORKER_C)["fence_status"] == LaggingNodeFenceStatus::UnfencedUnknown.as_str() && find(&fence_check, WORKER_C)["fence_gap"].is_string());
        let lag = gate_blk(&sf, "--cordon-lagging --wait-timeout 0s --reason r --json").await.0;
        assert!(find(&lag, WORKER_D)["fence_status"] == LaggingNodeFenceStatus::CordonedOnly.as_str() && find(&lag, WORKER_D)["cordoned"] == true && mock.lock().await.cordons.iter().any(|id| id == WORKER_D));
        mock.lock().await.nodes[0].drain_info = Some(json!({"generation": 1, "cancelling": false, "fenced": false, "reported_at": OBS_AT, "evacuated_total": [], "evacuated": [], "pending": [{"sandbox_id": "s1", "wait": "hold", "running": true}], "blocked": []}));
        let held = find(&gate_blk(&sf, "--wait-timeout 0s --reason r --json").await.0, WORKER_A);
        assert!(held["fence_status"] == LaggingNodeFenceStatus::V2DrainSealedHolding.as_str() && held["fence_gap"].is_string());
        // Controlled-time final verification scan: completed final scan cordons; stalled final scan does not.
        tokio::time::pause();
        { let mut g = mock.lock().await; g.cordons.clear(); g.nodes.truncate(1); (g.nodes[0].cordoned, g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].drain_info, g.scan_calls, g.stall_scan2) = (Some(false), None, None, None, 0, false); }
        let fast_lag = gate_blk(&sf, "--cordon-lagging --wait-timeout 1s --poll-interval 1s --reason fl --json").await.0;
        assert!(find(&fast_lag, WORKER_A)["cordoned"] == true && mock.lock().await.scan_calls == 2 && mock.lock().await.cordons.iter().any(|id| id == WORKER_A));
        { let mut g = mock.lock().await; g.cordons.clear(); (g.nodes[0].cordoned, g.scan_calls, g.stall_scan2) = (Some(false), 0, true); }
        assert!(has_fail(&gate_blk(&sf, "--cordon-lagging --wait-timeout 1s --poll-interval 1s --reason to --json").await.0, "no cordon requests sent") && mock.lock().await.scan_calls == 2 && mock.lock().await.cordons.is_empty());
        { let mut g = mock.lock().await; g.cordons.clear(); (g.nodes[0].cordoned, g.scan_calls, g.stall_scan2) = (Some(false), 0, true); }
        assert!(has_fail(&gate_blk(&sf, "--cordon-lagging --wait-timeout 1s --poll-interval 200ms --reason to2 --json").await.0, "no cordon requests sent") && mock.lock().await.scan_calls == 2 && mock.lock().await.cordons.is_empty());
        tokio::time::resume();
        { let mut g = mock.lock().await; (g.stall_scan2, g.e0_state, g.reallow) = (false, "deprecated", true); g.cordons.clear(); }
        let ra = gate_blk(&sf, &format!("--cordon-lagging {base}")).await.0;
        assert!(has_fail(&ra, "expected `blocked`") && !ra["nodes"]["lagging_nodes"].as_array().unwrap().is_empty() && mock.lock().await.cordons.is_empty());
        { let mut g = mock.lock().await; (g.reallow, g.e0_state, g.e0_sbx, g.fail_409_strand) = (false, "deprecated", 0, true); }
        let sf2 = dir_path.join("state strand.json").to_string_lossy().into_owned();
        let s409: Value = serde_json::from_str(&run_blk(&sf2, "--wait-timeout 0s --reason r --report-only --json").await.unwrap()).unwrap();
        assert!(s409["environments"][0]["outcome"] == "requires_strand" && s409["environments"][0]["error"].as_str().unwrap().contains(CAMPAIGN_1) && !std::path::Path::new(&sf2).exists());
        { let mut g = mock.lock().await; (g.e0_state, g.fail_500) = ("deprecated", Some(E2)); g.cordons.clear(); g.nodes[0].cordoned = Some(false); }
        let u500 = gate_blk(&sf, &format!("--environment {E2} --cordon-lagging {base}")).await.0;
        assert!(u500["environments"][1]["outcome"] == "failed" && u500["warnings"].as_array().unwrap().iter().any(|w| w.as_str().unwrap().contains("observed live policy")) && !has_fail(&u500, "another policy write") && mock.lock().await.cordons.iter().any(|id| id == WORKER_A));
        let puts_before = { let mut g = mock.lock().await; (g.e0_state, g.fail_500, g.default_env) = ("deprecated", None, Some(E2)); g.puts };
        assert!(matches!(run_blk(&sf, "--wait-timeout 0s --reason r").await.unwrap_err(), CliError::Argument(_)) && mock.lock().await.puts == puts_before);
        mock.lock().await.default_env = None;
        assert!(run_blk(&sf, "--wait-timeout 0s --reason r --report-only --json").await.is_ok() && mock.lock().await.puts == puts_before + 1);
    }).await;
}
