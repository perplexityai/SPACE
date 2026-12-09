use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use crate::runtime::{
    tests::{E0, E1, with_server},
    upgrade::tests::{BUILDER_B, CLUSTER_A, WORKER_A, run_gate_raw, run_raw},
};

const WORKER_D: &str = "01900000-0000-7000-8000-00000000001d";
const OBS_AT: &str = "2026-10-26T12:00:50Z";
const STALE_AT: &str = "2026-10-26T12:03:10Z";
const HTTP_NOW: &str = "Mon, 26 Oct 2026 12:01:00 GMT";

type SharedMock = Arc<Mutex<EvacMock>>;

fn err_resp(status: StatusCode, msg: &str, code: Option<&str>) -> Response {
    let body = code.map_or_else(
        || json!({"error": msg}),
        |c| json!({"error": msg, "code": c}),
    );
    (status, Json(body)).into_response()
}

#[derive(Clone)]
struct EvacNode {
    id: &'static str,
    name: &'static str,
    role: &'static str,
    cordoned: Option<bool>,
    drain_phase: Option<&'static str>,
    drain_mode: Option<&'static str>,
    drain_engine: Option<&'static str>,
    terminate_decrement_capacity: bool,
}

impl EvacNode {
    fn worker(id: &'static str, name: &'static str) -> Self {
        Self {
            id,
            name,
            role: "worker",
            cordoned: Some(false),
            drain_phase: None,
            drain_mode: None,
            drain_engine: None,
            terminate_decrement_capacity: false,
        }
    }

    fn inv(&self) -> Value {
        json!({
            "id": self.id, "name": self.name, "k8s_node_name": format!("k8s-{}", self.name),
            "role": self.role, "managed_by": "k8s", "cordoned": self.cordoned,
            "drain_phase": self.drain_phase, "drain_mode": self.drain_mode,
            "drain_engine": self.drain_engine,
            "terminate_decrement_capacity": self.terminate_decrement_capacity,
            "status": {
                "observed_at": OBS_AT, "stale_after": STALE_AT, "reachable": true,
                "execution_inventory": {
                    "status": "complete",
                    "policy": {"allowed_environment_references": [E1], "default_environment_reference": E1, "legacy_unbound_allowed": false, "applied_generation": 6},
                    "policy_received_at": OBS_AT,
                },
            },
        })
    }
}

#[derive(Default)]
struct EvacMock {
    e0_state: &'static str,
    generation: u64,
    nodes: Vec<EvacNode>,
    advance_drains_on_poll: bool,
    undrain_a_on_nodes_call: Option<usize>,
    undrain_a_on_cordon_d: bool,
    reallow_e0_on_nodes_call: Option<usize>,
    uncordon_d_on_nodes_call: Option<usize>,
    drain_returns_replacing: bool,
    v2_only: bool,
    fail_d_drain_409: bool,
    cordon_returns_gentle_v1: bool,
    cordon_returns_replacing: bool,
    lag_cordon_reflector: bool,
    nodes_calls: usize,
    drain_calls: Vec<(String, Value)>,
    cordon_calls: Vec<String>,
}

fn evac_router(state: SharedMock) -> Router {
    Router::new()
        .route("/admin/api/v1/cluster", get(|| async { Json(json!({"id": CLUSTER_A, "name": "alpha"})) }))
        .route("/admin/api/v1/runtime-environments", get(|State(m): State<SharedMock>| async move {
            let g = m.lock().await;
            Json(json!({
                "generation": g.generation, "default_environment_ref": E1, "legacy_unbound_allowed": false,
                "environments": [
                    {"environment_ref": E0, "state": g.e0_state, "is_default": false},
                    {"environment_ref": E1, "state": "allowed", "is_default": true},
                ],
            }))
        }))
        .route("/admin/api/v1/nodes", get(|State(m): State<SharedMock>| async move {
            let mut g = m.lock().await;
            g.nodes_calls += 1;
            let call = g.nodes_calls;
            if g.advance_drains_on_poll && (!g.drain_calls.is_empty() || call >= 3) {
                for n in &mut g.nodes {
                    if n.drain_phase == Some("draining") {
                        n.drain_phase = Some("drained");
                    }
                }
            }
            if g.undrain_a_on_nodes_call == Some(call)
                && let Some(a) = g.nodes.iter_mut().find(|n| n.id == WORKER_A)
            {
                a.drain_phase = None;
            }
            if g.reallow_e0_on_nodes_call == Some(call) {
                g.e0_state = "allowed";
                g.generation += 1;
            }
            if g.uncordon_d_on_nodes_call == Some(call)
                && let Some(d) = g.nodes.iter_mut().find(|n| n.id == WORKER_D)
            {
                d.cordoned = Some(false);
            }
            let rows: Vec<Value> = g.nodes.iter().map(EvacNode::inv).collect();
            ([(header::DATE, HTTP_NOW)], Json(rows)).into_response()
        }))
        .route("/admin/api/v1/nodes/{spec}", post(|State(m): State<SharedMock>, Path(spec): Path<String>, body: axum::body::Bytes| async move {
            let (id, action) = spec.split_once(':').expect("colon action");
            let mut g = m.lock().await;
            match action {
                "cordon" => {
                    g.cordon_calls.push(id.to_string());
                    if g.undrain_a_on_cordon_d && id == WORKER_D
                        && let Some(a) = g.nodes.iter_mut().find(|n| n.id == WORKER_A)
                    {
                        a.drain_phase = None;
                    }
                    let lag = g.lag_cordon_reflector;
                    let gentle_v1 = std::mem::take(&mut g.cordon_returns_gentle_v1);
                    let replacing = std::mem::take(&mut g.cordon_returns_replacing);
                    let mut phase = None;
                    let mut dec = false;
                    let mut mode = Some("forced");
                    if let Some(n) = g.nodes.iter_mut().find(|n| n.id == id) {
                        if !lag { n.cordoned = Some(true); }
                        phase = n.drain_phase;
                        dec = n.terminate_decrement_capacity;
                        mode = n.drain_mode;
                    }
                    if gentle_v1 {
                        phase = Some("draining");
                        mode = Some("gentle");
                    }
                    if replacing { dec = false; }
                    Json(json!({
                        "id": id, "role": "worker", "managed_by": "k8s", "created_at": OBS_AT,
                        "cordoned": true, "drain_phase": phase, "drain_mode": mode,
                        "drain_engine": "v1", "terminate_decrement_capacity": dec,
                    })).into_response()
                }
                "drain" => {
                    let parsed: Value = serde_json::from_slice(&body).unwrap();
                    if g.v2_only && parsed.get("engine") != Some(&json!("v2")) {
                        return err_resp(StatusCode::CONFLICT, "v1 refused", Some("drain_v1_refused_while_v2_enabled"));
                    }
                    if g.fail_d_drain_409 && id == WORKER_D {
                        return err_resp(StatusCode::CONFLICT, "heartbeat stale", None);
                    }
                    let mut dec = parsed.get("replace_after_terminate") == Some(&json!(false));
                    if std::mem::take(&mut g.drain_returns_replacing) {
                        dec = false;
                    }
                    let eng = parsed.get("engine").and_then(Value::as_str).unwrap_or("v1");
                    let mode = parsed.get("mode").and_then(Value::as_str).unwrap_or("forced");
                    g.drain_calls.push((id.to_string(), parsed.clone()));
                    if let Some(n) = g.nodes.iter_mut().find(|n| n.id == id) {
                        n.drain_phase = Some("draining");
                        n.drain_mode = Some(if mode == "gentle" { "gentle" } else { "forced" });
                        n.drain_engine = Some(if eng == "v2" { "v2" } else { "v1" });
                        n.terminate_decrement_capacity = dec;
                    }
                    Json(json!({
                        "id": id, "role": "worker", "managed_by": "k8s", "created_at": OBS_AT,
                        "drain_phase": "draining", "drain_engine": eng, "drain_mode": mode,
                        "terminate_decrement_capacity": dec,
                    })).into_response()
                }
                other => panic!("unexpected action {other}"),
            }
        }))
        .with_state(state)
}

#[tokio::test]
async fn evacuate_dry_run_gate_v2_fallback_and_cordon_intent() {
    let mut a = EvacNode::worker(WORKER_A, "worker-a");
    a.drain_phase = Some("draining");
    a.drain_mode = Some("forced");
    a.cordoned = Some(false);
    let mut d = EvacNode::worker(WORKER_D, "worker-d");
    d.cordoned = Some(true);
    let mock = Arc::new(Mutex::new(EvacMock {
        e0_state: "allowed",
        generation: 6,
        nodes: vec![a, d],
        ..Default::default()
    }));

    with_server(evac_router(Arc::clone(&mock)), |c| async move {
        // Dry run with unblocked env fails gates (BLOCKED BY GATES) while keeping plan & zero writes.
        let (dry, _) = run_gate_raw(
            &c,
            &format!("evacuate --all-workers --environment {E0} --dry-run --json"),
        )
        .await;
        assert!(dry["evacuated"] == false && dry["nodes"].as_array().unwrap().len() == 2);
        assert!(
            mock.lock().await.drain_calls.is_empty() && mock.lock().await.cordon_calls.is_empty()
        );
        let dry_ro = run_raw(
            &c,
            &format!("evacuate --all-workers --environment {E0} --dry-run --report-only"),
        )
        .await
        .unwrap();
        assert!(dry_ro.contains("BLOCKED BY GATES"));

        // Cordon repair rejects a `:cordon` response that returned a gentle v1 drain instead of forced.
        {
            let mut g = mock.lock().await;
            g.e0_state = "blocked";
            g.cordon_returns_gentle_v1 = true;
        }
        let (rep_err, _) = run_gate_raw(
            &c,
            &format!("evacuate --node {WORKER_A} --environment {E0} --json"),
        )
        .await;
        assert_eq!(rep_err["nodes"][0]["outcome"], "failed");
        assert!(
            rep_err["nodes"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("gentle")
        );

        // `--no-replace-after-terminate` rejects a replacing drain returned by `:cordon`.
        {
            let mut g = mock.lock().await;
            g.nodes[0].drain_phase = Some("drained");
            g.nodes[0].cordoned = Some(false);
            g.nodes[0].terminate_decrement_capacity = true;
            g.cordon_returns_replacing = true;
        }
        let (nr_err, _) = run_gate_raw(
            &c,
            &format!(
                "evacuate --node {WORKER_A} --no-replace-after-terminate --environment {E0} --json"
            ),
        )
        .await;
        assert_eq!(nr_err["nodes"][0]["outcome"], "failed");
        assert!(
            nr_err["nodes"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("replace_after_terminate")
        );

        // v1-refused-while-v2-enabled retries as v2, and `--cordon-fallback` cordons on 409.
        {
            let mut g = mock.lock().await;
            g.nodes[0].drain_phase = None;
            g.nodes[0].cordoned = Some(true);
            g.v2_only = true;
            g.fail_d_drain_409 = true;
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (fb, _) = run_gate_raw(
            &c,
            &format!("evacuate --all-workers --cordon-fallback --environment {E0} --json"),
        )
        .await;
        assert!(
            fb["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|n| n["node_id"] == WORKER_A
                    && n["engine"] == "v2"
                    && n["outcome"] == "started_drain")
        );
        assert!(
            mock.lock()
                .await
                .drain_calls
                .iter()
                .any(|(id, body)| id == WORKER_A
                    && body["engine"] == "v2"
                    && body["hold_seconds"] == 0)
        );
        assert!(
            fb["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|n| n["node_id"] == WORKER_D && n["outcome"] == "cordoned_fallback")
        );

        // `:drain` echoing `terminate_decrement_capacity=false` fails `--no-replace-after-terminate`.
        {
            let mut g = mock.lock().await;
            g.v2_only = false;
            g.fail_d_drain_409 = false;
            g.nodes[0].drain_phase = None;
            g.nodes[0].drain_engine = None;
            g.nodes[0].drain_mode = None;
            g.drain_returns_replacing = true;
        }
        let (dr_rep, _) = run_gate_raw(
            &c,
            &format!(
                "evacuate --node {WORKER_A} --no-replace-after-terminate --environment {E0} --json"
            ),
        )
        .await;
        assert_eq!(dr_rep["nodes"][0]["outcome"], "failed");
        assert!(
            dr_rep["nodes"][0]["detail"]
                .as_str()
                .unwrap()
                .contains("replace_after_terminate")
        );
    })
    .await;
}

#[tokio::test]
async fn evacuate_multiwave_barriers_recheck_and_post_wave_policy() {
    let mut b = EvacNode::worker(BUILDER_B, "builder-b");
    b.role = "builder";
    let mut a = EvacNode::worker(WORKER_A, "worker-a");
    a.cordoned = Some(true);
    let mut d = EvacNode::worker(WORKER_D, "worker-d");
    d.cordoned = Some(true);
    let mock = Arc::new(Mutex::new(EvacMock {
        e0_state: "blocked",
        generation: 6,
        nodes: vec![b, a, d],
        ..Default::default()
    }));

    with_server(evac_router(Arc::clone(&mock)), |c| async move {
        // Without `--wait-timeout`, an ineligible builder in wave 1 stops wave 2 from draining WORKER_A.
        let (inel, _) = run_gate_raw(&c, &format!("evacuate --node {BUILDER_B} --node {WORKER_A} --max-parallel 1 --environment {E0} --json")).await;
        assert_eq!(inel["waves"], 1);
        assert!(mock.lock().await.drain_calls.is_empty());

        // With `--wait-timeout`, clearing WORKER_A before wave 2's pre-wave inventory stops wave 2 before any drain POST.
        {
            let mut g = mock.lock().await;
            g.nodes.retain(|n| n.role == "worker");
            g.advance_drains_on_poll = true;
            // Call 1: initial target selection; Call 2: pre-wave 1; Call 3: wave 1 wait poll; Call 4: pre-wave 2 (undrain A).
            g.undrain_a_on_nodes_call = Some(4);
            g.nodes_calls = 0;
            g.drain_calls.clear();
        }
        let (reg, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --max-parallel 1 --wait-timeout 500ms --poll-interval 10ms --environment {E0} --json")).await;
        assert_eq!(reg["waves"], 1);
        assert_eq!(mock.lock().await.drain_calls.len(), 1);
        assert_eq!(mock.lock().await.drain_calls[0].0, WORKER_A);

        // Between-wave containment change stops wave 2 before any drain or `:cordon` POST.
        // Call 1: initial selection; Call 2: pre-wave 1; Call 3: pre-wave 2 (re-allow E0).
        {
            let mut g = mock.lock().await;
            g.undrain_a_on_nodes_call = None;
            g.advance_drains_on_poll = true;
            g.reallow_e0_on_nodes_call = Some(3);
            g.uncordon_d_on_nodes_call = None;
            g.nodes_calls = 0;
            g.nodes[0].drain_phase = Some("drained");
            g.nodes[0].cordoned = Some(false);
            g.nodes[1].drain_phase = None;
            g.nodes[1].cordoned = Some(true);
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (bw, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_D} --node {WORKER_A} --max-parallel 1 --environment {E0} --json")).await;
        assert_eq!(bw["waves"], 1);
        assert!(bw["evacuated"] == false && mock.lock().await.drain_calls.len() == 1 && mock.lock().await.cordon_calls.is_empty());

        // Post-wave reconciliation verifies containment BEFORE any `:cordon` repair POST.
        // Call 1: initial selection; Call 2: pre-wave 1; Call 3: pre-wave 2; Call 4: post-wave refresh.
        {
            let mut g = mock.lock().await;
            g.e0_state = "blocked";
            g.undrain_a_on_nodes_call = None;
            g.advance_drains_on_poll = true;
            g.reallow_e0_on_nodes_call = Some(4);
            g.uncordon_d_on_nodes_call = Some(4);
            g.nodes_calls = 0;
            g.nodes[0].drain_phase = None;
            g.nodes[0].drain_engine = None;
            g.nodes[0].drain_mode = None;
            g.nodes[0].cordoned = Some(true);
            g.nodes[1].drain_phase = None;
            g.nodes[1].drain_engine = None;
            g.nodes[1].drain_mode = None;
            g.nodes[1].cordoned = Some(true);
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (pw, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_D} --node {WORKER_A} --max-parallel 1 --environment {E0} --json")).await;
        assert_eq!(pw["waves"], 2);
        assert_eq!(pw["selected_nodes"], 2);
        assert!(pw["evacuated"] == false && mock.lock().await.cordon_calls.is_empty());

        // Whole-wave read-only recheck inside `wait_for_wave_drains` after `:cordon` repair
        // catches WORKER_A undrained while WORKER_D's wait-time `:cordon` is in flight.
        // Call 1: selection; Call 2: pre-wave 1 (both cordoned, A draining -> no dispatch repair);
        // Call 3: first wait poll (A reaches drained, D uncordoned -> wait repairs D, undrains A);
        // Call 4: post-repair read-only recheck catches A's cleared drain_phase.
        {
            let mut g = mock.lock().await;
            g.reallow_e0_on_nodes_call = None;
            g.uncordon_d_on_nodes_call = Some(3);
            g.nodes_calls = 0;
            g.e0_state = "blocked";
            g.advance_drains_on_poll = true;
            g.nodes[0].drain_engine = Some("v2");
            g.nodes[0].drain_phase = Some("draining");
            g.nodes[0].drain_mode = None;
            g.nodes[0].cordoned = Some(true);
            g.nodes[1].drain_engine = Some("v2");
            g.nodes[1].drain_phase = Some("drained");
            g.nodes[1].drain_mode = None;
            g.nodes[1].cordoned = Some(true);
            g.lag_cordon_reflector = true;
            g.undrain_a_on_cordon_d = true;
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (recheck, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --wait-timeout 500ms --poll-interval 10ms --environment {E0} --json")).await;
        assert!(recheck["evacuated"] == false && mock.lock().await.nodes_calls >= 4);
        assert!(recheck["nodes"].as_array().unwrap().iter().any(|n| n["node_id"] == WORKER_A && n["outcome"] == "failed"), "recheck={recheck}");

        // Settled-wave dispatch-time `:cordon` repair also forces a wait inventory recheck via `wave_repaired_cordon`.
        {
            let mut g = mock.lock().await;
            g.uncordon_d_on_nodes_call = None;
            g.advance_drains_on_poll = false;
            g.nodes[0].drain_phase = Some("drained");
            g.nodes[1].cordoned = Some(false);
        }
        let (settled_recheck, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --wait-timeout 500ms --poll-interval 10ms --environment {E0} --json")).await;
        assert!(settled_recheck["evacuated"] == false && settled_recheck["nodes"].as_array().unwrap().iter().any(|n| n["node_id"] == WORKER_A && n["outcome"] == "failed"));
    }).await;
}
