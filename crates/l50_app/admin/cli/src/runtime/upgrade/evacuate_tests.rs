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
    address: Option<&'static str>,
    instance_id: Option<&'static str>,
    cordoned: Option<bool>,
    drain_phase: Option<&'static str>,
    drain_mode: Option<&'static str>,
    drain_engine: Option<&'static str>,
    drain_started_at: Option<&'static str>,
    v2_deadline: Option<&'static str>,
    terminate_decrement_capacity: bool,
    applied_generation: u64,
}

impl EvacNode {
    fn worker(id: &'static str, name: &'static str) -> Self {
        Self {
            id,
            name,
            role: "worker",
            address: None,
            instance_id: None,
            cordoned: Some(false),
            drain_phase: None,
            drain_mode: None,
            drain_engine: None,
            drain_started_at: None,
            v2_deadline: None,
            terminate_decrement_capacity: false,
            applied_generation: 6,
        }
    }

    fn enforced(&self, policy_gen: u64) -> Value {
        let allowed = if self.applied_generation >= policy_gen {
            json!([E1])
        } else {
            json!([E0, E1])
        };
        json!({"allowed_environment_references": allowed, "default_environment_reference": E1, "legacy_unbound_allowed": false, "applied_generation": self.applied_generation})
    }

    fn inv(&self, policy_gen: u64) -> Value {
        json!({
            "id": self.id, "name": self.name, "k8s_node_name": format!("k8s-{}", self.name),
            "address": self.address, "instance_id": self.instance_id,
            "role": self.role, "managed_by": "k8s", "cordoned": self.cordoned,
            "drain_phase": self.drain_phase, "drain_mode": self.drain_mode,
            "drain_engine": self.drain_engine, "drain_started_at": self.drain_started_at,
            "drain": self.v2_deadline.map(|dl| json!({"generation": 1, "deadline": dl, "cancelling": false, "fenced": false, "evacuated_total": [], "evacuated": [], "pending": [], "blocked": []})),
            "terminate_decrement_capacity": self.terminate_decrement_capacity,
            "status": {
                "observed_at": OBS_AT, "stale_after": STALE_AT, "reachable": true,
                "execution_inventory": {
                    "status": "complete",
                    "policy": self.enforced(policy_gen),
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
    switch_a_to_v2_on_nodes_call: Option<usize>,
    replace_d_identity_on_nodes_call: Option<usize>,
    uncordon_a_on_nodes_call: Option<(usize, Option<bool>)>,
    advance_a_on_nodes_call: Option<usize>,
    drain_503_with_db_state: Option<bool>,
    drain_returns_drained: bool,
    drain_returns_replacing: bool,
    set_a_applied_gen_on_nodes_call: Option<(usize, u64)>,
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
                        n.cordoned = Some(true);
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
            if g.switch_a_to_v2_on_nodes_call == Some(call)
                && let Some(a) = g.nodes.iter_mut().find(|n| n.id == WORKER_A)
            {
                a.drain_engine = Some("v2");
                a.drain_mode = None;
            }
            if g.replace_d_identity_on_nodes_call == Some(call)
                && let Some(d) = g.nodes.iter_mut().find(|n| n.id == WORKER_D)
            {
                d.instance_id = Some("i-replacement");
            }
            if let Some((target_call, val)) = g.uncordon_a_on_nodes_call
                && target_call == call
                && let Some(a) = g.nodes.iter_mut().find(|n| n.id == WORKER_A)
            {
                a.cordoned = val;
            }
            if g.advance_a_on_nodes_call == Some(call)
                && let Some(a) = g.nodes.iter_mut().find(|n| n.id == WORKER_A)
            {
                a.drain_phase = Some("drained");
                a.cordoned = Some(true);
            }
            if let Some((target_call, gen_val)) = g.set_a_applied_gen_on_nodes_call
                && target_call == call
                && let Some(a) = g.nodes.iter_mut().find(|n| n.id == WORKER_A)
            {
                a.applied_generation = gen_val;
            }
            let rows: Vec<Value> = g.nodes.iter().map(|n| n.inv(g.generation)).collect();
            ([(header::DATE, HTTP_NOW)], Json(rows)).into_response()
        }))
        .route("/admin/api/v1/runtime-environments/nodes", get(|State(m): State<SharedMock>| async move {
            let g = m.lock().await;
            let nodes: Vec<Value> = g.nodes.iter().map(|n| {
                let current = n.applied_generation >= g.generation;
                json!({
                    "node_id": n.id, "name": n.name, "role": n.role, "substrate_node_id": null,
                    "status_fresh": true, "policy_received_at": OBS_AT,
                    "enforced": n.enforced(g.generation),
                    "applied_generation": n.applied_generation, "applied_current": current,
                    "conformance": if current { "conforms" } else { "diverges" },
                })
            }).collect();
            Json(json!({"generation": g.generation, "nodes": nodes, "next_after": null}))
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
                    let mut eng: Option<&'static str> = None;
                    if let Some(n) = g.nodes.iter_mut().find(|n| n.id == id) {
                        if !lag { n.cordoned = Some(true); }
                        phase = n.drain_phase;
                        dec = n.terminate_decrement_capacity;
                        mode = n.drain_mode;
                        eng = n.drain_engine;
                    }
                    if gentle_v1 {
                        phase = Some("draining");
                        mode = Some("gentle");
                        eng = None;
                    }
                    if replacing { dec = false; }
                    Json(json!({
                        "id": id, "role": "worker", "managed_by": "k8s", "created_at": OBS_AT,
                        "drain_phase": phase, "drain_mode": mode,
                        "drain_engine": eng, "terminate_decrement_capacity": dec,
                    })).into_response()
                }
                "drain" => {
                    let parsed: Value = serde_json::from_slice(&body).unwrap();
                    g.drain_calls.push((id.to_string(), parsed.clone()));
                    let existing_eng = g.nodes.iter().find(|n| n.id == id).and_then(|n| n.drain_engine);
                    let is_v2 = parsed.get("engine") == Some(&json!("v2")) || existing_eng == Some("v2");
                    if g.v2_only && !is_v2 {
                        return err_resp(StatusCode::CONFLICT, "v1 refused", Some("drain_v1_refused_while_v2_enabled"));
                    }
                    if g.fail_d_drain_409 && id == WORKER_D {
                        return err_resp(StatusCode::CONFLICT, "heartbeat stale", None);
                    }
                    if let Some(with_db_state) = g.drain_503_with_db_state {
                        let body = if with_db_state {
                            json!({"error": "substrate cordon patch failed", "db_state": {"id": id, "drain_phase": "draining"}, "reconciler_will_retry": true})
                        } else {
                            json!({"error": "service unavailable"})
                        };
                        return (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response();
                    }
                    let mut dec = parsed.get("replace_after_terminate") == Some(&json!(false));
                    if std::mem::take(&mut g.drain_returns_replacing) {
                        dec = false;
                    }
                    let eng = is_v2.then_some("v2");
                    let mode = parsed.get("mode").and_then(Value::as_str).unwrap_or("forced");
                    let resp_phase = if std::mem::take(&mut g.drain_returns_drained) {
                        "drained"
                    } else {
                        "draining"
                    };
                    if let Some(n) = g.nodes.iter_mut().find(|n| n.id == id) {
                        n.drain_phase = Some(resp_phase);
                        n.drain_mode = Some(if mode == "gentle" { "gentle" } else { "forced" });
                        n.drain_engine = eng;
                        n.terminate_decrement_capacity = dec;
                        n.cordoned = Some(true);
                    }
                    Json(json!({
                        "id": id, "role": "worker", "managed_by": "k8s", "created_at": OBS_AT,
                        "drain_phase": resp_phase, "drain_engine": eng, "drain_mode": mode,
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
        let ev = |x: &str| format!("evacuate {x} --environment {E0} --json");
        // Dry run with unblocked env fails gates (BLOCKED BY GATES) while keeping plan & zero writes.
        let (dry, _) = run_gate_raw(&c, &ev("--all-workers --dry-run")).await;
        assert!(dry["evacuated"] == false && dry["nodes"].as_array().unwrap().len() == 2);
        assert!(
            mock.lock().await.drain_calls.is_empty() && mock.lock().await.cordon_calls.is_empty()
        );
        assert!(
            run_raw(
                &c,
                &format!("evacuate --all-workers --environment {E0} --dry-run --report-only")
            )
            .await
            .unwrap()
            .contains("BLOCKED BY GATES")
        );

        // Cordon repair rejects a `:cordon` response that returned a gentle v1 drain instead of forced.
        {
            let mut g = mock.lock().await;
            g.e0_state = "blocked";
            g.cordon_returns_gentle_v1 = true;
        }
        let (rep_err, _) = run_gate_raw(&c, &ev(&format!("--node {WORKER_A}"))).await;
        assert!(
            rep_err["nodes"][0]["outcome"] == "failed"
                && rep_err["nodes"][0]["detail"]
                    .as_str()
                    .unwrap()
                    .contains("gentle")
        );

        // `--no-replace-after-terminate` rejects a replacing drain returned by `:cordon`.
        {
            let mut g = mock.lock().await;
            (
                g.nodes[0].drain_phase,
                g.nodes[0].cordoned,
                g.nodes[0].terminate_decrement_capacity,
                g.cordon_returns_replacing,
            ) = (Some("drained"), Some(false), true, true);
        }
        let (nr_err, _) = run_gate_raw(
            &c,
            &ev(&format!("--node {WORKER_A} --no-replace-after-terminate")),
        )
        .await;
        assert!(
            nr_err["nodes"][0]["outcome"] == "failed"
                && nr_err["nodes"][0]["detail"]
                    .as_str()
                    .unwrap()
                    .contains("replace_after_terminate")
        );

        // v1-refused-while-v2-enabled retries as v2, and `--cordon-fallback` cordons on 409.
        {
            let mut g = mock.lock().await;
            (
                g.nodes[0].drain_phase,
                g.nodes[0].cordoned,
                g.v2_only,
                g.fail_d_drain_409,
            ) = (None, Some(true), true, true);
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (fb, _) = run_gate_raw(&c, &ev("--all-workers --cordon-fallback")).await;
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

        // Escalating an existing gentle v1 drain that receives `drain_v1_refused_while_v2_enabled`
        // must not retry with `engine=v2`.
        {
            let mut g = mock.lock().await;
            (
                g.v2_only,
                g.fail_d_drain_409,
                g.nodes[0].drain_phase,
                g.nodes[0].drain_engine,
                g.nodes[0].drain_mode,
                g.nodes[0].cordoned,
            ) = (
                true,
                false,
                Some("draining"),
                None,
                Some("gentle"),
                Some(true),
            );
            g.drain_calls.clear();
        }
        let (esc_refused, _) = run_gate_raw(&c, &ev(&format!("--node {WORKER_A}"))).await;
        assert_eq!(esc_refused["evacuated"], false);
        assert_eq!(esc_refused["nodes"][0]["outcome"], "failed");
        {
            let g = mock.lock().await;
            assert_eq!(g.drain_calls.len(), 1, "calls={:?}", g.drain_calls);
            assert_eq!(g.drain_calls[0].0, WORKER_A);
            assert_eq!(g.drain_calls[0].1["mode"], "forced");
            assert_ne!(g.drain_calls[0].1.get("engine"), Some(&json!("v2")));
        }

        // `:drain` echoing `terminate_decrement_capacity=false` fails `--no-replace-after-terminate`.
        {
            let mut g = mock.lock().await;
            (
                g.v2_only,
                g.fail_d_drain_409,
                g.nodes[0].drain_phase,
                g.nodes[0].drain_engine,
                g.nodes[0].drain_mode,
                g.drain_returns_replacing,
            ) = (false, false, None, None, None, true);
        }
        let (dr_rep, _) = run_gate_raw(
            &c,
            &ev(&format!("--node {WORKER_A} --no-replace-after-terminate")),
        )
        .await;
        assert!(
            dr_rep["nodes"][0]["outcome"] == "failed"
                && dr_rep["nodes"][0]["detail"]
                    .as_str()
                    .unwrap()
                    .contains("replace_after_terminate")
        );
    })
    .await;
}

#[tokio::test]
async fn evacuate_multiwave_barriers_recheck_and_post_wave_policy() {
    // Undrained workers start uncordoned (`cordoned: false`) to exercise K8s reflector lag on no-wait multi-wave.
    let mut b = EvacNode::worker(BUILDER_B, "builder-b");
    b.role = "builder";
    let a = EvacNode::worker(WORKER_A, "worker-a");
    let d = EvacNode::worker(WORKER_D, "worker-d");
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
            (g.undrain_a_on_nodes_call, g.advance_drains_on_poll, g.reallow_e0_on_nodes_call, g.uncordon_d_on_nodes_call, g.nodes_calls) = (None, true, Some(3), None, 0);
            (g.nodes[0].drain_phase, g.nodes[0].cordoned, g.nodes[1].drain_phase, g.nodes[1].cordoned) = (Some("drained"), Some(false), None, Some(true));
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (bw, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_D} --node {WORKER_A} --max-parallel 1 --environment {E0} --json")).await;
        assert!(bw["waves"] == 1 && bw["evacuated"] == false && mock.lock().await.drain_calls.len() == 1 && mock.lock().await.cordon_calls.is_empty());

        // Post-wave reconciliation verifies containment BEFORE any `:cordon` repair POST.
        // Call 1: initial selection; Call 2: pre-wave 1; Call 3: pre-wave 2; Call 4: post-wave refresh.
        {
            let mut g = mock.lock().await;
            (g.e0_state, g.undrain_a_on_nodes_call, g.advance_drains_on_poll, g.reallow_e0_on_nodes_call, g.uncordon_d_on_nodes_call, g.nodes_calls) = ("blocked", None, true, Some(4), Some(4), 0);
            for n in &mut g.nodes {
                (n.drain_phase, n.drain_engine, n.drain_mode, n.cordoned) = (None, None, None, Some(false));
            }
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (pw, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_D} --node {WORKER_A} --max-parallel 1 --environment {E0} --json")).await;
        assert!(pw["waves"] == 2 && pw["selected_nodes"] == 2 && pw["evacuated"] == false && mock.lock().await.cordon_calls.is_empty());

        // Active v2 drain shortens hold to 0s with `engine` omitted when `--hold` is omitted;
        // v1 gentle drain escalates to forced; `--wait-timeout` emits `wait_timed_out`.
        {
            let mut g = mock.lock().await;
            (g.e0_state, g.reallow_e0_on_nodes_call, g.uncordon_d_on_nodes_call, g.advance_drains_on_poll) = ("blocked", None, None, false);
            (g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].drain_mode, g.nodes[0].cordoned) = (Some("draining"), Some("v2"), None, Some(true));
            (g.nodes[1].drain_phase, g.nodes[1].drain_engine, g.nodes[1].drain_mode, g.nodes[1].cordoned) = (Some("draining"), None, Some("gentle"), Some(true));
            g.drain_calls.clear();
        }
        let esc: Value = serde_json::from_str(&run_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --environment {E0} --json")).await.unwrap()).unwrap();
        assert_eq!(esc["evacuated"], true);
        {
            let g = mock.lock().await;
            let a_req = &g.drain_calls.iter().find(|(id, _)| id == WORKER_A).unwrap().1;
            let d_req = &g.drain_calls.iter().find(|(id, _)| id == WORKER_D).unwrap().1;
            assert!(a_req.get("engine").is_none() && a_req["hold_seconds"] == 0 && d_req["mode"] == "forced" && d_req.get("require_undrained") != Some(&json!(true)));
        }
        tokio::time::pause();
        let (to, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --wait-timeout 1s --poll-interval 500ms --environment {E0} --json")).await;
        assert_eq!(to["nodes"][0]["outcome"], "wait_timed_out");
        tokio::time::resume();

        // Whole-wave read-only recheck inside `wait_for_wave_drains` after `:cordon` repair
        // catches WORKER_A undrained while WORKER_D's wait-time `:cordon` is in flight.
        // Call 1: selection; Call 2: pre-wave 1 (both cordoned, A draining -> no dispatch repair);
        // Call 3: first wait poll (A reaches drained, D uncordoned -> wait repairs D, undrains A);
        // Call 4: post-repair read-only recheck catches A's cleared drain_phase.
        {
            let mut g = mock.lock().await;
            (g.reallow_e0_on_nodes_call, g.uncordon_d_on_nodes_call, g.nodes_calls, g.e0_state, g.advance_drains_on_poll, g.lag_cordon_reflector, g.undrain_a_on_cordon_d) = (None, Some(3), 0, "blocked", true, true, true);
            for (i, phase) in ["draining", "drained"].into_iter().enumerate() {
                (g.nodes[i].drain_engine, g.nodes[i].drain_phase, g.nodes[i].drain_mode, g.nodes[i].cordoned) = (Some("v2"), Some(phase), None, Some(true));
            }
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (recheck, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --wait-timeout 500ms --poll-interval 10ms --environment {E0} --json")).await;
        assert!(recheck["evacuated"] == false && mock.lock().await.nodes_calls >= 4);
        assert!(recheck["nodes"].as_array().unwrap().iter().any(|n| n["node_id"] == WORKER_A && n["outcome"] == "failed"), "recheck={recheck}");

        // Settled-wave dispatch-time `:cordon` repair also forces a wait inventory recheck via `wave_repaired_cordon`.
        {
            let mut g = mock.lock().await;
            (g.uncordon_d_on_nodes_call, g.advance_drains_on_poll, g.nodes[0].drain_phase, g.nodes[1].cordoned) = (None, false, Some("drained"), Some(false));
        }
        let (settled_recheck, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --wait-timeout 500ms --poll-interval 10ms --environment {E0} --json")).await;
        assert!(settled_recheck["evacuated"] == false && settled_recheck["nodes"].as_array().unwrap().iter().any(|n| n["node_id"] == WORKER_A && n["outcome"] == "failed"));

        // Auto-mode no-wait run catches a concurrent v1->v2 drain replacement on wave 1 before wave 2 dispatches.
        {
            let mut g = mock.lock().await;
            (g.undrain_a_on_cordon_d, g.lag_cordon_reflector, g.switch_a_to_v2_on_nodes_call, g.replace_d_identity_on_nodes_call, g.nodes_calls) = (false, false, Some(3), None, 0);
            for n in &mut g.nodes {
                (n.drain_phase, n.drain_engine, n.drain_mode, n.cordoned) = (None, None, None, Some(false));
            }
            g.drain_calls.clear();
        }
        let (eng_swap, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --max-parallel 1 --environment {E0} --json")).await;
        assert!(eng_swap["waves"] == 1 && eng_swap["evacuated"] == false && eng_swap["nodes"][0]["outcome"] == "failed" && mock.lock().await.drain_calls.len() == 1, "eng_swap={eng_swap}");

        // IP-selected worker rejects wave 2 dispatch when its registration `instance_id` changed after selection.
        {
            let mut g = mock.lock().await;
            (g.switch_a_to_v2_on_nodes_call, g.replace_d_identity_on_nodes_call, g.nodes_calls) = (None, Some(3), 0);
            for n in &mut g.nodes {
                (n.drain_phase, n.drain_engine, n.drain_mode, n.cordoned) = (None, None, None, Some(false));
            }
            (g.nodes[1].address, g.nodes[1].instance_id) = (Some("10.0.0.10"), Some("i-original"));
            g.drain_calls.clear();
        }
        let (ip_rep, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node 10.0.0.10 --max-parallel 1 --environment {E0} --json")).await;
        assert!(ip_rep["evacuated"] == false && ip_rep["nodes"].as_array().unwrap().iter().any(|n| n["node_id"] == WORKER_D && n["outcome"] == "failed") && mock.lock().await.drain_calls.len() == 1, "ip_rep={ip_rep}");

        // No-wait pre-wave barrier and final post-wave pass both reject an earlier draining worker
        // with `cordoned: false` or unavailable (`None`) cordon state.
        for cordoned in [Some(false), None] {
            {
                let mut g = mock.lock().await;
                (g.replace_d_identity_on_nodes_call, g.uncordon_a_on_nodes_call, g.nodes_calls) = (None, Some((3, cordoned)), 0);
                for n in &mut g.nodes {
                    (n.drain_phase, n.drain_engine, n.drain_mode, n.cordoned) = (None, None, None, Some(false));
                }
                g.drain_calls.clear();
            }
            let (unc_bar, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --max-parallel 1 --environment {E0} --json")).await;
            assert!(unc_bar["waves"] == 1 && unc_bar["evacuated"] == false && unc_bar["nodes"][0]["outcome"] == "failed" && mock.lock().await.drain_calls.len() == 1, "unc_bar={unc_bar}");

            {
                let mut g = mock.lock().await;
                (g.uncordon_a_on_nodes_call, g.nodes_calls) = (Some((4, cordoned)), 0);
                for n in &mut g.nodes {
                    (n.drain_phase, n.drain_engine, n.drain_mode, n.cordoned) = (None, None, None, Some(false));
                }
                g.drain_calls.clear();
            }
            let (final_unc, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --max-parallel 1 --environment {E0} --json")).await;
            assert!(final_unc["waves"] == 2 && final_unc["evacuated"] == false && final_unc["nodes"][0]["outcome"] == "failed", "final_unc={final_unc}");
        }

        // Structured 503 with `db_state` reports committed `drain_phase` and incomplete cordon; plain 503 keeps pre-POST phase.
        for (with_db, expect_phase) in [(true, Some("draining")), (false, None)] {
            {
                let mut g = mock.lock().await;
                (g.uncordon_a_on_nodes_call, g.drain_503_with_db_state, g.nodes_calls) = (None, Some(with_db), 0);
                (g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].drain_mode, g.nodes[0].cordoned) = (None, None, None, Some(false));
                g.drain_calls.clear();
            }
            let (r503, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --environment {E0} --json")).await;
            assert_eq!(r503["evacuated"], false);
            assert_eq!(r503["nodes"][0]["outcome"], "failed");
            assert_eq!(r503["nodes"][0].get("drain_phase").and_then(Value::as_str), expect_phase, "r503={r503}");
            assert_eq!(mock.lock().await.drain_calls.len(), 1);
        }

        // `--wait-timeout` shorter than `--poll-interval` keeps polling through the final reserve until deadline.
        {
            let mut g = mock.lock().await;
            (g.drain_503_with_db_state, g.advance_a_on_nodes_call, g.nodes_calls) = (None, Some(5), 0);
            (g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].drain_mode, g.nodes[0].cordoned) = (None, None, None, Some(false));
        }
        tokio::time::pause();
        let conv: Value = serde_json::from_str(&run_raw(&c, &format!("evacuate --node {WORKER_A} --wait-timeout 3s --poll-interval 5s --environment {E0} --json")).await.unwrap()).unwrap();
        tokio::time::resume();
        assert_eq!(conv["evacuated"], true);
        assert_eq!(conv["nodes"][0]["outcome"], "drained");

        // Single wave with `--wait-timeout` where `:drain` returns terminal `drained` still rechecks
        // fresh inventory so a concurrently undrained pre-drained peer fails the gate.
        {
            let mut g = mock.lock().await;
            (g.advance_a_on_nodes_call, g.undrain_a_on_nodes_call, g.drain_returns_drained, g.nodes_calls) = (None, Some(3), true, 0);
            (g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].drain_mode, g.nodes[0].cordoned) = (Some("drained"), Some("v2"), None, Some(true));
            (g.nodes[1].drain_phase, g.nodes[1].drain_engine, g.nodes[1].drain_mode, g.nodes[1].cordoned) = (None, None, None, Some(false));
        }
        let (sw_recheck, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --wait-timeout 500ms --poll-interval 10ms --environment {E0} --json")).await;
        assert!(sw_recheck["evacuated"] == false && sw_recheck["nodes"].as_array().unwrap().iter().any(|n| n["node_id"] == WORKER_A && n["outcome"] == "failed"), "sw_recheck={sw_recheck}");

        // Dry-run blocks active v1/v2 drains that conflict with `--no-replace-after-terminate` and accepts matching ones.
        for (eng, mode, dec, want) in [
            (None, Some("gentle"), false, "ineligible"),
            (None, Some("gentle"), true, "would_escalate_drain"),
            (Some("v2"), None, false, "ineligible"),
            (Some("v2"), None, true, "would_escalate_drain"),
        ] {
            {
                let mut g = mock.lock().await;
                (g.undrain_a_on_nodes_call, g.drain_returns_drained, g.nodes_calls) = (None, false, 0);
                (g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].drain_mode, g.nodes[0].terminate_decrement_capacity) = (Some("draining"), eng, mode, dec);
            }
            let eng_flag = if eng.is_some() { "--engine v2" } else { "--engine v1" };
            let cmd = format!("evacuate --node {WORKER_A} {eng_flag} --no-replace-after-terminate --environment {E0} --dry-run --json");
            let rep: Value = if dec {
                serde_json::from_str(&run_raw(&c, &cmd).await.unwrap()).unwrap()
            } else {
                run_gate_raw(&c, &cmd).await.0
            };
            assert_eq!(rep["nodes"][0]["outcome"], want, "eng={eng:?} dec={dec} rep={rep}");
        }

        // Dry-run blocks v2 `--hold` extensions past the stored deadline and accepts equal or shorter holds.
        {
            let mut g = mock.lock().await;
            (g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].drain_mode, g.nodes[0].drain_started_at, g.nodes[0].v2_deadline) =
                (Some("draining"), Some("v2"), None, Some("2026-12-08T00:00:00Z"), Some("2026-12-08T00:02:00Z"));
        }
        for (hold, blocked, want) in [("5m", true, "ineligible"), ("2m", false, "would_escalate_drain"), ("1m", false, "would_escalate_drain")] {
            let cmd = format!("evacuate --node {WORKER_A} --engine v2 --hold {hold} --environment {E0} --dry-run --json");
            let rep: Value = if blocked {
                run_gate_raw(&c, &cmd).await.0
            } else {
                serde_json::from_str(&run_raw(&c, &cmd).await.unwrap()).unwrap()
            };
            assert_eq!(rep["nodes"][0]["outcome"], want, "hold={hold} rep={rep}");
        }

        // `--lagging-nodes` rechecks automatic selection before dispatch (caught-up worker stops dispatch)
        // and before returning success on an empty scan (newly lagging worker fails the gate).
        for (init_gen, recheck_gen) in [(5, 6), (6, 5)] {
            {
                let mut g = mock.lock().await;
                g.generation = 6;
                (g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].drain_started_at, g.nodes[0].v2_deadline) = (None, None, None, None);
                (g.nodes[0].applied_generation, g.nodes[1].applied_generation, g.set_a_applied_gen_on_nodes_call, g.nodes_calls) = (init_gen, 6, Some((2, recheck_gen)), 0);
                g.drain_calls.clear();
            }
            let (lag_rep, _) = run_gate_raw(&c, &format!("evacuate --lagging-nodes --environment {E0} --json")).await;
            assert!(
                lag_rep["evacuated"] == false
                    && mock.lock().await.drain_calls.is_empty()
                    && lag_rep["gate_failures"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|m| m.as_str().is_some_and(|s| s.contains("lagging-worker selection changed"))),
                "init={init_gen} recheck={recheck_gen} lag_rep={lag_rep}"
            );
        }

        // Explicit `--engine v2` or `--hold` (implies v2) rejects an already-drained v1 worker.
        {
            let mut g = mock.lock().await;
            (g.set_a_applied_gen_on_nodes_call, g.nodes[0].applied_generation, g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].cordoned) =
                (None, 6, Some("drained"), None, Some(true));
        }
        for flag in ["--engine v2", "--hold 30s"] {
            let (eng_term, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} {flag} --environment {E0} --dry-run --json")).await;
            assert_eq!(eng_term["nodes"][0]["outcome"], "ineligible", "flag={flag} eng_term={eng_term}");
        }
        let node_id = uuid::Uuid::parse_str(WORKER_A).unwrap();
        let term_v2 = json!({"id": WORKER_A, "role": "worker", "managed_by": "k8s", "created_at": OBS_AT, "drain_phase": "drained", "drain_engine": "v2", "terminate_decrement_capacity": false}).to_string();
        let (_, err_msg) = super::evacuate::parse_post_drain_phase(&term_v2, node_id, pplx_space_node_drain::NodeDrainEngine::V1, pplx_space_node_model::NodeDrainMode::Forced, false).unwrap_err();
        assert!(err_msg.contains("returned drain engine `v2` instead of `v1`"), "err={err_msg}");
        assert_eq!(super::evacuate::parse_post_drain_phase(&term_v2, node_id, pplx_space_node_drain::NodeDrainEngine::V2, pplx_space_node_model::NodeDrainMode::Gentle, false).unwrap(), pplx_space_node_model::NodeDrainPhase::Drained);

        // Wave barrier stops before wave 2 when wave 1's repaired cordon stays unobserved (`cordoned=false`).
        {
            let mut g = mock.lock().await;
            (g.lag_cordon_reflector, g.nodes_calls) = (true, 0);
            (g.nodes[0].drain_phase, g.nodes[0].drain_engine, g.nodes[0].cordoned) = (Some("drained"), Some("v2"), Some(false));
            (g.nodes[1].drain_phase, g.nodes[1].drain_engine, g.nodes[1].cordoned) = (None, None, Some(false));
            g.drain_calls.clear();
            g.cordon_calls.clear();
        }
        let (barrier_rep, _) = run_gate_raw(&c, &format!("evacuate --node {WORKER_A} --node {WORKER_D} --max-parallel 1 --environment {E0} --json")).await;
        assert!(
            barrier_rep["waves"] == 1
                && barrier_rep["evacuated"] == false
                && mock.lock().await.drain_calls.is_empty()
                && barrier_rep["nodes"][0]["outcome"] == "failed",
            "barrier_rep={barrier_rep}"
        );
    }).await;
}
