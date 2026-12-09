//! Focused behavioral tests for `space-admin-cli runtime upgrade drill`.

use std::{path::Path, sync::Arc};

use super::seed::{WireWarmPoolPolicy, incumbents};
use super::support::{resolve_events_url, validate_data_plane_origin};
use super::{
    super::UpgradeNodePage, AdminClient, CliError, ClusterIdentity, DrillState, Fleet,
    UpgradeStateStore,
};
use crate::admin_client::is_loopback;
use crate::cli::{Cli, Commands::Runtime, RuntimeCommands::Upgrade, RuntimeUpgradeCommands::Drill};
use crate::runtime::tests::{E0, E1, with_server};
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::{Json, Router, body::Body, body::Bytes, extract::Path as AxumPath};
use axum::{extract::State, response::IntoResponse, response::Response, routing::get};
use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use clap::Parser;
use pplx_space_admin_protocol::AdminNodeResponse;
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;
const CLUSTER_ID: &str = "01900000-0000-7000-8000-000000000001";
const ORG_ID: &str = "01900000-0000-7000-8000-000000000002";
const WORKER_A: &str = "01900000-0000-7000-8000-0000000000a1";
const WORKER_B: &str = "01900000-0000-7000-8000-0000000000b2";
const ORIG_ID: &str = "01900000-0000-7000-8000-000000000011";
const STALE_ID: &str = "01900000-0000-7000-8000-000000000019";
const EPH_ID: &str = "01900000-0000-7000-8000-000000000099";
const INC_HASH: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const STALE_HASH: &str = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const SEED_HASH: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const KERNEL: &str = "6.12.77-space";
const TOKEN: &str = "dp-attach-token-xyz";
async fn run_drill(c: &AdminClient, sf: &Path, extra: &str) -> Result<String, CliError> {
    let pfx = "space-admin-cli runtime upgrade drill --state-file";
    let mut raw: Vec<std::ffi::OsString> = pfx.split(' ').map(Into::into).collect();
    raw.push(sf.as_os_str().to_os_string());
    raw.extend(extra.split_whitespace().map(Into::into));
    match Cli::try_parse_from(raw).unwrap().command {
        Runtime {
            command: Upgrade { command: Drill(a) },
        } => c.upgrade_drill_command(a).await,
        _ => panic!(),
    }
}
async fn run_json(c: &AdminClient, sf: &Path, extra: &str) -> Value {
    serde_json::from_str(&run_drill(c, sf, extra).await.unwrap()).unwrap()
}
async fn assert_drill_err(c: &AdminClient, sf: &Path, extra: &str, needle: &str) {
    let msg = run_drill(c, sf, extra).await.unwrap_err().to_string();
    assert!(msg.contains(needle), "expected {needle:?} in {msg:?}");
}
type Ci = ClusterIdentity;
fn ci(id: Uuid) -> Ci {
    let name = "c".into();
    Ci { id, name }
}
fn test_store(path: &Path, id: Uuid) -> UpgradeStateStore {
    UpgradeStateStore::new(Some(path), ci(id), false).unwrap()
}
fn edit_drill(store: &UpgradeStateStore, f: impl FnOnce(&mut DrillState)) {
    let lock = store.lock_for_capture().unwrap();
    let loaded = store.load_with_lock(lock.as_ref()).unwrap();
    let mut st = loaded.unwrap_or_else(|| super::UpgradeState::new(store.cluster()));
    f(&mut st.drill);
    store.save(&st, lock.as_ref()).unwrap();
}
fn load_drill(store: &UpgradeStateStore) -> DrillState {
    store.load().unwrap().unwrap().drill
}
type SharedMock = Arc<Mutex<DrillMock>>;
async fn upd(mock: &SharedMock, f: impl FnOnce(&mut DrillMock)) {
    f(&mut *mock.lock().await);
}
type PolArr = ([u32; 2], [u32; 2], [bool; 2]);
type HdrPair = (Option<String>, Option<String>);
#[derive(Default)]
struct DrillMock {
    cluster_id: Uuid,
    fault: &'static str,
    step: u8,
    default_env: Option<&'static str>,
    e1_state: &'static str,
    managed_by: &'static str,
    split_groups: bool,
    worker_a_cordoned: bool,
    pol: PolArr,
    bld: (bool, &'static str),
    eph: (bool, bool),
    sandbox_deleted: bool,
    tags: (Vec<(String, String)>, Vec<String>),
    current_node: String,
    wake_count: usize,
    snapshots: Vec<String>,
    named_sandbox: Option<String>,
    sse: (Vec<String>, Option<String>, Vec<HdrPair>),
}
impl DrillMock {
    fn new(fault: &'static str) -> Self {
        Self::with_cid(Uuid::now_v7(), fault)
    }
    fn with_cid(cluster_id: Uuid, fault: &'static str) -> Self {
        let mut s = Self::default();
        (s.cluster_id, s.fault, s.default_env) = (cluster_id, fault, Some(E0));
        (s.e1_state, s.managed_by, s.current_node) = ("allowed", "k8s", WORKER_A.into());
        s.pol = ([1, 2], [2, 2], [true, true]);
        (s.bld, s.eph) = ((false, "succeeded"), (true, false));
        s
    }
}
async fn reset_mock(mock: &SharedMock, fault: &'static str) {
    let mut g = mock.lock().await;
    let (cid, pol) = (g.cluster_id, g.pol);
    *g = DrillMock::with_cid(cid, fault);
    g.pol = pol;
}
fn rel_row(id: &str, hash: &str, tags: Vec<String>, pools: &[u32], day: u8) -> Value {
    let at = format!("2026-10-{day:02}T00:00:00Z");
    let pid = |v| format!("01900000-0000-7000-8000-00000000008{v}");
    let mk = |&v| json!({ "id": pid(v), "vcpu": v, "memory_mib": 2048, "namespace": "", "enabled": true, "managed_by": "autoscaler" });
    let wp: Vec<_> = pools.iter().map(mk).collect();
    json!({ "id": id, "template_name": "seed", "runtime": "fc", "content_hash": hash, "tags": tags, "warm_pools": wp, "created_at": at })
}
fn policy_row(vcpu: u32, retain: u32, rate: u32, enabled: bool) -> Value {
    json!({ "template_name": "seed", "runtime": "fc", "vcpu": vcpu, "memory_mib": 2048, "disk_mib": null, "min_ready_slots": 1, "max_ready_slots": 4, "refill_per_tick": rate, "max_warming_slots": rate, "retain_releases": retain, "retain_shape_on_miss": true, "disk_io_max_operations_per_sec": null, "disk_io_max_bandwidth_mib_per_sec": null, "disk_io_source": null, "enabled": enabled, "created_at": "2026-10-20T00:00:00Z", "updated_at": "2026-10-20T00:00:00Z" })
}
fn worker_json(id: &str, name: &str, managed_by: &str, cordoned: bool) -> Value {
    let state = ["registered", "ready"][usize::from(managed_by == "k8s")];
    json!({ "id": id, "name": name, "role": "worker", "managed_by": managed_by, "state": state, "scheduling_status": "ready", "cordoned": (managed_by == "k8s").then_some(cordoned), "created_at": "2026-10-26T00:00:00Z", "status": { "observed_at": "2026-10-26T12:00:55Z", "stale_after": "2026-10-26T12:05:00Z", "stale": false, "reachable": true }, "runtime_installations": [{ "runtime": "fc", "runtime_version": "1.14.1", "guests": ["linux/x86_64"] }] })
}
fn runtime_node_json(id: &str, name: &str) -> Value {
    json!({ "node_id": id, "name": name, "role": "worker", "substrate_node_id": name, "status_fresh": true, "policy_received_at": "2026-10-26T12:00:55Z", "applied_generation": 2, "applied_current": true, "enforced": { "default_environment_reference": E1, "allowed_environment_references": [E1] }, "conformance": "conforms" })
}
type PathStr = AxumPath<String>;
async fn dp_sse(State(s): State<SharedMock>, AxumPath(sid): PathStr, h: HeaderMap) -> Response {
    let mut g = s.lock().await;
    let hdr = |k| Some(h.get(k)?.to_str().ok()?.to_owned());
    let auth = hdr("authorization");
    g.sse.2.push((auth.clone(), hdr("accept")));
    if auth.as_deref() != Some(&format!("Bearer {TOKEN}")) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let idx: usize = sid.trim_start_matches("proc_cmd_").parse().unwrap_or(0);
    let cmd = g.sse.0.get(idx).cloned().unwrap_or_default();
    let out = if let Some((_, rest)) = cmd.split_once("printf '%s\\n' '") {
        g.sse.1 = rest.split('\'').next().map(str::to_owned);
        format!("{KERNEL}\n4242\n")
    } else {
        assert!(cmd.contains("cat /var/tmp/runtime-drill-marker"));
        format!("{}\n{KERNEL}\nalive\n", g.sse.1.clone().unwrap())
    };
    let (h1, h2) = out.split_at(out.len() / 2);
    let (b1, b2) = (BASE64_STANDARD.encode(h1), BASE64_STANDARD.encode(h2));
    let sse = format!(
        ": keepalive\r\ndata: {{\"type\":\"stdout\",\"seq\":1,\"data_base64\":\"{b1}\"}}\r\n\r\ndata: {{\"type\":\"stdout\",\"seq\":2,\"data_base64\":\"{b2}\"}}\n\ndata: {{\"type\":\"process_exited\",\"process_id\":\"p1\",\"exit_code\":0,\"status\":\"exited\",\"output_truncated\":false}}\n\n"
    );
    ([("content-type", "text/event-stream")], Body::from(sse)).into_response()
}
type MockSt = State<SharedMock>;
async fn mock_api(State(s): MockSt, h: HeaderMap, m: Method, uri: Uri, body: Bytes) -> Response {
    let headers = h;
    const JOB_ID: &str = "01900000-0000-7000-8000-000000000077";
    let sub = uri.path().strip_prefix("/admin/api/v1").unwrap_or("");
    let (mut st, mut g) = (StatusCode::OK, s.lock().await);
    let err_resp = |c, m, r| (c, Json(json!({ "error": m, "retryable": r }))).into_response();
    let bad_req = |m| err_resp(StatusCode::BAD_REQUEST, m, false);
    let sbx_op = |op| json!({ "operation_id": op, "sandbox_id": "sbx_55" });
    let val = match (m.as_str(), sub) {
        ("GET", "/cluster") => {
            let cid = g.cluster_id;
            json!({ "id": cid, "name": "c", "managing_org_id": ORG_ID })
        }
        ("GET", "/runtime-environments") => {
            assert_ne!(g.fault, "policy_down");
            let pol_gen = if g.fault == "pol_bump_final" && g.wake_count >= 2 {
                3
            } else {
                2
            };
            let def = if g.fault == "pol_def_seed" && g.bld.0 {
                Some(E0)
            } else {
                g.default_env
            };
            json!({ "generation": pol_gen, "default_environment_ref": def, "legacy_unbound_allowed": false, "environments": [{ "environment_ref": E0, "state": "allowed", "is_default": def == Some(E0) }, { "environment_ref": E1, "state": g.e1_state, "is_default": def == Some(E1) }] })
        }
        ("GET", "/runtime-environments/population") => {
            let z = json!({ "sandboxes": 0, "sandboxes_by_lifecycle": {}, "template_releases": 0 });
            json!({ "generation": 2, "unbound": z, "unrecorded": z, "invalid": z, "environments": [{ "environment_ref": E0, "sandboxes": 0, "sandboxes_by_lifecycle": {}, "template_releases": 1 }, { "environment_ref": E1, "sandboxes": 0, "sandboxes_by_lifecycle": {}, "template_releases": 1 }] })
        }
        ("GET", "/system-template-environments") => {
            json!({ "environments": [{ "environment": E1, "name": "fc-e1", "architecture": "x86_64", "runtime": "firecracker", "runtime_version": "1.14.1", "kernel_version": KERNEL }] })
        }
        ("GET", "/nodes") => {
            assert!(uri.query().unwrap_or_default().contains("role=worker"));
            let mut wa = worker_json(WORKER_A, "worker-a", g.managed_by, g.worker_a_cordoned);
            let mut wb = worker_json(WORKER_B, "worker-b", g.managed_by, false);
            if g.split_groups {
                (wa["node_group_id"], wb["node_group_id"]) = (json!(CLUSTER_ID), json!(ORG_ID));
            }
            json!([wa, wb])
        }
        ("GET", "/runtime-environments/nodes") => {
            json!({ "generation": 2, "nodes": [runtime_node_json(WORKER_A, "worker-a"), runtime_node_json(WORKER_B, "worker-b")], "next_after": null })
        }
        ("GET", "/warm-pool-policies") => {
            let (r, w, e) = g.pol;
            let (p0, p1) = (
                policy_row(2, r[0], w[0], e[0]),
                policy_row(4, r[1], w[1], e[1]),
            );
            json!([p0, p1])
        }
        ("PUT", "/warm-pool-policies") => {
            let mut v: Value = serde_json::from_slice(&body).unwrap();
            assert!(v.get("runtime").is_none() && v["reset_disk_to_template_default"] == true);
            let vcpu = v["vcpu"].as_u64().unwrap();
            let u32_at = |k| u32::try_from(v[k].as_u64().unwrap()).unwrap();
            let (ret, rate) = (u32_at("retain_releases"), u32_at("refill_per_tick"));
            let (en, i) = (v["enabled"].as_bool().unwrap(), usize::from(vcpu == 4));
            assert!(g.eph.1 || g.tags.0.is_empty() || ret == [1, 2][i]);
            if (g.fault, g.step) == ("happy_409s", 5) {
                g.step = 6;
                return err_resp(StatusCode::CONFLICT, "busy", true);
            }
            if g.eph.1 && g.fault == "policy_4vcpu_err" && (vcpu, ret, g.step) == (4, 2, 0) {
                g.step = 1;
                return bad_req("policy_err");
            }
            assert!(!g.eph.1 || g.tags.1.is_empty() == g.tags.0.is_empty());
            (g.pol.0[i], g.pol.1[i], g.pol.2[i]) = (ret, rate, en);
            (v["runtime"], v["updated_at"]) = (json!("fc"), json!("2026-10-26T12:01:00Z"));
            v
        }
        ("GET", "/template-releases") => {
            let tf = |rid: &str, mut t: Vec<String>| {
                for (r, tg) in &g.tags.0 {
                    t.extend((r == rid && !t.contains(tg)).then(|| tg.clone()));
                }
                t
            };
            let sb = vec![STALE_HASH.strip_prefix("sha256:").unwrap().into()];
            let u = |s| format!("01900000-0000-7000-8000-0000000000{s}");
            let h = |c: char| format!("sha256:{}", c.to_string().repeat(64));
            let (u15, torig) = (u("15"), tf(ORIG_ID, vec!["stable".into()]));
            let r17 = rel_row(&u("17"), &h('e'), vec![], &[2], 17);
            let rst = rel_row(STALE_ID, STALE_HASH, tf(STALE_ID, sb), &[4], 18);
            let r15 = rel_row(&u15, &h('d'), tf(&u15, vec![]), &[], 19);
            let ror = rel_row(ORIG_ID, INC_HASH, torig, &[], 20);
            let r12 = rel_row(&u("12"), INC_HASH, vec![], &[2, 4], 21);
            let mut rows = vec![r17, rst, r15, ror, r12];
            if g.fault == "pol_def_seed" {
                rows.push(rel_row(&u("9b"), SEED_HASH, vec![], &[], 20));
            }
            if g.bld.0 && !g.eph.1 {
                let mut eb = vec![SEED_HASH.strip_prefix("sha256:").unwrap().into()];
                eb.extend((g.fault == "eph_adopted").then(|| "upgrade-retain-guard-0001".into()));
                let pools: &[u32] = if g.eph.0 { &[2] } else { &[] };
                rows.push(rel_row(EPH_ID, SEED_HASH, eb, pools, 26));
                if g.fault == "ambig_seed" {
                    rows.push(rel_row(&u("9a"), SEED_HASH, vec![], &[], 26));
                }
            }
            json!(rows)
        }
        ("PUT", p) if p.ends_with("/tag") && p.starts_with("/template-releases/") => {
            let sub_p = p.trim_start_matches("/template-releases/");
            let rid = sub_p.trim_end_matches("/tag");
            let v: Value = serde_json::from_slice(&body).unwrap();
            let pair = (rid.to_string(), v["tag"].as_str().unwrap().into());
            g.tags.1.push(rid.into());
            if !g.tags.0.contains(&pair) {
                g.tags.0.push(pair);
            }
            if (g.fault, g.step) == ("tag_put_err", 0) {
                g.step = 1;
                return bad_req("post_commit_tag_err");
            }
            json!({ "id": rid })
        }
        ("DELETE", p) if p.contains("/tags/") && p.starts_with("/template-releases/") => {
            let sub_p = p.trim_start_matches("/template-releases/");
            let (rid, tag) = sub_p.split_once("/tags/").unwrap();
            g.tags.0.retain(|(r, t)| !(r == rid && t == tag));
            return StatusCode::NO_CONTENT.into_response();
        }
        ("DELETE", p) if p == format!("/template-releases/{EPH_ID}") => {
            g.eph.1 |= !g.eph.0;
            if !g.eph.0 && g.fault != "happy_409s" {
                return StatusCode::NO_CONTENT.into_response();
            }
            st = StatusCode::CONFLICT;
            json!({ "error": "conflict" })
        }
        ("POST", p) if p.starts_with("/warm-pools/") && p.ends_with(":retire") => {
            g.eph.0 = false;
            json!({ "id": p })
        }
        ("POST", "/system-templates/code-runtime/builds") => {
            assert!(headers.contains_key("idempotency-key"));
            if !g.bld.0 && !matches!(g.fault, "probe_409_only" | "resume_401") {
                return StatusCode::NOT_FOUND.into_response();
            }
            st = StatusCode::CONFLICT;
            json!({ "error": "Idempotency-Key was used for a different request" })
        }
        ("POST", "/system-templates/seed/builds") => {
            assert!(headers.contains_key("idempotency-key") && g.fault != "policy_down");
            let c_err = |e, r| (StatusCode::CONFLICT, json!({ "error": e, "retryable": r }));
            let jb = json!({ "error": "unknown", "retryable": false, "details": [{ "key": "job_id", "value": JOB_ID }] });
            if (g.fault, g.step) == ("happy_409s", 0) {
                (g.step, st) = (1, StatusCode::CONFLICT);
                c_err("busy", true).1
            } else if matches!(g.fault, "build_401" | "resume_401") {
                st = StatusCode::UNAUTHORIZED;
                json!({ "error": "expired" })
            } else {
                g.bld.0 = true;
                let (s2, out) = match g.fault {
                    "build_409_running" | "build_409_unverified" => (StatusCode::CONFLICT, jb),
                    "build_409_unresolved" => c_err("unknown", false),
                    _ => {
                        let v: Value = serde_json::from_slice(&body).unwrap();
                        let ok_v = v["publish_tags"] == json!([]);
                        assert!(ok_v && v["environment"] == E1 && v["force"] == true);
                        let ok = json!({ "job_id": JOB_ID, "template_name": "seed" });
                        (StatusCode::ACCEPTED, ok)
                    }
                };
                st = s2;
                out
            }
        }
        ("GET", p) if p == "/templates/seed/builds" || p.starts_with("/templates/seed/builds/") => {
            let jid = p.strip_prefix("/templates/seed/builds/").unwrap_or(JOB_ID);
            let h = matches!(g.bld.1, "succeeded" | "publish_failed").then_some(SEED_HASH);
            let row = json!({ "job_id": jid, "template_name": "seed", "state": g.bld.1, "content_hash": h, "error": null });
            let list: Vec<_> = g.bld.0.then_some(row.clone()).into_iter().collect();
            [json!(list), row][usize::from(p != "/templates/seed/builds")].clone()
        }
        ("GET", "/sandboxes") => {
            let mk = |n| json!({ "id": "sbx_55", "name": n });
            let sbx: Vec<_> = g.named_sandbox.iter().map(mk).collect();
            json!({ "sandboxes": sbx, "next_cursor": null })
        }
        ("GET", "/operations") => {
            let q_ok = uri.query().unwrap_or_default().contains("target_id=");
            assert!(g.fault != "org_op_busy" || q_ok);
            json!([])
        }
        ("POST", "/sandboxes") => {
            assert!(headers.contains_key("idempotency-key") && g.fault != "no_sbx_post");
            if (g.fault, g.step) == ("happy_409s", 1) {
                g.step = 2;
                return err_resp(StatusCode::CONFLICT, "busy", true);
            }
            if g.fault == "sbx_503_then_401" {
                g.step += 1;
                let c0 = [StatusCode::SERVICE_UNAVAILABLE, StatusCode::UNAUTHORIZED];
                return err_resp(c0[usize::from(g.step > 1)], "e", false);
            }
            let v: Value = serde_json::from_slice(&body).unwrap();
            let sbx = &v["sandbox"];
            let tpl_ok = sbx["template"].as_str().unwrap().contains("@sha256:");
            assert!(v["org_id"] == ORG_ID && tpl_ok && sbx["name"].is_string());
            (g.current_node, g.sandbox_deleted) = (WORKER_A.into(), false);
            st = StatusCode::ACCEPTED;
            sbx_op("op_create")
        }
        ("GET", "/sandboxes/sbx_55") => json!({
            "id": "sbx_55",
            "active_node_id": g.current_node,
            "content_hash": SEED_HASH,
            "runtime": "firecracker"
        }),
        ("POST", "/sandboxes/sbx_55:force-suspend") => {
            let suf = ["61", "62"][usize::from(!g.snapshots.is_empty())];
            let sid = format!("01900000-0000-7000-8000-0000000000{suf}");
            g.snapshots.push(sid);
            st = StatusCode::ACCEPTED;
            sbx_op("op_suspend")
        }
        ("POST", "/sandboxes/sbx_55:force-wake") => {
            (g.wake_count, st) = (g.wake_count + 1, StatusCode::ACCEPTED);
            if (g.worker_a_cordoned && g.fault != "still_on")
                || (g.wake_count == 1 && g.fault == "migrate_wake1")
            {
                g.current_node = WORKER_B.into();
            }
            let fail = usize::from(g.wake_count == 2 && g.fault == "wake2_fail");
            sbx_op(["op_wake", "op_fail_wake"][fail])
        }
        ("POST", "/sandboxes/sbx_55:force-delete") => {
            let op = match (g.fault, g.step) {
                ("happy_409s", 3) => (4, false, "op_del_conflict"),
                ("happy_409s", 4) => (5, true, "op_del_nf"),
                _ => (g.step, true, "op_del"),
            };
            (g.step, st) = (op.0, StatusCode::ACCEPTED);
            g.sandbox_deleted |= op.1;
            sbx_op(op.2)
        }
        ("POST", "/sandboxes/sbx_55/commands") => {
            assert!(headers.contains_key("idempotency-key"));
            let host = headers.get("host").and_then(|h| h.to_str().ok()).unwrap();
            let req: Value = serde_json::from_slice(&body).unwrap();
            let cmd = req["command"][2].as_str().unwrap().to_owned();
            let idx = g.sse.0.len();
            g.sse.0.push(cmd);
            st = StatusCode::CREATED;
            json!({ "attach": { "url": "/v1/attach", "events_url": format!("http://{host}/v1/sessions/proc_cmd_{idx}/events"), "token": TOKEN } })
        }
        ("GET", "/sandboxes/sbx_55/snapshots") => {
            json!({ "data": g.snapshots.iter().rev().map(|id| json!({ "id": format!("snap_{id}"), "state": "ready" })).collect::<Vec<_>>() })
        }
        ("GET", "/debug/sandbox/sbx_55") if (g.fault, g.step) == ("happy_409s", 2) => {
            g.step = 3;
            json!({ "snapshots": { "error": "temporary db timeout", "data": null } })
        }
        ("GET", "/debug/sandbox/sbx_55") => {
            let loc = match g.fault {
                "none" => "none",
                "node_local" => "node_local",
                _ => "both",
            };
            json!({ "snapshots": { "snapshots": g.snapshots.iter().map(|id| json!({ "id": id, "storage": { "location": loc } })).collect::<Vec<_>>() } })
        }
        ("GET", p) if p.starts_with("/operations/op_") => {
            let op_s = match p.trim_start_matches("/operations/op_") {
                "del_conflict" => ("failed", Some("conflict")),
                "del_nf" => ("failed", Some("not_found")),
                "fail_wake" => ("failed", Some("restore_failed")),
                "hang" => ("running", None),
                _ => ("succeeded", None),
            };
            json!({ "state": op_s.0, "terminal_error_code": op_s.1 })
        }
        ("GET", p) if p == format!("/nodes/{WORKER_A}") => {
            worker_json(WORKER_A, "worker-a", g.managed_by, g.worker_a_cordoned)
        }
        ("POST", p) if p.starts_with(&format!("/nodes/{WORKER_A}:")) => {
            if p.ends_with(":cordon") && g.fault == "cordon_409" {
                return err_resp(StatusCode::CONFLICT, "cordon_rejected", false);
            }
            if p.ends_with(":cordon") && g.fault == "cordon_503" {
                return err_resp(StatusCode::SERVICE_UNAVAILABLE, "cordon_unavailable", true);
            }
            g.worker_a_cordoned = p.ends_with(":cordon");
            return StatusCode::OK.into_response();
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (st, [("date", "Mon, 26 Oct 2026 12:01:00 GMT")], Json(val)).into_response()
}
fn admin_app(s: SharedMock) -> Router {
    let r = Router::new().route("/v1/sessions/{session_id}/events", get(dp_sse));
    r.fallback(mock_api).with_state(s)
}
fn mp(v: u32, rt: u32, r: u32) -> super::SavedWarmPoolPolicy {
    serde_json::from_value::<WireWarmPoolPolicy>(policy_row(v, rt, r, true))
        .unwrap()
        .spec
}
fn set_pols(d: &mut DrillState) {
    (d.seed_policy_restores, d.seed_policy_written) = (
        vec![mp(2, 1, 2), mp(4, 2, 2)],
        vec![mp(2, 2, 1), mp(4, 3, 1)],
    );
}
#[tokio::test]
async fn dry_run_loopback_worker_read_error_and_template_gates() {
    for s in "|empty;http://dp.invalid|cleartext;http://127.example.invalid|cleartext;https://u:p@dp.invalid|credentials;https://dp.invalid/p|path prefix;https://dp.invalid?x=1|query".split(';') {
        let (bad, sub) = s.split_once('|').unwrap();
        assert!(validate_data_plane_origin(bad).unwrap_err().to_string().contains(sub));
    }
    for ok in ["127.0.0.1", "127.0.0.2", "[::1]", "LOCALHOST"] {
        assert!(is_loopback(
            &validate_data_plane_origin(&format!("http://{ok}:8")).unwrap()
        ));
    }
    for s in "1|//evil.invalid/v1|scheme-relative;1|/\\evil.invalid/v1|scheme-relative;0|http://127.example.invalid/v1|refusing cleartext".split(';') {
        let p: Vec<_> = s.split('|').collect();
        let r = resolve_events_url(p[1], (p[0] == "1").then_some("http://127.0.0.1:8080"), "https://cp.invalid");
        assert!(r.unwrap_err().to_string().contains(p[2]));
    }
    let pg: UpgradeNodePage = serde_json::from_value(
        json!({ "generation": 2, "nodes": [runtime_node_json(WORKER_A, "w")] }),
    )
    .unwrap();
    let (pages, s, env_ref) = ([pg], str::to_string, E1.parse().unwrap());
    let spec = (s("x86_64"), s("firecracker"), s("1.14.1"), s(KERNEL));
    for s in "k8s|ready|1|2|db timeout|00;k8s|full|2|2||10;k8s|empty|0|0||10;k8s|degraded|0|2||10;k8s|draining|0|2||00;k8s|ready|0|2|drainv2|00;k8s|ready|0|2|stalepol|00;k8s|unavailable|0|2||00;space|ready|0|2||11;space|warming|0|2||10;k8s|ready|0|2|nostatus|00".split(';') {
        let p: Vec<_> = s.split('|').collect();
        let mut wv = worker_json(WORKER_A, "w", p[0], false);
        wv["drain_engine"] = json!((p[4] == "drainv2").then_some("v2"));
        let mut w: AdminNodeResponse = serde_json::from_value(wv).unwrap();
        w.scheduling_status = Some(p[1].into());
        w.status = w.status.filter(|_| p[4] != "nostatus");
        let is_err = !p[4].is_empty() && !matches!(p[4], "drainv2" | "stalepol" | "nostatus");
        w.read_state_error = is_err.then(|| p[4].into());
        w.network_slots.leased = p[2].parse().ok();
        w.network_slots.max_slots = p[3].parse().ok();
        let ws = [w];
        let now = ["2026-10-26T12:01:00Z", "2026-10-26T12:10:00Z"][usize::from(p[4] == "stalepol")];
        let ts = (None, None, now.parse().unwrap());
        let fl = Fleet::new(&ws, &pages, (env_ref, &spec, ts, 2));
        let got = (fl.allows(&ws[0]), fl.can_place(&ws[0]));
        assert_eq!(got, (p[5].starts_with('1'), p[5].ends_with('1')));
    }
    let w_ok: AdminNodeResponse =
        serde_json::from_value(worker_json(WORKER_A, "w", "k8s", false)).unwrap();
    let ts_ok = (None, None, "2026-10-26T12:01:00Z".parse().unwrap());
    let mut lag_node = runtime_node_json(WORKER_A, "w");
    lag_node["applied_current"] = json!(false);
    lag_node["conformance"] = json!("diverges");
    let lag_pg: UpgradeNodePage =
        serde_json::from_value(json!({ "generation": 2, "nodes": [lag_node] })).unwrap();
    assert!(
        !Fleet::new(
            std::slice::from_ref(&w_ok),
            &[lag_pg],
            (env_ref, &spec, ts_ok, 2)
        )
        .allows(&w_ok)
    );
    assert!(
        !Fleet::new(
            std::slice::from_ref(&w_ok),
            &pages,
            (env_ref, &spec, ts_ok, 3)
        )
        .allows(&w_ok)
    );
    let mut exp_node = runtime_node_json(WORKER_A, "w");
    exp_node["policy_received_at"] = json!("2026-10-26T12:04:55Z");
    let exp_pg: UpgradeNodePage =
        serde_json::from_value(json!({ "generation": 2, "nodes": [exp_node] })).unwrap();
    let ts_exp = (None, None, "2026-10-26T12:05:00Z".parse().unwrap());
    assert!(
        !Fleet::new(
            std::slice::from_ref(&w_ok),
            &[exp_pg],
            (env_ref, &spec, ts_exp, 2)
        )
        .allows(&w_ok)
    );
    let (dir, mock0) = (tempfile::tempdir().unwrap(), DrillMock::new(""));
    let (cid, mock) = (mock0.cluster_id, Arc::new(Mutex::new(mock0)));
    let state_path = dir.path().join("drill state.json");
    let mk_rel = |id, h, t: &[&str], p: &[u32], d| {
        let ts = t.iter().map(|s| (*s).into()).collect();
        serde_json::from_value(rel_row(id, h, ts, p, d)).unwrap()
    };
    let r_unp = mk_rel(ORIG_ID, INC_HASH, &["latest"], &[], 20);
    let r_eph = mk_rel(EPH_ID, SEED_HASH, &[], &[2], 26);
    let (eph_u, orig_u) = (EPH_ID.parse().unwrap(), ORIG_ID.parse().unwrap());
    let (p2, p24) = ([mp(2, 1, 2)], [mp(2, 1, 2), mp(4, 1, 2)]);
    let g1 = incumbents((&[r_unp, r_eph], &[eph_u], &p2, &[]));
    assert_eq!(g1, [(orig_u, 1)]);
    let r2a = mk_rel(ORIG_ID, INC_HASH, &[], &[2], 20);
    let r2b = mk_rel(STALE_ID, STALE_HASH, &[], &[4], 18);
    assert_eq!(incumbents((&[r2a, r2b], &[], &p24, &[])).len(), 1);
    let r_s = mk_rel(STALE_ID, STALE_HASH, &["latest"], &[2], 18);
    let r_o = mk_rel(ORIG_ID, INC_HASH, &["canary"], &[2], 20);
    assert_eq!(incumbents((&[r_s, r_o], &[], &p2, &[])).len(), 2);
    with_server(admin_app(Arc::clone(&mock)), |c| async move {
        let sp = &state_path;
        let dr = format!("--environment {E1} --dry-run");
        let dr_kp = format!("{dr} --expected-kernel-prefix 6.12. --json");
        let p = run_json(&c, sp, &dr_kp).await;
        assert!(p["dry_run"] == true && !sp.exists());
        assert!(p["eligible_worker_count"] == 2 && p["cross_node_eligible"] == true);
        assert_drill_err(
            &c,
            sp,
            &format!("{dr} --expected-kernel-prefix 6.6."),
            "catalog kernel",
        )
        .await;
        for s2 in ["1|k8s|share a node group", "0|space|Direct"] {
            let q: Vec<_> = s2.split('|').collect();
            mock.lock().await.split_groups = q[0] == "1";
            mock.lock().await.managed_by = q[1];
            let pj = run_json(&c, sp, &format!("{dr} --json")).await;
            assert!(pj["eligible_worker_count"] == 2 && pj["cross_node_eligible"] == false);
            assert_drill_err(&c, sp, &format!("{dr} --require-cross-node"), q[2]).await;
        }
        mock.lock().await.managed_by = "k8s";
        let sh = format!("seed@{STALE_HASH}");
        for (t, m) in [("seed:latest", "digest-pinned"), (&sh, "cannot verify")] {
            assert_drill_err(&c, sp, &format!("{dr} --drill-template {t}"), m).await;
        }
        let inc_t = format!("{dr} --drill-template seed@{INC_HASH}");
        for def in [Some(E0), None] {
            mock.lock().await.default_env = def;
            assert_drill_err(&c, sp, &inc_t, "environment twins").await;
        }
        upd(&mock, |g| *g = DrillMock::with_cid(cid, "happy_409s")).await;
        let base_f = format!("--environment {E1} --poll-interval 0.005s --json");
        let r = run_json(&c, sp, &format!("{base_f} --expected-kernel-prefix 6.12.")).await;
        assert!(r["drill_template"] == format!("seed@{SEED_HASH}") && r["guest_kernel"] == KERNEL);
        let nodes_ok = r["origin_worker_node_id"] == WORKER_A;
        assert!(nodes_ok && r["destination_worker_node_id"] == WORKER_B);
        assert!(r["same_node_verified"] == true && r["cross_node_verified"] == true);
        assert!(r["eligible_worker_count"] == 2 && r["snapshot_storage_location"] == "both");
        let g = mock.lock().await;
        assert!(!g.worker_a_cordoned && g.sandbox_deleted && g.eph.1);
        assert!(g.tags.0.is_empty() && g.pol.0 == [1, 2]);
        assert_eq!(g.tags.1, ["01900000-0000-7000-8000-000000000015", ORIG_ID]);
        let auth = format!("Bearer {TOKEN}");
        for (a, ac) in &g.sse.2 {
            assert!(a.as_deref() == Some(&auth) && ac.as_deref() == Some("text/event-stream"));
        }
        drop(g);
        let store = test_store(sp, cid);
        assert!(store.load().unwrap().unwrap().drill.is_empty() && store.reset().unwrap());
        reset_mock(&mock, "").await;
        mock.lock().await.managed_by = "space";
        let res = run_json(&c, sp, &base_f).await;
        assert!(res["eligible_worker_count"] == 2 && res["cross_node_verified"] == false);
        let pu = |s: &str| s.parse::<Uuid>().unwrap();
        let (wa, org, eu) = (pu(WORKER_A), pu(ORG_ID), pu(EPH_ID));
        let exp_k = format!("runtime-drill-sbx-{CLUSTER_ID}");
        edit_drill(&store, |d| {
            (d.cordoned_node_ids, d.ephemeral_release_ids) = (vec![wa], vec![eu]);
            d.pending_sandbox = Some((exp_k.clone(), org, format!("seed@{SEED_HASH}")));
            set_pols(d);
        });
        let flags = format!("--environment {E1} --poll-interval 0.005s");
        upd(&mock, |g| {
            (g.pol, g.worker_a_cordoned) = (([2, 3], [1, 1], [true, true]), true);
            (g.e1_state, g.fault, g.bld.0, g.eph.1) = ("blocked", "no_sbx_post", true, false);
        })
        .await;
        assert_drill_err(&c, sp, &flags, "remains cordoned").await;
        assert!(mock.lock().await.worker_a_cordoned);
        let uc = format!("{flags} --cleanup-only --uncordon-nodes");
        assert_drill_err(&c, sp, &uc, "expired (>=23h)").await;
        assert!(!mock.lock().await.worker_a_cordoned);
        (mock.lock().await.named_sandbox, mock.lock().await.fault) = (Some(exp_k), "eph_adopted");
        assert_drill_err(&c, sp, &uc, "non-drill tags").await;
        assert!(mock.lock().await.sandbox_deleted && mock.lock().await.pol.0 == [1, 2]);
        assert!(!load_drill(&store).ephemeral_release_ids.is_empty());
        let ac = run_json(&c, sp, &format!("{uc} --clear-pending --json")).await;
        assert!(ac["cleared_pending"] == true && !mock.lock().await.eph.1);
        assert!(load_drill(&store).is_empty() && store.reset().unwrap());
    })
    .await;
}
#[tokio::test]
async fn failure_paths_preserve_policy_restores_and_recovery_locks() {
    let (dir, mock0) = (tempfile::tempdir().unwrap(), DrillMock::new("wake2_fail"));
    let (cid, mock) = (mock0.cluster_id, Arc::new(Mutex::new(mock0)));
    with_server(admin_app(Arc::clone(&mock)), |c| async move {
        let (sp, flags) = (
            &dir.path().join("drill fail state.json"),
            format!("--environment {E1} --poll-interval 0.005s"),
        );
        assert_drill_err(&c, sp, &flags, "restore_failed").await;
        assert_eq!(mock.lock().await.pol.0, [1, 2]);
        let store = test_store(sp, cid);
        for s in "node_local|stayed node_local;none|not in object storage (none);migrate_wake1|same-node wake;ambig_seed|ambiguous seed releases".split(';') {
            let (flt, msg) = s.split_once('|').unwrap();
            reset_mock(&mock, flt).await;
            let fl = if flt == "node_local" {
                format!("{flags} --operation-timeout 0.2s")
            } else {
                flags.clone()
            };
            assert_drill_err(&c, sp, &fl, msg).await;
        }
        assert!(!mock.lock().await.eph.1 && mock.lock().await.pol.0 == [2, 3]);
        upd(&mock, |g| (g.fault, g.step) = ("tag_put_err", 0)).await;
        assert_drill_err(&c, sp, &flags, "post_commit_tag_err").await;
        assert!(!load_drill(&store).temp_retain_tags.is_empty());
        let mut def_st = UpgradeStateStore::new(None, ci(cid), false).unwrap();
        let mut alt_st = test_store(&sp.parent().unwrap().join("other.json"), cid);
        let cap_res = c.upgrade_state_command(true, None, false, None, false, false).await;
        assert!(cap_res.is_err() && !def_st.path().exists());
        assert!(def_st.hold_lock_no_drill().is_err() && alt_st.hold_drill_locks().is_err());
        upd(&mock, |g| (g.fault, g.step) = ("policy_4vcpu_err", 0)).await;
        assert_drill_err(&c, &sp.parent().unwrap().join("./drill fail state.json"), &flags, "restore seed policy (4 vcpu)").await;
        assert!(load_drill(&store).seed_policy_restores.len() == 1 && !load_drill(&store).temp_retain_tags.is_empty());
        upd(&mock, |g| (g.fault, g.pol.0[1]) = ("", 7)).await;
        assert_drill_err(&c, sp, &flags, "changed externally").await;
        assert_eq!(load_drill(&store).seed_policy_restores.len(), 1);
        let _ = run_drill(&c, sp, &format!("{flags} --cleanup-only --clear-pending")).await.unwrap();
        assert!(load_drill(&store).temp_retain_tags.is_empty() && def_st.hold_lock_no_drill().is_ok());
        drop(def_st);
        assert!(store.reset().unwrap());
    })
    .await;
}
#[tokio::test]
async fn pending_build_and_sandbox_recovery_preserve_journal() {
    let (dir, mock0) = (tempfile::tempdir().unwrap(), DrillMock::new("build_401"));
    let (cid, mock) = (mock0.cluster_id, Arc::new(Mutex::new(mock0)));
    with_server(admin_app(Arc::clone(&mock)), |c| async move {
        let sp = &dir.path().join("s.json");
        let flags = format!("--environment {E1} --poll-interval 0.005s");
        let store = test_store(sp, cid);
        let co = format!("{flags} --cleanup-only");
        let cc = format!("{co} --clear-pending");
        let tpl = format!("seed@{SEED_HASH}");
        assert_drill_err(&c, sp, &flags, "HTTP 401").await;
        assert!(store.reset().unwrap() && mock.lock().await.pol.0 == [1, 2]);
        reset_mock(&mock, "").await;
        mock.lock().await.bld.1 = "publish_failed";
        assert_drill_err(&c, sp, &flags, "publish_failed").await;
        let pf_ok = !mock.lock().await.eph.1 && mock.lock().await.pol.0 == [2, 3];
        assert!(pf_ok && load_drill(&store).pending_seed_build.is_some());
        assert_drill_err(&c, sp, &co, "ambiguous seed releases").await;
        mock.lock().await.eph.1 = true;
        let _ = run_drill(&c, sp, &co).await.unwrap();
        assert!(load_drill(&store).is_empty() && mock.lock().await.pol.0 == [1, 2]);
        reset_mock(&mock, "sbx_503_then_401").await;
        assert_drill_err(&c, sp, &flags, "HTTP 401").await;
        assert!(load_drill(&store).pending_sandbox.is_some());
        mock.lock().await.fault = "no_sbx_post";
        assert_drill_err(&c, sp, &co, "unresolved").await;
        let (eph_u, fk) = (EPH_ID.parse().unwrap(), || Uuid::now_v7().to_string());
        edit_drill(&store, |d| d.ephemeral_release_ids = vec![eph_u]);
        mock.lock().await.fault = "org_op_busy";
        (mock.lock().await.bld.0, mock.lock().await.eph) = (true, (false, false));
        let _ = run_drill(&c, sp, &cc).await.unwrap();
        assert!(mock.lock().await.eph.1 && store.reset().unwrap());
        reset_mock(&mock, "build_409_unverified").await;
        assert_drill_err(&c, sp, &flags, "HTTP 409").await;
        let s_rec = store.load().unwrap().unwrap();
        assert!(s_rec.ensure_no_active_drill(sp).is_ok() && mock.lock().await.pol.0 == [1, 2]);
        reset_mock(&mock, "build_409_unresolved").await;
        assert_drill_err(&c, sp, &flags, "HTTP 409").await;
        let s0 = store.load().unwrap().unwrap();
        assert!(s0.ensure_no_active_drill(sp).is_err());
        let tf = format!("--environment {E1} --drill-template {tpl}");
        (mock.lock().await.bld.1, mock.lock().await.fault) = ("running", "build_409_running");
        assert_drill_err(&c, sp, &format!("{tf} --clear-pending"), "still running").await;
        edit_drill(&store, |d| {
            d.pending_seed_build.as_mut().unwrap().job_id = None;
        });
        (mock.lock().await.bld.1, mock.lock().await.fault) = ("failed", "build_409_unresolved");
        assert_drill_err(&c, sp, &tf, "unresolved").await;
        mock.lock().await.e1_state = "blocked";
        let cj = run_json(&c, sp, &format!("{cc} --json")).await;
        assert!(cj["cleared_pending"] == true && !mock.lock().await.eph.1);
        let env_e1 = E1.parse().unwrap();
        let set_pb = |ik: &str, br| {
            let pb = super::PendingDrillSeedBuild::new(ik.into(), env_e1, br);
            edit_drill(&store, |d| d.pending_seed_build = Some(pb));
        };
        mock.lock().await.e1_state = "allowed";
        upd(&mock, |g| (g.fault, g.bld.0) = ("probe_409_only", false)).await;
        set_pb(CLUSTER_ID, Some(vec![]));
        assert_drill_err(&c, sp, &co, "unresolved").await;
        assert!(load_drill(&store).pending_seed_build.is_some());
        set_pb(&fk(), Some(vec![]));
        mock.lock().await.fault = "resume_401";
        assert_drill_err(&c, sp, &flags, "HTTP 401").await;
        assert!(load_drill(&store).pending_seed_build.is_some());
        upd(&mock, |g| (g.fault, g.bld.0) = ("", true)).await;
        set_pb(CLUSTER_ID, None);
        assert_drill_err(&c, sp, &flags, "unresolved").await;
        upd(&mock, |g| (g.fault, g.bld.0) = ("policy_down", false)).await;
        set_pb(&fk(), None);
        let ct = run_drill(&c, sp, &co).await.unwrap();
        assert!(ct.contains("CLEANUP COMPLETE") && store.reset().unwrap());
        upd(&mock, |g| *g = DrillMock::with_cid(cid, "")).await;
        upd(&mock, |g| (g.bld, g.pol.0) = ((true, "succeeded"), [2, 3])).await;
        mock.lock().await.pol.1 = [1, 1];
        edit_drill(&store, set_pols);
        set_pb(&fk(), Some(vec![]));
        assert!(run_drill(&c, sp, &co).await.is_ok() && mock.lock().await.eph.1);
        assert!(mock.lock().await.pol.0 == [1, 2] && store.reset().unwrap());
    })
    .await;
}
#[tokio::test]
async fn cordon_errors_still_on_and_policy_drift_guards() {
    let (dir, mock0) = (tempfile::tempdir().unwrap(), DrillMock::new("cordon_409"));
    let (cid, mock) = (mock0.cluster_id, Arc::new(Mutex::new(mock0)));
    with_server(admin_app(Arc::clone(&mock)), |c| async move {
        let sp = &dir.path().join("guards.json");
        let flags = format!("--environment {E1} --poll-interval 0.005s");
        let store = test_store(sp, cid);
        assert_drill_err(&c, sp, &flags, "cordon_rejected").await;
        assert!(load_drill(&store).cordoned_node_ids.is_empty());

        reset_mock(&mock, "cordon_503").await;
        let short = format!("{flags} --operation-timeout 0.2s");
        assert_drill_err(&c, sp, &short, "did not settle").await;
        assert_eq!(
            load_drill(&store).cordoned_node_ids,
            vec![WORKER_A.parse::<Uuid>().unwrap()]
        );
        mock.lock().await.fault = "";
        let _ = run_drill(&c, sp, &format!("{flags} --cleanup-only --uncordon-nodes"))
            .await
            .unwrap();
        assert!(load_drill(&store).is_empty());

        for (flt, msg, def_e1) in [
            ("still_on", "still on", false),
            ("pol_bump_final", "policy changed during drill", false),
            (
                "pol_def_seed",
                "policy default changed during seed build",
                true,
            ),
        ] {
            reset_mock(&mock, flt).await;
            if def_e1 {
                mock.lock().await.default_env = Some(E1);
            }
            assert_drill_err(&c, sp, &flags, msg).await;
            assert!(load_drill(&store).is_empty());
        }
    })
    .await;
}
