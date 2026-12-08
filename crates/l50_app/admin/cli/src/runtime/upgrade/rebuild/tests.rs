use super::{ExtraRebuiltSpec, RebuildTemplatesArgs, RebuildTemplatesModeArg};
use crate::{
    admin_client::{AdminClient, CliError},
    runtime::tests::{E0, E1, with_server},
};
use axum::{
    Json, Router,
    extract::{Path as P, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use clap::{Parser, ValueEnum};
use serde_json::{Value, json};
use std::{
    path::Path,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Mutex, watch};
use uuid::Uuid;

const SEED_OLD_REL: &str = "01900000-0000-7000-8000-000000000101";
const SEED_NEW_REL: &str = "01900000-0000-7000-8000-000000000102";
const RT_OLD_REL: &str = "01900000-0000-7000-8000-000000000201";
const RT_NEW_TWIN_REL: &str = "01900000-0000-7000-8000-000000000202";
const RT_NEW_ORIG_REL: &str = "01900000-0000-7000-8000-000000000203";
const EXTRA_REL: &str = "01900000-0000-7000-8000-000000000301";
const H_SEED_OLD: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
const H_SEED_NEW: &str = "sha256:1212121212121212121212121212121212121212121212121212121212121212";
const H_RT_OLD: &str = "sha256:2121212121212121212121212121212121212121212121212121212121212121";
const H_RT_NEW: &str = "sha256:2323232323232323232323232323232323232323232323232323232323232323";
const H_EXTRA: &str = "sha256:3131313131313131313131313131313131313131313131313131313131313131";
type SharedMock = Arc<Mutex<MockCluster>>;
type S = State<SharedMock>;
fn jresp(v: Value) -> Response {
    Json(v).into_response()
}
fn rel_row(id: &str, tpl: &str, hash: &str, latest: bool, ts: &str) -> Value {
    json!({ "id": id, "template_name": tpl, "runtime": "fc", "content_hash": hash, "tags": if latest { vec!["latest"] } else { vec![] }, "created_at": ts })
}
fn pool_row(rel: (&str, &str, &str), shape: (u64, u64, u64), owner: &str, enabled: bool) -> Value {
    json!({ "id": Uuid::now_v7().to_string(), "template_release_id": rel.0, "template_name": rel.1, "content_hash": rel.2, "vcpu": shape.0, "memory_mib": shape.1, "disk_mib": 8192, "target_ready_slots": shape.2, "refill_per_tick": 1, "max_warming_slots": 2, "namespace": "space", "enabled": enabled, "encryptable": false, "managed_by": owner, "warming_slots": 0, "ready_slots": 0, "claimed_slots": 0, "created_at": "2026-06-01T00:00:00Z", "updated_at": "2026-12-07T01:00:06Z" })
}
fn pol_row(tpl: &str, vcpu: u64, mem: u64, min_slots: u64, retain: u64) -> Value {
    json!({ "template_name": tpl, "runtime": "fc", "vcpu": vcpu, "memory_mib": mem, "min_ready_slots": min_slots, "max_ready_slots": 6, "refill_per_tick": 1, "max_warming_slots": 2, "retain_releases": retain, "enabled": true, "updated_at": "2026-06-01T00:00:00Z" })
}
fn shape_u64(b: &Value, k: &str) -> (u64, u64, u64) {
    let u = |f| b[f].as_u64().unwrap();
    (u("vcpu"), u("memory_mib"), u(k))
}
#[derive(Default)]
struct MockCluster {
    cluster_id: Option<&'static str>,
    default_env: Option<&'static str>,
    target_state: &'static str,
    releases: Vec<Value>,
    pools: Vec<Value>,
    policies: Vec<Value>,
    events: Vec<String>,
    submitted_builds: Vec<(String, Option<String>, Value)>,
    seed_409_once: Option<&'static str>,
    seed_build_list_state: Option<&'static str>,
    stall_post_build: bool,
    mid_build_manual_pool: bool,
    status_503_once: bool,
    releases_503_after_seed: usize,
    stall_rt_build: bool,
    cache_hit_no_new_release: bool,
    stall_pool_ready: bool,
    switch_cluster_on_pool_wait: bool,
    autoscale_seed_policy_io: bool,
    fail_on_tag_call: Option<usize>,
    interrupt_on_first_tag: bool,
    sig_tx: Option<watch::Sender<Option<&'static str>>>,
    twin_tag_503s: usize,
    tag_calls: usize,
    pool_reads: AtomicUsize,
}
impl MockCluster {
    fn standard() -> Self {
        let bare = H_EXTRA.strip_prefix("sha256:").unwrap();
        let (t0, t_anc) = ("2026-06-01T00:00:00Z", "2026-01-01T00:00:00Z");
        let anc_id = "01900000-0000-7000-8000-000000000100";
        let h_anc = "sha256:1010101010101010101010101010101010101010101010101010101010101010";
        let rt_k = (RT_OLD_REL, "code-runtime", H_RT_OLD);
        let ex_k = (EXTRA_REL, "worker-app", bare);
        let rt_p = pool_row(rt_k, (2, 2048, 3), "manual", true);
        let ex_p = pool_row(ex_k, (2, 1024, 1), "manual", true);
        let r0 = rel_row(anc_id, "seed", h_anc, false, t_anc);
        let r1 = rel_row(SEED_OLD_REL, "seed", H_SEED_OLD, true, t0);
        let r2 = rel_row(RT_OLD_REL, "code-runtime", H_RT_OLD, true, t0);
        let r3 = rel_row(EXTRA_REL, "worker-app", bare, false, "2026-11-01T00:00:00Z");
        let mut s = Self::default();
        (s.default_env, s.target_state) = (Some(E1), "allowed");
        (s.releases, s.pools) = (vec![r0, r1, r2, r3], vec![rt_p, ex_p]);
        s.policies = vec![pol_row("seed", 2, 1024, 2, 1)];
        s
    }
    fn clone_live(prev: &Self) -> Self {
        let mut s = Self::standard();
        (s.releases, s.pools) = (prev.releases.clone(), prev.pools.clone());
        s.policies.clone_from(&prev.policies);
        s
    }
}
fn write_custom_io(path: &Path) {
    let doc = json!([{ "template_name": "code-runtime", "vcpu": 2, "memory_mib": 2048, "disk_io_max_operations_per_sec": 20000, "disk_io_max_bandwidth_mib_per_sec": 250 }, { "template_name": "seed", "vcpu": 4, "memory_mib": 4096, "disk_io_max_operations_per_sec": 18000, "disk_io_max_bandwidth_mib_per_sec": 220 }]);
    std::fs::write(path, serde_json::to_vec(&doc).unwrap()).unwrap();
}
async fn get_pools(State(st): State<SharedMock>) -> Json<Vec<Value>> {
    let mut s = st.lock().await;
    let prev_reads = s.pool_reads.fetch_add(1, Ordering::SeqCst);
    let has_seed = s.releases.iter().any(|r| r["id"] == SEED_NEW_REL);
    let is_sn = |p: &Value| p["template_release_id"] == SEED_NEW_REL && p["vcpu"] == 2;
    if s.autoscale_seed_policy_io && has_seed && !s.pools.iter().any(is_sn) {
        s.events.push("autoscale_seed:seed".into());
        let ns = (SEED_NEW_REL, "seed", H_SEED_NEW);
        s.pools.push(pool_row(ns, (2, 1024, 2), "autoscaler", true));
    }
    if s.switch_cluster_on_pool_wait && prev_reads >= 1 {
        s.cluster_id = Some("01900000-0000-7000-8000-00000000c1b1");
    }
    if !s.stall_pool_ready && prev_reads >= 1 {
        for p in s.pools.iter_mut().filter(|p| p["enabled"] == true) {
            p["ready_slots"] = p["target_ready_slots"].clone();
        }
    }
    Json(s.pools.clone())
}
async fn put_pool(State(st): State<SharedMock>, Json(b): Json<Value>) -> Response {
    assert!(b.get("namespace").is_none());
    let mut s = st.lock().await;
    let tpl = b["template_name"].as_str().unwrap().to_string();
    let rel_id = b["template_release_id"].as_str().unwrap();
    let req_h = b.get("content_hash").and_then(Value::as_str);
    let hit = s.releases.iter().find(|r| {
        let ok_h = req_h.is_none_or(|h| r["content_hash"] == h);
        r["id"] == rel_id && r["template_name"] == tpl && ok_h
    });
    let hash_opt = hit.and_then(|r| r["content_hash"].as_str());
    let Some(stored) = hash_opt.map(String::from) else {
        return (StatusCode::NOT_FOUND, "release mismatch").into_response();
    };
    let sh = shape_u64(&b, "target_ready_slots");
    s.events.push(format!("put_pool:{tpl}:{}", sh.0));
    if let Some(ex) = s.pools.iter_mut().find(|p| {
        p["template_release_id"] == rel_id && p["vcpu"] == sh.0 && p["memory_mib"] == sh.1
    }) {
        (ex["managed_by"], ex["target_ready_slots"]) = (json!("manual"), json!(sh.2));
        ex["enabled"] = b["enabled"].clone();
        return jresp(ex.clone());
    }
    let en = b["enabled"].as_bool().unwrap();
    let row = pool_row((rel_id, &tpl, &stored), sh, "manual", en);
    s.pools.push(row.clone());
    jresp(row)
}
async fn retire_pool(State(st): S, P(spec): P<String>) -> Response {
    let Some(id) = spec.strip_suffix(":retire") else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let mut s = st.lock().await;
    s.events.push(format!("retire_pool:{id}"));
    if let Some(ex) = s.pools.iter_mut().find(|p| p["id"] == id) {
        (ex["enabled"], ex["target_ready_slots"]) = (json!(false), json!(0));
        return StatusCode::NO_CONTENT.into_response();
    }
    StatusCode::NOT_FOUND.into_response()
}
async fn put_policy(State(st): State<SharedMock>, Json(b): Json<Value>) -> Json<Value> {
    let mut s = st.lock().await;
    let tpl = b["template_name"].as_str().unwrap().to_string();
    let (vc, ret) = (&b["vcpu"], &b["retain_releases"]);
    s.events.push(format!("put_policy:{tpl}:{vc}:retain={ret}"));
    let has_io = b.get("disk_io_max_operations_per_sec").is_some();
    let mut row = b.clone();
    (row["runtime"], row["updated_at"]) = (json!("fc"), json!("2026-12-07T01:00:10Z"));
    row["disk_io_source"] = json!(has_io.then_some("warm_pool"));
    match s.policies.iter_mut().find(|p| {
        p["template_name"] == tpl && p["vcpu"] == b["vcpu"] && p["memory_mib"] == b["memory_mib"]
    }) {
        Some(ex) => *ex = row.clone(),
        None => s.policies.push(row.clone()),
    }
    if b["enabled"] == true && has_io && (tpl != "seed" || b["vcpu"] == 4) {
        let sh = shape_u64(&b, "min_ready_slots");
        let is_man = |p: &Value| {
            let new_r =
                p["template_release_id"] != RT_OLD_REL && p["template_release_id"] != SEED_OLD_REL;
            p["template_name"] == tpl && p["vcpu"] == sh.0 && p["managed_by"] == "manual" && new_r
        };
        if !s.pools.iter().any(is_man) {
            let has_o = s.releases.iter().any(|r| r["id"] == RT_NEW_ORIG_REL);
            let orig = tpl == "code-runtime" && s.default_env == Some(E0) && has_o;
            let (rid, nh) = match (tpl.as_str(), orig) {
                ("seed", _) => (SEED_NEW_REL, H_SEED_NEW),
                (_, true) => (RT_NEW_ORIG_REL, H_RT_NEW),
                _ => (RT_NEW_TWIN_REL, H_RT_NEW),
            };
            let mut seeded = pool_row((rid, &tpl, nh), sh, "autoscaler", true);
            seeded["updated_at"] = json!("2026-12-07T01:00:11Z");
            s.pools
                .retain(|p| !(p["template_release_id"] == rid && p["vcpu"] == sh.0));
            s.pools.push(seeded);
        }
    }
    Json(row)
}
async fn post_build(State(st): S, P(t): P<String>, h: HeaderMap, Json(b): Json<Value>) -> Response {
    if st.lock().await.stall_post_build {
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let mut s = st.lock().await;
    let hv = h
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    s.events.push(format!("post_build:{t}"));
    s.submitted_builds.push((t.clone(), hv, b));
    let jid = Uuid::now_v7().to_string();
    if let Some(kind) = (t == "seed").then(|| s.seed_409_once.take()).flatten() {
        let det = match kind {
            "job" => json!([{ "key": "job_id", "value": jid }]),
            "unknown" | "retryable" => json!([{ "key": "reserved_at", "value": "0" }]),
            _ => json!([]),
        };
        let body = json!({ "code": "conflict", "retryable": kind == "retryable", "details": det });
        return (StatusCode::CONFLICT, Json(body)).into_response();
    }
    if t == "code-runtime" && std::mem::replace(&mut s.mid_build_manual_pool, false) {
        let os = (SEED_OLD_REL, "seed", H_SEED_OLD);
        s.pools.push(pool_row(os, (4, 4096, 1), "manual", true));
    }
    let ok = json!({ "job_id": jid, "template_name": t });
    (StatusCode::ACCEPTED, Json(ok)).into_response()
}
async fn get_builds(State(st): S, P(tpl): P<String>) -> Json<Value> {
    let s = st.lock().await;
    match (tpl.as_str(), s.seed_build_list_state) {
        ("seed", Some(st)) => {
            Json(json!([{ "job_id": Uuid::now_v7(), "template_name": "seed", "state": st }]))
        }
        _ => Json(json!([])),
    }
}
async fn get_build_status(State(st): S, P((tpl, jid)): P<(String, String)>) -> Response {
    let mut s = st.lock().await;
    if std::mem::replace(&mut s.status_503_once, false) {
        return (StatusCode::SERVICE_UNAVAILABLE, "outage").into_response();
    }
    if tpl == "seed"
        && let Some(state) = s.seed_build_list_state
    {
        return jresp(json!({ "job_id": jid, "template_name": tpl, "state": state }));
    }
    if tpl == "code-runtime" && s.stall_rt_build {
        return jresp(json!({ "job_id": jid, "template_name": tpl, "state": "running" }));
    }
    let (rel_id, nh, ts) = match tpl == "seed" {
        true => (SEED_NEW_REL, H_SEED_NEW, "2026-12-07T01:00:01Z"),
        false => (RT_NEW_TWIN_REL, H_RT_NEW, "2026-12-07T01:00:02Z"),
    };
    let hit = tpl == "seed" && s.cache_hit_no_new_release;
    if !hit && !s.releases.iter().any(|r| r["id"] == rel_id) {
        s.releases.push(rel_row(rel_id, &tpl, nh, false, ts));
    }
    let h = if hit { H_SEED_OLD } else { nh };
    jresp(json!({ "job_id": jid, "template_name": tpl, "state": "succeeded", "content_hash": h }))
}
async fn put_tag(State(st): S, P(id): P<String>, Json(b): Json<Value>) -> Response {
    assert_eq!(b["tag"], "latest");
    let mut s = st.lock().await;
    s.tag_calls += 1;
    if s.fail_on_tag_call == Some(s.tag_calls) {
        return (StatusCode::BAD_REQUEST, "injected tag failure").into_response();
    }
    if id == RT_NEW_TWIN_REL {
        s.events.push(format!("put_tag:{id}"));
        if s.twin_tag_503s > 0 {
            s.twin_tag_503s -= 1;
            if let Some(tx) = s.sig_tx.take() {
                let _ = tx.send(Some("SIGINT"));
            }
            return (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response();
        }
        let msg = json!({ "message": format!("not original; tag its original release {RT_NEW_ORIG_REL}") });
        return (StatusCode::CONFLICT, Json(msg)).into_response();
    }
    let hit = s.releases.iter().find(|r| r["id"] == id);
    let tpl_s = hit.map_or("code-runtime", |r| r["template_name"].as_str().unwrap());
    let tpl = tpl_s.to_string();
    if let Some(exp) = b.get("expected_current_release_id").and_then(Value::as_str) {
        let is_exp = |r: &Value| {
            let lat = r["tags"].as_array().unwrap().contains(&json!("latest"));
            r["template_name"] == tpl && r["id"] == exp && lat
        };
        if !s.releases.iter().any(is_exp) {
            return (StatusCode::PRECONDITION_FAILED, "cas mismatch").into_response();
        }
    }
    for r in s.releases.iter_mut().filter(|r| r["template_name"] == tpl) {
        let tags: &[&str] = if r["id"] == id { &["latest"] } else { &[] };
        r["tags"] = json!(tags);
    }
    s.events.push(format!("put_tag:{id}"));
    jresp(json!({ "id": id }))
}
fn mock_router(state: SharedMock) -> Router {
    let cid = "01900000-0000-7000-8000-00000000c1a0";
    let e2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
    let envs = |def: Option<&'static str>, st: &'static str| {
        let row = |e, s| json!({ "environment_ref": e, "state": s, "memory_retired": false });
        json!({ "generation": 7, "default_environment_ref": def, "legacy_unbound_allowed": false, "environments": [row(E0, "allowed"), row(E1, st), row(e2, "allowed")] })
    };
    let rels = |State(st): State<SharedMock>| async move {
        let mut s = st.lock().await;
        if s.releases.iter().any(|r| r["id"] == SEED_NEW_REL) && s.releases_503_after_seed > 0 {
            s.releases_503_after_seed -= 1;
            return (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response();
        }
        jresp(json!(s.releases))
    };
    let api = Router::new()
        .route("/cluster", get(move |State(st): State<SharedMock>| async move { Json(json!({ "id": st.lock().await.cluster_id.unwrap_or(cid), "name": "alpha" })) }))
        .route("/runtime-environments", get(move |State(st): State<SharedMock>| async move { let s = st.lock().await; Json(envs(s.default_env, s.target_state)) }))
        .route("/warm-pool-policy-capabilities", get(|| async { Json(json!({ "disk_io": { "max_operations_per_sec": 25000, "max_bandwidth_mib_per_sec": 300 } })) }))
        .route("/template-releases", get(rels))
        .route("/warm-pools", get(get_pools).put(put_pool))
        .route("/warm-pools/{spec}", post(retire_pool))
        .route("/warm-pool-policies", get(|State(st): State<SharedMock>| async move { Json(st.lock().await.policies.clone()) }).put(put_policy))
        .route("/system-templates/{template}/builds", post(post_build))
        .route("/templates/{template}/builds", get(get_builds))
        .route("/templates/{template}/builds/{job_id}", get(get_build_status))
        .route("/template-releases/{release_id}/tag", put(put_tag));
    Router::new().nest("/admin/api/v1", api).with_state(state)
}
#[derive(Parser)]
struct T {
    #[command(flatten)]
    a: RebuildTemplatesArgs,
}
type MockOut = (Result<Value, CliError>, SharedMock);
async fn run_mock(mut m: MockCluster, extra: &str, sf: &Path) -> MockOut {
    let d = sf.display();
    let raw = format!("t --environment {E1} --json --state-file {d} {extra}");
    let args = T::try_parse_from(raw.split_whitespace()).unwrap().a;
    let (sig_tx, sig_rx) = watch::channel(None);
    m.sig_tx = m.interrupt_on_first_tag.then_some(sig_tx);
    let shared = Arc::new(Mutex::new(m));
    let (clone, mut slot) = (Arc::clone(&shared), None);
    let out = &mut slot;
    with_server(mock_router(shared), |c: AdminClient| async move {
        *out = Some(c.run_rebuild(args, sig_rx).await);
    })
    .await;
    let val = slot.unwrap().map(|s| serde_json::from_str(&s).unwrap());
    (val, clone)
}
async fn run_err(m: MockCluster, extra: &str, sf: &Path) -> String {
    run_mock(m, extra, sf).await.0.unwrap_err().to_string()
}
fn event_pos(events: &[String], needle: &str) -> usize {
    let idx = events.iter().position(|e| e == needle);
    idx.unwrap_or_else(|| panic!("missing {needle} in {events:?}"))
}

#[test]
fn rebuild_cli_and_spec_parsing_contracts() {
    let sub = format!("c runtime upgrade rebuild-templates --environment {E1}");
    crate::cli::Cli::try_parse_from(sub.split_whitespace()).unwrap();
    for &m in RebuildTemplatesModeArg::value_variants() {
        let got = RebuildTemplatesModeArg::from_str(&m.to_string(), false).unwrap();
        assert_eq!(got, m);
    }
    let _ = RebuildTemplatesModeArg::from_str("bogus", false).unwrap_err();
    let bare = H_EXTRA.strip_prefix("sha256:").unwrap();
    let exp_id = Some(Uuid::parse_str(EXTRA_REL).unwrap());
    for (sep, h) in [('@', H_EXTRA), (':', H_EXTRA), (':', bare)] {
        let p = ExtraRebuiltSpec::from_str(&format!("worker-app{sep}{h}={EXTRA_REL}")).unwrap();
        assert!(p.template_name.as_str() == "worker-app" && p.release_id == exp_id);
    }
    for bad in ["no-delim", "a@not-hex", "a@sha256:aa=bad"] {
        let _ = ExtraRebuiltSpec::from_str(bad).unwrap_err();
    }
}
#[tokio::test]
async fn dry_run_validates_target_and_previews_without_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let sf = dir.path().join("state.json");
    let mut blk = MockCluster::standard();
    blk.target_state = "blocked";
    let blk_e = run_err(blk, "--dry-run", &sf).await;
    assert!(blk_e.contains("does not execute"));
    let extra = format!("--dry-run --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}");
    let mut dry = MockCluster::standard();
    dry.releases[0]["tags"] = json!([dry.releases[0]["content_hash"].clone()]);
    let (res, mock) = run_mock(dry, &extra, &sf).await;
    let out = res.unwrap();
    let gr = &out["policy_guards"][0]["guarded_retain_releases"];
    assert!(out["dry_run"] == true && gr == 3);
    assert!(!sf.exists() && mock.lock().await.events.is_empty());
}
#[tokio::test]
async fn guest_kernel_rebuild_stages_pools_preserves_custom_disk_io_and_restores_policies() {
    let dir = tempfile::tempdir().unwrap();
    let sf = dir.path().join("state.json");
    let io_path = dir.path().join("disk_io.json");
    write_custom_io(&io_path);
    let mut pre = MockCluster::standard();
    pre.default_env = Some(E0);
    let ts2 = "2026-06-02T00:00:00Z";
    let orig_rt = rel_row(RT_NEW_ORIG_REL, "code-runtime", H_RT_NEW, false, ts2);
    pre.releases.push(orig_rt.clone());
    let pre_arg = format!("--custom-manual-disk-io-json {}", io_path.display());
    let pre_e = run_err(pre, &pre_arg, &dir.path().join("pre.json")).await;
    assert!(pre_e.contains("digest twin"));
    let extra = format!("{pre_arg} --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}");
    let e2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
    let h29 = "sha256:2929292929292929292929292929292929292929292929292929292929292929";
    let mut mock = MockCluster::standard();
    (mock.default_env, mock.autoscale_seed_policy_io) = (Some(e2), true);
    (mock.mid_build_manual_pool, mock.seed_409_once) = (true, Some("retryable"));
    (mock.status_503_once, mock.releases_503_after_seed) = (true, 1);
    mock.twin_tag_503s = 3;
    let id29 = "01900000-0000-7000-8000-000000000299";
    let r29 = rel_row(id29, "code-runtime", h29, false, "2026-06-03T00:00:00Z");
    mock.releases.extend([orig_rt, r29]);
    mock.policies[0]["disk_io_source"] = json!("warm_pool");
    mock.policies[0]["disk_io_max_operations_per_sec"] = json!(15000);
    mock.policies[0]["disk_io_max_bandwidth_mib_per_sec"] = json!(200);
    let (res, shared) = run_mock(mock, &extra, &sf).await;
    let report = res.unwrap();
    let exp_tags =
        json!({ "seed": SEED_NEW_REL, "code-runtime": RT_NEW_ORIG_REL, "worker-app": EXTRA_REL });
    assert_eq!(report["promoted_latest_tags"], exp_tags);
    let exp_seeds = json!(["code-runtime:2:2048", "seed:4:4096"]);
    assert_eq!(report["custom_disk_io_seeds"], exp_seeds);
    let g = shared.lock().await;
    let pos = |n: &str| event_pos(&g.events, n);
    let seed_t = format!("put_tag:{SEED_NEW_REL}");
    let rt_t = format!("put_tag:{RT_NEW_TWIN_REL}");
    assert!(pos("put_policy:seed:2:retain=2") < pos("post_build:seed"));
    assert!(pos("autoscale_seed:seed") < pos("put_pool:seed:2"));
    assert!(pos("put_policy:code-runtime:2:retain=3") < pos("put_pool:code-runtime:2"));
    assert!(pos("put_pool:seed:4") < pos(&seed_t) && pos("put_pool:code-runtime:2") < pos(&seed_t));
    assert!(pos(&seed_t) < pos(&rt_t) && g.events.iter().any(|e| e == "put_pool:worker-app:2"));
    assert!(g.submitted_builds.len() == 3 && g.submitted_builds[0].1 == g.submitted_builds[1].1);
    let exp_base = format!("seed@{H_SEED_NEW}");
    assert_eq!(g.submitted_builds[2].2["base"], exp_base);
    let is_rt = |p: &&Value| p["template_name"] == "code-runtime";
    let rt_pol = g.policies.iter().find(is_rt).unwrap();
    assert!(g.policies[0]["retain_releases"] == 1 && rt_pol["enabled"] == false);
    let saved_sf: Value = serde_json::from_slice(&std::fs::read(&sf).unwrap()).unwrap();
    let rb = &saved_sf["rebuild"];
    assert!(rb["completed"] == true && rb["pinned_autoscale_manual_pool_ids"][0].is_string());
    let clean = rb.get("temp_policy_restores").is_none();
    assert!(clean && rb.get("pending_latest_rollbacks").is_none());
}
#[tokio::test]
async fn abort_and_latest_refresh_fences_preserve_rollback_safety() {
    let dir = tempfile::tempdir().unwrap();
    let p = |n| dir.path().join(n);
    let rj = |n| serde_json::from_slice::<Value>(&std::fs::read(p(n)).unwrap()).unwrap();
    let mut sb_tmo = MockCluster::standard();
    sb_tmo.stall_post_build = true;
    let sb_e = run_err(sb_tmo, "--build-timeout 0.01s", &p("sb.json")).await;
    assert!(sb_e.contains("submitting seed build"));
    let mut rej = MockCluster::standard();
    rej.seed_409_once = Some("rejected");
    let (rej_r, rej_m) = run_mock(rej, "", &p("stall.json")).await;
    assert!(rej_r.unwrap_err().to_string().contains("409"));
    assert!(rj("stall.json")["pending_build_jobs"].is_null());
    assert_eq!(rej_m.lock().await.policies[0]["retain_releases"], 1);
    let mut j409 = MockCluster::standard();
    j409.seed_409_once = Some("job");
    assert!(run_err(j409, "", &p("j409.json")).await.contains("409"));
    assert!(rj("j409.json")["pending_build_jobs"][0]["job_id"].is_null());
    let seed_ovr = format!("--extra-rebuilt-spec seed@{H_SEED_OLD}={SEED_OLD_REL}");
    let mut act_b = MockCluster::standard();
    act_b.seed_build_list_state = Some("running");
    let act_e = run_err(act_b, &seed_ovr, &p("j409.json")).await;
    assert!(act_e.contains("still active"));
    let mut fin_b = MockCluster::standard();
    fin_b.seed_build_list_state = Some("failed");
    let _ = run_mock(fin_b, &seed_ovr, &p("j409.json")).await.0.unwrap();
    assert!(rj("j409.json")["pending_build_jobs"].is_null());
    let mut unk = MockCluster::standard();
    unk.seed_409_once = Some("unknown");
    assert!(run_err(unk, "", &p("stall.json")).await.contains("409"));
    let idem0 = rj("stall.json")["pending_build_jobs"][0]["idempotency_key"].clone();
    assert!(idem0.is_string());
    let unk_ovr = run_err(MockCluster::standard(), &seed_ovr, &p("stall.json")).await;
    assert!(unk_ovr.contains("no recorded job_id"));
    let mut rel_fail = MockCluster::standard();
    rel_fail.releases_503_after_seed = 4;
    let (rel_r, rel_m) = run_mock(rel_fail, "", &p("stall.json")).await;
    assert!(rel_r.unwrap_err().to_string().contains("503"));
    assert_eq!(json!(rel_m.lock().await.submitted_builds[0].1), idem0);
    let ts_n = "2026-12-07T01:00:01Z";
    let seed_new = rel_row(SEED_NEW_REL, "seed", H_SEED_NEW, false, ts_n);
    let mut stall = MockCluster::standard();
    stall.releases.push(seed_new.clone());
    stall.stall_rt_build = true;
    let (res, stall_mock) = run_mock(stall, "--build-timeout 0.02s", &p("stall.json")).await;
    assert!(res.is_err() && stall_mock.lock().await.submitted_builds.len() == 1);
    let st_v = rj("stall.json");
    assert_eq!(st_v["pending_build_jobs"][0]["template"], "code-runtime");
    let rest_s = &st_v["rebuild"]["temp_policy_restores"]["seed:2:1024"]["retain_releases"];
    assert!(rest_s == 1 && stall_mock.lock().await.policies[0]["retain_releases"] == 3);
    let mut resume = MockCluster::standard();
    resume.releases.push(seed_new);
    let (res2, resume_mock) = run_mock(resume, "", &p("stall.json")).await;
    assert!(res2.is_ok() && resume_mock.lock().await.submitted_builds.is_empty());
    let (res3, ovr_rt) = run_mock(MockCluster::standard(), &seed_ovr, &p("stall.json")).await;
    let sb = &ovr_rt.lock().await.submitted_builds;
    let exp_b = format!("seed@{H_SEED_OLD}");
    assert!(res3.is_ok() && sb.len() == 1 && sb[0].0 == "code-runtime" && sb[0].2["base"] == exp_b);
    let mut sw = MockCluster::standard();
    (sw.stall_pool_ready, sw.switch_cluster_on_pool_wait) = (true, true);
    let (res, sw_mock) = run_mock(sw, "--pool-timeout 0.02s", &p("sw.json")).await;
    assert!(res.unwrap_err().to_string().contains("belongs to cluster"));
    let has_pfx = |evs: &[String], q| evs.iter().any(|e| e.starts_with(q));
    assert!(!has_pfx(&sw_mock.lock().await.events, "put_tag:"));
    assert!(rj("sw.json")["rebuild"]["temp_policy_restores"]["seed:2:1024"].is_object());
    let io_path = p("abort_io.json");
    write_custom_io(&io_path);
    let io_d = io_path.display();
    let io_arg = format!("--pool-timeout 0.02s --custom-manual-disk-io-json {io_d}");
    let tn = format!("put_tag:{SEED_NEW_REL}");
    let to = format!("put_tag:{SEED_OLD_REL}");
    let mut abort = MockCluster::standard();
    abort.stall_pool_ready = true;
    let (_, abort_mock) = run_mock(abort, &io_arg, &p("abort.json")).await;
    let ab = abort_mock.lock().await;
    let p_ret = event_pos(&ab.events, "put_policy:seed:2:retain=1");
    assert!(!ab.events.contains(&tn) && event_pos(&ab.events, &to) < p_ret);
    let abort_retry = MockCluster::clone_live(&ab);
    drop(ab);
    let (retry_res, retry_mock) = run_mock(abort_retry, &io_arg, &p("abort.json")).await;
    assert_eq!(retry_res.unwrap()["custom_disk_io_seeds"], json!([]));
    let r_evs = &retry_mock.lock().await.events;
    assert!(!has_pfx(r_evs, "put_policy:code-runtime:"));
    let rt_t = format!("put_tag:{RT_NEW_TWIN_REL}");
    for (f, intr) in [("partial.json", false), ("sig.json", true)] {
        let mut m = MockCluster::standard();
        (m.interrupt_on_first_tag, m.twin_tag_503s) = (intr, usize::from(intr));
        m.fail_on_tag_call = (!intr).then_some(2);
        let (r, mk) = run_mock(m, "", &p(f)).await;
        assert!(!intr || r.unwrap_err().to_string().contains("interrupted by SIGINT"));
        let evs = &mk.lock().await.events;
        let rt_n = evs.iter().filter(|&e| e == &rt_t).count();
        assert!(event_pos(evs, &tn) < event_pos(evs, &to) && (!intr || rt_n == 1));
        assert!(rj(f)["rebuild"].get("pending_latest_rollbacks").is_none());
    }
    let mut cache = MockCluster::standard();
    cache.cache_hit_no_new_release = true;
    let (cache_res, cache_mock) = run_mock(cache, "", &p("cache.json")).await;
    let cm = cache_res.unwrap_err().to_string();
    assert!(cm.contains("omits execution_metadata"));
    assert!(rj("cache.json")["pending_build_jobs"].is_null());
    let mut cache_ovr = MockCluster::standard();
    cache_ovr.releases = cache_mock.lock().await.releases.clone();
    let co_ok = run_mock(cache_ovr, &seed_ovr, &p("cache.json"))
        .await
        .0
        .is_ok();
    assert!(co_ok);
    let mut lr = MockCluster::standard();
    lr.policies.push(pol_row("seed", 4, 4096, 0, 2));
    lr.policies.push(pol_row("seed", 8, 8192, 1, 2));
    let ns = (SEED_NEW_REL, "seed", H_SEED_NEW);
    let ap = pool_row(ns, (8, 8192, 1), "autoscaler", true);
    lr.pools.push(ap);
    for (v, m) in [(2, 1024), (4, 4096)] {
        lr.pools.push(pool_row(ns, (v, m, 0), "manual", false));
    }
    let seed_acts = |v: Value| -> Vec<String> {
        let arr = v["pool_actions"].as_array().unwrap();
        let flt = arr.iter().filter(|a| a["template_name"] == "seed");
        flt.map(|a| a["action"].as_str().unwrap().into()).collect()
    };
    let (lr_res, lr_mock) = run_mock(lr, "--mode latest-refresh", &p("lr.json")).await;
    let (a0, a1) = ("unfence_autoscale_manual", "keep_zero_min_fenced_disabled");
    assert_eq!(seed_acts(lr_res.unwrap()), [a0, a1, "await_autoscaler"]);
    let mut lr2 = MockCluster::clone_live(&*lr_mock.lock().await);
    lr2.policies[0]["min_ready_slots"] = json!(0);
    let (lr2_res, lr2_mock) = run_mock(lr2, "--mode latest-refresh", &p("lr.json")).await;
    assert_eq!(seed_acts(lr2_res.unwrap())[0], a1);
    let lr2_g = lr2_mock.lock().await;
    assert!(has_pfx(&lr2_g.events, "retire_pool:") && lr2_g.policies[0]["min_ready_slots"] == 0);
}
