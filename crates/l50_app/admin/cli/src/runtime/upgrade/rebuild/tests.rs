use super::*;
use crate::runtime::tests::{E0, E1, with_server};
use axum::http::{HeaderMap, StatusCode};
use axum::{Json, Router, extract::Path as P, extract::State, response::*, routing::*};
use clap::Parser;
use std::sync::{Arc, atomic::AtomicUsize, atomic::Ordering};
use tokio::sync::Mutex;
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
const E2: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
const CID: &str = "01900000-0000-7000-8000-00000000c1a0";
type SharedMock = Arc<Mutex<MockCluster>>;
type S = State<SharedMock>;
fn tag_ev(id: &str) -> String {
    format!("put_tag:{id}")
}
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
    flags: u16,
    err_counts: (usize, usize, usize),
    fail_on_tag_call: Option<usize>,
    sig_tx: Option<watch::Sender<Option<&'static str>>>,
    pool_reads: AtomicUsize,
}
const F_STALL_POST: u16 = 1 << 0;
const F_MID_POOL: u16 = 1 << 1;
const F_STATUS_503: u16 = 1 << 2;
const F_STALL_RT: u16 = 1 << 3;
const F_CACHE_HIT: u16 = 1 << 4;
const F_STALE_TS: u16 = 1 << 5;
const F_STALL_POOL: u16 = 1 << 6;
const F_SWITCH_CL: u16 = 1 << 7;
const F_AUTO_SEED: u16 = 1 << 8;
const F_INTR_TAG: u16 = 1 << 9;
impl MockCluster {
    fn take_flag(&mut self, f: u16) -> bool {
        let had = self.flags & f != 0;
        self.flags &= !f;
        had
    }
    fn standard() -> Self {
        let bare = H_EXTRA.strip_prefix("sha256:").unwrap();
        let t0 = "2026-06-01T00:00:00Z";
        let id0 = "01900000-0000-7000-8000-000000000100";
        let h_anc = "sha256:1010101010101010101010101010101010101010101010101010101010101010";
        let rt_k = (RT_OLD_REL, "code-runtime", H_RT_OLD);
        let mut p1 = pool_row(rt_k, (2, 2048, 3), "manual", true);
        p1["namespace"] = json!("custom-ns");
        let ex_k = (EXTRA_REL, "worker-app", bare);
        let p2 = pool_row(ex_k, (2, 1024, 1), "manual", true);
        let r0 = rel_row(id0, "seed", h_anc, false, "2026-01-01T00:00:00Z");
        let r1 = rel_row(SEED_OLD_REL, "seed", H_SEED_OLD, true, t0);
        let r2 = rel_row(RT_OLD_REL, "code-runtime", H_RT_OLD, true, t0);
        let r3 = rel_row(EXTRA_REL, "worker-app", bare, false, "2026-11-01T00:00:00Z");
        let mut s = Self::default();
        (s.default_env, s.target_state) = (Some(E1), "allowed");
        (s.releases, s.pools) = (vec![r0, r1, r2, r3], vec![p1, p2]);
        s.policies = vec![pol_row("seed", 2, 1024, 2, 1)];
        s
    }
    fn cl(&self) -> Self {
        let mut s = Self::standard();
        (s.releases, s.pools) = (self.releases.clone(), self.pools.clone());
        s.policies.clone_from(&self.policies);
        s
    }
}
fn write_custom_io(path: PathBuf) -> PathBuf {
    let doc = json!([{ "template_name": "code-runtime", "vcpu": 2, "memory_mib": 2048, "disk_io_max_operations_per_sec": 20000, "disk_io_max_bandwidth_mib_per_sec": 250 }, { "template_name": "seed", "vcpu": 4, "memory_mib": 4096, "disk_io_max_operations_per_sec": 18000, "disk_io_max_bandwidth_mib_per_sec": 220 }]);
    std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    path
}
async fn get_pools(State(st): S) -> Json<Vec<Value>> {
    let mut s = st.lock().await;
    let prev_reads = s.pool_reads.fetch_add(1, Ordering::SeqCst);
    let has_seed = s.releases.iter().any(|r| r["id"] == SEED_NEW_REL);
    let is_sn = |p: &Value| p["template_release_id"] == SEED_NEW_REL && p["vcpu"] == 2;
    if s.flags & F_AUTO_SEED != 0 && has_seed && !s.pools.iter().any(is_sn) {
        s.events.push("autoscale_seed:seed".into());
        let ns = (SEED_NEW_REL, "seed", H_SEED_NEW);
        s.pools.push(pool_row(ns, (2, 1024, 2), "autoscaler", true));
    }
    if s.flags & F_SWITCH_CL != 0 && prev_reads >= 1 {
        s.cluster_id = Some("01900000-0000-7000-8000-00000000c1b1");
    }
    if s.flags & F_STALL_POOL == 0 && prev_reads >= 1 {
        for p in s.pools.iter_mut().filter(|p| p["enabled"] == true) {
            p["ready_slots"] = p["target_ready_slots"].clone();
        }
    }
    Json(s.pools.clone())
}
async fn put_pool(State(st): S, Json(b): Json<Value>) -> Response {
    let ns = b["namespace"].as_str().unwrap_or("space");
    assert!(ns == "space" || ns == "custom-ns");
    let mut s = st.lock().await;
    let tpl = b["template_name"].as_str().unwrap().to_string();
    let rel_id = b["template_release_id"].as_str().unwrap();
    let req_h = b["content_hash"].as_str();
    let is_r = |r: &&Value| {
        let h_ok = req_h.is_none_or(|h| r["content_hash"] == h);
        r["id"] == rel_id && r["template_name"] == tpl && h_ok
    };
    let hit = s.releases.iter().find(is_r);
    let Some(ch_s) = hit.and_then(|r| r["content_hash"].as_str()) else {
        return (StatusCode::NOT_FOUND, "release mismatch").into_response();
    };
    let (stored, sh) = (ch_s.to_string(), shape_u64(&b, "target_ready_slots"));
    s.events.push(format!("put_pool:{tpl}:{}", sh.0));
    let is_p = |p: &&mut Value| p["template_release_id"] == rel_id && p["vcpu"] == sh.0;
    if let Some(ex) = s.pools.iter_mut().find(is_p) {
        (ex["managed_by"], ex["target_ready_slots"]) = (json!("manual"), json!(sh.2));
        (ex["enabled"], ex["namespace"]) = (b["enabled"].clone(), json!(ns));
        return jresp(ex.clone());
    }
    let en = b["enabled"].as_bool().unwrap();
    let mut row = pool_row((rel_id, &tpl, &stored), sh, "manual", en);
    row["namespace"] = json!(ns);
    s.pools.push(row.clone());
    jresp(row)
}
async fn retire_pool(State(st): S, P(spec): P<String>) -> Response {
    let id = spec.strip_suffix(":retire").unwrap();
    let mut s = st.lock().await;
    s.events.push(format!("retire_pool:{id}"));
    let ex = s.pools.iter_mut().find(|p| p["id"] == id).unwrap();
    (ex["enabled"], ex["target_ready_slots"]) = (json!(false), json!(0));
    StatusCode::NO_CONTENT.into_response()
}
async fn put_policy(State(st): S, Json(b): Json<Value>) -> Json<Value> {
    let mut s = st.lock().await;
    let tpl = b["template_name"].as_str().unwrap().to_string();
    let (vc, ret) = (&b["vcpu"], &b["retain_releases"]);
    s.events.push(format!("put_policy:{tpl}:{vc}:retain={ret}"));
    let has_io = b.get("disk_io_max_operations_per_sec").is_some();
    let mut row = b.clone();
    (row["runtime"], row["updated_at"]) = (json!("fc"), json!("2026-12-07T01:00:10Z"));
    row["disk_io_source"] = json!(has_io.then_some("warm_pool"));
    let is_pol = |p: &&mut Value| p["template_name"] == tpl && p["vcpu"] == *vc;
    match s.policies.iter_mut().find(is_pol) {
        Some(ex) => *ex = row.clone(),
        None => s.policies.push(row.clone()),
    }
    if b["enabled"] == true && has_io && (tpl != "seed" || b["vcpu"] == 4) {
        let sh = shape_u64(&b, "min_ready_slots");
        let is_man = |p: &Value| {
            let rid = &p["template_release_id"];
            let new_r = rid != RT_OLD_REL && rid != SEED_OLD_REL;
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
            let sfx = ["11Z", "05Z"][usize::from(s.flags & F_STALE_TS != 0)];
            seeded["updated_at"] = json!(format!("2026-12-07T01:00:{sfx}"));
            let keep = |p: &Value| !(p["template_release_id"] == rid && p["vcpu"] == sh.0);
            s.pools.retain(keep);
            s.pools.push(seeded);
        }
    }
    Json(row)
}
async fn post_build(State(st): S, P(t): P<String>, h: HeaderMap, Json(b): Json<Value>) -> Response {
    if st.lock().await.flags & F_STALL_POST != 0 {
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    let mut s = st.lock().await;
    let hv = h.get("Idempotency-Key").and_then(|v| v.to_str().ok());
    s.events.push(format!("post_build:{t}"));
    let item = (t.clone(), hv.map(String::from), b);
    s.submitted_builds.push(item);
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
    if t == "code-runtime" && s.take_flag(F_MID_POOL) {
        let os = (SEED_OLD_REL, "seed", H_SEED_OLD);
        s.pools.push(pool_row(os, (4, 4096, 1), "manual", true));
    }
    let ok = json!({ "job_id": jid, "template_name": t });
    (StatusCode::ACCEPTED, Json(ok)).into_response()
}
async fn get_build_status(State(st): S, P((tpl, jid)): P<(String, String)>) -> Response {
    let mut s = st.lock().await;
    if s.take_flag(F_STATUS_503) {
        return (StatusCode::SERVICE_UNAVAILABLE, "outage").into_response();
    }
    if let ("seed", Some(state)) = (tpl.as_str(), s.seed_build_list_state) {
        return jresp(json!({ "job_id": jid, "template_name": tpl, "state": state }));
    }
    if tpl == "code-runtime" && s.flags & F_STALL_RT != 0 {
        return jresp(json!({ "job_id": jid, "template_name": tpl, "state": "running" }));
    }
    let (rel_id, nh, ts) = match tpl == "seed" {
        true => (SEED_NEW_REL, H_SEED_NEW, "2026-12-07T01:00:01Z"),
        false => (RT_NEW_TWIN_REL, H_RT_NEW, "2026-12-07T01:00:02Z"),
    };
    let hit = tpl == "seed" && s.flags & F_CACHE_HIT != 0;
    if !hit && !s.releases.iter().any(|r| r["id"] == rel_id) {
        s.releases.push(rel_row(rel_id, &tpl, nh, false, ts));
    }
    let h = if hit { H_SEED_OLD } else { nh };
    jresp(json!({ "job_id": jid, "template_name": tpl, "state": "succeeded", "content_hash": h }))
}
async fn put_tag(State(st): S, P(id): P<String>, Json(b): Json<Value>) -> Response {
    assert_eq!(b["tag"], "latest");
    let mut s = st.lock().await;
    s.err_counts.2 += 1;
    if s.fail_on_tag_call == Some(s.err_counts.2) {
        return (StatusCode::BAD_REQUEST, "injected tag failure").into_response();
    }
    if id == RT_NEW_TWIN_REL {
        s.events.push(format!("put_tag:{id}"));
        if s.err_counts.1 > 0 {
            s.err_counts.1 -= 1;
            if let Some(tx) = s.sig_tx.take() {
                let _ = tx.send(Some("SIGINT"));
            }
            return (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response();
        }
        let msg = json!({ "message": format!("not original; tag its original release {RT_NEW_ORIG_REL}") });
        return (StatusCode::CONFLICT, Json(msg)).into_response();
    }
    if id == RT_NEW_ORIG_REL && !s.releases.iter().any(|r| r["id"] == id) {
        let row = rel_row(&id, "code-runtime", H_RT_NEW, false, "2026-06-02T00:00:00Z");
        s.releases.push(row);
    }
    let hit = s.releases.iter().find(|r| r["id"] == id);
    let tpl = hit.and_then(|r| r["template_name"].as_str());
    let tpl = tpl.unwrap_or("code-runtime").to_string();
    if let Some(exp) = b.get("expected_current_release_id").and_then(Value::as_str) {
        let m = |r: &Value| r["template_name"] == tpl && r["id"] == exp && r["tags"][0] == "latest";
        if !s.releases.iter().any(m) {
            return (StatusCode::PRECONDITION_FAILED, "cas mismatch").into_response();
        }
    }
    for r in s.releases.iter_mut().filter(|r| r["template_name"] == tpl) {
        let tags: &[&str] = if r["id"] == id { &["latest"] } else { &[] };
        r["tags"] = json!(tags);
    }
    s.events.push(format!("put_tag:{id}"));
    if s.fail_on_tag_call == Some(2) && s.err_counts.2 == 1 {
        let body = Json(json!({ "retryable": false, "message": "failed to tag release" }));
        return (StatusCode::INTERNAL_SERVER_ERROR, body).into_response();
    }
    jresp(json!({ "id": id }))
}
fn mock_router(state: SharedMock) -> Router {
    let envs = |def: Option<&'static str>, st: &'static str| {
        let row = |e, s| json!({ "environment_ref": e, "state": s, "memory_retired": false });
        json!({ "generation": 7, "default_environment_ref": def, "legacy_unbound_allowed": false, "environments": [row(E0, "allowed"), row(E1, st), row(E2, "allowed")] })
    };
    let get_cl = move |State(st): S| async move {
        Json(json!({ "id": st.lock().await.cluster_id.unwrap_or(CID), "name": "a" }))
    };
    let get_envs = move |State(st): S| async move {
        let s = st.lock().await;
        jresp(envs(s.default_env, s.target_state))
    };
    let c_io = json!({ "max_operations_per_sec": 25000, "max_bandwidth_mib_per_sec": 300 });
    let get_pols = |State(st): S| async move { Json(st.lock().await.policies.clone()) };
    let get_builds = |State(st): S, P(tpl): P<String>| async move {
        let l = st.lock().await.seed_build_list_state;
        let r = |x| json!([{ "job_id": Uuid::now_v7(), "template_name": "seed", "state": x }]);
        jresp(l.filter(|_| tpl == "seed").map_or_else(|| json!([]), r))
    };
    let rels = |State(st): S| async move {
        let mut s = st.lock().await;
        if s.releases.iter().any(|r| r["id"] == SEED_NEW_REL) && s.err_counts.0 > 0 {
            s.err_counts.0 -= 1;
            return (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response();
        }
        jresp(json!(s.releases))
    };
    let get_caps = move || async move { jresp(json!({ "disk_io": c_io })) };
    let get_st = get(get_build_status);
    let rts = [
        ("/cluster", get(get_cl)),
        ("/runtime-environments", get(get_envs)),
        ("/warm-pool-policy-capabilities", get(get_caps)),
        ("/template-releases", get(rels)),
        ("/warm-pools", get(get_pools).put(put_pool)),
        ("/warm-pools/{spec}", post(retire_pool)),
        ("/warm-pool-policies", get(get_pols).put(put_policy)),
        ("/system-templates/{template}/builds", post(post_build)),
        ("/templates/{template}/builds", get(get_builds)),
        ("/templates/{template}/builds/{job_id}", get_st),
        ("/template-releases/{release_id}/tag", put(put_tag)),
    ];
    let api = rts
        .into_iter()
        .fold(Router::new(), |r, (p, h)| r.route(p, h));
    Router::new().nest("/admin/api/v1", api).with_state(state)
}
#[derive(Parser)]
struct T {
    #[command(flatten)]
    a: RebuildTemplatesArgs,
}
fn mstd(f: impl FnOnce(&mut MockCluster)) -> MockCluster {
    let mut m = MockCluster::standard();
    f(&mut m);
    m
}
macro_rules! mrun {
    ($m:expr, $a:expr, $p:expr) => {
        run_mock(mstd($m), $a, $p).await
    };
}
macro_rules! merr {
    ($m:expr, $a:expr, $p:expr) => {
        run_mock(mstd($m), $a, $p).await.0.unwrap_err().to_string()
    };
}
type MockOut = (Result<Value, CliError>, SharedMock);
async fn run_mock(mut m: MockCluster, extra: &str, sf: &Path) -> MockOut {
    let h = ["t", "--environment", E1, "--json", "--state-file"];
    let mut av: Vec<_> = h.into_iter().map(std::ffi::OsString::from).collect();
    av.push(sf.as_os_str().to_os_string());
    av.extend(extra.split_whitespace().map(Into::into));
    let args = T::try_parse_from(av).unwrap().a;
    let (sig_tx, sig_rx) = watch::channel(None);
    m.sig_tx = (m.flags & F_INTR_TAG != 0).then_some(sig_tx);
    let shared = Arc::new(Mutex::new(m));
    let (clone, mut slot) = (Arc::clone(&shared), None);
    let out = &mut slot;
    let run = |c: AdminClient| async move { *out = Some(c.run_rebuild(args, sig_rx).await) };
    with_server(mock_router(shared), run).await;
    let val = slot.unwrap().map(|s| serde_json::from_str(&s).unwrap());
    (val, clone)
}
fn event_pos(events: &[String], needle: &str) -> usize {
    events.iter().position(|e| e == needle).unwrap()
}
#[tokio::test]
async fn dry_run_and_cli_parsing_contracts_validate_without_mutations() {
    let sub = format!("c runtime upgrade rebuild-templates --environment {E1}");
    crate::cli::Cli::try_parse_from(sub.split_whitespace()).unwrap();
    for &m in RebuildTemplatesModeArg::value_variants() {
        let g = RebuildTemplatesModeArg::from_str(&m.to_string(), false).unwrap();
        assert_eq!(g, m);
    }
    let _ = RebuildTemplatesModeArg::from_str("bogus", false).unwrap_err();
    let bare = H_EXTRA.strip_prefix("sha256:").unwrap();
    let (exp_h, exp_id) = (H_EXTRA.parse().unwrap(), Uuid::parse_str(EXTRA_REL).ok());
    for (sep, h) in [('@', H_EXTRA), (':', H_EXTRA), (':', bare)] {
        let p = ExtraRebuiltSpec::from_str(&format!("worker-app{sep}{h}={EXTRA_REL}")).unwrap();
        assert!((p.0.as_str(), p.1, p.2) == ("worker-app", exp_h, exp_id));
    }
    let bads = ["no-delim", "a@not-hex", "a@sha256:aa=bad"];
    assert!(bads.iter().all(|b| ExtraRebuiltSpec::from_str(b).is_err()));
    let dir = tempfile::tempdir().unwrap();
    let sf = dir.path().join("state.json");
    let blk_e = merr! { |m| m.target_state = "blocked", "--dry-run", &sf };
    let nl_e = merr! { |m| m.releases[1]["tags"] = json!([]), "--dry-run", &sf };
    let enc_e = merr! { |m| m.pools[0]["encryptable"] = json!(true), "--dry-run", &sf };
    let pre_ok = blk_e.contains("does not execute") && nl_e.contains("no existing :latest");
    assert!(pre_ok && enc_e.contains("encryptable"));
    let extra = format!("--dry-run --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}");
    let dry = mstd(|m| {
        m.releases[3]["tags"] = json!(["latest"]);
        m.releases[0]["tags"] = json!([m.releases[0]["content_hash"].clone()]);
    });
    let (res, mock) = run_mock(dry, &extra, &sf).await;
    let out = res.unwrap();
    let dry_ok = out["dry_run"] == true && out["promoted_latest_tags"] == json!({});
    let plan_ok = out["templates"][2]["planned_latest_tag"] == EXTRA_REL && !sf.exists();
    assert!(dry_ok && plan_ok && out["policy_guards"][0]["guarded_retain_releases"] == 3);
    assert!(mock.lock().await.events.is_empty());
}
#[tokio::test]
async fn guest_kernel_rebuild_stages_pools_preserves_custom_disk_io_and_restores_policies() {
    let dir = tempfile::tempdir().unwrap();
    let p = |n| dir.path().join(n);
    let (sf, io_path) = (p("state.json"), write_custom_io(p("disk_io.json")));
    let t_o = "2026-06-02T00:00:00Z";
    let orig_rt = rel_row(RT_NEW_ORIG_REL, "code-runtime", H_RT_NEW, false, t_o);
    let pre_arg = format!("--custom-manual-disk-io-json {}", io_path.display());
    let sh_e = merr! { |_| {}, &format!("{pre_arg} --pool-timeout 0.001s"), &sf };
    let st_e = merr! { |m| m.flags = F_STALE_TS, &format!("{pre_arg} --pool-timeout 0.01s"), &p("st.json") };
    let pre_e = merr! { |m| (m.default_env, _) = (Some(E0), m.releases.push(orig_rt.clone())), &pre_arg, &p("pre.json") };
    assert!(sh_e.contains("exceed") && st_e.contains("seed") && pre_e.contains("digest twin"));
    let extra = format!("{pre_arg} --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}");
    let h29 = "sha256:2929292929292929292929292929292929292929292929292929292929292929";
    let mut mock = MockCluster::standard();
    mock.releases[3]["tags"] = json!(["latest"]);
    (mock.default_env, mock.flags) = (Some(E2), F_AUTO_SEED | F_MID_POOL | F_STATUS_503);
    (mock.seed_409_once, mock.err_counts) = (Some("retryable"), (1, 3, 0));
    let id29 = "01900000-0000-7000-8000-000000000299";
    let r29 = rel_row(id29, "code-runtime", h29, false, "2026-06-03T00:00:00Z");
    mock.releases.extend([orig_rt, r29]);
    mock.policies[0] = json!({ "template_name": "seed", "runtime": "fc", "vcpu": 2, "memory_mib": 1024, "min_ready_slots": 2, "max_ready_slots": 6, "refill_per_tick": 1, "max_warming_slots": 2, "retain_releases": 1, "disk_io_source": "warm_pool", "disk_io_max_operations_per_sec": 15000, "disk_io_max_bandwidth_mib_per_sec": 200, "enabled": true, "updated_at": "2026-06-01T00:00:00Z" });
    let (res, shared) = run_mock(mock, &extra, &sf).await;
    let report = res.unwrap();
    let et =
        json!({ "seed": SEED_NEW_REL, "code-runtime": RT_NEW_ORIG_REL, "worker-app": EXTRA_REL });
    let es = json!(["code-runtime:2:2048", "seed:4:4096"]);
    assert!(report["promoted_latest_tags"] == et && report["custom_disk_io_seeds"] == es);
    let g = shared.lock().await;
    let pos = |n: &str| event_pos(&g.events, n);
    let (seed_t, rt_t) = (tag_ev(SEED_NEW_REL), tag_ev(RT_NEW_TWIN_REL));
    assert!(pos("put_policy:seed:2:retain=2") < pos("post_build:seed"));
    assert!(pos("autoscale_seed:seed") < pos("put_pool:seed:2"));
    assert!(pos("put_policy:code-runtime:2:retain=3") < pos("put_pool:code-runtime:2"));
    assert!(pos("put_pool:seed:4") < pos(&seed_t) && pos("put_pool:code-runtime:2") < pos(&seed_t));
    assert!(pos(&seed_t) < pos(&rt_t) && g.events.iter().any(|e| e == "put_pool:worker-app:2"));
    assert!(g.submitted_builds.len() == 3 && g.submitted_builds[0].1 == g.submitted_builds[1].1);
    assert!(g.submitted_builds[2].2["base"] == format!("seed@{H_SEED_NEW}"));
    let is_rt = |p: &&Value| p["template_name"] == "code-runtime";
    let is_rn = |p: &&Value| p["template_release_id"] == RT_NEW_TWIN_REL;
    let rt_pol = g.policies.iter().find(is_rt).unwrap();
    let rt_np = g.pools.iter().find(is_rn).unwrap();
    assert!(g.policies[0]["retain_releases"] == 1 && rt_pol["enabled"] == false);
    assert_eq!(rt_np["namespace"], "custom-ns");
    let mut saved_sf: Value = serde_json::from_slice(&std::fs::read(&sf).unwrap()).unwrap();
    let rb = &saved_sf["rebuild"];
    assert!(rb["completed"] == true && saved_sf["release_environments"].get(EXTRA_REL).is_none());
    let clean = rb.get("temp_policy_restores").is_none() && rb.get("seed_barriers").is_none();
    assert!(clean && rb.get("pending_latest_rollbacks").is_none());
    let wr = |v: &Value| std::fs::write(&sf, serde_json::to_vec(v).unwrap()).unwrap();
    let mut live_c = g.cl();
    drop(g);
    saved_sf["rebuild"]["patched_pool_ids"] = json!([]);
    saved_sf["rebuild"]["pinned_autoscale_manual_pool_ids"] = json!([]);
    saved_sf["rebuild"]["completed"] = json!(false);
    wr(&saved_sf);
    run_mock(live_c.cl(), &extra, &sf).await.0.unwrap();
    saved_sf["rebuild"]["pinned_autoscale_shapes"] = json!([]);
    saved_sf["rebuild"]["seed_barriers"] = json!([{ "shape": "seed:2:1024" }]);
    wr(&saved_sf);
    let s2 = |p: &&mut Value| p["template_name"] == "seed" && p["vcpu"] == 2;
    live_c.pools.iter_mut().find(s2).unwrap()["enabled"] = json!(false);
    let (br, _) = run_mock(live_c, "", &sf).await;
    assert!(br.unwrap_err().to_string().contains("blocks disk_io seed"));
}
#[tokio::test]
async fn abort_and_latest_refresh_fences_preserve_rollback_safety() {
    let dir = tempfile::tempdir().unwrap();
    let p = |n| dir.path().join(n);
    let rj = |n| serde_json::from_slice::<Value>(&std::fs::read(p(n)).unwrap()).unwrap();
    let sb_e = merr! { |m| m.flags = F_STALL_POST, "--build-timeout 0.01s", &p("sb.json") };
    let (rej_r, rej_m) = mrun! { |m| m.seed_409_once = Some("rejected"), "", &p("stall.json") };
    let r_null = rj("stall.json")["pending_build_jobs"].is_null();
    assert!(sb_e.contains("submitting") && rej_r.is_err() && r_null);
    assert_eq!(rej_m.lock().await.policies[0]["retain_releases"], 1);
    let (j409_r, j409_m) = mrun! { |m| m.seed_409_once = Some("job"), "", &p("j409.json") };
    assert!(j409_r.is_err() && rj("j409.json")["pending_build_jobs"][0]["job_id"].is_null());
    let cl = async |m: &SharedMock| m.lock().await.cl();
    let r_err = async |m, a: &str, f: &Path| run_mock(m, a, f).await.0.unwrap_err().to_string();
    let seed_ovr = format!("--extra-rebuilt-spec seed@{H_SEED_OLD}={SEED_OLD_REL}");
    let mut act_b = cl(&j409_m).await;
    act_b.seed_build_list_state = Some("running");
    let act_e = r_err(act_b, &seed_ovr, &p("j409.json")).await;
    let ext_e = merr! { |m| m.seed_build_list_state = Some("failed"), &seed_ovr, &p("j409.json") };
    assert!(act_e.contains("still active") && ext_e.contains("edited externally"));
    let mut fin_b = cl(&j409_m).await;
    fin_b.seed_build_list_state = Some("failed");
    let fin_ok = run_mock(fin_b, &seed_ovr, &p("j409.json")).await.0.is_ok();
    assert!(fin_ok && rj("j409.json")["pending_build_jobs"].is_null());
    let (unk_r, unk_m) = mrun! { |m| m.seed_409_once = Some("unknown"), "", &p("stall.json") };
    let idem0 = rj("stall.json")["pending_build_jobs"][0]["idempotency_key"].clone();
    let unk_e = r_err(cl(&unk_m).await, &seed_ovr, &p("stall.json")).await;
    assert!(unk_r.is_err() && idem0.is_string() && unk_e.contains("job_id"));
    let mut rel_in = cl(&unk_m).await;
    rel_in.err_counts.0 = 4;
    let (rel_r, rel_m) = run_mock(rel_in, "", &p("stall.json")).await;
    assert!(matches!(rel_r, Err(CliError::Api { status: 503, .. })));
    assert_eq!(json!(rel_m.lock().await.submitted_builds[0].1), idem0);
    let mut stall = cl(&rel_m).await;
    stall.flags = F_STALL_RT;
    let (res, stall_mock) = run_mock(stall, "--build-timeout 0.02s", &p("stall.json")).await;
    assert!(res.is_err() && stall_mock.lock().await.submitted_builds.len() == 1);
    let st_v = rj("stall.json");
    let rest_s = &st_v["rebuild"]["temp_policy_restores"]["seed:2:1024"]["retain_releases"];
    assert!(st_v["pending_build_jobs"][0]["template"] == "code-runtime");
    assert!(rest_s == 1 && stall_mock.lock().await.policies[0]["retain_releases"] == 3);
    let cid: ClusterIdentity = serde_json::from_value(json!({ "id": CID, "name": "a" })).unwrap();
    let st_s = UpgradeStateStore::new(Some(&p("stall.json")), cid, false).unwrap();
    assert!(st_s.reset().unwrap_err().to_string().contains("active job"));
    let (res2, resume_mock) = run_mock(cl(&stall_mock).await, "", &p("stall.json")).await;
    assert!(res2.is_ok() && resume_mock.lock().await.submitted_builds.is_empty());
    let (res3, ovr_rt) = mrun! { |_| {}, &seed_ovr, &p("stall.json") };
    let sb = &ovr_rt.lock().await.submitted_builds;
    assert!(res3.is_ok() && sb.len() == 1 && sb[0].2["base"] == format!("seed@{H_SEED_OLD}"));
    let sw_f = F_STALL_POOL | F_SWITCH_CL;
    let (res, sw_mock) = mrun! { |m| m.flags = sw_f, "--pool-timeout 0.05s", &p("sw.json") };
    let has_pfx = |evs: &[String], q| evs.iter().any(|e| e.starts_with(q));
    let sw_evs = sw_mock.lock().await.events.clone();
    assert!(res.is_err() && !has_pfx(&sw_evs, "put_pool:") && !has_pfx(&sw_evs, "put_tag:"));
    assert!(rj("sw.json")["rebuild"]["temp_policy_restores"]["seed:2:1024"].is_object());
    let mut dep_c = cl(&sw_mock).await;
    dep_c.target_state = "deprecated";
    let (dep_r, dep_m) = run_mock(dep_c, "", &p("sw.json")).await;
    assert!(dep_r.is_err() && dep_m.lock().await.policies[0]["retain_releases"] == 1);
    let io_d = write_custom_io(p("abort_io.json")).display().to_string();
    let (tn, to) = (tag_ev(SEED_NEW_REL), tag_ev(SEED_OLD_REL));
    let rt_t = tag_ev(RT_NEW_TWIN_REL);
    let io_06 = format!("--pool-timeout 0.06s --custom-manual-disk-io-json {io_d}");
    let (_, abort_mock) = mrun! { |m| m.flags = F_STALL_POOL, &io_06, &p("abort.json") };
    let ab_evs = abort_mock.lock().await.events.clone();
    let p_ret = event_pos(&ab_evs, "put_policy:seed:2:retain=1");
    assert!(!ab_evs.contains(&tn) && event_pos(&ab_evs, &to) < p_ret);
    let io_50 = format!("--pool-timeout 0.5s --custom-manual-disk-io-json {io_d}");
    let (retry_res, rm) = run_mock(cl(&abort_mock).await, &io_50, &p("abort.json")).await;
    let r_ok = retry_res.unwrap()["custom_disk_io_seeds"] == json!([]);
    assert!(r_ok && !has_pfx(&rm.lock().await.events, "put_policy:code-runtime:"));
    for (f, intr) in [("partial.json", false), ("sig.json", true)] {
        let m = mstd(|m| {
            m.flags = if intr { F_INTR_TAG } else { 0 };
            (m.err_counts.1, m.fail_on_tag_call) = (usize::from(intr), (!intr).then_some(2));
        });
        let (r, mk) = run_mock(m, "", &p(f)).await;
        assert!(!intr || r.unwrap_err().to_string().contains("interrupted by SIGINT"));
        let evs = &mk.lock().await.events;
        let rt_n = evs.iter().filter(|&e| e == &rt_t).count();
        assert!(event_pos(evs, &tn) < event_pos(evs, &to) && (!intr || rt_n == 1));
        assert!(rj(f)["rebuild"].get("pending_latest_rollbacks").is_none());
    }
    let (cache_res, cache_mock) = mrun!(|m| m.flags = F_CACHE_HIT, "", &p("cache.json"));
    let cm = cache_res.unwrap_err().to_string();
    let c_ok = cm.contains("omits execution_metadata");
    assert!(c_ok && rj("cache.json")["pending_build_jobs"][0]["content_hash"] == H_SEED_OLD);
    let (co_res, co_mock) = run_mock(cl(&cache_mock).await, &seed_ovr, &p("cache.json")).await;
    let co_ok = co_res.is_ok() && rj("cache.json")["pending_build_jobs"].is_null();
    assert!(co_ok && co_mock.lock().await.submitted_builds.len() == 1);
    let mut bad_st = rj("cache.json");
    bad_st["drill_release_ids"] = json!([SEED_OLD_REL]);
    std::fs::write(p("cache.json"), serde_json::to_vec(&bad_st).unwrap()).unwrap();
    assert!(merr! { |_| {}, &seed_ovr, &p("cache.json") }.contains("--drill"));
    let (mut lr, ns) = (MockCluster::standard(), (SEED_NEW_REL, "seed", H_SEED_NEW));
    let pr4 = pol_row("seed", 4, 4096, 0, 2);
    lr.policies.extend([pr4, pol_row("seed", 8, 8192, 1, 2)]);
    let ap = pool_row(ns, (8, 8192, 1), "autoscaler", true);
    let mp0 = pool_row(ns, (2, 1024, 0), "manual", false);
    let mp4 = pool_row(ns, (4, 4096, 0), "manual", false);
    lr.pools.extend([ap, mp0, mp4]);
    let seed_acts = |v: Value| -> Vec<String> {
        let rows = v["pool_actions"].as_array().unwrap();
        let f = |a: &Value| {
            (a["template_name"] == "seed").then(|| a["action"].as_str().unwrap().into())
        };
        rows.iter().filter_map(f).collect()
    };
    let (lr_res, lr_mock) = run_mock(lr, "--mode latest-refresh", &p("lr.json")).await;
    let (a0, a1) = ("unfence_autoscale_manual", "keep_zero_min_fenced_disabled");
    assert_eq!(seed_acts(lr_res.unwrap()), [a0, a1, "await_autoscaler"]);
    let mut lr2 = cl(&lr_mock).await;
    lr2.policies[0]["min_ready_slots"] = json!(0);
    let (r2, m2) = run_mock(lr2, "--mode latest-refresh", &p("lr.json")).await;
    assert!(seed_acts(r2.unwrap())[0] == a1 && has_pfx(&m2.lock().await.events, "retire_pool:"));
}
