use super::*;
use crate::runtime::tests::{E0, E1};
use crate::runtime::upgrade::StateFileError::ClusterMismatch;
use axum::http::{HeaderMap, StatusCode};
use axum::{
    Json, Router, extract::Path as P, extract::State, response::IntoResponse, response::Response,
    routing::*,
};
use clap::{Command, FromArgMatches};
use std::sync::{Arc, LazyLock, atomic::AtomicUsize, atomic::Ordering};
use tokio::{net::TcpListener, sync::Mutex};
static HTTP: LazyLock<reqwest::Client> =
    LazyLock::new(|| AdminClient::new("http://127.0.0.1:1", "t").unwrap().http);
macro_rules! strs { ($($n:ident = $v:literal),*) => { $(const $n: &str = $v;)* }; }
strs! { SEED_OLD_REL = "01900000-0000-7000-8000-000000000101", SEED_NEW_REL = "01900000-0000-7000-8000-000000000102", RT_OLD_REL = "01900000-0000-7000-8000-000000000201", RT_NEW_TWIN_REL = "01900000-0000-7000-8000-000000000202", RT_NEW_ORIG_REL = "01900000-0000-7000-8000-000000000203", EXTRA_REL = "01900000-0000-7000-8000-000000000301", EXTRA_TW = "01900000-0000-7000-8000-000000000302", ID0 = "01900000-0000-7000-8000-000000000100", ID29 = "01900000-0000-7000-8000-000000000299", H_ANC = "sha256:1010101010101010101010101010101010101010101010101010101010101010", H_SEED_OLD = "sha256:1111111111111111111111111111111111111111111111111111111111111111", H_SEED_NEW = "sha256:1212121212121212121212121212121212121212121212121212121212121212", H_RT_OLD = "sha256:2121212121212121212121212121212121212121212121212121212121212121", H_RT_NEW = "sha256:2323232323232323232323232323232323232323232323232323232323232323", H29 = "sha256:2929292929292929292929292929292929292929292929292929292929292929", H_EXTRA = "sha256:3131313131313131313131313131313131313131313131313131313131313131", E2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222", CID = "01900000-0000-7000-8000-00000000c1a0", CID2 = "01900000-0000-7000-8000-00000000c1b1", T0 = "2026-06-01T00:00:00Z", T_O = "2026-06-02T00:00:00Z", T_L = "2026-12-01T00:00:00Z" }
type SharedMock = Arc<Mutex<MockCluster>>;
type S = State<SharedMock>;
macro_rules! fns { ($($n:ident($($a:tt)*) $(-> $r:ty)? $b:block)*) => { $(fn $n($($a)*) $(-> $r)? $b)* }; }
fns! {
    jresp(v: Value) -> Response { Json(v).into_response() }
    has_pfx(evs: &[String], q: &str) -> bool { evs.iter().any(|e| e.starts_with(q)) }
    mstd(f: impl FnOnce(&mut MockCluster)) -> MockCluster { let mut m = MockCluster::standard(); (f(&mut m), m).1 }
    shape_u64(b: &Value, k: &str) -> (u64, u64, u64) { let u = |f| b[f].as_u64().unwrap(); (u("vcpu"), u("memory_mib"), u(k)) }
    rel_row(id: &str, tpl: &str, hash: &str, latest: bool, ts: &str) -> Value { json!({ "id": id, "template_name": tpl, "runtime": "fc", "content_hash": hash, "tags": if latest { vec!["latest"] } else { vec![] }, "created_at": ts }) }
    pool_row(rel: (&str, &str, &str), shape: (u64, u64, u64), owner: &str, enabled: bool) -> Value { json!({ "id": Uuid::now_v7().to_string(), "template_release_id": rel.0, "template_name": rel.1, "content_hash": rel.2, "vcpu": shape.0, "memory_mib": shape.1, "disk_mib": 8192, "target_ready_slots": shape.2, "refill_per_tick": 1, "max_warming_slots": 2, "namespace": "space", "enabled": enabled, "encryptable": false, "managed_by": owner, "warming_slots": 0, "ready_slots": 0, "claimed_slots": 0, "created_at": "2026-06-01T00:00:00Z", "updated_at": "2026-12-07T01:00:06Z" }) }
    pol_row(tpl: &str, vcpu: u64, mem: u64, min_slots: u64, retain: u64) -> Value { json!({ "template_name": tpl, "runtime": "fc", "vcpu": vcpu, "memory_mib": mem, "disk_mib": 8192, "min_ready_slots": min_slots, "max_ready_slots": 6, "refill_per_tick": 1, "max_warming_slots": 2, "retain_releases": retain, "enabled": true, "updated_at": "2026-06-01T00:00:00Z" }) }
    write_io(p: PathBuf) -> String { let doc = json!([{ "template_name": "code-runtime", "vcpu": 2, "memory_mib": 2048, "disk_io_max_operations_per_sec": 20000, "disk_io_max_bandwidth_mib_per_sec": 250 }, { "template_name": "seed", "vcpu": 4, "memory_mib": 4096, "disk_io_max_operations_per_sec": 18000, "disk_io_max_bandwidth_mib_per_sec": 220 }]); std::fs::write(&p, serde_json::to_vec(&doc).unwrap()).unwrap(); p.display().to_string() }
    rj_p(p: &Path) -> Value { serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap() }
    wr_p(p: &Path, v: &Value) { std::fs::write(p, serde_json::to_vec(v).unwrap()).unwrap(); }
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
macro_rules! flags { ($($n:ident = $b:expr),*) => { $(const $n: u16 = 1 << $b;)* }; }
flags! { F_STALL_POST = 0, F_MID_POOL = 1, F_STATUS_503 = 2, F_STALL_RT = 3, F_CACHE_HIT = 4, F_STALE_TS = 5, F_STALL_POOL = 6, F_SWITCH_CL = 7, F_AUTO_SEED = 8, F_INTR_TAG = 9, F_GATE_EN = 10, F_EXT_LAT = 11 }
impl MockCluster {
    fn take_flag(&mut self, f: u16) -> bool {
        (self.flags & f != 0, self.flags &= !f).0
    }
    fn standard() -> Self {
        std_mock()
    }
    fn cl(&self) -> Self {
        clone_mock(self)
    }
}
macro_rules! afns { ($($n:ident($($a:tt)*) -> $r:ty $b:block)*) => { $(async fn $n($($a)*) -> $r $b)* }; }
afns! {
    get_pools(State(st): S) -> Json<Vec<Value>> {
        let mut s = st.lock().await;
        let prev_reads = s.pool_reads.fetch_add(1, Ordering::SeqCst);
        let has_seed = s.releases.iter().any(|r| r["id"] == SEED_NEW_REL);
        if s.flags & F_AUTO_SEED != 0 && has_seed && !s.pools.iter().any(|p| p["template_release_id"] == SEED_NEW_REL && p["vcpu"] == 2) {
            s.events.push("autoscale_seed:seed".into());
            s.pools.push(pool_row((SEED_NEW_REL, "seed", H_SEED_NEW), (2, 1024, 2), "autoscaler", true));
        }
        if s.flags & F_STALE_TS != 0 && prev_reads >= 2 {
            let fr = s.events.iter().any(|e| e == "stale_bar_poll") && s.flags & F_AUTO_SEED != 0;
            for p in s.pools.iter_mut().filter(|p| fr && p["updated_at"] == "2026-12-07T01:00:05Z") {
                p["updated_at"] = json!("2026-12-07T01:00:15Z");
            }
            (!fr).then(|| s.events.push("stale_bar_poll".into()));
        }
        (s.flags & F_SWITCH_CL != 0 && prev_reads >= 1).then(|| s.cluster_id = Some(CID2));
        let rdy = s.flags & F_STALL_POOL == 0 && prev_reads >= 1;
        for p in &mut s.pools {
            if p["enabled"] == false {
                (p["ready_slots"], p["warming_slots"]) = (json!(0), json!(u64::from(p["ready_slots"] != 0 && p["warming_slots"] == 0)));
            } else if rdy {
                p["ready_slots"] = p["target_ready_slots"].clone();
            }
        }
        Json(s.pools.clone())
    }
    put_pool(State(st): S, Json(b): Json<Value>) -> Response {
        let (ns, mut s) = (b["namespace"].as_str().unwrap_or("space"), st.lock().await);
        assert!(ns == "space" || ns == "custom-ns");
        let (tpl, rel_id) = (b["template_name"].as_str().unwrap().to_string(), b["template_release_id"].as_str().unwrap());
        let is_r = |r: &&Value| r["id"] == rel_id && r["template_name"] == tpl && b["content_hash"].as_str().is_none_or(|h| r["content_hash"] == h);
        let Some(ch_s) = s.releases.iter().find(is_r).and_then(|r| r["content_hash"].as_str()) else {
            return (StatusCode::NOT_FOUND, "release mismatch").into_response();
        };
        let (stored, sh) = (ch_s.to_string(), shape_u64(&b, "target_ready_slots"));
        let dm = [b.get("disk_mib").cloned().unwrap_or(json!(8192)), Value::Null][usize::from(b["reset_disk_to_template_default"] == true)].clone();
        s.events.push(format!("put_pool:{tpl}:{}", sh.0));
        if let Some(i) = s.pools.iter().position(|p| p["template_release_id"] == rel_id && p["vcpu"] == sh.0) {
            if b["enabled"] == true && s.pools[i]["enabled"] == false && s.take_flag(F_GATE_EN) {
                return (s.sig_tx.take().map(|tx| tx.send(Some("SIGINT"))), (StatusCode::SERVICE_UNAVAILABLE, "gated").into_response()).1;
            }
            let ex = &mut s.pools[i];
            (ex["managed_by"], ex["target_ready_slots"], ex["enabled"]) = (json!("manual"), json!(sh.2), b["enabled"].clone());
            (ex["namespace"], ex["disk_mib"]) = (json!(ns), dm);
            return jresp(ex.clone());
        }
        let mut row = pool_row((rel_id, &tpl, &stored), sh, "manual", b["enabled"].as_bool().unwrap());
        (row["namespace"], row["disk_mib"]) = (json!(ns), dm);
        (s.pools.push(row.clone()), jresp(row)).1
    }
    retire_pool(State(st): S, P(spec): P<String>) -> Response {
        let (id, mut s) = (spec.strip_suffix(":retire").unwrap(), st.lock().await);
        s.events.push(format!("retire_pool:{id}"));
        let ex = s.pools.iter_mut().find(|p| p["id"] == id).unwrap();
        ((ex["enabled"], ex["target_ready_slots"]) = (json!(false), json!(0)), StatusCode::NO_CONTENT.into_response()).1
    }
    put_policy(State(st): S, Json(b): Json<Value>) -> Json<Value> {
        let (mut s, tpl, vc) = (st.lock().await, b["template_name"].as_str().unwrap().to_string(), &b["vcpu"]);
        s.events.push(format!("put_policy:{tpl}:{vc}:retain={}", b["retain_releases"]));
        let (has_io, mut row) = (b.get("disk_io_max_operations_per_sec").is_some(), b.clone());
        (row["runtime"], row["updated_at"], row["disk_io_source"]) = (json!("fc"), json!("2026-12-07T01:00:10Z"), json!(has_io.then_some("warm_pool")));
        match s.policies.iter_mut().find(|p| p["template_name"] == tpl && p["vcpu"] == *vc) {
            Some(ex) => *ex = row.clone(),
            None => s.policies.push(row.clone()),
        }
        if b["enabled"] == true && has_io && (tpl != "seed" || b["vcpu"] == 4) {
            let sh = shape_u64(&b, "min_ready_slots");
            let is_man = |p: &Value| p["template_name"] == tpl && p["vcpu"] == sh.0 && p["managed_by"] == "manual" && p["template_release_id"] != RT_OLD_REL && p["template_release_id"] != SEED_OLD_REL;
            if !s.pools.iter().any(is_man) {
                let rt_r = [RT_NEW_TWIN_REL, RT_NEW_ORIG_REL][usize::from(s.default_env == Some(E0) && s.releases.iter().any(|r| r["id"] == RT_NEW_ORIG_REL))];
                let (rid, nh) = [(rt_r, H_RT_NEW), (SEED_NEW_REL, H_SEED_NEW)][usize::from(tpl == "seed")];
                let mut seeded = pool_row((rid, &tpl, nh), sh, "autoscaler", true);
                seeded["updated_at"] = json!(format!("2026-12-07T01:00:{}", ["11Z", "05Z"][usize::from(s.flags & F_STALE_TS != 0)]));
                s.pools.retain(|p| p["template_release_id"] != rid || p["vcpu"] != sh.0);
                s.pools.push(seeded);
            }
        }
        Json(row)
    }
    post_build(State(st): S, P(t): P<String>, h: HeaderMap, Json(b): Json<Value>) -> Response {
        if st.lock().await.flags & F_STALL_POST != 0 { tokio::time::sleep(Duration::from_millis(80)).await; }
        let (mut s, jid) = (st.lock().await, Uuid::now_v7().to_string());
        s.events.push(format!("post_build:{t}"));
        s.submitted_builds.push((t.clone(), h.get("Idempotency-Key").map(|v| v.to_str().unwrap().into()), b));
        if let Some(kind) = (t == "seed").then(|| s.seed_409_once.take()).flatten() {
            let det = match kind { "job" => json!([{ "key": "job_id", "value": jid }]), "unknown" | "retryable" => json!([{ "key": "reserved_at", "value": "0" }]), _ => json!([]) };
            return (StatusCode::CONFLICT, Json(json!({ "code": "conflict", "retryable": kind == "retryable", "details": det }))).into_response();
        }
        (t == "code-runtime" && s.take_flag(F_MID_POOL)).then(|| s.pools.push(pool_row((SEED_OLD_REL, "seed", H_SEED_OLD), (4, 4096, 1), "manual", true)));
        (StatusCode::ACCEPTED, Json(json!({ "job_id": jid, "template_name": t }))).into_response()
    }
    get_build_status(State(st): S, P((tpl, jid)): P<(String, String)>) -> Response {
        let mut s = st.lock().await;
        chk!(!s.take_flag(F_STATUS_503), (StatusCode::SERVICE_UNAVAILABLE, "outage").into_response());
        if let Some(st_v) = (tpl == "seed").then_some(s.seed_build_list_state).flatten().or((tpl == "code-runtime" && s.flags & F_STALL_RT != 0).then_some("running")) {
            return jresp(json!({ "job_id": jid, "template_name": tpl, "state": st_v }));
        }
        let (rel_id, nh, sfx) = [(RT_NEW_TWIN_REL, H_RT_NEW, "02Z"), (SEED_NEW_REL, H_SEED_NEW, "01Z")][usize::from(tpl == "seed")];
        let hit = tpl == "seed" && s.flags & F_CACHE_HIT != 0;
        (hit && !s.releases.iter().any(|r| r["id"] == ID29)).then(|| s.releases.push(rel_row(ID29, "seed", H_SEED_OLD, false, T_O)));
        (!hit && !s.releases.iter().any(|r| r["id"] == rel_id)).then(|| s.releases.push(rel_row(rel_id, &tpl, nh, false, &format!("2026-12-07T01:00:{sfx}"))));
        jresp(json!({ "job_id": jid, "template_name": tpl, "state": "succeeded", "content_hash": if hit { H_SEED_OLD } else { nh } }))
    }
    put_tag(State(st): S, P(id): P<String>, Json(b): Json<Value>) -> Response {
        assert_eq!(b["tag"], "latest");
        let mut s = st.lock().await;
        s.err_counts.2 += 1;
        chk!(s.fail_on_tag_call != Some(s.err_counts.2), (StatusCode::BAD_REQUEST, "injected tag failure").into_response());
        if id == RT_NEW_TWIN_REL {
            s.events.push(format!("put_tag:{id}"));
            if s.err_counts.1 > 0 {
                return (s.err_counts.1 -= 1, s.sig_tx.take().map(|tx| tx.send(Some("SIGINT"))), (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response()).2;
            }
            return (StatusCode::CONFLICT, Json(json!({ "message": format!("not original; tag its original release {RT_NEW_ORIG_REL}") }))).into_response();
        }
        (id == RT_NEW_ORIG_REL && !s.releases.iter().any(|r| r["id"] == id)).then(|| s.releases.push(rel_row(&id, "code-runtime", H_RT_NEW, false, T_O)));
        let tpl = s.releases.iter().find(|r| r["id"] == id).and_then(|r| r["template_name"].as_str()).unwrap_or("code-runtime").to_string();
        if tpl == "seed" && s.take_flag(F_EXT_LAT) {
            for r in s.releases.iter_mut().filter(|r| r["template_name"] == "seed") { r["tags"] = [json!([]), json!(["latest"])][usize::from(r["id"] == ID0)].clone(); }
        }
        if let Some(exp) = b.get("expected_current_release_id").and_then(Value::as_str) {
            chk!(s.releases.iter().any(|r| r["template_name"] == tpl && r["id"] == exp && r["tags"][0] == "latest"), (StatusCode::PRECONDITION_FAILED, "cas mismatch").into_response());
        }
        for r in s.releases.iter_mut().filter(|r| r["template_name"] == tpl) { r["tags"] = [json!([]), json!(["latest"])][usize::from(r["id"] == id)].clone(); }
        s.events.push(format!("put_tag:{id}"));
        if s.fail_on_tag_call == Some(2) && s.err_counts.2 == 1 {
            return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "retryable": false, "message": "failed to tag release" }))).into_response();
        }
        jresp(json!({ "id": id }))
    }
    get_builds(State(st): S, P(tpl): P<String>) -> Response {
        let r = |x| json!([{ "job_id": Uuid::now_v7(), "template_name": "seed", "state": x }]);
        jresp(st.lock().await.seed_build_list_state.filter(|_| tpl == "seed").map_or_else(|| json!([]), r))
    }
}
fns! {
    std_mock() -> MockCluster {
        let bare = H_EXTRA.strip_prefix("sha256:").unwrap();
        let mut p1 = pool_row((RT_OLD_REL, "code-runtime", H_RT_OLD), (2, 2048, 3), "manual", true);
        p1["namespace"] = json!("custom-ns");
        let rs = vec![rel_row(ID0, "seed", H_ANC, false, "2026-01-01T00:00:00Z"), rel_row(SEED_OLD_REL, "seed", H_SEED_OLD, true, T0), rel_row(RT_OLD_REL, "code-runtime", H_RT_OLD, true, T0), rel_row(EXTRA_REL, "worker-app", bare, false, "2026-11-01T00:00:00Z")];
        MockCluster { default_env: Some(E1), target_state: "allowed", releases: rs, pools: vec![p1, pool_row((EXTRA_REL, "worker-app", bare), (2, 1024, 1), "manual", true)], policies: vec![pol_row("seed", 2, 1024, 2, 1)], ..MockCluster::default() }
    }
    clone_mock(c: &MockCluster) -> MockCluster { MockCluster { releases: c.releases.clone(), pools: c.pools.clone(), policies: c.policies.clone(), ..std_mock() } }
    mock_router(state: SharedMock) -> Router {
        let row = |e, s| json!({ "environment_ref": e, "state": s, "memory_retired": false });
        let envs = move |def: Option<&'static str>, st: &'static str| json!({ "generation": 7, "default_environment_ref": def, "legacy_unbound_allowed": false, "environments": [row(E0, "allowed"), row(E1, st), row(E2, "allowed")] });
        let get_cl = |State(st): S| async move { Json(json!({ "id": st.lock().await.cluster_id.unwrap_or(CID), "name": "a" })) };
        let get_envs = move |State(st): S| async move { let s = st.lock().await; jresp(envs(s.default_env, s.target_state)) };
        let get_pols = |State(st): S| async move { Json(st.lock().await.policies.clone()) };
        let rels = |State(st): S| async move {
            let mut s = st.lock().await;
            if s.releases.iter().any(|r| r["id"] == SEED_NEW_REL) && s.err_counts.0 > 0 { return (s.err_counts.0 -= 1, (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response()).1; }
            jresp(json!(s.releases))
        };
        let get_caps = || async { jresp(json!({ "disk_io": { "max_operations_per_sec": 25000, "max_bandwidth_mib_per_sec": 300 } })) };
        macro_rules! rt { ($($p:literal => $h:expr),*) => { Router::new()$(.route($p, $h))* }; }
        let api = rt! { "/cluster" => get(get_cl), "/runtime-environments" => get(get_envs), "/warm-pool-policy-capabilities" => get(get_caps), "/template-releases" => get(rels), "/warm-pools" => get(get_pools).put(put_pool), "/warm-pools/{spec}" => post(retire_pool), "/warm-pool-policies" => get(get_pols).put(put_policy), "/system-templates/{template}/builds" => post(post_build), "/templates/{template}/builds" => get(get_builds), "/templates/{template}/builds/{job_id}" => get(get_build_status), "/template-releases/{release_id}/tag" => put(put_tag) };
        Router::new().nest("/admin/api/v1", api).with_state(state)
    }
}
type MockOut = (Result<Value, CliError>, SharedMock);
macro_rules! mrun(($m:expr, $a:expr, $p:expr) => (rmk(mstd($m), $a, $p).await));
macro_rules! merr(($m:expr, $a:expr, $p:expr) => (mrun!($m, $a, $p).0.unwrap_err().to_string()));
afns! {
    rmk(mut m: MockCluster, extra: &str, sf: &Path) -> MockOut {
        let h = ["t", "--environment", E1, "--json", "--state-file"];
        let mut av: Vec<_> = h.into_iter().map(std::ffi::OsString::from).collect();
        av.push(sf.as_os_str().to_os_string());
        av.extend(extra.split_whitespace().map(Into::into));
        let am = RebuildTemplatesArgs::augment_args(Command::new("t")).try_get_matches_from(av).unwrap();
        let (args, (sig_tx, sig_rx)) = (RebuildTemplatesArgs::from_arg_matches(&am).unwrap(), watch::channel(None));
        m.sig_tx = (m.flags & (F_INTR_TAG | F_GATE_EN) != 0).then_some(sig_tx);
        let (shared, lis) = (Arc::new(Mutex::new(m)), TcpListener::bind("127.0.0.1:0").await.unwrap());
        let cl = AdminClient { base_url: format!("http://{}", lis.local_addr().unwrap()), http: HTTP.clone() };
        let app = mock_router(Arc::clone(&shared));
        let srv = tokio::spawn(async { axum::serve(lis, app).await.unwrap() });
        let (res, _) = (cl.run_rebuild(args, sig_rx).await, srv.abort());
        (res.map(|s| serde_json::from_str(&s).unwrap()), shared)
    }
    cl_m(m: &SharedMock, f: fn(&mut MockCluster)) -> MockCluster { let mut c = m.lock().await.cl(); (f(&mut c), c).1 }
    r_err(m: MockCluster, a: &str, f: &Path) -> String { rmk(m, a, f).await.0.unwrap_err().to_string() }
}
#[tokio::test]
async fn dry_run_and_cli_parsing_contracts_validate_without_mutations() {
    let sub = format!("c runtime upgrade rebuild-templates --environment {E1}");
    <crate::cli::Cli as clap::Parser>::try_parse_from(sub.split_whitespace()).unwrap();
    let fm = |s| RebuildTemplatesModeArg::from_str(s, false);
    let ms = ["guest-kernel", "latest-refresh"];
    assert!(ms.iter().all(|s| fm(s).unwrap().to_string() == *s) && fm("bogus").is_err());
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
    let (res, mock) = mrun! { |m| (m.releases[3]["tags"], m.releases[0]["tags"]) = (json!(["latest"]), json!(["t0"])), &extra, &sf };
    let out = res.unwrap();
    let d_ok = out["dry_run"] == true && out["promoted_latest_tags"] == json!({}) && !sf.exists();
    let p_ok = out["templates"][2]["planned_latest_tag"] == EXTRA_REL
        && out["policy_guards"][0]["guarded_retain_releases"] == 3;
    assert!(d_ok && p_ok && mock.lock().await.events.is_empty());
    let ej = dir.path().join("ext.j");
    let (ext_r, ext_m) = mrun! { |m| m.flags = F_EXT_LAT, "", &ej };
    assert!(matches!(ext_r, Err(CliError::Api { status: 412, .. })));
    rmk(cl_m(&ext_m, |_| {}).await, "", &ej).await.0.unwrap();
}
#[tokio::test]
async fn guest_kernel_rebuild_stages_pools_preserves_custom_disk_io_and_restores_policies() {
    let dir = tempfile::tempdir().unwrap();
    let p = |n| dir.path().join(n);
    let (sf, io_s) = (p("state.json"), write_io(p("disk_io.json")));
    let orig_rt = rel_row(RT_NEW_ORIG_REL, "code-runtime", H_RT_NEW, false, T_O);
    let pa = format!("--custom-manual-disk-io-json {io_s}");
    let sh_e = merr! { |_| (), &format!("{pa} --pool-timeout 0.001s"), &p("sh.json") };
    let (st_r, st_m) =
        mrun! { |m| m.flags = F_STALE_TS, &format!("{pa} --pool-timeout 0.05s"), &p("st.json") };
    let tw_rt = rel_row(RT_NEW_TWIN_REL, "code-runtime", H_RT_NEW, false, T_O);
    let pre_ex = format!("{pa} --extra-rebuilt-spec code-runtime@{H_RT_NEW}={RT_NEW_TWIN_REL}");
    let pre_e = merr! { |m| (m.default_env, _) = (Some(E0), m.releases.extend([orig_rt, tw_rt])), &pre_ex, &p("pre.json") };
    let st_ok = st_r.unwrap_err().to_string().contains("seed");
    let hp = st_m.lock().await.events.contains(&"stale_bar_poll".into());
    assert!(sh_e.contains("exceed") && st_ok && pre_e.contains("digest twin") && hp);
    let extra = format!("{pa} --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}");
    let mut mock = MockCluster::standard();
    mock.releases[3]["tags"] = json!(["latest"]);
    let mf = F_AUTO_SEED | F_MID_POOL | F_STATUS_503 | F_STALE_TS;
    (mock.default_env, mock.flags) = (Some(E2), mf);
    (mock.seed_409_once, mock.err_counts) = (Some("retryable"), (1, 3, 0));
    let r29 = rel_row(ID29, "code-runtime", H29, false, T_O);
    let tw_k = (
        EXTRA_TW,
        "worker-app",
        H_EXTRA.strip_prefix("sha256:").unwrap(),
    );
    let mut tw_p = pool_row(tw_k, (2, 1024, 9), "manual", true);
    tw_p["created_at"] = json!(T_L);
    mock.releases
        .extend([r29, rel_row(EXTRA_TW, "worker-app", H_EXTRA, false, T_L)]);
    mock.pools.push(tw_p);
    mock.policies[0] = json!({ "template_name": "seed", "runtime": "fc", "vcpu": 2, "memory_mib": 1024, "min_ready_slots": 2, "max_ready_slots": 6, "refill_per_tick": 1, "max_warming_slots": 2, "retain_releases": 1, "disk_io_source": "warm_pool", "disk_io_max_operations_per_sec": 15000, "disk_io_max_bandwidth_mib_per_sec": 200, "enabled": true, "updated_at": "2026-06-01T00:00:00Z" });
    let (res, shared) = rmk(mock, &extra, &sf).await;
    let report = res.unwrap();
    let e =
        json!({ "seed": SEED_NEW_REL, "code-runtime": RT_NEW_ORIG_REL, "worker-app": EXTRA_REL });
    let es = json!(["code-runtime:2:2048", "seed:4:4096"]);
    let acts = report["pool_actions"].as_array().unwrap();
    let wa = acts
        .iter()
        .find(|a| a["template_name"] == "worker-app")
        .unwrap();
    let ok_r = report["promoted_latest_tags"] == e && report["custom_disk_io_seeds"] == es;
    assert!(ok_r && wa["target_ready_slots"] == 1);
    let g = shared.lock().await;
    let pos = |n: &str| g.events.iter().position(|e| e == n).unwrap();
    let (ord, tg) = (|a, b| pos(a) < pos(b), |i| format!("put_tag:{i}"));
    let (st_e, rt_e) = (tg(SEED_NEW_REL), tg(RT_NEW_TWIN_REL));
    assert!(ord("put_policy:seed:2:retain=2", "post_build:seed") && ord(&st_e, &rt_e));
    assert!(ord("autoscale_seed:seed", "put_pool:seed:2") && ord("put_pool:seed:4", &st_e));
    let cr2 = "put_pool:code-runtime:2";
    let o1 = ord("put_policy:code-runtime:2:retain=3", cr2);
    assert!(o1 && ord("stale_bar_poll", cr2) && ord(cr2, &st_e));
    let s2_n = g.events.iter().filter(|&e| e == "put_pool:seed:2").count();
    assert!(s2_n == 2 && g.events.iter().any(|e| e == "put_pool:worker-app:2"));
    assert!(g.submitted_builds.len() == 3 && g.submitted_builds[0].1 == g.submitted_builds[1].1);
    assert!(g.submitted_builds[2].2["base"] == format!("seed@{H_SEED_NEW}"));
    let is_p = |p: &&Value, t, v| p["template_name"] == t && p["vcpu"] == v;
    let fp = |t, v| g.policies.iter().find(|p| is_p(p, t, v)).unwrap();
    let (seed_pol, rt_pol) = (fp("seed", 2), fp("code-runtime", 2));
    let is_rn = |p: &&Value| p["template_release_id"] == RT_NEW_TWIN_REL;
    let rt_np = g.pools.iter().find(is_rn).unwrap();
    let sp_ok = seed_pol["retain_releases"] == 1 && seed_pol["max_ready_slots"] == 6;
    assert!(sp_ok && rt_pol["enabled"] == false && rt_np["namespace"] == "custom-ns");
    let mut saved_sf = rj_p(&sf);
    let rb = &saved_sf["rebuild"];
    assert!(rb["completed"] == true && saved_sf["release_environments"].get(EXTRA_REL).is_none());
    let clean = rb.get("temp_policy_restores").is_none() && rb.get("seed_barriers").is_none();
    assert!(clean && rb.get("pending_latest_rollbacks").is_none());
    let mut live_c = g.cl();
    drop(g);
    let lr_a = format!("{extra} --mode latest-refresh");
    rmk(live_c.cl(), &lr_a, &sf).await.0.unwrap();
    let rb_m = saved_sf["rebuild"].as_object_mut().unwrap();
    _ = ["patched_pool_ids", "pinned_autoscale_manual_pool_ids"].map(|k| rb_m[k] = json!([]));
    let s_pin = json!([format!("{SEED_NEW_REL}:2:1024")]);
    (rb_m["pinned_autoscale_shapes"], rb_m["completed"]) = (s_pin, json!(false));
    wr_p(&sf, &saved_sf);
    assert!(r_err(live_c.cl(), &extra, &sf).await.contains("ambiguous"));
    saved_sf["rebuild"]["pinned_autoscale_shapes"] = json!([]);
    saved_sf["rebuild"]["seed_barriers"] = json!([{ "shape": "seed:2:1024" }]);
    wr_p(&sf, &saved_sf);
    let s2 = |p: &&mut Value| p["template_name"] == "seed" && p["vcpu"] == 2;
    live_c.pools.iter_mut().find(s2).unwrap()["enabled"] = json!(false);
    assert!(r_err(live_c, "", &sf).await.contains("blocks disk_io seed"));
}
#[tokio::test]
async fn abort_and_latest_refresh_fences_preserve_rollback_safety() {
    let dir = tempfile::tempdir().unwrap();
    let p = |n| dir.path().join(n);
    let (rj, wrj) = (|n| rj_p(&p(n)), |n, v: &Value| wr_p(&p(n), v));
    let sb_e = merr! { |m| m.flags = F_STALL_POST, "--build-timeout 0.01s", &p("sb.json") };
    let (rej_r, rej_m) = mrun! { |m| m.seed_409_once = Some("rejected"), "", &p("stall.json") };
    let r_null = rj("stall.json")["pending_build_jobs"].is_null();
    assert!(sb_e.contains("submitting") && rej_r.is_err() && r_null);
    assert_eq!(rej_m.lock().await.policies[0]["retain_releases"], 1);
    let (j409_r, j409_m) = mrun! { |m| m.seed_409_once = Some("job"), "", &p("j409.json") };
    assert!(j409_r.is_err() && rj("j409.json")["pending_build_jobs"][0]["job_id"].is_null());
    let seed_ovr = format!("--extra-rebuilt-spec seed@{H_SEED_OLD}={SEED_OLD_REL}");
    let act_b = cl_m(&j409_m, |m| m.seed_build_list_state = Some("running")).await;
    let act_e = r_err(act_b, &seed_ovr, &p("j409.json")).await;
    let ext_e = merr! { |m| m.seed_build_list_state = Some("failed"), &seed_ovr, &p("j409.json") };
    assert!(act_e.contains("still active") && ext_e.contains("edited externally"));
    let fin_b = cl_m(&j409_m, |m| m.seed_build_list_state = Some("failed")).await;
    rmk(fin_b, &seed_ovr, &p("j409.json")).await.0.unwrap();
    assert!(rj("j409.json")["pending_build_jobs"].is_null());
    let (unk_r, unk_m) = mrun! { |m| m.seed_409_once = Some("unknown"), "", &p("stall.json") };
    let idem0 = rj("stall.json")["pending_build_jobs"][0]["idempotency_key"].clone();
    let unk_e = r_err(cl_m(&unk_m, |_| {}).await, &seed_ovr, &p("stall.json")).await;
    assert!(unk_r.is_err() && idem0.is_string() && unk_e.contains("job_id"));
    let rel_in = cl_m(&unk_m, |m| m.err_counts.0 = 4).await;
    let (rel_r, rel_m) = rmk(rel_in, "", &p("stall.json")).await;
    assert!(matches!(rel_r, Err(CliError::Api { status: 503, .. })));
    assert_eq!(json!(rel_m.lock().await.submitted_builds[0].1), idem0);
    let stall = cl_m(&rel_m, |m| m.flags = F_STALL_RT).await;
    let (res, stall_mock) = rmk(stall, "--build-timeout 0.02s", &p("stall.json")).await;
    assert!(res.is_err() && stall_mock.lock().await.submitted_builds.len() == 1);
    let st_v = rj("stall.json");
    let rest_s = &st_v["rebuild"]["temp_policy_restores"]["seed:2:1024"]["retain_releases"];
    assert!(st_v["pending_build_jobs"][0]["template"] == "code-runtime");
    assert!(rest_s == 1 && stall_mock.lock().await.policies[0]["retain_releases"] == 3);
    let cid: ClusterIdentity = serde_json::from_value(json!({ "id": CID, "name": "a" })).unwrap();
    let st_s = UpgradeStateStore::new(Some(&p("stall.json")), cid, false).unwrap();
    assert!(st_s.reset().unwrap_err().to_string().contains("active job"));
    let (res2, resume_mock) = rmk(cl_m(&stall_mock, |_| {}).await, "", &p("stall.json")).await;
    assert!(res2.is_ok() && resume_mock.lock().await.submitted_builds.is_empty());
    let (res3, ovr_rt) = mrun! { |_| (), &seed_ovr, &p("stall.json") };
    let sb = &ovr_rt.lock().await.submitted_builds;
    assert!(res3.is_ok() && sb.len() == 1 && sb[0].2["base"] == format!("seed@{H_SEED_OLD}"));
    let sw_f = F_STALL_POOL | F_SWITCH_CL;
    let (res, sw_mock) = mrun! { |m| m.flags = sw_f, "--pool-timeout 0.05s", &p("s.j") };
    let sw_evs = sw_mock.lock().await.events.clone();
    let is_cm = matches!(res, Err(CliError::StateFile(ClusterMismatch { .. })));
    assert!(is_cm && !has_pfx(&sw_evs, "put_pool:") && !has_pfx(&sw_evs, "put_tag:"));
    let (mut sw_j, mut sp) = (rj("s.j"), sw_mock.lock().await.policies[0].clone());
    let exp_ret = sp["retain_releases"].clone();
    _ = ["runtime", "updated_at", "disk_io_source"].map(|k| sp.as_object_mut().unwrap().remove(k));
    sw_j["rebuild"]["policy_written_revisions"]["seed:2:1024"] = json!("stale-r1");
    sw_j["rebuild"]["pending_policy_specs"] = json!({ "seed:2:1024": sp });
    wrj("s.j", &sw_j);
    let dep_c = cl_m(&sw_mock, |m| m.target_state = "deprecated").await;
    let (dep_r, dep_m) = rmk(dep_c, "", &p("s.j")).await;
    let kept_tp = rj("s.j")["rebuild"]["temp_policy_restores"]["seed:2:1024"].is_object();
    let dep_e = dep_r.unwrap_err().to_string();
    assert!(dep_e.contains("--reconcile-policy-revisions"));
    assert!(dep_m.lock().await.policies[0]["retain_releases"] == exp_ret && kept_tp);
    let rec_c = cl_m(&dep_m, |m| m.target_state = "deprecated").await;
    let (_, rec_m) = rmk(rec_c, "--reconcile-policy-revisions", &p("s.j")).await;
    let clr_tp = rj("s.j")["rebuild"].get("temp_policy_restores").is_none();
    assert!(rec_m.lock().await.policies[0]["retain_releases"] == 1 && clr_tp);
}
#[tokio::test]
async fn latest_refresh_and_tag_rollback_fences_preserve_safety() {
    let dir = tempfile::tempdir().unwrap();
    let p = |n| dir.path().join(n);
    let (rj, wrj) = (|n| rj_p(&p(n)), |n, v: &Value| wr_p(&p(n), v));
    let seed_ovr = format!("--extra-rebuilt-spec seed@{H_SEED_OLD}={SEED_OLD_REL}");
    let io_d = write_io(p("abort_io.json"));
    let te = |i| format!("put_tag:{i}");
    let ep = |evs: &[String], q: &str| evs.iter().position(|e| e == q).unwrap();
    let (tn, to, rt_t) = (te(SEED_NEW_REL), te(SEED_OLD_REL), te(RT_NEW_TWIN_REL));
    let io_06 = format!("--pool-timeout 0.06s --custom-manual-disk-io-json {io_d}");
    let (_, abort_mock) = mrun! { |m| m.flags = F_STALL_POOL, &io_06, &p("abort.json") };
    let ab_evs = abort_mock.lock().await.events.clone();
    assert!(!ab_evs.contains(&tn) && ep(&ab_evs, &to) < ep(&ab_evs, "put_policy:seed:2:retain=1"));
    let io_50 = format!("--pool-timeout 0.5s --custom-manual-disk-io-json {io_d}");
    let (retry_res, rm) = rmk(cl_m(&abort_mock, |_| {}).await, &io_50, &p("abort.json")).await;
    let r_ok = retry_res.unwrap()["custom_disk_io_seeds"] == json!([]);
    assert!(r_ok && !has_pfx(&rm.lock().await.events, "put_policy:code-runtime:"));
    let cid_c: ClusterIdentity = serde_json::from_value(json!({ "id": CID, "name": "a" })).unwrap();
    let (mut dr_in, sn) = (MockCluster::standard(), (SEED_NEW_REL, "seed", H_SEED_NEW));
    (dr_in.policies[0]["min_ready_slots"], dr_in.flags) = (json!(0), F_GATE_EN);
    dr_in.policies[0]["disk_mib"] = json!(4096);
    let rn = (RT_NEW_TWIN_REL, "code-runtime", H_RT_NEW);
    let mut ap_d = pool_row(sn, (2, 1024, 3), "autoscaler", true);
    let mut mp_d = pool_row(rn, (2, 2048, 3), "manual", true);
    (ap_d["ready_slots"], mp_d["ready_slots"]) = (json!(3), json!(1));
    mp_d["disk_mib"] = json!(4096);
    dr_in.pools.extend([ap_d, mp_d]);
    let (_, dr_m) = rmk(dr_in, "", &p("dr.j")).await;
    let dr_st = UpgradeStateStore::new(Some(&p("dr.j")), cid_c, false).unwrap();
    let dp0 = dr_m.lock().await.pools.clone();
    fn fp0<'a>(v: &'a [Value], id: &str) -> &'a Value {
        v.iter().find(|x| x["template_release_id"] == id).unwrap()
    }
    let pu_obj = rj("dr.j")["rebuild"]["pending_pool_upserts"].is_object();
    assert!(fp0(&dp0, RT_NEW_TWIN_REL)["enabled"] == false && dr_st.reset().is_err() && pu_obj);
    let (mut bad_pu, ex_uk) = (rj("dr.j"), format!("{EXTRA_REL}:2:1024"));
    bad_pu["rebuild"]["pending_pool_upserts"][&ex_uk] = json!({ "request": { "template_name": "worker-app", "vcpu": 2, "memory_mib": 1024 }, "pin_autoscale": false });
    wrj("dr.j", &bad_pu);
    let pu_e = r_err(cl_m(&dr_m, |_| {}).await, "", &p("dr.j")).await;
    assert!(pu_e.contains("pending pool upsert"));
    bad_pu["rebuild"]["pending_pool_upserts"] =
        rj("dr.j")["rebuild"]["pending_pool_upserts"].clone();
    bad_pu["rebuild"]["pending_pool_upserts"]
        .as_object_mut()
        .unwrap()
        .remove(&ex_uk);
    wrj("dr.j", &bad_pu);
    let dr_c2 = cl_m(&dr_m, |m| m.pools[0]["enabled"] = json!(false)).await;
    let (dr_ok, dr_m2) = rmk(dr_c2, "", &p("dr.j")).await;
    let (dp, dj) = (dr_m2.lock().await.pools.clone(), rj("dr.j"));
    let (dr_p, rt_p) = (fp0(&dp, SEED_NEW_REL), fp0(&dp, RT_NEW_TWIN_REL));
    let pins = dj["rebuild"]["pinned_autoscale_manual_pool_ids"]
        .as_array()
        .unwrap();
    let dr_done =
        dr_p["target_ready_slots"] == 3 && dr_p["disk_mib"] == 4096 && !pins.contains(&rt_p["id"]);
    assert!(dr_ok.is_ok() && dr_done && dj["rebuild"].get("pending_pool_upserts").is_none());
    for (f, intr) in [("partial.json", false), ("sig.json", true)] {
        let (r, mk) = mrun! { |m| { m.flags = if intr { F_INTR_TAG } else { 0 }; (m.err_counts.1, m.fail_on_tag_call) = (usize::from(intr), (!intr).then_some(2)); }, "", &p(f) };
        assert!(!intr || r.unwrap_err().to_string().contains("interrupted by SIGINT"));
        let evs = &mk.lock().await.events;
        let rt_ok = !intr || evs.iter().filter(|&e| e == &rt_t).count() == 1;
        let clr = rj(f)["rebuild"].get("pending_latest_rollbacks").is_none();
        assert!(ep(evs, &tn) < ep(evs, &to) && rt_ok && clr);
    }
    let (cache_res, cache_mock) = mrun! { |m| m.flags = F_CACHE_HIT, "", &p("c.j") };
    let cm = cache_res.unwrap_err().to_string();
    let ch0 = &rj("c.j")["pending_build_jobs"][0]["content_hash"];
    assert!(cm.contains("omits execution_metadata") && ch0 == H_SEED_OLD);
    let (co_res, co_mock) = rmk(cl_m(&cache_mock, |_| {}).await, &seed_ovr, &p("c.j")).await;
    let co_ok = co_res.is_ok() && rj("c.j")["pending_build_jobs"].is_null();
    assert!(co_ok && co_mock.lock().await.submitted_builds.len() == 1);
    let mut bad_st = rj("c.j");
    bad_st["drill_release_ids"] = json!([SEED_OLD_REL]);
    wrj("c.j", &bad_st);
    assert!(merr! { |_| (), &seed_ovr, &p("c.j") }.contains("--drill"));
    let (mut lr, ns) = (MockCluster::standard(), (SEED_NEW_REL, "seed", H_SEED_NEW));
    let pr = |v, m, s| pol_row("seed", v, m, s, 2);
    lr.policies.extend([pr(4, 4096, 0), pr(8, 8192, 1)]);
    let mp = |v, m| pool_row(ns, (v, m, 0), "manual", false);
    let (mp2, mp4) = (mp(2, 1024), mp(4, 4096));
    let (id2, id4) = (mp2["id"].clone(), mp4["id"].clone());
    let ap8 = pool_row(ns, (8, 8192, 1), "autoscaler", true);
    lr.pools.extend([ap8, mp2, mp4]);
    let seed_acts = |v: Value| -> Vec<_> {
        let f = |a: &Value| (a["template_name"] == "seed").then_some(a["action"].clone());
        let rows = v["pool_actions"].as_array().unwrap();
        rows.iter().filter_map(f).collect()
    };
    let lr_e = r_err(lr.cl(), "--mode latest-refresh", &p("lr.json")).await;
    let fp = |v, m, id: Option<Value>| json!({ "template_release_id": SEED_NEW_REL, "template_name": "seed", "vcpu": v, "memory_mib": m, "disk_mib": 8192, "namespace": "space", "pool_id": id });
    let mut lr_j = rj("lr.json");
    lr_j["fenced_pool_shapes"] = json!([fp(2, 1024, None), fp(4, 4096, None)]);
    wrj("lr.json", &lr_j);
    let lr_e2 = r_err(lr.cl(), "--mode latest-refresh", &p("lr.json")).await;
    assert!(lr_e.contains("disabled manual") && lr_e2.contains("disabled manual"));
    lr_j["fenced_pool_shapes"] = json!([fp(2, 1024, Some(id2)), fp(4, 4096, Some(id4))]);
    wrj("lr.json", &lr_j);
    let (lr_res, lr_mock) = rmk(lr, "--mode latest-refresh", &p("lr.json")).await;
    let (a0, a1) = ("unfence_autoscale_manual", "keep_zero_min_fenced_disabled");
    assert_eq!(seed_acts(lr_res.unwrap()), [a0, a1, "await_autoscaler"]);
    let lr2 = cl_m(&lr_mock, |m| m.policies[0]["min_ready_slots"] = json!(0)).await;
    let (r2, m2) = rmk(lr2, "--mode latest-refresh", &p("lr.json")).await;
    assert!(seed_acts(r2.unwrap())[0] == a1 && has_pfx(&m2.lock().await.events, "retire_pool:"));
}
