use super::*;
use crate::runtime::{tests::E0, tests::E1, upgrade::StateFileError::ClusterMismatch};
use axum::{Json, Router, extract::Path as P, extract::State, http::HeaderMap, http::StatusCode};
use axum::{response::IntoResponse, response::Response, routing::*};
use std::sync::{Arc, LazyLock, atomic::AtomicUsize, atomic::Ordering};
use {clap::Command, clap::FromArgMatches, tokio::net::TcpListener, tokio::sync::Mutex};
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
    mstd(f: impl FnOnce(&mut MockCluster)) -> MockCluster { let mut m = std_mock(); (f(&mut m), m).1 }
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
flags! { F_STALL_POST = 0, F_MID_POOL = 1, F_STATUS_503 = 2, F_STALL_RT = 3, F_CACHE_HIT = 4, F_STALE_TS = 5, F_STALL_POOL = 6, F_SWITCH_CL = 7, F_AUTO_SEED = 8, F_INTR_TAG = 9, F_GATE_EN = 10, F_EXT_LAT = 11, F_GATE_RT = 12, F_UNSPEC = 13, F_TWIN_BUILD = 14 }
impl MockCluster {
    fn take_flag(&mut self, f: u16) -> bool {
        (self.flags & f != 0, self.flags &= !f).0
    }
}
macro_rules! afns { ($($n:ident($($a:tt)*) -> $r:ty $b:block)*) => { $(async fn $n($($a)*) -> $r $b)* }; }
afns! {
    get_pools(State(st): S) -> Json<Vec<Value>> {
        let mut s = st.lock().await;
        let prev_reads = s.pool_reads.fetch_add(1, Ordering::SeqCst);
        if s.flags & F_AUTO_SEED != 0 && s.releases.iter().any(|r| r["id"] == SEED_NEW_REL) && !s.pools.iter().any(|p| p["template_release_id"] == SEED_NEW_REL && p["vcpu"] == 2) {
            s.events.push("autoscale_seed:seed".into()); s.pools.push(pool_row((SEED_NEW_REL, "seed", H_SEED_NEW), (2, 1024, 2), "autoscaler", true));
        }
        if s.flags & F_STALE_TS != 0 && prev_reads >= 2 {
            let fr = s.events.iter().any(|e| e == "stale_bar_poll") && s.flags & F_AUTO_SEED != 0;
            for p in s.pools.iter_mut().filter(|p| fr && p["updated_at"] == "2026-12-07T01:00:05Z") { p["updated_at"] = json!("2026-12-07T01:00:15Z"); }
            (!fr).then(|| s.events.push("stale_bar_poll".into()));
        }
        (s.flags & F_SWITCH_CL != 0 && prev_reads >= 1).then(|| s.cluster_id = Some(CID2));
        let rdy = s.flags & F_STALL_POOL == 0 && prev_reads >= 1;
        for p in &mut s.pools {
            if p["enabled"] == false { (p["ready_slots"], p["warming_slots"]) = (json!(0), json!(u64::from(p["ready_slots"] != 0 && p["warming_slots"] == 0))); }
            else if rdy { p["ready_slots"] = p["target_ready_slots"].clone(); }
        }
        Json(s.pools.clone())
    }
    put_pool(State(st): S, Json(b): Json<Value>) -> Response {
        let (ns, mut s) = (b["namespace"].as_str().unwrap_or("space"), st.lock().await);
        assert!(ns == "space" || ns == "custom-ns");
        let (tpl, rel_id) = (b["template_name"].as_str().unwrap().to_string(), b["template_release_id"].as_str().unwrap());
        let is_r = |r: &&Value| r["id"] == rel_id && r["template_name"] == tpl && b["content_hash"].as_str().is_none_or(|h| r["content_hash"] == h);
        let Some(ch_s) = s.releases.iter().find(is_r).and_then(|r| r["content_hash"].as_str()) else { return (StatusCode::NOT_FOUND, "release mismatch").into_response(); };
        let (stored, sh) = (ch_s.to_string(), shape_u64(&b, "target_ready_slots"));
        let dm = [b.get("disk_mib").cloned().unwrap_or(json!(8192)), Value::Null][usize::from(b["reset_disk_to_template_default"] == true)].clone();
        s.events.push(format!("put_pool:{tpl}:{}", sh.0));
        if let Some(i) = s.pools.iter().position(|p| p["template_release_id"] == rel_id && p["vcpu"] == sh.0) {
            let gf = [F_GATE_RT, F_GATE_EN][usize::from(tpl == "seed")];
            if (tpl == "seed" || tpl == "code-runtime") && b["enabled"] == true && s.pools[i]["enabled"] == false && s.take_flag(gf) {
                return (s.sig_tx.take().map(|tx| tx.send(Some("SIGINT"))), (StatusCode::SERVICE_UNAVAILABLE, "gated").into_response()).1;
            }
            let ex = &mut s.pools[i];
            (ex["managed_by"], ex["target_ready_slots"], ex["enabled"]) = (json!("manual"), json!(sh.2), b["enabled"].clone()); (ex["namespace"], ex["disk_mib"]) = (json!(ns), dm);
            return jresp(ex.clone());
        }
        let mut row = pool_row((rel_id, &tpl, &stored), sh, "manual", b["enabled"].as_bool().unwrap());
        ((row["namespace"], row["disk_mib"]) = (json!(ns), dm), s.pools.push(row.clone()), jresp(row)).2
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
        match s.policies.iter_mut().find(|p| p["template_name"] == tpl && p["vcpu"] == *vc) { Some(ex) => *ex = row.clone(), None => s.policies.push(row.clone()) }
        if b["enabled"] == true && has_io && (tpl != "seed" || b["vcpu"] == 4) {
            let sh = shape_u64(&b, "min_ready_slots");
            let is_man = |p: &Value| p["template_name"] == tpl && p["vcpu"] == sh.0 && p["managed_by"] == "manual" && p["template_release_id"] != RT_OLD_REL && p["template_release_id"] != SEED_OLD_REL;
            if !s.pools.iter().any(is_man) {
                let rt_r = [RT_NEW_TWIN_REL, RT_NEW_ORIG_REL][usize::from(s.default_env == Some(E0) && s.releases.iter().any(|r| r["id"] == RT_NEW_ORIG_REL))];
                let (rid, nh) = [(rt_r, H_RT_NEW), (SEED_NEW_REL, H_SEED_NEW)][usize::from(tpl == "seed")];
                let mut seeded = pool_row((rid, &tpl, nh), sh, "autoscaler", true);
                seeded["updated_at"] = json!(format!("2026-12-07T01:00:{}", ["11Z", "05Z"][usize::from(s.flags & F_STALE_TS != 0)]));
                s.pools.retain(|p| p["template_release_id"] != rid || p["vcpu"] != sh.0); s.pools.push(seeded);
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
        chk!(!s.take_flag(F_UNSPEC), jresp(json!({ "job_id": jid, "template_name": tpl, "state": "unspecified" })));
        if let Some(st_v) = (tpl == "seed").then_some(s.seed_build_list_state).flatten().or((tpl == "code-runtime" && s.flags & F_STALL_RT != 0).then_some("running")) { return jresp(json!({ "job_id": jid, "template_name": tpl, "state": st_v })); }
        let (rel_id, nh, sfx) = [(RT_NEW_TWIN_REL, H_RT_NEW, "02Z"), (SEED_NEW_REL, H_SEED_NEW, "01Z")][usize::from(tpl == "seed")];
        let (hit, tw) = (tpl == "seed" && s.flags & F_CACHE_HIT != 0, tpl == "seed" && s.flags & F_TWIN_BUILD != 0);
        (tw && !s.releases.iter().any(|r| r["id"] == ID29)).then(|| s.releases.push(rel_row(ID29, "seed", H_SEED_OLD, false, T_O)));
        (!hit && !tw && !s.releases.iter().any(|r| r["id"] == rel_id)).then(|| s.releases.push(rel_row(rel_id, &tpl, nh, false, &format!("2026-12-07T01:00:{sfx}"))));
        jresp(json!({ "job_id": jid, "template_name": tpl, "state": "succeeded", "content_hash": if hit || tw { H_SEED_OLD } else { nh } }))
    }
    put_tag(State(st): S, P(id): P<String>, Json(b): Json<Value>) -> Response {
        assert_eq!(b["tag"], "latest");
        let mut s = st.lock().await;
        s.err_counts.2 += 1;
        chk!(s.fail_on_tag_call != Some(s.err_counts.2), (StatusCode::BAD_REQUEST, "injected tag failure").into_response());
        if id == RT_NEW_TWIN_REL {
            s.events.push(format!("put_tag:{id}"));
            if s.err_counts.1 > 0 { return (s.err_counts.1 -= 1, s.sig_tx.take().map(|tx| tx.send(Some("SIGINT"))), (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response()).2; }
            return (StatusCode::CONFLICT, Json(json!({ "message": format!("not original; tag its original release {RT_NEW_ORIG_REL}") }))).into_response();
        }
        (id == RT_NEW_ORIG_REL && !s.releases.iter().any(|r| r["id"] == id)).then(|| s.releases.push(rel_row(&id, "code-runtime", H_RT_NEW, false, T_O)));
        let tpl = s.releases.iter().find(|r| r["id"] == id).and_then(|r| r["template_name"].as_str()).unwrap_or("code-runtime").to_string();
        if tpl == "seed" && s.take_flag(F_EXT_LAT) { for r in s.releases.iter_mut().filter(|r| r["template_name"] == "seed") { r["tags"] = [json!([]), json!(["latest"])][usize::from(r["id"] == ID0)].clone(); } }
        if let Some(exp) = b.get("expected_current_release_id").and_then(Value::as_str) { chk!(s.releases.iter().any(|r| r["template_name"] == tpl && r["id"] == exp && r["tags"][0] == "latest"), (StatusCode::PRECONDITION_FAILED, "cas mismatch").into_response()); }
        for r in s.releases.iter_mut().filter(|r| r["template_name"] == tpl) { r["tags"] = [json!([]), json!(["latest"])][usize::from(r["id"] == id)].clone(); }
        s.events.push(format!("put_tag:{id}"));
        if s.fail_on_tag_call == Some(2) && s.err_counts.2 == 1 { return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "retryable": false, "message": "failed to tag release" }))).into_response(); }
        jresp(json!({ "id": id }))
    }
    get_builds(State(st): S, P(tpl): P<String>) -> Response { jresp(st.lock().await.seed_build_list_state.filter(|_| tpl == "seed").map_or_else(|| json!([]), |x| json!([{ "job_id": Uuid::now_v7(), "template_name": "seed", "state": x }]))) }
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
        let rels = |State(st): S| async move { let mut s = st.lock().await; if s.releases.iter().any(|r| r["id"] == SEED_NEW_REL) && s.err_counts.0 > 0 { return (s.err_counts.0 -= 1, (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response()).1; } jresp(json!(s.releases)) };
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
        let mut av: Vec<_> = ["t", "--environment", E1, "--json", "--state-file"].into_iter().map(std::ffi::OsString::from).collect();
        av.push(sf.as_os_str().to_os_string()); av.extend(extra.split_whitespace().map(Into::into));
        let am = RebuildTemplatesArgs::augment_args(Command::new("t")).try_get_matches_from(av).unwrap();
        let (args, (sig_tx, sig_rx)) = (RebuildTemplatesArgs::from_arg_matches(&am).unwrap(), watch::channel(None));
        m.sig_tx = (m.flags & (F_INTR_TAG | F_GATE_EN | F_GATE_RT) != 0).then_some(sig_tx);
        let (shared, lis) = (Arc::new(Mutex::new(m)), TcpListener::bind("127.0.0.1:0").await.unwrap());
        let cl = AdminClient { base_url: format!("http://{}", lis.local_addr().unwrap()), http: HTTP.clone() };
        let srv = tokio::spawn({ let app = mock_router(Arc::clone(&shared)); async move { axum::serve(lis, app).await.unwrap() } });
        let (res, _) = (cl.run_rebuild(args, sig_rx).await, srv.abort());
        (res.map(|s| serde_json::from_str(&s).unwrap()), shared)
    }
    cl_m(m: &SharedMock, f: fn(&mut MockCluster)) -> MockCluster { let mut c = clone_mock(&*m.lock().await); (f(&mut c), c).1 }
    r_err(m: MockCluster, a: &str, f: &Path) -> String { rmk(m, a, f).await.0.unwrap_err().to_string() }
}
macro_rules! t_fns { ($($n:ident $b:block)*) => { $(#[tokio::test] async fn $n() $b)* }; }
t_fns! {
dry_run_and_cli_parsing_contracts_validate_without_mutations {
    let sub = format!("c runtime upgrade rebuild-templates --environment {E1}");
    <crate::cli::Cli as clap::Parser>::try_parse_from(sub.split_whitespace()).unwrap();
    let fm = |s| RebuildTemplatesModeArg::from_str(s, false);
    assert!(["guest-kernel", "latest-refresh"].iter().all(|s| fm(s).unwrap().to_string() == *s) && fm("bogus").is_err());
    let (bare, exp_h, exp_id) = (H_EXTRA.strip_prefix("sha256:").unwrap(), H_EXTRA.parse().unwrap(), Uuid::parse_str(EXTRA_REL).ok());
    for (sep, h) in [('@', H_EXTRA), (':', H_EXTRA), (':', bare)] { let p = ExtraRebuiltSpec::from_str(&format!("worker-app{sep}{h}={EXTRA_REL}")).unwrap(); assert!((p.0.as_str(), p.1, p.2) == ("worker-app", exp_h, exp_id)); }
    assert!(["no-delim", "a@not-hex", "a@sha256:aa=bad"].iter().all(|b| ExtraRebuiltSpec::from_str(b).is_err()));
    let (dir, sf) = { let d = tempfile::tempdir().unwrap(); let s = d.path().join("state.json"); (d, s) };
    let (blk_e, nl_e, enc_e) = (merr! { |m| m.target_state = "blocked", "--dry-run", &sf }, merr! { |m| m.releases[1]["tags"] = json!([]), "--dry-run", &sf }, merr! { |m| m.pools[0]["encryptable"] = json!(true), "--dry-run", &sf });
    assert!(blk_e.contains("does not execute") && nl_e.contains("no existing :latest") && enc_e.contains("encryptable"));
    let extra = format!("--dry-run --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}");
    let (res, mock) = mrun! { |m| (m.releases[3]["tags"], m.releases[0]["tags"]) = (json!(["latest"]), json!(["t0"])), &extra, &sf };
    let out = res.unwrap();
    assert!(out["dry_run"] == true && out["promoted_latest_tags"] == json!({}) && !sf.exists() && out["templates"][2]["planned_latest_tag"] == EXTRA_REL && out["policy_guards"][0]["guarded_retain_releases"] == 3 && mock.lock().await.events.is_empty());
    let (ej, (ext_r, ext_m)) = { let e = dir.path().join("ext.j"); let r = mrun! { |m| m.flags = F_EXT_LAT, "", &e }; (e, r) };
    assert!(matches!(ext_r, Err(CliError::Api { status: 412, .. }))); rmk(cl_m(&ext_m, |_| {}).await, "", &ej).await.0.unwrap();
}
guest_kernel_rebuild_stages_pools_preserves_custom_disk_io_and_restores_policies {
    let dir = tempfile::tempdir().unwrap();
    let p = |n| dir.path().join(n);
    let (sf, io_s) = (p("state.json"), write_io(p("disk_io.json")));
    let pa = format!("--custom-manual-disk-io-json {io_s}");
    let (sh_e, (st_r, st_m)) = (merr! { |_| (), &format!("{pa} --pool-timeout 0.001s"), &p("sh.json") }, mrun! { |m| m.flags = F_STALE_TS, &format!("{pa} --pool-timeout 0.05s"), &p("st.json") });
    let (orig_rt, tw_rt) = (rel_row(RT_NEW_ORIG_REL, "code-runtime", H_RT_NEW, false, T_O), rel_row(RT_NEW_TWIN_REL, "code-runtime", H_RT_NEW, false, T_O));
    let pre_e = merr! { |m| (m.default_env, _) = (Some(E0), m.releases.extend([orig_rt, tw_rt])), &format!("{pa} --extra-rebuilt-spec code-runtime@{H_RT_NEW}={RT_NEW_TWIN_REL}"), &p("pre.json") };
    assert!(sh_e.contains("exceed") && st_r.unwrap_err().to_string().contains("seed") && pre_e.contains("digest twin") && st_m.lock().await.events.contains(&"stale_bar_poll".into()));
    let (extra, mut mock) = (format!("{pa} --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}"), std_mock());
    (mock.releases[3]["tags"], mock.default_env, mock.flags) = (json!(["latest"]), Some(E2), F_AUTO_SEED | F_MID_POOL | F_STATUS_503 | F_STALE_TS);
    (mock.seed_409_once, mock.err_counts) = (Some("retryable"), (1, 3, 0));
    let (r29, bare) = (rel_row(ID29, "code-runtime", H29, false, T_O), H_EXTRA.strip_prefix("sha256:").unwrap());
    let mut tw_p = pool_row((EXTRA_TW, "worker-app", bare), (2, 1024, 9), "manual", true); tw_p["created_at"] = json!(T_L);
    mock.releases.extend([r29, rel_row(EXTRA_TW, "worker-app", H_EXTRA, false, T_L)]); mock.pools.push(tw_p);
    mock.policies[0] = json!({ "template_name": "seed", "runtime": "fc", "vcpu": 2, "memory_mib": 1024, "min_ready_slots": 2, "max_ready_slots": 6, "refill_per_tick": 1, "max_warming_slots": 2, "retain_releases": 1, "disk_io_source": "warm_pool", "disk_io_max_operations_per_sec": 15000, "disk_io_max_bandwidth_mib_per_sec": 200, "enabled": true, "updated_at": "2026-06-01T00:00:00Z" });
    let (res, shared) = rmk(mock, &extra, &sf).await; let rpt = res.unwrap();
    let (e, es) = (json!({ "seed": SEED_NEW_REL, "code-runtime": RT_NEW_ORIG_REL, "worker-app": EXTRA_REL }), json!(["code-runtime:2:2048", "seed:4:4096"]));
    let wa = rpt["pool_actions"].as_array().unwrap().iter().find(|a| a["template_name"] == "worker-app").unwrap();
    assert!(rpt["promoted_latest_tags"] == e && rpt["custom_disk_io_seeds"] == es && wa["target_ready_slots"] == 1);
    let g = shared.lock().await;
    let pos = |n: &str| g.events.iter().position(|e| e == n).unwrap();
    let (ord, tg) = (|a, b| pos(a) < pos(b), |i| format!("put_tag:{i}"));
    let (st_e, rt_e, cr2) = (tg(SEED_NEW_REL), tg(RT_NEW_TWIN_REL), "put_pool:code-runtime:2");
    assert!(ord("put_policy:seed:2:retain=2", "post_build:seed") && ord(&st_e, &rt_e) && ord("autoscale_seed:seed", "put_pool:seed:2") && ord("put_pool:seed:4", &st_e) && ord("put_policy:code-runtime:2:retain=3", cr2) && ord("stale_bar_poll", cr2) && ord(cr2, &st_e));
    let s2_n = g.events.iter().filter(|&e| e == "put_pool:seed:2").count();
    assert!(s2_n == 2 && g.events.iter().any(|e| e == "put_pool:worker-app:2") && g.submitted_builds.len() == 3 && g.submitted_builds[0].1 == g.submitted_builds[1].1 && g.submitted_builds[2].2["base"] == format!("seed@{H_SEED_NEW}"));
    let fp = |t, v| g.policies.iter().find(|p| p["template_name"] == t && p["vcpu"] == v).unwrap();
    let ((seed_pol, rt_pol), rt_np) = ((fp("seed", 2), fp("code-runtime", 2)), g.pools.iter().find(|p| p["template_release_id"] == RT_NEW_TWIN_REL).unwrap());
    assert!(seed_pol["retain_releases"] == 1 && seed_pol["max_ready_slots"] == 6 && rt_pol["enabled"] == false && rt_np["namespace"] == "custom-ns");
    let mut saved_sf = rj_p(&sf); let rb = &saved_sf["rebuild"];
    assert!(rb["completed"] == true && saved_sf["release_environments"].get(EXTRA_REL).is_none() && rb.get("temp_policy_restores").is_none() && rb.get("seed_barriers").is_none() && rb.get("pending_latest_rollbacks").is_none());
    let mut live_c = clone_mock(&g); drop(g);
    rmk(clone_mock(&live_c), &format!("{extra} --mode latest-refresh"), &sf).await.0.unwrap();
    let rb_m = saved_sf["rebuild"].as_object_mut().unwrap();
    _ = ["patched_pool_ids", "pinned_autoscale_manual_pool_ids"].map(|k| rb_m[k] = json!([]));
    (rb_m["pinned_autoscale_shapes"], rb_m["completed"]) = (json!([format!("{SEED_NEW_REL}:2:1024")]), json!(false));
    wr_p(&sf, &saved_sf); assert!(r_err(clone_mock(&live_c), &extra, &sf).await.contains("ambiguous"));
    (saved_sf["rebuild"]["pinned_autoscale_shapes"], saved_sf["rebuild"]["seed_barriers"]) = (json!([]), json!([{ "shape": "seed:2:1024" }]));
    wr_p(&sf, &saved_sf); live_c.pools.iter_mut().find(|p| p["template_name"] == "seed" && p["vcpu"] == 2).unwrap()["enabled"] = json!(false);
    assert!(r_err(live_c, "", &sf).await.contains("blocks disk_io seed"));
}
abort_and_latest_refresh_fences_preserve_rollback_safety {
    let dir = tempfile::tempdir().unwrap();
    let (p, seed_ovr) = (|n| dir.path().join(n), format!("--extra-rebuilt-spec seed@{H_SEED_OLD}={SEED_OLD_REL}"));
    let (rj, wrj) = (|n| rj_p(&p(n)), |n, v: &Value| wr_p(&p(n), v));
    let (sb_e, (rej_r, rej_m)) = (merr! { |m| m.flags = F_STALL_POST, "--build-timeout 0.01s", &p("sb.json") }, mrun! { |m| m.seed_409_once = Some("rejected"), "", &p("stall.json") });
    assert!(sb_e.contains("submitting") && rej_r.is_err() && rj("stall.json")["pending_builds"].is_null() && rej_m.lock().await.policies[0]["retain_releases"] == 1);
    let (j409_r, j409_m) = mrun! { |m| m.seed_409_once = Some("job"), "", &p("j409.json") };
    let (act_e, ext_e) = (r_err(cl_m(&j409_m, |m| m.seed_build_list_state = Some("running")).await, &seed_ovr, &p("j409.json")).await, merr! { |m| m.seed_build_list_state = Some("failed"), &seed_ovr, &p("j409.json") });
    assert!(j409_r.is_err() && rj("j409.json")["pending_builds"][0]["job_id"].is_null() && act_e.contains("still active") && ext_e.contains("edited externally"));
    rmk(cl_m(&j409_m, |m| m.seed_build_list_state = Some("failed")).await, &seed_ovr, &p("j409.json")).await.0.unwrap();
    let (unk_r, unk_m) = mrun! { |m| m.seed_409_once = Some("unknown"), "", &p("stall.json") };
    let idem0 = rj("stall.json")["pending_builds"][0]["idempotency_key"].clone();
    assert!(rj("j409.json")["pending_builds"].is_null() && unk_r.is_err() && idem0.is_string() && r_err(cl_m(&unk_m, |_| {}).await, &seed_ovr, &p("stall.json")).await.contains("job_id"));
    let (rel_r, rel_m) = rmk(cl_m(&unk_m, |m| m.err_counts.0 = 4).await, "", &p("stall.json")).await;
    assert!(matches!(rel_r, Err(CliError::Api { status: 503, .. })) && json!(rel_m.lock().await.submitted_builds[0].1) == idem0);
    let (res, stall_mock) = rmk(cl_m(&rel_m, |m| m.flags = F_STALL_RT).await, "--build-timeout 0.02s", &p("stall.json")).await;
    let (st_v, cid) = (rj("stall.json"), serde_json::from_value(json!({ "id": CID, "name": "a" })).unwrap());
    assert!(res.is_err() && stall_mock.lock().await.submitted_builds.len() == 1 && st_v["pending_builds"][0]["template_name"] == "code-runtime" && st_v["rebuild"]["temp_policy_restores"]["seed:2:1024"]["retain_releases"] == 1 && stall_mock.lock().await.policies[0]["retain_releases"] == 3 && UpgradeStateStore::new(Some(&p("stall.json")), cid, false).unwrap().reset().unwrap_err().to_string().contains("active job"));
    let ((res2, resume_mock), (res3, ovr_rt)) = (rmk(cl_m(&stall_mock, |_| {}).await, "", &p("stall.json")).await, mrun! { |_| (), &seed_ovr, &p("stall.json") });
    let sb = &ovr_rt.lock().await.submitted_builds;
    assert!(res2.is_ok() && resume_mock.lock().await.submitted_builds.is_empty() && res3.is_ok() && sb.len() == 1 && sb[0].2["base"] == format!("seed@{H_SEED_OLD}"));
    let (res, sw_mock) = mrun! { |m| m.flags = F_STALL_POOL | F_SWITCH_CL, "--pool-timeout 0.05s", &p("s.j") };
    let sw_evs = sw_mock.lock().await.events.clone();
    assert!(matches!(res, Err(CliError::StateFile(ClusterMismatch { .. }))) && !has_pfx(&sw_evs, "put_pool:") && !has_pfx(&sw_evs, "put_tag:"));
    let (mut sw_j, exp_ret) = (rj("s.j"), sw_mock.lock().await.policies[0]["retain_releases"].clone());
    let mut sp = sw_j["saved_warm_pool_policies"][0].clone();
    (sp["retain_releases"], sw_j["rebuild"]["policy_written_revisions"]["seed:2:1024"]) = (exp_ret.clone(), json!("stale-r1"));
    sw_j["rebuild"]["pending_policy_specs"] = json!({ "seed:2:1024": sp }); wrj("s.j", &sw_j);
    let (dep_r, dep_m) = rmk(cl_m(&sw_mock, |m| m.target_state = "deprecated").await, "", &p("s.j")).await;
    assert!(dep_r.unwrap_err().to_string().contains("--reconcile-policy-revisions") && dep_m.lock().await.policies[0]["retain_releases"] == exp_ret && rj("s.j")["rebuild"]["temp_policy_restores"]["seed:2:1024"].is_object());
    let (_, rec_m) = rmk(cl_m(&dep_m, |m| m.target_state = "deprecated").await, "--reconcile-policy-revisions", &p("s.j")).await;
    assert!(rec_m.lock().await.policies[0]["retain_releases"] == 1 && rj("s.j")["rebuild"].get("temp_policy_restores").is_none());
}
latest_refresh_and_tag_rollback_fences_preserve_safety {
    let dir = tempfile::tempdir().unwrap();
    let (p, seed_ovr, rj, wrj) = (|n| dir.path().join(n), format!("--extra-rebuilt-spec seed@{H_SEED_OLD}={SEED_OLD_REL}"), |n| rj_p(&dir.path().join(n)), |n, v: &Value| wr_p(&dir.path().join(n), v));
    let (io_d, ep, (tn, to, rt_t)) = (write_io(p("abort_io.json")), |evs: &[String], q: &str| evs.iter().position(|e| e == q).unwrap(), (format!("put_tag:{SEED_NEW_REL}"), format!("put_tag:{SEED_OLD_REL}"), format!("put_tag:{RT_NEW_TWIN_REL}")));
    let (abort_res, abort_mock) = mrun! { |m| m.flags = F_STALL_POOL, &format!("--pool-timeout 0.3s --custom-manual-disk-io-json {io_d}"), &p("abort.json") };
    let ab_evs = abort_mock.lock().await.events.clone();
    assert!(abort_res.unwrap_err().to_string().contains("waiting for replacement warm pools") && !ab_evs.contains(&tn) && ep(&ab_evs, &to) < ep(&ab_evs, "put_policy:seed:2:retain=1"));
    let (retry_res, rm) = rmk(cl_m(&abort_mock, |_| {}).await, &format!("--pool-timeout 0.5s --custom-manual-disk-io-json {io_d}"), &p("abort.json")).await;
    assert!(retry_res.unwrap()["custom_disk_io_seeds"] == json!([]) && !has_pfx(&rm.lock().await.events, "put_policy:code-runtime:"));
    let (cid_c, mut dr_in, sn): (ClusterIdentity, _, _) = (serde_json::from_value(json!({ "id": CID, "name": "a" })).unwrap(), std_mock(), (SEED_NEW_REL, "seed", H_SEED_NEW));
    (dr_in.policies[0]["min_ready_slots"], dr_in.policies[0]["disk_mib"], dr_in.flags) = (json!(0), json!(4096), F_GATE_EN);
    let (mut ap_d, mut mp_d) = (pool_row(sn, (2, 1024, 3), "autoscaler", true), pool_row((RT_NEW_TWIN_REL, "code-runtime", H_RT_NEW), (2, 2048, 3), "manual", true));
    (ap_d["ready_slots"], mp_d["ready_slots"], mp_d["disk_mib"]) = (json!(3), json!(1), json!(4096)); dr_in.pools.extend([ap_d, mp_d]);
    let mut rt_in = clone_mock(&dr_in); rt_in.flags = F_GATE_RT;
    let ((_, dr_m), dr_st) = (rmk(dr_in, "", &p("dr.j")).await, UpgradeStateStore::new(Some(&p("dr.j")), cid_c.clone(), false).unwrap());
    let (dp0, fp0) = (dr_m.lock().await.pools.clone(), |v: &[Value], id: &str| v.iter().find(|x| x["template_release_id"] == id).unwrap().clone());
    let (sd0, sd_uk) = (fp0(&dp0, SEED_NEW_REL), format!("{SEED_NEW_REL}:2:1024"));
    assert!(sd0["enabled"] == false && sd0["target_ready_slots"] == 0 && dr_st.reset().is_err() && rj("dr.j")["rebuild"]["pending_pool_upserts"][&sd_uk]["request"]["target_ready_slots"] == 3);
    let (orig_pu, mut bad_pu, ex_uk) = (rj("dr.j"), rj("dr.j"), format!("{EXTRA_REL}:2:1024"));
    let mut sa_pu = orig_pu.clone(); sa_pu["pending_builds"] = json!([{ "idempotency_key": ID0, "template_name": "seed", "environment": E1, "force": true, "submitted_at": T_L, "job_id": ID29 }]); sa_pu["rebuild"]["temp_policy_restores"] = json!({ "seed:2:1024": sa_pu["saved_warm_pool_policies"][0] }); sa_pu["rebuild"]["policy_written_revisions"] = json!({ "seed:2:1024": "2026-12-07T01:00:10Z" }); wrj("dr.j", &sa_pu);
    let (dep_r, dep_m) = rmk(cl_m(&dr_m, |m| (m.target_state, m.policies[0]["retain_releases"]) = ("deprecated", json!(3))).await, "", &p("dr.j")).await;
    let dep_p = fp0(&dep_m.lock().await.pools, SEED_NEW_REL); assert!(dep_r.is_err() && dep_p["enabled"] == true && dep_p["target_ready_slots"] == 3 && dep_m.lock().await.policies[0]["retain_releases"] == 1 && rj("dr.j")["rebuild"].get("temp_policy_restores").is_none() && rj("dr.j")["pending_builds"].as_array().unwrap().len() == 1 && UpgradeStateStore::new(Some(&p("dr.j")), cid_c.clone(), true).unwrap().reset().is_err());
    let mut un_pu = orig_pu.clone(); un_pu["rebuild"]["pending_pool_upserts"][&sd_uk]["disabled"] = json!(false); wrj("dr.j", &un_pu);
    let (un_r, un_m) = rmk(cl_m(&dep_m, |m| { m.target_state = "deprecated"; m.pools.iter_mut().find(|x| x["template_release_id"] == SEED_NEW_REL).unwrap()["ready_slots"] = json!(3); }).await, "--pool-timeout 0.05s", &p("dr.j")).await;
    assert!(un_r.is_err() && fp0(&un_m.lock().await.pools, SEED_NEW_REL)["enabled"] == true && rj("dr.j")["rebuild"].get("pending_pool_upserts").is_none() && UpgradeStateStore::new(Some(&p("dr.j")), cid_c, true).unwrap().reset().is_ok());
    bad_pu["rebuild"]["pending_pool_upserts"][&ex_uk] = json!({ "request": { "template_name": "worker-app", "vcpu": 2, "memory_mib": 1024 }, "pin_autoscale": false }); wrj("dr.j", &bad_pu);
    assert!(r_err(cl_m(&dr_m, |_| {}).await, "", &p("dr.j")).await.contains("pending pool upsert")); wrj("dr.j", &orig_pu);
    let ((dr_ok, dr_m2), (_, rt_m)) = (rmk(cl_m(&dr_m, |m| m.pools[0]["enabled"] = json!(false)).await, "", &p("dr.j")).await, rmk(rt_in, "", &p("rt.j")).await);
    let (dp, dj) = (dr_m2.lock().await.pools.clone(), rj("dr.j"));
    let (dr_p, rt_p, pins) = (fp0(&dp, SEED_NEW_REL), fp0(&dp, RT_NEW_TWIN_REL), dj["rebuild"]["pinned_autoscale_manual_pool_ids"].as_array().unwrap());
    assert!(dr_ok.is_ok() && dr_p["target_ready_slots"] == 3 && dr_p["disk_mib"] == 4096 && !pins.contains(&rt_p["id"]) && dj["rebuild"].get("pending_pool_upserts").is_none());
    assert!(fp0(&rt_m.lock().await.pools, RT_NEW_TWIN_REL)["enabled"] == false && rj("rt.j")["rebuild"]["pending_pool_upserts"][format!("{RT_NEW_TWIN_REL}:2:2048")]["pin_autoscale"] == false);
    let (rt_ok, rt_m2) = rmk(cl_m(&rt_m, |m| m.pools.iter_mut().find(|x| x["template_release_id"] == RT_OLD_REL && x["vcpu"] == 2).unwrap()["enabled"] = json!(false)).await, "", &p("rt.j")).await;
    let rt2 = fp0(&rt_m2.lock().await.pools, RT_NEW_TWIN_REL); assert!(rt_ok.is_ok() && rt2["enabled"] == true && rt2["target_ready_slots"] == 3 && rj("rt.j")["rebuild"].get("pending_pool_upserts").is_none());
    for (f, intr) in [("partial.json", false), ("sig.json", true)] { let (r, mk) = mrun! { |m| { m.flags = if intr { F_INTR_TAG } else { 0 }; (m.err_counts.1, m.fail_on_tag_call) = (usize::from(intr), (!intr).then_some(2)); }, "", &p(f) }; let evs = &mk.lock().await.events; assert!((!intr || (r.unwrap_err().to_string().contains("interrupted by SIGINT") && evs.iter().filter(|&e| e == &rt_t).count() == 1)) && ep(evs, &tn) < ep(evs, &to) && rj(f)["rebuild"].get("pending_latest_rollbacks").is_none()); }
    let (cache_res, cache_mock) = mrun! { |m| m.flags = F_CACHE_HIT, "", &p("c.j") };
    let (tw_res, _) = mrun! { |m| m.flags = F_TWIN_BUILD | F_UNSPEC, "", &p("tw.j") };
    assert!(tw_res.unwrap()["promoted_latest_tags"]["seed"] == ID29 && cache_res.unwrap_err().to_string().contains("omits execution_metadata") && rj("c.j")["pending_builds"][0]["content_hash"] == H_SEED_OLD);
    let (co_res, co_mock) = rmk(cl_m(&cache_mock, |_| {}).await, &seed_ovr, &p("c.j")).await;
    let (no_ovr, no_ovr_m) = rmk(cl_m(&co_mock, |_| {}).await, "", &p("c.j")).await;
    assert!(co_res.is_ok() && rj("c.j")["pending_builds"].is_null() && co_mock.lock().await.submitted_builds.len() == 1 && no_ovr.is_ok() && no_ovr_m.lock().await.submitted_builds[0].0 == "seed");
    let mut bad_st = rj("c.j"); bad_st["drill_release_ids"] = json!([SEED_OLD_REL]); wrj("c.j", &bad_st); assert!(merr! { |_| (), &seed_ovr, &p("c.j") }.contains("--drill"));
    let ((mut lr, ns), (pr, mp)) = ((std_mock(), (SEED_NEW_REL, "seed", H_SEED_NEW)), (|v, m, s| pol_row("seed", v, m, s, 2), |v, m| pool_row((SEED_NEW_REL, "seed", H_SEED_NEW), (v, m, 0), "manual", false)));
    lr.policies.extend([pr(4, 4096, 0), pr(8, 8192, 1)]); let (mp2, mp4) = (mp(2, 1024), mp(4, 4096));
    let (id2, id4) = (mp2["id"].clone(), mp4["id"].clone()); lr.pools.extend([pool_row(ns, (8, 8192, 1), "autoscaler", true), mp2, mp4]);
    let seed_acts = |v: Value| -> Vec<_> { v["pool_actions"].as_array().unwrap().iter().filter_map(|a| (a["template_name"] == "seed").then_some(a["action"].clone())).collect() };
    let (lr_e, fp) = (r_err(clone_mock(&lr), "--mode latest-refresh", &p("lr.json")).await, |v, m, id: Option<Value>| json!({ "template_release_id": SEED_NEW_REL, "template_name": "seed", "vcpu": v, "memory_mib": m, "disk_mib": 8192, "namespace": "space", "pool_id": id }));
    let mut lr_j = rj("lr.json"); lr_j["fenced_pool_shapes"] = json!([fp(2, 1024, None), fp(4, 4096, None)]); wrj("lr.json", &lr_j); assert!(lr_e.contains("disabled manual") && r_err(clone_mock(&lr), "--mode latest-refresh", &p("lr.json")).await.contains("disabled manual"));
    lr_j["fenced_pool_shapes"] = json!([fp(2, 1024, Some(id2)), fp(4, 4096, Some(id4))]); wrj("lr.json", &lr_j);
    let (((lr_res, lr_mock), (a0, a1)),) = ((rmk(lr, "--mode latest-refresh", &p("lr.json")).await, ("unfence_autoscale_manual", "keep_zero_min_fenced_disabled")),);
    let (r2, m2) = rmk(cl_m(&lr_mock, |m| m.policies[0]["min_ready_slots"] = json!(0)).await, "--mode latest-refresh", &p("lr.json")).await; assert!(seed_acts(lr_res.unwrap()) == [a0, a1, "await_autoscaler"] && seed_acts(r2.unwrap())[0] == a1 && has_pfx(&m2.lock().await.events, "retire_pool:"));
}
}
