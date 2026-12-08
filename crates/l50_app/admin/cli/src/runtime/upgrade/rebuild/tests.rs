use std::{
    path::Path,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use axum::{
    Json, Router,
    extract::{Path as AxumPath, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use clap::{Parser, ValueEnum};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use super::{ExtraRebuiltSpec, RebuildTemplatesModeArg};
use crate::{
    admin_client::{AdminClient, CliError},
    cli::{Cli, Commands, RuntimeCommands, RuntimeUpgradeCommands},
    runtime::tests::{E0, E1, with_server},
};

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

fn rel_row(id: &str, tpl: &str, hash: &str, latest: bool, ts: &str) -> Value {
    json!({ "id": id, "template_name": tpl, "runtime": "fc", "content_hash": hash, "tags": if latest { vec!["latest"] } else { vec![] }, "created_at": ts })
}

fn pool_row(rel: (&str, &str, &str), shape: (u64, u64, u64), owner: &str, enabled: bool) -> Value {
    json!({ "id": Uuid::now_v7().to_string(), "template_release_id": rel.0, "template_name": rel.1, "content_hash": rel.2, "vcpu": shape.0, "memory_mib": shape.1, "disk_mib": 8192, "target_ready_slots": shape.2, "refill_per_tick": 1, "max_warming_slots": 2, "namespace": "space-sandboxes", "enabled": enabled, "encryptable": false, "managed_by": owner, "ready_slots": 0, "created_at": "2026-06-01T00:00:00Z", "updated_at": "2026-12-07T01:00:06Z" })
}

fn pol_row(tpl: &str, vcpu: u64, mem: u64, min_slots: u64, retain: u64) -> Value {
    json!({ "template_name": tpl, "runtime": "fc", "vcpu": vcpu, "memory_mib": mem, "min_ready_slots": min_slots, "max_ready_slots": 4, "refill_per_tick": 1, "max_warming_slots": 2, "retain_releases": retain, "enabled": true, "updated_at": "2026-06-01T00:00:00Z" })
}

fn shape_u64(b: &Value, k: &str) -> (u64, u64, u64) {
    let u = |f| b[f].as_u64().unwrap();
    (u("vcpu"), u("memory_mib"), u(k))
}

#[derive(Default)]
struct MockCluster {
    cluster_id: Option<&'static str>,
    target_state: &'static str,
    releases: Vec<Value>,
    pools: Vec<Value>,
    policies: Vec<Value>,
    events: Vec<String>,
    submitted_builds: Vec<(String, Option<String>, Value)>,
    seed_409_once: bool,
    status_503_once: bool,
    releases_503_after_seed_once: bool,
    stall_rt_build: bool,
    cache_hit_no_new_release: bool,
    stall_pool_ready: bool,
    switch_cluster_on_pool_wait: bool,
    autoscale_seed_policy_io: bool,
    pool_reads: AtomicUsize,
}

impl MockCluster {
    fn standard() -> Self {
        let (bare, t0) = (
            H_EXTRA.strip_prefix("sha256:").unwrap(),
            "2026-06-01T00:00:00Z",
        );
        let h_anc = "sha256:1010101010101010101010101010101010101010101010101010101010101010";
        Self {
            target_state: "allowed",
            releases: vec![
                rel_row(
                    "01900000-0000-7000-8000-000000000100",
                    "seed",
                    h_anc,
                    false,
                    "2026-01-01T00:00:00Z",
                ),
                rel_row(SEED_OLD_REL, "seed", H_SEED_OLD, true, t0),
                rel_row(RT_OLD_REL, "code-runtime", H_RT_OLD, true, t0),
                rel_row(EXTRA_REL, "worker-app", bare, false, "2026-11-01T00:00:00Z"),
            ],
            pools: vec![
                pool_row(
                    (RT_OLD_REL, "code-runtime", H_RT_OLD),
                    (2, 2048, 3),
                    "manual",
                    true,
                ),
                pool_row(
                    (EXTRA_REL, "worker-app", bare),
                    (2, 1024, 1),
                    "manual",
                    true,
                ),
            ],
            policies: vec![pol_row("seed", 2, 1024, 2, 1)],
            ..Self::default()
        }
    }
}

fn write_custom_io(path: &Path) {
    let doc = json!([{ "template_name": "code-runtime", "vcpu": 2, "memory_mib": 2048, "disk_io_max_operations_per_sec": 20000, "disk_io_max_bandwidth_mib_per_sec": 250 }]);
    std::fs::write(path, serde_json::to_vec(&doc).unwrap()).unwrap();
}

async fn get_pools(State(st): State<SharedMock>) -> Json<Vec<Value>> {
    let mut s = st.lock().await;
    let prev_reads = s.pool_reads.fetch_add(1, Ordering::SeqCst);
    let has_seed = s.releases.iter().any(|r| r["id"] == SEED_NEW_REL);
    let seeded = s
        .pools
        .iter()
        .any(|p| p["template_release_id"] == SEED_NEW_REL);
    if s.autoscale_seed_policy_io && has_seed && !seeded {
        s.events.push("autoscale_seed:seed".into());
        let r = pool_row(
            (SEED_NEW_REL, "seed", H_SEED_NEW),
            (2, 1024, 2),
            "autoscaler",
            true,
        );
        s.pools.push(r);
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
    let mut s = st.lock().await;
    let tpl = b["template_name"].as_str().unwrap().to_string();
    let rel_id = b["template_release_id"].as_str().unwrap();
    let req_h = b.get("content_hash").and_then(Value::as_str);
    let stored = s.releases.iter().find(|r| {
        r["id"] == rel_id
            && r["template_name"] == tpl
            && req_h.is_none_or(|h| r["content_hash"] == h)
    });
    let Some(stored) = stored
        .and_then(|r| r["content_hash"].as_str())
        .map(String::from)
    else {
        return (StatusCode::NOT_FOUND, "release mismatch").into_response();
    };
    s.events.push(format!("put_pool:{tpl}"));
    let sh = shape_u64(&b, "target_ready_slots");
    if let Some(ex) = s.pools.iter_mut().find(|p| {
        p["template_release_id"] == rel_id && p["vcpu"] == sh.0 && p["memory_mib"] == sh.1
    }) {
        ex["managed_by"] = json!("manual");
        ex["target_ready_slots"] = json!(sh.2);
        ex["enabled"] = b["enabled"].clone();
        return Json(ex.clone()).into_response();
    }
    let row = pool_row(
        (rel_id, &tpl, &stored),
        sh,
        "manual",
        b["enabled"].as_bool().unwrap(),
    );
    s.pools.push(row.clone());
    Json(row).into_response()
}

async fn put_policy(State(st): State<SharedMock>, Json(b): Json<Value>) -> Json<Value> {
    let mut s = st.lock().await;
    let tpl = b["template_name"].as_str().unwrap().to_string();
    s.events
        .push(format!("put_policy:{tpl}:retain={}", b["retain_releases"]));
    let has_io = b.get("disk_io_max_operations_per_sec").is_some();
    let mut row = b.clone();
    row["runtime"] = json!("fc");
    row["updated_at"] = json!("2026-12-07T01:00:10Z");
    row["disk_io_source"] = if has_io {
        json!("warm_pool")
    } else {
        Value::Null
    };
    if let Some(ex) = s.policies.iter_mut().find(|p| {
        p["template_name"] == tpl && p["vcpu"] == b["vcpu"] && p["memory_mib"] == b["memory_mib"]
    }) {
        *ex = row.clone();
    } else {
        s.policies.push(row.clone());
    }
    let rt_manual = s
        .pools
        .iter()
        .any(|p| p["template_release_id"] == RT_NEW_TWIN_REL && p["managed_by"] == "manual");
    if b["enabled"] == true && has_io && tpl == "code-runtime" && !rt_manual {
        let rel = (RT_NEW_TWIN_REL, "code-runtime", H_RT_NEW);
        let mut seeded = pool_row(rel, shape_u64(&b, "min_ready_slots"), "autoscaler", true);
        seeded["updated_at"] = json!("2026-12-07T01:00:11Z");
        s.pools
            .retain(|p| p["template_release_id"] != RT_NEW_TWIN_REL);
        s.pools.push(seeded);
    }
    Json(row)
}

async fn post_build(
    State(st): State<SharedMock>,
    AxumPath(tpl): AxumPath<String>,
    headers: HeaderMap,
    Json(b): Json<Value>,
) -> Response {
    let mut s = st.lock().await;
    let idem = headers
        .get("Idempotency-Key")
        .and_then(|v| v.to_str().ok())
        .map(String::from);
    s.events.push(format!("post_build:{tpl}"));
    s.submitted_builds.push((tpl.clone(), idem, b));
    let jid = Uuid::now_v7().to_string();
    if tpl == "seed" && std::mem::replace(&mut s.seed_409_once, false) {
        let err = json!({ "code": "conflict", "details": [{ "key": "job_id", "value": jid }] });
        return (StatusCode::CONFLICT, Json(err)).into_response();
    }
    (
        StatusCode::ACCEPTED,
        Json(json!({ "job_id": jid, "template_name": tpl })),
    )
        .into_response()
}

async fn get_build_status(
    State(st): State<SharedMock>,
    AxumPath((tpl, jid)): AxumPath<(String, String)>,
) -> Response {
    let mut s = st.lock().await;
    if std::mem::replace(&mut s.status_503_once, false) {
        return (StatusCode::SERVICE_UNAVAILABLE, "outage").into_response();
    }
    if tpl == "code-runtime" && s.stall_rt_build {
        return Json(json!({ "job_id": jid, "template_name": tpl, "state": "running" }))
            .into_response();
    }
    let (rel_id, nh, ts) = if tpl == "seed" {
        (SEED_NEW_REL, H_SEED_NEW, "2026-12-07T01:00:01Z")
    } else {
        (RT_NEW_TWIN_REL, H_RT_NEW, "2026-12-07T01:00:02Z")
    };
    let hit = tpl == "seed" && s.cache_hit_no_new_release;
    if !hit && !s.releases.iter().any(|r| r["id"] == rel_id) {
        s.releases.push(rel_row(rel_id, &tpl, nh, false, ts));
    }
    let hash = if hit { H_SEED_OLD } else { nh };
    Json(json!({ "job_id": jid, "template_name": tpl, "state": "succeeded", "content_hash": hash }))
        .into_response()
}

async fn put_tag(
    State(st): State<SharedMock>,
    AxumPath(id): AxumPath<String>,
    Json(b): Json<Value>,
) -> Response {
    assert_eq!(b["tag"], "latest");
    st.lock().await.events.push(format!("put_tag:{id}"));
    if id == RT_NEW_TWIN_REL {
        let msg = json!({ "message": format!("not original; tag its original release {RT_NEW_ORIG_REL}") });
        return (StatusCode::CONFLICT, Json(msg)).into_response();
    }
    Json(json!({ "id": id })).into_response()
}

fn mock_router(state: SharedMock) -> Router {
    let envs = |target: &'static str| {
        let row = |e, st| json!({ "environment_ref": e, "state": st, "memory_retired": false });
        json!({ "generation": 7, "default_environment_ref": E0, "legacy_unbound_allowed": false, "environments": [row(E0, "allowed"), row(E1, target)] })
    };
    let api = Router::new()
        .route("/cluster", get(|State(st): State<SharedMock>| async move { Json(json!({ "id": st.lock().await.cluster_id.unwrap_or("01900000-0000-7000-8000-00000000c1a0"), "name": "alpha" })) }))
        .route("/runtime-environments", get(move |State(st): State<SharedMock>| async move { Json(envs(st.lock().await.target_state)) }))
        .route("/warm-pool-policy-capabilities", get(|| async { Json(json!({ "disk_io": { "max_operations_per_sec": 25000, "max_bandwidth_mib_per_sec": 300 } })) }))
        .route("/template-releases", get(|State(st): State<SharedMock>| async move {
            let mut s = st.lock().await;
            if s.releases.iter().any(|r| r["id"] == SEED_NEW_REL) && std::mem::replace(&mut s.releases_503_after_seed_once, false) {
                return (StatusCode::SERVICE_UNAVAILABLE, "transient").into_response();
            }
            Json(s.releases.clone()).into_response()
        }))
        .route("/warm-pools", get(get_pools).put(put_pool))
        .route("/warm-pool-policies", get(|State(st): State<SharedMock>| async move { Json(st.lock().await.policies.clone()) }).put(put_policy))
        .route("/system-templates/{template}/builds", post(post_build))
        .route("/templates/{template}/builds/{job_id}", get(get_build_status))
        .route("/template-releases/{release_id}/tag", put(put_tag));
    Router::new().nest("/admin/api/v1", api).with_state(state)
}

async fn run_mock(
    mock: MockCluster,
    extra: &str,
    sf: &Path,
) -> (Result<Value, CliError>, SharedMock) {
    let raw = format!(
        "space-admin-cli runtime upgrade rebuild-templates --environment {E1} --json --state-file {} {extra}",
        sf.display()
    );
    let Commands::Runtime {
        command:
            RuntimeCommands::Upgrade {
                command: RuntimeUpgradeCommands::RebuildTemplates(args),
            },
    } = Cli::try_parse_from(raw.split_whitespace()).unwrap().command
    else {
        unreachable!()
    };
    let shared = Arc::new(Mutex::new(mock));
    let (clone, mut slot) = (Arc::clone(&shared), None);
    let out = &mut slot;
    with_server(mock_router(shared), |c: AdminClient| async move {
        *out = Some(c.upgrade_rebuild_templates(args).await);
    })
    .await;
    (
        slot.unwrap().map(|s| serde_json::from_str(&s).unwrap()),
        clone,
    )
}

fn event_pos(events: &[String], needle: &str) -> usize {
    events.iter().position(|e| e == needle).unwrap()
}

#[test]
fn rebuild_cli_and_spec_parsing_contracts() {
    for &m in RebuildTemplatesModeArg::value_variants() {
        let parsed = RebuildTemplatesModeArg::from_str(&m.to_string(), false).unwrap();
        assert_eq!(parsed, m);
    }
    let _ = RebuildTemplatesModeArg::from_str("bogus", false).unwrap_err();
    let bare = H_EXTRA.strip_prefix("sha256:").unwrap();
    let exp_id = Some(Uuid::parse_str(EXTRA_REL).unwrap());
    for d in [
        format!("@{H_EXTRA}"),
        format!(":{H_EXTRA}"),
        format!(":{bare}"),
    ] {
        let p = ExtraRebuiltSpec::from_str(&format!("worker-app{d}={EXTRA_REL}")).unwrap();
        assert_eq!(
            (p.template_name.as_str(), p.release_id),
            ("worker-app", exp_id)
        );
    }
    for bad in [
        "no-delim",
        "worker-app@not-hex",
        "worker-app@sha256:abcd=bad",
    ] {
        let _ = ExtraRebuiltSpec::from_str(bad).unwrap_err();
    }
}

#[tokio::test]
async fn dry_run_validates_target_and_previews_without_mutations() {
    let dir = tempfile::tempdir().unwrap();
    let sf = dir.path().join("state.json");

    let mut blk = MockCluster::standard();
    blk.target_state = "blocked";
    let (res, _) = run_mock(blk, "--dry-run", &sf).await;
    assert!(matches!(res.unwrap_err(), CliError::Argument(m) if m.contains("does not execute")));

    let extra = format!("--dry-run --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}");
    let (res, mock) = run_mock(MockCluster::standard(), &extra, &sf).await;
    let out = res.unwrap();
    assert_eq!(out["dry_run"], true);
    assert_eq!(out["policy_guards"][0]["guarded_retain_releases"], 2);
    assert!(!sf.exists());
    assert!(mock.lock().await.events.is_empty());
}

#[tokio::test]
async fn guest_kernel_rebuild_stages_pools_preserves_custom_disk_io_and_restores_policies() {
    let dir = tempfile::tempdir().unwrap();
    let sf = dir.path().join("state.json");
    let io_path = dir.path().join("disk_io.json");
    write_custom_io(&io_path);
    let extra = format!(
        "--custom-manual-disk-io-json {} --extra-rebuilt-spec worker-app@{H_EXTRA}={EXTRA_REL}",
        io_path.display()
    );
    let mut mock = MockCluster::standard();
    mock.policies[0]["disk_io_source"] = json!("warm_pool");
    mock.policies[0]["disk_io_max_operations_per_sec"] = json!(15000);
    mock.policies[0]["disk_io_max_bandwidth_mib_per_sec"] = json!(200);
    mock.autoscale_seed_policy_io = true;
    mock.seed_409_once = true;
    mock.status_503_once = true;
    let (res, shared) = run_mock(mock, &extra, &sf).await;
    let report = res.unwrap();

    let tags =
        json!({ "seed": SEED_NEW_REL, "code-runtime": RT_NEW_ORIG_REL, "worker-app": EXTRA_REL });
    assert_eq!(report["promoted_latest_tags"], tags);
    assert_eq!(report["custom_disk_io_seeds"][0], "code-runtime:2:2048");

    let g = shared.lock().await;
    let pos = |n| event_pos(&g.events, n);
    assert!(pos("put_policy:seed:retain=2") < pos("post_build:seed"));
    assert!(pos("autoscale_seed:seed") < pos("put_pool:seed"));
    assert!(g.events.iter().any(|e| e == "put_pool:worker-app"));
    assert_eq!(g.submitted_builds.len(), 2);
    assert!(g.submitted_builds[0].1.is_some());
    let exp_base = format!("seed@{H_SEED_NEW}");
    assert_eq!(g.submitted_builds[1].2["base"], exp_base);
    assert_eq!(g.policies[0]["retain_releases"], 1);
    assert_eq!(g.policies[1]["enabled"], false);

    let saved_sf: Value = serde_json::from_slice(&std::fs::read(&sf).unwrap()).unwrap();
    let rb = &saved_sf["rebuild"];
    assert_eq!(rb["completed"], true);
    assert!(rb.get("temp_policy_restores").is_none());
    assert!(rb["pinned_autoscale_manual_pool_ids"][0].is_string());
}

#[tokio::test]
async fn abort_and_latest_refresh_fences_preserve_rollback_safety() {
    let dir = tempfile::tempdir().unwrap();
    let p = |n| dir.path().join(n);
    let rj = |n| serde_json::from_slice::<Value>(&std::fs::read(p(n)).unwrap()).unwrap();

    let mut rel_fail = MockCluster::standard();
    rel_fail.releases_503_after_seed_once = true;
    let (rf_res, _) = run_mock(rel_fail, "", &p("stall.json")).await;
    let _ = rf_res.unwrap_err();
    assert!(rj("stall.json")["rebuild"]["pending_build_jobs"]["seed"].is_object());

    let t1 = "2026-12-07T01:00:01Z";
    let seed_new = rel_row(SEED_NEW_REL, "seed", H_SEED_NEW, false, t1);
    let mut stall = MockCluster::standard();
    stall.releases.push(seed_new.clone());
    stall.stall_rt_build = true;
    let (res, stall_mock) = run_mock(stall, "--build-timeout 0.02s", &p("stall.json")).await;
    let _ = res.unwrap_err();
    assert_eq!(stall_mock.lock().await.submitted_builds.len(), 1);
    let saved = rj("stall.json");
    assert!(saved["rebuild"]["pending_build_jobs"]["code-runtime"].is_object());
    assert_eq!(
        saved["rebuild"]["temp_policy_restores"]["seed:2:1024"]["retain_releases"],
        1
    );
    assert_eq!(stall_mock.lock().await.policies[0]["retain_releases"], 3);
    let mut resume = MockCluster::standard();
    resume.releases.push(seed_new);
    let (res2, resume_mock) = run_mock(resume, "", &p("stall.json")).await;
    let _ = res2.unwrap();
    assert!(resume_mock.lock().await.submitted_builds.is_empty());

    let mut sw = MockCluster::standard();
    sw.stall_pool_ready = true;
    sw.switch_cluster_on_pool_wait = true;
    let (res, sw_mock) = run_mock(sw, "--pool-timeout 0.02s", &p("sw.json")).await;
    assert!(res.unwrap_err().to_string().contains("belongs to cluster"));
    let sw_evs = &sw_mock.lock().await.events;
    assert!(!sw_evs.iter().any(|e| e.starts_with("put_tag:")));
    assert!(rj("sw.json")["rebuild"]["temp_policy_restores"]["seed:2:1024"].is_object());

    let io_path = p("abort_io.json");
    write_custom_io(&io_path);
    let io_arg = format!(
        "--pool-timeout 0.02s --custom-manual-disk-io-json {}",
        io_path.display()
    );
    let mut abort = MockCluster::standard();
    abort.stall_pool_ready = true;
    let (_, abort_mock) = run_mock(abort, &io_arg, &p("abort.json")).await;
    let abort_snap = abort_mock.lock().await;
    let evs = &abort_snap.events;
    let restore_pos = evs
        .iter()
        .rposition(|e| e == "put_policy:seed:retain=1")
        .unwrap();
    assert!(event_pos(evs, &format!("put_tag:{SEED_OLD_REL}")) < restore_pos);
    let abort_retry = MockCluster {
        releases: abort_snap.releases.clone(),
        pools: abort_snap.pools.clone(),
        policies: abort_snap.policies.clone(),
        ..MockCluster::standard()
    };
    drop(abort_snap);
    let (retry_res, retry_mock) = run_mock(abort_retry, &io_arg, &p("abort.json")).await;
    assert_eq!(retry_res.unwrap()["custom_disk_io_seeds"], json!([]));
    let retry_evs = &retry_mock.lock().await.events;
    assert!(
        !retry_evs
            .iter()
            .any(|e| e.starts_with("put_policy:code-runtime:"))
    );

    let mut cache = MockCluster::standard();
    cache.cache_hit_no_new_release = true;
    let err = run_mock(cache, "", &p("cache.json")).await.0.unwrap_err();
    assert!(err.to_string().contains("omits execution_metadata"));

    let mut lr = MockCluster::standard();
    lr.policies.extend([
        pol_row("seed", 4, 4096, 0, 2),
        pol_row("seed", 8, 8192, 1, 2),
    ]);
    let ns = (SEED_NEW_REL, "seed", H_SEED_NEW);
    lr.pools
        .push(pool_row(ns, (8, 8192, 1), "autoscaler", true));
    lr.pools
        .extend([(2, 1024), (4, 4096)].map(|(v, m)| pool_row(ns, (v, m, 0), "manual", false)));
    let (lr_res, _) = run_mock(lr, "--mode latest-refresh", &p("lr.json")).await;
    let lr_out = lr_res.unwrap();
    let seed_acts: Vec<_> = lr_out["pool_actions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|a| a["template_name"] == "seed")
        .map(|a| a["action"].as_str().unwrap())
        .collect();
    let exp = [
        "unfence_autoscale_manual",
        "keep_zero_min_fenced_disabled",
        "await_autoscaler",
    ];
    assert_eq!(seed_acts, exp);
}
