#![cfg(unix)]

use std::{
    collections::{BTreeMap, BTreeSet},
    os::unix::fs::PermissionsExt as _,
    sync::Arc,
};

use axum::{
    Json, Router,
    body::to_bytes,
    extract::{Request, State},
    http::{
        Method, StatusCode,
        header::{ALLOW, IF_MATCH},
    },
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::{
    super::{
        PolicyEnvironmentState::{Allowed, Deprecated},
        SavedPolicySnapshot, StateFileError, UpgradePolicy, UpgradeStateStore,
        tests::*,
    },
    plan::*,
    plan_tests::*,
    pools::*,
    report::{
        RollbackOutcome::{Applied, Blocked, Planned, Unchanged},
        RollbackReport, TagRollbackEntry, WarmPoolPolicyRollbackEntry, WarmPoolRollbackEntry,
    },
    warn_policy_only_untagged_pools,
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, AdminClient, CliError, WarmPoolConfigResponse},
    runtime::tests::{E0, E1, with_server},
};

const CAMP_DONE: &str = "01900000-0000-7000-8000-00000000ca03";
const POOL_TWIN: &str = "01900000-0000-7000-8000-00000000f003";
const CAMP_RACED: &str = "01900000-0000-7000-8000-00000000ca04";
const CAMP_MEM: &str = "01900000-0000-7000-8000-00000000ca05";

fn policy_row(vcpu: u32, memory_mib: u32, min: u32, max: u32, retain: u32, dirty: bool) -> Value {
    let (d, o, b, en) = if dirty {
        (json!(8192), json!(5000), json!(250), false)
    } else {
        (Value::Null, Value::Null, Value::Null, true)
    };
    json!({ "template_name": "seed", "vcpu": vcpu, "memory_mib": memory_mib, "disk_mib": d, "min_ready_slots": min, "max_ready_slots": max, "refill_per_tick": min, "max_warming_slots": max / 2, "retain_releases": retain, "disk_io_max_operations_per_sec": o, "disk_io_max_bandwidth_mib_per_sec": b, "enabled": en })
}

fn sf<'a>(cmd: &'a str, path: &'a str) -> Vec<&'a str> {
    let mut out = ws(cmd);
    out.extend(["--state-file", path]);
    out
}

#[derive(Default)]
struct RollbackMock {
    cluster: (&'static str, &'static str),
    flip_cluster_after_campaigns: bool,
    bump_gen_on_first_write: bool,
    e1_has_sandboxes: bool,
    pools_501: bool,
    retire_405: (bool, bool),
    probe_posts: usize,
    missing_temp_tag_404: bool,
    stale_tag_refresh_412: bool,
    fail_first_retire: bool,
    require_early_policy_disabled: bool,
    reenable_pool_on_abort: Option<&'static str>,
    spawn_pool_on_abort: Option<Value>,
    policy_gen: u64,
    default_env: Option<String>,
    legacy_unbound: Option<bool>,
    envs: BTreeMap<String, (String, bool)>,
    campaigns: Vec<CampRow>,
    race_abort_id: Option<String>,
    releases: Vec<(String, &'static str, String, Vec<String>)>,
    pools: Vec<Value>,
    pool_policies: Vec<Value>,
    mutations: Vec<(String, Value)>,
}

fn base_mock() -> RollbackMock {
    RollbackMock {
        cluster: (CLUSTER_A, "alpha-cluster"),
        policy_gen: 3,
        default_env: Some(E1.into()),
        legacy_unbound: Some(false),
        envs: BTreeMap::from([(E1.into(), ("allowed".into(), false))]),
        ..RollbackMock::default()
    }
}

type Shared = Arc<Mutex<RollbackMock>>;
fn j(v: Value) -> Response {
    Json(v).into_response()
}
fn err_resp(status: StatusCode, msg: impl Into<String>) -> Response {
    (status, Json(json!({ "error": msg.into() }))).into_response()
}

async fn handle_admin(State(s): State<Shared>, req: Request) -> Response {
    let (method, full_path) = (req.method().clone(), req.uri().path().to_owned());
    let im = req
        .headers()
        .get(IF_MATCH)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let raw = to_bytes(req.into_body(), 1024 * 1024).await.unwrap();
    let body: Value = serde_json::from_slice(&raw).unwrap_or(Value::Null);
    let path = full_path.strip_prefix(ADMIN_API_PREFIX).unwrap();
    let mut g = s.lock().await;
    if method == Method::GET {
        return match path {
            "/cluster" => j(json!({ "id": g.cluster.0, "name": g.cluster.1 })),
            "/runtime-upgrade-campaigns" => {
                if std::mem::replace(&mut g.flip_cluster_after_campaigns, false) {
                    g.cluster = (CLUSTER_B, "beta");
                }
                let list: Vec<_> = g.campaigns.iter().map(camp_json).collect();
                j(json!({ "campaigns": list, "next_after": null }))
            }
            p if p.starts_with("/runtime-upgrade-campaigns/") => {
                let id = p.trim_start_matches("/runtime-upgrade-campaigns/");
                g.campaigns.iter().find(|c| c.0 == id).map_or_else(
                    || err_resp(StatusCode::NOT_FOUND, "404"),
                    |c| j(camp_json(c)),
                )
            }
            "/runtime-environments" => {
                let envs: Vec<_> = g.envs.iter().map(|(k, (st, m))| json!({ "environment_ref": k, "state": st, "memory_retired": m })).collect();
                j(
                    json!({ "generation": g.policy_gen, "default_environment_ref": g.default_env, "legacy_unbound_allowed": g.legacy_unbound, "environments": envs }),
                )
            }
            "/template-releases" => j(json!(g.releases.iter().map(rel_json).collect::<Vec<_>>())),
            "/warm-pools" if g.pools_501 => err_resp(StatusCode::NOT_IMPLEMENTED, "direct"),
            "/warm-pools" => j(json!(g.pools)),
            p if p.starts_with("/warm-pools/") => {
                let allow = if g.retire_405.0 {
                    "DELETE"
                } else {
                    "DELETE,POST"
                };
                if g.retire_405.1 {
                    StatusCode::METHOD_NOT_ALLOWED.into_response()
                } else {
                    (StatusCode::METHOD_NOT_ALLOWED, [(ALLOW, allow)], "").into_response()
                }
            }
            "/warm-pool-policies" => j(json!(g.pool_policies)),
            other => panic!("unexpected GET {other}"),
        };
    }
    if method == Method::POST && path.starts_with("/warm-pools/") && path.ends_with(":probe") {
        g.probe_posts += 1;
        return match g.retire_405 {
            (true, false) => err_resp(StatusCode::METHOD_NOT_ALLOWED, "probe"),
            (true, true) => err_resp(StatusCode::NOT_FOUND, "gateway route not found"),
            (false, _) => err_resp(
                StatusCode::NOT_FOUND,
                "unknown warm-pool action \"probe\"; expected retire",
            ),
        };
    }
    if path.starts_with("/runtime-environments") {
        if std::mem::replace(&mut g.bump_gen_on_first_write, false) {
            g.policy_gen += 1;
        }
        if im.as_deref() != Some(&g.policy_gen.to_string()) {
            return err_resp(StatusCode::PRECONDITION_FAILED, "stale generation");
        }
    }
    let sfx = im.map_or_else(String::new, |v| format!(" @{v}"));
    g.mutations
        .push((format!("{method} {path}{sfx}"), body.clone()));
    if method == Method::POST
        && let Some(id) = path
            .strip_prefix("/runtime-upgrade-campaigns/")
            .and_then(|s| s.strip_suffix(":abort"))
    {
        if g.race_abort_id.as_deref() == Some(id) {
            if let Some(c) = g.campaigns.iter_mut().find(|c| c.0 == id) {
                c.4 = "completed".into();
            }
            return err_resp(StatusCode::CONFLICT, "already completed");
        }
        let Some(c) = g.campaigns.iter_mut().find(|c| c.0 == id) else {
            return err_resp(StatusCode::NOT_FOUND, "missing");
        };
        if matches!(c.4.as_str(), "completed" | "aborted") {
            return err_resp(StatusCode::CONFLICT, "finished");
        }
        c.4 = "aborted".into();
        if let Some(pid) = g.reenable_pool_on_abort.take()
            && let Some(p) = g.pools.iter_mut().find(|p| p["id"] == pid)
        {
            (p["enabled"], p["target_ready_slots"]) = (Value::Bool(true), json!(4));
        }
        if let Some(sp) = g.spawn_pool_on_abort.take() {
            g.pools.push(sp);
        }
        return j(json!({ "draining": 2 }));
    }
    if method == Method::PUT
        && let Some(s) = path.strip_prefix("/runtime-environments/")
    {
        if s == "default" {
            let env = body["environment_ref"].as_str().unwrap().to_owned();
            if g.envs
                .get(&env)
                .is_some_and(|(st, m)| st == "blocked" || *m)
            {
                return err_resp(StatusCode::CONFLICT, "blocked or memory_retired");
            }
            g.default_env = Some(env.clone());
            g.envs.insert(env, ("allowed".into(), false));
        } else if let Some(env) = s.strip_suffix("/state") {
            let (next, strand) = (
                body["state"].as_str().unwrap().to_owned(),
                body["strand"] == true,
            );
            let cur_mem = g.envs.get(env).is_some_and(|(_, m)| *m);
            if (g.default_env.is_none() && next == "blocked")
                || (g.default_env.as_deref() == Some(env) && next != "allowed")
                || (next == "allowed" && cur_mem)
            {
                return err_resp(StatusCode::CONFLICT, "invalid transition");
            }
            if next == "blocked" && env == E1 {
                let tagged = g
                    .releases
                    .iter()
                    .any(|r| r.0 == REL_E1 && r.3.iter().any(|t| !t.starts_with("sha256:")));
                let pooled = g.pools.iter().any(|p| {
                    matches!(
                        p["id"].as_str(),
                        Some(POOL_E1 | POOL_TWIN_E1 | POOL_RACE_E1)
                    ) && p["enabled"] == true
                });
                if tagged || pooled || (g.e1_has_sandboxes && !strand) {
                    return err_resp(StatusCode::CONFLICT, "E1 in use");
                }
            }
            g.envs.insert(env.to_owned(), (next, cur_mem));
        } else if let Some(env) = s.strip_suffix("/memory") {
            if g.envs.get(env).map(|(st, _)| st.as_str()) != Some("deprecated") {
                return err_resp(StatusCode::CONFLICT, "requires deprecated");
            }
            g.envs.insert(
                env.to_owned(),
                ("deprecated".into(), body["action"] == "retire"),
            );
        } else {
            panic!("unexpected PUT {path}");
        }
        g.policy_gen += 1;
        return j(json!({ "generation": g.policy_gen }));
    }
    if let Some(s) = path.strip_prefix("/template-releases/") {
        if method == Method::PUT
            && let Some(id) = s.strip_suffix("/tag")
        {
            if id == REL_TWIN {
                return err_resp(
                    StatusCode::CONFLICT,
                    format!("twin; tag its original release {REL_ORIG}."),
                );
            }
            let tag = body["tag"].as_str().unwrap().to_owned();
            let tpl = g.releases.iter().find(|r| r.0 == id).unwrap().1;
            let cur = g
                .releases
                .iter()
                .find(|r| r.1 == tpl && r.3.contains(&tag))
                .map(|r| r.0.as_str());
            if g.stale_tag_refresh_412
                && body
                    .get("expected_current_release_id")
                    .and_then(Value::as_str)
                    == Some(id)
            {
                return err_resp(StatusCode::PRECONDITION_FAILED, "concurrent tag move");
            }
            if let Some(exp) = body.get("expected_current_release_id")
                && exp.as_str() != cur
            {
                return err_resp(StatusCode::PRECONDITION_FAILED, "stale tag holder");
            }
            for r in &mut g.releases {
                if r.1 == tpl {
                    r.3.retain(|t| t != &tag);
                }
                if r.0 == id {
                    r.3.push(tag.clone());
                }
            }
            return j(json!({ "id": id }));
        }
        if method == Method::DELETE
            && let Some((id, tag)) = s.split_once("/tags/")
        {
            for r in g.releases.iter_mut().filter(|r| r.0 == id) {
                r.3.retain(|t| t != tag);
            }
            return if std::mem::replace(&mut g.missing_temp_tag_404, false) {
                err_resp(StatusCode::NOT_FOUND, "tag already deleted")
            } else {
                StatusCode::NO_CONTENT.into_response()
            };
        }
    }
    if method == Method::PUT && path == "/warm-pools" {
        assert_ne!(g.default_env.as_deref(), Some(E1));
        let (rel_id, vcpu, mem) = (
            body["template_release_id"].as_str().unwrap(),
            &body["vcpu"],
            &body["memory_mib"],
        );
        let mut returned = None;
        for p in &mut g.pools {
            if (&p["vcpu"], &p["memory_mib"]) == (vcpu, mem)
                && (p["template_release_id"] == rel_id
                    || (rel_id == REL_ORIG && p["template_release_id"] == REL_TWIN))
            {
                if body["reset_disk_to_template_default"] == true {
                    p["disk_mib"] = Value::Null;
                }
                (p["target_ready_slots"], p["enabled"], p["managed_by"]) = (
                    body["target_ready_slots"].clone(),
                    body["enabled"].clone(),
                    json!("manual"),
                );
                if p["template_release_id"] == rel_id || returned.is_none() {
                    returned = Some(p.clone());
                }
            }
        }
        let resp = match returned {
            Some(p) => p,
            None => {
                let mut c = pool_row(
                    "01900000-0000-7000-8000-000000000099",
                    rel_id,
                    HASH_E1,
                    body["target_ready_slots"].as_u64().unwrap() as u32,
                    body["enabled"] == true,
                );
                (c["vcpu"], c["memory_mib"]) = (vcpu.clone(), mem.clone());
                g.pools.push(c.clone());
                c
            }
        };
        return j(resp);
    }
    if method == Method::POST
        && let Some(id) = path
            .strip_prefix("/warm-pools/")
            .and_then(|s| s.strip_suffix(":retire"))
    {
        if g.require_early_policy_disabled && g.pool_policies[0]["enabled"] == true {
            return err_resp(StatusCode::CONFLICT, "early policy still enabled");
        }
        if std::mem::replace(&mut g.fail_first_retire, false) {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "transient retire error");
        }
        let Some(p) = g.pools.iter_mut().find(|p| p["id"] == id) else {
            return err_resp(StatusCode::NOT_FOUND, "not found");
        };
        (p["enabled"], p["target_ready_slots"]) = (Value::Bool(false), json!(0));
        return j(p.clone());
    }
    if method == Method::PUT && path == "/warm-pool-policies" {
        for p in &mut g.pool_policies {
            if (&p["template_name"], &p["vcpu"], &p["memory_mib"])
                == (&body["template_name"], &body["vcpu"], &body["memory_mib"])
            {
                if body["reset_disk_to_template_default"] == true {
                    p["disk_mib"] = Value::Null;
                }
                if body["reset_disk_io_to_default"] == true {
                    (
                        p["disk_io_max_operations_per_sec"],
                        p["disk_io_max_bandwidth_mib_per_sec"],
                    ) = (Value::Null, Value::Null);
                }
                (p["retain_releases"], p["enabled"]) =
                    (body["retain_releases"].clone(), body["enabled"].clone());
            }
        }
        return j(json!({ "ok": true }));
    }
    panic!("unexpected {method} {path}");
}

async fn assert_api_status(c: &AdminClient, args: &[&str], expected: u16) {
    assert!(matches!(run_err(c, args).await, CliError::Api { status, .. } if status == expected));
}

#[tokio::test]
async fn rollback_guards_bootstrap_and_concurrency_fences() {
    let dir = tempfile::tempdir().unwrap();
    let sub = dir.path().join("with space");
    std::fs::create_dir(&sub).unwrap();
    std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(0o700)).unwrap();
    let state_path = sub.join("guards.json");
    let mock = Arc::new(Mutex::new(base_mock()));
    with_server(
        Router::new()
            .fallback(handle_admin)
            .with_state(Arc::clone(&mock)),
        |client| async move {
            let f = state_path.to_str().unwrap();
            run_arg_err(&client, &sf("rollback", f)).await;
            let mut st = new_state();
            st.target_environment = Some(env_ref(E1));
            save_state(&state_path, &st);
            assert!(matches!(
                run_err(&client, &sf(&format!("rollback --target {E2}"), f)).await,
                CliError::StateFile(StateFileError::TargetMismatch { .. })
            ));
            for d in [E0, E1] {
                run_arg_err(&client, &sf(&format!("rollback --default {d}"), f)).await;
            }
            {
                let store = UpgradeStateStore::new(Some(&state_path), cluster_a(), false).unwrap();
                let held = store.lock_for_capture().unwrap();
                assert!(matches!(
                    run_err(&client, &sf("rollback", f)).await,
                    CliError::StateFile(StateFileError::Locked { .. })
                ));
                let _ = run_ok(&client, &sf("rollback --dry-run", f)).await;
                drop(held);
            }
            st.baseline_policy = Some(snap(Some(E0), false, &[(E0, Allowed, false)]));
            save_state(&state_path, &st);
            for d in [E0, E2] {
                run_arg_err(&client, &sf(&format!("rollback --default {d}"), f)).await;
            }
            (st.baseline_policy, st.saved_warm_pools) =
                (None, vec![saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4)]);
            save_state(&state_path, &st);
            run_arg_err(&client, &sf("rollback", f)).await;
            let mut boot = new_state();
            boot.baseline_policy = Some(SavedPolicySnapshot {
                generation: 0,
                ..snap(None, true, &[(E0, Deprecated, false)])
            });
            save_state(&state_path, &boot);
            {
                let mut g = mock.lock().await;
                g.pools_501 = true;
                for (e, s) in [(E0, "blocked"), (E1, "deprecated"), (E2, "blocked")] {
                    g.envs.insert(e.into(), (s.into(), true));
                }
                g.campaigns
                    .push(camp(CAMP_E1, "sandboxes", E1, E2, "rolling"));
            }
            let cmd = format!("rollback --target {E1} --default {E0}");
            for bad in ["rollback", &format!("rollback --target {E1}")] {
                run_arg_err(&client, &sf(bad, f)).await;
            }
            let warn_cmd =
                format!("rollback --dry-run --default {E0} --abort-campaign {CAMP_E1} --json");
            assert!(run_json(&client, &sf(&warn_cmd, f)).await["warnings"][0].is_string());
            mock.lock().await.flip_cluster_after_campaigns = true;
            assert!(matches!(
                run_err(&client, &sf(&cmd, f)).await,
                CliError::StateFile(StateFileError::ClusterMismatch { .. })
            ));
            assert!(mock.lock().await.mutations.is_empty());
            {
                let mut g = mock.lock().await;
                g.cluster = (CLUSTER_A, "alpha-cluster");
                g.bump_gen_on_first_write = true;
            }
            assert_api_status(&client, &sf(&cmd, f), 412).await;
            let out = run_ok(&client, &sf(&cmd, f)).await;
            assert!(
                out.contains("Runtime upgrade rollback: COMPLETED")
                    && out.contains("legacy_unbound_allowed")
            );
            let envs = mock.lock().await.envs.clone();
            for (e, exp) in [
                (E0, ("allowed", false)),
                (E1, ("blocked", true)),
                (E2, ("blocked", true)),
            ] {
                assert_eq!(envs.get(e), Some(&(exp.0.into(), exp.1)));
            }
            {
                let mut g = mock.lock().await;
                g.default_env = None;
                g.campaigns.clear();
                g.envs.extend([
                    (E0.into(), ("deprecated".into(), false)),
                    (E1.into(), ("allowed".into(), false)),
                ]);
                g.mutations.clear();
            }
            run_arg_err(&client, &sf(&cmd, f)).await;
            let no_def = run_json(&client, &sf(&format!("rollback --target {E1} --json"), f)).await;
            assert_eq!(no_def["policy"]["outcome"], "unchanged");
        },
    )
    .await;
}

#[tokio::test]
async fn rollback_dry_run_executes_causally_repairs_cascades_and_is_idempotent() {
    let dir = tempfile::tempdir().unwrap();
    let state_path = dir.path().join("rollback.json");
    let sha_orig = format!("sha256:{HASH_ORIG}");
    let mut saved = new_state();
    saved.target_environment = Some(env_ref(E1));
    saved.baseline_policy = Some(snap(
        Some(E0),
        false,
        &[(E0, Allowed, false), (E2, Deprecated, true)],
    ));
    saved.campaign_ids = vec![uid(CAMP_DONE)];
    saved.saved_template_tags = vec![saved_tag("latest", REL_TWIN)];
    saved.temporary_template_tags = vec![
        saved_tag("drill-canary", REL_E1),
        saved_tag("drill-retain-guard-1", REL_ORIG),
    ];
    saved.created_warm_pool_ids = vec![uid(POOL_E1)];
    saved.saved_warm_pools = vec![
        saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4),
        saved_pool(POOL_TWIN, REL_TWIN, &sha_orig, 2),
    ];
    saved.saved_warm_pool_policies = vec![saved_policy(2, 2048, 2, 8), saved_policy(4, 4096, 1, 4)];
    saved.saved_warm_pool_policies[0].enabled = false;
    save_state(&state_path, &saved);
    let mut m = base_mock();
    (
        m.policy_gen,
        m.e1_has_sandboxes,
        m.missing_temp_tag_404,
        m.fail_first_retire,
        m.require_early_policy_disabled,
    ) = (7, true, true, true, true);
    m.reenable_pool_on_abort = Some(POOL_E1);
    m.envs.extend([
        (E0.into(), ("blocked".into(), true)),
        (E2.into(), ("allowed".into(), false)),
    ]);
    m.campaigns = vec![
        camp(CAMP_E1, "templates", E0, E1, "canary"),
        camp(CAMP_E2, "sandboxes", E0, E2, "rolling"),
        camp(CAMP_DONE, "templates", E0, E1, "completed"),
        camp(CAMP_RACED, "sandboxes", E0, E1, "paused"),
        camp(CAMP_MEM, "sandbox_memory_drops", E2, E0, "rolling"),
    ];
    m.race_abort_id = Some(CAMP_RACED.into());
    m.spawn_pool_on_abort = Some(pool_row(POOL_RACE_E1, REL_TWIN_E1, HASH_ORIG, 4, true));
    let sha_e1 = format!("sha256:{HASH_E1}");
    m.releases = vec![
        rel(REL_ORIG, HASH_ORIG, &["drill-retain-guard-1", &sha_orig]),
        rel(REL_TWIN, &sha_orig, &[]),
        rel(REL_TWIN_E1, HASH_ORIG, &[]),
        rel(REL_E1, HASH_E1, &["latest", "drill-canary", &sha_e1]),
    ];
    m.pools = vec![
        pool_row(POOL_E0, REL_ORIG, HASH_ORIG, 1, true),
        pool_row(POOL_TWIN, REL_TWIN, HASH_ORIG, 2, true),
        pool_row(POOL_TWIN_E1, REL_TWIN_E1, HASH_ORIG, 2, true),
        pool_row(POOL_E1, REL_E1, HASH_E1, 0, false),
    ];
    m.pools[3]["managed_by"] = json!("autoscaler");
    m.pool_policies = vec![
        policy_row(2, 2048, 2, 8, 4, false),
        policy_row(4, 4096, 1, 4, 2, true),
    ];
    let mock = Arc::new(Mutex::new(m));
    with_server(Router::new().fallback(handle_admin).with_state(Arc::clone(&mock)), |client| async move {
        let f = state_path.to_str().unwrap();
        let (dry, apply) = (
            sf("rollback --dry-run --strand --json", f),
            sf("rollback --strand --json", f),
        );
        let state_json = || -> Value {
            serde_json::from_str(&std::fs::read_to_string(&state_path).unwrap()).unwrap()
        };
        let out = |v: &Value, k: &str| -> Vec<String> {
            v[k].as_array()
                .unwrap()
                .iter()
                .map(|x| x["outcome"].as_str().unwrap().into())
                .collect()
        };
        mock.lock().await.retire_405 = (true, false);
        assert_api_status(&client, &dry, 405).await;
        mock.lock().await.retire_405 = (true, true);
        let unv = run_json(&client, &dry).await;
        assert_eq!(
            (mock.lock().await.probe_posts, unv["complete"].as_bool()),
            (0, Some(false))
        );
        assert_eq!(
            out(&unv, "disabled_warm_pools"),
            ["unchanged", "unverified"]
        );
        assert_api_status(&client, &apply, 405).await;
        assert_eq!(mock.lock().await.probe_posts, 1);
        assert!(mock.lock().await.mutations.is_empty());
        mock.lock().await.retire_405 = (false, false);
        let p = run_json(&client, &dry).await;
        assert!(mock.lock().await.mutations.is_empty());
        assert_eq!(
            (p["dry_run"].as_bool(), p["complete"].as_bool()),
            (Some(true), Some(true))
        );
        assert_eq!(p["policy"]["final_generation"].as_u64(), Some(13));
        assert_eq!(p["campaigns"].as_array().unwrap().len(), 4);
        assert_eq!(out(&p, "disabled_warm_pools"), ["unchanged", "planned"]);
        assert_eq!(out(&p, "candidate_pool_fences"), ["planned"]);
        assert_eq!(out(&p, "warm_pools"), ["planned", "unchanged"]);
        assert_eq!(out(&p, "warm_pool_policies"), ["planned", "planned"]);
        // First live attempt persists inferred pool IDs, disables Policy 0 early, then fails `:retire` (500).
        assert_api_status(&client, &apply, 500).await;
        let md = state_json();
        assert_eq!(md["created_warm_pool_ids"], json!([POOL_E1]));
        assert_eq!(md["rollback_inferred_pool_ids"], json!([POOL_TWIN_E1, POOL_RACE_E1]));
        assert_eq!(
            out(&run_json(&client, &dry).await, "retention_tag_touches"),
            ["planned"]
        );
        assert!(run_ok(&client, &sf("rollback --dry-run --strand", f)).await.contains(&format!("refresh seed:latest on {REL_ORIG} (planned)")));
        let a = run_json(&client, &apply).await;
        assert_eq!(a["complete"].as_bool(), Some(true));
        assert_eq!(a["policy"]["outcome"].as_str(), Some("applied"));
        assert_eq!(out(&a, "template_tags"), ["unchanged"]);
        assert_eq!(out(&a, "temporary_template_tags"), ["unchanged", "applied"]);
        assert_eq!(out(&a, "retention_tag_touches"), ["applied"]);
        assert_eq!(out(&a, "candidate_pool_fences"), ["applied"]);
        assert_eq!(out(&a, "warm_pools"), ["applied", "applied"]);
        assert_eq!(out(&a, "warm_pool_policies"), ["unchanged", "applied"]);
        let ed = state_json();
        assert_eq!((&ed["created_warm_pool_ids"], ed.get("rollback_inferred_pool_ids")), (&json!([POOL_E1]), None));
        let g = mock.lock().await;
        assert_eq!(
            g.campaigns.iter().find(|c| c.0 == CAMP_E2).unwrap().4,
            "rolling"
        );
        let calls: Vec<&str> = g.mutations.iter().map(|m| m.0.as_str()).collect();
        let expected_calls = format!(
            "POST /runtime-upgrade-campaigns/{CAMP_E1}:abort\nPOST /runtime-upgrade-campaigns/{CAMP_RACED}:abort\nPOST /runtime-upgrade-campaigns/{CAMP_MEM}:abort\nPUT /runtime-environments/{E0}/state @7\nPUT /runtime-environments/{E0}/memory @8\nPUT /runtime-environments/{E2}/state @9\nPUT /runtime-environments/default @10\nPUT /template-releases/{REL_TWIN}/tag\nPUT /template-releases/{REL_ORIG}/tag\nDELETE /template-releases/{REL_E1}/tags/drill-canary\nPUT /warm-pool-policies\nPOST /warm-pools/{POOL_E1}:retire\nPOST /warm-pools/{POOL_E1}:retire\nPOST /warm-pools/{POOL_TWIN_E1}:retire\nPOST /warm-pools/{POOL_RACE_E1}:retire\nPUT /warm-pools\nPUT /runtime-environments/{E1}/state @11\nPUT /runtime-environments/{E2}/memory @12\nPUT /template-releases/{REL_ORIG}/tag\nPUT /warm-pool-policies\nDELETE /template-releases/{REL_ORIG}/tags/drill-retain-guard-1\nPUT /warm-pools\nPUT /warm-pools"
        );
        assert_eq!(calls.join("\n"), expected_calls);
        let m = &g.mutations;
        assert_eq!((&m[7].1["expected_current_release_id"], &m[8].1["expected_current_release_id"]), (&json!(REL_E1), &json!(REL_E1)));
        assert_eq!((&m[10].1["enabled"], &m[15].1["template_release_id"]), (&json!(false), &json!(REL_E1)));
        assert_eq!((&m[15].1["vcpu"], &m[15].1["target_ready_slots"]), (&json!(4), &json!(0)));
        assert_eq!(m[18].1["expected_current_release_id"], json!(REL_ORIG));
        assert_eq!((&m[19].1["enabled"], &m[19].1["reset_disk_io_to_default"]), (&json!(true), &json!(true)));
        assert!(m[21].1.get("content_hash").is_none() && m[21].1.get("namespace").is_none());
        assert_eq!((&m[21].1["target_ready_slots"], &m[22].1["template_release_id"]), (&json!(4), &json!(REL_TWIN)));
        assert_eq!(m[22].1["target_ready_slots"], json!(2));
        drop(g);
        mock.lock().await.mutations.clear();
        let rerun = run_json(&client, &apply).await;
        assert!(mock.lock().await.mutations.is_empty());
        assert_eq!(rerun["policy"]["outcome"].as_str(), Some("unchanged"));
        assert_eq!(
            rerun["candidate_pool_fences"][0]["outcome"].as_str(),
            Some("unchanged")
        );
        assert_eq!(
            rerun["warm_pools"][0]["outcome"].as_str(),
            Some("unchanged")
        );
    })
    .await;
}

fn jv<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).unwrap()
}

#[test]
fn rollback_pools_guards_and_policy_only_warning() {
    let pol_e0: UpgradePolicy = jv(
        json!({ "generation": 1, "default_environment_ref": E0, "legacy_unbound_allowed": false, "environments": [{ "environment_ref": E0, "state": "allowed", "memory_retired": false }, { "environment_ref": E1, "state": "blocked", "memory_retired": false }] }),
    );
    let mut rels: Vec<WireTemplateRelease> = jv(json!([
        rel_json(&rel(REL_ORIG, &format!("sha256:{HASH_ORIG}"), &["latest"])),
        rel_json(&rel(REL_TWIN, HASH_ORIG, &[])),
        rel_json(&rel(REL_E1, HASH_E1, &["latest", "tmp-1"]))
    ]));
    rels[2].created_at = "2025-01-01T00:00:00Z".into();
    let live: Vec<WarmPoolConfigResponse> = jv(json!([
        pool_row(POOL_E0, REL_ORIG, HASH_ORIG, 2, true),
        pool_row(POOL_TWIN, REL_TWIN, HASH_ORIG, 2, true)
    ]));
    let mut st = new_state();
    st.release_environments.insert(uid(REL_ORIG), env_ref(E2));
    st.release_environments.insert(uid(REL_TWIN), env_ref(E0));
    let wp = vec![WarmPoolRollbackEntry {
        saved: saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4),
        require_manual: false,
        outcome: Planned,
        upsert: Some(json!({})),
    }];
    let sc = CandidatePoolScope::default();
    let check = |s: &_| {
        verify_no_twin_reenable_hazard(
            s,
            TwinReenablePolicy {
                target_environment: Some(env_ref(E1)),
                live_policy: Some(&pol_e0),
                policy_plan: None,
            },
            &sc,
            &rels,
            &live,
            &wp,
        )
    };
    assert!(check(&st).is_err());
    st.release_environments.insert(uid(REL_ORIG), env_ref(E0));
    check(&st).unwrap();
    st.saved_warm_pools = vec![saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4)];
    st.saved_warm_pools[0].namespace = Some("other-ns".into());
    let mut w = Vec::new();
    let (_, restored) = plan_warm_pools(&st, &sc, &[], &live, &mut w);
    assert!(w.iter().any(|m| m.contains("namespace")));
    assert_eq!(restored[0].outcome, Blocked);
    assert!(restored[0].upsert.is_none());
    let te = |t, r, prev, outcome| TagRollbackEntry {
        saved: saved_tag(t, r),
        previous_release_id: prev,
        outcome,
    };
    let pe = |v, m, outcome, upsert| {
        let mut saved = saved_policy(v, m, 1, 2);
        saved.retain_releases = 1;
        WarmPoolPolicyRollbackEntry {
            saved,
            defer_until_fenced: true,
            outcome,
            upsert,
        }
    };
    let mut rep = RollbackReport {
        dry_run: false,
        complete: true,
        cluster_id: uid(CLUSTER_A),
        cluster_name: "a".into(),
        state_file: "s".into(),
        target_environment: Some(env_ref(E1)),
        campaigns: vec![],
        policy: None,
        template_tags: vec![te("latest", REL_ORIG, Some(uid(REL_E1)), Applied)],
        temporary_template_tags: vec![
            te("tmp-1", REL_E1, None, Applied),
            te("guard-1", REL_ORIG, None, Planned),
        ],
        retention_tag_touches: vec![],
        disabled_warm_pools: vec![],
        candidate_pool_fences: vec![],
        warm_pools: vec![],
        warm_pool_policies: vec![
            pe(2, 2048, Planned, Some(json!({}))),
            pe(4, 4096, Unchanged, None),
        ],
        warnings: vec![],
    };
    let cands = BTreeSet::from([uid(REL_E1)]);
    let pols = |r: &RollbackReport| {
        (
            r.warm_pool_policies[0].outcome,
            r.warm_pool_policies[1].outcome,
        )
    };
    rep.block_unprotected_retention_policies(&cands, &cands, &rels, &BTreeSet::new());
    assert_eq!(pols(&rep), (Planned, Unchanged));
    rels[2].tags.push("keep-me".into());
    rep.block_unprotected_retention_policies(&cands, &cands, &rels, &BTreeSet::new());
    assert_eq!(pols(&rep), (Blocked, Unchanged));
    let failed = BTreeSet::from([("seed".parse().unwrap(), HASH_ORIG.into())]);
    assert_eq!(
        rep.preserve_guards_after_touch_conflict(&cands, &rels, &failed)
            .len(),
        1
    );
    assert_eq!(rep.temporary_template_tags[1].outcome, Unchanged);
    w.clear();
    let cs = CampaignScope {
        allow_unrecorded_twin_digest: true,
        allow_candidate_fences: true,
        earliest_target_campaign_ts: None,
    };
    warn_policy_only_untagged_pools(&new_state(), cs, &sc, &rels, &live, &mut w);
    assert!(w.len() == 1 && w[0].contains("policy-only capture"));
}

#[tokio::test]
async fn rollback_blocks_retention_shrink_after_tag_refresh_412() {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("state.json");
    let fstr = f.to_str().unwrap();
    let mut mock = base_mock();
    mock.default_env = Some(E0.into());
    mock.envs = BTreeMap::from([
        (E0.into(), ("allowed".into(), false)),
        (E1.into(), ("blocked".into(), false)),
    ]);
    mock.stale_tag_refresh_412 = true;
    // Candidate (`REL_ORIG`, lower UUID) is untagged and ranks behind incumbent (`REL_E1`, higher UUID)
    // in the stale release scan; only the 412 conflict guard prevents the unsafe retention shrink.
    mock.releases = vec![
        (REL_ORIG.into(), "seed", HASH_ORIG.into(), vec![]),
        (REL_E1.into(), "seed", HASH_E1.into(), vec!["latest".into()]),
    ];
    mock.pool_policies = vec![policy_row(2, 2048, 1, 4, 2, false)];
    let shared = Arc::new(Mutex::new(mock));
    let mut st = new_state();
    st.rebuilt_release_ids = vec![uid(REL_ORIG)];
    let mut pol = saved_policy(2, 2048, 1, 4);
    pol.retain_releases = 1;
    st.saved_warm_pool_policies = vec![pol];
    save_state(&f, &st);
    with_server(
        Router::new()
            .fallback(handle_admin)
            .with_state(shared.clone()),
        |cli| async move {
            let cmd = format!("rollback --target {E1} --reason r --json");
            let args = sf(&cmd, fstr);
            let CliError::Preflight { output, .. } = run_err(&cli, &args).await else {
                panic!("expected incomplete rollback preflight error");
            };
            let rep: Value = serde_json::from_str(&output).unwrap();
            assert_eq!(rep["complete"], false);
            assert_eq!(rep["retention_tag_touches"][0]["outcome"], "conflict");
            assert_eq!(rep["warm_pool_policies"][0]["outcome"], "blocked");
            assert!(rep["warnings"].as_array().unwrap().iter().any(|w| {
                w.as_str()
                    .is_some_and(|s| s.contains("concurrent tag move (412)"))
            }));
            let muts = &shared.lock().await.mutations;
            assert!(!muts.iter().any(|(m, _)| m == "PUT /warm-pool-policies"));
        },
    )
    .await;
}

#[tokio::test]
async fn rollback_binds_inferred_pool_recovery_to_target() {
    let dir = tempfile::tempdir().unwrap();
    let f = dir.path().join("state.json");
    let fstr = f.to_str().unwrap();
    let mut mock = base_mock();
    mock.default_env = Some(E0.into());
    mock.envs = BTreeMap::from([
        (E0.into(), ("allowed".into(), false)),
        (E1.into(), ("allowed".into(), false)),
        (E2.into(), ("allowed".into(), false)),
    ]);
    mock.fail_first_retire = true;
    mock.releases = vec![(REL_E1.into(), "seed", HASH_E1.into(), vec!["latest".into()])];
    mock.pools = vec![pool_row(POOL_E1, REL_E1, HASH_E1, 2, true)];
    let shared = Arc::new(Mutex::new(mock));
    let mut st = new_state();
    st.target_environment = None;
    st.rebuilt_release_ids = vec![uid(REL_E1)];
    save_state(&f, &st);
    with_server(
        Router::new()
            .fallback(handle_admin)
            .with_state(shared.clone()),
        |cli| async move {
            let e1_cmd = format!("rollback --target {E1} --reason r");
            let e2_cmd = format!("rollback --target {E2} --reason r");
            assert!(matches!(
                run_err(&cli, &sf(&e1_cmd, fstr)).await,
                CliError::Api { status: 500, .. }
            ));
            // Subsequent run for a different target must be refused rather than retiring E1's pool.
            assert!(matches!(
                run_err(&cli, &sf(&e2_cmd, fstr)).await,
                CliError::StateFile(StateFileError::TargetMismatch { .. })
            ));
            // Retrying E1 still recovers and retires the recorded pool.
            let _ = run_ok(&cli, &sf(&e1_cmd, fstr)).await;
        },
    )
    .await;
}
