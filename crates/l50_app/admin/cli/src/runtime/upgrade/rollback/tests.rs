#![cfg(unix)]

use std::{collections::BTreeMap, os::unix::fs::PermissionsExt as _, sync::Arc};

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
        SavedPolicySnapshot, StateFileError, UpgradeState, UpgradeStateStore,
        tests::*,
    },
    plan_tests::*,
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, AdminClient, CliError},
    runtime::tests::{E0, E1, with_server},
};

const CAMP_DONE: &str = "01900000-0000-7000-8000-00000000ca03";
pub(super) const POOL_TWIN: &str = "01900000-0000-7000-8000-00000000f003";
const CAMP_RACED: &str = "01900000-0000-7000-8000-00000000ca04";
const CAMP_MEM: &str = "01900000-0000-7000-8000-00000000ca05";

pub(super) fn policy_row(
    vcpu: u32,
    mem: u32,
    min: u32,
    max: u32,
    retain: u32,
    dirty: bool,
) -> Value {
    let (d, o, b, en) = if dirty {
        (json!(8192), json!(5000), json!(250), false)
    } else {
        (Value::Null, Value::Null, Value::Null, true)
    };
    json!({ "template_name": "seed", "vcpu": vcpu, "memory_mib": mem, "disk_mib": d, "min_ready_slots": min, "max_ready_slots": max, "refill_per_tick": min, "max_warming_slots": max / 2, "retain_releases": retain, "disk_io_max_operations_per_sec": o, "disk_io_max_bandwidth_mib_per_sec": b, "enabled": en })
}

pub(super) fn sf<'a>(cmd: &'a str, path: &'a str) -> Vec<&'a str> {
    let mut out = ws(cmd);
    out.extend(["--state-file", path]);
    out
}

#[derive(Default)]
pub(super) struct RollbackMock {
    pub(super) cluster: (&'static str, &'static str),
    pub(super) flip_cluster_after_campaigns: bool,
    pub(super) bump_gen_on_first_write: bool,
    pub(super) e1_has_sandboxes: bool,
    pub(super) pools_501: bool,
    pub(super) retire_405: (bool, bool),
    pub(super) probe_posts: usize,
    pub(super) missing_temp_tag_404: bool,
    pub(super) stale_tag_refresh_412: bool,
    pub(super) conflict_tags_once: Vec<&'static str>,
    pub(super) bump_pool_on_abort: Option<(&'static str, &'static str)>,
    pub(super) reenable_pool_on_get: usize,
    pub(super) drift_pool_on_put: Option<&'static str>,
    pub(super) redirect_tag_once: Option<(&'static str, &'static str, bool)>,
    pub(super) fail_first_retire: bool,
    pub(super) require_early_policy_disabled: bool,
    pub(super) reenable_pool_on_abort: Option<&'static str>,
    pub(super) spawn_pool_on_abort: Option<Value>,
    pub(super) policy_gen: u64,
    pub(super) default_env: Option<String>,
    pub(super) legacy_unbound: Option<bool>,
    pub(super) envs: BTreeMap<String, (String, bool)>,
    pub(super) campaigns: Vec<CampRow>,
    pub(super) race_abort_id: Option<String>,
    pub(super) releases: Vec<(String, &'static str, String, Vec<String>)>,
    pub(super) pools: Vec<Value>,
    pub(super) pool_policies: Vec<Value>,
    pub(super) mutations: Vec<(String, Value)>,
}

pub(super) fn base_mock() -> RollbackMock {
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
fn err_resp(s: StatusCode, msg: impl Into<String>) -> Response {
    (s, Json(json!({ "error": msg.into() }))).into_response()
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
            "/warm-pools" => {
                let resp = j(json!(g.pools));
                if g.reenable_pool_on_get > 0 {
                    g.reenable_pool_on_get -= 1;
                    if g.reenable_pool_on_get == 0 {
                        if let Some(p) = g.pools.first_mut() {
                            p["enabled"] = json!(true);
                            p["target_ready_slots"] = json!(2);
                            p["updated_at"] = json!("2026-01-02T00:00:00Z");
                        } else if let Some(sp) = g.spawn_pool_on_abort.take() {
                            g.pools.push(sp);
                        }
                    }
                }
                resp
            }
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
        let (st, msg) = match g.retire_405 {
            (true, false) => (StatusCode::METHOD_NOT_ALLOWED, "probe"),
            (true, true) => (StatusCode::NOT_FOUND, "gateway route not found"),
            (false, _) => (
                StatusCode::NOT_FOUND,
                "unknown warm-pool action \"probe\"; expected retire",
            ),
        };
        return err_resp(st, msg);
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
        if let Some((pid, ts)) = g.bump_pool_on_abort.take()
            && let Some(p) = g.pools.iter_mut().find(|p| p["id"] == pid)
        {
            p["updated_at"] = json!(ts);
            if p["enabled"] == json!(true) {
                p["target_ready_slots"] = json!(3);
            }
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
            if next == "blocked" && g.default_env.as_deref() == Some(env) {
                return err_resp(StatusCode::CONFLICT, "is default");
            }
            if env == E1 && next == "blocked" {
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
            if let Some((from, to, ref mut done)) = g.redirect_tag_once {
                if id == from {
                    if !*done {
                        *done = true;
                        return err_resp(
                            StatusCode::CONFLICT,
                            format!("tag its original release {to}"),
                        );
                    }
                    return err_resp(StatusCode::PRECONDITION_FAILED, "redirected");
                }
                if id == to {
                    return j(json!({}));
                }
            }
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
            let exp_id = body.get("expected_current_release_id");
            if let Some(pos) = g.conflict_tags_once.iter().position(|t| *t == tag.as_str()) {
                g.conflict_tags_once.remove(pos);
                return err_resp(StatusCode::PRECONDITION_FAILED, "concurrent tag move");
            }
            if (g.stale_tag_refresh_412 && exp_id.and_then(Value::as_str) == Some(id))
                || exp_id.is_some_and(|e| e.as_str() != cur)
            {
                return err_resp(StatusCode::PRECONDITION_FAILED, "concurrent tag move");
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
            return match std::mem::replace(&mut g.missing_temp_tag_404, false) {
                true => err_resp(StatusCode::NOT_FOUND, "tag already deleted"),
                false => StatusCode::NO_CONTENT.into_response(),
            };
        }
    }
    if method == Method::PUT && path == "/warm-pools" {
        if let Some(drift_id) = g.drift_pool_on_put
            && let Some(p) = g.pools.iter_mut().find(|p| p["id"] == drift_id)
        {
            p["target_ready_slots"] = json!(9);
        }
        assert_ne!(g.default_env.as_deref(), Some(E1));
        let (rel_id, vcpu, mem) = (
            body["template_release_id"].as_str().unwrap(),
            &body["vcpu"],
            &body["memory_mib"],
        );
        let mut returned = None;
        for p in g.pools.iter_mut().filter(|p| {
            (&p["vcpu"], &p["memory_mib"]) == (vcpu, mem)
                && (p["template_release_id"] == rel_id
                    || (rel_id == REL_ORIG && p["template_release_id"] == REL_TWIN))
        }) {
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
        let resp = returned.unwrap_or_else(|| {
            let slots = body["target_ready_slots"].as_u64().unwrap() as u32;
            let mut c = pool_row(
                "01900000-0000-7000-8000-000000000099",
                rel_id,
                HASH_E1,
                slots,
                body["enabled"] == true,
            );
            (c["vcpu"], c["memory_mib"]) = (vcpu.clone(), mem.clone());
            g.pools.push(c.clone());
            c
        });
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
        let key = (&body["template_name"], &body["vcpu"], &body["memory_mib"]);
        for p in g
            .pool_policies
            .iter_mut()
            .filter(|p| (&p["template_name"], &p["vcpu"], &p["memory_mib"]) == key)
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
        return j(json!({ "ok": true }));
    }
    panic!("unexpected {method} {path}");
}

async fn assert_api_status(c: &AdminClient, args: &[&str], expected: u16) {
    assert!(matches!(run_err(c, args).await, CliError::Api { status, .. } if status == expected));
}

pub(super) fn allowed_mock(e1_state: &str) -> RollbackMock {
    let mut mock = base_mock();
    mock.default_env = Some(E0.into());
    mock.envs = BTreeMap::from([
        (E0.into(), ("allowed".into(), false)),
        (E1.into(), (e1_state.into(), false)),
    ]);
    mock
}

pub(super) async fn run_mock_with<F, Fut>(
    mock: RollbackMock,
    st: &UpgradeState,
    f: F,
) -> RollbackMock
where
    F: FnOnce(AdminClient, String, Arc<Mutex<RollbackMock>>) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.json");
    save_state(&path, st);
    let shared = Arc::new(Mutex::new(mock));
    let (shared_h, fstr) = (shared.clone(), path.to_str().unwrap().to_owned());
    with_server(
        Router::new()
            .fallback(handle_admin)
            .with_state(shared.clone()),
        |cli| f(cli, fstr, shared_h),
    )
    .await;
    Arc::try_unwrap(shared).ok().unwrap().into_inner()
}

pub(super) async fn run_mock_json(
    mock: RollbackMock,
    st: &UpgradeState,
    cmd: &str,
) -> (Result<Value, CliError>, RollbackMock) {
    let res = Arc::new(Mutex::new(None));
    let (res_h, cmd) = (res.clone(), cmd.to_owned());
    let final_mock = run_mock_with(mock, st, |cli, fstr, _| async move {
        let out = cli
            .runtime_command(upgrade(&sf(&cmd, &fstr)))
            .await
            .map(|s| serde_json::from_str(&s).unwrap_or(Value::String(s)));
        *res_h.lock().await = Some(out);
    })
    .await;
    (res.lock().await.take().unwrap(), final_mock)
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
            .with_state(mock.clone()),
        |client| async move {
            let f = state_path.to_str().unwrap();
            run_arg_err(&client, &sf("rollback", f)).await;
            let mut st = new_state();
            st.target_environment = Some(env_ref(E1));
            save_state(&state_path, &st);
            let err = run_err(&client, &sf(&format!("rollback --target {E2}"), f)).await;
            assert!(matches!(
                err,
                CliError::StateFile(StateFileError::TargetMismatch { .. })
            ));
            for d in [E0, E1] {
                run_arg_err(&client, &sf(&format!("rollback --default {d}"), f)).await;
            }
            {
                let store = UpgradeStateStore::new(Some(&state_path), cluster_a(), false).unwrap();
                let _held = store.lock_for_capture().unwrap();
                let err = run_err(&client, &sf("rollback", f)).await;
                assert!(matches!(
                    err,
                    CliError::StateFile(StateFileError::Locked { .. })
                ));
                let _ = run_ok(&client, &sf("rollback --dry-run", f)).await;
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
            let boot = UpgradeState {
                baseline_policy: Some(SavedPolicySnapshot {
                    generation: 0,
                    ..snap(None, true, &[(E0, Deprecated, false)])
                }),
                ..new_state()
            };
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
            let err = run_err(&client, &sf(&cmd, f)).await;
            assert!(matches!(
                err,
                CliError::StateFile(StateFileError::ClusterMismatch { .. })
            ));
            assert!(mock.lock().await.mutations.is_empty());
            {
                let mut g = mock.lock().await;
                (g.cluster, g.bump_gen_on_first_write) = ((CLUSTER_A, "alpha-cluster"), true);
            }
            assert_api_status(&client, &sf(&cmd, f), 412).await;
            let out = run_ok(&client, &sf(&cmd, f)).await;
            assert!(
                out.contains("Runtime upgrade rollback: COMPLETED")
                    && out.contains("legacy_unbound_allowed")
            );
            {
                let mut g = mock.lock().await;
                for (e, exp) in [
                    (E0, ("allowed", false)),
                    (E1, ("blocked", true)),
                    (E2, ("blocked", true)),
                ] {
                    assert_eq!(g.envs.get(e), Some(&(exp.0.into(), exp.1)));
                }
                (g.default_env, g.campaigns, g.mutations) = (None, Vec::new(), Vec::new());
                g.envs.extend([
                    (E0.into(), ("deprecated".into(), false)),
                    (E1.into(), ("allowed".into(), false)),
                ]);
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
    let sha_orig = format!("sha256:{HASH_ORIG}");
    let mut pol0 = saved_policy(2, 2048, 2, 8);
    pol0.enabled = false;
    let saved = UpgradeState {
        target_environment: Some(env_ref(E1)),
        baseline_policy: Some(snap(
            Some(E0),
            false,
            &[(E0, Allowed, false), (E2, Deprecated, true)],
        )),
        campaign_ids: vec![uid(CAMP_DONE)],
        saved_template_tags: vec![saved_tag("latest", REL_TWIN)],
        temporary_template_tags: vec![
            saved_tag("drill-canary", REL_E1),
            saved_tag("drill-retain-guard-1", REL_ORIG),
        ],
        created_warm_pool_ids: vec![uid(POOL_E1)],
        saved_warm_pools: vec![
            saved_pool(POOL_E0, REL_ORIG, HASH_ORIG, 4),
            saved_pool(POOL_TWIN, REL_TWIN, &sha_orig, 2),
        ],
        saved_warm_pool_policies: vec![pol0, saved_policy(4, 4096, 1, 4)],
        ..new_state()
    };
    let sha_e1 = format!("sha256:{HASH_E1}");
    let mut m = RollbackMock {
        policy_gen: 7,
        e1_has_sandboxes: true,
        missing_temp_tag_404: true,
        fail_first_retire: true,
        require_early_policy_disabled: true,
        reenable_pool_on_abort: Some(POOL_E1),
        race_abort_id: Some(CAMP_RACED.into()),
        spawn_pool_on_abort: Some(pool_row(POOL_RACE_E1, REL_TWIN_E1, HASH_ORIG, 4, true)),
        campaigns: vec![
            camp(CAMP_E1, "templates", E0, E1, "canary"),
            camp(CAMP_E2, "sandboxes", E0, E2, "rolling"),
            camp(CAMP_DONE, "templates", E0, E1, "completed"),
            camp(CAMP_RACED, "sandboxes", E0, E1, "paused"),
            camp(CAMP_MEM, "sandbox_memory_drops", E2, E0, "rolling"),
        ],
        releases: vec![
            rel(REL_ORIG, HASH_ORIG, &["drill-retain-guard-1", &sha_orig]),
            rel(REL_TWIN, &sha_orig, &[]),
            rel(REL_TWIN_E1, HASH_ORIG, &[]),
            rel(REL_E1, HASH_E1, &["latest", "drill-canary", &sha_e1]),
        ],
        pools: vec![
            pool_row(POOL_E0, REL_ORIG, HASH_ORIG, 1, true),
            pool_row(POOL_TWIN, REL_TWIN, HASH_ORIG, 2, true),
            pool_row(POOL_TWIN_E1, REL_TWIN_E1, HASH_ORIG, 2, true),
            pool_row(POOL_E1, REL_E1, HASH_E1, 0, false),
        ],
        pool_policies: vec![
            policy_row(2, 2048, 2, 8, 4, false),
            policy_row(4, 4096, 1, 4, 2, true),
        ],
        ..base_mock()
    };
    m.envs.extend([
        (E0.into(), ("blocked".into(), true)),
        (E2.into(), ("allowed".into(), false)),
    ]);
    m.pools[3]["managed_by"] = json!("autoscaler");
    run_mock_with(m, &saved, |client, f, mock| async move {
        let f = f.as_str();
        let (dry, apply) = (sf("rollback --dry-run --strand --json", f), sf("rollback --strand --json", f));
        let state_json = || -> Value { serde_json::from_str(&std::fs::read_to_string(f).unwrap()).unwrap() };
        let check_outcomes = |v: &Value, expected: &[(&str, &[&str])]| {
            for (k, want) in expected {
                let got: Vec<&str> = v[*k].as_array().unwrap().iter().map(|x| x["outcome"].as_str().unwrap()).collect();
                assert_eq!(got, *want, "field {k}");
            }
        };
        mock.lock().await.retire_405 = (true, false);
        assert_api_status(&client, &dry, 405).await;
        mock.lock().await.retire_405 = (true, true);
        let unv = run_json(&client, &dry).await;
        assert_eq!((mock.lock().await.probe_posts, unv["complete"].as_bool()), (0, Some(false)));
        check_outcomes(&unv, &[("disabled_warm_pools", &["unchanged", "unverified"])]);
        assert_api_status(&client, &apply, 405).await;
        assert_eq!(mock.lock().await.probe_posts, 1);
        assert!(mock.lock().await.mutations.is_empty());
        mock.lock().await.retire_405 = (false, false);
        let p = run_json(&client, &dry).await;
        assert!(mock.lock().await.mutations.is_empty());
        assert_eq!((p["dry_run"].as_bool(), p["complete"].as_bool()), (Some(true), Some(true)));
        assert_eq!((p["policy"]["final_generation"].as_u64(), p["campaigns"].as_array().unwrap().len()), (Some(13), 4));
        check_outcomes(&p, &[
            ("disabled_warm_pools", &["unchanged", "planned"]),
            ("candidate_pool_fences", &["planned"]),
            ("warm_pools", &["planned", "unchanged"]),
            ("warm_pool_policies", &["planned", "planned"]),
        ]);
        // First live attempt persists inferred pool IDs, disables Policy 0 early, then fails `:retire` (500).
        assert_api_status(&client, &apply, 500).await;
        let md = state_json();
        assert_eq!((&md["created_warm_pool_ids"], &md["rollback_inferred_pool_ids"]), (&json!([POOL_E1]), &json!([POOL_TWIN_E1, POOL_RACE_E1])));
        check_outcomes(&run_json(&client, &dry).await, &[("retention_tag_touches", &["planned"])]);
        assert!(run_ok(&client, &sf("rollback --dry-run --strand", f)).await.contains(&format!("refresh seed:latest on {REL_ORIG} (planned)")));
        let a = run_json(&client, &apply).await;
        assert_eq!((a["complete"].as_bool(), a["policy"]["outcome"].as_str()), (Some(true), Some("applied")));
        check_outcomes(&a, &[
            ("template_tags", &["unchanged"]),
            ("temporary_template_tags", &["unchanged", "applied"]),
            ("retention_tag_touches", &["applied"]),
            ("candidate_pool_fences", &["applied"]),
            ("warm_pools", &["applied", "applied"]),
            ("warm_pool_policies", &["unchanged", "applied"]),
        ]);
        let ed = state_json();
        assert_eq!((&ed["created_warm_pool_ids"], ed.get("rollback_inferred_pool_ids")), (&json!([POOL_E1]), None));
        let g = mock.lock().await;
        assert_eq!(g.campaigns.iter().find(|c| c.0 == CAMP_E2).unwrap().4, "rolling");
        let calls: Vec<&str> = g.mutations.iter().map(|m| m.0.as_str()).collect();
        let expected_calls = format!(
            "POST /runtime-upgrade-campaigns/{CAMP_E1}:abort\nPOST /runtime-upgrade-campaigns/{CAMP_RACED}:abort\nPOST /runtime-upgrade-campaigns/{CAMP_MEM}:abort\nPUT /runtime-environments/{E0}/state @7\nPUT /runtime-environments/{E0}/memory @8\nPUT /runtime-environments/{E2}/state @9\nPUT /runtime-environments/default @10\nPUT /template-releases/{REL_TWIN}/tag\nPUT /template-releases/{REL_ORIG}/tag\nDELETE /template-releases/{REL_E1}/tags/drill-canary\nPUT /warm-pool-policies\nPOST /warm-pools/{POOL_E1}:retire\nPOST /warm-pools/{POOL_E1}:retire\nPOST /warm-pools/{POOL_TWIN_E1}:retire\nPOST /warm-pools/{POOL_RACE_E1}:retire\nPUT /warm-pools\nPUT /runtime-environments/{E1}/state @11\nPUT /runtime-environments/{E2}/memory @12\nPUT /template-releases/{REL_ORIG}/tag\nPUT /warm-pool-policies\nDELETE /template-releases/{REL_ORIG}/tags/drill-retain-guard-1\nPUT /warm-pools\nPUT /warm-pools"
        );
        assert_eq!(calls.join("\n"), expected_calls);
        let m = &g.mutations;
        assert_eq!(m[7].1["expected_current_release_id"], REL_E1);
        assert_eq!(m[8].1["expected_current_release_id"], REL_E1);
        assert_eq!(m[10].1["enabled"], false);
        assert_eq!(m[15].1["template_release_id"], REL_E1);
        assert_eq!(m[15].1["vcpu"], 4);
        assert_eq!(m[15].1["target_ready_slots"], 0);
        assert_eq!(m[18].1["expected_current_release_id"], REL_ORIG);
        assert_eq!(m[19].1["enabled"], true);
        assert_eq!(m[19].1["reset_disk_io_to_default"], true);
        assert_eq!(m[21].1["target_ready_slots"], 4);
        assert_eq!(m[22].1["template_release_id"], REL_TWIN);
        assert_eq!(m[22].1["target_ready_slots"], 2);
        assert!(m[21].1.get("content_hash").is_none() && m[21].1.get("namespace").is_none());
        drop(g);
        mock.lock().await.mutations.clear();
        let rerun = run_json(&client, &apply).await;
        assert!(mock.lock().await.mutations.is_empty());
        assert_eq!(rerun["policy"]["outcome"].as_str(), Some("unchanged"));
        check_outcomes(&rerun, &[("candidate_pool_fences", &["unchanged"]), ("warm_pools", &["unchanged", "unchanged"])]);
    })
    .await;
}
