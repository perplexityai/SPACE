use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use super::state::StateFileError;
use axum::{
    Json, Router,
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use clap::Parser;
use serde_json::{Value, json};
use tokio::sync::Notify;
use uuid::Uuid;
mod unit;
use crate::{
    admin_client::{AdminClient, CliError},
    cli::{Cli, Commands, RuntimeCommands},
    runtime::tests::{E0, E1, if_match, with_server},
};
const E2: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
const E3: &str = "sha256:3333333333333333333333333333333333333333333333333333333333333333";
const E4: &str = "sha256:4444444444444444444444444444444444444444444444444444444444444444";
const CLUSTER_ID: &str = "01900000-0000-7000-8000-00000000c1a0";
const H_CODE: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const H_POST: &str = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const R_SRC: &str = "01900000-0000-7000-8000-000000000101";
const R_TWIN: &str = "01900000-0000-7000-8000-000000000202";
const R_TAG: &str = "01900000-0000-7000-8000-000000000303";
const R_POST: &str = "01900000-0000-7000-8000-000000000404";
const P_SRC: &str = "01900000-0000-7000-8000-000000000501";
const P_TWIN: &str = "01900000-0000-7000-8000-000000000502";
const P_POST: &str = "01900000-0000-7000-8000-000000000503";
const P_AUTO: &str = "01900000-0000-7000-8000-000000000504";
const P_CUR: &str = "01900000-0000-7000-8000-000000000505";
const CAMP_1: &str = "01900000-0000-7000-8000-000000000901";
const CAMP_2: &str = "01900000-0000-7000-8000-000000000902";
type SharedMock = Arc<Mutex<UpgradeMock>>;
fn upgrade_cmd(cmdline: &str) -> RuntimeCommands {
    upgrade_cmd_with_state(cmdline, None)
}
fn upgrade_cmd_with_state(cmdline: &str, state_file: Option<&Path>) -> RuntimeCommands {
    let mut argv: Vec<OsString> = ["space-admin-cli", "runtime", "upgrade"]
        .into_iter()
        .chain(cmdline.split_whitespace())
        .map(OsString::from)
        .collect();
    if let Some(path) = state_file {
        argv.push("--state-file".into());
        argv.push(path.as_os_str().to_os_string());
    }
    let Commands::Runtime { command } = Cli::try_parse_from(argv).unwrap().command else {
        panic!("expected runtime command");
    };
    command
}
fn parses(cmdline: &str) -> bool {
    let base = ["space-admin-cli", "runtime", "upgrade"];
    Cli::try_parse_from(base.into_iter().chain(cmdline.split_whitespace())).is_ok()
}
fn uuid(s: &str) -> Uuid {
    Uuid::parse_str(s).unwrap()
}
struct TestCtx {
    client: AdminClient,
    state_path: PathBuf,
    state: SharedMock,
}
impl TestCtx {
    fn cmd(&self, sub: &str) -> RuntimeCommands {
        upgrade_cmd_with_state(&format!("{sub} --to {E1}"), Some(&self.state_path))
    }
    async fn json(&self, sub: &str) -> Value {
        let cmd = self.cmd(&format!("{sub} --json"));
        let out = self.client.runtime_command(cmd).await.unwrap();
        serde_json::from_str(&out).unwrap()
    }
    async fn err(&self, sub: &str) -> CliError {
        let cmd = self.cmd(sub);
        self.client.runtime_command(cmd).await.unwrap_err()
    }
    async fn upgrade_err(&self, sub: &str, expected: &str) -> (String, String) {
        match self.err(sub).await {
            CliError::Upgrade { summary, output } => {
                let ok = summary.contains(expected) || output.contains(expected);
                assert!(ok, "{summary}\n{output}");
                (summary, output)
            }
            other => panic!("expected CliError::Upgrade containing {expected:?}, got {other:?}"),
        }
    }
    fn read_state(&self) -> Value {
        serde_json::from_str(&std::fs::read_to_string(&self.state_path).unwrap()).unwrap()
    }
    async fn reset(&self) -> Result<String, CliError> {
        let cmd = upgrade_cmd_with_state("state --reset", Some(&self.state_path));
        self.client.runtime_command(cmd).await
    }
    fn edit(&self, f: impl FnOnce(&mut UpgradeMock)) {
        f(&mut self.state.lock().unwrap());
    }
    fn set_unf(&self, rows: Vec<Value>) {
        self.edit(|g| g.unfinished_pages = vec![(None, rows, None)]);
    }
    fn seed(&self, id: &str, init: Vec<Value>, polls: Vec<Value>) {
        self.edit(|g| g.seed_camp(id, init, polls));
    }
    fn reset_camp(&self, id: &str, init: Vec<Value>, polls: Vec<Value>) {
        self.edit(|g| g.reset_run(id, init, polls));
    }
}
async fn sleep_opt(d: Option<Duration>) {
    if let Some(d) = d {
        tokio::time::sleep(d).await;
    }
}
async fn wait_pause(p: Option<(Arc<Notify>, Arc<Notify>)>) {
    if let Some((entered, release)) = p {
        entered.notify_one();
        release.notified().await;
    }
}
fn release_json(id: &str, hash: &str, tags: &[&str]) -> Value {
    rel_at(id, hash, tags, "2026-12-07T00:00:00Z")
}
fn rel_at(id: &str, hash: &str, tags: &[&str], created_at: &str) -> Value {
    json!({ "id": id, "template_name": "code-runtime", "content_hash": hash, "tags": tags, "created_at": created_at })
}
fn pop_bucket(n: u64) -> Value {
    json!({ "sandboxes": 0, "sandboxes_by_lifecycle": {}, "template_releases": n, "template_releases_in_use": n })
}
fn pop_env(env: &str, state: &str, is_default: bool, n: u64) -> Value {
    json!({
        "environment_ref": env, "state": state, "is_default": is_default,
        "sandboxes": 0, "sandboxes_by_lifecycle": {}, "sandboxes_not_runnable": 0,
        "template_releases": n, "template_releases_in_use": n,
    })
}
fn pool_json(id: &str, rel_id: &str, hash: &str, on: bool, own: &str, s: (u32, u32, u32)) -> Value {
    json!({
        "id": id, "template_release_id": rel_id, "template_name": "code-runtime",
        "content_hash": hash, "vcpu": 2, "memory_mib": 2048, "disk_mib": 10240,
        "target_ready_slots": s.0, "refill_per_tick": 2, "max_warming_slots": 4,
        "namespace": "space", "enabled": on, "encryptable": false, "managed_by": own,
        "warming_slots": s.1, "ready_slots": s.2, "claimed_slots": 0,
        "created_at": "2026-12-07T00:00:00Z", "updated_at": "2026-12-07T00:00:00Z",
    })
}
fn manual_pool(id: &str, rel_id: &str, hash: &str, enabled: bool, s: (u32, u32, u32)) -> Value {
    pool_json(id, rel_id, hash, enabled, "manual", s)
}
fn auto_pool(id: &str, rel_id: &str, enabled: bool) -> Value {
    pool_json(id, rel_id, H_CODE, enabled, "autoscaler", (2, 0, 2))
}
type Cts = (u64, u64, u64, u64);
fn camp_json(id: &str, k: &str, (f, t): (&str, &str), (ph, g): (&str, u64), c: Cts) -> Value {
    json!({
        "id": id, "kind": k, "from_environment_ref": f, "to_environment_ref": t,
        "phase": ph, "generation": g, "max_in_flight_per_cluster": 10, "failure_budget": 5, "updated_by_user_id": null,
        "items": { "pending": c.0, "in_flight": c.1, "done": c.2, "failed": c.3, "skipped": 0 },
    })
}
fn tmpl_camp(id: &str, edge: (&str, &str), ph: &str, g: u64, c: Cts) -> Value {
    camp_json(id, "templates", edge, (ph, g), c)
}
#[derive(Default)]
struct UpgradeMock {
    cluster_id: String,
    policy: Value,
    policy_gets: usize,
    delay_policy_at: Option<(usize, Duration)>,
    population: Value,
    releases: Vec<Value>,
    release_gets: usize,
    release_tag_mutations: usize,
    fail_release_get_at: Option<usize>,
    pools: Vec<Value>,
    pool_polls: Vec<Vec<Value>>,
    campaign_list_polls: Vec<Vec<Value>>,
    unfinished_pages: Vec<(Option<String>, Vec<Value>, Option<String>)>,
    campaign_polls: BTreeMap<String, Vec<Value>>,
    start_delay: Option<Duration>,
    start_pause: Option<(Arc<Notify>, Arc<Notify>)>,
    start_conflict_attach: Option<Value>,
    bad_start_response: bool,
    unfinished_list_delay: Option<Duration>,
    resume_delay: Option<Duration>,
    resume_race_status: Option<StatusCode>,
    campaign_poll_delay: Option<Duration>,
    campaign_gets: usize,
    started_bodies: Vec<Value>,
    resumed_calls: Vec<(String, Option<String>, Value)>,
    retired_calls: Vec<String>,
    retire_pause: Option<(Arc<Notify>, Arc<Notify>)>,
    swap_release_once: Option<Value>,
    on_complete_spawn_twins: bool,
    on_complete_publish_source: bool,
    on_complete_spawn_other_camp: bool,
    on_release_get_default: Option<(usize, String)>,
    on_poll_default: Option<String>,
    on_poll_cluster: Option<String>,
}
impl UpgradeMock {
    fn new(default_env: &str) -> Self {
        let (d0, d1) = (default_env == E0, default_env == E1);
        Self {
            cluster_id: CLUSTER_ID.into(),
            policy: json!({
                "generation": 3, "default_environment_ref": default_env, "legacy_unbound_allowed": false,
                "environments": [
                    { "environment_ref": E0, "state": "deprecated", "is_default": d0 },
                    { "environment_ref": E1, "state": "allowed", "is_default": d1 },
                ],
            }),
            population: json!({
                "generation": 3, "environments": [pop_env(E0, "deprecated", d0, 1), pop_env(E1, "allowed", d1, 0)],
                "unbound": pop_bucket(0), "unrecorded": pop_bucket(0), "invalid": pop_bucket(0),
            }),
            releases: vec![release_json(R_SRC, H_CODE, &["latest"])],
            pools: vec![manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4))],
            unfinished_pages: vec![(None, Vec::new(), None)],
            ..Self::default()
        }
    }
    fn seed_camp(&mut self, id: &str, init: Vec<Value>, polls: Vec<Value>) {
        self.campaign_gets = 0;
        self.resumed_calls.clear();
        self.unfinished_pages = vec![(None, init, None)];
        self.campaign_polls.insert(id.into(), polls);
    }
    fn reset_run(&mut self, id: &str, init: Vec<Value>, polls: Vec<Value>) {
        self.policy["default_environment_ref"] = json!(E1);
        self.cluster_id = CLUSTER_ID.into();
        self.started_bodies.clear();
        self.seed_camp(id, init, polls);
    }
}
async fn list_campaigns_handler(
    State(s): State<SharedMock>,
    Query(q): Query<BTreeMap<String, String>>,
) -> Json<Value> {
    let after = q.get("after").cloned();
    let unfinished = q.get("unfinished").is_some_and(|v| v == "true");
    let d = unfinished
        .then(|| s.lock().unwrap().unfinished_list_delay.take())
        .flatten();
    sleep_opt(d).await;
    let keep =
        |c: &Value| !unfinished || !matches!(c["phase"].as_str(), Some("completed" | "aborted"));
    let mut g = s.lock().unwrap();
    let (raw, next) = if after.is_none() && !g.campaign_list_polls.is_empty() {
        (g.campaign_list_polls.remove(0), None)
    } else {
        let hit = g.unfinished_pages.iter().find(|(c, _, _)| *c == after);
        hit.map_or((Vec::new(), None), |(_, v, n)| (v.clone(), n.clone()))
    };
    let items: Vec<Value> = raw.into_iter().filter(keep).collect();
    Json(json!({ "campaigns": items, "next_after": next }))
}
async fn start_campaign_handler(
    State(s): State<SharedMock>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let (delay, pause) = {
        let mut g = s.lock().unwrap();
        (g.start_delay, g.start_pause.take())
    };
    wait_pause(pause).await;
    sleep_opt(delay).await;
    let mut g = s.lock().unwrap();
    if let Some(existing) = g.start_conflict_attach.take() {
        g.started_bodies.push(body);
        g.unfinished_pages = vec![(None, vec![existing], None)];
        return (StatusCode::CONFLICT, Json(json!({ "error": "conflict" })));
    }
    let id = [CAMP_1, CAMP_2][usize::from(!g.started_bodies.is_empty())];
    g.started_bodies.push(body);
    if std::mem::take(&mut g.bad_start_response) {
        return (StatusCode::CREATED, Json(json!({})));
    }
    let body = json!({ "id": id, "phase": "canary", "generation": 0 });
    (StatusCode::CREATED, Json(body))
}
async fn get_campaign_handler(
    State(s): State<SharedMock>,
    AxumPath(spec): AxumPath<String>,
) -> impl IntoResponse {
    let d = s.lock().unwrap().campaign_poll_delay;
    sleep_opt(d).await;
    let mut g = s.lock().unwrap();
    g.campaign_gets += 1;
    let q = g.campaign_polls.get_mut(&spec).expect("poll seeded");
    let next = if q.len() > 1 {
        q.remove(0)
    } else {
        q[0].clone()
    };
    if next.is_null() {
        if std::mem::replace(&mut g.on_complete_spawn_twins, false) {
            g.releases.push(release_json(R_TWIN, H_CODE, &[]));
            g.pools
                .push(manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)));
        }
        if std::mem::take(&mut g.on_complete_spawn_other_camp) {
            g.unfinished_pages[0]
                .1
                .push(tmpl_camp(CAMP_2, (E0, E1), "rolling", 0, (1, 1, 0, 0)));
        }
        let err = Json(json!({ "error": "poll failed" }));
        return (StatusCode::INTERNAL_SERVER_ERROR, err).into_response();
    }
    for (_, rows, _) in &mut g.unfinished_pages {
        for r in rows.iter_mut().filter(|r| r["id"] == spec) {
            *r = next.clone();
        }
    }
    if let Some(def) = g.on_poll_default.take() {
        g.policy["default_environment_ref"] = json!(def);
    }
    if let Some(cid) = g.on_poll_cluster.take() {
        g.cluster_id = cid;
    }
    if next["phase"] == "completed" && std::mem::take(&mut g.on_complete_publish_source) {
        g.population["environments"][0]["template_releases"] = json!(2);
        g.releases.push(release_json(R_POST, H_POST, &["latest"]));
    }
    if next["phase"] == "completed" && std::mem::take(&mut g.on_complete_spawn_other_camp) {
        let other = tmpl_camp(CAMP_2, (E0, E1), "rolling", 0, (1, 1, 0, 0));
        g.unfinished_pages[0].1.push(other);
    }
    if next["phase"] == "completed" && std::mem::replace(&mut g.on_complete_spawn_twins, false) {
        let rt = release_json(R_TWIN, H_CODE, &[]);
        g.releases.extend([
            rt,
            release_json(R_TAG, H_CODE, &["canary"]),
            release_json(R_POST, H_POST, &[]),
        ]);
        let pt = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4));
        let pp = manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2));
        g.pools.extend([pt, pp, auto_pool(P_AUTO, R_TWIN, true)]);
    }
    Json(next).into_response()
}
async fn resume_campaign_handler(
    State(s): State<SharedMock>,
    AxumPath(spec): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let id = spec.strip_suffix(":resume").expect("resume verb");
    let (delay, race) = {
        let mut g = s.lock().unwrap();
        g.resumed_calls.push((id.into(), if_match(&headers), body));
        (g.resume_delay, g.resume_race_status.take())
    };
    sleep_opt(delay).await;
    if let Some(status) = race {
        return (status, Json(json!({ "error": "resume race" }))).into_response();
    }
    Json(json!({ "id": id, "phase": "rolling", "generation": 1, "retried": 0, "draining": 0 }))
        .into_response()
}
async fn retire_pool_handler(
    State(s): State<SharedMock>,
    AxumPath(spec): AxumPath<String>,
) -> impl IntoResponse {
    let id = spec.strip_suffix(":retire").expect(":retire verb");
    let p = s.lock().unwrap().retire_pause.take();
    wait_pause(p).await;
    let mut g = s.lock().unwrap();
    g.retired_calls.push(id.into());
    let body = Json(manual_pool(id, R_SRC, H_CODE, false, (0, 0, 0)));
    (StatusCode::OK, body).into_response()
}
fn mock_app(state: SharedMock) -> Router {
    Router::new()
        .route("/admin/api/v1/cluster", get(|State(s): State<SharedMock>| async move { Json(json!({ "id": s.lock().unwrap().cluster_id, "name": "alpha" })) }))
        .route("/admin/api/v1/runtime-environments", get(|State(s): State<SharedMock>| async move { let (d, b) = { let mut g = s.lock().unwrap(); g.policy_gets += 1; let k = g.policy_gets; (g.delay_policy_at.take_if(|(n, _)| *n == k).map(|(_, d)| d), g.policy.clone()) }; sleep_opt(d).await; Json(b) }))
        .route("/admin/api/v1/runtime-environments/population", get(|State(s): State<SharedMock>| async move { Json(s.lock().unwrap().population.clone()) }))
        .route("/admin/api/v1/template-releases", get(|State(s): State<SharedMock>| async move {
            let mut g = s.lock().unwrap();
            g.release_gets += 1;
            if g.fail_release_get_at == Some(g.release_gets) {
                g.fail_release_get_at = None;
                return (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": "sync failed" }))).into_response();
            }
            let r_get = g.release_gets;
            if let Some((_, env)) = g.on_release_get_default.take_if(|(n, _)| *n == r_get) {
                g.policy["default_environment_ref"] = json!(env);
            }
            if g.release_gets == 2 && let Some(swapped) = g.swap_release_once.take() {
                g.releases = vec![swapped];
            }
            if g.release_tag_mutations > 0 {
                g.release_tag_mutations -= 1;
                g.releases[0]["tags"] = json!(["latest", format!("mut-{}", g.release_tag_mutations)]);
            }
            Json(g.releases.clone()).into_response()
        }))
        .route("/admin/api/v1/warm-pools", get(|State(s): State<SharedMock>| async move {
            let mut g = s.lock().unwrap();
            Json(if g.pool_polls.is_empty() { g.pools.clone() } else { g.pool_polls.remove(0) })
        }))
        .route("/admin/api/v1/runtime-upgrade-campaigns", get(list_campaigns_handler).post(start_campaign_handler))
        .route("/admin/api/v1/runtime-upgrade-campaigns/{spec}", get(get_campaign_handler).post(resume_campaign_handler))
        .route("/admin/api/v1/warm-pools/{spec}", post(retire_pool_handler).delete(|AxumPath(spec): AxumPath<String>| async move {
            panic!("unexpected cascading DELETE /warm-pools/{spec}")
        }))
        .with_state(state)
}
#[cfg(unix)]
async fn run_holding_state_lock(
    ctx: &TestCtx,
    sub: &str,
    entered: &Notify,
    release: &Notify,
) -> Value {
    let entered_wait = entered.notified();
    let fut = ctx
        .client
        .runtime_command(ctx.cmd(&format!("{sub} --json")));
    tokio::pin!(fut);
    tokio::select! {
        res = &mut fut => panic!("command exited before reaching handler: {res:?}"),
        waited = tokio::time::timeout(Duration::from_secs(5), entered_wait) => {
            waited.expect("timed out waiting for in-flight handler");
        }
    }
    assert!(matches!(
        ctx.reset().await.unwrap_err(),
        CliError::StateFile(StateFileError::Locked { .. })
    ));
    release.notify_one();
    serde_json::from_str(&fut.await.unwrap()).unwrap()
}
#[cfg(unix)]
#[tokio::test(start_paused = true)]
async fn campaign_and_retire_warm_pools_end_to_end_http_lifecycle_and_safety_gates() {
    let dir = tempfile::tempdir().unwrap();
    let state_path = dir.path().join("state dir/upgrade-state.json");
    let mut mock = UpgradeMock::new(E0);
    mock.on_complete_spawn_twins = true;
    let c1 = |ph, g, c| tmpl_camp(CAMP_1, (E0, E1), ph, g, c);
    let (p0, p1) = (c1("canary", 0, (1, 0, 0, 0)), c1("canary", 0, (1, 1, 0, 0)));
    let (pm, pr) = (
        c1("canary", 0, (1, 0, 1, 0)),
        c1("rolling", 1, (0, 1, 1, 0)),
    );
    let init_q = vec![p0, p1, pm.clone(), pm, pr, c1("completed", 1, (0, 0, 2, 0))];
    mock.campaign_polls.insert(CAMP_1.into(), init_q);
    let (state, sp) = (Arc::new(Mutex::new(mock)), state_path);
    let (app, st) = (mock_app(Arc::clone(&state)), Arc::clone(&state));
    let mk = |client| TestCtx {
        client,
        state_path: sp,
        state: st,
    };
    with_server(app, |c| verify_http_lifecycle(mk(c), state)).await;
}
#[cfg(unix)]
async fn verify_http_lifecycle(ctx: TestCtx, state: SharedMock) {
    use std::os::unix::fs::PermissionsExt as _;
    // Target-not-default guard rejects live run, allows dry-run without touching disk, and rejects conflicting unfinished target.
    assert!(matches!(ctx.err("campaign").await, CliError::Argument(_)));
    let dry_plan = ctx.json("campaign --dry-run").await;
    assert_eq!(dry_plan["completed"], false);
    assert_eq!(dry_plan["campaigns"][0]["status"], "planned");
    assert!(!ctx.state_path.exists());
    let empty_unf = tmpl_camp(CAMP_2, (E2, E1), "canary", 0, (1, 0, 0, 0));
    ctx.set_unf(vec![empty_unf]);
    let attached_empty = ctx.json("campaign --dry-run").await;
    assert_eq!(attached_empty["sources"], json!([E0, E2]));
    assert_eq!(attached_empty["campaigns"][1]["campaign_id"], CAMP_2);
    let conflict = tmpl_camp(CAMP_2, (E0, E3), "canary", 0, (1, 0, 0, 0));
    ctx.set_unf(vec![conflict]);
    let dry_err = ctx.err("campaign --dry-run").await;
    assert!(matches!(dry_err, CliError::Argument(_)));
    let aborted_inf = tmpl_camp(CAMP_2, (E0, E1), "aborted", 1, (0, 1, 0, 0));
    ctx.set_unf(vec![aborted_inf]);
    assert!(
        matches!(ctx.err("campaign --dry-run").await, CliError::Argument(m) if m.contains("in flight"))
    );
    // Capture baseline, promote default, pause at canary (verifying state lock across in-flight POST), then re-attach across paginated unfinished list (ignoring sandbox campaigns).
    ctx.set_unf(Vec::new());
    let cap_arg = format!("state --capture --target {E1} --json");
    let cap = upgrade_cmd_with_state(&cap_arg, Some(&ctx.state_path));
    ctx.client.runtime_command(cap).await.unwrap();
    state.lock().unwrap().policy["default_environment_ref"] = json!(E1);
    let other_unf = tmpl_camp(CAMP_2, (E2, E3), "canary", 0, (1, 0, 0, 0));
    ctx.set_unf(vec![other_unf]);
    let ov_err = ctx.err(&format!("campaign --from {E0}")).await;
    assert!(matches!(ov_err, CliError::Argument(m) if m.contains("overlapped")));
    assert!(state.lock().unwrap().started_bodies.is_empty());
    ctx.set_unf(Vec::new());
    let (c_ent, c_rel) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    state.lock().unwrap().start_pause = Some((Arc::clone(&c_ent), Arc::clone(&c_rel)));
    let can_cmd = "campaign --pause-at-canary --poll-interval 1s";
    let paused = run_holding_state_lock(&ctx, can_cmd, &c_ent, &c_rel).await;
    assert_eq!(paused["paused_at_canary"], true);
    assert_eq!(paused["campaigns"][0]["items"]["done"], 1);
    assert_eq!(paused["completed"], false);
    assert!(state.lock().unwrap().resumed_calls.is_empty());
    let one = (1, 0, 0, 0);
    let sbx = camp_json(P_CUR, "sandboxes", (E0, E3), ("rolling", 0), one);
    let unk = camp_json(P_AUTO, "future_kind", (E0, E1), ("canary", 0), one);
    let c1_can = tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 0, 1, 0));
    state.lock().unwrap().unfinished_pages = vec![
        (None, vec![sbx, unk], Some(P_CUR.into())),
        (Some(P_CUR.into()), vec![c1_can.clone()], None),
    ];
    let done = ctx.json("campaign --poll-interval 1s").await;
    assert_eq!(done["completed"], true);
    {
        let g = state.lock().unwrap();
        assert_eq!((g.started_bodies.len(), g.resumed_calls.len()), (1, 1));
        let sb = &g.started_bodies[0];
        assert!(sb["kind"] == "templates" && sb["from_environment_ref"] == E0);
        assert_eq!(sb["to_environment_ref"], E1);
        let rc = &g.resumed_calls[0];
        assert!(rc.1.as_deref() == Some("0") && rc.2["retry_failed"] == false);
    }
    let meta = std::fs::metadata(&ctx.state_path).unwrap();
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    let saved = ctx.read_state();
    assert_eq!(saved["campaign_ids"], json!([CAMP_1]));
    assert_eq!(saved["created_warm_pool_ids"], json!([P_TWIN]));
    let sb0 = &saved["campaign"];
    assert!(sb0["baseline"]["exclusively_on_sources"] == true);
    assert_eq!(sb0["twin_release_ids"], json!([R_TWIN]));
    // Cross-command handoff: `campaign` state drives `retire-warm-pools` `:retire` + drain gate (standalone gates live in warm_pools_tests.rs).
    let src_pool = |on, s| manual_pool(P_SRC, R_SRC, H_CODE, on, s);
    let (src_manual, sr) = (src_pool(true, (4, 0, 4)), src_pool(true, (6, 0, 6)));
    let (dg, dd) = (src_pool(false, (0, 1, 0)), src_pool(false, (0, 0, 0)));
    let ready_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4));
    let post_manual = manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2));
    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (a0, a1) = (
        auto_pool(P_AUTO, R_SRC, true),
        auto_pool(P_AUTO, R_TWIN, true),
    );
    let (t, p) = (ready_twin.clone(), post_manual.clone());
    let poll = |m: &Value, a: &Value| vec![m.clone(), t.clone(), p.clone(), a.clone()];
    let (ms, aus) = ([&sr, &dg, &dd], [&a0, &a1]);
    let seq = [(0, 0), (0, 0), (1, 1), (2, 0), (2, 1), (2, 1)].map(|(i, j)| (ms[i], aus[j]));
    ctx.edit(|g| {
        g.retire_pause = Some((Arc::clone(&entered), Arc::clone(&release)));
        g.pool_polls = seq.into_iter().map(|(m, a)| poll(m, a)).collect();
    });
    let ret_cmd = "retire-warm-pools --poll-interval 1s";
    let retired = run_holding_state_lock(&ctx, ret_cmd, &entered, &release).await;
    assert!(state.lock().unwrap().pool_polls.is_empty());
    assert_eq!(retired["completed"], true);
    assert_eq!(retired["drain_verified"], true);
    assert_eq!(state.lock().unwrap().retired_calls, vec![P_SRC]);
    let s1 = &ctx.read_state()["saved_warm_pools"][0];
    assert_eq!(s1["target_ready_slots"], 6);
    assert_eq!(s1["retired"], true);
    state.lock().unwrap().pools = vec![dd, ready_twin.clone(), post_manual];
    // Paused campaigns (operator or budget), canary-stop guards (observed rolling + failed canary), held, zero-scan, and `--timeout`.
    let c2 = |ph, g, cts| tmpl_camp(CAMP_2, (E0, E1), ph, g, cts);
    let p_low = c2("paused", 2, (1, 0, 1, 0));
    let p_bud = c2("paused", 2, (0, 0, 1, 5));
    let c2_can = c2("canary", 0, (1, 0, 1, 0));
    let mut held = c2("canary", 4, (1, 0, 0, 0));
    held["held"] = json!({ "reason": "nodes_dont_read_twins", "detail": "stale worker" });
    let zscan = c2("canary", 4, (0, 0, 0, 0));
    let one = |v: Value| (v.clone(), vec![v]);
    let r_skip = (
        c2("rolling", 2, (1, 0, 1, 0)),
        vec![c2("completed", 3, (0, 0, 0, 0))],
    );
    let c_fail = (
        c2("canary", 0, (0, 1, 0, 0)),
        vec![c2("completed", 1, (0, 0, 0, 1))],
    );
    let z2_step = (zscan.clone(), vec![zscan.clone(); 2]);
    let z3_step = (zscan.clone(), vec![zscan; 3]);
    let (pc, res_hint) = (
        "campaign --pause-at-canary",
        "--reason TEXT --if-generation 2",
    );
    let z2_cmd = "campaign --max-zero-scan-polls 2 --poll-interval 30s";
    let z3_cmd = "campaign --max-zero-scan-polls 3 --poll-interval 30s";
    let (pb0, cw, cb) = (one(p_bud.clone()), one(c2_can.clone()), one(c2_can));
    for ((init, polls), cmd, err, gets) in [
        (one(p_low), "campaign", "failed=0/5", None),
        (pb0, "campaign", res_hint, None),
        (one(p_bud), pc, "passed the canary gate", None),
        (cw, "campaign --wave-size 4", "wave_size=10", Some(1)),
        (
            cb,
            "campaign --failure-budget 2",
            "failure_budget=5",
            Some(1),
        ),
        (r_skip, pc, "passed the canary gate", Some(1)),
        (c_fail, pc, "no successful items", Some(1)),
        (one(held), "campaign", "nodes_dont_read_twins", None),
        (z2_step, z2_cmd, "0 discovered items", Some(2)),
        (z3_step, z3_cmd, "0 discovered items", Some(3)),
    ] {
        ctx.seed(CAMP_2, vec![init], polls);
        ctx.upgrade_err(cmd, err).await;
        let g = state.lock().unwrap();
        assert!(g.resumed_calls.is_empty(), "cmd={cmd}");
        assert!(gets.is_none_or(|n| g.campaign_gets == n), "cmd={cmd}");
    }
    let (fz, fc) = (
        c2("canary", 4, (0, 0, 0, 0)),
        c2("completed", 5, (0, 0, 1, 0)),
    );
    ctx.seed(CAMP_2, vec![fz.clone()], vec![fz.clone(), fz, fc]);
    let z1_cmd = "campaign --max-zero-scan-polls 2 --poll-interval 1s";
    assert_eq!(ctx.json(z1_cmd).await["completed"], true);
    // Default-mode one-item canary failure (`done=0, failed=1`) fails without starting the next source.
    let set_srcs = |srcs: Value| {
        let mut st = ctx.read_state();
        st["campaign"]["source_environments"] = srcs;
        std::fs::write(&ctx.state_path, serde_json::to_vec(&st).unwrap()).unwrap();
    };
    set_srcs(json!([E0, E2]));
    let c1_fail = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 0, 1));
    let m2_cmd = format!("campaign --from {E0} --from {E2}");
    ctx.reset_camp(CAMP_1, Vec::new(), vec![c1_fail]);
    ctx.upgrade_err(&m2_cmd, "no successful items").await;
    assert_eq!(state.lock().unwrap().started_bodies.len(), 1);
    let c1_ok = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 1, 0));
    let e0_cmd = format!("campaign --from {E0}");
    let kept_ids = ctx.read_state()["campaign_ids"].clone();
    for (init, polls, cmd) in [
        (Vec::new(), vec![c1_ok], m2_cmd.as_str()),
        (vec![c1_can.clone()], vec![c1_can.clone()], e0_cmd.as_str()),
    ] {
        ctx.edit(|g| {
            g.on_poll_default = Some(E3.into());
            g.reset_run(CAMP_1, init.clone(), polls.clone());
        });
        let d_err = ctx.err(cmd).await;
        assert!(matches!(d_err, CliError::Argument(m) if m.contains("no longer")));
        {
            let mut g = state.lock().unwrap();
            assert!(g.started_bodies.len() <= 1 && g.resumed_calls.is_empty());
            g.release_gets = 0;
            g.on_poll_cluster = Some(P_CUR.into());
            g.reset_run(CAMP_1, init, polls);
        }
        let cm = ctx.err(cmd).await;
        assert!(matches!(
            cm,
            CliError::StateFile(StateFileError::ClusterMismatch { .. })
        ));
        let g = state.lock().unwrap();
        assert!(g.started_bodies.len() <= 1 && g.resumed_calls.is_empty() && g.release_gets == 1);
        assert_eq!(ctx.read_state()["campaign_ids"], kept_ids);
    }
    set_srcs(json!([E0]));
    state.lock().unwrap().cluster_id = CLUSTER_ID.into();
    let c1_pend_roll = tmpl_camp(CAMP_1, (E0, E1), "rolling", 1, (1, 1, 1, 0));
    let pr = vec![c1_pend_roll];
    ctx.edit(|g| {
        g.on_poll_default = Some(E3.into());
        g.reset_run(CAMP_1, pr.clone(), pr);
    });
    let t_roll = tokio::time::Instant::now();
    let roll_cmd = "campaign --timeout 60s --poll-interval 15s --json";
    let (_, roll_out) = ctx
        .upgrade_err(roll_cmd, "no longer the cluster default")
        .await;
    assert!(t_roll.elapsed() < Duration::from_secs(1));
    let roll_v: Value = serde_json::from_str(&roll_out).unwrap();
    assert_eq!(roll_v["completed"], false);
    assert_eq!(roll_v["campaigns"][0]["campaign_id"], CAMP_1);
    assert_eq!(roll_v["campaigns"][0]["phase"], "rolling");
    state.lock().unwrap().policy["default_environment_ref"] = json!(E1);
    // `409` start-attach + `:resume` races (`Rolling` polls on; `Completed` skips extra GET); unadvanced surfaces API error.
    let c1_roll = tmpl_camp(CAMP_1, (E0, E1), "rolling", 1, (0, 1, 1, 0));
    let c1_done = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 1, 0));
    let r_polls = vec![c1_can.clone(), c1_roll, c1_done.clone()];
    ctx.edit(|g| {
        (g.start_conflict_attach, g.resume_race_status) =
            (Some(c1_can.clone()), Some(StatusCode::PRECONDITION_FAILED));
        g.reset_run(CAMP_1, Vec::new(), r_polls);
    });
    let race_ok = ctx.json("campaign --poll-interval 1s").await;
    assert_eq!(race_ok["completed"], true);
    assert_eq!(race_ok["campaigns"][0]["attached_existing"], true);
    let c_polls = vec![c1_can.clone(), c1_done.clone(), Value::Null];
    ctx.edit(|g| {
        g.resume_race_status = Some(StatusCode::CONFLICT);
        g.seed_camp(CAMP_1, vec![c1_can.clone()], c_polls);
    });
    let ref_ok = ctx.json("campaign --poll-interval 1s").await;
    assert_eq!(ref_ok["completed"], true);
    assert_eq!(state.lock().unwrap().campaign_gets, 2);
    for code in [StatusCode::CONFLICT, StatusCode::PRECONDITION_FAILED] {
        ctx.edit(|g| {
            g.resume_race_status = Some(code);
            g.seed_camp(CAMP_1, vec![c1_can.clone()], vec![c1_can.clone(); 2]);
        });
        let err = ctx.err("campaign").await;
        assert!(matches!(err, CliError::Api { status, .. } if status == code.as_u16()));
        assert_eq!(state.lock().unwrap().resumed_calls.len(), 1);
    }
    ctx.edit(|g| {
        g.campaign_poll_delay = Some(Duration::from_secs(5));
        g.reset_run(CAMP_1, Vec::new(), vec![c1_can.clone()]);
    });
    let start = tokio::time::Instant::now();
    let m_cmd = format!("campaign --from {E0} --from {E2} --timeout 2s --poll-interval 1s");
    ctx.upgrade_err(&m_cmd, "timed out after 2s").await;
    assert!(start.elapsed() < Duration::from_secs(5));
    ctx.edit(|g| assert_eq!((g.started_bodies.len(), g.resumed_calls.len()), (1, 0)));
    // Preflight GET timeout omits `while starting`; start and resume POST timeouts preserve `runtime campaign list`.
    ctx.edit(|g| {
        (g.campaign_poll_delay, g.policy_gets, g.delay_policy_at) =
            (None, 0, Some((2, Duration::from_secs(5))));
        g.started_bodies.clear();
    });
    let t2 = "campaign --timeout 2s";
    let (pre_s, _) = ctx.upgrade_err(t2, "before starting").await;
    assert!(!pre_s.contains("while starting") && !pre_s.contains("runtime campaign list"));
    assert!(state.lock().unwrap().started_bodies.is_empty());
    state.lock().unwrap().start_delay = Some(Duration::from_secs(5));
    let (post_s, _) = ctx.upgrade_err(t2, "while starting").await;
    assert!(post_s.contains("runtime campaign list"));
    ctx.edit(|g| {
        (g.start_delay, g.resume_delay) = (None, Some(Duration::from_secs(5)));
        g.seed_camp(CAMP_1, vec![c1_can.clone()], vec![c1_can.clone()]);
    });
    let _ = ctx.upgrade_err(t2, "runtime campaign list").await;
    state.lock().unwrap().resume_delay = None;
    ctx.edit(|g| {
        g.start_conflict_attach = Some(c1_can.clone());
        g.unfinished_list_delay = Some(Duration::from_secs(5));
        g.reset_run(CAMP_1, Vec::new(), vec![c1_can.clone()]);
    });
    let (att_s, _) = ctx.upgrade_err(t2, "looking up existing").await;
    assert!(att_s.contains("409") && att_s.contains("conflict"));
    assert!(!att_s.contains("before starting") && !att_s.contains("while starting"));
    let c_amb = tmpl_camp(R_TAG, (E0, E1), "canary", 0, (1, 0, 0, 0));
    for (rec_list, expect_rec) in [(vec![c_amb], true), (Vec::new(), false)] {
        ctx.edit(|g| {
            (g.bad_start_response, g.campaign_list_polls) = (true, vec![Vec::new(), rec_list]);
            g.reset_run(CAMP_1, Vec::new(), vec![c1_can.clone()]);
        });
        let needle = [R_TAG, "runtime campaign list"][usize::from(!expect_rec)];
        let (_, dec_out) = ctx.upgrade_err("campaign --json", needle).await;
        let dec_v: Value = serde_json::from_str(&dec_out).unwrap();
        let dec_f = dec_v["failure"].as_str().unwrap();
        assert_eq!(dec_v["completed"], false);
        assert!(dec_f.contains("decode"));
        assert!(
            !ctx.read_state()["campaign_ids"]
                .as_array()
                .unwrap()
                .contains(&json!(R_TAG))
        );
        if expect_rec {
            let ids = dec_v["campaign_ids"].as_array().unwrap();
            assert!(dec_f.contains(R_TAG) && ids.contains(&json!(R_TAG)));
        } else {
            assert!(dec_f.contains("unknown") && dec_f.contains("runtime campaign list"));
        }
    }
    // Prior target history without a saved baseline allows attaching existing campaigns (any `--from` order), refusing fresh starts before POST.
    let pv = |s: &str| serde_json::from_str::<Value>(s).unwrap();
    let c2_done = c2("completed", 1, (0, 0, 1, 0));
    let c2_ab = c2("aborted", 1, (1, 0, 0, 0));
    let a_done = tmpl_camp(CAMP_2, (E2, E1), "completed", 1, (0, 0, 1, 0));
    let r_src = release_json(R_SRC, H_CODE, &["latest"]);
    let base_rels = [r_src, release_json(R_TWIN, H_CODE, &[])];
    let r_pools = vec![src_manual.clone(), ready_twin.clone()];
    let c1_pair = vec![c1_can.clone(), c1_done.clone()];
    let no_base_msg = "without a saved rollback baseline";
    let att_a = vec![vec![c1_can.clone()], vec![c2_done, c1_can.clone()]];
    let p_a = (att_a, vec![vec![a_done.clone()]; 2], Value::Null);
    let att_b = vec![vec![c2_ab.clone(), c1_can.clone()]; 2];
    let p_b = (att_b, vec![vec![c2_ab]; 2], json!([CAMP_2]));
    for (att_polls, list_polls, exp_ids) in [p_a, p_b] {
        ctx.reset().await.unwrap();
        ctx.edit(|g| {
            (g.releases, g.pools) = (base_rels.to_vec(), r_pools.clone());
            g.campaign_list_polls = att_polls;
            g.reset_run(CAMP_1, vec![c1_can.clone()], c1_pair.clone());
        });
        let raced = ctx.json("campaign --poll-interval 1s").await;
        let rs = ctx.read_state();
        let w_skip = raced["warnings"].to_string().contains("snapshot skipped");
        assert!(w_skip && rs["campaign"]["baseline"].is_null());
        let no_post = state.lock().unwrap().started_bodies.is_empty();
        assert!(no_post && rs["campaign_ids"] == json!([CAMP_2, CAMP_1]));
        ctx.reset().await.unwrap();
        ctx.edit(|g| {
            (g.releases, g.pools) = (base_rels.to_vec(), r_pools.clone());
            g.campaign_list_polls = list_polls;
            g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
        });
        let f_cmd = format!("campaign --from {E0} --json");
        let (_, nb) = ctx.upgrade_err(&f_cmd, no_base_msg).await;
        assert!(state.lock().unwrap().started_bodies.is_empty() && pv(&nb)["completed"] == false);
        assert_eq!(ctx.read_state()["campaign_ids"], exp_ids);
    }
    let e2_can = tmpl_camp(CAMP_1, (E2, E1), "canary", 0, (1, 0, 1, 0));
    let e2_done = tmpl_camp(CAMP_1, (E2, E1), "completed", 1, (0, 0, 1, 0));
    let e2_pair = vec![e2_can.clone(), e2_done];
    for ord in [format!("{E0} --from {E2}"), format!("{E2} --from {E0}")] {
        ctx.reset().await.unwrap();
        ctx.edit(|g| {
            (g.releases, g.pools) = (base_rels.to_vec(), r_pools.clone());
            g.campaign_list_polls = vec![vec![a_done.clone(), e2_can.clone()]; 2];
            g.reset_run(CAMP_1, vec![e2_can.clone()], e2_pair.clone());
        });
        let o_cmd = format!("campaign --from {ord} --poll-interval 1s --json");
        let (_, ob) = ctx.upgrade_err(&o_cmd, no_base_msg).await;
        assert!(pv(&ob)["completed"] == false && pv(&ob)["campaigns"][0]["campaign_id"] == CAMP_1);
        assert!(state.lock().unwrap().started_bodies.is_empty());
    }
    // Pre-POST release-ID swap, baseline refresh (`release_ids`), stale-baseline `source_environments` preservation, and multi-source revalidation.
    ctx.reset().await.unwrap();
    let one_rel = vec![base_rels[0].clone()];
    ctx.edit(|g| {
        (g.releases, g.pools, g.release_gets) = (one_rel.clone(), vec![src_manual.clone()], 0);
        g.swap_release_once = Some(release_json(R_POST, H_POST, &["latest"]));
        g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
    });
    let sw_err = ctx.err("campaign").await;
    assert!(matches!(sw_err, CliError::Argument(m) if m.contains("release inventory changed")));
    let d5 = Some((2, Duration::from_secs(5)));
    ctx.edit(|g| (g.releases, g.policy_gets, g.delay_policy_at) = (one_rel.clone(), 0, d5));
    let _ = ctx.err("campaign --timeout 2s").await;
    let b0 = &ctx.read_state()["campaign"]["baseline"];
    assert_eq!(b0["non_target_releases"], 1);
    ctx.edit(|g| {
        (g.delay_policy_at, g.on_complete_spawn_twins) = (None, true);
        g.population["environments"][0]["template_releases"] = json!(2);
        g.releases.push(release_json(R_POST, H_POST, &["latest"]));
    });
    let r2 = ctx.json("campaign --poll-interval 1s").await;
    let rb = &ctx.read_state()["campaign"]["baseline"];
    let has_rp = rb["release_ids"].to_string().contains(R_POST);
    assert!(r2["completed"] == true && rb["non_target_releases"] == 2 && has_rp);
    let e2_c2 = tmpl_camp(CAMP_2, (E2, E1), "canary", 0, (1, 0, 1, 0));
    ctx.edit(|g| {
        g.on_complete_spawn_twins = false;
        g.reset_run(CAMP_2, vec![e2_c2.clone()], vec![e2_c2]);
    });
    let ad_msg = "not part of the saved rollback baseline";
    let (_, ad_out) = ctx.upgrade_err("campaign --json", ad_msg).await;
    assert!(pv(&ad_out)["completed"] == false && state.lock().unwrap().resumed_calls.is_empty());
    let st_ad = ctx.read_state();
    assert_eq!(st_ad["campaign_ids"], json!([CAMP_1]));
    assert_eq!(st_ad["campaign"]["source_environments"], json!([E0]));
    ctx.edit(|g| {
        g.population["environments"][0]["template_releases"] = json!(3);
        g.reset_run(CAMP_1, vec![c1_can.clone()], c1_pair.clone());
    });
    let m_both = format!("campaign --from {E0} --from {E2} --poll-interval 1s --json");
    let stale_msg = "saved rollback baseline no longer matches";
    let (_, st_out) = ctx.upgrade_err(&m_both, stale_msg).await;
    let sc0 = &pv(&st_out)["campaigns"][0];
    assert!(sc0["campaign_id"] == CAMP_1 && sc0["attached_existing"] == true);
    let se = &ctx.read_state()["campaign"]["source_environments"];
    assert!(state.lock().unwrap().started_bodies.is_empty() && se == &json!([E0]));
    ctx.reset().await.unwrap();
    let pe0 = pop_env(E0, "deprecated", false, 1);
    let pe2 = pop_env(E2, "deprecated", false, 1);
    let pe1 = pop_env(E1, "allowed", true, 0);
    ctx.edit(|g| {
        g.population["environments"] = json!([pe0.clone(), pe2.clone(), pe1.clone()]);
        (g.releases, g.pools) = (one_rel.clone(), vec![src_manual.clone()]);
        g.on_complete_publish_source = true;
        g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
    });
    ctx.upgrade_err(&m_both, stale_msg).await;
    let n_post = state.lock().unwrap().started_bodies.len();
    assert!(n_post == 1 && ctx.read_state()["campaign_ids"] == json!([CAMP_1]));
    ctx.reset().await.unwrap();
    ctx.edit(|g| {
        g.population["environments"] = json!([pe0.clone(), pe2, pe1.clone()]);
        (g.releases, g.pools, g.release_gets) = (one_rel, vec![src_manual.clone()], 0);
        g.on_release_get_default = Some((3, E3.into()));
        g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
    });
    let rd_err = ctx.err(&m_both).await;
    assert!(matches!(rd_err, CliError::Argument(m) if m.contains("no longer")));
    assert_eq!(state.lock().unwrap().started_bodies.len(), 1);
    ctx.edit(|g| g.population["environments"] = json!([pe0, pe1]));
    ctx.reset().await.unwrap();
    ctx.edit(|g| {
        (g.releases, g.pools) = (vec![base_rels[0].clone()], vec![src_manual.clone()]);
        (g.on_complete_spawn_twins, g.on_complete_spawn_other_camp) = (true, true);
        g.reset_run(CAMP_1, Vec::new(), vec![c1_done.clone()]);
    });
    let (_, conc_out) = ctx
        .upgrade_err("campaign --json", "concurrent template campaign")
        .await;
    let conc_state = ctx.read_state();
    assert_eq!(pv(&conc_out)["completed"], false);
    assert!(conc_state["campaign"].get("twin_release_ids").is_none());
    assert!(conc_state.get("created_warm_pool_ids").is_none());
    // Poll HTTP failure on the first campaign invocation refuses competing campaigns and saves confirmed twins otherwise.
    ctx.reset().await.unwrap();
    ctx.edit(|g| {
        (g.releases, g.pools) = (vec![base_rels[0].clone()], vec![src_manual.clone()]);
        (g.on_complete_spawn_twins, g.on_complete_spawn_other_camp) = (true, true);
        g.reset_run(CAMP_1, Vec::new(), vec![Value::Null]);
    });
    let (comp_sum, _) = ctx.upgrade_err("campaign", "API error (HTTP 500)").await;
    assert!(comp_sum.contains("concurrent template campaign"));
    let comp_state = ctx.read_state();
    assert!(comp_state["campaign"].get("twin_release_ids").is_none());
    assert!(comp_state.get("created_warm_pool_ids").is_none());
    ctx.reset().await.unwrap();
    ctx.edit(|g| {
        (g.releases, g.pools) = (vec![base_rels[0].clone()], vec![src_manual]);
        g.on_complete_spawn_twins = true;
        g.reset_run(CAMP_1, Vec::new(), vec![Value::Null]);
    });
    let api_err = ctx.err("campaign").await;
    assert!(matches!(api_err, CliError::Api { status: 500, .. }));
    let rec_st = ctx.read_state();
    assert_eq!(rec_st["campaign"]["twin_release_ids"], json!([R_TWIN]));
    assert_eq!(rec_st["created_warm_pool_ids"], json!([P_TWIN]));
    for (cmd, is_json) in [("campaign", false), ("campaign --json", true)] {
        ctx.edit(|g| {
            g.population["invalid"] = pop_bucket(1);
            g.seed_camp(CAMP_1, vec![c1_can.clone()], vec![Value::Null]);
        });
        let (sum, out) = ctx.upgrade_err(cmd, "API error (HTTP 500)").await;
        assert!(sum.contains("failed to sync campaign twins"));
        if is_json {
            let v = pv(&out);
            let f = v["failure"].as_str().unwrap();
            assert_eq!(v["completed"], false);
            assert!(f.contains("API error (HTTP 500)") && f.contains("failed to sync"));
        } else {
            assert!(out.contains("Note: failed to sync campaign twins"));
        }
    }
    state.lock().unwrap().population["invalid"] = pop_bucket(0);
    // Saved campaign IDs alone (empty history) and terminal reconciliation each sync twins; persistent drift fails.
    let pr0 = rel_at(CAMP_1, H_POST, &["latest"], "2026-12-08T00:01:00Z");
    let pr1 = rel_at(CAMP_2, H_POST, &[], "2026-12-08T00:01:01Z");
    ctx.edit(|g| {
        g.started_bodies.clear();
        g.policy["environments"][0]["state"] = json!("blocked");
        (g.unfinished_pages, g.release_tag_mutations) = (vec![(None, Vec::new(), None)], 3);
        g.releases.extend([pr0, pr1]);
    });
    let saved_only = ctx.json("campaign").await;
    assert!(saved_only["sources"] == json!([]) && saved_only["campaign_ids"] == json!([]));
    assert!(state.lock().unwrap().started_bodies.is_empty());
    let tw0 = &ctx.read_state()["campaign"]["twin_release_ids"];
    assert_eq!(tw0, &json!([R_TWIN, CAMP_2]));
    let done_c2 = tmpl_camp(CAMP_2, (E0, E1), "completed", 1, (0, 0, 1, 0));
    ctx.edit(|g| {
        g.unfinished_pages = vec![(None, vec![done_c2], None)];
        g.releases.push(release_json(P_CUR, H_CODE, &[]));
    });
    assert_eq!(ctx.json("campaign").await["campaign_ids"], json!([CAMP_2]));
    let synced = ctx.read_state();
    assert!(state.lock().unwrap().started_bodies.is_empty());
    assert_eq!(synced["campaign_ids"], json!([CAMP_1, CAMP_2]));
    let tw1 = &synced["campaign"]["twin_release_ids"];
    assert_eq!(tw1, &json!([R_TWIN, CAMP_2, P_CUR]));
    // Stable-but-unconfirmed `sync_campaign_twins` fails immediately on the first snapshot; persistent tag drift fails on deadline.
    ctx.edit(|g| (g.population["invalid"], g.release_gets) = (pop_bucket(1), 0));
    let t_unconf = tokio::time::Instant::now();
    ctx.upgrade_err("campaign --timeout 3600s --json", "not be confirmed")
        .await;
    assert!(t_unconf.elapsed() < Duration::from_millis(250));
    assert_eq!(state.lock().unwrap().release_gets, 3);
    ctx.edit(|g| (g.population["invalid"], g.release_tag_mutations) = (pop_bucket(0), 20));
    let (_, s1) = ctx
        .upgrade_err("campaign --timeout 1s --json", "sync")
        .await;
    assert_eq!(pv(&s1)["completed"], false);
    ctx.edit(|g| {
        (
            g.release_gets,
            g.release_tag_mutations,
            g.fail_release_get_at,
        ) = (0, 0, Some(2))
    });
    let (_, s2) = ctx
        .upgrade_err("campaign --json", "API error (HTTP 500)")
        .await;
    let v2 = pv(&s2);
    let f2 = v2["failure"].as_str().unwrap();
    assert_eq!(v2["completed"], false);
    assert!(f2.contains("API error (HTTP 500)") && f2.contains("sync failed"));
}
