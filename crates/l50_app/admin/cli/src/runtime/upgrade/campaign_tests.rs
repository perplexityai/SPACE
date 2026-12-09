use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Path as AxumPath, Query, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
};
use clap::Parser;
use pplx_space_execution_catalog::catalog::initial_environment_reference;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

use super::{
    UpgradePolicy, UpgradePopulation, UpgradeState,
    state::{ClusterIdentity, StateFileError},
    support::{
        PreCampaignBaseline, WireTemplateRelease, discover_sources, discover_twins,
        mark_warm_pools_retired, pool_shape_key, record_saved_warm_pools, to_saved_config,
    },
    warm_pools::{
        DrainGateSpec, PoolOrigin, PreservedTwinMap, classify_pool_origins,
        count_open_retired_slots, evaluate_drain_gate,
    },
};
use crate::{
    admin_client::{AdminClient, CliError, WarmPoolConfigResponse},
    cli::{Cli, Commands, RuntimeCommands},
    runtime::tests::{E0, E1, if_match, with_server},
};

const E2: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";
const E3: &str = "sha256:3333333333333333333333333333333333333333333333333333333333333333";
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

fn camp_json(
    id: &str,
    kind: &str,
    (from, to): (&str, &str),
    (phase, generation): (&str, u64),
    c: (u64, u64, u64, u64),
    held: Option<(&str, &str)>,
) -> Value {
    json!({
        "id": id, "kind": kind, "from_environment_ref": from, "to_environment_ref": to,
        "phase": phase, "generation": generation, "failure_budget": 5, "updated_by_user_id": null,
        "items": { "pending": c.0, "in_flight": c.1, "done": c.2, "failed": c.3, "skipped": 0 },
        "held": held.map(|(r, d)| json!({ "reason": r, "detail": d })),
    })
}

fn tmpl_camp(id: &str, edge: (&str, &str), ph: &str, g: u64, c: (u64, u64, u64, u64)) -> Value {
    camp_json(id, "templates", edge, (ph, g), c, None)
}

#[tokio::test]
async fn cli_validation_source_ranking_twin_discovery_and_pool_origin_invariants() {
    for (cmdline, valid) in [
        (format!("campaign --to {E1}"), true),
        (format!("campaign --to {E1} --canary-size 0"), true),
        (format!("campaign --to {E1} --canary-size 2"), false),
        (format!("campaign --to {E1} --wave-size 0"), false),
        (format!("campaign --to {E1} --failure-budget 0"), false),
        (format!("campaign --to {E1} --max-zero-scan-polls 0"), false),
        (
            format!("retire-warm-pools --to {E1} --allow-twinless-disable"),
            true,
        ),
        ("retire-warm-pools".into(), false),
    ] {
        assert_eq!(parses(&cmdline), valid, "cmdline: {cmdline}");
    }
    let client = AdminClient::new("http://127.0.0.1:9", "synthetic-token").unwrap();
    for bad in [
        format!("campaign --from {E0} --to {E0}"),
        format!("campaign --to {E1} --canary-size 0 --pause-at-canary"),
        format!("campaign --to {E1} --reason {}", "x".repeat(981)),
        format!("retire-warm-pools --from {E0} --to {E0}"),
    ] {
        assert!(matches!(
            client.runtime_command(upgrade_cmd(&bad)).await,
            Err(CliError::Argument(_))
        ));
    }

    // Pure `discover_sources`: ranks active/prior default ahead of allowed ahead of deprecated, includes unbound via initial env, skips empty/blocked.
    let [e0, e1, e2, e3] = [E0, E1, E2, E3].map(|s| s.parse().unwrap());
    let policy: UpgradePolicy = serde_json::from_value(json!({
        "generation": 5, "default_environment_ref": E1, "legacy_unbound_allowed": true,
        "environments": [
            { "environment_ref": E0, "state": "deprecated", "is_default": false },
            { "environment_ref": E2, "state": "allowed", "is_default": false },
            { "environment_ref": E3, "state": "allowed", "is_default": false },
            { "environment_ref": E1, "state": "allowed", "is_default": true },
        ],
    }))
    .unwrap();
    let pop: UpgradePopulation = serde_json::from_value(json!({
        "generation": 5,
        "environments": [pop_env(E0, "deprecated", false, 1), pop_env(E2, "allowed", false, 3), pop_env(E3, "allowed", false, 0)],
        "unbound": pop_bucket(2), "unrecorded": pop_bucket(0), "invalid": pop_bucket(1),
    }))
    .unwrap();
    let (sources, skipped) = discover_sources(&[], e1, &policy, &pop, Some(e0));
    assert_eq!(sources, vec![e0, e2, initial_environment_reference()]);
    assert_eq!(skipped, vec![e3]);
    let sparse_pol: UpgradePolicy = serde_json::from_value(json!({
        "generation": 5, "default_environment_ref": E1, "legacy_unbound_allowed": false,
        "environments": [{ "environment_ref": E1, "state": "allowed", "is_default": true }],
    }))
    .unwrap();
    let sparse_srcs = discover_sources(&[], e1, &sparse_pol, &pop, None).0;
    assert!(sparse_srcs.contains(&e2));

    // Pure `discover_twins` + `classify_pool_origins` + `evaluate_drain_gate`.
    let cluster = ClusterIdentity {
        id: uuid(CLUSTER_ID),
        name: "alpha".into(),
    };
    let no_base = UpgradeState::new(&cluster);
    let mut state = UpgradeState::new(&cluster);
    state.campaign.record_sources([e0]);
    state.campaign.record_baseline(PreCampaignBaseline {
        exclusively_on_sources: false,
        non_target_releases: Some(1),
        release_ids: vec![uuid(R_SRC), uuid(R_POST)],
        pool_ids: vec![uuid(P_SRC), uuid(P_POST)],
        build_keys: vec![
            format!("code-runtime@{}", H_CODE.trim_start_matches("sha256:")),
            format!("code-runtime@{}", H_POST.trim_start_matches("sha256:")),
        ],
    });
    let releases: Vec<WireTemplateRelease> = serde_json::from_value(json!([
        release_json(R_SRC, H_CODE, &["latest"]),
        release_json(R_TWIN, H_CODE, &[]),
        release_json(R_TAG, H_CODE, &["canary"]),
        release_json(R_POST, H_POST, &["latest"]),
    ]))
    .unwrap();
    let pools: Vec<WarmPoolConfigResponse> = serde_json::from_value(json!([
        manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
        manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)),
        manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2)),
    ]))
    .unwrap();

    // Without a confirmed pre-campaign baseline, untagged releases aren't inferred as target twins.
    let no_twins = discover_twins(&releases, &pools, &no_base, true);
    assert_eq!(no_twins, (vec![], vec![]));
    assert_eq!(
        discover_twins(&releases, &pools, &state, false),
        (vec![], vec![])
    );
    let (twins, twin_pools) = discover_twins(&releases, &pools, &state, true);
    assert_eq!(
        (&twins[..], &twin_pools[..]),
        (&[uuid(R_TWIN)][..], &[uuid(P_TWIN)][..])
    );
    const H_LATE: &str = "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
    const H_SOLO: &str = "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    let late: Vec<WireTemplateRelease> = serde_json::from_value(json!([
        rel_at(CAMP_1, H_LATE, &["latest"], "2026-12-08T00:01:00Z"),
        rel_at(CAMP_2, H_LATE, &[], "2026-12-08T00:01:01Z"),
        rel_at(P_AUTO, H_SOLO, &[], "2026-12-08T00:02:00Z"),
    ]))
    .unwrap();
    assert_eq!(
        discover_twins(&late, &[], &state, true).0,
        vec![uuid(CAMP_2)]
    );
    state.campaign.twin_release_ids = twins;
    state.created_warm_pool_ids = twin_pools;

    let classify = |ps: &[WarmPoolConfigResponse], st: &UpgradeState, c, stab| {
        classify_pool_origins(ps, &releases, st, &[e0], c, stab)
    };
    let is_unv = |o: PoolOrigin| matches!(o, PoolOrigin::Unverified(_));
    let origins = classify(&pools, &state, (1, 0, 1), (true, true));
    assert_eq!(origins[&uuid(P_SRC)], PoolOrigin::PreUpgradeSource);
    assert_eq!(origins[&uuid(P_TWIN)], PoolOrigin::TargetTwin);
    assert_eq!(origins[&uuid(P_POST)], PoolOrigin::PostCutoverBuild);
    let u_post = classify(&pools, &state, (1, 0, 1), (true, false))[&uuid(P_POST)];
    let u_other = classify(&pools, &state, (1, 1, 1), (true, true))[&uuid(P_SRC)];
    let unconf = classify(&pools, &state, (2, 0, 2), (true, true));
    assert!(is_unv(u_post) && is_unv(u_other));
    assert!(is_unv(unconf[&uuid(P_TWIN)]) && is_unv(unconf[&uuid(P_SRC)]));

    const H_NEW: &str = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
    let pb: Vec<WarmPoolConfigResponse> = serde_json::from_value(json!([
        manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4)),
        manual_pool(P_CUR, CAMP_2, H_NEW, true, (2, 0, 2)),
    ]))
    .unwrap();
    let pb_ok = classify(&pb, &state, (1, 0, 1), (true, true))[&uuid(P_CUR)];
    assert_eq!(pb_ok, PoolOrigin::PostCutoverBuild);
    let pb_bad = classify(&pb, &state, (2, 0, 1), (true, true))[&uuid(P_CUR)];
    assert!(is_unv(pb_bad));

    // Drain gate fails closed on unclassified autoscaler pools, re-enabled retired manual pools, and mutated twin shape/capacity.
    let gate_for = |ps, orig, st, tw, ret| {
        DrainGateSpec::new((ps, &releases, orig), st, &[e0], (tw, ret), (0, 1), true)
    };
    let has_issue = |ps: &[WarmPoolConfigResponse], g: &DrainGateSpec, needle: &str| {
        evaluate_drain_gate(ps, g, 0)
            .iter()
            .any(|m| m.contains(needle))
    };
    let auto_only: Vec<WarmPoolConfigResponse> =
        serde_json::from_value(json!([auto_pool(P_AUTO, R_SRC, true)])).unwrap();
    let auto_orig = classify(&auto_only, &no_base, (1, 0, 1), (true, true));
    let empty_tw = PreservedTwinMap::new();
    let auto_gate = gate_for(&auto_only, &auto_orig, &no_base, empty_tw, vec![]);
    assert!(has_issue(&auto_only, &auto_gate, "cannot be verified"));

    let s0 = (Some(uuid(R_TWIN)), pool_shape_key(&pools[0]));
    let preserved = PreservedTwinMap::from([(uuid(P_TWIN), vec![s0.clone()])]);
    let m_gate = gate_for(&pools, &origins, &state, preserved, vec![uuid(P_SRC)]);
    assert!(has_issue(&pools, &m_gate, "retired source manual"));
    let mut reshaped = pools.clone();
    reshaped[0].enabled = false;
    reshaped[1].disk_mib = Some(20480);
    reshaped[2].enabled = false;
    let ext_gate = gate_for(&pools, &origins, &state, PreservedTwinMap::new(), vec![]);
    assert_eq!(count_open_retired_slots(&reshaped, &m_gate), 4);
    assert_eq!(count_open_retired_slots(&reshaped, &ext_gate), 4);
    reshaped[0].ready_slots = 0;
    assert_eq!(count_open_retired_slots(&reshaped, &m_gate), 0);
    assert!(has_issue(&reshaped, &m_gate, "shape changed during drain"));
    let s1 = (Some(uuid(R_TWIN)), pool_shape_key(&reshaped[1]));
    let shared_tw = PreservedTwinMap::from([(uuid(P_TWIN), vec![s0, s1])]);
    let sh_gate = gate_for(&pools, &origins, &state, shared_tw, vec![uuid(P_SRC)]);
    assert!(has_issue(&reshaped, &sh_gate, "shape changed during drain"));
    reshaped[1].disk_mib = pools[0].disk_mib;
    reshaped[1].target_ready_slots = 0;
    assert!(has_issue(&reshaped, &m_gate, "lost readiness"));

    // Pending `saved_warm_pools` snapshots refresh on retry until retirement is confirmed.
    let saved_cfg = |slots: u32| {
        let raw = manual_pool(P_SRC, R_SRC, H_CODE, true, (slots, 0, slots));
        let row: WarmPoolConfigResponse = serde_json::from_value(raw).unwrap();
        to_saved_config(&row, Some(uuid(P_TWIN))).unwrap()
    };
    let mut saved_list = Vec::new();
    assert!(record_saved_warm_pools(
        &mut saved_list,
        [saved_cfg(4)],
        false
    ));
    assert!(record_saved_warm_pools(
        &mut saved_list,
        [saved_cfg(8)],
        false
    ));
    assert!(mark_warm_pools_retired(&mut saved_list, &[uuid(P_SRC)]));
    assert!(!record_saved_warm_pools(
        &mut saved_list,
        [saved_cfg(1)],
        false
    ));
    assert_eq!(saved_list[0].target_ready_slots, 8);
}

#[derive(Default)]
struct UpgradeMock {
    cluster_id: String,
    policy: Value,
    population: Value,
    releases: Vec<Value>,
    release_tag_mutations: usize,
    pools: Vec<Value>,
    pool_polls: Vec<Vec<Value>>,
    campaign_list_polls: Vec<Vec<Value>>,
    unfinished_pages: Vec<(Option<String>, Vec<Value>, Option<String>)>,
    campaign_polls: BTreeMap<String, Vec<Value>>,
    start_delay: Option<Duration>,
    start_pause: Option<(Arc<Notify>, Arc<Notify>)>,
    resume_delay: Option<Duration>,
    campaign_poll_delay: Option<Duration>,
    campaign_gets: usize,
    started_bodies: Vec<Value>,
    resumed_calls: Vec<(String, Option<String>, Value)>,
    retired_calls: Vec<String>,
    retire_status: Option<StatusCode>,
    retire_pause: Option<(Arc<Notify>, Arc<Notify>)>,
    on_complete_spawn_twins: bool,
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
}

async fn list_campaigns_handler(
    State(s): State<SharedMock>,
    Query(q): Query<BTreeMap<String, String>>,
) -> Json<Value> {
    let after = q.get("after").cloned();
    let unfinished = q.get("unfinished").is_some_and(|v| v == "true");
    let keep =
        |c: &Value| !unfinished || !matches!(c["phase"].as_str(), Some("completed" | "aborted"));
    let mut g = s.lock().await;
    let (raw, next) = if after.is_none() && !g.campaign_list_polls.is_empty() {
        (g.campaign_list_polls.remove(0), None)
    } else {
        g.unfinished_pages
            .iter()
            .find(|(c, _, _)| *c == after)
            .map_or((Vec::new(), None), |(_, v, n)| (v.clone(), n.clone()))
    };
    let items: Vec<Value> = raw.into_iter().filter(keep).collect();
    Json(json!({ "campaigns": items, "next_after": next }))
}

async fn start_campaign_handler(
    State(s): State<SharedMock>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let (delay, pause) = {
        let mut g = s.lock().await;
        (g.start_delay, g.start_pause.take())
    };
    if let Some((entered, release)) = pause {
        entered.notify_one();
        release.notified().await;
    }
    if let Some(d) = delay {
        tokio::time::sleep(d).await;
    }
    let mut g = s.lock().await;
    let id = if g.started_bodies.is_empty() {
        CAMP_1
    } else {
        CAMP_2
    };
    g.started_bodies.push(body);
    let resp = json!({ "id": id, "phase": "canary", "generation": 0 });
    (StatusCode::CREATED, Json(resp))
}

async fn get_campaign_handler(
    State(s): State<SharedMock>,
    AxumPath(spec): AxumPath<String>,
) -> impl IntoResponse {
    let delay = s.lock().await.campaign_poll_delay;
    if let Some(d) = delay {
        tokio::time::sleep(d).await;
    }
    let mut g = s.lock().await;
    g.campaign_gets += 1;
    let q = g.campaign_polls.get_mut(&spec).expect("poll seeded");
    let next = if q.len() > 1 {
        q.remove(0)
    } else {
        q[0].clone()
    };
    if next.is_null() {
        let err = Json(json!({ "error": "poll failed" }));
        return (StatusCode::INTERNAL_SERVER_ERROR, err).into_response();
    }
    if let Some(def) = g.on_poll_default.take() {
        g.policy["default_environment_ref"] = json!(def);
    }
    if let Some(cid) = g.on_poll_cluster.take() {
        g.cluster_id = cid;
    }
    if next["phase"] == "completed" && std::mem::replace(&mut g.on_complete_spawn_twins, false) {
        g.releases.extend([
            release_json(R_TWIN, H_CODE, &[]),
            release_json(R_TAG, H_CODE, &["canary"]),
            release_json(R_POST, H_POST, &[]),
        ]);
        g.pools.extend([
            manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4)),
            manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2)),
            auto_pool(P_AUTO, R_TWIN, true),
        ]);
    }
    Json(next).into_response()
}

async fn resume_campaign_handler(
    State(s): State<SharedMock>,
    AxumPath(spec): AxumPath<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Json<Value> {
    let id = spec.strip_suffix(":resume").expect("resume verb");
    let delay = {
        let mut g = s.lock().await;
        g.resumed_calls.push((id.into(), if_match(&headers), body));
        g.resume_delay
    };
    if let Some(d) = delay {
        tokio::time::sleep(d).await;
    }
    Json(json!({ "id": id, "phase": "rolling", "generation": 1, "retried": 0, "draining": 0 }))
}

async fn retire_pool_handler(
    State(s): State<SharedMock>,
    AxumPath(spec): AxumPath<String>,
) -> impl IntoResponse {
    let id = spec
        .strip_suffix(":retire")
        .expect("non-cascading :retire verb");
    let pause = s.lock().await.retire_pause.take();
    if let Some((entered, release)) = pause {
        entered.notify_one();
        release.notified().await;
    }
    let mut g = s.lock().await;
    let status = g.retire_status.unwrap_or(StatusCode::OK);
    if status == StatusCode::OK {
        g.retired_calls.push(id.into());
    }
    let body = Json(manual_pool(id, R_SRC, H_CODE, false, (0, 0, 0)));
    (status, body).into_response()
}

fn mock_app(state: SharedMock) -> Router {
    Router::new()
        .route("/admin/api/v1/cluster", get(|State(s): State<SharedMock>| async move { Json(json!({ "id": s.lock().await.cluster_id, "name": "alpha" })) }))
        .route("/admin/api/v1/runtime-environments", get(|State(s): State<SharedMock>| async move { Json(s.lock().await.policy.clone()) }))
        .route("/admin/api/v1/runtime-environments/population", get(|State(s): State<SharedMock>| async move { Json(s.lock().await.population.clone()) }))
        .route("/admin/api/v1/template-releases", get(|State(s): State<SharedMock>| async move {
            let mut g = s.lock().await;
            if g.release_tag_mutations > 0 {
                g.release_tag_mutations -= 1;
                g.releases[0]["tags"] = json!(["latest", format!("mut-{}", g.release_tag_mutations)]);
            }
            Json(g.releases.clone())
        }))
        .route("/admin/api/v1/warm-pools", get(|State(s): State<SharedMock>| async move {
            let mut g = s.lock().await;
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
    mock.campaign_polls.insert(
        CAMP_1.into(),
        vec![
            tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 1, 0, 0)),
            tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 0, 1, 0)),
            tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 0, 1, 0)),
            tmpl_camp(CAMP_1, (E0, E1), "rolling", 1, (0, 1, 1, 0)),
            tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 2, 0)),
        ],
    );
    let state = Arc::new(Mutex::new(mock));
    with_server(mock_app(Arc::clone(&state)), |client| {
        verify_http_lifecycle(TestCtx { client, state_path }, state)
    })
    .await;
}

#[cfg(unix)]
async fn verify_http_lifecycle(ctx: TestCtx, state: SharedMock) {
    use std::os::unix::fs::PermissionsExt as _;

    // Target-not-default guard rejects live run, allows dry-run without touching disk, and rejects conflicting unfinished target.
    assert!(matches!(ctx.err("campaign").await, CliError::Argument(_)));
    assert_eq!(
        ctx.json("campaign --dry-run").await["campaigns"][0]["status"],
        "planned"
    );
    assert!(!ctx.state_path.exists());
    let conflict = tmpl_camp(CAMP_2, (E0, E3), "canary", 0, (1, 0, 0, 0));
    state.lock().await.unfinished_pages = vec![(None, vec![conflict], None)];
    assert!(matches!(
        ctx.err("campaign --dry-run").await,
        CliError::Argument(_)
    ));

    // Capture baseline, promote default, pause at canary (verifying state lock across in-flight POST), then re-attach across paginated unfinished list (ignoring sandbox campaigns).
    state.lock().await.unfinished_pages = vec![(None, Vec::new(), None)];
    let cap_arg = format!("state --capture --target {E1} --json");
    let cap = upgrade_cmd_with_state(&cap_arg, Some(&ctx.state_path));
    ctx.client.runtime_command(cap).await.unwrap();
    state.lock().await.policy["default_environment_ref"] = json!(E1);

    let other_unf = tmpl_camp(CAMP_2, (E2, E3), "canary", 0, (1, 0, 0, 0));
    state.lock().await.unfinished_pages = vec![(None, vec![other_unf], None)];
    let ov_err = ctx.err(&format!("campaign --from {E0}")).await;
    assert!(matches!(ov_err, CliError::Argument(m) if m.contains("overlapped")));
    assert!(state.lock().await.started_bodies.is_empty());
    state.lock().await.unfinished_pages = vec![(None, Vec::new(), None)];

    let (c_ent, c_rel) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    state.lock().await.start_pause = Some((Arc::clone(&c_ent), Arc::clone(&c_rel)));
    let can_cmd = "campaign --pause-at-canary --poll-interval 1s";
    let paused = run_holding_state_lock(&ctx, can_cmd, &c_ent, &c_rel).await;
    assert_eq!(paused["paused_at_canary"], true);
    assert_eq!(paused["completed"], false);
    assert!(state.lock().await.resumed_calls.is_empty());

    let sbx = camp_json(
        P_CUR,
        "sandboxes",
        (E0, E3),
        ("rolling", 0),
        (1, 0, 0, 0),
        None,
    );
    let c1_can = tmpl_camp(CAMP_1, (E0, E1), "canary", 0, (1, 0, 1, 0));
    state.lock().await.unfinished_pages = vec![
        (None, vec![sbx], Some(P_CUR.into())),
        (Some(P_CUR.into()), vec![c1_can.clone()], None),
    ];
    let done = ctx.json("campaign --poll-interval 1s").await;
    assert_eq!(done["completed"], true);
    {
        let g = state.lock().await;
        assert_eq!((g.started_bodies.len(), g.resumed_calls.len()), (1, 1));
        assert_eq!(g.resumed_calls[0].1.as_deref(), Some("0"));
        assert_eq!(g.resumed_calls[0].2["retry_failed"], false);
    }

    let meta = std::fs::metadata(&ctx.state_path).unwrap();
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    let saved = ctx.read_state();
    assert_eq!(saved["campaign_ids"], json!([CAMP_1]));
    assert_eq!(saved["created_warm_pool_ids"], json!([P_TWIN]));
    let saved_base = &saved["campaign"]["baseline"];
    assert_eq!(saved_base["exclusively_on_sources"], true);
    assert_eq!(saved["campaign"]["twin_release_ids"], json!([R_TWIN]));

    // Warm-pool retirement gates: unready twin refused, 405 surfaced as Unsupported, dry-run clean, then non-cascading `:retire` + drain gate.
    let src_manual = manual_pool(P_SRC, R_SRC, H_CODE, true, (4, 0, 4));
    let unready_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 2, 2));
    let ready_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 0, 4));
    let post_manual = manual_pool(P_POST, R_POST, H_POST, true, (2, 0, 2));
    let zero_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (0, 0, 0));
    for bad_twin in [zero_twin, unready_twin] {
        state.lock().await.pools = vec![src_manual.clone(), bad_twin, post_manual.clone()];
        ctx.upgrade_err("retire-warm-pools --json", "1 gate failure")
            .await;
        let td = ctx
            .json("retire-warm-pools --allow-twinless-disable --dry-run")
            .await;
        assert_eq!(td["retired_pool_ids"], json!([P_SRC]));
        assert_eq!(td["preserved_twin_pool_ids"], json!([]));
    }

    {
        let mut g = state.lock().await;
        g.pools = vec![src_manual.clone(), ready_twin.clone(), post_manual.clone()];
        g.retire_status = Some(StatusCode::METHOD_NOT_ALLOWED);
    }
    let unsup = ctx.err("retire-warm-pools").await;
    assert!(matches!(unsup, CliError::Unsupported(_)));
    let s0 = &ctx.read_state()["saved_warm_pools"][0];
    assert_eq!(s0["target_ready_slots"], 4);
    assert!(!s0["retired"].as_bool().unwrap_or(false));

    // Concurrent S2 ABA toggle (`updated_at` bump with `enabled` still true) keeps untagged S2 unverified.
    let base_pools = vec![src_manual.clone(), ready_twin.clone(), post_manual.clone()];
    {
        let mut g = state.lock().await;
        g.retire_status = None;
        let mut toggled = post_manual.clone();
        toggled["updated_at"] = json!("2026-12-07T00:00:01Z");
        g.pool_polls = vec![
            base_pools.clone(),
            vec![src_manual.clone(), ready_twin.clone(), toggled],
        ];
    }
    ctx.upgrade_err("retire-warm-pools --json", "2 gate failure")
        .await;

    // Second pool read checks replacement readiness even when config fields/`updated_at` match.
    let claimed = manual_pool(P_TWIN, R_TWIN, H_CODE, true, (4, 1, 3));
    state.lock().await.pool_polls = vec![
        base_pools.clone(),
        vec![src_manual.clone(), claimed, post_manual.clone()],
    ];
    ctx.upgrade_err("retire-warm-pools --json", "ready=3/4")
        .await;
    assert!(state.lock().await.retired_calls.is_empty());

    let src_resized = manual_pool(P_SRC, R_SRC, H_CODE, true, (6, 0, 6));
    state.lock().await.pools = vec![src_resized.clone(), ready_twin.clone(), post_manual.clone()];
    let dry_ret = ctx.json("retire-warm-pools --dry-run").await;
    assert_eq!(dry_ret["retired_pool_ids"], json!([P_SRC]));
    assert_eq!(dry_ret["preserved_twin_pool_ids"], json!([P_TWIN]));
    assert!(state.lock().await.retired_calls.is_empty());

    let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let draining = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 1, 0));
    let drained = manual_pool(P_SRC, R_SRC, H_CODE, false, (0, 0, 0));
    let stale_a = auto_pool(P_AUTO, R_SRC, true);
    let moved_a = auto_pool(P_AUTO, R_TWIN, true);
    let poll = |m: &Value, a: &Value| {
        let (t, p) = (ready_twin.clone(), post_manual.clone());
        vec![m.clone(), t, p, a.clone()]
    };
    {
        let mut g = state.lock().await;
        g.retire_pause = Some((Arc::clone(&entered), Arc::clone(&release)));
        g.pool_polls = vec![
            poll(&src_resized, &stale_a),
            poll(&src_resized, &stale_a),
            poll(&draining, &moved_a),
            poll(&drained, &stale_a),
            poll(&drained, &moved_a),
        ];
    }
    let ret_cmd = "retire-warm-pools --poll-interval 1s";
    let retired = run_holding_state_lock(&ctx, ret_cmd, &entered, &release).await;
    assert!(state.lock().await.pool_polls.is_empty());
    assert_eq!(retired["completed"], true);
    assert_eq!(retired["drain_verified"], true);
    assert_eq!(state.lock().await.retired_calls, vec![P_SRC]);
    let s1 = &ctx.read_state()["saved_warm_pools"][0];
    assert_eq!(s1["target_ready_slots"], 6);
    assert_eq!(s1["retired"], true);
    state.lock().await.pools = base_pools;
    let re_err = "retain the rollback state file";
    ctx.upgrade_err("retire-warm-pools --json", re_err).await;

    // Retry after source retirement checks preserved twins with and without `--allow-twinless-disable`.
    let disabled_twin = manual_pool(P_TWIN, R_TWIN, H_CODE, false, (0, 0, 0));
    state.lock().await.population["environments"][0]["template_releases_in_use"] = json!(0);
    state.lock().await.pools = vec![drained, disabled_twin, post_manual];
    for flag in ["", " --allow-twinless-disable"] {
        let t_cmd = format!("retire-warm-pools{flag} --poll-interval 1s --timeout 1s");
        let (_, out) = ctx.upgrade_err(&t_cmd, "drain gate timed out").await;
        assert!(out.contains("lost readiness"), "{out}");
    }
    state.lock().await.population["environments"][0]["template_releases_in_use"] = json!(1);

    // Manual pause, reconciler budget pause, canary-stop guards (observed rolling + failed canary), held, zero-scan, and `--timeout`.
    let c2 = |ph, g, cts| tmpl_camp(CAMP_2, (E0, E1), ph, g, cts);
    let p_low = c2("paused", 2, (1, 0, 1, 0));
    let mut p_act = c2("paused", 2, (0, 0, 1, 5));
    p_act["updated_by_user_id"] = json!(CLUSTER_ID);
    let (p_b2, p_b3) = (c2("paused", 2, (0, 0, 1, 5)), c2("paused", 3, (0, 0, 1, 5)));
    let mut held = c2("canary", 4, (1, 0, 0, 0));
    held["held"] = json!({ "reason": "nodes_dont_read_twins", "detail": "stale worker" });
    let zscan = c2("canary", 4, (0, 0, 0, 0));
    let one = |v: Value| (v.clone(), vec![v]);
    let b_step = (p_b2.clone(), vec![p_b2.clone(), p_b3]);
    let (roll, d_skip) = (
        c2("rolling", 2, (1, 0, 1, 0)),
        c2("completed", 3, (0, 0, 0, 0)),
    );
    let (c_inf, d_fail) = (
        c2("canary", 0, (0, 1, 0, 0)),
        c2("completed", 1, (0, 0, 0, 1)),
    );
    let (r_skip, c_fail, z_step) = (
        (roll, vec![d_skip]),
        (c_inf, vec![d_fail]),
        (zscan.clone(), vec![zscan; 2]),
    );
    let (rf, pc) = ("campaign --retry-failed", "campaign --pause-at-canary");
    let z_cmd = "campaign --max-zero-scan-polls 2 --poll-interval 1s";
    let r_cmd = "campaign --retry-failed --poll-interval 1s";
    let p_cmd = "campaign --pause-at-canary --retry-failed";
    for ((init, polls), cmd, err, retried, gets) in [
        (one(p_low), rf, "failed=0/5", false, None),
        (one(p_act), rf, "failed=5/5", false, None),
        (b_step, r_cmd, "failed=5/5", true, None),
        (one(p_b2), p_cmd, "passed the canary gate", false, None),
        (r_skip, pc, "passed the canary gate", false, Some(1)),
        (c_fail, pc, "no successful items", false, Some(1)),
        (one(held), "campaign", "nodes_dont_read_twins", false, None),
        (z_step, z_cmd, "0 discovered items", false, Some(2)),
    ] {
        state.lock().await.seed_camp(CAMP_2, vec![init], polls);
        ctx.upgrade_err(cmd, err).await;
        let g = state.lock().await;
        let got: Vec<_> = g
            .resumed_calls
            .iter()
            .map(|c| c.2["retry_failed"].as_bool())
            .collect();
        let exp: &[Option<bool>] = if retried { &[Some(true)] } else { &[] };
        assert_eq!(got.as_slice(), exp, "cmd={cmd}");
        if let Some(n) = gets {
            assert_eq!(g.campaign_gets, n, "cmd={cmd}");
        }
    }

    // Default-mode one-item canary failure (`done=0, failed=1`) fails without starting the next source.
    let c1_fail = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 0, 1));
    let m2_cmd = format!("campaign --from {E0} --from {E2}");
    {
        let mut g = state.lock().await;
        g.started_bodies.clear();
        let envs = g.population["environments"].as_array_mut().unwrap();
        envs.push(pop_env(E2, "allowed", false, 1));
        g.seed_camp(CAMP_1, Vec::new(), vec![c1_fail]);
    }
    ctx.upgrade_err(&m2_cmd, "no successful items").await;
    assert_eq!(state.lock().await.started_bodies.len(), 1);
    let c1_ok = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 1, 0));
    {
        let mut g = state.lock().await;
        g.started_bodies.clear();
        g.on_poll_default = Some(E3.into());
        g.seed_camp(CAMP_1, Vec::new(), vec![c1_ok.clone()]);
    }
    let d_err = ctx.err(&m2_cmd).await;
    assert!(matches!(d_err, CliError::Argument(m) if m.contains("no longer")));
    assert_eq!(state.lock().await.started_bodies.len(), 1);
    let kept_ids = ctx.read_state()["campaign_ids"].clone();
    for (init, polls, cmd) in [
        (Vec::new(), vec![c1_ok], m2_cmd.as_str()),
        (vec![c1_can.clone()], vec![c1_can.clone()], "campaign"),
    ] {
        let mut g = state.lock().await;
        g.policy["default_environment_ref"] = json!(E1);
        g.cluster_id = CLUSTER_ID.into();
        g.started_bodies.clear();
        g.on_poll_cluster = Some(P_CUR.into());
        g.seed_camp(CAMP_1, init, polls);
        drop(g);
        let c_err = ctx.err(cmd).await;
        assert!(matches!(
            c_err,
            CliError::StateFile(StateFileError::ClusterMismatch { .. })
        ));
        let g = state.lock().await;
        assert!(g.started_bodies.len() <= 1 && g.resumed_calls.is_empty());
        assert_eq!(ctx.read_state()["campaign_ids"], kept_ids);
    }
    state.lock().await.cluster_id = CLUSTER_ID.into();
    {
        let mut g = state.lock().await;
        g.population["environments"].as_array_mut().unwrap().pop();
        g.started_bodies.clear();
        g.campaign_poll_delay = Some(Duration::from_secs(5));
        g.seed_camp(CAMP_1, Vec::new(), vec![c1_can.clone()]);
    }
    let start = tokio::time::Instant::now();
    let m_cmd = format!("campaign --from {E0} --from {E2} --timeout 2s --poll-interval 1s");
    ctx.upgrade_err(&m_cmd, "timed out after 2s").await;
    assert!(start.elapsed() < Duration::from_secs(5));
    let g = state.lock().await;
    assert_eq!((g.started_bodies.len(), g.resumed_calls.len()), (1, 0));
    drop(g);

    // Start and resume timeouts preserve `send_write_until` reconciliation guidance (`runtime campaign list`).
    {
        let mut g = state.lock().await;
        g.campaign_poll_delay = None;
        g.start_delay = Some(Duration::from_secs(5));
    }
    ctx.upgrade_err("campaign --timeout 2s", "runtime campaign list")
        .await;
    {
        let mut g = state.lock().await;
        g.start_delay = None;
        g.resume_delay = Some(Duration::from_secs(5));
        g.seed_camp(CAMP_1, vec![c1_can.clone()], vec![c1_can.clone()]);
    }
    ctx.upgrade_err("campaign --timeout 2s", "runtime campaign list")
        .await;
    state.lock().await.resume_delay = None;

    // Concurrent completion race and prior aborted campaign (lapsed back to pending) both skip baseline and reconcile IDs.
    let (c2_done, c2_aborted) = (
        c2("completed", 1, (0, 0, 1, 0)),
        c2("aborted", 1, (1, 0, 0, 0)),
    );
    let c1_done = tmpl_camp(CAMP_1, (E0, E1), "completed", 1, (0, 0, 1, 0));
    let base_rels = [
        release_json(R_SRC, H_CODE, &["latest"]),
        release_json(R_TWIN, H_CODE, &[]),
    ];
    for list_polls in [
        vec![Vec::new(), vec![c2_done]],
        vec![vec![c2_aborted.clone()], vec![c2_aborted]],
    ] {
        ctx.reset().await.unwrap();
        {
            let mut g = state.lock().await;
            g.started_bodies.clear();
            g.releases = base_rels.to_vec();
            g.pools = vec![src_manual.clone(), ready_twin.clone()];
            g.campaign_list_polls = list_polls;
            g.seed_camp(CAMP_1, Vec::new(), vec![c1_done.clone()]);
        }
        let raced = ctx.json("campaign --poll-interval 1s").await;
        assert!(raced["warnings"].to_string().contains("snapshot skipped"));
        let raced_state = ctx.read_state();
        assert!(raced_state["campaign"]["baseline"].is_null());
        assert_eq!(raced_state["campaign_ids"], json!([CAMP_2, CAMP_1]));
    }

    // Poll HTTP failure on a newly started campaign still runs recovery twin sync into rollback state.
    ctx.reset().await.unwrap();
    {
        let mut g = state.lock().await;
        g.started_bodies.clear();
        g.releases = vec![base_rels[0].clone()];
        g.pools = vec![src_manual];
        g.seed_camp(CAMP_1, Vec::new(), vec![c1_can]);
    }
    let _ = ctx.json(can_cmd).await;
    {
        let mut g = state.lock().await;
        g.started_bodies.clear();
        g.releases.push(base_rels[1].clone());
        g.pools.push(ready_twin);
        g.campaign_polls.insert(CAMP_1.into(), vec![Value::Null]);
    }
    let api_err = ctx.err("campaign").await;
    assert!(matches!(api_err, CliError::Api { status: 500, .. }));
    assert_eq!(
        ctx.read_state()["campaign"]["twin_release_ids"],
        json!([R_TWIN])
    );

    // Saved campaign IDs alone (empty history) and terminal reconciliation each sync twins; persistent drift fails.
    {
        let mut g = state.lock().await;
        g.started_bodies.clear();
        g.policy["environments"][0]["state"] = json!("blocked");
        g.unfinished_pages = vec![(None, Vec::new(), None)];
        g.release_tag_mutations = 3;
        g.releases.extend([
            rel_at(CAMP_1, H_POST, &["latest"], "2026-12-08T00:01:00Z"),
            rel_at(CAMP_2, H_POST, &[], "2026-12-08T00:01:01Z"),
        ]);
    }
    let saved_only = ctx.json("campaign").await;
    assert_eq!(saved_only["sources"], json!([]));
    assert_eq!(saved_only["campaign_ids"], json!([]));
    assert!(state.lock().await.started_bodies.is_empty());
    let s_twins = &ctx.read_state()["campaign"]["twin_release_ids"];
    assert_eq!(s_twins, &json!([R_TWIN, CAMP_2]));
    let done_c2 = tmpl_camp(CAMP_2, (E0, E1), "completed", 1, (0, 0, 1, 0));
    {
        let mut g = state.lock().await;
        g.unfinished_pages = vec![(None, vec![done_c2], None)];
        g.releases.push(release_json(P_CUR, H_CODE, &[]));
    }
    assert_eq!(ctx.json("campaign").await["campaign_ids"], json!([CAMP_2]));
    assert!(state.lock().await.started_bodies.is_empty());
    let synced = ctx.read_state();
    assert_eq!(synced["campaign_ids"], json!([CAMP_1, CAMP_2]));
    let r_twins = &synced["campaign"]["twin_release_ids"];
    assert_eq!(r_twins, &json!([R_TWIN, CAMP_2, P_CUR]));
    state.lock().await.release_tag_mutations = 20;
    let (_, sync_out) = ctx
        .upgrade_err("campaign --timeout 1s --json", "synchronize")
        .await;
    let fail_json: Value = serde_json::from_str(&sync_out).unwrap();
    assert_eq!(fail_json["completed"], false);
}
