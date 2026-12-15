use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{Method, StatusCode, Uri},
};
use clap::Parser;
use pplx_space_template_model::SystemTemplate;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    UpgradeStateStore,
    guards::{
        GUARD_TAG_PREFIX, extract_twin_original_release_id, has_non_digest_tags,
        is_non_pool_delete_conflict,
    },
    records::{PendingBuildJob, SavedWarmPoolConfig, SavedWarmPoolPolicy, WireWarmPoolPolicy},
    state::UpgradeState,
};
use crate::{
    admin_client::{AdminClient, CliError, WarmPoolConfigOwner, WarmPoolConfigResponse},
    cli::{Cli, Commands, RuntimeCommands},
    runtime::tests::{E1, with_server},
};

const R_SEED: &str = "01940000-0000-7000-8000-000000000001";
const R_TWIN: &str = "01940000-0000-7000-8000-000000000002";
const R_UNTAG: &str = "01940000-0000-7000-8000-000000000005";
const H_S0: &str = "sha256:1111111111111111111111111111111111111111111111111111111111111111";
const H_S1: &str = "sha256:2222222222222222222222222222222222222222222222222222222222222222";

type Resp = (StatusCode, Json<Value>);
type SharedMock = Arc<Mutex<MockApi>>;
type MSt = State<SharedMock>;

fn ok(v: impl serde::Serialize) -> Resp {
    (StatusCode::OK, Json(serde_json::to_value(v).unwrap()))
}
fn pjson(s: impl AsRef<str>) -> Value {
    serde_json::from_str(s.as_ref()).unwrap()
}
fn js(c: StatusCode, s: impl AsRef<str>) -> Resp {
    (c, Json(pjson(s)))
}
fn err_r(c: StatusCode, msg: &str) -> Resp {
    (c, Json(json!({"error": msg, "message": msg})))
}
fn parse_cmd(cmd: &str) -> Result<RuntimeCommands, clap::Error> {
    let base = ["space-admin-cli", "runtime", "upgrade"];
    let Commands::Runtime { command } =
        Cli::try_parse_from(base.into_iter().chain(cmd.split_whitespace()))?.command
    else {
        panic!()
    };
    Ok(command)
}
async fn run_cli(c: &AdminClient, cmd: impl AsRef<str>) -> Result<String, CliError> {
    c.runtime_command(parse_cmd(cmd.as_ref()).unwrap()).await
}
async fn rj(c: &AdminClient, cmd: impl AsRef<str>) -> Value {
    pjson(run_cli(c, cmd).await.unwrap())
}
async fn err_s(c: &AdminClient, cmd: impl AsRef<str>) -> String {
    run_cli(c, cmd).await.unwrap_err().to_string()
}
fn rel_row(
    (id, tpl, hash): (&str, &str, &str),
    min: u8,
    tags: &[&str],
    pools: Vec<Value>,
) -> Value {
    json!({
        "id": id, "template_name": tpl, "runtime": "fc", "content_hash": hash,
        "tags": tags, "warm_pools": pools, "created_at": format!("2026-11-01T00:0{min}:00Z"),
    })
}
fn wp_row(n: u8, full: bool, (vcpu, mem): (u32, u32), enc: bool, owner: &str) -> Value {
    let mut v = json!({
        "id": format!("01940000-0000-7000-8000-00000000001{n}"), "vcpu": vcpu, "memory_mib": mem,
        "disk_mib": (vcpu == 4).then_some(2048), "namespace": "default", "enabled": true,
        "encryptable": enc, "managed_by": owner,
    });
    if full {
        (v["template_release_id"], v["template_name"]) = (R_SEED.into(), "seed".into());
        (v["content_hash"], v["target_ready_slots"]) = (H_S0.into(), 2.into());
        (v["refill_per_tick"], v["max_warming_slots"]) = (1.into(), 1.into());
        (v["warming_slots"], v["ready_slots"], v["claimed_slots"]) = (0.into(), 2.into(), 0.into());
        (v["created_at"], v["updated_at"]) =
            ("2026-11-01T00:00:00Z".into(), "2026-11-01T00:00:00Z".into());
    }
    v
}
fn uid(s: &str) -> Uuid {
    Uuid::parse_str(s).unwrap()
}
fn upd(st: &UpgradeStateStore, f: impl FnOnce(&mut UpgradeState)) {
    st.update(f).unwrap();
}
fn sample_pending_build() -> PendingBuildJob {
    PendingBuildJob {
        idempotency_key: Uuid::now_v7(),
        template_name: SystemTemplate::Seed,
        environment: E1.parse().unwrap(),
        base: None,
        force: true,
        publish_tags: Vec::new(),
        drill: true,
        submitted_at: jiff::Timestamp::now(),
        job_id: None,
        terminal_state: None,
        content_hash: None,
        error: None,
        prior_release_ids: Some(vec![uid(R_SEED)]),
        cluster_verified: true,
    }
}

#[test]
fn cli_origin_flags_and_warm_pool_restore_projections() {
    for bad in ["http://api.example.com", "https://api.example.com/v1"] {
        let _ = AdminClient::new(bad, "tok").err().unwrap();
    }
    let _ = AdminClient::new("https://u:p@api.example.com", "tok")
        .err()
        .unwrap();
    let _ = AdminClient::new("https://api.example.com", "tok").unwrap();
    let _ = parse_cmd("guards").err().unwrap();
    let _ = parse_cmd(&format!("guards protect {R_SEED} --dry-run")).unwrap();
    let h_s0: pplx_space_content_digest::ContentHash = H_S0.parse().unwrap();
    let bare = H_S0.trim_start_matches("sha256:").into();
    let other_hex = H_S1.trim_start_matches("sha256:").into();
    assert!(!has_non_digest_tags(&[H_S0.into(), bare], &h_s0));
    assert!(has_non_digest_tags(&[H_S0.into(), other_hex], &h_s0));
    assert!(has_non_digest_tags(&[H_S0.into(), "latest".into()], &h_s0));
    let own: WarmPoolConfigOwner = serde_json::from_value(json!("autoscaler")).unwrap();
    assert_eq!(own, WarmPoolConfigOwner::Autoscaler);
    let msg = format!("cannot tag twin {R_TWIN}; tag its original release {R_SEED} instead");
    assert_eq!(extract_twin_original_release_id(&msg), Some(uid(R_SEED)));
    assert!(is_non_pool_delete_conflict(
        "template release is missing, still tagged latest, or serving a tag on its other spelling"
    ));
    assert!(is_non_pool_delete_conflict(
        "template release has twins bound to other environments; delete them first"
    ));
    assert!(!is_non_pool_delete_conflict(
        "template release is still referenced"
    ));
    let raw_wp = wp_row(0, true, (2, 512), false, "manual");
    let saved_wp = SavedWarmPoolConfig::try_from(
        serde_json::from_value::<WarmPoolConfigResponse>(raw_wp).unwrap(),
    )
    .unwrap();
    let req = saved_wp.to_upsert_body();
    assert_eq!(req["reset_disk_to_template_default"], true);
    assert!(req["disk_mib"].is_null() && req["content_hash"] == H_S0);
    let mut job_v = serde_json::to_value(sample_pending_build()).unwrap();
    assert_eq!(job_v["template_name"], "seed");
    job_v["extra"] = json!(1);
    let _ = serde_json::from_value::<PendingBuildJob>(job_v).unwrap_err();
    let wire_pol: WireWarmPoolPolicy = serde_json::from_str(r#"{"template_name":"code-runtime","vcpu":4,"memory_mib":2048,"disk_mib":4096,"min_ready_slots":2,"max_ready_slots":8,"refill_per_tick":2,"max_warming_slots":4,"retain_releases":2,"disk_io_source":"template_default","enabled":true}"#).unwrap();
    let pol: SavedWarmPoolPolicy = wire_pol.into_saved().unwrap();
    let preq = pol.to_upsert_body();
    assert_eq!(preq["reset_disk_to_template_default"], false);
    assert_eq!(preq["reset_disk_io_to_default"], true);
    let cross_pr_state: UpgradeState = serde_json::from_value(json!({
        "schema_version": 1,
        "cluster_id": "01941234-5678-7abc-8def-0123456789ab",
        "cluster_name": "synthetic-cluster",
        "campaign_ids": [R_SEED],
        "created_warm_pool_ids": [R_TWIN],
        "saved_warm_pools": [saved_wp],
        "saved_warm_pool_policies": [{
            "template_name": "seed",
            "vcpu": 2,
            "memory_mib": 512,
            "min_ready_slots": 1,
            "max_ready_slots": 2,
            "refill_per_tick": 1,
            "max_warming_slots": 1,
            "retain_releases": 2,
            "disk_io": {"max_operations_per_sec": 1000, "max_bandwidth_mib_per_sec": 128},
            "enabled": true
        }],
        "saved_template_tags": [{"template_name": "seed", "tag": "latest", "release_id": R_SEED}],
        "temporary_template_tags": [{"template_name": "seed", "tag": "canary", "release_id": R_TWIN}]
    }))
    .unwrap();
    assert_eq!(cross_pr_state.saved_warm_pools.len(), 1);
    assert!(cross_pr_state.saved_warm_pool_policies[0].disk_io.is_some());
    assert_eq!(cross_pr_state.saved_template_tags[0].tag.as_str(), "latest");
}

#[derive(Default)]
struct MockApi {
    releases: Vec<Value>,
    pools: Vec<Value>,
    policies: Vec<Value>,
    pool_puts: Vec<Value>,
    last_pool_put_id: Option<Uuid>,
    pool_retires: Vec<String>,
    policy_puts: Vec<Value>,
    fail_policy_put_at: Option<usize>,
    tag_puts: Vec<(Uuid, Value)>,
    retry_left: usize,
    drain_ticks: usize,
}

fn tags_mut<'a>(rels: &'a mut [Value], id: &str) -> Option<&'a mut Vec<Value>> {
    let r = rels.iter_mut().find(|r| r["id"] == id)?;
    r.get_mut("tags")?.as_array_mut()
}
fn reap_disabled_autoscale(rels: &mut [Value]) {
    for r in rels {
        r["warm_pools"].as_array_mut().unwrap().retain(|wp| {
            let slots = wp["target_ready_slots"].as_u64().unwrap_or(0);
            !(wp["managed_by"] == "autoscaler" && wp["enabled"] == false && slots == 0)
        });
    }
}
async fn mock_router(State(st): MSt, mth: Method, uri: Uri, body: Bytes) -> Resp {
    let p = uri.path();
    if mth == Method::GET && p == "/admin/api/v1/cluster" {
        let c = r#"{"id":"01941234-5678-7abc-8def-0123456789ab","name":"synthetic-cluster"}"#;
        return js(StatusCode::OK, c);
    }
    let mut m = st.lock().unwrap();
    let segs: Vec<&str> = p.trim_start_matches("/admin/api/v1/").split('/').collect();
    match (mth.as_str(), segs.as_slice()) {
        ("GET", ["template-releases"]) => {
            if m.drain_ticks > 0 {
                m.drain_ticks -= 1
            } else {
                reap_disabled_autoscale(&mut m.releases)
            }
            ok(&m.releases)
        }
        ("GET", ["warm-pools"]) => ok(&m.pools),
        ("GET", ["warm-pool-policies"]) => ok(&m.policies),
        ("PUT", ["warm-pools"]) => {
            let v: Value = serde_json::from_slice(&body).unwrap();
            if v["encryptable"] == true && v["target_ready_slots"] == 0 {
                return err_r(StatusCode::BAD_REQUEST, "encryptable fence");
            }
            m.pool_puts.push(v);
            let id = Uuid::now_v7();
            m.last_pool_put_id = Some(id);
            ok(json!({"id": id}))
        }
        ("DELETE", ["warm-pools", id_s]) => {
            panic!("unexpected cascading DELETE /warm-pools/{id_s}; expected POST :retire");
        }
        ("POST", ["warm-pools", spec]) => {
            let Some(id_s) = spec.strip_suffix(":retire") else {
                return err_r(StatusCode::BAD_REQUEST, "expected :retire");
            };
            m.pool_retires.push(id_s.into());
            for wp in m
                .releases
                .iter_mut()
                .flat_map(|r| r["warm_pools"].as_array_mut().unwrap())
            {
                if wp["id"] == id_s {
                    (wp["enabled"], wp["target_ready_slots"]) = (false.into(), 0.into());
                }
            }
            ok(json!({"retired": true}))
        }
        ("PUT", ["warm-pool-policies"]) => {
            let next_idx = m.policy_puts.len() + 1;
            if m.fail_policy_put_at == Some(next_idx) {
                m.fail_policy_put_at = None;
                return err_r(StatusCode::INTERNAL_SERVER_ERROR, "policy restore failed");
            }
            m.policy_puts.push(serde_json::from_slice(&body).unwrap());
            ok(json!({"ok": true}))
        }
        ("PUT", ["template-releases", id_s, "tag"]) => {
            let v: Value = serde_json::from_slice(&body).unwrap();
            m.tag_puts.push((uid(id_s), v.clone()));
            if m.retry_left > 0 {
                m.retry_left -= 1;
                return js(StatusCode::CONFLICT, r#"{"error":"busy","retryable":true}"#);
            }
            if *id_s == R_TWIN {
                let msg =
                    format!("cannot tag twin {id_s}; tag its original release {R_SEED} instead");
                return err_r(StatusCode::CONFLICT, &msg);
            }
            let tag_str = v["tag"].as_str().unwrap();
            if let Some(exp) = v.get("expected_current_release_id").and_then(Value::as_str) {
                let cur = m
                    .releases
                    .iter()
                    .find(|r| r["tags"].as_array().unwrap().iter().any(|t| t == tag_str))
                    .and_then(|r| r["id"].as_str());
                if cur != Some(exp) {
                    return err_r(StatusCode::PRECONDITION_FAILED, "stale tag owner");
                }
            }
            if let Some(t) = tags_mut(&mut m.releases, id_s)
                && !t.iter().any(|x| x == tag_str)
            {
                t.push(v["tag"].clone());
            }
            ok(json!({"ok": true}))
        }
        ("DELETE", ["template-releases", id_s, "tags", tag]) => {
            if let Some(t) = tags_mut(&mut m.releases, id_s) {
                t.retain(|x| x.as_str() != Some(*tag));
            }
            ok(json!({"removed": true}))
        }
        ("DELETE", ["template-releases", id_s]) => {
            let Some(pos) = m.releases.iter().position(|r| r["id"] == *id_s) else {
                return err_r(StatusCode::CONFLICT, "missing");
            };
            if !m.releases[pos]["warm_pools"].as_array().unwrap().is_empty() {
                return err_r(StatusCode::CONFLICT, "still referenced");
            }
            m.releases.remove(pos);
            ok(json!({"deleted": true}))
        }
        _ => err_r(StatusCode::NOT_FOUND, p),
    }
}

async fn verify_guards(c: &AdminClient, mock: &SharedMock, sp: PathBuf) {
    let sf = sp.to_str().unwrap();
    for bad in [
        format!("guards tag {R_SEED} {R_TWIN} --tag latest"),
        format!("guards tag {R_SEED} --tag latest --state-file {sf}"),
        format!("guards cleanup {R_SEED}"),
        format!("guards snapshot {R_SEED}"),
        format!("guards restore-pools {R_SEED}"),
        "guards cleanup --tag latest".into(),
    ] {
        let _ = run_cli(c, bad).await.unwrap_err();
    }
    assert!(err_s(c, "guards protect").await.contains("release ID"));
    assert!(
        err_s(c, "guards fence-release")
            .await
            .contains("release ID")
    );
    let g = |sub: &str| format!("guards {sub} --poll-interval 10ms --state-file {sf} --json");
    assert!(
        err_s(c, g(&format!("fence-release {R_SEED}")))
            .await
            .contains("guards snapshot")
    );
    let snap = rj(c, g("snapshot")).await;
    assert_eq!(snap["captured_warm_pools"], true);
    assert_eq!(snap["warm_pool_configs"], 3);
    assert_eq!(snap["saved_template_tags"], 1);
    let snap_txt = run_cli(c, format!("guards snapshot --state-file {sf}"))
        .await
        .unwrap();
    assert!(snap_txt.contains("warm-pool snapshot (captured=false"));
    let dry_p = format!("guards protect {R_UNTAG} --state-file {sf} --dry-run");
    let dry_txt = run_cli(c, dry_p).await.unwrap();
    assert!(dry_txt.starts_with("Dry run — protected releases"));
    assert!(mock.lock().unwrap().tag_puts.is_empty());
    let prot = rj(c, g(&format!("protect {R_TWIN} {R_SEED} {R_UNTAG}"))).await;
    assert_eq!(prot["attached"].as_array().unwrap().len(), 2);
    assert_eq!(prot["already_tagged"][0], R_SEED);
    let gtag = prot["attached"][0]["tag"].as_str().unwrap().to_string();
    assert!(gtag.starts_with(GUARD_TAG_PREFIX));
    mock.lock().unwrap().retry_left = 3;
    let tcmd = format!("guards tag {R_TWIN} --tag canary --expected-current {R_SEED}");
    let tag_txt = run_cli(c, &tcmd).await.unwrap();
    assert!(tag_txt.contains(&format!("tagged release {R_SEED} with :canary")));
    mock.lock().unwrap().retry_left = 1;
    assert_eq!(
        rj(c, format!("{tcmd} --json")).await["tagged_release_id"],
        R_SEED
    );
    let stale_tag = format!("guards tag {R_TWIN} --tag canary --expected-current {R_UNTAG}");
    assert!(err_s(c, stale_tag).await.contains("412"));
    let store = c.open_upgrade_store(Some(&sp), false).await.unwrap();
    let (seed_id, twin_id) = (uid(R_SEED), uid(R_TWIN));
    let orig_only = rj(c, g(&format!("fence-release {R_SEED}"))).await;
    assert_eq!(orig_only["disabled_pool_ids"].as_array().unwrap().len(), 3);
    assert!(
        orig_only["fenced_release_ids"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    {
        let m = mock.lock().unwrap();
        assert!(m.pool_puts.is_empty());
        let twin_wps = &m.releases.iter().find(|r| r["id"] == R_TWIN).unwrap()["warm_pools"];
        assert_eq!(twin_wps[0]["enabled"], true);
    }
    upd(&store, |s| s.drill_release_ids.push(twin_id));
    let both = rj(c, g(&format!("fence-release {R_TWIN} {R_SEED}"))).await;
    assert_eq!(both["disabled_pool_ids"].as_array().unwrap().len(), 1);
    assert_eq!(both["fenced_release_ids"], json!([R_SEED]));
    let pput0 = mock.lock().unwrap().pool_puts[0].clone();
    assert!(pput0["vcpu"] == 4 && pput0["enabled"] == false && pput0.get("content_hash").is_none());
    upd(&store, |s| s.fenced_pool_shapes[0].pool_id = None);
    let mut fm = wp_row(0, false, (4, 1024), false, "manual");
    (fm["enabled"], fm["target_ready_slots"]) = (false.into(), 0.into());
    mock.lock().unwrap().releases[0]["warm_pools"]
        .as_array_mut()
        .unwrap()
        .push(fm);
    mock.lock().unwrap().pool_puts.clear();
    let ambig = err_s(c, g(&format!("fence-release {R_TWIN} {R_SEED}"))).await;
    assert!(ambig.contains("reconcile explicitly") && mock.lock().unwrap().pool_puts.is_empty());
    assert!(
        store.load().unwrap().unwrap().fenced_pool_shapes[0]
            .pool_id
            .is_none()
    );
    mock.lock().unwrap().releases[0]["warm_pools"]
        .as_array_mut()
        .unwrap()
        .pop();
    let _ = rj(c, g(&format!("fence-release {R_TWIN} {R_SEED}"))).await;
    let fence_id = mock.lock().unwrap().last_pool_put_id;
    assert!(fence_id.is_some());
    assert_eq!(
        store.load().unwrap().unwrap().fenced_pool_shapes[0].pool_id,
        fence_id
    );
    mock.lock().unwrap().pool_puts.clear();
    let rest = rj(c, g("restore-pools")).await;
    assert!(rest["restored_policies"] == 1 && rest["restored_manual_pools"] == 3);
    {
        let puts = mock.lock().unwrap().pool_puts.clone();
        assert!(puts.iter().any(|p| p["vcpu"] == 2 && p["enabled"] == true));
        let pos_of = |rid: &str, slots: u64| {
            puts.iter()
                .position(|p| {
                    p["template_release_id"] == rid
                        && p["vcpu"] == 4
                        && p["target_ready_slots"] == slots
                })
                .unwrap()
        };
        assert!(pos_of(R_SEED, 2) < pos_of(R_TWIN, 5));
    }
    upd(&store, |s| s.drill_release_ids = vec![seed_id, twin_id]);
    {
        let mut m = mock.lock().unwrap();
        m.releases.iter_mut().find(|r| r["id"] == R_TWIN).unwrap()["warm_pools"] =
            json!([wp_row(3, true, (4, 1024), false, "autoscaler")]);
        m.policy_puts.clear();
        m.fail_policy_put_at = Some(2);
        m.drain_ticks = 20;
    }
    let fast_c = format!("guards cleanup --poll-interval 1ms --state-file {sf} --json");
    let dual = run_cli(c, &fast_c).await.unwrap_err().to_string();
    assert!(dual.contains("policy restoration also failed"));
    {
        let mut m = mock.lock().unwrap();
        (m.drain_ticks, _) = (20, m.policy_puts.clear());
    }
    let _ = run_cli(c, &fast_c).await.unwrap_err();
    let err_pp = mock.lock().unwrap().policy_puts.clone();
    assert!(err_pp.len() == 2 && err_pp[0]["enabled"] == false && err_pp[1]["enabled"] == true);
    assert_eq!(err_pp[1]["retain_releases"], 2);
    let loaded = store.load().unwrap().unwrap();
    assert!(loaded.clamped_warm_pool_policies.is_empty());
    upd(&store, |s| s.drill_release_ids.retain(|x| *x != seed_id));
    {
        let mut m = mock.lock().unwrap();
        m.policy_puts.clear();
        (m.fail_policy_put_at, m.drain_ticks) = (Some(2), 2);
    }
    let _ = run_cli(c, g("cleanup")).await.unwrap_err();
    let mid_st = store.load().unwrap().unwrap();
    assert!(mid_st.drill_release_ids.is_empty() && mid_st.clamped_warm_pool_policies.len() == 1);
    mock.lock().unwrap().policy_puts.clear();
    let cleaned = rj(c, g("cleanup")).await;
    assert_eq!(cleaned["deleted_drill_releases"], json!([]));
    assert_eq!(cleaned["removed_guard_tags"][0]["tag"], gtag);
    let pp = mock.lock().unwrap().policy_puts.clone();
    assert!(pp.len() == 1 && pp[0]["enabled"] == true && pp[0]["retain_releases"] == 2);
    let has_g = |r: &Value| r["tags"].as_array().unwrap().iter().any(|t| t == &gtag);
    assert!(!mock.lock().unwrap().releases.iter().any(has_g));
    let st = store.load().unwrap().unwrap();
    assert!(st.temporary_template_tags.is_empty() && st.drill_release_ids.is_empty());
    assert!(st.clamped_warm_pool_policies.is_empty());
    let _ = rj(c, g(&format!("protect {R_UNTAG}"))).await;
    upd(&store, |s| s.drill_release_ids.push(uid(R_UNTAG)));
    let guarded_drill = rj(c, g("cleanup")).await;
    assert_eq!(guarded_drill["deleted_drill_releases"], json!([R_UNTAG]));
    assert_eq!(
        guarded_drill["removed_guard_tags"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let mp = json!([
        wp_row(0, true, (2, 512), false, "manual"),
        wp_row(1, true, (4, 1024), false, "autoscaler")
    ]);
    mock.lock().unwrap().releases.push(rel_row(
        (R_UNTAG, "code-runtime", H_S1),
        0,
        &[H_S1],
        mp.as_array().unwrap().clone(),
    ));
    upd(&store, |s| s.drill_release_ids.push(uid(R_UNTAG)));
    assert!(
        run_cli(c, g("cleanup"))
            .await
            .unwrap_err()
            .to_string()
            .contains("manual")
    );
    {
        let m = mock.lock().unwrap();
        let untag_wps = m.releases.iter().find(|r| r["id"] == R_UNTAG).unwrap()["warm_pools"]
            .as_array()
            .unwrap();
        assert!(untag_wps.iter().all(|wp| wp["enabled"] == true));
    }
    upd(&store, |s| {
        s.drill_release_ids.clear();
        s.pending_builds.push(sample_pending_build());
    });
    assert!(
        err_s(c, format!("guards cleanup --state-file {sf}"))
            .await
            .contains("pending")
    );
}

#[tokio::test]
async fn guards_http_contracts() {
    let bare = H_S0.trim_start_matches("sha256:");
    let w0 = wp_row(0, false, (2, 512), false, "manual");
    let w1 = wp_row(1, false, (4, 1024), false, "autoscaler");
    let w2 = wp_row(2, false, (8, 2048), true, "autoscaler");
    let w3 = wp_row(3, false, (4, 1024), false, "autoscaler");
    let r1 = rel_row(
        (R_SEED, "seed", H_S0),
        0,
        &[H_S0, "latest", "canary"],
        vec![w0, w1, w2],
    );
    let r2 = rel_row((R_TWIN, "seed", H_S0), 1, &[bare], vec![w3]);
    let r3 = rel_row((R_UNTAG, "code-runtime", H_S1), 0, &[H_S1], vec![]);
    let pol_s = r#"{"id":"01940000-0000-7000-8000-000000000020","template_name":"seed","vcpu":4,"memory_mib":1024,"disk_mib":2048,"min_ready_slots":2,"max_ready_slots":6,"refill_per_tick":2,"max_warming_slots":2,"retain_releases":2,"disk_io_source":"template_default","enabled":true}"#;
    let mut api = MockApi {
        retry_left: 1,
        ..Default::default()
    };
    (api.releases, api.policies) = (vec![r1, r2, r3], vec![pjson(pol_s)]);
    let mut twin_manual = wp_row(4, true, (4, 1024), false, "manual");
    (
        twin_manual["template_release_id"],
        twin_manual["target_ready_slots"],
    ) = (R_TWIN.into(), 5.into());
    let mp0 = wp_row(0, true, (2, 512), false, "manual");
    api.pools = vec![
        twin_manual,
        mp0,
        wp_row(1, true, (4, 1024), false, "autoscaler"),
    ];
    let (mock, dir) = (Arc::new(Mutex::new(api)), tempfile::tempdir().unwrap());
    let app = Router::new().fallback(mock_router).with_state(mock.clone());
    with_server(app, |c| async move {
        verify_guards(&c, &mock, dir.path().join("guards.json")).await;
    })
    .await;
}
