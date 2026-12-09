use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, Uri},
};
use clap::Parser;
use pplx_space_template_model::{SystemTemplate, TemplateBuildJobState};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    UpgradeStateStore, build_runner::RuntimeUpgradeBuildArgs, records::PendingBuildJob,
    state::UpgradeState,
};
use crate::{
    admin_client::{AdminClient, CliError},
    cli::{Cli, Commands, RuntimeCommands, RuntimeUpgradeCommands},
    runtime::tests::{E0, E1, with_server},
};

const R_SEED: &str = "01940000-0000-7000-8000-000000000001";
const R_TWIN: &str = "01940000-0000-7000-8000-000000000002";
const R_NEW: &str = "01940000-0000-7000-8000-000000000003";
const R_UNTAG: &str = "01940000-0000-7000-8000-000000000005";
const J_ONE: &str = "01940000-0000-7000-8000-000000000031";
const J_TWO: &str = "01940000-0000-7000-8000-000000000032";
const J_DUP: &str = "01940000-0000-7000-8000-000000000033";
const J_FAIL: &str = "01940000-0000-7000-8000-000000000034";
const J_CR: &str = "01940000-0000-7000-8000-000000000035";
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
fn parse_build(cmd: &str) -> RuntimeUpgradeBuildArgs {
    let RuntimeCommands::Upgrade {
        command: RuntimeUpgradeCommands::Build(a),
    } = parse_cmd(cmd).unwrap()
    else {
        panic!()
    };
    a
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
fn ld(st: &UpgradeStateStore) -> UpgradeState {
    st.load().unwrap().unwrap()
}
fn rel_row((id, tpl, hash): (&str, &str, &str), min: u8, tags: &[&str]) -> Value {
    json!({
        "id": id, "template_name": tpl, "runtime": "fc", "content_hash": hash,
        "tags": tags, "warm_pools": [], "created_at": format!("2026-11-01T00:0{min}:00Z"),
    })
}
fn mk_job(cmd: &str) -> PendingBuildJob {
    PendingBuildJob::from_args(&parse_build(cmd)).unwrap()
}
fn seed_drill_job() -> PendingBuildJob {
    let mut j = mk_job(&format!("build seed --environment {E1} --drill"));
    j.prior_release_ids = Some(vec![uid(R_SEED)]);
    j
}
fn job_tpl(id: &str, tpl: &str, st: &str, hash: Option<&str>, err: Option<&str>) -> Resp {
    ok(json!({"job_id": id, "template_name": tpl, "state": st, "content_hash": hash, "error": err}))
}
fn job_ok(id: &str, st: &str, hash: Option<&str>, err: Option<&str>) -> Resp {
    job_tpl(id, "seed", st, hash, err)
}
fn uid(s: &str) -> Uuid {
    Uuid::parse_str(s).unwrap()
}
fn upd(st: &UpgradeStateStore, f: impl FnOnce(&mut UpgradeState)) {
    st.update(f).unwrap();
}
fn pop_q(q: &mut Vec<Resp>) -> Resp {
    if q.len() == 1 {
        q[0].clone()
    } else {
        q.remove(0)
    }
}

#[test]
fn build_cli_flags_and_pending_job_validation() {
    let b = parse_build(&format!(
        "build code-runtime --environment {E1} --base seed@{H_S0} --publish-tag latest --force --timeout 12m --poll-interval 500ms --dry-run --json"
    ));
    assert_eq!(b.template, Some(SystemTemplate::CodeRuntime));
    assert_eq!(b.environment, Some(E1.parse().unwrap()));
    assert!(b.timeout.as_secs() == 720 && b.common.poll_interval.as_millis() == 500);
    assert!(b.force && b.common.dry_run && b.common.json && !b.drill && b.publish_tags.len() == 1);
    let e1_no_t = format!("build seed --environment {E1} --timeout -5s");
    let e1_sp = format!("build seed --environment {E1} --settle-pending");
    for bad in [
        "build seed",
        "build --settle-pending --clear-pending",
        "build --settle-pending --force",
        "build --settle-pending --timeout 0s",
        &e1_no_t,
        &e1_sp,
    ] {
        let _ = parse_cmd(bad).err().unwrap();
    }
    assert!(parse_build("build --clear-pending --force").force);
    let mut job_v = serde_json::to_value(seed_drill_job()).unwrap();
    assert_eq!(job_v["template_name"], "seed");
    job_v["extra"] = json!(1);
    let _ = serde_json::from_value::<PendingBuildJob>(job_v).unwrap_err();
}

#[derive(Default)]
struct MockApi {
    releases: Vec<Value>,
    on_job_done: BTreeMap<String, Value>,
    hang_once: bool,
    list_404: bool,
    post_q: Vec<Resp>,
    posts: Vec<(String, String, Value)>,
    statuses: BTreeMap<String, Vec<Resp>>,
    listed: Vec<Value>,
    on_list_upsert: Option<(PathBuf, PendingBuildJob)>,
}

async fn mock_router(State(st): MSt, mth: Method, uri: Uri, hdr: HeaderMap, body: Bytes) -> Resp {
    let p = uri.path();
    if std::mem::take(&mut st.lock().unwrap().hang_once) {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    if mth == Method::GET && p == "/admin/api/v1/cluster" {
        let c = r#"{"id":"01941234-5678-7abc-8def-0123456789ab","name":"synthetic-cluster"}"#;
        return js(StatusCode::OK, c);
    }
    let mut m = st.lock().unwrap();
    let segs: Vec<&str> = p.trim_start_matches("/admin/api/v1/").split('/').collect();
    match (mth.as_str(), segs.as_slice()) {
        ("GET", ["template-releases"]) => ok(&m.releases),
        ("POST", ["system-templates", tpl, "builds"]) => {
            let key = hdr
                .get("Idempotency-Key")
                .and_then(|v| v.to_str().ok())
                .expect("build POST requires Idempotency-Key header");
            assert!(!key.is_empty());
            let v: Value = serde_json::from_slice(&body).unwrap();
            assert!(if v.get("environment").is_none() {
                *tpl == "code-runtime"
            } else {
                v.get("force").is_some()
            });
            m.posts.push(((*tpl).into(), key.into(), v));
            pop_q(&mut m.post_q)
        }
        ("GET", ["templates", tpl, "builds", jid]) => {
            let Some(q) = m.statuses.get_mut(*jid) else {
                return err_r(StatusCode::NOT_FOUND, "missing job");
            };
            if q.iter()
                .find_map(|r| r.1.0["template_name"].as_str())
                .is_some_and(|expected| expected != *tpl)
            {
                return err_r(StatusCode::NOT_FOUND, "wrong template");
            }
            let resp = pop_q(q);
            if resp.1.0["state"] == "succeeded"
                && let Some(r) = m.on_job_done.remove(*jid)
            {
                m.releases.push(r);
            }
            resp
        }
        ("GET", ["templates", _tpl, "builds"]) if m.list_404 => {
            err_r(StatusCode::NOT_FOUND, "missing")
        }
        ("GET", ["templates", _tpl, "builds"]) => {
            if let Some((sf, concurrent_job)) = m.on_list_upsert.take() {
                let cl = pjson(
                    r#"{"id":"01941234-5678-7abc-8def-0123456789ab","name":"synthetic-cluster"}"#,
                );
                let cl = serde_json::from_value(cl).unwrap();
                let st_writer = UpgradeStateStore::new(Some(&sf), cl, false).unwrap();
                let res = st_writer.update(|s| s.upsert_pending_build(concurrent_job));
                assert!(matches!(
                    res,
                    Err(super::state::StateFileError::Locked { .. })
                ));
            }
            ok(&m.listed)
        }
        _ => err_r(StatusCode::NOT_FOUND, p),
    }
}

async fn verify_build(c: &AdminClient, mock: &SharedMock, sp: PathBuf) {
    let sf = sp.to_str().unwrap();
    let store = c.open_upgrade_store(Some(&sp), false).await.unwrap();
    let bcmd =
        format!("build seed --environment {E1} --drill --poll-interval 20ms --state-file {sf}");
    for bad in [
        format!("build seed --environment {E0} --drill --publish-tag latest"),
        format!("build seed --environment {E0} --base seed@{H_S0}"),
    ] {
        let _ = run_cli(c, bad).await.unwrap_err();
    }
    let dry_j = rj(c, format!("{bcmd} --dry-run --json")).await;
    assert!(dry_j["dry_run"] == true && mock.lock().unwrap().posts.is_empty());

    assert_eq!(rj(c, format!("{bcmd} --json")).await["release_id"], R_NEW);
    let p0 = mock.lock().unwrap().posts[0].2.clone();
    assert!(p0["environment"] == E1 && p0["force"] == true);
    let st = store.load().unwrap().unwrap();
    let (new_id, e1_ref) = (uid(R_NEW), E1.parse().unwrap());
    assert_eq!(st.drill_release_ids, vec![new_id]);
    assert_eq!(st.release_environments.get(&new_id), Some(&e1_ref));

    let mut reuse_cr = mk_job(&format!("build code-runtime --environment {E0}"));
    (reuse_cr.job_id, reuse_cr.prior_release_ids) =
        (Some(J_CR.parse().unwrap()), Some(vec![uid(R_UNTAG)]));
    upd(&store, |s| s.upsert_pending_build(reuse_cr.clone()));
    let set_cmd = format!("build --settle-pending --poll-interval 20ms --state-file {sf} --json");
    let _ = run_cli(c, &set_cmd).await.unwrap_err();
    let clr_cmd = format!("build --clear-pending --state-file {sf}");
    let _ = run_cli(c, &clr_cmd).await.unwrap_err();
    let clr_txt = run_cli(c, format!("{clr_cmd} --force")).await.unwrap();
    assert!(clr_txt.contains("cleared 1 pending build record(s)"));
    upd(&store, |s| {
        s.drill_release_ids.push(uid(R_UNTAG));
        s.release_environments
            .insert(uid(R_UNTAG), E0.parse().unwrap());
        s.upsert_pending_build(reuse_cr);
    });
    let settled = rj(c, &set_cmd).await;
    assert!(settled["settled_jobs"] == 1 && settled["bound_release_ids"][0] == R_UNTAG);
    let settle_noop_txt = run_cli(c, format!("build --settle-pending --state-file {sf}"))
        .await
        .unwrap();
    assert!(settle_noop_txt.contains("settled 0 pending build job(s)"));
    assert!(
        !store
            .load()
            .unwrap()
            .unwrap()
            .drill_release_ids
            .contains(&uid(R_UNTAG))
    );
    let mut bad_cr = mk_job(&format!("build code-runtime --environment {E1}"));
    (bad_cr.job_id, bad_cr.prior_release_ids) =
        (Some(J_CR.parse().unwrap()), Some(vec![uid(R_UNTAG)]));
    upd(&store, |s| s.upsert_pending_build(bad_cr));
    let _ = run_cli(c, &set_cmd).await.unwrap_err();
    let _ = rj(c, format!("{clr_cmd} --force --json")).await;
    upd(&store, |s| s.upsert_pending_build(seed_drill_job()));
    assert_eq!(rj(c, &set_cmd).await["settled_jobs"], 0);
    let mut crash2 = seed_drill_job();
    let key_s = crash2.idempotency_key.to_string();
    upd(&store, |s| s.upsert_pending_build(crash2.clone()));
    let _ = run_cli(c, &clr_cmd).await.unwrap_err();
    {
        let mut m = mock.lock().unwrap();
        (m.list_404, m.listed) = (false, vec![json!({"job_id": J_TWO, "state": null})]);
    }
    let _ = run_cli(c, &clr_cmd).await.unwrap_err();
    mock.lock().unwrap().listed.clear();
    let res = rj(c, format!("{bcmd} --json")).await;
    assert!(res["resumed_existing"] == true && res["idempotency_key"] == key_s);
    assert!(res["job_id"] == J_TWO && res["release_id"] == R_NEW);
    assert!(
        mock.lock()
            .unwrap()
            .posts
            .iter()
            .filter(|(_, k, _)| k == &key_s)
            .count()
            >= 2
    );
    crash2.idempotency_key = Uuid::now_v7();
    let unk_id = crash2.idempotency_key;
    upd(&store, |s| s.upsert_pending_build(crash2));
    let _ = err_s(c, &set_cmd).await;
    assert_eq!(ld(&store).pending_builds[0].idempotency_key, unk_id);
    let clr_js = format!("{clr_cmd} --json");
    assert!(err_s(c, &clr_js).await.contains("unresolved build"));
    assert_eq!(rj(c, &clr_js).await["cleared_pending_builds"], 1);
    let _ = err_s(c, format!("{bcmd} --json")).await;
    assert!(ld(&store).pending_builds[0].job_id.is_none());
    assert!(
        err_s(c, &set_cmd)
            .await
            .contains("environment acknowledgment")
    );
    assert!(err_s(c, &clr_js).await.contains(J_DUP));
    assert_eq!(
        rj(c, format!("{clr_cmd} --force --json")).await["cleared_pending_builds"],
        1
    );
    {
        let mut m = mock.lock().unwrap();
        m.releases.push(rel_row((R_TWIN, "seed", H_S0), 3, &[]));
        m.statuses.insert(
            J_DUP.into(),
            vec![
                job_ok(J_DUP, "succeeded", Some(H_S0), None),
                job_ok(J_DUP, "succeeded", Some(H_S0), None),
            ],
        );
    }
    let mut fresh_twin = mk_job(&format!("build seed --environment {E1} --drill"));
    (fresh_twin.job_id, fresh_twin.prior_release_ids) =
        (Some(J_DUP.parse().unwrap()), Some(vec![uid(R_SEED)]));
    upd(&store, |s| {
        s.release_environments.clear();
        s.upsert_pending_build(fresh_twin);
    });
    assert_eq!(rj(c, &set_cmd).await["bound_release_ids"][0], R_TWIN);
    upd(&store, |s| {
        s.drill_release_ids.retain(|id| *id != uid(R_TWIN));
        s.release_environments.clear();
    });
    let mut reused_vs_twin = mk_job(&format!("build seed --environment {E0} --drill"));
    (reused_vs_twin.job_id, reused_vs_twin.prior_release_ids) = (
        Some(J_DUP.parse().unwrap()),
        Some(vec![uid(R_SEED), uid(R_TWIN)]),
    );
    upd(&store, |s| s.upsert_pending_build(reused_vs_twin));
    let _ = err_s(c, &set_cmd).await;
    assert!(!ld(&store).drill_release_ids.contains(&uid(R_TWIN)));
    let _ = rj(c, format!("{clr_cmd} --force --json")).await;
    let mut expired = seed_drill_job();
    expired.submitted_at = jiff::Timestamp::now()
        .checked_sub(jiff::SignedDuration::from_mins(23 * 60 + 30))
        .unwrap();
    let exp_key = expired.idempotency_key;
    let posts_before = mock.lock().unwrap().posts.len();
    upd(&store, |s| s.upsert_pending_build(expired));
    let _ = err_s(c, &set_cmd).await;
    assert!(
        err_s(c, format!("{set_cmd} --dry-run"))
            .await
            .contains("23h")
    );
    assert!(err_s(c, format!("{bcmd} --dry-run")).await.contains("23h"));
    let _ = err_s(c, &clr_js).await;
    assert!(
        err_s(c, format!("{clr_cmd} --dry-run"))
            .await
            .contains("23h")
    );
    assert_eq!(mock.lock().unwrap().posts.len(), posts_before);
    assert_eq!(ld(&store).pending_builds[0].idempotency_key, exp_key);
    assert_eq!(
        rj(c, format!("{clr_cmd} --force --json")).await["cleared_pending_builds"],
        1
    );
    assert!(ld(&store).pending_builds.is_empty());
    upd(&store, |s| s.upsert_pending_build(seed_drill_job()));
    let dry_clr = rj(c, format!("{clr_cmd} --dry-run --json")).await;
    assert_eq!(dry_clr["unverified_pending_builds"], 1);
    upd(&store, |s| s.pending_builds.clear());
    let mut fail = seed_drill_job();
    fail.job_id = Some(J_FAIL.parse().unwrap());
    upd(&store, |s| s.upsert_pending_build(fail));
    let _ = err_s(c, &bcmd).await;
    assert_eq!(
        ld(&store).pending_builds[0].terminal_state,
        Some(TemplateBuildJobState::Failed)
    );
    assert!(
        err_s(c, format!("{bcmd} --dry-run"))
            .await
            .contains("refusing build")
    );
    assert!(err_s(c, &bcmd).await.contains("refusing build"));
    assert!(
        err_s(c, format!("guards cleanup --state-file {sf}"))
            .await
            .contains("pending")
    );
    assert!(
        err_s(c, format!("{clr_cmd} --timeout 9223372036854775807s"))
            .await
            .contains("clock range")
    );
    mock.lock().unwrap().hang_once = true;
    assert!(
        err_s(c, format!("{clr_cmd} --timeout 40ms"))
            .await
            .contains("timed out")
    );
    mock.lock().unwrap().on_list_upsert = Some((sp.clone(), seed_drill_job()));
    assert_eq!(
        rj(c, format!("{clr_cmd} --json")).await["cleared_pending_builds"],
        1
    );
    assert!(store.load().unwrap().unwrap().pending_builds.is_empty());
    {
        let mut m = mock.lock().unwrap();
        m.listed = vec![json!({"job_id": J_TWO, "state": "running"})];
    }
    assert!(
        err_s(c, format!("{bcmd} --dry-run"))
            .await
            .contains("active job")
    );
    {
        let mut m = mock.lock().unwrap();
        m.listed = (0..50)
            .map(|_| json!({"job_id": J_TWO, "state": "succeeded"}))
            .collect();
    }
    assert!(
        err_s(c, format!("{bcmd} --dry-run"))
            .await
            .contains("page limit")
    );
    let old_ts = jiff::Timestamp::now()
        .checked_sub(jiff::SignedDuration::from_hours(3))
        .unwrap()
        .to_string();
    mock.lock().unwrap().listed = (0..50)
        .map(|i| {
            let state = if i % 2 == 0 {
                Value::Null
            } else {
                json!("succeeded")
            };
            json!({"job_id": J_TWO, "state": state, "created_at": old_ts})
        })
        .collect();
    assert_eq!(
        rj(c, format!("{bcmd} --dry-run --json")).await["dry_run"],
        true
    );
    mock.lock().unwrap().listed = vec![json!({"job_id": J_TWO, "state": "running"})];
    let mut force_clear = seed_drill_job();
    force_clear.submitted_at = jiff::Timestamp::now()
        .checked_sub(jiff::SignedDuration::from_mins(23 * 60 + 30))
        .unwrap();
    upd(&store, |s| s.upsert_pending_build(force_clear));
    assert_eq!(
        rj(c, format!("{clr_cmd} --force --json")).await["cleared_pending_builds"],
        1
    );
    mock.lock().unwrap().listed.clear();
    upd(&store, |s| s.target_environment = Some(E0.parse().unwrap()));
    assert!(
        err_s(
            c,
            format!("build seed --environment {E1} --state-file {sf} --dry-run")
        )
        .await
        .contains(E0)
    );
}

#[tokio::test]
async fn build_runner_http_contracts() {
    let mut api = MockApi {
        list_404: true,
        releases: vec![
            rel_row((R_SEED, "seed", H_S0), 0, &[H_S0, "latest"]),
            rel_row((R_UNTAG, "code-runtime", H_S1), 0, &[H_S1]),
        ],
        ..Default::default()
    };
    api.on_job_done
        .insert(J_ONE.into(), rel_row((R_NEW, "seed", H_S1), 2, &[H_S1]));
    let e500 = err_r(StatusCode::INTERNAL_SERVER_ERROR, "t");
    let (jr, ju, js1) = (
        job_ok(J_ONE, "running", None, None),
        job_ok(J_ONE, "unspecified", None, None),
        job_ok(J_ONE, "succeeded", Some(H_S1), None),
    );
    api.statuses.insert(J_ONE.into(), vec![e500, jr, ju, js1]);
    api.statuses.insert(
        J_FAIL.into(),
        vec![job_ok(J_FAIL, "failed", None, Some("rootfs failed"))],
    );
    api.statuses.insert(
        J_TWO.into(),
        vec![job_ok(J_TWO, "succeeded", Some(H_S1), None)],
    );
    let (dr, ds) = (
        job_ok(J_DUP, "running", None, None),
        job_ok(J_DUP, "succeeded", Some(H_S1), None),
    );
    api.statuses.insert(J_DUP.into(), vec![dr, ds]);
    api.statuses.insert(
        J_CR.into(),
        vec![job_tpl(J_CR, "code-runtime", "succeeded", Some(H_S1), None)],
    );
    let acc = |id: &str| {
        js(
            StatusCode::ACCEPTED,
            format!(r#"{{"job_id":"{id}","template_name":"seed"}}"#),
        )
    };
    let busy = js(
        StatusCode::CONFLICT,
        r#"{"message":"in progress","retryable":true}"#,
    );
    let (diff, p404) = (
        err_r(StatusCode::CONFLICT, "different request"),
        err_r(StatusCode::NOT_FOUND, "not reserved"),
    );
    let unk = err_r(StatusCode::CONFLICT, "unknown outcome");
    let dup = js(
        StatusCode::CONFLICT,
        format!(r#"{{"message":"dup","details":[{{"key":"job_id","value":"{J_DUP}"}}]}}"#),
    );
    let q1 = [
        acc(J_ONE),
        p404.clone(),
        busy.clone(),
        p404.clone(),
        diff.clone(),
        busy,
        acc(J_TWO),
    ];
    let q2 = [
        diff.clone(),
        unk.clone(),
        diff.clone(),
        unk,
        p404,
        dup.clone(),
        diff.clone(),
    ];
    let q3 = [dup.clone(), diff.clone(), dup.clone(), diff, dup];
    api.post_q.extend(q1.into_iter().chain(q2).chain(q3));
    let (mock, dir) = (Arc::new(Mutex::new(api)), tempfile::tempdir().unwrap());
    let app = Router::new().fallback(mock_router).with_state(mock.clone());
    with_server(app, |c| async move {
        verify_build(&c, &mock, dir.path().join("build.json")).await;
    })
    .await;
}
