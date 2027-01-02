use std::{
    collections::BTreeMap,
    ffi::OsString,
    path::{Path, PathBuf},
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
fn parse_cmd_args<I, T>(args: I) -> Result<RuntimeCommands, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString>,
{
    let base = ["space-admin-cli", "runtime", "upgrade"]
        .into_iter()
        .map(OsString::from);
    let Commands::Runtime { command } =
        Cli::try_parse_from(base.chain(args.into_iter().map(Into::into)))?.command
    else {
        panic!()
    };
    Ok(command)
}
fn parse_cmd(cmd: &str) -> Result<RuntimeCommands, clap::Error> {
    parse_cmd_args(cmd.split_whitespace())
}
fn args_with_state_file(cmd: &str, sp: &Path) -> Vec<OsString> {
    cmd.split_whitespace()
        .map(OsString::from)
        .chain([
            OsString::from("--state-file"),
            sp.as_os_str().to_os_string(),
        ])
        .collect()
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
async fn run_cli_sf(c: &AdminClient, cmd: impl AsRef<str>, sp: &Path) -> Result<String, CliError> {
    c.runtime_command(parse_cmd_args(args_with_state_file(cmd.as_ref(), sp)).unwrap())
        .await
}
async fn rj_sf(c: &AdminClient, cmd: impl AsRef<str>, sp: &Path) -> Value {
    pjson(run_cli_sf(c, cmd, sp).await.unwrap())
}
async fn err_s_sf(c: &AdminClient, cmd: impl AsRef<str>, sp: &Path) -> String {
    run_cli_sf(c, cmd, sp).await.unwrap_err().to_string()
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
    cluster_q: Vec<Resp>,
    cluster_gates: Vec<(
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    )>,
    on_cluster_fail_job: Option<(usize, PathBuf, Uuid)>,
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
        let gate = {
            let mut m = st.lock().unwrap();
            if !m.cluster_gates.is_empty() {
                Some(m.cluster_gates.remove(0))
            } else {
                None
            }
        };
        if let Some((entered_tx, release_rx)) = gate {
            let _ = entered_tx.send(());
            let _ = release_rx.await;
        }
        let mut m = st.lock().unwrap();
        if let Some((skip, sf, key)) = m.on_cluster_fail_job.take() {
            if skip > 0 {
                m.on_cluster_fail_job = Some((skip - 1, sf, key));
            } else {
                let cl: super::state::ClusterIdentity = serde_json::from_str(
                    r#"{"id":"01941234-5678-7abc-8def-0123456789ab","name":"synthetic-cluster"}"#,
                )
                .unwrap();
                let st_writer = UpgradeStateStore::new(Some(&sf), cl, false).unwrap();
                st_writer
                    .update(|s| {
                        if let Some(row) = s
                            .pending_builds
                            .iter_mut()
                            .find(|e| e.idempotency_key == key)
                        {
                            row.terminal_state = Some(TemplateBuildJobState::Failed);
                            row.error = Some("concurrent failure".into());
                        }
                    })
                    .unwrap();
            }
        }
        if !m.cluster_q.is_empty() {
            return m.cluster_q.remove(0);
        }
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
    let store = c.open_upgrade_store(Some(&sp), false).await.unwrap();
    let bcmd = format!("build seed --environment {E1} --drill --poll-interval 20ms");
    for bad in [
        format!("build seed --environment {E0} --drill --publish-tag latest"),
        format!("build seed --environment {E0} --base seed@{H_S0}"),
    ] {
        let _ = run_cli(c, bad).await.unwrap_err();
    }
    let dry_j = rj_sf(c, format!("{bcmd} --dry-run --json"), &sp).await;
    assert!(dry_j["dry_run"] == true && mock.lock().unwrap().posts.is_empty());

    assert_eq!(
        rj_sf(c, format!("{bcmd} --json"), &sp).await["release_id"],
        R_NEW
    );
    let p0 = mock.lock().unwrap().posts[0].2.clone();
    assert!(p0["environment"] == E1 && p0["force"] == true);
    let st = store.load().unwrap().unwrap();
    let (new_id, e1_ref) = (uid(R_NEW), E1.parse().unwrap());
    assert_eq!(st.drill_release_ids, vec![new_id]);
    assert_eq!(st.release_environments.get(&new_id), Some(&e1_ref));

    // Exercise retryable 409 -> 202 (same Idempotency-Key, persists J_TWO) and unknown-outcome 409
    // with details.job_id (must fail and NOT adopt details.job_id).
    let posts_before_retry = mock.lock().unwrap().posts.len();
    let retry_rep = rj_sf(c, format!("{bcmd} --json"), &sp).await;
    assert_eq!(retry_rep["job_id"], J_TWO);
    assert_eq!(retry_rep["release_id"], R_NEW);
    {
        let m = mock.lock().unwrap();
        assert_eq!(m.posts.len(), posts_before_retry + 2);
        assert_eq!(
            m.posts[posts_before_retry].1,
            m.posts[posts_before_retry + 1].1
        );
    }
    assert!(err_s_sf(c, &bcmd, &sp).await.contains("409"));
    assert_eq!(ld(&store).pending_builds.len(), 1);
    assert!(ld(&store).pending_builds[0].job_id.is_none());
    upd(&store, |s| s.pending_builds.clear());

    let mut reuse_cr = mk_job(&format!("build code-runtime --environment {E0}"));
    (reuse_cr.job_id, reuse_cr.prior_release_ids) =
        (Some(J_CR.parse().unwrap()), Some(vec![uid(R_UNTAG)]));
    upd(&store, |s| s.upsert_pending_build(reuse_cr.clone()));
    let set_cmd = "build --settle-pending --poll-interval 20ms --json";
    let _ = run_cli_sf(c, set_cmd, &sp).await.unwrap_err();
    let clr_cmd = "build --clear-pending";
    let _ = run_cli_sf(c, clr_cmd, &sp).await.unwrap_err();
    let clr_txt = run_cli_sf(c, format!("{clr_cmd} --force"), &sp)
        .await
        .unwrap();
    assert!(clr_txt.contains("cleared 1 pending build record(s)"));
    upd(&store, |s| {
        s.drill_release_ids.push(uid(R_UNTAG));
        s.release_environments
            .insert(uid(R_UNTAG), E0.parse().unwrap());
        s.upsert_pending_build(reuse_cr);
    });
    let settled = rj_sf(c, set_cmd, &sp).await;
    assert!(settled["settled_jobs"] == 1 && settled["bound_release_ids"][0] == R_UNTAG);
    let settle_noop_txt = run_cli_sf(c, "build --settle-pending", &sp).await.unwrap();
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
    let _ = run_cli_sf(c, set_cmd, &sp).await.unwrap_err();
    let _ = rj_sf(c, format!("{clr_cmd} --force --json"), &sp).await;
    let unverified = seed_drill_job();
    let unverified_key = unverified.idempotency_key;
    let posts_before = mock.lock().unwrap().posts.len();
    upd(&store, |s| s.upsert_pending_build(unverified));
    assert!(
        err_s_sf(c, "state --reset --dry-run", &sp)
            .await
            .contains("pending build")
    );
    assert!(
        err_s_sf(c, "state --reset", &sp)
            .await
            .contains("pending build")
    );
    let clr_js = format!("{clr_cmd} --json");
    for cmd in [
        set_cmd.to_string(),
        format!("{set_cmd} --dry-run"),
        clr_js.clone(),
        format!("{clr_cmd} --dry-run"),
    ] {
        let msg = err_s_sf(c, cmd, &sp).await;
        assert!(msg.contains("no recorded job_id") && msg.contains("runtime upgrade build"));
    }
    // Fresh (< 23h) and in-quarantine (23h..25h) key-only receipts are refused even with --force.
    assert!(
        err_s_sf(c, format!("{clr_cmd} --force --dry-run"), &sp)
            .await
            .contains("23h replay window")
    );
    assert!(
        err_s_sf(c, format!("{clr_cmd} --force"), &sp)
            .await
            .contains("23h replay window")
    );
    upd(&store, |s| {
        s.pending_builds[0].submitted_at = jiff::Timestamp::now()
            .checked_sub(jiff::SignedDuration::from_hours(24))
            .unwrap();
    });
    assert!(
        err_s_sf(c, format!("{clr_cmd} --force --dry-run"), &sp)
            .await
            .contains("25h reservation quarantine")
    );
    assert!(
        err_s_sf(c, format!("{clr_cmd} --force"), &sp)
            .await
            .contains("25h reservation quarantine")
    );
    // Restore fresh timestamp to verify --dry-run resume and different-request refusal.
    upd(&store, |s| {
        s.pending_builds[0].submitted_at = jiff::Timestamp::now();
    });
    assert_eq!(mock.lock().unwrap().posts.len(), posts_before);
    let dry_resume = rj_sf(c, format!("{bcmd} --dry-run --json"), &sp).await;
    assert!(dry_resume["dry_run"] == true && dry_resume["resumed_existing"] == true);
    assert_eq!(mock.lock().unwrap().posts.len(), posts_before);
    assert!(
        err_s_sf(c, format!("build code-runtime --environment {E1}"), &sp)
            .await
            .contains("refusing build")
    );
    assert_eq!(mock.lock().unwrap().posts.len(), posts_before);
    // Past the 25h quarantine window, --clear-pending --force succeeds with 0 POSTs.
    upd(&store, |s| {
        s.pending_builds[0].submitted_at = jiff::Timestamp::now()
            .checked_sub(jiff::SignedDuration::from_hours(26))
            .unwrap();
    });
    let dry_clr = rj_sf(c, format!("{clr_cmd} --force --dry-run --json"), &sp).await;
    assert_eq!(dry_clr["unverified_pending_builds"], 1);
    assert_eq!(mock.lock().unwrap().posts.len(), posts_before);
    assert_eq!(ld(&store).pending_builds[0].idempotency_key, unverified_key);
    assert_eq!(
        rj_sf(c, format!("{clr_cmd} --force --json"), &sp).await["cleared_pending_builds"],
        1
    );
    assert_eq!(mock.lock().unwrap().posts.len(), posts_before);
    assert!(ld(&store).pending_builds.is_empty());
    let _ = run_cli_sf(c, "state --reset --dry-run", &sp).await.unwrap();
    {
        let mut m = mock.lock().unwrap();
        m.list_404 = false;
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
    assert_eq!(rj_sf(c, set_cmd, &sp).await["bound_release_ids"][0], R_TWIN);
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
    let _ = err_s_sf(c, set_cmd, &sp).await;
    assert!(!ld(&store).drill_release_ids.contains(&uid(R_TWIN)));
    let _ = rj_sf(c, format!("{clr_cmd} --force --json"), &sp).await;
    let mut fail = seed_drill_job();
    fail.job_id = Some(J_FAIL.parse().unwrap());
    upd(&store, |s| s.upsert_pending_build(fail));
    let _ = err_s_sf(c, &bcmd, &sp).await;
    assert_eq!(
        ld(&store).pending_builds[0].terminal_state,
        Some(TemplateBuildJobState::Failed)
    );
    assert!(
        err_s_sf(c, format!("{bcmd} --dry-run"), &sp)
            .await
            .contains("refusing build")
    );
    assert!(err_s_sf(c, &bcmd, &sp).await.contains("refusing build"));
    assert!(err_s_sf(c, "guards cleanup", &sp).await.contains("pending"));
    assert!(
        err_s_sf(c, format!("{clr_cmd} --timeout 9223372036854775807s"), &sp)
            .await
            .contains("clock range")
    );
    mock.lock().unwrap().hang_once = true;
    assert!(
        err_s_sf(c, format!("{clr_cmd} --timeout 40ms"), &sp)
            .await
            .contains("timed out")
    );
    mock.lock().unwrap().on_list_upsert = Some((sp.clone(), seed_drill_job()));
    assert_eq!(
        rj_sf(c, format!("{clr_cmd} --json"), &sp).await["cleared_pending_builds"],
        1
    );
    assert!(store.load().unwrap().unwrap().pending_builds.is_empty());
    {
        let mut m = mock.lock().unwrap();
        m.listed = vec![json!({"job_id": J_TWO, "state": "running"})];
    }
    assert!(
        err_s_sf(c, format!("{bcmd} --dry-run"), &sp)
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
        err_s_sf(c, format!("{bcmd} --dry-run"), &sp)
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
        rj_sf(c, format!("{bcmd} --dry-run --json"), &sp).await["dry_run"],
        true
    );
    // Even past the 25h quarantine, key-only --clear-pending --force refuses while a live build is visible.
    mock.lock().unwrap().listed = vec![json!({"job_id": J_TWO, "state": "running"})];
    let mut force_clear = seed_drill_job();
    force_clear.submitted_at = jiff::Timestamp::now()
        .checked_sub(jiff::SignedDuration::from_hours(26))
        .unwrap();
    upd(&store, |s| s.upsert_pending_build(force_clear));
    assert!(
        err_s_sf(c, format!("{clr_cmd} --force --json"), &sp)
            .await
            .contains("active job")
    );
    mock.lock().unwrap().listed.clear();
    assert_eq!(
        rj_sf(c, format!("{clr_cmd} --force --json"), &sp).await["cleared_pending_builds"],
        1
    );
    upd(&store, |s| s.target_environment = Some(E0.parse().unwrap()));
    assert!(
        err_s_sf(c, format!("build seed --environment {E1} --dry-run"), &sp)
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
    let dup = js(
        StatusCode::CONFLICT,
        format!(r#"{{"message":"dup","details":[{{"key":"job_id","value":"{J_DUP}"}}]}}"#),
    );
    api.post_q.extend([acc(J_ONE), busy, acc(J_TWO), dup]);
    let (mock, dir) = (Arc::new(Mutex::new(api)), tempfile::tempdir().unwrap());
    let app = Router::new().fallback(mock_router).with_state(mock.clone());
    with_server(app, |c| async move {
        verify_build(&c, &mock, dir.path().join("build.json")).await;
    })
    .await;
}

#[test]
fn merge_base_pending_build_fails_closed_on_active_receipt_and_accepts_settled_state() {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[expect(
        dead_code,
        reason = "fields exist only to validate strict merge-base deserialization"
    )]
    struct MergeBasePendingBuildJob {
        idempotency_key: Uuid,
        template_name: SystemTemplate,
        environment: pplx_space_execution_spec::EnvironmentReference,
        #[serde(default)]
        base: Option<pplx_space_template_model::TemplateReference>,
        #[serde(default)]
        force: bool,
        #[serde(default)]
        publish_tags: Vec<pplx_space_template_model::TemplateTag>,
        #[serde(default)]
        drill: bool,
        submitted_at: String,
        #[serde(default)]
        job_id: Option<pplx_space_template_model::BuildRunId>,
        #[serde(default)]
        terminal_state: Option<TemplateBuildJobState>,
        #[serde(default)]
        content_hash: Option<pplx_space_content_digest::ContentHash>,
        #[serde(default)]
        error: Option<String>,
        #[serde(default)]
        prior_release_ids: Option<Vec<Uuid>>,
    }

    let active_json = serde_json::to_string(&seed_drill_job()).unwrap();
    let err = serde_json::from_str::<MergeBasePendingBuildJob>(&active_json)
        .err()
        .expect("merge-base strict struct must reject active pending receipt");
    assert!(err.to_string().contains("cluster_verified"));

    let cluster: super::state::ClusterIdentity = serde_json::from_str(
        r#"{"id":"01941234-5678-7abc-8def-0123456789ab","name":"synthetic-cluster"}"#,
    )
    .unwrap();
    let settled = UpgradeState::new(&cluster);
    let settled_val = serde_json::to_value(&settled).unwrap();
    assert!(settled_val.get("pending_builds").is_none());
}

#[tokio::test]
async fn submission_timeout_unverified_receipt_and_concurrent_settlement() {
    let mut api = MockApi {
        list_404: true,
        releases: vec![rel_row((R_SEED, "seed", H_S0), 0, &[H_S0, "latest"])],
        ..Default::default()
    };
    api.on_job_done
        .insert(J_ONE.into(), rel_row((R_NEW, "seed", H_S1), 2, &[H_S1]));
    api.statuses.insert(
        J_ONE.into(),
        vec![job_ok(J_ONE, "succeeded", Some(H_S1), None)],
    );
    let acc_one = js(
        StatusCode::ACCEPTED,
        format!(r#"{{"job_id":"{J_ONE}","template_name":"seed"}}"#),
    );
    api.post_q
        .extend([acc_one.clone(), acc_one.clone(), acc_one]);

    let (mock, dir) = (Arc::new(Mutex::new(api)), tempfile::tempdir().unwrap());
    let app = Router::new().fallback(mock_router).with_state(mock.clone());
    with_server(app, |c| async move {
        // 1. send_raw_with_timeout honors caller timeout with explicit per-request synchronization.
        let url = c.admin_url("/cluster");
        let (entered_tx1, entered_rx1) = tokio::sync::oneshot::channel();
        let (release_tx1, release_rx1) = tokio::sync::oneshot::channel();
        mock.lock()
            .unwrap()
            .cluster_gates
            .push((entered_tx1, release_rx1));
        let mut timeout_fut =
            Box::pin(c.send_raw_with_timeout(c.http.get(&url), Duration::from_millis(150)));
        tokio::select! {
            biased;
            res = &mut timeout_fut => {
                panic!("request finished before /cluster received it: {res:?}");
            }
            res = tokio::time::timeout(Duration::from_secs(2), entered_rx1) => {
                res.unwrap().unwrap();
            }
        }
        let err = tokio::time::timeout(Duration::from_secs(2), timeout_fut)
            .await
            .expect("timed-out request did not finish within watchdog")
            .unwrap_err();
        assert!(err.to_string().contains("timed out"));
        let _ = release_tx1.send(());

        let (entered_tx2, entered_rx2) = tokio::sync::oneshot::channel();
        let (release_tx2, release_rx2) = tokio::sync::oneshot::channel();
        mock.lock()
            .unwrap()
            .cluster_gates
            .push((entered_tx2, release_rx2));
        let ok_fut = c.send_raw_with_timeout(c.http.get(&url), Duration::from_secs(2));
        let release_fut = async {
            tokio::time::timeout(Duration::from_secs(2), entered_rx2)
                .await
                .unwrap()
                .unwrap();
            let _ = release_tx2.send(());
        };
        let (ok_res, ()) = tokio::join!(ok_fut, release_fut);
        assert_eq!(ok_res.unwrap().0, 200);

        // 2. Post-202 /cluster 503 preserves job_id with cluster_verified = false;
        //    --settle-pending verifies /cluster and binds the release.
        let sp = dir.path().join("unverified.json");
        let store = c.open_upgrade_store(Some(&sp), false).await.unwrap();
        let ok_cl = js(
            StatusCode::OK,
            r#"{"id":"01941234-5678-7abc-8def-0123456789ab","name":"synthetic-cluster"}"#,
        );
        let other_cl = js(
            StatusCode::OK,
            r#"{"id":"01941234-5678-7abc-8def-999999999999","name":"other-cluster"}"#,
        );
        let bcmd = format!("build seed --environment {E1} --drill --poll-interval 20ms");
        // Calls to /cluster during run_build: (1) upgrade_build_command open, (2) save_verified_state pre-POST,
        // (3) post-202 verify_cluster_identity -> 503!
        mock.lock().unwrap().cluster_q.extend([
            ok_cl.clone(),
            ok_cl.clone(),
            err_r(StatusCode::SERVICE_UNAVAILABLE, "cluster check unavailable"),
        ]);
        let _ = run_cli_sf(&c, &bcmd, &sp).await.unwrap_err();
        let pending = &ld(&store).pending_builds;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].job_id, Some(J_ONE.parse().unwrap()));
        assert!(!pending[0].cluster_verified);

        let settled = rj_sf(
            &c,
            "build --settle-pending --poll-interval 20ms --json",
            &sp,
        )
        .await;
        assert_eq!(settled["settled_jobs"], 1);
        assert_eq!(settled["bound_release_ids"][0], R_NEW);
        assert!(ld(&store).pending_builds.is_empty());

        // 3. Post-202 positive ClusterMismatch must NOT persist job_id to the wrong ledger.
        let sp2 = dir.path().join("mismatch.json");
        let store2 = c.open_upgrade_store(Some(&sp2), false).await.unwrap();
        mock.lock()
            .unwrap()
            .cluster_q
            .extend([ok_cl.clone(), ok_cl.clone(), other_cl.clone()]);
        assert!(matches!(
            run_cli_sf(&c, &bcmd, &sp2).await.unwrap_err(),
            CliError::StateFile(super::StateFileError::ClusterMismatch { .. })
        ));
        assert_eq!(ld(&store2).pending_builds.len(), 1);
        assert!(ld(&store2).pending_builds[0].job_id.is_none());

        // 3b. Cluster switch during retry backoff aborts before sending a second POST.
        let sp3 = dir.path().join("retry-mismatch.json");
        let _store3 = c.open_upgrade_store(Some(&sp3), false).await.unwrap();
        let posts_before_switch = mock.lock().unwrap().posts.len();
        {
            let mut m = mock.lock().unwrap();
            m.post_q.insert(
                0,
                js(
                    StatusCode::CONFLICT,
                    r#"{"message":"in progress","retryable":true}"#,
                ),
            );
            // (1) open store, (2) pre-POST save_verified_state, (3) pre-retry verify_cluster_identity -> mismatch!
            m.cluster_q.extend([ok_cl.clone(), ok_cl, other_cl]);
        }
        assert!(matches!(
            run_cli_sf(&c, &bcmd, &sp3).await.unwrap_err(),
            CliError::StateFile(super::StateFileError::ClusterMismatch { .. })
        ));
        assert_eq!(mock.lock().unwrap().posts.len(), posts_before_switch + 1);

        // 4. Concurrent settlement race: pre-observed matching job disappeared before our
        //    settlement read; returns settled release with 0 new POSTs when bound, and refuses
        //    with 0 new POSTs when unbound.
        let posts_before = mock.lock().unwrap().posts.len();
        let mut matched = seed_drill_job();
        matched.job_id = Some(J_ONE.parse().unwrap());
        let ctx = super::build_runner::BuildRunnerContext {
            client: &c,
            store: &store,
            deadline: std::time::Instant::now() + Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            dry_run: false,
        };
        let recovered = pjson(
            super::build_runner::recover_concurrently_removed_match(&ctx, matched.clone(), true)
                .await
                .unwrap(),
        );
        assert_eq!(recovered["release_id"], R_NEW);
        assert_eq!(recovered["resumed_existing"], true);
        assert_eq!(mock.lock().unwrap().posts.len(), posts_before);

        // Non-drill recovery must not treat a drill-owned release as settled.
        let mut non_drill_matched = matched.clone();
        non_drill_matched.drill = false;
        let non_drill_err =
            super::build_runner::recover_concurrently_removed_match(&ctx, non_drill_matched, true)
                .await
                .unwrap_err()
                .to_string();
        assert!(non_drill_err.contains("concurrently removed"));
        assert_eq!(mock.lock().unwrap().posts.len(), posts_before);

        upd(&store, |s| {
            s.drill_release_ids.clear();
            s.release_environments.clear();
        });
        let err = super::build_runner::recover_concurrently_removed_match(&ctx, matched, true)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("concurrently removed"));
        assert_eq!(mock.lock().unwrap().posts.len(), posts_before);

        // 5. Key-only receipt (job_id: None): --settle-pending stays read-only (0 POSTs) and
        //    points to rerunning build; rerunning build with matching args replays the exact
        //    saved Idempotency-Key, adopts the replayed 202 job_id, and settles the build.
        let key_only = seed_drill_job();
        let saved_key = key_only.idempotency_key;
        upd(&store, |s| {
            s.pending_builds.clear();
            s.upsert_pending_build(key_only);
        });
        let posts_before_replay = mock.lock().unwrap().posts.len();
        let settle_err = err_s_sf(&c, "build --settle-pending --poll-interval 20ms", &sp).await;
        assert!(settle_err.contains("runtime upgrade build"));
        assert_eq!(mock.lock().unwrap().posts.len(), posts_before_replay);
        let replayed = rj_sf(&c, format!("{bcmd} --json"), &sp).await;
        assert_eq!(replayed["resumed_existing"], true);
        assert_eq!(replayed["job_id"], J_ONE);
        assert_eq!(replayed["release_id"], R_NEW);
        {
            let m = mock.lock().unwrap();
            assert_eq!(m.posts.len(), posts_before_replay + 1);
            assert_eq!(m.posts[posts_before_replay].1, saved_key.to_string());
            assert_eq!(
                m.posts[posts_before_replay].2,
                json!({"environment": E1, "base": null, "force": true, "publish_tags": []})
            );
        }
        assert!(ld(&store).pending_builds.is_empty());

        // 5b. Expired key-only receipt (>= 23h old) is refused by both --dry-run and live build
        //     with zero POSTs and remains intact in state for operator reconciliation.
        let mut expired = seed_drill_job();
        let expired_key = expired.idempotency_key;
        expired.submitted_at = jiff::Timestamp::now()
            .checked_sub(jiff::SignedDuration::from_mins(23 * 60 + 30))
            .unwrap();
        upd(&store, |s| s.upsert_pending_build(expired));
        let posts_before_expired = mock.lock().unwrap().posts.len();
        assert!(
            err_s_sf(&c, format!("{bcmd} --dry-run"), &sp)
                .await
                .contains("replay window expired")
        );
        assert!(
            err_s_sf(&c, &bcmd, &sp)
                .await
                .contains("replay window expired")
        );
        assert_eq!(mock.lock().unwrap().posts.len(), posts_before_expired);
        assert_eq!(ld(&store).pending_builds.len(), 1);
        assert_eq!(ld(&store).pending_builds[0].idempotency_key, expired_key);
        upd(&store, |s| s.pending_builds.clear());

        // 6. Updating cluster_verified under lock mutates only that field and preserves any
        //    concurrently saved terminal_state and error.
        let mut unverified_row = seed_drill_job();
        let ukey = unverified_row.idempotency_key;
        unverified_row.job_id = Some(J_FAIL.parse().unwrap());
        unverified_row.cluster_verified = false;
        upd(&store, |s| s.upsert_pending_build(unverified_row));
        mock.lock().unwrap().on_cluster_fail_job = Some((1, sp.clone(), ukey));
        // Poll on J_FAIL returns 404 (not in statuses), exiting right after cluster_verified update.
        let _ = run_cli_sf(&c, "build --settle-pending --poll-interval 20ms", &sp)
            .await
            .unwrap_err();
        let row = &ld(&store).pending_builds[0];
        assert!(row.cluster_verified);
        assert_eq!(row.terminal_state, Some(TemplateBuildJobState::Failed));
        assert_eq!(row.error.as_deref(), Some("concurrent failure"));
    })
    .await;
}
