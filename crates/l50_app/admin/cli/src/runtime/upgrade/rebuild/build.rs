//! System-template builds, release resolution, and `:latest` tag promotion.
use super::super::build_runner::{BuildEnvelope, extract_conflict_job_id};
use super::super::guards::{
    api_err, error_is_retryable_conflict, extract_twin_original_release_id,
};
use super::*;
use crate::admin_client::interpret_response;
use jiff::{SignedDuration, Timestamp};
use pplx_space_template_model::{TemplateBuildJobState as JobState, TemplateReference};
use reqwest::{RequestBuilder, StatusCode};
const IDEMPOTENCY_KEY_HEADER: &str = "Idempotency-Key";
const MAX_TAG_RACES: usize = 3;
const HTTP_CAP: Duration = Duration::from_secs(30);
type BuildArg = (SystemTemplate, Option<ContentHash>, Duration);
type RelCtx<'a> = (RelRows<'a>, &'a UpgradeState);
type DlMsg<'a> = (Instant, &'a dyn Fn() -> String);
pub(super) fn fmt_dur(d: Duration) -> String {
    SignedDuration::try_from(d).map_or_else(|_| format!("{d:?}"), |s| s.to_string())
}
pub(super) fn rem_dl(dl: Instant, msg: impl FnOnce() -> String) -> Res<Duration> {
    let rem = dl.saturating_duration_since(Instant::now());
    chk!(!rem.is_zero(), Err(CliError::Unsupported(msg())));
    Ok(rem)
}
fn is_live_state(s: JobState) -> bool {
    use JobState::*;
    matches!(s, Pending | Running | Unspecified)
}
fn is_reservation_conflict(body: &str) -> bool {
    let Ok(v) = serde_json::from_str::<Value>(body) else {
        return true;
    };
    let k = |d: &Value| d.get("key").and_then(Value::as_str) == Some("reserved_at");
    let a = v.get("details").and_then(Value::as_array);
    error_is_retryable_conflict(body)
        || a.is_some_and(|x| x.iter().any(k))
        || extract_conflict_job_id(body).is_some()
}
async fn has_active_build(ctx: Ctx<'_>, tpl: SystemTemplate, id: BuildRunId) -> Res<bool> {
    let p1 = format!("/templates/{tpl}/builds/{id}");
    match ctx.admin_get::<BuildEnvelope>(&p1).await {
        Ok(env) if env.state.is_none_or(is_live_state) => return Ok(true),
        Ok(_) => {}
        Err(CliError::Api { status: 404, .. }) => return Ok(true),
        Err(e) => return Err(e),
    }
    let p2 = format!("/templates/{tpl}/builds?limit=50");
    match ctx.admin_get::<Vec<BuildEnvelope>>(&p2).await {
        Ok(rows) => Ok(rows.into_iter().any(|r| r.state.is_none_or(is_live_state))),
        Err(CliError::Api { status: 404, .. }) => Ok(false),
        Err(e) => Err(e),
    }
}
pub(super) async fn clear_pend(c: Ctx<'_>, st: &mut UpgradeState, t: SystemTemplate) -> Res<()> {
    let tail = |r: &str| extract_conflict_job_id(r.split_once(": ")?.1);
    let err_j = |r: &str| extract_conflict_job_id(r).or_else(|| tail(r));
    let is_t = |j: &PendingBuildJob| j.terminal_state.is_none() && j.template == t;
    for j in st.pending_build_jobs.iter().filter(|j| is_t(j)) {
        let Some(jid) = j.job_id.or_else(|| j.error.as_deref().and_then(err_j)) else {
            let k = j.idempotency_key;
            return unsup!("pending {t} {k} lacks job_id; run `build --clear-pending`");
        };
        let done = j.content_hash.is_some() || !has_active_build(c, t, jid).await?;
        chk!(done, unsup!("pending {t} build is still active"));
    }
    st.pending_build_jobs.retain(|j| !is_t(j));
    c.save_state(st)
}
type SysEnv = (SystemTemplate, Env);
type JobIn<'a> = (SysEnv, Option<TemplateReference>, RelRows<'a>);
fn new_job(((tpl, env), base, rels): JobIn<'_>) -> PendingBuildJob {
    let n = tpl.as_str();
    let ok = |r: &&TemplateReleaseRow| r.template_name.as_str() == n && r.is_firecracker();
    let pr: Vec<_> = rels.iter().filter(ok).map(|r| r.id).collect();
    let j = json!({ "idempotency_key": Uuid::now_v7(), "template": tpl, "environment": env, "base": base, "force": true, "submitted_at": Timestamp::now().to_string(), "prior_release_ids": pr });
    serde_json::from_value(j).expect("valid PendingBuildJob")
}
pub(super) async fn send_dl(c: Ctx<'_>, req: RequestBuilder, (dl, t): DlMsg<'_>) -> Res<String> {
    let rem = rem_dl(dl, t)?;
    let map_r = |(s, b): (u16, String)| {
        let code = StatusCode::from_u16(s).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        interpret_response(code, &b)
    };
    let fut = tokio::time::timeout(rem.min(HTTP_CAP), c.client.send_raw(req));
    tokio::select! {
        r = fut => match r {
            Ok(v) => v.and_then(map_r),
            Err(_) if Instant::now() >= dl => Err(CliError::Unsupported(t())),
            Err(_) => Err(CliError::Transport("HTTP request timed out".into())),
        },
        err = c.wait_interrupted() => Err(err),
    }
}
type PollOut = (JobState, BuildEnvelope);
type BuildOut = (BuildRunId, RebuiltTemplateRelease);
type WaitJob = ((SystemTemplate, BuildRunId), (Instant, Duration));
async fn wait_dl(c: Ctx<'_>, ((tpl, jid), (dl, tmo_d)): WaitJob) -> Res<PollOut> {
    let url = c.client.admin_url(format!("/templates/{tpl}/builds/{jid}"));
    let dur = fmt_dur(tmo_d);
    let tmo = || format!("timed out waiting for {tpl} build {jid} after {dur}");
    loop {
        c.check_interrupted()?;
        match send_dl(c, c.client.http.get(&url), (dl, &tmo)).await {
            Ok(raw) => {
                let env: BuildEnvelope = decode(&raw, "build status")?;
                let ok = env.job_id == jid && env.template_name == Some(tpl);
                let bad = || CliError::Decode("build status mismatch".into());
                let st = env.state.filter(|_| ok).ok_or_else(bad)?;
                let live = matches!(st, JobState::Pending | JobState::Running);
                chk!(live, Ok((st, env)));
            }
            Err(e) if is_transient_error(&e) => {}
            Err(e) => return Err(e),
        }
        c.sleep(BUILD_POLL.min(rem_dl(dl, tmo)?)).await?;
    }
}
pub(super) async fn build_tpl(ctx: Ctx<'_>, st: &mut UpgradeState, a: BuildArg) -> Res<BuildOut> {
    use JobState::{Failed, PublishFailed, Succeeded};
    let (tpl, base_hash, timeout) = a;
    ctx.check_interrupted()?;
    let (env, dl) = (ctx.args.environment, Instant::now() + timeout);
    let b_tmo = || format!("timed out during {tpl} build");
    let b_opt = base_hash.map(|h| format!("seed@{h}").parse::<TemplateReference>());
    let base = b_opt
        .transpose()
        .map_err(|e| CliError::Argument(e.to_string()))?;
    let is_act = |j: &&PendingBuildJob| j.terminal_state.is_none() && j.template == tpl && !j.drill;
    let ok_r =
        |e: &PendingBuildJob| (e.environment, &e.base) == (env, &base) && e.publish_tags.is_empty();
    let (mut pending, mut resumed) = match st.pending_build_jobs.iter().find(is_act).cloned() {
        Some(ex) if ok_r(&ex) => (ex, true),
        Some(ex) => return unsup!("unfinished {tpl} build ({}) conflicts", ex.environment),
        None => {
            let rels: Vec<_> = ctx.get_dl("/template-releases", (dl, &b_tmo)).await?;
            ctx.check_interrupted()?;
            let entry = new_job(((tpl, env), base.clone(), &rels));
            st.upsert_pending_build(entry.clone());
            ctx.save_state(st)?;
            (entry, false)
        }
    };
    let job_id = loop {
        if let Some(id) = pending.job_id {
            break id;
        }
        let k = pending.idempotency_key;
        let ok_w = !resumed || pending.has_live_idempotency_window();
        chk!(ok_w, unsup!("pending {tpl} build key {k} expired"));
        let mut ambig = resumed;
        match post_job(ctx, (&pending, dl), &mut ambig).await {
            Ok(id) => {
                (pending.job_id, pending.error) = (Some(id), None);
                st.upsert_pending_build(pending.clone());
                ctx.save_state(st)?;
                break id;
            }
            Err(CliError::Api { status: 409, body }) if resumed => {
                let c_jid = extract_conflict_job_id(&body);
                if let Some(jid) = c_jid
                    && !has_active_build(ctx, tpl, jid).await?
                {
                    let rels: Vec<_> = ctx.get_dl("/template-releases", (dl, &b_tmo)).await?;
                    let pr = pending.prior_release_ids.as_deref().unwrap_or(&[]);
                    let n = tpl.as_str();
                    let new_fc = |r: &TemplateReleaseRow| {
                        r.template_name.as_str() == n && r.is_firecracker() && !pr.contains(&r.id)
                    };
                    if !rels.iter().any(new_fc) {
                        let k = pending.idempotency_key;
                        st.pending_build_jobs.retain(|j| j.idempotency_key != k);
                        (pending, resumed) = (new_job(((tpl, env), base.clone(), &rels)), false);
                        st.upsert_pending_build(pending.clone());
                        ctx.save_state(st)?;
                        continue;
                    }
                }
                pending.error = Some(body.clone());
                st.upsert_pending_build(pending);
                ctx.save_state(st)?;
                return Err(api_err(409, body));
            }
            Err(err) => {
                let k = pending.idempotency_key;
                st.pending_build_jobs.retain(|j| j.idempotency_key != k);
                if ambig {
                    let b = match &err {
                        CliError::Api { body, .. } => body.clone(),
                        o => o.to_string(),
                    };
                    pending.error = Some(b);
                    st.upsert_pending_build(pending);
                }
                ctx.save_state(st)?;
                return Err(err);
            }
        }
    };
    let pkey = pending.idempotency_key;
    let content_hash = match pending.content_hash {
        Some(ch) => ch,
        None => {
            let (bst, status) = wait_dl(ctx, ((tpl, job_id), (dl, timeout))).await?;
            let (Succeeded, Some(ch)) = (bst, status.content_hash) else {
                if matches!(bst, Failed | PublishFailed) {
                    st.pending_build_jobs.retain(|j| j.idempotency_key != pkey);
                    ctx.save_state(st)?;
                }
                let error = status.error.unwrap_or_else(|| "no error detail".into());
                let (jid, ch) = (job_id.to_string(), status.content_hash);
                return Err(match bst {
                    Succeeded => CliError::Decode(format!("{tpl} {job_id} omitted content_hash")),
                    Failed | PublishFailed => CliError::Build {
                        job_id: jid,
                        state: bst,
                        content_hash: ch,
                        error,
                    },
                    o => CliError::Decode(format!("unexpected state {o}")),
                });
            };
            pending.content_hash = Some(ch);
            st.upsert_pending_build(pending.clone());
            ctx.save_state(st)?;
            ch
        }
    };
    let after: Vec<_> = ctx.get_dl("/template-releases", (dl, &b_tmo)).await?;
    let release_id = pick_rel((tpl.as_str(), content_hash), &pending, (&after, st))?;
    st.pending_build_jobs.retain(|j| j.idempotency_key != pkey);
    let sp = ((release_id, content_hash), (env, base_hash), true);
    let rel = mk_rel(tpl.as_str(), sp);
    record_rebuilt_release(st, rel.clone());
    ctx.save_state(st)?;
    Ok((job_id, rel))
}
type PostIn<'a> = (&'a PendingBuildJob, Instant);
async fn post_job(ctx: Ctx<'_>, (j, dl): PostIn<'_>, amb: &mut bool) -> Res<BuildRunId> {
    let (tpl, idem) = (j.template, j.idempotency_key.to_string());
    let path = format!("/system-templates/{tpl}/builds");
    let url = ctx.client.admin_url(path);
    let tmo = || format!("timed out submitting {tpl} build");
    let body = json!({ "environment": j.environment, "base": j.base, "force": j.force, "publish_tags": j.publish_tags });
    loop {
        ctx.check_interrupted()?;
        ctx.reconfirm_cluster().await?;
        let post = ctx.client.http.post(&url);
        let req = post.header(IDEMPOTENCY_KEY_HEADER, &idem).json(&body);
        match send_dl(ctx, req, (dl, &tmo)).await {
            Ok(raw) => {
                *amb = true;
                let acc: BuildEnvelope = decode(&raw, "system template build")?;
                let bad = || CliError::Decode(format!("build {:?} != {tpl}", acc.template_name));
                chk!(acc.template_name == Some(tpl), Err(bad()));
                return Ok(acc.job_id);
            }
            Err(CliError::Api { status: 409, body }) => {
                *amb |= is_reservation_conflict(&body);
                let retry = error_is_retryable_conflict(&body);
                if retry && let Ok(r) = rem_dl(dl, tmo) {
                    ctx.sleep(BUILD_POLL.min(r)).await?;
                    continue;
                }
                return Err(api_err(409, body));
            }
            Err(err) => {
                let is_4xx = matches!(&err, CliError::Api { status, .. } if *status < 500);
                let tr = is_transient_error(&err);
                chk!(!(is_4xx && !tr), Err(err));
                *amb = true;
                if tr && let Ok(r) = rem_dl(dl, tmo) {
                    ctx.sleep(BUILD_POLL.min(r)).await?;
                    continue;
                }
                return Err(err);
            }
        }
    }
}
async fn live_lat(ctx: Ctx<'_>, tpl: &str) -> Res<Option<(Uuid, ContentHash)>> {
    let rels: Vec<TemplateReleaseRow> = ctx.admin_get("/template-releases").await?;
    let ok = |r: &TemplateReleaseRow| r.is_firecracker() && r.template_name.as_str() == tpl;
    let is_l = |r: &TemplateReleaseRow| ok(r) && r.tags.iter().any(|t| t == "latest");
    Ok(rels.into_iter().find(is_l).map(|r| (r.id, r.content_hash)))
}
type CasIn = (Uuid, Uuid, bool);
async fn cas_latest_tag(ctx: Ctx<'_>, st: &mut UpgradeState, tpl: &str, a: CasIn) -> Res<Uuid> {
    let (mut target, exp_old, twin_ok) = a;
    let req = json!({ "tag": "latest", "expected_current_release_id": exp_old });
    let had_prior = twin_ok && st.rebuild.pending_latest_rollbacks.contains_key(tpl);
    let (mut redir, mut ambig, mut drop_rb) = (false, had_prior, false);
    let (mut races, mut tries) = (0, 0);
    let is_5xx = |e: &CliError| matches!(e, CliError::Api { status, .. } if *status >= 500);
    let res: Res<Uuid> = loop {
        if twin_ok {
            st.rebuild.pending_latest_rollbacks.remove(tpl);
            if target != exp_old {
                let j = json!({ "previous_release_id": exp_old, "promoted_release_id": target });
                let ent = serde_json::from_value(j).expect("ent");
                st.rebuild.pending_latest_rollbacks.insert(tpl.into(), ent);
            }
            ctx.save_state(st)?;
        }
        let p = format!("/template-releases/{target}/tag");
        match ctx.put_1::<_, Value>(&p, &req).await {
            Ok(_) => break Ok(target),
            Err(CliError::Api { status: 409, body }) => {
                let orig = (twin_ok && !redir).then(|| extract_twin_original_release_id(&body));
                if let Some(orig) = orig.flatten() {
                    (target, redir, races, tries) = (orig, true, 0, 0);
                    continue;
                }
                if races < MAX_TAG_RACES && error_is_retryable_conflict(&body) {
                    races += 1;
                    ctx.sleep(BUILD_POLL).await?;
                    continue;
                }
                drop_rb = !ambig;
                break Err(api_err(409, body));
            }
            Err(CliError::Api { status: 412, body }) => {
                let ok = live_lat(ctx, tpl).await?.map(|x| x.0) == Some(target);
                drop_rb = !ambig;
                break ok.then_some(target).ok_or_else(|| api_err(412, body));
            }
            Err(err) if is_transient_error(&err) || is_5xx(&err) => {
                ambig = true;
                if twin_ok {
                    ctx.check_interrupted()?;
                }
                let cur = live_lat(ctx, tpl).await?.map(|x| x.0);
                if cur == Some(target) {
                    break Ok(target);
                }
                if cur == Some(exp_old) {
                    if is_transient_error(&err) && tries < TRANSIENT_RETRIES {
                        tries += 1;
                        ctx.sleep(BUILD_POLL).await?;
                        continue;
                    }
                    drop_rb = true;
                }
                break Err(err);
            }
            Err(err) => {
                drop_rb = !ambig && !is_5xx(&err);
                break Err(err);
            }
        }
    };
    if twin_ok && drop_rb {
        st.rebuild.pending_latest_rollbacks.remove(tpl);
        ctx.save_state(st)?;
    }
    res
}
type PromIn<'a> = (&'a str, &'a RebuiltTemplateRelease, Uuid);
pub(super) async fn promote_tag(c: Ctx<'_>, s: &mut UpgradeState, a: PromIn<'_>) -> Res<Uuid> {
    let (t, r, p) = a;
    let ex = s.rebuild.pending_latest_rollbacks.get(t).copied();
    if let Some(e) = ex {
        let (cur, pid) = (live_lat(c, t).await?, e.promoted_release_id);
        if cur == Some((pid, r.content_hash)) {
            return Ok(pid);
        }
        let ok_p = cur.map(|x| x.0) == Some(e.previous_release_id);
        chk!(ok_p, unsup!("pending :latest for {t} -> {pid}"));
    }
    let prev = ex.map_or(p, |e| e.previous_release_id);
    cas_latest_tag(c, s, t, (r.release_id, prev, true)).await
}
type RevIn<'a> = (&'a str, PendingLatestRollback);
pub(super) async fn revert_latest_tag(c: Ctx<'_>, s: &mut UpgradeState, a: RevIn<'_>) -> Res<()> {
    let (t, e) = a;
    let cas = (e.previous_release_id, e.promoted_release_id, false);
    match cas_latest_tag(c, s, t, cas).await {
        Ok(_) => {}
        Err(CliError::Api { status: 412, body }) => {
            let ok = live_lat(c, t)
                .await?
                .is_some_and(|x| x.0 != e.promoted_release_id);
            chk!(ok, Err(api_err(412, body)));
        }
        Err(err) => return Err(err),
    }
    s.rebuild.pending_latest_rollbacks.remove(t);
    c.save_state(s)
}
pub(super) async fn touch_latest_tag(ctx: Ctx<'_>, id: Uuid) -> Res<()> {
    let req = json!({ "tag": "latest", "expected_current_release_id": id });
    let p = format!("/template-releases/{id}/tag");
    match ctx.put::<_, Value>(&p, &req).await {
        Ok(_) | Err(CliError::Api { status: 412, .. }) => Ok(()),
        Err(e) => Err(e),
    }
}
pub(super) fn has_sibling_fc_digest(rels: RelRows<'_>, t: &RebuiltTemplateRelease) -> bool {
    let m = matching_releases(rels, &t.template_name, t.content_hash);
    m.iter().any(|&id| id != t.release_id)
}
fn matching_releases(rels: RelRows<'_>, tpl: &str, hash: ContentHash) -> Vec<Uuid> {
    let ok = |r: &&TemplateReleaseRow| {
        r.template_name.as_str() == tpl && r.is_firecracker() && r.content_hash == hash
    };
    rels.iter().filter(ok).map(|r| r.id).collect()
}
fn known_env_release(ids: &[Uuid], env: Env, st: &UpgradeState) -> Option<Uuid> {
    let is_e = |&id: &Uuid| env_for(st, id, true) == Some(env);
    let mut m = ids.iter().copied().filter(is_e);
    let first = m.next()?;
    m.next().is_none().then_some(first)
}
type TplHash<'a> = (&'a str, ContentHash);
const NO_META: &str = "created no release and /template-releases omits execution_metadata";
fn pick_rel((tpl, hash): TplHash<'_>, p: &PendingBuildJob, (after, st): RelCtx<'_>) -> Res<Uuid> {
    let mut m = matching_releases(after, tpl, hash);
    m.retain(|id| !st.drill_release_ids.contains(id));
    if let Some(id) = known_env_release(&m, p.environment, st) {
        return Ok(id);
    }
    let Some(b) = p.prior_release_ids.as_deref() else {
        return unsup!("{tpl}@{hash} {NO_META}; pass --extra-rebuilt-spec");
    };
    let cr: Vec<_> = m.into_iter().filter(|id| !b.contains(id)).collect();
    match cr.as_slice() {
        [id] if env_for(st, *id, false).is_none() => Ok(*id),
        [_, _, ..] => Err(CliError::Decode(format!(
            "multiple new {tpl}@{hash}: {cr:?}"
        ))),
        _ => unsup!("{tpl}@{hash} {NO_META}; pass --extra-rebuilt-spec"),
    }
}
type RelVec = Vec<RebuiltTemplateRelease>;
pub(super) fn resolve_ext(sp: &[ExtraRebuiltSpec], env: Env, rc: RelCtx<'_>) -> Res<RelVec> {
    let (rels, st) = rc;
    let mut out = Vec::with_capacity(sp.len());
    for ExtraRebuiltSpec(t_name, hash, rid_opt) in sp {
        let (name, hash, rid_opt) = (t_name.as_str(), *hash, *rid_opt);
        let m = matching_releases(rels, name, hash);
        let (id, ver) = match rid_opt {
            Some(id) if !m.contains(&id) => return bad_arg!("{name}@{hash}={id} not found"),
            Some(id) => {
                let not_d = !st.drill_release_ids.contains(&id);
                chk!(not_d, bad_arg!("{id} is a --drill release"));
                if let Some(rec) = env_for(st, id, false).filter(|&r| r != env) {
                    return bad_arg!("{name}@{hash}={id} is recorded for {rec}, not {env}");
                }
                (id, env_for(st, id, true) == Some(env))
            }
            None => {
                let Some(id) = known_env_release(&m, env, st) else {
                    return bad_arg!("{name}@{hash} unrecorded on {env}; pass =<uuid>");
                };
                (id, true)
            }
        };
        out.push(mk_rel(name, ((id, hash), (env, None), ver)));
    }
    Ok(out)
}
