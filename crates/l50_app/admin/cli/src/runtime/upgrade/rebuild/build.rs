//! System-template build submission, status polling, release resolution, and
//! `:latest` tag promotion (including digest-twin original fallback).
use super::{
    BUILD_POLL, Ctx, ExtraRebuiltSpec, RebuiltTemplateRelease, RelRows, Res,
    guards::is_transient_error, known_environment_for, record_rebuilt_release,
};
use crate::{
    admin_client::{CliError, interpret_response},
    runtime::{
        decode,
        upgrade::{
            build_runner::{BuildEnvelope, PendingBuildJob, extract_conflict_job_id},
            guards::{
                TemplateReleaseRow, api_err, error_is_retryable_conflict,
                extract_twin_original_release_id,
            },
            state::UpgradeState,
        },
    },
};
use jiff::{SignedDuration, Timestamp};
use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{
    BuildRunId, SystemTemplate, TemplateBuildJobState, TemplateReference,
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::Instant;
use uuid::Uuid;
const IDEMPOTENCY_KEY_HEADER: &str = "Idempotency-Key";
const MAX_TAG_RACES: usize = 3;
type PollOut = (TemplateBuildJobState, BuildEnvelope);
type BuildArg = (SystemTemplate, Option<ContentHash>, Duration);
type BuildOut = (BuildRunId, RebuiltTemplateRelease);
type TplJob = (SystemTemplate, BuildRunId);
type RelCtx<'a> = (RelRows<'a>, &'a UpgradeState);
type JId = BuildRunId;
type Env = EnvironmentReference;
pub(super) fn fmt_dur(d: Duration) -> String {
    SignedDuration::try_from(d).map_or_else(|_| format!("{d:?}"), |s| s.to_string())
}
fn rem_dl(dl: Instant, msg: impl FnOnce() -> String) -> Res<Duration> {
    dl.checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
        .ok_or_else(|| CliError::Unsupported(msg()))
}
fn is_live_state(s: TemplateBuildJobState) -> bool {
    use TemplateBuildJobState::{Pending, Running, Unspecified};
    matches!(s, Pending | Running | Unspecified)
}
fn is_reservation_conflict(body: &str) -> bool {
    let Ok(v) = serde_json::from_str::<Value>(body) else {
        return true;
    };
    let arr = v.get("details").and_then(Value::as_array);
    let has_res = arr.is_some_and(|a| a.iter().any(|d| d["key"] == "reserved_at"));
    error_is_retryable_conflict(body) || has_res || extract_conflict_job_id(body).is_some()
}
async fn has_active_build(ctx: Ctx<'_>, tpl: SystemTemplate, id: BuildRunId) -> Res<bool> {
    let p = format!("/templates/{tpl}/builds/{id}");
    match ctx.admin_get::<BuildEnvelope>(&p).await {
        Ok(env) if env.state.is_none_or(is_live_state) => return Ok(true),
        Ok(_) | Err(CliError::Api { status: 404, .. }) => {}
        Err(e) => return Err(e),
    }
    let p = format!("/templates/{tpl}/builds?limit=50");
    match ctx.admin_get::<Vec<BuildEnvelope>>(&p).await {
        Ok(rows) => Ok(rows.into_iter().any(|r| r.state.is_none_or(is_live_state))),
        Err(CliError::Api { status: 404, .. }) => Ok(false),
        Err(e) => Err(e),
    }
}
fn err_job_id(raw: &str) -> Option<BuildRunId> {
    extract_conflict_job_id(raw).or_else(|| extract_conflict_job_id(raw.split_once(": ")?.1))
}
pub(super) async fn clear_pend(c: Ctx<'_>, st: &mut UpgradeState, t: SystemTemplate) -> Res<()> {
    let is_t = |j: &PendingBuildJob| j.terminal_state.is_none() && j.template == t;
    for j in st.pending_build_jobs.iter().filter(|j| is_t(j)) {
        let Some(jid) = j.job_id.or_else(|| j.error.as_deref().and_then(err_job_id)) else {
            let k = j.idempotency_key;
            let m = format!(
                "pending {t} build {k} has no recorded job_id; run `runtime upgrade build --clear-pending`"
            );
            return Err(CliError::Unsupported(m));
        };
        if has_active_build(c, t, jid).await? {
            let msg =
                format!("pending {t} build is still active; wait before --extra-rebuilt-spec");
            return Err(CliError::Unsupported(msg));
        }
    }
    st.pending_build_jobs.retain(|j| !is_t(j));
    c.save_state(st)
}
type TplEnv = (SystemTemplate, Env);
fn new_job(
    (tpl, env): TplEnv,
    base: Option<TemplateReference>,
    rels: RelRows<'_>,
) -> PendingBuildJob {
    let is_tpl =
        |r: &&TemplateReleaseRow| r.template_name.as_str() == tpl.as_str() && r.is_firecracker();
    let prior = rels.iter().filter(is_tpl).map(|r| r.id).collect();
    PendingBuildJob {
        idempotency_key: Uuid::now_v7(),
        template: tpl,
        environment: env,
        base,
        force: true,
        publish_tags: Vec::new(),
        drill: false,
        submitted_at: Timestamp::now(),
        job_id: None,
        terminal_state: None,
        content_hash: None,
        error: None,
        prior_release_ids: Some(prior),
    }
}
type Req = reqwest::RequestBuilder;
async fn send_dl(c: Ctx<'_>, req: Req, rem: Duration, tmo: impl FnOnce() -> String) -> Res<String> {
    let map_r = |(s, t): (u16, String)| {
        interpret_response(
            reqwest::StatusCode::from_u16(s).expect("valid HTTP status"),
            &t,
        )
    };
    let fut = tokio::time::timeout(rem, c.client.send_raw(req));
    tokio::select! {
        r = fut => r.map_err(|_| CliError::Unsupported(tmo()))?.and_then(map_r),
        err = c.wait_interrupted() => Err(err),
    }
}
async fn wait_dl(c: Ctx<'_>, tj: TplJob, (dl, tmo_d): (Instant, Duration)) -> Res<PollOut> {
    let (tpl, jid) = tj;
    let url = c.client.admin_url(format!("/templates/{tpl}/builds/{jid}"));
    let dur = fmt_dur(tmo_d);
    let tmo = || format!("timed out waiting for {tpl} build {jid} after {dur}");
    loop {
        c.check_interrupted()?;
        let rem = rem_dl(dl, tmo)?;
        match send_dl(c, c.client.http.get(&url), rem, tmo).await {
            Ok(raw) => {
                let env: BuildEnvelope = decode(&raw, "build status")?;
                let ok = env.job_id == jid && env.template_name == Some(tpl);
                let Some(st) = env.state.filter(|_| ok) else {
                    return Err(CliError::Decode("build status mismatch".into()));
                };
                use TemplateBuildJobState::{Pending, Running};
                if !matches!(st, Pending | Running) {
                    return Ok((st, env));
                }
            }
            Err(e) if is_transient_error(&e) => {}
            Err(e) => return Err(e),
        }
        c.sleep(BUILD_POLL.min(rem_dl(dl, tmo)?)).await?;
    }
}
pub(super) async fn build_tpl(ctx: Ctx<'_>, st: &mut UpgradeState, a: BuildArg) -> Res<BuildOut> {
    use TemplateBuildJobState::{Failed, PublishFailed, Succeeded};
    let (tpl, base_hash, timeout) = a;
    ctx.check_interrupted()?;
    let (env, dl) = (ctx.target_env, Instant::now() + timeout);
    let base: Option<TemplateReference> =
        base_hash.map(|h| format!("seed@{h}").parse().expect("valid seed@digest"));
    let is_act = |j: &&PendingBuildJob| j.terminal_state.is_none() && j.template == tpl && !j.drill;
    let (mut pending, mut resumed) = match st.pending_build_jobs.iter().find(is_act).cloned() {
        Some(ex) if (ex.environment, &ex.base) == (env, &base) && ex.publish_tags.is_empty() => {
            (ex, true)
        }
        Some(ex) => {
            let (ee, eb) = (ex.environment, ex.base);
            let m =
                format!("unfinished {tpl} build ({ee}, {eb:?}) conflicts with ({env}, {base:?})");
            return Err(CliError::Unsupported(m));
        }
        None => {
            let rels: Vec<TemplateReleaseRow> = ctx.admin_get("/template-releases").await?;
            ctx.check_interrupted()?;
            let entry = new_job((tpl, env), base.clone(), &rels);
            st.upsert_pending_build(entry.clone());
            ctx.save_state(st)?;
            (entry, false)
        }
    };
    let job_id = loop {
        if let Some(id) = pending.job_id {
            break id;
        }
        let mut ambig = resumed;
        match post_job(ctx, &pending, dl, &mut ambig).await {
            Ok(id) => {
                (pending.job_id, pending.error) = (Some(id), None);
                st.upsert_pending_build(pending.clone());
                ctx.save_state(st)?;
                break id;
            }
            Err(CliError::Api { status: 409, body }) if resumed => {
                if let Some(jid) = extract_conflict_job_id(&body)
                    && !has_active_build(ctx, tpl, jid).await?
                {
                    let rels: Vec<TemplateReleaseRow> = ctx.admin_get("/template-releases").await?;
                    let pr = pending.prior_release_ids.as_deref().unwrap_or(&[]);
                    let created = rels.iter().any(|r| {
                        r.template_name.as_str() == tpl.as_str()
                            && r.is_firecracker()
                            && !pr.contains(&r.id)
                    });
                    if !created {
                        let k = pending.idempotency_key;
                        st.pending_build_jobs.retain(|j| j.idempotency_key != k);
                        pending = new_job((tpl, env), base.clone(), &rels);
                        resumed = false;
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
                if ambig {
                    pending.error = Some(match &err {
                        CliError::Api { body, .. } => body.clone(),
                        other => other.to_string(),
                    });
                    st.upsert_pending_build(pending);
                } else {
                    let k = pending.idempotency_key;
                    st.pending_build_jobs.retain(|j| j.idempotency_key != k);
                }
                ctx.save_state(st)?;
                return Err(err);
            }
        }
    };
    let (bst, status) = wait_dl(ctx, (tpl, job_id), (dl, timeout)).await?;
    let pkey = pending.idempotency_key;
    let (Succeeded, Some(content_hash)) = (bst, status.content_hash) else {
        st.pending_build_jobs.retain(|j| j.idempotency_key != pkey);
        ctx.save_state(st)?;
        let error = status.error.unwrap_or_else(|| "no error detail".into());
        return Err(match bst {
            Succeeded => CliError::Decode(format!("{tpl} build {job_id} omitted content_hash")),
            Failed | PublishFailed => CliError::Build {
                job_id: job_id.to_string(),
                state: bst,
                content_hash: status.content_hash,
                error,
            },
            other => CliError::Decode(format!("{tpl} build {job_id} ended in {other}")),
        });
    };
    let after: Vec<TemplateReleaseRow> = ctx.admin_get("/template-releases").await?;
    let attributed = pick_rel((tpl.as_str(), content_hash), &pending, (&after, st));
    st.pending_build_jobs.retain(|j| j.idempotency_key != pkey);
    let Ok(release_id) = attributed else {
        ctx.save_state(st)?;
        return Err(attributed.expect_err("checked Err"));
    };
    let spec = ((release_id, content_hash), (env, base_hash));
    let rel = RebuiltTemplateRelease::new(tpl.to_string(), spec);
    record_rebuilt_release(st, rel.clone());
    ctx.save_state(st)?;
    Ok((job_id, rel))
}
async fn post_job(ctx: Ctx<'_>, j: &PendingBuildJob, dl: Instant, amb: &mut bool) -> Res<JId> {
    let tpl = j.template;
    let p = format!("/system-templates/{tpl}/builds");
    let url = ctx.client.admin_url(p);
    let idem = j.idempotency_key.to_string();
    let tmo = || format!("timed out submitting {tpl} build");
    let body = json!({ "environment": j.environment, "base": j.base, "force": j.force, "publish_tags": j.publish_tags });
    loop {
        ctx.check_interrupted()?;
        let rem = rem_dl(dl, tmo)?;
        let post = ctx.client.http.post(&url);
        let req = post.header(IDEMPOTENCY_KEY_HEADER, &idem).json(&body);
        match send_dl(ctx, req, rem, tmo).await {
            Ok(raw) => {
                *amb = true;
                let acc: BuildEnvelope = decode(&raw, "system template build")?;
                if acc.template_name != Some(tpl) {
                    let m = format!("build named {:?} instead of {tpl}", acc.template_name);
                    return Err(CliError::Decode(m));
                }
                return Ok(acc.job_id);
            }
            Err(CliError::Api { status: 409, body }) => {
                *amb |= is_reservation_conflict(&body);
                if error_is_retryable_conflict(&body)
                    && let Ok(r) = rem_dl(dl, tmo)
                {
                    ctx.sleep(BUILD_POLL.min(r)).await?;
                    continue;
                }
                return Err(api_err(409, body));
            }
            Err(
                e @ CliError::Api {
                    status: 400..=499, ..
                },
            ) if !is_transient_error(&e) => {
                return Err(e);
            }
            Err(err) => {
                *amb = true;
                if is_transient_error(&err)
                    && let Ok(r) = rem_dl(dl, tmo)
                {
                    ctx.sleep(BUILD_POLL.min(r)).await?;
                    continue;
                }
                return Err(err);
            }
        }
    }
}
pub(super) async fn assign_latest_tag(ctx: Ctx<'_>, id: Uuid, exp: Option<Uuid>) -> Res<Uuid> {
    let mut req = json!({ "tag": "latest" });
    if let (Some(e), Some(m)) = (exp, req.as_object_mut()) {
        m.insert("expected_current_release_id".into(), e.to_string().into());
    }
    let (mut target, mut redir, mut races) = (id, false, 0);
    loop {
        let p = format!("/template-releases/{target}/tag");
        match ctx.put::<_, Value>(&p, &req).await {
            Ok(_) => return Ok(target),
            Err(CliError::Api { status: 409, body }) => {
                if !redir && let Some(orig) = extract_twin_original_release_id(&body) {
                    (target, redir, races) = (orig, true, 0);
                    continue;
                }
                if races < MAX_TAG_RACES && error_is_retryable_conflict(&body) {
                    races += 1;
                    ctx.sleep(BUILD_POLL).await?;
                    continue;
                }
                return Err(api_err(409, body));
            }
            Err(err) => return Err(err),
        }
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
fn known_env_release(ids: &[Uuid], env: EnvironmentReference, st: &UpgradeState) -> Option<Uuid> {
    let mut m = ids
        .iter()
        .copied()
        .filter(|&id| known_environment_for(st, id) == Some(env));
    let first = m.next()?;
    m.next().is_none().then_some(first)
}
fn pick_rel((tpl, hash): (&str, ContentHash), p: &PendingBuildJob, rc: RelCtx<'_>) -> Res<Uuid> {
    let (after, st) = rc;
    let m = matching_releases(after, tpl, hash);
    let before = p.prior_release_ids.as_deref().unwrap_or(&[]);
    let created: Vec<_> = m
        .iter()
        .copied()
        .filter(|id| !before.contains(id))
        .collect();
    match created.as_slice() {
        [only] => Ok(*only),
        [] => known_env_release(&m, p.environment, st).ok_or_else(|| {
            let msg = format!("{tpl}@{hash} created no release and /template-releases omits execution_metadata; pass --extra-rebuilt-spec {tpl}@{hash}=<release-id>");
            CliError::Unsupported(msg)
        }),
        _ => Err(CliError::Decode(format!("multiple new releases for {tpl}@{hash}: {created:?}"))),
    }
}
type RelVec = Vec<RebuiltTemplateRelease>;
pub(super) fn resolve_ext(
    sp: &[ExtraRebuiltSpec],
    env: Env,
    (rels, st): RelCtx<'_>,
) -> Res<RelVec> {
    let mut out = Vec::with_capacity(sp.len());
    for s in sp {
        let (name, hash) = (s.template_name.as_str(), s.content_hash);
        let m = matching_releases(rels, name, hash);
        let id = match s.release_id {
            Some(id) if m.contains(&id) => id,
            Some(id) => return Err(CliError::Argument(format!("{name}@{hash}={id} not found"))),
            None => known_env_release(&m, env, st).ok_or_else(|| {
                CliError::Argument(format!("{name}@{hash} unrecorded on {env}; pass =<uuid>"))
            })?,
        };
        let rs = ((id, hash), (env, None));
        out.push(RebuiltTemplateRelease::new(name.into(), rs));
    }
    Ok(out)
}
