//! System-template build submission, status polling, release resolution, and
//! `:latest` tag promotion (including digest-twin original fallback).

use std::{str::FromStr, time::Duration};

use pplx_space_content_digest::ContentHash;
use pplx_space_execution_spec::EnvironmentReference;
use pplx_space_template_model::{
    BuildRunId, SystemTemplate, TemplateBuildJobState, TemplateReference,
};
use serde_json::Value;
use uuid::Uuid;

use super::{
    BUILD_POLL, ExtraRebuiltSpec, PendingBuildJob, RebuildCtx, RebuildState,
    RebuiltTemplateRelease,
    guards::{WireTemplateRelease, is_transient_error},
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, CliError},
    runtime::{decode, upgrade::state::UpgradeState},
    templates::BuildJob,
};

const IDEMPOTENCY_KEY_HEADER: &str = "Idempotency-Key";
const MAX_CONFLICT_RETRIES: usize = 5;

pub(super) async fn build_system_template(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    tpl: SystemTemplate,
    base_hash: Option<ContentHash>,
    timeout: Duration,
) -> Result<(BuildRunId, RebuiltTemplateRelease), CliError> {
    use TemplateBuildJobState::{Failed, PublishFailed, Succeeded};
    ctx.check_interrupted()?;
    let env = ctx.target_env;
    let (key, base_str) = (tpl.to_string(), base_hash.map(|h| format!("seed@{h}")));
    let base: Option<TemplateReference> = base_str
        .as_deref()
        .map(|s| s.parse().expect("valid seed@digest"));
    let resumed = state.rebuild.pending_build_jobs.contains_key(&key);
    let pending = match state.rebuild.pending_build_jobs.get(&key) {
        Some(ex) if ex.environment == env && ex.base == base_str => ex.clone(),
        Some(ex) => {
            let msg = format!(
                "unfinished {tpl} build ({}, {:?}) conflicts with ({env}, {base_str:?})",
                ex.environment, ex.base
            );
            return Err(CliError::Unsupported(msg));
        }
        None => {
            let rels: Vec<WireTemplateRelease> = ctx.admin_get("/template-releases").await?;
            ctx.check_interrupted()?;
            let fc = |r: &WireTemplateRelease| r.template_name == key && r.runtime == "fc";
            let entry = PendingBuildJob {
                template_name: tpl,
                environment: env,
                base: base_str,
                idempotency_key: format!("runtime-upgrade-{key}-{}", Uuid::now_v7()),
                job_id: None,
                release_ids_before: rels.into_iter().filter(fc).map(|r| r.id).collect(),
            };
            let jobs = &mut state.rebuild.pending_build_jobs;
            jobs.insert(key.clone(), entry.clone());
            ctx.save_state(state)?;
            entry
        }
    };

    let job_id = match pending.job_id {
        Some(id) => id,
        None => {
            let (mut ambig, idem) = (resumed, pending.idempotency_key.as_str());
            match submit_build(ctx, tpl, base.as_ref(), idem, &mut ambig).await {
                Ok(id) => {
                    if let Some(e) = state.rebuild.pending_build_jobs.get_mut(&key) {
                        e.job_id = Some(id);
                    }
                    ctx.save_state(state)?;
                    id
                }
                Err(err) => {
                    if !ambig {
                        state.rebuild.pending_build_jobs.remove(&key);
                        ctx.save_state(state)?;
                    }
                    return Err(err);
                }
            }
        }
    };

    let dur = pplx_space_durations::format_simple_duration(timeout);
    let job = BuildJob {
        job_id,
        template_name: tpl,
    };
    let status = tokio::select! {
        r = tokio::time::timeout(timeout, ctx.client.wait_for_build(&job, BUILD_POLL)) => {
            let tmo = || CliError::Unsupported(format!("timed out waiting for {tpl} build {job_id} after {dur}"));
            r.map_err(|_| tmo())??
        }
        err = ctx.wait_interrupted() => return Err(err),
    };

    let content_hash = match (status.state, status.content_hash) {
        (Succeeded, Some(h)) => h,
        (other, content_hash) => {
            state.rebuild.pending_build_jobs.remove(&key);
            ctx.save_state(state)?;
            if other == Succeeded {
                let msg = format!("successful {tpl} build {job_id} omitted content_hash");
                return Err(CliError::Decode(msg));
            }
            if matches!(other, Failed | PublishFailed) {
                let error = status.error.unwrap_or_else(|| "no error detail".into());
                return Err(CliError::Build {
                    job_id: job_id.to_string(),
                    state: other,
                    content_hash,
                    error,
                });
            }
            return Err(CliError::Decode(format!(
                "{tpl} build {job_id} ended in {other}"
            )));
        }
    };

    let after: Vec<WireTemplateRelease> = ctx.admin_get("/template-releases").await?;
    let attributed =
        select_rebuilt_release_id(&key, content_hash, &pending, &after, &state.rebuild);
    state.rebuild.pending_build_jobs.remove(&key);
    let Ok(release_id) = attributed else {
        ctx.save_state(state)?;
        return Err(attributed.expect_err("checked Err"));
    };
    let rel = RebuiltTemplateRelease {
        template_name: key,
        release_id,
        content_hash,
        environment: env,
        base_content_hash: base_hash,
    };
    state.rebuild.record_rebuilt_release(rel.clone());
    ctx.save_state(state)?;
    Ok((job_id, rel))
}

async fn submit_build(
    ctx: &RebuildCtx<'_>,
    tpl: SystemTemplate,
    base: Option<&TemplateReference>,
    idem: &str,
    ambig: &mut bool,
) -> Result<BuildRunId, CliError> {
    ctx.check_interrupted()?;
    let base_url = &ctx.client.base_url;
    let url = format!("{base_url}{ADMIN_API_PREFIX}/system-templates/{tpl}/builds");
    let body = serde_json::json!({ "environment": ctx.target_env, "base": base, "force": true, "publish_tags": [] });
    for attempt in 0..=MAX_CONFLICT_RETRIES {
        let post = ctx.client.http.post(&url);
        let req = post.header(IDEMPOTENCY_KEY_HEADER, idem).json(&body);
        match ctx.client.send(req).await {
            Ok(raw) => {
                *ambig = true;
                let job: BuildJob = decode(&raw, "system template build")?;
                if job.template_name != tpl {
                    let msg = format!("build named {} instead of {tpl}", job.template_name);
                    return Err(CliError::Decode(msg));
                }
                return Ok(job.job_id);
            }
            Err(CliError::Api { status: 409, body }) => {
                if let Ok(v) = serde_json::from_str::<Value>(&body) {
                    let arr = v.get("details").and_then(Value::as_array);
                    let det = |k| {
                        arr?.iter()
                            .find(|d| d.get("key").and_then(Value::as_str) == Some(k))?
                            .get("value")?
                            .as_str()
                    };
                    if let Some(s) = det("job_id") {
                        let dec = |e| CliError::Decode(format!("409 job_id: {e}"));
                        return BuildRunId::from_str(s).map_err(dec);
                    }
                    let retry = v.get("retryable").and_then(Value::as_bool) == Some(true);
                    *ambig |= retry || det("reserved_at").is_some();
                    if retry && attempt < MAX_CONFLICT_RETRIES {
                        ctx.sleep(BUILD_POLL).await?;
                        continue;
                    }
                } else {
                    *ambig = true;
                }
                return Err(CliError::Api { status: 409, body });
            }
            Err(err) if attempt < MAX_CONFLICT_RETRIES && is_transient_error(&err) => {
                *ambig = true;
                ctx.sleep(BUILD_POLL).await?;
            }
            Err(err) => {
                *ambig |= is_transient_error(&err);
                return Err(err);
            }
        }
    }
    *ambig = true;
    let msg = format!("{tpl} build remained conflicted");
    Err(CliError::Unsupported(msg))
}

pub(super) async fn assign_latest_tag(
    ctx: &RebuildCtx<'_>,
    id: Uuid,
    expected_cur: Option<Uuid>,
) -> Result<Uuid, CliError> {
    let mut body = serde_json::json!({ "tag": "latest" });
    if let (Some(exp), Some(m)) = (expected_cur, body.as_object_mut()) {
        m.insert("expected_current_release_id".into(), exp.to_string().into());
    }
    let p = |rid| format!("/template-releases/{rid}/tag");
    match ctx.admin_put::<_, Value>(&p(id), &body).await {
        Ok(_) => Ok(id),
        Err(CliError::Api {
            status: 409,
            body: err,
        }) if let Some(orig) = parse_twin_original_release_id(&err) => ctx
            .admin_put::<_, Value>(&p(orig), &body)
            .await
            .map(|_| orig),
        Err(err) => Err(err),
    }
}

fn parse_twin_original_release_id(body: &str) -> Option<Uuid> {
    let val = serde_json::from_str::<Value>(body).ok();
    let msg = val
        .as_ref()
        .and_then(|v| v.get("message").or_else(|| v.get("error")))
        .and_then(Value::as_str)
        .unwrap_or(body);
    let tok = msg
        .split_once("tag its original release ")?
        .1
        .split_whitespace()
        .next()?;
    Uuid::parse_str(tok.trim_end_matches(['.', ',', ';', '"'])).ok()
}

pub(super) fn has_sibling_fc_digest(
    rels: &[WireTemplateRelease],
    t: &RebuiltTemplateRelease,
) -> bool {
    matching_releases(rels, &t.template_name, t.content_hash)
        .into_iter()
        .any(|id| id != t.release_id)
}

fn matching_releases(rels: &[WireTemplateRelease], tpl: &str, hash: ContentHash) -> Vec<Uuid> {
    let ok = |r: &&WireTemplateRelease| {
        r.template_name == tpl && r.runtime == "fc" && r.content_hash.parse().ok() == Some(hash)
    };
    rels.iter().filter(ok).map(|r| r.id).collect()
}

fn known_env_release(ids: &[Uuid], env: EnvironmentReference, st: &RebuildState) -> Option<Uuid> {
    let mut m = ids
        .iter()
        .copied()
        .filter(|&id| st.known_environment_for(id) == Some(env));
    let first = m.next()?;
    m.next().is_none().then_some(first)
}

fn select_rebuilt_release_id(
    tpl: &str,
    hash: ContentHash,
    pending: &PendingBuildJob,
    after: &[WireTemplateRelease],
    state: &RebuildState,
) -> Result<Uuid, CliError> {
    let m = matching_releases(after, tpl, hash);
    let created: Vec<_> = m
        .iter()
        .copied()
        .filter(|id| !pending.release_ids_before.contains(id))
        .collect();
    match created.as_slice() {
        [only] => Ok(*only),
        [] => known_env_release(&m, pending.environment, state).ok_or_else(|| {
            CliError::Unsupported(format!(
                "{tpl}@{hash} created no release and /template-releases omits execution_metadata; pass --extra-rebuilt-spec {tpl}@{hash}=<release-id>"
            ))
        }),
        _ => Err(CliError::Decode(format!("multiple new releases for {tpl}@{hash}: {created:?}"))),
    }
}

pub(super) fn resolve_extra_specs(
    specs: &[ExtraRebuiltSpec],
    env: EnvironmentReference,
    releases: &[WireTemplateRelease],
    state: &RebuildState,
) -> Result<Vec<RebuiltTemplateRelease>, CliError> {
    let mut out = Vec::with_capacity(specs.len());
    for s in specs {
        let (name, hash) = (s.template_name.as_str(), s.content_hash);
        let m = matching_releases(releases, name, hash);
        let release_id = match s.release_id {
            Some(id) if m.contains(&id) => id,
            Some(id) => return Err(CliError::Argument(format!("{name}@{hash}={id} not found"))),
            None => known_env_release(&m, env, state).ok_or_else(|| {
                CliError::Argument(format!("{name}@{hash} unrecorded on {env}; pass =<uuid>"))
            })?,
        };
        out.push(RebuiltTemplateRelease {
            template_name: name.into(),
            release_id,
            content_hash: hash,
            environment: env,
            base_content_hash: None,
        });
    }
    Ok(out)
}
