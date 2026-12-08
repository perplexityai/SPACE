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
    RebuiltTemplateRelease, guards::WireTemplateRelease,
};
use crate::{
    admin_client::{ADMIN_API_PREFIX, AdminClient, CliError},
    runtime::{decode, upgrade::state::UpgradeState},
    templates::BuildJob,
};

const IDEMPOTENCY_KEY_HEADER: &str = "Idempotency-Key";
const MAX_CONFLICT_RETRIES: usize = 5;

pub(super) async fn build_system_template(
    ctx: &RebuildCtx<'_>,
    state: &mut UpgradeState,
    tpl: SystemTemplate,
    env: EnvironmentReference,
    base: Option<TemplateReference>,
    timeout: Duration,
) -> Result<(BuildRunId, RebuiltTemplateRelease), CliError> {
    let (key, base_str) = (tpl.to_string(), base.as_ref().map(ToString::to_string));
    let pending = match state.rebuild.pending_build_jobs.get(&key) {
        Some(ex) if ex.environment == env && ex.base == base_str => ex.clone(),
        Some(ex) => {
            return Err(CliError::Unsupported(format!(
                "unfinished {tpl} build ({}, {:?}) conflicts with ({env}, {base_str:?})",
                ex.environment, ex.base
            )));
        }
        None => {
            let rels: Vec<WireTemplateRelease> = ctx.client.admin_get("/template-releases").await?;
            let before = rels
                .into_iter()
                .filter(|r| r.template_name == key)
                .map(|r| r.id)
                .collect();
            let idem = format!("runtime-upgrade-{key}-{}", Uuid::now_v7());
            let entry = PendingBuildJob {
                template_name: tpl,
                environment: env,
                base: base_str,
                idempotency_key: idem,
                job_id: None,
                release_ids_before: before,
            };
            state
                .rebuild
                .pending_build_jobs
                .insert(key.clone(), entry.clone());
            ctx.save_state(state)?;
            entry
        }
    };

    let job_id = match pending.job_id {
        Some(id) => id,
        None => {
            let id = submit_build(ctx, tpl, env, base.as_ref(), &pending.idempotency_key).await?;
            if let Some(e) = state.rebuild.pending_build_jobs.get_mut(&key) {
                e.job_id = Some(id);
            }
            ctx.save_state(state)?;
            id
        }
    };

    let dur = pplx_space_durations::format_simple_duration(timeout);
    let job = BuildJob {
        job_id,
        template_name: tpl,
    };
    let status = tokio::time::timeout(timeout, ctx.client.wait_for_build(&job, BUILD_POLL))
        .await
        .map_err(|_| {
            CliError::Unsupported(format!(
                "timed out waiting for {tpl} build {job_id} after {dur}"
            ))
        })??;

    let content_hash = match status.state {
        TemplateBuildJobState::Succeeded => status.content_hash.ok_or_else(|| {
            CliError::Decode(format!(
                "successful {tpl} build {job_id} omitted content_hash"
            ))
        })?,
        other => {
            state.rebuild.pending_build_jobs.remove(&key);
            ctx.save_state(state)?;
            return if matches!(
                other,
                TemplateBuildJobState::Failed | TemplateBuildJobState::PublishFailed
            ) {
                Err(CliError::Build {
                    job_id: job_id.to_string(),
                    state: other,
                    content_hash: status.content_hash,
                    error: status
                        .error
                        .unwrap_or_else(|| "no error detail returned".into()),
                })
            } else {
                Err(CliError::Decode(format!(
                    "{tpl} build {job_id} ended in {other}"
                )))
            };
        }
    };

    let after: Vec<WireTemplateRelease> = ctx.client.admin_get("/template-releases").await?;
    let release_id =
        select_rebuilt_release_id(&key, content_hash, &pending, &after, &state.rebuild)?;
    let rel = RebuiltTemplateRelease {
        template_name: key.clone(),
        release_id,
        content_hash,
        environment: env,
    };
    state.rebuild.record_rebuilt_release(rel.clone());
    state.rebuild.pending_build_jobs.remove(&key);
    ctx.save_state(state)?;
    Ok((job_id, rel))
}

async fn submit_build(
    ctx: &RebuildCtx<'_>,
    tpl: SystemTemplate,
    env: EnvironmentReference,
    base: Option<&TemplateReference>,
    idem: &str,
) -> Result<BuildRunId, CliError> {
    let url = format!(
        "{}{ADMIN_API_PREFIX}/system-templates/{tpl}/builds",
        ctx.client.base_url
    );
    let body =
        serde_json::json!({ "environment": env, "base": base, "force": true, "publish_tags": [] });
    for attempt in 0..=MAX_CONFLICT_RETRIES {
        let req = ctx
            .client
            .http
            .post(&url)
            .header(IDEMPOTENCY_KEY_HEADER, idem)
            .json(&body);
        match ctx.client.send(req).await {
            Ok(raw) => {
                let job: BuildJob = decode(&raw, "system template build")?;
                return (job.template_name == tpl)
                    .then_some(job.job_id)
                    .ok_or_else(|| {
                        CliError::Decode(format!(
                            "build named {} instead of {tpl}",
                            job.template_name
                        ))
                    });
            }
            Err(CliError::Api {
                status: 409,
                body: err_body,
            }) => {
                if let Ok(v) = serde_json::from_str::<Value>(&err_body) {
                    let jid = v.get("details").and_then(Value::as_array).and_then(|arr| {
                        arr.iter()
                            .find(|d| d.get("key").and_then(Value::as_str) == Some("job_id"))
                            .and_then(|d| d.get("value").and_then(Value::as_str))
                    });
                    if let Some(s) = jid {
                        return BuildRunId::from_str(s)
                            .map_err(|e| CliError::Decode(format!("409 conflict job_id: {e}")));
                    }
                    if v.get("retryable").and_then(Value::as_bool) == Some(true)
                        && attempt < MAX_CONFLICT_RETRIES
                    {
                        tokio::time::sleep(BUILD_POLL).await;
                        continue;
                    }
                }
                return Err(CliError::Api {
                    status: 409,
                    body: err_body,
                });
            }
            Err(err) => return Err(err),
        }
    }
    Err(CliError::Unsupported(format!(
        "{tpl} build remained conflicted"
    )))
}

pub(super) async fn assign_latest_tag(
    client: &AdminClient,
    release_id: Uuid,
) -> Result<Uuid, CliError> {
    let mut id = release_id;
    let payload = serde_json::json!({ "tag": "latest" });
    for attempt in 0..2 {
        let url = format!(
            "{}{ADMIN_API_PREFIX}/template-releases/{id}/tag",
            client.base_url
        );
        match client.send(client.http.put(&url).json(&payload)).await {
            Ok(_) => return Ok(id),
            Err(CliError::Api { status: 409, body })
                if attempt == 0
                    && let Some(orig) = parse_twin_original_release_id(&body) =>
            {
                id = orig;
            }
            Err(err) => return Err(err),
        }
    }
    unreachable!("loop returns within two attempts")
}

fn parse_twin_original_release_id(body: &str) -> Option<Uuid> {
    let parsed = serde_json::from_str::<Value>(body).ok();
    let msg = parsed
        .as_ref()
        .and_then(|v| {
            v.get("message")
                .or_else(|| v.get("error"))
                .and_then(Value::as_str)
        })
        .unwrap_or(body);
    let token = msg
        .split_once("tag its original release ")?
        .1
        .split_whitespace()
        .next()?;
    Uuid::parse_str(token.trim_end_matches(['.', ',', ';', '"'])).ok()
}

fn matching_releases(rels: &[WireTemplateRelease], tpl: &str, hash: ContentHash) -> Vec<Uuid> {
    rels.iter()
        .filter(|r| {
            r.template_name == tpl && ContentHash::from_str(&r.content_hash).ok() == Some(hash)
        })
        .map(|r| r.id)
        .collect()
}

fn known_env_release(
    ids: &[Uuid],
    env: EnvironmentReference,
    state: &RebuildState,
) -> Option<Uuid> {
    let mut m = ids
        .iter()
        .copied()
        .filter(|&id| state.known_environment_for(id) == Some(env));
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
    let created: Vec<Uuid> = m
        .iter()
        .copied()
        .filter(|id| !pending.release_ids_before.contains(id))
        .collect();
    match created.as_slice() {
        [only] => Ok(*only),
        [] => known_env_release(&m, pending.environment, state).ok_or_else(|| {
            let msg = format!(
                "{tpl}@{hash} created no release and /template-releases omits execution_metadata"
            );
            CliError::Unsupported(msg)
        }),
        _ => Err(CliError::Decode(format!(
            "multiple new releases for {tpl}@{hash}: {created:?}"
        ))),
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
        let template_name = name.into();
        out.push(RebuiltTemplateRelease {
            template_name,
            release_id,
            content_hash: hash,
            environment: env,
        });
    }
    Ok(out)
}
